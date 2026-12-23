use anyhow::{bail, ensure, Context, Result};
use serde_json::{json, Value};
use std::{
    io::{Read, Write},
    os::{fd::OwnedFd, unix::net::UnixStream},
    path::Path,
    process::{Child, Command, Stdio},
    time::Duration,
};
use xengine_output::visibility::{Manifest, MAX_METADATA};

pub struct Ms {
    child: Child,
    channel: UnixStream,
    pub info: Value,
    elements: usize,
}

impl Ms {
    fn spawn(python: &Path, timeout: Duration) -> Result<Self> {
        let (channel, worker) = UnixStream::pair()?;
        channel.set_read_timeout(Some(timeout))?;
        channel.set_write_timeout(Some(timeout))?;
        let child = Command::new(python)
            .args(["-u", "-c", include_str!("../python/measurement_set.py")])
            .stdin(Stdio::from(OwnedFd::from(worker.try_clone()?)))
            .stdout(Stdio::from(OwnedFd::from(worker)))
            .spawn()
            .context("start python-casacore worker")?;
        Ok(Self {
            child,
            channel,
            info: Value::Null,
            elements: 0,
        })
    }

    pub fn unavailable(m: &Manifest) -> Option<&'static str> {
        let s = &m.contract.science;
        if m.contract.time_kind == "relative"
            && s["sky_time"]["source"] != "system_pps"
            && s["model"]["sky_time"]["source"] != "system_pps"
            && s["environment"]["sky_time"]["source"] != "system_pps"
        {
            return Some("no absolute time");
        }
        if s["visibility_phase_center"]["direction"].is_null() {
            return Some("no phase center");
        }
        if s["environment"]["array"].is_null() && s["model"]["array"].is_null() {
            return Some("no array");
        }
        None
    }

    pub fn open(&mut self, path: &Path, manifest: &Manifest) -> Result<()> {
        self.call(
            json!({"command":"open","path":path,"manifest":manifest}),
            &[],
        )?;
        Ok(())
    }

    pub fn prepare(
        python: &Path,
        timeout: Duration,
        manifest: &Manifest,
        write_ms: bool,
        cpu: Option<usize>,
    ) -> Result<Self> {
        let mut ms = Self::spawn(python, timeout)?;
        ms.info = ms.call(
            json!({"command":"geometry","cpu":cpu,"contract":manifest.contract,"write_ms":write_ms}),
            &[],
        )?["info"]
            .take();
        let n = ms.info["antennas"]
            .as_array()
            .context("missing UVW antennas")?
            .len();
        let blocks = ms.info["blocks"]
            .as_array()
            .context("missing UVW blocks")?
            .len();
        ensure!(
            n > 0 && n <= manifest.contract.inputs.len() && blocks > 0 && blocks <= 16,
            "invalid UVW dimensions"
        );
        ms.elements = blocks * n * (n + 1) / 2 * 3;
        Ok(ms)
    }

    pub fn row(
        &mut self,
        bytes: &[u8],
        rejected: &std::collections::BTreeMap<u16, Vec<usize>>,
        row: &mut xengine_output::observation::Row,
        write_ms: bool,
        export: bool,
    ) -> Result<Vec<f64>> {
        let response = if write_ms {
            self.call(
                json!({"command":"row","export":export,"rejected":rejected}),
                bytes,
            )?
        } else {
            self.call(
                json!({"command":"project","first":row.start,"last":row.end}),
                &serde_json::to_vec(&row.provenance)?,
            )?
        };
        if !export {
            return Ok(vec![]);
        }
        let mut binary = vec![0u8; self.elements * 8];
        self.channel.read_exact(&mut binary)?;
        row.provenance["uvw_iers_prediction"] =
            json!(response["predicted"].as_bool().context("UVW EOP status")?);
        Ok(binary
            .chunks_exact(8)
            .map(|x| f64::from_le_bytes(x.try_into().unwrap()))
            .collect())
    }

    pub fn event(&mut self, bytes: &[u8]) -> Result<()> {
        self.call(json!({"command":"event"}), bytes).map(|_| ())
    }

    pub fn seal(&mut self, end: &str, result: &Value) -> Result<()> {
        self.call(
            json!({"command":"seal","end_sample0":end,"result":result}),
            &[],
        )
        .map(|_| ())
    }

    fn call(&mut self, request: Value, data: &[u8]) -> Result<Value> {
        let header = serde_json::to_vec(&request)?;
        ensure!(
            header.len() <= MAX_METADATA + 4096,
            "MS worker command exceeds metadata budget"
        );
        self.channel
            .write_all(&(header.len() as u32).to_le_bytes())
            .context("send MS worker header length")?;
        self.channel.write_all(&(data.len() as u32).to_le_bytes())?;
        self.channel.write_all(&header)?;
        self.channel
            .write_all(data)
            .context("send MS worker data")?;
        self.response()
    }

    pub fn finish_row(&mut self) -> Result<()> {
        ensure!(self.response()?["committed"] == true, "missing MS row commit");
        Ok(())
    }

    fn response(&mut self) -> Result<Value> {
        let mut length = [0; 4];
        self.channel
            .read_exact(&mut length)
            .context("MS worker stopped responding or exceeded its I/O deadline")?;
        let length = u32::from_le_bytes(length) as usize;
        ensure!(
            (1..=MAX_METADATA + 4096).contains(&length),
            "MS worker response exceeds limit"
        );
        let mut response = vec![0; length];
        self.channel.read_exact(&mut response)?;
        let value: Value = serde_json::from_slice(&response)?;
        if value["ok"] != true {
            bail!(
                "{}",
                value["error"]
                    .as_str()
                    .unwrap_or("MS worker rejected the request")
            );
        }
        Ok(value)
    }
}

impl Drop for Ms {
    fn drop(&mut self) {
        // Only this unshared helper is stopped. The writer leaves its on-disk
        // partial product available for inspection.
        self.channel.shutdown(std::net::Shutdown::Both).ok();
        if self.child.try_wait().ok().flatten().is_none() {
            self.child.kill().ok();
            self.child.wait().ok();
        }
    }
}
