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
        Ok(Self { child, channel })
    }

    pub fn check(python: &Path, timeout: Duration, manifest: &Manifest) -> Result<()> {
        Self::spawn(python, timeout)?
            .call(json!({"command":"check","contract":manifest.contract}), &[])
    }

    pub fn open(
        python: &Path,
        timeout: Duration,
        path: &Path,
        manifest: &Manifest,
    ) -> Result<Self> {
        let mut ms = Self::spawn(python, timeout)?;
        ms.call(
            json!({"command":"open","path":path,"manifest":manifest}),
            &[],
        )?;
        Ok(ms)
    }

    pub fn row(&mut self, bytes: &[u8]) -> Result<()> {
        self.call(json!({"command":"row"}), bytes)
    }

    pub fn event(&mut self, bytes: &[u8]) -> Result<()> {
        self.call(json!({"command":"event"}), bytes)
    }

    pub fn seal(&mut self, end: &str, result: &Value) -> Result<()> {
        self.call(
            json!({"command":"seal","end_sample0":end,"result":result}),
            &[],
        )
    }

    fn call(&mut self, request: Value, data: &[u8]) -> Result<()> {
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
        let mut length = [0; 4];
        self.channel
            .read_exact(&mut length)
            .context("MS worker stopped responding or exceeded its I/O deadline")?;
        let length = u32::from_le_bytes(length) as usize;
        ensure!(
            (1..=4096).contains(&length),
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
        Ok(())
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
