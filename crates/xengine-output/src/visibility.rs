//! Exact products on the X-engine to Processor data plane.
use crate::observation::Row;
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::net::SocketAddrV4;
use xengine_config::node::{decimal, Contract};

pub mod udp;

pub const SCHEMA: &str = "xengine.visibility.v2";
pub const MAX_MESSAGE: usize = 128 * 1024 * 1024;
pub const MAX_METADATA: usize = 8 * 1024 * 1024;
pub const DEFAULT_FRAGMENT: u16 = 8192;
const ROW_HEADER: usize = 28;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    pub schema: String,
    pub stream_id: String,
    pub owner_id: String,
    pub observation_id: String,
    pub receiver_session_id: String,
    pub source: SocketAddrV4,
    pub destination: SocketAddrV4,
    pub fragment_bytes: u16,
    /// Consumer contract. Its observation_id names the consumer session (or
    /// recording for a writer), separately from the live X session.
    pub contract: Contract,
}

pub fn uuid_bytes(id: &str) -> Result<[u8; 16]> {
    let parts = id.split('-').collect::<Vec<_>>();
    ensure!(
        parts.iter().map(|p| p.len()).eq([8, 4, 4, 4, 12])
            && parts
                .iter()
                .flat_map(|p| p.bytes())
                .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c)),
        "expected canonical lowercase UUID"
    );
    let mut bytes = [0; 16];
    hex::decode_to_slice(parts.concat(), &mut bytes)?;
    ensure!(bytes != [0; 16], "nil UUID");
    Ok(bytes)
}

pub fn digest(value: &Value) -> Result<String> {
    Ok(hex::encode(Sha256::digest(serde_json::to_vec(value)?)))
}

pub fn validate_link(source: SocketAddrV4, destination: SocketAddrV4, fragment: u16) -> Result<()> {
    for ip in [source.ip(), destination.ip()] {
        ensure!(
            !ip.is_unspecified() && !ip.is_broadcast() && !ip.is_multicast(),
            "an explicit unicast data IP is required"
        );
    }
    ensure!(
        destination.port() > 0 && (512..=DEFAULT_FRAGMENT).contains(&fragment),
        "invalid destination port or fragment size"
    );
    Ok(())
}

impl Manifest {
    pub fn validate(&self) -> Result<()> {
        ensure!(self.schema == SCHEMA, "unsupported visibility schema");
        uuid_bytes(&self.stream_id)?;
        uuid_bytes(&self.contract.observation_id)?;
        ensure!(
            self.owner_id == self.observation_id && self.owner_id.len() <= 128,
            "outlet owner must be the current X observation"
        );
        ensure!(
            !self.observation_id.is_empty()
                && !self.receiver_session_id.is_empty()
                && self.contract.science["receiver_session_id"] == self.receiver_session_id
                && self.contract.science["receiver_observation_id"] == self.observation_id,
            "manifest observation/session identity differs from contract"
        );
        validate_link(self.source, self.destination, self.fragment_bytes)?;
        ensure!(self.source.port() > 0, "source port must be resolved");
        self.contract.validate()?;
        ensure!(
            self.contract.contract_version == 4 && self.contract.integration_spectra.is_some(),
            "visibility requires the v4 integer-spectrum contract"
        );
        let origin = self.origin()?;
        let stride = self.contract.spectrum_stride();
        let (start, end) = self.window()?;
        ensure!(
            start >= origin
                && (start - origin).is_multiple_of(stride)
                && (end - origin).is_multiple_of(stride),
            "recording window must use the bound grid"
        );
        ensure!(
            self.row_bytes() <= MAX_MESSAGE - MAX_METADATA,
            "visibility row exceeds transport memory budget"
        );
        ensure!(
            serde_json::to_vec(self)?.len() <= MAX_METADATA,
            "manifest exceeds metadata budget"
        );
        Ok(())
    }

    pub fn window(&self) -> Result<(u64, u64)> {
        Ok((
            decimal(&self.contract.start_sample0)?,
            decimal(&self.contract.end_sample0)?,
        ))
    }

    pub fn origin(&self) -> Result<u64> {
        decimal(
            self.contract.science["spectrum_origin_sample0"]
                .as_str()
                .context("spectrum origin")?,
        )
    }

    pub fn cells(&self) -> usize {
        let inputs = self.contract.inputs.len();
        self.contract.bins().len() * (inputs * (inputs + 1) / 2)
    }

    pub fn row_bytes(&self) -> usize {
        ROW_HEADER + self.cells() * 28
    }

    pub fn sha256(&self) -> Result<String> {
        digest(&serde_json::to_value(self)?)
    }

    pub fn matches_control(&self, body: &Value) -> bool {
        body["stream_id"] == self.stream_id
            && body["owner_id"] == self.owner_id
            && body["owner_generation"] == self.contract.owner_generation
            && body["observation_id"] == self.observation_id
            && body["receiver_session_id"] == self.receiver_session_id
            && body.get("consumer_session_id").or_else(||body.get("recording_id")) == Some(&Value::String(self.contract.observation_id.clone()))
            && body.get("recording_id").is_none_or(|id|id==&self.contract.observation_id)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Kind {
    Row = 1,
    Event = 2,
    End = 3,
    Heartbeat = 4,
    Gap = 5,
}

impl TryFrom<u8> for Kind {
    type Error = anyhow::Error;

    fn try_from(value: u8) -> Result<Self> {
        Ok(match value {
            1 => Self::Row,
            2 => Self::Event,
            3 => Self::End,
            4 => Self::Heartbeat,
            5 => Self::Gap,
            _ => anyhow::bail!("unknown visibility message kind"),
        })
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct End {
    pub next_sample0: String,
    pub rows: String,
    pub reason: EndReason,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EndReason {
    Completed,
    Stopped,
    ReceiverStopped,
    ReceiverFault,
}

impl EndReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Stopped => "stopped",
            Self::ReceiverStopped => "receiver_stopped",
            Self::ReceiverFault => "receiver_fault",
        }
    }
}

pub fn encode_row(row: &Row, cells: usize) -> Result<Vec<u8>> {
    ensure!(
        row.sum.len() == cells * 2 && row.count.len() == cells && row.flags.len() == cells,
        "incorrect row dimensions"
    );
    let meta = serde_json::to_vec(&row.provenance)?;
    ensure!(
        meta.len() <= MAX_METADATA,
        "row provenance exceeds metadata budget"
    );
    let mut out = Vec::with_capacity(ROW_HEADER + 28 * cells + meta.len());
    for value in [row.start, row.end, row.dump_index] {
        out.extend_from_slice(&value.to_le_bytes());
    }
    out.extend_from_slice(&(meta.len() as u32).to_le_bytes());
    append_le!(out, &row.sum);
    append_le!(out, &row.count);
    append_le!(out, &row.flags);
    out.extend(meta);
    Ok(out)
}

/// On the supported little-endian targets, integer slices already have wire order.
macro_rules! append_le {
    ($out:expr, $values:expr) => {
        if cfg!(target_endian = "little") {
            let values = $values;
            let bytes = unsafe {
                std::slice::from_raw_parts(
                    values.as_ptr().cast::<u8>(),
                    std::mem::size_of_val(values.as_slice()),
                )
            };
            $out.extend_from_slice(bytes);
        } else {
            for value in $values {
                $out.extend_from_slice(&value.to_le_bytes());
            }
        }
    };
}
use append_le;

// The datagram buffer need not be aligned. Copy into properly aligned integer
// storage before exposing the values to a writer.
macro_rules! read_le {
    ($slice:expr, $type:ty, $width:expr) => {{
        let bytes = $slice;
        if cfg!(target_endian = "little") {
            let mut out = vec![0 as $type; bytes.len() / $width];
            // Every possible byte representation is valid for these integer
            // types. The source and the newly allocated vector do not overlap.
            unsafe {
                std::ptr::copy_nonoverlapping(
                    bytes.as_ptr(),
                    out.as_mut_ptr().cast::<u8>(),
                    bytes.len(),
                );
            }
            out
        } else {
            bytes
                .chunks_exact($width)
                .map(|chunk| <$type>::from_le_bytes(chunk.try_into().unwrap()))
                .collect()
        }
    }};
}

pub fn decode_row(bytes: &[u8], cells: usize) -> Result<Row> {
    let end = ROW_HEADER + cells * 28;
    ensure!(
        bytes.len() >= end && bytes.len() <= end + MAX_METADATA,
        "invalid row length"
    );
    let meta_len = u32::from_le_bytes(bytes[24..28].try_into().unwrap()) as usize;
    ensure!(
        bytes.len() == end + meta_len,
        "row provenance length mismatch"
    );
    let provenance: Value = serde_json::from_slice(&bytes[end..])?;
    ensure!(
        provenance["schema"] == "xengine.valid-runs.v1",
        "visibility requires valid-time provenance"
    );
    let sum_end = ROW_HEADER + cells * 16;
    let count_end = sum_end + cells * 8;
    Ok(Row {
        start: u64::from_le_bytes(bytes[..8].try_into().unwrap()),
        end: u64::from_le_bytes(bytes[8..16].try_into().unwrap()),
        dump_index: u64::from_le_bytes(bytes[16..24].try_into().unwrap()),
        sum: read_le!(&bytes[ROW_HEADER..sum_end], i64, 8),
        count: read_le!(&bytes[sum_end..count_end], u64, 8),
        flags: read_le!(&bytes[count_end..end], u32, 4),
        provenance,
    })
}

impl Manifest {
    pub fn recording(&self) -> bool {
        self.contract.science["consumer_role"] != "bgcal" && self.contract.science["metadata"]["consumer_role"] != "bgcal"
    }
    pub fn cache_budget(&self, spectra:u64) -> u64 {
        if !self.recording(){return 0}
        let ticks=self.window().map_or(3_200_000_000,|(start,end)|end.saturating_sub(start).min(3_200_000_000));
        let windows=ticks.div_ceil(self.contract.spectrum_stride().saturating_mul(spectra.max(1)));
        (windows+2).saturating_mul(self.row_bytes() as u64+65536)
    }
}
