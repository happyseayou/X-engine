//! Processor-local contract. Hub owns assignments; this type never controls peers or F.
use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

fn all_blocks() -> Vec<u16> {
    (0..16).collect()
}
fn hardware() -> String {
    "hardware".into()
}
fn base_dump() -> u32 {
    100
}
fn zero() -> String {
    "0".into()
}
fn maximum() -> String {
    u64::MAX.to_string()
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Route {
    pub board_id: u16,
    pub block_index: u16,
    pub source_ip: std::net::Ipv4Addr,
    pub source_port: u16,
    pub destination_ip: std::net::Ipv4Addr,
    pub destination_port: u16,
    pub node_id: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Input {
    pub id: u32,
    pub board_id: u16,
    pub board_input: u8,
    pub antenna: String,
    pub polarization: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Assignment {
    pub node_id: String,
    pub blocks: Vec<u16>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Board {
    pub board_id: u16,
    pub protocol_version: u16,
    pub core_version: String,
    pub local_anchor_sample0: String,
    pub common_anchor_sample0: String,
    pub synchronization_id: String,
    pub time_qualified: bool,
    pub provenance: serde_json::Value,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Contract {
    pub contract_version: u32,
    pub observation_id: String,
    pub node_id: String,
    pub instance_id: String,
    pub owner_generation: String,
    pub sample_rate_hz: u32,
    pub center_hz: f64,
    pub fft_length: u32,
    #[serde(default = "base_dump")]
    pub dump_ms: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub integration_spectra: Option<String>,
    #[serde(default = "zero")]
    pub start_sample0: String,
    #[serde(default = "maximum")]
    pub end_sample0: String,
    pub time_kind: String,
    #[serde(default = "hardware")]
    pub data_origin: String,
    #[serde(default = "all_blocks")]
    pub selected_blocks: Vec<u16>,
    #[serde(default)]
    pub routes: Vec<Route>,
    pub inputs: Vec<Input>,
    pub boards: Vec<Board>,
    pub assignments: Vec<Assignment>,
    pub science: serde_json::Value,
}
fn identifier(v: &str) -> bool {
    !v.is_empty()
        && v.len() <= 128
        && v.bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"-_.".contains(&c))
        && v != "."
        && v != ".."
}
pub fn decimal(v: &str) -> Result<u64> {
    ensure!(
        !v.is_empty() && v.bytes().all(|c| c.is_ascii_digit()),
        "expected unsigned decimal string"
    );
    Ok(v.parse()?)
}
impl Contract {
    pub fn spectrum_stride(&self) -> u64 {
        if self.sample_rate_hz == 320_000_000 {4096} else {8192}
    }
    pub fn integration_frames(&self) -> Result<Option<u64>> {
        self.integration_spectra.as_deref().map(|v| {
            let n=decimal(v)?;
            ensure!((1..=u64::from(u32::MAX)).contains(&n), "integration_spectra exceeds exact IQ16/int64 range");
            Ok(n)
        }).transpose()
    }
    pub fn integration_ticks(&self) -> Result<u64> {
        Ok(match self.integration_frames()? {
            Some(n)=>n.checked_mul(self.spectrum_stride()).ok_or_else(||anyhow::anyhow!("integration time overflow"))?,
            None=>u64::from(self.dump_ms)*320000,
        })
    }
    pub fn validate(&self) -> Result<()> {
        self.validate_structure(true)
    }
    /// Idle resource sizing only. Never authorizes a receiver or time grid.
    pub fn validate_resource_layout(&self) -> Result<()> {
        self.validate_structure(false)
    }
    fn validate_structure(&self, require_clock: bool) -> Result<()> {
        ensure!([3,4].contains(&self.contract_version), "unsupported node contract");
        self.integration_frames()?;
        ensure!(self.contract_version!=4 || self.integration_spectra.is_some(), "v4 requires integration_spectra");
        ensure!(
            [&self.observation_id, &self.node_id, &self.instance_id]
                .iter()
                .all(|s| identifier(s)),
            "invalid identity"
        );
        decimal(&self.owner_generation)?;
        ensure!(
            [160_000_000, 320_000_000].contains(&self.sample_rate_hz) && self.fft_length == 4096,
            "unsupported F frequency contract"
        );
        ensure!(
            self.center_hz.is_finite() && self.center_hz > 0.,
            "RF center"
        );
        ensure!(
            self.integration_spectra.is_some() || [100, 200, 500, 1000].contains(&self.dump_ms),
            "unsupported dump interval"
        );
        ensure!(
            decimal(&self.end_sample0)? > decimal(&self.start_sample0)?,
            "record time window"
        );
        ensure!(
            ["relative", "simulated", "tai"].contains(&self.time_kind.as_str()),
            "time kind"
        );
        ensure!(
            !self.boards.is_empty() && self.boards.len() <= 32,
            "board count outside format capability"
        );
        let commissioning = crate::common_pps::Proof::from_contract(&serde_json::to_value(self)?)?;
        let mut boards = BTreeSet::new();
        for b in &self.boards {
            ensure!(boards.insert(b.board_id), "duplicate board");
            ensure!(
                matches!(
                    (b.protocol_version, b.core_version.as_str()),
                    (4, "0x00010038") | (5, "0x00010039") | (6 | 7, "0x0001003a") | (8, "0x0001003b")
                ),
                "protocol/core mismatch"
            );
            decimal(&b.local_anchor_sample0)?;
            decimal(&b.common_anchor_sample0)?;
            ensure!(
                !b.synchronization_id.is_empty() && b.provenance.is_object(),
                "missing board provenance"
            );
            if require_clock && self.boards.len() > 1 {
                ensure!(
                    (self.data_origin == "simulator")
                        || (b.time_qualified && self.time_kind != "relative") || commissioning.is_some(),
                    "cross-board correlation requires qualified common time"
                );
            }
        }
        ensure!((1..=256).contains(&self.inputs.len()), "input count");
        let mut physical = BTreeSet::new();
        let mut logical = BTreeSet::new();
        for (n, i) in self.inputs.iter().enumerate() {
            ensure!(
                i.id == n as u32
                    && boards.contains(&i.board_id)
                    && i.board_input < 8
                    && !i.antenna.is_empty()
                    && !i.polarization.is_empty(),
                "invalid input map"
            );
            ensure!(
                physical.insert((i.board_id, i.board_input)),
                "duplicate physical input"
            );
            ensure!(
                logical.insert((&i.antenna, &i.polarization)),
                "duplicate antenna/polarization input"
            );
        }
        ensure!(
            self.boards
                .iter()
                .all(|b| self.inputs.iter().any(|i| i.board_id == b.board_id)),
            "unused board"
        );
        let mut nodes = BTreeSet::new();
        let mut blocks = BTreeSet::new();
        for a in &self.assignments {
            ensure!(
                identifier(&a.node_id) && nodes.insert(&a.node_id) && !a.blocks.is_empty(),
                "invalid node assignment"
            );
            for b in &a.blocks {
                ensure!(
                    *b < 16 && blocks.insert(*b),
                    "duplicate/out-of-range frequency block"
                );
            }
        }
        ensure!(
            !blocks.is_empty() && nodes.contains(&self.node_id),
            "incomplete frequency assignment or unknown node"
        );
        ensure!(self.science.is_object(), "missing science provenance");
        ensure!(
            ["hardware", "simulator", "replay"].contains(&self.data_origin.as_str()),
            "unknown data origin"
        );
        let selected: BTreeSet<_> = self.selected_blocks.iter().copied().collect();
        ensure!(
            !selected.is_empty()
                && selected.len() == self.selected_blocks.len()
                && selected.iter().all(|b| *b < 16),
            "selected_blocks requires 1..16 unique blocks"
        );
        ensure!(
            blocks == selected,
            "assignments must cover exactly selected_blocks"
        );
        if !self.routes.is_empty() {
            let mut keys = BTreeSet::new();
            for r in &self.routes {
                ensure!(
                    boards.contains(&r.board_id)
                        && r.block_index < 16
                        && r.source_port > 0
                        && r.destination_port > 0
                        && identifier(&r.node_id),
                    "invalid endpoint route"
                );
                ensure!(
                    keys.insert((r.board_id, r.block_index)),
                    "duplicate board endpoint"
                );
                if selected.contains(&r.block_index) {
                    ensure!(
                        self.assignments
                            .iter()
                            .any(|a| a.node_id == r.node_id && a.blocks.contains(&r.block_index)),
                        "same frequency block must converge on assigned node"
                    );
                }
            }
            ensure!(
                keys.len() == self.boards.len() * 16,
                "all sixteen outputs of every board require explicit routes"
            );
        }
        Ok(())
    }
    /// Live hardware must never turn a user supplied boolean into clock qualification.
    pub fn validate_live(&self) -> Result<()> {
        self.validate()?;
        self.validate_sky_time()?;
        ensure!(
            !self.routes.is_empty(),
            "live receiver requires exact endpoint routes"
        );
        ensure!(
            self.boards
                .iter()
                .all(|b| b.protocol_version == 8 && b.core_version == "0x0001003b"),
            "current accepts core3b/SPEC8 only"
        );
        ensure!(self.data_origin != "replay", "replay is offline only");
        if self.data_origin == "hardware" && (self.time_kind == "tai" || (self.boards.len() > 1 && crate::common_pps::Proof::from_contract(&serde_json::to_value(self)?)?.is_none())) {
            // No hardware multi-board qualification authority exists in this release.
            // Keep this closed until the explicit qualification verifier is implemented.
            anyhow::bail!("HARDWARE_COMMON_TIME_UNQUALIFIED: multi-board hardware requires independently qualified common time; simulator labels cannot qualify hardware");
        }
        Ok(())
    }
    pub fn pairs(&self) -> Vec<[u32; 2]> {
        (0..self.inputs.len() as u32)
            .flat_map(|i| (i..self.inputs.len() as u32).map(move |j| [i, j]))
            .collect()
    }
    pub fn bins(&self) -> Vec<u32> {
        let mut bins: Vec<_> = self
            .assignments
            .iter()
            .find(|a| a.node_id == self.node_id)
            .expect("validate first")
            .blocks
            .iter()
            .flat_map(|&b| (u32::from(b) * 256)..(u32::from(b) + 1) * 256)
            .collect();
        bins.sort_by_key(|&b| if b < 2048 { b as i32 } else { b as i32 - 4096 });
        bins
    }
    pub fn normalize_sample0(&self, board: u16, local: u64) -> Result<u64> {
        let b = self
            .boards
            .iter()
            .find(|b| b.board_id == board)
            .ok_or_else(|| anyhow::anyhow!("unapproved board"))?;
        Ok(u64::try_from(
            i128::from(local) - i128::from(decimal(&b.local_anchor_sample0)?)
                + i128::from(decimal(&b.common_anchor_sample0)?),
        )?)
    }
}
