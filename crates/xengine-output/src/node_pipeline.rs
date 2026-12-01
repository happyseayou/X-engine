//! Single-node selected-integration recording, shared by replay and live adapters.
use crate::observation::{Row, Writer};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};
use xengine_config::node::{decimal, Contract};
use xengine_core::node::{Frame, INVALID, MISSING};
use xengine_protocol::{CorrectionIdentity, T510SpecHeader};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ValidRun {
    pub first_sample0: String,
    pub spectra: u64,
    pub block: u16,
    pub valid_inputs: Vec<u8>,
    pub flags: Vec<u32>,
    /// In contract board order, with each board's own identity and local times.
    pub contexts: Vec<Option<CorrectionIdentity>>,
}

pub fn spectra_between(origin: u64, start: u64, end: u64, stride: u64) -> u64 {
    if end <= start {
        return 0;
    }
    let offset = (origin % stride + stride - start % stride) % stride;
    if offset >= end - start {
        0
    } else {
        1 + (end - start - 1 - offset) / stride
    }
}

/// The callback operates on one 256-bin block and all inputs. A different
/// validity mask for another block therefore never contaminates this count.
pub struct Recorder {
    contract: Contract,
    writer: Writer,
    bins: Vec<u32>,
    pairs: Vec<[u32; 2]>,
    row: Row,
    runs: BTreeMap<u16, Vec<ValidRun>>,
    batch: Vec<Frame>,
    batch_capacity: usize,
    origin: u64,
    stride: u64,
    last: Option<u64>,
    closed: bool,
}
impl Recorder {
    pub fn new(root: &Path, contract: Contract, batch_capacity: usize) -> Result<Self> {
        contract.validate()?;
        ensure!(
            (1..=512).contains(&batch_capacity),
            "bounded GPU batch required"
        );
        let origin = decimal(
            contract.science["spectrum_origin_sample0"]
                .as_str()
                .context("spectrum origin")?,
        )?;
        let start = decimal(&contract.start_sample0)?;
        let end = decimal(&contract.end_sample0)?;
        let width = u64::from(contract.dump_ms) * 320000;
        let bins = contract.bins();
        let pairs = contract.pairs();
        let cells = bins.len() * pairs.len();
        let writer = Writer::create(root, contract.clone())?;
        let stride = if contract.sample_rate_hz == 320_000_000 {
            4096
        } else {
            8192
        };
        Ok(Self {
            contract,
            writer,
            bins,
            pairs,
            row: Row {
                start,
                end: end.min(start.checked_add(width).context("time overflow")?),
                dump_index: 0,
                sum: vec![0; cells * 2],
                count: vec![0; cells],
                flags: vec![0; cells],
                provenance: json!({}),
            },
            runs: BTreeMap::new(),
            batch: Vec::new(),
            batch_capacity,
            origin,
            stride,
            last: None,
            closed: false,
        })
    }
    pub fn event(&mut self, value: &serde_json::Value) -> Result<()> {
        self.writer.event(value)
    }
    pub fn ingest<F>(&mut self, frames: Vec<Frame>, compute: &mut F) -> Result<()>
    where
        F: FnMut(&[i16], &[u8], usize) -> Result<(Vec<i64>, Vec<u64>)>,
    {
        for frame in frames {
            ensure!(
                !self.closed
                    && frame.sample0 >= self.row.start
                    && frame.sample0 < decimal(&self.contract.end_sample0)?
                    && frame.sample0 % self.stride == self.origin % self.stride,
                "frame outside qualified grid"
            );
            ensure!(
                self.last.is_none_or(|last| frame.sample0 > last),
                "nonmonotonic assembled frame"
            );
            while frame.sample0 >= self.row.end {
                self.flush(compute)?;
                self.commit()?;
            }
            ensure!(
                frame.blocks.len() == self.bins.len() / 256,
                "node block count"
            );
            for (block, bins) in frame.blocks.iter().zip(self.bins.chunks(256)) {
                ensure!(
                    u32::from(block.block) == bins[0] / 256
                        && block.iq.len() == 256 * self.contract.inputs.len() * 2
                        && block.valid.len() == self.contract.inputs.len()
                        && block.flags.len() == self.contract.inputs.len()
                        && block.contexts.len() == self.contract.boards.len(),
                    "assembled block dimensions/order"
                );
            }
            self.last = Some(frame.sample0);
            self.batch.push(frame);
            if self.batch.len() == self.batch_capacity {
                self.flush(compute)?;
            }
        }
        Ok(())
    }
    fn flush<F>(&mut self, compute: &mut F) -> Result<()>
    where
        F: FnMut(&[i16], &[u8], usize) -> Result<(Vec<i64>, Vec<u64>)>,
    {
        if self.batch.is_empty() {
            return Ok(());
        }
        let n = self.contract.inputs.len();
        let block_cells = 256 * self.pairs.len();
        for bi in 0..self.bins.len() / 256 {
            let mut iq = Vec::with_capacity(self.batch.len() * 256 * n * 2);
            let mut valid = Vec::with_capacity(self.batch.len() * n);
            for frame in &self.batch {
                iq.extend_from_slice(&frame.blocks[bi].iq);
                valid.extend_from_slice(&frame.blocks[bi].valid);
            }
            let (sum, count) = compute(&iq, &valid, self.batch.len())?;
            ensure!(
                sum.len() == block_cells * 2 && count.len() == block_cells,
                "compute result dimensions"
            );
            for k in 0..block_cells {
                let dst = bi * block_cells + k;
                self.row.sum[2 * dst] = self.row.sum[2 * dst]
                    .checked_add(sum[2 * k])
                    .context("sum overflow")?;
                self.row.sum[2 * dst + 1] = self.row.sum[2 * dst + 1]
                    .checked_add(sum[2 * k + 1])
                    .context("sum overflow")?;
                self.row.count[dst] = self.row.count[dst]
                    .checked_add(count[k])
                    .context("count overflow")?;
            }
            for frame in &self.batch {
                let block = &frame.blocks[bi];
                for (p, &[a, b]) in self.pairs.iter().enumerate() {
                    let flags = block.flags[a as usize] | block.flags[b as usize];
                    for ch in 0..256 {
                        self.row.flags[bi * block_cells + ch * self.pairs.len() + p] |= flags;
                    }
                }
                let contexts = block
                    .contexts
                    .iter()
                    .map(|h| {
                        h.as_ref()
                            .map(|h| T510SpecHeader::decode(h).map(|h| h.correction_identity()))
                            .transpose()
                    })
                    .collect::<std::result::Result<Vec<_>, _>>()?;
                let runs = self.runs.entry(block.block).or_default();
                if let Some(last) = runs.last_mut().filter(|r| {
                    decimal(&r.first_sample0).unwrap() + r.spectra * self.stride == frame.sample0
                        && r.valid_inputs == block.valid
                        && r.flags == block.flags
                        && r.contexts == contexts
                }) {
                    last.spectra += 1;
                } else {
                    runs.push(ValidRun {
                        first_sample0: frame.sample0.to_string(),
                        spectra: 1,
                        block: block.block,
                        valid_inputs: block.valid.clone(),
                        flags: block.flags.clone(),
                        contexts,
                    });
                }
            }
        }
        self.batch.clear();
        Ok(())
    }
    fn commit(&mut self) -> Result<()> {
        let expected = spectra_between(self.origin, self.row.start, self.row.end, self.stride);
        for (bi, bins) in self.bins.chunks(256).enumerate() {
            let represented: u64 = self
                .runs
                .get(&((bins[0] / 256) as u16))
                .map(|runs| runs.iter().map(|r| r.spectra).sum())
                .unwrap_or(0);
            ensure!(represented <= expected, "too many spectrum times");
            if represented < expected {
                for f in &mut self.row.flags
                    [bi * 256 * self.pairs.len()..(bi + 1) * 256 * self.pairs.len()]
                {
                    *f |= MISSING;
                }
            }
        }
        self.row.provenance = json!({"schema":"xengine.valid-runs.v1","spectrum_origin_sample0":self.origin.to_string(),
            "stride":self.stride,"expected_spectra":expected,"valid_runs":self.runs.values().flatten().collect::<Vec<_>>()});
        validate_coverage(&self.contract, &self.row)?;
        self.writer.append(&self.row)?;
        self.row.start = self.row.end;
        let end = decimal(&self.contract.end_sample0)?;
        if self.row.start == end {
            self.closed = true;
            return Ok(());
        }
        self.row.end = end.min(
            self.row
                .start
                .checked_add(u64::from(self.contract.dump_ms) * 320000)
                .context("time overflow")?,
        );
        self.row.dump_index += 1;
        self.row.sum.fill(0);
        self.row.count.fill(0);
        self.row.flags.fill(0);
        self.runs.clear();
        Ok(())
    }
    /// Draining is decided by the receiver/control adapter. No inference from
    /// wall-clock arrival time, and no missing IQ is fabricated at the tail.
    pub fn finish<F>(mut self, cutoff: u64, reason: &str, compute: &mut F) -> Result<PathBuf>
    where
        F: FnMut(&[i16], &[u8], usize) -> Result<(Vec<i64>, Vec<u64>)>,
    {
        ensure!(
            cutoff >= self.row.start
                && cutoff <= decimal(&self.contract.end_sample0)?
                && self.last.is_none_or(|t| t < cutoff),
            "invalid drained cutoff"
        );
        self.flush(compute)?;
        while !self.closed && self.row.start < cutoff {
            self.row.end = self.row.end.min(cutoff);
            self.commit()?;
        }
        self.writer.seal(reason)
    }
}

/// Recompute every pair's effective coverage from the saved input masks and
/// exact data-time runs. This is independent of the GPU's reported counts.
pub fn validate_coverage(c: &Contract, row: &Row) -> Result<()> {
    ensure!(
        row.provenance["schema"] == "xengine.valid-runs.v1",
        "unknown valid-time schema"
    );
    let origin = decimal(
        c.science["spectrum_origin_sample0"]
            .as_str()
            .context("spectrum origin")?,
    )?;
    let stride = if c.sample_rate_hz == 320_000_000 {
        4096
    } else {
        8192
    };
    ensure!(
        row.provenance["spectrum_origin_sample0"] == origin.to_string()
            && row.provenance["stride"] == stride,
        "valid-time grid mismatch"
    );
    let expected = spectra_between(origin, row.start, row.end, stride);
    ensure!(
        row.provenance["expected_spectra"] == expected,
        "expected time count mismatch"
    );
    let runs: Vec<ValidRun> = serde_json::from_value(row.provenance["valid_runs"].clone())?;
    let pairs = c.pairs();
    let bins = c.bins();
    let mut totals = BTreeMap::<u16, Vec<u64>>::new();
    let mut quality = BTreeMap::<u16, Vec<u32>>::new();
    let mut represented = BTreeMap::<u16, u64>::new();
    let mut ends = BTreeMap::new();
    for run in runs {
        let start = decimal(&run.first_sample0)?;
        let end = start
            .checked_add(run.spectra.checked_mul(stride).context("run overflow")?)
            .context("run overflow")?;
        ensure!(
            run.spectra > 0
                && start >= row.start
                && start < row.end
                && end - stride < row.end
                && start % stride == origin % stride,
            "run outside product/grid"
        );
        ensure!(
            bins.iter().any(|b| *b / 256 == u32::from(run.block))
                && run.valid_inputs.len() == c.inputs.len()
                && run.flags.len() == c.inputs.len()
                && run.contexts.len() == c.boards.len(),
            "run dimensions/ownership"
        );
        ensure!(
            ends.get(&run.block)
                .is_none_or(|&previous| start >= previous),
            "overlapping valid-time runs"
        );
        ends.insert(run.block, end);
        for (i, &valid) in run.valid_inputs.iter().enumerate() {
            ensure!(
                valid <= 1
                    && (valid != 0 || run.flags[i] != 0)
                    && (valid == 0 || run.flags[i] & (MISSING | INVALID) == 0),
                "invalid input mask"
            );
            if valid != 0 {
                let bi = c
                    .boards
                    .iter()
                    .position(|b| b.board_id == c.inputs[i].board_id)
                    .unwrap();
                ensure!(
                    run.contexts[bi].is_some(),
                    "valid input lacks board context"
                );
            }
        }
        let count = totals
            .entry(run.block)
            .or_insert_with(|| vec![0; pairs.len()]);
        let flags = quality
            .entry(run.block)
            .or_insert_with(|| vec![0; pairs.len()]);
        *represented.entry(run.block).or_default() += run.spectra;
        for (p, &[a, b]) in pairs.iter().enumerate() {
            flags[p] |= run.flags[a as usize] | run.flags[b as usize];
            if run.valid_inputs[a as usize] != 0 && run.valid_inputs[b as usize] != 0 {
                count[p] += run.spectra;
            }
        }
    }
    for (bi, b) in bins.iter().enumerate() {
        for p in 0..pairs.len() {
            let block = (*b / 256) as u16;
            let valid_count = totals.get(&block).map(|v| v[p]).unwrap_or(0);
            let flags = quality.get(&block).map(|v| v[p]).unwrap_or(0)
                | if represented.get(&block).copied().unwrap_or(0) < expected {
                    MISSING
                } else {
                    0
                };
            ensure!(
                row.count[bi * pairs.len() + p] == valid_count,
                "GPU count differs from saved valid times"
            );
            ensure!(
                row.flags[bi * pairs.len() + p] == flags,
                "quality differs from saved valid times"
            );
        }
    }
    Ok(())
}
