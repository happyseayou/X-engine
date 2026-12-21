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
pub struct OutputScale {
    #[serde(default, skip_serializing_if = "is_iq16")]
    pub payload_format: u16,
    pub scale_id: u32,
    pub scale_mode: u16,
    pub fft_shift: u16,
}

impl From<&T510SpecHeader> for OutputScale {
    fn from(h: &T510SpecHeader) -> Self {
        Self {
            payload_format: h.payload_format,
            scale_id: h.scale_id,
            scale_mode: h.scale_mode,
            fft_shift: h.fft_shift,
        }
    }
}

fn is_iq16(format: &u16) -> bool {
    *format == xengine_protocol::PAYLOAD_FORMAT_IQ16
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ValidRun {
    pub first_sample0: String,
    pub spectra: u64,
    pub block: u16,
    pub valid_inputs: Vec<u8>,
    pub flags: Vec<u32>,
    /// In contract board order, with each board's own identity and local times.
    pub contexts: Vec<Option<CorrectionIdentity>>,
    /// Actual packet output scales in the same board order. An empty vector is
    /// accepted only when reading older files, never filled from an approval.
    #[serde(default)]
    pub output_scales: Vec<Option<OutputScale>>,
    /// Original SPEC correction flags in board order. Empty only in historical
    /// files; a quality policy must never infer these from the reduced masks.
    #[serde(default)]
    pub packet_correction_flags: Vec<Option<u32>>,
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
    writer: Option<Writer>,
    emitted: Vec<Row>,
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
    mapped_pending: bool,
    mapped_flags: Vec<u32>,
}
impl Recorder {
    pub fn new(root: &Path, contract: Contract, batch_capacity: usize) -> Result<Self> {
        Self::create(Some(root), contract, batch_capacity)
    }
    pub fn live(contract: Contract, batch_capacity: usize) -> Result<Self> {
        Self::create(None, contract, batch_capacity)
    }
    fn create(root: Option<&Path>, mut contract: Contract, batch_capacity: usize) -> Result<Self> {
        contract.validate()?;
        if contract.integration_spectra.is_some() {contract.science["integration_revision"]=contract.science.get("integration_revision").cloned().unwrap_or(json!("0"));contract.science["close_reason"]=json!("complete");}
        ensure!(
            (1..=4096).contains(&batch_capacity),
            "bounded GPU batch required"
        );
        let origin = decimal(
            contract.science["spectrum_origin_sample0"]
                .as_str()
                .context("spectrum origin")?,
        )?;
        let start = decimal(&contract.start_sample0)?;
        let end = decimal(&contract.end_sample0)?;
        let width = contract.integration_ticks()?;
        let bins = contract.bins();
        let pairs = contract.pairs();
        let cells = bins.len() * pairs.len();
        let writer = root
            .map(|root| Writer::create(root, contract.clone()))
            .transpose()?;
        let stride = if contract.sample_rate_hz == 320_000_000 {
            4096
        } else {
            8192
        };
        Ok(Self {
            mapped_flags: vec![0; bins.len() / 256 * contract.inputs.len()],
            contract,
            writer,
            emitted: Vec::new(),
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
            mapped_pending: false,
        })
    }
    pub fn event(&mut self, value: &serde_json::Value) -> Result<()> {
        if let Some(writer) = &mut self.writer {
            writer.event(value)?;
        }
        Ok(())
    }
    pub fn interval_start(&self) -> u64 { self.row.start }
    pub fn integration_spectra(&self) -> Result<Option<u64>> { self.contract.integration_frames() }
    pub fn cut_at(&mut self, cutoff:u64, reason:&str) -> Result<()> {
        ensure!(cutoff>self.row.start && cutoff<=self.row.end && self.last.is_none_or(|t| cutoff>t),"cutoff precedes processed data");
        self.row.end=cutoff;
        self.contract.science["close_reason"]=json!(reason);
        Ok(())
    }
    pub fn reconfigure(&mut self, spectra:u64, revision:u64) -> Result<()> {
        ensure!(!self.mapped_pending && self.batch.is_empty() && self.row.count.iter().all(|n|*n==0),"integration change requires an empty boundary");
        self.contract.integration_spectra=Some(spectra.to_string());
        self.contract.integration_frames()?;
        self.contract.science["integration_revision"]=json!(revision.to_string());
        self.row.end=decimal(&self.contract.end_sample0)?.min(self.row.start.checked_add(self.contract.integration_ticks()?).context("window overflow")?);
        Ok(())
    }
    /// Bound a direct mapped batch to one integration interval. The live
    /// adapter supplies metadata and GPU sums without constructing CPU IQ frames.
    pub fn mapped_batch_limit(&mut self, first: u64, maximum: usize) -> Result<usize> {
        ensure!(
            self.batch.is_empty() && !self.closed,
            "mixed/closed integration path"
        );
        ensure!(
            first >= self.row.start
                && first < decimal(&self.contract.end_sample0)?
                && first % self.stride == self.origin % self.stride
                && self.last.is_none_or(|t| first > t),
            "mapped batch outside monotonic spectrum grid"
        );
        while first >= self.row.end {
            self.commit()?;
        }
        Ok(maximum.min(spectra_between(self.origin, first, self.row.end, self.stride) as usize))
    }
    /// Exact sums and constant-context valid runs from mapped GPU consumption.
    /// Coverage is independently recomputed by commit(), as for replay output.
    pub fn ingest_mapped_metadata(
        &mut self,
        first: u64,
        spectra: usize,
        runs: Vec<ValidRun>,
    ) -> Result<()> {
        ensure!(
            spectra > 0 && self.mapped_batch_limit(first, spectra)? == spectra,
            "mapped batch crosses integration boundary"
        );
        ensure!(
            runs.len() == self.bins.len() / 256,
            "mapped result dimensions"
        );
        for (bi, run) in runs.into_iter().enumerate() {
            ensure!(
                u32::from(run.block) == self.bins[bi * 256] / 256
                    && decimal(&run.first_sample0)? == first
                    && run.spectra == spectra as u64
                    && run.valid_inputs.len() == self.contract.inputs.len()
                    && run.flags.len() == self.contract.inputs.len()
                    && run.contexts.len() == self.contract.boards.len()
                    && run.output_scales.len() == self.contract.boards.len(),
                "mapped provenance shape"
            );
            // Reduce input flags across all fragments first. Expanding every
            // sparse loss to 256 channels here makes the cost scale with gaps.
            let start = bi * run.flags.len();
            for (dst, flag) in self.mapped_flags[start..].iter_mut().zip(&run.flags) {
                *dst |= flag;
            }
            let saved = self.runs.entry(run.block).or_default();
            if let Some(last) = saved.last_mut().filter(|last| {
                decimal(&last.first_sample0).unwrap() + last.spectra * self.stride == first
                    && last.valid_inputs == run.valid_inputs
                    && last.flags == run.flags
                    && last.contexts == run.contexts
                    && last.output_scales == run.output_scales
                    && last.packet_correction_flags == run.packet_correction_flags
            }) {
                last.spectra += run.spectra;
            } else {
                saved.push(run);
            }
        }
        self.mapped_pending = true;
        self.last = Some(
            first
                .checked_add((spectra as u64 - 1) * self.stride)
                .context("mapped time overflow")?,
        );
        Ok(())
    }
    pub fn mapped_interval_end(&self) -> u64 {
        self.row.end
    }
    pub fn set_mapped_products(&mut self, sum: &[i64], count: &[u64]) -> Result<()> {
        ensure!(
            self.mapped_pending
                && sum.len() == self.row.sum.len()
                && count.len() == self.row.count.len(),
            "mapped integrated product shape/state"
        );
        self.row.sum.copy_from_slice(sum);
        self.row.count.copy_from_slice(count);
        self.mapped_pending = false;
        Ok(())
    }
    pub fn advance_mapped(&mut self, cutoff: u64) -> Result<()> {
        ensure!(self.batch.is_empty(), "mixed mapped/CPU integration path");
        while !self.closed && self.row.end <= cutoff {
            self.commit()?;
        }
        Ok(())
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
            // Input quality flags OR across time. Reduce them before expanding
            // to channels/pairs; doing that expansion for every spectrum costs
            // billions of identical OR operations per second at full bandwidth.
            let mut input_flags = vec![0u32; n];
            for frame in &self.batch {
                let block = &frame.blocks[bi];
                for (combined, flags) in input_flags.iter_mut().zip(&block.flags) {
                    *combined |= flags;
                }
                let headers = &block.contexts;
                let contexts: Vec<_> = headers
                    .iter()
                    .map(|h| h.as_ref().map(T510SpecHeader::correction_identity))
                    .collect();
                let output_scales: Vec<_> = headers
                    .iter()
                    .map(|h| h.as_ref().map(OutputScale::from))
                    .collect();
                let runs = self.runs.entry(block.block).or_default();
                let packet_correction_flags: Vec<_> = headers
                    .iter()
                    .map(|h| h.as_ref().map(|h| h.correction_flags))
                    .collect();
                if let Some(last) = runs.last_mut().filter(|r| {
                    decimal(&r.first_sample0).unwrap() + r.spectra * self.stride == frame.sample0
                        && r.valid_inputs == block.valid
                        && r.flags == block.flags
                        && r.contexts == contexts
                        && r.output_scales == output_scales
                        && r.packet_correction_flags == packet_correction_flags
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
                        output_scales,
                        packet_correction_flags,
                    });
                }
            }
            for (p, &[a, b]) in self.pairs.iter().enumerate() {
                let flags = input_flags[a as usize] | input_flags[b as usize];
                if flags != 0 {
                    for ch in 0..256 {
                        self.row.flags[bi * block_cells + ch * self.pairs.len() + p] |= flags;
                    }
                }
            }
        }
        self.batch.clear();
        Ok(())
    }
    fn commit(&mut self) -> Result<()> {
        ensure!(
            !self.mapped_pending,
            "mapped GPU integration must finish before commit"
        );
        let expected = spectra_between(self.origin, self.row.start, self.row.end, self.stride);
        for (bi, bins) in self.bins.chunks(256).enumerate() {
            let represented: u64 = self
                .runs
                .get(&((bins[0] / 256) as u16))
                .map(|runs| runs.iter().map(|r| r.spectra).sum())
                .unwrap_or(0);
            ensure!(represented <= expected, "too many spectrum times");
            let n = self.contract.inputs.len();
            let flags = &self.mapped_flags[bi * n..(bi + 1) * n];
            if flags.iter().any(|&f| f != 0) {
                let width = self.pairs.len();
                for channel in self.row.flags[bi * 256 * width..(bi + 1) * 256 * width]
                    .chunks_exact_mut(width)
                {
                    for (dst, &[a, b]) in channel.iter_mut().zip(&self.pairs) {
                        *dst |= flags[a as usize] | flags[b as usize];
                    }
                }
            }
            if represented < expected {
                for f in &mut self.row.flags
                    [bi * 256 * self.pairs.len()..(bi + 1) * 256 * self.pairs.len()]
                {
                    *f |= MISSING;
                }
            }
        }
        if self.contract.integration_frames()?.is_some_and(|n| expected<n) && self.contract.science["close_reason"]=="complete" {self.contract.science["close_reason"]=json!("stopped");}
        self.row.provenance = json!({"schema":"xengine.valid-runs.v1","spectrum_origin_sample0":self.origin.to_string(),
            "stride":self.stride,"expected_spectra":expected,"integration_spectra":self.contract.integration_spectra,"integration_revision":self.contract.science["integration_revision"],"close_reason":self.contract.science["close_reason"],"valid_runs":self.runs.values().flatten().collect::<Vec<_>>()});
        validate_coverage(&self.contract, &self.row)?;
        if let Some(writer) = &mut self.writer {
            writer.append(&self.row)?;
        } else {
            ensure!(
                self.emitted.len() < 128,
                "live product queue exhausted; consumer must drain"
            );
            self.emitted.push(self.row.clone());
        }
        self.row.start = self.row.end;
        let end = decimal(&self.contract.end_sample0)?;
        if self.row.start == end {
            self.closed = true;
            return Ok(());
        }
        self.row.end = end.min(
            self.row
                .start
                .checked_add(self.contract.integration_ticks()?)
                .context("time overflow")?,
        );
        self.row.dump_index += 1;
        self.row.sum.fill(0);
        self.row.count.fill(0);
        self.row.flags.fill(0);
        self.mapped_flags.fill(0);
        self.runs.clear();
        self.contract.science["close_reason"]=json!("complete");
        Ok(())
    }
    pub fn take_products(&mut self) -> Vec<Row> {
        std::mem::take(&mut self.emitted)
    }
    pub fn advance<F>(&mut self, cutoff: u64, compute: &mut F) -> Result<()>
    where
        F: FnMut(&[i16], &[u8], usize) -> Result<(Vec<i64>, Vec<u64>)>,
    {
        self.flush(compute)?;
        while !self.closed && self.row.end <= cutoff {
            self.commit()?;
        }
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
        self.writer
            .context("live integrator has no file")?
            .seal(reason)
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
    let run_count = runs.len();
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
            run.packet_correction_flags.is_empty()
                || (run.packet_correction_flags.len() == c.boards.len()
                    && run
                        .packet_correction_flags
                        .iter()
                        .zip(&run.contexts)
                        .all(|(flags, context)| flags.is_some() == context.is_some())),
            "actual packet flag dimensions/presence differ from board contexts"
        );
        ensure!(
            run.output_scales.is_empty()
                || (run.output_scales.len() == c.boards.len()
                    && run
                        .output_scales
                        .iter()
                        .zip(&run.contexts)
                        .all(|(scale, context)| scale.is_some() == context.is_some())),
            "actual output scale dimensions/presence differ from board contexts"
        );
        for (scale, board) in run.output_scales.iter().zip(&c.boards) {
            if let Some(s) = scale {
                xengine_protocol::spec_payload_size(board.protocol_version, s.payload_format, s.scale_mode)?;
            }
        }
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
    for (bi, channels) in bins.chunks(256).enumerate() {
        // One datagram carries the same time/quality mask for its 256 bins.
        // Reconstruct each baseline once per block, then still compare every
        // count and flag. Avoid three tree lookups for every scalar cell.
        let block=(channels[0]/256) as u16;
        let totals=totals.get(&block);
        let quality=quality.get(&block);
        let missing=if represented.get(&block).copied().unwrap_or(0)<expected {MISSING} else {0};
        let expected_counts=(0..pairs.len()).map(|p|totals.map(|v|v[p]).unwrap_or(0)).collect::<Vec<_>>();
        let expected_flags=(0..pairs.len()).map(|p|quality.map(|v|v[p]).unwrap_or(0)|missing).collect::<Vec<_>>();
        let start=bi*256*pairs.len();let end=start+channels.len()*pairs.len();
        for (channel, counts) in row.count[start..end].chunks_exact(pairs.len()).enumerate() {
            if counts != expected_counts {
                let pair = counts.iter().zip(&expected_counts).position(|(actual, expected)| actual != expected).expect("unequal counts have a differing cell");
                anyhow::bail!(
                    "GPU count differs from saved valid times: window_start={} window_end={} bin={} pair={:?} expected={} actual={} integration_spectra={:?} valid_runs={}",
                    row.start, row.end, channels[channel], pairs[pair], expected_counts[pair],
                    counts[pair], c.integration_spectra, run_count
                );
            }
        }
        for flags in row.flags[start..end].chunks_exact(pairs.len()) {
            ensure!(flags==expected_flags,"quality differs from saved valid times");
        }
    }
    Ok(())
}
