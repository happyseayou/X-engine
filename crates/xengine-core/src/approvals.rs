//! Approval constraints are established before receiving data. Observed execution
//! timestamps are evidence, never an implicit grant to execute an unknown model.
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use xengine_config::node::{decimal, Contract};
use xengine_protocol::T510SpecHeader as Header;

/// Numeric admission data compiled when an approved model history changes.
/// Wire contracts retain decimal strings; the packet path never scans or
/// reparses the accumulated observation history.
#[derive(Clone)]
pub struct PacketApprovals {
    boards: HashMap<u16, PacketApproval>,
}
#[derive(Clone)]
struct PacketApproval {
    version: u16,
    rate: u32,
    binding: [u64; 6],
    configuration_crc32: u32,
    payload_format: u16,
    scale_id: u32,
    scale_mode: u16,
    fft_shift: u16,
    segments: HashMap<u64, (u64, u64, u64)>,
    source: Option<(u64, HashMap<u64, (u64, u64)>)>,
}
impl PacketApprovals {
    pub fn new(c: &Contract, approvals: &[Approval]) -> Result<Self> {
        validate_all(c, approvals)?;
        let mut boards = HashMap::new();
        for a in approvals {
            let board = c
                .boards
                .iter()
                .find(|b| b.board_id == a.board_id)
                .context("board")?;
            let mut segments = HashMap::new();
            for s in &a.segments {
                segments.insert(
                    decimal(&s.segment_id)?,
                    (
                        decimal(&s.revision_id)?,
                        decimal(&s.reference_sample0)?,
                        decimal(&s.valid_until_sample0)?,
                    ),
                );
            }
            let source = if let Some(s) = &a.source {
                let mut intervals = HashMap::new();
                for v in &s.intervals {
                    intervals.insert(
                        decimal(&v.model_id)?,
                        (
                            decimal(&v.reference_sample0)?,
                            decimal(&v.valid_until_sample0)?,
                        ),
                    );
                }
                Some((decimal(&s.source_epoch)?, intervals))
            } else {
                None
            };
            boards.insert(
                a.board_id,
                PacketApproval {
                    version: board.protocol_version,
                    rate: c.sample_rate_hz,
                    binding: [
                        decimal(&a.receive_session_id)?,
                        decimal(&a.time_mapping_id)?,
                        decimal(&a.time_anchor_sample0)?,
                        decimal(&a.time_anchor_tai_seconds)?,
                        decimal(&a.time_anchor_tai_fraction_ns)?,
                        u64::from(a.time_quality) | if source.is_some() { 0x100 } else { 0 },
                    ],
                    configuration_crc32: a.configuration_crc32,
                    payload_format: a.payload_format,
                    scale_id: a.scale_id,
                    scale_mode: a.scale_mode,
                    fft_shift: a.fft_shift,
                    segments,
                    source,
                },
            );
        }
        Ok(Self { boards })
    }
    /// Diagnostic only. The comparator below remains the sole authority.
    pub fn expected_receiver(&self,h:&Header)->Option<(u64,u64,u64)> {
        self.boards.get(&h.board_id)?.segments.get(&h.correction_id).copied()
    }
    pub fn validate_packet(&self, h: &Header) -> Result<()> {
        let a = self.boards.get(&h.board_id).context("unapproved board")?;
        ensure!(
            h.version == a.version && h.spec_sample_rate_hz == a.rate,
            "packet format/rate disagrees with contract"
        );
        let i = h.independent;
        ensure!(
            matches!(h.version,6..=8)
                && h.configuration_crc32 == a.configuration_crc32
                && h.payload_format == a.payload_format
                && h.scale_id == a.scale_id
                && h.scale_mode == a.scale_mode
                && h.fft_shift == a.fft_shift
                && [
                    i.receive_session_id,
                    i.time_mapping_id,
                    i.time_anchor_sample0,
                    i.time_anchor_tai_seconds,
                    i.time_anchor_tai_fraction_ns,
                    i.independent_quality >> 32
                ] == a.binding,
            "unapproved execution identity"
        );
        let &(revision, start, end) = a
            .segments
            .get(&h.correction_id)
            .context("unapproved receiver segment")?;
        ensure!(
            h.model_tag == revision
                && h.model_reference_sample0 == start
                && h.model_valid_until_sample0 == end
                && h.sample0 >= start
                && h.sample0 < end
                && (!h.correction_valid()
                    || (h.effective_sample0 >= start
                        && h.effective_sample0 < end
                        && h.sample0 >= h.effective_sample0)),
            "unapproved receiver execution bounds"
        );
        match &a.source {
            Some((epoch, intervals)) => {
                let &(start, end) = intervals
                    .get(&h.source_model_id)
                    .context("unapproved source segment")?;
                ensure!(
                    h.source_epoch == *epoch
                        && i.source_reference_sample0 == start
                        && i.source_valid_until_sample0 == end
                        && h.sample0 >= start
                        && h.sample0 < end,
                    "unapproved source execution bounds"
                );
            }
            None => ensure!(
                h.source_epoch == 0
                    && h.source_model_id == 0
                    && i.source_reference_sample0 == 0
                    && i.source_valid_until_sample0 == 0
                    && i.independent_quality as u32 == 0,
                "external input has source identity"
            ),
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Segment {
    pub revision_id: String,
    pub segment_id: String,
    pub reference_sample0: String,
    pub valid_until_sample0: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceInterval {
    pub model_id: String,
    pub reference_sample0: String,
    pub valid_until_sample0: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Source {
    pub source_epoch: String,
    pub intervals: Vec<SourceInterval>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Approval {
    pub board_id: u16,
    pub receive_session_id: String,
    pub time_mapping_id: String,
    pub time_anchor_sample0: String,
    pub time_anchor_tai_seconds: String,
    pub time_anchor_tai_fraction_ns: String,
    pub time_quality: u32,
    pub configuration_crc32: u32,
    #[serde(default)]
    pub payload_format: u16,
    pub scale_id: u32,
    pub scale_mode: u16,
    pub fft_shift: u16,
    pub segments: Vec<Segment>,
    pub source: Option<Source>,
}

pub const APPROVAL_PROTOCOL: &str = "delta.v1";

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApprovalTail {
    pub receiver: Segment,
    pub source: Option<SourceInterval>,
}

pub fn approval_tails(approvals: &[Approval]) -> Result<BTreeMap<u16, ApprovalTail>> {
    approvals.iter().map(|a| {
        Ok((a.board_id, ApprovalTail {
            receiver: a.segments.last().context("receiver approval tail missing")?.clone(),
            source: a.source.as_ref().and_then(|s| s.intervals.last()).cloned(),
        }))
    }).collect()
}

pub fn append_delta(
    contract: &Contract,
    current: &[Approval],
    previous: &BTreeMap<u16, ApprovalTail>,
    additions: Vec<Approval>,
    source_batch: bool,
    closed_common: u64,
) -> Result<Vec<Approval>> {
    ensure!(*previous == approval_tails(current)?, "approval tail changed");
    ensure!(additions.len() == current.len(), "one delta per board required");
    let mut staged = current.to_vec();
    let mut seen = std::collections::BTreeSet::new();
    for mut new in additions {
        ensure!(seen.insert(new.board_id), "duplicate board in approval delta");
        let old = staged.iter_mut().find(|a| a.board_id == new.board_id)
            .context("unknown approval board")?;
        let board = contract.boards.iter().find(|b| b.board_id == new.board_id)
            .context("unknown contract board")?;
        let local_closed = u64::try_from(
            i128::from(closed_common) - i128::from(decimal(&board.common_anchor_sample0)?)
                + i128::from(decimal(&board.local_anchor_sample0)?),
        ).unwrap_or(0);
        // Keep the last segment as an identity/continuity fence even when it
        // has already crossed the closed-data watermark.
        let drop = old.segments.partition_point(|s| {
            decimal(&s.valid_until_sample0).is_ok_and(|end| end <= local_closed)
        }).min(old.segments.len() - 1);
        old.segments.drain(..drop);
        ensure!(new.segments.len() == if source_batch { 0 } else { 16 },
            "receiver delta must carry exactly the new batch");
        new.segments.splice(..0, old.segments.iter().cloned());
        match (&mut old.source, &mut new.source) {
            (Some(prior), Some(next)) => {
                ensure!(next.intervals.len() == if source_batch { 16 } else { 0 },
                    "source delta must carry exactly the new batch");
                let drop = prior.intervals.partition_point(|s| {
                    decimal(&s.valid_until_sample0).is_ok_and(|end| end <= local_closed)
                }).min(prior.intervals.len() - 1);
                prior.intervals.drain(..drop);
                next.intervals.splice(..0, prior.intervals.iter().cloned());
            }
            (None, None) => ensure!(!source_batch, "source delta requires source identity"),
            _ => anyhow::bail!("approval source binding changed"),
        }
        old.extend(new, contract)?;
    }
    Ok(staged)
}

impl Approval {
    pub fn validate(&self, c: &Contract) -> Result<()> {
        let board = c.boards.iter().find(|b| b.board_id == self.board_id)
            .context("approval board is not in contract")?;
        xengine_protocol::spec_payload_size(board.protocol_version, self.payload_format, self.scale_mode)
            .context("invalid approved SPEC format/scale mode")?;
        ensure!(
            decimal(&self.receive_session_id)? > 0 && decimal(&self.time_mapping_id)? > 0,
            "approval identity is zero"
        );
        decimal(&self.time_anchor_sample0)?;
        decimal(&self.time_anchor_tai_seconds)?;
        ensure!(
            decimal(&self.time_anchor_tai_fraction_ns)? < 1_000_000_000,
            "time fraction"
        );
        ensure!(
            match self.time_quality {
                1 => c.time_kind == "tai",
                2 => c.time_kind == "simulated",
                4 => c.time_kind == "relative",
                _ => false,
            },
            "time quality disagrees with contract"
        );
        ensure!(
            !self.segments.is_empty() && self.segments.len() <= 16384,
            "bounded nonempty receiver approval required"
        );
        let mut prior = None;
        let mut prior_id = 0;
        for s in &self.segments {
            let a = decimal(&s.reference_sample0)?;
            let b = decimal(&s.valid_until_sample0)?;
            let id = decimal(&s.segment_id)?;
            ensure!(
                a < b
                    && id > prior_id
                    && decimal(&s.revision_id)? > 0
                    && prior.is_none_or(|p| p == a),
                "nonconsecutive receiver approval"
            );
            prior = Some(b);
            prior_id = id;
        }
        if let Some(s) = &self.source {
            ensure!(
                decimal(&s.source_epoch)? > 0
                    && !s.intervals.is_empty()
                    && s.intervals.len() <= 16384,
                "source approval required"
            );
            let mut end = None;
            let mut id = 0;
            for v in &s.intervals {
                let a = decimal(&v.reference_sample0)?;
                let b = decimal(&v.valid_until_sample0)?;
                let n = decimal(&v.model_id)?;
                ensure!(
                    a < b && n > id && end.is_none_or(|e| e == a),
                    "nonconsecutive source approval"
                );
                end = Some(b);
                id = n;
            }
        }
        Ok(())
    }
    pub fn matches(&self, h: &Header) -> bool {
        let i = h.independent;
        if h.board_id != self.board_id
            || !matches!(h.version,6..=8)
            || h.configuration_crc32 != self.configuration_crc32
            || h.payload_format != self.payload_format
            || h.scale_id != self.scale_id
            || h.scale_mode != self.scale_mode
            || h.fft_shift != self.fft_shift
        {
            return false;
        }
        let eq = |s: &str, n: u64| decimal(s).ok() == Some(n);
        if !eq(&self.receive_session_id, i.receive_session_id)
            || !eq(&self.time_mapping_id, i.time_mapping_id)
            || !eq(&self.time_anchor_sample0, i.time_anchor_sample0)
            || !eq(&self.time_anchor_tai_seconds, i.time_anchor_tai_seconds)
            || !eq(
                &self.time_anchor_tai_fraction_ns,
                i.time_anchor_tai_fraction_ns,
            )
            || i.independent_quality >> 32
                != u64::from(self.time_quality) | (if self.source.is_some() { 0x100 } else { 0 })
        {
            return false;
        }
        if !self.segments.iter().any(|s| {
            eq(&s.revision_id, h.model_tag)
                && eq(&s.segment_id, h.correction_id)
                && eq(&s.reference_sample0, h.model_reference_sample0)
                && eq(&s.valid_until_sample0, h.model_valid_until_sample0)
                && h.sample0 >= h.model_reference_sample0
                && h.sample0 < h.model_valid_until_sample0
        }) {
            return false;
        }
        if h.correction_valid()
            && !(h.effective_sample0 >= h.model_reference_sample0
                && h.effective_sample0 < h.model_valid_until_sample0
                && h.sample0 >= h.effective_sample0)
        {
            return false;
        }
        match &self.source {
            None => {
                h.source_epoch == 0
                    && h.source_model_id == 0
                    && i.source_reference_sample0 == 0
                    && i.source_valid_until_sample0 == 0
                    && i.independent_quality as u32 == 0
            }
            Some(s) => {
                eq(&s.source_epoch, h.source_epoch)
                    && s.intervals.iter().any(|v| {
                        eq(&v.model_id, h.source_model_id)
                            && eq(&v.reference_sample0, i.source_reference_sample0)
                            && eq(&v.valid_until_sample0, i.source_valid_until_sample0)
                            && h.sample0 >= i.source_reference_sample0
                            && h.sample0 < i.source_valid_until_sample0
                    })
            }
        }
    }
    pub fn extend(&mut self, next: Self, c: &Contract) -> Result<()> {
        next.validate(c)?;
        let mut base = self.clone();
        base.segments = next.segments.clone();
        if let (Some(old), Some(new)) = (&self.source, &next.source) {
            ensure!(
                old.source_epoch == new.source_epoch && new.intervals.starts_with(&old.intervals),
                "source approval cannot rewrite history"
            );
            base.source = next.source.clone();
        }
        ensure!(
            base == next && next.segments.starts_with(&self.segments),
            "approval cannot change identity or historical segments"
        );
        *self = next;
        Ok(())
    }
}
pub fn validate_all(c: &Contract, approvals: &[Approval]) -> Result<()> {
    ensure!(
        approvals.len() == c.boards.len(),
        "one approval per board required"
    );
    let mut seen = std::collections::BTreeSet::new();
    for a in approvals {
        ensure!(seen.insert(a.board_id), "duplicate approval board");
        a.validate(c)?;
    }
    Ok(())
}
pub fn validate_packet(c: &Contract, approvals: &[Approval], h: &Header) -> Result<()> {
    let b = c
        .boards
        .iter()
        .find(|b| b.board_id == h.board_id)
        .context("unapproved board")?;
    ensure!(
        h.version == b.protocol_version && h.spec_sample_rate_hz == c.sample_rate_hz,
        "packet format/rate disagrees with contract"
    );
    ensure!(
        approvals.iter().any(|a| a.matches(h)),
        "unapproved execution identity"
    );
    Ok(())
}
