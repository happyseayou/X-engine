//! Frequency-owned, board-aware assembly. No peer control and no geometric rotation.
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use xengine_config::node::{decimal, Contract};
use xengine_protocol::{T510SpecHeader as Header, PAYLOAD_BYTES};

pub const MISSING: u32 = 1;
pub const INVALID: u32 = 2;
pub const DUPLICATE: u32 = 4;
pub const LATE: u32 = 8;
pub const FIR_SATURATION: u32 = 16;
pub const FFT_OVERFLOW: u32 = 32;
pub const QUANT_CLIP: u32 = 64;

pub fn input_flags(h: &Header, lane: u8) -> u32 {
    let [fir, fft, clip] = h.quality_masks();
    let bit = 1 << lane;
    u32::from(!h.correction_valid()) * INVALID
        | u32::from(fir & bit != 0) * FIR_SATURATION
        | u32::from(fft & bit != 0) * FFT_OVERFLOW
        | u32::from(clip & bit != 0) * QUANT_CLIP
}

/// An approved board context, encoded with the official wire encoder so every
/// 64-bit identity survives JSON/browser transport exactly. Bounds use common
/// sample0, while the header's model bounds retain the board-local time base.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApprovedContext {
    pub board_id: u16,
    pub start_sample0: String,
    pub end_sample0: String,
    pub header: Vec<u8>,
}
impl ApprovedContext {
    fn matches(&self, h: &Header, t: u64) -> Result<bool> {
        let expected = Header::decode(&self.header)?;
        Ok(self.board_id == h.board_id
            && decimal(&self.start_sample0)? <= t
            && t < decimal(&self.end_sample0)?
            && expected.contract() == h.contract()
            && expected.correction_identity() == h.correction_identity())
    }
}

#[derive(Default, Debug, Serialize)]
pub struct Counters {
    pub accepted: u64,
    pub duplicates: u64,
    pub late: u64,
    pub invalid: u64,
    pub missing_blocks: u64,
}
#[derive(Clone)]
struct Packet {
    header: Header,
    payload: Vec<u8>,
    duplicate: bool,
}

/// One frequency block, all globally mapped inputs. Validity is per input;
/// a missing board never erases other boards' self/cross products.
pub struct Block {
    pub block: u16,
    /// [256 channels, N inputs, real/imaginary].
    pub iq: Vec<i16>,
    pub valid: Vec<u8>,
    pub flags: Vec<u32>,
    pub contexts: Vec<Option<Header>>,
}
pub struct Frame {
    pub sample0: u64,
    pub blocks: Vec<Block>,
}

pub struct Assembler {
    contract: Contract,
    contexts: Vec<ApprovedContext>,
    bindings: BTreeMap<u16, (xengine_protocol::StreamContract, u64, [u64; 5])>,
    pending: BTreeMap<u64, BTreeMap<(u16, u16), Packet>>,
    blocks: Vec<u16>,
    stride: u64,
    origin: u64,
    /// A data-time watermark; arrivals below it can never modify an emitted row.
    closed_before: u64,
    high: u64,
    reorder_frames: u64,
    pub counters: Counters,
    semantic: Option<Vec<crate::approvals::Approval>>,
    packet_approvals: Option<crate::approvals::PacketApprovals>,
}
impl Assembler {
    pub fn new(
        contract: Contract,
        contexts: Vec<ApprovedContext>,
        reorder_frames: u64,
    ) -> Result<Self> {
        contract.validate()?;
        ensure!(
            (1..=4096).contains(&reorder_frames),
            "bounded reorder depth required"
        );
        let origin = decimal(
            contract.science["spectrum_origin_sample0"]
                .as_str()
                .context("qualified spectrum origin required")?,
        )?;
        let start = decimal(&contract.start_sample0)?;
        let stride = if contract.sample_rate_hz == 320_000_000 {
            4096
        } else {
            8192
        };
        let mut blocks: Vec<_> = contract
            .bins()
            .chunks(256)
            .map(|b| (b[0] / 256) as u16)
            .collect();
        blocks.dedup();
        let mut this = Self {
            contract,
            contexts: Vec::new(),
            bindings: BTreeMap::new(),
            pending: BTreeMap::new(),
            blocks,
            stride,
            origin,
            closed_before: start,
            high: start,
            reorder_frames,
            counters: Counters::default(),
            semantic: None,
            packet_approvals: None,
        };
        this.approve(contexts)?;
        ensure!(
            this.contract
                .boards
                .iter()
                .all(|b| this.contexts.iter().any(|c| c.board_id == b.board_id)),
            "missing board approval"
        );
        Ok(this)
    }
    /// Future segments are appended without changing input/frequency ownership.
    /// Retired contexts are removed only after their data-time watermark closes.
    pub fn approve(&mut self, additions: Vec<ApprovedContext>) -> Result<()> {
        let mut next: Vec<_> = self
            .contexts
            .iter()
            .filter(|c| decimal(&c.end_sample0).unwrap() > self.closed_before)
            .cloned()
            .collect();
        let mut bindings = self.bindings.clone();
        for c in additions {
            let b = self
                .contract
                .boards
                .iter()
                .find(|b| b.board_id == c.board_id)
                .context("unapproved board")?;
            let h = Header::decode(&c.header)?;
            ensure!(
                c.header.len() == h.header_bytes()
                    && h.board_id == b.board_id
                    && h.version == b.protocol_version
                    && h.spec_sample_rate_hz == self.contract.sample_rate_hz,
                "approved header conflicts with node contract"
            );
            let start = decimal(&c.start_sample0)?;
            let end = decimal(&c.end_sample0)?;
            ensure!(
                start < end && end > self.closed_before,
                "expired/empty context"
            );
            let i = h.independent;
            let binding = (
                h.contract(),
                h.source_epoch,
                [
                    i.receive_session_id,
                    i.time_mapping_id,
                    i.time_anchor_sample0,
                    i.time_anchor_tai_seconds,
                    i.time_anchor_tai_fraction_ns,
                ],
            );
            if let Some(previous) = bindings.get(&c.board_id) {
                ensure!(*previous==binding,"source reset, time map or science configuration changed: start a new observation");
            } else {
                bindings.insert(c.board_id, binding);
            }
            if h.version >= 5 {
                let delta = i128::from(decimal(&b.local_anchor_sample0)?)
                    - i128::from(decimal(&b.common_anchor_sample0)?);
                ensure!(
                    i128::from(start) + delta >= i128::from(h.model_reference_sample0)
                        && i128::from(end) + delta <= i128::from(h.model_valid_until_sample0),
                    "approval exceeds hardware model validity"
                );
            }
            if next.iter().any(|old| {
                old.board_id == c.board_id
                    && old.start_sample0 == c.start_sample0
                    && old.end_sample0 == c.end_sample0
                    && old.header == c.header
            }) {
                continue;
            }
            ensure!(
                !next.iter().any(|old| old.board_id == c.board_id
                    && start < decimal(&old.end_sample0).unwrap()
                    && decimal(&old.start_sample0).unwrap() < end),
                "overlapping board contexts"
            );
            next.push(c);
        }
        ensure!(
            next.len() <= self.contract.boards.len() * 64,
            "context queue capacity exceeded"
        );
        self.contexts = next;
        self.bindings = bindings;
        Ok(())
    }
    pub fn push(&mut self, datagram: &[u8], source_port: u16, destination_port: u16) -> Result<()> {
        Header::validate_datagram(datagram, source_port, destination_port)?;
        let (g,payload)=xengine_protocol::SpecGroup::datagram(datagram)?;
        self.push_group(g.headers(),payload)
    }
    pub fn new_semantic(
        contract: Contract,
        approvals: Vec<crate::approvals::Approval>,
        reorder_frames: u64,
    ) -> Result<Self> {
        let packet_approvals = crate::approvals::PacketApprovals::new(&contract, &approvals)?;
        // Build the shared assembler directly without manufacturing a header.
        contract.validate()?;
        ensure!(
            (1..=4096).contains(&reorder_frames),
            "bounded reorder depth"
        );
        let origin = decimal(
            contract.science["spectrum_origin_sample0"]
                .as_str()
                .context("bound spectrum grid required")?,
        )?;
        let stride = if contract.sample_rate_hz == 320_000_000 {
            4096
        } else {
            8192
        };
        let blocks = contract
            .bins()
            .chunks(256)
            .map(|b| (b[0] / 256) as u16)
            .collect();
        let start = decimal(&contract.start_sample0)?;
        Ok(Self {
            contract,
            contexts: vec![],
            bindings: BTreeMap::new(),
            pending: BTreeMap::new(),
            blocks,
            stride,
            origin,
            closed_before: start,
            high: start,
            reorder_frames,
            counters: Counters::default(),
            semantic: Some(approvals),
            packet_approvals: Some(packet_approvals),
        })
    }
    pub fn update_approvals(&mut self, next: Vec<crate::approvals::Approval>) -> Result<()> {
        crate::approvals::validate_all(&self.contract, &next)?;
        let old = self.semantic.as_mut().context("not a semantic assembler")?;
        let mut staged = old.clone();
        for a in next {
            staged
                .iter_mut()
                .find(|x| x.board_id == a.board_id)
                .context("unknown approval")?
                .extend(a, &self.contract)?;
        }
        let packet_approvals = crate::approvals::PacketApprovals::new(&self.contract, &staged)?;
        *old = staged;
        self.packet_approvals = Some(packet_approvals);
        Ok(())
    }
    pub fn closed_before(&self) -> u64 {
        self.closed_before
    }
    pub fn install_approvals(
        &mut self,
        approvals: Vec<crate::approvals::Approval>,
        packet_approvals: crate::approvals::PacketApprovals,
    ) {
        self.semantic = Some(approvals);
        self.packet_approvals = Some(packet_approvals);
    }
    pub fn push_routed(
        &mut self,
        datagram: &[u8],
        source_ip: std::net::Ipv4Addr,
        source_port: u16,
        destination_ip: std::net::Ipv4Addr,
        destination_port: u16,
    ) -> Result<()> {
        let (g,payload)=xengine_protocol::SpecGroup::datagram(datagram)?;
        let h=g.headers()[0];
        ensure!(
            self.contract
                .routes
                .iter()
                .any(|r| r.node_id == self.contract.node_id
                    && r.board_id == h.board_id
                    && r.block_index == h.block_index
                    && r.source_ip == source_ip
                    && r.destination_ip == destination_ip
                    && r.source_port == source_port
                    && r.destination_port == destination_port),
            "packet endpoint disagrees with approved route"
        );
        self.push_group(g.headers(),payload)
    }
    fn push_group(&mut self, headers: &[Header], payload: &[u8]) -> Result<()> {
        let range = decimal(&self.contract.start_sample0)?..decimal(&self.contract.end_sample0)?;
        let mut overlaps = false;
        for (&h, iq) in headers
            .iter()
            .zip(payload.chunks_exact(payload.len() / headers.len()))
        {
            if range.contains(&self.contract.normalize_sample0(h.board_id, h.sample0)?) {
                self.push_decoded(h, iq)?;
                overlaps = true;
            }
        }
        ensure!(overlaps, "packet outside observation window");
        Ok(())
    }
    fn push_decoded(&mut self, h: Header, payload: &[u8]) -> Result<()> {
        ensure!(
            self.blocks.contains(&h.block_index),
            "packet outside node frequency assignment"
        );
        let t = self.contract.normalize_sample0(h.board_id, h.sample0)?;
        ensure!(
            t % self.stride == self.origin % self.stride,
            "boards do not share the qualified spectrum grid"
        );
        ensure!(
            t >= decimal(&self.contract.start_sample0)? && t < decimal(&self.contract.end_sample0)?,
            "packet outside observation window"
        );
        if t < self.closed_before {
            self.counters.late += 1;
            return Ok(());
        }
        if let Some(approvals) = &self.packet_approvals {
            approvals.validate_packet(&h)?;
        } else {
            ensure!(
                self.contexts
                    .iter()
                    .any(|c| c.matches(&h, t).unwrap_or(false)),
                "unknown board execution context"
            );
        }
        // Caller must consume ready frames before allowing an unbounded producer.
        ensure!(
            self.pending.contains_key(&t) || self.pending.len() < self.reorder_frames as usize + 1 + usize::from(h.time_count),
            "assembler backpressure: drain ready frames"
        );
        let frame = self.pending.entry(t).or_default();
        ensure!(
            frame
                .values()
                .filter(|p| p.header.board_id == h.board_id)
                .all(
                    |p| h.same_spectrum_group(&p.header) && p.header.correction_identity() == h.correction_identity()
                        && p.header.contract() == h.contract()
                        && p.header.correction_flags == h.correction_flags
                ),
            "frequency blocks cross board identities/validity"
        );
        let mut expanded = vec![0; PAYLOAD_BYTES];
        h.expand_iq(payload, &mut expanded)?;
        let key = (h.board_id, h.block_index);
        if let Some(old) = frame.get_mut(&key) {
            ensure!(
                old.header == h && old.payload == expanded,
                "conflicting duplicate packet"
            );
            old.duplicate = true;
            self.counters.duplicates += 1;
            return Ok(());
        }
        if !h.correction_valid() {
            self.counters.invalid += 1;
        }
        frame.insert(
            key,
            Packet {
                header: h,
                payload: expanded,
                duplicate: false,
            },
        );
        self.high = self.high.max(t);
        self.counters.accepted += 1;
        Ok(())
    }
    pub fn ready(&mut self) -> Result<Vec<Frame>> {
        self.drain_before(self.high.saturating_sub(self.reorder_frames * self.stride))
    }
    /// Called only after the receiver has drained to an agreed common cutoff.
    /// Missing whole spectra remain absent; the integrator accounts for them
    /// using the frozen spectrum grid, never by inventing zero measurements.
    pub fn drain_before(&mut self, watermark: u64) -> Result<Vec<Frame>> {
        ensure!(
            watermark <= decimal(&self.contract.end_sample0)?,
            "drain beyond observation end"
        );
        if watermark <= self.closed_before {
            return Ok(Vec::new());
        }
        let mut result = Vec::new();
        while self
            .pending
            .first_key_value()
            .is_some_and(|(&t, _)| t < watermark)
        {
            let (t, packets) = self.pending.pop_first().unwrap();
            let n = self.contract.inputs.len();
            let mut blocks = Vec::new();
            for &block in &self.blocks {
                let mut out = Block {
                    block,
                    iq: vec![0; 256 * n * 2],
                    valid: vec![0; n],
                    flags: vec![0; n],
                    contexts: vec![None; self.contract.boards.len()],
                };
                for (bi, b) in self.contract.boards.iter().enumerate() {
                    match packets.get(&(b.board_id, block)) {
                        Some(p) => out.contexts[bi] = Some(p.header),
                        None => self.counters.missing_blocks += 1,
                    }
                }
                for (i, input) in self.contract.inputs.iter().enumerate() {
                    match packets.get(&(input.board_id, block)) {
                        None => out.flags[i] = MISSING,
                        Some(p) => {
                            out.valid[i] = u8::from(p.header.input_valid(input.board_input as u8));
                            out.flags[i] = input_flags(&p.header, input.board_input as u8)
                                | if p.duplicate { DUPLICATE } else { 0 };
                            for channel in 0..256 {
                                let src = (channel * 8 + usize::from(input.board_input)) * 4;
                                let dst = (channel * n + i) * 2;
                                out.iq[dst] =
                                    i16::from_le_bytes([p.payload[src], p.payload[src + 1]]);
                                out.iq[dst + 1] =
                                    i16::from_le_bytes([p.payload[src + 2], p.payload[src + 3]]);
                            }
                        }
                    }
                }
                blocks.push(out);
            }
            result.push(Frame { sample0: t, blocks });
        }
        self.closed_before = watermark;
        Ok(result)
    }
}

/// Independent integer oracle; never float accumulation or phase-table rotation.
/// IQ is [time,channel,input,component], valid is [time,input].
pub fn correlate_exact(
    iq: &[i16],
    valid: &[u8],
    spectra: usize,
    channels: usize,
    inputs: usize,
) -> Result<(Vec<i64>, Vec<u64>)> {
    ensure!(
        (1..=256).contains(&inputs) && channels > 0 && spectra > 0,
        "correlator dimensions"
    );
    ensure!(
        iq.len()
            == spectra
                .checked_mul(channels)
                .and_then(|v| v.checked_mul(inputs * 2))
                .context("shape overflow")?
            && valid.len() == spectra * inputs,
        "correlator shape"
    );
    let pairs = inputs * (inputs + 1) / 2;
    let mut sums = vec![0i64; channels * pairs * 2];
    let mut counts = vec![0u64; channels * pairs];
    for t in 0..spectra {
        for ch in 0..channels {
            let mut p = 0;
            for a in 0..inputs {
                for b in a..inputs {
                    let k = ch * pairs + p;
                    p += 1;
                    if valid[t * inputs + a] == 0 || valid[t * inputs + b] == 0 {
                        continue;
                    }
                    let ia = ((t * channels + ch) * inputs + a) * 2;
                    let ib = ((t * channels + ch) * inputs + b) * 2;
                    let (ar, ai, br, bi) = (
                        i64::from(iq[ia]),
                        i64::from(iq[ia + 1]),
                        i64::from(iq[ib]),
                        i64::from(iq[ib + 1]),
                    );
                    sums[k * 2] = sums[k * 2]
                        .checked_add(ar * br + ai * bi)
                        .context("integer accumulation overflow")?;
                    sums[k * 2 + 1] = sums[k * 2 + 1]
                        .checked_add(ai * br - ar * bi)
                        .context("integer accumulation overflow")?;
                    counts[k] += 1;
                }
            }
        }
    }
    Ok((sums, counts))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn setup() -> (Assembler, Header) {
        let c:Contract=serde_json::from_value(json!({
            "contract_version":3,"observation_id":"test","node_id":"x","instance_id":"p","owner_generation":"1",
            "sample_rate_hz":320000000,"center_hz":200000000.0,"fft_length":4096,"dump_ms":500,
            "start_sample0":"3416","end_sample0":"1051992","time_kind":"relative",
            "inputs":[{"id":0,"board_id":1,"board_input":0,"antenna":"a","polarization":"X"},{"id":1,"board_id":1,"board_input":1,"antenna":"b","polarization":"X"}],
            "boards":[{"board_id":1,"protocol_version":5,"core_version":"0x00010039","local_anchor_sample0":"3416","common_anchor_sample0":"3416","synchronization_id":"relative","time_qualified":false,"provenance":{}}],
            "assignments":[{"node_id":"x","blocks":[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]}],
            "science":{"spectrum_origin_sample0":"3416"}
        })).unwrap();
        let mut h = Header::new_with_sample_rate(1, 0, 0, 320000000).unwrap();
        h.sample0 = 3416;
        let approval = ApprovedContext {
            board_id: 1,
            start_sample0: c.start_sample0.clone(),
            end_sample0: c.end_sample0.clone(),
            header: h.encode(),
        };
        (Assembler::new(c, vec![approval], 2).unwrap(), h)
    }
    fn packet(h: Header) -> Vec<u8> {
        let mut p = h.encode();
        p.resize(p.len() + PAYLOAD_BYTES, 0);
        p
    }

    #[test]
    fn admission_rejects_unknown_model_wrong_grid_and_conflicting_duplicates() {
        let (mut a, h) = setup();
        let p = packet(h);
        a.push(&p, h.source_port(), h.destination_port()).unwrap();
        a.push(&p, h.source_port(), h.destination_port()).unwrap();
        assert_eq!(a.counters.duplicates, 1);
        let mut p = p;
        p[h.header_bytes()] = 1;
        assert!(a.push(&p, h.source_port(), h.destination_port()).is_err());
        let mut wrong = h;
        wrong.correction_id = 99;
        assert!(a
            .push(&packet(wrong), h.source_port(), h.destination_port())
            .is_err());
        wrong = h;
        wrong.sample0 += 1;
        assert!(a
            .push(&packet(wrong), h.source_port(), h.destination_port())
            .is_err());
        let frames = a.drain_before(h.sample0 + 4096).unwrap();
        assert_eq!(frames.len(), 1);
        assert_eq!(
            frames[0]
                .blocks
                .iter()
                .find(|b| b.block == 0)
                .unwrap()
                .flags,
            [DUPLICATE, DUPLICATE]
        );
        assert_eq!(
            frames[0]
                .blocks
                .iter()
                .find(|b| b.block == 1)
                .unwrap()
                .flags,
            [MISSING, MISSING]
        );
        a.push(&packet(h), h.source_port(), h.destination_port())
            .unwrap();
        assert_eq!(a.counters.late, 1);
    }

    #[test]
    fn source_reset_cannot_be_hidden_as_an_approved_model_extension() {
        let (mut a, h) = setup();
        let end = "1051992";
        let mut same = h;
        same.source_epoch = 77;
        let reset = ApprovedContext {
            board_id: 1,
            start_sample0: end.into(),
            end_sample0: "2100568".into(),
            header: same.encode(),
        };
        assert!(a.approve(vec![reset]).is_err());
        let mut next = h;
        next.correction_id = 100;
        next.model_reference_sample0 = 1051992;
        let approved = ApprovedContext {
            board_id: 1,
            start_sample0: end.into(),
            end_sample0: "2100568".into(),
            header: next.encode(),
        };
        a.approve(vec![approved.clone()]).unwrap();
        a.approve(vec![approved]).unwrap();
        assert_eq!(a.contexts.len(), 2);
    }
}
