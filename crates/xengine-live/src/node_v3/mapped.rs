//! Current node data plane built on the proven SPSC mapped SPEC rings.
//! CPU handles headers only. GPU reads payloads in place for every input map.
use super::*;
use crate::net::Ring;
use xengine_core::node::{INVALID, MISSING};
use xengine_gpu::{MappedHostRegion, RingInput};
use xengine_output::node_pipeline::{OutputScale, ValidRun};

pub(super) struct RouteRing {
    pub route: xengine_config::node::Route,
    pub ring: Arc<Ring>,
    delta: i128,
}

#[cfg(test)]
mod tests {
    use super::super::tests::{fixture, packet};
    use super::*;
    #[test]
    fn batch_splits_on_missing_invalid_and_unapproved_packet_contexts() {
        for rate in [160_000_000, 320_000_000] {
            let (mut c, a) = fixture(2, 1, 0, false);
            c.sample_rate_hz = rate;
            let stride = if rate == 320_000_000 { 4096 } else { 8192 };
            let rings = allocate(&c, 8192).unwrap();
            for (i, r) in rings.iter().enumerate() {
                for t in 0..8 {
                    if i == 1 && t == 3 {
                        continue;
                    }
                    let p = packet(
                        &c,
                        &a[r.route.board_id as usize],
                        r.route.block_index,
                        3416 + t * stride,
                    );
                    let (mut h, payload) = Header::decode_datagram(&p.bytes).unwrap();
                    if t == 4 && h.board_id == 0 {
                        h.correction_flags = 2;
                    }
                    if t == 6 {
                        h.correction_id = 999;
                    }
                    r.ring.push(h, payload).unwrap();
                }
            }
            let approved = approvals::PacketApprovals::new(&c, &a).unwrap();
            let absent = BTreeSet::new();
            let until = 3416 + 8 * stride;
            let b = select_batch(&rings, stride, &c, &approved, 3416, 512, until, &absent).unwrap();
            assert_eq!(b.spectra, 3);
            for (r, n) in rings.iter().zip(b.consumed) {
                r.ring.advance(n);
            }
            let b = select_batch(
                &rings,
                stride,
                &c,
                &approved,
                3416 + 3 * stride,
                512,
                until,
                &absent,
            )
            .unwrap();
            assert_eq!(b.spectra, 1);
            assert!(b.headers[1].is_none());
            assert!(b
                .headers
                .iter()
                .enumerate()
                .all(|(i, h)| i == 1 || h.is_some()));
            for (r, n) in rings.iter().zip(b.consumed) {
                r.ring.advance(n);
            }
            let b = select_batch(
                &rings,
                stride,
                &c,
                &approved,
                3416 + 4 * stride,
                512,
                3416 + 6 * stride,
                &absent,
            )
            .unwrap();
            assert_eq!(b.spectra, 1);
            assert!(!b.headers[0].unwrap().correction_valid());
            for (r, n) in rings.iter().zip(b.consumed) {
                r.ring.advance(n);
            }
            // Invalid identity in a future frame is rejected before any batch
            // containing it can reach GPU or scientific accumulation.
            assert!(select_batch(
                &rings,
                stride,
                &c,
                &approved,
                3416 + 5 * stride,
                512,
                until,
                &absent
            )
            .is_err());
        }
    }
    #[test]
    fn cached_context_still_rejects_expired_receiver_and_source_bounds() {
        for source_expires in [false, true] {
            let (c, mut a) = fixture(1, 1, 0, false);
            let end = 3416 + 4096;
            if source_expires {
                a[0].source.as_mut().unwrap().intervals[0].valid_until_sample0 = end.to_string();
            } else {
                a[0].segments[0].valid_until_sample0 = end.to_string();
            }
            let rings = allocate(&c, 8192).unwrap();
            for r in rings.iter() {
                for time in [3416, end] {
                    let p = packet(&c, &a[0], r.route.block_index, time);
                    let (mut h, payload) = Header::decode_datagram(&p.bytes).unwrap();
                    if source_expires {
                        h.independent.source_valid_until_sample0 = end;
                    } else {
                        h.model_valid_until_sample0 = end;
                    }
                    r.ring.push(h, payload).unwrap();
                }
            }
            let approved = approvals::PacketApprovals::new(&c, &a).unwrap();
            approved
                .validate_packet(&rings[0].ring.header(0).unwrap())
                .unwrap();
            assert!(select_batch(
                &rings,
                4096,
                &c,
                &approved,
                3416,
                512,
                end + 4096,
                &BTreeSet::new()
            )
            .is_err());
        }
    }
    #[test]
    fn preroll_arriving_after_pruning_waits_without_publishing_or_backfill() {
        for rate in [160_000_000,320_000_000] {
            let (mut c,a)=fixture(2,1,0,false);
            c.sample_rate_hz=rate;
            let stride=if rate==160_000_000 {8192} else {4096};
            let origin=3416+4*stride;c.start_sample0=origin.to_string();
            let rings=allocate(&c,8192).unwrap();
            let approved=approvals::PacketApprovals::new(&c,&a).unwrap();
            // Model the producer refilling an empty route after the consumer
            // pruned it, before initial time selection/batch inspection.
            for (i,r) in rings.iter().enumerate() {
                let time=if i==0 {origin-stride} else {origin};
                let p=packet(&c,&a[r.route.board_id as usize],r.route.block_index,time);
                let (h,payload)=Header::decode_datagram(&p.bytes).unwrap();r.ring.push(h,payload).unwrap();
            }
            let b=select_batch(&rings,stride,&c,&approved,origin,1,origin+stride,&BTreeSet::new()).unwrap();
            assert_eq!(b.spectra,0);assert!(b.consumed.iter().all(|&n|n==0));
            assert_eq!(rings[0].ring.len(),1);assert_eq!(rings[1].ring.len(),1);
            rings[0].ring.advance(1);
            let p=packet(&c,&a[0],rings[0].route.block_index,origin);
            let (h,payload)=Header::decode_datagram(&p.bytes).unwrap();rings[0].ring.push(h,payload).unwrap();
            let b=select_batch(&rings,stride,&c,&approved,origin,1,origin+stride,&BTreeSet::new()).unwrap();
            assert_eq!(b.spectra,1);assert!(b.headers.iter().all(Option::is_some));
            // Stale science inside the bound grid remains an integrity error.
            assert!(select_batch(&rings,stride,&c,&approved,origin+stride,1,origin+2*stride,&BTreeSet::new()).is_err());
        }
    }
    #[test]
    fn batch_rejects_frequency_identity_and_common_grid_disagreement() {
        for grid_error in [false, true] {
            let (c, a) = fixture(1, 1, 0, false);
            let rings = allocate(&c, 8192).unwrap();
            for (i, r) in rings.iter().enumerate() {
                let p = packet(&c, &a[0], r.route.block_index, 3416);
                let (mut h, payload) = Header::decode_datagram(&p.bytes).unwrap();
                if i == 1 {
                    if grid_error {
                        h.sample0 += 1;
                    } else {
                        h.correction_flags = 2;
                    }
                }
                r.ring.push(h, payload).unwrap();
            }
            assert!(select_batch(
                &rings,
                4096,
                &c,
                &approvals::PacketApprovals::new(&c, &a).unwrap(),
                3416,
                512,
                7512,
                &BTreeSet::new()
            )
            .is_err());
        }
    }
}
pub(super) type Rings = Arc<Vec<RouteRing>>;

pub(super) fn allocate(c: &Contract, slots: usize) -> Result<Rings> {
    ensure!(
        slots >= REORDER as usize + 512,
        "ring must cover reorder horizon plus one GPU batch"
    );
    let mut rings = Vec::new();
    for bins in c.bins().chunks(256) {
        let block = (bins[0] / 256) as u16;
        for b in &c.boards {
            let route = c
                .routes
                .iter()
                .find(|r| {
                    r.board_id == b.board_id && r.block_index == block && r.node_id == c.node_id
                })
                .context("owned route")?
                .clone();
            rings.push(RouteRing {
                route,
                ring: Arc::new(Ring::new(slots)?),
                delta: i128::from(decimal(&b.common_anchor_sample0)?)
                    - i128::from(decimal(&b.local_anchor_sample0)?),
            });
        }
    }
    Ok(Arc::new(rings))
}
impl RouteRing {
    fn common(&self, h: Header) -> Result<u64> {
        Ok(u64::try_from(i128::from(h.sample0) + self.delta)
            .context("normalized sample0 overflow")?)
    }
}
fn same_context(a: Option<Header>, b: Option<Header>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(a), Some(b)) => {
            a.correction_identity() == b.correction_identity()
                && a.contract() == b.contract()
                && a.correction_flags == b.correction_flags
        }
        _ => false,
    }
}
fn select_batch(
    rings: &[RouteRing],
    stride: u64,
    c: &Contract,
    approved: &approvals::PacketApprovals,
    first: u64,
    maximum: usize,
    until: u64,
    missing: &BTreeSet<u16>,
) -> Result<Batch> {
    let mut result = Batch {
        first,
        spectra: 0,
        headers: vec![None; rings.len()],
        consumed: vec![0; rings.len()],
    };
    let mut current = vec![None; rings.len()];
    let origin=decimal(&c.start_sample0)?;
    for t in 0..maximum {
        let time = first
            .checked_add(t as u64 * stride)
            .context("batch time overflow")?;
        if time >= until {
            break;
        }
        let mut changed = false;
        for (i, r) in rings.iter().enumerate() {
            current[i] = None;
            if missing.contains(&r.route.board_id) {
                continue;
            }
            if let Some(h) = r.ring.header(result.consumed[i]) {
                let common = r.common(h)?;
                if common<origin {
                    // The SPSC producer can refill an empty ring with preroll
                    // after poll() prunes it. Retry the pruning pass; none of
                    // this uncommitted batch may reach the GPU or close time.
                    result.spectra=0;result.consumed.fill(0);result.headers.fill(None);
                    return Ok(result);
                }
                ensure!(
                    common >= time && common % stride == first % stride,
                    "ring spectrum order/grid changed"
                );
                if common == time {
                    if t == 0 || !same_context(Some(h), result.headers[i]) {
                        approved.validate_packet(&h)?;
                        changed = true;
                    } else {
                        // The first header established this exact identity and
                        // immutable approved bounds. Check changing data time
                        // without re-hashing both model histories per packet.
                        ensure!(
                            h.sample0 >= h.model_reference_sample0
                                && h.sample0 < h.model_valid_until_sample0
                                && (!h.correction_valid() || h.sample0 >= h.effective_sample0)
                                && (h.source_epoch == 0
                                    || (h.sample0 >= h.independent.source_reference_sample0
                                        && h.sample0 < h.independent.source_valid_until_sample0)),
                            "packet leaves its approved execution bounds"
                        );
                    }
                    current[i] = Some(h);
                }
            }
            changed |= current[i].is_some() != result.headers[i].is_some();
        }
        if t > 0 && changed {
            break;
        }
        // Every observed block of a board must describe the same execution
        // at this common time. Missing blocks remain explicitly missing.
        if t == 0 {
            for board in 0..c.boards.len() {
                let mut reference = None;
                for block in current.chunks(c.boards.len()) {
                    if let Some(h) = block[board] {
                        if let Some(previous) = reference {
                            ensure!(
                                same_context(Some(previous), Some(h)),
                                "frequency blocks cross board execution identities/validity"
                            );
                        }
                        reference = Some(h);
                    }
                }
            }
        }
        if t == 0 {
            result.headers.clone_from(&current);
        }
        for (n, h) in result.consumed.iter_mut().zip(&current) {
            if h.is_some() {
                *n += 1;
            }
        }
        result.spectra += 1;
    }
    Ok(result)
}

struct Batch {
    first: u64,
    spectra: usize,
    headers: Vec<Option<Header>>,
    consumed: Vec<usize>,
}
pub(super) struct DataPlane {
    // Destruction order: GPU completes all calls, mappings unregister, then
    // the final ring Arcs can free their mmap allocations.
    gpu: GpuCorrelator,
    mapped: Vec<MappedHostRegion>,
    pub rings: Rings,
    inputs: Vec<RingInput>,
    seen_producer: Vec<u64>,
    next: Option<u64>,
    high: u64,
    stride: u64,
    batch: usize,
    memory: xengine_gpu::RingMemory,
    timings_ns: [u64; 4],
    accumulating: bool,
    raw_oracle_done: bool,
}
impl DataPlane {
    pub fn new(
        c: &Contract,
        rings: Rings,
        batch: usize,
        memory: xengine_gpu::RingMemory,
    ) -> Result<Self> {
        let gpu = GpuCorrelator::new(batch, c.bins().len(), c.inputs.len())?;
        let mapped = rings
            .iter()
            .map(|r| r.ring.map_gpu())
            .collect::<Result<Vec<_>>>()?;
        let inputs = c
            .inputs
            .iter()
            .map(|input| RingInput {
                board: c
                    .boards
                    .iter()
                    .position(|b| b.board_id == input.board_id)
                    .unwrap() as u32,
                lane: u32::from(input.board_input),
            })
            .collect();
        Ok(Self {
            gpu,
            mapped,
            seen_producer: vec![0; rings.len()],
            rings,
            inputs,
            next: None,
            high: 0,
            stride: if c.sample_rate_hz == 320_000_000 {
                4096
            } else {
                8192
            },
            batch,
            memory,
            timings_ns: [0; 4],
            accumulating: false,
            raw_oracle_done: false,
        })
    }
    pub fn timing(&self) -> Value {
        json!({"observe_ms":self.timings_ns[0] as f64/1e6,"headers_ms":self.timings_ns[1] as f64/1e6,"gpu_ms":self.timings_ns[2] as f64/1e6,"integration_ms":self.timings_ns[3] as f64/1e6})
    }
    fn observe(&mut self, c: &Contract, view: &Arc<Mutex<View>>, bound: bool) -> Result<()> {
        let mut v = view.lock();
        for (i, r) in self.rings.iter().enumerate() {
            let producer = r.ring.producer.load(Ordering::Acquire);
            if producer == self.seen_producer[i] {
                continue;
            }
            self.seen_producer[i] = producer;
            if let Some(h) = r.ring.header(r.ring.len().saturating_sub(1) as usize) {
                let t = r.common(h)?;
                self.high = self.high.max(t);
                v.latest = v.latest.max(t);
                v.board_high
                    .entry(h.board_id)
                    .and_modify(|high| *high = (*high).max(t))
                    .or_insert(t);
                v.board_seen.insert(h.board_id, Instant::now());
            }
        }
        if bound {
            for b in &c.boards {
                if v.board_high
                    .get(&b.board_id)
                    .is_some_and(|last| self.high.saturating_sub(*last) >= 320_000_000)
                    && v.board_seen
                        .get(&b.board_id)
                        .is_some_and(|seen| seen.elapsed() >= Duration::from_secs(1))
                {
                    v.missing_boards.insert(b.board_id);
                }
            }
            if v.writer_active && !v.missing_boards.is_empty() {
                v.recording["acquisition_result"] = json!("FAIL");
                v.recording["missing_boards"] = json!(v.missing_boards);
            }
        }
        Ok(())
    }
    /// Drain probing traffic without allocating payload objects or rebuilding
    /// evidence JSON per packet. Observations grant no execution approvals.
    fn probe(
        &mut self,
        c: &Contract,
        approved: &approvals::PacketApprovals,
        probe: &mut Probe,
        view: &Arc<Mutex<View>>,
    ) -> Result<bool> {
        let (mut accepted, mut rejected) = (0u64, 0u64);
        let mut evidence = None;
        for r in self.rings.iter() {
            let n = r.ring.len().min(4096) as usize;
            for offset in 0..n {
                let h = r.ring.header(offset).context("probe ring slot")?;
                if approved.validate_packet(&h).is_err() || !h.correction_valid() {
                    rejected += 1;
                    continue;
                }
                accepted += 1;
                if let Some(v) = probe.packet(c, h)? {
                    evidence = Some(v);
                }
            }
            r.ring.advance(n);
        }
        let mut v = view.lock();
        v.packets += accepted;
        v.rejected_probe_packets += rejected;
        if let Some(e) = evidence {
            v.probe = e;
        }
        Ok(accepted + rejected > 0)
    }
    fn runs(&self, c: &Contract, batch: &Batch) -> Vec<ValidRun> {
        batch
            .headers
            .chunks(c.boards.len())
            .enumerate()
            .map(|(block, headers)| {
                let valid_inputs = self
                    .inputs
                    .iter()
                    .map(|input| {
                        u8::from(
                            headers[input.board as usize].is_some_and(|h| h.correction_valid()),
                        )
                    })
                    .collect();
                let flags = self
                    .inputs
                    .iter()
                    .map(|input| match headers[input.board as usize] {
                        None => MISSING,
                        Some(h) if !h.correction_valid() => INVALID,
                        _ => 0,
                    })
                    .collect();
                ValidRun {
                    first_sample0: batch.first.to_string(),
                    spectra: batch.spectra as u64,
                    block: self.rings[block * c.boards.len()].route.block_index,
                    valid_inputs,
                    flags,
                    packet_correction_flags: headers
                        .iter()
                        .map(|h| h.map(|h| h.correction_flags))
                        .collect(),
                    contexts: headers
                        .iter()
                        .map(|h| h.map(|h| h.correction_identity()))
                        .collect(),
                    output_scales: headers
                        .iter()
                        .map(|h| {
                            h.map(|h| OutputScale {
                                scale_id: h.scale_id,
                                scale_mode: h.scale_mode,
                                fft_shift: h.fft_shift,
                            })
                        })
                        .collect(),
                }
            })
            .collect()
    }
    pub fn poll(
        &mut self,
        c: &Contract,
        approved: &approvals::PacketApprovals,
        probe: &mut Probe,
        bound: bool,
        live: &mut Option<Recorder>,
        record: &Option<WriteHandle>,
        view: &Arc<Mutex<View>>,
        draining: bool,
    ) -> Result<bool> {
        let began = Instant::now();
        self.observe(c, view, bound)?;
        self.timings_ns[0] += began.elapsed().as_nanos() as u64;
        if !bound {
            return self.probe(c, approved, probe, view);
        }
        let origin = decimal(&c.start_sample0)?;
        let missing = view.lock().missing_boards.clone();
        let mut discarded = 0u64;
        let mut quarantined = 0u64;
        for r in self.rings.iter() {
            if missing.contains(&r.route.board_id) {
                let n = r.ring.len() as usize;
                r.ring.advance(n);
                quarantined += n as u64;
                continue;
            }
            while let Some(h) = r.ring.header(0) {
                if r.common(h)? >= self.next.unwrap_or(origin) {
                    break;
                }
                r.ring.advance(1);
                discarded += 1;
            }
        }
        if discarded + quarantined > 0 {
            let mut v = view.lock();
            v.late_packets += discarded;
            v.quarantined_packets += quarantined;
        }
        if self.next.is_none() {
            self.next = self
                .rings
                .iter()
                .filter_map(|r| r.ring.header(0).map(|h| r.common(h)))
                .collect::<Result<Vec<_>>>()?
                .into_iter()
                .min();
        }
        let Some(first) = self.next else {
            return Ok(false);
        };
        if first<origin {
            // Initial heads can race the pruning pass too. Never subtract a
            // larger origin from preroll time or construct a live window from it.
            self.next=None;
            return Ok(true);
        }
        let until = if draining {
            self.high
                .checked_add(self.stride)
                .context("drain time overflow")?
        } else {
            self.high.saturating_sub(REORDER * self.stride)
        };
        if first >= until {
            return Ok(false);
        }
        if live.is_none() {
            let mut lc = c.clone();
            lc.dump_ms = 100;
            lc.start_sample0 = (origin + (first - origin) / BASE * BASE).to_string();
            *live = Some(Recorder::live(lc, self.batch)?);
        }
        let maximum = live
            .as_mut()
            .unwrap()
            .mapped_batch_limit(first, self.batch)?;
        let began = Instant::now();
        let batch = select_batch(
            &self.rings,
            self.stride,
            c,
            approved,
            first,
            maximum,
            until,
            &missing,
        )?;
        self.timings_ns[1] += began.elapsed().as_nanos() as u64;
        if batch.spectra == 0 {
            return Ok(false);
        }
        let views = self
            .rings
            .iter()
            .zip(&self.mapped)
            .map(|(r, m)| {
                let mut v = r.ring.gpu_view(m);
                if self.memory == xengine_gpu::RingMemory::Staged {
                    v.base = m.host_address();
                }
                v
            })
            .collect::<Vec<_>>();
        let valid = batch
            .headers
            .iter()
            .map(|h| u8::from(h.is_some_and(|h| h.correction_valid())))
            .collect::<Vec<_>>();
        let runs = self.runs(c, &batch);
        if !self.raw_oracle_done
            && !self.accumulating
            && batch.spectra >= 2
            && valid.iter().all(|v| *v == 1)
        {
            let check = batch.spectra.min(32);
            let actual = unsafe {
                self.gpu.correlate_node_rings(
                    &views,
                    &valid,
                    c.boards.len(),
                    &self.inputs,
                    check,
                    self.memory,
                )?
            };
            let mut iq = vec![vec![0i16; check * 4096]; self.rings.len()];
            for (r, values) in self.rings.iter().zip(&mut iq) {
                for (t, frame) in values.chunks_exact_mut(4096).enumerate() {
                    r.ring.copy(t, frame);
                }
            }
            let pairs = c.pairs();
            let mut compared = 0usize;
            for block in 0..self.rings.len() / c.boards.len() {
                for channel in [0, 127, 255] {
                    for (p, &[a, b]) in pairs.iter().enumerate() {
                        let left = self.inputs[a as usize];
                        let right = self.inputs[b as usize];
                        let (mut re, mut im) = (0i64, 0i64);
                        for t in 0..check {
                            let li = t * 4096 + channel * 16 + left.lane as usize * 2;
                            let ri = t * 4096 + channel * 16 + right.lane as usize * 2;
                            let l = &iq[block * c.boards.len() + left.board as usize];
                            let r = &iq[block * c.boards.len() + right.board as usize];
                            let (ar, ai, br, bi) = (
                                i64::from(i16::from_le(l[li])),
                                i64::from(i16::from_le(l[li + 1])),
                                i64::from(i16::from_le(r[ri])),
                                i64::from(i16::from_le(r[ri + 1])),
                            );
                            re += ar * br + ai * bi;
                            im += ai * br - ar * bi;
                        }
                        let cell = (block * 256 + channel) * pairs.len() + p;
                        ensure!(
                            actual.0[cell * 2] == re
                                && actual.0[cell * 2 + 1] == im
                                && actual.1[cell] == check as u64,
                            "received SPEC CPU/GPU integer oracle mismatch"
                        );
                        compared += 2;
                    }
                }
            }
            self.raw_oracle_done = true;
            view.lock().compute["raw_iq_oracle"] = json!({"status":"PASS","frames":check,"channels_per_block":3,"scalar_comparisons":compared,"mismatches":0,"data_origin":c.data_origin,"scope":"received_SPEC_payload_integer_comparison"});
        }
        // SPSC consumers advance only after CUDA has synchronously finished.
        let began = Instant::now();
        unsafe {
            self.gpu.accumulate_node_rings(
                &views,
                &valid,
                c.boards.len(),
                &self.inputs,
                batch.spectra,
                self.memory,
                !self.accumulating,
            )?
        };
        self.accumulating = true;
        self.timings_ns[2] += began.elapsed().as_nanos() as u64;
        let began = Instant::now();
        live.as_mut()
            .unwrap()
            .ingest_mapped_metadata(first, batch.spectra, runs)?;
        for (r, n) in self.rings.iter().zip(&batch.consumed) {
            r.ring.advance(*n);
        }
        view.lock().packets += batch.consumed.iter().sum::<usize>() as u64;
        self.next = Some(
            first
                .checked_add(batch.spectra as u64 * self.stride)
                .context("next spectrum overflow")?,
        );
        if self.next.unwrap() >= live.as_ref().unwrap().mapped_interval_end() {
            let (sum, count) = self.gpu.node_products()?;
            live.as_mut().unwrap().set_mapped_products(sum, count)?;
            live.as_mut().unwrap().advance_mapped(self.next.unwrap())?;
            self.accumulating = false;
        }
        products(live, record, view)?;
        self.timings_ns[3] += began.elapsed().as_nanos() as u64;
        Ok(true)
    }
}
