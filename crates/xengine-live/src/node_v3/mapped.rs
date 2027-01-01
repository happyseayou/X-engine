//! Current node data plane built on the proven SPSC mapped SPEC rings.
//! RX copies native payloads. GPU decodes each route when loading shared memory.
use super::*;
use crate::net::Ring;
use xengine_core::node::{input_flags, MISSING};
use xengine_gpu::{MappedHostRegion, RingInput};
use xengine_output::node_pipeline::{OutputScale, ValidRun};
mod prepared;

pub(super) struct RouteRing {
    pub route: xengine_config::node::Route,
    pub ring: Arc<Ring>,
    delta: i128,
    pub(super) group_size: usize,
    pub(super) anomalies: Option<Arc<anomaly::Anomalies>>,
    rejected_until: std::sync::atomic::AtomicU64,
}

#[cfg(test)]
mod tests {
    use super::super::tests::{fixture, packet};
    use super::*;
    #[test]
    fn mixed_quantization_uses_wire_counts_in_ring_and_assembler() {
        check_mixed_quantization(|_, _, _, _| {});
    }

    #[cfg(feature = "cuda")]
    #[test]
    #[ignore = "synthetic packed SPEC, requires local CUDA"]
    fn mixed_quantization_cuda_integer_oracle() {
        let mut gpu = xengine_gpu::GpuCorrelator::new(1, 256, 16).unwrap();
        check_mixed_quantization(|iq, valid, sums, counts| {
            let (actual, n) = gpu.correlate_i64(iq, valid, 1).unwrap();
            assert_eq!(actual, sums);
            assert_eq!(n, counts);
        });
    }

    fn check_mixed_quantization(mut verify: impl FnMut(&[i16], &[u8], &[i64], &[u64])) {
        let (c, mut a) = fixture(2, 1, 0, false);
        let default = approvals::PacketApprovals::new(&c, &a).unwrap();
        for (i, board) in a.iter_mut().enumerate() {
            board.payload_format = (i + 1) as u16;
            board.scale_id = 0x76543210;
            board.scale_mode = 0x101;
        }
        let approved = approvals::PacketApprovals::new(&c, &a).unwrap();
        let mut assembler = Assembler::new_semantic(c.clone(), a.clone(), REORDER).unwrap();
        let rings = allocate_native(&c, 8192,&a).unwrap();
        for r in rings.iter() {
            let bi = r.route.board_id as usize;
            let board = &a[bi];
            for t in (0..4).step_by(1 << board.payload_format) {
                let p = packet(&c, board, r.route.block_index, 3416 + t * 4096);
                let mut h = Header::decode(&p.bytes).unwrap();
                h.payload_format = board.payload_format;
                h.scale_mode = board.scale_mode;
                h.scale_id = board.scale_id;
                h.product_id += h.payload_format;
                h.time_count = 1 << h.payload_format;
                h.quant_clip_mask = if t == 0 { 129 } else { 0 };
                let slots: Vec<_> = (0..h.time_count)
                    .map(|i| {
                        let mut slot = h;
                        slot.time_index = i;
                        slot.sample0 += u64::from(i) * 4096;
                        if i > 0 {
                            slot.quant_clip_mask = 0;
                        }
                        if bi == 1 && i == 2 {
                            slot.correction_flags = 2;
                        }
                        slot
                    })
                    .collect();
                let mut bytes = xengine_protocol::SpecGroup::encode(&slots).unwrap();
                bytes.extend(if bi == 0 {
                    vec![128, 127].repeat(4096)
                } else {
                    vec![0x78; 8192]
                });
                let (g, raw) = xengine_protocol::SpecGroup::datagram(&bytes).unwrap();
                let h = g.headers()[0];
                assert!(default.validate_packet(&h).is_err());
                assert!(board.matches(&h));
                assert!(approved.validate_packet(&h).is_ok());
                let mut wrong = a.clone();
                wrong[bi].payload_format = 3 - h.payload_format;
                assert!(!wrong[bi].matches(&h));
                assert!(approvals::PacketApprovals::new(&c, &wrong)
                    .unwrap()
                    .validate_packet(&h)
                    .is_err());
                assert!(board.clone().extend(wrong[bi].clone(), &c).is_err());
                let mut shifted = h;
                shifted.scale_id ^= 1;
                assert!(approved.validate_packet(&shifted).is_err());
                assert!(r.ring.try_group(g.headers(), raw).unwrap());
                let mut iq = [0; 4096];
                r.ring.copy(t as usize, &mut iq);
                let expected = if bi == 0 { [-128, 127] } else { [-8, 7] };
                assert!(iq.chunks_exact(2).all(|x| x == expected));
                assembler
                    .push_routed(
                        &bytes,
                        p.source_ip,
                        p.source_port,
                        p.destination_ip,
                        p.destination_port,
                    )
                    .unwrap();
            }
            assert_eq!(
                r.ring
                    .quant_clip_packets
                    .each_ref()
                    .map(|v| v.load(Ordering::Relaxed)),
                [1, 0, 0, 0, 0, 0, 0, 1]
            );
        }
        let batch = select_batch(
            &rings,
            4096,
            &c,
            &approved,
            3416,
            2,
            3416 + 8192,
            &BTreeSet::new(),
        )
        .unwrap();
        assert_eq!(batch.spectra, 1);
        let slots=prepared::scatter(std::slice::from_ref(&batch), &rings, &vec![0;rings.len()], 1).unwrap().unwrap();
        assert!(slots.iter().all(|&s|s==0x8100_0000));
        // The IQ4 packet spans this window edge. Its T2 alone is invalid.
        let starts = vec![2; rings.len()];
        let second = select_batch_from(
            &rings,
            4096,
            &c,
            &approved,
            3416 + 8192,
            2,
            3416 + 16384,
            &BTreeSet::new(),
            &starts,
        )
        .unwrap();
        assert_eq!(second.spectra, 1);
        for h in second.headers.iter().flatten() {
            assert_eq!(h.correction_valid(), h.board_id == 0);
        }
        let frames = assembler.drain_before(3416 + 8192).unwrap();
        let tail = assembler.drain_before(3416 + 16384).unwrap();
        assert_eq!(tail.len(), 2);
        for b in &tail[0].blocks {
            assert_eq!(b.valid[..8], [1; 8]);
            assert_eq!(b.valid[8..], [0; 8]);
        }
        for b in &tail[1].blocks {
            assert_eq!(b.valid, [1; 16]);
        }
        assert_eq!(frames.len(), 2);
        for (t,frame) in frames.into_iter().enumerate() {
            for b in frame.blocks {
                for i in 0..16 {
                    let lost=t==0 && matches!(i%8,0|7);
                    assert_eq!(b.valid[i],u8::from(!lost));
                    assert_eq!(b.flags[i],if lost {xengine_core::node::QUANT_CLIP} else {0});
                }
                let (sums, counts) =
                    xengine_core::node::correlate_exact(&b.iq, &b.valid, 1, 256, 16).unwrap();
                verify(&b.iq, &b.valid, &sums, &counts);
                assert_eq!(counts[8], t as u64);
                assert_eq!(&sums[16..18], if t==0 {&[0,0]} else {&[1913, -120]});
            }
        }
    }
    #[test]
    fn fragmented_coverage_counts_joint_validity_in_input_order() {
        let pairs = [[8,8], [8,0], [8,8], [0,0], [0,8], [8,8]];
        let mut valid = Header::new_with_sample_rate(0, 0, 0, 320_000_000).unwrap();
        valid.version = 4;
        valid.correction_flags = 1;
        let mut invalid = valid;
        invalid.correction_flags = 0;
        let mut counts = vec![0; 12];
        for (spectra, headers) in [
            (3, vec![Some(valid), Some(valid), None, Some(valid)]),
            (5, vec![Some(valid), None, Some(valid), Some(valid)]),
            (7, vec![None, None, Some(invalid), Some(valid)]),
        ] {
            let part = Batch {first: 0, spectra, headers, consumed: vec![0; 4]};
            part.add_coverage(2, &pairs, &mut counts);
        }
        assert_eq!(counts, [3,3,3,8,3,3,15,5,15,5,5,15]);
    }
    #[test]
    fn contiguous_scan_handles_wrap_and_preserves_validation_boundaries() {
        let (c,a) = fixture(2,1,0,false);
        let rings = allocate(&c,8192).unwrap();
        let approved = approvals::PacketApprovals::new(&c,&a).unwrap();
        for r in rings.iter() {
            // Empty ring with cursors close to its physical end.
            r.ring.consumer.store(8184, Ordering::Relaxed);
            r.ring.producer.store(8184, Ordering::Relaxed);
            for t in 0..12 {
                let p = packet(&c,&a[r.route.board_id as usize],r.route.block_index,3416+t*4096);
                let (mut h,payload) = Header::decode_datagram(&p.bytes).unwrap();
                if t == 11 { h.correction_id = 999; }
                r.ring.push(h,payload).unwrap();
                if t < 6 { r.ring.advance(1); }
            }
        }
        let first = 3416 + 6*4096;
        let none = BTreeSet::new();
        let b = select_batch(&rings,4096,&c,&approved,first,5,first+5*4096,&none).unwrap();
        assert_eq!(b.spectra,5);
        assert_eq!(b.consumed,vec![5;rings.len()]);
        assert!(continuous_tail(&rings,&vec![8190;rings.len()],&b.headers,4096,5));
        assert!(!continuous_tail(&rings,&vec![8190;rings.len()],&b.headers,4096,6));
        assert_eq!(select_batch(&rings,4096,&c,&approved,first,5,first+3*4096,&none).unwrap().spectra,3);
        assert!(select_batch(&rings,4096,&c,&approved,first,6,first+6*4096,&none).is_err());
    }
    #[test]
    fn bulk_preroll_retains_the_exact_predeclared_grid_and_raw_header() {
        let (c,a)=fixture(2,1,0,false);let rings=allocate(&c,8192).unwrap();
        let start=3416+7*4096;
        for r in rings.iter() {
            let mut expected=None;
            for t in 0..20 {
                if t==3 || t==4 {continue;}
                let p=packet(&c,&a[r.route.board_id as usize],r.route.block_index,3416+t*4096);
                let (h,payload)=Header::decode_datagram(&p.bytes).unwrap();
                if t==7 {expected=Some(h);}
                r.ring.push(h,payload).unwrap();
            }
            assert_eq!(r.prune_before(start).unwrap(),5);
            assert_eq!(r.ring.header(0),expected);
            assert_eq!(r.common(r.ring.header(0).unwrap()).unwrap(),start);
            assert_eq!(r.prune_before(start).unwrap(),0);
            assert_eq!(r.prune_before(start+100*4096).unwrap(),13);
            assert_eq!(r.ring.len(),0);
        }
    }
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
            // A frame arriving behind the committed cursor is diagnosed and
            // excluded. It cannot repair an already closed missing cell.
            let late=select_batch(&rings,stride,&c,&approved,origin+stride,1,origin+2*stride,&BTreeSet::new()).unwrap();
            assert_eq!(late.spectra,0);assert!(late.consumed.iter().all(|n|*n==0));
            for r in rings.iter() {assert_eq!(r.prune_before(origin+stride).unwrap(),1);}
            let missing=select_batch(&rings,stride,&c,&approved,origin+stride,1,origin+2*stride,&BTreeSet::new()).unwrap();
            assert_eq!(missing.spectra,1);assert!(missing.headers.iter().all(Option::is_none));
        }
    }
    #[test]
    fn bounded_isolation_keeps_other_routes_and_recovers_after_repeated_bad_models() {
        let (c,a)=fixture(2,1,0,false);
        let mut rings=allocate(&c,8192).unwrap();
        let stats=Arc::new(anomaly::Anomalies::default());
        let approved=approvals::PacketApprovals::new(&c,&a).unwrap();
        for (i,r) in Arc::get_mut(&mut rings).unwrap().iter_mut().enumerate() {
            r.anomalies=Some(stats.clone());
            for t in 0..18 {
                let p=packet(&c,&a[r.route.board_id as usize],r.route.block_index,3416+t*4096);
                let (mut h,payload)=Header::decode_datagram(&p.bytes).unwrap();
                if i==0 && t<16 {h.model_tag+=1;}
                if i==0 && t==16 {h.correction_flags=2;}
                r.ring.push(h,payload).unwrap();
            }
        }
        let mut first=3416;
        for n in [16,1,1] {
            let batch=select_batch(&rings,4096,&c,&approved,first,18,3416+18*4096,&BTreeSet::new()).unwrap();
            assert_eq!(batch.spectra,n);
            for (i,h) in batch.headers.iter().enumerate() {
                assert_eq!(h.is_none(),if n==16 {i==0} else {first==3416+16*4096 && i%2==0});
                rings[i].ring.advance(batch.consumed[i]);
            }
            first+=4096*n as u64;
        }
        assert_eq!(stats.status()["by_reason"]["model"],"16");
        assert_eq!(stats.status()["by_reason"]["block_context"],(rings.len()/2).to_string());
        assert!(rings.iter().all(|r|r.ring.len()==0));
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

#[cfg(test)]
pub(super) fn allocate(c: &Contract, slots: usize) -> Result<Rings> {
    allocate_routes(c,slots,false, |_| Ok(0))
}
#[cfg(test)]
pub(super) fn allocate_native(c:&Contract,slots:usize,approvals:&[Approval])->Result<Rings>{
    allocate_rx(c,slots,approvals,false)
}
pub(super) fn allocate_rx(c:&Contract,slots:usize,approvals:&[Approval],dma:bool)->Result<Rings>{
    allocate_routes(c,slots,dma,|id| approvals.iter().find(|a|a.board_id==id)
        .map(|a|a.payload_format).context("missing approved Ring format"))
}
pub(super) fn allocate_routes(c:&Contract,slots:usize,dma:bool,format:impl Fn(u16)->Result<u16>)->Result<Rings>{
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
                group_size:1usize<<format(b.board_id)?,
                anomalies:None,
                rejected_until:Default::default(),
                ring: Arc::new(Ring::allocate(slots,format(b.board_id)?,dma)?),
                delta: i128::from(decimal(&b.common_anchor_sample0)?)
                    - i128::from(decimal(&b.local_anchor_sample0)?),
            });
        }
    }
    Ok(Arc::new(rings))
}
impl RouteRing {
    pub(super) fn common(&self, h: Header) -> Result<u64> {
        Ok(u64::try_from(i128::from(h.sample0) + self.delta)
            .context("normalized sample0 overflow")?)
    }
    fn prune_before(&self,bound:u64)->Result<usize> {
        let n=self.ring.len() as usize;
        if n==0 || self.common(self.ring.header(0).context("preroll head")?)? >= bound {return Ok(0);}
        if self.common(self.ring.header(n-1).context("preroll tail")?)? < bound {self.ring.advance(n);return Ok(n);}
        let (mut lo,mut hi)=(0,n);
        while lo<hi {
            let mid=lo+(hi-lo)/2;
            if self.common(self.ring.header(mid).context("preroll ring slot")?)?<bound {lo=mid+1;} else {hi=mid;}
        }
        self.ring.advance(lo);
        Ok(lo)
    }
    fn prune_position(&self,first:u64,bound:u64)->Result<u64> {
        let end=self.ring.producer.load(Ordering::Acquire);
        let (mut lo,mut hi)=(first,end);
        while lo<hi {
            let mid=lo+(hi-lo)/2;
            if self.common(self.ring.header_at(mid).context("reserved header lost before GPU release")?)?<bound {lo=mid+1;} else {hi=mid;}
        }
        Ok(lo)
    }
}
fn same_context(a: Option<Header>, b: Option<Header>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(a), Some(b)) => {
            a.correction_identity()==b.correction_identity() && a.contract()==b.contract() && a.correction_flags==b.correction_flags
        }
        _ => false,
    }
}
#[inline]
fn packet_context(h:&Header)->(xengine_protocol::CorrectionIdentity,xengine_protocol::StreamContract,u32,[u8;3]) {
    (h.correction_identity(),h.contract(),h.correction_flags,h.quality_masks())
}
#[inline]
fn within_execution_bounds(h: &Header) -> bool {
    h.sample0 >= h.model_reference_sample0
    && h.sample0 < h.model_valid_until_sample0
    && (!h.correction_valid() || h.sample0 >= h.effective_sample0)
    && (h.source_epoch == 0
        || (h.sample0 >= h.independent.source_reference_sample0
            && h.sample0 < h.independent.source_valid_until_sample0))
}

// The first spectrum has already been checked against the approval history
// and across blocks. Most batches are complete and unchanged. Walk each
// route sequentially, so header cache lines are read once instead of
// interleaving 32 independent streams. On any exception leave the batch
// untouched for the regular time-ordered boundary and gap checks.
fn continuous_tail(
    rings: &[RouteRing], starts: &[u64], first_headers: &[Option<Header>],
    stride: u64, count: usize,
) -> bool {
    rings.iter().enumerate().all(|(i, r)| {
        let Some(first) = first_headers[i].as_ref() else { return false };
        let Some(end) = starts[i].checked_add(count as u64) else { return false };
        // A packed packet crossing the end must also pass its remaining slots.
        let end=end.next_multiple_of(r.group_size as u64);
        if r.ring.producer.load(Ordering::Acquire) < end { return false; }
        let expected = packet_context(first);
        let mut sample = first.sample0;
        for index in starts[i]+1..end {
            let Some(next) = sample.checked_add(stride) else { return false };
            sample = next;
            let Some(h) = r.ring.header_at(index) else { return false };
            if h.sample0 != sample || packet_context(&h) != expected || !within_execution_bounds(&h) {
                return false;
            }
        }
        true
    })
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
    let starts=rings.iter().map(|r|r.ring.consumer.load(Ordering::Acquire)).collect::<Vec<_>>();
    select_batch_from(rings,stride,c,approved,first,maximum,until,missing,&starts)
}
fn select_batch_from(
    rings:&[RouteRing],stride:u64,c:&Contract,approved:&approvals::PacketApprovals,
    first:u64,maximum:usize,until:u64,missing:&BTreeSet<u16>,starts:&[u64],
) -> Result<Batch> {
    ensure!(starts.len()==rings.len(),"prepared ring position shape");
    let mut result = Batch {
        first,
        spectra: 0,
        headers: vec![None; rings.len()],
        consumed: vec![0; rings.len()],
    };
    let mut current = vec![None; rings.len()];
    // The reference context is fixed for the entire batch. Construct it once
    // per route instead of rebuilding its full identity for every spectrum.
    let mut first_context=vec![None;rings.len()];
    let mut rejected=Vec::new();
    let origin=decimal(&c.start_sample0)?;
    for t in 0..maximum {
        rejected.clear();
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
            if let Some(h) = r.ring.header_at(starts[i]+result.consumed[i] as u64) {
                let common = r.common(h)?;
                ensure!(common%stride==first%stride,
                    "ring spectrum grid changed: board={} block={} received={common} expected={time} origin={origin}",r.route.board_id,r.route.block_index);
                if common<time {
                    // A producer can refill an empty route after selection
                    // has inspected it. Retry this uncommitted batch; the next
                    // pruning pass diagnoses frames older than the fixed cursor.
                    result.spectra=0;result.consumed.fill(0);result.headers.fill(None);
                    return Ok(result);
                }
                if common == time {
                    let index=starts[i]+result.consumed[i] as u64;
                    let mut failure=None;
                    if t == 0 || Some(packet_context(&h)) != first_context[i] || !within_execution_bounds(&h) {
                        if let Err(e)=approved.validate_packet(&h) {failure=Some((h,e));}
                        changed |= failure.is_none();
                    }
                    // Slow path only. Never credit an earlier subslot of a malformed group.
                    if r.group_size>1 && (t==0 || h.time_index==0) && failure.is_none() {
                        for offset in 1..r.group_size-h.time_index as usize {
                            let sub=r.ring.header_at(index+offset as u64).context("partial published group")?;
                            if let Err(e)=approved.validate_packet(&sub) {failure=Some((sub,e));break;}
                        }
                    }
                    if let Some((bad,error))=failure {
                        let Some(stats)=&r.anomalies else {return Err(error)};
                        // Finish the valid prefix first. Consume the rejected cell without
                        // ever mapping it into the GPU scatter list.
                        changed |= result.headers[i].is_some();
                        let skip=r.group_size-h.time_index as usize;
                        let end=index+skip as u64;
                        if r.rejected_until.swap(end,Ordering::Relaxed)<end {
                            stats.reject(&c.observation_id,"model",Some(&bad),||
                                anomaly::model_detail(approved,&bad,&error));
                        }
                        rejected.push((i,skip));
                        continue;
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
        for &(i,skip) in &rejected {result.consumed[i]+=skip;}
        if t == 0 {
            for board in 0..c.boards.len() {
                let mut reference = None;
                for block in current.chunks(c.boards.len()) {
                    if let Some(h) = block[board] {
                        if let Some(previous) = reference {
                            if !same_context(Some(previous), Some(h)) || !h.same_spectrum_group(&previous) {
                                let Some(stats)=&rings[board].anomalies else {
                                    anyhow::bail!("frequency blocks cross board execution identities/validity")
                                };
                                // There is no authoritative block. Mask just this board at
                                // this time, retaining every other board's independent data.
                                for i in (board..rings.len()).step_by(c.boards.len()) {
                                    if let Some(slot)=current[i].take() {
                                        let end=starts[i]+(rings[i].group_size-slot.time_index as usize) as u64;
                                        if rings[i].rejected_until.swap(end,Ordering::Relaxed)<end {
                                            stats.reject(&c.observation_id,"block_context",Some(&slot),||
                                                format!("conflicting block {} vs {}; contexts {:?} vs {:?}",previous.block_index,h.block_index,packet_context(&previous),packet_context(&h)));
                                        }
                                        result.consumed[i]+=1;
                                    }
                                }
                                break;
                            }
                        }
                        reference = Some(h);
                    }
                }
            }
        }
        if t == 0 {
            result.headers.clone_from(&current);
            // A route's normalization delta is constant. The first common
            // timestamp plus an exact raw stride proves every common time.
            if maximum > 1
                && ((maximum - 1) as u64).checked_mul(stride)
                    .and_then(|offset| first.checked_add(offset)).is_some_and(|last| last < until)
                && continuous_tail(rings, starts, &result.headers, stride, maximum)
            {
                result.spectra = maximum;
                result.consumed.fill(maximum);
                return Ok(result);
            }
            for (context,h) in first_context.iter_mut().zip(&current) {
                *context=h.as_ref().map(packet_context);
            }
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

#[derive(Clone)]
struct Batch {
    first: u64,
    spectra: usize,
    headers: Vec<Option<Header>>,
    consumed: Vec<usize>,
}
impl Batch {
    // Counts follow the actual board associated with each input, including
    // arbitrary input permutations. Never infer joint validity from marginal totals.
    fn add_coverage(&self, boards: usize, pair_lanes: &[[usize; 2]], counts: &mut [u64]) {
        debug_assert_eq!(counts.len() * boards, self.headers.len() * pair_lanes.len());
        for (headers, block) in self.headers.chunks_exact(boards)
            .zip(counts.chunks_exact_mut(pair_lanes.len()))
        {
            let valid = |i: usize| headers[i / 8].is_some_and(|h| h.input_valid((i % 8) as u8));
            if headers.iter().all(|h| h.is_some_and(|h| h.correction_valid() && h.invalid_lanes()==0)) {
                for count in block {
                    *count += self.spectra as u64;
                }
            } else {
                for (&[left, right], count) in pair_lanes.iter().zip(block) {
                    if valid(left) && valid(right) {
                        *count += self.spectra as u64;
                    }
                }
            }
        }
    }
}

pub(super) struct DataPlane {
    // Destruction order: GPU completes all calls, mappings unregister, then
    // the final ring Arcs can free their mmap allocations.
    gpu: GpuCorrelator,
    mapped: Vec<MappedHostRegion>,
    pub rings: Rings,
    inputs: Vec<RingInput>,
    pair_lanes: Vec<[usize; 2]>,
    route_valid: Vec<u8>,
    seen_producer: Vec<u64>,
    next: Option<u64>,
    high: u64,
    stride: u64,
    batch: usize,
    memory: xengine_gpu::RingMemory,
    timings_ns: [u64; 4],
    pub(super) diagnostics: Option<diagnostics::Sink>,
    released: Option<Instant>,
    wait_since: Option<Instant>,
    accumulating: bool,
    raw_oracle_done: bool,
    last_batch: Instant,
    pub(super) batches: u64,
    spectra: u64,
    batch_sizes: [u64; 4],
    last_diagnostic: Instant,
    streaming: Option<Config>,
    prepared: Option<prepared::Stage>,
}
// Only synchronized CUDA objects cross threads. Mappings are dropped before
// the backing rings, including on cache eviction or failed preparation.
pub(super) struct Resident {
    gpu: GpuCorrelator,
    mapped: Vec<MappedHostRegion>,
    pub rings: Rings,
}
unsafe impl Send for Resident {}

impl Resident {
    pub fn reset(&mut self,c:&Contract)->Result<()> {
        for route in Arc::get_mut(&mut self.rings).context("ring observer still active")? {
            let b=c.boards.iter().find(|b|b.board_id==route.route.board_id).context("board removed")?;
            route.delta=i128::from(decimal(&b.common_anchor_sample0)?)-i128::from(decimal(&b.local_anchor_sample0)?);
            route.anomalies=None;
            route.rejected_until=Default::default();
            route.ring.reset_parked()?;
        }
        Ok(())
    }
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
        Self::resume(c,Resident{gpu,mapped,rings},batch,memory)
    }
    pub(super) fn park(mut self)->Resident {
        drop(self.prepared.take());
        Resident{gpu:self.gpu,mapped:self.mapped,rings:self.rings}
    }
    pub(super) fn resume(c:&Contract, resident:Resident,batch:usize,memory:xengine_gpu::RingMemory)->Result<Self>{
        let Resident{mut gpu,mapped,rings}=resident;
        let inputs: Vec<RingInput> = c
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
        // Allocate pinned output/staging buffers and launch the selected CUDA
        // kernel before RX admission. Every validity bit is zero: no payload
        // is read, no hardware sample is consumed, and no science is credited.
        // The received-payload oracle below still runs on actual science data.
        let views = rings.iter().zip(&mapped).map(|(r,m)|r.ring.gpu_view(m)).collect::<Vec<_>>();
        let (warm_sum,warm_count) = unsafe {
            gpu.correlate_node_rings(&views,&vec![0;rings.len()],c.boards.len(),&inputs,1,memory)?
        };
        ensure!(warm_sum.iter().all(|&v|v==0) && warm_count.iter().all(|&v|v==0),
            "zero-validity startup warmup produced a scientific contribution");
        Ok(Self {
            gpu,
            mapped,
            pair_lanes: c.pairs().into_iter()
                .map(|pair| pair.map(|i| inputs[i as usize].board as usize * 8 + inputs[i as usize].lane as usize))
                .collect(),
            route_valid: vec![0; rings.len()],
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
            diagnostics: None,
            released: None,
            wait_since: None,
            accumulating: false,
            raw_oracle_done: false,
            last_batch: Instant::now(),
            batches: 0,
            spectra: 0,
            batch_sizes: [0;4],
            last_diagnostic: Instant::now(),
            streaming: None,
            prepared: None,
        })
    }
    pub fn configure_streaming(&mut self,config:&Config) {
        self.streaming=config.prepare_cpu.map(|_|config.clone());
    }
    pub fn update_approvals(&mut self,approved:&approvals::PacketApprovals) {
        if let Some(stage)=&self.prepared {stage.update_approvals(approved);}
    }
    pub fn timing(&self) -> Value {
        let headers=self.timings_ns[1]+self.prepared.as_ref().map(|s|s.headers_ns()).unwrap_or(0);
        json!({"observe_ms":self.timings_ns[0] as f64/1e6,"headers_ms":headers as f64/1e6,"gpu_ms":self.timings_ns[2] as f64/1e6,"integration_ms":self.timings_ns[3] as f64/1e6})
    }
    fn observe(&mut self, c: &Contract, view: &Arc<Mutex<View>>, bound: bool) -> Result<()> {
        let mut v = view.lock();
        if self.last_diagnostic.elapsed()>=Duration::from_secs(1) {
            if let Some(display)=&v.display {
                let high=self.rings.iter().any(|r|r.ring.len()>r.ring.capacity() as u64/4)
                    || self.prepared.as_ref().is_some_and(|s|s.queued()>=4);
                display.pressure(high);
            }
            v.compute["pipeline"] = json!({"scope":"lifetime_science_batches_excluding_startup_warmup",
                "batches":self.batches.to_string(),"spectra":self.spectra.to_string(),
                "mean_batch_spectra":if self.batches==0 {0.} else {self.spectra as f64/self.batches as f64},
                "batch_size_upper_bounds":[32,128,256,self.batch],"batch_size_counts":self.batch_sizes,
                "timing":self.timing(),"maximum_pending_route_packets":self.rings.iter().map(|r|r.ring.packet_depth(r.ring.len())).max().unwrap_or(0),
                "maximum_route_high_water":self.rings.iter().map(|r|r.ring.packet_depth(r.ring.high_water.load(Ordering::Relaxed))).max().unwrap_or(0),
                "mode":if self.streaming.is_some() {"bounded_streaming"} else {"inline_preparation"},
                "queued_prepared_batches":self.prepared.as_ref().map(|s|s.queued()).unwrap_or(0)});
            self.last_diagnostic=Instant::now();
        }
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
        // This loop also handles bind_grid, so draining cannot race a bind.
        // Fixed grids must retain packets at or after the declared boundary.
        let origin=if super::probe_first(c) {u64::MAX} else {decimal(&c.start_sample0)?};
        if probe.frozen.is_some() {

            let mut discarded=0;
            for r in self.rings.iter() {discarded+=r.prune_before(origin)? as u64;}
            view.lock().discarded_preroll+=discarded;
            return Ok(discarded>0);
        }
        let (mut accepted, mut rejected) = (0u64, 0u64);
        let mut discarded=0u64;

        let mut evidence = None;
        for r in self.rings.iter() {
            let n = r.ring.len().min(2) as usize;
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
            discarded+=r.prune_before(origin)? as u64;
        }
        let mut v = view.lock();

        v.rejected_probe_packets += rejected;
        v.discarded_preroll+=discarded;
        if let Some(e) = evidence {
            v.probe = e;
        }
        Ok(accepted + rejected > 0)
    }
    fn runs(&self, c: &Contract, batch: &Batch) -> Vec<ValidRun> {
        self.runs_for_range(c, batch, batch.first, batch.spectra)
    }
    fn runs_for_range(&self, c: &Contract, batch: &Batch, first: u64, spectra: usize) -> Vec<ValidRun> {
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
                            headers[input.board as usize].is_some_and(|h| h.input_valid(input.lane as u8)),
                        )
                    })
                    .collect();
                let flags = self
                    .inputs
                    .iter()
                    .map(|input| match headers[input.board as usize] {
                        None => MISSING,
                        Some(h) => input_flags(&h, input.lane as u8),
                    })
                    .collect();
                ValidRun {
                    first_sample0: first.to_string(),
                    spectra: spectra as u64,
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
                        .map(|h| h.as_ref().map(OutputScale::from))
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
        view: &Arc<Mutex<View>>,
        draining: bool,
    ) -> Result<bool> {
        let began = Instant::now();
        self.observe(c, view, bound)?;
        self.timings_ns[0] += began.elapsed().as_nanos() as u64;
        if !bound {
            return self.probe(c, approved, probe, view);
        }
        let waiting=*self.wait_since.get_or_insert_with(Instant::now);
        if let Some(config)=self.streaming.clone() {
            if self.prepared.is_none() {
                self.prepared=Some(prepared::Stage::start(c.clone(),self.rings.clone(),approved.clone(),config,view.clone())?);
            }
            let stage=self.prepared.as_ref().unwrap();
            let Some(job)=stage.receive(draining)? else {return Ok(false);};
            if job.preroll_discarded+job.late_discarded>0 {
                let mut v=view.lock();v.discarded_preroll+=job.preroll_discarded;v.late_packets+=job.late_discarded;
            }
            if job.batch.spectra==0 {
                for (r,end) in self.rings.iter().zip(job.release_through) {r.ring.release_through(end)?;}
                return Ok(true);
            }
            let timing=diagnostics::Batch{ready_wait:waiting.elapsed(),preparation:job.preparation,
                prepared:stage.queued(),..Default::default()};
            self.wait_since=None;
            return self.consume(c,job.batch,&job.starts,&job.release_through,live,view,job.group,timing);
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
            discarded+=r.prune_before(self.next.unwrap_or(origin))? as u64;
        }
        if discarded + quarantined > 0 {
            let mut v = view.lock();
            if self.next.is_none() {v.discarded_preroll+=discarded;} else {v.late_packets+=discarded;}
            v.quarantined_packets += quarantined;
        }
        if self.next.is_none() {
            // Arrival order must never choose a different science start.
            // Missing first frames retain their declared times and validity.
            self.next=Some(origin);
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
            if lc.integration_spectra.is_none() {lc.dump_ms = 100;}
            lc.start_sample0 = (origin + (first - origin) / BASE * BASE).to_string();
            *live = Some(Recorder::live(lc, self.batch)?);
        }
        let maximum = live
            .as_mut()
            .unwrap()
            .mapped_batch_limit(first, self.batch)?;
        let available=((until-first)/self.stride) as usize;
        // Amortize launch, synchronization and provenance work over a full
        // batch. This changes wall-clock latency only: the fixed sample grid,
        // integration endpoints and execution-context splits remain exact.
        if !draining && available<maximum
            && self.last_batch.elapsed()<Duration::from_millis(8) {
            return Ok(false);
        }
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
        let starts=self.rings.iter().map(|r|r.ring.consumer.load(Ordering::Acquire)).collect::<Vec<_>>();
        let release=self.rings.iter().zip(&batch.consumed).map(|(r,n)|r.ring.consumer.load(Ordering::Acquire)+*n as u64).collect::<Vec<_>>();
        let timing=diagnostics::Batch{ready_wait:began.saturating_duration_since(waiting),preparation:began.elapsed(),..Default::default()};
        self.wait_since=None;
        self.consume(c,batch,&starts,&release,live,view,None,timing)
    }
    fn consume(&mut self,c:&Contract,batch:Batch,starts:&[u64],release:&[u64],
        live:&mut Option<Recorder>,view:&Arc<Mutex<View>>,
        group:Option<prepared::Group>,mut timing:diagnostics::Batch) -> Result<bool> {
        let first=batch.first;
        timing.first=first;
        timing.spectra=batch.spectra;
        if live.is_none() {
            let mut lc=c.clone();if lc.integration_spectra.is_none() {lc.dump_ms=100;}*live=Some(Recorder::live(lc,self.batch)?);
        }
        let views = self
            .rings
            .iter()
            .zip(&self.mapped)
            .zip(starts)
            .map(|((r, m),start)| {
                let mut v = r.ring.gpu_view_at(m,*start);
                if self.memory == xengine_gpu::RingMemory::Staged {
                    v.base = m.host_address();
                }
                v
            })
            .collect::<Vec<_>>();
        let single = if group.is_none() {
            prepared::scatter(std::slice::from_ref(&batch), &self.rings, starts, batch.spectra)?
        } else { None };
        let frame_slots=group.as_ref().and_then(|g|g.slots.as_deref()).or(single.as_deref());
        self.route_valid.fill(0);
        let parts = group.as_ref().map(|g| g.parts.as_slice()).unwrap_or(std::slice::from_ref(&batch));
        for part in parts {
            for (dst, h) in self.route_valid.iter_mut().zip(&part.headers) {
                *dst |= u8::from(h.as_ref().is_some_and(|h| h.correction_valid()));
            }
        }
        let valid = self.route_valid.as_slice();
        if !self.raw_oracle_done
            && !self.accumulating
            && batch.spectra >= 2
            && valid.iter().all(|v| *v == 1)
            && frame_slots.is_none()
        {
            let check = batch.spectra.min(32);
            let actual = unsafe {
                self.gpu.correlate_node_rings(
                    &views,
                    valid,
                    c.boards.len(),
                    &self.inputs,
                    check,
                    self.memory,
                )?
            };
            let mut iq = vec![vec![0i16; check * 4096]; self.rings.len()];
            for ((r, values),start) in self.rings.iter().zip(&mut iq).zip(starts) {
                for (t, frame) in values.chunks_exact_mut(4096).enumerate() {
                    r.ring.copy_at(*start+t as u64, frame);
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
        if c.integration_spectra.is_some() {
            return self.consume_windows(c,&batch,group.as_ref(),&views,frame_slots,release,live,view,timing);
        }
        // SPSC consumers advance only after CUDA has synchronously finished.
        let began = Instant::now();
        unsafe {
            self.gpu.accumulate_node_slots(
                &views,
                valid,
                c.boards.len(),
                &self.inputs,
                batch.spectra,
                self.memory,
                !self.accumulating,
                frame_slots,
            )?
        };
        if self.diagnostics.is_some() {
            let mut v=timing.lock(view);
            for p in parts {v.signal.add(c,&self.rings,p.first,p.spectra,&p.headers);}
        }
        self.accumulating = true;
        self.last_batch=Instant::now();
        self.batches+=1;
        self.spectra+=batch.spectra as u64;
        self.batch_sizes[match batch.spectra {0..=32=>0,33..=128=>1,129..=256=>2,_=>3}]+=1;
        timing.gpu=began.elapsed();
        let began = Instant::now();
        if let Some(g)=group {
            for part in g.parts {
                let runs=self.runs(c,&part);
                live.as_mut().unwrap().ingest_mapped_metadata(part.first,part.spectra,runs)?;
            }
        } else {
            let runs=self.runs(c,&batch);
            live.as_mut().unwrap().ingest_mapped_metadata(first,batch.spectra,runs)?;
        }
        self.release(release,&mut timing)?;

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
        products(live, view)?;
        timing.integration=began.elapsed();
        self.account(timing);
        Ok(true)
    }
    fn consume_windows(&mut self,c:&Contract,batch:&Batch,group:Option<&prepared::Group>,views:&[xengine_gpu::SpecRingView],slots:Option<&[u32]>,release:&[u64],live:&mut Option<Recorder>,view:&Arc<Mutex<View>>,mut timing:diagnostics::Batch)->Result<bool> {
        let begin=Instant::now();
        let l=live.as_ref().context("live window")?;
        let mut n=l.integration_spectra()?.context("integer-spectrum window")?;
        let finish=batch.first+batch.spectra as u64*self.stride;
        let (pending, cuts, mut revision) = {
            let v = timing.lock(view);
            (v.pending_integration.clone(), v.outputs.boundaries().chain(v.phases.boundaries()).collect::<Vec<_>>(), v.integration_revision)
        };
        let mut boundary=l.mapped_interval_end();let mut cursor=batch.first;
        let mut plan=Vec::new();let mut descriptors=Vec::new();
        while cursor<finish {
            if let Some(p)=pending.as_ref().filter(|p|p.at==cursor){n=p.spectra;revision=p.revision;boundary=cursor.checked_add(n*self.stride).context("window time overflow")?;}
            let forced = cuts.iter().copied().chain(pending.as_ref().map(|p| p.at)).filter(|&t| t > cursor).min();
            let end=finish.min(boundary).min(forced.unwrap_or(u64::MAX));
            let closed=end==boundary || Some(end)==forced;
            let reason=if end<boundary && closed {if pending.as_ref().is_some_and(|p|p.at==end){"reconfigured"}else{"stopped"}}else{"complete"};
            descriptors.push([((cursor-batch.first)/self.stride) as u32,((end-cursor)/self.stride) as u32]);
            plan.push((cursor,end,n,revision,closed,reason));
            if closed {boundary=end.checked_add(n*self.stride).context("window overflow")?;}
            cursor=end;
        }
        let gpu_start=Instant::now();
        unsafe {self.gpu.accumulate_windows(views,&self.route_valid,c.boards.len(),&self.inputs,batch.spectra,self.memory,!self.accumulating,slots,&descriptors)?;}
        timing.gpu=gpu_start.elapsed();
        let parts=group.map(|g|g.parts.as_slice()).unwrap_or(std::slice::from_ref(batch));
        // correlate_node_impl has synchronized the CUDA stream. All remaining
        // work uses owned headers and device products, never the RX payload.
        self.release(release, &mut timing)?;
        let mut coverage_counts = vec![0; self.rings.len() / c.boards.len() * self.pair_lanes.len()];
        for part in parts {
            part.add_coverage(c.boards.len(), &self.pair_lanes, &mut coverage_counts);
        }
        {let mut v=timing.lock(view);
        if self.diagnostics.is_some() {
            for p in parts {v.signal.add(c,&self.rings,p.first,p.spectra,&p.headers);}
        }
        if let Some(coverage)=&mut v.coverage {let status=coverage.observe_frames(batch.spectra as u64,coverage_counts)?;v.compute["coverage"]=status;}}
        for (output,(cursor,end,n,revision,closed,reason)) in plan.into_iter().enumerate() {
            if live.as_ref().unwrap().integration_spectra()?!=Some(n) || timing.lock(view).integration_revision!=revision {
                live.as_mut().unwrap().reconfigure(n,revision)?;
                let mut v=timing.lock(view);v.integration_spectra=n;v.integration_revision=revision;v.pending_integration=None;
            }
            if closed && end<live.as_ref().unwrap().mapped_interval_end(){live.as_mut().unwrap().cut_at(end,reason)?;}
            for p in parts {
                let a=cursor.max(p.first);let b=end.min(p.first+p.spectra as u64*self.stride);
                if a < b {
                    let spectra = ((b - a) / self.stride) as usize;
                    let runs = self.runs_for_range(c, p, a, spectra);
                    live.as_mut().unwrap().ingest_mapped_metadata(a, spectra, runs)?;
                }
            }
            self.accumulating=true;
            if closed {
                let (sum,count)=self.gpu.window_products(output)?;
                live.as_mut().unwrap().set_mapped_products(sum,count)?;
                live.as_mut().unwrap().advance_mapped(end)?;
                self.accumulating=false;
                products(live,view)?;
            }
        }
        self.next=Some(finish);self.last_batch=Instant::now();self.batches+=1;self.spectra+=batch.spectra as u64;
        self.batch_sizes[match batch.spectra {0..=32=>0,33..=128=>1,129..=256=>2,_=>3}]+=1;
        let mut v=timing.lock(view);v.last=Instant::now();v.processed=finish;v.window_start=live.as_ref().unwrap().interval_start();v.window_end=live.as_ref().unwrap().mapped_interval_end();
        drop(v);
        timing.integration=begin.elapsed().saturating_sub(timing.gpu);
        self.account(timing);
        Ok(true)
    }
    fn release(&mut self, release:&[u64], timing:&mut diagnostics::Batch) -> Result<()> {
        for (r,end) in self.rings.iter().zip(release) {
            timing.before_release=timing.before_release.max(r.ring.packet_depth(r.ring.len()));
            r.ring.release_through(*end)?;
        }
        let now=Instant::now();
        timing.release_interval=self.released.replace(now).map(|t|now.duration_since(t));
        Ok(())
    }
    fn account(&mut self, timing:diagnostics::Batch) {
        self.timings_ns[2]+=timing.gpu.as_nanos() as u64;
        self.timings_ns[3]+=timing.integration.as_nanos() as u64;
        if let Some(sink)=&self.diagnostics {sink.offer(timing);}
    }
    pub fn seal_partial(&mut self,live:&mut Option<Recorder>,view:&Arc<Mutex<View>>,reason:&str)->Result<()> {
        let end=self.next.unwrap_or(0);
        if let Some(l)=live.as_mut() {if self.accumulating && end>l.interval_start(){
            l.cut_at(end,reason)?;let (sum,count)=self.gpu.window_products(usize::MAX)?;
            l.set_mapped_products(sum,count)?;l.advance_mapped(end)?;self.accumulating=false;
        }}
        products(live,view)?;if let Some(l)=live.as_ref(){let mut v=view.lock();v.window_start=l.interval_start();v.window_end=l.mapped_interval_end();}Ok(())
    }

}

#[cfg(all(test,feature="cuda"))]
#[test]
#[ignore="native CUDA mapped memory; synthetic DMA cells, no NIC"]
fn parked_gpu_rebinds_on_a_new_thread_without_carrying_sums() {
    let (mut c,_) = super::tests::fixture(1,4,0,true);
    let memory=xengine_gpu::RingMemory::Mapped;
    xengine_gpu::memory_info(0).unwrap();
    let rings=allocate_routes(&c,8192,true,|_|Ok(0)).unwrap();
    let mut data=DataPlane::new(&c,rings,64,memory).unwrap();
    let ring=&data.rings[0].ring;
    let pool=ring.pool.as_ref().unwrap();
    let id=pool.free.try_recv().unwrap() as usize;
    // Exactly one synthetic cell, exclusively held until the synchronous launch.
    let payload=unsafe {std::slice::from_raw_parts_mut((pool.base+id*crate::net::CELL+768) as *mut u8,8192)};
    payload.fill(1);
    let mut h=Header::new(0,0,0);
    h.version=8;
    h.spec_status_flags|=1<<27;
    ring.push(h,payload).unwrap();
    let views=[ring.gpu_view(&data.mapped[0])];
    let (sum,count)=unsafe{data.gpu.correlate_node_rings(&views,&[1],1,&data.inputs,1,memory)}.unwrap();
    assert!(sum[0]>0 && count[0]==1);
    let mut resident=data.park();
    c.observation_id="second".into();
    c.boards[0].common_anchor_sample0="5000".into();
    thread::spawn(move ||{
        xengine_gpu::memory_info(0).unwrap();
        resident.reset(&c).unwrap();
        let mut data=DataPlane::resume(&c,resident,64,memory).unwrap();
        assert!(!data.accumulating && !data.raw_oracle_done && data.next.is_none());
        assert!(data.rings[0].ring.header_at(0).is_none());
        let (sum,count)=data.gpu.node_products().unwrap();
        assert!(sum.iter().all(|&x|x==0) && count.iter().all(|&n|n==0));
    }).join().unwrap();
}
