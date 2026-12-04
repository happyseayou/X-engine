//! Bounded single-producer/single-consumer rings. Kernel transport remains
//! TPACKET_V3; no XDP program or second receiver is installed.
use anyhow::{bail, Result};
use std::{
    collections::BTreeMap,
    ptr::NonNull,
    sync::atomic::{AtomicU64, Ordering},
    time::Instant,
};
use xengine_protocol::{T510SpecHeader as Header, PAYLOAD_BYTES};

#[repr(C)]
struct Slot {
    header: Header,
    payload: [u8; PAYLOAD_BYTES],
}
pub struct Ring {
    base: NonNull<Slot>,
    slots: usize,
    bytes: usize,
    pub producer: AtomicU64,
    pub consumer: AtomicU64,
    pub high_water: AtomicU64,
}
// Each slot has exactly one producer, and is inaccessible to the consumer
// until producer's Release. Consumer's Release protects reuse after copying.
unsafe impl Send for Ring {}
unsafe impl Sync for Ring {}
impl Ring {
    pub fn new(slots: usize) -> Result<Self> {
        let bytes = slots
            .checked_mul(std::mem::size_of::<Slot>())
            .ok_or_else(|| anyhow::anyhow!("ring size overflow"))?;
        let p = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                bytes,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_NORESERVE,
                -1,
                0,
            )
        };
        if p == libc::MAP_FAILED {
            return Err(std::io::Error::last_os_error().into());
        }
        Ok(Self {
            base: NonNull::new(p.cast()).unwrap(),
            slots,
            bytes,
            producer: AtomicU64::new(0),
            consumer: AtomicU64::new(0),
            high_water: AtomicU64::new(0),
        })
    }
    pub fn map_gpu(&self) -> Result<xengine_gpu::MappedHostRegion> {
        // Ring owns this mmap through the processor's Arc until GPU drain.
        Ok(unsafe { xengine_gpu::MappedHostRegion::new(self.base.as_ptr().cast(), self.bytes)? })
    }
    pub fn gpu_view(&self, region: &xengine_gpu::MappedHostRegion) -> xengine_gpu::SpecRingView {
        xengine_gpu::SpecRingView {
            base: region.device,
            first: self.consumer.load(Ordering::Relaxed) % self.slots as u64,
            slots: self.slots as u64,
            slot_bytes: std::mem::size_of::<Slot>() as u64,
            payload_offset: std::mem::offset_of!(Slot, payload) as u64,
        }
    }
    pub fn push(&self, h: Header, payload: &[u8]) -> Result<()> {
        let p = self.producer.load(Ordering::Relaxed);
        let c = self.consumer.load(Ordering::Acquire);
        if p - c >= self.slots as u64 {
            bail!("bounded SPEC ring full")
        }
        if payload.len() != PAYLOAD_BYTES {
            bail!("payload shape")
        };
        unsafe {
            let s = self.base.as_ptr().add(p as usize % self.slots);
            std::ptr::write(std::ptr::addr_of_mut!((*s).header), h);
            std::ptr::copy_nonoverlapping(
                payload.as_ptr(),
                std::ptr::addr_of_mut!((*s).payload).cast::<u8>(),
                PAYLOAD_BYTES,
            )
        }
        self.high_water.fetch_max(p - c + 1, Ordering::Relaxed);
        self.producer.store(p + 1, Ordering::Release);
        Ok(())
    }
    pub fn len(&self) -> u64 {
        self.producer.load(Ordering::Acquire) - self.consumer.load(Ordering::Relaxed)
    }
    pub fn header(&self, offset: usize) -> Option<Header> {
        let c = self.consumer.load(Ordering::Relaxed);
        if self.producer.load(Ordering::Acquire) <= c + offset as u64 {
            return None;
        }
        Some(unsafe {
            std::ptr::read(std::ptr::addr_of!(
                (*self.base.as_ptr().add((c as usize + offset) % self.slots)).header
            ))
        })
    }
    pub fn copy(&self, offset: usize, to: &mut [i16]) {
        assert_eq!(to.len(), PAYLOAD_BYTES / 2);
        let c = self.consumer.load(Ordering::Relaxed);
        assert!(self.producer.load(Ordering::Acquire) > c + offset as u64);
        unsafe {
            let s = self.base.as_ptr().add((c as usize + offset) % self.slots);
            std::ptr::copy_nonoverlapping(
                std::ptr::addr_of!((*s).payload).cast::<u8>(),
                to.as_mut_ptr().cast::<u8>(),
                PAYLOAD_BYTES,
            )
        }
    }
    pub fn advance(&self, n: usize) {
        self.consumer.fetch_add(n as u64, Ordering::Release);
    }
}
impl Drop for Ring {
    fn drop(&mut self) {
        unsafe {
            libc::munmap(self.base.as_ptr().cast(), self.bytes);
        }
    }
}

/// Reordering allocates only on the exceptional, out-of-order path.
#[derive(Clone, Copy, Debug)]
pub struct SequenceGap {
    pub expected_sample0: u64,
    pub received_sample0: u64,
    pub expected_seq_no: u32,
    pub received_seq_no: u32,
    pub missing_packets: u64,
    pub correction_id: u64,
    pub model_tag: u64,
}
pub struct Reorder {
    next: Option<(u64, u64, u32)>,
    pending: BTreeMap<u64, (Header, Vec<u8>)>,
    since: Instant,
    pub gaps: u64,
    gap_first: Option<SequenceGap>,
    gap_last: Option<SequenceGap>,
    pub duplicates: u64,
}
impl Default for Reorder {
    fn default() -> Self {
        Self {
            next: None,
            pending: BTreeMap::new(),
            since: Instant::now(),
            gaps: 0,
            gap_first: None,
            gap_last: None,
            duplicates: 0,
        }
    }
}
impl Reorder {
    pub fn push(&mut self, h: Header, payload: &[u8], ring: &Ring, stride: u64) -> Result<()> {
        if let Some((sample, frame, seq)) = self.next {
            if h.sample0 < sample {
                self.duplicates += 1;
                return Ok(());
            }
            if h.sample0 > sample {
                if !(h.sample0 - sample).is_multiple_of(stride) {
                    bail!("off-grid packet in reorder window");
                }
                let missed = (h.sample0 - sample) / stride;
                if h.frame_id != frame.wrapping_add(missed * 16)
                    || h.seq_no != seq.wrapping_add((missed * 16) as u32)
                {
                    bail!("reordered frame/sequence identity mismatch");
                }
                if let Some((old_header, old_payload)) = self.pending.get(&h.sample0) {
                    if *old_header != h || old_payload.as_slice() != payload {
                        bail!("conflicting duplicate SPEC packet");
                    }
                    self.duplicates += 1;
                    return Ok(());
                }
                if payload.len() != PAYLOAD_BYTES {
                    bail!("payload shape");
                }
                if self.pending.is_empty() {
                    self.since = Instant::now();
                }
                self.pending.insert(h.sample0, (h, payload.to_vec()));
                return self.expire(ring, stride);
            }
            if h.frame_id != frame || h.seq_no != seq {
                bail!("frame/sequence mismatch on continuous sample0")
            }
        }
        self.publish(h, payload, ring, stride)?;
        while let Some((next, _, _)) = self.next {
            let Some((h, p)) = self.pending.remove(&next) else {
                break;
            };
            self.publish(h, &p, ring, stride)?;
        }
        Ok(())
    }
    fn publish(&mut self, h: Header, p: &[u8], ring: &Ring, stride: u64) -> Result<()> {
        if let Some((sample, frame, seq)) = self.next {
            if h.sample0 < sample || !(h.sample0 - sample).is_multiple_of(stride) {
                bail!("sample grid changed while reordering")
            }
            let missed = (h.sample0 - sample) / stride;
            if h.frame_id != frame.wrapping_add(missed * 16)
                || h.seq_no != seq.wrapping_add((missed * 16) as u32)
            {
                bail!("reordered frame/sequence identity mismatch")
            }
        }
        ring.push(h, p)?;
        self.next = Some((
            h.sample0 + stride,
            h.frame_id + 16,
            h.seq_no.wrapping_add(16),
        ));
        Ok(())
    }
    pub fn pending_headers(&self) -> Vec<Header> {
        self.pending.values().map(|(h, _)| *h).collect()
    }
    /// RX has stopped. Publish the bounded out-of-order tail exactly once;
    /// missing sample ranges remain visible in header time and gap counters.
    pub fn finish(&mut self, ring: &Ring, stride: u64) -> Result<()> {
        while !self.pending.is_empty() {
            self.since = Instant::now() - std::time::Duration::from_secs(2);
            self.expire(ring, stride)?;
        }
        Ok(())
    }
    pub fn take_gap_span(&mut self) -> Option<(SequenceGap, SequenceGap)> {
        self.gap_first.take().zip(self.gap_last.take())
    }
    pub fn expire(&mut self, ring: &Ring, stride: u64) -> Result<()> {
        if !self.pending.is_empty()
            && (self.pending.last_key_value().unwrap().0
                - self.next.expect("pending requires a preceding frame").0
                >= 4096 * stride
                || self.since.elapsed().as_secs() >= 1)
        {
            let (_, (h, p)) = self.pending.pop_first().unwrap();
            if let Some((n, _, seq)) = self.next {
                if !(h.sample0 - n).is_multiple_of(stride) {
                    bail!("sample0 residue changed")
                }
                let missing_packets = (h.sample0 - n) / stride;
                self.gaps += missing_packets;
                let gap = SequenceGap {
                    expected_sample0: n,
                    received_sample0: h.sample0,
                    expected_seq_no: seq,
                    received_seq_no: h.seq_no,
                    missing_packets,
                    correction_id: h.correction_id,
                    model_tag: h.model_tag,
                };
                if self.gap_first.is_none() {
                    self.gap_first = Some(gap)
                }
                self.gap_last = Some(gap);
            }
            self.publish(h, &p, ring, stride)?;
            self.since = Instant::now();
            while let Some((n, _, _)) = self.next {
                let Some((h, p)) = self.pending.remove(&n) else {
                    break;
                };
                self.publish(h, &p, ring, stride)?;
            }
        }
        Ok(())
    }
}
pub fn pin(cpu: usize) -> Result<()> {
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_ZERO(&mut set);
        libc::CPU_SET(cpu, &mut set);
        if libc::sched_setaffinity(0, std::mem::size_of_val(&set), &set) != 0 {
            return Err(std::io::Error::last_os_error().into());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn ring_wrap_and_reorder_sequence_wrap() {
        let r = Ring::new(4).unwrap();
        let p = vec![7; 8192];
        let mut q = Reorder::default();
        let mut h = Header::new_with_sample_rate(1, 0, 1, 320_000_000).unwrap();
        h.seq_no = u32::MAX - 15;
        q.push(h, &p, &r, 4096).unwrap();
        r.advance(1);
        let mut h2 = h;
        h2.sample0 += 4096;
        h2.frame_id += 16;
        h2.seq_no = h.seq_no.wrapping_add(16);
        let mut h3 = h2;
        h3.sample0 += 4096;
        h3.frame_id += 16;
        h3.seq_no = h2.seq_no.wrapping_add(16);
        q.push(h3, &p, &r, 4096).unwrap();
        assert_eq!(r.len(), 0);
        q.push(h2, &p, &r, 4096).unwrap();
        assert_eq!(r.len(), 2);
        assert_eq!(r.header(0).unwrap(), h2);
        assert_eq!(r.header(1).unwrap(), h3);
        q.push(h2, &p, &r, 4096).unwrap();
        assert_eq!(q.duplicates, 1);
    }
    #[test]
    fn bounded_ring_preserves_full_iq16_and_fails_explicitly() {
        let r = Ring::new(2).unwrap();
        let h = Header::new(1, 0, 0);
        let mut payload = vec![0; 8192];
        payload[0..2].copy_from_slice(&i16::MIN.to_le_bytes());
        r.push(h, &payload).unwrap();
        r.push(h, &payload).unwrap();
        assert!(r.push(h, &payload).is_err());
        let mut iq = vec![0; 4096];
        r.copy(0, &mut iq);
        assert_eq!(iq[0], -32768);
        r.advance(2);
        r.push(h, &payload).unwrap();
        assert_eq!(r.len(), 1);
    }
    #[test]
    fn missing_packets_count_and_bad_reordered_sequences_rejected() {
        let r = Ring::new(128).unwrap();
        let mut q = Reorder::default();
        let p = vec![0; 8192];
        q.push(Header::new(1, 0, 0), &p, &r, 8192).unwrap();
        for n in 2..=66 {
            q.push(Header::new(1, 0, n), &p, &r, 8192).unwrap()
        }
        q.finish(&r, 8192).unwrap();
        assert_eq!(q.gaps, 1);
        let (first, last) = q.take_gap_span().unwrap();
        assert_eq!(first.expected_sample0, 8192);
        assert_eq!(last.received_sample0, 16384);
        assert_eq!(first.missing_packets, 1);
        assert_eq!(first.expected_seq_no, 16);
        assert_eq!(last.received_seq_no, 32);
        assert!(q.take_gap_span().is_none());
        assert_eq!(r.len(), 66);
        let r = Ring::new(8).unwrap();
        let mut q = Reorder::default();
        q.push(Header::new(1, 0, 0), &p, &r, 8192).unwrap();
        let mut bad = Header::new(1, 0, 2);
        bad.seq_no += 1;
        assert!(q.push(bad, &p, &r, 8192).is_err());
    }
    #[test]
    fn pending_duplicates_are_deduplicated_but_conflicts_never_replace_data() {
        let r = Ring::new(16).unwrap();
        let p = vec![7; PAYLOAD_BYTES];
        let mut q = Reorder::default();
        q.push(Header::new(1, 0, 0), &p, &r, 8192).unwrap();
        let future = Header::new(1, 0, 2);
        q.push(future, &p, &r, 8192).unwrap();
        q.push(future, &p, &r, 8192).unwrap();
        assert_eq!(q.duplicates, 1);
        let mut corrupt = p.clone();
        corrupt[12] ^= 1;
        assert!(q.push(future, &corrupt, &r, 8192).is_err());
        q.push(Header::new(1, 0, 1), &p, &r, 8192).unwrap();
        assert_eq!(r.len(), 3);
        assert_eq!(r.header(2), Some(future));
        let mut iq = vec![0; PAYLOAD_BYTES / 2];
        r.copy(2, &mut iq);
        assert_eq!(iq[6], 0x0707);
        // Closed times cannot be changed by late traffic.
        q.push(future, &corrupt, &r, 8192).unwrap();
        assert_eq!(r.len(), 3);
        assert_eq!(q.duplicates, 2);
    }

    #[test]
    fn network_gap_and_whole_frame_clock_jump_are_distinct() {
        let p = vec![0; PAYLOAD_BYTES];
        let r = Ring::new(16).unwrap();
        let mut q = Reorder::default();
        q.push(Header::new(1, 0, 0), &p, &r, 8192).unwrap();
        q.push(Header::new(1, 0, 3), &p, &r, 8192).unwrap();
        q.finish(&r, 8192).unwrap();
        assert_eq!(q.gaps, 2);
        assert_eq!(r.header(1).unwrap().sample0, 3 * 8192);
        let r = Ring::new(16).unwrap();
        let mut q = Reorder::default();
        q.push(Header::new(1, 0, 0), &p, &r, 8192).unwrap();
        let mut bad = Header::new(1, 0, 1);
        bad.sample0 += 40960; // Same residue; seq/frame did not skip samples.
        assert!(q.push(bad, &p, &r, 8192).is_err());
        assert_eq!(r.len(), 1);
    }

}
