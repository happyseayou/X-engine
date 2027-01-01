//! Bounded single-producer/single-consumer rings. The default transport uses
//! TPACKET_V3; no XDP program or second receiver is installed.
use anyhow::{bail, Context, Result};
mod residency;
pub(crate) use residency::verify_host_pages;
use std::{
    collections::BTreeMap,
    ptr::NonNull,
    sync::atomic::{AtomicU64, Ordering},
    time::Instant,
};
use xengine_protocol::{T510SpecHeader as Header, PAYLOAD_BYTES};

// RX and compute own separate cursors. Keep their cache lines independent;
// neither side should invalidate the other's cursor on every packet/batch.
#[repr(align(128))]
#[derive(Default)]
pub struct Cursor(AtomicU64);
impl std::ops::Deref for Cursor {
    type Target=AtomicU64;
    fn deref(&self)->&AtomicU64 {&self.0}
}

// The first bytes of the CUDA mapping are a logical-packet -> DMA cell
// table. The NIC can only receive into the following packet pool.
pub(crate) const CELL:usize=8960;
pub(crate) struct Pool {
    pub base:usize,pub packets:usize,pub offset:usize,
    pub free:crossbeam_channel::Receiver<u32>,
    recycle:crossbeam_channel::Sender<u32>,
}
impl Pool {
    fn id(&self,p:&[u8])->Result<u32>{
        let d=(p.as_ptr() as usize).wrapping_sub(self.base);
        if d/CELL>=self.packets || d%CELL!=768 || p.len()!=8192 {bail!("unexpected DMA payload layout");}
        Ok((d/CELL) as u32)
    }
    pub(crate) fn release(&self,id:u32){self.recycle.try_send(id).expect("duplicate DMA release");}
}
pub struct Ring {
    pub(crate) pool: Option<Pool>,
    base: NonNull<u8>,
    headers: NonNull<Header>,
    slots: usize, // logical spectra, including all subslots
    format: u16,
    spectrum_bytes: usize,
    bytes: usize,
    header_bytes: usize,
    pub producer: Cursor,
    pub consumer: Cursor,
    pub high_water: Cursor,
    pub fir_saturated: [AtomicU64; 8],
    pub fft_overflow: [AtomicU64; 8],
    pub quant_clip_packets: [AtomicU64; 8],
}
// Each slot has exactly one producer, and is inaccessible to the consumer
// until producer's Release. Consumer's Release protects reuse after copying.
unsafe impl Send for Ring {}
unsafe impl Sync for Ring {}
impl Ring {
    // Only after all owners have joined and every QP has entered RESET.
    pub(super) fn reset_parked(&self) -> Result<()> {
        let p=self.pool.as_ref().context("park requires DMA ring")?;
        while p.free.try_recv().is_ok() {}
        for id in 0..p.packets as u32 {p.recycle.try_send(id).context("reset DMA inventory")?;}
        for v in [&self.producer,&self.consumer,&self.high_water] {v.store(0,Ordering::Relaxed);}
        for v in self.fir_saturated.iter().chain(&self.fft_overflow).chain(&self.quant_clip_packets) {
            v.store(0,Ordering::Relaxed);
        }
        Ok(())
    }
    pub fn capacity(&self)->usize {self.slots}
    pub(crate) fn packet_depth(&self, spectra:u64)->u64 {
        spectra.div_ceil(1u64 << self.format)
    }
    pub(crate) fn packet_capacity(&self)->u64 {
        self.packet_depth(self.slots as u64)
    }
    pub fn new(slots: usize) -> Result<Self> {
        Self::native(slots,0)
    }
    pub(crate) fn native(slots:usize,format:u16)->Result<Self> {
        Self::allocate(slots,format,false)
    }
    pub(crate) fn allocate(slots:usize,format:u16,dma:bool)->Result<Self>{
        if slots == 0 || format>2 { bail!("invalid SPEC ring geometry"); }
        let bytes = slots
            .checked_mul(PAYLOAD_BYTES)
            .ok_or_else(|| anyhow::anyhow!("ring size overflow"))?;
        let spectrum_bytes=PAYLOAD_BYTES >> format;
        let slots=bytes/spectrum_bytes;
        if slots>u32::MAX as usize {bail!("ring index exceeds GPU descriptor");}
        let header_bytes=slots.checked_mul(std::mem::size_of::<Header>())
            .ok_or_else(|| anyhow::anyhow!("header ring size overflow"))?;
        let allocate = |bytes| -> Result<NonNull<u8>> {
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
            if p==libc::MAP_FAILED {return Err(std::io::Error::last_os_error().into());}
            Ok(NonNull::new(p.cast()).unwrap())
        };
        let table=(slots >> format)*4;
        let cells=(slots >> format)+8192+4096+64;
        let bytes=if dma {table+cells*CELL} else {bytes};
        let base=allocate(bytes)?;
        let headers=match allocate(header_bytes) {
            Ok(p)=>p.cast(),
            Err(e)=>{unsafe {libc::munmap(base.as_ptr().cast(),bytes);};return Err(e);}
        };
        Ok(Self {
            pool:dma.then(||{
                let (recycle,free)=crossbeam_channel::bounded(cells);
                for id in 0..cells as u32 {recycle.try_send(id).unwrap();}
                Pool{base:base.as_ptr() as usize+table,packets:cells,
                    offset:768-42-128*(1+(1<<format)),free,recycle}
            }),
            base,
            headers,
            slots,
            format,
            spectrum_bytes,
            bytes,
            header_bytes,
            producer: Cursor(AtomicU64::new(0)),
            consumer: Cursor(AtomicU64::new(0)),
            high_water: Cursor(AtomicU64::new(0)),
            fir_saturated: Default::default(),
            fft_overflow: Default::default(),
            quant_clip_packets: std::array::from_fn(|_| AtomicU64::new(0)),
        })
    }
    /// Managed startup only: fault writable pages before admitting packets.
    /// On GPUs using host page tables, registration alone need not lock IQ.
    pub fn prepare_host_pages(&self) -> Result<()> {
        // A hint only. Keep the same mandatory prefault, mlock and smaps
        // verification when huge pages are unavailable.
        if self.bytes >= 2 * 1024 * 1024 {
            unsafe { libc::madvise(self.base.as_ptr().cast(), self.bytes, libc::MADV_HUGEPAGE); }
        }
        for (name,p,bytes) in [("IQ",self.base.as_ptr().cast(),self.bytes),("headers",self.headers.as_ptr().cast(),self.header_bytes)] {
            if unsafe {libc::madvise(p,bytes,libc::MADV_POPULATE_WRITE)} != 0 {
                return Err(std::io::Error::last_os_error()).with_context(||format!("prefault {name} ({bytes} bytes)"));
            }
            // The lifetime of each lock is the lifetime of the mmap (munmap on drop).
            if unsafe {libc::mlock(p,bytes)} != 0 {
                return Err(std::io::Error::last_os_error()).with_context(||format!("mlock {name} ({bytes} bytes), check LimitMEMLOCK"));
            }
        }
        Ok(())
    }
    pub fn map_gpu(&self) -> Result<xengine_gpu::MappedHostRegion> {
        // Ring owns this mmap through the processor's Arc until GPU drain.
        Ok(unsafe { xengine_gpu::MappedHostRegion::new(self.base.as_ptr().cast(), self.bytes)? })
    }
    pub fn gpu_view(&self, region: &xengine_gpu::MappedHostRegion) -> xengine_gpu::SpecRingView {
        self.gpu_view_at(region,self.consumer.load(Ordering::Relaxed))
    }
    pub fn gpu_view_at(&self, region: &xengine_gpu::MappedHostRegion, first:u64) -> xengine_gpu::SpecRingView {
        xengine_gpu::SpecRingView {
            base: region.device,
            first: first % self.slots as u64,
            slots: self.slots as u64,
            slot_bytes: self.spectrum_bytes as u64,
            dma_cell_bytes: self.pool.as_ref().map_or(0, |_|CELL as u64),
            payload_format: u64::from(self.format),
            payload_offset: 0,
        }
    }
    pub fn push(&self, h: Header, payload: &[u8]) -> Result<()> {
        if !self.try_push(h,payload)? {bail!("bounded SPEC ring full");}
        Ok(())
    }
    /// A full ring can drop new input, but never overwrite an outstanding GPU
    /// lease. The caller retains scientific loss accounting and sequence time.
    pub fn try_push(&self, h: Header, payload: &[u8]) -> Result<bool> {
        self.try_group(&[h], payload)
    }
    // Reserve and publish the entire physical packet with one Release.
    pub(crate) fn try_group(&self, headers: &[Header], payload: &[u8]) -> Result<bool> {
        let count = headers.len() as u64;
        if !matches!(count, 1 | 2 | 4)
            || count != u64::from(headers[0].time_count)
            || payload.len() != headers[0].payload_bytes as usize
            || payload.len() != headers.len()*self.spectrum_bytes
            || (headers[0].version>=7 && payload.len()!=PAYLOAD_BYTES)
            || headers.iter().any(|h| h.payload_format!=self.format || h.time_count!=headers[0].time_count)
        {
            bail!("payload shape");
        }
        let p = self.producer.load(Ordering::Relaxed);
        let c = self.consumer.load(Ordering::Acquire);
        if p - c + count > self.slots as u64 {
            return Ok(false);
        }
        // Cursors count spectra. A SPEC7 group always begins at an 8192-byte
        // boundary. A partial consumer release cannot free a physical slot.
        let first = p as usize % self.slots;
        if first + headers.len() > self.slots {
            bail!("unaligned packet group");
        }
        unsafe {
            if let Some(pool)=&self.pool {
                self.base.as_ptr().cast::<u32>().add(first>>self.format).write(pool.id(payload)?);
            } else {
            std::ptr::copy_nonoverlapping(payload.as_ptr(),
                self.base.as_ptr().add(first * self.spectrum_bytes), payload.len());
            }
        }
        for (i, &h) in headers.iter().enumerate() {
            unsafe { std::ptr::write(self.headers.as_ptr().add(first+i), h); }
            let [fir, fft, _] = h.quality_masks();
            for (mut mask, counters) in [(fir,&self.fir_saturated), (fft,&self.fft_overflow),
                                         (h.quant_clip_mask,&self.quant_clip_packets)] {
                while mask != 0 {
                    counters[mask.trailing_zeros() as usize].fetch_add(1, Ordering::Relaxed);
                    mask &= mask - 1;
                }
            }
        }
        // push has exactly one producer. Avoid an atomic RMW for every packet
        // when the historical high-water mark did not increase.
        if p - c + count > self.high_water.load(Ordering::Relaxed) {
            self.high_water.store(p - c + count, Ordering::Relaxed);
        }
        self.producer.store(p + count, Ordering::Release);
        Ok(true)
    }
    pub fn len(&self) -> u64 {
        self.producer.load(Ordering::Acquire) - self.consumer.load(Ordering::Relaxed)
    }
    pub fn header(&self, offset: usize) -> Option<Header> {
        let c = self.consumer.load(Ordering::Relaxed);
        self.header_at(c+offset as u64)
    }
    /// Absolute positions allow CPU preparation to run ahead while the GPU
    /// still owns earlier payloads. Reading never releases or reuses a slot.
    #[inline]
    pub fn header_at(&self, index:u64) -> Option<Header> {
        if index<self.consumer.load(Ordering::Acquire)
            || self.producer.load(Ordering::Acquire)<=index {
            return None;
        }
        Some(unsafe {
            std::ptr::read(self.headers.as_ptr().add(index as usize%self.slots))
        })
    }
    pub fn copy(&self, offset: usize, to: &mut [i16]) {
        self.copy_at(self.consumer.load(Ordering::Relaxed)+offset as u64,to)
    }
    pub fn copy_at(&self, index:u64, to:&mut[i16]) {
        assert_eq!(to.len(), PAYLOAD_BYTES / 2);
        // CPU reference/preview only. The science path reads the native ring on GPU.
        let h=self.header_at(index).expect("published spectrum");
        unsafe {
            let src=std::slice::from_raw_parts(
                if let Some(pool)=&self.pool {
                    let id=self.cell(index);
                    (pool.base+id as usize*CELL+768+(index as usize% (1<<self.format))*self.spectrum_bytes) as *const u8
                } else {self.base.as_ptr().add((index as usize%self.slots)*self.spectrum_bytes)},
                self.spectrum_bytes);
            let dst=std::slice::from_raw_parts_mut(to.as_mut_ptr().cast::<u8>(),PAYLOAD_BYTES);
            h.expand_iq(src,dst).expect("validated spectrum");
        }
    }
    fn cell(&self,index:u64)->u32{
        unsafe{self.base.as_ptr().cast::<u32>().add((index as usize%self.slots)>>self.format).read()}
    }
    pub fn advance(&self, n: usize) {
        self.release_through(self.consumer.load(Ordering::Relaxed)+n as u64).unwrap();
    }
    pub fn release_through(&self,index:u64) -> Result<()> {
        let current=self.consumer.load(Ordering::Relaxed);
        if index<current || index>self.producer.load(Ordering::Acquire) {
            bail!("GPU ring release is nonmonotonic or beyond published input");
        }
        if let Some(pool)=&self.pool {
            for packet in (current>>self.format)..(index>>self.format){
                pool.release(self.cell(packet<<self.format));
            }
        }
        self.consumer.store(index,Ordering::Release);
        Ok(())
    }
}
impl Drop for Ring {
    fn drop(&mut self) {
        unsafe {
            libc::munmap(self.base.as_ptr().cast(), self.bytes);
            libc::munmap(self.headers.as_ptr().cast(),self.header_bytes);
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
enum Pending { Owned(Vec<u8>), Cell(u32) }
impl Pending {
    fn bytes<'a>(&'a self,ring:&'a Ring)->&'a [u8]{
        match self {
            Self::Owned(v)=>v,
            Self::Cell(id)=>{
                let pool=ring.pool.as_ref().unwrap();
                assert!((*id as usize)<pool.packets);
                unsafe{std::slice::from_raw_parts((pool.base+*id as usize*CELL+768) as *const u8,8192)}
            }
        }
    }
}
// Only errors before ownership transfers to pending/the ring may be recycled by RX.
#[derive(Debug)]
pub(crate) struct Rejected(pub &'static str);
impl std::fmt::Display for Rejected {
    fn fmt(&self,f:&mut std::fmt::Formatter<'_>)->std::fmt::Result { f.write_str(self.0) }
}
impl std::error::Error for Rejected {}
pub struct Reorder {
    next: Option<(u64, u64, u32)>,
    group_size: u64,
    pending: BTreeMap<u64, (Vec<Header>, Pending)>,
    since: Instant,
    pub gaps: u64,
    gap_first: Option<SequenceGap>,
    gap_last: Option<SequenceGap>,
    pub duplicates: u64,
    pub overflow_drops: u64,
    drop_on_full: bool,
    pending_horizon: u64,
    pending_wait: std::time::Duration,
}
impl Default for Reorder {
    fn default() -> Self {
        Self {
            next: None,
            group_size: 0,
            pending: BTreeMap::new(),
            since: Instant::now(),
            gaps: 0,
            gap_first: None,
            gap_last: None,
            duplicates: 0,
            overflow_drops: 0,
            drop_on_full: false,
            pending_horizon: 4096,
            pending_wait: std::time::Duration::from_secs(1),
        }
    }
}
impl Reorder {
    pub fn with_overflow_dropping(drop_on_full:bool)->Self {
        // A missing packet must not allocate/copy thousands of new IQ buffers
        // while waiting for it. Preparation has a separate, much larger lag
        // allowance; closed reorder gaps remain explicit sample-time holes.
        Self {drop_on_full,pending_horizon:if drop_on_full {256} else {4096},
            pending_wait:if drop_on_full {std::time::Duration::from_millis(25)} else {std::time::Duration::from_secs(1)},
            ..Self::default()}
    }
    pub fn push(&mut self, h: Header, payload: &[u8], ring: &Ring, stride: u64) -> Result<()> {
        self.push_group(&[h], payload, ring, stride)
    }
    pub(crate) fn push_group(
        &mut self,
        headers: &[Header],
        payload: &[u8],
        ring: &Ring,
        stride: u64,
    ) -> Result<()> {
        let h = headers[0];
        if headers.len() != h.time_count as usize
            || (self.group_size != 0 && self.group_size != headers.len() as u64)
        {
            bail!(Rejected("packet grouping changed"));
        }
        self.group_size = headers.len() as u64;
        let step = stride * self.group_size;
        if let Some((sample, frame, seq)) = self.next {
            if h.sample0 < sample {
                if let Some(pool)=&ring.pool {pool.release(pool.id(payload)?);}
                self.duplicates += 1;
                return Ok(());
            }
            if h.sample0 > sample {
                if !(h.sample0 - sample).is_multiple_of(step) {
                    bail!(Rejected("off-grid packet in reorder window"));
                }
                let missed = (h.sample0 - sample) / step;
                if h.frame_id != frame.wrapping_add(missed * 16)
                    || h.seq_no != seq.wrapping_add((missed * 16) as u32)
                {
                    bail!(Rejected("reordered frame/sequence identity mismatch"));
                }
                if let Some((old_header, old_payload)) = self.pending.get(&h.sample0) {
                    if old_header != headers || old_payload.bytes(ring) != payload {
                        bail!(Rejected("conflicting duplicate SPEC packet"));
                    }
                    if let Some(pool)=&ring.pool {pool.release(pool.id(payload)?);}
                self.duplicates += 1;
                    return Ok(());
                }
                if payload.len() != h.payload_bytes as usize {
                    bail!("payload shape");
                }
                if self.pending.is_empty() {
                    self.since = Instant::now();
                }
                self.pending
                    .insert(h.sample0, (headers.to_vec(), match &ring.pool {Some(pool)=>Pending::Cell(pool.id(payload)?),None=>Pending::Owned(payload.to_vec())}));
                return self.expire(ring, stride);
            }
            if h.frame_id != frame || h.seq_no != seq {
                bail!(Rejected("frame/sequence mismatch on continuous sample0"))
            }
        }
        self.publish(headers, payload, ring, stride)?;
        while let Some((next, _, _)) = self.next {
            let Some((h, p)) = self.pending.remove(&next) else {
                break;
            };
            self.publish(&h, p.bytes(ring), ring, stride)?;
        }
        Ok(())
    }
    fn publish(&mut self, headers: &[Header], p: &[u8], ring: &Ring, stride: u64) -> Result<()> {
        let h = headers[0];
        let step = stride * self.group_size;
        if let Some((sample, frame, seq)) = self.next {
            if h.sample0 < sample || !(h.sample0 - sample).is_multiple_of(step) {
                bail!("sample grid changed while reordering")
            }
            let missed = (h.sample0 - sample) / step;
            if h.frame_id != frame.wrapping_add(missed * 16)
                || h.seq_no != seq.wrapping_add((missed * 16) as u32)
            {
                bail!("reordered frame/sequence identity mismatch")
            }
        }
        let next = h
            .sample0
            .checked_add(step)
            .ok_or_else(|| anyhow::anyhow!("packet time overflow"))?;
        if !ring.try_group(headers, p)? {
            if !self.drop_on_full {
                bail!("bounded SPEC ring full");
            }
            if let Some(pool)=&ring.pool {pool.release(pool.id(p)?);}
            self.overflow_drops += 1;
        }
        self.next = Some((next, h.frame_id.wrapping_add(16), h.seq_no.wrapping_add(16)));
        Ok(())
    }
    pub(crate) fn expected(&self)->Option<(u64,u64,u32)> {self.next}
    pub fn pending_headers(&self) -> Vec<Header> {
        self.pending
            .values()
            .flat_map(|(h, _)| h.iter().copied())
            .collect()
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
                >= self.pending_horizon * stride
                || self.since.elapsed() >= self.pending_wait)
        {
            let (_, (group, p)) = self.pending.pop_first().unwrap();
            let h=group[0];
            let step=stride*self.group_size;
            if let Some((n, _, seq)) = self.next {
                if !(h.sample0 - n).is_multiple_of(step) {
                    bail!("sample0 residue changed")
                }
                let missing_packets = (h.sample0 - n) / step;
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
            self.publish(&group, p.bytes(ring), ring, stride)?;
            self.since = Instant::now();
            while let Some((n, _, _)) = self.next {
                let Some((h, p)) = self.pending.remove(&n) else {
                    break;
                };
                self.publish(&h, p.bytes(ring), ring, stride)?;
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
    fn grouped_reorder_gap_wrap_and_atomic_ring_overflow() {
        let ring = Ring::native(3,2).unwrap();
        let mut q = Reorder::with_overflow_dropping(true);
        let group = |n: u64| -> [Header; 4] {
            std::array::from_fn(|i| {
                let mut h = Header::new_with_sample_rate(1, 0, n * 4 + i as u64, 320_000_000).unwrap();
                h.version = 7;
                h.payload_format = 2;
                h.time_count = 4;
                h.scale_mode = 257;
                h.product_id += 2;
                h.seq_no = (n as u32).wrapping_mul(16).wrapping_sub(16);
                h.frame_id = n.wrapping_mul(16).wrapping_sub(16);
                h.time_index=i as u16;
                h.quant_clip_mask = 1 << i;
                h
            })
        };
        let data: Vec<_> = (0..4).flat_map(|i| vec![0xf0 | i; 2048]).collect();
        for n in [0, 2, 2, 1] {
            q.push_group(&group(n), &data, &ring, 4096).unwrap();
        }
        assert_eq!(q.duplicates, 1);
        assert_eq!(ring.len(), 12);
        for i in 0..12 {
            assert_eq!(ring.header(i).unwrap().sample0, i as u64 * 4096);
            let mut out = [0; 4096];
            ring.copy(i, &mut out);
            assert!(out.chunks_exact(2).all(|v| v == [(i % 4) as i16, -1]));
        }
        q.push_group(&group(3), &data, &ring, 4096).unwrap();
        assert_eq!(ring.len(), 12);
        assert_eq!(q.overflow_drops, 1);
        ring.release_through(12).unwrap();
        q.push_group(&group(5), &data, &ring, 4096).unwrap();
        q.finish(&ring, 4096).unwrap();
        assert_eq!(q.gaps, 1);
        let gap = q.take_gap_span().unwrap().0;
        assert_eq!(gap.received_sample0 - gap.expected_sample0, 4 * 4096);
        assert_eq!(ring.len(), 4);
        assert_eq!(ring.header(3).unwrap().sample0, 23 * 4096);
        assert_eq!(
            ring.quant_clip_packets
                .each_ref()
                .map(|v| v.load(Ordering::Relaxed)),
            [4, 4, 4, 4, 0, 0, 0, 0]
        );
    }

    #[test]
    fn native_packet_survives_partial_release_and_rejects_format_change() {
        for fmt in 0..=2 {
            let ring=Ring::native(1,fmt).unwrap();
            let count=1usize<<fmt;
            let headers=(0..count).map(|i|{
                let mut h=Header::new(1,0,i as u64);
                h.version=7;
                h.payload_format=fmt;
                h.time_count=count as u16;
                h.time_index=i as u16;
                h.product_id+=fmt;
                if fmt>0 {h.scale_mode=257;}
                h
            }).collect::<Vec<_>>();
            let data=(0..PAYLOAD_BYTES).map(|i|(i*37) as u8).collect::<Vec<_>>();
            assert_eq!(ring.capacity(),count);
            assert_eq!(ring.bytes,PAYLOAD_BYTES);
            let mut wrong=headers.clone();
            wrong[0].payload_format^=1;
            assert!(ring.try_group(&wrong,&data).is_err());
            assert!(ring.try_group(&headers,&data).unwrap());
            for i in 0..count {
                ring.release_through(i as u64).unwrap();
                assert_eq!(ring.packet_depth(ring.len()),1);
                assert!(!ring.try_group(&headers,&[0;PAYLOAD_BYTES]).unwrap());
                assert_eq!(unsafe{std::slice::from_raw_parts(ring.base.as_ptr(),ring.bytes)},data);
            }
            ring.release_through(count as u64).unwrap();
            assert!(ring.try_group(&headers,&[0;PAYLOAD_BYTES]).unwrap());
        }
    }

    #[test]
    fn absolute_gpu_leases_survive_wrap_and_soft_overflow_without_overwrite() {
        let ring=Ring::new(4).unwrap();
        for i in 0..4 {ring.push(Header::new(1,0,i),&vec![i as u8;PAYLOAD_BYTES]).unwrap();}
        assert!(!ring.try_push(Header::new(1,0,4),&vec![4;PAYLOAD_BYTES]).unwrap());
        assert_eq!(ring.header_at(0).unwrap().frame_id,0);
        ring.release_through(2).unwrap();
        for i in 4..6 {ring.push(Header::new(1,0,i),&vec![i as u8;PAYLOAD_BYTES]).unwrap();}
        for i in 2..6 {
            let mut iq=vec![0;PAYLOAD_BYTES/2];ring.copy_at(i,&mut iq);
            assert!(iq.iter().all(|v|v.to_ne_bytes()==[i as u8;i16::BITS as usize/8]));
        }
        assert!(ring.header_at(1).is_none());
        assert!(ring.release_through(1).is_err());
        assert!(ring.release_through(7).is_err());
    }
    #[test]
    fn tolerant_overflow_drops_new_input_and_preserves_sequence_after_recovery() {
        let ring=Ring::new(1).unwrap();let mut q=Reorder::with_overflow_dropping(true);
        let p=vec![0;PAYLOAD_BYTES];let mut h=Header::new_with_sample_rate(1,0,0,320_000_000).unwrap();
        q.push(h,&p,&ring,4096).unwrap();
        h.sample0+=4096;h.frame_id+=16;h.seq_no=h.seq_no.wrapping_add(16);
        q.push(h,&p,&ring,4096).unwrap();assert_eq!(q.overflow_drops,1);
        assert_eq!(ring.header_at(0).unwrap().sample0,h.sample0-4096);
        ring.release_through(1).unwrap();
        h.sample0+=4096;h.frame_id+=16;h.seq_no=h.seq_no.wrapping_add(16);
        q.push(h,&p,&ring,4096).unwrap();assert_eq!(ring.header(0).unwrap().sample0,h.sample0);
    }
    #[test]
    fn split_header_and_iq_storage_preserves_pairing_through_wrap() {
        let r=Ring::new(4).unwrap();
        for start in [0,4,8] {
            for i in start..start+4 {
                let mut h=Header::new(1,0,i);h.model_tag=100+i;
                let mut p=vec![0u8;PAYLOAD_BYTES];
                for (k,b) in p.iter_mut().enumerate() {*b=(i as usize+k) as u8;}
                r.push(h,&p).unwrap();
            }
            for offset in 0..4 {
                let h=r.header(offset).unwrap();assert_eq!(h.model_tag,100+start+offset as u64);
                let mut iq=vec![0i16;PAYLOAD_BYTES/2];r.copy(offset,&mut iq);
                for (k,v) in iq.iter().enumerate() {
                    assert_eq!(v.to_ne_bytes(),[(start as usize+offset+2*k) as u8,(start as usize+offset+2*k+1) as u8]);
                }
            }
            r.advance(4);assert!(r.header(0).is_none());
        }
    }
    #[test]
    fn compressed_reorder_retains_packed_data_until_publication() {
        for fmt in [1, 2] {
            let r = Ring::native(4,fmt).unwrap();
            let mut q = Reorder::default();
            for t in [0, 2, 1] {
                let mut h = Header::new_with_sample_rate(1, 0, t, 320_000_000).unwrap();
                h.version = 6;
                h.payload_format = fmt;
                h.payload_bytes >>= fmt;
                h.scale_mode = 0x101;
                h.product_id += fmt;
                h.quant_clip_mask = 1 << t;
                let payload = vec![0xf0 | t as u8; h.payload_bytes as usize];
                q.push(h, &payload, &r, 4096).unwrap();
            }
            assert_eq!(r.len(), 3);
            for t in 0..3 {
                let mut iq = [0; 4096];
                r.copy(t, &mut iq);
                let x = t as i16;
                let expected = if fmt == 1 { [x-16, x-16] } else { [x, -1] };
                assert_eq!(&iq[..2], &expected);
                assert_eq!(r.header(t).unwrap().quant_clip_mask, 1 << t);
            }
        }
    }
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

#[cfg(test)]
mod dma_tests {
    use super::*;
    fn exercise(format:u16,gpu:bool) {
        let r=Ring::allocate(4,format,true).unwrap();
        let pool=r.pool.as_ref().unwrap();
        let n=1usize<<format;
        let mut q=Reorder::with_overflow_dropping(true);
        for i in [0,2,2,1,3] {
            let id=pool.free.try_recv().unwrap();
            let payload=unsafe{std::slice::from_raw_parts_mut((pool.base+id as usize*CELL+768) as *mut u8,8192)};
            let mut headers=vec![];
            for j in 0..n {
                let mut h=Header::new_with_sample_rate(1,0,i,320_000_000).unwrap();
                h.version=7;
                h.payload_format=format;
                if format!=0 {h.scale_mode=0x101;h.product_id+=format;}
                h.time_count=n as u16;
                h.time_index=j as u16;
                h.sample0=(i*n as u64+j as u64)*4096;
                h.frame_id=i*16;
                h.seq_no=i as u32*16;
                headers.push(h);
                payload[j*r.spectrum_bytes..(j+1)*r.spectrum_bytes].fill((i+1+j as u64) as u8);
            }
            q.push_group(&headers,payload,&r,4096).unwrap();
        }
        assert_eq!(q.duplicates,1);
        assert_eq!(pool.free.len(),pool.packets-4);
        let mut expected=0;
        for i in 0..4*n {
            let mut iq=[0i16;4096];
            r.copy(i,&mut iq);
            let a=(1+i/n+i%n) as i16;
            assert_eq!(iq[0],if format==0{a*257}else{a});
            expected+=i64::from(iq[0]).pow(2)+i64::from(iq[1]).pow(2);
        }
        if gpu {
            let mut g=xengine_gpu::GpuCorrelator::new(16,256,1).unwrap();
            let m=r.map_gpu().unwrap();
            let input=xengine_gpu::RingInput{board:0,lane:0};
            let (s,c)=unsafe{g.correlate_node_rings(&[r.gpu_view(&m)],&[1],1,&[input],4*n,xengine_gpu::RingMemory::Mapped)}.unwrap();
            assert!(s.chunks_exact(2).all(|v|v==[expected,0]));
            assert!(c.iter().all(|&v|v==4*n as u64));
        }
        r.advance(n-1);
        assert_eq!(pool.free.len(),pool.packets-4);
        r.release_through((4*n) as u64).unwrap();
        assert_eq!(pool.free.len(),pool.packets);
    }
    #[test]
    fn dma_reorder_and_partial_release(){for f in 0..3{exercise(f,false)}}
    #[test]
    #[ignore="requires CUDA mapped host memory"]
    fn dma_cuda_oracle(){for f in 0..3{exercise(f,true)}}
}
