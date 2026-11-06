//! Minimal raw AF_XDP socket/UMEM ownership.
//!
//! Ring data-path operations stay in this crate so all unsafe UAPI access has a
//! small audit surface. An XSKMAP must be populated by the loader before RX.

use anyhow::{bail, Context, Result};
use libc::{c_void, sockaddr, socklen_t};
use std::{
    collections::VecDeque,
    ffi::CString,
    mem::{size_of, zeroed},
    os::fd::{AsRawFd, FromRawFd, OwnedFd},
    ptr::NonNull,
    sync::atomic::{fence, Ordering},
};
use xengine_config::{XdpConfig, XdpMode};

const AF_XDP: i32 = 44;
const SOL_XDP: i32 = 283;
const XDP_MMAP_OFFSETS: i32 = 1;
const XDP_RX_RING: i32 = 2;
const XDP_TX_RING: i32 = 3;
const XDP_UMEM_REG: i32 = 4;
const XDP_UMEM_FILL_RING: i32 = 5;
const XDP_UMEM_COMPLETION_RING: i32 = 6;
const XDP_STATISTICS: i32 = 7;
const XDP_OPTIONS: i32 = 8;
const XDP_ZEROCOPY: u16 = 1 << 2;
const XDP_COPY: u16 = 1 << 1;
const XDP_USE_NEED_WAKEUP: u16 = 1 << 3;
const XDP_USE_SG: u16 = 1 << 4;
const XDP_OPTIONS_ZEROCOPY: u32 = 1;
const XDP_PGOFF_RX_RING: i64 = 0;
const XDP_PGOFF_TX_RING: i64 = 0x8000_0000;
const XDP_UMEM_PGOFF_FILL_RING: i64 = 0x1_0000_0000;
const XDP_UMEM_PGOFF_COMPLETION_RING: i64 = 0x1_8000_0000;
const XDP_PKT_CONTD: u32 = 1;
const XDP_RING_NEED_WAKEUP: u32 = 1;

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct SockaddrXdp {
    family: u16,
    flags: u16,
    ifindex: u32,
    queue_id: u32,
    shared_umem_fd: u32,
}
#[repr(C)]
#[derive(Clone, Copy, Default)]
struct UmemReg {
    addr: u64,
    len: u64,
    chunk_size: u32,
    headroom: u32,
    flags: u32,
    tx_metadata_len: u32,
}
#[repr(C)]
#[derive(Clone, Copy, Default)]
struct RingOffset {
    producer: u64,
    consumer: u64,
    desc: u64,
    flags: u64,
}
#[repr(C)]
#[derive(Clone, Copy, Default)]
struct MmapOffsets {
    rx: RingOffset,
    tx: RingOffset,
    fill: RingOffset,
    completion: RingOffset,
}
#[repr(C)]
#[derive(Clone, Copy, Default)]
struct XdpOptions {
    flags: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct XdpStatistics {
    pub rx_dropped: u64,
    pub rx_invalid_descriptors: u64,
    pub tx_invalid_descriptors: u64,
    pub rx_ring_full: u64,
    pub rx_fill_ring_empty_descriptors: u64,
    pub tx_ring_empty_descriptors: u64,
}

impl XdpStatistics {
    pub fn saturating_sub(self, previous: Self) -> Self {
        Self {
            rx_dropped: self.rx_dropped.saturating_sub(previous.rx_dropped),
            rx_invalid_descriptors: self
                .rx_invalid_descriptors
                .saturating_sub(previous.rx_invalid_descriptors),
            tx_invalid_descriptors: self
                .tx_invalid_descriptors
                .saturating_sub(previous.tx_invalid_descriptors),
            rx_ring_full: self.rx_ring_full.saturating_sub(previous.rx_ring_full),
            rx_fill_ring_empty_descriptors: self
                .rx_fill_ring_empty_descriptors
                .saturating_sub(previous.rx_fill_ring_empty_descriptors),
            tx_ring_empty_descriptors: self
                .tx_ring_empty_descriptors
                .saturating_sub(previous.tx_ring_empty_descriptors),
        }
    }

    pub fn has_rx_errors(self) -> bool {
        self.rx_dropped != 0
            || self.rx_invalid_descriptors != 0
            || self.rx_ring_full != 0
            || self.rx_fill_ring_empty_descriptors != 0
    }
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct RawDescriptor {
    addr: u64,
    len: u32,
    options: u32,
}

struct RingMap {
    ptr: NonNull<u8>,
    len: usize,
    producer: u64,
    consumer: u64,
    desc: u64,
    flags: u64,
    entries: u32,
}
unsafe impl Send for RingMap {}

impl RingMap {
    fn map(
        fd: i32,
        offset: i64,
        layout: RingOffset,
        entries: u32,
        descriptor_bytes: usize,
    ) -> Result<Self> {
        let len = layout.desc as usize + entries as usize * descriptor_bytes;
        let ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED | libc::MAP_POPULATE,
                fd,
                offset,
            )
        };
        if ptr == libc::MAP_FAILED {
            return Err(std::io::Error::last_os_error()).context("mmap AF_XDP ring");
        }
        Ok(Self {
            ptr: NonNull::new(ptr.cast()).expect("ring mmap returned null"),
            len,
            producer: layout.producer,
            consumer: layout.consumer,
            desc: layout.desc,
            flags: layout.flags,
            entries,
        })
    }

    unsafe fn read_u32(&self, offset: u64) -> u32 {
        std::ptr::read_volatile(self.ptr.as_ptr().add(offset as usize).cast::<u32>())
    }
    unsafe fn write_u32(&self, offset: u64, value: u32) {
        std::ptr::write_volatile(self.ptr.as_ptr().add(offset as usize).cast::<u32>(), value);
    }
    unsafe fn read_descriptor(&self, index: u32) -> RawDescriptor {
        std::ptr::read_volatile(
            self.ptr
                .as_ptr()
                .add(self.desc as usize)
                .cast::<RawDescriptor>()
                .add((index & (self.entries - 1)) as usize),
        )
    }
    unsafe fn write_descriptor(&self, index: u32, value: RawDescriptor) {
        std::ptr::write_volatile(
            self.ptr
                .as_ptr()
                .add(self.desc as usize)
                .cast::<RawDescriptor>()
                .add((index & (self.entries - 1)) as usize),
            value,
        );
    }
    unsafe fn read_address(&self, index: u32) -> u64 {
        std::ptr::read_volatile(
            self.ptr
                .as_ptr()
                .add(self.desc as usize)
                .cast::<u64>()
                .add((index & (self.entries - 1)) as usize),
        )
    }
    unsafe fn write_address(&self, index: u32, value: u64) {
        std::ptr::write_volatile(
            self.ptr
                .as_ptr()
                .add(self.desc as usize)
                .cast::<u64>()
                .add((index & (self.entries - 1)) as usize),
            value,
        );
    }
    fn needs_wakeup(&self) -> bool {
        self.flags != 0 && unsafe { self.read_u32(self.flags) } & XDP_RING_NEED_WAKEUP != 0
    }
}
impl Drop for RingMap {
    fn drop(&mut self) {
        unsafe { libc::munmap(self.ptr.as_ptr().cast(), self.len) };
    }
}

pub struct Umem {
    ptr: NonNull<u8>,
    len: usize,
}
unsafe impl Send for Umem {}
unsafe impl Sync for Umem {}

impl Umem {
    fn allocate(len: usize) -> Result<Self> {
        let ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_POPULATE,
                -1,
                0,
            )
        };
        if ptr == libc::MAP_FAILED {
            return Err(std::io::Error::last_os_error()).context("allocate AF_XDP UMEM");
        }
        Ok(Self {
            ptr: NonNull::new(ptr.cast()).expect("mmap returned null"),
            len,
        })
    }
    pub fn as_ptr(&self) -> *mut u8 {
        self.ptr.as_ptr()
    }
    pub fn len(&self) -> usize {
        self.len
    }
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
}
impl Drop for Umem {
    fn drop(&mut self) {
        unsafe {
            libc::munmap(self.ptr.as_ptr().cast(), self.len);
        }
    }
}

pub struct AfXdpSocket {
    fd: OwnedFd,
    umem: Umem,
    frame_size: usize,
    rx: Option<RingMap>,
    tx: Option<RingMap>,
    fill: RingMap,
    completion: RingMap,
    rx_consumer: u32,
    fill_producer: u32,
    tx_producer: u32,
    completion_consumer: u32,
    free_tx_frames: VecDeque<u64>,
    pub queue_id: u32,
    pub zero_copy: bool,
    pub offsets: RingLayout,
}

#[derive(Debug, Clone, Copy)]
pub struct RingLayout {
    pub rx: (u64, u64, u64, u64),
    pub tx: (u64, u64, u64, u64),
    pub fill: (u64, u64, u64, u64),
    pub completion: (u64, u64, u64, u64),
}

#[derive(Debug, Clone, Copy)]
pub struct TxDebugState {
    pub entries: u32,
    pub producer: u32,
    pub consumer: u32,
    pub free_frames: usize,
}

impl AfXdpSocket {
    /// Creates and binds an AF_XDP socket. It does not load or replace an XDP program.
    pub fn bind(
        interface: &str,
        queue_id: u32,
        config: &XdpConfig,
        enable_rx: bool,
        enable_tx: bool,
    ) -> Result<Self> {
        let name = CString::new(interface).context("interface contains NUL")?;
        let ifindex = unsafe { libc::if_nametoindex(name.as_ptr()) };
        if ifindex == 0 {
            bail!("unknown interface {interface}");
        }
        let raw = unsafe { libc::socket(AF_XDP, libc::SOCK_RAW | libc::SOCK_CLOEXEC, 0) };
        if raw < 0 {
            return Err(std::io::Error::last_os_error()).context("socket(AF_XDP)");
        }
        let fd = unsafe { OwnedFd::from_raw_fd(raw) };
        let umem_len = config.frame_size as usize * config.umem_frames as usize;
        let umem = Umem::allocate(umem_len)?;
        let registration = UmemReg {
            addr: umem.as_ptr() as u64,
            len: umem.len() as u64,
            chunk_size: config.frame_size,
            headroom: 0,
            flags: 0,
            tx_metadata_len: 0,
        };
        set_opt(fd.as_raw_fd(), XDP_UMEM_REG, &registration)?;
        set_opt(fd.as_raw_fd(), XDP_UMEM_FILL_RING, &config.ring_size)?;
        set_opt(fd.as_raw_fd(), XDP_UMEM_COMPLETION_RING, &config.ring_size)?;
        if enable_rx {
            set_opt(fd.as_raw_fd(), XDP_RX_RING, &config.ring_size)?;
        }
        if enable_tx {
            set_opt(fd.as_raw_fd(), XDP_TX_RING, &config.ring_size)?;
        }
        let mut offsets: MmapOffsets = unsafe { zeroed() };
        get_opt(fd.as_raw_fd(), XDP_MMAP_OFFSETS, &mut offsets)?;
        let mut flags = XDP_USE_NEED_WAKEUP | XDP_USE_SG;
        flags |= match config.mode {
            XdpMode::ZeroCopy => XDP_ZEROCOPY,
            XdpMode::Copy => XDP_COPY,
        };
        let address = SockaddrXdp {
            family: AF_XDP as u16,
            flags,
            ifindex,
            queue_id,
            shared_umem_fd: 0,
        };
        let rc = unsafe {
            libc::bind(
                fd.as_raw_fd(),
                (&address as *const SockaddrXdp).cast::<sockaddr>(),
                size_of::<SockaddrXdp>() as socklen_t,
            )
        };
        if rc != 0 {
            return Err(std::io::Error::last_os_error())
                .with_context(|| format!("bind AF_XDP {interface} queue {queue_id}"));
        }
        let mut options = XdpOptions::default();
        get_opt(fd.as_raw_fd(), XDP_OPTIONS, &mut options)?;
        let zero_copy = options.flags & XDP_OPTIONS_ZEROCOPY != 0;
        if config.mode == XdpMode::ZeroCopy && !zero_copy {
            bail!("kernel did not honor mandatory AF_XDP zero-copy mode");
        }
        let rx = enable_rx
            .then(|| {
                RingMap::map(
                    fd.as_raw_fd(),
                    XDP_PGOFF_RX_RING,
                    offsets.rx,
                    config.ring_size,
                    size_of::<RawDescriptor>(),
                )
            })
            .transpose()?;
        let tx = enable_tx
            .then(|| {
                RingMap::map(
                    fd.as_raw_fd(),
                    XDP_PGOFF_TX_RING,
                    offsets.tx,
                    config.ring_size,
                    size_of::<RawDescriptor>(),
                )
            })
            .transpose()?;
        let fill = RingMap::map(
            fd.as_raw_fd(),
            XDP_UMEM_PGOFF_FILL_RING,
            offsets.fill,
            config.ring_size,
            size_of::<u64>(),
        )?;
        let completion = RingMap::map(
            fd.as_raw_fd(),
            XDP_UMEM_PGOFF_COMPLETION_RING,
            offsets.completion,
            config.ring_size,
            size_of::<u64>(),
        )?;
        let mut socket = Self {
            fd,
            umem,
            frame_size: config.frame_size as usize,
            rx,
            tx,
            fill,
            completion,
            rx_consumer: 0,
            fill_producer: 0,
            tx_producer: 0,
            completion_consumer: 0,
            free_tx_frames: VecDeque::new(),
            queue_id,
            zero_copy,
            offsets: RingLayout {
                rx: tuple(offsets.rx),
                tx: tuple(offsets.tx),
                fill: tuple(offsets.fill),
                completion: tuple(offsets.completion),
            },
        };
        if enable_rx {
            socket.seed_fill_ring(config.ring_size.min(config.umem_frames))?;
        } else {
            socket.free_tx_frames.extend(
                (0..config.umem_frames).map(|i| u64::from(i) * u64::from(config.frame_size)),
            );
        }
        Ok(socket)
    }
    pub fn fd(&self) -> i32 {
        self.fd.as_raw_fd()
    }
    pub fn umem(&self) -> &Umem {
        &self.umem
    }
    pub fn tx_debug_state(&self) -> Option<TxDebugState> {
        let tx = self.tx.as_ref()?;
        Some(TxDebugState {
            entries: tx.entries,
            producer: self.tx_producer,
            consumer: unsafe { tx.read_u32(tx.consumer) },
            free_frames: self.free_tx_frames.len(),
        })
    }

    pub fn statistics(&self) -> Result<XdpStatistics> {
        let mut statistics = XdpStatistics::default();
        get_opt(self.fd.as_raw_fd(), XDP_STATISTICS, &mut statistics)?;
        Ok(statistics)
    }

    /// Copies one complete Ethernet frame out of a possibly multi-buffer RX
    /// chain. UMEM addresses are returned to the fill ring only after EOP.
    pub fn receive(&mut self) -> Result<Option<Vec<u8>>> {
        let mut packet = Vec::new();
        self.receive_into(&mut packet)
            .map(|received| received.then_some(packet))
    }

    /// Reuses caller-owned storage for one complete multi-buffer frame. This
    /// avoids a heap allocation for every jumbo packet on the real-time path.
    pub fn receive_into(&mut self, packet: &mut Vec<u8>) -> Result<bool> {
        let Some(rx) = &self.rx else {
            bail!("socket has no RX ring")
        };
        packet.clear();
        let producer = unsafe { rx.read_u32(rx.producer) };
        fence(Ordering::Acquire);
        if producer == self.rx_consumer {
            self.wake_rx_if_needed()?;
            return Ok(false);
        }
        let mut cursor = self.rx_consumer;
        let mut descriptors = [0u64; 64];
        let mut descriptor_count = 0usize;
        while cursor != producer {
            let descriptor = unsafe {
                self.rx
                    .as_ref()
                    .expect("RX checked")
                    .read_descriptor(cursor)
            };
            if descriptor.len == 0 {
                bail!("kernel produced zero-length AF_XDP descriptor");
            }
            let base = (descriptor.addr as usize / self.frame_size) * self.frame_size;
            let offset = descriptor.addr as usize - base;
            let end = base
                .checked_add(offset)
                .and_then(|x| x.checked_add(descriptor.len as usize))
                .context("RX descriptor overflow")?;
            if end > self.umem.len() {
                bail!("RX descriptor is outside UMEM");
            }
            let bytes = unsafe {
                std::slice::from_raw_parts(
                    self.umem.as_ptr().add(base + offset),
                    descriptor.len as usize,
                )
            };
            packet.extend_from_slice(bytes);
            if descriptor_count >= descriptors.len() {
                bail!("AF_XDP packet exceeds 64 UMEM segments")
            }
            descriptors[descriptor_count] = base as u64;
            descriptor_count += 1;
            cursor = cursor.wrapping_add(1);
            if descriptor.options & XDP_PKT_CONTD == 0 {
                self.recycle_rx(&descriptors[..descriptor_count])?;
                self.rx_consumer = cursor;
                fence(Ordering::Release);
                let rx = self.rx.as_ref().expect("RX checked");
                unsafe { rx.write_u32(rx.consumer, cursor) };
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Enqueues one Ethernet frame on a multi-buffer TX ring. Returns false
    /// when ring/UMEM capacity is temporarily exhausted.
    pub fn send(&mut self, packet: &[u8]) -> Result<bool> {
        self.reclaim_tx();
        let Some(tx) = &self.tx else {
            bail!("socket has no TX ring")
        };
        let segments = packet.len().div_ceil(self.frame_size);
        if segments == 0 {
            bail!("cannot transmit an empty packet");
        }
        let consumer = unsafe { tx.read_u32(tx.consumer) };
        let in_flight = self.tx_producer.wrapping_sub(consumer) as usize;
        if tx.entries as usize - in_flight < segments || self.free_tx_frames.len() < segments {
            return Ok(false);
        }
        for (segment, bytes) in packet.chunks(self.frame_size).enumerate() {
            let address = self.free_tx_frames.pop_front().expect("capacity checked");
            unsafe {
                std::ptr::copy_nonoverlapping(
                    bytes.as_ptr(),
                    self.umem.as_ptr().add(address as usize),
                    bytes.len(),
                )
            };
            let options = if segment + 1 < segments {
                XDP_PKT_CONTD
            } else {
                0
            };
            unsafe {
                tx.write_descriptor(
                    self.tx_producer + segment as u32,
                    RawDescriptor {
                        addr: address,
                        len: bytes.len() as u32,
                        options,
                    },
                )
            };
        }
        self.tx_producer = self.tx_producer.wrapping_add(segments as u32);
        fence(Ordering::Release);
        unsafe { tx.write_u32(tx.producer, self.tx_producer) };
        let rc = unsafe {
            libc::sendto(
                self.fd.as_raw_fd(),
                std::ptr::null(),
                0,
                libc::MSG_DONTWAIT,
                std::ptr::null(),
                0,
            )
        };
        if rc < 0 {
            let error = std::io::Error::last_os_error();
            if error.kind() != std::io::ErrorKind::WouldBlock {
                return Err(error).context("wake AF_XDP TX");
            }
        }
        Ok(true)
    }

    fn seed_fill_ring(&mut self, count: u32) -> Result<()> {
        if !count.is_power_of_two() || !self.fill.entries.is_power_of_two() {
            bail!("AF_XDP ring and seed counts must be powers of two");
        }
        for i in 0..count {
            unsafe {
                self.fill
                    .write_address(i, u64::from(i) * self.frame_size as u64)
            };
        }
        self.fill_producer = count;
        fence(Ordering::Release);
        unsafe { self.fill.write_u32(self.fill.producer, count) };
        Ok(())
    }

    fn recycle_rx(&mut self, addresses: &[u64]) -> Result<()> {
        let consumer = unsafe { self.fill.read_u32(self.fill.consumer) };
        let used = self.fill_producer.wrapping_sub(consumer) as usize;
        if self.fill.entries as usize - used < addresses.len() {
            bail!("AF_XDP fill ring has no room to recycle a complete packet")
        }
        for (index, &address) in addresses.iter().enumerate() {
            unsafe {
                self.fill
                    .write_address(self.fill_producer + index as u32, address)
            };
        }
        self.fill_producer = self.fill_producer.wrapping_add(addresses.len() as u32);
        fence(Ordering::Release);
        unsafe { self.fill.write_u32(self.fill.producer, self.fill_producer) };
        Ok(())
    }

    /// With XDP_USE_NEED_WAKEUP, mlx5 stops polling an empty fill ring until
    /// user space calls poll().  Without this wake-up a receiver processes the
    /// initial UMEM fill and then all subsequent redirect attempts fall back.
    fn wake_rx_if_needed(&self) -> Result<()> {
        if !self.fill.needs_wakeup() {
            return Ok(());
        }
        let mut pollfd = libc::pollfd {
            fd: self.fd.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        let rc = unsafe { libc::poll(&mut pollfd, 1, 1) };
        if rc >= 0 || std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted {
            Ok(())
        } else {
            Err(std::io::Error::last_os_error()).context("poll AF_XDP RX wakeup")
        }
    }

    fn reclaim_tx(&mut self) {
        let producer = unsafe { self.completion.read_u32(self.completion.producer) };
        fence(Ordering::Acquire);
        while self.completion_consumer != producer {
            let address = unsafe { self.completion.read_address(self.completion_consumer) };
            self.free_tx_frames.push_back(address);
            self.completion_consumer = self.completion_consumer.wrapping_add(1);
        }
        fence(Ordering::Release);
        unsafe {
            self.completion
                .write_u32(self.completion.consumer, self.completion_consumer)
        };
    }
}

fn tuple(x: RingOffset) -> (u64, u64, u64, u64) {
    (x.producer, x.consumer, x.desc, x.flags)
}
fn set_opt<T>(fd: i32, option: i32, value: &T) -> Result<()> {
    let rc = unsafe {
        libc::setsockopt(
            fd,
            SOL_XDP,
            option,
            (value as *const T).cast::<c_void>(),
            size_of::<T>() as socklen_t,
        )
    };
    if rc == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error()).with_context(|| format!("setsockopt SOL_XDP/{option}"))
    }
}
fn get_opt<T>(fd: i32, option: i32, value: &mut T) -> Result<()> {
    let mut len = size_of::<T>() as socklen_t;
    let rc = unsafe {
        libc::getsockopt(
            fd,
            SOL_XDP,
            option,
            (value as *mut T).cast::<c_void>(),
            &mut len,
        )
    };
    if rc == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error()).with_context(|| format!("getsockopt SOL_XDP/{option}"))
    }
}
