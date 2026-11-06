//! Linux PACKET_MMAP transport used by the Stage 3 full-rate path.
//!
//! RX uses TPACKET_V3 blocks with classic-BPF filtering and CBPF port fanout.
//! TX uses a TPACKET_V2 TX ring with qdisc bypass and batched kicks.

use anyhow::{bail, Context, Result};
use libc::{c_void, sockaddr, socklen_t};
use std::{
    ffi::CString,
    mem::{size_of, zeroed},
    os::fd::{AsRawFd, FromRawFd, OwnedFd},
    ptr, slice,
    sync::atomic::{fence, Ordering},
    thread,
    time::{Duration, Instant},
};

const ETH_P_ALL: u16 = 0x0003;
const SOL_PACKET: i32 = 263;
const PACKET_RX_RING: i32 = 5;
const PACKET_STATISTICS: i32 = 6;
const PACKET_VERSION: i32 = 10;
const PACKET_TX_RING: i32 = 13;
const PACKET_FANOUT: i32 = 18;
const PACKET_FANOUT_DATA: i32 = 22;
const PACKET_IGNORE_OUTGOING: i32 = 23;
const PACKET_QDISC_BYPASS: i32 = 20;
const TPACKET_V2: i32 = 1;
const TPACKET_V3: i32 = 2;
const PACKET_FANOUT_CBPF: u16 = 6;
const TP_STATUS_KERNEL: u32 = 0;
const TP_STATUS_USER: u32 = 1;
const TP_STATUS_SEND_REQUEST: u32 = 1;
const TP_STATUS_SENDING: u32 = 2;
const SO_ATTACH_FILTER: i32 = 26;

const BPF_LD: u16 = 0x00;
const BPF_ALU: u16 = 0x04;
const BPF_JMP: u16 = 0x05;
const BPF_RET: u16 = 0x06;
const BPF_H: u16 = 0x08;
const BPF_B: u16 = 0x10;
const BPF_ABS: u16 = 0x20;
const BPF_A: u16 = 0x10;
const BPF_K: u16 = 0x00;
const BPF_JEQ: u16 = 0x10;
const BPF_JGT: u16 = 0x20;
const BPF_JGE: u16 = 0x30;
const BPF_SUB: u16 = 0x10;
const BPF_MOD: u16 = 0x90;

#[repr(C)]
struct BlockDescriptor {
    version: u32,
    offset_to_priv: u32,
    header: libc::tpacket_hdr_v1,
}

#[derive(Debug, Clone, Copy)]
pub struct PacketMmapOptions {
    pub ring_bytes: usize,
    pub block_bytes: usize,
    pub frame_bytes: usize,
    pub batch_size: usize,
    pub poll_timeout_ms: i32,
}

impl PacketMmapOptions {
    pub fn validate(self) -> Result<Self> {
        if self.ring_bytes == 0
            || self.block_bytes == 0
            || self.frame_bytes < 16 * 1024
            || !self.block_bytes.is_power_of_two()
            || !self.frame_bytes.is_power_of_two()
            || !self.ring_bytes.is_multiple_of(self.block_bytes)
            || !self.block_bytes.is_multiple_of(self.frame_bytes)
            || self.batch_size == 0
        {
            bail!("invalid PACKET_MMAP geometry: {self:?}");
        }
        Ok(self)
    }

    fn rx_request(self) -> libc::tpacket_req3 {
        libc::tpacket_req3 {
            tp_block_size: self.block_bytes as u32,
            tp_block_nr: (self.ring_bytes / self.block_bytes) as u32,
            tp_frame_size: self.frame_bytes as u32,
            tp_frame_nr: (self.ring_bytes / self.frame_bytes) as u32,
            tp_retire_blk_tov: self.poll_timeout_ms.max(1) as u32,
            tp_sizeof_priv: 0,
            tp_feature_req_word: 0,
        }
    }

    fn tx_request(self) -> libc::tpacket_req {
        libc::tpacket_req {
            tp_block_size: self.block_bytes as u32,
            tp_block_nr: (self.ring_bytes / self.block_bytes) as u32,
            tp_frame_size: self.frame_bytes as u32,
            tp_frame_nr: (self.ring_bytes / self.frame_bytes) as u32,
        }
    }
}

#[derive(Debug, Default, Clone, Copy)]
pub struct PacketMmapStats {
    pub packets: u64,
    pub drops: u64,
    pub freeze_queue: u64,
}

pub struct PacketMmapRx {
    fd: OwnedFd,
    mmap_ptr: *mut u8,
    options: PacketMmapOptions,
    current_block: usize,
}

unsafe impl Send for PacketMmapRx {}

impl PacketMmapRx {
    #[allow(clippy::too_many_arguments)]
    pub fn open(
        interface: &str,
        options: PacketMmapOptions,
        destination_port_base: u16,
        port_count: usize,
        fanout_group: u16,
        worker_count: usize,
    ) -> Result<Self> {
        let options = options.validate()?;
        let fd = packet_socket()?;
        set_packet_int(fd.as_raw_fd(), PACKET_VERSION, TPACKET_V3)?;
        set_packet_int(fd.as_raw_fd(), PACKET_IGNORE_OUTGOING, 1)?;
        attach_udp_port_range_filter(fd.as_raw_fd(), destination_port_base, port_count)?;
        let request = options.rx_request();
        set_packet_opt(fd.as_raw_fd(), PACKET_RX_RING, &request)?;
        let mmap_ptr = map_ring(fd.as_raw_fd(), options.ring_bytes)?;
        bind_interface(fd.as_raw_fd(), interface)?;
        set_fanout(
            fd.as_raw_fd(),
            fanout_group,
            destination_port_base,
            worker_count,
        )?;
        Ok(Self {
            fd,
            mmap_ptr,
            options,
            current_block: 0,
        })
    }

    pub fn receive_batch<F>(&mut self, mut on_packet: F) -> Result<usize>
    where
        F: FnMut(&[u8]) -> Result<()>,
    {
        self.receive_batch_inner(&mut on_packet, true)
    }

    /// Consume only blocks already owned by userspace. Unlike
    /// [`Self::receive_batch`], this never polls for the next packet, so a zero
    /// return proves that the reader has caught up to the current ring tail.
    pub fn drain_available<F>(&mut self, mut on_packet: F) -> Result<usize>
    where
        F: FnMut(&[u8]) -> Result<()>,
    {
        self.receive_batch_inner(&mut on_packet, false)
    }

    fn receive_batch_inner<F>(&mut self, on_packet: &mut F, poll_when_empty: bool) -> Result<usize>
    where
        F: FnMut(&[u8]) -> Result<()>,
    {
        let mut packets = 0usize;
        loop {
            let block = unsafe {
                self.mmap_ptr
                    .add(self.current_block * self.options.block_bytes)
                    .cast::<BlockDescriptor>()
            };
            let status = unsafe { ptr::read_volatile(&(*block).header.block_status) };
            if status & TP_STATUS_USER == 0 {
                if poll_when_empty && packets == 0 && self.poll_readable()? {
                    continue;
                }
                break;
            }
            fence(Ordering::Acquire);
            let block_start = block as usize;
            let block_end = block_start + self.options.block_bytes;
            let count = unsafe { ptr::read_volatile(&(*block).header.num_pkts) } as usize;
            let first =
                unsafe { ptr::read_volatile(&(*block).header.offset_to_first_pkt) } as usize;
            let mut packet_ptr = unsafe { (block as *mut u8).add(first) };
            for _ in 0..count {
                if packet_ptr as usize + size_of::<libc::tpacket3_hdr>() > block_end {
                    break;
                }
                let header = unsafe { &*packet_ptr.cast::<libc::tpacket3_hdr>() };
                let data_ptr = unsafe { packet_ptr.add(header.tp_mac as usize) };
                let length = header.tp_snaplen as usize;
                if data_ptr as usize + length <= block_end {
                    let frame = unsafe { slice::from_raw_parts(data_ptr, length) };
                    on_packet(frame)?;
                    packets += 1;
                }
                if header.tp_next_offset == 0 {
                    break;
                }
                packet_ptr = unsafe { packet_ptr.add(header.tp_next_offset as usize) };
            }
            fence(Ordering::Release);
            unsafe { ptr::write_volatile(&mut (*block).header.block_status, TP_STATUS_KERNEL) };
            self.current_block =
                (self.current_block + 1) % (self.options.ring_bytes / self.options.block_bytes);
            if packets >= self.options.batch_size {
                break;
            }
        }
        Ok(packets)
    }

    pub fn statistics(&self) -> Result<PacketMmapStats> {
        let mut stats: libc::tpacket_stats_v3 = unsafe { zeroed() };
        let mut length = size_of::<libc::tpacket_stats_v3>() as socklen_t;
        let rc = unsafe {
            libc::getsockopt(
                self.fd.as_raw_fd(),
                SOL_PACKET,
                PACKET_STATISTICS,
                (&mut stats as *mut libc::tpacket_stats_v3).cast(),
                &mut length,
            )
        };
        if rc != 0 {
            return Err(std::io::Error::last_os_error()).context("PACKET_STATISTICS");
        }
        Ok(PacketMmapStats {
            packets: u64::from(stats.tp_packets),
            drops: u64::from(stats.tp_drops),
            freeze_queue: u64::from(stats.tp_freeze_q_cnt),
        })
    }

    fn poll_readable(&self) -> Result<bool> {
        let mut poll = libc::pollfd {
            fd: self.fd.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        let rc = unsafe { libc::poll(&mut poll, 1, self.options.poll_timeout_ms) };
        if rc < 0 {
            Err(std::io::Error::last_os_error()).context("poll PACKET_RX_RING")
        } else {
            Ok(rc > 0)
        }
    }
}

impl Drop for PacketMmapRx {
    fn drop(&mut self) {
        unsafe { libc::munmap(self.mmap_ptr.cast(), self.options.ring_bytes) };
    }
}

pub struct PacketMmapTx {
    fd: OwnedFd,
    mmap_ptr: *mut u8,
    options: PacketMmapOptions,
    frame_count: usize,
    current_frame: usize,
    pending: usize,
    kick_batch: usize,
    drained: bool,
}

unsafe impl Send for PacketMmapTx {}

impl PacketMmapTx {
    pub fn open(interface: &str, options: PacketMmapOptions, kick_batch: usize) -> Result<Self> {
        let options = options.validate()?;
        let fd = packet_socket()?;
        set_packet_int(fd.as_raw_fd(), PACKET_VERSION, TPACKET_V2)?;
        set_packet_int(fd.as_raw_fd(), PACKET_QDISC_BYPASS, 1)?;
        let request = options.tx_request();
        set_packet_opt(fd.as_raw_fd(), PACKET_TX_RING, &request)?;
        let mmap_ptr = map_ring(fd.as_raw_fd(), options.ring_bytes)?;
        bind_interface(fd.as_raw_fd(), interface)?;
        Ok(Self {
            fd,
            mmap_ptr,
            options,
            frame_count: request.tp_frame_nr as usize,
            current_frame: 0,
            pending: 0,
            kick_batch: kick_batch.max(1),
            drained: true,
        })
    }

    pub fn send(&mut self, frame: &[u8]) -> Result<bool> {
        self.send_with(frame.len(), |destination| {
            destination.copy_from_slice(frame);
            Ok(())
        })
    }

    /// Fill an available TX ring slot in place. The callback is not invoked
    /// while the current slot is still owned by the kernel, so callers can
    /// advance packet sequence state exactly once per accepted frame.
    pub fn send_with<F>(&mut self, frame_len: usize, fill: F) -> Result<bool>
    where
        F: FnOnce(&mut [u8]) -> Result<()>,
    {
        let data_offset = align(size_of::<libc::tpacket2_hdr>(), 16);
        if data_offset + frame_len > self.options.frame_bytes {
            bail!("{frame_len} byte frame exceeds PACKET_TX_RING frame");
        }
        let slot = unsafe {
            self.mmap_ptr
                .add(self.current_frame * self.options.frame_bytes)
        };
        let header = slot.cast::<libc::tpacket2_hdr>();
        let status = unsafe { ptr::read_volatile(&(*header).tp_status) };
        if status == TP_STATUS_SENDING || status == TP_STATUS_SEND_REQUEST {
            // A successful zero-length sendto can submit only part of a TX
            // ring before the device queue becomes busy.  Those remaining
            // SEND_REQUEST slots need another kick even though `pending` was
            // cleared after the earlier syscall.
            if status == TP_STATUS_SEND_REQUEST && self.pending == 0 {
                self.pending = 1;
            }
            let _ = self.kick()?;
            return Ok(false);
        }
        if status != 0 {
            bail!("PACKET_TX_RING returned unexpected frame status 0x{status:x}");
        }
        let destination =
            unsafe { std::slice::from_raw_parts_mut(slot.add(data_offset), frame_len) };
        fill(destination)?;
        unsafe {
            (*header).tp_len = frame_len as u32;
            (*header).tp_snaplen = frame_len as u32;
            (*header).tp_mac = data_offset as u16;
            (*header).tp_net = (data_offset + 14) as u16;
        }
        fence(Ordering::Release);
        unsafe { ptr::write_volatile(&mut (*header).tp_status, TP_STATUS_SEND_REQUEST) };
        self.drained = false;
        self.current_frame = (self.current_frame + 1) % self.frame_count;
        self.pending += 1;
        if self.pending >= self.kick_batch {
            let _ = self.kick()?;
        }
        Ok(true)
    }

    pub fn flush(&mut self) -> Result<()> {
        let deadline =
            Instant::now() + Duration::from_millis(self.options.poll_timeout_ms.max(1) as u64);
        while self.pending != 0 {
            if self.kick()? {
                break;
            }
            if Instant::now() >= deadline {
                bail!(
                    "PACKET_TX_RING flush timed out with {} pending frames",
                    self.pending
                );
            }
            self.poll_writable(self.options.poll_timeout_ms.max(1))?;
        }
        Ok(())
    }

    pub fn drain(&mut self) -> Result<()> {
        if self.drained {
            return Ok(());
        }
        // One full 512 MiB aggregate ring takes about 43 ms on 100GbE.  Two
        // seconds gives mlx5 ample time to accept every request without
        // making process shutdown depend on stale TPACKET status words.
        let deadline = Instant::now() + Duration::from_secs(2);
        let mut all_submitted_since = None;
        loop {
            // sendto(MSG_DONTWAIT) can return EAGAIN while the mlx5 queue is
            // busy.  Keep retrying the kick: clearing `pending` on EAGAIN left
            // exactly one TX ring (32,768 frames across four workers) stranded
            // at the end of the spark-2 simulator run.
            let _ = self.kick()?;
            let mut busy = 0usize;
            let mut send_requests = 0usize;
            for frame in 0..self.frame_count {
                let header = unsafe {
                    self.mmap_ptr
                        .add(frame * self.options.frame_bytes)
                        .cast::<libc::tpacket2_hdr>()
                };
                let status = unsafe { ptr::read_volatile(&(*header).tp_status) };
                if status == TP_STATUS_SEND_REQUEST {
                    busy += 1;
                    send_requests += 1;
                } else if status == TP_STATUS_SENDING {
                    busy += 1;
                } else if status != 0 {
                    bail!("PACKET_TX_RING drain saw status 0x{status:x}");
                }
            }
            if send_requests != 0 {
                all_submitted_since = None;
                self.pending = self.pending.max(send_requests);
                let _ = self.kick()?;
            } else if busy != 0 {
                // mlx5 can leave TPACKET_V2 slots in SENDING after the frame
                // is already visible at the peer.  Once no SEND_REQUEST slot
                // remains, give completion processing a short quiet period,
                // then allow close(2) to reclaim those in-flight descriptors.
                // Waiting forever here made finite spark-2 runs hang despite
                // the receiver already having accepted the exact packet
                // budget.
                let since = all_submitted_since.get_or_insert_with(Instant::now);
                if since.elapsed() >= Duration::from_millis(100) {
                    self.drained = true;
                    return Ok(());
                }
                thread::sleep(Duration::from_millis(1));
            }
            if busy == 0 {
                self.drained = true;
                return Ok(());
            }
            if Instant::now() >= deadline {
                // The peer has already observed frames whose local slots may
                // still read SEND_REQUEST/SENDING on this mlx5/TPACKET_V2
                // combination.  close(2) owns final descriptor reclamation.
                self.drained = true;
                return Ok(());
            }
            self.poll_writable(10)?;
        }
    }

    /// Returns true once all currently pending SEND_REQUEST frames have been
    /// accepted by the packet socket, or false when the nonblocking kick must
    /// be retried.
    fn kick(&mut self) -> Result<bool> {
        if self.pending == 0 {
            return Ok(true);
        }
        let rc = unsafe {
            libc::sendto(
                self.fd.as_raw_fd(),
                ptr::null(),
                0,
                libc::MSG_DONTWAIT,
                ptr::null(),
                0,
            )
        };
        if rc < 0 {
            let error = std::io::Error::last_os_error();
            if error.kind() == std::io::ErrorKind::WouldBlock {
                return Ok(false);
            }
            return Err(error).context("kick PACKET_TX_RING");
        }
        self.pending = 0;
        Ok(true)
    }

    fn poll_writable(&self, timeout_ms: i32) -> Result<()> {
        let mut poll = libc::pollfd {
            fd: self.fd.as_raw_fd(),
            events: libc::POLLOUT,
            revents: 0,
        };
        let rc = unsafe { libc::poll(&mut poll, 1, timeout_ms) };
        if rc < 0 {
            return Err(std::io::Error::last_os_error()).context("poll PACKET_TX_RING");
        }
        Ok(())
    }
}

impl Drop for PacketMmapTx {
    fn drop(&mut self) {
        if !self.drained {
            let _ = self.drain();
        }
        unsafe { libc::munmap(self.mmap_ptr.cast(), self.options.ring_bytes) };
    }
}

fn packet_socket() -> Result<OwnedFd> {
    let raw = unsafe {
        libc::socket(
            libc::AF_PACKET,
            libc::SOCK_RAW | libc::SOCK_CLOEXEC,
            i32::from(ETH_P_ALL.to_be()),
        )
    };
    if raw < 0 {
        return Err(std::io::Error::last_os_error()).context("socket(AF_PACKET)");
    }
    Ok(unsafe { OwnedFd::from_raw_fd(raw) })
}

fn map_ring(fd: i32, bytes: usize) -> Result<*mut u8> {
    let mapped = unsafe {
        libc::mmap(
            ptr::null_mut(),
            bytes,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_SHARED,
            fd,
            0,
        )
    };
    if mapped == libc::MAP_FAILED {
        Err(std::io::Error::last_os_error()).context("mmap PACKET ring")
    } else {
        Ok(mapped.cast())
    }
}

fn bind_interface(fd: i32, interface: &str) -> Result<()> {
    let name = CString::new(interface).context("interface contains NUL")?;
    let ifindex = unsafe { libc::if_nametoindex(name.as_ptr()) };
    if ifindex == 0 {
        bail!("unknown interface {interface}");
    }
    let address = libc::sockaddr_ll {
        sll_family: libc::AF_PACKET as u16,
        sll_protocol: ETH_P_ALL.to_be(),
        sll_ifindex: ifindex as i32,
        sll_hatype: 0,
        sll_pkttype: 0,
        sll_halen: 0,
        sll_addr: [0; 8],
    };
    let rc = unsafe {
        libc::bind(
            fd,
            (&address as *const libc::sockaddr_ll).cast::<sockaddr>(),
            size_of::<libc::sockaddr_ll>() as socklen_t,
        )
    };
    if rc != 0 {
        Err(std::io::Error::last_os_error()).with_context(|| format!("bind AF_PACKET {interface}"))
    } else {
        Ok(())
    }
}

fn set_fanout(fd: i32, group: u16, port_base: u16, worker_count: usize) -> Result<()> {
    let value = u32::from(group) | (u32::from(PACKET_FANOUT_CBPF) << 16);
    set_packet_opt(fd, PACKET_FANOUT, &value)?;
    let mut filter = fanout_by_port(port_base, worker_count);
    let program = libc::sock_fprog {
        len: filter.len() as u16,
        filter: filter.as_mut_ptr(),
    };
    set_packet_opt(fd, PACKET_FANOUT_DATA, &program)
}

fn attach_udp_port_range_filter(fd: i32, port_base: u16, port_count: usize) -> Result<()> {
    let mut filter = udp_port_range(port_base, port_count);
    let mut program = libc::sock_fprog {
        len: filter.len() as u16,
        filter: filter.as_mut_ptr(),
    };
    let rc = unsafe {
        libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            SO_ATTACH_FILTER,
            (&mut program as *mut libc::sock_fprog).cast(),
            size_of::<libc::sock_fprog>() as socklen_t,
        )
    };
    if rc != 0 {
        Err(std::io::Error::last_os_error()).context("attach UDP port filter")
    } else {
        Ok(())
    }
}

fn fanout_by_port(port_base: u16, worker_count: usize) -> [libc::sock_filter; 4] {
    [
        stmt(BPF_LD | BPF_H | BPF_ABS, 22),
        stmt(BPF_ALU | BPF_SUB | BPF_K, u32::from(port_base)),
        stmt(BPF_ALU | BPF_MOD | BPF_K, worker_count.max(1) as u32),
        stmt(BPF_RET | BPF_A, 0),
    ]
}

fn udp_port_range(port_base: u16, port_count: usize) -> [libc::sock_filter; 9] {
    let port_end = port_base.saturating_add(port_count.max(1).saturating_sub(1) as u16);
    [
        stmt(BPF_LD | BPF_H | BPF_ABS, 12),
        jump(BPF_JMP | BPF_JEQ | BPF_K, 0x0800, 0, 6),
        stmt(BPF_LD | BPF_B | BPF_ABS, 23),
        jump(BPF_JMP | BPF_JEQ | BPF_K, 17, 0, 4),
        stmt(BPF_LD | BPF_H | BPF_ABS, 36),
        jump(BPF_JMP | BPF_JGE | BPF_K, u32::from(port_base), 0, 2),
        jump(BPF_JMP | BPF_JGT | BPF_K, u32::from(port_end), 1, 0),
        stmt(BPF_RET | BPF_K, 0xffff),
        stmt(BPF_RET | BPF_K, 0),
    ]
}

fn stmt(code: u16, k: u32) -> libc::sock_filter {
    libc::sock_filter {
        code,
        jt: 0,
        jf: 0,
        k,
    }
}

fn jump(code: u16, k: u32, jt: u8, jf: u8) -> libc::sock_filter {
    libc::sock_filter { code, jt, jf, k }
}

fn set_packet_int(fd: i32, option: i32, value: i32) -> Result<()> {
    set_packet_opt(fd, option, &value)
}

fn set_packet_opt<T>(fd: i32, option: i32, value: &T) -> Result<()> {
    let rc = unsafe {
        libc::setsockopt(
            fd,
            SOL_PACKET,
            option,
            (value as *const T).cast::<c_void>(),
            size_of::<T>() as socklen_t,
        )
    };
    if rc != 0 {
        Err(std::io::Error::last_os_error())
            .with_context(|| format!("setsockopt SOL_PACKET/{option}"))
    } else {
        Ok(())
    }
}

fn align(value: usize, alignment: usize) -> usize {
    (value + alignment - 1) & !(alignment - 1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_stage3_ring_geometry() {
        PacketMmapOptions {
            ring_bytes: 128 * 1024 * 1024,
            block_bytes: 4 * 1024 * 1024,
            frame_bytes: 16 * 1024,
            batch_size: 8192,
            poll_timeout_ms: 10,
        }
        .validate()
        .unwrap();
    }

    #[test]
    fn filters_only_owned_udp_range_and_fans_out_by_block() {
        let range = udp_port_range(4308, 8);
        assert_eq!(range[5].k, 4308);
        assert_eq!(range[6].k, 4315);
        let fanout = fanout_by_port(4308, 8);
        assert_eq!(fanout[1].k, 4308);
        assert_eq!(fanout[2].k, 8);
    }
}
