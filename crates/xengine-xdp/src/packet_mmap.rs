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
    /// Diagnostic snapshot filter. Production receive geometry is unchanged.
    /// Keep every header/IQ prefix on the selected port; retain eight whole
    /// spectra per 65536-spectrum period on every approved destination port.
    pub fn timing_snapshot_filter(&self, ports: &[u16], timeline_port: u16) -> Result<()> {
        let mut filter = timing_snapshot_filter(ports, timeline_port)?;
        let program = libc::sock_fprog { len: filter.len() as u16, filter: filter.as_mut_ptr() };
        let rc = unsafe { libc::setsockopt(self.fd.as_raw_fd(), libc::SOL_SOCKET,
            SO_ATTACH_FILTER, (&program as *const libc::sock_fprog).cast(),
            size_of::<libc::sock_fprog>() as socklen_t) };
        if rc != 0 { return Err(std::io::Error::last_os_error()).context("timing snapshot filter"); }
        Ok(())
    }
    /// Deterministic SPSC ownership per (board, frequency block), independent
    /// of UDP port numbering. Keeps all RX CPUs useful for many-board shards.
    pub fn set_route_fanout(&self, routes: &[(u16, u16)], workers: usize) -> Result<()> {
        if routes.is_empty() || routes.len() > 512 || workers == 0 {
            bail!("invalid route fanout");
        }
        let mut fanout = fanout_by_routes(routes, workers);
        let program = libc::sock_fprog {
            len: fanout.len() as u16,
            filter: fanout.as_mut_ptr(),
        };
        set_packet_opt(self.fd.as_raw_fd(), PACKET_FANOUT_DATA, &program)
    }
    /// Explicit ingress-local socket indices, preserving the caller's global
    /// SPSC route ownership when an ingress uses only a subset of RX workers.
    pub fn set_route_owners(&self, routes: &[(u16,u16,usize)], workers:usize)->Result<()> {
        if routes.is_empty() || routes.len()>512 || workers==0 || routes.iter().any(|r|r.2>=workers) {
            bail!("invalid ingress-local route owners");
        }
        let mut fanout=fanout_by_owners(routes);
        let program=libc::sock_fprog {len:fanout.len() as u16,filter:fanout.as_mut_ptr()};
        set_packet_opt(self.fd.as_raw_fd(),PACKET_FANOUT_DATA,&program)
    }
    /// Exact destination-port set and frequency-block fanout. Port numbers are
    /// routing configuration; they never encode a scientific block identity.
    pub fn open_selected(
        interface: &str,
        options: PacketMmapOptions,
        ports: &[u16],
        blocks: &[u16],
        group: u16,
        workers: usize,
    ) -> Result<Self> {
        Self::open_selected_impl(interface,options,ports,blocks,group,workers,false)
    }
    /// Form fanout membership and allocate rings without admitting traffic.
    /// The owner must call enable_selected only after every consumer is ready.
    pub fn open_selected_gated(
        interface: &str, options: PacketMmapOptions, ports: &[u16],
        blocks: &[u16], group: u16, workers: usize,
    ) -> Result<Self> {
        Self::open_selected_impl(interface,options,ports,blocks,group,workers,true)
    }
    pub fn enable_selected(&self, ports: &[u16]) -> Result<()> {
        if ports.is_empty() || ports.contains(&0) { bail!("invalid selected receive ports"); }
        let mut filter=selected_admission_filter(ports,true);
        let program=libc::sock_fprog {len:filter.len() as u16,filter:filter.as_mut_ptr()};
        let rc=unsafe {libc::setsockopt(self.fd.as_raw_fd(),libc::SOL_SOCKET,SO_ATTACH_FILTER,
            (&program as *const libc::sock_fprog).cast(),size_of::<libc::sock_fprog>() as socklen_t)};
        if rc!=0 {return Err(std::io::Error::last_os_error()).context("enable selected receive ports");}
        Ok(())
    }
    fn open_selected_impl(
        interface: &str, options: PacketMmapOptions, ports: &[u16],
        blocks: &[u16], group: u16, workers: usize, gated: bool,
    ) -> Result<Self> {
        if ports.is_empty()
            || ports.contains(&0)
            || blocks.is_empty()
            || blocks.iter().any(|b| *b >= 16)
            || workers == 0
        {
            bail!("invalid selected receive routes")
        }
        let options = options.validate()?;
        let fd = packet_socket()?;
        set_packet_int(fd.as_raw_fd(), PACKET_VERSION, TPACKET_V3)?;
        set_packet_int(fd.as_raw_fd(), PACKET_IGNORE_OUTGOING, 1)?;
        let mut filter = selected_admission_filter(ports,!gated);
        let program = libc::sock_fprog {
            len: filter.len() as u16,
            filter: filter.as_mut_ptr(),
        };
        let rc = unsafe {
            libc::setsockopt(
                fd.as_raw_fd(),
                libc::SOL_SOCKET,
                SO_ATTACH_FILTER,
                (&program as *const libc::sock_fprog).cast(),
                size_of::<libc::sock_fprog>() as socklen_t,
            )
        };
        if rc != 0 {
            return Err(std::io::Error::last_os_error()).context("attach endpoint set filter");
        }
        set_packet_opt(fd.as_raw_fd(), PACKET_RX_RING, &options.rx_request())?;
        let mmap_ptr = map_ring(fd.as_raw_fd(), options.ring_bytes)?;
        // Own the mapping before any subsequent fallible setup. Closing only
        // the FD does not unmap a ring after bind/fanout setup fails.
        let socket = Self {
            fd,
            mmap_ptr,
            options,
            current_block: 0,
        };
        bind_interface(socket.fd.as_raw_fd(), interface)?;
        set_packet_opt(
            socket.fd.as_raw_fd(),
            PACKET_FANOUT,
            &(u32::from(group) | (u32::from(PACKET_FANOUT_CBPF) << 16)),
        )?;
        // Fanout runs on the network-header view (IPv4), unlike socket filters
        // on SOCK_RAW Ethernet. block_index low byte: IP20+UDP8+word9*8+2.
        let mut fanout = fanout_by_blocks(blocks, workers);
        let program = libc::sock_fprog {
            len: fanout.len() as u16,
            filter: fanout.as_mut_ptr(),
        };
        set_packet_opt(socket.fd.as_raw_fd(), PACKET_FANOUT_DATA, &program)?;
        Ok(socket)
    }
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

    /// One socket per worker is common on a full-band receiver. Avoid two
    /// short-lived vectors on every block retirement in this case.
    pub fn wait_readable(&self, timeout_ms: i32) -> Result<bool> {
        let mut fd = libc::pollfd {
            fd: self.fd.as_raw_fd(), events: libc::POLLIN, revents: 0,
        };
        Self::wait_fds(std::slice::from_mut(&mut fd), timeout_ms)
    }

    /// Wait once for any ingress after the caller has drained every ready ring.
    /// Never let an empty interface block service of a different ready interface.
    pub fn wait_readable_any(sockets: &[&Self], timeout_ms: i32) -> Result<bool> {
        let mut fds: Vec<_> = sockets.iter().map(|s| libc::pollfd {
            fd:s.fd.as_raw_fd(), events:libc::POLLIN, revents:0,
        }).collect();
        Self::wait_fds(&mut fds, timeout_ms)
    }

    fn wait_fds(fds: &mut [libc::pollfd], timeout_ms: i32) -> Result<bool> {
        if fds.is_empty() || timeout_ms < 0 { bail!("invalid receive wait"); }
        let rc=unsafe {libc::poll(fds.as_mut_ptr(),fds.len() as libc::nfds_t,timeout_ms)};
        if rc<0 {
            let error=std::io::Error::last_os_error();
            if error.kind()==std::io::ErrorKind::Interrupted { return Ok(false); }
            return Err(error).context("poll receive ingresses");
        }
        if fds.iter().any(|p| p.revents & (libc::POLLERR|libc::POLLHUP|libc::POLLNVAL)!=0) {
            bail!("receive ingress poll error");
        }
        Ok(rc>0)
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
            // Keep RX dormant until filters and rings are ready. Binding the
            // selected interface installs ETH_P_ALL; early traffic from every
            // 100G interface must not fill the default socket queue.
            0,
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
            libc::MAP_SHARED | libc::MAP_POPULATE,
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

fn fanout_by_blocks(blocks: &[u16], workers: usize) -> Vec<libc::sock_filter> {
    let mut p = vec![stmt(BPF_LD | BPF_B | BPF_ABS, 102)];
    for (i, b) in blocks.iter().enumerate() {
        p.push(jump(BPF_JMP | BPF_JEQ | BPF_K, u32::from(*b), 0, 1));
        p.push(stmt(BPF_RET | BPF_K, (i % workers) as u32));
    }
    p.push(stmt(BPF_RET | BPF_K, 0));
    p
}
fn fanout_by_routes(routes: &[(u16, u16)], workers: usize) -> Vec<libc::sock_filter> {
    fanout_by_owners(&routes.iter().enumerate().map(|(i,&(b,f))|(b,f,i%workers)).collect::<Vec<_>>())
}
fn fanout_by_owners(routes:&[(u16,u16,usize)]) -> Vec<libc::sock_filter> {
    let mut p = Vec::new();
    for &(board, block, owner) in routes {
        // Fanout sees IPv4: 20-byte IP + 8-byte UDP + SPEC word1[63:48].
        // SPEC is little-endian while classic BPF halfword loads are network order.
        p.push(stmt(BPF_LD | BPF_H | BPF_ABS, 42));
        p.push(jump(
            BPF_JMP | BPF_JEQ | BPF_K,
            u32::from(board.swap_bytes()),
            0,
            3,
        ));
        p.push(stmt(BPF_LD | BPF_B | BPF_ABS, 102));
        p.push(jump(BPF_JMP | BPF_JEQ | BPF_K, u32::from(block), 0, 1));
        p.push(stmt(BPF_RET | BPF_K, owner as u32));
    }
    p.push(stmt(BPF_RET | BPF_K, 0));
    p
}

fn selected_admission_filter(ports: &[u16], enabled: bool) -> Vec<libc::sock_filter> {
    if enabled {udp_port_set(ports)} else {vec![stmt(BPF_RET | BPF_K,0)]}
}

fn udp_port_set(ports: &[u16]) -> Vec<libc::sock_filter> {
    let mut p = vec![
        stmt(BPF_LD | BPF_H | BPF_ABS, 12),
        jump(BPF_JMP | BPF_JEQ | BPF_K, 0x0800, 1, 0),
        stmt(BPF_RET | BPF_K, 0),
        stmt(BPF_LD | BPF_B | BPF_ABS, 23),
        jump(BPF_JMP | BPF_JEQ | BPF_K, 17, 1, 0),
        stmt(BPF_RET | BPF_K, 0),
        stmt(BPF_LD | BPF_H | BPF_ABS, 36),
    ];
    let unique: std::collections::BTreeSet<_> = ports.iter().copied().collect();
    for port in unique {
        p.push(jump(BPF_JMP | BPF_JEQ | BPF_K, u32::from(port), 0, 1));
        p.push(stmt(BPF_RET | BPF_K, 0xffff));
    }
    p.push(stmt(BPF_RET | BPF_K, 0));
    p
}

fn timing_snapshot_filter(ports: &[u16], timeline_port: u16) -> Result<Vec<libc::sock_filter>> {
    if ports.is_empty() || ports.len()>64 || ports.contains(&0) || !ports.contains(&timeline_port) {
        bail!("invalid timing capture ports");
    }
    let mut p=vec![stmt(0x28,12),jump(0x15,0x0800,1,0),stmt(0x06,0),
        stmt(0x30,14),jump(0x15,0x45,1,0),stmt(0x06,0),
        stmt(0x30,23),jump(0x15,17,1,0),stmt(0x06,0),stmt(0x28,36)];
    let ports:std::collections::BTreeSet<_>=ports.iter().copied().collect();
    let accept=10+ports.len()+1;
    for port in ports {
        let here=p.len(); p.push(jump(0x15,u32::from(port),(accept-here-1) as u8,0));
    }
    p.push(stmt(0x06,0));
    // sequence is a little-endian u32 at Ethernet14+IP20+UDP8+52.
    // (sequence & 0x000fffff) < 128: 8 complete spectra every 0.839 s.
    p.extend([stmt(0x20,94),stmt(0x54,0x80ff0f00),jump(0x15,0,0,1),stmt(0x06,9000),
        stmt(0x28,36),jump(0x15,u32::from(timeline_port),0,1),stmt(0x06,330),stmt(0x06,0)]);
    Ok(p)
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
    fn explicit_ingress_owners_are_not_replaced_by_global_route_modulo() {
        let routes=[(130,15,0),(130,4,2),(130,9,1),(130,0,2)];
        let program=fanout_by_owners(&routes);
        for (board,block,owner) in routes {
            let h=xengine_protocol::T510SpecHeader::new_with_sample_rate(board,block,17,320_000_000).unwrap();
            let mut network=vec![0u8;28];network.extend(h.encode());
            assert_eq!(interpret(&program,&network),owner as u32);
        }
    }

    #[test]
    fn board_block_fanout_preserves_spsc_ownership_for_full_port_profiles() {
        for (boards, blocks) in [(1, 16), (4, 4), (8, 2), (16, 1)] {
            let routes = (0..blocks)
                .flat_map(|b| {
                    (0..boards).map(move |board| (0x102 + board as u16, (b * 7 % 16) as u16))
                })
                .collect::<Vec<_>>();
            let program = fanout_by_routes(&routes, 16);
            let mut workers = std::collections::BTreeSet::new();
            for (i, &(board, block)) in routes.iter().enumerate() {
                let h = xengine_protocol::T510SpecHeader::new_with_sample_rate(
                    board,
                    block,
                    17,
                    320_000_000,
                )
                .unwrap();
                let mut network = vec![0u8; 28];
                network.extend(h.encode());
                let worker = interpret(&program, &network);
                assert_eq!(worker, i as u32 % 16);
                workers.insert(worker);
            }
            assert_eq!(workers.len(), 16);
        }
    }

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
    fn interpret(program: &[libc::sock_filter], bytes: &[u8]) -> u32 {
        let (mut pc, mut a) = (0, 0);
        loop {
            let p = &program[pc];
            pc += 1;
            match p.code {
                0x20 => {
                    let i=p.k as usize;
                    if i+4>bytes.len(){return 0;}
                    a=u32::from_be_bytes(bytes[i..i+4].try_into().unwrap());
                }
                0x54 => a &= p.k,
                x if x == BPF_LD | BPF_H | BPF_ABS => {
                    let i = p.k as usize;
                    if i + 1 >= bytes.len() {
                        return 0;
                    }
                    a = u32::from(u16::from_be_bytes([bytes[i], bytes[i + 1]]));
                }
                x if x == BPF_LD | BPF_B | BPF_ABS => {
                    let i = p.k as usize;
                    if i >= bytes.len() {
                        return 0;
                    }
                    a = u32::from(bytes[i]);
                }
                x if x == BPF_JMP | BPF_JEQ | BPF_K => {
                    pc += usize::from(if a == p.k { p.jt } else { p.jf })
                }
                x if x == BPF_RET | BPF_K => return p.k,
                _ => panic!("unexpected BPF opcode"),
            }
        }
    }
    #[test]
    fn preparation_gate_rejects_all_packets_then_restores_exact_endpoint_filter() {
        let ports=[4308,4323];
        let closed=selected_admission_filter(&ports,false);
        let open=selected_admission_filter(&ports,true);
        for port in [4308u16,4323,9999] {
            let mut wire=vec![0u8;8490];wire[12..14].copy_from_slice(&0x0800u16.to_be_bytes());
            wire[14]=0x45;wire[23]=17;wire[36..38].copy_from_slice(&port.to_be_bytes());
            assert_eq!(interpret(&closed,&wire),0,"traffic admitted during preparation");
            assert_eq!(interpret(&open,&wire),if ports.contains(&port){0xffff}else{0});
        }
    }
    #[test]
    fn timing_filter_keeps_continuous_headers_and_complete_periodic_spectra() {
        let p=timing_snapshot_filter(&(4308..4324).collect::<Vec<_>>(),4323).unwrap();
        for base in [0u32,1<<20,u32::MAX-(1<<20)+1] {
            for sequence in [0u32,15,16,127,128,255,1<<19] {
                for port in [4308u16,4310,4323,9999] {
                    let mut wire=vec![0u8;8490];wire[12..14].copy_from_slice(&0x0800u16.to_be_bytes());
                    wire[14]=0x45;wire[23]=17;wire[36..38].copy_from_slice(&port.to_be_bytes());
                    let seq=base.wrapping_add(sequence);wire[94..98].copy_from_slice(&seq.to_le_bytes());
                    let expected=if port==9999 {0} else if seq&0xfffff<128 {9000} else if port==4323 {330} else {0};
                    assert_eq!(interpret(&p,&wire),expected,"port={port} sequence={seq}");
                    wire[14]=0x46;assert_eq!(interpret(&p,&wire),0);
                }
            }
        }
    }
    #[test]
    fn arbitrary_port_set_and_block_fanout_use_actual_wire_views() {
        use crate::packet::{build_wire_packet, udp_packet, WireSpec};
        let filter = udp_port_set(&[15000, 50001, 15000]);
        let fanout = fanout_by_blocks(&[3, 15], 2);
        for board in [1, 23] {
            for block in [3, 15] {
                let mut header = xengine_protocol::T510SpecHeader::new(board, block, 0);
                header.version = 6;
                let wire = build_wire_packet(&WireSpec {
                    source_mac: [2; 6],
                    destination_mac: [4; 6],
                    source_ip: "10.0.0.1".parse().unwrap(),
                    destination_ip: "10.0.0.2".parse().unwrap(),
                    source_port: 12001 + 31 * block,
                    destination_port: 15000,
                    header,
                    payload: &[0; xengine_protocol::PAYLOAD_BYTES],
                })
                .unwrap();
                assert_eq!(interpret(&filter, &wire), 0xffff);
                assert_eq!(
                    interpret(&fanout, &wire[14..]),
                    if block == 3 { 0 } else { 1 }
                );
                for bytes in [&wire[..], &wire[14..]] {
                    let p = udp_packet(bytes).unwrap();
                    assert_eq!(p.source_port, 12001 + 31 * block);
                    assert_eq!(p.destination_port, 15000);
                    assert_eq!(
                        p.source_ip,
                        "10.0.0.1".parse::<std::net::Ipv4Addr>().unwrap()
                    );
                    assert_eq!(
                        xengine_protocol::T510SpecHeader::decode_datagram(p.payload)
                            .unwrap()
                            .0
                            .board_id,
                        board
                    );
                }
                let mut rejected = wire;
                rejected[36..38].copy_from_slice(&4308u16.to_be_bytes());
                assert_eq!(interpret(&filter, &rejected), 0);
            }
        }
    }
}

#[cfg(test)]
mod dormant_socket_tests {
    use super::*;
    #[test]
    #[ignore = "requires CAP_NET_RAW; sends only loopback UDP"]
    fn ready_second_ingress_is_serviced_while_first_remains_empty() {
        let sink_a=std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let sink_b=std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let sender=std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let ports=[sink_a.local_addr().unwrap().port(),sink_b.local_addr().unwrap().port()];
        let options=PacketMmapOptions {ring_bytes:4*1024*1024,block_bytes:1024*1024,
            frame_bytes:16384,batch_size:64,poll_timeout_ms:1};
        let group=(std::process::id()%50000+1000) as u16;
        let mut idle=PacketMmapRx::open_selected_gated("lo",options,&ports[..1],&[0],group,1).unwrap();
        let mut active=PacketMmapRx::open_selected_gated("lo",options,&ports[1..],&[1],group+1,1).unwrap();
        idle.enable_selected(&ports[..1]).unwrap();active.enable_selected(&ports[1..]).unwrap();
        sender.send_to(&[77;512],sink_b.local_addr().unwrap()).unwrap();
        assert!(PacketMmapRx::wait_readable_any(&[&idle,&active],1000).unwrap());
        assert_eq!(idle.drain_available(|_|panic!("unexpected empty-ingress data")).unwrap(),0);
        let mut seen=0;active.drain_available(|_|{seen+=1;Ok(())}).unwrap();assert!(seen>0);
        assert_eq!(idle.statistics().unwrap().drops,0);assert_eq!(active.statistics().unwrap().drops,0);
    }

    #[test]
    #[ignore = "requires CAP_NET_RAW; sends only loopback UDP"]
    fn gated_socket_defers_traffic_until_consumer_activation() {
        let sink=std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let sender=std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let port=sink.local_addr().unwrap().port();
        let mut rx=PacketMmapRx::open_selected_gated("lo",PacketMmapOptions {
            ring_bytes:4*1024*1024,block_bytes:512*1024,frame_bytes:16384,batch_size:64,poll_timeout_ms:1,
        },&[port],&[15],(std::process::id()%60000+1000) as u16,1).unwrap();
        for _ in 0..100 {sender.send_to(&[42u8;512],sink.local_addr().unwrap()).unwrap();}
        thread::sleep(Duration::from_millis(30));
        assert_eq!(rx.drain_available(|_|panic!("received before admission")).unwrap(),0);
        let stats=rx.statistics().unwrap();assert_eq!((stats.packets,stats.drops,stats.freeze_queue),(0,0,0));
        assert!(rx.wait_readable(-1).is_err());
        assert!(!rx.wait_readable(0).unwrap());
        rx.enable_selected(&[port]).unwrap();
        sender.send_to(&[43u8;8192],sink.local_addr().unwrap()).unwrap();
        assert!(rx.wait_readable(1000).unwrap());
        let deadline=Instant::now()+Duration::from_secs(1);let mut received=0;
        while received==0 && Instant::now()<deadline {rx.receive_batch(|_|{received+=1;Ok(())}).unwrap();}
        assert!(received>0,"no packets after consumer activation");
    }
    #[test]
    #[ignore = "requires CAP_NET_RAW; sends only loopback UDP"]
    fn packet_socket_is_dormant_until_interface_bind() {
        let fd = packet_socket().unwrap();
        let sink = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let sender = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        sender.send_to(b"dormant-raw-socket-probe", sink.local_addr().unwrap()).unwrap();
        let mut data = [0u8; 2048];
        let n = unsafe { libc::recv(fd.as_raw_fd(), data.as_mut_ptr().cast(), data.len(), libc::MSG_DONTWAIT) };
        assert_eq!(n, -1, "socket captured before filters/interface binding");
        assert_eq!(std::io::Error::last_os_error().raw_os_error(), Some(libc::EAGAIN));
        bind_interface(fd.as_raw_fd(), "lo").unwrap();
        sender.send_to(b"bound-raw-socket-probe", sink.local_addr().unwrap()).unwrap();
        let mut poll=libc::pollfd {fd:fd.as_raw_fd(), events:libc::POLLIN,revents:0};
        assert!(unsafe { libc::poll(&mut poll,1,1000) }>0, "bound socket did not receive loopback traffic");
    }
}
