use anyhow::{bail, Result};
use rand::{rngs::SmallRng, Rng, SeedableRng};
use std::{
    collections::VecDeque,
    f64::consts::TAU,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    thread,
    time::{Duration, Instant},
    time::{SystemTime, UNIX_EPOCH},
};
use xengine_config::{parse_mac, SimulatorConfig, SimulatorPattern, TransportBackend};
use xengine_protocol::{Stage1Header, PAYLOAD_BYTES};
use xengine_xdp::packet::{build_wire_packet, write_wire_packet, WireSpec};

#[derive(Debug, Default, Clone)]
pub struct GeneratorStats {
    pub generated: u64,
    pub dropped: u64,
    pub duplicated: u64,
    pub corrupted: u64,
    pub truncated: u64,
}

pub struct Generator {
    config: SimulatorConfig,
    source_mac: [u8; 6],
    destination_mac: [u8; 6],
    spectrum: u64,
    cursor: usize,
    packet_ordinal: u64,
    unix_sec: u64,
    payload_cycle: Vec<Vec<u8>>,
    rng: SmallRng,
    reorder: VecDeque<Vec<u8>>,
    pub stats: GeneratorStats,
}

impl Generator {
    pub fn new(config: SimulatorConfig) -> Result<Self> {
        config.validate()?;
        let source_mac = parse_mac(&config.source_mac)?;
        let destination_mac = parse_mac(&config.destination_mac)?;
        let seed = match config.pattern {
            SimulatorPattern::Random { seed } => seed,
            _ => 0x2701_2026,
        };
        let unix_sec = config.pacing.start_unix_ns.map_or_else(
            || {
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs()
            },
            |start_ns| start_ns / 1_000_000_000,
        );
        let mut this = Self {
            config,
            source_mac,
            destination_mac,
            spectrum: 0,
            cursor: 0,
            packet_ordinal: 0,
            unix_sec,
            payload_cycle: Vec::new(),
            rng: SmallRng::seed_from_u64(seed),
            reorder: VecDeque::new(),
            stats: GeneratorStats::default(),
        };
        this.precompute_payloads();
        Ok(this)
    }

    pub fn next_wire_packet(&mut self) -> Result<Option<Vec<u8>>> {
        let block_count = self.config.blocks.len();
        let board_count = self.config.board_ids.len();
        let board_slot = self.cursor / block_count;
        let block_slot = self.cursor % block_count;
        let board = self.config.board_ids[board_slot];
        let block = self.config.blocks[block_slot];
        let ordinal = self.packet_ordinal;
        self.packet_ordinal += 1;
        self.cursor += 1;
        if self.cursor == block_count * board_count {
            self.cursor = 0;
            self.spectrum += 1;
        }
        if hits(self.config.impairments.loss_every, ordinal) {
            self.stats.dropped += 1;
            return Ok(self.reorder.pop_front());
        }
        let mut header = Stage1Header::new(
            board,
            block,
            self.spectrum.saturating_sub((self.cursor == 0) as u64),
        );
        header.sample0 = header
            .sample0
            .saturating_add(self.config.t510.epoch_sample0);
        header.epoch_mode = self.config.t510.epoch_mode;
        header.scale_id = self.config.t510.scale_id;
        header.fft_shift = self.config.t510.fft_shift;
        header.spec_sample_rate_hz = self.config.t510.spec_sample_rate_hz;
        header.pps_count = header.sample0 / 245_760_000;
        header.unix_sec = self.unix_sec.saturating_add(header.pps_count);
        let payload_slot = (header.sample0 / xengine_protocol::SAMPLE0_STRIDE_RAW as u64) as usize
            % self.payload_cycle.len();
        let source_port = header.source_port();
        let mut packet = build_wire_packet(&WireSpec {
            source_mac: self.source_mac,
            destination_mac: self.destination_mac,
            source_ip: self.config.source_ip,
            destination_ip: self.config.destination_ip,
            source_port,
            destination_port: header.destination_port(),
            header,
            payload: &self.payload_cycle[payload_slot],
        })?;
        if hits(self.config.impairments.corrupt_header_every, ordinal) {
            let header_byte = xengine_xdp::packet::ETHERNET_HEADER
                + xengine_xdp::packet::IPV4_HEADER
                + xengine_xdp::packet::UDP_HEADER;
            packet[header_byte] ^= 0xff;
            self.stats.corrupted += 1;
        }
        if hits(self.config.impairments.truncate_every, ordinal) {
            packet.truncate(packet.len() - 64);
            self.stats.truncated += 1;
        }
        self.stats.generated += 1;
        if hits(self.config.impairments.duplicate_every, ordinal) {
            self.reorder.push_back(packet.clone());
            self.stats.duplicated += 1;
        }
        if self.config.impairments.reorder_window > 0 {
            self.reorder.push_back(packet);
            if self.reorder.len() <= self.config.impairments.reorder_window {
                return Ok(None);
            }
            return Ok(self.reorder.pop_back());
        }
        Ok(Some(packet))
    }

    /// Allocation-free full-rate packet generation. Impairments intentionally
    /// remain on `next_wire_packet`, where owning/reordering frames is needed.
    pub fn next_wire_packet_into(&mut self, packet: &mut [u8]) -> Result<()> {
        if !self.config.pacing.full_rate {
            bail!("allocation-free generator is reserved for full-rate mode");
        }
        let block_count = self.config.blocks.len();
        let board_count = self.config.board_ids.len();
        let board_slot = self.cursor / block_count;
        let block_slot = self.cursor % block_count;
        let board = self.config.board_ids[board_slot];
        let block = self.config.blocks[block_slot];
        self.packet_ordinal += 1;
        self.cursor += 1;
        if self.cursor == block_count * board_count {
            self.cursor = 0;
            self.spectrum += 1;
        }
        let spectrum = self.spectrum.saturating_sub((self.cursor == 0) as u64);
        let mut header = Stage1Header::new(board, block, spectrum);
        header.sample0 = header
            .sample0
            .saturating_add(self.config.t510.epoch_sample0);
        header.epoch_mode = self.config.t510.epoch_mode;
        header.scale_id = self.config.t510.scale_id;
        header.fft_shift = self.config.t510.fft_shift;
        header.spec_sample_rate_hz = self.config.t510.spec_sample_rate_hz;
        header.pps_count = header.sample0 / 245_760_000;
        header.unix_sec = self.unix_sec.saturating_add(header.pps_count);
        let payload_slot = (header.sample0 / xengine_protocol::SAMPLE0_STRIDE_RAW as u64) as usize
            % self.payload_cycle.len();
        write_wire_packet(
            packet,
            &WireSpec {
                source_mac: self.source_mac,
                destination_mac: self.destination_mac,
                source_ip: self.config.source_ip,
                destination_ip: self.config.destination_ip,
                source_port: header.source_port(),
                destination_port: header.destination_port(),
                header,
                payload: &self.payload_cycle[payload_slot],
            },
        )?;
        self.stats.generated += 1;
        Ok(())
    }

    pub fn packets_per_second(&self) -> u64 {
        u64::from(self.config.pacing.spectrum_rate_hz)
            * self.config.blocks.len() as u64
            * self.config.board_ids.len() as u64
    }
    pub fn target_bits_per_second(&self) -> f64 {
        self.packets_per_second() as f64
            * xengine_xdp::packet::WIRE_ON_MEDIUM_BYTES as f64
            * 8.0
            * self.config.pacing.rate_scale
    }

    pub fn udp_payload_bits_per_second(&self) -> f64 {
        self.packets_per_second() as f64
            * xengine_protocol::UDP_PAYLOAD_BYTES as f64
            * 8.0
            * self.config.pacing.rate_scale
    }

    fn precompute_payloads(&mut self) {
        let cycle = match self.config.pattern {
            SimulatorPattern::Tone { period_spectra, .. } => period_spectra.clamp(1, 4096) as usize,
            SimulatorPattern::Counter => 256,
            _ => 1,
        };
        for t in 0..cycle {
            let mut payload = vec![0u8; PAYLOAD_BYTES];
            for channel in 0..256 {
                for input in 0..8 {
                    let (i, q) = match self.config.pattern {
                        SimulatorPattern::Constant { i, q } => (i, q),
                        SimulatorPattern::Counter => {
                            (((t * 2048 + channel * 8 + input) & 0x7fff) as i16, 0)
                        }
                        SimulatorPattern::Tone {
                            amplitude,
                            period_spectra,
                        } => {
                            let phase = TAU * t as f64 / period_spectra.max(1) as f64;
                            (
                                (amplitude as f64 * phase.cos()) as i16,
                                (amplitude as f64 * phase.sin()) as i16,
                            )
                        }
                        SimulatorPattern::Random { .. } => (self.rng.random(), self.rng.random()),
                    };
                    let offset = (channel * 8 + input) * 4;
                    payload[offset..offset + 2].copy_from_slice(&i.to_le_bytes());
                    payload[offset + 2..offset + 4].copy_from_slice(&q.to_le_bytes());
                }
            }
            self.payload_cycle.push(payload);
        }
    }
}

fn hits(period: Option<u64>, ordinal: u64) -> bool {
    period.is_some_and(|p| p > 0 && (ordinal + 1).is_multiple_of(p))
}

pub fn validate_generated_packet(config: SimulatorConfig) -> Result<()> {
    let mut generator = Generator::new(config)?;
    for _ in 0..1024 {
        if let Some(wire) = generator.next_wire_packet()? {
            let (source, destination, data) = xengine_xdp::packet::udp_payload(&wire)?;
            xengine_protocol::Stage1Header::validate_datagram(data, source, destination)?;
            return Ok(());
        }
    }
    bail!("impairments suppressed all first 1024 packets")
}

#[cfg(target_os = "linux")]
pub fn run(config: SimulatorConfig) -> Result<()> {
    config.validate()?;
    let running = Arc::new(AtomicBool::new(true));
    let signal = running.clone();
    ctrlc::set_handler(move || signal.store(false, Ordering::Relaxed))?;
    let mut workers = Vec::new();
    for (worker_index, &queue) in config.tx_queues.iter().enumerate() {
        let mut worker_config = config.clone();
        worker_config.blocks = config
            .blocks
            .iter()
            .enumerate()
            .filter_map(|(i, &block)| (i % config.tx_queues.len() == worker_index).then_some(block))
            .collect();
        if worker_config.blocks.is_empty() {
            continue;
        }
        worker_config.tx_queues = vec![queue];
        let running = running.clone();
        workers.push(
            thread::Builder::new()
                .name(format!("fengine-tx-{queue}"))
                .spawn(move || -> Result<GeneratorStats> {
                    if let Some(&cpu) = worker_config.cpu_affinity.get(worker_index) {
                        pin_current_thread(cpu)?;
                    }
                    enum TxSocket {
                        AfXdp(Box<xengine_xdp::socket::AfXdpSocket>),
                        PacketMmap(xengine_xdp::packet_mmap::PacketMmapTx),
                    }
                    let mut socket = match worker_config.transport.backend {
                        TransportBackend::AfXdp => {
                            TxSocket::AfXdp(Box::new(xengine_xdp::socket::AfXdpSocket::bind(
                                &worker_config.interface,
                                queue,
                                &worker_config.xdp,
                                false,
                                true,
                            )?))
                        }
                        TransportBackend::PacketMmap => {
                            let workers = worker_config.transport.worker_count.max(1);
                            let total = worker_config.transport.ring_mb * 1024 * 1024;
                            let block = worker_config.transport.block_mb * 1024 * 1024;
                            let per_worker = (total / workers).max(block);
                            TxSocket::PacketMmap(xengine_xdp::packet_mmap::PacketMmapTx::open(
                                &worker_config.interface,
                                xengine_xdp::packet_mmap::PacketMmapOptions {
                                    ring_bytes: per_worker - per_worker % block,
                                    block_bytes: block,
                                    frame_bytes: worker_config.transport.frame_kb * 1024,
                                    batch_size: worker_config.transport.batch_size,
                                    poll_timeout_ms: 10,
                                },
                                worker_config.pacing.burst_packets,
                            )?)
                        }
                    };
                    let mut generator = Generator::new(worker_config.clone())?;
                    let mut full_rate_packet = vec![0u8; xengine_xdp::packet::WIRE_PACKET_BYTES];
                    // Arm every worker only after its socket, mmap ring and
                    // payload templates are ready.  Waiting in the parent
                    // before spawning made the two nodes race through ring
                    // allocation after the nominal common epoch.
                    if let Some(start_ns) = worker_config.pacing.start_unix_ns {
                        wait_until_unix_ns(start_ns);
                    }
                    let mut emitted = 0u64;
                    let burst_packets = worker_config.pacing.burst_packets.max(1) as u64;
                    let pacing_started = Instant::now();
                    let ramp_duration =
                        Duration::from_secs(u64::from(worker_config.pacing.ramp_seconds));
                    let target_scale = worker_config.pacing.rate_scale;
                    let mut burst_period = compute_burst_period(
                        burst_packets,
                        generator.packets_per_second(),
                        ramped_rate_scale(target_scale, ramp_duration, Duration::ZERO),
                    );
                    let mut next_burst = Instant::now() + burst_period;
                    while running.load(Ordering::Relaxed) {
                        if worker_config
                            .pacing
                            .spectra_limit
                            .is_some_and(|limit| generator.spectrum >= limit)
                        {
                            break;
                        }
                        let transmitted = if worker_config.pacing.full_rate
                            && matches!(socket, TxSocket::PacketMmap(_))
                        {
                            let mut stalls = 0u64;
                            while !match &mut socket {
                                TxSocket::PacketMmap(socket) => socket
                                    .send_with(xengine_xdp::packet::WIRE_PACKET_BYTES, |frame| {
                                        generator.next_wire_packet_into(frame)
                                    })?,
                                TxSocket::AfXdp(_) => unreachable!(),
                            } {
                                stalls += 1;
                                if stalls == 1_000_000 {
                                    bail!("TX worker {queue} stalled after {stalls} retries");
                                }
                                if !running.load(Ordering::Relaxed) {
                                    break;
                                }
                                std::hint::spin_loop();
                            }
                            true
                        } else {
                            let owned_packet;
                            let packet = if worker_config.pacing.full_rate {
                                generator.next_wire_packet_into(&mut full_rate_packet)?;
                                Some(full_rate_packet.as_slice())
                            } else {
                                owned_packet = generator.next_wire_packet()?;
                                owned_packet.as_deref()
                            };
                            let Some(packet) = packet else { continue };
                            let mut stalls = 0u64;
                            let sent = |socket: &mut TxSocket, packet: &[u8]| -> Result<bool> {
                                match socket {
                                    TxSocket::AfXdp(socket) => socket.send(packet),
                                    TxSocket::PacketMmap(socket) => socket.send(packet),
                                }
                            };
                            while !sent(&mut socket, packet)? {
                                stalls += 1;
                                if stalls == 1_000_000 {
                                    bail!("TX worker {queue} stalled after {stalls} retries");
                                }
                                if !running.load(Ordering::Relaxed) {
                                    break;
                                }
                                std::hint::spin_loop();
                            }
                            true
                        };
                        if transmitted {
                            emitted += 1;
                            if emitted.is_multiple_of(burst_packets) {
                                // A whole-burst busy wait burns one logical CPU per TX
                                // queue and steals execution resources from the X-engine
                                // thread on the sibling.  Sleep for the coarse portion of
                                // the absolute deadline, retaining a short spin tail for
                                // sub-burst pacing accuracy.
                                let spin_tail = Duration::from_micros(10);
                                let remaining =
                                    next_burst.saturating_duration_since(Instant::now());
                                if remaining > spin_tail {
                                    thread::sleep(remaining - spin_tail);
                                }
                                while Instant::now() < next_burst {
                                    std::hint::spin_loop();
                                }
                                let now = Instant::now();
                                burst_period = compute_burst_period(
                                    burst_packets,
                                    generator.packets_per_second(),
                                    ramped_rate_scale(
                                        target_scale,
                                        ramp_duration,
                                        pacing_started.elapsed(),
                                    ),
                                );
                                next_burst =
                                    if now.saturating_duration_since(next_burst) > burst_period {
                                        now + burst_period
                                    } else {
                                        next_burst + burst_period
                                    };
                            }
                        }
                    }
                    if let TxSocket::PacketMmap(socket) = &mut socket {
                        socket.drain()?;
                    }
                    Ok(generator.stats)
                })?,
        );
    }
    for worker in workers {
        worker
            .join()
            .map_err(|_| anyhow::anyhow!("simulator TX worker panicked"))??;
    }
    Ok(())
}

fn compute_burst_period(burst_packets: u64, packets_per_second: u64, rate_scale: f64) -> Duration {
    Duration::from_secs_f64(burst_packets as f64 / packets_per_second as f64 / rate_scale)
}

fn ramped_rate_scale(target: f64, ramp: Duration, elapsed: Duration) -> f64 {
    if ramp.is_zero() || elapsed >= ramp {
        return target;
    }
    let progress = elapsed.as_secs_f64() / ramp.as_secs_f64();
    target * (0.1 + 0.9 * progress)
}

fn wait_until_unix_ns(start_ns: u64) {
    const SPIN_TAIL: Duration = Duration::from_micros(100);
    loop {
        let now_ns = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64;
        if now_ns >= start_ns {
            return;
        }
        let remaining = Duration::from_nanos(start_ns - now_ns);
        if remaining > SPIN_TAIL {
            thread::sleep(remaining - SPIN_TAIL);
        } else {
            std::hint::spin_loop();
        }
    }
}

#[cfg(target_os = "linux")]
fn pin_current_thread(cpu: usize) -> Result<()> {
    let mut set = unsafe { std::mem::zeroed::<libc::cpu_set_t>() };
    unsafe {
        libc::CPU_ZERO(&mut set);
        libc::CPU_SET(cpu, &mut set);
        let rc = libc::pthread_setaffinity_np(
            libc::pthread_self(),
            std::mem::size_of::<libc::cpu_set_t>(),
            &set,
        );
        if rc != 0 {
            bail!("pthread_setaffinity_np CPU {cpu}: errno {rc}")
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv4Addr;
    use xengine_config::*;
    fn config() -> SimulatorConfig {
        SimulatorConfig {
            schema_version: 1,
            interface: "eth0".into(),
            source_ip: Ipv4Addr::new(10, 0, 0, 1),
            source_mac: "00:01:02:03:04:05".into(),
            destination_ip: Ipv4Addr::new(10, 0, 0, 2),
            destination_mac: "06:07:08:09:0a:0b".into(),
            blocks: vec![8, 9],
            board_ids: vec![0, 1],
            tx_queues: vec![0],
            cpu_affinity: vec![],
            transport: TransportConfig::default(),
            t510: T510SimulatorHeaderConfig::default(),
            xdp: XdpConfig {
                mode: XdpMode::ZeroCopy,
                frame_size: 4096,
                umem_frames: 4096,
                ring_size: 2048,
                require_multi_buffer_segments: 3,
            },
            pattern: SimulatorPattern::Counter,
            pacing: PacingConfig {
                spectrum_rate_hz: 30000,
                rate_scale: 1.,
                burst_packets: 64,
                ramp_seconds: 0,
                full_rate: false,
                start_unix_ns: None,
                spectra_limit: None,
            },
            impairments: Default::default(),
        }
    }
    #[test]
    fn sequence_keeps_global_sixteen_block_numbering() {
        let mut g = Generator::new(config()).unwrap();
        let mut frames = vec![];
        for _ in 0..8 {
            let w = g.next_wire_packet().unwrap().unwrap();
            let (source, destination, data) = xengine_xdp::packet::udp_payload(&w).unwrap();
            frames.push(
                Stage1Header::validate_datagram(data, source, destination)
                    .unwrap()
                    .0
                    .frame_id,
            );
        }
        assert_eq!(frames, &[8, 9, 8, 9, 24, 25, 24, 25]);
    }

    #[test]
    fn full_rate_generator_reuses_caller_buffer() {
        let mut config = config();
        config.pacing.full_rate = true;
        let mut generator = Generator::new(config).unwrap();
        let mut wire = vec![0u8; xengine_xdp::packet::WIRE_PACKET_BYTES];
        generator.next_wire_packet_into(&mut wire).unwrap();
        let (source, destination, datagram) = xengine_xdp::packet::udp_payload(&wire).unwrap();
        let (header, _) = Stage1Header::validate_datagram(datagram, source, destination).unwrap();
        assert_eq!(header.block_index, 8);
        assert_eq!(header.board_id, 0);
    }

    #[test]
    fn pacing_ramp_reaches_the_requested_rate() {
        let ramp = Duration::from_secs(10);
        assert!((ramped_rate_scale(1.0, ramp, Duration::ZERO) - 0.1).abs() < 1e-12);
        assert!((ramped_rate_scale(1.0, ramp, Duration::from_secs(5)) - 0.55).abs() < 1e-12);
        assert_eq!(ramped_rate_scale(1.0, ramp, ramp), 1.0);
        assert_eq!(ramped_rate_scale(0.5, Duration::ZERO, ramp), 0.5);
    }
}
