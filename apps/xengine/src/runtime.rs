use anyhow::{bail, Result};
use async_trait::async_trait;
use crossbeam_channel::{bounded, Receiver};
use parking_lot::Mutex;
use prost::Message;
use std::{
    collections::HashMap,
    mem::size_of,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    thread,
    time::{Duration, Instant},
};
use xengine_config::{NodeConfig, TransportBackend};
use xengine_control::{
    proto::{StartObservationRequest, StopObservationRequest},
    telemetry::TelemetryHub,
    telemetry_proto::{Baseline, MetricSnapshot, TelemetryFrame},
    LifecycleHooks, Metrics,
};
use xengine_core::{
    assembler::{AssembledSpectrum, Assembler, Packet},
    correlator::baseline_pairs,
    QualityCounters, VisibilityChunk,
};
use xengine_mpi::{MpiContext, ParallelWindowSpec, ParallelWindowWriter};
use xengine_protocol::{
    Stage1Header, BASE_PORT, CHANNELS_PER_BLOCK, INPUTS_PER_BOARD, PAYLOAD_BYTES,
};
use xengine_xdp::{
    loader::XdpProgram,
    packet::udp_payload,
    packet_mmap::{PacketMmapOptions, PacketMmapRx},
    socket::AfXdpSocket,
};

pub struct EngineHooks {
    node: NodeConfig,
    metrics: Metrics,
    mpi: Arc<MpiContext>,
    output_root: PathBuf,
    telemetry: TelemetryHub,
    rank: u32,
    hostname: String,
    running: Mutex<Option<Running>>,
}
struct Running {
    stop: Arc<AtomicBool>,
    threads: Vec<thread::JoinHandle<Result<()>>>,
    processor: thread::JoinHandle<Result<()>>,
    loader: Option<XdpProgram>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FrozenSpecContract {
    scale_id: u32,
    scale_mode: u16,
    fft_shift: u16,
    spec_sample_rate_hz: u32,
    pfb_taps: u16,
    spec_status_flags: u32,
}

#[derive(Default)]
struct ContinuityTracker {
    previous: HashMap<(u16, u16), (u32, u64, u64)>,
}

impl ContinuityTracker {
    fn observe(&mut self, header: Stage1Header, sample0_stride: u32, metrics: &Metrics) {
        let key = (header.board_id, header.block_index);
        if let Some(&(seq, frame, sample0)) = self.previous.get(&key) {
            let duplicate =
                header.seq_no == seq && header.frame_id == frame && header.sample0 == sample0;
            if !duplicate
                && (header.seq_no.wrapping_sub(seq) != u32::from(xengine_protocol::BLOCK_COUNT)
                    || header.frame_id.wrapping_sub(frame)
                        != u64::from(xengine_protocol::BLOCK_COUNT)
                    || header.sample0.wrapping_sub(sample0) != u64::from(sample0_stride))
            {
                metrics.sequence_gaps.inc();
            }
        }
        self.previous
            .insert(key, (header.seq_no, header.frame_id, header.sample0));
    }
}

impl From<Stage1Header> for FrozenSpecContract {
    fn from(header: Stage1Header) -> Self {
        Self {
            scale_id: header.scale_id,
            scale_mode: header.scale_mode,
            fft_shift: header.fft_shift,
            spec_sample_rate_hz: header.spec_sample_rate_hz,
            pfb_taps: header.pfb_taps,
            spec_status_flags: header.spec_status_flags,
        }
    }
}

struct WorkerFailureGuard {
    name: String,
    stop: Arc<AtomicBool>,
    metrics: Metrics,
    mpi: Arc<MpiContext>,
}

impl WorkerFailureGuard {
    fn new(
        name: impl Into<String>,
        stop: Arc<AtomicBool>,
        metrics: Metrics,
        mpi: Arc<MpiContext>,
    ) -> Self {
        Self {
            name: name.into(),
            stop,
            metrics,
            mpi,
        }
    }
}

impl Drop for WorkerFailureGuard {
    fn drop(&mut self) {
        if !self.stop.swap(true, Ordering::SeqCst) {
            self.metrics.engine_state.set(5);
            eprintln!("fatal Stage3 worker exit: {}", self.name);
            self.mpi.abort(75);
        }
    }
}

impl EngineHooks {
    pub fn new(
        node: NodeConfig,
        metrics: Metrics,
        mpi: Arc<MpiContext>,
        output_root: PathBuf,
        telemetry: TelemetryHub,
        rank: u32,
        hostname: String,
    ) -> Self {
        Self {
            node,
            metrics,
            mpi,
            output_root,
            telemetry,
            rank,
            hostname,
            running: Mutex::new(None),
        }
    }
}

pub struct DistributedHooks {
    local: Arc<EngineHooks>,
    mpi: Arc<MpiContext>,
}
impl DistributedHooks {
    pub fn new(local: Arc<EngineHooks>, mpi: Arc<MpiContext>) -> Self {
        Self { local, mpi }
    }
}
#[async_trait]
impl LifecycleHooks for DistributedHooks {
    async fn start(&self, request: &StartObservationRequest) -> Result<()> {
        let mut bytes = vec![1];
        request.encode(&mut bytes)?;
        self.mpi.broadcast_bytes(0, Some(&bytes))?;
        let result = self.local.start(request).await;
        let all = self.mpi.all_ready(result.is_ok())?;
        if !all {
            let _ = self.local.stop(&request.observation_id, false).await;
            bail!("one or more MPI ranks rejected StartObservation")
        };
        result
    }
    async fn stop(&self, id: &str, drain: bool) -> Result<()> {
        let request = StopObservationRequest {
            observation_id: id.into(),
            drain,
        };
        let mut bytes = vec![2];
        request.encode(&mut bytes)?;
        self.mpi.broadcast_bytes(0, Some(&bytes))?;
        let result = self.local.stop(id, drain).await;
        let all = self.mpi.all_ready(result.is_ok())?;
        if !all {
            bail!("one or more MPI ranks failed StopObservation")
        };
        result
    }
}

pub fn remote_control_loop(
    local: Arc<EngineHooks>,
    mpi: Arc<MpiContext>,
    handle: tokio::runtime::Handle,
) -> Result<()> {
    loop {
        let bytes = mpi.broadcast_bytes(0, None)?;
        let Some((&op, payload)) = bytes.split_first() else {
            bail!("empty MPI control envelope")
        };
        match op {
            1 => {
                let request = StartObservationRequest::decode(payload)?;
                let result = handle.block_on(local.start(&request));
                let all = mpi.all_ready(result.is_ok())?;
                if !all {
                    return Err(result
                        .err()
                        .unwrap_or_else(|| anyhow::anyhow!("peer rejected start")));
                }
                result?;
            }
            2 => {
                let request = StopObservationRequest::decode(payload)?;
                let result = handle.block_on(local.stop(&request.observation_id, request.drain));
                let all = mpi.all_ready(result.is_ok())?;
                if !all {
                    return Err(result
                        .err()
                        .unwrap_or_else(|| anyhow::anyhow!("peer failed stop")));
                }
                result?;
            }
            3 => {
                handle.block_on(local.stop("", true))?;
                break;
            }
            _ => bail!("unknown MPI control opcode {op}"),
        }
    }
    Ok(())
}

#[async_trait]
impl LifecycleHooks for EngineHooks {
    async fn start(&self, request: &StartObservationRequest) -> Result<()> {
        self.metrics.engine_state.set(2);
        if request.integration_frames == 0
            || !1_800_000u32.is_multiple_of(request.integration_frames)
        {
            bail!("integration_frames must divide the 1,800,000-spectrum file window")
        }
        if request
            .active_board_ids
            .iter()
            .map(|&x| x as u16)
            .collect::<Vec<_>>()
            != self.node.active_boards
        {
            bail!("observation board set differs from frozen node configuration")
        }
        let mut guard = self.running.lock();
        if guard.is_some() {
            bail!("data plane already running")
        }
        let mut loader = None;
        let mut af_xdp_sockets = Vec::new();
        let mut packet_mmap_sockets = Vec::new();
        match self.node.transport.backend {
            TransportBackend::AfXdp => {
                let object = std::env::var("XENGINE_BPF_OBJECT")
                    .unwrap_or_else(|_| "build/bpf/xengine_redirect.bpf.o".into());
                if !Path::new(&object).exists() {
                    bail!("eBPF object {object} is missing; run scripts/build_and_test_stage1.sh")
                }
                let mut program =
                    XdpProgram::load(&object, &self.node.interface, &self.node.owned_blocks)?;
                for &queue in &self.node.rx_queues {
                    let socket = AfXdpSocket::bind(
                        &self.node.interface,
                        queue,
                        &self.node.xdp,
                        true,
                        false,
                    )?;
                    program.register_socket(queue, socket.fd())?;
                    af_xdp_sockets.push(socket);
                }
                loader = Some(program);
            }
            TransportBackend::PacketMmap => {
                let workers = self.node.transport.worker_count;
                let block_bytes = self.node.transport.block_mb * 1024 * 1024;
                let total_ring = self.node.transport.ring_mb * 1024 * 1024;
                let per_worker = (total_ring / workers).max(block_bytes);
                let ring_bytes = per_worker - per_worker % block_bytes;
                let first_block = *self
                    .node
                    .owned_blocks
                    .first()
                    .ok_or_else(|| anyhow::anyhow!("owned block set is empty"))?;
                for _ in 0..workers {
                    packet_mmap_sockets.push(PacketMmapRx::open(
                        &self.node.interface,
                        PacketMmapOptions {
                            ring_bytes,
                            block_bytes,
                            frame_bytes: self.node.transport.frame_kb * 1024,
                            batch_size: self.node.transport.batch_size,
                            poll_timeout_ms: self.node.assembly.timeout_ms.max(1) as i32,
                        },
                        BASE_PORT + first_block,
                        self.node.owned_blocks.len(),
                        self.node.transport.fanout_group,
                        workers,
                    )?);
                }
            }
        }
        let stop = Arc::new(AtomicBool::new(false));
        let assembler = Arc::new(Mutex::new(Assembler::new(
            self.node.owned_blocks.clone(),
            self.node.active_boards.clone(),
            self.node.assembly.reorder_depth_frames,
            Duration::from_millis(self.node.assembly.timeout_ms),
        )));
        let quality = Arc::new(Mutex::new(QualityCounters::default()));
        let frozen_contract = Arc::new(Mutex::new(None::<FrozenSpecContract>));
        let payload_pool_capacity = self
            .node
            .assembly
            .queue_capacity
            .checked_mul(self.node.active_boards.len())
            .ok_or_else(|| anyhow::anyhow!("payload pool capacity overflow"))?;
        let (payload_return, payload_pool) = bounded(payload_pool_capacity);
        for _ in 0..payload_pool_capacity {
            payload_return
                .try_send(Box::new([0u8; PAYLOAD_BYTES]))
                .expect("new payload pool has capacity");
        }
        let (sender, receiver) = bounded(self.node.assembly.queue_capacity);
        let processor_stop = stop.clone();
        let node = self.node.clone();
        let observation = request.clone();
        let processor_metrics = self.metrics.clone();
        let processor_guard_metrics = self.metrics.clone();
        let processor_quality = quality.clone();
        let processor_mpi = self.mpi.clone();
        let processor_guard_mpi = self.mpi.clone();
        let output_root = self.output_root.clone();
        let telemetry = self.telemetry.clone();
        let rank = self.rank;
        let hostname = self.hostname.clone();
        let processor = thread::Builder::new()
            .name("xengine-gpu-writer".into())
            .spawn(move || {
                let _failure_guard = WorkerFailureGuard::new(
                    "gpu-writer",
                    processor_stop.clone(),
                    processor_guard_metrics,
                    processor_guard_mpi,
                );
                process_loop(ProcessContext {
                    node,
                    observation,
                    receiver,
                    stop: processor_stop,
                    metrics: processor_metrics,
                    quality: processor_quality,
                    mpi: processor_mpi,
                    output_root,
                    telemetry,
                    rank,
                    hostname,
                    payload_return,
                })
            })?;
        let mut threads = Vec::new();
        for (index, mut socket) in af_xdp_sockets.into_iter().enumerate() {
            let stop = stop.clone();
            let assembler = assembler.clone();
            let sender = sender.clone();
            let cpu = self.node.cpu_affinity.get(index).copied();
            let flush_after = Duration::from_millis(self.node.assembly.timeout_ms + 1);
            let metrics = self.metrics.clone();
            let quality = quality.clone();
            let worker_mpi = self.mpi.clone();
            let frozen_contract = frozen_contract.clone();
            let epoch_sample0 = request.epoch_sample0;
            let sample0_stride = request.sample0_stride_raw;
            let payload_pool = payload_pool.clone();
            threads.push(
                thread::Builder::new()
                    .name(format!("xengine-rx-{}", socket.queue_id))
                    .spawn(move || {
                        let failure_guard = WorkerFailureGuard::new(
                            format!("af-xdp-rx-{}", socket.queue_id),
                            stop.clone(),
                            metrics.clone(),
                            worker_mpi,
                        );
                        let result = (|| -> Result<()> {
                            if let Some(cpu) = cpu {
                                pin_current_thread(cpu)?;
                            }
                            let mut continuity = ContinuityTracker::default();
                            while !stop.load(Ordering::Relaxed) {
                                match socket.receive()? {
                                    Some(wire) => {
                                        let ready = {
                                            let mut assembler = assembler.lock();
                                            let ready = ingest_wire(
                                                &wire,
                                                &mut assembler,
                                                &metrics,
                                                &frozen_contract,
                                                epoch_sample0,
                                                sample0_stride,
                                                &mut continuity,
                                                &payload_pool,
                                            )?;
                                            *quality.lock() = assembler.counters.clone();
                                            ready
                                        };
                                        if let Some(spectrum) = ready {
                                            send_spectrum(&sender, &metrics, spectrum)?;
                                        }
                                    }
                                    None => {
                                        let expired = {
                                            let mut assembler = assembler.lock();
                                            let expired = assembler.flush_expired(Instant::now());
                                            *quality.lock() = assembler.counters.clone();
                                            expired
                                        };
                                        for spectrum in expired {
                                            send_spectrum(&sender, &metrics, spectrum)?;
                                        }
                                        thread::yield_now();
                                    }
                                }
                            }
                            let expired = {
                                let mut assembler = assembler.lock();
                                let expired = assembler.flush_expired(Instant::now() + flush_after);
                                *quality.lock() = assembler.counters.clone();
                                expired
                            };
                            for spectrum in expired {
                                send_spectrum(&sender, &metrics, spectrum)?;
                            }
                            Ok(())
                        })();
                        if let Err(error) = &result {
                            eprintln!("Stage3 AF_XDP worker failed: {error:#}");
                        }
                        drop(failure_guard);
                        result
                    })?,
            );
        }
        for (index, mut socket) in packet_mmap_sockets.into_iter().enumerate() {
            let stop = stop.clone();
            let sender = sender.clone();
            let cpu = self.node.cpu_affinity.get(index).copied();
            let metrics = self.metrics.clone();
            let quality = quality.clone();
            let worker_mpi = self.mpi.clone();
            let frozen_contract = frozen_contract.clone();
            let block = self.node.owned_blocks[index];
            let active_boards = self.node.active_boards.clone();
            let depth = self.node.assembly.reorder_depth_frames;
            let timeout = Duration::from_millis(self.node.assembly.timeout_ms);
            let flush_after = timeout + Duration::from_millis(1);
            let epoch_sample0 = request.epoch_sample0;
            let sample0_stride = request.sample0_stride_raw;
            let payload_pool = payload_pool.clone();
            threads.push(
                thread::Builder::new()
                    .name(format!("xengine-packet-mmap-{block}"))
                    .spawn(move || {
                        let failure_guard = WorkerFailureGuard::new(
                            format!("packet-mmap-{block}"),
                            stop.clone(),
                            metrics.clone(),
                            worker_mpi,
                        );
                        let result = (|| -> Result<()> {
                            if let Some(cpu) = cpu {
                                pin_current_thread(cpu)?;
                            }
                            let mut assembler =
                                Assembler::new(vec![block], active_boards, depth, timeout);
                            let mut previous_quality = QualityCounters::default();
                            let mut continuity = ContinuityTracker::default();
                            while !stop.load(Ordering::Relaxed) {
                                socket.receive_batch(|wire| {
                                    if let Some(spectrum) = ingest_wire(
                                        wire,
                                        &mut assembler,
                                        &metrics,
                                        &frozen_contract,
                                        epoch_sample0,
                                        sample0_stride,
                                        &mut continuity,
                                        &payload_pool,
                                    )? {
                                        send_spectrum(&sender, &metrics, spectrum)?;
                                    }
                                    Ok(())
                                })?;
                                for spectrum in assembler.flush_expired(Instant::now()) {
                                    send_spectrum(&sender, &metrics, spectrum)?;
                                }
                                merge_quality_delta(
                                    &quality,
                                    &assembler.counters,
                                    &mut previous_quality,
                                );
                                let stats = socket.statistics()?;
                                metrics.packet_mmap_drops.set(stats.drops as i64);
                                metrics
                                    .packet_mmap_freeze_queue
                                    .set(stats.freeze_queue as i64);
                                if stats.drops != 0 || stats.freeze_queue != 0 {
                                    bail!(
                                        "PACKET_MMAP block {block} dropped {} packets, freeze_q={}",
                                        stats.drops,
                                        stats.freeze_queue
                                    );
                                }
                            }
                            for spectrum in assembler.flush_expired(Instant::now() + flush_after) {
                                send_spectrum(&sender, &metrics, spectrum)?;
                            }
                            merge_quality_delta(
                                &quality,
                                &assembler.counters,
                                &mut previous_quality,
                            );
                            Ok(())
                        })();
                        if let Err(error) = &result {
                            eprintln!("Stage3 packet-mmap-{block} failed: {error:#}");
                        }
                        drop(failure_guard);
                        result
                    })?,
            );
        }
        drop(sender);
        *guard = Some(Running {
            stop,
            threads,
            processor,
            loader,
        });
        self.metrics.engine_state.set(3);
        Ok(())
    }
    async fn stop(&self, _: &str, _: bool) -> Result<()> {
        self.metrics.engine_state.set(4);
        let Some(running) = self.running.lock().take() else {
            return Ok(());
        };
        running.stop.store(true, Ordering::Relaxed);
        for thread in running.threads {
            thread
                .join()
                .map_err(|_| anyhow::anyhow!("RX thread panicked"))??;
        }
        drop(running.loader);
        running
            .processor
            .join()
            .map_err(|_| anyhow::anyhow!("processor thread panicked"))??;
        self.metrics.engine_state.set(1);
        Ok(())
    }
}

fn send_spectrum(
    sender: &crossbeam_channel::Sender<AssembledSpectrum>,
    metrics: &Metrics,
    spectrum: AssembledSpectrum,
) -> Result<()> {
    sender.try_send(spectrum).map_err(|error| match error {
        crossbeam_channel::TrySendError::Full(_) => {
            anyhow::anyhow!("bounded assembler-to-GPU queue full")
        }
        crossbeam_channel::TrySendError::Disconnected(_) => {
            anyhow::anyhow!("assembler-to-GPU queue disconnected")
        }
    })?;
    let depth = sender.len() as i64;
    metrics.assembly_queue_depth.set(depth);
    if depth > metrics.assembly_queue_high_water.get() {
        metrics.assembly_queue_high_water.set(depth);
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn ingest_wire(
    wire: &[u8],
    assembler: &mut Assembler,
    metrics: &Metrics,
    frozen_contract: &Mutex<Option<FrozenSpecContract>>,
    epoch_sample0: u64,
    sample0_stride: u32,
    continuity: &mut ContinuityTracker,
    payload_pool: &Receiver<Box<[u8; PAYLOAD_BYTES]>>,
) -> Result<Option<AssembledSpectrum>> {
    let parsed = (|| -> Result<_> {
        let (source, destination, datagram) = udp_payload(wire)?;
        Ok(Stage1Header::validate_datagram(
            datagram,
            source,
            destination,
        )?)
    })();
    let (header, payload) = match parsed {
        Ok(value) => value,
        Err(_) => {
            metrics.invalid_packets.inc();
            return Ok(None);
        }
    };
    if header.sample0 < epoch_sample0
        || !(header.sample0 - epoch_sample0).is_multiple_of(u64::from(sample0_stride))
        || header.spec_half_band != (header.block_index >= xengine_protocol::BLOCK_COUNT / 2)
    {
        metrics.invalid_packets.inc();
        return Ok(None);
    }
    let contract = FrozenSpecContract::from(header);
    let mut frozen = frozen_contract.lock();
    if let Some(expected) = *frozen {
        if contract != expected {
            bail!("T510 stream contract changed during observation: {expected:?} -> {contract:?}");
        }
    } else {
        *frozen = Some(contract);
    }
    drop(frozen);
    continuity.observe(header, sample0_stride, metrics);
    metrics.accepted_packets.inc();
    let mut owned = payload_pool
        .try_recv()
        .unwrap_or_else(|_| Box::new([0u8; PAYLOAD_BYTES]));
    owned.copy_from_slice(payload);
    Ok(assembler.push(Packet {
        header,
        payload: owned,
        arrival: Instant::now(),
    })?)
}

fn merge_quality_delta(
    total: &Mutex<QualityCounters>,
    current: &QualityCounters,
    previous: &mut QualityCounters,
) {
    let mut total = total.lock();
    macro_rules! merge {
        ($field:ident) => {{
            total.$field = total
                .$field
                .saturating_add(current.$field.saturating_sub(previous.$field));
            previous.$field = current.$field;
        }};
    }
    merge!(accepted_packets);
    merge!(invalid_packets);
    merge!(duplicate_packets);
    merge!(late_packets);
    merge!(timed_out_spectra);
    merge!(complete_spectra);
    merge!(ring_overruns);
}

struct ProcessContext {
    node: NodeConfig,
    observation: StartObservationRequest,
    receiver: Receiver<AssembledSpectrum>,
    stop: Arc<AtomicBool>,
    metrics: Metrics,
    quality: Arc<Mutex<QualityCounters>>,
    mpi: Arc<MpiContext>,
    output_root: PathBuf,
    telemetry: TelemetryHub,
    rank: u32,
    hostname: String,
    payload_return: crossbeam_channel::Sender<Box<[u8; PAYLOAD_BYTES]>>,
}
fn process_loop(context: ProcessContext) -> Result<()> {
    let ProcessContext {
        node,
        observation,
        receiver,
        stop,
        metrics,
        quality,
        mpi,
        output_root,
        telemetry,
        rank,
        hostname,
        payload_return,
    } = context;
    pin_current_thread(node.gpu.coordinator_cpu.unwrap_or(17))?;
    const TELEMETRY_FRAMES: u64 = 3_000;
    let input_count = observation.active_board_ids.len() * usize::from(INPUTS_PER_BOARD);
    let (completion_sender, completion_receiver) = bounded::<GpuCompletion>(32);
    let mut gpu_senders = Vec::new();
    let mut gpu_workers = Vec::new();
    for worker_index in 0..2usize {
        let (job_sender, job_receiver) = bounded::<GpuJob>(8);
        let result_sender = completion_sender.clone();
        let mut gpu = xengine_gpu::GpuCorrelator::new(
            node.assembly.gpu_batch_frames,
            usize::from(CHANNELS_PER_BLOCK),
            input_count,
        )?;
        let mut stager = BatchStager::new(node.assembly.gpu_batch_frames, input_count)?;
        let worker_metrics = metrics.clone();
        let worker_payload_return = payload_return.clone();
        let worker_cpu = node
            .gpu
            .worker_cpu_affinity
            .get(worker_index)
            .copied()
            .unwrap_or(18 + worker_index);
        gpu_workers.push(
            thread::Builder::new()
                .name(format!("xengine-gpu-{worker_index}"))
                .spawn(move || -> Result<()> {
                    pin_current_thread(worker_cpu)?;
                    while let Ok(mut job) = job_receiver.recv() {
                        let started = Instant::now();
                        let result = correlate_batch(
                            &job.pending.spectra,
                            input_count,
                            &mut gpu,
                            &mut stager,
                        );
                        recycle_payloads(&mut job.pending.spectra, &worker_payload_return);
                        let latency_us = started.elapsed().as_micros().min(i64::MAX as u128) as i64;
                        if result.is_err() {
                            worker_metrics.gpu_errors.inc();
                        } else {
                            worker_metrics.gpu_batches.inc();
                            worker_metrics.gpu_batch_latency_us.set(latency_us);
                        }
                        result_sender
                            .send(GpuCompletion {
                                block: job.block,
                                integration_id: job.integration_id,
                                telemetry_id: job.pending.telemetry_id,
                                result: result.map_err(|error| format!("{error:#}")),
                            })
                            .map_err(|_| anyhow::anyhow!("GPU completion queue disconnected"))?;
                    }
                    Ok(())
                })?,
        );
        gpu_senders.push(job_sender);
    }
    drop(completion_sender);
    let mut batches: HashMap<(u16, u64), PendingBatch> = HashMap::new();
    let mut integrations: HashMap<u64, Integration> = HashMap::new();
    let mut telemetry_windows: HashMap<u64, TelemetryAccum> = HashMap::new();
    let mut last_telemetry_publish = Instant::now() - Duration::from_secs(1);
    let slots_per_file = 1_800_000u64 / u64::from(observation.integration_frames);
    if !1_800_000u64.is_multiple_of(u64::from(observation.integration_frames)) {
        bail!("integration_frames must divide the 1,800,000-spectrum collective window")
    }
    let (writer_sender, writer_thread) = if node.output.enabled {
        let (sender, receiver) = bounded::<VisibilityChunk>(node.output.writer_queue_capacity);
        let writer_mpi = mpi.clone();
        let writer_root = output_root.clone();
        let writer_metrics = metrics.clone();
        let writer_guard_metrics = metrics.clone();
        let writer_stop = stop.clone();
        let writer_guard_mpi = mpi.clone();
        let thread = thread::Builder::new()
            .name("xengine-hdf5-writer".into())
            .spawn(move || -> Result<()> {
                let _guard = WorkerFailureGuard::new(
                    "hdf5-writer",
                    writer_stop,
                    writer_guard_metrics,
                    writer_guard_mpi,
                );
                let mut active: Option<(u64, ParallelWindowWriter)> = None;
                while let Ok(chunk) = receiver.recv() {
                    write_collective(
                        &mut active,
                        writer_mpi.clone(),
                        &writer_root,
                        slots_per_file,
                        &chunk,
                        &writer_metrics,
                    )?;
                }
                if let Some((_, writer)) = active.take() {
                    if let Some(manifest) = writer.close()? {
                        writer_metrics.writer_bytes.inc_by(manifest.hdf5_bytes);
                    }
                }
                Ok(())
            })?;
        (Some(sender), Some(thread))
    } else {
        (None, None)
    };
    let mut stream_seen = false;
    let mut coordination_epoch: Option<Instant> = None;
    let mut last_coordination = Instant::now() - Duration::from_secs(1);
    let mut next_integration_to_write = 0u64;
    let mut gpu_inflight = 0usize;
    let mut spectra_dequeued = 0u64;
    let mut completions_seen = 0u64;
    let mut last_pipeline_report = Instant::now();
    while !stop.load(Ordering::Relaxed) || !receiver.is_empty() {
        while let Ok(completion) = completion_receiver.try_recv() {
            gpu_inflight = gpu_inflight.saturating_sub(1);
            completions_seen += 1;
            apply_gpu_completion(
                completion,
                &node,
                &observation,
                input_count,
                &telemetry,
                &metrics,
                rank,
                &hostname,
                &mut telemetry_windows,
                &mut integrations,
                &mut last_telemetry_publish,
                node.output.enabled,
            )?;
        }
        let maybe_spectrum = match receiver.recv_timeout(Duration::from_millis(10)) {
            Ok(x) => Some(x),
            Err(crossbeam_channel::RecvTimeoutError::Timeout) => None,
            Err(crossbeam_channel::RecvTimeoutError::Disconnected) => break,
        };
        metrics.assembly_queue_depth.set(receiver.len() as i64);
        if let Some(spectrum) = maybe_spectrum {
            spectra_dequeued += 1;
            stream_seen = true;
            if spectrum.sample0 < observation.epoch_sample0 {
                continue;
            }
            let spectrum_index = (spectrum.sample0 - observation.epoch_sample0)
                / u64::from(observation.sample0_stride_raw);
            let integration_id = spectrum_index / u64::from(observation.integration_frames);
            let within = spectrum_index % u64::from(observation.integration_frames);
            let telemetry_id = spectrum_index / TELEMETRY_FRAMES;
            let telemetry_within = spectrum_index % TELEMETRY_FRAMES;
            let capacity = (u64::from(observation.integration_frames) - within)
                .min(TELEMETRY_FRAMES - telemetry_within)
                .min(node.assembly.gpu_batch_frames as u64) as usize;
            let block = spectrum.block_index;
            let group = batches
                .entry((block, integration_id))
                .or_insert_with(|| PendingBatch {
                    capacity,
                    telemetry_id,
                    spectra: Vec::with_capacity(capacity),
                });
            group.spectra.push(spectrum);
            if group.spectra.len() >= group.capacity {
                let pending = batches.remove(&(block, integration_id)).unwrap();
                let worker = usize::from(block - node.owned_blocks[0]) % gpu_senders.len();
                gpu_senders[worker]
                    .send(GpuJob {
                        block,
                        integration_id,
                        pending,
                    })
                    .map_err(|_| anyhow::anyhow!("GPU job worker exited"))?;
                gpu_inflight += 1;
            }
        }
        if last_pipeline_report.elapsed() >= Duration::from_secs(1) {
            eprintln!(
                "Stage3 rank={} pipeline queue={} dequeued={} gpu_inflight={} completions={} pending_batches={} integrations={} writer_queue={}",
                rank,
                receiver.len(),
                spectra_dequeued,
                gpu_inflight,
                completions_seen,
                batches.len(),
                integrations.len(),
                writer_sender.as_ref().map_or(0, |sender| sender.len()),
            );
            last_pipeline_report = Instant::now();
        }
        if node.output.enabled && last_coordination.elapsed() >= Duration::from_millis(10) {
            if coordination_epoch.is_none() {
                if stream_seen && mpi.all_ready(true)? {
                    coordination_epoch = Some(Instant::now());
                }
            } else {
                let complete =
                    integrations
                        .get(&next_integration_to_write)
                        .is_some_and(|integration| {
                            integration.complete(observation.integration_frames as usize)
                        });
                let deadline = Duration::from_secs_f64(
                    (next_integration_to_write + 1) as f64
                        * f64::from(observation.integration_frames)
                        / f64::from(xengine_protocol::SPECTRUM_RATE_HZ),
                ) + Duration::from_millis(node.transport.integration_deadline_ms);
                let local_ready =
                    complete || coordination_epoch.is_some_and(|epoch| epoch.elapsed() >= deadline);
                if local_ready && mpi.all_ready(true)? {
                    let integration = integrations
                        .remove(&next_integration_to_write)
                        .unwrap_or_else(|| {
                            Integration::new(
                                &node,
                                &observation,
                                input_count,
                                next_integration_to_write,
                            )
                        });
                    let mut chunk = integration.finish(&node, &observation);
                    chunk.quality = quality.lock().clone();
                    writer_sender
                        .as_ref()
                        .expect("writer exists when output is enabled")
                        .try_send(chunk)
                        .map_err(|_| anyhow::anyhow!("bounded HDF5 writer queue full"))?;
                    metrics.completed_integrations.inc();
                    next_integration_to_write += 1;
                }
            }
            last_coordination = Instant::now();
        }
    }
    for ((block, integration_id), pending) in batches {
        let worker = usize::from(block - node.owned_blocks[0]) % gpu_senders.len();
        gpu_senders[worker]
            .send(GpuJob {
                block,
                integration_id,
                pending,
            })
            .map_err(|_| anyhow::anyhow!("GPU job worker exited"))?;
        gpu_inflight += 1;
    }
    drop(gpu_senders);
    while gpu_inflight != 0 {
        let completion = completion_receiver
            .recv()
            .map_err(|_| anyhow::anyhow!("GPU completion workers exited early"))?;
        gpu_inflight -= 1;
        apply_gpu_completion(
            completion,
            &node,
            &observation,
            input_count,
            &telemetry,
            &metrics,
            rank,
            &hostname,
            &mut telemetry_windows,
            &mut integrations,
            &mut last_telemetry_publish,
            node.output.enabled,
        )?;
    }
    for worker in gpu_workers {
        worker
            .join()
            .map_err(|_| anyhow::anyhow!("GPU worker panicked"))??;
    }
    // Only coordinator-approved integration IDs enter collective I/O. Pending
    // partial integrations are deliberately discarded during shutdown so the
    // two ranks cannot call HDF5 collectives in different orders.
    drop(integrations);
    drop(writer_sender);
    if let Some(writer_thread) = writer_thread {
        writer_thread
            .join()
            .map_err(|_| anyhow::anyhow!("HDF5 writer thread panicked"))??;
    }
    Ok(())
}

struct PendingBatch {
    capacity: usize,
    telemetry_id: u64,
    spectra: Vec<AssembledSpectrum>,
}

struct GpuJob {
    block: u16,
    integration_id: u64,
    pending: PendingBatch,
}

struct GpuCompletion {
    block: u16,
    integration_id: u64,
    telemetry_id: u64,
    result: std::result::Result<BatchResult, String>,
}

#[allow(clippy::too_many_arguments)]
fn apply_gpu_completion(
    completion: GpuCompletion,
    node: &NodeConfig,
    observation: &StartObservationRequest,
    input_count: usize,
    telemetry: &TelemetryHub,
    metrics: &Metrics,
    rank: u32,
    hostname: &str,
    telemetry_windows: &mut HashMap<u64, TelemetryAccum>,
    integrations: &mut HashMap<u64, Integration>,
    last_telemetry_publish: &mut Instant,
    output_enabled: bool,
) -> Result<()> {
    const TELEMETRY_FRAMES: usize = 3_000;
    let result = completion
        .result
        .map_err(|error| anyhow::anyhow!("GPU block {}: {error}", completion.block))?;
    let partial = {
        let window = telemetry_windows
            .entry(completion.telemetry_id)
            .or_insert_with(|| TelemetryAccum::new(node, input_count, completion.telemetry_id));
        window.add(completion.block, &result);
        (!window.complete(TELEMETRY_FRAMES)
            && last_telemetry_publish.elapsed() >= Duration::from_millis(100))
        .then(|| window.clone())
    };
    if telemetry_windows
        .get(&completion.telemetry_id)
        .is_some_and(|window| window.complete(TELEMETRY_FRAMES))
    {
        let complete = telemetry_windows.remove(&completion.telemetry_id).unwrap();
        telemetry.publish(complete.finish(node, observation, telemetry, metrics, rank, hostname));
        *last_telemetry_publish = Instant::now();
    } else if let Some(partial) = partial {
        telemetry.publish(partial.finish(node, observation, telemetry, metrics, rank, hostname));
        *last_telemetry_publish = Instant::now();
    }
    if output_enabled {
        integrations
            .entry(completion.integration_id)
            .or_insert_with(|| {
                Integration::new(node, observation, input_count, completion.integration_id)
            })
            .add(completion.block, result);
    }
    Ok(())
}

fn recycle_payloads(
    spectra: &mut [AssembledSpectrum],
    pool: &crossbeam_channel::Sender<Box<[u8; PAYLOAD_BYTES]>>,
) {
    for spectrum in spectra {
        for payload in &mut spectrum.payloads {
            if let Some(buffer) = payload.take() {
                let _ = pool.try_send(buffer);
            }
        }
    }
}

#[derive(Clone)]
struct BatchResult {
    vis: Vec<f64>,
    count: Vec<u64>,
    frames: usize,
}

struct BatchStager {
    iq: xengine_gpu::PinnedHostBuffer<u8>,
    valid: xengine_gpu::PinnedHostBuffer<u8>,
    channels: usize,
    inputs: usize,
}

impl BatchStager {
    fn new(max_spectra: usize, inputs: usize) -> Result<Self> {
        let channels = usize::from(CHANNELS_PER_BLOCK);
        Ok(Self {
            iq: xengine_gpu::PinnedHostBuffer::zeroed(
                max_spectra * channels * inputs * 2 * std::mem::size_of::<i16>(),
            )?,
            valid: xengine_gpu::PinnedHostBuffer::zeroed(max_spectra * inputs)?,
            channels,
            inputs,
        })
    }
}

fn correlate_batch(
    spectra: &[AssembledSpectrum],
    inputs: usize,
    gpu: &mut xengine_gpu::GpuCorrelator,
    stager: &mut BatchStager,
) -> Result<BatchResult> {
    let t = spectra.len();
    let channels = stager.channels;
    debug_assert_eq!(inputs, stager.inputs);
    let iq_len = t * channels * inputs * 2 * std::mem::size_of::<i16>();
    let valid_len = t * inputs;
    let iq = &mut stager.iq.as_mut_slice()[..iq_len];
    let valid = &mut stager.valid.as_mut_slice()[..valid_len];
    iq.fill(0);
    valid.fill(0);
    for (time, spectrum) in spectra.iter().enumerate() {
        for (board_slot, payload) in spectrum.payloads.iter().enumerate() {
            let Some(payload) = payload else { continue };
            for input in 0..usize::from(INPUTS_PER_BOARD) {
                valid[time * inputs + board_slot * usize::from(INPUTS_PER_BOARD) + input] = 1;
            }
            let destination = (time * spectra[time].payloads.len() + board_slot) * PAYLOAD_BYTES;
            iq[destination..destination + PAYLOAD_BYTES].copy_from_slice(payload.as_slice());
        }
    }
    let (vis, count) = gpu.correlate_packed_board_major(iq, valid, t)?;
    Ok(BatchResult {
        vis,
        count,
        frames: t,
    })
}

fn write_collective(
    active: &mut Option<(u64, ParallelWindowWriter)>,
    mpi: Arc<MpiContext>,
    root: &Path,
    slots_per_file: u64,
    chunk: &VisibilityChunk,
    metrics: &Metrics,
) -> Result<()> {
    let window_id = chunk.integration_id / slots_per_file;
    if active.as_ref().is_some_and(|(id, _)| *id != window_id) {
        let (_, old) = active.take().unwrap();
        if let Some(manifest) = old.close()? {
            metrics.writer_bytes.inc_by(manifest.hdf5_bytes);
        }
    }
    if active.is_none() {
        let metadata = serde_json::json!({
            "schema_version": 3,
            "observation_id": chunk.observation_id,
            "config_version": chunk.config_version,
            "input_map": serde_json::from_str::<serde_json::Value>(&chunk.input_map_json)?,
            "rank_block_map": [[0,0,7],[1,8,15]],
            "protocol": "T510 Stage27j SPEC v2",
            "protocol_version": 2,
            "fengine_reference_commit": "3db07526e04b60dfee00a07421dea8942e7268b1",
            "xengine_git_commit": std::env::var("XENGINE_GIT_COMMIT").unwrap_or_else(|_| "unknown".into()),
            "pfb_coefficient_id": chunk.pfb_coefficient_id,
            "delay_model_version": chunk.delay_model_version,
            "phase_model_version": chunk.phase_model_version,
            "integration_frames": chunk.integration_frames,
            "frequency_average": chunk.frequency_average,
            "partial_slots_have_integration_present_zero": true
        });
        *active = Some((
            window_id,
            ParallelWindowWriter::create(
                mpi,
                ParallelWindowSpec {
                    root,
                    observation_id: &chunk.observation_id,
                    window_id,
                    ntime: slots_per_file,
                    nchan: chunk.channel_count_per_block,
                    baseline_pairs: &chunk.baseline_pairs,
                    metadata: &metadata,
                },
            )?,
        ));
    }
    let start = Instant::now();
    let writer = &mut active.as_mut().unwrap().1;
    writer.write(chunk.integration_id % slots_per_file, chunk)?;
    let elapsed_duration = start.elapsed();
    let elapsed = elapsed_duration.as_micros().min(i64::MAX as u128) as i64;
    let (mode, _) = writer.io_mode();
    metrics.mpi_collective_latency_us.set(elapsed);
    metrics.mpi_collective_mode.set(mode as i64);
    metrics
        .hdf5_window_slot
        .set((chunk.integration_id % slots_per_file) as i64);
    let payload_bytes = chunk.visibility_sum.len() * size_of::<f64>()
        + chunk.valid_count.len() * size_of::<u64>()
        + chunk.flags.len();
    let throughput = payload_bytes as f64
        / 1024.0
        / 1024.0
        / elapsed_duration.as_secs_f64().max(f64::MIN_POSITIVE);
    metrics
        .hdf5_throughput_mib_s_x1000
        .set((throughput * 1000.0) as i64);
    Ok(())
}

#[derive(Clone)]
struct TelemetryAccum {
    id: u64,
    blocks: HashMap<u16, BlockAccum>,
    inputs: usize,
    expected_blocks: usize,
}
impl TelemetryAccum {
    fn new(node: &NodeConfig, inputs: usize, id: u64) -> Self {
        Self {
            id,
            blocks: HashMap::new(),
            inputs,
            expected_blocks: node.owned_blocks.len(),
        }
    }
    fn add(&mut self, block: u16, batch: &BatchResult) {
        let entry = self.blocks.entry(block).or_insert_with(|| BlockAccum {
            vis: vec![0.; batch.vis.len()],
            count: vec![0; batch.count.len()],
            frames: 0,
        });
        for (a, b) in entry.vis.iter_mut().zip(&batch.vis) {
            *a += *b
        }
        for (a, b) in entry.count.iter_mut().zip(&batch.count) {
            *a += *b
        }
        entry.frames += batch.frames;
    }
    fn complete(&self, frames: usize) -> bool {
        self.blocks.len() == self.expected_blocks
            && self.blocks.values().all(|x| x.frames >= frames)
    }
    fn finish(
        self,
        node: &NodeConfig,
        observation: &StartObservationRequest,
        hub: &TelemetryHub,
        metrics: &Metrics,
        rank: u32,
        hostname: &str,
    ) -> TelemetryFrame {
        let channels = usize::from(CHANNELS_PER_BLOCK);
        let local_channels = node.owned_blocks.len() * channels;
        let pairs = baseline_pairs(self.inputs);
        let selected = hub.selected_baselines();
        let mut auto = vec![f32::NAN; self.inputs * local_channels];
        let mut auto_count = vec![0u32; self.inputs * local_channels];
        let mut re = vec![f32::NAN; selected.len() * local_channels];
        let mut im = re.clone();
        for (block_slot, block) in node.owned_blocks.iter().enumerate() {
            let Some(data) = self.blocks.get(block) else {
                continue;
            };
            for channel in 0..channels {
                let out_channel = block_slot * channels + channel;
                for input in 0..self.inputs {
                    let b = baseline_index(self.inputs, input, input);
                    let cell = channel * pairs.len() + b;
                    let count = data.count[cell];
                    if count > 0 {
                        auto[input * local_channels + out_channel] =
                            (data.vis[cell * 2] / count as f64) as f32;
                        auto_count[input * local_channels + out_channel] =
                            count.min(u32::MAX as u64) as u32;
                    }
                }
                for (k, &(i, j)) in selected.iter().enumerate() {
                    let b = baseline_index(self.inputs, i as usize, j as usize);
                    let cell = channel * pairs.len() + b;
                    let count = data.count[cell];
                    if count > 0 {
                        re[k * local_channels + out_channel] =
                            (data.vis[cell * 2] / count as f64) as f32;
                        im[k * local_channels + out_channel] =
                            (data.vis[cell * 2 + 1] / count as f64) as f32;
                    }
                }
            }
        }
        let start =
            observation.epoch_sample0 + self.id * 3000 * u64::from(observation.sample0_stride_raw);
        let flags = auto_count
            .iter()
            .map(|&count| u32::from(count == 0))
            .collect();
        TelemetryFrame {
            rank,
            hostname: hostname.into(),
            window_id: self.id,
            sample0_start: start,
            sample0_end: start + 3000 * u64::from(observation.sample0_stride_raw),
            block_start: node.owned_blocks[0] as u32,
            block_count: node.owned_blocks.len() as u32,
            channel_count: local_channels as u32,
            input_count: self.inputs as u32,
            auto_power: auto,
            baselines: selected
                .iter()
                .map(|&(i, j)| Baseline {
                    input_i: i as u32,
                    input_j: j as u32,
                })
                .collect(),
            baseline_real: re,
            baseline_imag: im,
            valid_count: auto_count,
            flags,
            metrics: Some(MetricSnapshot {
                state: "Running".into(),
                packet_rate: 0.,
                dropped_packets: 0,
                late_packets: metrics.late_packets.get(),
                duplicate_packets: metrics.duplicate_packets.get(),
                ring_depth: 0,
                queue_depth: metrics.assembly_queue_depth.get().max(0) as u64,
                gpu_batch_latency_ms: metrics.gpu_batch_latency_us.get() as f64 / 1000.,
                gpu_error: String::new(),
                mpi_collective_latency_ms: metrics.mpi_collective_latency_us.get() as f64 / 1000.,
                mpi_collective_mode: metrics.mpi_collective_mode.get() as i32,
                mpi_no_collective_cause: 0,
                hdf5_window_progress: 0.,
                hdf5_throughput_mib_s: metrics.hdf5_throughput_mib_s_x1000.get() as f64 / 1000.,
                hdf5_error: String::new(),
            }),
            overwritten_frames: hub.overwritten(),
        }
    }
}
fn baseline_index(inputs: usize, i: usize, j: usize) -> usize {
    let (a, b) = (i.min(j), i.max(j));
    a * inputs - a.saturating_mul(a.saturating_sub(1)) / 2 + (b - a)
}

#[derive(Clone)]
struct BlockAccum {
    vis: Vec<f64>,
    count: Vec<u64>,
    frames: usize,
}
struct Integration {
    id: u64,
    blocks: HashMap<u16, BlockAccum>,
    input_count: usize,
    expected_blocks: usize,
}
impl Integration {
    fn new(node: &NodeConfig, _: &StartObservationRequest, input_count: usize, id: u64) -> Self {
        Self {
            id,
            blocks: HashMap::new(),
            input_count,
            expected_blocks: node.owned_blocks.len(),
        }
    }
    fn add(&mut self, block: u16, batch: BatchResult) {
        let entry = self.blocks.entry(block).or_insert_with(|| BlockAccum {
            vis: vec![0.; batch.vis.len()],
            count: vec![0; batch.count.len()],
            frames: 0,
        });
        for (a, b) in entry.vis.iter_mut().zip(batch.vis) {
            *a += b
        }
        for (a, b) in entry.count.iter_mut().zip(batch.count) {
            *a += b
        }
        entry.frames += batch.frames;
    }
    fn complete(&self, frames: usize) -> bool {
        self.blocks.len() == self.expected_blocks
            && self.blocks.values().all(|x| x.frames >= frames)
    }
    fn finish(self, node: &NodeConfig, observation: &StartObservationRequest) -> VisibilityChunk {
        let pairs = baseline_pairs(self.input_count);
        let cells_per_block = usize::from(CHANNELS_PER_BLOCK) * pairs.len();
        let frequency_average = observation.frequency_average as usize;
        let output_channels = usize::from(CHANNELS_PER_BLOCK) / frequency_average;
        let mut vis = Vec::with_capacity(node.owned_blocks.len() * cells_per_block * 2);
        let mut count = Vec::with_capacity(node.owned_blocks.len() * cells_per_block);
        for block in &node.owned_blocks {
            let zero;
            let data = if let Some(data) = self.blocks.get(block) {
                data
            } else {
                zero = BlockAccum {
                    vis: vec![0.0; cells_per_block * 2],
                    count: vec![0; cells_per_block],
                    frames: 0,
                };
                &zero
            };
            if frequency_average == 1 {
                vis.extend_from_slice(&data.vis);
                count.extend_from_slice(&data.count);
            } else {
                for output_channel in 0..output_channels {
                    for baseline in 0..pairs.len() {
                        let mut real = 0.0;
                        let mut imag = 0.0;
                        let mut valid = 0u64;
                        for offset in 0..frequency_average {
                            let channel = output_channel * frequency_average + offset;
                            let cell = channel * pairs.len() + baseline;
                            real += data.vis[cell * 2];
                            imag += data.vis[cell * 2 + 1];
                            valid += data.count[cell];
                        }
                        vis.extend_from_slice(&[real, imag]);
                        count.push(valid);
                    }
                }
            }
        }
        let flags = count.iter().map(|&x| u8::from(x == 0)).collect();
        let start = observation.epoch_sample0
            + self.id
                * u64::from(observation.integration_frames)
                * u64::from(observation.sample0_stride_raw);
        VisibilityChunk {
            observation_id: observation.observation_id.clone(),
            config_version: observation.config_version.clone(),
            instance_id: node.instance_id.clone(),
            integration_id: self.id,
            blocks: node.owned_blocks.clone(),
            sample0_start: start,
            sample0_end: start
                + u64::from(observation.integration_frames)
                    * u64::from(observation.sample0_stride_raw),
            sample0_stride_raw: observation.sample0_stride_raw,
            integration_frames: observation.integration_frames,
            frequency_average: observation.frequency_average as u16,
            input_count: self.input_count,
            input_map_json: serde_json::to_string(
                &observation
                    .input_map
                    .iter()
                    .map(|item| {
                        serde_json::json!({
                            "global_input": item.global_input,
                            "board_id": item.board_id,
                            "board_input": item.board_input,
                            "antenna": item.antenna,
                            "polarization": item.polarization,
                        })
                    })
                    .collect::<Vec<_>>(),
            )
            .unwrap_or_else(|_| "[]".into()),
            channel_count_per_block: output_channels,
            baseline_pairs: pairs,
            visibility_sum: vis,
            valid_count: count,
            flags,
            quality: QualityCounters::default(),
            pfb_coefficient_id: observation.pfb_coefficient_id.clone(),
            delay_model_version: observation.delay_model_version.clone(),
            phase_model_version: observation.phase_model_version.clone(),
        }
    }
}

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
mod telemetry_tests {
    use super::baseline_index;
    #[test]
    fn baseline_index_matches_upper_triangle_order() {
        let got: Vec<_> = (0..4)
            .flat_map(|i| (i..4).map(move |j| baseline_index(4, i, j)))
            .collect();
        assert_eq!(got, (0..10).collect::<Vec<_>>());
        assert_eq!(baseline_index(4, 3, 1), baseline_index(4, 1, 3));
    }
}
