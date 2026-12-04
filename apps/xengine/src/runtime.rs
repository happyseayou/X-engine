use anyhow::{bail, Result};
use async_trait::async_trait;
use crossbeam_channel::{bounded, Receiver, Select};
use parking_lot::Mutex;
use prost::Message;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    ffi::CString,
    mem::size_of,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Barrier, OnceLock,
    },
    thread,
    time::{Duration, Instant},
};
use xengine_config::{
    NodeConfig, StreamConfig, TransportBackend, MAX_LOGICAL_INPUTS, MIN_LOGICAL_INPUTS,
};
use xengine_control::{
    proto::{StartObservationRequest, StopObservationRequest},
    telemetry::TelemetryHub,
    telemetry_proto::{Baseline, MetricSnapshot, TelemetryFrame},
    LifecycleHooks, Metrics, RuntimeStatus,
};
use xengine_core::{
    assembler::{AssembledSpectrum, Assembler, Packet, PayloadBuffer},
    correlator::{baseline_pairs, PhysicalInput},
    QualityCounters, VisibilityChunk,
};
use xengine_mpi::{MpiContext, ParallelWindowSpec, ParallelWindowWriter};
use xengine_protocol::{Stage1Header, StreamContract};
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
    stream: StreamConfig,
    window_spectra: u64,
    spectrum_rate_hz: f64,
    rank_block_map: Vec<(u32, Vec<u16>)>,
    running: Mutex<Option<Running>>,
}
struct Running {
    stop: Arc<AtomicBool>,
    threads: Vec<thread::JoinHandle<Result<()>>>,
    processor: thread::JoinHandle<Result<()>>,
    loader: Option<XdpProgram>,
    locked_stream: Arc<LockedStreamState>,
    logical_input_count: usize,
}

#[derive(Debug, Default)]
struct LockedStreamState {
    contract: OnceLock<StreamContract>,
    sample0_residue: OnceLock<u64>,
    epoch_sample0: OnceLock<u64>,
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
            eprintln!("fatal Stage4 worker exit: {}", self.name);
            self.mpi.abort(75);
        }
    }
}

impl EngineHooks {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        node: NodeConfig,
        metrics: Metrics,
        mpi: Arc<MpiContext>,
        output_root: PathBuf,
        telemetry: TelemetryHub,
        rank: u32,
        hostname: String,
        stream: StreamConfig,
        window_spectra: u64,
        spectrum_rate_hz: f64,
        rank_block_map: Vec<(u32, Vec<u16>)>,
    ) -> Self {
        metrics.engine_state.set(1);
        metrics.frequency_block_start.set(i64::from(
            node.owned_blocks.first().copied().unwrap_or_default(),
        ));
        metrics
            .frequency_block_count
            .set(node.owned_blocks.len() as i64);
        metrics
            .channels_per_block
            .set(i64::from(stream.channels_per_block));
        Self {
            node,
            metrics,
            mpi,
            output_root,
            telemetry,
            rank,
            hostname,
            stream,
            window_spectra,
            spectrum_rate_hz,
            rank_block_map,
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
    fn runtime_status(&self) -> RuntimeStatus {
        self.local.runtime_status()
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
            || !self
                .window_spectra
                .is_multiple_of(u64::from(request.integration_frames))
        {
            bail!(
                "integration_frames must divide the {}-spectrum file window",
                self.window_spectra
            )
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
        let input_map = validate_input_map(request, &self.node, &self.stream)?;
        let input_count = input_map.len();
        self.metrics.logical_input_count.set(input_count as i64);
        self.metrics.frequency_block_start.set(i64::from(
            *self
                .node
                .owned_blocks
                .first()
                .expect("validated owned blocks"),
        ));
        self.metrics
            .frequency_block_count
            .set(self.node.owned_blocks.len() as i64);
        self.metrics
            .channels_per_block
            .set(i64::from(self.stream.channels_per_block));
        if let Some(epoch) = request.epoch_sample0 {
            self.metrics
                .locked_epoch_sample0
                .set(epoch.min(i64::MAX as u64) as i64);
        }
        if !self.stream.channels_per_block.is_multiple_of(
            u16::try_from(request.frequency_average)
                .map_err(|_| anyhow::anyhow!("frequency_average is too large"))?,
        ) {
            bail!("frequency_average must divide channels_per_block")
        }
        preflight_capacity(
            &self.node,
            &self.stream,
            self.window_spectra,
            request,
            input_count,
            self.output_root.as_path(),
        )?;
        self.telemetry.configure(
            (self.node.owned_blocks.len() * usize::from(self.stream.channels_per_block)) as u32,
            input_count as u32,
        );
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
                let mut program = XdpProgram::load(
                    &object,
                    &self.node.interface,
                    &self.node.owned_blocks,
                    self.stream.destination_base_port,
                    self.stream.block_count,
                )?;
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
                        self.stream.destination_base_port + first_block,
                        self.node.owned_blocks.len(),
                        self.node.transport.fanout_group,
                        workers,
                    )?);
                }
            }
        }
        let stop = Arc::new(AtomicBool::new(false));
        let quality = Arc::new(Mutex::new(QualityCounters::default()));
        let locked_stream = Arc::new(LockedStreamState::default());
        if let Some(epoch) = request.epoch_sample0 {
            locked_stream
                .sample0_residue
                .set(epoch % u64::from(request.sample0_stride_raw))
                .expect("new sample0 residue lock is empty");
            locked_stream
                .epoch_sample0
                .set(epoch)
                .expect("new epoch lock is empty");
        }
        let spectrum_payload_bytes = usize::from(self.stream.channels_per_block)
            * usize::from(self.stream.inputs_per_board)
            * 4;
        let rx_worker_count = af_xdp_sockets.len() + packet_mmap_sockets.len();
        let payload_pool_capacity = self
            .node
            .assembly
            .queue_capacity
            .checked_mul(self.node.active_boards.len())
            .ok_or_else(|| anyhow::anyhow!("payload pool capacity overflow"))?;
        let per_worker_payload_pool = payload_pool_capacity.div_ceil(rx_worker_count.max(1));
        let mut payload_returns = Vec::with_capacity(rx_worker_count);
        let mut payload_pools = Vec::with_capacity(rx_worker_count);
        for _ in 0..rx_worker_count {
            let (payload_return, payload_pool) = bounded(per_worker_payload_pool);
            for _ in 0..per_worker_payload_pool {
                payload_return
                    .try_send(Vec::with_capacity(spectrum_payload_bytes + 512))
                    .expect("new sharded payload pool has capacity");
            }
            payload_returns.push(payload_return);
            payload_pools.push(payload_pool);
        }
        let per_worker_queue = self
            .node
            .assembly
            .queue_capacity
            .div_ceil(rx_worker_count.max(1));
        let (spectrum_senders, spectrum_receivers): (Vec<_>, Vec<_>) = (0..rx_worker_count)
            .map(|_| bounded(per_worker_queue))
            .unzip();
        let (processor_ready_sender, processor_ready_receiver) = bounded(1);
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
        let stream = self.stream.clone();
        let rank_block_map = self.rank_block_map.clone();
        let window_spectra = self.window_spectra;
        let spectrum_rate_hz = self.spectrum_rate_hz;
        let processor_locked_stream = locked_stream.clone();
        let rx_payload_returns = payload_returns.clone();
        let processor = thread::Builder::new()
            .name("xengine-gpu-writer".into())
            .spawn(move || {
                let _failure_guard = WorkerFailureGuard::new(
                    "gpu-writer",
                    processor_stop.clone(),
                    processor_guard_metrics,
                    processor_guard_mpi,
                );
                let result = process_loop(ProcessContext {
                    node,
                    observation,
                    receivers: spectrum_receivers,
                    stop: processor_stop,
                    metrics: processor_metrics,
                    quality: processor_quality,
                    mpi: processor_mpi,
                    output_root,
                    telemetry,
                    rank,
                    hostname,
                    payload_returns,
                    stream,
                    input_map,
                    locked_stream: processor_locked_stream,
                    rank_block_map,
                    window_spectra,
                    spectrum_rate_hz,
                    ready: processor_ready_sender,
                });
                if let Err(error) = &result {
                    eprintln!("Stage4 GPU/coordinator failed: {error:#}");
                }
                result
            })?;
        processor_ready_receiver
            .recv()
            .map_err(|_| anyhow::anyhow!("GPU processor exited during initialization"))?;
        for (index, socket) in packet_mmap_sockets.iter().enumerate() {
            let startup = socket.statistics()?;
            if startup.drops != 0 || startup.freeze_queue != 0 {
                eprintln!(
                    "Stage4 discarded pre-epoch PACKET_MMAP startup stats worker={index}: packets={} drops={} freeze_q={}",
                    startup.packets,
                    startup.drops,
                    startup.freeze_queue
                );
            }
        }
        let packet_mmap_start_barrier = Arc::new(Barrier::new(packet_mmap_sockets.len().max(1)));
        let af_xdp_worker_count = af_xdp_sockets.len();
        let af_xdp_start_barrier = Arc::new(Barrier::new(af_xdp_worker_count.max(1)));
        let mut threads = Vec::new();
        for (index, mut socket) in af_xdp_sockets.into_iter().enumerate() {
            let stop = stop.clone();
            let sender = spectrum_senders[index].clone();
            let cpu = self.node.cpu_affinity.get(index).copied();
            let timeout = Duration::from_millis(self.node.assembly.timeout_ms);
            let flush_after = timeout + Duration::from_millis(1);
            let metrics = self.metrics.clone();
            let quality = quality.clone();
            let worker_mpi = self.mpi.clone();
            let locked_stream = locked_stream.clone();
            let stream = self.stream.clone();
            let sample0_stride = request.sample0_stride_raw;
            let payload_pool = payload_pools[index].clone();
            let payload_return = rx_payload_returns[index].clone();
            let owned_blocks = self.node.owned_blocks.clone();
            let active_boards = self.node.active_boards.clone();
            let depth = self.node.assembly.reorder_depth_frames;
            let start_barrier = af_xdp_start_barrier.clone();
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
                            let first_block = owned_blocks[0];
                            let mut reorder_states: Vec<_> = (0..owned_blocks.len())
                                .map(|_| RxBlockReorderState::default())
                                .collect();
                            let mut assembler =
                                Assembler::new(owned_blocks, active_boards, depth, timeout);
                            let mut previous_quality = QualityCounters::default();
                            let mut wire = payload_pool.try_recv().unwrap_or_else(|_| {
                                Vec::with_capacity(xengine_xdp::packet::WIRE_PACKET_BYTES)
                            });
                            let mut accepted_in_batch = 0u64;
                            let mut ordered_ready = Vec::new();
                            let mut discarded = Vec::new();
                            // XDP is attached before every queue socket and the
                            // large payload pool are ready. Discard that startup
                            // burst, catch every XSK up to its live producer,
                            // then release all queues into epoch acquisition
                            // together.
                            let warmup_until = Instant::now() + Duration::from_secs(1);
                            while Instant::now() < warmup_until {
                                let _ = socket.receive_into(&mut wire)?;
                            }
                            start_barrier.wait();
                            while socket.receive_into(&mut wire)? {}
                            start_barrier.wait();
                            let startup_statistics = socket.statistics()?;
                            while !stop.load(Ordering::Relaxed) {
                                if socket.receive_into(&mut wire)? {
                                    let (ready, accepted) = ingest_owned_wire(
                                        wire,
                                        &mut assembler,
                                        &metrics,
                                        &locked_stream,
                                        &stream,
                                        sample0_stride,
                                        &payload_pool,
                                        &payload_return,
                                        index,
                                    )?;
                                    wire = payload_pool.try_recv().unwrap_or_else(|_| {
                                        Vec::with_capacity(
                                            xengine_xdp::packet::WIRE_PACKET_BYTES,
                                        )
                                    });
                                    accepted_in_batch += u64::from(accepted);
                                    if accepted_in_batch >= 1024 {
                                        metrics.accepted_packets.inc_by(accepted_in_batch);
                                        accepted_in_batch = 0;
                                        merge_quality_delta(
                                            &quality,
                                            &assembler.counters,
                                            &mut previous_quality,
                                            &metrics,
                                        );
                                        let xdp_errors = socket
                                            .statistics()?
                                            .saturating_sub(startup_statistics);
                                        if xdp_errors.has_rx_errors() {
                                            bail!(
                                                "AF_XDP queue {} reported RX errors after epoch startup: {xdp_errors:?}",
                                                socket.queue_id,
                                            )
                                        }
                                    }
                                    ordered_ready.clear();
                                    discarded.clear();
                                    for spectrum in ready {
                                        if let Some(&epoch) =
                                            locked_stream.epoch_sample0.get()
                                        {
                                            if spectrum.sample0 < epoch {
                                                discarded.push(spectrum);
                                            } else {
                                                reorder_rx_spectrum(
                                                    spectrum,
                                                    epoch,
                                                    sample0_stride,
                                                    stream.block_count,
                                                    first_block,
                                                    depth,
                                                    &mut reorder_states,
                                                    &metrics,
                                                    &mut ordered_ready,
                                                    &mut discarded,
                                                )?;
                                            }
                                        } else {
                                            ordered_ready.push(spectrum);
                                        }
                                    }
                                    recycle_payloads_to(&mut discarded, &payload_return);
                                    for spectrum in ordered_ready.drain(..) {
                                        send_spectrum(&sender, &metrics, spectrum)?;
                                    }
                                } else {
                                    if accepted_in_batch != 0 {
                                        metrics.accepted_packets.inc_by(accepted_in_batch);
                                        accepted_in_batch = 0;
                                    }
                                    for spectrum in assembler.flush_expired(Instant::now()) {
                                        send_spectrum(&sender, &metrics, spectrum)?;
                                    }
                                    merge_quality_delta(
                                        &quality,
                                        &assembler.counters,
                                        &mut previous_quality,
                                        &metrics,
                                    );
                                    thread::yield_now();
                                }
                            }
                            if accepted_in_batch != 0 {
                                metrics.accepted_packets.inc_by(accepted_in_batch);
                            }
                            for spectrum in assembler.flush_expired(Instant::now() + flush_after) {
                                send_spectrum(&sender, &metrics, spectrum)?;
                            }
                            merge_quality_delta(
                                &quality,
                                &assembler.counters,
                                &mut previous_quality,
                                &metrics,
                            );
                            Ok(())
                        })();
                        if let Err(error) = &result {
                            eprintln!("Stage4 AF_XDP worker failed: {error:#}");
                        }
                        drop(failure_guard);
                        result
                    })?,
            );
        }
        for (index, mut socket) in packet_mmap_sockets.into_iter().enumerate() {
            let stop = stop.clone();
            let sender = spectrum_senders[af_xdp_worker_count + index].clone();
            let cpu = self.node.cpu_affinity.get(index).copied();
            let realtime_priority = self.node.transport.realtime_priority;
            let metrics = self.metrics.clone();
            let quality = quality.clone();
            let worker_mpi = self.mpi.clone();
            let locked_stream = locked_stream.clone();
            let stream = self.stream.clone();
            // PACKET_FANOUT_CBPF assigns one stable socket to each destination
            // port, but Linux does not promise that sockets join a fanout group
            // in creation order. Each worker must therefore accept the complete
            // rank shard rather than assuming socket index == block index.
            let owned_blocks = self.node.owned_blocks.clone();
            let active_boards = self.node.active_boards.clone();
            let depth = self.node.assembly.reorder_depth_frames;
            let timeout = Duration::from_millis(self.node.assembly.timeout_ms);
            let flush_after = timeout + Duration::from_millis(1);
            let sample0_stride = request.sample0_stride_raw;
            let payload_pool_index = af_xdp_worker_count + index;
            let payload_pool = payload_pools[payload_pool_index].clone();
            let start_barrier = packet_mmap_start_barrier.clone();
            threads.push(
                thread::Builder::new()
                    .name(format!("xengine-packet-mmap-{index}"))
                    .spawn(move || {
                        let failure_guard = WorkerFailureGuard::new(
                            format!("packet-mmap-{index}"),
                            stop.clone(),
                            metrics.clone(),
                            worker_mpi,
                        );
                        let result = (|| -> Result<()> {
                            if let Some(cpu) = cpu {
                                pin_current_thread(cpu)?;
                            }
                            if let Some(priority) = realtime_priority {
                                set_current_thread_realtime(priority)?;
                            }
                            let mut assembler =
                                Assembler::new(owned_blocks, active_boards, depth, timeout);
                            let mut previous_quality = QualityCounters::default();
                            let mut raw_previous: HashMap<u16, (u64, u32, u64)> = HashMap::new();
                            // The rings are opened before the GPU/pinned pools are
                            // initialized and can be nearly full by the time RX
                            // starts. Drain well past one per-worker ring duration
                            // before resetting statistics and selecting the epoch.
                            let warmup_until = Instant::now() + Duration::from_secs(3);
                            while Instant::now() < warmup_until {
                                socket.receive_batch(|_| Ok(()))?;
                            }
                            let warmup = socket.statistics()?;
                            if warmup.drops != 0 || warmup.freeze_queue != 0 {
                                eprintln!(
                                    "Stage4 discarded RX warm-up stats worker={index}: packets={} drops={} freeze_q={}",
                                    warmup.packets, warmup.drops, warmup.freeze_queue
                                );
                            }
                            start_barrier.wait();
                            // Drain, rather than merely reset statistics for,
                            // packets accumulated while faster workers waited at
                            // the barrier. Otherwise every socket releases a full
                            // startup burst into the assembler queue at once.
                            let synchronized_drain_until =
                                Instant::now() + Duration::from_secs(1);
                            while Instant::now() < synchronized_drain_until {
                                socket.receive_batch(|_| Ok(()))?;
                            }
                            while socket.drain_available(|_| Ok(()))? != 0 {}
                            // All fanout members must reach their live ring tail
                            // before any of them starts contributing epoch
                            // candidates. The barrier is reusable and the 1 GiB
                            // per-worker rings absorb the few packets accumulated
                            // while an early worker waits here.
                            start_barrier.wait();
                            // The first parsed packet after this reset participates
                            // in automatic epoch locking.
                            let synchronized_start = socket.statistics()?;
                            if synchronized_start.drops != 0
                                || synchronized_start.freeze_queue != 0
                            {
                                eprintln!(
                                    "Stage4 discarded synchronized-start stats worker={index}: packets={} drops={} freeze_q={}",
                                    synchronized_start.packets,
                                    synchronized_start.drops,
                                    synchronized_start.freeze_queue
                                );
                            }
                            while !stop.load(Ordering::Relaxed) {
                                let mut accepted_in_batch = 0u64;
                                socket.receive_batch(|wire| {
                                    let (spectra, accepted) = ingest_wire(
                                        wire,
                                        &mut assembler,
                                        &metrics,
                                        &locked_stream,
                                        &stream,
                                        sample0_stride,
                                        &payload_pool,
                                        payload_pool_index,
                                    )?;
                                    accepted_in_batch += u64::from(accepted);
                                    for spectrum in spectra {
                                        let locked_epoch =
                                            locked_stream.epoch_sample0.get().copied();
                                        if let Some((
                                            epoch,
                                            &(previous_sample0, previous_seq, previous_frame),
                                        )) = locked_epoch.zip(
                                            raw_previous.get(&spectrum.block_index),
                                        ).filter(|(epoch, _)| spectrum.sample0 >= *epoch)
                                        {
                                            let observed = (
                                                spectrum.sample0.wrapping_sub(previous_sample0),
                                                spectrum.seq_no.wrapping_sub(previous_seq),
                                                spectrum.frame_id.wrapping_sub(previous_frame),
                                            );
                                            let expected = (
                                                u64::from(sample0_stride),
                                                u32::from(stream.block_count),
                                                u64::from(stream.block_count),
                                            );
                                            if previous_sample0 >= epoch && observed != expected {
                                                eprintln!(
                                                    "Stage4 raw RX discontinuity worker={index} block={} previous=({previous_sample0},{previous_seq},{previous_frame}) observed=({},{},{}) delta={observed:?} expected={expected:?}",
                                                    spectrum.block_index,
                                                    spectrum.sample0,
                                                    spectrum.seq_no,
                                                    spectrum.frame_id,
                                                );
                                            }
                                        }
                                        if locked_epoch
                                            .is_some_and(|epoch| spectrum.sample0 >= epoch)
                                        {
                                            raw_previous.insert(
                                                spectrum.block_index,
                                                (spectrum.sample0, spectrum.seq_no, spectrum.frame_id),
                                            );
                                        }
                                        send_spectrum(&sender, &metrics, spectrum)?;
                                    }
                                    Ok(())
                                })?;
                                metrics.accepted_packets.inc_by(accepted_in_batch);
                                for spectrum in assembler.flush_expired(Instant::now()) {
                                    send_spectrum(&sender, &metrics, spectrum)?;
                                }
                                merge_quality_delta(
                                    &quality,
                                    &assembler.counters,
                                    &mut previous_quality,
                                    &metrics,
                                );
                                let stats = socket.statistics()?;
                                metrics.packet_mmap_drops.set(stats.drops as i64);
                                metrics
                                    .packet_mmap_freeze_queue
                                    .set(stats.freeze_queue as i64);
                                if stats.drops != 0 || stats.freeze_queue != 0 {
                                    bail!(
                                        "PACKET_MMAP worker {index} dropped {} packets, freeze_q={}",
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
                                &metrics,
                            );
                            Ok(())
                        })();
                        if let Err(error) = &result {
                            eprintln!("Stage4 packet-mmap worker {index} failed: {error:#}");
                        }
                        drop(failure_guard);
                        result
                    })?,
            );
        }
        drop(spectrum_senders);
        *guard = Some(Running {
            stop,
            threads,
            processor,
            loader,
            locked_stream,
            logical_input_count: input_count,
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
    fn runtime_status(&self) -> RuntimeStatus {
        let guard = self.running.lock();
        let running = guard.as_ref();
        RuntimeStatus {
            engine_state: None,
            runtime_error: String::new(),
            accepted_packets: None,
            completed_integrations: None,
            logical_input_count: running.map_or(0, |state| state.logical_input_count as u32),
            owned_blocks: self
                .node
                .owned_blocks
                .iter()
                .map(|&block| u32::from(block))
                .collect(),
            channels_per_block: u32::from(self.stream.channels_per_block),
            stream_contract_json: running
                .and_then(|state| state.locked_stream.contract.get())
                .and_then(|contract| serde_json::to_string(contract).ok())
                .unwrap_or_default(),
            locked_epoch_sample0: running
                .and_then(|state| state.locked_stream.epoch_sample0.get().copied()),
            sync_generation: running
                .and_then(|state| state.locked_stream.contract.get())
                .map_or(0, |contract| contract.sync_generation),
        }
    }
}

fn validate_input_map(
    request: &StartObservationRequest,
    node: &NodeConfig,
    stream: &StreamConfig,
) -> Result<Vec<PhysicalInput>> {
    let count = request.input_map.len();
    if !(MIN_LOGICAL_INPUTS..=MAX_LOGICAL_INPUTS).contains(&count) {
        bail!("input_map must contain 2..=256 logical inputs")
    }
    let board_slots: HashMap<u16, usize> = node
        .active_boards
        .iter()
        .enumerate()
        .map(|(slot, &board)| (board, slot))
        .collect();
    let mut ordered: Vec<_> = request.input_map.iter().collect();
    ordered.sort_unstable_by_key(|item| item.global_input);
    let mut physical = BTreeSet::new();
    let mut used_boards = BTreeSet::new();
    let mut result = Vec::with_capacity(count);
    for (global, item) in ordered.into_iter().enumerate() {
        if item.global_input != global as u32 {
            bail!("global inputs must be unique and contiguous from zero")
        }
        let board = u16::try_from(item.board_id)
            .map_err(|_| anyhow::anyhow!("board ID exceeds T510 field width"))?;
        let lane = usize::try_from(item.board_input)
            .map_err(|_| anyhow::anyhow!("board lane exceeds host index width"))?;
        let board_slot = *board_slots
            .get(&board)
            .ok_or_else(|| anyhow::anyhow!("input_map references inactive board {board}"))?;
        if lane >= usize::from(stream.inputs_per_board) {
            bail!("board {board} lane {lane} exceeds wire ninput")
        }
        if !physical.insert((board, lane)) {
            bail!("physical board inputs must be unique")
        }
        used_boards.insert(board);
        result.push(PhysicalInput { board_slot, lane });
    }
    if used_boards != node.active_boards.iter().copied().collect() {
        bail!("every active board must contribute at least one logical input")
    }
    Ok(result)
}

fn checked_product(values: &[usize], label: &str) -> Result<usize> {
    values.iter().try_fold(1usize, |product, &value| {
        product
            .checked_mul(value)
            .ok_or_else(|| anyhow::anyhow!("{label} size overflow"))
    })
}

fn preflight_capacity(
    node: &NodeConfig,
    stream: &StreamConfig,
    window_spectra: u64,
    observation: &StartObservationRequest,
    inputs: usize,
    output_root: &Path,
) -> Result<()> {
    if !node.gpu.enabled {
        bail!("this runtime requires gpu.enabled=true")
    }
    let channels = usize::from(stream.channels_per_block);
    let baselines = inputs
        .checked_mul(inputs + 1)
        .and_then(|x| x.checked_div(2))
        .ok_or_else(|| anyhow::anyhow!("baseline count overflow"))?;
    let spectrum_payload = checked_product(
        &[channels, usize::from(stream.inputs_per_board), 4],
        "spectrum payload",
    )?;
    let payload_pool = checked_product(
        &[
            node.assembly.queue_capacity,
            node.active_boards.len(),
            spectrum_payload,
        ],
        "payload pool",
    )?;
    let staging_per_worker = checked_product(
        &[node.assembly.gpu_batch_frames, channels, inputs, 4],
        "GPU staging",
    )?
    .checked_add(
        node.assembly
            .gpu_batch_frames
            .checked_mul(inputs)
            .ok_or_else(|| anyhow::anyhow!("valid mask size overflow"))?,
    )
    .ok_or_else(|| anyhow::anyhow!("GPU staging size overflow"))?;
    let integration_bytes = checked_product(
        &[node.owned_blocks.len(), channels, baselines, 25],
        "integration cache",
    )?;
    let host_required = payload_pool
        .checked_add(node.transport.ring_mb.saturating_mul(1024 * 1024))
        .and_then(|x| x.checked_add(staging_per_worker * node.gpu.worker_count))
        .and_then(|x| x.checked_add(integration_bytes * (node.output.writer_queue_capacity + 2)))
        .ok_or_else(|| anyhow::anyhow!("host memory estimate overflow"))?;
    if let Some(available_kib) =
        std::fs::read_to_string("/proc/meminfo")?
            .lines()
            .find_map(|line| {
                line.strip_prefix("MemAvailable:")
                    .and_then(|rest| rest.split_whitespace().next())
                    .and_then(|value| value.parse::<usize>().ok())
            })
    {
        let available = available_kib.saturating_mul(1024);
        if host_required > available.saturating_mul(8) / 10 {
            bail!(
                "capacity preflight: host buffers require {:.2} GiB, only {:.2} GiB is available",
                host_required as f64 / 2f64.powi(30),
                available as f64 / 2f64.powi(30)
            )
        }
    }
    let device_per_context =
        xengine_gpu::estimated_device_bytes(node.assembly.gpu_batch_frames, channels, inputs)
            .ok_or_else(|| anyhow::anyhow!("CUDA allocation estimate overflow"))?;
    let device_required = device_per_context
        .checked_mul(node.gpu.context_count)
        .ok_or_else(|| anyhow::anyhow!("CUDA allocation estimate overflow"))?;
    let (device_free, _) = xengine_gpu::memory_info(node.gpu.device)?;
    if device_required > device_free.saturating_mul(9) / 10 {
        bail!(
            "capacity preflight: CUDA contexts require {:.2} GiB, only {:.2} GiB is free",
            device_required as f64 / 2f64.powi(30),
            device_free as f64 / 2f64.powi(30)
        )
    }
    let averaged_channels = channels / observation.frequency_average as usize;
    let slots = window_spectra / u64::from(observation.integration_frames);
    let output_bytes = u64::try_from(checked_product(
        &[
            usize::from(stream.block_count),
            averaged_channels,
            baselines,
            25,
        ],
        "HDF5 window",
    )?)?
    .checked_mul(slots)
    .ok_or_else(|| anyhow::anyhow!("HDF5 window size overflow"))?;
    if node.output.enabled {
        let path = CString::new(output_root.as_os_str().as_encoded_bytes())?;
        let mut stat = unsafe { std::mem::zeroed::<libc::statvfs>() };
        if unsafe { libc::statvfs(path.as_ptr(), &mut stat) } != 0 {
            bail!(
                "capacity preflight: statvfs {} failed",
                output_root.display()
            )
        }
        let disk_free = stat.f_bavail.saturating_mul(stat.f_frsize);
        if output_bytes > disk_free.saturating_mul(9) / 10 {
            bail!(
                "capacity preflight: one HDF5 window requires {:.2} GiB, only {:.2} GiB is free",
                output_bytes as f64 / 2f64.powi(30),
                disk_free as f64 / 2f64.powi(30)
            )
        }
    }
    eprintln!(
        "Stage4 capacity: inputs={inputs} baselines={baselines} channels/block={channels} host={:.2}GiB cuda={:.2}GiB output/window={:.2}GiB",
        host_required as f64 / 2f64.powi(30),
        device_required as f64 / 2f64.powi(30),
        output_bytes as f64 / 2f64.powi(30),
    );
    Ok(())
}

fn send_spectrum(
    sender: &crossbeam_channel::Sender<AssembledSpectrum>,
    _metrics: &Metrics,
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
    Ok(())
}

static INVALID_PACKET_LOGS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn parse_t510_wire<'a>(
    wire: &'a [u8],
    metrics: &Metrics,
    stream: &StreamConfig,
) -> Result<Option<(Stage1Header, &'a [u8])>> {
    let parsed = (|| -> Result<_> {
        let (source, destination, datagram) = udp_payload(wire)?;
        Ok(Stage1Header::validate_datagram_with_ports(
            datagram,
            source,
            destination,
            stream.source_base_port,
            stream.destination_base_port,
        )?)
    })();
    let (header, payload) = match parsed {
        Ok(value) => value,
        Err(error) => {
            metrics.invalid_packets.inc();
            let invalid_index = INVALID_PACKET_LOGS.fetch_add(1, Ordering::Relaxed);
            if invalid_index < 8 {
                eprintln!("Stage4 rejected UDP packet before contract lock: {error:#}");
            }
            return Ok(None);
        }
    };
    Ok(Some((header, payload)))
}

fn validate_and_lock_header(
    header: Stage1Header,
    metrics: &Metrics,
    locked_stream: &LockedStreamState,
    stream: &StreamConfig,
    sample0_stride: u32,
) -> Result<bool> {
    validate_header_shape(header, stream)?;
    if header.spec_half_band != (header.block_index >= header.block_count / 2) {
        bail!("T510 half-band identity changed or is inconsistent")
    }
    let contract = header.contract();
    let stride = u64::from(sample0_stride);
    let residue = header.sample0 % stride;
    if let Some(expected) = locked_stream.contract.get() {
        if contract != *expected {
            bail!("T510 stream contract changed during observation: {expected:?} -> {contract:?}");
        }
    } else if locked_stream.contract.set(contract).is_ok() {
        metrics
            .stream_protocol_version
            .set(i64::from(contract.version));
        metrics
            .sync_generation
            .set(contract.sync_generation.min(i64::MAX as u64) as i64);
    } else if locked_stream.contract.get() != Some(&contract) {
        bail!("T510 stream contract changed while locking observation")
    }
    if let Some(expected) = locked_stream.sample0_residue.get() {
        if residue != *expected {
            bail!("T510 sample0 residue changed during observation")
        }
    } else if locked_stream.sample0_residue.set(residue).is_err()
        && locked_stream.sample0_residue.get() != Some(&residue)
    {
        bail!("T510 sample0 residue changed while locking observation")
    }
    if let Some(&epoch) = locked_stream.epoch_sample0.get() {
        if header.sample0 < epoch {
            return Ok(false);
        }
        if !(header.sample0 - epoch).is_multiple_of(stride) {
            bail!("T510 sample0 is not aligned to the locked observation epoch")
        }
    }
    Ok(true)
}

#[allow(clippy::too_many_arguments)]
fn ingest_wire(
    wire: &[u8],
    assembler: &mut Assembler,
    metrics: &Metrics,
    locked_stream: &LockedStreamState,
    stream: &StreamConfig,
    sample0_stride: u32,
    payload_pool: &Receiver<Vec<u8>>,
    payload_pool_index: usize,
) -> Result<(Vec<AssembledSpectrum>, bool)> {
    let Some((header, payload)) = parse_t510_wire(wire, metrics, stream)? else {
        return Ok((Vec::new(), false));
    };
    if !validate_and_lock_header(header, metrics, locked_stream, stream, sample0_stride)? {
        return Ok((Vec::new(), true));
    }
    let stride = u64::from(sample0_stride);
    let spectrum_bytes = usize::from(header.chan_count) * usize::from(header.ninput) * 4;
    let mut ready = Vec::with_capacity(usize::from(header.time_count));
    let arrival = Instant::now();
    for (time, source) in payload.chunks_exact(spectrum_bytes).enumerate() {
        let mut owned = match payload_pool.try_recv() {
            Ok(buffer) => buffer,
            _ => Vec::with_capacity(spectrum_bytes + 512),
        };
        owned.resize(spectrum_bytes, 0);
        owned.copy_from_slice(source);
        let mut spectrum_header = header;
        spectrum_header.sample0 = header.sample0 + time as u64 * stride;
        if let Some(spectrum) = assembler.push(Packet {
            header: spectrum_header,
            payload: PayloadBuffer::new(owned, payload_pool_index),
            arrival,
        })? {
            ready.push(spectrum);
        }
    }
    Ok((ready, true))
}

#[allow(clippy::too_many_arguments)]
fn ingest_owned_wire(
    wire: Vec<u8>,
    assembler: &mut Assembler,
    metrics: &Metrics,
    locked_stream: &LockedStreamState,
    stream: &StreamConfig,
    sample0_stride: u32,
    payload_pool: &Receiver<Vec<u8>>,
    payload_return: &crossbeam_channel::Sender<Vec<u8>>,
    payload_pool_index: usize,
) -> Result<(Vec<AssembledSpectrum>, bool)> {
    let Some((header, payload)) = parse_t510_wire(&wire, metrics, stream)? else {
        let _ = payload_return.try_send(wire);
        return Ok((Vec::new(), false));
    };
    let payload_start = payload.as_ptr() as usize - wire.as_ptr() as usize;
    if !validate_and_lock_header(header, metrics, locked_stream, stream, sample0_stride)? {
        let _ = payload_return.try_send(wire);
        return Ok((Vec::new(), true));
    }
    let stride = u64::from(sample0_stride);
    let spectrum_bytes = usize::from(header.chan_count) * usize::from(header.ninput) * 4;
    let arrival = Instant::now();
    let mut ready = Vec::with_capacity(usize::from(header.time_count));
    if header.time_count == 1 {
        let range = payload_start..payload_start + spectrum_bytes;
        let payload = PayloadBuffer::from_range(wire, range, payload_pool_index)
            .map_err(|_| anyhow::anyhow!("validated UDP payload range exceeds RX buffer"))?;
        if let Some(spectrum) = assembler.push(Packet {
            header,
            payload,
            arrival,
        })? {
            ready.push(spectrum);
        }
        return Ok((ready, true));
    }

    for (time, source) in payload.chunks_exact(spectrum_bytes).enumerate() {
        let mut owned = payload_pool
            .try_recv()
            .unwrap_or_else(|_| Vec::with_capacity(spectrum_bytes + 512));
        owned.resize(spectrum_bytes, 0);
        owned.copy_from_slice(source);
        let mut spectrum_header = header;
        spectrum_header.sample0 = header.sample0 + time as u64 * stride;
        if let Some(spectrum) = assembler.push(Packet {
            header: spectrum_header,
            payload: PayloadBuffer::new(owned, payload_pool_index),
            arrival,
        })? {
            ready.push(spectrum);
        }
    }
    let _ = payload_return.try_send(wire);
    Ok((ready, true))
}

fn validate_header_shape(header: Stage1Header, stream: &StreamConfig) -> Result<()> {
    if header.version != stream.protocol_version
        || header.nchan != stream.nchan
        || header.block_count != stream.block_count
        || header.chan_count != stream.channels_per_block
        || header.time_count != stream.time_count
        || header.ninput != stream.inputs_per_board
        || header.payload_bytes != stream.payload_bytes
        || header.spec_sample_rate_hz != stream.spec_sample_rate_hz
    {
        bail!("T510 packet shape differs from configured StreamContract: {header:?}")
    }
    Ok(())
}

fn merge_quality_delta(
    total: &Mutex<QualityCounters>,
    current: &QualityCounters,
    previous: &mut QualityCounters,
    metrics: &Metrics,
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
    metrics
        .assembler_timeouts
        .set(total.timed_out_spectra.min(i64::MAX as u64) as i64);
}

struct ProcessContext {
    node: NodeConfig,
    observation: StartObservationRequest,
    receivers: Vec<Receiver<AssembledSpectrum>>,
    stop: Arc<AtomicBool>,
    metrics: Metrics,
    quality: Arc<Mutex<QualityCounters>>,
    mpi: Arc<MpiContext>,
    output_root: PathBuf,
    telemetry: TelemetryHub,
    rank: u32,
    hostname: String,
    payload_returns: Vec<crossbeam_channel::Sender<Vec<u8>>>,
    stream: StreamConfig,
    input_map: Vec<PhysicalInput>,
    locked_stream: Arc<LockedStreamState>,
    rank_block_map: Vec<(u32, Vec<u16>)>,
    window_spectra: u64,
    spectrum_rate_hz: f64,
    ready: crossbeam_channel::Sender<()>,
}

fn recv_spectrum(
    receivers: &[Receiver<AssembledSpectrum>],
    cursor: &mut usize,
) -> Result<Option<AssembledSpectrum>> {
    for offset in 0..receivers.len() {
        let index = (*cursor + offset) % receivers.len();
        match receivers[index].try_recv() {
            Ok(spectrum) => {
                *cursor = (index + 1) % receivers.len();
                return Ok(Some(spectrum));
            }
            Err(crossbeam_channel::TryRecvError::Empty) => {}
            Err(crossbeam_channel::TryRecvError::Disconnected) => {}
        }
    }
    let mut select = Select::new();
    for receiver in receivers {
        select.recv(receiver);
    }
    let operation = match select.select_timeout(Duration::from_millis(10)) {
        Ok(operation) => operation,
        Err(_) => return Ok(None),
    };
    let index = operation.index();
    match operation.recv(&receivers[index]) {
        Ok(spectrum) => {
            *cursor = (index + 1) % receivers.len();
            Ok(Some(spectrum))
        }
        Err(_) => Ok(None),
    }
}

fn process_loop(context: ProcessContext) -> Result<()> {
    let ProcessContext {
        node,
        observation,
        receivers,
        stop,
        metrics,
        quality,
        mpi,
        output_root,
        telemetry,
        rank,
        hostname,
        payload_returns,
        stream,
        input_map,
        locked_stream,
        rank_block_map,
        window_spectra,
        spectrum_rate_hz,
        ready,
    } = context;
    pin_current_thread(node.gpu.coordinator_cpu.unwrap_or(17))?;
    // cudaSetDevice is thread-local; memory_info selects the configured device
    // before persistent contexts and pinned staging buffers are created.
    xengine_gpu::memory_info(node.gpu.device)?;
    let input_count = input_map.len();
    let channels = usize::from(stream.channels_per_block);
    let (completion_sender, completion_receiver) = bounded::<GpuCompletion>(32);
    let verification_claimed = Arc::new(AtomicBool::new(false));
    let (job_sender, job_receiver) = bounded::<GpuJob>(32);
    let gpu_senders = (0..node.gpu.worker_count)
        .map(|_| job_sender.clone())
        .collect::<Vec<_>>();
    drop(job_sender);
    let (prepared_sender, prepared_receiver) = bounded::<PreparedGpuJob>(node.gpu.worker_count * 2);
    let mut gpu_workers = Vec::new();
    for worker_index in 0..node.gpu.worker_count {
        let job_receiver = job_receiver.clone();
        let prepared_sender = prepared_sender.clone();
        let result_sender = completion_sender.clone();
        let mut stager = BatchStager::new(node.assembly.gpu_batch_frames, channels, input_count)?;
        let worker_input_map = input_map.clone();
        let worker_verification_claimed = verification_claimed.clone();
        let verify_frames = node.gpu.verify_first_batch_frames;
        let worker_metrics = metrics.clone();
        let worker_payload_returns = payload_returns.clone();
        let worker_cpu = node
            .gpu
            .worker_cpu_affinity
            .get(worker_index)
            .copied()
            .unwrap_or(18 + worker_index);
        gpu_workers.push(
            thread::Builder::new()
                .name(format!("xengine-stage-{worker_index}"))
                .spawn(move || -> Result<()> {
                    pin_current_thread(worker_cpu)?;
                    while let Ok(mut job) = job_receiver.recv() {
                        let started = Instant::now();
                        let verification = (verify_frames > 0
                            && !worker_verification_claimed.swap(true, Ordering::SeqCst))
                        .then(|| {
                            cpu_reference(
                                &job.pending.spectra
                                    [..verify_frames.min(job.pending.spectra.len())],
                                &worker_input_map,
                            )
                        });
                        let staged =
                            stage_batch(&job.pending.spectra, &worker_input_map, &mut stager);
                        recycle_payloads(&mut job.pending.spectra, &worker_payload_returns);
                        let staged = match staged {
                            Ok(staged) => staged,
                            Err(error) => {
                                worker_metrics.gpu_errors.inc();
                                result_sender
                                    .send(GpuCompletion {
                                        block: job.block,
                                        integration_id: job.integration_id,
                                        telemetry_id: job.pending.telemetry_id,
                                        result: Err(format!("{error:#}")),
                                    })
                                    .map_err(|_| {
                                        anyhow::anyhow!("GPU completion queue disconnected")
                                    })?;
                                continue;
                            }
                        };
                        let (return_sender, return_receiver) = bounded(1);
                        prepared_sender
                            .send(PreparedGpuJob {
                                block: job.block,
                                integration_id: job.integration_id,
                                telemetry_id: job.pending.telemetry_id,
                                started,
                                staged,
                                stager,
                                verification,
                                return_sender,
                            })
                            .map_err(|_| anyhow::anyhow!("CUDA submit worker exited"))?;
                        stager = return_receiver
                            .recv()
                            .map_err(|_| anyhow::anyhow!("CUDA submit worker exited"))?;
                    }
                    Ok(())
                })?,
        );
    }
    drop(prepared_sender);
    for submit_index in 0..node.gpu.context_count {
        let prepared_receiver = prepared_receiver.clone();
        let completion_sender = completion_sender.clone();
        let submit_metrics = metrics.clone();
        let mut gpu =
            xengine_gpu::GpuCorrelator::new(node.assembly.gpu_batch_frames, channels, input_count)?;
        gpu_workers.push(
            thread::Builder::new()
                .name(format!("xengine-cuda-submit-{submit_index}"))
                .spawn(move || -> Result<()> {
                    while let Ok(mut prepared) = prepared_receiver.recv() {
                        let result = (|| {
                            if let Some(reference) = prepared.verification.as_ref() {
                                verify_staged_batch(
                                    reference,
                                    &mut gpu,
                                    &mut prepared.stager,
                                    prepared.staged.packed,
                                )?;
                            }
                            correlate_staged_batch(&mut gpu, &mut prepared.stager, prepared.staged)
                        })();
                        let latency_us =
                            prepared.started.elapsed().as_micros().min(i64::MAX as u128) as i64;
                        if result.is_err() {
                            submit_metrics.gpu_errors.inc();
                        } else {
                            submit_metrics.gpu_batches.inc();
                            submit_metrics.gpu_batch_latency_us.set(latency_us);
                        }
                        let _ = prepared.return_sender.send(prepared.stager);
                        completion_sender
                            .send(GpuCompletion {
                                block: prepared.block,
                                integration_id: prepared.integration_id,
                                telemetry_id: prepared.telemetry_id,
                                result: result.map_err(|error| format!("{error:#}")),
                            })
                            .map_err(|_| anyhow::anyhow!("GPU completion queue disconnected"))?;
                    }
                    Ok(())
                })?,
        );
    }
    drop(prepared_receiver);
    drop(completion_sender);
    // Adjacent telemetry windows may be interleaved at the RX fanout boundary.
    // Keep them as distinct batches even when they belong to the same output
    // integration.
    let mut batches: HashMap<(u16, u64, u64), PendingBatch> = HashMap::new();
    let mut integrations: HashMap<u64, Integration> = HashMap::new();
    let mut telemetry_windows: HashMap<u64, TelemetryAccum> = HashMap::new();
    let mut last_telemetry_publish = Instant::now() - Duration::from_secs(1);
    let slots_per_file = window_spectra / u64::from(observation.integration_frames);
    if !window_spectra.is_multiple_of(u64::from(observation.integration_frames)) {
        bail!("integration_frames must divide the configured collective window")
    }
    let (writer_sender, writer_thread) = if node.output.enabled {
        let (sender, receiver) = bounded::<VisibilityChunk>(node.output.writer_queue_capacity);
        let writer_mpi = mpi.clone();
        let writer_root = output_root.clone();
        let writer_metrics = metrics.clone();
        let writer_rank_block_map = rank_block_map.clone();
        let thread = thread::Builder::new()
            .name("xengine-hdf5-writer".into())
            .spawn(move || -> Result<()> {
                let result = (|| {
                    let mut active: Option<(u64, ParallelWindowWriter)> = None;
                    while let Ok(chunk) = receiver.recv() {
                        write_collective(
                            &mut active,
                            writer_mpi.clone(),
                            &writer_root,
                            slots_per_file,
                            &chunk,
                            &writer_metrics,
                            &writer_rank_block_map,
                        )?;
                    }
                    if let Some((_, writer)) = active.take() {
                        if let Some(manifest) = writer.close()? {
                            writer_metrics.writer_bytes.inc_by(manifest.hdf5_bytes);
                        }
                    }
                    Ok(())
                })();
                if let Err(error) = &result {
                    eprintln!("Stage4 HDF5 writer failed: {error:#}");
                }
                result
            })?;
        (Some(sender), Some(thread))
    } else {
        (None, None)
    };
    let mut stream_seen = false;
    let mut epoch_sample0 = observation.epoch_sample0;
    let mut epoch_candidates: HashMap<u64, Vec<AssembledSpectrum>> = HashMap::new();
    let mut epoch_qualifier = EpochQualifier::default();
    let mut epoch_high_water: Option<u64> = None;
    let mut coordination_epoch: Option<Instant> = None;
    let mut last_coordination = Instant::now() - Duration::from_secs(1);
    let mut next_integration_to_write = 0u64;
    let mut gpu_inflight = 0usize;
    let mut spectra_dequeued = 0u64;
    let mut completions_seen = 0u64;
    let mut last_pipeline_report = Instant::now();
    let mut receiver_cursor = 0usize;
    let mut reorder_states: Vec<_> = (0..node.owned_blocks.len())
        .map(|_| BlockReorderState::default())
        .collect();
    // PACKET_MMAP fanout converges here. AF_XDP performs the same bounded
    // per-block reorder in its sharded RX workers so one coordinator can keep
    // up with the Stage 32 real stream.
    let coordinator_reorders = matches!(node.transport.backend, TransportBackend::PacketMmap);
    let mut assembly_depth = 0usize;
    let mut last_queue_metrics = Instant::now() - Duration::from_secs(1);
    ready
        .send(())
        .map_err(|_| anyhow::anyhow!("startup coordinator disconnected"))?;
    while !stop.load(Ordering::Relaxed) || receivers.iter().any(|receiver| !receiver.is_empty()) {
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
                channels,
                epoch_sample0.expect("GPU completion requires locked epoch"),
            )?;
        }
        let maybe_spectrum = recv_spectrum(&receivers, &mut receiver_cursor)?;
        if last_queue_metrics.elapsed() >= Duration::from_millis(10) {
            assembly_depth = receivers.iter().map(Receiver::len).sum::<usize>();
            metrics.assembly_queue_depth.set(assembly_depth as i64);
            if assembly_depth as i64 > metrics.assembly_queue_high_water.get() {
                metrics.assembly_queue_high_water.set(assembly_depth as i64);
            }
            last_queue_metrics = Instant::now();
        }
        if let Some(spectrum) = maybe_spectrum {
            spectra_dequeued += 1;
            stream_seen = true;
            if epoch_sample0.is_none() {
                let sample0 = spectrum.sample0;
                epoch_high_water = Some(epoch_high_water.map_or(sample0, |seen| seen.max(sample0)));
                if epoch_qualifier.contains(sample0) {
                    let mut duplicate = [spectrum];
                    recycle_payloads(&mut duplicate, &payload_returns);
                    metrics.duplicate_packets.inc();
                    continue;
                }
                let group = epoch_candidates.entry(sample0).or_default();
                group.push(spectrum);
                let covered_blocks: BTreeSet<_> =
                    group.iter().map(|spectrum| spectrum.block_index).collect();
                let complete = covered_blocks.len() == node.owned_blocks.len()
                    && node
                        .owned_blocks
                        .iter()
                        .all(|block| covered_blocks.contains(block))
                    && group.iter().all(|spectrum| spectrum.complete)
                    && group.iter().all(|spectrum| {
                        spectrum.payloads.len() == observation.active_board_ids.len()
                    });
                if !complete {
                    let keep_after = sample0.saturating_sub(
                        (node.assembly.reorder_depth_frames as u64)
                            .saturating_mul(2)
                            .saturating_mul(u64::from(observation.sample0_stride_raw)),
                    );
                    let stale: Vec<_> = epoch_candidates
                        .keys()
                        .copied()
                        .filter(|candidate| *candidate < keep_after)
                        .collect();
                    for candidate in stale {
                        if let Some(mut spectra) = epoch_candidates.remove(&candidate) {
                            recycle_payloads(&mut spectra, &payload_returns);
                        }
                    }
                    epoch_qualifier.prune_before(keep_after);
                    continue;
                }
                let mut qualified_group = epoch_candidates
                    .remove(&sample0)
                    .expect("complete epoch group is present");
                let Some(_qualified_after) = epoch_qualifier.observe(
                    sample0,
                    u64::from(observation.sample0_stride_raw),
                    node.assembly.reorder_depth_frames,
                ) else {
                    recycle_payloads(&mut qualified_group, &payload_returns);
                    continue;
                };
                // Epoch acquisition is deliberately outside the observation:
                // qualify one complete reorder window first so stale fanout
                // ring boundaries cannot become an in-observation gap. Arm a
                // future epoch beyond every spectrum already observed by the
                // coordinator; this also clears partial groups at the live
                // fanout edge where one worker is normally ahead of another.
                recycle_payloads(&mut qualified_group, &payload_returns);
                let qualification_guard = (node.assembly.reorder_depth_frames as u64)
                    .checked_mul(u64::from(observation.sample0_stride_raw))
                    .ok_or_else(|| anyhow::anyhow!("automatic epoch guard overflow"))?;
                let observed_edge = epoch_high_water.expect("an epoch candidate was observed");
                let qualified_epoch = observed_edge
                    .checked_add(qualification_guard)
                    .ok_or_else(|| anyhow::anyhow!("automatic epoch overflow"))?;
                epoch_sample0 = Some(qualified_epoch);
                locked_stream
                    .epoch_sample0
                    .set(qualified_epoch)
                    .map_err(|_| anyhow::anyhow!("observation epoch was already locked"))?;
                metrics
                    .locked_epoch_sample0
                    .set(qualified_epoch.min(i64::MAX as u64) as i64);
                eprintln!(
                    "Stage4 automatic epoch qualified: observed_edge={} guard_frames={} epoch_sample0={}",
                    observed_edge, node.assembly.reorder_depth_frames, qualified_epoch
                );
                let mut candidates = Vec::new();
                for (candidate, mut spectra) in epoch_candidates.drain() {
                    if candidate >= qualified_epoch {
                        candidates.push((candidate, spectra));
                    } else {
                        recycle_payloads(&mut spectra, &payload_returns);
                    }
                }
                candidates.sort_unstable_by_key(|(candidate, _)| *candidate);
                for spectrum in candidates.into_iter().flat_map(|(_, spectra)| spectra) {
                    if coordinator_reorders {
                        enqueue_reordered_spectrum(
                            spectrum,
                            qualified_epoch,
                            &observation,
                            &node,
                            &stream,
                            &metrics,
                            &mut reorder_states,
                            &gpu_senders,
                            &mut batches,
                            &mut gpu_inflight,
                        )?;
                    } else {
                        enqueue_spectrum(
                            spectrum,
                            qualified_epoch,
                            &observation,
                            &node,
                            &gpu_senders,
                            &mut batches,
                            &mut gpu_inflight,
                        )?;
                    }
                }
                continue;
            }
            let epoch = epoch_sample0.expect("epoch was checked");
            if spectrum.sample0 < epoch {
                let mut discarded = [spectrum];
                recycle_payloads(&mut discarded, &payload_returns);
                continue;
            }
            if coordinator_reorders {
                enqueue_reordered_spectrum(
                    spectrum,
                    epoch,
                    &observation,
                    &node,
                    &stream,
                    &metrics,
                    &mut reorder_states,
                    &gpu_senders,
                    &mut batches,
                    &mut gpu_inflight,
                )?;
            } else {
                enqueue_spectrum(
                    spectrum,
                    epoch,
                    &observation,
                    &node,
                    &gpu_senders,
                    &mut batches,
                    &mut gpu_inflight,
                )?;
            }
        }
        if last_pipeline_report.elapsed() >= Duration::from_secs(1) {
            eprintln!(
                "Stage4 rank={} pipeline queue={} dequeued={} gpu_inflight={} completions={} pending_batches={} integrations={} writer_queue={}",
                rank,
                assembly_depth,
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
                if stream_seen && epoch_sample0.is_some() && mpi.all_ready(true)? {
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
                        / spectrum_rate_hz,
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
                                channels,
                                epoch_sample0.expect("stream coordination requires epoch"),
                            )
                        });
                    let mut chunk = integration.finish(&node, &observation);
                    chunk.total_blocks = usize::from(stream.block_count);
                    chunk.rank_block_map_json = serde_json::to_string(&rank_block_map)?;
                    chunk.stream_contract_json = serde_json::to_string(
                        locked_stream
                            .contract
                            .get()
                            .ok_or_else(|| anyhow::anyhow!("StreamContract is not locked"))?,
                    )?;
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
    for ((block, integration_id, _telemetry_id), pending) in batches {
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
            channels,
            epoch_sample0.expect("GPU completion requires locked epoch"),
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

#[derive(Default)]
struct BlockReorderState {
    next_sample0: Option<u64>,
    last_seq_no: Option<u32>,
    last_frame_id: Option<u64>,
    pending: BTreeMap<u64, AssembledSpectrum>,
}

#[derive(Default)]
struct RxBlockReorderState {
    next_sample0: Option<u64>,
    last_seq_no: Option<u32>,
    last_frame_id: Option<u64>,
    pending: BTreeMap<u64, AssembledSpectrum>,
}

#[allow(clippy::too_many_arguments)]
fn reorder_rx_spectrum(
    spectrum: AssembledSpectrum,
    epoch_sample0: u64,
    sample0_stride: u32,
    block_count: u16,
    first_block: u16,
    depth: usize,
    states: &mut [RxBlockReorderState],
    metrics: &Metrics,
    ready: &mut Vec<AssembledSpectrum>,
    discarded: &mut Vec<AssembledSpectrum>,
) -> Result<()> {
    let state_index = usize::from(
        spectrum
            .block_index
            .checked_sub(first_block)
            .ok_or_else(|| anyhow::anyhow!("spectrum block precedes rank shard"))?,
    );
    let state = states
        .get_mut(state_index)
        .ok_or_else(|| anyhow::anyhow!("spectrum block exceeds rank shard"))?;
    let expected = *state.next_sample0.get_or_insert(epoch_sample0);
    if spectrum.sample0 < expected {
        metrics.late_packets.inc();
        discarded.push(spectrum);
        return Ok(());
    }
    if spectrum.sample0 > expected {
        if let Some(duplicate) = state.pending.insert(spectrum.sample0, spectrum) {
            metrics.duplicate_packets.inc();
            discarded.push(duplicate);
        }
        if state.pending.len() > depth {
            metrics.sequence_gaps.inc();
            bail!(
                "AF_XDP block {} sequence gap: expected sample0 {}, first buffered {}, buffered {} frames exceeds reorder window {}",
                first_block + state_index as u16,
                expected,
                state.pending.first_key_value().map_or(0, |(&sample0, _)| sample0),
                state.pending.len(),
                depth,
            )
        }
        return Ok(());
    }

    let stride = u64::from(sample0_stride);
    let sequence_step = u32::from(block_count);
    let frame_step = u64::from(block_count);
    let mut current = Some(spectrum);
    while let Some(ordered) = current {
        let seq_ok = state.last_seq_no.is_none_or(|previous| {
            ordered.seq_no == previous || ordered.seq_no.wrapping_sub(previous) == sequence_step
        });
        let frame_ok = state.last_frame_id.is_none_or(|previous| {
            ordered.frame_id == previous || ordered.frame_id.wrapping_sub(previous) == frame_step
        });
        if !seq_ok || !frame_ok {
            metrics.sequence_gaps.inc();
            bail!(
                "AF_XDP block {} packet identity changed outside the reordered contract",
                ordered.block_index,
            )
        }
        state.last_seq_no = Some(ordered.seq_no);
        state.last_frame_id = Some(ordered.frame_id);
        let next = ordered
            .sample0
            .checked_add(stride)
            .ok_or_else(|| anyhow::anyhow!("sample0 overflow"))?;
        ready.push(ordered);
        state.next_sample0 = Some(next);
        current = if state.pending.is_empty() {
            None
        } else {
            state.pending.remove(&next)
        };
    }
    Ok(())
}

/// Tracks complete all-block timestamps before an automatic epoch is exposed.
/// Intervals make this insensitive to fanout-worker delivery order without
/// retaining the large UDP payloads used only for startup qualification.
#[derive(Default)]
struct EpochQualifier {
    intervals: BTreeMap<u64, u64>,
    highest_seen: Option<u64>,
}

impl EpochQualifier {
    fn contains(&self, sample0: u64) -> bool {
        self.intervals
            .range(..=sample0)
            .next_back()
            .is_some_and(|(_, end)| *end >= sample0)
    }

    /// Observe one timestamp that is complete across every owned block and
    /// active board. Once `required_frames` consecutive timestamps have been
    /// seen, return the first timestamp after that qualification interval.
    fn observe(&mut self, sample0: u64, stride: u64, required_frames: usize) -> Option<u64> {
        if self.contains(sample0) {
            return None;
        }
        self.highest_seen = Some(self.highest_seen.map_or(sample0, |seen| seen.max(sample0)));
        let previous = self
            .intervals
            .range(..sample0)
            .next_back()
            .map(|(&start, &end)| (start, end));
        let next = self
            .intervals
            .range(sample0.saturating_add(1)..)
            .next()
            .map(|(&start, &end)| (start, end));
        let mut start = sample0;
        let mut end = sample0;
        if let Some((previous_start, previous_end)) = previous {
            if previous_end.checked_add(stride) == Some(sample0) {
                self.intervals.remove(&previous_start);
                start = previous_start;
            }
        }
        if let Some((next_start, next_end)) = next {
            if sample0.checked_add(stride) == Some(next_start) {
                self.intervals.remove(&next_start);
                end = next_end;
            }
        }
        self.intervals.insert(start, end);
        let frames = end.saturating_sub(start) / stride + 1;
        // Never lock from an older qualified interval when later complete
        // timestamps have already passed it. In that case `end + stride` may
        // be the very startup hole that split the two intervals. Qualify only
        // at the current live edge; a later healthy interval will reach the
        // required length independently if the hole never arrives.
        (frames >= required_frames.max(1) as u64 && self.highest_seen == Some(end))
            .then(|| end.checked_add(stride))
            .flatten()
    }

    fn prune_before(&mut self, sample0: u64) {
        self.intervals.retain(|_, end| *end >= sample0);
    }
}

#[allow(clippy::too_many_arguments)]
fn enqueue_reordered_spectrum(
    spectrum: AssembledSpectrum,
    epoch_sample0: u64,
    observation: &StartObservationRequest,
    node: &NodeConfig,
    stream: &StreamConfig,
    metrics: &Metrics,
    states: &mut [BlockReorderState],
    gpu_senders: &[crossbeam_channel::Sender<GpuJob>],
    batches: &mut HashMap<(u16, u64, u64), PendingBatch>,
    gpu_inflight: &mut usize,
) -> Result<()> {
    let first_block = node.owned_blocks[0];
    let slot = usize::from(
        spectrum
            .block_index
            .checked_sub(first_block)
            .ok_or_else(|| anyhow::anyhow!("spectrum block precedes rank shard"))?,
    );
    let state = states
        .get_mut(slot)
        .ok_or_else(|| anyhow::anyhow!("spectrum block exceeds rank shard"))?;
    if state.next_sample0.is_none() {
        state.next_sample0 = Some(epoch_sample0);
    }
    let expected = state.next_sample0.expect("reorder state was initialized");
    if spectrum.sample0 < expected {
        metrics.late_packets.inc();
        return Ok(());
    }
    if spectrum.sample0 > expected {
        let block_index = spectrum.block_index;
        if state.pending.insert(spectrum.sample0, spectrum).is_some() {
            metrics.duplicate_packets.inc();
        }
        if state.pending.len() > node.assembly.reorder_depth_frames {
            metrics.sequence_gaps.inc();
            bail!(
                "SPEC block {} sequence gap: expected sample0 {}, first buffered {}, buffered {} frames exceeds reorder window {}",
                block_index,
                expected,
                state.pending.first_key_value().map_or(0, |(&sample0, _)| sample0),
                state.pending.len(),
                node.assembly.reorder_depth_frames,
            )
        }
        return Ok(());
    }

    let stride = u64::from(observation.sample0_stride_raw);
    let sequence_step = u32::from(stream.block_count);
    let frame_step = u64::from(stream.block_count);
    let mut current = Some(spectrum);
    while let Some(ordered) = current {
        if let Some(last_seq) = state.last_seq_no {
            if ordered.seq_no != last_seq && ordered.seq_no.wrapping_sub(last_seq) != sequence_step
            {
                metrics.sequence_gaps.inc();
                bail!(
                    "SPEC block {} seq_no changed outside the reordered stream contract: previous={}, observed={}, expected step={}",
                    ordered.block_index,
                    last_seq,
                    ordered.seq_no,
                    sequence_step,
                )
            }
        }
        if let Some(last_frame) = state.last_frame_id {
            if ordered.frame_id != last_frame
                && ordered.frame_id.wrapping_sub(last_frame) != frame_step
            {
                metrics.sequence_gaps.inc();
                bail!(
                    "SPEC block {} frame_id changed outside the reordered stream contract: previous={}, observed={}, expected step={}",
                    ordered.block_index,
                    last_frame,
                    ordered.frame_id,
                    frame_step,
                )
            }
        }
        state.last_seq_no = Some(ordered.seq_no);
        state.last_frame_id = Some(ordered.frame_id);
        let next = ordered
            .sample0
            .checked_add(stride)
            .ok_or_else(|| anyhow::anyhow!("sample0 overflow"))?;
        enqueue_spectrum(
            ordered,
            epoch_sample0,
            observation,
            node,
            gpu_senders,
            batches,
            gpu_inflight,
        )?;
        state.next_sample0 = Some(next);
        current = if state.pending.is_empty() {
            None
        } else {
            state.pending.remove(&next)
        };
    }
    Ok(())
}

fn enqueue_spectrum(
    spectrum: AssembledSpectrum,
    epoch_sample0: u64,
    observation: &StartObservationRequest,
    node: &NodeConfig,
    gpu_senders: &[crossbeam_channel::Sender<GpuJob>],
    batches: &mut HashMap<(u16, u64, u64), PendingBatch>,
    gpu_inflight: &mut usize,
) -> Result<()> {
    if spectrum.sample0 < epoch_sample0 {
        return Ok(());
    }
    let delta = spectrum.sample0 - epoch_sample0;
    let stride = u64::from(observation.sample0_stride_raw);
    if !delta.is_multiple_of(stride) {
        bail!("assembled spectrum is not aligned to locked epoch")
    }
    let spectrum_index = delta / stride;
    let integration_id = spectrum_index / u64::from(observation.integration_frames);
    let within = spectrum_index % u64::from(observation.integration_frames);
    let telemetry_frames = node.assembly.gpu_batch_frames as u64;
    let telemetry_id = spectrum_index / telemetry_frames;
    let telemetry_within = spectrum_index % telemetry_frames;
    let capacity = (u64::from(observation.integration_frames) - within)
        .min(telemetry_frames - telemetry_within) as usize;
    let block = spectrum.block_index;
    let batch_key = (block, integration_id, telemetry_id);
    let group = batches.entry(batch_key).or_insert_with(|| PendingBatch {
        capacity,
        telemetry_id,
        spectra: Vec::with_capacity(capacity),
    });
    group.spectra.push(spectrum);
    if group.spectra.len() >= group.capacity {
        let pending = batches.remove(&batch_key).unwrap();
        let first = *node.owned_blocks.first().expect("validated owned blocks");
        let worker = usize::from(block - first) % gpu_senders.len();
        gpu_senders[worker]
            .send(GpuJob {
                block,
                integration_id,
                pending,
            })
            .map_err(|_| anyhow::anyhow!("GPU job worker exited"))?;
        *gpu_inflight += 1;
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

#[derive(Clone, Copy)]
struct StagedBatch {
    frames: usize,
    packed: bool,
}

struct CpuReference {
    visibility_sum: Vec<f64>,
    valid_count: Vec<u64>,
    frames: usize,
}

struct PreparedGpuJob {
    block: u16,
    integration_id: u64,
    telemetry_id: u64,
    started: Instant,
    staged: StagedBatch,
    stager: BatchStager,
    verification: Option<CpuReference>,
    return_sender: crossbeam_channel::Sender<BatchStager>,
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
    channels: usize,
    epoch_sample0: u64,
) -> Result<()> {
    let telemetry_frames = node.assembly.gpu_batch_frames;
    let result = completion
        .result
        .map_err(|error| anyhow::anyhow!("GPU block {}: {error}", completion.block))?;
    let partial = {
        let window = telemetry_windows
            .entry(completion.telemetry_id)
            .or_insert_with(|| {
                TelemetryAccum::new(node, input_count, channels, completion.telemetry_id)
            });
        window.add(completion.block, &result);
        (!window.complete(telemetry_frames)
            && last_telemetry_publish.elapsed() >= Duration::from_millis(100))
        .then(|| window.clone())
    };
    if telemetry_windows
        .get(&completion.telemetry_id)
        .is_some_and(|window| window.complete(telemetry_frames))
    {
        let complete = telemetry_windows.remove(&completion.telemetry_id).unwrap();
        telemetry.publish(complete.finish(
            node,
            observation,
            telemetry,
            metrics,
            rank,
            hostname,
            epoch_sample0,
        ));
        *last_telemetry_publish = Instant::now();
    } else if let Some(partial) = partial {
        telemetry.publish(partial.finish(
            node,
            observation,
            telemetry,
            metrics,
            rank,
            hostname,
            epoch_sample0,
        ));
        *last_telemetry_publish = Instant::now();
    }
    if output_enabled {
        integrations
            .entry(completion.integration_id)
            .or_insert_with(|| {
                Integration::new(
                    node,
                    observation,
                    input_count,
                    completion.integration_id,
                    channels,
                    epoch_sample0,
                )
            })
            .add(completion.block, result);
    }
    Ok(())
}

fn recycle_payloads(
    spectra: &mut [AssembledSpectrum],
    pools: &[crossbeam_channel::Sender<Vec<u8>>],
) {
    for spectrum in spectra {
        for payload in &mut spectrum.payloads {
            if let Some(buffer) = payload.take() {
                let _ = pools[buffer.pool_index].try_send(buffer.data);
            }
        }
    }
}

fn recycle_payloads_to(
    spectra: &mut Vec<AssembledSpectrum>,
    pool: &crossbeam_channel::Sender<Vec<u8>>,
) {
    for spectrum in spectra.drain(..) {
        for buffer in spectrum.payloads.into_iter().flatten() {
            let _ = pool.try_send(buffer.data);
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
    iq: xengine_gpu::PinnedHostBuffer<i16>,
    valid: xengine_gpu::PinnedHostBuffer<u8>,
    channels: usize,
    inputs: usize,
}

impl BatchStager {
    fn new(max_spectra: usize, channels: usize, inputs: usize) -> Result<Self> {
        Ok(Self {
            iq: xengine_gpu::PinnedHostBuffer::zeroed(max_spectra * channels * inputs * 2)?,
            valid: xengine_gpu::PinnedHostBuffer::zeroed(max_spectra * inputs)?,
            channels,
            inputs,
        })
    }
}

#[cfg(test)]
fn correlate_batch(
    spectra: &[AssembledSpectrum],
    input_map: &[PhysicalInput],
    gpu: &mut xengine_gpu::GpuCorrelator,
    stager: &mut BatchStager,
) -> Result<BatchResult> {
    let staged = stage_batch(spectra, input_map, stager)?;
    correlate_staged_batch(gpu, stager, staged)
}

fn stage_batch(
    spectra: &[AssembledSpectrum],
    input_map: &[PhysicalInput],
    stager: &mut BatchStager,
) -> Result<StagedBatch> {
    let t = spectra.len();
    let channels = stager.channels;
    let inputs = input_map.len();
    debug_assert_eq!(inputs, stager.inputs);
    let iq_len = t * channels * inputs * 2;
    let valid_len = t * inputs;
    let iq = &mut stager.iq.as_mut_slice()[..iq_len];
    let valid = &mut stager.valid.as_mut_slice()[..valid_len];
    let packed = spectra.first().is_some_and(|spectrum| {
        spectrum.wire_inputs_per_board == 8
            && input_map.len() == spectrum.payloads.len() * 8
            && input_map.iter().enumerate().all(|(logical, physical)| {
                physical.board_slot == logical / 8 && physical.lane == logical % 8
            })
    });
    valid.fill(0);
    if packed {
        let iq_bytes =
            unsafe { std::slice::from_raw_parts_mut(iq.as_mut_ptr().cast::<u8>(), iq.len() * 2) };
        let spectrum_bytes = channels * 8 * 4;
        for (time, spectrum) in spectra.iter().enumerate() {
            if spectrum.channel_count != channels || spectrum.wire_inputs_per_board != 8 {
                bail!("assembled spectrum shape changed within GPU batch")
            }
            for (board_slot, payload) in spectrum.payloads.iter().enumerate() {
                let Some(payload) = payload else { continue };
                for lane in 0..8 {
                    valid[time * inputs + board_slot * 8 + lane] = 1;
                }
                let destination = (time * spectrum.payloads.len() + board_slot) * spectrum_bytes;
                iq_bytes[destination..destination + spectrum_bytes]
                    .copy_from_slice(payload.as_ref());
            }
        }
    } else {
        iq.fill(0);
        for (time, spectrum) in spectra.iter().enumerate() {
            if spectrum.channel_count != channels {
                bail!("assembled channel count changed within GPU batch")
            }
            for (logical, physical) in input_map.iter().enumerate() {
                let Some(payload) = spectrum
                    .payloads
                    .get(physical.board_slot)
                    .and_then(Option::as_ref)
                else {
                    continue;
                };
                if physical.lane >= spectrum.wire_inputs_per_board {
                    bail!("logical input mapping exceeds wire input dimension")
                }
                valid[time * inputs + logical] = 1;
                for channel in 0..channels {
                    let source = (channel * spectrum.wire_inputs_per_board + physical.lane) * 4;
                    let destination = ((time * channels + channel) * inputs + logical) * 2;
                    iq[destination] = i16::from_le_bytes([payload[source], payload[source + 1]]);
                    iq[destination + 1] =
                        i16::from_le_bytes([payload[source + 2], payload[source + 3]]);
                }
            }
        }
    }
    Ok(StagedBatch { frames: t, packed })
}

fn correlate_staged_batch(
    gpu: &mut xengine_gpu::GpuCorrelator,
    stager: &mut BatchStager,
    staged: StagedBatch,
) -> Result<BatchResult> {
    let t = staged.frames;
    let iq_len = t * stager.channels * stager.inputs * 2;
    let valid_len = t * stager.inputs;
    let iq = &stager.iq.as_mut_slice()[..iq_len];
    let valid = &stager.valid.as_mut_slice()[..valid_len];
    let (vis, count) = if staged.packed {
        let iq_bytes =
            unsafe { std::slice::from_raw_parts(iq.as_ptr().cast::<u8>(), iq.len() * 2) };
        gpu.correlate_packed_board_major(iq_bytes, valid, t)?
    } else {
        gpu.correlate(iq, valid, None, t)?
    };
    Ok(BatchResult {
        vis,
        count,
        frames: t,
    })
}

fn cpu_reference(spectra: &[AssembledSpectrum], input_map: &[PhysicalInput]) -> CpuReference {
    let first = spectra
        .first()
        .expect("GPU verification is only requested for a non-empty batch");
    let mut reference = xengine_core::correlator::ReferenceAccumulator::with_input_map(
        first.channel_count,
        first.wire_inputs_per_board,
        input_map.to_vec(),
    );
    for spectrum in spectra {
        reference.accumulate(spectrum);
    }
    CpuReference {
        visibility_sum: reference.visibility_sum,
        valid_count: reference.valid_count,
        frames: spectra.len(),
    }
}

fn verify_staged_batch(
    reference: &CpuReference,
    gpu: &mut xengine_gpu::GpuCorrelator,
    stager: &mut BatchStager,
    packed: bool,
) -> Result<()> {
    let actual = correlate_staged_batch(
        gpu,
        stager,
        StagedBatch {
            frames: reference.frames,
            packed,
        },
    )?;
    compare_cpu_gpu(reference, &actual, stager.inputs)
}

fn compare_cpu_gpu(reference: &CpuReference, actual: &BatchResult, inputs: usize) -> Result<()> {
    if actual.count != reference.valid_count {
        bail!("first real batch CPU/GPU valid-count mismatch")
    }
    for (cell, (&gpu_value, &cpu_value)) in
        actual.vis.iter().zip(&reference.visibility_sum).enumerate()
    {
        let tolerance = 1e-5 * cpu_value.abs().max(1.0);
        if (gpu_value - cpu_value).abs() > tolerance {
            bail!(
                "first real batch CPU/GPU visibility mismatch at scalar {cell}: gpu={gpu_value}, cpu={cpu_value}"
            )
        }
    }
    eprintln!(
        "Stage4 first real batch CPU/GPU verification passed: frames={} inputs={} baselines={}",
        reference.frames,
        inputs,
        baseline_pairs(inputs).len()
    );
    Ok(())
}

fn write_collective(
    active: &mut Option<(u64, ParallelWindowWriter)>,
    mpi: Arc<MpiContext>,
    root: &Path,
    slots_per_file: u64,
    chunk: &VisibilityChunk,
    metrics: &Metrics,
    rank_block_map: &[(u32, Vec<u16>)],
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
            "schema_version": 4,
            "observation_id": chunk.observation_id,
            "config_version": chunk.config_version,
            "input_map": serde_json::from_str::<serde_json::Value>(&chunk.input_map_json)?,
            "rank_block_map": rank_block_map,
            "stream_contract": serde_json::from_str::<serde_json::Value>(&chunk.stream_contract_json)?,
            "protocol": "T510 SPEC",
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
                    total_blocks: chunk.total_blocks,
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
    channels: usize,
}
impl TelemetryAccum {
    fn new(node: &NodeConfig, inputs: usize, channels: usize, id: u64) -> Self {
        Self {
            id,
            blocks: HashMap::new(),
            inputs,
            expected_blocks: node.owned_blocks.len(),
            channels,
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
    #[allow(clippy::too_many_arguments)]
    fn finish(
        self,
        node: &NodeConfig,
        observation: &StartObservationRequest,
        hub: &TelemetryHub,
        metrics: &Metrics,
        rank: u32,
        hostname: &str,
        epoch_sample0: u64,
    ) -> TelemetryFrame {
        let channels = self.channels;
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
        let start = epoch_sample0 + self.id * 3000 * u64::from(observation.sample0_stride_raw);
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
            ..Default::default()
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
    channels: usize,
    epoch_sample0: u64,
}
impl Integration {
    fn new(
        node: &NodeConfig,
        _: &StartObservationRequest,
        input_count: usize,
        id: u64,
        channels: usize,
        epoch_sample0: u64,
    ) -> Self {
        Self {
            id,
            blocks: HashMap::new(),
            input_count,
            expected_blocks: node.owned_blocks.len(),
            channels,
            epoch_sample0,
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
        let cells_per_block = self.channels * pairs.len();
        let frequency_average = observation.frequency_average as usize;
        let output_channels = self.channels / frequency_average;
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
        let start = self.epoch_sample0
            + self.id
                * u64::from(observation.integration_frames)
                * u64::from(observation.sample0_stride_raw);
        VisibilityChunk {
            observation_id: observation.observation_id.clone(),
            config_version: observation.config_version.clone(),
            instance_id: node.instance_id.clone(),
            integration_id: self.id,
            blocks: node.owned_blocks.clone(),
            total_blocks: 0,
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
            rank_block_map_json: "[]".into(),
            stream_contract_json: "{}".into(),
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

fn set_current_thread_realtime(priority: i32) -> Result<()> {
    let parameter = libc::sched_param {
        sched_priority: priority,
    };
    let rc =
        unsafe { libc::pthread_setschedparam(libc::pthread_self(), libc::SCHED_FIFO, &parameter) };
    if rc != 0 {
        bail!("pthread_setschedparam SCHED_FIFO priority {priority}: errno {rc}")
    }
    Ok(())
}

#[cfg(test)]
mod telemetry_tests {
    use super::*;
    #[test]
    fn baseline_index_matches_upper_triangle_order() {
        let got: Vec<_> = (0..4)
            .flat_map(|i| (i..4).map(move |j| baseline_index(4, i, j)))
            .collect();
        assert_eq!(got, (0..10).collect::<Vec<_>>());
        assert_eq!(baseline_index(4, 3, 1), baseline_index(4, 1, 3));
    }

    #[test]
    fn epoch_qualification_merges_out_of_order_complete_timestamps() {
        let mut qualifier = EpochQualifier::default();
        assert_eq!(qualifier.observe(100, 10, 4), None);
        assert_eq!(qualifier.observe(120, 10, 4), None);
        assert_eq!(qualifier.observe(130, 10, 4), None);
        assert_eq!(qualifier.observe(110, 10, 4), Some(140));
        assert!(qualifier.contains(100));
        assert!(qualifier.contains(130));
        assert_eq!(qualifier.observe(120, 10, 4), None);
    }

    #[test]
    fn epoch_qualification_does_not_bridge_a_missing_timestamp() {
        let mut qualifier = EpochQualifier::default();
        for sample0 in [100, 110, 130, 140, 150] {
            assert_eq!(qualifier.observe(sample0, 10, 4), None);
        }
        assert_eq!(qualifier.observe(160, 10, 4), Some(170));
        qualifier.prune_before(130);
        assert!(!qualifier.contains(100));
        assert!(qualifier.contains(130));
    }

    #[test]
    fn epoch_qualification_never_locks_behind_the_live_edge() {
        let mut qualifier = EpochQualifier::default();
        for sample0 in [100, 110, 140, 150] {
            assert_eq!(qualifier.observe(sample0, 10, 3), None);
        }
        // Completing the older interval must not select its missing next
        // sample (130), which is already behind the observed live edge.
        assert_eq!(qualifier.observe(120, 10, 3), None);
        assert_eq!(qualifier.observe(160, 10, 3), Some(170));
    }

    fn deterministic_spectrum(missing_board: Option<usize>) -> AssembledSpectrum {
        let channels = 2usize;
        let mut payloads = Vec::new();
        for board in 0..4usize {
            if missing_board == Some(board) {
                payloads.push(None);
                continue;
            }
            let mut payload = vec![0u8; channels * 8 * 4];
            for channel in 0..channels {
                for lane in 0..8usize {
                    let value = (board * 20 + lane + channel + 1) as i16;
                    let offset = (channel * 8 + lane) * 4;
                    payload[offset..offset + 2].copy_from_slice(&value.to_le_bytes());
                    payload[offset + 2..offset + 4].copy_from_slice(&(1i16 - value).to_le_bytes());
                }
            }
            payloads.push(Some(payload.into_boxed_slice().into()));
        }
        AssembledSpectrum {
            block_index: 0,
            sample0: 0,
            seq_no: 0,
            frame_id: 0,
            payloads: payloads.into(),
            channel_count: channels,
            wire_inputs_per_board: 8,
            complete: missing_board.is_none(),
        }
    }

    #[test]
    fn cuda_32_input_reorder_matches_cpu_and_valid_counts() {
        let input_map: Vec<_> = (0..32usize)
            .rev()
            .map(|physical| PhysicalInput {
                board_slot: physical / 8,
                lane: physical % 8,
            })
            .collect();
        let spectra = vec![
            deterministic_spectrum(None),
            deterministic_spectrum(Some(2)),
        ];
        let mut reference =
            xengine_core::correlator::ReferenceAccumulator::with_input_map(2, 8, input_map.clone());
        for spectrum in &spectra {
            reference.accumulate(spectrum);
        }
        let mut gpu = xengine_gpu::GpuCorrelator::new(2, 2, 32).unwrap();
        let mut stager = BatchStager::new(2, 2, 32).unwrap();
        let actual = correlate_batch(&spectra, &input_map, &mut gpu, &mut stager).unwrap();
        assert_eq!(actual.count, reference.valid_count);
        for (actual, expected) in actual.vis.iter().zip(reference.visibility_sum) {
            assert!((actual - expected).abs() < 1e-6, "{actual} != {expected}");
        }
        assert_eq!(baseline_pairs(32).len(), 528);
    }
}
