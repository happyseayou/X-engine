use anyhow::{bail, Result};
use async_trait::async_trait;
use crossbeam_channel::{bounded, Receiver};
use parking_lot::Mutex;
use prost::Message;
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    thread,
    time::{Duration, Instant},
};
use xengine_config::NodeConfig;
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
use xengine_protocol::{Stage1Header, CHANNELS_PER_BLOCK, INPUTS_PER_BOARD, PAYLOAD_BYTES};
use xengine_xdp::{loader::XdpProgram, packet::udp_payload, socket::AfXdpSocket};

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
    loader: XdpProgram,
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
        let object = std::env::var("XENGINE_BPF_OBJECT")
            .unwrap_or_else(|_| "build/bpf/xengine_redirect.bpf.o".into());
        if !Path::new(&object).exists() {
            bail!("eBPF object {object} is missing; run scripts/build_and_test_stage1.sh")
        }
        let mut loader = XdpProgram::load(&object, &self.node.interface, &self.node.owned_blocks)?;
        let mut sockets = Vec::new();
        for &queue in &self.node.rx_queues {
            let socket =
                AfXdpSocket::bind(&self.node.interface, queue, &self.node.xdp, true, false)?;
            loader.register_socket(queue, socket.fd())?;
            sockets.push(socket);
        }
        let stop = Arc::new(AtomicBool::new(false));
        let assembler = Arc::new(Mutex::new(Assembler::new(
            self.node.owned_blocks.clone(),
            self.node.active_boards.clone(),
            self.node.assembly.reorder_depth_frames,
            Duration::from_millis(self.node.assembly.timeout_ms),
        )));
        let quality = Arc::new(Mutex::new(QualityCounters::default()));
        let (sender, receiver) = bounded(self.node.assembly.queue_capacity);
        let processor_stop = stop.clone();
        let node = self.node.clone();
        let observation = request.clone();
        let processor_metrics = self.metrics.clone();
        let processor_quality = quality.clone();
        let processor_mpi = self.mpi.clone();
        let output_root = self.output_root.clone();
        let telemetry = self.telemetry.clone();
        let rank = self.rank;
        let hostname = self.hostname.clone();
        let processor = thread::Builder::new()
            .name("xengine-gpu-writer".into())
            .spawn(move || {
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
                })
            })?;
        let mut threads = Vec::new();
        for (index, mut socket) in sockets.into_iter().enumerate() {
            let stop = stop.clone();
            let assembler = assembler.clone();
            let sender = sender.clone();
            let cpu = self.node.cpu_affinity.get(index).copied();
            let flush_after = Duration::from_millis(self.node.assembly.timeout_ms + 1);
            let metrics = self.metrics.clone();
            let quality = quality.clone();
            threads.push(
                thread::Builder::new()
                    .name(format!("xengine-rx-{}", socket.queue_id))
                    .spawn(move || {
                        if let Some(cpu) = cpu {
                            pin_current_thread(cpu)?;
                        }
                        while !stop.load(Ordering::Relaxed) {
                            match socket.receive()? {
                                Some(wire) => {
                                    let parsed = (|| -> Result<_> {
                                        let (port, datagram) = udp_payload(&wire)?;
                                        Ok(Stage1Header::validate_datagram(datagram, port)?)
                                    })();
                                    let (header, payload) = match parsed {
                                        Ok(value) => value,
                                        Err(_) => {
                                            metrics.invalid_packets.inc();
                                            continue;
                                        }
                                    };
                                    metrics.accepted_packets.inc();
                                    let mut owned = Box::new([0u8; PAYLOAD_BYTES]);
                                    owned.copy_from_slice(payload);
                                    let ready = {
                                        let mut assembler = assembler.lock();
                                        let ready = assembler.push(Packet {
                                            header,
                                            payload: owned,
                                            arrival: Instant::now(),
                                        })?;
                                        *quality.lock() = assembler.counters.clone();
                                        ready
                                    };
                                    if let Some(spectrum) = ready {
                                        sender.try_send(spectrum).map_err(|_| {
                                            anyhow::anyhow!("bounded assembler-to-GPU queue full")
                                        })?;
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
                                        sender.try_send(spectrum).map_err(|_| {
                                            anyhow::anyhow!("bounded assembler-to-GPU queue full")
                                        })?;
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
                            sender.try_send(spectrum).map_err(|_| {
                                anyhow::anyhow!(
                                    "bounded assembler-to-GPU queue full while draining"
                                )
                            })?;
                        }
                        Ok(())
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
    } = context;
    const TELEMETRY_FRAMES: u64 = 3_000;
    let input_count = observation.active_board_ids.len() * usize::from(INPUTS_PER_BOARD);
    let mut batches: HashMap<(u16, u64), PendingBatch> = HashMap::new();
    let mut integrations: HashMap<u64, Integration> = HashMap::new();
    let mut telemetry_windows: HashMap<u64, TelemetryAccum> = HashMap::new();
    let mut last_telemetry_publish = Instant::now() - Duration::from_secs(1);
    let slots_per_file = 1_800_000u64 / u64::from(observation.integration_frames);
    if !1_800_000u64.is_multiple_of(u64::from(observation.integration_frames)) {
        bail!("integration_frames must divide the 1,800,000-spectrum collective window")
    }
    let mut writer: Option<(u64, ParallelWindowWriter)> = None;
    while !stop.load(Ordering::Relaxed) || !receiver.is_empty() {
        let spectrum = match receiver.recv_timeout(Duration::from_millis(10)) {
            Ok(x) => x,
            Err(crossbeam_channel::RecvTimeoutError::Timeout) => continue,
            Err(crossbeam_channel::RecvTimeoutError::Disconnected) => break,
        };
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
            let ready = batches.remove(&(block, integration_id)).unwrap();
            let result = correlate_batch(&ready.spectra, input_count).inspect_err(|_| {
                metrics.gpu_errors.inc();
            })?;
            metrics.gpu_batches.inc();
            let partial = {
                let telemetry_window = telemetry_windows
                    .entry(ready.telemetry_id)
                    .or_insert_with(|| TelemetryAccum::new(&node, input_count, ready.telemetry_id));
                telemetry_window.add(block, &result);
                (!telemetry_window.complete(TELEMETRY_FRAMES as usize)
                    && last_telemetry_publish.elapsed() >= Duration::from_millis(100))
                .then(|| telemetry_window.clone())
            };
            if telemetry_windows
                .get(&ready.telemetry_id)
                .is_some_and(|x| x.complete(TELEMETRY_FRAMES as usize))
            {
                let complete = telemetry_windows.remove(&ready.telemetry_id).unwrap();
                telemetry.publish(complete.finish(
                    &node,
                    &observation,
                    &telemetry,
                    &metrics,
                    rank,
                    &hostname,
                ));
                last_telemetry_publish = Instant::now();
            } else if let Some(partial) = partial {
                telemetry.publish(partial.finish(
                    &node,
                    &observation,
                    &telemetry,
                    &metrics,
                    rank,
                    &hostname,
                ));
                last_telemetry_publish = Instant::now();
            }
            let integration = integrations.entry(integration_id).or_insert_with(|| {
                Integration::new(&node, &observation, input_count, integration_id)
            });
            integration.add(block, result);
            if integration.complete(observation.integration_frames as usize) {
                let integration = integrations.remove(&integration_id).unwrap();
                let mut chunk = integration.finish(&node, &observation);
                chunk.quality = quality.lock().clone();
                write_collective(
                    &mut writer,
                    mpi.clone(),
                    &output_root,
                    slots_per_file,
                    &chunk,
                    &metrics,
                )?;
                metrics.completed_integrations.inc();
            }
        }
    }
    for ((block, integration_id), pending) in batches {
        let result = correlate_batch(&pending.spectra, input_count).inspect_err(|_| {
            metrics.gpu_errors.inc();
        })?;
        metrics.gpu_batches.inc();
        telemetry_windows
            .entry(pending.telemetry_id)
            .or_insert_with(|| TelemetryAccum::new(&node, input_count, pending.telemetry_id))
            .add(block, &result);
        integrations
            .entry(integration_id)
            .or_insert_with(|| Integration::new(&node, &observation, input_count, integration_id))
            .add(block, result);
    }
    for (_, integration) in integrations {
        let mut chunk = integration.finish(&node, &observation);
        chunk.quality = quality.lock().clone();
        write_collective(
            &mut writer,
            mpi.clone(),
            &output_root,
            slots_per_file,
            &chunk,
            &metrics,
        )?;
        metrics.completed_integrations.inc();
    }
    if let Some((_, writer)) = writer.take() {
        if let Some(manifest) = writer.close()? {
            metrics.writer_bytes.inc_by(manifest.hdf5_bytes);
        }
    }
    Ok(())
}

struct PendingBatch {
    capacity: usize,
    telemetry_id: u64,
    spectra: Vec<AssembledSpectrum>,
}

#[derive(Clone)]
struct BatchResult {
    vis: Vec<f64>,
    count: Vec<u64>,
    frames: usize,
}
fn correlate_batch(spectra: &[AssembledSpectrum], inputs: usize) -> Result<BatchResult> {
    let t = spectra.len();
    let channels = usize::from(CHANNELS_PER_BLOCK);
    let mut iq = vec![0i16; t * channels * inputs * 2];
    let mut valid = vec![0u8; t * inputs];
    for (time, spectrum) in spectra.iter().enumerate() {
        for (board_slot, payload) in spectrum.payloads.iter().enumerate() {
            let Some(payload) = payload else { continue };
            for input in 0..usize::from(INPUTS_PER_BOARD) {
                valid[time * inputs + board_slot * usize::from(INPUTS_PER_BOARD) + input] = 1;
            }
            for channel in 0..channels {
                for board_input in 0..usize::from(INPUTS_PER_BOARD) {
                    let source = (channel * usize::from(INPUTS_PER_BOARD) + board_input) * 4;
                    let input = board_slot * usize::from(INPUTS_PER_BOARD) + board_input;
                    let destination = ((time * channels + channel) * inputs + input) * 2;
                    iq[destination] =
                        i16::from_le_bytes(payload[source..source + 2].try_into().unwrap());
                    iq[destination + 1] =
                        i16::from_le_bytes(payload[source + 2..source + 4].try_into().unwrap());
                }
            }
        }
    }
    let (vis, count) = xengine_gpu::correlate(&iq, &valid, None, t, channels, inputs)?;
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
            "schema_version": 2,
            "observation_id": chunk.observation_id,
            "config_version": chunk.config_version,
            "input_map": serde_json::from_str::<serde_json::Value>(&chunk.input_map_json)?,
            "rank_block_map": [[0,0,7],[1,8,15]],
            "protocol_version": 1,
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
    let elapsed = start.elapsed().as_micros().min(i64::MAX as u128) as i64;
    let (mode, _) = writer.io_mode();
    metrics.mpi_collective_latency_us.set(elapsed);
    metrics.mpi_collective_mode.set(mode as i64);
    metrics
        .hdf5_window_slot
        .set((chunk.integration_id % slots_per_file) as i64);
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
                gpu_batch_latency_ms: 0.,
                gpu_error: String::new(),
                mpi_collective_latency_ms: metrics.mpi_collective_latency_us.get() as f64 / 1000.,
                mpi_collective_mode: metrics.mpi_collective_mode.get() as i32,
                mpi_no_collective_cause: 0,
                hdf5_window_progress: 0.,
                hdf5_throughput_mib_s: 0.,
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
