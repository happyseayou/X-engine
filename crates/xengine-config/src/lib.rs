pub mod node;
pub mod common_pps;
mod sky_time;
use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    fs,
    net::Ipv4Addr,
    path::{Path, PathBuf},
};
use xengine_protocol::{
    stage32_sample0_stride_raw, stage32_spectrum_rate_hz, BASE_PORT, BLOCK_COUNT,
    CHANNELS_PER_BLOCK, INPUTS_PER_BOARD, NCHAN, PAYLOAD_BYTES, SOURCE_BASE_PORT,
    SPEC_SAMPLE_RATE_160_HZ, TIME_COUNT, VERSION,
};

pub const MIN_LOGICAL_INPUTS: usize = 2;
pub const MAX_LOGICAL_INPUTS: usize = 256;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeConfig {
    pub schema_version: u16,
    pub instance_id: String,
    pub interface: String,
    pub bind_ip: Ipv4Addr,
    pub owned_blocks: Vec<u16>,
    pub active_boards: Vec<u16>,
    pub rx_queues: Vec<u32>,
    #[serde(default)]
    pub cpu_affinity: Vec<usize>,
    #[serde(default)]
    pub transport: TransportConfig,
    pub xdp: XdpConfig,
    pub assembly: AssemblyConfig,
    pub gpu: GpuConfig,
    pub output: OutputConfig,
    pub control: ControlConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TransportConfig {
    pub backend: TransportBackend,
    pub worker_count: usize,
    pub realtime_priority: Option<i32>,
    pub fanout_group: u16,
    pub ring_mb: usize,
    pub block_mb: usize,
    pub frame_kb: usize,
    pub batch_size: usize,
    pub integration_deadline_ms: u64,
}

impl Default for TransportConfig {
    fn default() -> Self {
        Self {
            backend: TransportBackend::AfXdp,
            worker_count: 4,
            realtime_priority: None,
            fanout_group: 0x27d,
            ring_mb: 1024,
            block_mb: 4,
            frame_kb: 16,
            batch_size: 8192,
            integration_deadline_ms: 100,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "kebab-case")]
pub enum TransportBackend {
    #[default]
    AfXdp,
    PacketMmap,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct XdpConfig {
    pub mode: XdpMode,
    pub frame_size: u32,
    pub umem_frames: u32,
    pub ring_size: u32,
    pub require_multi_buffer_segments: u32,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum XdpMode {
    ZeroCopy,
    Copy,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AssemblyConfig {
    pub reorder_depth_frames: usize,
    pub timeout_ms: u64,
    pub gpu_batch_frames: usize,
    pub queue_capacity: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GpuConfig {
    pub device: i32,
    pub enabled: bool,
    #[serde(default = "default_gpu_workers")]
    pub worker_count: usize,
    #[serde(default = "default_gpu_contexts")]
    pub context_count: usize,
    #[serde(default)]
    pub verify_first_batch_frames: usize,
    pub phase_table_path: Option<PathBuf>,
    #[serde(default)]
    pub coordinator_cpu: Option<usize>,
    #[serde(default)]
    pub worker_cpu_affinity: Vec<usize>,
}

fn default_gpu_workers() -> usize {
    2
}

fn default_gpu_contexts() -> usize {
    1
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OutputConfig {
    #[serde(default = "default_output_enabled")]
    pub enabled: bool,
    pub directory: PathBuf,
    pub writer_queue_capacity: usize,
}

fn default_output_enabled() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ControlConfig {
    pub grpc_listen: String,
    pub metrics_listen: String,
    #[serde(default = "default_telemetry_listen")]
    pub telemetry_listen: String,
}

fn default_telemetry_listen() -> String {
    "0.0.0.0:50052".into()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClusterConfig {
    pub schema_version: u16,
    pub world_size: u32,
    #[serde(default)]
    pub stream: StreamConfig,
    pub output_directory: PathBuf,
    pub window_spectra: u64,
    pub spectrum_rate_hz: f64,
    pub mpi_interface: String,
    pub ranks: Vec<RankConfig>,
    pub monitor: MonitorConfig,
}

/// Wire dimensions expected for one observation. These values are known before
/// sockets, host buffers and CUDA allocations are created; the first accepted
/// packet must match them and freezes the remaining T510 metadata.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct StreamConfig {
    pub protocol_version: u16,
    pub nchan: u16,
    pub block_count: u16,
    pub channels_per_block: u16,
    pub time_count: u16,
    pub inputs_per_board: u16,
    pub payload_bytes: u32,
    pub spec_sample_rate_hz: u32,
    pub source_base_port: u16,
    pub destination_base_port: u16,
}

impl Default for StreamConfig {
    fn default() -> Self {
        Self {
            protocol_version: VERSION,
            nchan: NCHAN,
            block_count: BLOCK_COUNT,
            channels_per_block: CHANNELS_PER_BLOCK,
            time_count: TIME_COUNT,
            inputs_per_board: INPUTS_PER_BOARD,
            payload_bytes: PAYLOAD_BYTES as u32,
            spec_sample_rate_hz: SPEC_SAMPLE_RATE_160_HZ,
            source_base_port: SOURCE_BASE_PORT,
            destination_base_port: BASE_PORT,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RankConfig {
    pub rank: u32,
    pub hostname: String,
    pub node_config: PathBuf,
    pub blocks: Vec<u16>,
    pub telemetry_endpoint: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MonitorConfig {
    pub listen: String,
    pub history_seconds: usize,
    pub refresh_hz: usize,
    pub output_bins: usize,
    pub rank_timeout_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct InputMapping {
    pub global_input: u32,
    pub board_id: u16,
    pub board_input: u16,
    pub antenna: String,
    pub polarization: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObservationConfig {
    pub observation_id: String,
    pub config_version: String,
    #[serde(default)]
    pub epoch_sample0: Option<u64>,
    pub sample0_stride_raw: u32,
    pub integration_frames: u32,
    pub frequency_average: u16,
    pub active_board_ids: Vec<u16>,
    pub input_map: Vec<InputMapping>,
    pub pfb_coefficient_id: String,
    pub delay_model_version: String,
    pub phase_model_version: String,
    pub phase_table_path: Option<PathBuf>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SimulatorConfig {
    pub schema_version: u16,
    pub interface: String,
    pub source_ip: Ipv4Addr,
    pub source_mac: String,
    pub destination_ip: Ipv4Addr,
    pub destination_mac: String,
    pub blocks: Vec<u16>,
    pub board_ids: Vec<u16>,
    pub tx_queues: Vec<u32>,
    #[serde(default)]
    pub cpu_affinity: Vec<usize>,
    #[serde(default)]
    pub transport: TransportConfig,
    #[serde(default)]
    pub t510: T510SimulatorHeaderConfig,
    pub xdp: XdpConfig,
    pub pattern: SimulatorPattern,
    pub pacing: PacingConfig,
    pub impairments: ImpairmentConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct T510SimulatorHeaderConfig {
    pub epoch_sample0: u64,
    pub epoch_tai_seconds: u64,
    pub sync_generation: u64,
    pub sync_observation_tag: u64,
    pub signal_chain_tag: u32,
    pub schedule_tag: u32,
    pub mts_result_id: u32,
    pub scale_id: u32,
    pub fft_shift: u16,
    pub spec_sample_rate_hz: u32,
    pub sample0_stride_raw: u32,
}

impl Default for T510SimulatorHeaderConfig {
    fn default() -> Self {
        Self {
            epoch_sample0: 0,
            epoch_tai_seconds: 1_784_000_000,
            sync_generation: 1,
            sync_observation_tag: 1,
            signal_chain_tag: 0x5a32_0001,
            schedule_tag: 1,
            mts_result_id: 1,
            scale_id: 0,
            fft_shift: 0,
            spec_sample_rate_hz: SPEC_SAMPLE_RATE_160_HZ,
            sample0_stride_raw: xengine_protocol::SAMPLE0_STRIDE_160_RAW,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
pub enum SimulatorPattern {
    Constant { i: i16, q: i16 },
    Counter,
    Tone { amplitude: i16, period_spectra: u32 },
    Random { seed: u64 },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PacingConfig {
    pub spectrum_rate_hz: f64,
    pub rate_scale: f64,
    pub burst_packets: usize,
    #[serde(default)]
    pub ramp_seconds: u32,
    pub full_rate: bool,
    #[serde(default)]
    pub start_unix_ns: Option<u64>,
    #[serde(default)]
    pub spectra_limit: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct ImpairmentConfig {
    pub loss_every: Option<u64>,
    pub duplicate_every: Option<u64>,
    pub reorder_window: usize,
    pub late_every: Option<u64>,
    pub corrupt_header_every: Option<u64>,
    pub truncate_every: Option<u64>,
}

pub fn load_yaml<T: for<'de> Deserialize<'de>>(path: impl AsRef<Path>) -> Result<T> {
    let path = path.as_ref();
    let text = fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?;
    serde_yaml::from_str(&text).with_context(|| format!("parse {}", path.display()))
}

impl NodeConfig {
    pub fn validate(&self) -> Result<()> {
        if self.schema_version != 3 {
            bail!("unsupported node schema_version {}", self.schema_version);
        }
        if self.instance_id.trim().is_empty() {
            bail!("instance_id is empty");
        }
        validate_nonempty_unique("owned blocks", &self.owned_blocks)?;
        validate_boards(&self.active_boards)?;
        validate_queues(&self.rx_queues)?;
        self.transport.validate()?;
        if self.xdp.require_multi_buffer_segments < 3 {
            bail!("jumbo Stage 1 packets require at least 3 AF_XDP segments");
        }
        if !self.xdp.frame_size.is_power_of_two()
            || !self.xdp.ring_size.is_power_of_two()
            || !self.xdp.umem_frames.is_power_of_two()
            || self.xdp.frame_size < 4096
            || self.xdp.umem_frames < self.xdp.ring_size
        {
            bail!("AF_XDP frame/ring/UMEM sizes must be valid powers of two");
        }
        if self.assembly.reorder_depth_frames < self.assembly.gpu_batch_frames {
            bail!("reorder depth must cover one GPU batch");
        }
        if self.assembly.timeout_ms == 0 || self.assembly.queue_capacity == 0 {
            bail!("assembly timeout and queue capacity must be non-zero");
        }
        if !self.cpu_affinity.is_empty() && self.cpu_affinity.len() < self.transport.worker_count {
            bail!("cpu_affinity must cover every RX worker");
        }
        if self.gpu.worker_count == 0 {
            bail!("gpu.worker_count must be non-zero");
        }
        if self.gpu.context_count == 0 || self.gpu.context_count > self.gpu.worker_count {
            bail!("gpu.context_count must be in 1..=gpu.worker_count");
        }
        if self.gpu.verify_first_batch_frames > self.assembly.gpu_batch_frames {
            bail!("verify_first_batch_frames cannot exceed gpu_batch_frames");
        }
        if !self.gpu.worker_cpu_affinity.is_empty()
            && self.gpu.worker_cpu_affinity.len() != self.gpu.worker_count
        {
            bail!("GPU worker_cpu_affinity must cover every GPU worker");
        }
        if self.output.writer_queue_capacity == 0 {
            bail!("writer queue capacity must be non-zero");
        }
        if self.output.enabled {
            bail!("Stage 32 Stage 4 runs require output.enabled=false");
        }
        self.control
            .grpc_listen
            .parse::<std::net::SocketAddr>()
            .context("invalid grpc_listen")?;
        self.control
            .metrics_listen
            .parse::<std::net::SocketAddr>()
            .context("invalid metrics_listen")?;
        self.control
            .telemetry_listen
            .parse::<std::net::SocketAddr>()
            .context("invalid telemetry_listen")?;
        Ok(())
    }

    pub fn ports(&self) -> Vec<u16> {
        self.owned_blocks.iter().map(|b| BASE_PORT + *b).collect()
    }
}

impl ClusterConfig {
    pub fn validate(&self) -> Result<()> {
        if self.schema_version != 5 {
            bail!("unsupported cluster schema_version {}", self.schema_version);
        }
        if self.world_size == 0 || self.ranks.len() != self.world_size as usize {
            bail!("world_size must be non-zero and match the number of rank entries");
        }
        self.stream.validate()?;
        if self.window_spectra == 0
            || !self.spectrum_rate_hz.is_finite()
            || self.spectrum_rate_hz <= 0.0
        {
            bail!("window_spectra and spectrum_rate_hz must be non-zero");
        }
        let expected_rate = stage32_spectrum_rate_hz(self.stream.spec_sample_rate_hz)
            .context("unsupported Stage 32 stream sample rate")?;
        if (self.spectrum_rate_hz - expected_rate).abs() > f64::EPSILON * expected_rate {
            bail!(
                "spectrum_rate_hz {} does not match Stage 32 sample rate {} Hz",
                self.spectrum_rate_hz,
                self.stream.spec_sample_rate_hz
            );
        }
        let ranks: BTreeSet<_> = self.ranks.iter().map(|x| x.rank).collect();
        let expected_ranks: BTreeSet<_> = (0..self.world_size).collect();
        if ranks != expected_ranks {
            bail!("rank mapping must be unique and contiguous from zero")
        }
        let mut blocks = BTreeSet::new();
        let mut block_entries = 0usize;
        for rank in &self.ranks {
            validate_blocks_below(&rank.blocks, self.stream.block_count)?;
            if rank.blocks.windows(2).any(|x| x[1] != x[0] + 1) {
                bail!("rank blocks must be contiguous")
            }
            block_entries += rank.blocks.len();
            blocks.extend(rank.blocks.iter().copied());
            rank.telemetry_endpoint
                .parse::<http::Uri>()
                .context("invalid telemetry endpoint")?;
        }
        if block_entries != usize::from(self.stream.block_count)
            || blocks != (0..self.stream.block_count).collect()
        {
            bail!("cluster ranks must own every frequency block exactly once without overlap")
        }
        if self.monitor.refresh_hz == 0
            || self.monitor.history_seconds == 0
            || self.monitor.output_bins == 0
            || self.monitor.output_bins > usize::from(self.stream.nchan)
            || self.monitor.rank_timeout_ms == 0
        {
            bail!("invalid dynamic monitor dimensions");
        }
        self.monitor
            .listen
            .parse::<std::net::SocketAddr>()
            .context("invalid monitor listen")?;
        Ok(())
    }
    pub fn rank(&self, rank: u32) -> Result<&RankConfig> {
        self.ranks
            .iter()
            .find(|x| x.rank == rank)
            .context("MPI rank missing from cluster configuration")
    }
}

impl ObservationConfig {
    pub fn validate_for(&self, node: &NodeConfig, stream: &StreamConfig) -> Result<()> {
        if self.observation_id.trim().is_empty() || self.config_version.trim().is_empty() {
            bail!("observation and config identifiers are required");
        }
        if self.sample0_stride_raw == 0 || self.integration_frames == 0 {
            bail!("stride and integration_frames must be non-zero");
        }
        let expected_stride = stage32_sample0_stride_raw(stream.spec_sample_rate_hz)
            .context("unsupported Stage 32 stream sample rate")?;
        if self.sample0_stride_raw != expected_stride {
            bail!(
                "sample0_stride_raw {} does not match Stage 32 sample rate {} Hz; expected {}",
                self.sample0_stride_raw,
                stream.spec_sample_rate_hz,
                expected_stride
            );
        }
        if self.frequency_average == 0
            || !stream
                .channels_per_block
                .is_multiple_of(self.frequency_average)
        {
            bail!("frequency_average must divide channels_per_block");
        }
        if self.active_board_ids != node.active_boards {
            bail!("observation active boards must exactly match frozen node board map");
        }
        let input_count = self.input_map.len();
        if !(MIN_LOGICAL_INPUTS..=MAX_LOGICAL_INPUTS).contains(&input_count) {
            bail!("input_map must contain 2..=256 logical inputs");
        }
        let globals: BTreeSet<_> = self.input_map.iter().map(|x| x.global_input).collect();
        if globals.len() != input_count || globals.iter().copied().ne(0..input_count as u32) {
            bail!("global inputs must be unique and contiguous from zero");
        }
        let mut physical = BTreeSet::new();
        let mut used_boards = BTreeSet::new();
        for item in &self.input_map {
            if !self.active_board_ids.contains(&item.board_id)
                || item.board_input >= stream.inputs_per_board
            {
                bail!("invalid board input mapping: {item:?}");
            }
            if !physical.insert((item.board_id, item.board_input)) {
                bail!("physical board inputs must be unique");
            }
            used_boards.insert(item.board_id);
        }
        if used_boards != self.active_board_ids.iter().copied().collect() {
            bail!("every active board must contribute at least one logical input");
        }
        Ok(())
    }
}

impl StreamConfig {
    pub fn validate(&self) -> Result<()> {
        // Historical configurations remain readable; v6 needs the explicit
        // independent-session/node contract, not this legacy schema.
        if !matches!(self.protocol_version, 3..=5) {
            bail!("legacy stream configuration supports SPEC v3-v5; v6 requires a node contract");
        }
        if self.nchan != NCHAN
            || self.block_count != BLOCK_COUNT
            || self.channels_per_block != CHANNELS_PER_BLOCK
            || self.time_count != TIME_COUNT
            || self.inputs_per_board != INPUTS_PER_BOARD
            || self.payload_bytes != PAYLOAD_BYTES as u32
        {
            bail!(
                "Stage 32 wire layout must be 4096 channels, 16x256x1, 8 inputs and 8192 payload bytes"
            );
        }
        if u32::from(self.block_count) * u32::from(self.channels_per_block) != u32::from(self.nchan)
        {
            bail!("nchan must equal block_count * channels_per_block");
        }
        if stage32_spectrum_rate_hz(self.spec_sample_rate_hz).is_none() {
            bail!(
                "Stage 32 spec_sample_rate_hz must be {} or {}",
                xengine_protocol::SPEC_SAMPLE_RATE_160_HZ,
                xengine_protocol::SPEC_SAMPLE_RATE_320_HZ
            );
        }
        if self.source_base_port != SOURCE_BASE_PORT || self.destination_base_port != BASE_PORT {
            bail!("Stage 32 SPEC ports must be 4008..4023 -> 4308..4323");
        }
        let last = self.block_count - 1;
        self.source_base_port
            .checked_add(last)
            .context("source port range overflow")?;
        self.destination_base_port
            .checked_add(last)
            .context("destination port range overflow")?;
        Ok(())
    }
}

impl SimulatorConfig {
    pub fn validate(&self) -> Result<()> {
        if self.schema_version != 3 {
            bail!(
                "unsupported simulator schema_version {}",
                self.schema_version
            );
        }
        validate_blocks(&self.blocks)?;
        validate_boards(&self.board_ids)?;
        validate_queues(&self.tx_queues)?;
        self.transport.validate()?;
        if !self.xdp.frame_size.is_power_of_two()
            || !self.xdp.ring_size.is_power_of_two()
            || !self.xdp.umem_frames.is_power_of_two()
            || self.xdp.frame_size < 4096
            || self.xdp.umem_frames < self.xdp.ring_size
        {
            bail!("AF_XDP frame/ring/UMEM sizes must be valid powers of two");
        }
        if !self.pacing.spectrum_rate_hz.is_finite()
            || self.pacing.spectrum_rate_hz <= 0.0
            || !self.pacing.rate_scale.is_finite()
            || self.pacing.rate_scale <= 0.0
        {
            bail!("invalid pacing configuration");
        }
        let expected_rate = stage32_spectrum_rate_hz(self.t510.spec_sample_rate_hz)
            .context("unsupported Stage 32 simulator sample rate")?;
        let expected_stride = stage32_sample0_stride_raw(self.t510.spec_sample_rate_hz)
            .context("unsupported Stage 32 simulator sample rate")?;
        if (self.pacing.spectrum_rate_hz - expected_rate).abs() > f64::EPSILON * expected_rate
            || self.t510.sample0_stride_raw != expected_stride
        {
            bail!("Stage 32 simulator rate, pacing and sample0 stride disagree");
        }
        if self.t510.epoch_tai_seconds == 0
            || self.t510.sync_generation == 0
            || self.t510.signal_chain_tag == 0
            || self.t510.mts_result_id == 0
        {
            bail!("Stage 32 v3 simulator synchronization identity is incomplete");
        }
        if !self
            .t510
            .epoch_sample0
            .is_multiple_of(self.t510.sample0_stride_raw.into())
        {
            bail!("Stage 32 simulator epoch_sample0 must align to sample0_stride_raw");
        }
        if self.pacing.full_rate && (self.pacing.rate_scale - 1.0).abs() > f64::EPSILON {
            bail!("full-rate Stage 32 simulation requires rate_scale=1");
        }
        if self.pacing.full_rate
            && (self.impairments.loss_every.is_some()
                || self.impairments.duplicate_every.is_some()
                || self.impairments.reorder_window > 0
                || self.impairments.late_every.is_some()
                || self.impairments.corrupt_header_every.is_some()
                || self.impairments.truncate_every.is_some())
        {
            bail!("full_rate mode forbids impairment injection");
        }
        if !self.cpu_affinity.is_empty() && self.cpu_affinity.len() < self.tx_queues.len() {
            bail!("cpu_affinity must cover every simulator TX worker");
        }
        parse_mac(&self.source_mac)?;
        parse_mac(&self.destination_mac)?;
        Ok(())
    }
}

impl TransportConfig {
    pub fn validate(&self) -> Result<()> {
        if self.worker_count == 0 || self.batch_size == 0 || self.integration_deadline_ms == 0 {
            bail!("transport workers, batch size and integration deadline must be non-zero");
        }
        if self
            .realtime_priority
            .is_some_and(|priority| !(1..=99).contains(&priority))
        {
            bail!("transport realtime_priority must be in 1..=99");
        }
        if self.backend == TransportBackend::PacketMmap {
            let ring = self
                .ring_mb
                .checked_mul(1024 * 1024)
                .context("ring size overflow")?;
            let block = self
                .block_mb
                .checked_mul(1024 * 1024)
                .context("block size overflow")?;
            let frame = self
                .frame_kb
                .checked_mul(1024)
                .context("frame size overflow")?;
            if ring == 0
                || block == 0
                || frame < 16 * 1024
                || !block.is_power_of_two()
                || !frame.is_power_of_two()
                || !ring.is_multiple_of(block)
                || !block.is_multiple_of(frame)
            {
                bail!("packet-mmap ring/block/frame geometry is invalid");
            }
        }
        Ok(())
    }
}

fn validate_blocks(values: &[u16]) -> Result<()> {
    validate_blocks_below(values, BLOCK_COUNT)
}
fn validate_nonempty_unique(label: &str, values: &[u16]) -> Result<()> {
    if values.is_empty() {
        bail!("{label} is empty");
    }
    if values.iter().copied().collect::<BTreeSet<_>>().len() != values.len() {
        bail!("{label} must be unique");
    }
    Ok(())
}
fn validate_blocks_below(values: &[u16], block_count: u16) -> Result<()> {
    if values.is_empty() {
        bail!("block set is empty");
    }
    let unique: BTreeSet<_> = values.iter().copied().collect();
    if unique.len() != values.len() || unique.iter().any(|&b| b >= block_count) {
        bail!("blocks must be unique values in 0..{}", block_count - 1);
    }
    Ok(())
}
fn validate_boards(values: &[u16]) -> Result<()> {
    if values.is_empty() {
        bail!("board set is empty");
    }
    if values.iter().copied().collect::<BTreeSet<_>>().len() != values.len() {
        bail!("board IDs must be unique");
    }
    Ok(())
}
fn validate_queues(values: &[u32]) -> Result<()> {
    if values.is_empty() || values.iter().copied().collect::<BTreeSet<_>>().len() != values.len() {
        bail!("queue IDs must be non-empty and unique");
    }
    Ok(())
}

pub fn parse_mac(value: &str) -> Result<[u8; 6]> {
    let parts: Vec<_> = value.split(':').collect();
    if parts.len() != 6 {
        bail!("invalid MAC address {value}");
    }
    let mut out = [0u8; 6];
    for (dst, part) in out.iter_mut().zip(parts) {
        *dst =
            u8::from_str_radix(part, 16).with_context(|| format!("invalid MAC address {value}"))?;
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn parses_mac() {
        assert_eq!(
            parse_mac("4c:bb:47:2b:42:6e").unwrap(),
            [0x4c, 0xbb, 0x47, 0x2b, 0x42, 0x6e]
        );
    }

    #[test]
    fn validates_singleton_and_dynamic_frequency_shards() {
        let yaml = r#"
schema_version: 5
world_size: 2
stream:
  protocol_version: 3
  nchan: 4096
  block_count: 16
  channels_per_block: 256
  time_count: 1
  inputs_per_board: 8
  payload_bytes: 8192
  spec_sample_rate_hz: 160000000
  source_base_port: 4008
  destination_base_port: 4308
output_directory: /tmp/xengine
window_spectra: 2343750
spectrum_rate_hz: 39062.5
mpi_interface: lo
ranks:
  - {rank: 0, hostname: a, node_config: /tmp/a.yaml, blocks: [0, 1, 2, 3, 4, 5, 6, 7], telemetry_endpoint: 'http://127.0.0.1:1'}
  - {rank: 1, hostname: b, node_config: /tmp/b.yaml, blocks: [8, 9, 10, 11, 12, 13, 14, 15], telemetry_endpoint: 'http://127.0.0.1:2'}
monitor: {listen: '127.0.0.1:8080', history_seconds: 60, refresh_hz: 10, output_bins: 4096, rank_timeout_ms: 300}
"#;
        let cluster: ClusterConfig = serde_yaml::from_str(yaml).unwrap();
        cluster.validate().unwrap();

        let mut singleton = cluster;
        singleton.world_size = 1;
        singleton.ranks.truncate(1);
        singleton.ranks[0].blocks = (0..16).collect();
        singleton.validate().unwrap();
    }

    #[test]
    fn default_stream_and_input_capability_are_valid() {
        let stream = StreamConfig::default();
        stream.validate().unwrap();
        assert_eq!(MAX_LOGICAL_INPUTS, 256);
    }
}
