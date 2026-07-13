use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    fs,
    net::Ipv4Addr,
    path::{Path, PathBuf},
};
use xengine_protocol::{BASE_PORT, BLOCK_COUNT, INPUTS_PER_BOARD};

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
    pub phase_table_path: Option<PathBuf>,
    #[serde(default)]
    pub coordinator_cpu: Option<usize>,
    #[serde(default)]
    pub worker_cpu_affinity: Vec<usize>,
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
    pub output_directory: PathBuf,
    pub window_spectra: u64,
    pub spectrum_rate_hz: u32,
    pub mpi_interface: String,
    pub ranks: Vec<RankConfig>,
    pub monitor: MonitorConfig,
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
    pub epoch_sample0: u64,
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
    pub epoch_mode: u16,
    pub scale_id: u32,
    pub fft_shift: u16,
    pub spec_sample_rate_hz: u32,
}

impl Default for T510SimulatorHeaderConfig {
    fn default() -> Self {
        Self {
            epoch_sample0: 0,
            epoch_mode: 0,
            scale_id: 0,
            fft_shift: 0x0556,
            spec_sample_rate_hz: xengine_protocol::SPEC_SAMPLE_RATE_HZ,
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
    pub spectrum_rate_hz: u32,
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
        if !matches!(self.schema_version, 1 | 2) {
            bail!("unsupported node schema_version {}", self.schema_version);
        }
        if self.instance_id.trim().is_empty() {
            bail!("instance_id is empty");
        }
        validate_blocks(&self.owned_blocks)?;
        validate_boards(&self.active_boards)?;
        validate_queues(&self.rx_queues)?;
        self.transport.validate()?;
        if self.transport.backend == TransportBackend::PacketMmap
            && self.transport.worker_count != self.owned_blocks.len()
        {
            bail!("packet-mmap requires one worker per owned block")
        }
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
        if !self.gpu.worker_cpu_affinity.is_empty() && self.gpu.worker_cpu_affinity.len() != 2 {
            bail!("GPU worker_cpu_affinity must contain exactly two CPUs");
        }
        if self.output.writer_queue_capacity == 0 {
            bail!("writer queue capacity must be non-zero");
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
        if !matches!(self.schema_version, 2 | 3) || self.world_size != 2 || self.ranks.len() != 2 {
            bail!("Stage 2/3 requires schema_version=2 or 3 and exactly two MPI ranks");
        }
        if self.window_spectra != 1_800_000 || self.spectrum_rate_hz != 30_000 {
            bail!("Stage 2 collective windows are fixed at 1,800,000 spectra / 60 seconds");
        }
        let ranks: BTreeSet<_> = self.ranks.iter().map(|x| x.rank).collect();
        if ranks != BTreeSet::from([0, 1]) {
            bail!("rank mapping must contain rank 0 and rank 1")
        }
        let mut blocks = BTreeSet::new();
        for rank in &self.ranks {
            validate_blocks(&rank.blocks)?;
            if rank.blocks.windows(2).any(|x| x[1] != x[0] + 1) {
                bail!("rank blocks must be contiguous")
            }
            blocks.extend(rank.blocks.iter().copied());
            rank.telemetry_endpoint
                .parse::<http::Uri>()
                .context("invalid telemetry endpoint")?;
        }
        if blocks != (0..BLOCK_COUNT).collect() {
            bail!("cluster ranks must own every block exactly once")
        }
        if self.monitor.refresh_hz != 10
            || self.monitor.history_seconds != 60
            || self.monitor.output_bins != 1024
        {
            bail!("Stage 2 monitor is fixed at 10 Hz, 60 seconds and 1024 bins");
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
    pub fn validate_for(&self, node: &NodeConfig) -> Result<()> {
        if self.observation_id.trim().is_empty() || self.config_version.trim().is_empty() {
            bail!("observation and config identifiers are required");
        }
        if self.sample0_stride_raw == 0 || self.integration_frames == 0 {
            bail!("stride and integration_frames must be non-zero");
        }
        if self.frequency_average == 0 || 256 % self.frequency_average != 0 {
            bail!("frequency_average must divide 256");
        }
        if self.active_board_ids != node.active_boards {
            bail!("observation active boards must exactly match frozen node board map");
        }
        let expected = self.active_board_ids.len() * usize::from(INPUTS_PER_BOARD);
        if self.input_map.len() != expected {
            bail!(
                "input_map has {} entries, expected {}",
                self.input_map.len(),
                expected
            );
        }
        let globals: BTreeSet<_> = self.input_map.iter().map(|x| x.global_input).collect();
        if globals.len() != expected || globals.iter().copied().ne(0..expected as u32) {
            bail!("global inputs must be unique and contiguous from zero");
        }
        for item in &self.input_map {
            if !self.active_board_ids.contains(&item.board_id)
                || item.board_input >= INPUTS_PER_BOARD
            {
                bail!("invalid board input mapping: {item:?}");
            }
        }
        Ok(())
    }
}

impl SimulatorConfig {
    pub fn validate(&self) -> Result<()> {
        if !matches!(self.schema_version, 1 | 2) {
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
        if self.pacing.spectrum_rate_hz == 0 || self.pacing.rate_scale <= 0.0 {
            bail!("invalid pacing configuration");
        }
        if self.pacing.full_rate
            && (self.pacing.spectrum_rate_hz != xengine_protocol::SPECTRUM_RATE_HZ
                || (self.pacing.rate_scale - 1.0).abs() > f64::EPSILON)
        {
            bail!("full-rate Stage 27j requires 30000 spectra/s and rate_scale=1");
        }
        if self.t510.spec_sample_rate_hz == 0 {
            bail!("T510 spec_sample_rate_hz must be non-zero");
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
    if values.is_empty() {
        bail!("block set is empty");
    }
    let unique: BTreeSet<_> = values.iter().copied().collect();
    if unique.len() != values.len() || unique.iter().any(|&b| b >= BLOCK_COUNT) {
        bail!("blocks must be unique values in 0..15");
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
}
