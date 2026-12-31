#![recursion_limit = "512"]
//! Independent current eight-input data plane. No dependency on time_rx.
mod drain;
mod integrity;
mod managed;
mod net;
mod node_v3;
mod record;
mod record_store;
mod review;
mod web;
use anyhow::{anyhow, bail, Context, Result};
use async_trait::async_trait;
use crossbeam_channel::bounded;
use net::{Reorder, Ring, SequenceGap};
use parking_lot::{Mutex, RwLock};
use record::Recorder;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::VecDeque,
    fs,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};
use xengine_control::{
    proto::StartObservationRequest,
    telemetry::TelemetryHub,
    telemetry_proto::{Baseline, TelemetryFrame},
    LifecycleHooks, Metrics, RuntimeStatus,
};
use xengine_core::current::{Grid, NativeProduct, BUCKET_TICKS};
use xengine_gpu::{GpuCorrelator, PinnedHostBuffer};
use xengine_protocol::{StreamContract, T510SpecHeader as Header};
use xengine_xdp::{
    packet::udp_payload,
    packet_mmap::{PacketMmapOptions, PacketMmapRx},
};

fn validate_live_protocol(version: u16, approved: Option<u16>) -> Result<()> {
    if let Some(expected) = approved {
        if expected != version {
            bail!("received SPEC v{version}, approved contract requires v{expected}");
        }
    }
    match version {
        4 | 5 => Ok(()),
        6 if approved == Some(6) => Ok(()),
        6 => bail!("SPEC v6 requires an approved independent observation contract"),
        _ => bail!("SPEC v{version} is replay-only"),
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub control_mode: String,
    pub data_origin: String,
    pub interface: String,
    pub additional_interfaces: Vec<String>,
    pub board_agent_url: String,
    pub board_id: u16,
    pub listen: String,
    pub grpc: String,
    pub telemetry: String,
    pub metrics: String,
    pub data_root: PathBuf,
    pub ring_slots: usize,
    pub rx_backend: String,
    pub kernel_ring_mb_per_worker: usize,
    pub gpu_batch: usize,
    /// Optional CPU pool for managed HTTP, Tokio, diagnostics and display.
    pub service_cpus: Vec<usize>,
    pub rx_cpus: Vec<usize>,
    pub rx_workers_per_cpu: usize,
    pub prepare_cpu: Option<usize>,
    pub prepared_batches: usize,
    pub pipeline_lag_ms: u64,
    pub packet_loss_policy: String,
    pub gpu_cpu: usize,
    pub gpu_device: i32,
    pub gpu_memory_mode: String,
    pub writer_cpu: usize,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            control_mode: "managed".into(),
            data_origin: "hardware".into(),
            interface: "enp1s0f0np0".into(),
            additional_interfaces: vec![],
            board_agent_url: "http://192.168.100.117:8010".into(),
            board_id: 1,
            listen: "127.0.0.1:50053".into(),
            grpc: "127.0.0.1:50051".into(),
            telemetry: "127.0.0.1:50052".into(),
            metrics: "127.0.0.1:9100".into(),
            data_root: "/var/lib/xengine".into(),
            ring_slots: 32768,
            rx_backend: "packet_mmap".into(),
            kernel_ring_mb_per_worker: 1024,
            gpu_batch: 512,
            service_cpus: Vec::new(),
            rx_cpus: (2..18).collect(),
            rx_workers_per_cpu: 1,
            prepare_cpu: None,
            prepared_batches: 8,
            pipeline_lag_ms: 250,
            packet_loss_policy: "strict".into(),
            gpu_cpu: 18,
            gpu_device: 0,
            gpu_memory_mode: "auto".into(),
            writer_cpu: 19,
        }
    }
}
#[derive(Default)]
pub struct Counters {
    pub packets: AtomicU64,
    pub consumed: AtomicU64,
    pub parse: AtomicU64,
    pub kernel_drops: AtomicU64,
    pub ring_drops: AtomicU64,
    /// Legacy sum of heterogeneous units, retained for API compatibility only.
    pub gaps: AtomicU64,
    pub process_started_unix_ms: AtomicU64,
    pub rx_missing_by_block: [AtomicU64; 16],
    pub kernel_packet_drops_by_block: [AtomicU64; 16],
    pub kernel_freeze_by_block: [AtomicU64; 16],
    pub missing_spectra: AtomicU64,
    pub resync_events: AtomicU64,
    pub alignment_discards: AtomicU64,
    pub startup_discards: AtomicU64,
    pub duplicates: AtomicU64,
    pub invalid_frames: AtomicU64,
    pub gpu_errors: AtomicU64,
    pub gpu_us: AtomicU64,
    pub last_sample0: AtomicU64,
    pub rows: AtomicU64,
    pub queue_high: AtomicU64,
    pub rx_sample0: AtomicU64,
}
impl Counters {
    pub fn value(&self) -> Value {
        json!({"integrity_schema":2,"process_started_unix_ms":self.process_started_unix_ms.load(Ordering::Relaxed).to_string(),
        "rx_missing_packets":self.rx_missing_by_block.iter().map(|v|v.load(Ordering::Relaxed)).sum::<u64>(),
        "rx_missing_packets_by_block":self.rx_missing_by_block.iter().map(|v|v.load(Ordering::Relaxed)).collect::<Vec<_>>(),
        "kernel_packet_drops":self.kernel_packet_drops_by_block.iter().map(|v|v.load(Ordering::Relaxed)).sum::<u64>(),
        "kernel_packet_drops_by_block":self.kernel_packet_drops_by_block.iter().map(|v|v.load(Ordering::Relaxed)).collect::<Vec<_>>(),
        "kernel_freeze_events":self.kernel_freeze_by_block.iter().map(|v|v.load(Ordering::Relaxed)).sum::<u64>(),
        "kernel_freeze_events_by_block":self.kernel_freeze_by_block.iter().map(|v|v.load(Ordering::Relaxed)).collect::<Vec<_>>(),
        "missing_spectra":self.missing_spectra.load(Ordering::Relaxed),"resync_events":self.resync_events.load(Ordering::Relaxed),
        "alignment_discarded_packets":self.alignment_discards.load(Ordering::Relaxed),"startup_alignment_discarded_packets":self.startup_discards.load(Ordering::Relaxed),
        "sequence_gaps_is_legacy_mixed_sum":true,"packets_received":self.packets.load(Ordering::Relaxed),"packets_consumed":self.consumed.load(Ordering::Relaxed),"parse_errors":self.parse.load(Ordering::Relaxed),"kernel_drops":self.kernel_drops.load(Ordering::Relaxed),"ring_drops":self.ring_drops.load(Ordering::Relaxed),"sequence_gaps":self.gaps.load(Ordering::Relaxed),"duplicates":self.duplicates.load(Ordering::Relaxed),"invalid_frames":self.invalid_frames.load(Ordering::Relaxed),"gpu_errors":self.gpu_errors.load(Ordering::Relaxed),"gpu_batch_us":self.gpu_us.load(Ordering::Relaxed),"last_sample0":self.last_sample0.load(Ordering::Relaxed).to_string(),"products":self.rows.load(Ordering::Relaxed),"ring_high_water":self.queue_high.load(Ordering::Relaxed),"rx_sample0":self.rx_sample0.load(Ordering::Relaxed).to_string(),"backlog_ms":self.rx_sample0.load(Ordering::Relaxed).saturating_sub(self.last_sample0.load(Ordering::Relaxed))as f64/320000.})
    }
}
pub(crate) struct View {
    pub rows: VecDeque<(u64, Arc<NativeProduct>)>,
    pub last_update: Instant,
    pub state: String,
    pub error: String,
    pub contract: Option<StreamContract>,
    pub grid: Option<Grid>,
    pub hardware: Value,
    pub source: Value,
    pub baseline: Option<(Arc<NativeProduct>, Value)>,
    pub baseline_source: Value,
    pub rate: u32,
    pub center_hz: f64,
    pub events: VecDeque<Value>,
    pub comparisons: std::collections::HashMap<String, u64>,
    pub last_drain: Value,
}
pub(crate) struct Engine {
    pub config: Config,
    pub counters: Arc<Counters>,
    pub view: RwLock<View>,
    pub recorder: Recorder,
    pub stop: Arc<AtomicBool>,
    pub running: AtomicBool,
    pub rx_stop: AtomicBool,
    pub last_rx_ms: AtomicU64,
    pub rings: Mutex<Vec<Arc<Ring>>>,
    pub reorder_tail: Mutex<Vec<Vec<Header>>>,
    pub managed: Mutex<managed::State>,
    pub managed_gate: tokio::sync::Mutex<()>,
    threads: Mutex<Vec<std::thread::JoinHandle<()>>>,
    pub agent_gate: tokio::sync::Mutex<()>,
    pub client: reqwest::Client,
    pub telemetry: TelemetryHub,
    pub metrics: Metrics,
}
impl Engine {
    pub(crate) fn new(config: Config) -> Result<Arc<Self>> {
        fs::create_dir_all(&config.data_root)?;
        let telemetry = TelemetryHub::new(0, "spark-426d".into(), (0..16).collect(), 4096, 8);
        telemetry.configure_data_time(32_000_000, 320_000_000);
        let metrics = Metrics::new()?;
        metrics.engine_state.set(1);
        metrics.logical_input_count.set(8);
        metrics.frequency_block_count.set(16);
        metrics.channels_per_block.set(256);
        let managed_state = if config.data_root.join("managed-state.json").exists() {
            serde_json::from_slice(&fs::read(config.data_root.join("managed-state.json"))?)?
        } else {
            managed::State::default()
        };
        let reconcile = config.control_mode == "managed"
            && (managed_state.prepared
                || managed_state
                    .operations
                    .values()
                    .any(|op| op.state == "pending"));
        let engine = Arc::new(Self {
            recorder: Recorder::new(config.data_root.join("measurements")),
            config,
            counters: Arc::new(Counters {
                process_started_unix_ms: AtomicU64::new(
                    std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)?
                        .as_millis() as u64,
                ),
                ..Default::default()
            }),
            view: RwLock::new(View {
                rows: VecDeque::new(),
                last_update: Instant::now() - Duration::from_secs(3600),
                state: if reconcile {
                    "reconciliation_required"
                } else {
                    "idle"
                }
                .into(),
                error: if reconcile {
                    "previous observation requires Hub stop/drain reconciliation".into()
                } else {
                    String::new()
                },
                contract: None,
                grid: None,
                hardware: Value::Null,
                source: Value::Null,
                baseline: None,
                baseline_source: Value::Null,
                rate: 320_000_000,
                center_hz: 200_000_000.,
                events: VecDeque::new(),
                comparisons: std::collections::HashMap::new(),
                last_drain: Value::Null,
            }),
            stop: Arc::new(AtomicBool::new(true)),
            running: AtomicBool::new(false),
            rx_stop: AtomicBool::new(true),
            last_rx_ms: AtomicU64::new(0),
            rings: Mutex::new(Vec::new()),
            reorder_tail: Mutex::new(vec![Vec::new(); 16]),
            managed: Mutex::new(managed_state),
            managed_gate: tokio::sync::Mutex::new(()),
            threads: Mutex::new(Vec::new()),
            agent_gate: tokio::sync::Mutex::new(()),
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(35))
                .build()?,
            telemetry,
            metrics,
        });
        if engine.config.control_mode == "managed" {
            engine.save_managed()?;
        }
        Ok(engine)
    }
    pub(crate) fn event(&self, mut v: Value) {
        if self.config.control_mode == "managed" {
            let owner = self.managed.lock();
            v["observation_id"] = json!(owner.observation_id);
            v["owner_generation"] = json!(owner.owner_generation.to_string());
            v["config_hash"] = json!(owner.contract.as_ref().map(|c| &c.config_hash));
        }
        let mut view = self.view.write();
        view.events.push_back(v.clone());
        while view.events.len() > 256 {
            view.events.pop_front();
        }
        drop(view);
        self.recorder.event(v);
    }
    fn integrity_event(&self, mut event: Value) {
        event["recorded_unix_ms"] = json!(std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |v| v.as_millis())
            .to_string());
        event["process_started_unix_ms"] = json!(self
            .counters
            .process_started_unix_ms
            .load(Ordering::Relaxed)
            .to_string());
        event["board_id"] = json!(self.config.board_id);
        tracing::warn!(event=%event,"data integrity event");
        self.event(event);
    }
    fn receive_integrity(
        &self,
        index: usize,
        socket: &PacketMmapRx,
        q: &mut Reorder,
        prior: &mut (u64, u64),
        ring: &Ring,
    ) -> Result<()> {
        let s = socket.statistics()?;
        self.counters
            .kernel_drops
            .fetch_add(s.drops + s.freeze_queue, Ordering::Relaxed);
        let missing = q.gaps - prior.0;
        let duplicates = q.duplicates - prior.1;
        self.counters.rx_missing_by_block[index].fetch_add(missing, Ordering::Relaxed);
        self.counters.kernel_packet_drops_by_block[index].fetch_add(s.drops, Ordering::Relaxed);
        self.counters.kernel_freeze_by_block[index].fetch_add(s.freeze_queue, Ordering::Relaxed);
        self.counters.gaps.fetch_add(missing, Ordering::Relaxed);
        self.counters
            .duplicates
            .fetch_add(duplicates, Ordering::Relaxed);
        if missing != 0 || duplicates != 0 || s.drops != 0 || s.freeze_queue != 0 {
            let span = q.take_gap_span();
            let gap_json = |g: SequenceGap| json!({"expected_sample0":g.expected_sample0.to_string(),"received_sample0":g.received_sample0.to_string(),"expected_seq_no":g.expected_seq_no,"received_seq_no":g.received_seq_no,"missing_packets":g.missing_packets,"correction_id":g.correction_id.to_string(),"model_tag":g.model_tag.to_string()});
            let event = json!({"type":"integrity_rx","block":index,"destination_port":4308+index,"rx_missing_packets_delta":missing,"duplicates_or_late_delta":duplicates,"kernel_packet_drops_delta":s.drops,"kernel_freeze_events_delta":s.freeze_queue,"first_gap":span.map(|(g,_)|gap_json(g)),"last_gap":span.map(|(_,g)|gap_json(g)),"counters":self.counters.value()});
            self.integrity_event(event);
        }
        *prior = (q.gaps, q.duplicates);
        self.counters
            .queue_high
            .fetch_max(ring.high_water.load(Ordering::Relaxed), Ordering::Relaxed);
        self.recorder.counters(self.counters.value());
        Ok(())
    }
    pub(crate) async fn agent(
        &self,
        method: &str,
        operation: &str,
        body: Option<Value>,
    ) -> Result<Value> {
        if self.config.control_mode == "managed" {
            bail!("managed X-engine never contacts Board Agent; use Hub source/readback control")
        }
        let _guard = self.agent_gate.lock().await;
        if method != "GET" && operation != "stop" && operation != "start" && self.recorder.formal()
        {
            bail!("formal capture locks F-engine parameters")
        }
        let url = format!("{}/api/v2/{}", self.config.board_agent_url, operation);
        let mut last = String::new();
        for attempt in 0..6 {
            let mut req = self.client.request(method.parse()?, &url);
            if operation == "configure" {
                req = req.timeout(Duration::from_secs(180));
            }
            if let Some(b) = &body {
                req = req.json(b)
            }
            let response = match req.send().await {
                Ok(r) => r,
                Err(e) => {
                    self.event(json!({"type":"agent_uncertain","method":method,"operation":operation,"error":e.to_string(),"request":body}));
                    if method != "GET" && operation == "correction" {
                        if let Some(request) = body.as_ref() {
                            if let Some(actual) = self.reconcile(request).await? {
                                return Ok(actual);
                            }
                        }
                    }
                    bail!("Agent transport outcome unknown; hardware reconciliation did not confirm this write: {e}")
                }
            };
            let status = response.status();
            let v: Value = response.json().await.context("Agent response JSON")?;
            if v.get("code").and_then(Value::as_str) == Some("HARDWARE_BUSY") {
                last = v.to_string();
                tokio::time::sleep(Duration::from_millis(
                    [100, 250, 500, 1000, 2000, 2000][attempt],
                ))
                .await;
                continue;
            }
            if !status.is_success() {
                bail!("Agent HTTP {}: {}", status, v)
            }
            let result = v.get("result").cloned().unwrap_or(v);
            if operation == "correction" {
                self.view.write().hardware = result.clone();
            }
            if operation == "status" {
                let mut view = self.view.write();
                if let Some(c) = result
                    .pointer("/profile/center_mhz")
                    .and_then(Value::as_f64)
                {
                    view.center_hz = c * 1e6
                }
                view.source = result.clone();
            }
            if method != "GET" {
                self.event(json!({"type":"agent_control","method":method,"operation":operation,"request":body,"readback":result}));
            }
            return Ok(result);
        }
        bail!("Agent hardware busy after bounded retry: {last}")
    }
    async fn reconcile(&self, request: &Value) -> Result<Option<Value>> {
        for _ in 0..4 {
            let response = self
                .client
                .get(format!("{}/api/v2/correction", self.config.board_agent_url))
                .timeout(Duration::from_secs(10))
                .send()
                .await;
            if let Ok(response) = response {
                if response.status().is_success() {
                    if let Ok(v) = response.json::<Value>().await {
                        let h = v.get("result").unwrap_or(&v).clone();
                        self.view.write().hardware = h.clone();
                        let rq = &h["requested"];
                        if h["valid"] == true
                            && rq["channels"] == request["channels"]
                            && rq["expected_correction_id"] == request["expected_correction_id"]
                        {
                            self.event(json!({"type":"agent_reconciled","readback":h}));
                            return Ok(Some(h));
                        }
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        Ok(None)
    }
    fn fault(&self, e: String) {
        tracing::error!(error=%e,counters=%self.counters.value(),"data plane fault");
        self.metrics.engine_state.set(5);
        self.stop.store(true, Ordering::Release);
        self.running.store(false, Ordering::Release);
        let mut v = self.view.write();
        v.state = "faulted".into();
        v.error = e.clone();
        drop(v);
        self.recorder.stop(&e);
        let _ = fs::write(
            self.config.data_root.join("failure.json"),
            json!({"error":e,"counters":self.counters.value()}).to_string(),
        );
    }
    fn publish(&self, row: NativeProduct) {
        self.publish_product(row, false);
    }
    fn publish_product(&self, mut row: NativeProduct, final_row: bool) {
        if self.config.control_mode == "managed" {
            let state = self.managed.lock();
            if state
                .contract
                .as_ref()
                .and_then(|c| c.tracking_plan.as_ref())
                .is_some_and(|p| !p.accepts(&row))
            {
                row.flags |= 256;
            }
        }
        if let Some(g) = self.view.read().grid {
            row.expected_frames = (row.sample0_end - g.epoch).div_ceil(g.stride)
                - (row.sample0_start - g.epoch).div_ceil(g.stride);
            if row.n_valid[0] + row.invalid_frames != row.expected_frames {
                row.flags |= 2;
            }
            if row.invalid_frames > 0 {
                row.flags |= 4;
            }
        }
        self.recorder.counters(self.counters.value());
        let row = Arc::new(row);
        let n = self.counters.rows.fetch_add(1, Ordering::Relaxed) + 1;
        if final_row {
            self.recorder.tail_row(row.clone());
        } else {
            self.recorder.row(row.clone());
        }
        let mut v = self.view.write();
        v.rows.push_back((n, row.clone()));
        while v.rows.len() > 600 {
            v.rows.pop_front();
        }
        v.last_update = Instant::now();
        if v.error.is_empty() {
            let valid = row.flags & !1 == 0
                && row.invalid_frames == 0
                && row.n_valid.iter().all(|&n| n > 0);
            v.state = if valid {
                "running"
            } else {
                "waiting_valid_data"
            }
            .into();
            self.metrics.engine_state.set(if valid { 3 } else { 2 });
        }
        drop(v);
        let pairs = xengine_core::current::pair_list();
        let cross: Vec<_> = pairs.into_iter().filter(|(a, b)| a != b).collect();
        let mut auto = vec![0f32; 8 * 4096];
        let mut re = vec![0f32; 28 * 4096];
        let mut im = re.clone();
        for bin in 0..4096 {
            for a in 0..8 {
                auto[a * 4096 + bin] = row.power(bin, a).unwrap_or(f64::NAN) as f32;
            }
            for (k, &(a, b)) in cross.iter().enumerate() {
                let (r, i) = row.mean(bin, a, b).unwrap_or((f64::NAN, f64::NAN));
                re[k * 4096 + bin] = r as f32;
                im[k * 4096 + bin] = i as f32;
            }
        }
        let (observation_id, owner_generation, config_hash) = {
            let owner = self.managed.lock();
            (
                owner.observation_id.clone(),
                owner.owner_generation.to_string(),
                owner
                    .contract
                    .as_ref()
                    .map(|c| c.config_hash.clone())
                    .unwrap_or_default(),
            )
        };
        self.telemetry.publish(TelemetryFrame {
            observation_id,
            owner_generation,
            config_hash,
            protocol_version: self
                .view
                .read()
                .contract
                .map_or(4, |c| u32::from(c.version)),
            model_reference_sample0: row.model.model_reference_sample0,
            model_valid_until_sample0: row.model.model_valid_until_sample0,
            source_epoch: row.model.source_epoch,
            source_model_id: row.model.source_model_id,
            correction_id: row.model.correction_id,
            model_tag: row.model.model_tag,
            effective_sample0: row.model.effective_sample0,
            configuration_crc32: row.model.configuration_crc32,
            sample_rate_hz: row.rate_hz,
            expected_frames: row.expected_frames,
            invalid_frames: row.invalid_frames,
            rank: 0,
            hostname: "spark-426d".into(),
            window_id: n,
            sample0_start: row.sample0_start,
            sample0_end: row.sample0_end,
            block_start: 0,
            block_count: 16,
            channel_count: 4096,
            input_count: 8,
            auto_power: auto,
            baselines: cross
                .iter()
                .map(|&(a, b)| Baseline {
                    input_i: a as u32,
                    input_j: b as u32,
                })
                .collect(),
            baseline_real: re,
            baseline_imag: im,
            valid_count: (0..8)
                .flat_map(|a| {
                    (0..4096).map({
                        let row = row.clone();
                        move |bin| {
                            row.n_valid[bin * 36 + xengine_core::current::pair_index(a, a)] as u32
                        }
                    })
                })
                .collect(),
            flags: vec![row.flags; 8 * 4096],
            ..Default::default()
        });
    }
    async fn start(self: &Arc<Self>) -> Result<()> {
        if self.running.load(Ordering::Acquire) {
            bail!("observation already running")
        }
        if self.recorder.active() {
            bail!("recording must finish before starting")
        }
        let rate = if self.config.control_mode == "managed" {
            let contract = self
                .managed
                .lock()
                .contract
                .clone()
                .ok_or_else(|| anyhow!("missing managed contract"))?;
            contract.validate(self.config.board_id)?;
            let mut v = self.view.write();
            v.source = contract.source.clone();
            v.hardware = contract.hardware.clone();
            v.center_hz = contract.center_hz;
            contract.sample_rate_hz
        } else {
            self.agent("POST", "stop", None).await?;
            let source = self.agent("GET", "status", None).await?;
            if !matches!(
                source["core_version"].as_str(),
                Some("0x00010038" | "0x00010039")
            ) {
                bail!("F-engine is not current core38/core39")
            }
            let h = self.agent("GET", "correction", None).await?;
            if h["board_id"].as_u64() != Some(u64::from(self.config.board_id)) {
                bail!("board identity mismatch")
            }
            let rate = h["sample_rate_msps"]
                .as_u64()
                .ok_or_else(|| anyhow!("missing sample rate"))? as u32
                * 1_000_000;
            if ![160_000_000, 320_000_000].contains(&rate) {
                bail!("unsupported sample rate")
            }
            rate
        };
        for t in self.threads.lock().drain(..) {
            let _ = t.join();
        }
        {
            let mut v = self.view.write();
            v.comparisons.clear();
            v.rows.clear();
            v.baseline = None;
            v.grid = None;
            v.contract = None;
            v.rate = rate;
            v.error.clear();
            v.state = "starting".into();
        }
        *self.reorder_tail.lock() = vec![Vec::new(); 16];
        self.counters.rx_sample0.store(0, Ordering::Relaxed);
        self.counters.last_sample0.store(0, Ordering::Relaxed);
        self.counters.queue_high.store(0, Ordering::Relaxed);
        self.rx_stop.store(false, Ordering::Release);
        self.stop.store(false, Ordering::Release);
        tracing::info!(board_id=self.config.board_id,rate_hz=rate,counters=%self.counters.value(),"observation initializing");
        let rings: Vec<_> = (0..16)
            .map(|_| Ring::new(self.config.ring_slots).map(Arc::new))
            .collect::<Result<_>>()?;
        *self.rings.lock() = rings.clone();
        let mut sockets = Vec::new();
        for _ in 0..16 {
            sockets.push(PacketMmapRx::open(
                &self.config.interface,
                PacketMmapOptions {
                    ring_bytes: self.config.kernel_ring_mb_per_worker * 1024 * 1024,
                    block_bytes: 4 * 1024 * 1024,
                    frame_bytes: 16384,
                    batch_size: 4096,
                    poll_timeout_ms: 4,
                },
                4308,
                16,
                0x5837,
                16,
            )?);
        }
        let (tx, rx) = bounded::<Result<()>>(17);
        let expected_protocol = if self.config.control_mode == "managed" {
            self.managed
                .lock()
                .contract
                .as_ref()
                .map(|c| c.protocol_version)
        } else {
            None
        };
        for (index, mut socket) in sockets.into_iter().enumerate() {
            let engine = self.clone();
            let ring = rings[index].clone();
            let ready = tx.clone();
            let t = std::thread::Builder::new()
                .name(format!("xengine-rx-{index}"))
                .spawn(move || {
                    let mut q = Reorder::default();
                    let result = (|| -> Result<()> {
                        net::pin(engine.config.rx_cpus[index])?;
                        ready.send(Ok(()))?;
                        let mut stats = Instant::now();
                        let mut prior = (0, 0);
                        while !engine.rx_stop.load(Ordering::Acquire)
                            && !engine.stop.load(Ordering::Acquire)
                        {
                            let mut received = false;
                            socket.receive_batch(|wire| {
                                let (src, dst, data) = udp_payload(wire)?;
                                let (h, p) = match Header::validate_datagram(data, src, dst) {
                                    Ok(v) => v,
                                    Err(e) => {
                                        engine.counters.parse.fetch_add(1, Ordering::Relaxed);
                                        bail!("invalid current SPEC: {e}")
                                    }
                                };
                                if usize::from(h.block_index) != index {
                                    return Ok(());
                                }
                                if h.board_id != engine.config.board_id
                                    || h.spec_sample_rate_hz != rate
                                {
                                    bail!("board/sample-rate identity changed")
                                };
                                validate_live_protocol(h.version, expected_protocol)?;
                                received = true;
                                engine.counters.packets.fetch_add(1, Ordering::Relaxed);
                                engine.metrics.accepted_packets.inc();
                                engine
                                    .counters
                                    .rx_sample0
                                    .fetch_max(h.sample0, Ordering::Relaxed);
                                if let Err(error) = q.push(
                                    h,
                                    p,
                                    &ring,
                                    if rate == 320_000_000 { 4096 } else { 8192 },
                                ) {
                                    if error.to_string().contains("bounded SPEC ring full") {
                                        engine.counters.ring_drops.fetch_add(1, Ordering::Relaxed);
                                    }
                                    return Err(error);
                                }
                                Ok(())
                            })?;
                            if received {
                                engine.last_rx_ms.store(
                                    std::time::SystemTime::now()
                                        .duration_since(std::time::UNIX_EPOCH)?
                                        .as_millis() as u64,
                                    Ordering::Relaxed,
                                );
                            }
                            q.expire(&ring, if rate == 320_000_000 { 4096 } else { 8192 })?;
                            if stats.elapsed() > Duration::from_millis(500) {
                                engine
                                    .receive_integrity(index, &socket, &mut q, &mut prior, &ring)?;
                                stats = Instant::now();
                            }
                        }
                        engine.receive_integrity(index, &socket, &mut q, &mut prior, &ring)?;
                        Ok(())
                    })();
                    engine.reorder_tail.lock()[index] = q.pending_headers();
                    if let Err(e) = result {
                        let _ = ready.try_send(Err(anyhow!(e.to_string())));
                        engine.fault(format!("RX{index}: {e:#}"));
                    }
                })?;
            self.threads.lock().push(t);
        }
        let engine = self.clone();
        let ready = tx.clone();
        let t = std::thread::Builder::new()
            .name("xengine-cuda".into())
            .spawn(move || {
                if let Err(e) = processor(&engine, &rings, rate, &ready) {
                    engine.counters.gpu_errors.fetch_add(1, Ordering::Relaxed);
                    let _ = ready.try_send(Err(anyhow!(e.to_string())));
                    engine.fault(format!("GPU pipeline: {e:#}"));
                }
            })?;
        self.threads.lock().push(t);
        for _ in 0..17 {
            rx.recv_timeout(Duration::from_secs(20))
                .context("receiver/GPU ready timeout")??;
        }
        self.running.store(true, Ordering::Release);
        if self.config.control_mode == "managed" {
            self.view.write().state = "prepared".into();
            return Ok(());
        }
        self.agent(
            "POST",
            "start",
            Some(json!({"expected_board_id":self.config.board_id})),
        )
        .await?;
        Ok(())
    }
    async fn halt(self: &Arc<Self>) -> Result<()> {
        self.drain(true).await
    }
    async fn drain(self: &Arc<Self>, requested: bool) -> Result<()> {
        let prior_error = self.view.read().error.clone();
        let recording_before = self.recorder.status();
        self.view.write().state = "draining".into();
        let mut errors = Vec::<String>::new();
        if self.config.control_mode != "managed" {
            if let Err(error) = self.agent("POST", "stop", None).await {
                errors.push(format!("F stop outcome unknown: {error:#}"));
            }
        }
        let deadline = Instant::now() + Duration::from_secs(10);
        // F flushes its pipeline on stop. Wait for bounded network silence,
        // freeze producers, then correlate every remaining common spectrum.
        if requested {
            loop {
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)?
                    .as_millis() as u64;
                if now.saturating_sub(self.last_rx_ms.load(Ordering::Relaxed)) >= 500 {
                    break;
                }
                if Instant::now() >= deadline {
                    errors.push("input did not become quiet before drain deadline".into());
                    self.recorder
                        .stop("drain failed: input did not become quiet");
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
        self.rx_stop.store(true, Ordering::Release);
        let producers: Vec<_> = {
            let mut handles = self.threads.lock();
            let n = handles.len().min(16);
            handles.drain(..n).collect()
        };
        let panicked = tokio::task::spawn_blocking(move || {
            producers
                .into_iter()
                .map(|t| usize::from(t.join().is_err()))
                .sum::<usize>()
        })
        .await?;
        if panicked != 0 {
            errors.push(format!("{panicked} receiver threads panicked"));
        }
        if requested && !self.stop.load(Ordering::Acquire) {
            loop {
                // After the producers joined, an empty block means no more
                // complete spectra exist. The GPU may finish its current batch.
                let common_tail_exhausted = {
                    let rings = self.rings.lock();
                    rings.is_empty() || rings.iter().any(|r| r.len() == 0)
                };
                if common_tail_exhausted {
                    break;
                }
                if Instant::now() >= deadline {
                    errors.push("complete spectra remained at consumer drain deadline".into());
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
        self.stop.store(true, Ordering::Release);
        let consumers: Vec<_> = self.threads.lock().drain(..).collect();
        let panicked = tokio::task::spawn_blocking(move || {
            consumers
                .into_iter()
                .map(|t| usize::from(t.join().is_err()))
                .sum::<usize>()
        })
        .await?;
        if panicked != 0 {
            errors.push(format!("{panicked} consumer threads panicked"));
        }
        let stride = if self.view.read().rate == 160_000_000 {
            8192
        } else {
            4096
        };
        let tail = drain::tail(&self.rings.lock(), &self.reorder_tail.lock(), stride);
        if tail["complete_unprocessed_spectra"].as_u64().unwrap_or(0) != 0 {
            errors.push(
                "complete spectra remain unprocessed; tail is not only a flushed suffix".into(),
            );
        }
        if self.reorder_tail.lock().iter().any(|q| !q.is_empty()) {
            errors.push("reorder queue did not settle before drain".into());
        }
        self.running.store(false, Ordering::Release);
        self.recorder.counters(self.counters.value());
        self.event(json!({"type":"drain_tail","classification":tail["classification"],
            "packets":tail["packets"],"incomplete_spectra":tail["incomplete_spectra"],"errors":errors}));
        if self.recorder.active() {
            self.recorder.stop(if errors.is_empty() {
                "operator stopped before requested recording window ended"
            } else {
                "drain execution failed before recording completed"
            });
        }
        let writer_deadline = Instant::now() + Duration::from_secs(30);
        while self.recorder.active() && Instant::now() < writer_deadline {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        if self.recorder.active() {
            errors.push("writer did not seal before drain deadline".into());
        }
        let recording_after = self.recorder.status();
        if recording_after["state"] == "failed" && recording_after["sealed"] != true {
            errors.push("writer failed before sealing its evidence".into());
        }
        let last_complete = self
            .view
            .read()
            .grid
            .map(|_| self.counters.last_sample0.load(Ordering::Relaxed));
        let owner = self.managed.lock().public();
        let (sample_rate, last_model) = {
            let view = self.view.read();
            (
                view.rate,
                view.rows.back().map(|(_, r)| web::identity(r.model)),
            )
        };
        let receipt = json!({"schema":1,"type":"drain_receipt","requested":requested,
            "observation_id":owner["observation_id"],"owner_generation":owner["owner_generation"],
            "config_hash":owner["contract"]["config_hash"],"board_id":self.config.board_id,
            "sample_rate_hz":sample_rate,"prior_stream_error":prior_error,
            "last_complete_sample0":last_complete.map(|n|n.to_string()),
            "common_end_sample0_exclusive":last_complete.and_then(|n|n.checked_add(stride)).map(|n|n.to_string()),
            "last_product_model":last_model,
            "tail":tail,"recording_before":recording_before,"recording_after":recording_after,
            "counters":self.counters.value(),"errors":errors,"resources_released":!self.recorder.active()});
        // Retain rings if persistence fails: never discard the only tail evidence.
        let summary = match drain::save(&self.config.data_root, &receipt) {
            Ok(summary) => summary,
            Err(error) => {
                self.fault(format!("cannot persist drain receipt: {error:#}"));
                return Err(error);
            }
        };
        self.view.write().last_drain = summary;
        self.rings.lock().clear();
        self.reorder_tail.lock().iter_mut().for_each(Vec::clear);
        self.view.write().state = if errors.is_empty() { "idle" } else { "faulted" }.into();
        self.metrics
            .engine_state
            .set(if errors.is_empty() { 1 } else { 5 });
        self.view.write().error = errors.join("; ");
        if !errors.is_empty() {
            bail!("{}", errors.join("; "))
        }
        Ok(())
    }
}
struct Hooks(Arc<Engine>);
#[async_trait]
impl LifecycleHooks for Hooks {
    async fn start(&self, request: &StartObservationRequest) -> Result<()> {
        if self.0.config.control_mode == "managed" {
            bail!("managed mode requires owned /api/managed control; unowned gRPC writes are rejected")
        }
        if request.epoch_sample0.is_some()
            || request.integration_frames != 1
            || request.frequency_average != 1
            || ![4096, 8192].contains(&request.sample0_stride_raw)
            || request.pfb_coefficient_id != "current-pfb8"
        {
            bail!("unsupported current integration/frequency/epoch/PFB contract")
        }
        if request.active_board_ids != vec![u32::from(self.0.config.board_id)]
            || request.input_map.len() != 8
            || request.input_map.iter().enumerate().any(|(n, m)| {
                m.global_input != n as u32
                    || m.board_input != n as u32
                    || m.board_id != u32::from(self.0.config.board_id)
            })
            || !request.phase_table_path.is_empty()
        {
            bail!(
                "current deployment requires the exact eight-lane board map and no GPU phase table"
            );
        }
        if request.delay_model_version != "fengine-current"
            || request.phase_model_version != "fengine-current"
        {
            bail!("unsupported delay/phase model: corrections must execute in F-engine")
        }
        let hardware = self.0.agent("GET", "correction", None).await?;
        let expected_stride = match hardware["sample_rate_msps"].as_u64() {
            Some(320) => 4096,
            Some(160) => 8192,
            _ => bail!("unsupported F sample rate"),
        };
        if request.sample0_stride_raw != expected_stride {
            bail!("requested sample stride differs from F hardware")
        }
        let result = self.0.start().await;
        if let Err(e) = &result {
            self.0.fault(format!("start: {e:#}"));
        }
        result
    }
    async fn stop(&self, _: &str, drain: bool) -> Result<()> {
        if self.0.config.control_mode == "managed" {
            bail!("managed mode requires owned /api/managed control")
        }
        self.0.drain(drain).await
    }
    fn runtime_status(&self) -> RuntimeStatus {
        let v = self.0.view.read();
        RuntimeStatus {
            engine_state: Some(match v.state.as_str() {
                "running" => xengine_control::proto::EngineState::Running,
                "starting" | "prepared" | "waiting_valid_data" => {
                    xengine_control::proto::EngineState::Starting
                }
                "faulted" => xengine_control::proto::EngineState::Faulted,
                _ => xengine_control::proto::EngineState::Idle,
            }),
            runtime_error: v.error.clone(),
            accepted_packets: Some(self.0.counters.packets.load(Ordering::Relaxed)),
            completed_integrations: Some(self.0.counters.rows.load(Ordering::Relaxed) / 10),
            logical_input_count: 8,
            owned_blocks: (0..16).collect(),
            channels_per_block: 256,
            stream_contract_json: v
                .contract
                .map(|c| serde_json::to_string(&c).unwrap())
                .unwrap_or_default(),
            locked_epoch_sample0: v.grid.map(|g| g.epoch),
            sync_generation: v.contract.map_or(0, |c| c.sync_generation),
        }
    }
}

fn validate_frame(headers: &[Header], contract: xengine_protocol::StreamContract) -> Result<()> {
    if headers.len() != 16 {
        bail!("a spectrum requires all sixteen blocks")
    }
    let h = headers[0];
    for (index, hh) in headers.iter().enumerate() {
        if usize::from(hh.block_index) != index
            || hh.sample0 != h.sample0
            || hh.board_id != h.board_id
        {
            bail!("sixteen-block input/time map mismatch")
        }
        if hh.contract() != contract {
            bail!("stream contract changed")
        }
        if hh.correction_identity() != h.correction_identity() {
            bail!("sixteen blocks have mixed correction identities")
        }
        if hh.frame_id.wrapping_sub(u64::from(hh.block_index)) != h.frame_id {
            bail!("sixteen blocks do not form a common frame")
        }
    }
    Ok(())
}

fn processor(
    e: &Arc<Engine>,
    rings: &[Arc<Ring>],
    rate: u32,
    ready: &crossbeam_channel::Sender<Result<()>>,
) -> Result<()> {
    net::pin(e.config.gpu_cpu)?;
    xengine_gpu::memory_info(e.config.gpu_device)?;
    let max = e.config.gpu_batch;
    let mut gpu = GpuCorrelator::new(max, 4096, 8)?;
    let mut input = PinnedHostBuffer::<i16>::zeroed(max * 4096 * 16)?;
    let valid = vec![1u8; max * 8];
    let mapped = rings
        .iter()
        .map(|r| r.map_gpu())
        .collect::<Result<Vec<_>>>()?;
    ready.send(Ok(()))?;
    let stride = if rate == 320_000_000 { 4096 } else { 8192 };
    let mut grid = None;
    let mut expected = None;
    let mut contract = None;
    let mut row: Option<NativeProduct> = None;
    let mut verified = false;
    let mut resync_active = false;
    let mut resync_discarded = 0u64;
    while !e.stop.load(Ordering::Acquire) {
        if rings.iter().any(|r| r.len() == 0) {
            std::thread::sleep(Duration::from_micros(100));
            continue;
        }
        let headers: Vec<_> = rings.iter().map(|r| r.header(0).unwrap()).collect();
        let samples: [u64; 16] = std::array::from_fn(|b| headers[b].sample0);
        let alignment = integrity::alignment(&samples, expected, stride)?;
        if alignment.discard_mask != 0 {
            let discarded = u64::from(alignment.discard_mask.count_ones());
            if expected.is_some() {
                e.counters.gaps.fetch_add(1, Ordering::Relaxed); // legacy unit: alignment iterations
                e.counters
                    .alignment_discards
                    .fetch_add(discarded, Ordering::Relaxed);
                resync_discarded += discarded;
                if !resync_active {
                    e.counters.resync_events.fetch_add(1, Ordering::Relaxed);
                    let event = json!({"type":"integrity_resync_begin","expected_sample0":expected.map(|s|s.to_string()),"heads":samples.map(|s|s.to_string()),"discard_mask":alignment.discard_mask,"model":headers[0].correction_id.to_string()});

                    e.integrity_event(event);
                }
                resync_active = true;
                if e.recorder.formal() {
                    e.recorder.stop("incomplete sixteen-block spectrum")
                }
            } else {
                e.counters
                    .startup_discards
                    .fetch_add(discarded, Ordering::Relaxed);
            }
            for (b, r) in rings.iter().enumerate() {
                if alignment.discard_mask & (1 << b) != 0 {
                    r.advance(1)
                }
            }
            continue;
        }
        let h = headers[0];
        if alignment.missing_spectra != 0 {
            e.counters
                .gaps
                .fetch_add(alignment.missing_spectra, Ordering::Relaxed); // legacy unit: spectra
            e.counters
                .missing_spectra
                .fetch_add(alignment.missing_spectra, Ordering::Relaxed);
            let event = json!({"type":"integrity_spectrum_gap","expected_sample0":expected.map(|s|s.to_string()),"received_sample0":h.sample0.to_string(),"missing_spectra":alignment.missing_spectra,"model":h.correction_id.to_string(),"model_tag":h.model_tag.to_string(),"discarded_alignment_packets":resync_discarded});

            e.integrity_event(event);
            if e.recorder.formal() {
                e.recorder.stop("sample0 gap")
            }
        }
        if resync_active {
            let event = json!({"type":"integrity_resync_end","resumed_sample0":h.sample0.to_string(),"discarded_alignment_packets":resync_discarded});

            e.integrity_event(event);
        }
        resync_active = false;
        resync_discarded = 0;
        let g = *grid.get_or_insert_with(|| Grid::new(h.sample0, rate).unwrap());
        if contract.is_none() {
            if h.fft_shift != 0x0556 {
                bail!("unexpected current FFT scaling schedule")
            }
            contract = Some(h.contract());
            tracing::info!(epoch_sample0=%g.epoch,raw_stride=stride,correction_id=%h.correction_id,model_tag=%h.model_tag,"spectrum grid locked");
            let mut v = e.view.write();
            v.grid = Some(g);
            v.contract = contract;
        }
        validate_frame(&headers, contract.unwrap())?;
        let bucket = g.bucket(h.sample0).map_err(anyhow::Error::msg)?;
        let id = h.correction_identity();
        let change = row
            .as_ref()
            .is_some_and(|r| r.bucket != bucket || r.model != id);
        if change {
            let mut old = row.take().unwrap();
            if old.sample0_end > h.sample0 {
                old.sample0_end = h.sample0;
                old.expected_frames = (old.sample0_end - g.epoch).div_ceil(stride)
                    - (old.sample0_start - g.epoch).div_ceil(stride);
                old.flags |= 1;
            }
            e.publish(old);
        }
        if row.is_none() {
            let mut r = NativeProduct::new(g, bucket, rate, e.config.board_id, id);
            if h.sample0 > g.epoch + (bucket * BUCKET_TICKS).div_ceil(stride) * stride {
                r.sample0_start = h.sample0;
                r.expected_frames = (r.sample0_end - g.epoch).div_ceil(stride)
                    - (r.sample0_start - g.epoch).div_ceil(stride);
                r.flags |= 1;
            }
            row = Some(r);
        }
        if headers.iter().any(|h| !h.correction_valid()) {
            row.as_mut().unwrap().invalid_frames += 1;
            row.as_mut().unwrap().invalid_correction_flags |= headers.iter().fold(0, |flags, h| {
                flags
                    | if h.correction_flags == 0 {
                        128
                    } else if h.version >= 6
                        && !h
                            .independent
                            .valid(h.sample0, h.source_epoch, h.source_model_id)
                    {
                        h.correction_flags | xengine_protocol::TIME_INVALID
                    } else if h.version >= 5 && h.sample0 >= h.model_valid_until_sample0 {
                        h.correction_flags | xengine_protocol::MODEL_EXPIRED
                    } else if h.version >= 5 && h.sample0 < h.model_reference_sample0 {
                        h.correction_flags | xengine_protocol::TIME_INVALID
                    } else {
                        h.correction_flags
                    }
            });
            e.counters.invalid_frames.fetch_add(1, Ordering::Relaxed);
            e.counters.consumed.fetch_add(16, Ordering::Relaxed);
            for r in rings {
                r.advance(1)
            }
            expected = Some(h.sample0 + stride);
            e.counters.last_sample0.store(h.sample0, Ordering::Relaxed);
            continue;
        }
        let limit = rings
            .iter()
            .map(|r| r.len() as usize)
            .min()
            .unwrap()
            .min(max);
        let mut count = 0;
        for t in 0..limit {
            let mut good = true;
            for (block, r) in rings.iter().enumerate() {
                let hh = r.header(t).unwrap();
                if hh.sample0 != h.sample0 + t as u64 * stride
                    || hh.correction_identity() != id
                    || !hh.correction_valid()
                    || hh.contract() != h.contract()
                    || g.bucket(hh.sample0).ok() != Some(bucket)
                {
                    good = false;
                    break;
                }
                if hh.frame_id - u64::from(hh.block_index) != h.frame_id + t as u64 * 16 {
                    bail!("frame mismatch inside batch")
                }
                if !verified && t < 32 {
                    r.copy(
                        t,
                        &mut input.as_mut_slice()
                            [(t * 4096 + block * 256) * 16..(t * 4096 + (block + 1) * 256) * 16],
                    );
                }
            }
            if !good {
                break;
            }
            count += 1;
        }
        if count == 0 {
            bail!("cannot form a valid GPU batch")
        }
        if !verified {
            let n = count.min(32);
            let mut acc = xengine_core::correlator::ReferenceAccumulator::with_input_map(
                4096,
                8,
                (0..8)
                    .map(|lane| xengine_core::correlator::PhysicalInput {
                        board_slot: 0,
                        lane,
                    })
                    .collect(),
            );
            let (values, counts) = gpu.correlate(
                &input.as_mut_slice()[..n * 4096 * 16],
                &valid[..n * 8],
                None,
                n,
            )?;
            // Independent exact oracle, all 4096 bins and 36 products.
            let pairs = xengine_core::current::pair_list();
            for bin in 0..4096 {
                for (k, &(a, b)) in pairs.iter().enumerate() {
                    let (mut re, mut im) = (0i64, 0i64);
                    for t in 0..n {
                        let v = &input.as_mut_slice()[(t * 4096 + bin) * 16..][..16];
                        let (ar, ai, br, bi) = (
                            i64::from(v[a * 2]),
                            i64::from(v[a * 2 + 1]),
                            i64::from(v[b * 2]),
                            i64::from(v[b * 2 + 1]),
                        );
                        re += ar * br + ai * bi;
                        im += ai * br - ar * bi;
                    }
                    let c = bin * 36 + k;
                    if values[c * 2] != re as f64
                        || values[c * 2 + 1] != im as f64
                        || counts[c] != n as u64
                    {
                        bail!("first real frame GPU/CPU oracle mismatch at bin {bin} pair {a},{b}")
                    }
                }
            }
            let views: [xengine_gpu::SpecRingView; 16] = rings
                .iter()
                .zip(&mapped)
                .map(|(r, m)| r.gpu_view(m))
                .collect::<Vec<_>>()
                .try_into()
                .unwrap();
            let mapped_values = unsafe { gpu.correlate_spec_rings(&views, n)? };
            if mapped_values.0 != values || mapped_values.1 != counts {
                bail!("mapped real ring GPU/CPU oracle mismatch")
            }
            acc.valid_count.clear();
            verified = true;
            e.event(json!({"type":"real_gpu_cpu_oracle","frames":n,"bins":4096,"products":36,"status":"PASS"}));
        }
        let start = Instant::now();
        let views: [xengine_gpu::SpecRingView; 16] = rings
            .iter()
            .zip(&mapped)
            .map(|(r, m)| r.gpu_view(m))
            .collect::<Vec<_>>()
            .try_into()
            .unwrap();
        let (values, counts) = unsafe { gpu.correlate_spec_rings(&views, count)? };
        e.counters
            .gpu_us
            .store(start.elapsed().as_micros() as u64, Ordering::Relaxed);
        e.metrics.gpu_batches.inc();
        e.metrics
            .gpu_batch_latency_us
            .set(start.elapsed().as_micros() as i64);
        row.as_mut()
            .unwrap()
            .add_gpu(
                &values,
                &counts,
                h.sample0,
                h.sample0 + (count as u64 - 1) * stride,
            )
            .map_err(anyhow::Error::msg)?;
        for r in rings {
            r.advance(count)
        }
        e.counters
            .consumed
            .fetch_add(count as u64 * 16, Ordering::Relaxed);
        expected = Some(h.sample0 + count as u64 * stride);
        e.counters
            .last_sample0
            .store(h.sample0 + (count as u64 - 1) * stride, Ordering::Relaxed);
    }
    if let Some(mut r) = row {
        if let Some(g) = grid {
            let next = expected.unwrap_or(r.sample0_start);
            drain::finish_row(&mut r, g, next);
        }
        e.publish_product(r, true);
    }
    Ok(())
}

/// Parse the Hub wire body using production contract/approval types, without
/// starting a receiver or treating offline evidence as hardware qualification.
pub fn validate_node_preparation(path: &Path) -> Result<()> {
    let value: Value = serde_json::from_slice(&fs::read(path)?)?;
    let c: xengine_config::node::Contract = serde_json::from_value(value["contract"].clone())?;
    let approvals: Vec<xengine_core::approvals::Approval> =
        serde_json::from_value(value["approvals"].clone())?;
    c.validate_live()?;
    xengine_core::approvals::validate_all(&c, &approvals)?;
    anyhow::ensure!(
        c.science["interface"]
            .as_str()
            .is_some_and(|s| !s.is_empty())
            && c.science["gpu_device"].as_u64().is_some()
            && c.science["receiver_session_id"]
                .as_str()
                .is_some_and(|s| !s.is_empty()),
        "node placement and receiver identity required"
    );
    println!(
        "{}",
        json!({"status":"PASS","scope":"offline_prepare_contract","node_id":c.node_id,"observation_id":c.observation_id,"boards":c.boards.len(),"inputs":c.inputs.len(),"routes":c.routes.len(),"selected_blocks":c.selected_blocks,"owned_bins":c.bins().len(),"approvals":approvals.len(),"data_origin":c.data_origin,"time_kind":c.time_kind,"capture_started":false,"gpu_verified":false})
    );
    Ok(())
}

/// Set the service affinity before Tokio creates any workers.
pub fn run(path: &Path, validate: bool) -> Result<()> {
    node_v3::run(path, validate)
}

#[allow(dead_code)]
async fn legacy_run(path: &Path, validate: bool) -> Result<()> {
    let config: Config = serde_yaml::from_slice(&fs::read(path)?)?;
    if !matches!(config.control_mode.as_str(), "standalone" | "managed")
        || config.rx_cpus.len() != 16
        || config.gpu_batch == 0
        || config.gpu_batch > 512
        || config.ring_slots < 1024
    {
        bail!("invalid current receive geometry")
    };
    for address in [&config.grpc, &config.telemetry] {
        if !address.parse::<std::net::SocketAddr>()?.ip().is_loopback() {
            bail!("gRPC and telemetry must listen on loopback")
        }
    }
    if config.control_mode == "managed"
        && !config
            .listen
            .parse::<std::net::SocketAddr>()?
            .ip()
            .is_loopback()
    {
        bail!("managed control must listen on loopback")
    }
    if validate {
        println!("valid current v4/v5 eight-input configuration; no capture or hardware writes");
        return Ok(());
    }
    let engine = Engine::new(config.clone())?;
    let control = xengine_control::ControlService::new(Arc::new(Hooks(engine.clone())));
    let mut servers = tokio::task::JoinSet::new();
    servers.spawn(xengine_control::serve_grpc(config.grpc.parse()?, control));
    servers.spawn(xengine_control::telemetry::serve(
        config.telemetry.parse()?,
        engine.telemetry.clone(),
    ));
    servers.spawn(xengine_control::serve_metrics(
        config.metrics.parse()?,
        engine.metrics.clone(),
    ));
    servers.spawn(web::serve(engine.clone()));
    let watching = engine.clone();
    let watchdog = tokio::spawn(async move {
        loop {
            let age = watching.view.read().last_update.elapsed();
            watching
                .recorder
                .check_data_timeout(age, Duration::from_secs(3));
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    });
    let polling = engine.clone();
    let poller = tokio::spawn(async move {
        loop {
            if polling.config.control_mode == "managed" {
                tokio::time::sleep(Duration::from_secs(3)).await;
                continue;
            }
            match polling.agent("GET", "status", None).await {
                Ok(source) => {
                    if let Some(hardware) = source.get("correction").filter(|h| h.is_object()) {
                        polling.view.write().hardware = hardware.clone();
                        polling.recorder.hardware(source.clone(), hardware.clone());
                    } else if polling.recorder.formal() {
                        polling
                            .recorder
                            .stop("missing formal hardware identity readback");
                    }
                }
                Err(_) if polling.recorder.formal() => polling
                    .recorder
                    .stop("formal capture lost hardware readback"),
                _ => {}
            }
            tokio::time::sleep(Duration::from_secs(3)).await;
        }
    });
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let outcome: Result<()> = tokio::select! {
        result = servers.join_next() => match result {
            Some(Ok(Err(e))) => Err(e.context("control/telemetry server failed")),
            other => Err(anyhow!("control/telemetry server ended unexpectedly: {other:?}"))
        },
        _ = term.recv() => Ok(()),
        _ = tokio::signal::ctrl_c() => Ok(()),
    };
    poller.abort();
    watchdog.abort();
    if let Err(e) = &outcome {
        engine.fault(format!("service: {e:#}"));
    }
    // Allow the writer to seal already accepted products before systemd exits.
    engine.recorder.stop("service shutdown");
    let halt_result = engine.halt().await;
    let deadline = Instant::now() + Duration::from_secs(30);
    while engine.recorder.active() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    servers.abort_all();
    outcome?;
    halt_result?;
    if engine.recorder.active() {
        bail!("writer did not drain during service shutdown")
    }
    Ok(())
}

/// Full-band GPU gate, independent of network and hardware control.
pub fn gpu_check() -> Result<()> {
    node_v3::gpu_check()
}

#[allow(dead_code)]
fn legacy_gpu_check() -> Result<()> {
    xengine_gpu::memory_info(0)?;
    let n = 512;
    let mut gpu = GpuCorrelator::new(n, 4096, 8)?;
    let mut iq = PinnedHostBuffer::<i16>::zeroed(n * 4096 * 16)?;
    for (t, frame) in iq.as_mut_slice().chunks_exact_mut(4096 * 16).enumerate() {
        for (bin, values) in frame.chunks_exact_mut(16).enumerate() {
            for (a, v) in values.iter_mut().enumerate() {
                *v = if t % 7 == 0 {
                    -32768
                } else {
                    ((t * 79 + bin * 43 + a * 1949) % 65536) as u16 as i16
                };
            }
        }
    }
    let mut valid = vec![1u8; n * 8];
    valid[3 * 8 + 2] = 0;
    valid[7 * 8 + 6] = 0;
    let check = 33;
    let (vis, counts) = gpu.correlate(
        &iq.as_mut_slice()[..check * 4096 * 16],
        &valid[..check * 8],
        None,
        check,
    )?;
    for bin in 0..4096 {
        for (k, (a, b)) in xengine_core::current::pair_list().into_iter().enumerate() {
            let (mut re, mut im, mut count) = (0i64, 0i64, 0u64);
            for t in 0..check {
                if valid[t * 8 + a] == 0 || valid[t * 8 + b] == 0 {
                    continue;
                }
                let v = &iq.as_mut_slice()[(t * 4096 + bin) * 16..][..16];
                let (ar, ai, br, bi) = (
                    i64::from(v[a * 2]),
                    i64::from(v[a * 2 + 1]),
                    i64::from(v[b * 2]),
                    i64::from(v[b * 2 + 1]),
                );
                re += ar * br + ai * bi;
                im += ai * br - ar * bi;
                count += 1;
            }
            let k = bin * 36 + k;
            if vis[k * 2] != re as f64 || vis[k * 2 + 1] != im as f64 || counts[k] != count {
                bail!("full-band exact GPU oracle mismatch at cell {k}")
            }
        }
    }
    let start = Instant::now();
    let mut spectra = 0u64;
    while start.elapsed() < Duration::from_secs(3) {
        gpu.correlate(iq.as_mut_slice(), &valid, None, n)?;
        spectra += n as u64;
    }
    let speed = spectra as f64 / start.elapsed().as_secs_f64();
    // Exercise wrap, nonzero payload offset and all sixteen block addresses.
    let rings = (0..16)
        .map(|_| Ring::new(520))
        .collect::<Result<Vec<_>>>()?;
    for (block, ring) in rings.iter().enumerate() {
        ring.producer.store(515, Ordering::Relaxed);
        ring.consumer.store(515, Ordering::Relaxed);
        for t in 0..n {
            let values = &iq.as_mut_slice()
                [(t * 4096 + block * 256) * 16..(t * 4096 + (block + 1) * 256) * 16];
            let bytes = unsafe { std::slice::from_raw_parts(values.as_ptr().cast::<u8>(), 8192) };
            ring.push(
                Header::new_with_sample_rate(1, block as u16, t as u64, 320000000).unwrap(),
                bytes,
            )?;
        }
    }
    let mapped = rings
        .iter()
        .map(|r| r.map_gpu())
        .collect::<Result<Vec<_>>>()?;
    let views: [xengine_gpu::SpecRingView; 16] = rings
        .iter()
        .zip(&mapped)
        .map(|(r, m)| r.gpu_view(m))
        .collect::<Vec<_>>()
        .try_into()
        .unwrap();
    let expected = gpu.correlate(
        &iq.as_mut_slice()[..check * 4096 * 16],
        &vec![1; check * 8],
        None,
        check,
    )?;
    let actual = unsafe { gpu.correlate_spec_rings(&views, check)? };
    if expected != actual {
        bail!("mapped/wrapped ring integer oracle mismatch")
    }
    let start = Instant::now();
    let mut processed = 0u64;
    while start.elapsed() < Duration::from_secs(3) {
        unsafe { gpu.correlate_spec_rings(&views, n)? };
        processed += n as u64;
    }
    let mapped_speed = processed as f64 / start.elapsed().as_secs_f64();
    let result = json!({"status":if speed.min(mapped_speed)>=93750.{"PASS"}else{"FAIL"},"oracle":{"frames":check,"bins":4096,"products":36,"scalar_values":4096*36*2,"mismatches":0,"mapped_ring_wrap_and_offsets":"PASS"},"full_spectra_per_second":speed,"realtime_multiple":speed/78125.,"mapped_full_spectra_per_second":mapped_speed,"mapped_realtime_multiple":mapped_speed/78125.,"required_multiple":1.2});
    println!("{}", result);
    if speed.min(mapped_speed) < 93750. {
        bail!("GPU offline throughput is below 1.2x realtime")
    }
    Ok(())
}

pub fn review(path: &Path) -> Result<()> {
    let result = review::run(path)?;
    let text = serde_json::to_vec_pretty(&result)?;
    fs::write(path.join("review.json"), &text)?;
    println!("{}", String::from_utf8(text)?);
    Ok(())
}

#[cfg(test)]
mod integrity_tests {
    use super::*;

    #[test]
    fn managed_v6_datagram_reaches_live_ring() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../xengine-protocol/tests/data/spec_v6_external.json"
        ))
        .unwrap();
        let header_bytes: Vec<u8> = fixture["words_hex"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|word| {
                u64::from_str_radix(word.as_str().unwrap(), 16)
                    .unwrap()
                    .to_le_bytes()
            })
            .collect();
        let mut datagram = header_bytes;
        datagram.extend(vec![0x5a; xengine_protocol::PAYLOAD_BYTES]);
        let (header, payload) = Header::validate_datagram(
            &datagram,
            xengine_protocol::SOURCE_BASE_PORT,
            xengine_protocol::BASE_PORT,
        )
        .unwrap();
        validate_live_protocol(header.version, Some(6)).unwrap();
        assert!(header.correction_valid());
        let ring = Ring::new(2).unwrap();
        Reorder::default()
            .push(header, payload, &ring, 4096)
            .unwrap();
        let received = ring.header(0).unwrap();
        assert_eq!(received, header);
        assert_eq!(received.independent.receive_session_id, (1 << 63) + 99);
        assert_eq!(ring.len(), 1);
        assert!(validate_live_protocol(6, Some(5)).is_err());
        assert!(validate_live_protocol(6, None).is_err());
        assert!(validate_live_protocol(5, Some(6)).is_err());
        for version in [2, 3] {
            assert!(validate_live_protocol(version, Some(version)).is_err());
        }
        for version in [4, 5] {
            validate_live_protocol(version, None).unwrap();
            validate_live_protocol(version, Some(version)).unwrap();
        }
    }

    #[test]
    fn packet_frame_and_kernel_event_units_remain_separate_in_api() {
        let c = Counters::default();
        c.rx_missing_by_block[3].store(2, Ordering::Relaxed);
        c.kernel_packet_drops_by_block[7].store(5, Ordering::Relaxed);
        c.kernel_freeze_by_block[7].store(1, Ordering::Relaxed);
        c.missing_spectra.store(1, Ordering::Relaxed);
        c.alignment_discards.store(15, Ordering::Relaxed);
        c.resync_events.store(1, Ordering::Relaxed);
        c.gaps.store(99, Ordering::Relaxed);
        let v = c.value();
        assert_eq!(v["rx_missing_packets"], 2);
        assert_eq!(v["rx_missing_packets_by_block"][3], 2);
        assert_eq!(v["kernel_packet_drops"], 5);
        assert_eq!(v["kernel_freeze_events"], 1);
        assert_eq!(v["missing_spectra"], 1);
        assert_eq!(v["alignment_discarded_packets"], 15);
        assert_eq!(v["sequence_gaps"], 99);
        assert_eq!(v["sequence_gaps_is_legacy_mixed_sum"], true);
        assert_eq!(v["integrity_schema"], 2);
    }
    #[test]
    fn all_blocks_freeze_sample_mapping_model_and_sync_identity() {
        for rate in [160000000, 320000000] {
            let mut headers = (0..16)
                .map(|b| {
                    let mut h = Header::new_with_sample_rate(1, b, 29, rate).unwrap();
                    h.sample0 += 3416;
                    h
                })
                .collect::<Vec<_>>();
            let contract = headers[0].contract();
            validate_frame(&headers, contract).unwrap();
            let original = headers[7];
            headers[7].model_tag = 99;
            assert!(validate_frame(&headers, contract).is_err());
            headers[7] = original;
            headers[7].sample0 += 1;
            assert!(validate_frame(&headers, contract).is_err());
            headers[7] = original;
            headers[7].sync_generation += 1;
            assert!(validate_frame(&headers, contract).is_err());
        }
    }
}

pub use node_v3::reconcile_offline_stop;
