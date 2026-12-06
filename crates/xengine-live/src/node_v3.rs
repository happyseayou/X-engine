//! Current Hub-owned node runtime. A receiver owns one GPU; recording owns only
//! a bounded writer queue. Control receipts are durable before actions execute.
use crate::Config;

fn receive_ingresses(c: &Contract, config: &Config) -> Result<Vec<(String, BTreeSet<u16>)>> {
    let mut remaining: BTreeSet<u16> = c.boards.iter().map(|b| b.board_id).collect();
    let mut seen = BTreeSet::from([config.interface.clone()]);
    let mut extra = Vec::new();
    if let Some(rows) = c
        .science
        .get("additional_ingresses")
        .and_then(Value::as_array)
    {
        for row in rows {
            let interface = row["interface"]
                .as_str()
                .context("ingress interface")?
                .to_owned();
            ensure!(
                config.additional_interfaces.contains(&interface) && seen.insert(interface.clone()),
                "unapproved or duplicate ingress interface"
            );
            let destination: Ipv4Addr = row["destination_ip"].as_str().context("ingress destination")?.parse()?;
            let mut boards = BTreeSet::new();
            for board in row["boards"].as_array().context("ingress boards")? {
                let board = u16::try_from(board.as_u64().context("ingress board ID")?)?;
                ensure!(
                    remaining.remove(&board) && boards.insert(board),
                    "unknown or duplicate ingress board"
                );
                ensure!(c.routes.iter().filter(|r| r.board_id == board && r.node_id == c.node_id).all(|r| r.destination_ip == destination), "ingress destination differs from approved routes");
            }
            ensure!(!boards.is_empty(), "empty ingress board assignment");
            extra.push((interface, boards));
        }
    } else {
        ensure!(
            c.science
                .get("additional_ingresses")
                .is_none_or(Value::is_null),
            "ingresses must be an array"
        );
    }
    let mut out = vec![(config.interface.clone(), remaining)];
    out.extend(extra);
    Ok(out)
}
use anyhow::{anyhow, bail, ensure, Context, Result};
use axum::{
    extract::{Path as UrlPath, Query, State},
    http::StatusCode,
    routing::{get, post},
    Json, Router,
};
use crossbeam_channel::{bounded, Receiver, Sender};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::Write,
    net::Ipv4Addr,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    thread,
    time::{Duration, Instant},
};
use xengine_config::node::{decimal, Contract};
use xengine_core::{
    approvals::{self, Approval},
    node::Assembler,
};
use xengine_gpu::GpuCorrelator;
use xengine_output::{
    node_pipeline::{spectra_between, Recorder},
    observation::{Row, Writer},
};
use xengine_protocol::T510SpecHeader as Header;
use xengine_xdp::{
    packet::udp_packet,
    packet_mmap::{PacketMmapOptions, PacketMmapRx},
};
mod affinity;
mod capacity;
mod mapped;
mod quality;
mod monitor;
#[cfg(all(test, feature = "cuda"))]
mod mapped_tests;
const BASE: u64 = 32_000_000;
// A TPACKET_V3 block is delivered as a whole (about 123 SPEC datagrams),
// independently per RX worker, and its retirement timeout is 25 ms. Keep a
// bounded 52.4288 ms at 320 MS/s (104.8576 ms at 160 MS/s) before declaring loss.
const REORDER: u64 = 4096;
const AFFINITY_CHECK_INTERVAL: Duration = Duration::from_secs(1);
const KERNEL_STATISTICS_INTERVAL: Duration = Duration::from_millis(10);
fn digest(v: &Value) -> String {
    hex::encode(Sha256::digest(serde_json::to_vec(v).unwrap()))
}
fn text<'a>(v: &'a Value, k: &str) -> Result<&'a str> {
    v[k].as_str().with_context(|| format!("missing string {k}"))
}
fn u64str(v: &Value, k: &str) -> Result<u64> {
    decimal(text(v, k)?)
}
fn durable(path: &Path, v: &impl Serialize) -> Result<()> {
    fs::create_dir_all(path.parent().context("state directory")?)?;
    let tmp = path.with_extension("tmp");
    let mut f = fs::File::create(&tmp)?;
    f.write_all(&serde_json::to_vec(v)?)?;
    f.sync_all()?;
    fs::rename(tmp, path)?;
    fs::File::open(path.parent().unwrap())?.sync_all()?;
    Ok(())
}
#[derive(Default, Clone, Serialize, Deserialize)]
struct Ownership {
    contract: Option<Contract>,
    approvals: Vec<Approval>,
    active: bool,
}
#[derive(Clone, Serialize, Deserialize)]
struct IntegrationChange { at:u64, spectra:u64, revision:u64 }
struct View {
    model_tails: BTreeMap<u16, approvals::ApprovalTail>,
    loaded_models: BTreeMap<u16, Value>,
    processed:u64,
    window_start:u64,
    window_end:u64,
    integration_spectra:u64,
    integration_revision:u64,
    pending_integration:Option<IntegrationChange>,
    record_start:Option<u64>,
    record_end:Option<u64>,
    display: Option<Arc<monitor::Display>>,
    state: String,
    error: Option<String>,
    probe: Value,
    latest: u64,
    origin: Option<u64>,
    last: Instant,
    rows: u64,
    product: Option<Arc<Row>>,
    recording: Value,
    writer_active: bool,
    packets: u64,
    missing_boards: BTreeSet<u16>,
    rejected_probe_packets: u64,
    receive_startup: Value,
    late_packets: u64,
    reorder_duplicates_or_late: u64,
    kernel_drops: u64,
    kernel_freezes: u64,
    kernel_drops_before_science: u64,
    kernel_freezes_before_science: u64,
    discarded_preroll: u64,
    user_ring_drops: u64,
    packet_loss_policy: String,
    quarantined_packets: u64,
    board_high: BTreeMap<u16, u64>,
    board_seen: BTreeMap<u16, Instant>,
    compute: Value,
    thread_affinity: BTreeMap<String, affinity::Evidence>,
    coverage: Option<quality::Coverage>,
    observation_geometry: Value,
}
impl Default for View {
    fn default() -> Self {
        Self {
            model_tails: BTreeMap::new(),
            loaded_models: BTreeMap::new(),
            processed:0, window_start:0,window_end:0,integration_spectra:0,integration_revision:0,pending_integration:None,record_start:None,record_end:None,
            display: None,
            state: "IDLE".into(),
            error: None,
            probe: json!({"ready":false,"evidence":[]}),
            latest: 0,
            origin: None,
            last: Instant::now(),
            rows: 0,
            product: None,
            recording: Value::Null,
            writer_active: false,
            packets: 0,
            missing_boards: BTreeSet::new(),
            rejected_probe_packets: 0,
            receive_startup: json!([]),
            late_packets: 0,
            reorder_duplicates_or_late: 0,
            kernel_drops: 0,
            kernel_freezes: 0,
            kernel_drops_before_science: 0,
            kernel_freezes_before_science: 0,
            discarded_preroll: 0,
            user_ring_drops: 0,
            packet_loss_policy: "strict".into(),
            quarantined_packets: 0,
            board_high: BTreeMap::new(),
            board_seen: BTreeMap::new(),
            compute: Value::Null,
            thread_affinity: BTreeMap::new(),
            coverage: None,
            observation_geometry: Value::Null,
        }
    }
}
impl View {
    fn model_status(&self, c: Option<&Contract>) -> Value {
        let age = self.last.elapsed().as_millis() as u64;
        let mut boards = serde_json::Map::new();
        if let Some(c) = c {
            let row = self.product.as_ref();
            for (index, board) in c.boards.iter().enumerate() {
                let latest = row.and_then(|r| r.provenance["valid_runs"].as_array())
                    .and_then(|runs| runs.iter().filter(|run| !run["contexts"][index].is_null())
                        .max_by_key(|run| run["first_sample0"].as_str()
                            .and_then(|v| v.parse::<u64>().ok()).unwrap_or(0)));
                let actual = latest.map(|run| {
                    let context = &run["contexts"][index];
                    let string = |key: &str| context[key].as_u64().map(|v| v.to_string());
                    json!({"sample0":run["first_sample0"],"segment_id":string("correction_id"),
                        "revision_id":string("model_tag"),"reference_sample0":string("model_reference_sample0"),
                        "valid_until_sample0":string("model_valid_until_sample0"),
                        "correction_flags":run["packet_correction_flags"][index]})
                });
                let budget = row.map(|r| ((r.end-r.start) / 320_000).saturating_mul(2) + 1000)
                    .unwrap_or(0).max(3000);
                let state = match (self.state.as_str(), &actual) {
                    ("FAULT", _) => "FAULT",
                    ("IDLE", _) => "IDLE",
                    (_, None) => "WAITING",
                    (_, Some(_)) if age > budget => "STALE",
                    (_, Some(v)) if v["correction_flags"] == xengine_protocol::CORRECTION_VALID
                        && v["segment_id"].as_str().is_some_and(|id| id != "0") => "MATCHED",
                    _ => "INVALID",
                };
                boards.insert(board.board_id.to_string(), json!({"state":state,"actual":actual,
                    "age_ms":actual.as_ref().map(|_| age),"approved":self.model_tails.get(&board.board_id),
                    "loaded":self.loaded_models.get(&board.board_id)}));
            }
        }
        json!(boards)
    }

    fn kernel_statistics(&mut self,drops:u64,freezes:u64,science_seen:bool)->Result<()> {
        self.kernel_drops+=drops;self.kernel_freezes+=freezes;
        if !science_seen {
            self.kernel_drops_before_science+=drops;
            self.kernel_freezes_before_science+=freezes;
        }
        ensure!(!science_seen || drops==0 && freezes==0 || self.packet_loss_policy=="bounded_missing",
            "kernel receive loss: drops={drops} freeze={freezes}");
        Ok(())
    }
}
fn c_integer(c:&Option<Contract>)->bool {c.as_ref().is_some_and(|c|c.integration_spectra.is_some())}

fn extract_time_anchor(req: &Value) -> Value {
    let time = req
        .get("board_times")
        .and_then(Value::as_array)
        .and_then(|rows| rows.first())
        .and_then(|row| row.get("time"))
        .or_else(|| req.get("time"));
    let Some(obj) = time.and_then(Value::as_object) else {
        return Value::Null;
    };
    let mut out = serde_json::Map::new();
    for key in ["kind", "anchor_sample0", "anchor_tai_ns", "batch_start_sample0", "utc"] {
        if let Some(v) = obj.get(key) {
            if !v.is_null() {
                out.insert(key.into(), v.clone());
            }
        }
    }
    if out.is_empty() { Value::Null } else { Value::Object(out) }
}

fn extract_model_summary(req: &Value) -> Value {
    let Some(obj) = req.as_object() else {
        return Value::Null;
    };
    let mut out = serde_json::Map::new();
    for key in [
        "revision_id",
        "purpose",
        "target",
        "delay_center",
        "observation_mode",
        "compensation",
        "qualification",
        "qualification_step",
        "tone_hz",
    ] {
        if let Some(v) = obj.get(key) {
            if !v.is_null() {
                out.insert(key.into(), v.clone());
            }
        }
    }
    let anchor = extract_time_anchor(req);
    if !anchor.is_null() {
        out.insert("time_anchor".into(), anchor);
    }
    if out.is_empty() { Value::Null } else { Value::Object(out) }
}

fn extract_source_summary(src: &Value) -> Value {
    if let Some(req) = src.get("runtime").and_then(|r| r.get("request")).filter(|v| v.is_object()) {
        return extract_model_summary(req);
    }
    if let Some(session) = src
        .get("configuration")
        .and_then(|c| c.get("session"))
        .filter(|v| v.is_object())
    {
        return extract_model_summary(session);
    }
    Value::Null
}

pub(super) fn initial_observation_geometry(c: &Contract) -> Value {
    let array = c.science.get("environment").and_then(|e| e.get("array")).cloned().unwrap_or(Value::Null);
    let band_hz = c.science.get("environment").and_then(|e| e.get("band_hz")).cloned().unwrap_or(Value::Null);
    let time = c.science.get("environment").and_then(|e| e.get("time")).cloned().unwrap_or(Value::Null);
    let receiver = extract_model_summary(&c.science["model"]);
    let source = extract_source_summary(&c.science["initial_evidence"]["source"]);
    if array.is_null() && receiver.is_null() && source.is_null() && band_hz.is_null() && time.is_null() {
        return Value::Null;
    }
    json!({
        "schema": "xengine.observation-geometry.v1",
        "array": array,
        "band_hz": band_hz,
        "time": time,
        "receiver": receiver,
        "source": source,
    })
}

fn update_observation_geometry(geom: &mut Value, evidence: &Value) {
    let req = &evidence["model_batch"]["payload"]["request"];
    if !req.is_object() {
        return;
    }
    let summary = extract_model_summary(req);
    if summary.is_null() {
        return;
    }
    if !geom.is_object() {
        *geom = json!({
            "schema": "xengine.observation-geometry.v1",
            "array": Value::Null,
            "band_hz": Value::Null,
            "time": Value::Null,
            "receiver": Value::Null,
            "source": Value::Null,
        });
    }
    match evidence["kind"].as_str() {
        Some("receiver") => {
            geom["receiver"] = summary;
            if geom["array"].is_null() && req["array"].is_object() {
                geom["array"] = req["array"].clone();
            }
            if geom["band_hz"].is_null() && req["band_hz"].is_array() {
                geom["band_hz"] = req["band_hz"].clone();
            }
        }
        Some("source") => {
            geom["source"] = summary;
        }
        _ => {}
    }
}
struct Engine {
    config: Config,
    owner: Mutex<Ownership>,
    view: Arc<Mutex<View>>,
    pipeline: Mutex<Option<Pipeline>>,
    gate: Arc<tokio::sync::Mutex<()>>,
}
struct Pipeline {
    stop: Arc<AtomicBool>,
    rx_stop: Arc<AtomicBool>,
    view: Arc<Mutex<View>>,
    commands: Sender<Command>,
    threads: Vec<thread::JoinHandle<()>>,
}
// Until startup commits, every exit path stops and joins every spawned worker.
// Dropping a JoinHandle would leave an unowned receiver behind after prepare fails.
struct StartingThreads {
    stop: Arc<AtomicBool>,
    rx_stop: Arc<AtomicBool>,
    handles: Vec<thread::JoinHandle<()>>,
    committed: bool,
}
impl StartingThreads {
    fn finish(mut self) -> Vec<thread::JoinHandle<()>> {
        self.committed = true;
        std::mem::take(&mut self.handles)
    }
}
impl Drop for StartingThreads {
    fn drop(&mut self) {
        if !self.committed {
            self.stop.store(true, Ordering::Release);
            self.rx_stop.store(true, Ordering::Release);
            for handle in self.handles.drain(..) {
                let _ = handle.join();
            }
        }
    }
}
struct Command {
    op: String,
    body: Value,
    reply: Sender<std::result::Result<Value, String>>,
}
struct Packet {
    bytes: Vec<u8>,
    source_ip: Ipv4Addr,
    source_port: u16,
    destination_ip: Ipv4Addr,
    destination_port: u16,
}
impl Engine {
    fn new(config: Config) -> Result<Arc<Self>> {
        fs::create_dir_all(&config.data_root)?;
        let path = config.data_root.join("managed-v3-state.json");
        let owner: Ownership = if path.exists() {
            serde_json::from_slice(&fs::read(path)?)?
        } else {
            Ownership::default()
        };
        let mut view = View::default();
        if owner.active {
            view.state = "FAULT".into();
            view.error=Some("RECONCILE_REQUIRED: process restarted; original owner must stop before a new prepare".into());
        }
        Ok(Arc::new(Self {
            config,
            owner: Mutex::new(owner),
            view: Arc::new(Mutex::new(view)),
            pipeline: Mutex::new(None),
            gate: Arc::new(tokio::sync::Mutex::new(())),
        }))
    }
    fn status(&self) -> Value {
        let own = self.owner.lock();
        let v = self.view.lock();
        json!({"schema":if c_integer(&own.contract){"xengine.managed.v4"}else{"xengine.managed.v3"},"component_contracts_sha256":hex::encode(Sha256::digest(include_bytes!("../../../config/contracts/current.json"))),"approval_protocol":approvals::APPROVAL_PROTOCOL,"model_status":v.model_status(own.contract.as_ref()),"observation_geometry":v.observation_geometry,"compute":v.compute,"thread_affinity":{"schema":"xengine.thread-affinity.v1","verification_interval_ms":1000,"evidence":"worker_sched_getaffinity_readback","threads":v.thread_affinity},"reorder_spectra":REORDER,"state":v.state,"control_mode":"managed","observation_id":own.contract.as_ref().map(|c|&c.observation_id),"node_id":own.contract.as_ref().map(|c|&c.node_id),"owner_generation":own.contract.as_ref().map(|c|&c.owner_generation),"running":own.active,"ready":!own.active||v.state!="FAULT","writer_active":v.writer_active,"recording":v.recording,"origin_sample0":v.origin.map(|x|x.to_string()),"latest_sample0":v.latest.to_string(),"probe_sha256":v.probe["probe_sha256"],"error":v.error,"age_ms":v.last.elapsed().as_millis() as u64,"products":v.rows,"packets":v.packets,"valid_data":v.product.as_ref().is_some_and(|r|r.count.iter().any(|n|*n>0))&&v.state=="RECEIVING","data_origin":own.contract.as_ref().map(|c|&c.data_origin),"time_kind":own.contract.as_ref().map(|c|&c.time_kind),"base_dump_ms":if c_integer(&own.contract){Value::Null}else{json!(100)},"integration_spectra":v.integration_spectra.to_string(),"integration_revision":v.integration_revision.to_string(),"pending_integration":v.pending_integration.as_ref().map(|p|json!({"effective_sample0":p.at.to_string(),"integration_spectra":p.spectra.to_string(),"integration_revision":p.revision.to_string()})),"processed_sample0":v.processed.to_string(),"window_start_sample0":v.window_start.to_string(),"window_end_sample0":v.window_end.to_string(),"display":v.display.as_ref().map(|d|d.stats()),"rejected_probe_packets":v.rejected_probe_packets,"receive_startup":v.receive_startup,"late_packets":v.late_packets,"receive_integrity":{"duplicates_or_late":v.reorder_duplicates_or_late.to_string(),"kernel_drops":v.kernel_drops.to_string(),"kernel_freezes":v.kernel_freezes.to_string(),"kernel_drops_before_first_science_frame":v.kernel_drops_before_science.to_string(),"kernel_freezes_before_first_science_frame":v.kernel_freezes_before_science.to_string(),"discarded_predeclared_preroll_packets":v.discarded_preroll.to_string(),"kernel_loss_policy":if v.packet_loss_policy=="bounded_missing" {"retain all counters; ordinary loss becomes explicit missing counts/flags; rolling coverage alerts preserve other valid data"} else {"retain counters before first observed declared-science frame; fail after it; recorded counts/flags stay strict"},"closed_time_policy":"diagnostic_only","packet_loss_policy":v.packet_loss_policy,"user_ring_drops":v.user_ring_drops.to_string()},"quarantined_packets":v.quarantined_packets,"missing_boards":v.missing_boards,"inputs":own.contract.as_ref().map(|c|&c.inputs),"selected_blocks":own.contract.as_ref().map(|c|&c.selected_blocks),"owned_blocks":own.contract.as_ref().and_then(|c|c.assignments.iter().find(|n|n.node_id==c.node_id).map(|a|&a.blocks)),"sample_rate_hz":own.contract.as_ref().map(|c|c.sample_rate_hz),"center_hz":own.contract.as_ref().map(|c|c.center_hz)})
    }
    fn operation_path(&self, id: &str) -> PathBuf {
        self.config
            .data_root
            .join("managed-v3-operations")
            .join(format!(
                "{}.json",
                hex::encode(Sha256::digest(id.as_bytes()))
            ))
    }
    fn receipt(&self, id: &str) -> Result<Value> {
        let path = self.operation_path(id);
        if path.exists() {
            let mut v: Value = serde_json::from_slice(&fs::read(path)?)?;
            if v["state"] == "PENDING" {
                v["state"] = json!("UNKNOWN");
            }
            Ok(v)
        } else {
            Ok(json!({"operation_id":id,"state":"NOT_FOUND","result":null}))
        }
    }
    fn execute(&self, op: &str, body: Value) -> Result<Value> {
        let id = text(&body, "operation_id")?;
        ensure!(!id.is_empty() && id.len() <= 128, "invalid operation_id");
        let path = self.operation_path(id);
        let hash = digest(&json!({"operation":op,"body":body}));
        if path.exists() {
            let prior = self.receipt(id)?;
            ensure!(
                prior["request_sha256"] == hash,
                "operation_id reused with different request"
            );
            return Ok(prior);
        }
        // Persist intent first. A crash from this point is UNKNOWN, never replayable.
        durable(
            &path,
            &json!({"operation_id":id,"state":"PENDING","request_sha256":hash,"operation":op,"result":null}),
        )?;
        let result = self.action(op, &body);
        let mut value = match result {
            Ok(v) => json!({"operation_id":id,"state":"DONE","request_sha256":hash,"result":v}),
            Err(e) => {
                json!({"operation_id":id,"state":if format!("{e:#}").contains("unknown"){"UNKNOWN"}else{"FAILED"},"request_sha256":hash,"result":{"error":format!("{e:#}")}})
            }
        };
        if op == "approve" && body["approval_protocol"] == approvals::APPROVAL_PROTOCOL
            && value["state"] == "DONE"
        {
            value["request"] = body;
        }
        durable(&path, &value)?;
        Ok(value)
    }
    fn action(&self, op: &str, b: &Value) -> Result<Value> {
        let observation = text(b, "observation_id")?;
        let generation = text(b, "owner_generation")?;
        decimal(generation)?;
        if op == "prepare" {
            ensure!(
                self.pipeline.lock().is_none() && !self.owner.lock().active,
                "receiver already owned or requires reconciliation"
            );
            let mut c: Contract = serde_json::from_value(b["contract"].clone())?;
            c.validate_live()?;
            c.science["initial_evidence"] = b.get("evidence").cloned().unwrap_or(Value::Null);
            ensure!(
                c.observation_id == observation && c.owner_generation == generation,
                "envelope differs from contract"
            );
            ensure!(c.data_origin==self.config.data_origin,"node configured data_origin differs from contract; requests cannot relabel acquisition origin");
            ensure!(
                c.science["interface"].as_str() == Some(&self.config.interface),
                "contract interface differs from configured receiver"
            );
            receive_ingresses(&c, &self.config)?;
            ensure!(
                c.science["gpu_device"].as_i64() == Some(i64::from(self.config.gpu_device)),
                "contract GPU differs from configured single device"
            );
            ensure!(
                c.science["receiver_session_id"]
                    .as_str()
                    .is_some_and(|s| !s.is_empty()),
                "receiver_session_id required"
            );
            let a: Vec<Approval> = serde_json::from_value(b["approvals"].clone())?;
            approvals::validate_all(&c, &a)?;
            *self.view.lock() = View::default();
            {
                let mut v = self.view.lock();
                v.state = "PROBING".into();
                v.observation_geometry = initial_observation_geometry(&c);
                v.display = monitor::Display::start(c.clone(), approvals::PacketApprovals::new(&c, &a)?, &self.config);
            }
            let owner = Ownership {
                contract: Some(c.clone()),
                approvals: a.clone(),
                active: true,
            };
            // Ownership survives socket/GPU setup failures; explicit stop reconciles it.
            durable(&self.config.data_root.join("managed-v3-state.json"), &owner)?;
            *self.owner.lock() = owner;
            match Pipeline::start(&self.config, c, a, self.view.clone()) {
                Ok(p) => *self.pipeline.lock() = Some(p),
                Err(e) => {
                    fault(&self.view, &format!("{e:#}"));
                    return Err(e);
                }
            }
            return Ok(self.status());
        }
        {
            let owner = self.owner.lock();
            let c = owner.contract.as_ref().context("no owner")?;
            ensure!(
                c.observation_id == observation && c.owner_generation == generation,
                "owner fence mismatch"
            );
        }
        if op == "stop" {
            if let Some(mut p) = self.pipeline.lock().take() {
                p.shutdown(b.clone())?;
            }
            let mut owner = self.owner.lock();
            owner.active = false;
            durable(
                &self.config.data_root.join("managed-v3-state.json"),
                &*owner,
            )?;
            drop(owner);
            self.view.lock().state = "IDLE".into();
            return Ok(self.status());
        }
        ensure!(
            self.view.lock().state != "FAULT",
            "receiver fault requires stop/reconcile"
        );
        let result = self
            .pipeline
            .lock()
            .as_ref()
            .context("receiver is not running")?
            .command(op, b.clone())?;
        if op == "approve" && b["approval_protocol"] != approvals::APPROVAL_PROTOCOL {
            let mut o = self.owner.lock();
            o.approvals = serde_json::from_value(b["approvals"].clone())?;
            durable(&self.config.data_root.join("managed-v3-state.json"), &*o)?;
        }
        Ok(result)
    }
}
fn fault(view: &Arc<Mutex<View>>, message: &str) {
    let mut v = view.lock();
    v.state = "FAULT".into();
    if v.error.is_none() {
        v.error = Some(message.into());
    }
}
fn check_kernel_loss(socket: &PacketMmapRx, view: &Arc<Mutex<View>>, science_seen: bool) -> Result<()> {
    let s = socket.statistics().context("read kernel receive loss counters")?;
    // PACKET_STATISTICS resets its counters on read. Preserve every nonzero
    // delta, but do not make all RX workers contend on View for a clean block.
    if s.drops != 0 || s.freeze_queue != 0 {
        view.lock().kernel_statistics(s.drops, s.freeze_queue, science_seen)?;
    }
    Ok(())
}
fn first_product_deadline(now: Instant, origin: u64, received: u64) -> Result<Instant> {
    // All common sample0 values are in the 320 MHz raw clock, at either F rate.
    let ticks = origin.saturating_sub(received);
    let lead = Duration::from_secs(ticks / 320_000_000)
        + Duration::from_nanos((ticks % 320_000_000) * 25 / 8);
    now.checked_add(lead + Duration::from_secs(3))
        .context("declared start exceeds the host's monotonic clock range")
}
fn product_progress_stalled(now: Instant, last: Instant, first_deadline: Option<Instant>) -> bool {
    match first_deadline {
        Some(deadline) => now >= deadline,
        None => now.saturating_duration_since(last) > Duration::from_secs(3),
    }
}
impl Pipeline {
    fn shutdown(&mut self, body: Value) -> Result<Value> {
        self.rx_stop.store(true, Ordering::Release);
        for h in self.threads.drain(1..) {
            h.join().map_err(|_| anyhow!("receive worker panicked"))?;
        }
        let faulted = self.view.lock().state == "FAULT"
            || self.stop.load(Ordering::Acquire)
            || self.threads.first().is_some_and(|h| h.is_finished());
        let result = if faulted {
            self.stop.store(true, Ordering::Release);
            Ok(json!({"state":"IDLE","drained":false,"fault_preserved":true}))
        } else {
            self.command("stop", body)
        };
        self.stop.store(true, Ordering::Release);
        for h in self.threads.drain(..) {
            h.join().map_err(|_| anyhow!("compute worker panicked"))?;
        }
        let deadline = Instant::now() + Duration::from_secs(15);
        while self.view.lock().writer_active {
            ensure!(Instant::now() < deadline, "writer drain outcome unknown");
            thread::sleep(Duration::from_millis(5));
        }
        result
    }
    fn command(&self, op: &str, body: Value) -> Result<Value> {
        let (tx, rx) = bounded(1);
        self.commands
            .send_timeout(
                Command {
                    op: op.into(),
                    body,
                    reply: tx,
                },
                Duration::from_secs(2),
            )
            .map_err(|_| anyhow!("worker command queue unavailable"))?;
        rx.recv_timeout(Duration::from_secs(15))
            .map_err(|_| {
                anyhow!("worker outcome unknown; reconcile operation receipt before any retry")
            })?
            .map_err(|e| anyhow!(e))
    }
    fn start(
        config: &Config,
        mut c: Contract,
        a: Vec<Approval>,
        view: Arc<Mutex<View>>,
    ) -> Result<Self> {
        // Validate against the host's actual permitted CPUs before opening any NIC.
        let science_start=decimal(&c.start_sample0)?;
        // Scientific dumps stay 100/200/500/1000 ms. Durability may lag by one
        // second, explicitly recorded in the immutable observation contract.
        c.science["archive_commit_ms"]=json!(1000);
        let mut io_cpus = config.rx_cpus.clone();
        io_cpus.push(config.writer_cpu);
        io_cpus.extend(config.prepare_cpu);
        affinity::validate_placement(&io_cpus, config.gpu_cpu)?;
        view.lock().packet_loss_policy=config.packet_loss_policy.clone();
        let blocks = c
            .assignments
            .iter()
            .find(|n| n.node_id == c.node_id)
            .unwrap()
            .blocks
            .clone();
        let mut ports: Vec<_> = c
            .routes
            .iter()
            .filter(|r| r.node_id == c.node_id && blocks.contains(&r.block_index))
            .map(|r| r.destination_port)
            .collect();
        ports.sort_unstable();
        ports.dedup();
        let rings = mapped::allocate(&c, config.ring_slots)?;
        let route_keys = rings
            .iter()
            .map(|r| (r.route.board_id, r.route.block_index))
            .collect::<Vec<_>>();
        let workers = receive_workers(config, rings.len())?;
        let group = (std::process::id() % 60000 + 1000) as u16;
        let ingresses = receive_ingresses(&c, config)?;
        let ingress_owners=ingresses.iter().map(|(_,boards)|ingress_fanout(&route_keys,boards,workers)).collect::<Vec<_>>();
        let mut sockets = Vec::new();
        for worker in 0..workers {
            let mut worker_sockets = Vec::new();
            for (port_index, (interface, boards)) in ingresses.iter().enumerate() {
                let (members,owners)=&ingress_owners[port_index];
                if !members.contains(&worker) {continue;}
                let socket = PacketMmapRx::open_selected_gated(
                    interface,
                    PacketMmapOptions {
                        ring_bytes: config.kernel_ring_mb_per_worker * 1024 * 1024,
                        block_bytes: 1024 * 1024,
                        frame_bytes: 16384,
                        batch_size: 64,
                        // Block retirement is independent of the 1 ms poll of
                        // multiple ingresses. Full blocks already wake RX.
                        poll_timeout_ms: 25,
                    },
                    &ports,
                    &blocks,
                    group
                        .checked_add(u16::try_from(port_index)?)
                        .context("fanout group overflow")?,
                    members.len(),
                )?;
                socket.set_route_owners(owners,members.len())?;
                worker_sockets.push((interface.clone(), boards.clone(), socket));
            }
            sockets.push(worker_sockets);
        }
        // Fanout membership changes as sockets join. Packets already queued
        // during that setup can belong to a different SPSC worker. Preserve
        // startup counters, drain those packets before PROBING, then enforce
        // the original strict loss/ownership checks for every admitted packet.
        thread::sleep(Duration::from_millis(20));
        let mut startup = Vec::new();
        for (worker, ingresses) in sockets.iter_mut().enumerate() {
            for (interface, _, socket) in ingresses {
                let mut discarded = 0;
                loop {
                    let count = socket.drain_available(|_| Ok(()))?;
                    discarded += count;
                    if count == 0 { break; }
                }
                let stats = socket.statistics()?;
                startup.push(json!({"worker":worker,"interface":interface,
                    "discarded_before_probe":discarded,"kernel_drops_before_probe":stats.drops,
                    "kernel_freezes_before_probe":stats.freeze_queue,
                    "admission_withheld_until_all_consumers_ready":true,
                    "startup_traffic_science_qualified":false}));
            }
        }
        view.lock().receive_startup = json!(startup);
        let stop = Arc::new(AtomicBool::new(false));
        let rx_stop = Arc::new(AtomicBool::new(false));
        let (_unused_tx, rx) = bounded(1);
        let (cmd, commands) = bounded(16);
        let (ready_tx, ready_rx) = bounded(1);
        let mut threads = StartingThreads {
            stop: stop.clone(),
            rx_stop: rx_stop.clone(),
            handles: Vec::new(),
            committed: false,
        };
        let cfg = config.clone();
        let v = view.clone();
        let s = stop.clone();
        let receiver_stop = rx_stop.clone();
        let compute_rings = rings.clone();
        let stride = if c.sample_rate_hz == 320_000_000 {
            4096
        } else {
            8192
        };
        let board_count=c.boards.len();
        threads.handles.push(thread::Builder::new().name("x-compute".into()).spawn(move || {
            let result = (|| -> Result<()> {
                let evidence = affinity::pin_current(cfg.gpu_cpu)?;
                v.lock().thread_affinity.insert("compute".into(), evidence);
                xengine_gpu::memory_info(cfg.gpu_device)?;
                let device = xengine_gpu::device_identity(cfg.gpu_device)?;
                let capabilities=xengine_gpu::memory_capabilities(cfg.gpu_device)?;
                let memory=xengine_gpu::RingMemory::select(&cfg.gpu_memory_mode,capabilities)?;
                for ring in compute_rings.iter() {ring.ring.prepare_host_pages()?;}
                c.science["compute"] = json!({"backend":"cuda_integer","memory_mode":memory.name(),"memory_capability_flags":capabilities,"device_index":cfg.gpu_device,"device_name":device.name,"device_uuid":device.uuid.iter().map(|b|format!("{b:02x}")).collect::<String>(),"pci_bus_id":device.pci_bus_id,"evidence":"cuda_runtime_readback","science_qualification":"not_assessed","packet_loss_policy":cfg.packet_loss_policy,"prepare_cpu":cfg.prepare_cpu,"prepared_batches":cfg.prepared_batches,"gpu_batch":cfg.gpu_batch,"lateness_allowance_ms":cfg.pipeline_lag_ms});
                let mut data=mapped::DataPlane::new(&c,compute_rings,cfg.gpu_batch,memory)?;
                data.configure_streaming(&cfg);
                c.science["compute"]["startup_warmup"] = json!({"data_origin":"synthetic","valid_inputs":0,"before_rx_admission":true,"science_credited":false});
                c.science["compute"]["host_pages"] = json!({"writable_prefault_before_admission":true,"headers_locked":true,"iq_pinned_by_cuda":true,"header_layout":"separate_contiguous_cpu_array"});
                v.lock().compute = c.science["compute"].clone();
                ready_tx.send(Ok(())).ok();
                worker(cfg, c, a, v.clone(), s.clone(), WorkerChannels { packets: rx, commands, rx_stop: receiver_stop.clone(), mapped:Some(data) },
                    &mut |_, _, _| bail!("CPU IQ assembly is offline-only; live data must use ring backend"))
            })();
            if let Err(e) = result {
                let message = format!("{e:#}");
                ready_tx.try_send(Err(message.clone())).ok();
                fault(&v, &message);
            }
            s.store(true, Ordering::Release);
            receiver_stop.store(true, Ordering::Release);
        })?);
        match ready_rx.recv_timeout(Duration::from_secs(60)) {
            Ok(Ok(())) => (),
            other => {
                bail!("GPU startup failed: {other:?}")
            }
        }
        let (rx_ready_tx, rx_ready_rx) = bounded(workers);
        let admission = Arc::new(AtomicBool::new(false));
        for (index, mut sockets) in sockets.into_iter().enumerate() {
            let rx_rings = rings.clone();
            let receiver_stop = rx_stop.clone();
            let compute_stop = stop.clone();
            let view = view.clone();
            let selected = blocks.clone();
            let ready = rx_ready_tx.clone();
            let admission = admission.clone();
            let ports = ports.clone();
            let cpu = config.rx_cpus[index % config.rx_cpus.len()];
            let role = format!("rx-{index}");
            let drop_on_full=config.packet_loss_policy=="bounded_missing";
            let display=view.lock().display.clone();

            threads
                .handles
                .push(thread::Builder::new().name(format!("x-{role}")).spawn(
                move || {
                    let result = (|| -> Result<()> {
                        let evidence = affinity::pin_current(cpu)?;
                        view.lock().thread_affinity.insert(role.clone(), evidence);
                        ready.send(Ok(())).ok();
                        while !admission.load(Ordering::Acquire) && !receiver_stop.load(Ordering::Acquire) {
                            thread::sleep(Duration::from_millis(1));
                        }
                        if receiver_stop.load(Ordering::Acquire) { return Ok(()); }
                        for (_, _, socket) in &sockets { socket.enable_selected(&ports)?; }
                        let mut last_affinity_check = Instant::now();
                        let mut last_statistics = Instant::now();
                        let mut science_seen=false;
                        let indices = rx_rings
                            .iter()
                            .enumerate()
                            .filter(|(i, _)| i % workers == index)
                            .map(|(i, r)| ((r.route.board_id, r.route.block_index), i))
                            .collect::<BTreeMap<_, _>>();
                        let mut reorder = indices
                            .values()
                            .map(|&i| (i, crate::net::Reorder::with_overflow_dropping(drop_on_full)))
                            .collect::<BTreeMap<_, _>>();
                        while !receiver_stop.load(Ordering::Acquire) {
                            if last_affinity_check.elapsed() >= AFFINITY_CHECK_INTERVAL {
                                let evidence = affinity::verify_current(cpu)?;
                                view.lock().thread_affinity.insert(role.clone(), evidence);
                                last_affinity_check = Instant::now();
                            }
                            let mut received=0usize;
                            let read_statistics = last_statistics.elapsed() >= KERNEL_STATISTICS_INTERVAL;
                            for (interface, ingress_boards, socket) in &mut sockets {
                                let mut failure = None;
                                let result = socket.drain_available(|wire| {
                                    if failure.is_some() {
                                        return Ok(());
                                    }
                                    let parsed = (|| -> Result<()> {
                                        let p = udp_packet(wire)?;
                                        let (h, payload) = Header::decode_datagram(p.payload)?;
                                        ensure!(
                                            ingress_boards.contains(&h.board_id),
                                            "board arrived on unapproved ingress {interface}"
                                        );
                                        if !selected.contains(&h.block_index) {
                                            return Ok(());
                                        }
                                        let i = *indices
                                            .get(&(h.board_id, h.block_index))
                                            .context("unapproved route or RX ownership mismatch")?;
                                        let r = &rx_rings[i];
                                        if !science_seen && r.common(h)? >= science_start {science_seen=true;}
                                        ensure!(
                                            r.route.source_ip == p.source_ip
                                                && r.route.source_port == p.source_port
                                                && r.route.destination_ip == p.destination_ip
                                                && r.route.destination_port == p.destination_port,
                                            "unapproved packet route"
                                        );
                                        let q = reorder.get_mut(&i).unwrap();
                                        let duplicates_before = q.duplicates;
                                        let drops_before=q.overflow_drops;
                                        q.push(h, payload, &r.ring, stride)?;
                                        if let Some(display)=&display {if display.wants_raw(i%board_count) {if let Ok(common)=r.common(h) {display.raw(h,payload,common,i%board_count);}}}
                                        if q.overflow_drops!=drops_before {
                                            view.lock().user_ring_drops+=q.overflow_drops-drops_before;
                                        }
                                        if q.duplicates != duplicates_before {
                                            view.lock().reorder_duplicates_or_late +=
                                                q.duplicates - duplicates_before;
                                        }
                                        // Reorder rejects conflicting duplicates. Identical
                                        // pending packets and closed-window late packets do
                                        // not enter the science ring a second time.
                                        Ok(())
                                    })();
                                    if let Err(e) = parsed {
                                        failure = Some(format!("packet receive: {e:#}"));
                                    }
                                    Ok(())
                                });
                                match result {
                                    Ok(n) => received += n,
                                    Err(e) => failure=Some(format!("receive: {e:#}")),
                                }
                                // A delta spanning the declared start is charged
                                // to science once any science frame was seen.
                                // Sampling cannot relabel a loss as preroll.
                                if read_statistics || failure.is_some() {
                                    if let Err(e) = check_kernel_loss(socket, &view, science_seen) {
                                        failure = Some(e.to_string());
                                    }
                                }
                                if let Some(e) = failure {
                                    bail!("{interface}: {e}");
                                }
                            }
                            if read_statistics { last_statistics = Instant::now(); }
                            if received==0 {
                                let ready=sockets.iter().map(|(_,_,s)|s).collect::<Vec<_>>();
                                PacketMmapRx::wait_readable_any(&ready,1)?;
                            }
                            for (&i, q) in &mut reorder {
                                let before=q.overflow_drops;
                                q.expire(&rx_rings[i].ring, stride)?;
                                if q.overflow_drops!=before {view.lock().user_ring_drops+=q.overflow_drops-before;}
                            }
                        }
                        // Flush counters even if STOP arrives between samples.
                        // A late loss must still fault the final stop receipt.
                        for (_, _, socket) in &sockets {
                            check_kernel_loss(socket, &view, science_seen)?;
                        }
                        for (&i, q) in &mut reorder {
                            let before=q.overflow_drops;
                            q.finish(&rx_rings[i].ring, stride)?;
                            if q.overflow_drops!=before {view.lock().user_ring_drops+=q.overflow_drops-before;}
                        }
                        Ok(())
                    })();
                    if let Err(e) = result {
                        let message = format!("{role}: {e:#}");
                        ready.try_send(Err(message.clone())).ok();
                        fault(&view, &message);
                        receiver_stop.store(true, Ordering::Release);
                        compute_stop.store(true, Ordering::Release);
                    }
                },
            )?);
        }
        drop(rx_ready_tx);
        for _ in 0..workers {
            match rx_ready_rx.recv_timeout(Duration::from_secs(5)) {
                Ok(Ok(())) => (),
                other => bail!("RX startup failed: {other:?}"),
            }
        }
        ensure!(
            !stop.load(Ordering::Acquire) && !rx_stop.load(Ordering::Acquire),
            "worker failed during receiver startup"
        );
        admission.store(true,Ordering::Release);
        Ok(Self {
            stop,
            rx_stop,
            view,
            commands: cmd,
            threads: threads.finish(),
        })
    }
}
// PACKET_FANOUT indices refer to sockets on this one physical ingress. Compact
// those indices without changing which global worker owns each SPSC ring.
fn receive_workers(config: &Config, routes: usize) -> Result<usize> {
    ensure!(!config.rx_cpus.is_empty() && (1..=4).contains(&config.rx_workers_per_cpu),
        "invalid receive worker placement");
    Ok(routes.min(config.rx_cpus.len().checked_mul(config.rx_workers_per_cpu)
        .context("receive worker count overflow")?).max(1))
}

fn ingress_fanout(routes:&[(u16,u16)],boards:&BTreeSet<u16>,workers:usize)->(Vec<usize>,Vec<(u16,u16,usize)>) {
    let members=routes.iter().enumerate().filter(|(_,r)|boards.contains(&r.0)).map(|(i,_)|i%workers).collect::<BTreeSet<_>>().into_iter().collect::<Vec<_>>();
    let owners=routes.iter().enumerate().filter(|(_,r)|boards.contains(&r.0)).map(|(i,&(b,f))|(b,f,members.binary_search(&(i%workers)).unwrap())).collect();
    (members,owners)
}
#[derive(Clone)]
struct ProbePair {
    first: Header,
    second: Option<Header>,
}
struct Probe {
    commissioning: Vec<Header>,
    pairs: BTreeMap<(u16, u16), ProbePair>,
    frozen: Option<Value>,
    stride: u64,
    blocks: Vec<u16>,
}
impl Probe {
    fn new(c: &Contract) -> Self {
        Self {
            commissioning: c.science.get("common_pps_commissioning").map(|p| { let p: xengine_config::common_pps::Proof = serde_json::from_value(p.clone()).expect("validated commissioning proof"); p.boards.iter().map(|b| Header::decode(&b.headers[0]).expect("validated proof header")).collect() }).unwrap_or_default(),
            pairs: BTreeMap::new(),
            frozen: None,
            stride: if c.sample_rate_hz == 320_000_000 {
                4096
            } else {
                8192
            },
            blocks: c
                .assignments
                .iter()
                .find(|n| n.node_id == c.node_id)
                .unwrap()
                .blocks
                .clone(),
        }
    }
    fn packet(&mut self, c: &Contract, h: Header) -> Result<Option<Value>> {
        if self.frozen.is_some() {
            return Ok(None);
        }
        let mut changed = false;
        if h.correction_valid() {
            let pair = self
                .pairs
                .entry((h.board_id, h.block_index))
                .or_insert(ProbePair {
                    first: h,
                    second: None,
                });
            if pair.second.is_none() && h.sample0 > pair.first.sample0 {
                if h.sample0 == pair.first.sample0 + self.stride {
                    pair.second = Some(h);
                    changed = true;
                } else {
                    pair.first = h;
                }
            }
        }
        // RX bursts contain many spectra from the same block. Publish only a
        // newly proven pair, never rebuild/clone JSON on every science packet.
        if !changed {
            return Ok(None);
        }
        let evidence=self.pairs.iter().filter_map(|(&(board,block),p)|p.second.map(|s|(board,block,p.first,s))).map(|(board,block,f,s)|Ok(json!({"board_id":board,"block_index":block,"first_sample0":f.sample0.to_string(),"second_sample0":s.sample0.to_string(),"first_common_sample0":c.normalize_sample0(board,f.sample0)?.to_string(),"second_common_sample0":c.normalize_sample0(board,s.sample0)?.to_string(),"execution_identity":crate::web::identity(s.correction_identity())}))).collect::<Result<Vec<_>>>()?;
        let ready = evidence.len() == c.boards.len() * self.blocks.len();
        let mut v = json!({"ready":ready,"stride":self.stride,"evidence":evidence});
        if ready {
            v["probe_sha256"] = json!(digest(&v));
            self.frozen = Some(v.clone());
        }
        Ok(Some(v))
    }
    fn bind(&self, c: &Contract, b: &Value) -> Result<u64> {
        let v = self
            .frozen
            .as_ref()
            .context("PROBING requires two consecutive spectra on every board/block")?;
        ensure!(
            text(b, "probe_sha256")? == text(v, "probe_sha256")?,
            "probe hash mismatch"
        );
        let origin = u64str(b, "origin_sample0")?;
        for p in self.pairs.values() {
            let first = c.normalize_sample0(p.first.board_id, p.first.sample0)?;
            ensure!(
                origin >= first && origin % self.stride == first % self.stride,
                "grid origin disagrees with observed common grid"
            );
        }
        Ok(origin)
    }
}
enum WriteMessage {
    Row(Arc<Row>),
    Event(Value),
    Finish(String),
}
struct WriteHandle {
    tx: Sender<WriteMessage>,
    end: u64,
    thread: thread::JoinHandle<()>,
}
impl WriteHandle {
    fn start(root: PathBuf, c: Contract, view: Arc<Mutex<View>>) -> Result<Self> {
        Self::start_on_cpu(root, c, view, None)
    }
    fn start_on_cpu(
        root: PathBuf,
        mut c: Contract,
        view: Arc<Mutex<View>>,
        cpu: Option<usize>,
    ) -> Result<Self> {
        let end = decimal(&c.end_sample0)?;
        // Absorb storage jitter without an unbounded allocation queue. At the
        // 16x4096 working point this holds up to 3.2 s of 100 ms products.
        let row_bytes=c.bins().len().checked_mul(c.pairs().len()).and_then(|n|n.checked_mul(28)).context("writer row bytes overflow")?;
        let (tx, rx) = bounded((512*1024*1024/row_bytes.max(1)).clamp(1,32));
        let (ready_tx, ready_rx) = bounded(1);
        let thread = thread::spawn(move || {
            let result = (|| -> Result<()> {
                if let Some(cpu) = cpu {
                    let evidence = affinity::pin_prevalidated(cpu)?;
                    c.science["compute"]["thread_affinity"]["writer"] =
                        serde_json::to_value(&evidence)?;
                    view.lock()
                        .thread_affinity
                        .insert("writer".into(), evidence);
                }
                let mut writer = Writer::create(&root, c.clone())?;
                writer.event(
                    &json!({"type":"approval","approvals":c.science["approval_constraints"]}),
                )?;
                let mut binding = c.science["grid_binding"].clone();
                binding["type"] = json!("bind_grid");
                writer.event(&binding)?;
                writer.event(&json!({"type":"record_start","recording_id":c.observation_id,"start_sample0":c.start_sample0,"end_sample0":c.end_sample0,"receiver_observation_id":c.science["receiver_observation_id"]}))?;
                ready_tx.send(Ok(())).ok();
                let mut acc: Option<Row> = None;
                let mut last = decimal(&c.start_sample0)?;
                let mut next = 0;
                let mut failed = false;
                let mut non_missing_flags=false;
                let mut last_affinity = Instant::now();
                let reason = loop {
                    if let Some(cpu) =
                        cpu.filter(|_| last_affinity.elapsed() >= AFFINITY_CHECK_INTERVAL)
                    {
                        let evidence = affinity::verify_current(cpu)?;
                        view.lock()
                            .thread_affinity
                            .insert("writer".into(), evidence);
                        last_affinity = Instant::now();
                    }
                    match rx.recv() {
                        Ok(WriteMessage::Row(r)) => {
                            if r.end <= decimal(&c.start_sample0)? {
                                continue;
                            }
                            ensure!(
                                r.start == last && r.end <= end,
                                "record base products are not contiguous or exceed cutoff"
                            );
                            last = r.end;
                            failed |= r.flags.iter().any(|f| *f != 0);
                            non_missing_flags|=r.flags.iter().any(|f|*f & !xengine_core::node::MISSING !=0);
                            if c.integration_spectra.is_some() || c.dump_ms==100 {
                                ensure!(acc.is_none(),"unexpected base-dump accumulator");
                                writer.append_reindexed(&r)?;
                                next+=1;
                                if last==end {break "completed".to_owned();}
                                continue;
                            }
                            if let Some(a) = &mut acc {
                                ensure!(
                                    a.end == r.start && a.sum.len() == r.sum.len(),
                                    "record merge coordinates"
                                );
                                for (x, y) in a.sum.iter_mut().zip(&r.sum) {
                                    *x = x.checked_add(*y).context("record sum overflow")?;
                                }
                                for (x, y) in a.count.iter_mut().zip(&r.count) {
                                    *x = x.checked_add(*y).context("record count overflow")?;
                                }
                                for (x, y) in a.flags.iter_mut().zip(&r.flags) {
                                    *x |= *y;
                                }
                                a.end = r.end;
                                let mut runs = a.provenance["valid_runs"]
                                    .as_array()
                                    .context("valid runs")?
                                    .clone();
                                runs.extend(
                                    r.provenance["valid_runs"]
                                        .as_array()
                                        .context("valid runs")?
                                        .clone(),
                                );
                                a.provenance["valid_runs"] = json!(runs);
                            } else {
                                let mut a = (*r).clone();
                                a.dump_index = next;
                                acc = Some(a);
                            }
                            let a = acc.as_mut().unwrap();
                            a.provenance["expected_spectra"] = json!(spectra_between(
                                u64str(&a.provenance, "spectrum_origin_sample0")?,
                                a.start,
                                a.end,
                                a.provenance["stride"].as_u64().context("stride")?
                            ));
                            if a.end - a.start == u64::from(c.dump_ms) * 320000 || a.end == end {
                                writer.append(a)?;
                                acc = None;
                                next += 1;
                            }
                            if last == end {
                                break "completed".to_owned();
                            }
                        }
                        Ok(WriteMessage::Event(value)) => writer.event(&value)?,
                        Ok(WriteMessage::Finish(reason)) => break reason,
                        Err(_) => break "receiver_fault".to_owned(),
                    }
                };
                if let Some(a) = acc {
                    writer.append(&a)?;
                }
                let path = writer.seal(&reason)?;
                let mut v = view.lock();
                v.writer_active = false;
                v.recording = json!({"recording_id":c.observation_id,"state":"SEALED","deadline_sample0":c.end_sample0,"actual_end_sample0":last.to_string(),"acquisition_result":if failed{"FAIL"}else if reason=="completed"{"PASS"}else{"ABORTED"},"path":path,"files":[{"path":path,"schema":if c.integration_spectra.is_some(){"xengine.node-observation.v2"}else{"xengine.node-observation.v1"}}],"reason":reason,"missing_boards":v.missing_boards});
                v.recording["operational_result"]=json!(if reason!="completed" {"ABORTED"}
                    else if !failed {"COMPLETE"}
                    else if c.science["compute"]["packet_loss_policy"]=="bounded_missing" && !non_missing_flags {"COMPLETE_WITH_MISSING"}
                    else {"FAILED"});
                Ok(())
            })();
            if let Err(e) = result {
                let message = format!("writer: {e:#}");
                ready_tx.try_send(Err(message.clone())).ok();
                let mut v = view.lock();
                v.writer_active = false;
                v.recording["state"] = json!("FAULT");
                v.recording["acquisition_result"] = json!("FAIL");
                v.state = "FAULT".into();
                v.error = Some(message);
            }
        });
        match ready_rx.recv_timeout(Duration::from_secs(10)) {
            Ok(Ok(())) => Ok(Self { tx, end, thread }),
            v => {
                drop(tx);
                let _ = thread.join();
                bail!("writer start failed: {v:?}")
            }
        }
    }
    fn event(&self, value: Value) -> Result<()> {
        self.tx
            .send_timeout(WriteMessage::Event(value),Duration::from_secs(2))
            .map_err(|_| anyhow!("scientific writer event queue unavailable/stalled"))
    }
    fn row(&self, r: Arc<Row>) -> Result<()> {
        if r.start >= self.end {
            return Ok(());
        }
        // GPU may temporarily outrun storage. Keep a bounded queue and wait
        // for its consumer; never drop a scientific product just because that
        // queue momentarily fills. An unavailable/stalled writer remains fatal.
        self.tx.send_timeout(WriteMessage::Row(r),Duration::from_secs(2)).map_err(|_| {
            anyhow!("scientific writer queue unavailable/stalled; no product may be dropped")
        })
    }
    fn finish(self, reason: &str) -> Result<()> {
        if !self.thread.is_finished() {
            match self
                .tx
                .send_timeout(WriteMessage::Finish(reason.into()), Duration::from_secs(2))
            {
                Ok(()) | Err(crossbeam_channel::SendTimeoutError::Disconnected(_)) => (),
                Err(crossbeam_channel::SendTimeoutError::Timeout(_)) => {
                    bail!("writer finish unknown")
                }
            }
        }
        drop(self.tx);
        self.thread.join().map_err(|_| anyhow!("writer panicked"))?;
        Ok(())
    }
}
fn products(
    live: &mut Option<Recorder>,
    record: &Option<WriteHandle>,
    view: &Arc<Mutex<View>>,
) -> Result<()> {
    if let Some(live) = live {
        for row in live.take_products() {
            let row = Arc::new(row);
            if let Some(w) = record {
                w.row(row.clone())?;
            }
            let mut v = view.lock();
            if let Some(coverage)=&mut v.coverage {if row.provenance["integration_spectra"].is_null() {
                let status=coverage.observe(&row)?;
                v.compute["coverage"]=status;
            }}
            if v.writer_active
                && row.flags.iter().any(|f| *f != 0)
                && v.recording["start_sample0"]
                    .as_str()
                    .and_then(|s| s.parse::<u64>().ok())
                    .is_some_and(|start| row.end > start)
            {
                v.recording["acquisition_result"] = json!("FAIL");
            }
            v.rows += 1;
            if let Some(display)=&v.display {display.offer(&row);}
            v.product = Some(row);
            v.last = Instant::now();
        }
    }
    Ok(())
}
struct WorkerChannels {
    packets: Receiver<Packet>,
    commands: Receiver<Command>,
    rx_stop: Arc<AtomicBool>,
    mapped: Option<mapped::DataPlane>,
}

fn loaded_models(body: &Value, contract: &Contract, approved: &[Approval]) -> Result<BTreeMap<u16, Value>> {
    let evidence = &body["evidence"];
    let batch = &evidence["model_batch"];
    ensure!(evidence["model_transaction_complete"] == true
        && matches!(batch["state"].as_str(), Some("LOADED" | "PARTIAL_LOADED")),
        "unconfirmed model load evidence");
    if evidence["kind"] == "source" {
        ensure!(evidence["session_id"] == contract.science["source_session_id"]
            && evidence["session_id"].is_string(), "source load evidence session differs");
        return Ok(BTreeMap::new());
    }
    ensure!(evidence["kind"] == "receiver" && evidence["session_id"] == body["observation_id"],
        "model load evidence observation differs");
    let mut loaded = BTreeMap::new();
    for a in approved {
        let receipt = &batch["hardware_receipt"][a.board_id.to_string()];
        if receipt["state"] == "SKIPPED_MISSING_BOARD" {
            continue;
        }
        let end = text(receipt, "queued_until_sample0")?;
        let segment = a.segments.iter().find(|s| s.valid_until_sample0 == end)
            .context("F loaded tail is not approved")?;
        ensure!(receipt["session_id"] == a.receive_session_id, "F load receipt session differs");
        loaded.insert(a.board_id, json!({"segment_id":segment.segment_id,"revision_id":segment.revision_id,
            "valid_until_sample0":end,"batch_id":batch["id"]}));
    }
    Ok(loaded)
}

fn worker<F>(
    config: Config,
    mut c: Contract,
    mut approved: Vec<Approval>,
    view: Arc<Mutex<View>>,
    stop: Arc<AtomicBool>,
    channels: WorkerChannels,
    compute: &mut F,
) -> Result<()>
where
    F: FnMut(&[i16], &[u8], usize) -> Result<(Vec<i64>, Vec<u64>)>,
{
    let WorkerChannels {
        packets,
        commands,
        rx_stop,
        mut mapped,
    } = channels;
    let mut probe = Probe::new(&c);
    let mut packet_approvals = approvals::PacketApprovals::new(&c, &approved)?;
    {
        let mut v = view.lock();
        v.model_tails = approvals::approval_tails(&approved)?;
        if c.science["initial_evidence"]["stage"] == "diagnostic_bootstrap_loaded" {
            v.loaded_models = v.model_tails.iter().map(|(&board, tail)|
                (board, serde_json::to_value(&tail.receiver).unwrap())).collect();
        }
    }
    let mut assembler: Option<Assembler> = None;
    let mut live: Option<Recorder> = None;
    let mut record: Option<WriteHandle> = None;
    let mut last_packet = Instant::now();
    let mut received = false;
    let mut first_deadline = None;
    let mut last_affinity_check = Instant::now();
    let verify_affinity = view.lock().thread_affinity.contains_key("compute");
    loop {
        if verify_affinity && last_affinity_check.elapsed() >= AFFINITY_CHECK_INTERVAL {
            let evidence = affinity::verify_current(config.gpu_cpu)?;
            view.lock()
                .thread_affinity
                .insert("compute".into(), evidence);
            last_affinity_check = Instant::now();
        }
        if view.lock().state == "FAULT" {
            bail!("node subsystem fault")
        }
        if assembler.is_some() {
            let v = view.lock();
            if v.rows > 0 || v.processed>v.origin.unwrap_or(u64::MAX) { first_deadline = None; }
            ensure!(!product_progress_stalled(Instant::now(), v.last, first_deadline),
                "no advancing base products for three seconds after the declared start");
        }
        if stop.load(Ordering::Acquire) {
            if let Some(w) = record.take() {
                w.finish("receiver_fault")?;
            }
            return Ok(());
        }
        if record.as_ref().is_some_and(|w| w.thread.is_finished()) {
            record.take().unwrap().finish("completed")?;
        }
        while let Ok(cmd) = commands.try_recv() {
            let quit = cmd.op == "stop";
            let result = (|| -> Result<Value> {
                match cmd.op.as_str() {
                    "approve" => {
                        let delta = c.science["approval_protocol"] == approvals::APPROVAL_PROTOCOL;
                        ensure!(!delta || cmd.body["approval_protocol"] == approvals::APPROVAL_PROTOCOL,
                            "negotiated model approval protocol required");
                        if delta && cmd.body["evidence"]["stage"] == "loaded" {
                            let loaded = loaded_models(&cmd.body, &c, &approved)?;
                            let mut v = view.lock();
                            for (board, value) in &loaded {
                                if let Some(prior) = v.loaded_models.get(board) {
                                    ensure!(u64str(prior, "valid_until_sample0")? <=
                                        u64str(value, "valid_until_sample0")?, "F load evidence moved backwards");
                                }
                            }
                            if let Some(w) = &record {
                                w.event(json!({"type":"model_loaded","evidence":cmd.body["evidence"]}))?;
                            }
                            v.loaded_models.extend(loaded);
                            update_observation_geometry(&mut v.observation_geometry, &cmd.body["evidence"]);
                            return Ok(json!({"loaded":true}));
                        }
                        let next: Vec<Approval> =
                            serde_json::from_value(cmd.body["approvals"].clone())?;
                        if delta {
                            ensure!(cmd.body["evidence"]["stage"] == "approved_before_hardware",
                                "model approval stage invalid");
                            let source = match text(&cmd.body["evidence"], "kind")? {
                                "receiver" => false,
                                "source" => true,
                                _ => bail!("model approval kind invalid"),
                            };
                            let expected_session = if source {
                                &c.science["source_session_id"]
                            } else {
                                &cmd.body["observation_id"]
                            };
                            ensure!(expected_session.is_string()
                                && cmd.body["evidence"]["session_id"] == *expected_session,
                                "approval evidence session differs");
                            let previous = serde_json::from_value(cmd.body["previous"].clone())?;
                            let closed = if mapped.is_some() {
                                view.lock().processed
                            } else {
                                assembler.as_ref().map(Assembler::closed_before).unwrap_or(0)
                            };
                            let staged = approvals::append_delta(&c, &approved, &previous, next,
                                source, closed)?;
                            let index = approvals::PacketApprovals::new(&c, &staged)?;
                            let tails = approvals::approval_tails(&staged)?;
                            if let Some(w) = &record {
                                w.event(json!({"type":"approval_delta","approvals":cmd.body["approvals"],
                                    "previous":cmd.body["previous"],"evidence":cmd.body["evidence"]}))?;
                            }
                            if let Some(a) = &mut assembler {
                                a.install_approvals(staged.clone(), index.clone());
                            }
                            approved = staged;
                            packet_approvals = index;
                            if let Some(m) = &mut mapped { m.update_approvals(&packet_approvals); }
                            let mut v = view.lock();
                            if let Some(d) = &v.display { d.approve(packet_approvals.clone()); }
                            let result = json!({"approved":true,"tails":tails});
                            v.model_tails = tails;
                            return Ok(result);
                        }
                        approvals::validate_all(&c, &next)?;
                        let mut staged = approved.clone();
                        for a in &next {
                            staged
                                .iter_mut()
                                .find(|x| x.board_id == a.board_id)
                                .context("board")?
                                .extend(a.clone(), &c)?;
                        }
                        if let Some(w) = &record {
                            w.event(json!({"type":"approval","approvals":next,"evidence":cmd.body.get("evidence").cloned().unwrap_or(Value::Null)}))?;
                        }
                        if let Some(a) = &mut assembler {
                            a.update_approvals(next)?;
                        }
                        let next_packet_approvals = approvals::PacketApprovals::new(&c, &staged)?;
                        approved = staged;
                        packet_approvals = next_packet_approvals;
                        if let Some(m)=&mut mapped {m.update_approvals(&packet_approvals);}
                        if let Some(display)=&view.lock().display {display.approve(packet_approvals.clone());}
                        Ok(json!({"approved":true}))
                    }
                    "bind_grid" => {
                        ensure!(assembler.is_none(), "grid already bound");
                        let origin = probe.bind(&c, &cmd.body)?;
                        c.science["spectrum_origin_sample0"] = json!(origin.to_string());
                        c.science["grid_binding"] = json!({"origin_sample0":origin.to_string(),"probe_sha256":cmd.body["probe_sha256"],"probe":probe.frozen});
                        c.start_sample0 = origin.to_string();
                        assembler = Some(Assembler::new_semantic(
                            c.clone(),
                            approved.clone(),
                            REORDER,
                        )?);
                        if mapped.is_some() {
                            let mut lc=c.clone();if lc.integration_spectra.is_none() {lc.dump_ms=100;}
                            live=Some(Recorder::live(lc,config.gpu_batch)?);
                        }
                        let mut v = view.lock();
                        if config.packet_loss_policy=="bounded_missing" {
                            v.coverage=Some(quality::Coverage::new(c.bins().len()/256,c.pairs().len(),if c.integration_spectra.is_some(){(3_200_000_000/c.spectrum_stride()) as usize}else{100},0.99));
                        }
                        first_deadline = Some(first_product_deadline(Instant::now(), origin, v.latest)?);
                        if let Some(n)=c.integration_frames()? {v.integration_spectra=n;v.processed=origin;v.window_start=origin;v.window_end=origin+c.integration_ticks()?;}
                        if let Some(display)=&v.display {display.bind(origin);}
                        v.origin = Some(origin);
                        v.last = Instant::now();
                        v.state = "RECEIVING".into();
                        Ok(json!({"origin_sample0":origin.to_string(),"state":"RECEIVING"}))
                    }
                    "integration" => {
                        ensure!(c.integration_spectra.is_some(),"integer-spectrum receiver required");
                        let n=u64str(&cmd.body,"integration_spectra")?;
                        ensure!((1..=u64::from(u32::MAX)).contains(&n),"integration_spectra exceeds IQ16/int64 range");
                        let v=view.lock();
                        ensure!(v.pending_integration.is_none(),"an integration change is pending");
                        if let Some(expected)=cmd.body.get("expected_integration_revision") {ensure!(decimal(expected.as_str().context("revision string")?)?==v.integration_revision,"integration revision changed");}
                        let width=v.integration_spectra.checked_mul(c.spectrum_stride()).context("integration overflow")?;
                        let safe=v.processed.checked_add((config.prepared_batches as u64+2)*config.gpu_batch as u64*c.spectrum_stride()).context("frontier overflow")?;
                        let next=v.window_end+safe.saturating_sub(v.window_end).div_ceil(width)*width;
                        let at=if cmd.body.get("effective_frame").is_some() {decimal(&c.start_sample0)?.checked_add(u64str(&cmd.body,"effective_frame")?.checked_mul(c.spectrum_stride()).context("frame overflow")?).context("time overflow")?} else {next};
                        ensure!(at>=safe && at>v.window_start,"integration boundary already processed");
                        let change=IntegrationChange{at,spectra:n,revision:v.integration_revision+1};drop(v);
                        durable(&config.data_root.join("integration-plan.json"),&change)?;
                        let event=json!({"type":"integration_scheduled","integration_spectra":n.to_string(),"integration_revision":change.revision.to_string(),"effective_sample0":at.to_string()});
                        if let Some(w)=&record {w.event(event.clone())?;}
                        view.lock().pending_integration=Some(change);
                        Ok(event)
                    }
                    "record/start" => {
                        ensure!(assembler.is_some(), "explicit bind_grid required");
                        ensure!(
                            view.lock().missing_boards.is_empty(),
                            "degraded receiver cannot start another recording"
                        );
                        ensure!(
                            record.is_none() && !view.lock().writer_active,
                            "writer already active"
                        );
                        let id = text(&cmd.body, "recording_id")?.to_owned();
                        let start = u64str(&cmd.body, "start_sample0")?;
                        let duration = cmd.body["duration_seconds"]
                            .as_f64()
                            .context("duration_seconds")?;
                        ensure!(
                            duration.is_finite() && duration > 0.,
                            "duration outside (0,86400]"
                        );
                        let ticks = if cmd.body.get("end_sample0").is_some(){u64str(&cmd.body,"end_sample0")?.checked_sub(start).context("record end precedes start")? as f64}else{duration * 320_000_000.};
                        ensure!(
                            ticks.fract() == 0. && (ticks as u64).is_multiple_of(if c.integration_spectra.is_some(){c.spectrum_stride()}else{BASE}),
                            "duration must use 100 ms grid"
                        );
                        let end = start.checked_add(ticks as u64).context("time overflow")?;
                        ensure!(
                            start >= decimal(&c.start_sample0)?
                                && (start - decimal(&c.start_sample0)?) % if c.integration_spectra.is_some(){c.spectrum_stride()}else{BASE} == 0
                                && start > view.lock().latest,
                            "record start must be a future 100 ms boundary"
                        );
                        let dump = if c.integration_spectra.is_some(){100}else{cmd.body["dump_ms"].as_u64().context("dump_ms")?};
                        ensure!([100, 200, 500, 1000].contains(&dump), "dump_ms");
                        let mut rc = c.clone();
                        rc.observation_id = id.clone();
                        rc.start_sample0 = start.to_string();
                        rc.end_sample0 = end.to_string();
                        rc.dump_ms = dump as u32;
                        if c.integration_spectra.is_some(){let mut v=view.lock();rc.integration_spectra=Some(v.integration_spectra.to_string());rc.science["integration_revision"]=json!(v.integration_revision.to_string());v.record_start=Some(start);v.record_end=Some(end);}
                        rc.science["metadata"] =
                            cmd.body.get("metadata").cloned().unwrap_or(json!({}));
                        rc.science["receiver_observation_id"] = json!(c.observation_id);
                        rc.science["approval_constraints"] = serde_json::to_value(&approved)?;
                        if mapped.is_some() {
                            rc.science["compute"] = view.lock().compute.clone();
                        }
                        rc.science["compute"]["thread_affinity"] =
                            serde_json::to_value(&view.lock().thread_affinity)?;
                        rc.validate()?;
                        {
                            let mut v = view.lock();
                            v.writer_active = true;
                            v.recording = json!({"recording_id":id,"state":"RECORDING","integration_spectra":rc.integration_spectra,"start_sample0":start.to_string(),"deadline_sample0":end.to_string(),"acquisition_result":"PENDING"});
                        }
                        record = Some(WriteHandle::start_on_cpu(
                            config.data_root.join("observations"),
                            rc,
                            view.clone(),
                            mapped.as_ref().map(|_| config.writer_cpu),
                        )?);
                        Ok(view.lock().recording.clone())
                    }
                    "record/stop" => {
                        if c.integration_spectra.is_some() {if let Some(m)=&mut mapped {m.seal_partial(&mut live,&record,&view,"stopped")?;}}
                        if let Some(w) = record.take() {
                            w.finish("stopped")?;
                        }
                        Ok(view.lock().recording.clone())
                    }
                    "stop" => {
                        view.lock().state = "DRAINING".into();
                        if let Some(m) = &mut mapped {
                            while m.poll(
                                &c,
                                &packet_approvals,
                                &mut probe,
                                assembler.is_some(),
                                &mut live,
                                &record,
                                &view,
                                true,
                            )? {}
                        }
                        while let Ok(p) = packets.try_recv() {
                            accept_packet(
                                &config,
                                &c,
                                &packet_approvals,
                                &view,
                                &mut probe,
                                &mut assembler,
                                &mut live,
                                &record,
                                p,
                                compute,
                            )?;
                        }
                        // RX workers have stopped before this command. Drain all accepted packets,
                        // then publish only complete base intervals; a sub-base tail is explicit.
                        if c.integration_spectra.is_some() {if let Some(m)=&mut mapped {m.seal_partial(&mut live,&record,&view,"stopped")?;}}
                        let watermark = view.lock().latest.saturating_add(probe.stride);
                        if let Some(a) = &mut assembler {
                            let frames = a.drain_before(watermark)?;
                            if let Some(l) = &mut live {
                                if c.integration_spectra.is_none() {l.ingest(frames, compute)?;}
                                let origin = decimal(&c.start_sample0)?;
                                let cutoff =
                                    origin + watermark.saturating_sub(origin) / BASE * BASE;
                                if c.integration_spectra.is_none() {l.advance(cutoff, compute)?;}
                            }
                            products(&mut live, &record, &view)?;
                        }
                        if let Some(w) = record.take() {
                            w.finish("receiver_stopped")?;
                        }
                        let v = view.lock();
                        Ok(
                            json!({"state":"IDLE","drained":true,"cutoff_sample0":v.product.as_ref().map(|r|r.end.to_string()),"accepted_through_sample0":v.latest.to_string(),"partial_base_tail":"not_recorded"}),
                        )
                    }
                    _ => bail!("unknown v3 operation"),
                }
            })();
            let failed = result.is_err();
            cmd.reply.send(result.map_err(|e| format!("{e:#}"))).ok();
            if quit && !failed {
                return Ok(());
            }
        }
        if let Some(m) = &mut mapped {
            if !m.poll(
                &c,
                &packet_approvals,
                &mut probe,
                assembler.is_some(),
                &mut live,
                &record,
                &view,
                false,
            )? {
                thread::sleep(Duration::from_micros(200));
            }
            continue;
        }
        let p = match packets.recv_timeout(Duration::from_millis(10)) {
            Ok(p) => p,
            Err(crossbeam_channel::RecvTimeoutError::Timeout) => {
                if received && assembler.is_some() && last_packet.elapsed() > Duration::from_secs(3)
                {
                    bail!("all node input stopped; no data-time cutoff can be inferred")
                };
                continue;
            }
            Err(_) if rx_stop.load(Ordering::Acquire) => {
                // shutdown joins RX before asking compute to drain. The last
                // sender can disappear before that command is enqueued. Keep
                // servicing commands; an intentional closure is not a fault.
                thread::sleep(Duration::from_millis(1));
                continue;
            }
            Err(_) => bail!("receive workers disconnected"),
        };
        received = true;
        last_packet = Instant::now();
        accept_packet(
            &config,
            &c,
            &packet_approvals,
            &view,
            &mut probe,
            &mut assembler,
            &mut live,
            &record,
            p,
            compute,
        )?;
    }
}
#[allow(clippy::too_many_arguments)]
fn accept_packet<F>(
    config: &Config,
    c: &Contract,
    approved: &approvals::PacketApprovals,
    view: &Arc<Mutex<View>>,
    probe: &mut Probe,
    assembler: &mut Option<Assembler>,
    live: &mut Option<Recorder>,
    record: &Option<WriteHandle>,
    p: Packet,
    compute: &mut F,
) -> Result<()>
where
    F: FnMut(&[i16], &[u8], usize) -> Result<(Vec<i64>, Vec<u64>)>,
{
    let (h, _) = Header::decode_datagram(&p.bytes)?;
    if !probe.commissioning.is_empty() {
        let expected = probe.commissioning.iter().find(|e| e.board_id == h.board_id).context("unproven board")?;
        ensure!(h.contract() == expected.contract() && h.independent.receive_session_id == expected.independent.receive_session_id && h.independent.time_mapping_id == expected.independent.time_mapping_id, "common PPS commissioning identity changed");
    }
    // A destination port may be shared. Header identity and the complete UDP
    // tuple select an explicitly approved route; an address alone is insufficient.
    ensure!(
        c.routes.iter().any(|r| r.node_id == c.node_id
            && r.board_id == h.board_id
            && r.block_index == h.block_index
            && r.source_ip == p.source_ip
            && r.destination_ip == p.destination_ip
            && r.source_port == p.source_port
            && r.destination_port == p.destination_port),
        "unapproved packet route"
    );
    if assembler.is_none() && (approved.validate_packet(&h).is_err() || !h.correction_valid()) {
        view.lock().rejected_probe_packets += 1;
        return Ok(());
    }
    let t = c.normalize_sample0(h.board_id, h.sample0)?;
    if assembler.is_some() && t < decimal(&c.start_sample0)? {
        view.lock().late_packets += 1;
        return Ok(());
    }
    {
        let mut v = view.lock();
        if v.missing_boards.contains(&h.board_id) {
            v.quarantined_packets += 1;
            return Ok(());
        }
    }
    if assembler.is_some() {
        approved.validate_packet(&h)?;
    }
    {
        let mut v = view.lock();
        v.latest = v.latest.max(t);
        v.packets += 1;
        v.board_seen.insert(h.board_id, Instant::now());
        v.board_high
            .entry(h.board_id)
            .and_modify(|x| *x = (*x).max(t))
            .or_insert(t);
        if assembler.is_some() {
            let high = v.latest;
            for b in &c.boards {
                if v.board_high
                    .get(&b.board_id)
                    .is_some_and(|last| high.saturating_sub(*last) >= 320_000_000)
                    && v.board_seen
                        .get(&b.board_id)
                        .is_some_and(|seen| seen.elapsed() >= Duration::from_secs(1))
                {
                    v.missing_boards.insert(b.board_id);
                }
            }
            if v.writer_active && !v.missing_boards.is_empty() {
                v.recording["acquisition_result"] = json!("FAIL");
                v.recording["missing_boards"] = json!(v.missing_boards);
            }
        }
    }
    if let Some(a) = assembler {
        if t < decimal(&c.start_sample0)? {
            return Ok(());
        }
        a.push_routed(
            &p.bytes,
            p.source_ip,
            p.source_port,
            p.destination_ip,
            p.destination_port,
        )?;
        let frames = a.ready()?;

        if live.is_none() && !frames.is_empty() {
            let mut lc = c.clone();
            if lc.integration_spectra.is_none() {lc.dump_ms = 100;}
            let origin = decimal(&c.start_sample0)?;
            lc.start_sample0 = (origin + (frames[0].sample0 - origin) / BASE * BASE).to_string();
            *live = Some(Recorder::live(lc, config.gpu_batch)?);
        }
        if let Some(l) = live {
            l.ingest(frames, compute)?;
            products(live, record, view)?;
        }
    } else {
        if let Some(evidence) = probe.packet(c, h)? {
            view.lock().probe = evidence;
        }
    }
    Ok(())
}

type Reply = std::result::Result<Json<Value>, (StatusCode, Json<Value>)>;
fn err(e: impl std::fmt::Display) -> (StatusCode, Json<Value>) {
    (StatusCode::CONFLICT, Json(json!({"error":e.to_string()})))
}
async fn status(State(e): State<Arc<Engine>>) -> Json<Value> {
    Json(e.status())
}
async fn probing(State(e): State<Arc<Engine>>) -> Json<Value> {
    Json(e.view.lock().probe.clone())
}
async fn operation(State(e): State<Arc<Engine>>, UrlPath(id): UrlPath<String>) -> Reply {
    e.receipt(&id).map(Json).map_err(err)
}
async fn action(
    State(e): State<Arc<Engine>>,
    UrlPath(op): UrlPath<String>,
    Json(body): Json<Value>,
) -> Reply {
    let gate = e.gate.clone().lock_owned().await;
    let engine = e.clone();
    tokio::task::spawn_blocking(move || {
        let _gate = gate;
        engine.execute(&op, body)
    })
        .await
        .map_err(err)?
        .map(Json)
        .map_err(err)
}
async fn retired() -> (StatusCode, Json<Value>) {
    (
        StatusCode::GONE,
        Json(
            json!({"error":"current is Hub managed v3 only; legacy scientific files remain readable"}),
        ),
    )
}
async fn live(State(e): State<Arc<Engine>>, Query(q): Query<BTreeMap<String, String>>) -> Reply {
    let own = e.owner.lock();
    let c = own
        .contract
        .as_ref()
        .context("receiver not prepared")
        .map_err(err)?;
    let v = e.view.lock();
    let r = v
        .product
        .as_ref()
        .context("no complete 100 ms base product")
        .map_err(err)?;
    let parse = |key: &str, default: usize| -> Result<usize> {
        Ok(q.get(key)
            .map(|s| s.parse())
            .transpose()?
            .unwrap_or(default))
    };
    let reference = parse("reference", 0).map_err(err)?;
    let target = parse("target", reference).map_err(err)?;
    let pairs = c.pairs();
    let pair = pairs
        .iter()
        .position(|p| *p == [reference.min(target) as u32, reference.max(target) as u32])
        .context("input pair outside map")
        .map_err(err)?;
    let bins = q
        .get("bins")
        .map(|s| {
            s.split(',')
                .map(|x| x.parse::<u32>())
                .collect::<std::result::Result<Vec<_>, _>>()
        })
        .transpose()
        .map_err(err)?
        .unwrap_or_else(|| vec![c.bins()[0]]);
    if bins.len() > 8 {
        return Err(err("at most eight live bins"));
    }
    let owned = c.bins();
    let values=bins.iter().map(|b|{let bi=owned.iter().position(|x|x==b).context("bin not owned by this node")?;let k=bi*pairs.len()+pair;let count=r.count[k];let sign=if reference>target{-1.}else{1.};let mean=if count>0{Some([r.sum[2*k]as f64/count as f64,sign*r.sum[2*k+1]as f64/count as f64])}else{None};Ok(json!({"raw_bin_index":b,"sum":[r.sum[2*k].to_string(),(r.sum[2*k+1]as i128*if reference>target{-1}else{1}).to_string()],"valid_count":count.to_string(),"flags":r.flags[k],"mean":mean}))}).collect::<Result<Vec<_>>>().map_err(err)?;
    Ok(Json(
        json!({"schema":"xengine.node-live.v1","node_id":c.node_id,"observation_id":c.observation_id,"receiver_session_id":c.science["receiver_session_id"],"data_origin":c.data_origin,"time_kind":c.time_kind,"base_dump_ms":if c.integration_spectra.is_none(){json!(100)}else{Value::Null},"integration_spectra":r.provenance["integration_spectra"],"integration_revision":r.provenance["integration_revision"],"start_sample0":r.start.to_string(),"end_sample0":r.end.to_string(),"model_status":v.model_status(Some(c)),"reference":reference,"target":target,"products":values,"age_ms":v.last.elapsed().as_millis() as u64}),
    ))
}
fn router(e: Arc<Engine>) -> Router {
    Router::new()
        .route("/api/monitor/v1/snapshot", get(monitor::snapshot))
        .route("/api/managed/v4/status", get(status))
        .route("/api/managed/v4/probing", get(probing))
        .route("/api/managed/v4/live", get(live))
        .route("/api/managed/v4/operations/{id}", get(operation))
        .route("/api/managed/v4/{*op}", post(action))
        .route("/api/managed/v3/status", get(status))
        .route("/api/managed/v3/probing", get(probing))
        .route("/api/managed/v3/live", get(live))
        .route("/api/managed/v3/operations/{id}", get(operation))
        .route("/api/managed/v3/{*op}", post(retired))
        .route("/api/status", get(status))
        .route("/api/live", get(live))
        .route("/api/record/status", get(status))
        .fallback(retired)
        .layer(axum::extract::DefaultBodyLimit::max(32 * 1024 * 1024))
        .with_state(e)
}
pub async fn run(path: &Path, validate: bool) -> Result<()> {
    let c: Config = serde_yaml::from_slice(&fs::read(path)?)?;
    ensure!(
        c.control_mode == "managed",
        "current only supports Hub managed mode"
    );
    ensure!(
        ["hardware", "simulator"].contains(&c.data_origin.as_str()),
        "current data_origin must be configured hardware or simulator"
    );
    ensure!(
        !c.rx_cpus.is_empty()
            && (1..=4).contains(&c.rx_workers_per_cpu)
            && c.gpu_batch > 0
            && c.gpu_batch <= 4096
            && (1..=64).contains(&c.prepared_batches)
            && (25..=2000).contains(&c.pipeline_lag_ms)
            && ["strict","bounded_missing"].contains(&c.packet_loss_policy.as_str())
            && c.ring_slots >= REORDER as usize + c.gpu_batch,
        "invalid receive geometry"
    );
    ensure!(
        ["auto", "mapped", "staged"].contains(&c.gpu_memory_mode.as_str()),
        "invalid GPU memory mode"
    );
    ensure!(
        c.listen.parse::<std::net::SocketAddr>()?.ip().is_loopback(),
        "managed API must listen on loopback"
    );
    if validate {
        println!(
            "{}",
            json!({"status":"PASS","control_mode":"managed","contract_version":3,"protocol_version":6,"science_schema":"xengine.node-observation.v1","component_contracts_sha256":hex::encode(Sha256::digest(include_bytes!("../../../config/contracts/current.json"))),"requested_affinity":{"rx_cpus":c.rx_cpus,"rx_workers_per_cpu":c.rx_workers_per_cpu,"prepare_cpu":c.prepare_cpu,"gpu_cpu":c.gpu_cpu},"gpu_batch":c.gpu_batch,"prepared_batches":c.prepared_batches,"pipeline_lag_ms":c.pipeline_lag_ms,"packet_loss_policy":c.packet_loss_policy,"gpu_device":c.gpu_device,"gpu_memory_mode":c.gpu_memory_mode,"writer_cpu":c.writer_cpu,"host_affinity_checked":false,"capture_started":false,"device_writes":false})
        );
        return Ok(());
    }
    fs::create_dir_all(&c.data_root)?;
    let lock = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(c.data_root.join("current.lock"))?;
    use std::os::fd::AsRawFd;
    ensure!(
        unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0,
        "another current process owns this data root"
    );
    fs::create_dir_all("/run/xengine")?;
    let mut resource_locks = Vec::new();
    let mut names = vec![format!("gpu-{}.lock", c.gpu_device)];
    let mut unique = BTreeSet::new();
    for interface in std::iter::once(&c.interface).chain(c.additional_interfaces.iter()) {
        ensure!(
            !interface.is_empty() && unique.insert(interface),
            "empty or duplicate configured interface"
        );
        names.push(format!(
            "interface-{}.lock",
            hex::encode(Sha256::digest(interface.as_bytes()))
        ));
    }
    for name in names {
        let f = fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(Path::new("/run/xengine").join(name))?;
        ensure!(
            unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0,
            "another current process owns the interface or GPU"
        );
        resource_locks.push(f);
    }
    let e = Engine::new(c.clone())?;
    let listener = tokio::net::TcpListener::bind(&c.listen).await?;
    axum::serve(listener, router(e.clone()))
        .with_graceful_shutdown(async {
            let mut term =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                    .expect("SIGTERM handler");
            tokio::select! {_ = tokio::signal::ctrl_c()=>{},_ = term.recv()=>{}}
        })
        .await?;
    if let Some(mut p) = e.pipeline.lock().take() {
        p.shutdown(json!({})).ok();
    }
    drop(resource_locks);
    drop(lock);
    Ok(())
}
/// Explicit offline CUDA gate invoked by the one-shot build/qualification queue.
/// This function never opens a NIC or contacts F/Hub.
pub fn gpu_check() -> Result<()> {
    let requested_cpu = std::env::var("XENGINE_GPU_CHECK_CPU")
        .ok()
        .map(|s| s.parse::<usize>())
        .transpose()?;
    let mut thread_affinity = requested_cpu.map(affinity::pin_current).transpose()?;
    let device = std::env::var("XENGINE_GPU_CHECK_DEVICE")
        .ok()
        .map(|s| s.parse::<i32>())
        .transpose()?
        .unwrap_or(0);
    xengine_gpu::memory_info(device)?;
    let identity = xengine_gpu::device_identity(device)?;
    let capabilities = xengine_gpu::memory_capabilities(device)?;
    let memory = xengine_gpu::RingMemory::select(
        &std::env::var("XENGINE_GPU_MEMORY_MODE").unwrap_or("auto".into()),
        capabilities,
    )?;
    let reports = capacity::profiles(memory)?;
    if let Some(cpu) = requested_cpu {
        thread_affinity = Some(affinity::verify_current(cpu)?);
    }
    let pass = reports
        .iter()
        .filter(|r| r["required"] == true)
        .all(|r| r["status"] == "PASS");

    println!(
        "{}",
        json!({"schema":"xengine.node-gpu-gate.v2","memory_mode":memory.name(),"memory_capability_flags":capabilities,"status":if pass{"PASS"}else{"FAIL"},"device":{"index":device,"name":identity.name,"uuid":identity.uuid.iter().map(|b|format!("{b:02x}")).collect::<String>(),"pci_bus_id":identity.pci_bus_id},"thread_affinity":thread_affinity,"required_multiple":1.2,"profiles":reports,"network_qualified":false})
    );
    ensure!(pass, "node CUDA throughput below 1.2x realtime");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use xengine_config::node::{Assignment, Board, Input, Route};
    use xengine_core::{
        approvals::{Segment, Source, SourceInterval},
        node::correlate_exact,
    };
    use xengine_protocol::IndependentIdentity;

    #[test]
    fn incremental_approval_crosses_the_old_limit_and_retains_late_segments() {
        let (c, mut active) = fixture(2, 1, 0, false);
        let segment = |i: u64| Segment {
            revision_id: "1".into(),
            segment_id: (i + 1).to_string(),
            reference_sample0: (i * 640_000_000).to_string(),
            valid_until_sample0: ((i + 1) * 640_000_000).to_string(),
        };
        for board in &mut active {
            board.segments = (0..16_384).map(segment).collect();
        }
        let previous = approvals::approval_tails(&active).unwrap();
        let additions = active.iter().map(|board| {
            let mut delta = board.clone();
            delta.segments = (16_384..16_400).map(segment).collect();
            delta.source.as_mut().unwrap().intervals.clear();
            delta
        }).collect::<Vec<_>>();
        let closed = 16_382 * 640_000_000 + 4096;
        let next = approvals::append_delta(&c, &active, &previous, additions.clone(), false, closed).unwrap();
        for board in &next {
            assert_eq!(board.segments.first(), Some(&segment(16_382)));
            assert_eq!(board.segments.last(), Some(&segment(16_399)));
            assert_eq!(board.segments.len(), 18);
        }
        assert!(approvals::PacketApprovals::new(&c, &next).is_ok());
        assert!(approvals::append_delta(&c, &next, &previous, additions.clone(), false, closed).is_err());
        let mut gap = additions;
        gap[1].segments[0].reference_sample0 = segment(16_384).valid_until_sample0;
        assert!(approvals::append_delta(&c, &active, &previous, gap, false, closed).is_err());
    }
    #[test]
    fn future_grid_binding_keeps_a_bounded_deadline_without_relabelling_the_origin() {
        let now=Instant::now();let origin=10*320_000_000;
        let deadline=first_product_deadline(now,origin,6*320_000_000).unwrap();
        assert_eq!(deadline.duration_since(now),Duration::from_secs(7));
        assert!(!product_progress_stalled(now+Duration::from_secs(6),now,Some(deadline)));
        assert!(product_progress_stalled(deadline,now,Some(deadline)));
        let first=now+Duration::from_secs(5);
        assert!(!product_progress_stalled(first+Duration::from_secs(3),first,None));
        assert!(product_progress_stalled(first+Duration::from_secs(4),first,None));
        assert_eq!(first_product_deadline(now,origin,origin+4096).unwrap().duration_since(now),Duration::from_secs(3));
    }
    #[test]
    fn kernel_loss_counters_survive_the_science_fence_and_science_loss_still_fails() {
        let mut v=View::default();
        v.kernel_statistics(3,2,false).unwrap();
        v.kernel_statistics(0,0,true).unwrap();
        assert_eq!((v.kernel_drops,v.kernel_freezes),(3,2));
        assert_eq!((v.kernel_drops_before_science,v.kernel_freezes_before_science),(3,2));
        assert!(v.kernel_statistics(1,0,true).is_err());
        assert_eq!(v.kernel_drops,4);assert_eq!(v.kernel_drops_before_science,3);
    }
    #[test]
    fn tolerant_kernel_loss_retains_every_counter_without_setting_a_fault() {
        let mut v=View {packet_loss_policy:"bounded_missing".into(),..View::default()};
        v.kernel_statistics(3,2,false).unwrap();v.kernel_statistics(1,1,true).unwrap();
        assert_eq!((v.kernel_drops,v.kernel_freezes),(4,3));
        assert_eq!((v.kernel_drops_before_science,v.kernel_freezes_before_science),(3,2));
        assert!(v.error.is_none());
    }
    #[test]
    fn ingress_local_fanout_omits_idle_sockets_without_changing_ring_ownership() {
        for (boards,blocks,workers) in [(2,16,16),(2,16,32),(4,5,16),(3,3,7),(1,16,16)] {
            let routes=(0..blocks).flat_map(|f|(0..boards).map(move |b|(b as u16,f as u16))).collect::<Vec<_>>();
            let mut sockets=0;
            for b in 0..boards {
                let (members,owners)=ingress_fanout(&routes,&BTreeSet::from([b as u16]),workers);
                sockets+=members.len();assert_eq!(owners.len(),blocks);
                for (board,block,local) in owners {
                    let global=routes.iter().position(|r|*r==(board,block)).unwrap()%workers;
                    assert_eq!(members[local],global);
                }
            }
            if boards==2 && blocks==16 {assert_eq!(sockets,workers,"one useful NIC per worker");}
        }
    }
    #[test]
    fn per_route_receive_workers_can_share_only_explicitly_selected_cpus() {
        let mut config=Config {rx_cpus:vec![5,6,7,8,9,15,16,17],rx_workers_per_cpu:4,..Config::default()};
        let workers=receive_workers(&config,32).unwrap();assert_eq!(workers,32);
        let routes=(0..16).flat_map(|f|[(1,f),(130,f)]).collect::<Vec<_>>();
        for board in [1,130] {
            let (members,owners)=ingress_fanout(&routes,&BTreeSet::from([board]),workers);
            assert_eq!(members.len(),16);
            for (b,block,local) in &owners {
                let worker=members[*local];
                assert_eq!(routes[worker],(*b,*block));
                assert_eq!(owners.iter().filter(|r|r.2==*local).count(),1);
                assert!(config.rx_cpus.contains(&config.rx_cpus[worker%config.rx_cpus.len()]));
            }
        }
        config.rx_workers_per_cpu=0;assert!(receive_workers(&config,32).is_err());
        config.rx_workers_per_cpu=5;assert!(receive_workers(&config,32).is_err());
    }
    fn root(label: &str) -> PathBuf {
        let p = std::env::temp_dir().join(format!(
            "x-v3-{label}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&p).unwrap();
        p
    }
    #[test]
    fn dual_ports_preserve_disjoint_board_ownership() {
        let (mut c, _) = fixture(2, 1, 0, false);
        let mut cfg = Config::default();
        cfg.additional_interfaces = vec!["second100".into()];
        let dest=c.routes.iter().find(|r|r.board_id==1).unwrap().destination_ip.to_string();
        c.science["additional_ingresses"] = json!([{"interface":"second100","destination_ip":dest,"boards":[1]}]);
        let ports=receive_ingresses(&c,&cfg).unwrap();
        assert_eq!(ports[0].1,BTreeSet::from([0]));
        assert_eq!(ports[1].1,BTreeSet::from([1]));
        cfg.additional_interfaces.clear();
        assert!(receive_ingresses(&c,&cfg).is_err());
        cfg.additional_interfaces.push("second100".into());
        c.science["additional_ingresses"][0]["boards"] = json!([1,1]);
        assert!(receive_ingresses(&c,&cfg).is_err());
    }

    pub(super) fn fixture(
        boards: usize,
        nodes: usize,
        node: usize,
        one_input: bool,
    ) -> (Contract, Vec<Approval>) {
        let selected = vec![0, 3, 9, 15];
        let inputs = if one_input { 1 } else { boards * 8 };
        let c = Contract {
            contract_version: 3,
            observation_id: "receiver-1".into(),
            node_id: format!("node-{node}"),
            instance_id: format!("instance-{node}"),
            owner_generation: "9007199254740999".into(),
            sample_rate_hz: 320_000_000,
            center_hz: 200_000_000.,
            fft_length: 4096,
            dump_ms: 100,
            integration_spectra: None,
            start_sample0: "3416".into(),
            end_sample0: u64::MAX.to_string(),
            time_kind: "relative".into(),
            data_origin: "simulator".into(),
            selected_blocks: selected.clone(),
            inputs: (0..inputs)
                .map(|id| Input {
                    id: id as u32,
                    board_id: (id / 8) as u16,
                    board_input: (id % 8) as u8,
                    antenna: format!("antenna-{}", id / 2),
                    polarization: if id % 2 == 0 { "X" } else { "Y" }.into(),
                })
                .collect(),
            boards: (0..boards)
                .map(|b| Board {
                    board_id: b as u16,
                    protocol_version: 6,
                    core_version: "0x0001003a".into(),
                    local_anchor_sample0: (3416 + b as u64 * 4096).to_string(),
                    common_anchor_sample0: "3416".into(),
                    synchronization_id: "offline-common-grid".into(),
                    time_qualified: false,
                    provenance: json!({"data_origin":"simulator"}),
                })
                .collect(),
            assignments: (0..nodes)
                .map(|n| Assignment {
                    node_id: format!("node-{n}"),
                    blocks: selected
                        .iter()
                        .enumerate()
                        .filter(|(i, _)| i % nodes == n)
                        .map(|(_, b)| *b)
                        .collect(),
                })
                .collect(),
            routes: (0..boards)
                .flat_map(|b| {
                    (0..16).map(move |block| Route {
                        board_id: b as u16,
                        block_index: block,
                        source_ip: Ipv4Addr::new(10, 0, 0, b as u8 + 1),
                        source_port: 12001 + block * 31,
                        destination_ip: Ipv4Addr::new(
                            10,
                            1,
                            0,
                            1 + (match block {
                                0 => 0,
                                3 => 1,
                                9 => 2,
                                15 => 3,
                                _ => 0,
                            } % nodes) as u8,
                        ),
                        destination_port: 15000,
                        node_id: format!(
                            "node-{}",
                            match block {
                                0 => 0,
                                3 => 1,
                                9 => 2,
                                15 => 3,
                                _ => 0,
                            } % nodes
                        ),
                    })
                })
                .collect(),
            science: json!({"spectrum_origin_sample0":"3416","receiver_session_id":"receiver-session","topology_revision":"fixture-1","interface":"offline","gpu_device":0,"metadata":{"source_kind":"digital_simulation"},"compute":{"backend":"cpu_oracle","evidence":"offline_test","gpu_verified":false}}),
        };
        let a = (0..boards)
            .map(|b| Approval {
                board_id: b as u16,
                receive_session_id: (100 + b).to_string(),
                time_mapping_id: (200 + b).to_string(),
                time_anchor_sample0: (3416 + b as u64 * 4096).to_string(),
                time_anchor_tai_seconds: "0".into(),
                time_anchor_tai_fraction_ns: "0".into(),
                time_quality: 4,
                configuration_crc32: 0,
                scale_id: 0,
                scale_mode: 0,
                fft_shift: 0,
                segments: vec![Segment {
                    revision_id: "1".into(),
                    segment_id: "1".into(),
                    reference_sample0: "0".into(),
                    valid_until_sample0: "1000000000000".into(),
                }],
                source: Some(Source {
                    source_epoch: (300 + b).to_string(),
                    intervals: vec![SourceInterval {
                        model_id: "1".into(),
                        reference_sample0: "0".into(),
                        valid_until_sample0: "1000000000000".into(),
                    }],
                }),
            })
            .collect();
        (c, a)
    }
    pub(super) fn packet(c: &Contract, a: &Approval, block: u16, common: u64) -> Packet {
        let b = c.boards.iter().find(|b| b.board_id == a.board_id).unwrap();
        let local = common + decimal(&b.local_anchor_sample0).unwrap() - 3416;
        let mut h = Header::new_with_sample_rate(a.board_id, block, 0, c.sample_rate_hz).unwrap();
        h.version = 6;
        h.sample0 = local;
        h.model_tag = 1;
        h.correction_id = 1;
        h.correction_flags = 1;
        h.effective_sample0 = 0;
        h.model_reference_sample0 = 0;
        h.model_valid_until_sample0 = 1_000_000_000_000;
        h.configuration_crc32 = 0;
        h.scale_id = 0;
        h.scale_mode = 0;
        h.fft_shift = 0;
        h.source_epoch = decimal(&a.source.as_ref().unwrap().source_epoch).unwrap();
        h.source_model_id = 1;
        h.independent = IndependentIdentity {
            receive_session_id: decimal(&a.receive_session_id).unwrap(),
            time_mapping_id: decimal(&a.time_mapping_id).unwrap(),
            time_anchor_sample0: decimal(&a.time_anchor_sample0).unwrap(),
            independent_quality: (0x104u64 << 32) | 1,
            source_reference_sample0: 0,
            source_valid_until_sample0: 1_000_000_000_000,
            ..Default::default()
        };
        let mut bytes = h.encode();
        for _ in 0..256 {
            for lane in 0..8 {
                let n = (u32::from(a.board_id) * 8 + lane + 1) as i16;
                bytes.extend(n.to_le_bytes());
                bytes.extend((-n).to_le_bytes());
            }
        }
        let route = c
            .routes
            .iter()
            .find(|r| r.board_id == a.board_id && r.block_index == block)
            .unwrap();
        Packet {
            bytes,
            source_ip: route.source_ip,
            source_port: route.source_port,
            destination_ip: route.destination_ip,
            destination_port: route.destination_port,
        }
    }
    #[test]
    fn full_kernel_block_ahead_of_other_rx_workers_preserves_all_sixteen_blocks() {
        let (mut c, approvals) = fixture(1, 1, 0, false);
        c.selected_blocks = (0..16).collect();
        c.assignments[0].blocks = c.selected_blocks.clone();
        let origin = decimal(&c.start_sample0).unwrap();
        // 1 MiB TPACKET block: ~123 SPEC6 packets. Deliver 124 from each
        // frequency worker before scheduling the next worker, as receive_batch
        // does. The previous 64-spectrum window prematurely closed valid data.
        let batch = 124;
        let mut assembler = Assembler::new_semantic(c.clone(), approvals.clone(), REORDER).unwrap();
        let mut frames = Vec::new();
        for block in 0..16 {
            for t in 0..batch {
                let p = packet(&c, &approvals[0], block, origin + t * 4096);
                assembler
                    .push_routed(
                        &p.bytes,
                        p.source_ip,
                        p.source_port,
                        p.destination_ip,
                        p.destination_port,
                    )
                    .unwrap();
                frames.extend(assembler.ready().unwrap());
            }
        }
        frames.extend(assembler.drain_before(origin + batch * 4096).unwrap());
        assert_eq!(frames.len(), batch as usize);
        for frame in frames {
            assert_eq!(frame.blocks.len(), 16);
            for block in frame.blocks {
                assert_eq!(block.valid, [1; 8]);
                assert_eq!(block.flags, [0; 8]);
            }
        }
        assert_eq!(assembler.counters.accepted, batch * 16);
        assert_eq!(assembler.counters.late, 0);
        assert_eq!(assembler.counters.missing_blocks, 0);
    }

    #[test]
    fn startup_failure_stops_and_joins_all_workers() {
        let stop = Arc::new(AtomicBool::new(false));
        let rx_stop = Arc::new(AtomicBool::new(false));
        let mut starting = StartingThreads {
            stop: stop.clone(),
            rx_stop: rx_stop.clone(),
            handles: Vec::new(),
            committed: false,
        };
        let (done, results) = bounded(2);
        for flag in [stop, rx_stop] {
            let done = done.clone();
            starting.handles.push(thread::spawn(move || {
                while !flag.load(Ordering::Acquire) {
                    thread::sleep(Duration::from_millis(1));
                }
                done.send(()).unwrap();
            }));
        }
        drop(starting);
        assert_eq!(
            results.try_iter().count(),
            2,
            "startup must join, not detach"
        );
    }

    #[test]
    fn invalid_cpu_placement_fails_before_any_nic_or_gpu_setup() {
        let cpu = affinity::current_mask().unwrap()[0];
        let config = Config {
            rx_cpus: vec![cpu],
            gpu_cpu: cpu,
            interface: "must-not-open".into(),
            ..Config::default()
        };
        let (c, approvals) = fixture(1, 1, 0, false);
        let view = Arc::new(Mutex::new(View::default()));
        let error = Pipeline::start(&config, c, approvals, view.clone())
            .err()
            .unwrap();
        assert!(error.to_string().contains("overlaps"));
        assert!(view.lock().thread_affinity.is_empty());
        assert!(view.lock().compute.is_null());
    }

    #[test]
    fn compute_worker_rejects_changed_actual_affinity() {
        let allowed = affinity::current_mask().unwrap();
        if allowed.len() < 2 {
            return;
        }
        thread::spawn(move || {
            let view = Arc::new(Mutex::new(View::default()));
            view.lock()
                .thread_affinity
                .insert("compute".into(), affinity::pin_current(allowed[0]).unwrap());
            // Emulate an external taskset changing this worker after readiness.
            let mut set = unsafe { std::mem::zeroed::<libc::cpu_set_t>() };
            unsafe { libc::CPU_SET(allowed[1], &mut set) };
            assert_eq!(
                unsafe { libc::sched_setaffinity(0, std::mem::size_of_val(&set), &set) },
                0
            );
            let config = Config {
                gpu_cpu: allowed[0],
                ..Config::default()
            };
            let (c, a) = fixture(1, 1, 0, false);
            let (_packets, rx) = bounded(1);
            let (_commands, commands) = bounded(1);
            let error = worker(
                config,
                c,
                a,
                view,
                Arc::new(AtomicBool::new(false)),
                WorkerChannels {
                    mapped: None,
                    packets: rx,
                    commands,
                    rx_stop: Arc::new(AtomicBool::new(false)),
                },
                &mut |_, _, _| -> Result<(Vec<i64>, Vec<u64>)> {
                    panic!("no data or GPU in affinity test")
                },
            )
            .unwrap_err();
            assert!(error.to_string().contains("CPU affinity mismatch"));
        })
        .join()
        .unwrap();
    }

    #[test]
    #[cfg(feature = "cuda")]
    #[ignore = "explicit native CPU+GPU packet-path throughput, no NIC or hardware source"]
    fn full_packet_pipeline_throughput() {
        super::mapped_tests::full_pipeline_profiles();
    }

    #[test]
    #[ignore = "explicit native CPU throughput measurement, not hardware qualification"]
    fn probe_packet_throughput() {
        for history in [1, 32, 2048] {
            let (mut c, mut a) = fixture(1, 1, 0, false);
            c.selected_blocks = (0..16).collect();
            c.assignments[0].blocks = c.selected_blocks.clone();
            let width = 640_000_000u64;
            a[0].segments = (0..history)
                .map(|n| approvals::Segment {
                    revision_id: "1".into(),
                    segment_id: (n + 1).to_string(),
                    reference_sample0: (n * width).to_string(),
                    valid_until_sample0: ((n + 1) * width).to_string(),
                })
                .collect();
            a[0].source.as_mut().unwrap().intervals = (0..history)
                .map(|n| approvals::SourceInterval {
                    model_id: (n + 1).to_string(),
                    reference_sample0: (n * width).to_string(),
                    valid_until_sample0: ((n + 1) * width).to_string(),
                })
                .collect();
            let packet_approvals = approvals::PacketApprovals::new(&c, &a).unwrap();
            let mut probe = Probe::new(&c);
            let config = Config::default();
            let view = Arc::new(Mutex::new(View::default()));
            let mut assembler = None;
            let mut live = None;
            let start = (history - 1) * width;
            let mut templates = Vec::new();
            for t in [start + 3416, start + 7512] {
                for block in 0..16 {
                    let mut p = packet(&c, &a[0], block, t);
                    let (mut h, _) = Header::decode_datagram(&p.bytes).unwrap();
                    h.correction_id = history;
                    h.source_model_id = history;
                    h.model_reference_sample0 = start;
                    h.model_valid_until_sample0 = start + width;
                    h.effective_sample0 = start;
                    h.independent.source_reference_sample0 = start;
                    h.independent.source_valid_until_sample0 = start + width;
                    p.bytes[..256].copy_from_slice(&h.encode());
                    templates.push(p);
                }
            }
            let count = 100_000;
            let began = Instant::now();
            for i in 0..count {
                let p = &templates[i % templates.len()];
                accept_packet(
                    &config,
                    &c,
                    &packet_approvals,
                    &view,
                    &mut probe,
                    &mut assembler,
                    &mut live,
                    &None,
                    Packet {
                        bytes: p.bytes.clone(),
                        source_ip: p.source_ip,
                        source_port: p.source_port,
                        destination_ip: p.destination_ip,
                        destination_port: p.destination_port,
                    },
                    &mut |_, _, _| panic!("probe must not run correlation"),
                )
                .unwrap();
            }
            let elapsed = began.elapsed().as_secs_f64();
            assert_eq!(view.lock().packets, count as u64);
            assert_eq!(probe.frozen.as_ref().unwrap()["ready"], true);
            eprintln!("simulated SPEC6 probe, {history} approved segments: {count} packets in {elapsed:.6}s, {:.3} Mpps, {:.3}x 8-input full-band packet rate", count as f64/elapsed/1e6, count as f64/elapsed/1_250_000.);
        }
    }

    #[test]
    fn compiled_approvals_preserve_wire_admission_with_long_history() {
        let (c, mut a) = fixture(1, 1, 0, false);
        let width = 640_000_000u64;
        a[0].segments = (0..2048)
            .map(|n| approvals::Segment {
                revision_id: "1".into(),
                segment_id: (n + 1).to_string(),
                reference_sample0: (n * width).to_string(),
                valid_until_sample0: ((n + 1) * width).to_string(),
            })
            .collect();
        a[0].source.as_mut().unwrap().intervals = (0..2048)
            .map(|n| approvals::SourceInterval {
                model_id: (n + 1).to_string(),
                reference_sample0: (n * width).to_string(),
                valid_until_sample0: ((n + 1) * width).to_string(),
            })
            .collect();
        let compiled = approvals::PacketApprovals::new(&c, &a).unwrap();
        for index in [0, 31, 2047] {
            let start = index * width;
            let p = packet(&c, &a[0], 0, start + 3416);
            let (mut h, _) = Header::decode_datagram(&p.bytes).unwrap();
            h.correction_id = index + 1;
            h.source_model_id = index + 1;
            h.model_reference_sample0 = start;
            h.model_valid_until_sample0 = start + width;
            h.effective_sample0 = start;
            h.independent.source_reference_sample0 = start;
            h.independent.source_valid_until_sample0 = start + width;
            assert!(compiled.validate_packet(&h).is_ok());
            let bytes = h.encode();
            for word in 0..32 {
                for byte in [0, 4, 7] {
                    let mut altered = bytes.clone();
                    altered[word * 8 + byte] ^= 1;
                    if let Ok(header) = Header::decode(&altered) {
                        assert_eq!(
                            compiled.validate_packet(&header).is_ok(),
                            approvals::validate_packet(&c, &a, &header).is_ok(),
                            "word {word}, byte {byte}"
                        );
                    }
                }
            }
        }
        a[0].segments.swap(0, 1);
        assert!(approvals::PacketApprovals::new(&c, &a).is_err());
    }

    #[test]
    fn probe_publishes_each_pair_once_even_for_bursty_port_delivery() {
        let (c, a) = fixture(1, 1, 0, false);
        let mut probe = Probe::new(&c);
        let blocks = c.assignments[0].blocks.clone();
        let mut publications = 0;
        for block in &blocks {
            for spectrum in 0..512 {
                let p = packet(&c, &a[0], *block, 3416 + spectrum * 4096);
                let (h, _) = Header::decode_datagram(&p.bytes).unwrap();
                if let Some(evidence) = probe.packet(&c, h).unwrap() {
                    publications += 1;
                    assert_eq!(spectrum, 1);
                    assert_eq!(evidence["evidence"].as_array().unwrap().len(), publications);
                }
            }
        }
        assert_eq!(publications, blocks.len());
        assert_eq!(probe.frozen.as_ref().unwrap()["ready"], true);
        let hash = probe.frozen.as_ref().unwrap()["probe_sha256"].clone();
        for block in blocks {
            let p = packet(&c, &a[0], block, 3416 + 1024 * 4096);
            let (h, _) = Header::decode_datagram(&p.bytes).unwrap();
            assert!(probe.packet(&c, h).unwrap().is_none());
        }
        assert_eq!(probe.frozen.as_ref().unwrap()["probe_sha256"], hash);
    }

    #[test]
    fn semantic_approval_probe_and_exact_arbitrary_route_matrix() {
        for (boards, nodes, one) in [(1, 1, true), (1, 4, false), (4, 1, false), (4, 4, false)] {
            for node in 0..nodes {
                let (mut c, a) = fixture(boards, nodes, node, one);
                c.validate_live().unwrap();
                approvals::validate_all(&c, &a).unwrap();
                let blocks = c.assignments[node].blocks.clone();
                let mut probe = Probe::new(&c);
                for t in [3416, 7512] {
                    for approval in &a {
                        for &block in &blocks {
                            let p = packet(&c, approval, block, t);
                            let (h, _) = Header::decode_datagram(&p.bytes).unwrap();
                            approvals::validate_packet(&c, &a, &h).unwrap();
                            probe.packet(&c, h).unwrap();
                        }
                    }
                }
                let frozen = probe.frozen.clone().unwrap();
                assert_eq!(
                    frozen["evidence"].as_array().unwrap().len(),
                    boards * blocks.len()
                );
                assert!(probe
                    .bind(
                        &c,
                        &json!({"origin_sample0":"7513","probe_sha256":frozen["probe_sha256"]})
                    )
                    .is_err());
                probe
                    .bind(
                        &c,
                        &json!({"origin_sample0":"7512","probe_sha256":frozen["probe_sha256"]}),
                    )
                    .unwrap();
                c.start_sample0 = "7512".into();
                c.end_sample0 = (7512 + 3 * 4096).to_string();
                c.science["spectrum_origin_sample0"] = json!("7512");
                c.science["approval_constraints"] = serde_json::to_value(&a).unwrap();
                c.science["grid_binding"] = json!({"origin_sample0":"7512","probe_sha256":frozen["probe_sha256"],"probe":frozen});
                let mut assembler = Assembler::new_semantic(c.clone(), a.clone(), 8).unwrap();
                let mut rejected = packet(&c, &a[0], blocks[0], 7512);
                rejected.source_port += 1;
                assert!(assembler
                    .push_routed(
                        &rejected.bytes,
                        rejected.source_ip,
                        rejected.source_port,
                        rejected.destination_ip,
                        rejected.destination_port
                    )
                    .is_err());
                for t in [2, 0, 1] {
                    for approval in a.iter().rev() {
                        for &block in &blocks {
                            if boards == 4 && approval.board_id == 3 && t == 1 {
                                continue;
                            }
                            let p = packet(&c, approval, block, 7512 + t * 4096);
                            assembler
                                .push_routed(
                                    &p.bytes,
                                    p.source_ip,
                                    p.source_port,
                                    p.destination_ip,
                                    p.destination_port,
                                )
                                .unwrap();
                        }
                    }
                }
                let frames = assembler
                    .drain_before(decimal(&c.end_sample0).unwrap())
                    .unwrap();
                assert_eq!(frames.len(), 3);
                let out = root("matrix");
                let mut recorder = Recorder::new(&out, c.clone(), 4).unwrap();
                recorder
                    .event(&json!({"type":"approval","approvals":a}))
                    .unwrap();
                let mut binding = c.science["grid_binding"].clone();
                binding["type"] = json!("bind_grid");
                recorder.event(&binding).unwrap();
                recorder.event(&json!({"type":"record_start","recording_id":c.observation_id,"start_sample0":c.start_sample0,"end_sample0":c.end_sample0})).unwrap();
                let mut cpu =
                    |iq: &[i16], mask: &[u8], n| correlate_exact(iq, mask, n, 256, c.inputs.len());
                recorder.ingest(frames, &mut cpu).unwrap();
                let path = recorder
                    .finish(decimal(&c.end_sample0).unwrap(), "completed", &mut cpu)
                    .unwrap();
                let report = xengine_output::observation::review(&path).unwrap();
                assert_eq!(report["pairs"], c.pairs().len());
                assert_eq!(
                    report["acquisition_result"],
                    if boards == 4 { "FAIL" } else { "PASS" }
                );
                let f = hdf5::File::open(&path).unwrap();
                let count = f
                    .dataset("visibility/valid_count")
                    .unwrap()
                    .read_raw::<u64>()
                    .unwrap();
                let sum = f
                    .dataset("visibility/sum")
                    .unwrap()
                    .read_raw::<i64>()
                    .unwrap();
                for (p, [left, right]) in c.pairs().iter().enumerate() {
                    let expected = if boards == 4 && (*left >= 24 || *right >= 24) {
                        2
                    } else {
                        3
                    };
                    assert_eq!(count[p], expected);
                    assert_eq!(
                        sum[p * 2],
                        2 * (*left as i64 + 1) * (*right as i64 + 1) * expected as i64
                    );
                    assert_eq!(sum[p * 2 + 1], 0);
                }
                drop(f);
                if std::env::var_os("XENGINE_KEEP_V3_FIXTURES").is_some() {
                    println!("V3_FIXTURE={}", path.display());
                } else {
                    fs::remove_dir_all(out).unwrap();
                }
            }
        }
    }
    #[test]
    fn hardware_gate_single_input_and_approval_history() {
        let (mut c, _a) = fixture(4, 1, 0, false);
        c.data_origin = "hardware".into();
        for b in &mut c.boards {
            b.time_qualified = true;
        }
        c.time_kind = "tai".into();
        assert!(c
            .validate_live()
            .unwrap_err()
            .to_string()
            .contains("HARDWARE_COMMON_TIME_UNQUALIFIED"));
        let (c, a) = fixture(1, 1, 0, true);
        let mut old = a[0].clone();
        let mut changed = old.clone();
        changed.source.as_mut().unwrap().source_epoch = "999".into();
        assert!(old.extend(changed, &c).is_err());
        let _ = a;
    }
    #[test]
    fn durable_unknown_operations_never_replay() {
        let dir = root("receipts");
        let e = Engine::new(Config {
            data_root: dir.clone(),
            ..Default::default()
        })
        .unwrap();
        let b = json!({"observation_id":"x","owner_generation":"1","operation_id":"uncertain"});
        let hash = digest(&json!({"operation":"stop","body":b}));
        durable(&e.operation_path("uncertain"),&json!({"operation_id":"uncertain","state":"PENDING","request_sha256":hash,"result":null})).unwrap();
        assert_eq!(e.execute("stop", b.clone()).unwrap()["state"], "UNKNOWN");
        let mut different = b;
        different["observation_id"] = json!("y");
        assert!(e.execute("stop", different).is_err());
        assert_eq!(e.receipt("missing").unwrap()["state"], "NOT_FOUND");
        fs::remove_dir_all(dir).unwrap();
    }
    #[test]
    fn intentional_rx_close_waits_for_stop_and_unexpected_disconnect_faults() {
        for intentional in [false, true] {
            let (c, approvals) = fixture(1, 1, 0, true);
            let view = Arc::new(Mutex::new(View::default()));
            view.lock().state = "PROBING".into();
            let (packets, rx) = bounded(1);
            let (commands, control) = bounded(1);
            let worker = thread::spawn(move || {
                worker(
                    Config::default(),
                    c,
                    approvals,
                    view,
                    Arc::new(AtomicBool::new(false)),
                    WorkerChannels {
                        mapped: None,
                        packets: rx,
                        commands: control,
                        rx_stop: Arc::new(AtomicBool::new(intentional)),
                    },
                    &mut |_, _, _| -> Result<(Vec<i64>, Vec<u64>)> {
                        panic!("no packets expected")
                    },
                )
            });
            drop(packets);
            if intentional {
                thread::sleep(Duration::from_millis(30));
                assert!(
                    !worker.is_finished(),
                    "normal RX shutdown killed compute before drain"
                );
                let (reply, result) = bounded(1);
                commands
                    .send(Command {
                        op: "stop".into(),
                        body: json!({}),
                        reply,
                    })
                    .unwrap();
                let stopped = result
                    .recv_timeout(Duration::from_secs(1))
                    .unwrap()
                    .unwrap();
                assert_eq!(stopped["drained"], true);
                worker.join().unwrap().unwrap();
            } else {
                assert!(worker
                    .join()
                    .unwrap()
                    .unwrap_err()
                    .to_string()
                    .contains("receive workers disconnected"));
            }
        }
    }

    #[test]
    fn continuous_worker_reuses_calculation_for_repeated_recordings() {
        let (c, a) = fixture(1, 1, 0, true);
        let dir = root("repeated");
        let config = Config {
            data_root: dir.clone(),
            gpu_batch: 4,
            ..Default::default()
        };
        let view = Arc::new(Mutex::new(View::default()));
        view.lock().state = "PROBING".into();
        let stop = Arc::new(AtomicBool::new(false));
        let (tx, rx) = bounded(128);
        let (cmd_tx, commands) = bounded(16);
        let v = view.clone();
        let s = stop.clone();
        let wc = c.clone();
        let wa = a.clone();
        let handle = thread::spawn(move || {
            worker(
                config,
                wc,
                wa,
                v,
                s,
                WorkerChannels {
                    mapped: None,
                    packets: rx,
                    commands,
                    rx_stop: Arc::new(AtomicBool::new(false)),
                },
                &mut |iq, mask, n| correlate_exact(iq, mask, n, 256, 1),
            )
        });
        let wait = |predicate: &dyn Fn() -> bool| {
            let limit = Instant::now() + Duration::from_secs(5);
            while !predicate() {
                assert!(
                    Instant::now() < limit,
                    "worker deadline; status={}",
                    view.lock().state
                );
                thread::sleep(Duration::from_millis(1));
            }
        };
        let send = |op: &str, body: Value| -> Value {
            let (tx, rx) = bounded(1);
            cmd_tx
                .send(Command {
                    op: op.into(),
                    body,
                    reply: tx,
                })
                .unwrap();
            rx.recv_timeout(Duration::from_secs(5)).unwrap().unwrap()
        };
        for common in [3416, 7512] {
            for block in &c.assignments[0].blocks {
                tx.send(packet(&c, &a[0], *block, common)).unwrap();
            }
        }
        wait(&|| view.lock().probe["ready"] == true);
        let hash = view.lock().probe["probe_sha256"].clone();
        send(
            "bind_grid",
            json!({"origin_sample0":"7512","probe_sha256":hash}),
        );
        let origin = 7512;
        let feed = |offset: u64| {
            let common = origin + offset.div_ceil(4096) * 4096;
            for block in &c.assignments[0].blocks {
                tx.send(packet(&c, &a[0], *block, common)).unwrap();
            }
        };
        for (number, start) in [(1, BASE), (2, 3 * BASE)] {
            send(
                "record/start",
                json!({"recording_id":format!("record-{number}"),"start_sample0":(origin+start).to_string(),"duration_seconds":0.1,"dump_ms":100,"metadata":{"test":"offline_sparse"}}),
            );
            if number == 1 {
                feed(8192);
            }
            feed(start);
            feed(start + BASE);
            feed(start + BASE + (REORDER + 1) * 4096);
            wait(&|| !view.lock().writer_active);
            assert_eq!(view.lock().state, "RECEIVING");
            assert_eq!(
                view.lock().recording["recording_id"],
                format!("record-{number}")
            );
            assert_eq!(view.lock().recording["acquisition_result"], "FAIL");
            let path = dir.join(format!("observations/record-{number}/node-0.h5"));
            let report = xengine_output::observation::review(&path).unwrap();
            assert_eq!(report["complete"], true);
            assert_eq!(report["rows"], 1);
        }
        send("stop", json!({}));
        handle.join().unwrap().unwrap();
        assert_eq!(fs::read_dir(dir.join("observations")).unwrap().count(), 2);
        fs::remove_dir_all(dir).unwrap();
    }
    #[test]
    fn probing_rejects_startup_and_quarantine_preserves_healthy_boards() {
        let (mut c, a) = fixture(4, 1, 0, false);
        c.selected_blocks = vec![0];
        c.assignments[0].blocks = vec![0];
        let packet_approvals = approvals::PacketApprovals::new(&c, &a).unwrap();
        let view = Arc::new(Mutex::new(View::default()));
        let mut probe = Probe::new(&c);
        let mut assembler = None;
        let mut live = None;
        let record = None;
        let cfg = Config {
            gpu_batch: 4,
            ..Default::default()
        };
        let mut cpu =
            |iq: &[i16], mask: &[u8], n| correlate_exact(iq, mask, n, 256, c.inputs.len());
        let mut startup = packet(&c, &a[0], 0, 3416);
        startup.bytes[128..136].copy_from_slice(&0u64.to_le_bytes());
        accept_packet(
            &cfg,
            &c,
            &packet_approvals,
            &view,
            &mut probe,
            &mut assembler,
            &mut live,
            &record,
            startup,
            &mut cpu,
        )
        .unwrap();
        assert_eq!(view.lock().rejected_probe_packets, 1);
        assert!(probe.frozen.is_none());
        for common in [3416, 7512] {
            for approval in &a {
                accept_packet(
                    &cfg,
                    &c,
                    &packet_approvals,
                    &view,
                    &mut probe,
                    &mut assembler,
                    &mut live,
                    &record,
                    packet(&c, approval, 0, common),
                    &mut cpu,
                )
                .unwrap();
            }
        }
        assert!(probe.frozen.is_some());
        assembler = Some(Assembler::new_semantic(c.clone(), a.clone(), 8).unwrap());
        // One dropped block for one spectrum is coverage loss, not whole-board loss.
        for approval in &a[..3] {
            accept_packet(
                &cfg,
                &c,
                &packet_approvals,
                &view,
                &mut probe,
                &mut assembler,
                &mut live,
                &record,
                packet(&c, approval, 0, 11608),
                &mut cpu,
            )
            .unwrap();
        }
        assert!(view.lock().missing_boards.is_empty());
        view.lock()
            .board_seen
            .insert(3, Instant::now() - Duration::from_secs(2));
        let future = 3416 + (320_000_000u64 + 8192).div_ceil(4096) * 4096;
        for approval in &a[..3] {
            accept_packet(
                &cfg,
                &c,
                &packet_approvals,
                &view,
                &mut probe,
                &mut assembler,
                &mut live,
                &record,
                packet(&c, approval, 0, future),
                &mut cpu,
            )
            .unwrap();
        }
        assert_eq!(
            view.lock()
                .missing_boards
                .iter()
                .copied()
                .collect::<Vec<_>>(),
            vec![3]
        );
        let mut expired = packet(&c, &a[3], 0, future + 4096);
        expired.bytes[128..136].copy_from_slice(&0u64.to_le_bytes());
        accept_packet(
            &cfg,
            &c,
            &packet_approvals,
            &view,
            &mut probe,
            &mut assembler,
            &mut live,
            &record,
            expired,
            &mut cpu,
        )
        .unwrap();
        assert_eq!(view.lock().quarantined_packets, 1);
    }
    #[tokio::test]
    async fn managed_http_retirement_and_receipt_fencing() {
        let dir = root("http");
        let engine = Engine::new(Config {
            data_root: dir.clone(),
            ..Default::default()
        })
        .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server =
            tokio::spawn(async move { axum::serve(listener, router(engine)).await.unwrap() });
        let client = reqwest::Client::new();
        let status: Value = client
            .get(format!("{url}/api/managed/v3/status"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(status["schema"], "xengine.managed.v3");
        assert_eq!(status["state"], "IDLE");
        assert_eq!(status["running"], false);
        for path in [
            "/api/managed/prepare",
            "/api/managed/v3/stop",
            "/api/observation/start",
            "/api/fengine/correction",
        ] {
            assert_eq!(
                client
                    .post(format!("{url}{path}"))
                    .json(&json!({}))
                    .send()
                    .await
                    .unwrap()
                    .status(),
                StatusCode::GONE
            );
        }
        let body = json!({"observation_id":"no-owner","owner_generation":"1","operation_id":"op-invalid-stop"});
        let first: Value = client
            .post(format!("{url}/api/managed/v4/stop"))
            .json(&body)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(first["state"], "FAILED");
        let second: Value = client
            .post(format!("{url}/api/managed/v4/stop"))
            .json(&body)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(first, second);
        let receipt: Value = client
            .get(format!("{url}/api/managed/v4/operations/op-invalid-stop"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(receipt, first);
        server.abort();
        fs::remove_dir_all(dir).unwrap();
    }
    #[test]
    fn observation_geometry_extracts_and_updates_from_science_and_loaded_evidence() {
        let (mut c, _) = tests::fixture(1, 1, 0, false);
        assert!(initial_observation_geometry(&c).is_null());
        c.science["environment"] = json!({
            "array": {
                "origin": {"longitude_deg": 116.0, "latitude_deg": 40.0, "height_m": 50.0},
                "reference_antenna": "A0",
                "antennas": [{"id": "A0", "enu_m": [0.0, 0.0, 0.0]}]
            },
            "band_hz": [180_000_000.0, 220_000_000.0],
            "time": {"kind": "simulated", "utc": "2026-12-06T08:00:00Z"}
        });
        c.science["model"] = json!({
            "revision_id": "1",
            "purpose": "receiver",
            "target": {"frame": "icrs", "ra_deg": 180.0, "dec_deg": 30.0},
            "compensation": "tracking",
            "board_times": [{"board_id": 0, "time": {"kind": "simulated", "anchor_sample0": "0", "anchor_tai_ns": "1796544000000000000", "batch_start_sample0": "320000000"}}],
            "input_map": [{"global_input": 0}]
        });
        c.science["initial_evidence"] = json!({
            "source": {
                "configuration": {
                    "session": {
                        "target": {"frame": "icrs", "ra_deg": 180.0, "dec_deg": 30.0},
                        "tone_hz": 220_000_000
                    }
                }
            }
        });
        let mut geom = initial_observation_geometry(&c);
        assert_eq!(geom["schema"], "xengine.observation-geometry.v1");
        assert_eq!(geom["array"]["reference_antenna"], "A0");
        assert_eq!(geom["receiver"]["compensation"], "tracking");
        assert!(geom["receiver"].get("input_map").is_none());
        assert_eq!(geom["receiver"]["time_anchor"]["kind"], "simulated");
        assert_eq!(geom["source"]["tone_hz"], 220_000_000);

        let ev_rx = json!({
            "kind": "receiver",
            "model_batch": {"payload": {"request": {
                "revision_id": "2",
                "target": {"frame": "icrs", "ra_deg": 185.0, "dec_deg": 32.0},
                "compensation": "off"
            }}}
        });
        update_observation_geometry(&mut geom, &ev_rx);
        assert_eq!(geom["receiver"]["revision_id"], "2");
        assert_eq!(geom["receiver"]["compensation"], "off");
        assert_eq!(geom["array"]["reference_antenna"], "A0");

        let ev_src = json!({
            "kind": "source",
            "model_batch": {"payload": {"request": {
                "revision_id": "3",
                "target": {"frame": "icrs", "ra_deg": 190.0, "dec_deg": 28.0},
                "tone_hz": 240_000_000
            }}}
        });
        update_observation_geometry(&mut geom, &ev_src);
        assert_eq!(geom["source"]["revision_id"], "3");
        assert_eq!(geom["source"]["target"]["ra_deg"], 190.0);
    }
}
