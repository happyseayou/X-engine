//! Owned, bounded post-correlation background Processor. Raw visibility is
//! received directly from X; this process never controls X or the F hardware.
mod bundle;
mod engine;
mod fit;
mod model;
mod offline;

use anyhow::{bail, ensure, Context, Result};
use axum::{
    extract::{DefaultBodyLimit, Path as UrlPath, Query, State},
    http::StatusCode,
    routing::{get, post},
    Json, Router,
};
use clap::Parser;
use engine::{Engine, Reference};
const QUEUE_CAPACITY: usize = 4;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    fs,
    io::Write,
    net::{SocketAddr, SocketAddrV4, UdpSocket},
    os::fd::AsRawFd,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};
use xengine_output::visibility::{self, digest, udp, uuid_bytes, Kind, Manifest, MAX_METADATA};

#[derive(Clone, Parser)]
#[command(after_help = "For sealed raw HDF5, see 'bgcal bundle --help' and 'bgcal offline --help'.")]
struct Args {
    #[arg(long, default_value = "127.0.0.1:50083")]
    control_listen: SocketAddr,
    #[arg(long)]
    data_bind: SocketAddrV4,
    #[arg(long)]
    root: PathBuf,
    #[arg(long)]
    cpu: Option<usize>,
}
#[derive(Clone, Serialize, Deserialize)]
struct Saved {
    manifest: Manifest,
    manifest_sha256: String,
}
struct Session {
    saved: Saved,
    engine: Arc<Mutex<Engine>>,
    socket: Option<UdpSocket>,
    stop: Arc<AtomicBool>,
    worker: Option<std::thread::JoinHandle<()>>,
}
struct App {
    args: Args,
    requests: Mutex<()>,
    session: Mutex<Option<Session>>,
    unconfirmed: Mutex<Option<Saved>>,
}

fn field<'a>(v: &'a Value, key: &str) -> Result<&'a str> {
    v[key].as_str().with_context(|| format!("missing {key}"))
}
fn model_payload(event: &Value) -> Result<&Value> {
    let evidence = &event["evidence"];
    let batch = &evidence["model_batch"];
    ensure!(
        evidence["kind"] == "receiver"
            && evidence["model_transaction_complete"] == true
            && matches!(batch["state"].as_str(), Some("LOADED" | "PARTIAL_LOADED")),
        "unconfirmed receiver model event"
    );
    ensure!(
        batch["payload"].is_object(),
        "confirmed model payload missing"
    );
    Ok(&batch["payload"])
}
fn read_json<T: serde::de::DeserializeOwned>(path: &Path) -> Result<Option<T>> {
    match fs::read(path) {
        Ok(b) => Ok(Some(serde_json::from_slice(&b)?)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}
pub fn atomic_json(path: &Path, value: &impl Serialize) -> Result<()> {
    let parent = path.parent().context("state directory")?;
    fs::create_dir_all(parent)?;
    let temp = path.with_extension("tmp");
    let mut file = fs::File::create(&temp)?;
    file.write_all(&serde_json::to_vec(value)?)?;
    file.sync_all()?;
    fs::rename(temp, path)?;
    fs::File::open(parent)?.sync_all()?;
    Ok(())
}
impl App {
    fn status(&self) -> Value {
        if let Some(s) = self.session.lock().as_ref() {
            return s.engine.lock().status();
        }
        if let Some(saved) = self.unconfirmed.lock().as_ref() {
            return json!({"schema":"bgcal.status.v1","state":"RECONCILE_REQUIRED","stream_id":saved.manifest.stream_id,"owner_id":saved.manifest.owner_id,"manifest_sha256":saved.manifest_sha256,"error":"process restarted; explicitly reconcile/stop original stream; templates are never automatically reused"});
        }
        json!({"schema":"bgcal.status.v1","state":"IDLE","active":false,"receiving":false})
    }
    fn receipt(&self, id: &str) -> Result<Value> {
        uuid_bytes(id)?;
        let mut r =
            read_json::<Value>(&self.args.root.join("operations").join(format!("{id}.json")))?
                .unwrap_or(json!({"operation_id":id,"state":"NOT_FOUND"}));
        if r["state"] == "PENDING" {
            r["state"] = json!("UNKNOWN");
        }
        Ok(r)
    }
    fn execute(&self, action: &str, body: &Value) -> Result<Value> {
        let _guard = self.requests.lock();
        let id = field(body, "operation_id")?;
        uuid_bytes(id)?;
        let path = self.args.root.join("operations").join(format!("{id}.json"));
        let hash = digest(&json!({"action":action,"body":body}))?;
        if path.exists() {
            let prior = self.receipt(id)?;
            ensure!(
                prior["request_sha256"] == hash,
                "operation UUID reused with a different request"
            );
            return Ok(prior);
        }
        let mut receipt = json!({"operation_id":id,"action":action,"request_sha256":hash,"state":"PENDING","result":null});
        atomic_json(&path, &receipt)?;
        match self.action(action, body) {
            Ok(result) => {
                receipt["state"] = json!("DONE");
                receipt["result"] = result;
            }
            Err(e) => {
                receipt["state"] = json!("FAILED");
                receipt["result"] = json!({"error":format!("{e:#}")});
            }
        }
        atomic_json(&path, &receipt)?;
        Ok(receipt)
    }
    fn action(&self, action: &str, body: &Value) -> Result<Value> {
        if action == "prepare" {
            ensure!(
                self.unconfirmed.lock().is_none(),
                "reconcile previous stream first"
            );
            let saved = Saved {
                manifest: serde_json::from_value(body["manifest"].clone())?,
                manifest_sha256: field(body, "manifest_sha256")?.into(),
            };
            saved.manifest.validate()?;
            ensure!(!saved.manifest.recording(),"bgcal requires best-effort delivery");
            ensure!(
                !self
                    .args
                    .root
                    .join("outcomes")
                    .join(format!("{}.json", saved.manifest.stream_id))
                    .exists(),
                "stream UUID was already completed"
            );
            ensure!(
                saved.manifest.sha256()? == saved.manifest_sha256
                    && saved.manifest.matches_control(body),
                "stream identity/hash differs"
            );
            ensure!(
                saved.manifest.destination == self.args.data_bind,
                "wrong data binding"
            );
            let mut guard = self.session.lock();
            ensure!(
                guard
                    .as_ref()
                    .is_none_or(|s| matches!(s.engine.lock().state.as_str(), "STOPPED" | "FAILED")),
                "bgcal already owns a stream"
            );
            let pairs = body
                .get("selected_pairs")
                .map(|v| serde_json::from_value(v.clone()))
                .transpose()?
                .unwrap_or_else(|| engine::all_pairs(saved.manifest.contract.inputs.len()));
            let engine = Engine::new(
                saved.manifest.clone(),
                self.args.root.clone(),
                &body["models"],
                pairs,
            )?;
            let socket = udp::bind(self.args.data_bind)?;
            atomic_json(&self.args.root.join("session.json"), &saved)?;
            *guard = Some(Session {
                saved,
                engine: Arc::new(Mutex::new(engine)),
                socket: Some(socket),
                stop: Arc::new(AtomicBool::new(false)),
                worker: None,
            });
            return Ok(guard.as_ref().unwrap().engine.lock().status());
        }
        if action == "stop" {
            let mut old = self.unconfirmed.lock();
            if let Some(saved) = old.as_ref() {
                ensure!(
                    saved.manifest.matches_control(body)
                        && body["manifest_sha256"] == saved.manifest_sha256,
                    "original stream owner/hash differs"
                );
                atomic_json(&self.args.root.join("session.json"), &Option::<Saved>::None)?;
                *old = None;
                return Ok(json!({"state":"STOPPED","template_reused":false}));
            }
        }
        let mut guard = self.session.lock();
        let s = guard.as_mut().context("prepare a stream first")?;
        ensure!(
            s.saved.manifest.matches_control(body)
                && body["manifest_sha256"] == s.saved.manifest_sha256,
            "stream owner/hash differs"
        );
        match action {
            "start" => {
                let socket = s.socket.take().context("not prepared")?;
                let manifest = s.saved.manifest.clone();
                let shared = s.engine.clone();
                let cpu = self.args.cpu;
                let root = self.args.root.clone();
                let stream = manifest.stream_id.clone();
                let stop = s.stop.clone();
                s.engine.lock().state = "RECEIVING".into();
                let worker = std::thread::Builder::new()
                    .name("bgcal-rx".into())
                    .spawn(move || {
                        let run = || -> Result<()> {
                            if let Some(cpu) = cpu {
                                unsafe {
                                    ensure!(cpu < (libc::CPU_SETSIZE as usize), "invalid CPU");
                                    let mut set: libc::cpu_set_t = std::mem::zeroed();
                                    libc::CPU_ZERO(&mut set);
                                    libc::CPU_SET(cpu, &mut set);
                                    ensure!(
                                        libc::sched_setaffinity(
                                            0,
                                            std::mem::size_of_val(&set),
                                            &set
                                        ) == 0,
                                        "set bgcal affinity"
                                    );
                                }
                            }
                            unsafe {
                                libc::setpriority(libc::PRIO_PROCESS, 0, 10);
                            }
                            // Drain UDP independently while template serialization
                            // or status projection uses the compute mutex.
                            let (tx,rx)=crossbeam_channel::bounded(QUEUE_CAPACITY);
                            let transport_error=Arc::new(Mutex::new(None::<String>));
                            let rx_error=transport_error.clone();let rx_stop=stop.clone();let rx_manifest=manifest.clone();
                            let transport=std::thread::Builder::new().name("bgcal-udp".into()).spawn(move|| {
                                let read=||->Result<()> {
                                    let mut wire=udp::Receiver::new(socket,&rx_manifest)?;
                                    while !rx_stop.load(Ordering::Acquire) {
                                        if let Some(message)=wire.poll(Duration::from_secs(120),Duration::from_secs(5))? {
                                            // Receiver already consumes heartbeats for liveness.
                                            // They carry no work and must not occupy the bounded
                                            // science queue during a model/reference boundary.
                                            if matches!(message.kind, Kind::Heartbeat) { continue; }
                                            match tx.try_send((message,std::time::Instant::now())) {
                                                Ok(())=>{},
                                                Err(crossbeam_channel::TrySendError::Full((mut message,at)))=>{
                                                    if message.kind==Kind::Row{
                                                        let row=visibility::decode_row(&message.bytes,rx_manifest.cells())?;
                                                        let mut gap=udp::Gap::from_row(&row);
                                                        gap.provenance["cause"]=json!("compute queue full");
                                                        message=udp::Message{kind:Kind::Gap,bytes:serde_json::to_vec(&gap)?};
                                                    }
                                                    let mut item=(message,at);
                                                    while !rx_stop.load(Ordering::Acquire){
                                                        match tx.send_timeout(item,Duration::from_millis(20)){
                                                            Ok(())=>break,
                                                            Err(crossbeam_channel::SendTimeoutError::Timeout(v))=>item=v,
                                                            Err(_)=>return Ok(())
                                                        }
                                                    }
                                                },
                                                Err(crossbeam_channel::TrySendError::Disconnected(_))=>bail!("bgcal compute consumer disconnected"),
                                            }
                                        }
                                    }
                                    Ok(())
                                };
                                if let Err(error)=read(){*rx_error.lock()=Some(format!("{error:#}"));}
                            })?;
                            let process=||->Result<()> {
                            loop {
                                if let Some(error)=transport_error.lock().clone(){bail!(error);}
                                if stop.load(Ordering::Acquire) {
                                    return Ok(());
                                }
                                let (m,queued_at)=match rx.recv_timeout(Duration::from_millis(50)) {
                                    Ok(message)=>message,
                                    Err(crossbeam_channel::RecvTimeoutError::Timeout)=>continue,
                                    Err(_) if stop.load(Ordering::Acquire)=>return Ok(()),
                                    Err(_)=>bail!("visibility transport stopped: {:?}",transport_error.lock()),
                                };
                                match m.kind {
                                    Kind::Row => {
                                        let started=std::time::Instant::now();
                                        let row=visibility::decode_row(&m.bytes, manifest.cells())?;
                                        let mut engine=shared.lock();
                                        if engine.stop { return Ok(()); }
                                        engine.row(row)?;
                                        engine.timing.record(started.duration_since(queued_at),started.elapsed(),rx.len());
                                    }
                                    Kind::Gap=>{
                                        let g:udp::Gap=serde_json::from_slice(&m.bytes)?;
                                        let reason=g.provenance["cause"].as_str().map(str::to_owned).unwrap_or_else(||match g.provenance["missing_fragments"].as_u64(){
                                            Some(n)=>format!("missing {n} UDP fragments"),None=>"missing or corrupt UDP window".into()
                                        });
                                        shared.lock().gap(g.start,g.end,&reason)?;
                                    }
                                    Kind::Event => {
                                        let event: Value = serde_json::from_slice(&m.bytes)?;
                                        if event["type"] == "model_loaded"
                                            && event["evidence"]["kind"] == "receiver"
                                        {
                                            shared.lock().bank.ingest(model_payload(&event)?)?;
                                        }
                                    }
                                    Kind::End => {
                                        let mut e = shared.lock();
                                        let end:visibility::End=serde_json::from_slice(&m.bytes)?;
                                        ensure!(end.reason!=visibility::EndReason::ReceiverFault,"visibility source fault");
                                        e.invalidate("raw stream ended");
                                        e.stop = true;
                                        return Ok(());
                                    }
                                    Kind::Heartbeat => {}
                                }
                            }
                            };
                            let outcome=process();stop.store(true,Ordering::Release);
                            transport.join().map_err(|_|anyhow::anyhow!("bgcal UDP worker panicked"))?;
                            outcome
                        };
                        let outcome = run();
                        let mut e = shared.lock();
                        e.stop = true;
                        match outcome {
                            Ok(()) => {
                                e.invalidate("stream stopped");
                                e.state = "STOPPED".into();
                            }
                            Err(err) => {
                                e.invalidate(&format!("{err:#}"));
                                e.state = "FAILED".into();
                            }
                        }
                        if let Err(error)=atomic_json(&root.join("outcomes").join(format!("{stream}.json")),&e.status()) {eprintln!("bgcal terminal evidence write failed: {error:#}");}
                    })?;
                s.worker = Some(worker);
            }
            "reference" => {
                let r: Reference = serde_json::from_value(body["reference"].clone())?;
                let mut e = s.engine.lock();
                ensure!(!e.stop, "background stream has ended");
                return e.reference(r);
            }
            "invalidate" => {
                let mut e = s.engine.lock();
                // A late invalidation is already satisfied after shutdown. Keep
                // the terminal state and its original failure evidence intact.
                let reason = field(body, "reason")?;
                if !e.stop {
                    e.invalidate(reason);
                }
            }
            "activate" => {
                let mut e = s.engine.lock();
                ensure!(!e.stop, "background stream has ended");
                let template=field(body,"template_id")?;
                if body["review"].is_object() {
                    ensure!(body["review"]["template_id"]==template && body["review"]["revision"].is_string(),"review identity");
                    e.review(&body["review"])?;
                    return Ok(e.status());
                }
                ensure!(e.state=="VALIDATED" && e.reference.as_ref().is_some_and(|r|r.template_id==template),"unavailable template");
                e.exclude(&body["fixed_spurs"])?;
                return e.activate(template);
            }
            "models" => {
                let mut e = s.engine.lock();
                ensure!(!e.stop, "background stream has ended");
                e.bank.ingest(&body["models"])?;
            }
            "stop" => {
                s.stop.store(true, Ordering::Release);
                let mut e = s.engine.lock();
                // STOPPING requires a live worker that can publish the final
                // state. A consumed socket alone cannot prove that.
                let drained = matches!(e.state.as_str(), "STOPPED" | "FAILED")
                    || s.worker.as_ref().is_none_or(std::thread::JoinHandle::is_finished);
                s.socket.take();
                if !e.stop {
                    e.invalidate("explicit stop");
                }
                e.stop = true;
                e.state = if drained { "STOPPED" } else { "STOPPING" }.into();
                atomic_json(&self.args.root.join("session.json"), &Option::<Saved>::None)?;
            }
            _ => bail!("unknown bgcal action"),
        }
        let status = s.engine.lock().status();
        Ok(status)
    }
}
type Reply = std::result::Result<Json<Value>, (StatusCode, Json<Value>)>;
fn error(e: impl std::fmt::Display) -> (StatusCode, Json<Value>) {
    (StatusCode::CONFLICT, Json(json!({"error":e.to_string()})))
}
async fn status(State(app): State<Arc<App>>) -> Json<Value> {
    Json(app.status())
}
async fn capabilities(State(app): State<Arc<App>>) -> Json<Value> {
    Json(
        json!({"schema":"bgcal.capabilities.v1","template_schema":"bgcal.template.v4","stages":["fit","weight","verify"],"managed_api":"/api/bgcal/v1","visibility_input":"xengine.visibility.v1","wire_schema":visibility::SCHEMA,"delivery":"best_effort","corrected_output":engine::SCHEMA,"data_bind":app.args.data_bind,"max_pairs":engine::MAX_REFERENCE_CELLS/256,"max_reference_cells":engine::MAX_REFERENCE_CELLS,"default_pairs":"all_cross_correlations","policy_version":2,"age_policy":"reminder_only","max_retrain_after_seconds":604800,"offline_product":"bgcal.offline.v1","template_reuse_after_restart":false}),
    )
}
async fn receipt(State(app): State<Arc<App>>, UrlPath(id): UrlPath<String>) -> Reply {
    app.receipt(&id).map(Json).map_err(error)
}
async fn action(
    State(app): State<Arc<App>>,
    UrlPath(action): UrlPath<String>,
    Json(body): Json<Value>,
) -> Reply {
    tokio::task::spawn_blocking(move || app.execute(&action, &body))
        .await
        .map_err(error)?
        .map(Json)
        .map_err(error)
}
#[derive(Deserialize)]
struct Preview {
    i: Option<usize>,
    j: Option<usize>,
    bin: Option<u32>,
    full: Option<bool>,
    bins: Option<String>,
}
#[derive(Deserialize)]
struct DisplaySelection {
    #[serde(default)]
    waterfall: bool,
    baselines: Option<String>,
    reference: usize,
    targets: String,
    bin: u32,
    spectrum_target: usize,
    from: Option<u32>,
    to: Option<u32>,
}
async fn display(State(app): State<Arc<App>>, Query(q): Query<DisplaySelection>) -> Reply {
    let pairs = q.baselines.as_deref().map(serde_json::from_str::<Vec<[usize;2]>>).transpose().map_err(error)?;
    let targets = q.targets.split(',').map(str::parse::<usize>).collect::<std::result::Result<Vec<_>,_>>().map_err(error)?;
    let guard = app.session.lock();
    let session = guard.as_ref().ok_or_else(|| error("no calibrated stream"))?;
    let result=session.engine.lock().display(q.reference, &targets, q.spectrum_target, q.waterfall, pairs.as_deref(), q.bin, q.from.unwrap_or(0), q.to.unwrap_or(4095)).map(Json).map_err(error);
    result
}
async fn snapshot(State(app): State<Arc<App>>, Query(q): Query<Preview>) -> Reply {
    let guard = app.session.lock();
    let s = guard.as_ref().ok_or_else(|| error("no stream"))?;
    let selection = q
        .bins
        .as_ref()
        .map(|v| {
            if v.len() > 1024 {
                return Err(error("bin selection exceeds budget"));
            }
            let bins = v
                .split(',')
                .map(str::parse::<u32>)
                .collect::<std::result::Result<std::collections::BTreeSet<_>, _>>()
                .map_err(error)?;
            if bins.len() > 256 || bins.iter().any(|bin| *bin >= 4096) {
                return Err(error("invalid bin selection"));
            }
            Ok(bins)
        })
        .transpose()?;
    let result = s
        .engine
        .lock()
        .snapshot_bins(
            [q.i.unwrap_or(9), q.j.unwrap_or(10)],
            q.bin.unwrap_or(3164),
            q.full.unwrap_or(false),
            selection.as_ref(),
        )
        .map(Json)
        .map_err(error);
    result
}
#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    if std::env::args_os().nth(1).as_deref() == Some(std::ffi::OsStr::new("bundle")) {
        return bundle::run();
    }
    if std::env::args_os().nth(1).as_deref() == Some(std::ffi::OsStr::new("offline")) {
        return offline::run();
    }
    let args = Args::parse();
    if let Some(cpu) = args.cpu {
        ensure!(cpu < libc::CPU_SETSIZE as usize, "invalid CPU");
        // Pin existing Tokio threads before serving requests. New blocking and
        // data threads inherit this mask; none run on the X RX/GPU cores.
        for entry in fs::read_dir("/proc/self/task")? {
            let tid = entry?
                .file_name()
                .to_string_lossy()
                .parse::<libc::pid_t>()?;
            unsafe {
                let mut set: libc::cpu_set_t = std::mem::zeroed();
                libc::CPU_ZERO(&mut set);
                libc::CPU_SET(cpu, &mut set);
                ensure!(
                    libc::sched_setaffinity(tid, std::mem::size_of_val(&set), &set) == 0,
                    "set bgcal thread affinity"
                );
            }
        }
    }
    ensure!(
        args.control_listen.ip().is_loopback(),
        "managed writes require a loopback control listener"
    );
    fs::create_dir_all(&args.root)?;
    let lock = fs::File::create(args.root.join(".lock"))?;
    ensure!(
        unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0,
        "another bgcal owns this state directory"
    );
    let saved = read_json::<Option<Saved>>(&args.root.join("session.json"))?.flatten();
    let app = Arc::new(App {
        args: args.clone(),
        requests: Mutex::new(()),
        session: Mutex::new(None),
        unconfirmed: Mutex::new(saved),
    });
    let router = Router::new()
        .route("/api/bgcal/v1/status", get(status))
        .route("/api/bgcal/v1/capabilities", get(capabilities))
        .route("/api/bgcal/v1/operations/{id}", get(receipt))
        .route("/api/bgcal/v1/snapshot", get(snapshot))
        .route("/api/bgcal/v1/display", get(display))
        .route("/api/bgcal/v1/{*action}", post(action))
        .layer(DefaultBodyLimit::max(MAX_METADATA))
        .with_state(app.clone());
    axum::serve(
        tokio::net::TcpListener::bind(args.control_listen).await?,
        router,
    )
    .with_graceful_shutdown(async move {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .expect("SIGTERM handler");
        tokio::select! {_ = terminate.recv()=>{},_ = tokio::signal::ctrl_c()=>{}}
        // An explicit process stop is journaled by Processor Agent. SIGKILL or
        // a crash does not enter this path and retains RECONCILE_REQUIRED.
        let _ = tokio::task::spawn_blocking(move || -> Result<()> {
            let _requests = app.requests.lock();
            if let Some(s) = app.session.lock().as_mut() {
                s.stop.store(true, Ordering::Release);
                s.engine.lock().invalidate("explicit process termination");
                atomic_json(&app.args.root.join("session.json"), &Option::<Saved>::None)?;
            }
            Ok(())
        })
        .await;
    })
    .await?;
    Ok(())
}

#[cfg(test)]
mod managed_tests {
    use super::*;
    #[test]
    fn model_event_uses_confirmed_payload_without_replaying_approval_ledger() {
        let event = json!({"type":"model_loaded","evidence":{"kind":"receiver","model_transaction_complete":true,"model_batch":{"state":"LOADED","payload":{"boards":[]},"operation":{"result":{"approvals":[{"board_id":1,"configuration_crc32":7,"segments":[{"segment_id":"1"}]}]}}}}});
        assert_eq!(model_payload(&event).unwrap(), &json!({"boards":[]}));
        let mut pending = event;
        pending["evidence"]["model_transaction_complete"] = json!(false);
        assert!(model_payload(&pending).is_err());
    }
    // Tests below always use fresh loopback endpoints.
    #[test]
    fn udp_hole_returns_descriptor_without_retransmitting_science() {
        let (_,m,proxy,_)=managed_fixture();
        let sink=udp::bind(m.destination).unwrap();
        let mut rx=udp::Receiver::new(sink,&m).unwrap();
        let tx=udp::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        tx.connect(m.source).unwrap();
        // Relay through the original source port. Reverse feedback goes to X.
        let tx_addr=tx.local_addr().unwrap();
        let listen=udp::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        tx.connect(listen.local_addr().unwrap()).unwrap();
        proxy.set_read_timeout(Some(Duration::from_millis(2))).unwrap();
        listen.set_read_timeout(Some(Duration::from_millis(2))).unwrap();
        let relay=std::thread::spawn(move||{
            let mut buf=[0;9000];
            let start=std::time::Instant::now();
            let mut dropped=0;
            while start.elapsed()<Duration::from_secs(4){
                while let Ok(n)=listen.recv(&mut buf){
                    if buf[4]==Kind::Row as u8 && buf[56]==0 && buf[68]==1{
                        dropped+=1;
                    }else{proxy.send(&buf[..n]).unwrap();}
                }
                if let Ok(n)=proxy.recv(&mut buf){
                    listen.send_to(&buf[..n],tx_addr).unwrap();
                    if buf[56]==3{return dropped;}
                }
            }
            panic!("terminal acknowledgement missing")
        });
        let publisher=udp::Publisher::start(tx,&m,vec![]).unwrap();
        for n in 0..2{publisher.row(Arc::new(engine::tests::row(n,100000,0)));}
        publisher.finish(visibility::EndReason::Stopped);
        let now=std::time::Instant::now();
        for expected in [Kind::Gap,Kind::Row,Kind::End]{
            loop {
                assert!(now.elapsed()<Duration::from_secs(5));
                if let Some(message)=rx.poll(Duration::from_secs(1),Duration::from_secs(1)).unwrap(){
                    assert_eq!(message.kind,expected);break
                }
            }
        }
        assert_eq!(relay.join().unwrap(),1);
        assert_eq!(rx.gaps,1);
        assert!(now.elapsed()>=Duration::from_millis(250));
    }
    fn managed_fixture() -> (App, Manifest, UdpSocket, Value) {
        let base = engine::tests::setup();
        let mut manifest = base.manifest.clone();
        let root = base.root.clone();
        let source = udp::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        manifest.source = match source.local_addr().unwrap() {
            SocketAddr::V4(v) => v,
            _ => unreachable!(),
        };
        let destination = udp::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        manifest.destination = match destination.local_addr().unwrap() {
            SocketAddr::V4(v) => v,
            _ => unreachable!(),
        };
        drop(destination);
        source.connect(manifest.destination).unwrap();
        let app = App {
            args: Args {
                control_listen: "127.0.0.1:50083".parse().unwrap(),
                data_bind: manifest.destination,
                root: root.clone(),
                cpu: None,
            },
            requests: Mutex::new(()),
            session: Mutex::new(None),
            unconfirmed: Mutex::new(None),
        };
        let body = json!({"manifest":manifest,"manifest_sha256":manifest.sha256().unwrap(),"stream_id":manifest.stream_id,"recording_id":manifest.contract.observation_id,"owner_id":manifest.owner_id,"owner_generation":manifest.contract.owner_generation,"observation_id":manifest.observation_id,"receiver_session_id":manifest.receiver_session_id,"selected_pairs":[[0,1]],"models":[]});
        (app, manifest, source, body)
    }
    #[test]
    fn timeout_then_invalidate_and_stop_releases_for_fresh_stream() {
        let (app, mut manifest, source, mut body) = managed_fixture();
        app.action("prepare", &body).unwrap();
        app.action("start", &body).unwrap();
        let sender = udp::Publisher::start(source, &manifest, vec![]).unwrap();
        sender.row(Arc::new(engine::tests::row(0, 100000, 0)));
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while app.status()["rows_received"] != "1" {
            assert!(std::time::Instant::now() < deadline, "{:?}", app.status());
            std::thread::sleep(Duration::from_millis(10));
        }
        // Simulate a failed outlet, with no terminal message or heartbeat.
        drop(sender);
        while app.status()["state"] != "FAILED" {
            assert!(std::time::Instant::now() < deadline, "{:?}", app.status());
            std::thread::sleep(Duration::from_millis(10));
        }
        let original = app.status();
        assert!(original["error"].as_str().unwrap().contains("visibility source fault"));
        body["reason"] = json!("operator invalidation");
        let invalidated = app.action("invalidate", &body).unwrap();
        assert_eq!(invalidated["state"], "FAILED");
        assert_eq!(invalidated["error"], original["error"]);
        assert!(app.action("models", &body).is_err());
        for _ in 0..2 {
            let stopped = app.action("stop", &body).unwrap();
            assert_eq!(stopped["state"], "STOPPED");
            assert_eq!(stopped["receiving"], false);
            assert_eq!(stopped["error"], original["error"]);
        }
        assert_eq!(app.action("invalidate", &body).unwrap()["state"], "STOPPED");
        assert_eq!(read_json::<Value>(&app.args.root.join("session.json")).unwrap(), Some(Value::Null));
        let stale = body.clone();
        assert!(app.action("prepare", &stale).is_err());
        manifest.stream_id = "e5100000-0000-4000-8000-000000000019".into();
        body["stream_id"] = json!(manifest.stream_id);
        body["manifest_sha256"] = json!(manifest.sha256().unwrap());
        body["manifest"] = json!(manifest);
        assert_eq!(app.action("prepare", &body).unwrap()["state"], "PREPARED");
        assert!(app.action("stop", &stale).is_err());
        assert_eq!(app.status()["state"], "PREPARED");
        assert_eq!(app.action("stop", &body).unwrap()["state"], "STOPPED");
        fs::remove_dir_all(&app.args.root).unwrap();
    }
    #[test]
    fn managed_udp_stream_preserves_raw_and_fails_closed_without_model_evidence() {
        let (app, manifest, source, body) = managed_fixture();
        let root = app.args.root.clone();
        app.action("prepare", &body).unwrap();
        app.action("start", &body).unwrap();
        let sender = udp::Publisher::start(source, &manifest, vec![]).unwrap();
        sender.row(Arc::new(engine::tests::row(0, 100000, 0)));
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        while app.status()["rows_received"] != "1" {
            assert!(std::time::Instant::now() < deadline, "{:?}", app.status());
            std::thread::sleep(Duration::from_millis(10));
        }
        let session = app.session.lock();
        let snapshot = session
            .as_ref()
            .unwrap()
            .engine
            .lock()
            .snapshot([0, 1], 3164, false)
            .unwrap();
        drop(session);
        let cell = snapshot["cells"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["bin"] == 3164)
            .unwrap();
        assert_eq!(cell["raw"][0], 100000.);
        assert!(cell["corrected"].is_null());
        assert_eq!(cell["quality"], "MODEL_UNCOVERED");
        app.action("stop", &body).unwrap();
        while app.status()["state"] != "STOPPED" {
            assert!(std::time::Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(10));
        }
        sender.finish(visibility::EndReason::Stopped);
        fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn durable_rejection_is_not_reexecuted_and_crash_pending_is_unknown() {
        let root = std::env::temp_dir().join(format!("bgcal-ledger-{}", std::process::id()));
        fs::create_dir_all(&root).unwrap();
        let app = App {
            args: Args {
                control_listen: "127.0.0.1:50083".parse().unwrap(),
                data_bind: "127.0.0.1:51010".parse().unwrap(),
                root: root.clone(),
                cpu: None,
            },
            requests: Mutex::new(()),
            session: Mutex::new(None),
            unconfirmed: Mutex::new(None),
        };
        let id = "e5100000-0000-4000-8000-000000000099";
        let body = json!({"operation_id":id,"reason":"unit test"});
        let first = app.execute("invalidate", &body).unwrap();
        assert_eq!(first["state"], "FAILED");
        assert_eq!(first, app.execute("invalidate", &body).unwrap());
        assert!(app.execute("stop", &body).is_err());
        let pending = "e5100000-0000-4000-8000-000000000098";
        atomic_json(
            &root.join("operations").join(format!("{pending}.json")),
            &json!({"operation_id":pending,"state":"PENDING"}),
        )
        .unwrap();
        assert_eq!(app.receipt(pending).unwrap()["state"], "UNKNOWN");
        fs::remove_dir_all(root).unwrap();
    }
}
