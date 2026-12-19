//! Standalone visibility archive Processor. Data stay on the configured UDP
//! interface and managed writes are accepted only on the local control socket.
mod archive;
mod ms;

use anyhow::{bail, ensure, Context, Result};
use archive::{Capture, Progress};
use axum::{
    extract::{DefaultBodyLimit, Path as UrlPath, State},
    http::StatusCode,
    routing::{get, post},
    Json, Router,
};
use clap::Parser;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    fs,
    io::Write,
    net::{SocketAddr, SocketAddrV4, UdpSocket},
    os::fd::AsRawFd,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use xengine_config::node::decimal;
use xengine_output::visibility::{digest, udp, uuid_bytes, Manifest, MAX_METADATA, SCHEMA};

#[derive(Clone, Parser)]
struct Args {
    /// Pin the whole writer, including UDP, storage and any MS subprocess.
    #[arg(long, env = "MSWRITER_CPU")]
    cpu: Option<usize>,
    #[arg(long, default_value = "127.0.0.1:50073")]
    control_listen: SocketAddr,
    /// Optional status-only HTTP listener on the control network.
    #[arg(long)]
    status_listen: Option<SocketAddr>,
    #[arg(long)]
    data_bind: SocketAddrV4,
    #[arg(long)]
    root: PathBuf,
    #[arg(long, default_value = "python3")]
    python: PathBuf,
    #[arg(long, default_value_t = 30_000, value_parser = clap::value_parser!(u64).range(1000..=600_000))]
    start_timeout_ms: u64,
    #[arg(long, default_value_t = 5_000, value_parser = clap::value_parser!(u64).range(1000..=120_000))]
    idle_timeout_ms: u64,
    #[arg(long, default_value_t = 30_000, value_parser = clap::value_parser!(u64).range(1000..=120_000))]
    io_timeout_ms: u64,
}

impl Args {
    fn io_timeout(&self) -> Duration {
        Duration::from_millis(self.io_timeout_ms)
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Format {
    Ms,
    Hdf5,
    Both,
}

impl Format {
    fn ms(self) -> bool {
        matches!(self, Self::Ms | Self::Both)
    }
    fn hdf5(self) -> bool {
        matches!(self, Self::Hdf5 | Self::Both)
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Saved {
    manifest: Manifest,
    manifest_sha256: String,
    format: Format,
}

impl Saved {
    fn files_at_failure(&self, root: &Path) -> Vec<Value> {
        let contract = &self.manifest.contract;
        let Ok(stem) = xengine_output::observation::product_stem(contract) else { return vec![]; };
        let dir = root.join("observations").join(&contract.observation_id);
        let paths = [
            (self.format.ms(), "ms", "ms", "Measurement Set v2"),
            (
                self.format.hdf5(),
                "h5",
                "hdf5",
                "xengine.node-observation.v2",
            ),
        ];
        paths.into_iter().filter_map(|(wanted, ext, format, schema)| {
            if !wanted {
                return None;
            }
            let final_path = dir.join(format!("{stem}.{ext}"));
            let partial = dir.join(format!("{stem}.{ext}.partial"));
            if partial.exists() {
                Some(json!({"path":partial,"format":format,"schema":schema,"state":"PARTIAL"}))
            } else if final_path.exists() {
                Some(json!({"path":final_path,"format":format,"schema":schema,"state":"UNCONFIRMED"}))
            } else {
                None
            }
        }).collect()
    }
}

struct Session {
    worker: Option<ms::Ms>,
    saved: Saved,
    socket: Option<UdpSocket>,
    progress: Option<Arc<Mutex<Progress>>>,
    terminal: Option<Value>,
    opening: bool,
}

impl Session {
    fn terminal(&self) -> Option<Value> {
        self.terminal
            .clone()
            .or_else(|| self.progress.as_ref()?.lock().outcome.clone())
    }

    fn available(&self) -> bool {
        self.terminal()
            .is_some_and(|v| v["state"] != "RECONCILE_REQUIRED")
    }

    fn status(&self) -> Value {
        let terminal = self.terminal();
        let mut result = terminal.unwrap_or_else(|| match &self.progress {
            Some(progress) => {
                let p = progress.lock();
                json!({"state":p.state,"rows_received":p.received.to_string(),"rows_written":p.written.to_string(),
                    "terminal_received":p.terminal_received,"requested_cutoff_sample0":p.cutoff.map(|s|s.to_string()),
                    "storage_active":true,"error":p.failure})
            }
            None if self.opening => json!({"state":"OPENING","storage_active":true}),
            None if self.socket.is_some() => json!({"state":"PREPARED"}),
            None => json!({"state":"RECONCILE_REQUIRED","error":"writer restarted with an unconfirmed recording; reconcile and explicitly stop"}),
        });
        let m = &self.saved.manifest;
        result["schema"] = json!("mswriter.status.v1");
        result["format"] = json!(self.saved.format);
        result["stream_id"] = json!(m.stream_id);
        result["node_id"] = json!(m.contract.node_id);
        result["file_name"] = json!(xengine_output::observation::product_stem(&m.contract).ok());
        result["observation_id"] = json!(m.observation_id);
        result["receiver_session_id"] = json!(m.receiver_session_id);
        result["owner_id"] = json!(m.owner_id);
        result["owner_generation"] = json!(m.contract.owner_generation);
        result["recording_id"] = json!(m.contract.observation_id);
        result["manifest_sha256"] = json!(self.saved.manifest_sha256);
        result["start_sample0"] = json!(m.contract.start_sample0);
        result["end_sample0"] = json!(m.contract.end_sample0);
        if result["storage_active"].is_null() {
            result["storage_active"] = json!(false);
        }
        result
    }
}

#[derive(Debug)]
struct UnconfirmedCheckpoint(anyhow::Error);

impl std::fmt::Display for UnconfirmedCheckpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "writer ownership checkpoint is unconfirmed: {:#}",
            self.0
        )
    }
}

impl std::error::Error for UnconfirmedCheckpoint {}

struct App {
    args: Args,
    session: Mutex<Option<Session>>,
    requests: Mutex<()>,
}

fn read_json<T: serde::de::DeserializeOwned>(path: &Path) -> Result<Option<T>> {
    match fs::read(path) {
        Ok(bytes) => Ok(Some(serde_json::from_slice(&bytes)?)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

fn atomic_json(path: &Path, value: &impl Serialize) -> Result<()> {
    let directory = path.parent().context("state directory missing")?;
    fs::create_dir_all(directory)?;
    let temp = path.with_extension("tmp");
    let mut file = fs::File::create(&temp)?;
    file.write_all(&serde_json::to_vec(value)?)?;
    file.sync_all()?;
    fs::rename(temp, path)?;
    fs::File::open(directory)?.sync_all()?;
    Ok(())
}

fn outcome_path(args: &Args, saved: &Saved) -> PathBuf {
    args.root
        .join("outcomes")
        .join(format!("{}.json", saved.manifest.stream_id))
}

fn field<'a>(body: &'a Value, name: &str) -> Result<&'a str> {
    body[name]
        .as_str()
        .with_context(|| format!("missing {name}"))
}

impl App {
    fn open(args: Args) -> Result<Self> {
        let session = read_json::<Saved>(&args.root.join("recording.json"))?
            .map(|saved| {
                saved.manifest.validate()?;
                ensure!(
                    saved.manifest.sha256()? == saved.manifest_sha256,
                    "saved manifest checksum differs"
                );
                let terminal = read_json(&outcome_path(&args, &saved))?;
                Ok::<_, anyhow::Error>(Session {
                    worker: None,
                    saved,
                    socket: None,
                    progress: None,
                    terminal,
                    opening: false,
                })
            })
            .transpose()?;
        Ok(Self {
            args,
            session: Mutex::new(session),
            requests: Mutex::new(()),
        })
    }

    fn operation_path(&self, id: &str) -> Result<PathBuf> {
        uuid_bytes(id)?;
        Ok(self.args.root.join("operations").join(format!("{id}.json")))
    }

    fn receipt(&self, id: &str) -> Result<Value> {
        let mut value = read_json::<Value>(&self.operation_path(id)?)?
            .unwrap_or_else(|| json!({"operation_id":id,"state":"NOT_FOUND"}));
        if value["state"] == "PENDING" {
            value["state"] = json!("UNKNOWN");
        }
        Ok(value)
    }

    fn execute(&self, action: &str, body: Value) -> Result<Value> {
        let _guard = self.requests.lock();
        let id = field(&body, "operation_id")?;
        let path = self.operation_path(id)?;
        let request_sha256 = digest(&json!({"action":action,"body":body}))?;
        if path.exists() {
            let value = self.receipt(id)?;
            ensure!(
                value["request_sha256"] == request_sha256,
                "operation UUID reused with different intent"
            );
            return Ok(value);
        }
        atomic_json(
            &path,
            &json!({"operation_id":id,"request_sha256":request_sha256,"state":"PENDING","action":action}),
        )?;
        let result = self.action(action, &body);
        let (state, result) = match result {
            Ok(v) => ("DONE", v),
            Err(e) if e.is::<UnconfirmedCheckpoint>() => {
                ("UNKNOWN", json!({"error":format!("{e:#}")}))
            }
            Err(e) => ("FAILED", json!({"error":format!("{e:#}")})),
        };
        let receipt = json!({"operation_id":id,"request_sha256":request_sha256,"state":state,"action":action,"result":result});
        atomic_json(&path, &receipt)?;
        Ok(receipt)
    }

    fn action(&self, action: &str, body: &Value) -> Result<Value> {
        if action == "prepare" {
            let saved = Saved {
                manifest: serde_json::from_value(body["manifest"].clone())?,
                manifest_sha256: field(body, "manifest_sha256")?.into(),
                format: serde_json::from_value(body["format"].clone())
                    .context("format must be ms, hdf5 or both")?,
            };
            saved.manifest.validate()?;
            ensure!(
                saved.manifest.sha256()? == saved.manifest_sha256
                    && saved.manifest.matches_control(body),
                "recording identity or manifest hash differs"
            );
            ensure!(
                saved.manifest.destination == self.args.data_bind,
                "stream destination differs from this writer data binding"
            );
            ensure!(
                self.session.lock().as_ref().is_none_or(Session::available),
                "writer owns a recording; stop or reconcile it first"
            );
            ensure!(
                !outcome_path(&self.args, &saved).exists(),
                "recording stream UUID was already used"
            );
            Capture::validate_paths(&self.args, &saved)?;
            xengine_output::quality::Quality::minimum(&saved.manifest.contract)?;
            let worker = if saved.format.ms() || ms::Ms::unavailable(&saved.manifest).is_none() {
                Some(ms::Ms::prepare(&self.args.python, self.args.io_timeout(), &saved.manifest, saved.format.ms())
                    .context("UVW metadata or Python preflight")?)
            } else { None };
            let socket = udp::bind(self.args.data_bind)?;
            let checkpoint = atomic_json(&self.args.root.join("recording.json"), &saved);
            let session = Session {
                worker,
                saved,
                socket: checkpoint.is_ok().then_some(socket),
                progress: None,
                terminal: None,
                opening: false,
            };
            let status = session.status();
            *self.session.lock() = Some(session);
            checkpoint.map_err(UnconfirmedCheckpoint)?;
            return Ok(status);
        }
        let mut guard = self.session.lock();
        let s = guard.as_mut().context("prepare a recording first")?;
        ensure!(
            s.saved.manifest.matches_control(body)
                && body["manifest_sha256"] == s.saved.manifest_sha256,
            "writer owner or manifest differs"
        );
        match action {
            "record/start" => {
                let socket = s.socket.take().context("writer is not prepared")?;
                let saved = s.saved.clone();
                let worker = s.worker.take();
                s.opening = true;
                // Release the status lock while casacore/HDF5 create files.
                drop(guard);
                let result = Capture::open(self.args.clone(), saved.clone(), worker)
                    .and_then(|capture| capture.start(socket));
                let mut guard = self.session.lock();
                let s = guard.as_mut().unwrap();
                s.opening = false;
                match result {
                    Ok(p) => s.progress = Some(p),
                    Err(error) => {
                        let outcome = json!({"state":"FAILED","error":format!("{error:#}"),"recording_integrity":"FAIL",
                            "files":saved.files_at_failure(&self.args.root), "science_qualification":"not_assessed"});
                        atomic_json(&outcome_path(&self.args, &saved), &outcome)?;
                        s.terminal = Some(outcome);
                        return Err(error);
                    }
                }
                Ok(s.status())
            }
            "record/stop" => {
                let abort = body
                    .get("abort")
                    .map_or(Ok(false), |v| v.as_bool().context("abort must be boolean"))?;
                let m = &s.saved.manifest;
                let (start, end) = m.window()?;
                let cutoff = body
                    .get("end_sample0")
                    .map(|_| decimal(field(body, "end_sample0")?))
                    .transpose()?;
                ensure!(
                    abort != cutoff.is_some(),
                    "supply either end_sample0 or abort:true"
                );
                if let Some(at) = cutoff {
                    ensure!(
                        (start..=end).contains(&at)
                            && (at - start).is_multiple_of(m.contract.spectrum_stride()),
                        "cutoff is outside the recording grid"
                    );
                }
                if s.available() {
                    if let Some(at) = cutoff {
                        ensure!(
                            s.terminal().unwrap()["actual_end_sample0"] == at.to_string(),
                            "requested cutoff differs from the terminal recording"
                        );
                    }
                } else if let Some(progress) = &s.progress {
                    let mut p = progress.lock();
                    if p.state == "RECONCILE_REQUIRED" && abort {
                        let mut outcome = p.outcome.clone().unwrap_or_else(|| json!({}));
                        outcome["state"] = json!("FAILED");
                        outcome["reason"] = json!("explicit_abort_after_reconciliation");
                        atomic_json(&outcome_path(&self.args, &s.saved), &outcome)?;
                        p.state = "FAILED";
                        p.outcome = Some(outcome);
                    } else if p.sealing {
                        ensure!(!abort, "verified terminal is already sealing");
                        ensure!(
                            p.terminal_sample0 == cutoff,
                            "cutoff differs from the draining recording"
                        );
                    } else if abort {
                        p.state = "DRAINING";
                        p.failure
                            .get_or_insert_with(|| "explicit writer abort".into());
                    } else {
                        ensure!(
                            p.cutoff.is_none() || p.cutoff == cutoff,
                            "cutoff already scheduled"
                        );
                        p.cutoff = cutoff;
                        p.state = "DRAINING";
                    }
                } else {
                    ensure!(
                        abort,
                        "prepared or unreconciled writer requires explicit abort"
                    );
                    let outcome = json!({"state":"FAILED","reason":"explicit_abort","recording_integrity":"FAIL",
                        "files":s.saved.files_at_failure(&self.args.root), "science_qualification":"not_assessed"});
                    atomic_json(&outcome_path(&self.args, &s.saved), &outcome)?;
                    s.socket.take();
                    s.worker.take();
                    s.terminal = Some(outcome);
                }
                Ok(s.status())
            }
            _ => bail!("unknown mswriter action"),
        }
    }

    fn status(&self) -> Value {
        self.session
            .lock()
            .as_ref()
            .map(Session::status)
            .unwrap_or_else(
                || json!({"schema":"mswriter.status.v1","state":"IDLE","storage_active":false}),
            )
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
        json!({"schema":"mswriter.capabilities.v1","managed_api":"/api/mswriter/v1","visibility_input":SCHEMA,
        "formats":["ms","hdf5","both"],"custom_file_name":true,"writers_per_instance":1,"data_bind":app.args.data_bind}),
    )
}

async fn operation(State(app): State<Arc<App>>, UrlPath(id): UrlPath<String>) -> Reply {
    app.receipt(&id).map(Json).map_err(error)
}

async fn action(
    State(app): State<Arc<App>>,
    UrlPath(action): UrlPath<String>,
    Json(body): Json<Value>,
) -> Reply {
    if !["prepare", "record/start", "record/stop"].contains(&action.as_str()) {
        return Err((
            StatusCode::NOT_FOUND,
            Json(json!({"error":"unknown mswriter action"})),
        ));
    }
    tokio::task::spawn_blocking(move || app.execute(&action, body))
        .await
        .map_err(error)?
        .map(Json)
        .map_err(error)
}

fn pin_writer(cpu: usize) -> Result<()> {
    ensure!(cpu < libc::CPU_SETSIZE as usize, "invalid mswriter CPU {cpu}");
    // This child can inherit the Agent's smaller management mask. Set our
    // own mask before creating Tokio workers and check the kernel readback.
    let mut set = unsafe { std::mem::zeroed::<libc::cpu_set_t>() };
    let size = std::mem::size_of_val(&set);
    unsafe {
        libc::CPU_SET(cpu, &mut set);
        if libc::sched_setaffinity(0, size, &set) != 0 {
            return Err(std::io::Error::last_os_error()).context("pin mswriter");
        }
        libc::CPU_ZERO(&mut set);
        if libc::sched_getaffinity(0, size, &mut set) != 0 {
            return Err(std::io::Error::last_os_error()).context("read mswriter affinity");
        }
        ensure!(libc::CPU_COUNT(&set) == 1 && libc::CPU_ISSET(cpu, &set),
                "mswriter CPU {cpu} affinity mismatch");
    }
    Ok(())
}

fn main() -> Result<()> {
    let args = Args::parse();
    if let Some(cpu) = args.cpu {
        pin_writer(cpu)?;
    }
    tokio::runtime::Runtime::new()?.block_on(serve(args))
}

async fn serve(args: Args) -> Result<()> {
    ensure!(
        args.control_listen.ip().is_loopback(),
        "managed control must listen on loopback"
    );
    ensure!(
        args.data_bind.port() > 0
            && !args.data_bind.ip().is_unspecified()
            && !args.data_bind.ip().is_multicast()
            && !args.data_bind.ip().is_broadcast(),
        "choose a concrete unicast data address"
    );
    fs::create_dir_all(&args.root)?;
    let lock = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(args.root.join("current.lock"))?;
    ensure!(
        unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0,
        "another mswriter instance owns this root"
    );
    let control = tokio::net::TcpListener::bind(args.control_listen).await?;
    let app = Arc::new(App::open(args.clone())?);
    if let Some(addr) = args.status_listen {
        let listener = tokio::net::TcpListener::bind(addr).await?;
        let monitor = Router::new()
            .route("/api/status", get(status))
            .with_state(app.clone());
        tokio::spawn(async move {
            if let Err(error) = axum::serve(listener, monitor).await {
                eprintln!("status listener: {error}");
            }
        });
    }
    let managed = Router::new()
        .route("/api/mswriter/v1/status", get(status))
        .route("/api/mswriter/v1/capabilities", get(capabilities))
        .route("/api/mswriter/v1/operations/{id}", get(operation))
        .route("/api/mswriter/v1/{*action}", post(action))
        .layer(DefaultBodyLimit::max(MAX_METADATA + 64 * 1024))
        .with_state(app);
    axum::serve(control, managed).await?;
    Ok(())
}

#[cfg(test)]
mod placement_tests {
    use super::*;

    #[test]
    fn writer_and_children_on_selected_cpu() {
        std::thread::spawn(|| {
            assert!(pin_writer(libc::CPU_SETSIZE as usize).is_err());
            let cpu = unsafe { libc::sched_getcpu() };
            assert!(cpu >= 0);
            pin_writer(cpu as usize).unwrap();
            let runtime = tokio::runtime::Runtime::new().unwrap();
            runtime.block_on(async move {
                tokio::task::spawn_blocking(move || {
                    let status = fs::read_to_string("/proc/thread-self/status").unwrap();
                    let mask = status.lines().find_map(|line| line.strip_prefix("Cpus_allowed_list:")).unwrap();
                    assert_eq!(mask.trim(), cpu.to_string());
                }).await.unwrap();
            });
        }).join().unwrap();
    }
}
