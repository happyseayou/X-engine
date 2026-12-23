use super::{atomic_json, ms::Ms, outcome_path, Args, Saved};
use anyhow::{bail, ensure, Context, Result};
use crossbeam_channel::{bounded, Receiver, RecvTimeoutError};
use parking_lot::Mutex;
use serde_json::{json, Value};
use std::{fs, net::UdpSocket, path::PathBuf, sync::Arc, thread, time::Duration};
use xengine_config::node::decimal;
use xengine_output::{
    observation::{self, Writer},
    visibility::{
        decode_row,
        udp::{self, Message},
        End, EndReason, Kind,
    },
};

pub struct Capture {
    args: Args,
    saved: Saved,
    hdf5: Option<Writer>,
    ms: Option<Ms>,
    ms_paths: Option<(PathBuf, PathBuf)>,
    next_sample0: u64,
    rows: u64,
    last_dump: Option<u64>,
    revision: Option<u64>,
    quality: xengine_output::quality::Quality,
    files: Vec<Value>,
}

pub struct Progress {
    pub state: &'static str,
    pub transport:Value,
    pub received: u64,
    pub written: u64,
    pub cutoff: Option<u64>,
    pub outcome: Option<Value>,
    pub failure: Option<String>,
    pub sealing: bool,
    pub terminal_received: bool,
    pub terminal_sample0: Option<u64>,
}

impl Progress {
    fn new() -> Self {
        Self {
            state: "RECORDING",
            transport:Value::Null,
            received: 0,
            written: 0,
            cutoff: None,
            outcome: None,
            failure: None,
            sealing: false,
            terminal_received: false,
            terminal_sample0: None,
        }
    }
}

impl Capture {
    pub fn validate_paths(args: &Args, saved: &Saved) -> Result<()> {
        let contract = &saved.manifest.contract;
        let stem = observation::product_stem(contract)?;
        let dir = args
            .root
            .join("observations")
            .join(&contract.observation_id);
        for ext in ["h5", "ms"] {
            if (ext == "h5" && saved.format.hdf5()) || (ext == "ms" && saved.format.ms()) {
                for suffix in [ext.to_owned(), format!("{ext}.partial")] {
                    ensure!(
                        !dir.join(format!("{stem}.{suffix}")).try_exists()?,
                        "recording product already exists"
                    );
                }
            }
        }
        Ok(())
    }

    pub fn open(args: Args, saved: Saved, mut ms: Option<Ms>) -> Result<Self> {
        Self::validate_paths(&args, &saved)?;
        let contract = &saved.manifest.contract;
        let stem = observation::product_stem(contract)?;
        let root = args.root.join("observations");
        let mut files = Vec::new();
        let mut ms_paths = None;
        if saved.format.ms() {
            let dir = root.join(&contract.observation_id);
            fs::create_dir_all(&dir)?;
            let partial = dir.join(format!("{stem}.ms.partial"));
            let final_path = dir.join(format!("{stem}.ms"));
            ms.as_mut().context("missing prepared MS worker")?.open(&partial, &saved.manifest)?;
            files.push(json!({"format":"ms","schema":"Measurement Set v2","state":"PARTIAL","path":partial}));
            ms_paths = Some((partial, final_path));
        }
        let hdf5 = if saved.format.hdf5() {
            let mut file = Writer::create_with_uvw(&root, contract.clone(), ms.is_some())?;
            files.push(json!({"format":"hdf5","schema":"xengine.node-observation.v2","state":"PARTIAL",
                "path":root.join(&contract.observation_id).join(format!("{stem}.h5.partial"))}));
            file.event(
                &json!({"type":"approval","approvals":contract.science["approval_constraints"]}),
            )?;
            let mut binding = contract.science["grid_binding"]
                .as_object()
                .cloned()
                .unwrap_or_default();
            binding.insert("type".into(), json!("bind_grid"));
            file.event(&Value::Object(binding))?;
            file.event(
                &json!({"type":"record_start","recording_id":contract.observation_id,
                "start_sample0":contract.start_sample0,"end_sample0":contract.end_sample0,
                "receiver_observation_id":contract.science["receiver_observation_id"]}),
            )?;
            if let Some(worker) = &ms {
                file.event(&json!({"type":"uvw_model","info":worker.info}))?;
            } else {
                file.event(&json!({"type":"uvw_unavailable","reason":Ms::unavailable(&saved.manifest)}))?;
            }
            Some(file)
        } else {
            None
        };
        let next_sample0 = saved.manifest.window()?.0;
        Ok(Self {
            args,
            quality: xengine_output::quality::Quality::new(contract)?,
            saved,
            hdf5,
            ms,
            ms_paths,
            next_sample0,
            rows: 0,
            last_dump: None,
            revision: None,

            files,
        })
    }

    pub fn start(mut self, socket: UdpSocket) -> Result<Arc<Mutex<Progress>>> {
        let mut udp = udp::Receiver::new(socket, &self.saved.manifest)?;
        let (tx, rx) = bounded((128 * 1024 * 1024 / self.saved.manifest.row_bytes()).clamp(1, 16));
        let progress = Arc::new(Mutex::new(Progress::new()));
        let shared = progress.clone();
        let rx_cpu = self.args.rx_cpu;
        let startup = Duration::from_millis(self.args.start_timeout_ms);
        let idle = Duration::from_millis(self.args.idle_timeout_ms);
        thread::Builder::new().name("mswriter-storage".into()).spawn(move || {
            thread::scope(|scope| {
                let status = shared.clone();
                let receiver = scope.spawn(move || {
                    let mut last=std::time::Instant::now();
                    let mut receive = || -> Result<()> {
                        if let Some(cpu) = rx_cpu {
                            crate::pin_writer(cpu)?;
                        }
                        loop {
                            if status.lock().failure.is_some() {
                                return Ok(());
                            }
                            let received=udp.poll(startup,idle)?;
                            if received.is_some() || last.elapsed()>=Duration::from_millis(250){
                                status.lock().transport=json!({"waiting":udp.waiting(),"requests":udp.requests.to_string(),"recovered":udp.recovered.to_string(),"missing":udp.gaps.to_string()});
                                last=std::time::Instant::now();
                            }
                            if let Some(message) = received {
                                let terminal = message.kind == Kind::End;
                                if message.kind == Kind::Row {
                                    status.lock().received += 1;
                                }
                                if terminal {
                                    let mut state = status.lock();
                                    state.terminal_received = true;
                                    state.state = "DRAINING";
                                }
                                tx.send(message).map_err(|_| anyhow::anyhow!("archive consumer stopped"))?;
                                if terminal {
                                    return Ok(());
                                }
                            }
                        }
                    };
                    if let Err(error) = receive() {
                        status.lock().failure.get_or_insert_with(|| format!("{error:#}"));
                    }
                });
                let outcome = self.consume(rx, &shared);
                if let Err(error) = &outcome {
                    shared.lock().failure.get_or_insert_with(|| format!("{error:#}"));
                }
                let joined = receiver.join().is_ok();
                let mut outcome = match outcome {
                    Ok(outcome) if joined => outcome,
                    outcome => {
                        if let Some(file) = self.hdf5.as_mut() {
                            if let Err(error) = file.flush_prefix() {
                                eprintln!("could not flush HDF5 prefix: {error:#}");
                            }
                        }
                        json!({"state":"FAILED","recording_integrity":"FAIL",
                            "acquisition_result":if self.quality.grade()!="PASS" {json!("FAIL")}else{Value::Null},
                            "error":outcome.err().map(|e|format!("{e:#}")).unwrap_or_else(||"UDP receiver worker panicked".into())})
                    }
                };
                drop(self.ms.take());
                drop(self.hdf5.take());
                outcome["files"] = json!(self.files);
                outcome["actual_end_sample0"] = json!(self.next_sample0.to_string());
                outcome["rows_written"] = json!(self.rows.to_string());
                outcome["science_qualification"] = json!("not_assessed");
                let mut status = shared.lock();
                outcome["transport"]=status.transport.clone();
                outcome["transport_result"]=json!(if status.transport["missing"]=="0" && status.terminal_received {"PASS"}else{"FAIL"});
                outcome["rows_received"] = json!(status.received.to_string());
                outcome["terminal_received"] = json!(status.terminal_received);
                outcome["content_review"] = json!("not_run");
                if let Err(error) = atomic_json(&outcome_path(&self.args, &self.saved), &outcome) {
                    outcome["state"] = json!("RECONCILE_REQUIRED");
                    outcome["error"] = json!(format!("persist terminal evidence: {error:#}"));
                    status.state = "RECONCILE_REQUIRED";
                } else {
                    status.state = if outcome["state"] == "SEALED" { "SEALED" } else { "FAILED" };
                }
                status.outcome = Some(outcome);
            });
        })?;
        Ok(progress)
    }

    fn consume(&mut self, rx: Receiver<Message>, progress: &Mutex<Progress>) -> Result<Value> {
        loop {
            // Drain the valid ordered prefix on a transport failure. A control
            // abort or overflow never publishes a successful terminal result.
            match rx.recv_timeout(Duration::from_millis(50)) {
                Ok(message) => match message.kind {
                    Kind::Gap=>{
                        let gap:udp::Gap=serde_json::from_slice(&message.bytes)?;
                        let cells=self.saved.manifest.cells();
                        let row=gap.placeholder(cells);
                        let bytes=xengine_output::visibility::encode_row(&row,cells)?;
                        self.append_product(&bytes,row)?;
                        progress.lock().written=self.rows;
                    }
                    Kind::Row => {
                        self.row(&message.bytes)?;
                        progress.lock().written = self.rows;
                    }
                    Kind::Event => {
                        let event: Value = serde_json::from_slice(&message.bytes)?;
                        self.quality.event(&event);
                        ensure!(event.is_object(), "visibility event must be an object");
                        if let Some(hdf5) = &mut self.hdf5 {
                            // Locate loaded-model evidence in the ordered stream. Offline
                            // replay can prune old segments as it crosses each boundary.
                            let mut event = event;
                            event["before_row"] = json!(self.rows.to_string());
                            hdf5.event(&event)?;
                        }
                        if let Some(ms) = self.ms.as_mut().filter(|_| self.saved.format.ms()) {
                            ms.event(&message.bytes)?;
                        }
                    }
                    Kind::End => {
                        let end: End = serde_json::from_slice(&message.bytes)?;
                        let mut state = progress.lock();
                        ensure!(
                            state.failure.is_none(),
                            "{}",
                            state.failure.as_deref().unwrap_or_default()
                        );
                        let terminal_sample0 = decimal(&end.next_sample0)?;
                        ensure!(
                            state.cutoff.is_none_or(|cutoff| terminal_sample0 == cutoff),
                            "terminal sample differs from the requested recording cutoff"
                        );
                        state.terminal_sample0 = Some(terminal_sample0);
                        state.sealing = true;
                        drop(state);
                        let transport=progress.lock().transport.clone();
                        return self.seal(end,transport);
                    }
                    Kind::Heartbeat => unreachable!("transport handles heartbeats"),
                },
                Err(RecvTimeoutError::Timeout) => continue,
                Err(RecvTimeoutError::Disconnected) => {
                    bail!(
                        "{}",
                        progress
                            .lock()
                            .failure
                            .as_deref()
                            .unwrap_or("visibility stream closed without a terminal message")
                    );
                }
            }
        }
    }

    fn row(&mut self, bytes: &[u8]) -> Result<()> {
        let row = decode_row(bytes, self.saved.manifest.cells())?;
        self.append_product(bytes,row)
    }

    fn append_product(&mut self,bytes:&[u8],mut row:observation::Row)->Result<()> {
        ensure!(
            self.last_dump
                .is_none_or(|prior| prior.checked_add(1) == Some(row.dump_index)),
            "X dump index is not contiguous"
        );
        let revision = decimal(
            row.provenance["integration_revision"]
                .as_str()
                .context("integration revision is missing")?,
        )?;
        ensure!(
            self.revision.is_none_or(|prior| revision >= prior),
            "X integration revision moved backwards"
        );
        ensure!(
            row.start == self.next_sample0,
            "missing or overlapping visibility window"
        );
        if self.hdf5.is_none() || row.flags.iter().any(|&v| v != 0) {
            observation::validate_row(&self.saved.manifest.contract, &row, self.next_sample0)?;
        }
        let rejected = self.quality.observe(&self.saved.manifest.contract, &row)?;
        if let Some(ms) = &mut self.ms {
            let values = ms.row(bytes, &rejected, &mut row, self.saved.format.ms(), self.hdf5.is_some())?;
            if let Some(file) = &mut self.hdf5 {
                file.append_uvw(&mut row, &values)?;
            }
        }
        if let Some(hdf5) = &mut self.hdf5 {
            hdf5.append_reindexed(&row)?;
            // The first MS response carries UVW only. Account for this
            // window only after both storage backends have committed it.
            if self.saved.format.ms() {
                self.ms.as_mut().context("missing MS worker")?.finish_row()?;
            }
        }
        self.next_sample0 = row.end;
        self.last_dump = Some(row.dump_index);
        self.revision = Some(revision);

        self.rows += 1;
        Ok(())
    }

    fn seal(&mut self, terminal: End,transport:Value) -> Result<Value> {
        ensure!(
            decimal(&terminal.next_sample0)? == self.next_sample0
                && decimal(&terminal.rows)? == self.rows,
            "terminal row or sample mismatch"
        );
        ensure!(
            terminal.reason != EndReason::ReceiverFault,
            "X ended the stream with a receiver fault"
        );
        let (_, requested_end) = self.saved.manifest.window()?;
        let complete = terminal.reason == EndReason::Completed;
        ensure!(
            !complete || (self.next_sample0 == requested_end && self.rows > 0),
            "recording does not cover the requested interval"
        );
        let reason = terminal.reason.as_str();
        let result = json!({"transport_result":if transport["missing"]=="0"{"PASS"}else{"FAIL"},"transport":transport,"state":"SEALED","reason":reason,"coverage":if complete {"COMPLETE"}else{"PARTIAL"},
            "recording_integrity":"PASS","acquisition_result":self.quality.result(complete),"quality":self.quality.report(),
            "science_qualification":"not_assessed"});
        if let Some(mut ms) = self.ms.take().filter(|_| self.saved.format.ms()) {
            ms.seal(&terminal.next_sample0, &result)?;
            drop(ms);
            let (partial, path) = self.ms_paths.as_ref().unwrap();
            ensure!(!path.exists(), "final Measurement Set already exists");
            fs::rename(partial, path)?;
            fs::File::open(path.parent().unwrap())?.sync_all()?;
            self.files[0]["state"] = json!("SEALED");
            self.files[0]["path"] = json!(path);
        }
        if let Some(hdf5) = self.hdf5.take() {
            let path = hdf5.seal(reason)?;
            let index = usize::from(self.saved.format.ms());
            self.files[index]["state"] = json!("SEALED");
            self.files[index]["path"] = json!(path);
        }
        package(&self.args,&self.saved,&self.files,&result).context("raw products sealed, archive incomplete")?;
        Ok(result)
    }
}

// Archive only the reference pinned by Hub at recording start. Never follow
// a "latest" pointer, including when two recordings share a receiver.
fn package(args:&Args,saved:&Saved,files:&[Value],result:&Value)->Result<()> {
    use xengine_output::visibility::{digest,uuid_bytes};
    let c=&saved.manifest.contract;
    let dir=args.root.join("observations").join(&c.observation_id);
    let link=&c.science["metadata"]["calibration"];
    let r=&link["reference"];
    let mut hashes=json!({});
    if !r.is_null(){
        let tid=r["template_id"].as_str().context("missing bound template ID")?;
        uuid_bytes(tid)?;
        let root=PathBuf::from(std::env::var_os("BGCAL_ROOT").unwrap_or_else(||"/var/lib/xengine/bgcal".into()));
        let target=dir.join("background");
        fs::create_dir(&target)?;
        let mut v:Value=serde_json::from_reader(fs::File::open(root.join(format!("validation/{tid}.json")))?)?;
        let sha=v.as_object_mut().context("invalid validation")?.remove("validation_sha256").context("missing hash")?;
        ensure!(sha==digest(&v)? && sha==r["validation_sha256"] && v["template_id"]==tid && v["manifest_sha256"]==r["manifest_sha256"],"validation binding mismatch");
        v["validation_sha256"]=sha;
        let t:Value=serde_json::from_reader(fs::File::open(root.join(format!("templates/{tid}.json")))?)?;
        let model=&t["template"];
        ensure!(model["reference"]["template_id"]==tid && model["manifest_sha256"]==r["manifest_sha256"] && t["sha256"]==digest(model)? && t["sha256"]==r["template_sha256"],"template binding mismatch");
        for (name,value) in [("review",&r["review"]),("template",&t),("validation",&v),("components",&model["components"]),("fixed_spurs",&r["fixed_spurs"]),("training_summary",&model["reference"])]{
            atomic_json(&target.join(format!("{name}.json")),value)?;
            hashes[name]=json!(digest(value)?);
        }
    }
    let entries=files.iter().map(|f|json!({"format":f["format"],"path":std::path::Path::new(f["path"].as_str().unwrap_or_default()).file_name().and_then(|s|s.to_str())})).collect::<Vec<_>>();
    atomic_json(&dir.join("manifest.json"),&json!({"schema":"xengine.recording.v1","recording_id":c.observation_id,"files":entries,"calibration":link,"background_sha256":hashes,"result":result}))
}
