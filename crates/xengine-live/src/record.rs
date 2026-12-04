use anyhow::{bail, Result};
use crossbeam_channel::{bounded, Sender};
use parking_lot::Mutex;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    sync::Arc,
};
use xengine_core::current::{merge, NativeProduct, BUCKET_TICKS};

enum Message {
    Row(Arc<NativeProduct>),
    Event(Value),
    Finish(bool, String),
}
#[derive(Clone)]
pub struct Recorder {
    inner: Arc<Mutex<Inner>>,
    root: PathBuf,
}
struct Inner {
    tx: Option<Sender<Message>>,
    // Sender ownership and display status do not prove that the old writer has
    // stopped: it can still be sealing files after Finish or a queue error.
    writer_active: bool,
    status: Value,
    model: Option<xengine_protocol::CorrectionIdentity>,
    start: u64,
    end: u64,
    next: u64,
    formal: bool,
    source: Value,
    hardware: Value,
    plan: Option<crate::managed::TrackingPlan>,
    started: std::time::Instant,
}
impl Recorder {
    pub fn new(root: PathBuf) -> Self {
        Self {
            root,
            inner: Arc::new(Mutex::new(Inner {
                tx: None,
                writer_active: false,
                status: json!({"state":"idle"}),
                model: None,
                start: 0,
                end: 0,
                next: 0,
                formal: false,
                source: Value::Null,
                hardware: Value::Null,
                plan: None,
                started: std::time::Instant::now(),
            })),
        }
    }
    pub fn status(&self) -> Value {
        let i = self.inner.lock();
        let mut status = i.status.clone();
        status["writer_queue_depth"] = json!(i.tx.as_ref().map_or(0, |tx| tx.len()));
        status["writer_queue_capacity"] = json!(32);
        status["writer_active"] = json!(i.writer_active);
        status
    }
    pub fn formal(&self) -> bool {
        let i = self.inner.lock();
        i.writer_active && i.formal
    }
    pub fn active(&self) -> bool {
        self.inner.lock().writer_active
    }
    /// No F status poll is needed: a stopped/expired producer may never emit an
    /// expiry packet. A recording must fail closed if complete data stops.
    pub fn check_data_timeout(&self, age: std::time::Duration, timeout: std::time::Duration) {
        let stale = {
            let i = self.inner.lock();
            i.tx.is_some() && i.started.elapsed() >= timeout && age >= timeout
        };
        if stale {
            self.stop("data timeout: no new complete spectrum products for 3 seconds");
        }
    }
    pub fn preflight(&self) -> Result<()> {
        preflight(&self.root)
    }
    pub fn start(&self, mode: &str, seconds: u64, start: u64, metadata: Value) -> Result<Value> {
        let requested_plan = if mode == "approved_tracking_plan" {
            let p: crate::managed::TrackingPlan =
                serde_json::from_value(metadata["tracking_plan"].clone())?;
            p.validate()?;
            if p.origin_sample0.is_none() {
                bail!("tracking origin must be reconciled before recording")
            }
            Some(p)
        } else {
            None
        };
        // Validate before creating files or arming a writer. Browser-facing
        // uint64 identities are decimal strings, never JSON float numbers.
        let frozen_model = recording_identity(&metadata)?;
        start
            .checked_add(
                seconds
                    .checked_mul(320_000_000)
                    .ok_or_else(|| anyhow::anyhow!("record duration overflow"))?,
            )
            .ok_or_else(|| anyhow::anyhow!("record end overflow"))?;
        let mut i = self.inner.lock();
        if i.writer_active {
            bail!("recording already active")
        }
        let dump_ms = metadata["dump_ms"].as_u64().unwrap_or(100);
        if ![100, 500].contains(&dump_ms) {
            bail!("dump_ms must be 100 or 500")
        }
        if !(1..=28800).contains(&seconds)
            || !matches!(
                mode,
                "interactive" | "formal" | "fixed_model" | "approved_tracking_plan"
            )
        {
            bail!("mode must be interactive/formal and duration_seconds within 1..28800")
        }
        fs::create_dir_all(&self.root)?;
        let stamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos();
        let id = format!("experiment-{stamp}");
        let dir = self.root.join(&id);
        fs::create_dir(&dir)?;
        let expected = seconds
            * if dump_ms == 500 {
                16_000_000
            } else {
                45_000_000
            };
        let available = available(&self.root)?;
        if available < expected + 10 * 1024 * 1024 * 1024 {
            bail!("insufficient space for complete experiment plus reserve")
        }
        fs::write(
            dir.join("settings.json"),
            serde_json::to_vec_pretty(&metadata)?,
        )?;
        let (tx, rx) = bounded(32);
        i.tx = Some(tx);
        i.started = std::time::Instant::now();
        i.start = start;
        i.end = start
            .checked_add(seconds * 320_000_000)
            .ok_or_else(|| anyhow::anyhow!("recording time overflow"))?;
        i.next = start;
        i.formal = mode != "interactive";
        i.plan = requested_plan;
        i.source = metadata["source"].clone();
        i.hardware = metadata["hardware"].clone();
        i.model = if i.formal && i.plan.is_none() {
            Some(frozen_model)
        } else {
            None
        };
        i.status = json!({"id":id,"state":"armed","mode":mode,"directory":dir,"start_sample0":start.to_string(),"end_sample0":i.end.to_string(),"files":0,"rows":0,"error":null,"counters_before":metadata.get("counters_before"),"counters_last":metadata.get("counters_before")});
        i.status["dump_ms"] = json!(dump_ms);
        i.status["storage_format"] = json!(crate::record_store::FORMAT);
        i.status["data_file"] = json!("observation.h5.partial");
        i.status["committed_blocks"] = json!(0);
        let inner = self.inner.clone();
        let end = i.end;
        i.writer_active = true;
        let spawned = std::thread::Builder::new()
            .name("xengine-record-writer".into())
            .spawn(move || {
                let result = (|| -> Result<()> {
                    let mut store = crate::record_store::Store::create(&dir, &metadata)?;
                    let mut events = OpenOptions::new()
                        .create_new(true)
                        .write(true)
                        .open(dir.join("events.jsonl"))?;
                    let mut points=OpenOptions::new().create_new(true).write(true).open(dir.join("points.jsonl"))?;
                    let mut csv=OpenOptions::new().create_new(true).write(true).open(dir.join("points.csv"))?;
                    writeln!(csv,"sample0_start,sample0_end,correction_id,model_tag,effective_sample0,configuration_crc32,bin,input_i,input_j,cross_re,cross_im,n_valid,flags,source_epoch,source_model_id,model_reference_sample0,model_valid_until_sample0,receive_session_id,time_mapping_id,time_anchor_sample0,time_anchor_tai_seconds,time_anchor_tai_fraction_ns,source_reference_sample0,source_valid_until_sample0,independent_quality")?;
                    let bins:Vec<usize>=metadata.pointer("/selection/bins").and_then(Value::as_array).map(|a|a.iter().filter_map(Value::as_u64).filter(|&x|x<4096).map(|x|x as usize).take(8).collect()).unwrap_or_else(||vec![if metadata.pointer("/stream_contract/spec_sample_rate_hz").and_then(Value::as_u64)==Some(160000000){512}else{256}]);
                    let mut rows = Vec::new();
                    let mut second = None;
                    let mut index = 0;
                    while let Ok(msg) = rx.recv() {
                        match msg {
                            Message::Event(v) => {
                                writeln!(events, "{}", v)?;
                                events.flush()?;
                            }
                            Message::Row(row) => {
                                for &bin in &bins {
                                    let mut values = Vec::new();
                                    for (a,b) in xengine_core::current::pair_list() {
                                        let k=bin*36+xengine_core::current::pair_index(a,b);
                                        let (r,im)=row.mean(bin,a,b).unwrap_or((0.,0.));
                                        writeln!(csv,"{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{}",row.sample0_start,row.sample0_end,row.model.correction_id,row.model.model_tag,row.model.effective_sample0,row.model.configuration_crc32,bin,a,b,r,im,row.n_valid[k],row.flags,row.model.source_epoch,row.model.source_model_id,row.model.model_reference_sample0,row.model.model_valid_until_sample0,independent_csv(row.model.independent))?;
                                        values.push(json!({"i":a,"j":b,"re":r,"im":im,"n_valid":row.n_valid[k]}));
                                    }
                                    writeln!(points,"{}",json!({"sample0_start":row.sample0_start.to_string(),"sample0_end":row.sample0_end.to_string(),"correction_id":row.model.correction_id.to_string(),"model_tag":row.model.model_tag.to_string(),"configuration_crc32":row.model.configuration_crc32,"effective_sample0":row.model.effective_sample0.to_string(),"model_reference_sample0":row.model.model_reference_sample0.to_string(),"model_valid_until_sample0":row.model.model_valid_until_sample0.to_string(),"source_epoch":row.model.source_epoch.to_string(),"source_model_id":row.model.source_model_id.to_string(),"independent":independent_json(row.model.independent),"bin":bin,"flags":row.flags,"values":values}))?;
                                }

                                let sec = (row.sample0_start - start) / 320_000_000;
                                if second.is_some_and(|s| s != sec) && !rows.is_empty() {
                                    let plan=inner.lock().plan.clone();
                                    store.append(&prepare_block(&rows, &metadata, plan.as_ref())?, rows.len())?;
                                    rows.clear();
                                    index += 1;
                                }
                                second = Some(sec);
                                rows.push(row);
                                let mut i = inner.lock();
                                if i.status["state"] == "armed" { i.status["state"] = json!("recording"); }
                                let n = i.status["rows"].as_u64().unwrap_or(0) + 1;
                                i.status["rows"] = json!(n);
                                i.status["files"] = json!(1);
                                i.status["committed_blocks"] = json!(index);
                            }
                            Message::Finish(ok, error) => {
                                if !rows.is_empty() {
                                    let plan=inner.lock().plan.clone();
                                    store.append(&prepare_block(&rows, &metadata, plan.as_ref())?, rows.len())?;
                                    index += 1;
                                }
                                store.seal(ok)?;
                                events.sync_all()?;points.sync_all()?;csv.sync_all()?;
                                let mut metadata_hashes = serde_json::Map::new();
                                for name in ["settings.json", "events.jsonl", "points.jsonl", "points.csv", "manifest.jsonl"] {
                                    let mut input = File::open(dir.join(name))?;
                                    let mut sha = Sha256::new();
                                    std::io::copy(&mut input, &mut sha)?;
                                    metadata_hashes.insert(name.into(), json!(hex::encode(sha.finalize())));
                                }
                                fs::write(dir.join("metadata-manifest.json"), serde_json::to_vec_pretty(&metadata_hashes)?)?;
                                let mut i = inner.lock();
                                i.status["state"] = json!(if ok { "completed" } else { "failed" });
                                i.status["complete"] = json!(ok);
                                i.status["sealed"] = json!(true);
                                i.status["data_file"] = json!(crate::record_store::DATA_FILE);
                                i.status["outcome"] = json!(if ok {"PASS"} else if error.starts_with("operator") {"ABORTED"} else {"FAIL"});
                                i.status["stop_reason"]=json!(error);
                                i.status["error"] = if ok || error.is_empty() {
                                    Value::Null
                                } else {
                                    json!(error)
                                };
                                i.status["files"] = json!(1);
                                i.status["committed_blocks"] = json!(index);
                                i.tx = None;
                                fs::write(
                                    dir.join("result.json"),
                                    serde_json::to_vec_pretty(&i.status)?,
                                )?;
                                i.writer_active = false;
                                return Ok(());
                            }
                        }
                    }
                    bail!("writer channel closed before finalization")
                })();
                if let Err(e) = result {
                    let mut i = inner.lock();
                    i.tx = None;
                    i.status["state"] = json!("failed");
                    i.status["complete"] = json!(false);
                    i.status["sealed"] = json!(false);
                    i.status["error"] = json!(e.to_string());
                    let _ = fs::write(
                        dir.join("result.json"),
                        serde_json::to_vec_pretty(&i.status).unwrap_or_default(),
                    );
                    i.writer_active = false;
                }
                let _ = end;
            });
        if let Err(error) = spawned {
            i.tx = None;
            i.writer_active = false;
            i.status["state"] = json!("failed");
            i.status["complete"] = json!(false);
            i.status["error"] = json!(error.to_string());
            return Err(error.into());
        }
        Ok(i.status.clone())
    }
    pub fn event(&self, v: Value) {
        let mut i = self.inner.lock();
        if let Some(tx) = i.tx.as_ref() {
            if tx.try_send(Message::Event(v)).is_err() {
                i.status["state"] = json!("failed");
                i.status["error"] = json!("writer event queue full/disconnected");
                i.tx = None;
            }
        }
    }
    pub fn hardware(&self, source: Value, hardware: Value) {
        let changed = {
            let i = self.inner.lock();
            i.formal
                && i.tx.is_some()
                && (source.pointer("/dac/dac_phase_epoch")
                    != i.source.pointer("/dac/dac_phase_epoch")
                    || source.get("profile") != i.source.get("profile")
                    || (i.plan.is_none()
                        && hardware.get("correction_id") != i.hardware.get("correction_id"))
                    || (i.plan.is_none()
                        && hardware.get("configuration_crc32")
                            != i.hardware.get("configuration_crc32"))
                    || hardware.get("saturation_by_adc") != i.hardware.get("saturation_by_adc"))
        };
        if changed {
            self.stop("formal capture hardware/source identity or saturation changed")
        }
    }
    pub fn counters(&self, value: Value) {
        let failure = {
            let mut i = self.inner.lock();
            if i.tx.is_none() {
                return;
            }
            let changed = i.formal
                && [
                    "parse_errors",
                    "kernel_drops",
                    "ring_drops",
                    "sequence_gaps",
                    "duplicates",
                    "gpu_errors",
                    "rx_missing_packets",
                    "kernel_packet_drops",
                    "kernel_freeze_events",
                    "missing_spectra",
                    "resync_events",
                    "alignment_discarded_packets",
                ]
                .iter()
                .any(|k| value[*k].as_u64() != i.status["counters_before"][*k].as_u64());
            i.status["counters_last"] = value;
            changed
        };
        if failure {
            self.stop("formal capture integrity counter changed");
        }
    }
    pub fn row(&self, row: Arc<NativeProduct>) {
        self.accept_row(row, false);
    }
    /// Preserve actual complete spectra in the truncated final bucket. This
    /// never completes an unfinished formal window or relaxes interior gaps.
    pub fn tail_row(&self, row: Arc<NativeProduct>) {
        self.accept_row(row, true);
    }
    fn accept_row(&self, row: Arc<NativeProduct>, final_row: bool) {
        let mut i = self.inner.lock();
        if i.tx.is_none() {
            return;
        }
        if row.sample0_start < i.start {
            return;
        }
        let finish = if row.sample0_start >= i.end {
            Some((
                !i.formal || i.next >= i.end,
                if i.formal && i.next < i.end {
                    "formal data window was skipped".into()
                } else {
                    String::new()
                },
            ))
        } else if i.formal
            && (row.sample0_start != i.next
                || (if i.plan.is_some() {
                    row.invalid_correction_flags & !(1 | 2 | 4) != 0
                } else {
                    row.invalid_frames != 0
                })
                || (row.flags
                    & if i.plan.is_some() {
                        !(1 | 4)
                    } else if final_row {
                        !1
                    } else {
                        u32::MAX
                    })
                    != 0
                || row
                    .n_valid
                    .iter()
                    .any(|&n| n != row.expected_frames.saturating_sub(row.invalid_frames))
                || (i.plan.is_none() && i.model.is_some_and(|m| m != row.model))
                || i.plan.as_ref().is_some_and(|p| !p.accepts(&row)))
        {
            Some((
                false,
                "fixed-model capture encountered invalid data or model change".into(),
            ))
        } else {
            None
        };
        if let Some((ok, e)) = finish {
            i.status["state"] = json!("draining");
            if let Some(tx) = i.tx.take() {
                let _ = tx.try_send(Message::Finish(ok, e));
            }
            return;
        }
        if i.model.is_none() {
            i.model = Some(row.model)
        }
        i.next = row.sample0_end;
        let reached = row.sample0_end >= i.end;
        if let Some(tx) = i.tx.as_ref() {
            if tx.try_send(Message::Row(row)).is_err() {
                i.status["state"] = json!("failed");
                i.status["error"] = json!("bounded writer queue full/disconnected");
                i.tx = None;
                return;
            }
        }
        if reached {
            i.status["state"] = json!("draining");
            if let Some(tx) = i.tx.take() {
                if tx.try_send(Message::Finish(true, String::new())).is_err() {
                    i.status["state"] = json!("failed");
                    i.status["error"] = json!("writer finish queue full");
                }
            }
        }
    }
    pub fn approve_plan(&self, plan: crate::managed::TrackingPlan) -> Result<()> {
        plan.validate()?;
        let mut i = self.inner.lock();
        // The managed observation contract owns plan history outside a
        // recording. A sealed recording's retained plan belongs to its files,
        // and must neither reject nor be replaced by the next observation.
        if !i.writer_active {
            return Ok(());
        }
        if let Some(old) = &i.plan {
            if !plan_extends(old, &plan) {
                bail!("tracking plan update changes already approved history")
            }
            i.plan = Some(plan);
        }
        Ok(())
    }
    pub fn finish(&self, ok: bool, error: &str) {
        let mut i = self.inner.lock();
        if let Some(tx) = i.tx.take() {
            i.status["state"] = json!("draining");
            if tx.try_send(Message::Finish(ok, error.into())).is_err() {
                i.status["state"] = json!("failed");
                i.status["error"] = json!("writer finish queue full/disconnected");
            }
        }
    }
    pub fn stop(&self, error: &str) {
        self.finish(false, error)
    }
}
fn preflight(root: &Path) -> Result<()> {
    fs::create_dir_all(root)?;
    let name = root.join(format!(".writer-preflight-{}", std::process::id()));
    let mut f = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&name)?;
    let started = std::time::Instant::now();
    let block = vec![0u8; 1024 * 1024];
    let result = (|| -> Result<()> {
        for _ in 0..64 {
            f.write_all(&block)?;
        }
        f.sync_all()?;
        let bytes_per_second = (64 * 1024 * 1024) as f64 / started.elapsed().as_secs_f64();
        if bytes_per_second < 54_000_000. {
            bail!("writer preflight bandwidth insufficient: {bytes_per_second} B/s")
        }
        Ok(())
    })();
    drop(f);
    let _ = fs::remove_file(name);
    result
}
fn available(p: &Path) -> Result<u64> {
    use std::os::unix::ffi::OsStrExt;
    let p = std::ffi::CString::new(p.as_os_str().as_bytes())?;
    let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statvfs(p.as_ptr(), &mut st) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(st.f_bavail * st.f_frsize)
}
pub(super) fn row_columns(
    rows: &[Arc<NativeProduct>],
) -> std::collections::BTreeMap<&'static str, Vec<u64>> {
    let mut result = std::collections::BTreeMap::new();
    for (name, values) in [
        (
            "receive_session_id",
            rows.iter()
                .map(|r| r.model.independent.receive_session_id)
                .collect::<Vec<_>>(),
        ),
        (
            "time_mapping_id",
            rows.iter()
                .map(|r| r.model.independent.time_mapping_id)
                .collect::<Vec<_>>(),
        ),
        (
            "time_anchor_sample0",
            rows.iter()
                .map(|r| r.model.independent.time_anchor_sample0)
                .collect::<Vec<_>>(),
        ),
        (
            "time_anchor_tai_seconds",
            rows.iter()
                .map(|r| r.model.independent.time_anchor_tai_seconds)
                .collect::<Vec<_>>(),
        ),
        (
            "time_anchor_tai_fraction_ns",
            rows.iter()
                .map(|r| r.model.independent.time_anchor_tai_fraction_ns)
                .collect::<Vec<_>>(),
        ),
        (
            "source_reference_sample0",
            rows.iter()
                .map(|r| r.model.independent.source_reference_sample0)
                .collect::<Vec<_>>(),
        ),
        (
            "source_valid_until_sample0",
            rows.iter()
                .map(|r| r.model.independent.source_valid_until_sample0)
                .collect::<Vec<_>>(),
        ),
        (
            "independent_quality",
            rows.iter()
                .map(|r| r.model.independent.independent_quality)
                .collect::<Vec<_>>(),
        ),
        (
            "sample0_start",
            rows.iter().map(|r| r.sample0_start).collect::<Vec<_>>(),
        ),
        ("sample0_end", rows.iter().map(|r| r.sample0_end).collect()),
        (
            "model_reference_sample0",
            rows.iter()
                .map(|r| r.model.model_reference_sample0)
                .collect(),
        ),
        (
            "model_valid_until_sample0",
            rows.iter()
                .map(|r| r.model.model_valid_until_sample0)
                .collect(),
        ),
        (
            "source_epoch",
            rows.iter().map(|r| r.model.source_epoch).collect(),
        ),
        (
            "source_model_id",
            rows.iter().map(|r| r.model.source_model_id).collect(),
        ),
        (
            "correction_id",
            rows.iter().map(|r| r.model.correction_id).collect(),
        ),
        (
            "model_tag",
            rows.iter().map(|r| r.model.model_tag).collect(),
        ),
        (
            "effective_sample0",
            rows.iter().map(|r| r.model.effective_sample0).collect(),
        ),
        (
            "configuration_crc32",
            rows.iter()
                .map(|r| u64::from(r.model.configuration_crc32))
                .collect(),
        ),
        ("flags", rows.iter().map(|r| u64::from(r.flags)).collect()),
        (
            "invalid_correction_flags",
            rows.iter()
                .map(|r| u64::from(r.invalid_correction_flags))
                .collect(),
        ),
        (
            "invalid_frames",
            rows.iter().map(|r| r.invalid_frames).collect(),
        ),
    ] {
        result.insert(name, values);
    }
    for (name, values) in [
        (
            "first_sample0",
            rows.iter().map(|r| r.first_sample0).collect::<Vec<_>>(),
        ),
        (
            "last_sample0",
            rows.iter().map(|r| r.last_sample0).collect(),
        ),
        (
            "expected_frames",
            rows.iter().map(|r| r.expected_frames).collect(),
        ),
    ] {
        result.insert(name, values);
    }
    result
}
#[cfg(test)]
fn write_rows(group: &hdf5::Group, rows: &[Arc<NativeProduct>]) -> Result<()> {
    let n = rows.len();
    let sums: Vec<i64> = rows.iter().flat_map(|r| r.sum.iter().copied()).collect();
    let counts: Vec<u64> = rows
        .iter()
        .flat_map(|r| r.n_valid.iter().copied())
        .collect();
    group
        .new_dataset::<i64>()
        .shape((n, 4096, 36, 2))
        .create("sum_i64")?
        .write_raw(&sums)?;
    group
        .new_dataset::<u64>()
        .shape((n, 4096, 36))
        .create("n_valid")?
        .write_raw(&counts)?;
    let ranges: Vec<u64> = rows
        .iter()
        .enumerate()
        .flat_map(|(index, row)| {
            row.valid_ranges
                .iter()
                .flat_map(move |r| [index as u64, r[0], r[1]])
        })
        .collect();
    group
        .new_dataset::<u64>()
        .shape((ranges.len() / 3, 3))
        .create("valid_ranges_u64")?
        .write_raw(&ranges)?;
    for (name, values) in row_columns(rows) {
        group
            .new_dataset::<u64>()
            .shape(n)
            .create(name)?
            .write_raw(&values)?;
    }
    Ok(())
}
#[cfg(test)]
fn write_file(dir: &Path, index: u64, rows: &[Arc<NativeProduct>]) -> Result<()> {
    write_file_with_metadata(dir, index, rows, &json!({"input_kind":"unspecified"}), None)
}
fn coalesce_dumps(rows: &[Arc<NativeProduct>], dump_ms: u64) -> Result<Vec<Arc<NativeProduct>>> {
    if rows.is_empty() || ![100, 500].contains(&dump_ms) {
        bail!("nonempty rows and dump_ms=100/500 required")
    }
    if dump_ms == 100 {
        return Ok(rows.to_vec());
    }
    let width = dump_ms * 320_000;
    let anchor = rows[0].sample0_start;
    let mut result = Vec::new();
    let mut group: Vec<NativeProduct> = Vec::new();
    for row in rows {
        if let Some(first) = group.first() {
            let last = group.last().unwrap();
            if row.model != first.model
                || row.sample0_start != last.sample0_end
                || (row.sample0_start - anchor) / width != (first.sample0_start - anchor) / width
            {
                result.push(Arc::new(merge(&group).map_err(anyhow::Error::msg)?));
                group.clear();
            }
        }
        group.push(row.as_ref().clone());
    }
    if !group.is_empty() {
        result.push(Arc::new(merge(&group).map_err(anyhow::Error::msg)?));
    }
    Ok(result)
}
pub(super) struct ProductBlock {
    pub native: Vec<Arc<NativeProduct>>,
    pub one_second: Vec<Arc<NativeProduct>>,
    pub metadata: Value,
}
fn prepare_block(
    rows: &[Arc<NativeProduct>],
    settings: &Value,
    plan: Option<&crate::managed::TrackingPlan>,
) -> Result<ProductBlock> {
    let dump_ms = settings["dump_ms"].as_u64().unwrap_or(100);
    let native = coalesce_dumps(rows, dump_ms)?;
    // Keep only approvals needed to recompute this file, rather than copying
    // eight hours of approved history into every one-second HDF5 file.
    let local_plan = plan.map(|p| {
        let mut result = p.clone();
        let origin = p
            .origin_sample0
            .as_ref()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0);
        result.segments.retain(|s| {
            let lo = s.model_reference_sample0.parse::<u64>().unwrap() + origin;
            let hi = s.valid_until_sample0.parse::<u64>().unwrap() + origin;
            lo < rows.last().unwrap().sample0_end && hi > rows[0].sample0_start
        });
        result
    });
    let mut one_second = Vec::new();
    let tracking = plan.is_some();
    let contiguous = rows
        .windows(2)
        .all(|w| w[0].sample0_end == w[1].sample0_start);
    let same_source = rows
        .iter()
        .all(|r| r.model.source_epoch == rows[0].model.source_epoch);
    let complete = contiguous
        && same_source
        && if let Some(p) = plan {
            rows.last().unwrap().sample0_end - rows[0].sample0_start == 320_000_000
                && rows.iter().all(|r| {
                    r.flags & !(1 | 4) == 0
                        && r.invalid_correction_flags & !(1 | 2 | 4) == 0
                        && p.accepts(r)
                })
        } else {
            rows.len() == 10
                && rows.iter().all(|r| {
                    r.sample0_end - r.sample0_start == BUCKET_TICKS
                        && r.flags == 0
                        && r.model == rows[0].model
                })
        };
    if complete {
        let mut copied: Vec<_> = rows.iter().map(|r| r.as_ref().clone()).collect();
        // A tracking aggregate is identified by its coverage table. Never
        // advertise a single execution segment for a mixed sum.
        if tracking {
            for r in &mut copied {
                r.model = rows[0].model;
                r.flags = 0;
            }
        }
        let mut merged = merge(&copied).map_err(anyhow::Error::msg)?;
        if tracking && merged.invalid_frames > 0 {
            merged.flags |= 4;
        }
        if tracking && rows.iter().any(|r| r.model != rows[0].model) {
            merged.model.correction_id = 0;
            merged.model.source_model_id = 0;
        }
        one_second.push(Arc::new(merged));
    }
    let coverage:Vec<_>=native.iter().map(|r|json!({"sample0_start":r.sample0_start.to_string(),"sample0_end":r.sample0_end.to_string(),"model":crate::web::identity(r.model),"flags":r.flags,"invalid_frames":r.invalid_frames,"invalid_correction_flags":r.invalid_correction_flags,"expected_frames":r.expected_frames,"valid_count":r.n_valid.first()})).collect();
    let metadata = json!({"schema":"xengine.products.v3","visibility_definition":"sum(Xi*conj(Xj)); mean=sum/n_valid","pairs":xengine_core::current::pair_list(),"sample0_rate_hz":320000000,"rate_hz":rows[0].rate_hz,"board_id":rows[0].board_id,"native_integration_ms":dump_ms,"input_statistics_ms":100,"points_integration_ms":100,"dump_boundary_policy":"split at execution model boundaries; retain every valid sample","one_second_complete":complete,"one_second_identity":if tracking {"execution_coverage"}else{"fixed_model"},"input_kind":settings.get("input_kind").unwrap_or(&Value::Null),"observation":settings.get("observation"),"execution_coverage":coverage,"approved_plan":local_plan});
    Ok(ProductBlock {
        native,
        one_second,
        metadata,
    })
}
#[cfg(test)]
fn write_file_with_metadata(
    dir: &Path,
    index: u64,
    rows: &[Arc<NativeProduct>],
    settings: &Value,
    plan: Option<&crate::managed::TrackingPlan>,
) -> Result<()> {
    let block = prepare_block(rows, settings, plan)?;
    let native = &block.native;
    let dump_ms = settings["dump_ms"].as_u64().unwrap_or(100);
    let tmp = dir.join(format!("products-{index:06}.h5.tmp"));
    let path = tmp.with_extension("");
    {
        let file = hdf5::File::create(&tmp)?;
        write_rows(&file.create_group("native")?, native)?;
        if !block.one_second.is_empty() {
            write_rows(&file.create_group("one_second")?, &block.one_second)?;
        }
        let bytes = serde_json::to_vec(&block.metadata)?;
        file.new_dataset::<u8>()
            .shape(bytes.len())
            .create("metadata_json")?
            .write_raw(&bytes)?;
        file.flush()?;
    }
    File::open(&tmp)?.sync_all()?;
    fs::rename(&tmp, &path)?;
    let mut f = File::open(&path)?;
    let mut sha = Sha256::new();
    std::io::copy(&mut f, &mut sha)?;
    let digest = hex::encode(sha.finalize());
    let mut manifest = OpenOptions::new()
        .append(true)
        .create(true)
        .open(dir.join("manifest.jsonl"))?;
    writeln!(
        manifest,
        "{}",
        json!({"file":path.file_name().unwrap().to_string_lossy(),"sha256":digest,"bytes":fs::metadata(&path)?.len(),"rows":native.len(),"input_rows":rows.len(),"dump_ms":dump_ms,"sample0_start":rows[0].sample0_start.to_string(),"sample0_end":rows.last().unwrap().sample0_end.to_string()})
    )?;
    manifest.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use xengine_core::current::Grid;
    use xengine_protocol::CorrectionIdentity;
    fn temp() -> PathBuf {
        let p = std::env::temp_dir().join(format!(
            "xengine-record-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir(&p).unwrap();
        p
    }
    fn rows() -> Vec<Arc<NativeProduct>> {
        let g = Grid::new(3416, 160_000_000).unwrap();
        (0..10)
            .map(|i| {
                let mut r = NativeProduct::new(
                    g,
                    i,
                    160_000_000,
                    1,
                    CorrectionIdentity {
                        correction_id: 9007199254740999,
                        ..Default::default()
                    },
                );
                r.n_valid.fill(r.expected_frames);
                r.first_sample0 =
                    g.epoch + (r.sample0_start - g.epoch).div_ceil(g.stride) * g.stride;
                r.last_sample0 = r.first_sample0 + (r.expected_frames - 1) * g.stride;
                r.valid_ranges = vec![[r.first_sample0, r.expected_frames]];
                for (k, x) in r.sum.iter_mut().enumerate() {
                    *x = (i64::from(i32::MAX) + 1) * r.expected_frames as i64 + k as i64;
                }
                Arc::new(r)
            })
            .collect()
    }
    #[test]
    fn half_second_dumps_preserve_exact_sums_counts_and_model_boundaries() {
        for rate in [160_000_000, 320_000_000] {
            let g = Grid::new(3416, rate).unwrap();
            let mut all = physical_rows();
            for (i, row) in all.iter_mut().enumerate() {
                let r = Arc::make_mut(row);
                let old = r.expected_frames;
                r.rate_hz = rate;
                r.expected_frames = g.expected(i as u64);
                r.first_sample0 =
                    g.epoch + (r.sample0_start - g.epoch).div_ceil(g.stride) * g.stride;
                r.last_sample0 = r.first_sample0 + (r.expected_frames - 1) * g.stride;
                r.valid_ranges = vec![[r.first_sample0, r.expected_frames]];
                r.n_valid.fill(r.expected_frames);
                for x in &mut r.sum {
                    *x = *x / old as i64 * r.expected_frames as i64;
                }
            }
            let merged = coalesce_dumps(&all, 500).unwrap();
            assert_eq!(merged.len(), 2);
            assert_eq!(merged[0].sample0_end - merged[0].sample0_start, 160_000_000);
            for k in 0..merged[0].sum.len() {
                assert_eq!(
                    merged[0].sum[k],
                    all[..5].iter().map(|r| r.sum[k]).sum::<i64>()
                );
            }
            for row in &mut all[3..] {
                Arc::make_mut(row).model.correction_id += 1;
            }
            let split = coalesce_dumps(&all, 500).unwrap();
            assert_eq!(split.len(), 3);
            assert_eq!(split[0].sample0_end, all[3].sample0_start);
            assert_eq!(
                split.iter().map(|r| r.n_valid[0]).sum::<u64>(),
                all.iter().map(|r| r.n_valid[0]).sum::<u64>()
            );
            assert_eq!(
                split.iter().map(|r| r.sum[1]).sum::<i64>(),
                all.iter().map(|r| r.sum[1]).sum::<i64>()
            );
        }
    }
    #[test]
    fn half_second_file_replays_with_exact_one_second_merge() {
        let p = temp();
        let rec = Recorder::new(p.clone());
        let mut meta = metadata();
        meta["dump_ms"] = json!(500);
        rec.start("formal", 1, 3416, meta).unwrap();
        for r in physical_rows() {
            rec.row(r);
        }
        let status = wait(&rec);
        assert_eq!(status["state"], "completed", "{status}");
        let root = Path::new(status["directory"].as_str().unwrap());
        assert_eq!(crate::review::run(root).unwrap()["complete_seconds"], 1);
        let file = hdf5::File::open(root.join("observation.h5")).unwrap();
        assert_eq!(
            file.dataset("native/sum_i64").unwrap().shape(),
            vec![2, 4096, 36, 2]
        );
        drop(file);
        fs::remove_dir_all(p).unwrap();
    }
    #[test]
    fn hdf5_exact_integers_and_weighted_second_round_trip() {
        let p = temp();
        let r = rows();
        write_file(&p, 0, &r).unwrap();
        let f = hdf5::File::open(p.join("products-000000.h5")).unwrap();
        assert_eq!(
            f.dataset("native/sum_i64").unwrap().shape(),
            vec![10, 4096, 36, 2]
        );
        let v = f
            .dataset("native/sum_i64")
            .unwrap()
            .read_raw::<i64>()
            .unwrap();
        assert_eq!(&v[..r[0].sum.len()], r[0].sum.as_slice());
        let m = f
            .dataset("one_second/sum_i64")
            .unwrap()
            .read_raw::<i64>()
            .unwrap();
        for k in 0..m.len() {
            assert_eq!(m[k], r.iter().map(|x| x.sum[k]).sum::<i64>());
        }
        let n = f
            .dataset("one_second/n_valid")
            .unwrap()
            .read_raw::<u64>()
            .unwrap();
        assert!(n.iter().all(|&v| v == 39063));
        let id = f
            .dataset("native/correction_id")
            .unwrap()
            .read_raw::<u64>()
            .unwrap();
        assert!(id.iter().all(|&v| v == 9007199254740999));
        drop(f);
        fs::remove_dir_all(p).unwrap();
    }
    #[test]
    fn mixed_models_never_form_one_second_product() {
        let p = temp();
        let mut r = rows();
        Arc::make_mut(&mut r[3]).model.correction_id += 1;
        write_file(&p, 0, &r).unwrap();
        let f = hdf5::File::open(p.join("products-000000.h5")).unwrap();
        assert!(!f.link_exists("one_second"));
        assert!(f.link_exists("native"));
        drop(f);
        fs::remove_dir_all(p).unwrap();
    }
    fn physical_rows() -> Vec<Arc<NativeProduct>> {
        let mut all = rows();
        for r in &mut all {
            let r = Arc::make_mut(r);
            for bin in 0..4096 {
                for (a, b) in xengine_core::current::pair_list() {
                    let k = bin * 36 + xengine_core::current::pair_index(a, b);
                    let (ar, ai) = (a as i64 + 1, -(a as i64));
                    let (br, bi) = (b as i64 + 1, -(b as i64));
                    r.sum[k * 2] = (ar * br + ai * bi) * r.expected_frames as i64;
                    r.sum[k * 2 + 1] = (ai * br - ar * bi) * r.expected_frames as i64;
                }
            }
        }
        all
    }
    fn wait(recorder: &Recorder) -> Value {
        for _ in 0..500 {
            let v = recorder.status();
            if matches!(v["state"].as_str(), Some("completed" | "failed")) && !recorder.active() {
                return v;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        panic!("writer did not terminate")
    }
    fn metadata() -> Value {
        json!({"epoch_sample0":"3416","sample0_stride_raw":8192,"hardware":{"correction_id":"9007199254740999","model_tag":"0","effective_sample0":"0","configuration_crc32":0}})
    }
    fn v6_metadata() -> Value {
        let mut meta = metadata();
        meta["stream_contract"] = json!({"version":6});
        meta["actual_output_sample0"] = json!("3416");
        meta["actual_output_model"] = meta["hardware"].clone();
        meta["actual_output_model"]["independent"] =
            independent_json(xengine_protocol::IndependentIdentity {
                receive_session_id: (1 << 63) + 17,
                time_mapping_id: (1 << 63) + 29,
                time_anchor_sample0: 3416,
                independent_quality: 4 << 32,
                ..Default::default()
            });
        meta
    }
    #[test]
    fn v6_recording_never_defaults_missing_or_malformed_output_identity() {
        let p = temp();
        let rec = Recorder::new(p.clone());
        let meta = v6_metadata();
        let identity = recording_identity(&meta).unwrap();
        assert_eq!(identity.independent.receive_session_id, (1 << 63) + 17);
        for fault in ["missing", "numeric", "wrong_source", "invalid_fraction"] {
            let mut broken = meta.clone();
            match fault {
                "missing" => broken["actual_output_model"]["independent"] = Value::Null,
                "numeric" => {
                    broken["actual_output_model"]["independent"]["receive_session_id"] =
                        json!((1_u64 << 63) + 17)
                }
                "wrong_source" => broken["actual_output_model"]["source_epoch"] = json!("1"),
                _ => {
                    broken["actual_output_model"]["independent"]["time_anchor_tai_fraction_ns"] =
                        json!("1000000000")
                }
            }
            assert!(rec.start("formal", 1, 3416, broken).is_err(), "{fault}");
            assert!(!rec.active());
            assert_eq!(fs::read_dir(&p).unwrap().count(), 0);
        }
        fs::remove_dir_all(p).unwrap();
    }
    #[test]
    fn v6_identity_round_trips_hdf5_json_and_csv_as_exact_integers() {
        let p = temp();
        let rec = Recorder::new(p.clone());
        let meta = v6_metadata();
        let identity = recording_identity(&meta).unwrap();
        rec.start("formal", 1, 3416, meta).unwrap();
        for mut row in physical_rows() {
            Arc::make_mut(&mut row).model = identity;
            rec.row(row);
        }
        let status = wait(&rec);
        assert_eq!(status["state"], "completed", "{status}");
        let root = Path::new(status["directory"].as_str().unwrap());
        let f = hdf5::File::open(root.join("observation.h5")).unwrap();
        for (name, value) in independent_values(identity.independent) {
            let native = f
                .dataset(&format!("native/{name}"))
                .unwrap()
                .read_raw::<u64>()
                .unwrap();
            assert_eq!(native.len(), 10);
            assert!(native.iter().all(|&n| n == value));
            let merged = f
                .dataset(&format!("one_second/{name}"))
                .unwrap()
                .read_raw::<u64>()
                .unwrap();
            assert_eq!(merged, vec![value]);
        }
        drop(f);
        let csv = fs::read_to_string(root.join("points.csv")).unwrap();
        let mut lines = csv.lines();
        let header = lines.next().unwrap().split(',').collect::<Vec<_>>();
        let row = lines.next().unwrap().split(',').collect::<Vec<_>>();
        assert_eq!(header.len(), row.len());
        assert_eq!(
            row[header
                .iter()
                .position(|&n| n == "receive_session_id")
                .unwrap()],
            "9223372036854775825"
        );
        let points = fs::read_to_string(root.join("points.jsonl")).unwrap();
        let point: Value = serde_json::from_str(points.lines().next().unwrap()).unwrap();
        assert_eq!(
            point["independent"]["receive_session_id"],
            "9223372036854775825"
        );
        assert_eq!(
            point["independent"]["time_mapping_id"],
            "9223372036854775837"
        );
        fs::remove_dir_all(p).unwrap();
    }
    fn observation_plan(n: u64) -> crate::managed::TrackingPlan {
        serde_json::from_value(json!({
            "plan_id":format!("observation-{n}"),"plan_tag":(77+n).to_string(),
            "configuration_crc32":42+n,"origin_sample0":"3416",
            "segments":[{"segment_id":"1","model_reference_sample0":"0",
                "valid_until_sample0":"640000000","source_epoch":n.to_string(),
                "source_model_id":(100+n).to_string()}]}))
        .unwrap()
    }
    #[test]
    fn consecutive_observations_can_approve_new_plans_without_changing_sealed_archives() {
        let p = temp();
        let rec = Recorder::new(p.clone());
        let mut archived = Vec::new();
        for n in 1..=3 {
            let plan = observation_plan(n);
            // This is the ordering used by Hub: prepare/reconcile the new
            // observation's plan before starting its recording.
            rec.approve_plan(plan.clone()).unwrap();
            let mut meta = metadata();
            meta["tracking_plan"] = serde_json::to_value(&plan).unwrap();
            meta["observation"] = json!({"observation_id":format!("observation-{n}")});
            rec.start("approved_tracking_plan", 1, 3416, meta).unwrap();
            for mut row in physical_rows() {
                Arc::make_mut(&mut row).model = CorrectionIdentity {
                    correction_id: 1,
                    model_tag: 77 + n,
                    configuration_crc32: (42 + n) as u32,
                    effective_sample0: 3416,
                    model_reference_sample0: 3416,
                    model_valid_until_sample0: 3416 + 640000000,
                    source_epoch: n,
                    source_model_id: 100 + n,
                    independent: Default::default(),
                };
                rec.row(row);
            }
            let status = wait(&rec);
            assert_eq!(status["state"], "completed", "{status}");
            let dir = PathBuf::from(status["directory"].as_str().unwrap());
            crate::review::run(&dir).unwrap();
            for file in fs::read_dir(&dir).unwrap() {
                let file = file.unwrap().path();
                archived.push((
                    file.clone(),
                    hex::encode(Sha256::digest(fs::read(file).unwrap())),
                ));
            }
            // A terminal recorder retains the old plan only for its evidence.
            assert_eq!(
                rec.inner.lock().plan.as_ref().unwrap().plan_id,
                plan.plan_id
            );
        }
        for (file, digest) in archived {
            assert_eq!(hex::encode(Sha256::digest(fs::read(file).unwrap())), digest);
        }
        fs::remove_dir_all(p).unwrap();
    }
    #[test]
    fn active_and_draining_writers_still_reject_history_changes_and_accept_extensions() {
        let p = temp();
        let rec = Recorder::new(p.clone());
        // Hold a deterministic fake writer in each state, including the queue
        // failure window where its sender is gone but its thread still seals.
        let old = observation_plan(1);
        for state in ["armed", "recording", "draining", "failed"] {
            {
                let mut i = rec.inner.lock();
                i.writer_active = true;
                i.formal = true;
                i.status = json!({"state":state});
                i.plan = Some(old.clone());
                i.tx = None;
            }
            assert!(rec.active());
            assert!(rec.formal());
            assert!(rec.start("interactive", 1, 3416, metadata()).is_err());
            assert!(rec.approve_plan(observation_plan(2)).is_err());
            let mut rewrite = old.clone();
            rewrite.segments[0].source_model_id = "999".into();
            assert!(rec.approve_plan(rewrite).is_err());
            let mut extended = old.clone();
            let mut next = old.segments[0].clone();
            next.segment_id = "2".into();
            next.model_reference_sample0 = "640000000".into();
            next.valid_until_sample0 = "1280000000".into();
            extended.segments.push(next);
            rec.approve_plan(extended).unwrap();
        }
        rec.inner.lock().writer_active = false;
        rec.approve_plan(observation_plan(2)).unwrap();
        fs::remove_dir_all(p).unwrap();
    }
    #[test]
    fn independent_review_accepts_exact_physical_data_and_rejects_tampering() {
        let p = temp();
        let rec = Recorder::new(p.clone());
        rec.start("formal", 1, 3416, metadata()).unwrap();
        for row in physical_rows() {
            rec.row(row)
        }
        let status = wait(&rec);
        assert_eq!(status["state"], "completed");
        let dir = PathBuf::from(status["directory"].as_str().unwrap());
        let review = crate::review::run(&dir).unwrap();
        assert_eq!(review["complete_seconds"], 1);
        fs::write(dir.join("settings.json"), b"{}").unwrap();
        assert!(crate::review::run(&dir)
            .unwrap_err()
            .to_string()
            .contains("SHA mismatch"));
        fs::remove_dir_all(p).unwrap();
    }
    #[test]
    fn approved_tracking_merges_segments_and_replays_without_crossing_source_epoch() {
        exercise_approved_tracking(100);
        exercise_approved_tracking(500);
    }
    fn exercise_approved_tracking(dump_ms: u64) {
        let p = temp();
        let rec = Recorder::new(p.clone());
        let plan:crate::managed::TrackingPlan=serde_json::from_value(json!({
            "plan_id":"track-a","plan_tag":"77","configuration_crc32":42,"origin_sample0":"3416",
            "segments":[
              {"segment_id":"1","model_reference_sample0":"0","valid_until_sample0":"640000000","source_epoch":"9","source_model_id":"11"},
              {"segment_id":"2","model_reference_sample0":"640000000","valid_until_sample0":"1280000000","source_epoch":"9","source_model_id":"12"}
            ]})).unwrap();
        let mut meta = metadata();
        meta["dump_ms"] = json!(dump_ms);
        meta["tracking_plan"] = serde_json::to_value(&plan).unwrap();
        meta["input_kind"] = json!("simulated_sky_tone");
        let start = 3416 + 15 * BUCKET_TICKS;
        rec.start("approved_tracking_plan", 1, start, meta).unwrap();
        for (i, mut row) in physical_rows().into_iter().enumerate() {
            let r = Arc::make_mut(&mut row);
            let old = r.expected_frames;
            r.sample0_start += 15 * BUCKET_TICKS;
            r.sample0_end += 15 * BUCKET_TICKS;
            r.bucket += 15;
            r.first_sample0 = 3416 + (r.sample0_start - 3416).div_ceil(8192) * 8192;
            r.last_sample0 = 3416 + ((r.sample0_end - 3416).div_ceil(8192) - 1) * 8192;
            r.expected_frames =
                (r.sample0_end - 3416).div_ceil(8192) - (r.sample0_start - 3416).div_ceil(8192);
            for v in &mut r.sum {
                *v = *v / old as i64 * r.expected_frames as i64;
            }
            r.n_valid.fill(r.expected_frames);
            let second = i >= 5;
            r.model = CorrectionIdentity {
                correction_id: if second { 2 } else { 1 },
                model_tag: 77,
                configuration_crc32: 42,
                effective_sample0: 3416 + if second { 640000000 } else { 0 },
                model_reference_sample0: 3416 + if second { 640000000 } else { 0 },
                model_valid_until_sample0: 3416 + if second { 1280000000 } else { 640000000 },
                source_epoch: 9,
                source_model_id: if second { 12 } else { 11 },
                independent: Default::default(),
            };
            if i == 5 {
                r.invalid_frames = 1;
                r.invalid_correction_flags = 2;
                r.flags = 4;
                for v in &mut r.sum {
                    *v = *v / r.expected_frames as i64 * (r.expected_frames - 1) as i64;
                }
                r.n_valid.fill(r.expected_frames - 1);
            }
            r.valid_ranges = if i == 5 {
                vec![
                    [r.first_sample0, 10],
                    [r.first_sample0 + 11 * 8192, r.n_valid[0] - 10],
                ]
            } else {
                vec![[r.first_sample0, r.n_valid[0]]]
            };
            assert!(plan.accepts(r));
            rec.row(row);
        }
        let status = wait(&rec);
        assert_eq!(status["state"], "completed", "{status}");
        let root = Path::new(status["directory"].as_str().unwrap());
        let result = crate::review::run(root).unwrap();
        assert_eq!(result["complete_seconds"], 1);
        let f = hdf5::File::open(root.join("observation.h5")).unwrap();
        assert_eq!(
            f.dataset("one_second/correction_id")
                .unwrap()
                .read_raw::<u64>()
                .unwrap(),
            vec![0]
        );
        let entry: Value = serde_json::from_str(
            fs::read_to_string(root.join("manifest.jsonl"))
                .unwrap()
                .lines()
                .next()
                .unwrap(),
        )
        .unwrap();
        let metadata = crate::record_store::open_block(root, &entry, Some(&f))
            .unwrap()
            .metadata;
        assert_eq!(
            f.dataset("native/valid_ranges_u64").unwrap().shape(),
            vec![if dump_ms == 500 { 3 } else { 11 }, 3]
        );
        assert_eq!(
            f.dataset("one_second/valid_ranges_u64").unwrap().shape(),
            vec![2, 3]
        );
        assert_eq!(metadata["input_kind"], "simulated_sky_tone");
        assert_eq!(
            metadata["execution_coverage"].as_array().unwrap().len(),
            if dump_ms == 500 { 2 } else { 10 }
        );
        drop(f);
        let mut reset = plan.clone();
        reset.segments[1].source_epoch = "10".into();
        assert!(reset.validate().is_err());
        fs::remove_dir_all(p).unwrap();
    }
    #[test]
    fn formal_capture_rejects_new_integrity_fields_even_with_zero_legacy_sum() {
        for key in [
            "rx_missing_packets",
            "kernel_freeze_events",
            "missing_spectra",
        ] {
            let p = temp();
            let rec = Recorder::new(p.clone());
            let zero = json!({"parse_errors":0,"kernel_drops":0,"ring_drops":0,"sequence_gaps":0,"duplicates":0,"gpu_errors":0,"rx_missing_packets":0,"kernel_packet_drops":0,"kernel_freeze_events":0,"missing_spectra":0,"resync_events":0,"alignment_discarded_packets":0});
            let mut meta = metadata();
            meta["counters_before"] = zero.clone();
            rec.start("formal", 1, 3416, meta).unwrap();
            let mut changed = zero;
            changed[key] = json!(1);
            rec.counters(changed);
            let state = wait(&rec);
            assert_eq!(state["complete"], false);
            assert!(state["error"]
                .as_str()
                .unwrap()
                .contains("integrity counter"));
            fs::remove_dir_all(p).unwrap();
        }
    }
    #[test]
    fn stopping_preserves_final_full_window_and_records_early_tail_as_aborted() {
        for early in [false, true] {
            let p = temp();
            let rec = Recorder::new(p.clone());
            rec.start("formal", 1, 3416, metadata()).unwrap();
            let mut all = physical_rows();
            let mut last = all.pop().unwrap();
            let r = Arc::make_mut(&mut last);
            let original = r.expected_frames;
            let g = Grid::new(3416, 160_000_000).unwrap();
            let next = r.last_sample0 + g.stride - if early { g.stride } else { 0 };
            crate::drain::finish_row(r, g, next);
            if early {
                for n in &mut r.sum {
                    *n = *n / original as i64 * r.expected_frames as i64;
                }
                r.n_valid.fill(r.expected_frames);
                r.last_sample0 -= g.stride;
                r.valid_ranges[0][1] -= 1;
            }
            for row in all {
                rec.row(row);
            }
            rec.tail_row(last.clone());
            if early {
                rec.stop("operator stopped before requested recording window ended");
            }
            let status = wait(&rec);
            assert_eq!(status["rows"], 10);
            assert_eq!(status["outcome"], if early { "ABORTED" } else { "PASS" });
            let dir = Path::new(status["directory"].as_str().unwrap());
            let f = hdf5::File::open(dir.join("observation.h5")).unwrap();
            let counts = f
                .dataset("native/n_valid")
                .unwrap()
                .read_raw::<u64>()
                .unwrap();
            assert_eq!(*counts.last().unwrap(), last.expected_frames);
            assert_eq!(
                f.dataset("one_second/sum_i64").unwrap().shape()[0],
                usize::from(!early)
            );
            drop(f);
            if !early {
                assert_eq!(crate::review::run(dir).unwrap()["complete_seconds"], 1);
            }
            fs::remove_dir_all(p).unwrap();
        }
    }
    #[test]
    fn final_row_does_not_relax_formal_gap_counts() {
        let p = temp();
        let rec = Recorder::new(p.clone());
        rec.start("formal", 1, 3416, metadata()).unwrap();
        let mut row = physical_rows().remove(0);
        Arc::make_mut(&mut row).n_valid[0] -= 1;
        rec.tail_row(row);
        assert_eq!(wait(&rec)["outcome"], "FAIL");
        fs::remove_dir_all(p).unwrap();
    }
    #[test]
    fn missing_data_timeout_has_startup_grace_and_seals_failure_without_expiry_packet() {
        use std::time::{Duration, Instant};
        let p = temp();
        let rec = Recorder::new(p.clone());
        rec.start("formal", 1, 3416, metadata()).unwrap();
        rec.check_data_timeout(Duration::from_secs(10), Duration::from_secs(3));
        assert!(rec.active());
        rec.inner.lock().started = Instant::now() - Duration::from_secs(4);
        rec.check_data_timeout(Duration::from_millis(100), Duration::from_secs(3));
        assert!(rec.active());
        rec.check_data_timeout(Duration::from_secs(4), Duration::from_secs(3));
        let status = wait(&rec);
        assert_eq!(status["outcome"], "FAIL");
        assert_eq!(status["sealed"], true);
        assert!(status["error"].as_str().unwrap().contains("data timeout"));
        fs::remove_dir_all(p).unwrap();
    }
    #[test]
    fn formal_model_and_counter_changes_fail_without_success_seal() {
        for counter in [false, true] {
            let p = temp();
            let rec = Recorder::new(p.clone());
            rec.start("formal", 1, 3416, metadata()).unwrap();
            if counter {
                rec.counters(json!({"parse_errors":1}));
            } else {
                let mut r = physical_rows().remove(0);
                Arc::make_mut(&mut r).model.correction_id += 1;
                rec.row(r);
            }
            let status = wait(&rec);
            assert_eq!(status["state"], "failed");
            assert_eq!(status["complete"], false);
            assert!(crate::review::run(Path::new(status["directory"].as_str().unwrap())).is_err());
            fs::remove_dir_all(p).unwrap();
        }
    }
}

fn parse_id(v: &Value, default: u64) -> u64 {
    v.as_str()
        .and_then(|s| s.parse().ok())
        .or_else(|| v.as_u64())
        .unwrap_or(default)
}
fn independent_values(i: xengine_protocol::IndependentIdentity) -> [(&'static str, u64); 8] {
    [
        ("receive_session_id", i.receive_session_id),
        ("time_mapping_id", i.time_mapping_id),
        ("time_anchor_sample0", i.time_anchor_sample0),
        ("time_anchor_tai_seconds", i.time_anchor_tai_seconds),
        ("time_anchor_tai_fraction_ns", i.time_anchor_tai_fraction_ns),
        ("source_reference_sample0", i.source_reference_sample0),
        ("source_valid_until_sample0", i.source_valid_until_sample0),
        ("independent_quality", i.independent_quality),
    ]
}
fn independent_csv(i: xengine_protocol::IndependentIdentity) -> String {
    independent_values(i)
        .iter()
        .map(|(_, v)| v.to_string())
        .collect::<Vec<_>>()
        .join(",")
}
fn independent_json(i: xengine_protocol::IndependentIdentity) -> Value {
    Value::Object(
        independent_values(i)
            .into_iter()
            .map(|(k, v)| (k.to_owned(), json!(v.to_string())))
            .collect(),
    )
}
fn recording_identity(metadata: &Value) -> Result<xengine_protocol::CorrectionIdentity> {
    let v6 = metadata
        .pointer("/stream_contract/version")
        .and_then(Value::as_u64)
        == Some(6);
    let model = metadata
        .get("actual_output_model")
        .filter(|v| v.is_object())
        .unwrap_or(&metadata["hardware"]);
    if v6 && !metadata["actual_output_model"].is_object() {
        bail!("v6 recording requires actual output model identity")
    }
    let mut independent = xengine_protocol::IndependentIdentity::default();
    if v6 || model["independent"].is_object() {
        let read = |key: &str| -> Result<u64> {
            let value = model["independent"][key]
                .as_str()
                .filter(|s| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()))
                .ok_or_else(|| {
                    anyhow::anyhow!("independent {key} must be a decimal uint64 string")
                })?;
            Ok(value.parse::<u64>()?)
        };
        independent = xengine_protocol::IndependentIdentity {
            receive_session_id: read("receive_session_id")?,
            time_mapping_id: read("time_mapping_id")?,
            time_anchor_sample0: read("time_anchor_sample0")?,
            time_anchor_tai_seconds: read("time_anchor_tai_seconds")?,
            time_anchor_tai_fraction_ns: read("time_anchor_tai_fraction_ns")?,
            source_reference_sample0: read("source_reference_sample0")?,
            source_valid_until_sample0: read("source_valid_until_sample0")?,
            independent_quality: read("independent_quality")?,
        };
    }
    let identity = xengine_protocol::CorrectionIdentity {
        correction_id: parse_id(&model["correction_id"], 0),
        model_tag: parse_id(&model["model_tag"], 0),
        effective_sample0: parse_id(&model["effective_sample0"], 0),
        configuration_crc32: parse_id(&model["configuration_crc32"], 0).try_into()?,
        model_reference_sample0: parse_id(&model["model_reference_sample0"], 0),
        model_valid_until_sample0: parse_id(&model["model_valid_until_sample0"], u64::MAX),
        source_epoch: parse_id(&model["source_epoch"], 0),
        source_model_id: parse_id(&model["source_model_id"], 0),
        independent,
    };
    if v6 {
        let sample0 = metadata["actual_output_sample0"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("actual output data time required"))?
            .parse::<u64>()?;
        if !independent.valid(sample0, identity.source_epoch, identity.source_model_id) {
            bail!("actual output independent identity is invalid")
        }
    }
    Ok(identity)
}
pub(crate) fn plan_extends(
    old: &crate::managed::TrackingPlan,
    new: &crate::managed::TrackingPlan,
) -> bool {
    let independent_extends = match (&old.independent, &new.independent) {
        (None, None) => true,
        (Some(a), Some(b)) => {
            let mut x = serde_json::to_value(a).unwrap();
            let mut y = serde_json::to_value(b).unwrap();
            let source_ok = match (&a.source, &b.source) {
                (None, None) => true,
                (Some(s), Some(t)) => {
                    s.source_epoch == t.source_epoch
                        && t.intervals.len() >= s.intervals.len()
                        && s.intervals.iter().zip(&t.intervals).all(|(u, v)| {
                            serde_json::to_value(u).ok() == serde_json::to_value(v).ok()
                        })
                }
                _ => false,
            };
            x.as_object_mut().unwrap().remove("source");
            y.as_object_mut().unwrap().remove("source");
            source_ok && x == y
        }
        _ => false,
    };
    independent_extends
        && old.plan_id == new.plan_id
        && old.plan_tag == new.plan_tag
        && old.configuration_crc32 == new.configuration_crc32
        && (old.origin_sample0.is_none() || old.origin_sample0 == new.origin_sample0)
        && new.segments.len() >= old.segments.len()
        && old
            .segments
            .iter()
            .zip(&new.segments)
            .all(|(a, b)| serde_json::to_value(a).ok() == serde_json::to_value(b).ok())
}
