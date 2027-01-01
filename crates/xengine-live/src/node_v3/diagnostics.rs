//! Bounded observability for the mapped consumer. Disk, /proc and JSON work
//! run independently of the CUDA thread, even while that thread is stalled.
use super::*;
use std::collections::VecDeque;
use std::sync::atomic::AtomicU64;
use std::time::{SystemTime, UNIX_EPOCH};

const HISTORY: usize = 2048;
const POST: Duration = Duration::from_secs(30);
const LIMIT: usize = 32;

#[derive(Default, Clone, Copy)]
pub(super) struct Batch {
    pub first: u64,
    pub spectra: usize,
    pub ready_wait: Duration,
    pub preparation: Duration,
    pub gpu: Duration,
    pub integration: Duration,
    pub lock_wait: Duration,
    pub release_interval: Option<Duration>,
    pub before_release: u64,
    pub prepared: usize,
}

fn ms(t: Duration) -> f64 {
    t.as_secs_f64() * 1000.
}
fn epoch_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
}
impl Batch {
    pub fn lock<'a>(&mut self, v: &'a Mutex<View>) -> parking_lot::MutexGuard<'a, View> {
        let start = Instant::now();
        let guard = v.lock();
        self.lock_wait += start.elapsed();
        guard
    }
    fn json(&self, t: u128) -> Value {
        json!({"unix_ms":t.to_string(),"first_sample0":self.first.to_string(),"spectra":self.spectra,
            "ready_wait_ms":ms(self.ready_wait),"prepare_ms":ms(self.preparation),
            "gpu_ms":ms(self.gpu),"integration_ms":ms(self.integration),"view_lock_wait_ms":ms(self.lock_wait),
            "release_interval_ms":self.release_interval.map(ms),"max_depth_before_release":self.before_release,
            "queued_prepared":self.prepared})
    }
}

pub(super) struct Sink {
    tx: Sender<(u128, Batch)>,
    missed: Arc<AtomicU64>,
}
impl Sink {
    pub fn offer(&self, batch: Batch) {
        if self.tx.try_send((epoch_ms(), batch)).is_err() {
            self.missed.fetch_add(1, Ordering::Relaxed);
        }
    }
}

#[derive(Clone, Default, Serialize)]
struct Faults {
    process_minor: Option<u64>,
    process_major: Option<u64>,
    cgroup_pgfault: Option<u64>,
    uvm_minor: Option<u64>,
    uvm_tid: Option<u32>,
}
fn stat(s: &str) -> Option<(u64, u64)> {
    // comm can itself contain spaces and parentheses. Fields 10 and 12.
    let mut it = s.rsplit_once(") ")?.1.split_whitespace();
    Some((it.nth(7)?.parse().ok()?, it.nth(1)?.parse().ok()?))
}
fn uvm_task() -> Option<u32> {
    let mut matches = fs::read_dir("/proc").ok()?.flatten().filter_map(|entry| {
        let id = entry.file_name().to_str()?.parse::<u32>().ok()?;
        let name = fs::read_to_string(entry.path().join("comm")).ok()?;
        let name = name.trim();
        (name.starts_with("UVM GPU") && name.ends_with(" BH")).then_some(id)
    });
    let first = matches.next()?;
    matches.next().is_none().then_some(first)
}
fn delta(a: Option<u64>, b: Option<u64>) -> Option<u64> {
    a?.checked_sub(b?)
}
impl Faults {
    fn read(previous: Option<u32>) -> Self {
        let read = |p: &str| fs::read_to_string(p).ok();
        let process = read("/proc/self/stat").and_then(|s| stat(&s));
        let tid = previous
            .filter(|id| {
                read(&format!("/proc/{id}/comm"))
                    .is_some_and(|c| c.starts_with("UVM GPU") && c.trim_end().ends_with(" BH"))
            })
            .or_else(uvm_task);
        let cg = read("/proc/self/cgroup").and_then(|s| {
            s.lines()
                .find_map(|l| l.strip_prefix("0::/").map(str::to_owned))
        });
        let faults = cg
            .and_then(|p| read(&format!("/sys/fs/cgroup/{p}/memory.stat")))
            .and_then(|s| {
                s.lines()
                    .find_map(|l| l.strip_prefix("pgfault ")?.parse().ok())
            });
        Self {
            process_minor: process.map(|p| p.0),
            process_major: process.map(|p| p.1),
            cgroup_pgfault: faults,
            uvm_tid: tid,
            uvm_minor: tid
                .and_then(|id| read(&format!("/proc/{id}/stat")))
                .and_then(|s| stat(&s))
                .map(|p| p.0),
        }
    }
    fn changes(&self, last: &Self) -> Value {
        json!({"process_minor":delta(self.process_minor,last.process_minor),"process_major":delta(self.process_major,last.process_major),
            "cgroup_pgfault":delta(self.cgroup_pgfault,last.cgroup_pgfault),
            "uvm_minor":if self.uvm_tid==last.uvm_tid {delta(self.uvm_minor,last.uvm_minor)} else {None}})
    }
}

fn append<T>(q: &mut VecDeque<T>, v: T, n: usize) {
    if q.len() == n {
        q.pop_front();
    }
    q.push_back(v);
}

struct Capture {
    path: PathBuf,
    trigger: Value,
    until: Instant,
    batches: VecDeque<Value>,
    samples: VecDeque<Value>,
}
impl Capture {
    fn persist(&self, observation: &str, phase: &str, missed: u64) -> Result<()> {
        durable(
            &self.path,
            &json!({"schema":"xengine.ring-incident.v1","observation_id":observation,
            "phase":phase,"trigger":self.trigger,"telemetry_batches_missed":missed.to_string(),
            "batches":self.batches,"samples":self.samples}),
        )
    }
}

pub(super) fn start(
    root: &Path,
    id: &str,
    rings: mapped::Rings,
    view: Arc<Mutex<View>>,
) -> Result<(Sink, thread::JoinHandle<()>)> {
    let (tx, rx) = bounded::<(u128, Batch)>(512);
    let missed = Arc::new(AtomicU64::new(0));
    let sink = Sink {
        tx,
        missed: missed.clone(),
    };
    let dir = root.join("diagnostics/ring").join(digest(&json!(id)));
    let id = id.to_owned();
    let handle = thread::Builder::new()
        .name("x-diagnostics".into())
        .spawn(move || {
            run(dir, id, rings, view, rx, missed);
        })?;
    Ok((sink, handle))
}

fn run(
    dir: PathBuf,
    id: String,
    rings: mapped::Rings,
    view: Arc<Mutex<View>>,
    rx: Receiver<(u128, Batch)>,
    missed: Arc<AtomicU64>,
) {
    // Mixed formats have a common physical capacity and different spectrum counts.
    let capacity = rings[0].ring.packet_capacity();
    let mut batches = VecDeque::new();
    let mut samples = VecDeque::new();
    let mut active: Option<Capture> = None;
    let mut last = Instant::now();
    let mut faults = Faults::default();
    let mut drops = 0;
    let mut count = 0;
    let mut error = None;
    let mut latest = None;
    let mut max_gpu = 0f64;
    let mut max_interval = 0f64;
    let mut peak = 0;
    let mut last_high = false;
    loop {
        let msg = rx.recv_timeout(Duration::from_millis(100));
        let closing = matches!(msg, Err(crossbeam_channel::RecvTimeoutError::Disconnected));
        if let Ok((at, b)) = msg {
            peak = peak.max(b.before_release);
            max_gpu = max_gpu.max(ms(b.gpu));
            max_interval = max_interval.max(ms(b.release_interval.unwrap_or_default()));
            let row = b.json(at);
            if let Some(c) = active.as_mut() {
                append(&mut c.batches, row.clone(), HISTORY * 2);
            }
            append(&mut batches, row, HISTORY);
        }
        let now = Instant::now();
        if !closing && now.duration_since(last) < Duration::from_secs(1) {
            continue;
        }
        let interval = std::mem::take(&mut view.lock().signal);
        interval.publish(&dir,&id,epoch_ms(),&view);
        let observed = view.try_lock().map(|v| v.user_ring_drops);
        let increased = observed.is_some_and(|v| v > drops);
        if let Some(n) = observed {
            drops = n;
        }
        // A third observer must read the consumer first. Producer-first
        // can underflow if the consumer advances between the two reads.
        let depths: Vec<_> = rings
            .iter()
            .map(|r| {
                let read = r.ring.consumer.load(Ordering::Acquire);
                let spectra=r.ring.producer.load(Ordering::Acquire).saturating_sub(read);
                r.ring.packet_depth(spectra).min(capacity)
            })
            .collect();
        peak = peak.max(depths.iter().copied().max().unwrap_or(0));
        let high = peak > capacity / 4 && !batches.is_empty();
        let next = Faults::read(faults.uvm_tid);
        let clips: Vec<_> = rings.iter().map(|r| json!({
            "board_id":r.route.board_id, "block":r.route.block_index,
            "fir_saturated_spectra_by_adc":r.ring.fir_saturated.each_ref().map(|v|v.load(Ordering::Relaxed).to_string()),
            "fft_overflow_spectra_by_adc":r.ring.fft_overflow.each_ref().map(|v|v.load(Ordering::Relaxed).to_string()),
            "packets_by_adc":r.ring.quant_clip_packets.each_ref().map(|v|v.load(Ordering::Relaxed).to_string())
        })).collect();
        let sample = json!({"quant_clip_packets":clips,"unix_ms":epoch_ms().to_string(),"elapsed_ms":ms(now.duration_since(last)),
                "faults":next,"delta":next.changes(&faults),"route_depths":depths,"depth_unit":"physical_packets","route_capacity":capacity,"peak_depth":peak,
                "user_ring_drops":observed.map(|v|v.to_string())});
        last = now;
        faults = next;
        let lost = missed.load(Ordering::Relaxed);
        if let Some(c) = active.as_mut() {
            append(&mut c.samples, sample.clone(), 65);
        }
        append(&mut samples, sample.clone(), 32);
        let trigger = increased || high && !last_high;
        last_high = high;
        if active.is_none() && trigger && count < LIMIT {
            count += 1;
            let path = dir.join(format!("incident-{}-{count}.json", epoch_ms()));
            let capture = Capture {
                path: path.clone(),
                trigger: json!({"reason":if increased{"ring_drops"}else{"high_water"},
                    "capacity":capacity,"sample":sample}),
                until: now + POST,
                batches: batches.clone(),
                samples: samples.clone(),
            };
            match capture.persist(&id, "triggered", lost) {
                Ok(()) => latest = Some(path),
                Err(e) => {
                    tracing::warn!(%e,"ring diagnostic write");
                    error = Some(format!("{e:#}"));
                }
            }
            active = Some(capture);
        }
        if active.as_ref().is_some_and(|c| closing || now >= c.until) {
            let c = active.take().unwrap();
            match c.persist(&id, if closing { "stopped" } else { "complete" }, lost) {
                Ok(()) => latest = Some(c.path),
                Err(e) => {
                    tracing::warn!(%e,"ring diagnostic write");
                    error = Some(format!("{e:#}"));
                }
            }
        }
        let status = json!({"schema":"xengine.ring-diagnostics.v1","last_batch":batches.back(),
                "max_gpu_ms":max_gpu,"max_release_interval_ms":max_interval,
                "latest_sample":sample,"incident_count":count,"incident_limit":LIMIT,"latest_path":latest,
                "capturing":active.is_some(),"error":error,"telemetry_batches_missed":lost.to_string()});
        if let Some(mut v) = view.try_lock() {
            if v.compute.is_object() {
                v.compute["diagnostics"] = status;
            }
        }
        peak = 0;
        if closing {
            break;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn counters_are_optional_and_identity_scoped() {
        assert_eq!(
            stat("7 (UVM GPU1 BH) S 2 3 4 5 6 7 42 0 5 0"),
            Some((42, 5))
        );
        let mut f = Faults {
            uvm_tid: Some(8),
            uvm_minor: Some(10),
            ..Default::default()
        };
        let old = f.clone();
        f.uvm_minor = Some(17);
        assert_eq!(f.changes(&old)["uvm_minor"], 7);
        f.uvm_tid = Some(9);
        assert!(f.changes(&old)["uvm_minor"].is_null());
        assert!(delta(Some(2), Some(3)).is_none());
    }
    #[test]
    fn telemetry_backlog_never_blocks_the_consumer() {
        let (tx, _rx) = bounded(1);
        let s = Sink {
            tx,
            missed: Arc::new(AtomicU64::new(0)),
        };
        s.offer(Batch::default());
        s.offer(Batch::default());
        assert_eq!(s.missed.load(Ordering::Relaxed), 1);
    }
    #[test]
    fn shutdown_signals_compute_before_joining_diagnostics() {
        let (c, _) = super::super::tests::fixture(1, 1, 0, false);
        let dir = super::super::tests::root("ring-shutdown");
        let rings = mapped::allocate(&c, 8192).unwrap();
        let view = Arc::new(Mutex::new(View::default()));
        let (sink, observer) = start(&dir, &c.observation_id, rings, view.clone()).unwrap();
        let (commands, rx) = bounded::<Command>(1);
        let rx_stop = Arc::new(AtomicBool::new(false));
        let stopped = rx_stop.clone();
        let compute = thread::spawn(move || {
            let cmd = rx.recv_timeout(Duration::from_secs(3)).unwrap();
            assert!(stopped.load(Ordering::Acquire));
            assert_eq!(cmd.op, "stop");
            cmd.reply.send(Ok(json!({"drained":true}))).unwrap();
            drop(sink);
        });
        let mut pipeline = Pipeline {
            stop: Arc::new(AtomicBool::new(false)),
            rx_stop,
            view,
            commands,
            threads: vec![compute],
            observer: Some(observer),
        };
        assert_eq!(pipeline.shutdown(json!({})).unwrap()["drained"], true);
        assert!(pipeline.threads.is_empty());
        assert!(pipeline.observer.is_none());
        if dir.exists() {
            fs::remove_dir_all(dir).unwrap();
        }
    }
    #[test]
    fn ring_pressure_is_saved_on_shutdown() {
        let (c, _) = super::super::tests::fixture(1, 1, 0, false);
        let dir = super::super::tests::root("ring-capture");
        let rings = mapped::allocate(&c, 8192).unwrap();
        let v = Arc::new(Mutex::new(View::default()));
        let (s, h) = start(&dir, &c.observation_id, rings, v.clone()).unwrap();
        s.offer(Batch {
            before_release: 4096,
            first: u64::MAX,
            ..Default::default()
        });
        drop(s);
        h.join().unwrap();
        let folder = dir
            .join("diagnostics/ring")
            .join(digest(&json!(c.observation_id)));
        let file = fs::read_dir(&folder)
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        let event: Value = serde_json::from_slice(&fs::read(file).unwrap()).unwrap();
        assert_eq!(event["phase"], "stopped");
        assert_eq!(event["trigger"]["reason"], "high_water");
        assert_eq!(event["batches"][0]["first_sample0"], u64::MAX.to_string());
        fs::remove_dir_all(dir).unwrap();
    }
}
