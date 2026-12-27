//! A bounded, shared 1 Hz history. No per-browser probes or upstream requests.
mod placement;

use axum::{extract::Query, http::header, response::IntoResponse, Json};
use parking_lot::RwLock;
use serde::Deserialize;
use serde_json::{json, Map, Value};
use std::{
    collections::{BTreeMap, VecDeque},
    fs,
    os::unix::fs::MetadataExt,
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::mpsc;

const LIMIT: usize = 901;
const GIB: f64 = 1073741824.0;

#[derive(Default)]
pub(super) struct History {
    identity: Value,
    rows: VecDeque<Value>,
    details: Value,
    updated: Option<Instant>,
}
type Store = Arc<RwLock<History>>;

#[derive(Deserialize)]
pub(super) struct Range {
    after: Option<u64>,
    seconds: Option<u64>,
}
fn epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

pub(super) async fn read(history: Store, Query(range): Query<Range>) -> impl IntoResponse {
    let result = {
        let h = history.read();
        let start = epoch_ms().saturating_sub(range.seconds.unwrap_or(60).clamp(1, 900) * 1000);
        let rows: Vec<_> = h
            .rows
            .iter()
            .filter(|r| {
                let t = num(&r["t"]).unwrap_or_default();
                t >= start && t > range.after.unwrap_or(0)
            })
            .collect();
        json!({"schema":"xengine.monitor.performance.v1","identity":h.identity,
            "age_ms":h.updated.map(|t|t.elapsed().as_millis()),"latest":h.details,"rows":rows})
    };
    ([(header::CACHE_CONTROL, "no-store")], Json(result))
}

fn num(v: &Value) -> Option<u64> {
    v.as_u64().or_else(|| v.as_str()?.parse().ok())
}
fn delta(a: Option<u64>, b: Option<u64>) -> Option<u64> {
    a?.checked_sub(b?)
}
fn divide(n: Option<u64>, dt: f64) -> Option<f64> {
    let n = n?;
    (dt > 0. && dt <= 3.).then_some(n as f64 / dt)
}

pub(super) struct Snapshot {
    at: Instant,
    time: u64,
    identity: Value,
    net: Map<String, Value>,
    packets: Option<u64>,
    batches: Option<u64>,
    gpu_ms: Option<f64>,
    metrics: Value,
    detail: Value,
}
impl Snapshot {
    pub(super) fn new(b: &Value, network: &Map<String, Value>) -> Self {
        let c = &b["compute"];
        let p = &c["pipeline"];
        let d = &c["diagnostics"];
        let last = &d["last_batch"];
        let sample = &d["latest_sample"];
        let cpu = &b["thread_affinity"]["threads"];
        let mut roles = BTreeMap::new();
        for (name, t) in cpu.as_object().into_iter().flatten() {
            if let Some([core]) = t["actual_cpus"].as_array().map(Vec::as_slice) {
                if let Some(n) = core.as_u64() {
                    roles.insert(n.to_string(), name);
                }
            }
        }
        let locked = num(&c["host_pages"]["iq_locked_bytes"]);
        let routes = sample["route_depths"].as_array().map(Vec::len).unwrap_or(0);
        // Mapped mode allocates one equal-size IQ ring per route.
        let bytes = routes as u64 * xengine_protocol::PAYLOAD_BYTES as u64;
        let verbs = b["receive_startup"]
            .as_array()
            .is_some_and(|rows| rows.iter().any(|r| r["rx_backend"] == "verbs_raw"));
        let slots = num(&sample["route_capacity"])
            .filter(|n| *n > 0)
            .or_else(|| {
                locked
                    .filter(|n| !verbs && bytes > 0 && *n > 0 && n % bytes == 0)
                    .map(|n| n / bytes)
            });
        let period = num(&b["sample_rate_hz"])
            .and_then(|rate| u32::try_from(rate).ok())
            .and_then(xengine_protocol::stage32_spectrum_rate_hz)
            .map(|hz| 1000. / hz);
        let budget = num(&c["gpu_batch"])
            .zip(period)
            .map(|(n, ms)| n as f64 * ms);
        let integration = num(&b["integration_spectra"])
            .zip(period)
            .map(|(n, ms)| n as f64 * ms);
        let real = b["running"] == true && b["state"] == "RECEIVING" && b["valid_data"] == true;
        let now = epoch_ms();
        let fresh = |v: &Value| num(&v["unix_ms"]).is_some_and(|t| now.abs_diff(t) < 3200);
        let mut metrics = json!({"t":now.to_string(),"valid":real,
            "gpu_total_ms":p["timing"]["gpu_ms"], "batch_count":p["batches"]});
        if real && fresh(last) {
            metrics["gpu_last"] = last["gpu_ms"].clone();
            metrics["prepare"] = last["prepare_ms"].clone();
            metrics["integrate"] = last["integration_ms"].clone();
            metrics["release"] = last["release_interval_ms"].clone();
            metrics["wait"] = last["ready_wait_ms"].clone();
            metrics["lock"] = last["view_lock_wait_ms"].clone();
        }
        if fresh(sample) {
            metrics["peak"] = sample["peak_depth"].clone();
            metrics["depth"] = json!(sample["route_depths"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_u64)
                .max());
            metrics["uvm"] = sample["delta"]["uvm_minor"].clone();
            metrics["faults"] = sample["delta"]["process_minor"].clone();
        }
        let detail = json!({
            "received":b["packets"],"verbs":verbs,"ring_drops":b["receive_integrity"]["user_ring_drops"],"state":b["state"],"valid":real,"gpu_name":c["device_name"],"roles":roles,"batch":c["gpu_batch"],
            "budget_ms":budget,"integration_ms":integration,"capacity":slots,"routes":routes,"ports":network.keys().collect::<Vec<_>>(),
            "high_water":p["maximum_route_high_water"],"coverage":c["coverage"],
            "gpu_max":d["max_gpu_ms"],"release_max":d["max_release_interval_ms"],
            "incident_count":d["incident_count"],"incident_path":d["latest_path"],"capturing":d["capturing"],
            "missed":d["telemetry_batches_missed"],"error":d["error"],"iq_locked_bytes":c["host_pages"]["iq_locked_bytes"],
            "threads":cpu.as_object().map(Map::len),"freeze":b["receive_integrity"]["kernel_freezes"],
            "prepared":p["queued_prepared_batches"],"prepared_limit":c["prepared_batches"],
            "telemetry_fresh":fresh(sample)
        });
        Self {
            at: Instant::now(),
            time: now,
            identity: json!([
                b["node_id"],
                b["observation_id"],
                b["owner_generation"],
                b["integration_revision"]
            ]),
            net: network.clone(),
            packets: num(&b["packets"]),
            batches: num(&p["batches"]),
            gpu_ms: p["timing"]["gpu_ms"].as_f64(),
            metrics,
            detail,
        }
    }
    fn point(&self, prior: Option<&Self>) -> Value {
        let mut row = self.metrics.clone();
        let Some(old) = prior.filter(|old| self.identity == old.identity) else {
            return row;
        };
        let dt = self.at.duration_since(old.at).as_secs_f64();
        if !(0.01..=3.).contains(&dt) {
            return row;
        }
        if row["valid"] == true && old.metrics["valid"] == true {
            row["pps"] = json!(divide(delta(self.packets, old.packets), dt));
            if let (Some(n), Some(g), Some(prev)) =
                (delta(self.batches, old.batches), self.gpu_ms, old.gpu_ms)
            {
                if n > 0 && g >= prev {
                    row["gpu_mean"] = json!((g - prev) / n as f64);
                }
            }
        }
        let physical = self.detail["verbs"] == true;
        if physical != (old.detail["verbs"] == true)
            || self.net.is_empty()
            || !self.net.keys().eq(old.net.keys())
        {
            return row;
        }
        let change =
            |name: &str, key: &str| delta(num(&self.net[name][key]), num(&old.net[name][key]));
        let total = |key: &str| {
            self.net
                .keys()
                .try_fold(0u64, |n, name| n.checked_add(change(name, key)?))
        };
        let (bytes, packets, drops) = if physical {
            ("rx_bytes_phy", "rx_packets_phy", "rx_discards_phy")
        } else {
            ("rx_bytes", "rx_packets", "rx_dropped")
        };
        for name in self.net.keys() {
            row["ports"][name] = json!(divide(change(name, bytes), dt).map(|n| n * 8e-9));
            row["port_drops"][name] = json!(change(name, drops));
        }
        row["gbps"] = json!(divide(total(bytes), dt).map(|n| n * 8e-9));
        row["port_pps"] = json!(divide(total(packets), dt));
        row["port_discards"] = json!(total(drops));
        row["ring_drops"] = json!(delta(
            num(&self.detail["ring_drops"]),
            num(&old.detail["ring_drops"])
        ));
        if physical {
            row["crc_errors"] = json!(total("rx_crc_errors_phy"));
            row["no_buffer"] = json!(total("rx_out_of_buffer"));
        }
        row
    }
}
#[derive(Default)]
struct Host {
    cores: BTreeMap<String, (u64, u64, u64)>,
    topology: Value,
    affinity: Value,
    memory: Option<(u64, u64)>,
    device: Option<u64>,
    sectors: Option<u64>,
    disk: Option<(u64, u64)>,
    at: Option<Instant>,
}
fn parse_cpu(text: &str) -> BTreeMap<String, (u64, u64, u64)> {
    text.lines()
        .filter_map(|s| {
            let mut fields = s.split_whitespace();
            let id = fields.next()?.strip_prefix("cpu")?;
            let ticks: Vec<u64> = fields
                .take(8)
                .map(str::parse)
                .collect::<Result<_, _>>()
                .ok()?;
            if ticks.len() != 8 {
                return None;
            }
            Some((
                id.into(),
                (ticks.iter().sum(), ticks[3] + ticks[4], ticks[6]),
            ))
        })
        .collect()
}
fn parse_mem(text: &str) -> Option<(u64, u64)> {
    let field = |key: &str| {
        text.lines()
            .find_map(|s| s.strip_prefix(key))?
            .split_whitespace()
            .next()?
            .parse::<u64>()
            .ok()
    };
    Some((field("MemTotal:")? * 1024, field("MemAvailable:")? * 1024))
}
fn disk() -> Option<(u64, u64)> {
    let mut info = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    // SAFETY: fixed NUL-terminated path, read the output only on success.
    let v = unsafe {
        if libc::statvfs(c"/var/lib/mswriter".as_ptr(), info.as_mut_ptr()) != 0 {
            return None;
        }
        info.assume_init()
    };
    Some((v.f_blocks * v.f_frsize, v.f_bavail * v.f_frsize))
}
impl Host {
    fn sample(topology: Value) -> Self {
        let device = fs::metadata("/var/lib/mswriter").ok().map(|v| v.dev());
        let sectors = device.and_then(|dev| {
            let path = format!(
                "/sys/dev/block/{}:{}/stat",
                libc::major(dev),
                libc::minor(dev)
            );
            fs::read_to_string(path)
                .ok()?
                .split_whitespace()
                .nth(6)?
                .parse()
                .ok()
        });
        let cores = parse_cpu(&fs::read_to_string("/proc/stat").unwrap_or_default());
        // MIDR is static. Refresh only if the online CPU set changes.
        let topology = match topology.as_object() {
            Some(t)
                if t.len() == cores.len().saturating_sub(1)
                    && t.keys().all(|id| cores.contains_key(id)) =>
            {
                topology
            }
            _ => placement::topology(cores.keys()),
        };
        Self {
            cores,
            topology,
            affinity: placement::affinity(),
            memory: parse_mem(&fs::read_to_string("/proc/meminfo").unwrap_or_default()),
            device,
            sectors,
            disk: disk(),
            at: Some(Instant::now()),
        }
    }
    fn fill(&self, prev: &Self, row: &mut Value, details: &mut Value) {
        details["cpu_topology"] = self.topology.clone();
        details["affinity"] = self.affinity.clone();
        for (id, (total, idle, softirq)) in &self.cores {
            let Some((t, i, s)) = prev.cores.get(id) else {
                continue;
            };
            if let (Some(elapsed), Some(rest)) = (total.checked_sub(*t), idle.checked_sub(*i)) {
                if elapsed == 0 || rest > elapsed {
                    continue;
                }
                let pct = json!(100. * (elapsed - rest) as f64 / elapsed as f64);
                if id.is_empty() {
                    row["cpu"] = pct;
                } else {
                    details["cores"][id] = pct;
                    if let Some(ticks) = softirq.checked_sub(*s).filter(|n| *n <= elapsed - rest) {
                        details["softirq_pct"][id] = json!(100. * ticks as f64 / elapsed as f64);
                    }
                }
            }
        }
        if let Some((total, free)) = self.memory.filter(|(t, f)| *t > 0 && t >= f) {
            row["memory"] = json!(100. * (total - free) as f64 / total as f64);
            details["mem_gib"] = json!(total as f64 / GIB);
            details["mem_available"] = json!(free as f64 / GIB);
        }
        if let Some((total, free)) = self.disk {
            details["disk_gib"] = json!(total as f64 / GIB);
            details["disk_free"] = json!(free as f64 / GIB);
        }
        if let (Some(t), Some(p)) = (self.at, prev.at) {
            if self.device == prev.device {
                row["write"] = json!(divide(
                    delta(self.sectors, prev.sectors),
                    t.duration_since(p).as_secs_f64()
                )
                .map(|n| n / 2048.));
            }
        }
    }
}

fn parse_gpu(line: &str) -> Option<Value> {
    let mut lines = line.trim().lines();
    let fields: Vec<_> = lines.next()?.split(',').map(str::trim).collect();
    if lines.next().is_some() || fields.len() != 5 {
        return None;
    }
    let val = |i: usize| {
        fields[i]
            .parse::<f64>()
            .ok()
            .filter(|n| n.is_finite() && *n >= 0.)
    };
    Some(json!({"name":fields[0],"load":val(1),"power":val(2),"temperature":val(3),"clock":val(4)}))
}
async fn gpu() -> Option<Value> {
    let child = tokio::process::Command::new("/usr/bin/nvidia-smi")
        .args([
            "--query-gpu=name,utilization.gpu,power.draw,temperature.gpu,clocks.sm",
            "--format=csv,noheader,nounits",
        ])
        .kill_on_drop(true)
        .output();
    let out = tokio::time::timeout(Duration::from_secs(2), child)
        .await
        .ok()?
        .ok()?;
    if !out.status.success() {
        return None;
    }
    parse_gpu(std::str::from_utf8(&out.stdout).ok()?)
}

impl History {
    fn push(&mut self, s: &Snapshot, row: Value, details: Value) {
        if self.identity != s.identity
            || self
                .rows
                .back()
                .and_then(|r| num(&r["t"]))
                .is_some_and(|t| t >= s.time)
        {
            self.rows.clear();
        }
        self.identity = s.identity.clone();
        if self.rows.len() == LIMIT {
            self.rows.pop_front();
        }
        self.rows.push_back(row);
        self.details = details;
        self.updated = Some(s.at);
    }
}
pub(super) fn start() -> (mpsc::Sender<Snapshot>, Store) {
    let (tx, mut rx) = mpsc::channel::<Snapshot>(1);
    let store = Arc::new(RwLock::new(History::default()));
    let history = store.clone();
    let device = Arc::new(RwLock::new(None));
    let gpu_cache = device.clone();
    tokio::spawn(async move {
        loop {
            let value = gpu().await;
            *gpu_cache.write() = value.map(|v| (Instant::now(), v));
            tokio::time::sleep(Duration::from_secs(3)).await;
        }
    });
    tokio::spawn(async move {
        let mut prev = None;
        let mut host = Host::default();
        while let Some(s) = rx.recv().await {
            let mut row = s.point(prev.as_ref());
            let topology = host.topology.take();
            let next = tokio::task::spawn_blocking(move || Host::sample(topology))
                .await
                .unwrap_or_default();
            let mut details = s.detail.clone();
            next.fill(&host, &mut row, &mut details);
            host = next;
            if let Some((_, v)) = device
                .read()
                .as_ref()
                .filter(|(at, _)| at.elapsed() < Duration::from_secs(6))
            {
                row["gpu"] = v["load"].clone();
                details["gpu"] = v.clone();
            }
            history.write().push(&s, row, details);
            prev = Some(s);
        }
    });
    (tx, store)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn verbs_counts_physical_ports_and_reports_gaps() {
        let status = json!({"receive_startup":[{"rx_backend":"verbs_raw"}],
            "compute":{"diagnostics":{"latest_sample":{"route_capacity":131072}}}});
        let mut net = Map::new();
        for name in ["a", "b"] {
            net.insert(
                name.into(),
                json!({"rx_bytes":"0","rx_bytes_phy":"9007199254740993","rx_discards_phy":"120"}),
            );
        }
        let a = Snapshot::new(&status, &net);
        assert_eq!(a.detail["capacity"], 131072);
        let mut b = Snapshot::new(&status, &net);
        b.at = a.at + Duration::from_secs(1);
        b.net.get_mut("b").unwrap()["rx_bytes_phy"] = json!("9007199379740993");
        b.net.get_mut("a").unwrap()["rx_discards_phy"] = json!("123");
        let row = b.point(Some(&a));
        assert_eq!(row["gbps"], 1.);
        assert_eq!(row["port_discards"], 3);
        assert_eq!(row["port_drops"]["b"], 0);
        assert!(row["no_buffer"].is_null());
        b.net.get_mut("a").unwrap()["rx_discards_phy"] = json!("1");
        b.net.get_mut("b").unwrap()["rx_bytes_phy"] = Value::Null;
        let row = b.point(Some(&a));
        assert!(row["gbps"].is_null() && row["port_discards"].is_null());
    }

    fn fixture() -> Snapshot {
        let backend = json!({"state":"RECEIVING","valid_data":true,"running":true,
            "sample_rate_hz":160000000,"observation_id":"observation-a","packets":"9007199254740993",
            "compute":{"gpu_batch":4096,"pipeline":{"batches":"84","timing":{"gpu_ms":10.0}},
                "host_pages":{"iq_locked_bytes":"17179869184"},
                "diagnostics":{"latest_sample":{"unix_ms":epoch_ms().to_string(),"route_depths":vec![0;16]}}}});
        Snapshot::new(
            &backend,
            json!({"eth0":{"rx_bytes":"9007199254740993"}})
                .as_object()
                .unwrap(),
        )
    }
    #[test]
    fn counters_require_a_continuous_identity_and_monotonic_interval() {
        let a = fixture();
        assert_eq!(a.detail["budget_ms"], 104.8576);
        assert_eq!(a.detail["capacity"], 131072);
        assert!(a.point(None)["gpu_mean"].is_null());
        let mut b = fixture();
        b.at = a.at + Duration::from_secs(1);
        b.net.get_mut("eth0").unwrap()["rx_bytes"] = json!("9007199379740993");
        b.packets = Some(9007199254740994);
        b.batches = Some(89);
        b.gpu_ms = Some(40.);
        let p = b.point(Some(&a));
        assert_eq!(p["gpu_mean"], 6.);
        assert_eq!(p["pps"], 1.);
        assert_eq!(p["gbps"], 1.);
        b.net.get_mut("eth0").unwrap()["rx_bytes"] = json!("0");
        assert!(b.point(Some(&a))["gbps"].is_null());
        b.gpu_ms = Some(1.);
        assert!(b.point(Some(&a))["gpu_mean"].is_null());
        b.identity[1] = json!("observation-b");
        assert!(b.point(Some(&a))["pps"].is_null());
        b.identity = a.identity.clone();
        b.at = a.at + Duration::from_secs(4);
        assert!(b.point(Some(&a))["pps"].is_null());
    }

    #[tokio::test]
    async fn history_is_bounded_and_uses_decimal_timestamps() {
        let store = Arc::new(RwLock::new(History::default()));
        let mut s = fixture();
        let now = epoch_ms();
        for t in now - 1000..=now {
            s.time = t;
            store
                .write()
                .push(&s, json!({"t":t.to_string()}), Value::Null);
        }
        assert_eq!(store.read().rows.len(), LIMIT);
        let response = read(
            store.clone(),
            Query(Range {
                after: Some(now - 3),
                seconds: None,
            }),
        )
        .await
        .into_response();
        let bytes = axum::body::to_bytes(response.into_body(), 10240)
            .await
            .unwrap();
        let data: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(data["rows"].as_array().unwrap().len(), 3);
        assert_eq!(data["rows"][2]["t"], now.to_string());
        s.identity[1] = json!("observation-b");
        s.time += 1;
        store
            .write()
            .push(&s, json!({"t":s.time.to_string()}), Value::Null);
        assert_eq!(store.read().rows.len(), 1);
    }

    #[test]
    fn softirq_is_a_share_of_total_ticks_and_counter_resets_are_unknown() {
        let host = |stat| Host {
            cores: parse_cpu(stat),
            ..Host::default()
        };
        let prev = host("cpu12 10 0 0 60 0 0 10 0\n");
        let mut details = json!({});
        host("cpu12 20 0 0 130 0 0 30 0\n").fill(&prev, &mut json!({}), &mut details);
        assert_eq!(details["cores"]["12"], 30.);
        assert_eq!(details["softirq_pct"]["12"], 20.);
        let mut reset = json!({});
        host("cpu12 50 0 0 130 0 0 0 0\n").fill(&prev, &mut json!({}), &mut reset);
        assert!(reset["softirq_pct"]["12"].is_null());
    }

    #[test]
    fn host_measurements_omit_unavailable_counters() {
        let cpu = parse_cpu("cpu 10 1 30 15 5 3 4 0 9 20\ncpu0 2 3\n");
        assert_eq!(cpu[""], (68, 20, 4));
        assert_eq!(cpu.len(), 1);
        assert_eq!(
            parse_mem("MemTotal: 80 kB\nMemAvailable: 30 kB"),
            Some((81920, 30720))
        );
        assert!(parse_mem("MemFree: 3 kB").is_none());
        let gpu = parse_gpu("NVIDIA GB10, 11, [N/A], 62, 2510").unwrap();
        assert_eq!(gpu["load"], 11.);
        assert!(gpu["power"].is_null());
        assert!(parse_gpu("NVIDIA, 1, 0, 30, 20\nother, 1, 2, 3, 4").is_none());
        assert!(parse_gpu("driver error").is_none());
    }
}
