//! Independent bounded display transport. Upstream GETs are allowlisted here;
//! browser selections never become managed actions or Board hardware reads.
mod projection;
mod performance;
mod calibrated;
mod spur;

use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        State, Query,
    },
    http::StatusCode,
    response::IntoResponse,
    routing::get,
    Json, Router,
};
use futures_util::{SinkExt, StreamExt};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    path::PathBuf,
    sync::{
        atomic::{AtomicU8, Ordering},
        Arc,
    },
    time::Duration,
};
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Board {
    board_id: u16,
    url: String,
    device_uid: String,
}
struct Shared {
    url: String,
    client: reqwest::Client,
    slots: AtomicU8,
    status: RwLock<Value>,
    boards: RwLock<Value>,
    network: RwLock<Value>,
    frames: [RwLock<Option<Arc<Vec<u8>>>>; 4],
}
struct Slot(Arc<Shared>, usize);
impl Drop for Slot {
    fn drop(&mut self) {
        self.0.frames[self.1].write().take();
        self.0.slots.fetch_and(!(1 << self.1), Ordering::AcqRel);
    }
}
#[derive(Clone, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
struct Selection {
    reference: usize,
    targets: String,
    baselines: Option<Vec<[usize; 2]>>,
    bin: Option<u32>,
    from: Option<u32>,
    to: Option<u32>,
    spectrum_target: Option<usize>,
    view: Option<String>,
    flow_control: bool,
    paused: bool,
    profile: Option<String>,
    chart: Option<String>,
    revision: Option<u32>,
    details: bool,
    data_source: Option<String>,
    split_bins: Option<Vec<u32>>,
}
impl Selection {
    fn valid(&self) -> bool {
        self.split_bins.as_ref().is_none_or(|v|v.len()<=4096 && v.iter().all(|&b|b<4096)) && self.reference < 256
            && self.baselines.as_ref().is_none_or(|pairs| self.chart.as_deref()==Some("waterfall")
                && (1..=4).contains(&pairs.len()) && pairs.iter().flatten().all(|i| *i<256))
            && self.data_source.as_deref().is_none_or(|s| matches!(s,"raw"|"bgcal"|"bgcal_candidate"))
            && !self.targets.is_empty()
            && self.targets.split(',').count() <= 256
            && self
                .targets
                .split(',')
                .all(|v| v.parse::<usize>().is_ok_and(|n| n < 256))
    }
    fn query(&self, slot: usize) -> Vec<(&'static str, String)> {
        let mut q = vec![
            ("slot", slot.to_string()),
            ("reference", self.reference.to_string()),
            ("targets", self.targets.clone()),
        ];
        if let Some(b)=&self.split_bins {q.push(("split_bins",b.iter().map(u32::to_string).collect::<Vec<_>>().join(",")));}
        for (k, v) in [("bin", self.bin), ("from", self.from), ("to", self.to)] {
            if let Some(v) = v {
                q.push((k, v.to_string()));
            }
        }
        // The snapshot API returns all requested cross spectra when the
        // primary is omitted, and all requested powers when view is omitted.
        if self.chart.as_deref()!=Some("waterfall") {
            if let Some(t)=self.spectrum_target{q.push(("spectrum_target",t.to_string()));}
        }
        if self.chart.as_deref()!=Some("fastWaterfall") {
            if let Some(v)=&self.view{q.push(("view",v.clone()));}
        }
        if let Some(pairs) = &self.baselines {
            q.push(("baselines", serde_json::json!(pairs).to_string()));
        }
        q
    }
}
async fn bounded(mut r: reqwest::Response, limit: usize) -> anyhow::Result<Vec<u8>> {
    anyhow::ensure!(r.status().is_success(), "upstream HTTP {}", r.status());
    let mut out = Vec::new();
    while let Some(chunk) = r.chunk().await? {
        anyhow::ensure!(
            out.len() + chunk.len() <= limit,
            "upstream exceeds display byte budget"
        );
        out.extend_from_slice(&chunk);
    }
    Ok(out)
}
pub fn router(url: String, boards: Option<PathBuf>) -> anyhow::Result<Router> {
    let url = url.trim_end_matches('/').to_owned();
    let parsed = reqwest::Url::parse(&url)?;
    anyhow::ensure!(
        parsed
            .host_str()
            .is_some_and(|v| v == "127.0.0.1" || v == "localhost" || v == "[::1]" || v == "::1"),
        "display upstream must be loopback"
    );
    let definitions: Vec<Board> = boards
        .map(|p| {
            std::fs::read(p)
                .map_err(anyhow::Error::from)
                .and_then(|b| Ok(serde_json::from_slice(&b)?))
        })
        .transpose()?
        .unwrap_or_default();
    anyhow::ensure!(definitions.len() <= 32, "maximum 32 cached board monitors");
    let mut board_ids = std::collections::BTreeSet::new();
    for b in &definitions {
        anyhow::ensure!(
            board_ids.insert(b.board_id),
            "duplicate board cache identity"
        );
        let u = reqwest::Url::parse(&b.url)?;
        anyhow::ensure!(
            u.scheme() == "http"
                && u.username().is_empty()
                && u.password().is_none()
                && !b.device_uid.is_empty(),
            "invalid board cache binding"
        );
    }
    let shared = Arc::new(Shared {
        url,
        client: reqwest::Client::builder()
            .timeout(Duration::from_millis(700))
            .redirect(reqwest::redirect::Policy::none())
            .build()?,
        slots: AtomicU8::new(0),
        status: RwLock::new(json!({"state":"connecting","valid_data":false})),
        boards: RwLock::new(json!([])),
        network: RwLock::new(json!({})),
        frames: std::array::from_fn(|_| RwLock::new(None)),
    });
    let (samples, history) = performance::start();
    let state = shared.clone();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tick.tick().await;
            let status = async {
                let r = state
                    .client
                    .get(format!("{}/api/status", state.url))
                    .send()
                    .await?;
                let b = bounded(r, 2 * 1024 * 1024).await?;
                Ok::<Value, anyhow::Error>(serde_json::from_slice(&b)?)
            }
            .await;
            let value = match status {
                Ok(v) => v,
                Err(e) => {
                    super::current::unavailable(
                        std::path::Path::new("/var/lib/xengine/failure.json"),
                        e.to_string(),
                    )
                    .await
                }
            };
            let interfaces=value["receive_startup"].as_array().into_iter().flatten().filter_map(|r|r["interface"].as_str()).collect::<std::collections::BTreeSet<_>>();
            let mut network=serde_json::Map::new();
            for name in interfaces {
                if name.is_empty() || !name.bytes().all(|c|c.is_ascii_alphanumeric()||b"_-.:".contains(&c)){continue;}
                let mut fields=serde_json::Map::new();
                for counter in ["rx_packets","rx_bytes","rx_dropped","rx_errors","rx_missed_errors"] {
                    if let Ok(v)=tokio::fs::read_to_string(format!("/sys/class/net/{name}/statistics/{counter}")).await {
                        if let Ok(n)=v.trim().parse::<u64>(){fields.insert(counter.into(),json!(n.to_string()));}
                    }
                }
                fields.insert("scope".into(),json!("OS interface lifetime; includes unselected traffic"));network.insert(name.into(),Value::Object(fields));
            }
            // A slow system read must never hold up the shared display cache.
            if let Ok(slot) = samples.try_reserve() {
                slot.send(performance::Snapshot::new(&value, &network));
            }
            *state.network.write()=Value::Object(network);
            *state.status.write() = value;
        }
    });
    let permits = Arc::new(tokio::sync::Semaphore::new(2));
    *shared.boards.write() = json!(definitions
        .iter()
        .map(|b| json!({"board_id":b.board_id,"state":"connecting"}))
        .collect::<Vec<_>>());
    for (index, b) in definitions.into_iter().enumerate() {
        let state = shared.clone();
        let permits = permits.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(1));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tick.tick().await;
                let Ok(_permit) = permits.acquire().await else {
                    break;
                };
                let result = async {
                    // info and calibration/monitor read cached process/file state; neither takes the MMIO lock.
                    let r = state
                        .client
                        .get(format!("{}/api/v2/info", b.url.trim_end_matches('/')))
                        .send()
                        .await?;
                    let info: Value = serde_json::from_slice(&bounded(r, 65536).await?)?;
                    anyhow::ensure!(
                        info["result"]["device_uid"] == b.device_uid
                            || info["device_uid"] == b.device_uid,
                        "board identity mismatch"
                    );
                    let r = state
                        .client
                        .get(format!(
                            "{}/api/v2/rfdc/calibration/monitor",
                            b.url.trim_end_matches('/')
                        ))
                        .send()
                        .await?;
                    Ok::<Value, anyhow::Error>(serde_json::from_slice(
                        &bounded(r, 1024 * 1024).await?,
                    )?)
                }
                .await;
                let health = match result {
                    Ok(v) => json!({"board_id":b.board_id,"state":"cached","cache":v}),
                    Err(e) => {
                        json!({"board_id":b.board_id,"state":"unavailable","error":e.to_string()})
                    }
                };
                if let Some(item) = state
                    .boards
                    .write()
                    .as_array_mut()
                    .and_then(|v| v.get_mut(index))
                {
                    *item = health;
                }
            }
        });
    }
    Ok(Router::new()
        .route("/api/monitor/v1/performance", get(move |query| performance::read(history, query)))
        .route("/api/monitor/v1/status", get(status))
        .route("/api/monitor/v1/catalog", get(catalog))
        .route("/api/monitor/v1/source-model", get(source_model))
        .route("/api/monitor/v1/recording", get(recording))
        .route("/api/monitor/v1/background", get(background))
        .route("/api/monitor/v1/spur-spectrum", get(spur::spectrum))
        .route("/api/monitor/v1/snapshot", get(snapshot))
        .route("/api/monitor/v1/stream", get(stream))
        .with_state(shared))
}
async fn status(State(s): State<Arc<Shared>>) -> Json<Value> {
    Json(
        json!({"schema":"xengine.monitor.status.v1","backend":s.status.read().clone(),"network":s.network.read().clone(),"boards":s.boards.read().clone(),"clients":s.slots.load(Ordering::Relaxed).count_ones(),"render_hz":30,"max_clients":4}),
    )
}
#[derive(Deserialize)]
struct BackgroundQuery {i:Option<u16>,j:Option<u16>,bin:Option<u16>}
async fn background(State(s):State<Arc<Shared>>,Query(q):Query<BackgroundQuery>)->Json<Value> {
    let result=async {
        let i=q.i.unwrap_or(9);let j=q.j.unwrap_or(10);let bin=q.bin.unwrap_or(3164);
        anyhow::ensure!(i<=j && j<256 && bin<4096,"invalid background selection");
        let response=s.client.get(format!("http://127.0.0.1:50083/api/bgcal/v1/snapshot?i={i}&j={j}&bin={bin}&full=true")).timeout(Duration::from_secs(2)).send().await?.error_for_status()?;
        let value:Value=serde_json::from_slice(&bounded(response,4*1024*1024).await?)?;
        let current=s.status.read();
        anyhow::ensure!(current["state"]=="RECEIVING" && current["valid_data"]==true,"current X has no valid live data");
        anyhow::ensure!(value["observation_id"].is_string() && value["observation_id"]==current["observation_id"],"background receiver identity differs from current X");
        if let (Some(latest),Some(end))=(current["latest_sample0"].as_str().and_then(|s|s.parse::<u64>().ok()),value["end_sample0"].as_str().and_then(|s|s.parse::<u64>().ok())) {
            anyhow::ensure!(latest.saturating_sub(end)<=3*320_000_000,"background visibility is stale");
        }
        Ok::<_,anyhow::Error>(value)
    }.await;
    Json(result.unwrap_or_else(|e|json!({"schema":"xengine.calibrated-visibility.v1","state":"UNAVAILABLE","error":e.to_string(),"cells":[]})))
}
async fn read_catalog(s:&Shared)->anyhow::Result<Value> {
    let response=s.client.get(format!("{}/api/monitor/v1/catalog",s.url)).send().await?;
    Ok(serde_json::from_slice(&bounded(response,256*1024).await?)?)
}
async fn catalog(State(s):State<Arc<Shared>>)->Json<Value> {
    Json(read_catalog(&s).await.unwrap_or_else(|_|json!({"inputs":s.status.read()["inputs"],"render_hz":30})))
}
async fn source_model(State(s):State<Arc<Shared>>)->Json<Value> {
    let result=async {
        let catalog=read_catalog(&s).await?;
        let mut base=reqwest::Url::parse(catalog["hub_base_url"].as_str().ok_or_else(||anyhow::anyhow!("no Hub model context"))?)?;
        anyhow::ensure!(matches!(base.scheme(),"http"|"https")&&base.username().is_empty()&&base.password().is_none(),"invalid Hub base URL");
        let id=catalog["receiver_session_id"].as_str().ok_or_else(||anyhow::anyhow!("no receiver context"))?;
        anyhow::ensure!(id.len()==36&&id.bytes().all(|c|c.is_ascii_hexdigit()||c==b'-'),"invalid receiver identity");
        base.set_path(&format!("/api/v3/workbench/runs/{id}/source-model"));base.set_query(None);base.set_fragment(None);
        let response=s.client.get(base).send().await?;
        let value:Value=serde_json::from_slice(&bounded(response,256*1024).await?)?;
        anyhow::ensure!(value["receiver_session_id"]==id && value["semantics"]=="prediction_only","prediction context identity differs");
        Ok::<Value,anyhow::Error>(value)
    }.await;
    Json(result.unwrap_or_else(|e|json!({"availability":"unavailable","semantics":"prediction_only","model":null,"error":e.to_string()})))
}

// Independent mswriter status is owned by the Hub observation. X's legacy
// embedded-writer fields do not describe it. This path only reads metadata;
// it never sends a writer command or queries the data plane.
async fn recording(State(s): State<Arc<Shared>>) -> Json<Value> {
    let result = async {
        let catalog = read_catalog(&s).await?;
        let id = catalog["receiver_session_id"].as_str()
            .ok_or_else(|| anyhow::anyhow!("no Hub receiver context"))?;
        anyhow::ensure!(id.len() == 36 && id.bytes().all(|c| c.is_ascii_hexdigit() || c == b'-'), "invalid receiver identity");
        let mut url = reqwest::Url::parse(catalog["hub_base_url"].as_str()
            .ok_or_else(|| anyhow::anyhow!("no Hub recording context"))?)?;
        anyhow::ensure!(matches!(url.scheme(), "http" | "https") && url.username().is_empty() && url.password().is_none(), "invalid Hub base URL");
        url.set_path(&format!("/api/v3/workbench/runs/{id}"));
        url.set_query(None); url.set_fragment(None);
        let response = s.client.get(url).send().await?;
        let run: Value = serde_json::from_slice(&bounded(response, 2 * 1024 * 1024).await?)?;
        let mut out=recording_context(id, &run)?;
        let binding=&run["runtime"]["background"]["binding"];
        if binding["observation_id"]==id{
            let link=&binding["nodes"][catalog["node_id"].as_str().unwrap_or_default()];
            out["fixed_spurs"]=link["fixed_spurs"].clone();
            out["components"]=link["components"].clone();
        }
        let mask=&run["runtime"]["spur_masks"][catalog["node_id"].as_str().unwrap_or_default()];
        if mask["observation_id"]==id && mask["fixed_spurs"].is_array(){
            out["fixed_spurs"]=mask["fixed_spurs"].clone();
            out["spur_revision"]=mask["revision"].clone();
        }
        Ok::<_,anyhow::Error>(out)
    }.await;
    Json(result.unwrap_or_else(|error: anyhow::Error| json!({"schema":"xengine.recording-status.v1",
        "availability":"unavailable","recording":null,"error":error.to_string()})))
}

fn recording_context(id: &str, run: &Value) -> anyhow::Result<Value> {
    anyhow::ensure!(run["id"] == id && run["kind"] == "receiver", "recording receiver identity differs");
    let raw = &run["runtime"]["recording"];
    if raw.is_null() {
        return Ok(json!({"schema":"xengine.recording-status.v1","receiver_session_id":id,
            "availability":"idle","recording":null}));
    }
    anyhow::ensure!(raw.is_object() && raw["recording_id"].is_string(), "invalid recording metadata");
    let mut compact = raw.clone();
    compact.as_object_mut().unwrap().remove("writers");
    let mut processes = serde_json::Map::new();
    for (node, writer) in raw["writers"].as_object().into_iter().flatten() {
        let instance = writer["instance_id"].as_str().ok_or_else(|| anyhow::anyhow!("missing writer identity"))?;
        let workload = &run["runtime"]["workloads"][instance];
        processes.insert(node.clone(), json!({"instance_id":instance,"state":workload["state"],
            "pid":workload["process"]["pid"],"observed_at":workload["observed_at"]}));
    }
    for (node, status) in raw["node_results"].as_object().into_iter().flatten() {
        anyhow::ensure!(status["recording_id"] == raw["recording_id"]
            && status["receiver_session_id"] == id && status["observation_id"] == id
            && status["stream_id"] == raw["writers"][node]["control"]["stream_id"],
            "writer status identity differs");
    }
    Ok(json!({"schema":"xengine.recording-status.v1","receiver_session_id":id,
        "availability":"available","recording":compact,"processes":processes}))
}
async fn snapshot(State(s): State<Arc<Shared>>) -> impl IntoResponse {
    let frame = s.frames.iter().find_map(|f| f.read().clone());
    match frame {
        Some(v) => (
            StatusCode::OK,
            [
                ("content-type", "application/json"),
                ("cache-control", "no-store"),
            ],
            v.as_ref().clone(),
        ),
        None => (
            StatusCode::SERVICE_UNAVAILABLE,
            [
                ("content-type", "application/json"),
                ("cache-control", "no-store"),
            ],
            b"{\"error\":\"no active display snapshot\"}".to_vec(),
        ),
    }
}
async fn stream(
    State(s): State<Arc<Shared>>,
    headers: axum::http::HeaderMap,
    ws: WebSocketUpgrade,
) -> axum::response::Response {
    // Reject cross-origin browser websocket requests, including control pages.
    if let Some(origin) = headers.get("origin") {
        let same = origin
            .to_str()
            .ok()
            .and_then(|v| reqwest::Url::parse(v).ok())
            .and_then(|u| {
                u.host_str().map(|h| {
                    format!(
                        "{}{}",
                        h,
                        u.port().map(|p| format!(":{p}")).unwrap_or_default()
                    )
                })
            })
            == headers
                .get("host")
                .and_then(|h| h.to_str().ok())
                .map(str::to_owned);
        if !same {
            return StatusCode::FORBIDDEN.into_response();
        }
    }
    let slot = free_slot(&s);
    let Some(slot) = slot else {
        return (
            StatusCode::TOO_MANY_REQUESTS,
            "four display clients maximum",
        )
            .into_response();
    };
    let guard = Slot(s, slot);
    ws.max_message_size(4096)
        .max_frame_size(4096)
        .on_upgrade(move |socket| session(socket, guard))
}
// Compare scheduled ticks, not their wake-up times. All display profiles
// divide 30 Hz. Quantize the period to ticks to avoid nanosecond rounding
// creating a fourth tick at 10 Hz. Late clients never accrue a send backlog.
const DISPLAY_TICK: Duration = Duration::from_nanos(1_000_000_000 / 30);

fn plot_due(next: &mut Option<tokio::time::Instant>, tick: tokio::time::Instant, period: Duration) -> bool {
    if next.is_some_and(|deadline| tick < deadline) {
        return false;
    }
    let ticks = (period.as_nanos() / DISPLAY_TICK.as_nanos()).max(1) as u32;
    *next = Some(tick + DISPLAY_TICK * ticks);
    true
}

async fn session(socket: WebSocket, guard: Slot) {
    let s = &guard.0;
    let (mut out, mut input) = socket.split();
    let mut selection: Option<Selection> = None;
    let mut tick = tokio::time::interval(DISPLAY_TICK);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut status_tick = std::time::Instant::now();
    let mut failures = 0u32;
    let mut ready=true;
    let mut previous_key=String::new();
    let mut previous_catalog=Value::Null;
    let mut next_plot=None;
    let mut auto_low=false;
    let mut slow_acks=0;
    let mut stable_since=None;
    let mut sent_at: Option<std::time::Instant>=None;
    loop {
        tokio::select! {
            msg=input.next()=>match msg {
                Some(Ok(Message::Text(v)))=>{
                    if v.as_str()=="{\"type\":\"ready\"}" {
                        if let Some(sent)=sent_at.take() {
                            if sent.elapsed()>=Duration::from_millis(450) {
                                slow_acks+=1;
                                stable_since=None;
                                if slow_acks>=3 {auto_low=true;}
                            } else {
                                slow_acks=0;
                                if stable_since.get_or_insert_with(std::time::Instant::now).elapsed()>=Duration::from_secs(12) {
                                    auto_low=false;
                                }
                            }
                        }
                        ready=true;
                        continue;
                    }
                    match serde_json::from_str::<Selection>(&v) {
                        Ok(v) if v.valid()=>{
                            if v.profile.as_deref()!=Some("auto") {
                                auto_low=false; slow_acks=0; stable_since=None;
                            }
                            if v.bin.is_none() && selection.as_ref().is_some_and(|old|old.bin.is_some()) {
                                previous_catalog=Value::Null;
                            }
                            selection=Some(v);
                            ready=true;
                            sent_at=None;
                            next_plot=None;
                            previous_key.clear();
                            s.frames[guard.1].write().take();
                        },
                        _=>break,
                    }
                },
                Some(Ok(Message::Ping(v)))=>{if tokio::time::timeout(Duration::from_millis(100),out.send(Message::Pong(v))).await.is_err(){break;}},
                Some(Ok(Message::Close(_)))|None|Some(Err(_))=>break,
                _=>(),
            },
            scheduled=tick.tick()=> {
                if sent_at.is_some_and(|sent|sent.elapsed()>=Duration::from_secs(1)) {
                    auto_low=true;
                    stable_since=None;
                }
                let downgraded;
                let effective=if auto_low && selection.as_ref().is_some_and(|sel|sel.profile.as_deref()==Some("auto")) {
                    downgraded=selection.as_ref().map(|sel|Selection {profile:Some("low".into()),..sel.clone()});
                    downgraded.as_ref()
                } else {selection.as_ref()};
                if status_tick.elapsed()>=Duration::from_secs(1) {status_tick=std::time::Instant::now();
                    let status=if let Some(sel)=effective.filter(|sel|sel.profile.is_some()) {
                        projection::status(s,sel,failures)
                    } else {
                        json!({"type":"status","backend":s.status.read().clone(),"network":s.network.read().clone(),"boards":s.boards.read().clone(),"transport_failures":failures}).to_string()
                    };
                    if !matches!(tokio::time::timeout(Duration::from_millis(100),out.send(Message::Text(status.into()))).await,Ok(Ok(()))){break;}
                }
                let Some(sel)=effective else {continue;};
                if sel.paused || (sel.flow_control && !ready){continue;}
                let projected=sel.profile.is_some();
                if projected {
                    if sel.view.as_deref()==Some("overview") || !plot_due(&mut next_plot,scheduled,projection::period(sel)) {continue;}
                }
                let bgcal=matches!(sel.data_source.as_deref(),Some("bgcal"|"bgcal_candidate")) && sel.view.as_deref()!=Some("fengine");
                let bytes=if bgcal {
                    calibrated::frame(s,sel).await.and_then(|v|Ok(serde_json::to_vec(&v)?))
                } else {
                    let response=s.client.get(format!("{}/api/monitor/v1/snapshot",s.url)).query(&sel.query(guard.1)).timeout(Duration::from_millis(250)).send().await;
                    match response {Ok(r)=>bounded(r,8*1024*1024).await,Err(e)=>Err(e.into())}
                };
                let bytes=match bytes {Ok(v)=>v,Err(error)=>{failures=failures.saturating_add(1);if bgcal {previous_key.clear();s.frames[guard.1].write().take();}if bgcal || failures%30==1 {let label=if sel.data_source.as_deref()==Some("bgcal_candidate") {"bgcal 候选扣除"} else {"bgcal 校正输出"};let message=if bgcal {format!("{label}不可用：{error}")} else {"显示数据暂不可用；等待后端能力或新产品".into()};let msg=json!({"type":"unavailable","data_source":if bgcal {sel.data_source.as_deref().unwrap_or("bgcal")} else {"raw"},"message":message,"transport_failures":failures}).to_string();if !matches!(tokio::time::timeout(Duration::from_millis(100),out.send(Message::Text(msg.into()))).await,Ok(Ok(()))){break;}}continue;}};
                if projected {
                    let Ok(mut frame)=serde_json::from_slice::<Value>(&bytes) else {continue;};
                    let catalog=frame["catalog"].take();
                    let key=projection::sequence(&frame,sel);
                    if key==previous_key && catalog==previous_catalog {continue;}
                    if catalog!=previous_catalog {
                        let message=json!({"type":"catalog","catalog":catalog}).to_string();
                        if !matches!(tokio::time::timeout(Duration::from_millis(100),out.send(Message::Text(message.into()))).await,Ok(Ok(()))){break;}
                        previous_catalog=catalog;
                    }
                    previous_key=key;
                    let Some(payload)=projection::frame(frame,sel,&previous_catalog) else {continue;};
                    *s.frames[guard.1].write()=Some(Arc::new(bytes));
                    ready=false;
                    if selection.as_ref().is_some_and(|sel|sel.profile.as_deref()==Some("auto")) {
                        sent_at=Some(std::time::Instant::now());
                    }
                    if !matches!(tokio::time::timeout(Duration::from_millis(100),out.send(Message::Binary(payload.into()))).await,Ok(Ok(()))){break;}
                    continue;
                }
                if sel.flow_control {
                    if let Ok(v)=serde_json::from_slice::<Value>(&bytes){
                        let key=format!("{}:{}:{}",v["catalog"]["observation_id"],v["science"]["sequence"],if sel.view.as_deref()==Some("science"){Value::Null}else{v["fast"]["sequence"].clone()});
                        if key==previous_key{continue;}previous_key=key;
                    }
                    ready=false;
                }
                *s.frames[guard.1].write()=Some(Arc::new(bytes.clone()));
                if !matches!(tokio::time::timeout(Duration::from_millis(100),out.send(Message::Binary(bytes.into()))).await,Ok(Ok(()))){break;}
            }
        }
    }
}

#[test]
fn display_profiles_keep_cadence_without_catch_up() {
    let start = tokio::time::Instant::now();
    for hz in [1, 2, 5, 10, 30] {
        let period = Duration::from_nanos(1_000_000_000 / hz);
        let mut next = None;
        let count = (0..300)
            .filter(|n| plot_due(&mut next, start + DISPLAY_TICK * *n, period))
            .count();
        assert_eq!(count, hz as usize * 10);
        let resumed = start + Duration::from_secs(120);
        assert!(plot_due(&mut next, resumed, period));
        assert!(!plot_due(&mut next, resumed, period));
    }
}

#[cfg(test)]
mod source_model_tests {
    use super::*;
    #[tokio::test]
    async fn source_model_proxy_reads_current_binding_and_checks_receiver_identity() {
        let calls=Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mismatch=Arc::new(std::sync::atomic::AtomicBool::new(false));
        let listener=tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url=format!("http://{}",listener.local_addr().unwrap());
        let id="11111111-1111-4111-8111-111111111111";
        let expected=json!({"receiver_session_id":id,"semantics":"prediction_only","source_run_id":"source-A","model":{"target":{"ra_deg":180}}});
        let catalog=json!({"hub_base_url":url,"receiver_session_id":id});
        let app=Router::new().route("/api/monitor/v1/catalog",get(move || {let v=catalog.clone();async move {Json(v)}}))
            .route("/api/v3/workbench/runs/{id}/source-model",get({let calls=calls.clone();let mismatch=mismatch.clone();let expected=expected.clone();move ||{let calls=calls.clone();let mismatch=mismatch.clone();let mut v=expected.clone();async move {
                calls.fetch_add(1,Ordering::Relaxed);
                if mismatch.load(Ordering::Relaxed){v["receiver_session_id"]=json!("another-receiver");}
                Json(v)
            }}}));
        let server=tokio::spawn(async move{axum::serve(listener,app).await.unwrap()});
        let shared=Arc::new(Shared{url,client:reqwest::Client::new(),slots:AtomicU8::new(0),status:RwLock::new(Value::Null),boards:RwLock::new(Value::Null),network:RwLock::new(Value::Null),frames:std::array::from_fn(|_|RwLock::new(None))});
        assert_eq!(source_model(State(shared.clone())).await.0,expected);
        mismatch.store(true,Ordering::Relaxed);
        let invalid=source_model(State(shared)).await.0;
        assert_eq!(invalid["availability"],"unavailable");assert!(invalid["model"].is_null());
        assert_eq!(calls.load(Ordering::Relaxed),2);server.abort();
    }
}

#[cfg(test)]
mod recording_tests {
    use super::*;

    #[tokio::test]
    async fn independent_recording_proxy_reads_hub_status_and_rejects_stale_writer_identity() {
        let id = "11111111-1111-4111-8111-111111111111";
        let run = Arc::new(RwLock::new(json!({"id":id,"kind":"receiver","runtime":{
            "workloads":{"writer-1":{"state":"RUNNING","process":{"pid":42}}},
            "recording":{"recording_id":"record-A","state":"SEALED","writers":{
                "spark":{"instance_id":"writer-1","control":{"stream_id":"stream-A"},"manifest":{"large":"omitted"}}},
                "node_results":{"spark":{"state":"SEALED","recording_id":"record-A","receiver_session_id":id,
                    "observation_id":id,"stream_id":"stream-A","rows_written":"9007199254740993"}}}}})));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let catalog = json!({"hub_base_url":url,"receiver_session_id":id});
        let requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let app = Router::new().route("/api/monitor/v1/catalog", get(move || {
            let value = catalog.clone(); async move { Json(value) }
        })).route("/api/v3/workbench/runs/{id}", get({let run=run.clone();let requests=requests.clone();move || {
            requests.fetch_add(1, Ordering::Relaxed);let value=run.read().clone();async move {Json(value)}
        }}));
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let shared = Arc::new(Shared { url, client:reqwest::Client::new(),slots:AtomicU8::new(0),
            status:RwLock::new(json!({"writer_active":false,"recording":null})),boards:RwLock::new(Value::Null),
            network:RwLock::new(Value::Null),frames:std::array::from_fn(|_| RwLock::new(None)) });
        let actual = recording(State(shared.clone())).await.0;
        assert_eq!(actual["availability"], "available");
        assert_eq!(actual["recording"]["state"], "SEALED");
        assert_eq!(actual["recording"]["node_results"]["spark"]["rows_written"], "9007199254740993");
        assert!(actual["recording"]["writers"].is_null());
        assert_eq!(actual["processes"]["spark"]["state"], "RUNNING");
        run.write()["runtime"]["recording"]["node_results"]["spark"]["recording_id"] = json!("old-recording");
        let stale = recording(State(shared.clone())).await.0;
        assert_eq!(stale["availability"], "unavailable");assert!(stale["recording"].is_null());
        run.write()["runtime"]["recording"] = Value::Null;
        assert_eq!(recording(State(shared.clone())).await.0["availability"], "idle");
        run.write()["id"] = json!("another-observation");
        assert_eq!(recording(State(shared)).await.0["availability"], "unavailable");
        assert_eq!(requests.load(Ordering::Relaxed), 4);server.abort();
    }
}

fn free_slot(s:&Shared)->Option<usize> {
    (0..4).find(|i| {
        s.slots
            .fetch_update(Ordering::AcqRel, Ordering::Relaxed, |mask| {
                if mask & (1 << i) == 0 {
                    Some(mask | (1 << i))
                } else {
                    None
                }
            })
            .is_ok()
    })
}
