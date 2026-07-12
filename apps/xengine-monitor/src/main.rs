use anyhow::Result;
use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        State,
    },
    response::{Html, IntoResponse},
    routing::get,
    Json, Router,
};
use clap::Parser;
use futures_util::{SinkExt, StreamExt};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, VecDeque},
    net::SocketAddr,
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::{broadcast, mpsc};
use tonic::Request;
use xengine_config::{load_yaml, ClusterConfig};
use xengine_control::telemetry_proto::{
    telemetry_service_client::TelemetryServiceClient, Baseline, SelectionRequest, SubscribeRequest,
    TelemetryFrame,
};

#[derive(Parser)]
struct Args {
    #[arg(long)]
    config: PathBuf,
    #[arg(long)]
    validate_config: bool,
}
#[derive(Clone)]
struct AppState {
    inner: Arc<RwLock<MonitorState>>,
    selection: broadcast::Sender<Selection>,
}
struct MonitorState {
    frames: VecDeque<Merged>,
    max_frames: usize,
    rank_status: [RankStatus; 2],
    pending: HashMap<u64, Pending>,
    bins: usize,
}
struct Pending {
    first_seen: Instant,
    ranks: [Option<TelemetryFrame>; 2],
}
#[derive(Default, Clone, Serialize)]
struct RankStatus {
    connected: bool,
    hostname: String,
    last_window: Option<u64>,
    alarm: String,
    overwritten: u64,
    metrics: Option<MetricStatus>,
}
#[derive(Default, Clone, Serialize)]
struct MetricStatus {
    state: String,
    packet_rate: f64,
    dropped_packets: u64,
    late_packets: u64,
    duplicate_packets: u64,
    queue_depth: u64,
    ring_depth: u64,
    gpu_batch_latency_ms: f64,
    gpu_error: String,
    mpi_collective_latency_ms: f64,
    mpi_collective_mode: i32,
    mpi_no_collective_cause: u32,
    hdf5_window_progress: f64,
    hdf5_throughput_mib_s: f64,
    hdf5_error: String,
}
#[derive(Clone)]
struct Merged {
    window_id: u64,
    sample0_start: u64,
    auto_power: Vec<Vec<f32>>,
    baselines: Vec<(u16, u16)>,
    real: Vec<Vec<f32>>,
    imag: Vec<Vec<f32>>,
    missing_ranks: Vec<u32>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Selection {
    input: usize,
    baselines: Vec<(u16, u16)>,
}
#[derive(Serialize)]
struct StatusResponse {
    ranks: [RankStatus; 2],
    history_frames: usize,
    latest_window: Option<u64>,
}
#[derive(Serialize)]
struct Snapshot {
    window_id: u64,
    sample0_start: u64,
    input: usize,
    spectrum: Vec<f32>,
    waterfall: Vec<Vec<f32>>,
    baselines: Vec<(u16, u16)>,
    amplitude: Vec<Vec<f32>>,
    phase: Vec<Vec<f32>>,
    missing_ranks: Vec<u32>,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let args = Args::parse();
    let config: ClusterConfig = load_yaml(&args.config)?;
    config.validate()?;
    if args.validate_config {
        println!(
            "valid monitor configuration: {} ranks, {} Hz, {} bins",
            config.ranks.len(),
            config.monitor.refresh_hz,
            config.monitor.output_bins
        );
        return Ok(());
    }
    let (tx, mut rx) = mpsc::channel::<(usize, TelemetryFrame)>(8);
    let (selection, _) = broadcast::channel(16);
    let state = AppState {
        inner: Arc::new(RwLock::new(MonitorState {
            frames: VecDeque::new(),
            max_frames: config.monitor.history_seconds * config.monitor.refresh_hz,
            rank_status: Default::default(),
            pending: HashMap::new(),
            bins: config.monitor.output_bins,
        })),
        selection,
    };
    for rank in &config.ranks {
        tokio::spawn(subscribe_rank(
            rank.rank as usize,
            rank.telemetry_endpoint.clone(),
            tx.clone(),
            state.selection.subscribe(),
        ));
    }
    let ingest = state.clone();
    let timeout = Duration::from_millis(config.monitor.rank_timeout_ms);
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_millis(50));
        loop {
            tokio::select! {Some((rank,frame))=rx.recv()=>ingest_frame(&ingest,rank,frame),_=tick.tick()=>flush_expired(&ingest,timeout)}
        }
    });
    let app = Router::new()
        .route(
            "/",
            get(|| async { Html(include_str!("../web/index.html")) }),
        )
        .route("/api/status", get(api_status))
        .route("/api/config", get(api_config))
        .route("/api/snapshot", get(api_snapshot))
        .route("/ws", get(ws_handler))
        .with_state(state);
    let address: SocketAddr = config.monitor.listen.parse()?;
    let listener = tokio::net::TcpListener::bind(address).await?;
    tracing::info!(%address,"monitor listening");
    axum::serve(listener, app).await?;
    Ok(())
}

async fn subscribe_rank(
    rank: usize,
    endpoint: String,
    tx: mpsc::Sender<(usize, TelemetryFrame)>,
    mut selections: broadcast::Receiver<Selection>,
) {
    let mut delay = Duration::from_millis(200);
    loop {
        match TelemetryServiceClient::connect(endpoint.clone()).await {
            Ok(mut client) => {
                delay = Duration::from_millis(200);
                let stream = client
                    .subscribe_telemetry(SubscribeRequest {
                        client_id: "xengine-monitor".into(),
                    })
                    .await;
                match stream {
                    Ok(reply) => {
                        let mut stream = reply.into_inner();
                        loop {
                            tokio::select! {frame=stream.message()=>match frame{Ok(Some(frame))=>if tx.try_send((rank,frame)).is_err(){tracing::warn!(rank,"monitor ingest queue overwrote/dropped a presentation frame");},_=>break},selection=selections.recv()=>if let Ok(value)=selection{let req=SelectionRequest{input_ids:vec![value.input as u32],baselines:value.baselines.iter().map(|&(a,b)|Baseline{input_i:a as u32,input_j:b as u32}).collect()};let _=client.update_selection(Request::new(req)).await;}}
                        }
                    }
                    Err(e) => tracing::warn!(rank,error=%e,"telemetry subscription failed"),
                }
            }
            Err(e) => tracing::warn!(rank,error=%e,"telemetry connect failed"),
        };
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(Duration::from_secs(10));
    }
}
fn ingest_frame(state: &AppState, rank: usize, frame: TelemetryFrame) {
    let mut s = state.inner.write();
    let id = frame.window_id;
    let metric_status = frame.metrics.as_ref().map(|m| MetricStatus {
        state: m.state.clone(),
        packet_rate: m.packet_rate,
        dropped_packets: m.dropped_packets,
        late_packets: m.late_packets,
        duplicate_packets: m.duplicate_packets,
        queue_depth: m.queue_depth,
        ring_depth: m.ring_depth,
        gpu_batch_latency_ms: m.gpu_batch_latency_ms,
        gpu_error: m.gpu_error.clone(),
        mpi_collective_latency_ms: m.mpi_collective_latency_ms,
        mpi_collective_mode: m.mpi_collective_mode,
        mpi_no_collective_cause: m.mpi_no_collective_cause,
        hdf5_window_progress: m.hdf5_window_progress,
        hdf5_throughput_mib_s: m.hdf5_throughput_mib_s,
        hdf5_error: m.hdf5_error.clone(),
    });
    s.rank_status[rank] = RankStatus {
        connected: true,
        hostname: frame.hostname.clone(),
        last_window: Some(id),
        alarm: String::new(),
        overwritten: frame.overwritten_frames,
        metrics: metric_status,
    };
    let complete = {
        let pending = s.pending.entry(id).or_insert_with(|| Pending {
            first_seen: Instant::now(),
            ranks: [None, None],
        });
        pending.ranks[rank] = Some(frame);
        pending.ranks.iter().all(Option::is_some)
    };
    if complete {
        let pending = s.pending.remove(&id).unwrap();
        commit(&mut s, pending);
    }
}
fn flush_expired(state: &AppState, timeout: Duration) {
    let mut s = state.inner.write();
    let ids: Vec<_> = s
        .pending
        .iter()
        .filter(|(_, p)| p.first_seen.elapsed() >= timeout)
        .map(|(&id, _)| id)
        .collect();
    for id in ids {
        let pending = s.pending.remove(&id).unwrap();
        for (rank, x) in pending.ranks.iter().enumerate() {
            if x.is_none() {
                s.rank_status[rank].connected = false;
                s.rank_status[rank].alarm = format!("rank {rank} missing telemetry window {id}");
            }
        }
        commit(&mut s, pending)
    }
}
fn commit(s: &mut MonitorState, p: Pending) {
    let bins = s.bins;
    let input_count = 32;
    let mut auto = vec![vec![f32::NAN; bins]; input_count];
    let mut baseline_pairs = Vec::new();
    let mut real = Vec::<Vec<f32>>::new();
    let mut imag = Vec::<Vec<f32>>::new();
    let mut missing = Vec::new();
    let mut window = 0;
    let mut sample0 = 0;
    for (rank, maybe) in p.ranks.into_iter().enumerate() {
        let Some(f) = maybe else {
            missing.push(rank as u32);
            continue;
        };
        window = f.window_id;
        sample0 = f.sample0_start;
        let local_bins = bins / 2;
        let channel_count = f.channel_count as usize;
        if channel_count == 0
            || f.auto_power.len() < input_count * channel_count
            || f.valid_count.len() < input_count * channel_count
        {
            missing.push(rank as u32);
            continue;
        }
        for (input, input_auto) in auto.iter_mut().enumerate().take(input_count) {
            let src = &f.auto_power[input * channel_count..(input + 1) * channel_count];
            let counts = &f.valid_count[input * channel_count..(input + 1) * channel_count];
            let down = downsample_weighted(src, counts, local_bins);
            input_auto[rank * local_bins..(rank + 1) * local_bins].copy_from_slice(&down);
        }
        if baseline_pairs.is_empty() {
            baseline_pairs = f
                .baselines
                .iter()
                .map(|b| (b.input_i as u16, b.input_j as u16))
                .collect();
            real = vec![vec![f32::NAN; bins]; baseline_pairs.len()];
            imag = real.clone();
        }
        for b in 0..real.len().min(f.baselines.len()) {
            if f.baseline_real.len() < (b + 1) * channel_count
                || f.baseline_imag.len() < (b + 1) * channel_count
            {
                break;
            }
            let a = downsample(
                &f.baseline_real[b * channel_count..(b + 1) * channel_count],
                local_bins,
            );
            let c = downsample(
                &f.baseline_imag[b * channel_count..(b + 1) * channel_count],
                local_bins,
            );
            real[b][rank * local_bins..(rank + 1) * local_bins].copy_from_slice(&a);
            imag[b][rank * local_bins..(rank + 1) * local_bins].copy_from_slice(&c);
        }
    }
    s.frames.push_back(Merged {
        window_id: window,
        sample0_start: sample0,
        auto_power: auto,
        baselines: baseline_pairs,
        real,
        imag,
        missing_ranks: missing,
    });
    while s.frames.len() > s.max_frames {
        s.frames.pop_front();
    }
}
fn downsample(src: &[f32], bins: usize) -> Vec<f32> {
    if bins == 0 {
        return Vec::new();
    }
    let mut out = vec![f32::NAN; bins];
    for (i, dst) in out.iter_mut().enumerate() {
        let a = i * src.len() / bins;
        let b = (i + 1) * src.len() / bins;
        let mut sum = 0.;
        let mut n = 0;
        for &x in &src[a..b] {
            if x.is_finite() {
                sum += x;
                n += 1
            }
        }
        if n > 0 {
            *dst = sum / n as f32
        }
    }
    out
}
fn downsample_weighted(src: &[f32], weights: &[u32], bins: usize) -> Vec<f32> {
    if bins == 0 {
        return Vec::new();
    }
    let mut out = vec![f32::NAN; bins];
    for (i, dst) in out.iter_mut().enumerate() {
        let a = i * src.len() / bins;
        let b = (i + 1) * src.len() / bins;
        let mut sum = 0f64;
        let mut weight = 0u64;
        for (&x, &w) in src[a..b].iter().zip(&weights[a..b]) {
            if x.is_finite() && w > 0 {
                sum += f64::from(x) * f64::from(w);
                weight += u64::from(w)
            }
        }
        if weight > 0 {
            *dst = (sum / weight as f64) as f32
        }
    }
    out
}
async fn api_status(State(state): State<AppState>) -> Json<StatusResponse> {
    let s = state.inner.read();
    Json(StatusResponse {
        ranks: s.rank_status.clone(),
        history_frames: s.frames.len(),
        latest_window: s.frames.back().map(|x| x.window_id),
    })
}
async fn api_config() -> Json<serde_json::Value> {
    Json(
        serde_json::json!({"refresh_hz":10,"history_seconds":60,"bins":1024,"inputs":32,"max_baselines":8}),
    )
}
async fn api_snapshot(State(state): State<AppState>) -> impl IntoResponse {
    match build_snapshot(&state, 0, &[]) {
        Some(x) => Json(serde_json::to_value(x).unwrap()),
        None => Json(serde_json::json!({"state":"no-data"})),
    }
}
async fn ws_handler(ws: WebSocketUpgrade, State(state): State<AppState>) -> impl IntoResponse {
    ws.on_upgrade(move |socket| websocket(socket, state))
}
async fn websocket(socket: WebSocket, state: AppState) {
    let (mut send, mut recv) = socket.split();
    let mut selection = Selection {
        input: 0,
        baselines: Vec::new(),
    };
    let mut tick = tokio::time::interval(Duration::from_millis(100));
    loop {
        tokio::select! {msg=recv.next()=>match msg{Some(Ok(Message::Text(x)))=>if let Ok(new)=serde_json::from_str::<Selection>(&x){if new.input<32&&new.baselines.len()<=8{selection=new;let _=state.selection.send(selection.clone());}},Some(Ok(Message::Close(_)))|None=>break,_=>{}},_=tick.tick()=>if let Some(snapshot)=build_snapshot(&state,selection.input,&selection.baselines){if send.send(Message::Text(serde_json::to_string(&snapshot).unwrap().into())).await.is_err(){break}}}
    }
}
fn build_snapshot(state: &AppState, input: usize, requested: &[(u16, u16)]) -> Option<Snapshot> {
    let s = state.inner.read();
    let latest = s.frames.back()?.clone();
    let waterfall = s
        .frames
        .iter()
        .map(|x| x.auto_power[input].clone())
        .collect();
    let mut amp = Vec::new();
    let mut phase = Vec::new();
    let choices = if requested.is_empty() {
        latest.baselines.clone()
    } else {
        requested.to_vec()
    };
    for pair in &choices {
        if let Some(i) = latest.baselines.iter().position(|x| x == pair) {
            amp.push(
                latest.real[i]
                    .iter()
                    .zip(&latest.imag[i])
                    .map(|(&r, &q)| (r * r + q * q).sqrt())
                    .collect(),
            );
            phase.push(
                latest.real[i]
                    .iter()
                    .zip(&latest.imag[i])
                    .map(|(&r, &q)| q.atan2(r))
                    .collect(),
            );
        }
    }
    Some(Snapshot {
        window_id: latest.window_id,
        sample0_start: latest.sample0_start,
        input,
        spectrum: latest.auto_power[input].clone(),
        waterfall,
        baselines: choices,
        amplitude: amp,
        phase,
        missing_ranks: latest.missing_ranks,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn downsampling_ignores_nan() {
        assert_eq!(downsample(&[1., 3., f32::NAN, 5.], 2), vec![2., 5.]);
    }
    #[test]
    fn downsampling_uses_valid_count_weights() {
        let got = downsample_weighted(&[1., 3., 9., f32::NAN], &[1, 3, 0, 2], 2);
        assert_eq!(got[0], 2.5);
        assert!(got[1].is_nan());
    }
}
