use super::*;
use axum::{
    extract::{Path as UrlPath, Query, State},
    http::{HeaderMap, Method, StatusCode},
    routing::{get, post},
    Json, Router,
};
use xengine_control::proto::{
    xengine_control_client::XengineControlClient, InputMapping, StopObservationRequest,
};
use xengine_core::current::{frequency, merge, pair_index, pair_list, wrap};
type Reply = std::result::Result<Json<Value>, (StatusCode, Json<Value>)>;
fn err(e: impl std::fmt::Display) -> (StatusCode, Json<Value>) {
    (StatusCode::CONFLICT, Json(json!({"error":e.to_string()})))
}
pub fn identity(m: xengine_protocol::CorrectionIdentity) -> Value {
    json!({"correction_id":m.correction_id.to_string(),"model_tag":m.model_tag.to_string(),"effective_sample0":m.effective_sample0.to_string(),"configuration_crc32":m.configuration_crc32})
}
fn number(v: &Value) -> Option<u64> {
    v.as_u64().or_else(|| v.as_str()?.parse().ok())
}
fn router(e: Arc<Engine>) -> Router {
    Router::new()
        .route("/api/status", get(status))
        .route("/api/config", get(config))
        .route("/api/live", get(live))
        .route("/api/products", get(products))
        .route("/api/observation/start", post(start))
        .route("/api/observation/stop", post(stop))
        .route(
            "/api/fengine/{operation}",
            get(agent).post(agent).put(agent),
        )
        .route("/api/baseline", post(baseline))
        .route("/api/record/start", post(record_start))
        .route("/api/record/stop", post(record_stop))
        .route("/api/record/status", get(record_status))
        .route("/api/event", post(operator_event))
        .route("/api/experiments/{id}/export.json", get(archive_json))
        .route("/api/experiments/{id}/export.csv", get(archive_csv))
        .route(
            "/api/experiments/{id}/comparison.csv",
            get(archive_comparison),
        )
        .route("/api/comparison.csv", get(current_comparison))
        .route("/api/export.json", get(export_json))
        .route("/api/export.csv", get(export_csv))
        .with_state(e)
}
fn browser_ids(mut value: Value) -> Value {
    fn visit(v: &mut Value) {
        match v {
            Value::Object(map) => {
                for (key, item) in map {
                    if matches!(
                        key.as_str(),
                        "sample0"
                            | "first_sample0"
                            | "last_sample0"
                            | "sample0_start"
                            | "sample0_end"
                            | "effective_sample0"
                            | "epoch_sample0"
                            | "epoch_tai_seconds"
                            | "unix_sec"
                            | "pps_count"
                            | "frame_id"
                            | "correction_id"
                            | "model_tag"
                            | "sync_generation"
                            | "sync_observation_tag"
                            | "sync_metadata"
                            | "captured_at_unix_ms"
                            | "dac_phase_epoch"
                    ) {
                        if let Some(number) = item.as_u64() {
                            *item = json!(number.to_string());
                        }
                    }
                    visit(item);
                }
            }
            Value::Array(items) => {
                for item in items {
                    visit(item)
                }
            }
            _ => {}
        }
    }
    visit(&mut value);
    value
}
pub async fn serve(e: Arc<Engine>) -> Result<()> {
    let listener = tokio::net::TcpListener::bind(&e.config.listen).await?;
    axum::serve(listener, router(e)).await?;
    Ok(())
}
async fn config(State(e): State<Arc<Engine>>) -> Json<Value> {
    Json(
        json!({"inputs":8,"bins":4096,"pairs":pair_list(),"sample0_rate_hz":320000000,"visibility_definition":"Xi*conj(Xj)","display_phase":"target*conj(reference)","board_id":e.config.board_id,"agent_url":e.config.board_agent_url}),
    )
}
async fn status(State(e): State<Arc<Engine>>) -> Json<Value> {
    let v = e.view.read();
    Json(browser_ids(
        json!({"state":v.state,"error":v.error,"running":e.running.load(Ordering::Acquire),"age_ms":v.last_update.elapsed().as_millis().min(u64::MAX as u128)as u64,"rate_hz":v.rate,"center_hz":v.center_hz,"hardware":v.hardware,"source":v.source,"counters":e.counters.value(),"recording":e.recorder.status(),"qualification":qualification(&e,false),"contract":v.contract,"epoch_sample0":v.grid.map(|g|g.epoch.to_string()),"latest_sequence":v.rows.back().map(|r|r.0),"model":v.rows.back().map(|r|identity(r.1.model)),"baseline":v.baseline.as_ref().map(|(r,_)|json!({"model":identity(r.model),"sample0_start":r.sample0_start.to_string(),"sample0_end":r.sample0_end.to_string()}))}),
    ))
}
async fn start(State(e): State<Arc<Engine>>, headers: HeaderMap, Json(_): Json<Value>) -> Reply {
    lease(&e, &headers)?;
    let hw = e.agent("GET", "correction", None).await.map_err(err)?;
    let rate = hw["sample_rate_msps"]
        .as_u64()
        .ok_or_else(|| err("missing F sample rate"))?;
    let mut c = XengineControlClient::connect(format!("http://{}", e.config.grpc))
        .await
        .map_err(err)?;
    let id = format!(
        "observation-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(err)?
            .as_nanos()
    );
    let r = c
        .start_observation(StartObservationRequest {
            observation_id: id,
            config_version: "current".into(),
            epoch_sample0: None,
            sample0_stride_raw: if rate == 320 { 4096 } else { 8192 },
            integration_frames: 1,
            frequency_average: 1,
            active_board_ids: vec![u32::from(e.config.board_id)],
            input_map: (0..8)
                .map(|i| InputMapping {
                    global_input: i,
                    board_id: u32::from(e.config.board_id),
                    board_input: i,
                    antenna: format!("CH{i}"),
                    polarization: "unspecified".into(),
                })
                .collect(),
            pfb_coefficient_id: "current-pfb8".into(),
            delay_model_version: "fengine-current".into(),
            phase_model_version: "fengine-current".into(),
            phase_table_path: String::new(),
        })
        .await
        .map_err(err)?
        .into_inner();
    if !r.accepted {
        return Err(err(r.error));
    }
    Ok(Json(json!({"accepted":true,"state":"starting"})))
}
async fn stop(State(e): State<Arc<Engine>>, headers: HeaderMap, Json(_): Json<Value>) -> Reply {
    lease(&e, &headers)?;
    let mut c = XengineControlClient::connect(format!("http://{}", e.config.grpc))
        .await
        .map_err(err)?;
    let s = c
        .get_status(xengine_control::proto::GetStatusRequest {})
        .await
        .map_err(err)?
        .into_inner();
    let r = c
        .stop_observation(StopObservationRequest {
            observation_id: s.observation_id,
            drain: true,
        })
        .await
        .map_err(err)?
        .into_inner();
    if !r.accepted {
        return Err(err(r.error));
    }
    Ok(Json(json!({"accepted":true})))
}
async fn agent(
    State(e): State<Arc<Engine>>,
    UrlPath(op): UrlPath<String>,
    method: Method,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Reply {
    if ![
        "correction",
        "status",
        "info",
        "configure",
        "gain",
        "dac",
        "start",
        "stop",
    ]
    .contains(&op.as_str())
    {
        return Err(err("unsupported F-engine operation"));
    }
    if method != Method::GET {
        lease(&e, &headers)?;
        if e.recorder.formal() {
            return Err(err("formal capture locks F-engine parameters"));
        }
        if op != "correction" && e.running.load(Ordering::Acquire) {
            return Err(err(
                "stop observation before changing the RF/source configuration",
            ));
        }
    }
    let value = e
        .agent(
            method.as_str(),
            &op,
            if body.is_empty() {
                None
            } else {
                Some(serde_json::from_slice(&body).map_err(err)?)
            },
        )
        .await
        .map_err(err)?;
    Ok(Json(browser_ids(value)))
}
fn stable(e: &Engine, n: usize) -> Result<NativeProduct> {
    let rows: Vec<_> = e
        .view
        .read()
        .rows
        .iter()
        .rev()
        .take(n)
        .map(|(_, r)| r.as_ref().clone())
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect();
    if rows.len() != n
        || rows
            .iter()
            .any(|r| r.flags != 0 || r.invalid_frames > 0 || r.n_valid.iter().any(|&n| n == 0))
    {
        bail!("waiting for two seconds of complete, valid, same-model data")
    };
    merge(&rows).map_err(anyhow::Error::msg)
}
#[derive(Default, Deserialize)]
struct Select {
    #[serde(default)]
    reference: usize,
    #[serde(default = "default_target")]
    target: usize,
    #[serde(default = "default_bin")]
    bins: String,
}
fn default_target() -> usize {
    1
}
fn default_bin() -> String {
    "256".into()
}
fn bins(s: &Select) -> Result<Vec<usize>> {
    if s.reference >= 8 || s.target >= 8 || s.reference == s.target {
        bail!("choose two different inputs within 0..7")
    };
    let out = s
        .bins
        .split(',')
        .map(|x| x.trim().parse::<usize>())
        .collect::<std::result::Result<Vec<_>, _>>()?;
    if out.is_empty() || out.len() > 8 || out.iter().any(|&b| b >= 4096) {
        bail!("choose 1..8 raw bins within 0..4095")
    };
    Ok(out)
}
fn point(r: &NativeProduct, bin: usize, reference: usize, target: usize) -> Value {
    let (re, im) = r.mean(bin, target, reference).unwrap_or((0., 0.));
    let n = r.n_valid[bin * 36 + pair_index(reference, target)];
    json!({"phase_deg":if n>0{Some(im.atan2(re).to_degrees())}else{None},"cross_re":re,"cross_im":im,"power_reference":r.power(bin,reference),"power_target":r.power(bin,target),"coherence":r.coherence(bin,reference,target),"n_valid":n,"snr_reference_db":r.snr(bin,reference),"snr_target_db":r.snr(bin,target)})
}
fn matrix(r: &NativeProduct, bin: usize) -> Value {
    let pairs = pair_list();
    json!({"bin":bin,"pairs":pairs,"real":pairs.iter().map(|&(a,b)|r.mean(bin,a,b).map(|v|v.0)).collect::<Vec<_>>(),"imag":pairs.iter().map(|&(a,b)|r.mean(bin,a,b).map(|v|v.1)).collect::<Vec<_>>(),"n_valid":(0..36).map(|p|r.n_valid[bin*36+p]).collect::<Vec<_>>(),"power":(0..8).map(|a|r.power(bin,a)).collect::<Vec<_>>(),"snr_db":(0..8).map(|a|r.snr(bin,a)).collect::<Vec<_>>(),"coherence":pairs.iter().map(|&(a,b)|r.coherence(bin,a,b)).collect::<Vec<_>>()})
}
async fn baseline(
    State(e): State<Arc<Engine>>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Reply {
    lease(&e, &headers)?;
    if !e.running.load(Ordering::Acquire)
        || e.view.read().last_update.elapsed() > Duration::from_millis(700)
    {
        return Err(err("no fresh running data for baseline"));
    }
    let r = stable(&e, 20).map_err(err)?;
    let hw = e.agent("GET", "correction", None).await.map_err(err)?;
    if number(&hw["correction_id"]) != Some(r.model.correction_id)
        || hw["configuration_crc32"].as_u64() != Some(u64::from(r.model.configuration_crc32))
    {
        return Err(err("hardware/read data models do not match"));
    };
    let selected = body["bin"].as_u64().unwrap_or_else(|| {
        let v = e.view.read();
        ((220_000_000. - v.center_hz) / f64::from(v.rate) * 4096.)
            .round()
            .rem_euclid(4096.) as u64
    }) as usize;
    if selected >= 4096 {
        return Err(err("invalid baseline bin"));
    }
    if (0..8).any(|a| r.snr(selected, a).unwrap_or(-999.) < 30.)
        || pair_list()
            .iter()
            .any(|&(a, b)| r.coherence(selected, a, b).unwrap_or(0.) < 0.99)
    {
        return Err(err("TEST_CONDITIONS_NOT_MET: SNR<30 dB or coherence<0.99"));
    }
    let recent = e
        .view
        .read()
        .rows
        .iter()
        .rev()
        .take(20)
        .map(|(_, r)| r.clone())
        .collect::<Vec<_>>();
    for a in 0..8 {
        let mut lo = f64::INFINITY;
        let mut hi = f64::NEG_INFINITY;
        for x in &recent {
            let p = x.power(selected, a).unwrap_or(0.);
            if p <= 0. {
                return Err(err("TEST_CONDITIONS_NOT_MET: zero baseline power"));
            }
            let db = 10. * p.log10();
            lo = lo.min(db);
            hi = hi.max(db);
        }
        if hi - lo > 0.2 {
            return Err(err(
                "TEST_CONDITIONS_NOT_MET: baseline power span exceeds 0.2 dB",
            ));
        }
    }
    for (a, b) in pair_list() {
        let phase = r.phase(selected, a, b).unwrap_or(0.);
        if recent
            .iter()
            .any(|x| wrap(x.phase(selected, a, b).unwrap_or(0.) - phase).abs() > 1.)
        {
            return Err(err(
                "TEST_CONDITIONS_NOT_MET: baseline phase span exceeds 1 degree",
            ));
        }
    }
    let result = json!({"model":identity(r.model),"sample0_start":r.sample0_start.to_string(),"sample0_end":r.sample0_end.to_string(),"matrix":matrix(&r,selected),"hardware":hw});
    {
        let mut v = e.view.write();
        v.baseline = Some((Arc::new(r), hw));
        v.comparisons.clear();
    }
    e.event(json!({"type":"baseline","value":result}));
    Ok(Json(result))
}
fn comparison(e: &Engine, r: &NativeProduct, selection: &Select, bin: usize) -> Value {
    let (past, hardware, current, age, source) = {
        let v = e.view.read();
        (
            v.baseline.clone(),
            v.hardware.clone(),
            v.rows.back().map(|r| r.1.model),
            v.last_update.elapsed(),
            v.source.clone(),
        )
    };
    let Some((base, old_hw)) = past else {
        return json!({"state":"baseline_required"});
    };
    if !e.running.load(Ordering::Acquire)
        || e.counters
            .rx_sample0
            .load(Ordering::Relaxed)
            .saturating_sub(e.counters.last_sample0.load(Ordering::Relaxed))
            >= 224_000_000
        || age > Duration::from_millis(700)
        || current != Some(r.model)
        || number(&hardware["correction_id"]) != Some(r.model.correction_id)
    {
        return json!({"state":"waiting","reason":"stale data or unmatched hardware identity"});
    }
    let channel = |h: &Value, a: usize, k: &str| -> Option<f64> {
        h["channels"]
            .as_array()?
            .iter()
            .find(|x| x["adc"].as_u64() == Some(a as u64))?[k]
            .as_f64()
    };
    let pair = |h: &Value, k: &str| -> Option<f64> {
        Some(channel(h, selection.target, k)? - channel(h, selection.reference, k)?)
    };
    let Some(delay) = pair(&hardware, "delay_ns")
        .zip(pair(&old_hw, "delay_ns"))
        .map(|(a, b)| a - b)
    else {
        return json!({"state":"waiting","reason":"missing hardware delay readback"});
    };
    let phase =
        pair(&hardware, "phase_deg").unwrap_or(0.) - pair(&old_hw, "phase_deg").unwrap_or(0.);
    let raw_phase = r
        .phase(bin, selection.target, selection.reference)
        .unwrap_or(0.);
    let old_phase = base
        .phase(bin, selection.target, selection.reference)
        .unwrap_or(0.);
    let bin_frequency = frequency(bin, r.rate_hz);
    let actual_frequency = source
        .pointer("/dac/channels")
        .and_then(Value::as_array)
        .and_then(|channels| {
            channels.iter().find(|c| {
                c["channel"].as_u64() == Some(selection.target as u64) && c["enabled"] == true
            })
        })
        .and_then(|c| c["baseband_frequency_hz"].as_f64())
        .filter(|f| (*f - bin_frequency).abs() <= f64::from(r.rate_hz) / 8192.);
    let used_frequency = actual_frequency.unwrap_or(bin_frequency);
    let theory = wrap(phase - 360. * used_frequency * delay / 1e9);
    let measured = wrap(raw_phase - old_phase);
    let error = wrap(measured - theory);
    let power = |a: usize| {
        r.power(bin, a).zip(base.power(bin, a)).and_then(|(a, b)| {
            if a > 0. && b > 0. {
                Some(10. * (a / b).log10())
            } else {
                None
            }
        })
    };
    let p0 = power(selection.reference);
    let p1 = power(selection.target);
    let snr = r
        .snr(bin, selection.reference)
        .unwrap_or(-999.)
        .min(r.snr(bin, selection.target).unwrap_or(-999.));
    let good = snr >= 30.
        && r.coherence(bin, selection.target, selection.reference)
            .unwrap_or(0.)
            >= 0.99
        && r.flags == 0
        && r.invalid_frames == 0
        && r.sample0_end - r.sample0_start >= 640_000_000;
    json!({"state":if !good{"conditions_not_met"}else if error.abs()<=1.&&p0.is_some_and(|p|p.abs()<=0.2)&&p1.is_some_and(|p|p.abs()<=0.2){"PASS"}else{"FAIL"},"theory_deg":theory,"theory_frequency_hz":used_frequency,"theory_frequency_origin":if actual_frequency.is_some(){"dac_readback"}else{"bin_center"},"measured_delta_deg":measured,"phase_error_deg":error,"power_reference_change_db":p0,"power_target_change_db":p1,"snr_db":snr,"baseline_age_s":r.sample0_end.saturating_sub(base.sample0_end)as f64/320_000_000.,"baseline_model":identity(base.model),"model":identity(r.model)})
}
async fn live(State(e): State<Arc<Engine>>, Query(selection): Query<Select>) -> Reply {
    let bins = bins(&selection).map_err(err)?;
    let (rows, center, hw, age, base) = {
        let v = e.view.read();
        (
            v.rows.iter().cloned().collect::<Vec<_>>(),
            v.center_hz,
            v.hardware.clone(),
            v.last_update.elapsed(),
            v.baseline.clone(),
        )
    };
    let Some((sequence, last)) = rows.last() else {
        return Ok(Json(json!({"ready":false,"history":[],"hardware":hw})));
    };
    let history:Vec<_>=rows.iter().map(|(seq,r)|json!({"sequence":seq,"sample0_start":r.sample0_start.to_string(),"sample0_end":r.sample0_end.to_string(),"model":identity(r.model),"flags":r.flags,"invalid_frames":r.invalid_frames,"points":bins.iter().map(|&b|json!({"bin":b,"phase_deg":r.phase(b,selection.target,selection.reference),"coherence":r.coherence(b,selection.reference,selection.target),"n_valid":r.n_valid[b*36+pair_index(selection.reference,selection.target)]})).collect::<Vec<_>>()})).collect();
    let stable = stable(&e, 20).ok();
    let latest = stable.as_ref().unwrap_or(last);
    if stable.is_some() {
        for &bin in &bins {
            let result = comparison(&e, latest, &selection, bin);
            if matches!(result["state"].as_str(), Some("PASS" | "FAIL")) {
                let key = format!(
                    "{}:{}:{}:{}",
                    selection.reference, selection.target, bin, latest.model.correction_id
                );
                let should_record = {
                    let mut v = e.view.write();
                    let old = *v.comparisons.get(&key).unwrap_or(&0);
                    if latest.sample0_end.saturating_sub(old) >= 640_000_000 {
                        v.comparisons.insert(key, latest.sample0_end);
                        true
                    } else {
                        false
                    }
                };
                if should_record {
                    e.event(json!({"type":"comparison","reference":selection.reference,"target":selection.target,"bin":bin,"sample0_start":latest.sample0_start.to_string(),"sample0_end":latest.sample0_end.to_string(),"measurement":point(latest,bin,selection.reference,selection.target),"result":result}));
                }
            }
        }
    }
    let spectra: Vec<_> = (0..8)
        .map(|a| {
            (0..1024)
                .map(|i| {
                    let raw = (i * 4 + 2048) % 4096;
                    let p = (0..4)
                        .filter_map(|d| last.power((raw + d) % 4096, a))
                        .fold(0., f64::max);
                    json!([(center + frequency(raw, last.rate_hz)) / 1e6, p])
                })
                .collect::<Vec<_>>()
        })
        .collect();
    Ok(Json(
        json!({"ready":age<Duration::from_millis(700)&&e.counters.rx_sample0.load(Ordering::Relaxed).saturating_sub(e.counters.last_sample0.load(Ordering::Relaxed))<224_000_000,"sequence":sequence,"hardware":hw,"rate_hz":last.rate_hz,"center_hz":center,"model":identity(last.model),"spectra":spectra,"matrix":matrix(last,bins[0]),"latest":bins.iter().map(|&b|json!({"bin":b,"rf_mhz":(center+frequency(b,last.rate_hz))/1e6,"measurement":point(latest,b,selection.reference,selection.target),"comparison":comparison(&e,latest,&selection,b)})).collect::<Vec<_>>(),"history":history,"baseline":base.map(|(r,_)|json!({"model":identity(r.model),"phases":bins.iter().map(|&b|r.phase(b,selection.target,selection.reference)).collect::<Vec<_>>()}))}),
    ))
}
#[derive(Deserialize)]
struct ProductQuery {
    #[serde(default)]
    after: u64,
    #[serde(default = "default_product_bin")]
    bin: usize,
}
fn default_product_bin() -> usize {
    256
}
async fn products(State(e): State<Arc<Engine>>, Query(q): Query<ProductQuery>) -> Reply {
    if q.bin >= 4096 {
        return Err(err("bin outside spectrum"));
    }
    let rows: Vec<_> = e
        .view
        .read()
        .rows
        .iter()
        .filter(|(n, _)| *n > q.after)
        .take(64)
        .cloned()
        .collect();
    Ok(Json(
        json!({"rows":rows.iter().map(|(n,r)|json!({"sequence":n,"sample0_start":r.sample0_start.to_string(),"sample0_end":r.sample0_end.to_string(),"model":identity(r.model),"rate_hz":r.rate_hz,"flags":r.flags,"invalid_frames":r.invalid_frames,"expected_frames":r.expected_frames,"matrix":matrix(r,q.bin)})).collect::<Vec<_>>()}),
    ))
}
async fn record_start(
    State(e): State<Arc<Engine>>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Reply {
    lease(&e, &headers)?;
    let mode = body["mode"].as_str().unwrap_or("interactive");
    if e.recorder.active() {
        return Err(err("recording already active"));
    }
    let recorder = e.recorder.clone();
    tokio::task::spawn_blocking(move || recorder.preflight())
        .await
        .map_err(err)?
        .map_err(err)?;
    let hardware = e.agent("GET", "correction", None).await.map_err(err)?;
    if hardware["valid"] != true || hardware["output_applied"] != true {
        return Err(err("hardware correction is not applied/valid"));
    }
    if mode == "formal" {
        let row = stable(&e, 20).map_err(err)?;
        if number(&hardware["correction_id"]) != Some(row.model.correction_id) {
            return Err(err("hardware and output identities differ"));
        }
    }
    let _guard = e.agent_gate.lock().await;
    let seconds = body["duration_seconds"].as_u64().unwrap_or(60);
    let (g, last, metadata) = {
        let v = e.view.read();
        let g = v.grid.ok_or_else(|| err("no spectrum time grid"))?;
        let last = e.counters.last_sample0.load(Ordering::Relaxed);
        let m = json!({"config":e.config,"hardware":v.hardware,"source":v.source,"stream_contract":v.contract,"baseline":v.baseline.as_ref().map(|(r,h)|json!({"model":identity(r.model),"sample0_end":r.sample0_end.to_string(),"hardware":h})),"events":v.events,"counters_before":e.counters.value(),"epoch_sample0":g.epoch.to_string(),"sample0_stride_raw":g.stride,"sample0_rate_hz":320000000,"selection":body.get("selection")});
        (g, last, m)
    };
    if !e.running.load(Ordering::Acquire) {
        return Err(err("observation is not running"));
    }
    let start = g.start(g.bucket(last).map_err(err)? + 2);
    let status = e
        .recorder
        .start(mode, seconds, start, metadata)
        .map_err(err)?;
    Ok(Json(status))
}
async fn record_stop(
    State(e): State<Arc<Engine>>,
    headers: HeaderMap,
    Json(_): Json<Value>,
) -> Reply {
    lease(&e, &headers)?;
    e.recorder
        .finish(!e.recorder.formal(), "operator requested stop");
    Ok(Json(e.recorder.status()))
}
async fn record_status(State(e): State<Arc<Engine>>) -> Json<Value> {
    Json(e.recorder.status())
}
async fn export_json(State(e): State<Arc<Engine>>) -> Json<Value> {
    let v = e.view.read();
    Json(browser_ids(
        json!({"schema":"xengine.experiment.v1","visibility_definition":"Xi*conj(Xj)","display_phase":"target*conj(reference)","events":v.events,"recording":e.recorder.status(),"hardware":v.hardware,"source":v.source,"counters":e.counters.value()}),
    ))
}
async fn export_csv(
    State(e): State<Arc<Engine>>,
    Query(selection): Query<Select>,
) -> std::result::Result<([(&'static str, &'static str); 1], String), (StatusCode, Json<Value>)> {
    let bins = bins(&selection).map_err(err)?;
    let rows: Vec<_> = e.view.read().rows.iter().cloned().collect();
    let mut s=String::from("sequence,sample0_start,sample0_end,correction_id,model_tag,bin,reference,target,phase_deg,coherence,n_valid,flags\n");
    for (n, r) in rows {
        for &b in &bins {
            use std::fmt::Write;
            let _ = writeln!(
                s,
                "{n},{},{},{},{},{b},{},{},{},{},{},{}",
                r.sample0_start,
                r.sample0_end,
                r.model.correction_id,
                r.model.model_tag,
                selection.reference,
                selection.target,
                r.phase(b, selection.target, selection.reference)
                    .map(|v| v.to_string())
                    .unwrap_or_default(),
                r.coherence(b, selection.reference, selection.target)
                    .map(|v| v.to_string())
                    .unwrap_or_default(),
                r.n_valid[b * 36 + pair_index(selection.reference, selection.target)],
                r.flags
            );
        }
    }
    Ok(([("content-type", "text/csv; charset=utf-8")], s))
}

fn qualification(e: &Engine, token: bool) -> Value {
    let mut v = fs::read(e.config.data_root.join("qualification/active.json"))
        .ok()
        .and_then(|x| serde_json::from_slice::<Value>(&x).ok())
        .unwrap_or(Value::Null);
    if !token {
        if let Some(m) = v.as_object_mut() {
            m.remove("token");
        }
    }
    v
}
fn lease(e: &Engine, headers: &HeaderMap) -> std::result::Result<(), (StatusCode, Json<Value>)> {
    let q = qualification(e, true);
    if matches!(q["state"].as_str(), Some("starting" | "running"))
        && headers
            .get("x-xengine-qualification")
            .and_then(|v| v.to_str().ok())
            != q["token"].as_str()
    {
        return Err(err("automatic qualification owns the controls"));
    }
    Ok(())
}
async fn operator_event(
    State(e): State<Arc<Engine>>,
    headers: HeaderMap,
    Json(v): Json<Value>,
) -> Reply {
    lease(&e, &headers)?;
    e.event(v);
    Ok(Json(json!({"accepted":true})))
}
fn archive_path(e: &Engine, id: &str) -> Result<PathBuf> {
    if !id.starts_with("experiment-")
        || !id[11..].bytes().all(|c| c.is_ascii_digit())
        || id.len() > 64
    {
        bail!("invalid experiment ID")
    };
    Ok(e.config.data_root.join("measurements").join(id))
}
async fn archive_json(State(e): State<Arc<Engine>>, UrlPath(id): UrlPath<String>) -> Reply {
    let p = archive_path(&e, &id).map_err(err)?;
    let read = |n: &str| -> Result<Value> { Ok(serde_json::from_slice(&fs::read(p.join(n))?)?) };
    let result = read("result.json").map_err(err)?;
    let lines = |n: &str| -> Result<Vec<Value>> {
        Ok(fs::read_to_string(p.join(n))?
            .lines()
            .map(serde_json::from_str)
            .collect::<std::result::Result<Vec<_>, _>>()?)
    };
    Ok(Json(
        json!({"schema":"xengine.experiment.v1","settings":read("settings.json").map_err(err)?,"result":result,"events":lines("events.jsonl").map_err(err)?,"products":lines("points.jsonl").map_err(err)?}),
    ))
}
async fn archive_csv(
    State(e): State<Arc<Engine>>,
    UrlPath(id): UrlPath<String>,
) -> std::result::Result<([(&'static str, &'static str); 1], String), (StatusCode, Json<Value>)> {
    let p = archive_path(&e, &id).map_err(err)?;
    if !p.join("result.json").is_file() {
        return Err(err("experiment is not sealed"));
    }
    Ok((
        [("content-type", "text/csv; charset=utf-8")],
        fs::read_to_string(p.join("points.csv")).map_err(err)?,
    ))
}

fn comparisons(events: &[Value]) -> String {
    use std::fmt::Write;
    let mut csv=String::from("direction,sample0_start,sample0_end,correction_id,model_tag,reference,target,bin,theory_deg,measured_delta_deg,phase_error_deg,power_reference_change_db,power_target_change_db,snr_db,n_valid,state\n");
    let field = |v: &Value| {
        if v.is_null() {
            String::new()
        } else if let Some(s) = v.as_str() {
            s.into()
        } else {
            v.to_string()
        }
    };
    for e in events {
        if e["type"] == "comparison" {
            let r = &e["result"];
            let m = &e["measurement"];
            let fields = [
                "target_minus_reference".into(),
                field(&e["sample0_start"]),
                field(&e["sample0_end"]),
                field(&r["model"]["correction_id"]),
                field(&r["model"]["model_tag"]),
                field(&e["reference"]),
                field(&e["target"]),
                field(&e["bin"]),
                field(&r["theory_deg"]),
                field(&r["measured_delta_deg"]),
                field(&r["phase_error_deg"]),
                field(&r["power_reference_change_db"]),
                field(&r["power_target_change_db"]),
                field(&r["snr_db"]),
                field(&m["n_valid"]),
                field(&r["state"]),
            ];
            let _ = writeln!(csv, "{}", fields.join(","));
        } else if e["type"] == "qualification_comparison" {
            let r = &e["result"];
            let m = &r["measurement"];
            for (k, (a, b)) in pair_list().iter().enumerate() {
                let fields = [
                    "Xi_minus_Xj".into(),
                    field(&m["sample0_start"]),
                    field(&m["sample0_end"]),
                    field(&r["hardware"]["correction_id"]),
                    field(&r["hardware"]["model_tag"]),
                    b.to_string(),
                    a.to_string(),
                    field(&r["bin"]),
                    field(&r["theory_phase_deg"][k]),
                    field(&r["measured_delta_deg"][k]),
                    field(&r["phase_error_deg"][k]),
                    field(&r["power_change_db"][*b]),
                    field(&r["power_change_db"][*a]),
                    field(&m["min_snr_db"]),
                    field(&m["n_valid"][k]),
                    field(&r["status"]),
                ];
                let _ = writeln!(csv, "{}", fields.join(","));
            }
        }
    }
    csv
}
async fn current_comparison(
    State(e): State<Arc<Engine>>,
) -> ([(&'static str, &'static str); 1], String) {
    (
        [("content-type", "text/csv; charset=utf-8")],
        comparisons(&e.view.read().events.iter().cloned().collect::<Vec<_>>()),
    )
}
async fn archive_comparison(
    State(e): State<Arc<Engine>>,
    UrlPath(id): UrlPath<String>,
) -> std::result::Result<([(&'static str, &'static str); 1], String), (StatusCode, Json<Value>)> {
    let p = archive_path(&e, &id).map_err(err)?;
    if !p.join("result.json").exists() {
        return Err(err("experiment is not sealed"));
    }
    let events: Vec<Value> = fs::read_to_string(p.join("events.jsonl"))
        .map_err(err)?
        .lines()
        .map(serde_json::from_str)
        .collect::<std::result::Result<_, _>>()
        .map_err(err)?;
    Ok((
        [("content-type", "text/csv; charset=utf-8")],
        comparisons(&events),
    ))
}

#[cfg(test)]
mod http_tests {
    use super::*;
    #[tokio::test]
    async fn proxied_get_with_json_content_type_and_empty_body_works() {
        let board = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let board_url = format!("http://{}", board.local_addr().unwrap());
        let mock = tokio::spawn(async move {
            axum::serve(
                board,
                Router::new().route(
                    "/api/v2/status",
                    get(|| async { Json(json!({"result":{"core_version":"0x00010038","sync_generation":u64::MAX}})) }),
                ),
            )
            .await
            .unwrap()
        });
        let engine = Engine::new(Config {
            board_agent_url: board_url,
            data_root: std::env::temp_dir()
                .join(format!("xengine-web-test-{}", std::process::id())),
            ..Config::default()
        })
        .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!(
            "http://{}/api/fengine/status",
            listener.local_addr().unwrap()
        );
        let service =
            tokio::spawn(async move { axum::serve(listener, router(engine)).await.unwrap() });
        let response = reqwest::Client::new()
            .get(url)
            .header("content-type", "application/json")
            .send()
            .await
            .unwrap();
        assert!(response.status().is_success());
        let data: Value = response.json().await.unwrap();
        assert_eq!(data["core_version"], "0x00010038");
        assert_eq!(data["sync_generation"], u64::MAX.to_string());
        service.abort();
        mock.abort();
    }
}
