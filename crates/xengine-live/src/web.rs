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
    json!({"correction_id":m.correction_id.to_string(),"model_tag":m.model_tag.to_string(),"effective_sample0":m.effective_sample0.to_string(),"configuration_crc32":m.configuration_crc32,"model_reference_sample0":m.model_reference_sample0.to_string(),"model_valid_until_sample0":m.model_valid_until_sample0.to_string(),"source_epoch":m.source_epoch.to_string(),"source_model_id":m.source_model_id.to_string(),"independent":{"receive_session_id":m.independent.receive_session_id.to_string(),"time_mapping_id":m.independent.time_mapping_id.to_string(),"time_anchor_sample0":m.independent.time_anchor_sample0.to_string(),"time_anchor_tai_seconds":m.independent.time_anchor_tai_seconds.to_string(),"time_anchor_tai_fraction_ns":m.independent.time_anchor_tai_fraction_ns.to_string(),"source_reference_sample0":m.independent.source_reference_sample0.to_string(),"source_valid_until_sample0":m.independent.source_valid_until_sample0.to_string(),"independent_quality":m.independent.independent_quality.to_string()}})
}
fn number(v: &Value) -> Option<u64> {
    v.as_u64().or_else(|| v.as_str()?.parse().ok())
}
fn router(e: Arc<Engine>) -> Router {
    Router::new()
        .route("/api/status", get(status))
        .route("/api/managed/status", get(managed_status))
        .route(
            "/api/managed/operations/{id}",
            get(managed_operation_result),
        )
        .route("/api/managed/{*operation}", post(managed_action))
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
        .route("/api/experiments/{id}/science-review", get(science_review))
        .route("/api/experiments/{id}/export.csv", get(archive_csv))
        .route(
            "/api/experiments/{id}/comparison.csv",
            get(archive_comparison),
        )
        .route("/api/comparison.csv", get(current_comparison))
        .route("/api/export.json", get(export_json))
        .route("/api/export.csv", get(export_csv))
        .layer(axum::extract::DefaultBodyLimit::max(8 * 1024 * 1024))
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
                            | "source_epoch"
                            | "source_model_id"
                            | "owner_generation"
                            | "model_reference_sample0"
                            | "model_valid_until_sample0"
                            | "valid_until_sample0"
                            | "origin_sample0"
                            | "segment_id"
                            | "plan_tag"
                            | "tai_ns"
                            | "tai_ns_at_origin"
                            | "dac_origin"
                            | "adc_origin"
                            | "time_mapping_id"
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
        json!({"inputs":8,"bins":4096,"pairs":pair_list(),"sample0_rate_hz":320000000,"recording_dump_ms":[100,500],"recording_max_seconds":28800,"statistics_ms":100,"tracking_plan_max_segments":16384,"visibility_definition":"Xi*conj(Xj)","display_phase":"target*conj(reference)","board_id":e.config.board_id,"agent_url":e.config.board_agent_url,"control_mode":e.config.control_mode}),
    )
}
async fn status(State(e): State<Arc<Engine>>) -> Json<Value> {
    let owner = e.managed.lock().public();
    let v = e.view.read();
    Json(browser_ids(
        json!({"control_mode":e.config.control_mode,"managed":owner,"observation_id":owner["observation_id"],"owner_generation":owner["owner_generation"],"state":v.state,"error":v.error,"valid_data":e.running.load(Ordering::Acquire) && v.rows.back().is_some_and(|(_,r)|r.flags & !1==0 && r.invalid_frames==0 && r.n_valid.iter().all(|&n|n>0)) && v.last_update.elapsed()<Duration::from_millis(700),"running":e.running.load(Ordering::Acquire),"age_ms":v.last_update.elapsed().as_millis().min(u64::MAX as u128)as u64,"rate_hz":v.rate,"center_hz":v.center_hz,"hardware":v.hardware,"source":v.source,"counters":e.counters.value(),"recording":e.recorder.status(),"last_drain":v.last_drain,"qualification":qualification(&e,false),"contract":v.contract,"epoch_sample0":v.grid.map(|g|g.epoch.to_string()),"latest_sequence":v.rows.back().map(|r|r.0),"model":v.rows.back().map(|r|identity(r.1.model)),"baseline":v.baseline.as_ref().map(|(r,_)|json!({"model":identity(r.model),"sample0_start":r.sample0_start.to_string(),"sample0_end":r.sample0_end.to_string()}))}),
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
// A fixed-step reference is a measured product, not a display offset. Preserve
// exact sums and times so an offline reviewer can reproduce all 28 changes.
fn baseline_snapshot(r: &NativeProduct, hardware: &Value, source: &Value, bins: &[usize]) -> Value {
    json!({"schema":"xengine.fixed_baseline.v1","model":identity(r.model),
        "hardware":hardware,"source_identity":source,"rate_hz":r.rate_hz,"board_id":r.board_id,
        "sample0_start":r.sample0_start.to_string(),"sample0_end":r.sample0_end.to_string(),
        "first_sample0":r.first_sample0.to_string(),"last_sample0":r.last_sample0.to_string(),
        "flags":r.flags,"invalid_frames":r.invalid_frames.to_string(),
        "expected_frames":r.expected_frames.to_string(),
        "valid_ranges":r.valid_ranges.iter().map(|v|[v[0].to_string(),v[1].to_string()]).collect::<Vec<_>>(),
        "bins":bins,"pairs":pair_list(),
        "sum_i64":bins.iter().map(|&b|(0..36).map(|p|[r.sum[(b*36+p)*2].to_string(),r.sum[(b*36+p)*2+1].to_string()]).collect::<Vec<_>>()).collect::<Vec<_>>(),
        "n_valid":bins.iter().map(|&b|(0..36).map(|p|r.n_valid[b*36+p].to_string()).collect::<Vec<_>>()).collect::<Vec<_>>(),
        "snr_db":bins.iter().map(|&b|(0..8).map(|a|r.snr(b,a)).collect::<Vec<_>>()).collect::<Vec<_>>()})
}
async fn baseline(
    State(e): State<Arc<Engine>>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Reply {
    lease(&e, &headers)?;
    baseline_inner(e, body).await
}
async fn baseline_inner(e: Arc<Engine>, body: Value) -> Reply {
    if !e.running.load(Ordering::Acquire)
        || e.view.read().last_update.elapsed() > Duration::from_millis(700)
    {
        return Err(err("no fresh running data for baseline"));
    }
    let r = stable(&e, 20).map_err(err)?;
    let hw = current_hardware(&e).await.map_err(err)?;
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
        v.baseline_source = source_identity(&v.source);
        v.baseline = Some((Arc::new(r), hw));
        v.comparisons.clear();
    }
    e.event(json!({"type":"baseline","value":result}));
    Ok(Json(result))
}
fn comparison(e: &Engine, r: &NativeProduct, selection: &Select, bin: usize) -> Value {
    if e.managed
        .lock()
        .contract
        .as_ref()
        .is_some_and(|c| c.tracking_plan.is_some())
    {
        return json!({"state":"tracking_requires_oracle","reason":"dynamic theory must be evaluated by Hub at the data sample0; fixed phase/delay baseline comparison is disabled"});
    }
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
    if e.view.read().baseline_source != source_identity(&source)
        || past
            .as_ref()
            .is_some_and(|(b, _)| b.model.source_epoch != r.model.source_epoch)
    {
        return json!({"state":"baseline_required","reason":"source epoch or physical configuration changed"});
    }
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
    let history:Vec<_>=rows.iter().map(|(seq,r)|json!({"sequence":seq,"sample0_start":r.sample0_start.to_string(),"sample0_end":r.sample0_end.to_string(),"first_sample0":r.first_sample0.to_string(),"last_sample0":r.last_sample0.to_string(),"model":identity(r.model),"flags":r.flags,"invalid_frames":r.invalid_frames,"points":bins.iter().map(|&b|{
        let mut p=point(r,b,selection.reference,selection.target);
        p["bin"]=json!(b);
        p
    }).collect::<Vec<_>>()})).collect();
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
        json!({"ready":last.flags & !1==0 && last.invalid_frames==0 && last.n_valid.iter().all(|&n|n>0) && age<Duration::from_millis(700)&&e.counters.rx_sample0.load(Ordering::Relaxed).saturating_sub(e.counters.last_sample0.load(Ordering::Relaxed))<224_000_000,"sequence":sequence,"hardware":hw,"rate_hz":last.rate_hz,"center_hz":center,"model":identity(last.model),"spectra":spectra,"matrix":matrix(last,bins[0]),"latest":bins.iter().map(|&b|json!({"bin":b,"rf_mhz":(center+frequency(b,last.rate_hz))/1e6,"measurement":point(latest,b,selection.reference,selection.target),"comparison":comparison(&e,latest,&selection,b)})).collect::<Vec<_>>(),"history":history,"baseline":base.map(|(r,_)|json!({"model":identity(r.model),"phases":bins.iter().map(|&b|r.phase(b,selection.target,selection.reference)).collect::<Vec<_>>()}))}),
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
    record_start_inner(e, body).await
}
async fn record_start_inner(e: Arc<Engine>, body: Value) -> Reply {
    let mode = body["mode"].as_str().unwrap_or("interactive");
    if e.recorder.active() {
        return Err(err("recording already active"));
    }
    let recorder = e.recorder.clone();
    tokio::task::spawn_blocking(move || recorder.preflight())
        .await
        .map_err(err)?
        .map_err(err)?;
    let hardware = current_hardware(&e).await.map_err(err)?;
    if hardware["valid"] != true || hardware["output_applied"] != true {
        return Err(err("hardware correction is not applied/valid"));
    }
    if matches!(mode, "formal" | "fixed_model") {
        let row = stable(&e, 20).map_err(err)?;
        if number(&hardware["correction_id"]) != Some(row.model.correction_id) {
            return Err(err("hardware and output identities differ"));
        }
    }
    let _guard = e.agent_gate.lock().await;
    if e.config.control_mode == "managed" {
        e.view.write().hardware = hardware.clone();
    }
    let seconds = body["duration_seconds"].as_u64().unwrap_or(60);
    let observation = e.managed.lock().public();
    let approved = e
        .managed
        .lock()
        .contract
        .as_ref()
        .and_then(|c| c.tracking_plan.clone());
    let tracking_plan = body
        .get("plan")
        .filter(|v| !v.is_null())
        .cloned()
        .or_else(|| approved.as_ref().and_then(|p| serde_json::to_value(p).ok()));
    let input_kind = e
        .managed
        .lock()
        .contract
        .as_ref()
        .map(|c| c.input_kind.clone())
        .unwrap_or_else(|| "eight_independent_dac_loopbacks".into());
    let selected_bins = match body["selection"].get("bins") {
        Some(value) => value.as_array().and_then(|v| {
            v.iter()
                .map(|b| b.as_u64().filter(|&b| b < 4096).map(|b| b as usize))
                .collect::<Option<Vec<_>>>()
        }),
        None => Some(vec![256]),
    }
    .filter(|v| !v.is_empty() && v.len() <= 8)
    .ok_or_else(|| err("recording selection requires 1..8 bins within 0..4095"))?;
    let (g, last, metadata) = {
        let v = e.view.read();
        let g = v.grid.ok_or_else(|| err("no spectrum time grid"))?;
        let last = e.counters.last_sample0.load(Ordering::Relaxed);
        let m = json!({"config":e.config,"hardware":v.hardware,"source":v.source,"stream_contract":v.contract,"actual_output_model":v.rows.back().map(|(_,r)|identity(r.model)),"actual_output_sample0":v.rows.back().map(|(_,r)|r.last_sample0.to_string()),"baseline":v.baseline.as_ref().map(|(r,h)|baseline_snapshot(r,h,&v.baseline_source,&selected_bins)),"events":v.events,"counters_before":e.counters.value(),"epoch_sample0":g.epoch.to_string(),"sample0_stride_raw":g.stride,"sample0_rate_hz":320000000,"selection":body.get("selection"),"observation":observation,"tracking_plan":tracking_plan,"input_kind":input_kind,"dump_ms":body.get("dump_ms").cloned().unwrap_or(json!(100))});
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
    let v = fs::read(e.config.data_root.join("qualification/active.json"))
        .ok()
        .and_then(|x| serde_json::from_slice::<Value>(&x).ok())
        .unwrap_or(Value::Null);
    if token {
        v
    } else {
        public_qualification(&v)
    }
}
fn public_qualification(v: &Value) -> Value {
    if v.is_null() {
        return Value::Null;
    }
    // The immutable full report stays on disk. Routine status must not copy
    // hundreds of historical steps into each telemetry/Hub polling response.
    let mut summary = json!({});
    for key in [
        "state",
        "status",
        "current",
        "phase",
        "queue_id",
        "unit",
        "error",
        "started_at",
        "completed_at",
    ] {
        if let Some(value) = v.get(key) {
            summary[key] = value.clone();
        }
    }
    summary
}
fn lease(e: &Engine, headers: &HeaderMap) -> std::result::Result<(), (StatusCode, Json<Value>)> {
    if e.config.control_mode == "managed" {
        return Err(err(
            "managed observation is controlled through Center-HUB; this endpoint is read-only",
        ));
    }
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
async fn science_review(State(e): State<Arc<Engine>>, UrlPath(id): UrlPath<String>) -> Reply {
    use sha2::{Digest, Sha256};
    let path = archive_path(&e, &id).map_err(err)?;
    let read = |name: &str| -> Result<(Value, Option<String>)> {
        let file = path.join(name);
        if !file.exists() {
            return Ok((Value::Null, None));
        }
        if fs::metadata(&file)?.len() > 4 * 1024 * 1024 {
            bail!("review summary exceeds bounded response")
        }
        let bytes = fs::read(file)?;
        if bytes.len() > 4 * 1024 * 1024 {
            bail!("review summary exceeds bounded response")
        }
        let hash = hex::encode(Sha256::digest(&bytes));
        Ok((serde_json::from_slice(&bytes)?, Some(hash)))
    };
    let result = read("result.json").map_err(err)?.0;
    let (review, hash) = read("science-review.json").map_err(err)?;
    Ok(Json(browser_ids(
        json!({"experiment_id":id,"result":result,"science_review":review,"science_review_sha256":hash}),
    )))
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

fn source_identity(source: &Value) -> Value {
    json!({"dac":source.get("dac"),"source_epoch":source.get("source_epoch"),"source_model_id":source.get("source_model_id"),"profile":source.get("profile"),"gain":source.get("gain"),"input_map":source.get("input_map"),"wiring":source.get("wiring"),"sync_generation":source.get("sync_generation")})
}
async fn current_hardware(e: &Arc<Engine>) -> Result<Value> {
    if e.config.control_mode != "managed" {
        return e.agent("GET", "correction", None).await;
    }
    let approved = e
        .managed
        .lock()
        .contract
        .as_ref()
        .and_then(|c| c.tracking_plan.clone());
    let v = e.view.read();
    let r = v
        .rows
        .back()
        .ok_or_else(|| anyhow!("waiting for valid packet identity"))?;
    if v.last_update.elapsed() > Duration::from_millis(700) || r.1.invalid_frames != 0 {
        bail!("waiting for fresh valid packet identity")
    }
    if let Some(p) = &approved {
        if !p.accepts(&r.1) {
            bail!("output model is not approved by tracking plan")
        }
    } else if number(&v.hardware["correction_id"]) != Some(r.1.model.correction_id)
        || v.hardware["configuration_crc32"].as_u64()
            != Some(u64::from(r.1.model.configuration_crc32))
    {
        bail!("Hub hardware readback does not match observed packet model")
    }
    let mut h = v.hardware.clone();
    if !h.is_object() {
        h = json!({});
    }
    let ids = identity(r.1.model);
    for (k, value) in ids.as_object().unwrap() {
        h[k] = value.clone();
    }
    h["valid"] = json!(true);
    h["output_applied"] = json!(true);
    Ok(h)
}
async fn managed_status(State(e): State<Arc<Engine>>) -> Json<Value> {
    status(State(e)).await
}
async fn managed_operation_result(
    State(e): State<Arc<Engine>>,
    UrlPath(id): UrlPath<String>,
) -> Reply {
    let _gate = e.managed_gate.lock().await;
    let operation = e.managed_operation(&id).map_err(err)?.ok_or_else(|| {
        (
            StatusCode::NOT_FOUND,
            Json(json!({"error":"unknown operation"})),
        )
    })?;
    Ok(Json(json!({"operation_id":id,"operation":operation})))
}
fn validate_selection(action: &str, selection: &Value) -> Result<()> {
    let fields = selection
        .as_object()
        .ok_or_else(|| anyhow!("selection must be an object"))?;
    if action == "baseline" {
        if fields.keys().any(|k| k != "bin")
            || fields
                .get("bin")
                .is_some_and(|v| v.as_u64().is_none_or(|b| b >= 4096))
        {
            bail!("baseline selection accepts only bin in 0..4095")
        }
    } else {
        if fields
            .keys()
            .any(|k| !["reference", "target", "bins"].contains(&k.as_str()))
        {
            bail!("unsupported record selection field")
        }
        for name in ["reference", "target"] {
            if fields
                .get(name)
                .is_some_and(|v| v.as_u64().is_none_or(|i| i >= 8))
            {
                bail!("selection input outside 0..7")
            }
        }
        if fields.get("reference").and_then(Value::as_u64).unwrap_or(0)
            == fields.get("target").and_then(Value::as_u64).unwrap_or(1)
        {
            bail!("selection reference equals target")
        }
        if let Some(v) = fields.get("bins") {
            let bins = v
                .as_array()
                .ok_or_else(|| anyhow!("bins must be an array"))?;
            if bins.is_empty()
                || bins.len() > 8
                || bins
                    .iter()
                    .enumerate()
                    .any(|(i, v)| v.as_u64().is_none_or(|b| b >= 4096) || bins[..i].contains(v))
            {
                bail!("select 1..8 unique original bins in 0..4095")
            }
        }
    }
    Ok(())
}
async fn managed_action(
    State(e): State<Arc<Engine>>,
    UrlPath(action): UrlPath<String>,
    Json(req): Json<managed::Request>,
) -> Reply {
    if e.config.control_mode != "managed" {
        return Err(err("service is standalone; managed control is disabled"));
    }
    if ![
        "prepare",
        "stop",
        "record/start",
        "record/stop",
        "baseline",
        "plan",
        "hardware",
    ]
    .contains(&action.as_str())
    {
        return Err(err("unsupported managed operation"));
    }
    if action == "prepare" {
        req.contract
            .as_ref()
            .ok_or_else(|| err("contract required"))?
            .validate(e.config.board_id)
            .map_err(err)?;
    }
    if action != "prepare" && req.contract.is_some() {
        return Err(err("contract can only be set by prepare"));
    }
    if action != "record/start"
        && (req.mode.is_some()
            || req.duration_seconds.is_some()
            || req.dump_ms.is_some()
            || (req.plan.is_some() && action != "plan"))
    {
        return Err(err("record parameters require record/start"));
    }
    if !["record/start", "baseline"].contains(&action.as_str()) && req.selection.is_some() {
        return Err(err("selection requires recording or baseline"));
    }
    if !["record/start", "hardware"].contains(&action.as_str())
        && (req.source.is_some() || req.hardware.is_some())
    {
        return Err(err("readback requires hardware or record/start"));
    }
    if action == "hardware" && (req.source.is_none() || req.hardware.is_none()) {
        return Err(err(
            "hardware requires both source/status and correction readback",
        ));
    }
    if action != "stop" && req.drain.is_some() {
        return Err(err("drain is only valid for stop"));
    }
    if let Some(selection) = &req.selection {
        validate_selection(&action, selection).map_err(err)?;
    }
    if let Some(plan) = &req.plan {
        plan.validate().map_err(err)?;
    }
    if req.source.as_ref().is_some_and(|v| !v.is_object())
        || req.hardware.as_ref().is_some_and(|v| !v.is_object())
    {
        return Err(err("source/hardware must be readback objects"));
    }
    let _gate = e.managed_gate.lock().await;
    let active =
        e.running.load(Ordering::Acquire) || e.recorder.active() || !e.threads.lock().is_empty();
    let previous = e.managed_operation(&req.operation_id).map_err(err)?;
    let cached = if let Some(operation) = previous {
        Some(operation.replay(&action, &req).map_err(err)?)
    } else {
        e.managed.lock().begin(&action, &req, active).map_err(err)?
    };
    if let Some(v) = cached {
        return if v["accepted"] == false {
            Err((StatusCode::CONFLICT, Json(v)))
        } else {
            Ok(Json(v))
        };
    }
    e.save_managed().map_err(err)?;
    if let Some(source) = &req.source {
        if !source.is_object() {
            return Err(err("source must be a readback object"));
        }
        e.view.write().source = source.clone();
    }
    if let Some(hw) = &req.hardware {
        e.view.write().hardware = hw.clone();
    }
    let result: Result<Value> = async {
        match action.as_str() {
            "prepare" => {
                if let Err(error)=e.start().await { let _=e.drain(false).await;e.fault(format!("prepare: {error:#}"));return Err(error) }
                Ok(json!({"accepted":true,"state":"prepared","observation_id":req.observation_id,"owner_generation":req.owner_generation}))
            },
            "stop" => {
                e.drain(req.drain.unwrap_or(true)).await?;
                {
                    let mut state=e.managed.lock(); state.prepared=false;
                    for (id,op) in state.operations.iter_mut() {
                        if id!=&req.operation_id && op.state=="pending" {
                            op.state="complete".into();
                            op.result=json!({"accepted":false,"error":"interrupted outcome; owner reconciled by stop/drain","reconciled_by":req.operation_id});
                        }
                    }
                }
                Ok(json!({"accepted":true,"state":"idle","recording":e.recorder.status(),"drain":e.view.read().last_drain}))
            },
            "record/start" => {
                let mode=req.mode.as_deref().unwrap_or("interactive");
                if !["interactive","fixed_model","approved_tracking_plan"].contains(&mode) { bail!("unsupported record mode") }
                if let Some(requested_plan)=&req.plan {
                    let approved=e.managed.lock().contract.as_ref().and_then(|c|c.tracking_plan.clone());
                    if approved.as_ref().map(serde_json::to_value).transpose()? != Some(serde_json::to_value(requested_plan)?) { bail!("recording cannot replace the approved observation plan; use /plan first") }
                }
                let body=json!({"mode":mode,"duration_seconds":req.duration_seconds.unwrap_or(60),"selection":req.selection,"plan":req.plan,"dump_ms":req.dump_ms.unwrap_or(100)});
                record_start_inner(e.clone(),body).await.map(|j|j.0).map_err(|(_,j)|anyhow!(j.0.to_string()))
            },
            "hardware" => { let v=e.view.read();e.recorder.hardware(v.source.clone(),v.hardware.clone());Ok(json!({"accepted":true})) },
            "plan" => {
                let new=req.plan.clone().ok_or_else(||anyhow!("plan required"))?;
                let old=e.managed.lock().contract.as_ref().and_then(|c|c.tracking_plan.clone()).ok_or_else(||anyhow!("observation did not declare tracking"))?;
                if !record::plan_extends(&old,&new) { bail!("approved plan cannot rewrite previous segments/origin") }
                e.recorder.approve_plan(new.clone())?;
                e.managed.lock().contract.as_mut().unwrap().tracking_plan=Some(new);
                Ok(json!({"accepted":true}))
            },
            "record/stop" => {e.recorder.stop("operator ended recording");Ok(e.recorder.status())},
            "baseline" => baseline_inner(e.clone(),req.selection.clone().unwrap_or(json!({}))).await.map(|j|j.0).map_err(|(_,j)|anyhow!(j.0.to_string())),
            _ => unreachable!()
        }
    }.await;
    let value = match result {
        Ok(v) => v,
        Err(error) => json!({"accepted":false,"error":error.to_string()}),
    };
    e.managed.lock().complete(&req.operation_id, value.clone());
    e.save_managed().map_err(err)?;
    e.event(json!({"type":"managed_operation","operation":action,"operation_id":req.operation_id,"observation_id":req.observation_id,"owner_generation":req.owner_generation,"result":value}));
    if value["accepted"] == false {
        Err((StatusCode::CONFLICT, Json(value)))
    } else {
        Ok(Json(value))
    }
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
            // This legacy reader test does not launch the current runtime.
            control_mode: "standalone".into(),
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

#[cfg(test)]
mod managed_tests {
    use super::*;
    use sha2::Digest;
    #[test]
    fn routine_qualification_is_bounded_and_has_no_private_token() {
        let summary = public_qualification(
            &json!({"state":"running","current":"tone","token":"private","result":{"steps":[{"large":"evidence"}]}}),
        );
        assert_eq!(summary, json!({"state":"running","current":"tone"}));
        assert!(public_qualification(&Value::Null).is_null());
    }
    fn engine() -> Arc<Engine> {
        let root = std::env::temp_dir().join(format!(
            "x-managed-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        Engine::new(Config {
            control_mode: "managed".into(),
            data_root: root,
            ..Default::default()
        })
        .unwrap()
    }
    #[tokio::test]
    async fn archived_operation_can_be_queried_and_replayed_after_restart_without_execution() {
        let e = engine();
        for n in 0..140 {
            let r = req(&format!("old-{n:04}"));
            let mut state = e.managed.lock();
            state.begin("stop", &r, false).unwrap();
            state.complete(&r.operation_id, json!({"accepted":true,"proof":n}));
        }
        e.save_managed().unwrap();
        assert!(!e.managed.lock().operations.contains_key("old-0000"));
        let root = e.config.data_root.clone();
        drop(e);
        let e = Engine::new(Config {
            control_mode: "managed".into(),
            data_root: root.clone(),
            ..Default::default()
        })
        .unwrap();
        e.view.write().state = "must-not-execute-drain".into();
        let old = managed_operation_result(State(e.clone()), UrlPath("old-0000".into()))
            .await
            .unwrap()
            .0;
        assert_eq!(old["operation"]["result"]["proof"], 0);
        let cached = managed_action(
            State(e.clone()),
            UrlPath("stop".into()),
            Json(req("old-0000")),
        )
        .await
        .unwrap()
        .0;
        assert_eq!(cached["proof"], 0);
        assert_eq!(e.view.read().state, "must-not-execute-drain");
        let mut changed = req("old-0000");
        changed.drain = Some(true);
        assert!(
            managed_action(State(e.clone()), UrlPath("stop".into()), Json(changed))
                .await
                .is_err()
        );
        fs::remove_dir_all(root).unwrap();
    }
    fn req(id: &str) -> managed::Request {
        serde_json::from_value(
            json!({"observation_id":"obs","owner_generation":"7","operation_id":id}),
        )
        .unwrap()
    }
    #[tokio::test]
    async fn consecutive_managed_observations_reconcile_plans_and_drain_without_restarting_service()
    {
        let e = engine();
        let fixture: Value =
            serde_json::from_str(include_str!("../../../docs/managed-contract.json")).unwrap();
        let template = &fixture["paths"]["POST /api/managed/prepare"]["contract"];
        let mut sealed_files = Vec::new();
        for n in 1..=3_u64 {
            let mut contract: managed::Contract = serde_json::from_value(template.clone()).unwrap();
            let mut plan = contract.tracking_plan.clone().unwrap();
            plan.plan_id = format!("observation-{n}:plan");
            plan.plan_tag = (100 + n).to_string();
            plan.origin_sample0 = None;
            for segment in &mut plan.segments {
                segment.source_epoch = n.to_string();
            }
            contract.tracking_plan = Some(plan.clone());
            contract.validate(1).unwrap();
            let mut request = req(&format!("prepare-{n}"));
            request.observation_id = format!("observation-{n}");
            request.owner_generation = n.to_string();
            request.contract = Some(contract);
            // Exercise actual owner/prepare state without opening GPU/NIC
            // resources; the real managed plan and drain endpoints follow.
            e.managed
                .lock()
                .begin("prepare", &request, e.recorder.active())
                .unwrap();
            e.managed
                .lock()
                .complete(&request.operation_id, json!({"accepted":true}));
            request.contract = None;
            request.operation_id = format!("reconcile-{n}");
            plan.origin_sample0 = Some((3416 + n * 640000000).to_string());
            request.plan = Some(plan.clone());
            let first = managed_action(
                State(e.clone()),
                UrlPath("plan".into()),
                Json(request.clone()),
            )
            .await
            .unwrap()
            .0;
            assert_eq!(first["accepted"], true);
            let replay = managed_action(
                State(e.clone()),
                UrlPath("plan".into()),
                Json(request.clone()),
            )
            .await
            .unwrap()
            .0;
            assert_eq!(first, replay);
            let mut metadata = json!({"tracking_plan":plan,"observation":{"observation_id":request.observation_id}});
            metadata["sample0_stride_raw"] = json!(4096);
            e.recorder
                .start("approved_tracking_plan", 1, 3416 + n * 640000000, metadata)
                .unwrap();
            assert!(e.recorder.active());
            let mut changed = request.clone();
            changed.operation_id = format!("rewrite-active-{n}");
            changed.plan.as_mut().unwrap().segments[0].source_model_id = "9999".into();
            assert!(
                managed_action(State(e.clone()), UrlPath("plan".into()), Json(changed))
                    .await
                    .is_err()
            );
            let mut foreign = request.clone();
            foreign.operation_id = format!("foreign-{n}");
            foreign.owner_generation = (n + 1).to_string();
            foreign.observation_id = "other".into();
            assert!(
                managed_action(State(e.clone()), UrlPath("plan".into()), Json(foreign))
                    .await
                    .is_err()
            );
            request.operation_id = format!("stop-{n}");
            request.plan = None;
            request.drain = Some(true);
            let stopped = managed_action(
                State(e.clone()),
                UrlPath("stop".into()),
                Json(request.clone()),
            )
            .await
            .unwrap()
            .0;
            assert_eq!(stopped["state"], "idle");
            assert!(!e.recorder.active());
            assert!(!e.managed.lock().prepared);
            assert_eq!(e.view.read().state, "idle");
            // Ending a recording does not permit rewriting this observation's
            // approved history. Only a newly prepared observation replaces it.
            let mut rewrite = request.clone();
            rewrite.operation_id = format!("rewrite-after-stop-{n}");
            rewrite.drain = None;
            let mut changed = plan.clone();
            changed.origin_sample0 = Some("9999999999".into());
            rewrite.plan = Some(changed);
            assert!(
                managed_action(State(e.clone()), UrlPath("plan".into()), Json(rewrite))
                    .await
                    .is_err()
            );
            let status = e.recorder.status();
            let dir = Path::new(status["directory"].as_str().unwrap());
            for file in fs::read_dir(dir).unwrap() {
                let file = file.unwrap().path();
                sealed_files.push((
                    file.clone(),
                    hex::encode(sha2::Sha256::digest(fs::read(file).unwrap())),
                ));
            }
        }
        for (file, hash) in sealed_files {
            assert_eq!(
                hex::encode(sha2::Sha256::digest(fs::read(file).unwrap())),
                hash
            );
        }
        fs::remove_dir_all(&e.config.data_root).unwrap();
    }
    #[tokio::test]
    async fn idle_stop_before_prepare_is_idempotent_and_cannot_stop_another_owner() {
        let e = engine();
        let request = req("stop-before-prepare");
        let a = managed_action(
            State(e.clone()),
            UrlPath("stop".into()),
            Json(request.clone()),
        )
        .await
        .unwrap()
        .0;
        assert_eq!(a["accepted"], true);
        assert!(e.managed.lock().observation_id.is_empty());
        let b = managed_action(State(e.clone()), UrlPath("stop".into()), Json(request))
            .await
            .unwrap()
            .0;
        assert_eq!(a, b);
        {
            let mut state = e.managed.lock();
            state.observation_id = "other".into();
            state.owner_generation = 6;
            state.prepared = true;
        }
        assert!(managed_action(
            State(e.clone()),
            UrlPath("stop".into()),
            Json(req("foreign-stop"))
        )
        .await
        .is_err());
        e.managed.lock().prepared = false;
        e.running.store(true, Ordering::Release);
        assert!(managed_action(
            State(e.clone()),
            UrlPath("stop".into()),
            Json(req("active-foreign-stop"))
        )
        .await
        .is_err());
        e.running.store(false, Ordering::Release);
        let mut stale = req("stale-idle-stop");
        stale.owner_generation = "5".into();
        assert!(
            managed_action(State(e), UrlPath("stop".into()), Json(stale))
                .await
                .is_err()
        );
    }
    #[tokio::test]
    async fn managed_endpoints_reject_unowned_legacy_writes_and_cache_operations() {
        let e = engine();
        assert!(lease(&e, &HeaderMap::new()).is_err());
        assert!(e
            .agent("POST", "start", None)
            .await
            .unwrap_err()
            .to_string()
            .contains("never contacts"));
        {
            let mut s = e.managed.lock();
            s.owner_generation = 7;
            s.observation_id = "obs".into();
        }
        let a = managed_action(
            State(e.clone()),
            UrlPath("record/stop".into()),
            Json(req("stop-1")),
        )
        .await
        .unwrap()
        .0;
        let b = managed_action(
            State(e.clone()),
            UrlPath("record/stop".into()),
            Json(req("stop-1")),
        )
        .await
        .unwrap()
        .0;
        assert_eq!(a, b);
        let mut stale = req("stale");
        stale.owner_generation = "6".into();
        assert!(
            managed_action(State(e.clone()), UrlPath("record/stop".into()), Json(stale))
                .await
                .is_err()
        );
        let persisted: managed::State = serde_json::from_slice(
            &fs::read(e.config.data_root.join("managed-state.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(persisted.owner_generation, 7);
        assert_eq!(persisted.operations["stop-1"].state, "complete");
        fs::remove_dir_all(&e.config.data_root).unwrap();
    }
    #[tokio::test]
    async fn owned_stop_drains_and_reconciles_interrupted_operation_without_f_calls() {
        let e = engine();
        {
            let mut s = e.managed.lock();
            s.owner_generation = 7;
            s.observation_id = "obs".into();
            s.prepared = true;
            s.begin("record/start", &req("interrupted"), false).unwrap();
        }
        e.save_managed().unwrap();
        let value = managed_action(
            State(e.clone()),
            UrlPath("stop".into()),
            Json(req("stop-reconcile")),
        )
        .await
        .unwrap()
        .0;
        assert_eq!(value["state"], "idle");
        assert!(!e.managed.lock().prepared);
        assert_eq!(
            e.managed.lock().operations["interrupted"].result["accepted"],
            false
        );
        assert_eq!(e.view.read().state, "idle");
        fs::remove_dir_all(&e.config.data_root).unwrap();
    }
    #[tokio::test]
    async fn owned_stop_archives_incomplete_tail_and_releases_but_never_hides_complete_work() {
        use crate::net::Ring;
        use sha2::{Digest, Sha256};
        use xengine_protocol::{T510SpecHeader as Header, PAYLOAD_BYTES};
        for complete in [false, true] {
            let e = engine();
            {
                let mut state = e.managed.lock();
                state.owner_generation = 7;
                state.observation_id = "obs".into();
                state.prepared = true;
            }
            let rings: Vec<_> = (0..16).map(|_| Arc::new(Ring::new(2).unwrap())).collect();
            for b in 0..if complete { 16 } else { 15 } {
                let mut h = Header::new_with_sample_rate(1, b, 100, 320_000_000).unwrap();
                h.sample0 += 3416;
                h.correction_id = 99;
                h.source_epoch = 11;
                rings[b as usize].push(h, &[0; PAYLOAD_BYTES]).unwrap();
            }
            // Exercise the real common-tail wait without a GPU: the consumer
            // completes an already-started spectrum before the stop flag is set.
            let consumer = if !complete {
                let ring = Arc::new(Ring::new(2).unwrap());
                let mut h = Header::new_with_sample_rate(1, 15, 99, 320_000_000).unwrap();
                h.sample0 += 3416;
                ring.push(h, &[0; PAYLOAD_BYTES]).unwrap();
                // The other blocks currently hold frame100; use a fresh aligned
                // first frame99 followed by the partial frame100 on all 15.
                let all: Vec<_> = (0..16)
                    .map(|b| {
                        if b == 15 {
                            return ring.clone();
                        }
                        let r = Arc::new(Ring::new(3).unwrap());
                        for n in 99..101 {
                            let mut h = Header::new_with_sample_rate(1, b, n, 320_000_000).unwrap();
                            h.sample0 += 3416;
                            h.correction_id = 99;
                            h.source_epoch = 11;
                            r.push(h, &[0; PAYLOAD_BYTES]).unwrap();
                        }
                        r
                    })
                    .collect();
                *e.rings.lock() = all.clone();
                e.stop.store(false, Ordering::Release);
                e.running.store(true, Ordering::Release);
                let worker = e.clone();
                Some(std::thread::spawn(move || {
                    std::thread::sleep(Duration::from_millis(30));
                    assert!(!worker.stop.load(Ordering::Acquire));
                    for r in all {
                        r.advance(1);
                    }
                }))
            } else {
                *e.rings.lock() = rings;
                None
            };
            let response = managed_action(
                State(e.clone()),
                UrlPath("stop".into()),
                Json(req("stop-tail")),
            )
            .await;
            if let Some(t) = consumer {
                t.join().unwrap();
            }
            let summary = e.view.read().last_drain.clone();
            let bytes = fs::read(summary["receipt"].as_str().unwrap()).unwrap();
            assert_eq!(summary["sha256"], hex::encode(Sha256::digest(&bytes)));
            let receipt: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(receipt["observation_id"], "obs");
            assert_eq!(receipt["tail"]["zero_filled"], false);
            if complete {
                assert!(response.is_err());
                assert_eq!(receipt["tail"]["complete_unprocessed_spectra"], 1);
                assert!(e.managed.lock().prepared);
            } else {
                let value = response.unwrap().0;
                assert_eq!(value["accepted"], true);
                assert_eq!(value["state"], "idle");
                assert_eq!(value["drain"]["tail"], "tail_incomplete");
                assert_eq!(receipt["tail"]["packets"], 15);
                assert_eq!(receipt["tail"]["missing_blocks_in_observed_tail"], 1);
                assert!(!e.managed.lock().prepared);
                // Retrying the same operation returns the same immutable receipt.
                let cached = managed_action(
                    State(e.clone()),
                    UrlPath("stop".into()),
                    Json(req("stop-tail")),
                )
                .await
                .unwrap()
                .0;
                assert_eq!(value, cached);
            }
            assert!(e.rings.lock().is_empty());
            assert_eq!(status(State(e.clone())).await.0["valid_data"], false);
            fs::remove_dir_all(&e.config.data_root).unwrap();
        }
    }
    #[test]
    fn fixed_baseline_preserves_exact_selected_products_and_source_identity() {
        use xengine_core::current::Grid;
        let grid = Grid::new(3416, 320_000_000).unwrap();
        let mut r = NativeProduct::new(grid, 0, 320_000_000, 1, Default::default());
        r.sample0_end = 640_003_416;
        r.expected_frames = 156250;
        r.valid_ranges = vec![[3416, 156250]];
        r.first_sample0 = 3416;
        r.last_sample0 = 3416 + (156250 - 1) * 4096;
        let index = (512 * 36 + pair_index(0, 1)) * 2;
        r.sum[index] = i64::MIN + 1;
        r.sum[index + 1] = i64::MAX;
        r.n_valid[512 * 36 + pair_index(0, 1)] = 156250;
        let source = json!({"source_epoch":"9007199254740993"});
        let record = baseline_snapshot(&r, &json!({"correction_id":"9"}), &source, &[512]);
        assert_eq!(record["bins"], json!([512]));
        assert_eq!(
            record["sum_i64"][0][1],
            json!([(i64::MIN + 1).to_string(), i64::MAX.to_string()])
        );
        assert_eq!(record["n_valid"][0][1], "156250");
        assert_eq!(record["sample0_start"], "3416");
        assert_eq!(record["source_identity"], source);
        assert_eq!(record["valid_ranges"], json!([["3416", "156250"]]));
        assert_eq!(record["sum_i64"].as_array().unwrap().len(), 1);
    }
    #[tokio::test]
    async fn completed_operation_can_be_read_without_copying_it_into_status() {
        let e = engine();
        e.managed.lock().operations.insert(
            "proof".into(),
            managed::Operation {
                fingerprint: "sha".into(),
                state: "complete".into(),
                result: json!({"accepted":true,"sample0":"9007199254740993"}),
            },
        );
        let value = managed_operation_result(State(e.clone()), UrlPath("proof".into()))
            .await
            .unwrap()
            .0;
        assert_eq!(value["operation"]["result"]["sample0"], "9007199254740993");
        assert!(
            managed_operation_result(State(e.clone()), UrlPath("unknown".into()))
                .await
                .is_err()
        );
        let status = status(State(e)).await.0;
        assert!(status["managed"]["operations"]["proof"].is_null());
        assert_eq!(status["managed"]["operation_count"], 1);
    }
    #[tokio::test]
    async fn managed_status_keeps_large_ids_as_strings_and_no_fake_running() {
        let e = engine();
        {
            let mut m = e.managed.lock();
            m.owner_generation = 9007199254741001;
            m.observation_id = "obs".into();
        }
        let s = status(State(e.clone())).await.0;
        assert_eq!(s["owner_generation"], "9007199254741001");
        assert_eq!(s["observation_id"], "obs");
        assert_eq!(s["valid_data"], false);
        fs::remove_dir_all(&e.config.data_root).unwrap();
    }
    #[tokio::test]
    async fn independent_review_summary_is_read_only_and_hashed() {
        use sha2::{Digest, Sha256};
        let e = engine();
        let dir = e.config.data_root.join("measurements/experiment-123");
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("result.json"), b"{\"complete\":true}").unwrap();
        let absent = science_review(State(e.clone()), UrlPath("experiment-123".into()))
            .await
            .unwrap()
            .0;
        assert!(absent["science_review"].is_null());
        let bytes = b"{\"state\":\"FAIL\",\"operator_acceptance\":\"pending\"}\n";
        fs::write(dir.join("science-review.json"), bytes).unwrap();
        let found = science_review(State(e.clone()), UrlPath("experiment-123".into()))
            .await
            .unwrap()
            .0;
        assert_eq!(
            found["science_review_sha256"],
            hex::encode(Sha256::digest(bytes))
        );
        assert_eq!(found["science_review"]["state"], "FAIL");
        assert_eq!(e.recorder.status()["state"], "idle");
        fs::remove_dir_all(&e.config.data_root).unwrap();
    }
    #[test]
    fn baseline_identity_changes_on_dac_epoch_and_frequency() {
        let a = json!({"dac":{"dac_phase_epoch":"1","channels":[{"rf_frequency_mhz":220}]},"profile":{"center_mhz":200}});
        let mut b = a.clone();
        b["dac"]["dac_phase_epoch"] = json!("2");
        assert_ne!(source_identity(&a), source_identity(&b));
        b = a.clone();
        b["dac"]["channels"][0]["rf_frequency_mhz"] = json!(219);
        assert_ne!(source_identity(&a), source_identity(&b));
    }
}
