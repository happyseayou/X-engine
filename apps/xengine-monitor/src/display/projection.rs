use super::{Selection, Shared};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    hash::{DefaultHasher, Hash, Hasher},
    time::Duration,
};

const LOW_FRAME_BYTES: usize = 2300;
const LOW_STATUS_BYTES: usize = 1400;

fn low(selection: &Selection) -> bool {
    selection.profile.as_deref() == Some("low")
}

fn f_view(selection: &Selection) -> bool {
    selection.view.as_deref() == Some("fengine")
}

fn obs_view(selection: &Selection) -> bool {
    selection.view.as_deref() == Some("observation")
}

fn fast_chart(selection: &Selection) -> bool {
    f_view(selection) && selection.chart.as_deref() != Some("autos")
}

pub(super) fn period(selection: &Selection) -> Duration {
    if obs_view(selection) {
        let hz = match selection.profile.as_deref() {
            Some("low") => 1,
            Some("high") => 5,
            _ => 2,
        };
        return Duration::from_nanos(1_000_000_000 / hz);
    }
    let hz = match selection.profile.as_deref() {
        Some("low") => 2,
        Some("high") if fast_chart(selection) => 30,
        Some("high") => 10,
        _ if fast_chart(selection) => 10,
        _ => 5,
    };
    Duration::from_nanos(1_000_000_000 / hz)
}

pub(super) fn sequence(frame: &Value, selection: &Selection) -> String {
    format!(
        "{}:{}",
        frame["science"]["sequence"],
        if fast_chart(selection) {
            &frame["fast"]["sequence"]
        } else {
            &Value::Null
        }
    )
}

fn model_status(source: &Value) -> Value {
    let Some(boards) = source.as_object() else {
        return Value::Null;
    };
    Value::Object(boards.iter().map(|(board, m)| {
        let actual = m.get("actual").filter(|a| a.is_object()).map(|a| json!({
            "segment_id":a["segment_id"], "revision_id":a["revision_id"],
            "correction_flags":a["correction_flags"]
        }));
        (board.clone(), json!({"state":m["state"],"age_ms":m["age_ms"],"actual":actual,
            "approved":{"receiver":{"valid_until_sample0":m["approved"]["receiver"]["valid_until_sample0"]}},
            "loaded":{"valid_until_sample0":m["loaded"]["valid_until_sample0"]}}))
    }).collect())
}

pub(super) fn status(state: &Shared, selection: &Selection, failures: u32) -> String {
    let source = state.status.read();
    let mut backend = json!({});
    for key in [
        "state",
        "valid_data",
        "running",
        "writer_active",
        "observation_id",
        "receiver_session_id",
        "node_id",
        "data_origin",
        "time_kind",
        "packets",
        "quarantined_packets",
        "verbs",
        "receive_startup",
        "late_packets",
        "latest_sample0",
        "center_hz",
        "sample_rate_hz",
        "window_start_sample0",
        "window_end_sample0",
    ] {
        if let Some(value) = source.get(key) {
            backend[key] = value.clone();
        }
    }
    if !low(selection) {
        if let Some(geom) = source.get("observation_geometry").filter(|v| !v.is_null()) {
            if selection.view.as_deref() == Some("observation") || geom.to_string().len() <= 8192 {
                backend["observation_geometry"] = geom.clone();
            } else if let Some(obj) = geom.as_object() {
                let mut compact = serde_json::Map::new();
                for key in ["schema", "band_hz", "time", "receiver", "source"] {
                    if let Some(v) = obj.get(key) {
                        compact.insert(key.into(), v.clone());
                    }
                }
                backend["observation_geometry"] = Value::Object(compact);
            }
        }
    }
    let models = model_status(&source["model_status"]);
    if models.as_object().is_some_and(|boards| !boards.is_empty()) {
        backend["model_status"] = models.clone();
    }
    for (section, keys) in [
        (
            "receive_integrity",
            &[
                "first_numeric_exclusion",
                "kernel_drops",
                "user_ring_drops",
                "duplicates_or_late",
                "discarded_predeclared_preroll_packets",
            ][..],
        ),
        ("display", &["dropped_products", "dropped_packets"][..]),
        ("recording", &["state", "recording_id"][..]),
    ] {
        for &key in keys {
            if let Some(value) = source[section].get(key) {
                backend[section][key] = value.clone();
            }
        }
    }
    if let Some(total)=source["receive_integrity"]["anomalies"].get("total") {
        backend["receive_integrity"]["anomalies"]["total"]=total.clone();
    }
    if source["receive_startup"].as_array().is_some_and(|rows| rows.iter().any(|r| r["rx_backend"] == "verbs_raw")) {
        backend["receive_integrity"]["rx_backend"] = json!("verbs_raw");
        let coverage = &source["compute"]["coverage"];
        if source["valid_data"] == true && coverage["window_ready"] == true {
            backend["receive_integrity"]["rolling_minimum"] = coverage["minimum_block_baseline_fraction"].clone();
        }
    }
    backend["block_count"] = json!(source["owned_blocks"].as_array().map(Vec::len));
    let boards = if f_view(selection) && !low(selection) {
        state
            .boards
            .read()
            .as_array()
            .into_iter()
            .flatten()
            .map(|board| {
                let cache = board["cache"].get("result").unwrap_or(&board["cache"]);
                json!({
                    "board_id":board["board_id"], "state":board["state"],
                    "cache":{
                        "watchdog_updated_at_unix_ms":cache["watchdog_updated_at_unix_ms"],
                        "watchdog_healthy":cache["watchdog_healthy"],
                        "ams":{"temperature_c":cache["ams"]["temperature_c"]},
                    }
                })
            })
            .collect::<Vec<_>>()
    } else {
        Vec::new()
    };
    let payload = json!({
        "type":"status","backend":backend,"boards":boards,"transport_failures":failures
    })
    .to_string();
    if low(selection) && payload.len() > LOW_STATUS_BYTES {
        let mut compact = json!({"type":"status","backend":{
            "state":source["state"], "valid_data":source["valid_data"],
            "receive_integrity":backend["receive_integrity"]
        }});
        if !models.is_null() {
            compact["backend"]["model_status"] = models;
            let projected = compact.to_string();
            if projected.len() <= LOW_STATUS_BYTES {
                return projected;
            }
            compact["backend"].as_object_mut().unwrap().remove("model_status");
        }
        return compact.to_string();
    }
    payload
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compensation_projection_preserves_both_boards_and_decimal_strings() {
        let board = json!({"state":"MATCHED","age_ms":100,"approved":{"receiver":{
            "valid_until_sample0":"11575233611185051265","segment_id":"104"}},
            "loaded":{"valid_until_sample0":"11575233611185051200","batch_id":"batch"},
            "actual":{"sample0":"11575233611185051180","segment_id":"78","revision_id":"1","correction_flags":1}});
        let models = model_status(&json!({"1":board,"130":board}));
        for id in ["1", "130"] {
            assert_eq!(models[id]["state"], "MATCHED");
            assert_eq!(models[id]["approved"]["receiver"]["valid_until_sample0"], "11575233611185051265");
            assert_eq!(models[id]["loaded"]["valid_until_sample0"], "11575233611185051200");
            assert_eq!(models[id]["actual"], json!({"segment_id":"78","revision_id":"1","correction_flags":1}));
        }
        assert!(models.to_string().len() < LOW_STATUS_BYTES / 2);
    }

    #[test]
    fn observation_geometry_is_forwarded_in_normal_view_and_bounded_in_low_profile() {
        let shared = std::sync::Arc::new(super::super::Shared {
            url: "http://127.0.0.1:0".into(),
            client: reqwest::Client::new(),
            slots: std::sync::atomic::AtomicU8::new(0),
            status: parking_lot::RwLock::new(json!({
                "state": "RECEIVING",
                "valid_data": true,
                "latest_sample0": "1024538980352",
                "center_hz": 200000000.0,
                "sample_rate_hz": 320000000,
                "observation_geometry": {
                    "schema": "xengine.observation-geometry.v1",
                    "array": {
                        "origin": {"longitude_deg": 116.0, "latitude_deg": 40.0, "height_m": 50.0},
                        "reference_antenna": "A0",
                        "antennas": (0..256).map(|i| json!({"id": format!("A{i}"), "enu_m": [i as f64, 0.0, 0.0]})).collect::<Vec<_>>()
                    },
                    "receiver": {"compensation": "tracking", "target": {"frame": "icrs", "ra_deg": 180.0, "dec_deg": 30.0}},
                    "source": {"target": {"frame": "icrs", "ra_deg": 180.0, "dec_deg": 30.0}}
                }
            })),
            boards: parking_lot::RwLock::new(json!([])),
            network: parking_lot::RwLock::new(json!({})),
            frames: std::array::from_fn(|_| parking_lot::RwLock::new(None)),
        });
        let obs_sel = Selection { view: Some("observation".into()), profile: Some("auto".into()), ..Selection::default() };
        let obs_payload: Value = serde_json::from_str(&status(&shared, &obs_sel, 0)).unwrap();
        assert_eq!(obs_payload["backend"]["observation_geometry"]["array"]["antennas"].as_array().unwrap().len(), 256);
        assert_eq!(obs_payload["backend"]["latest_sample0"], "1024538980352");

        let sci_sel = Selection { view: Some("science".into()), profile: Some("auto".into()), ..Selection::default() };
        let sci_payload: Value = serde_json::from_str(&status(&shared, &sci_sel, 0)).unwrap();
        assert!(sci_payload["backend"]["observation_geometry"].get("array").is_none());
        assert_eq!(sci_payload["backend"]["observation_geometry"]["receiver"]["compensation"], "tracking");

        let low_sel = Selection { view: Some("observation".into()), profile: Some("low".into()), ..Selection::default() };
        let low_raw = status(&shared, &low_sel, 0);
        assert!(low_raw.len() <= LOW_STATUS_BYTES);
    }

    #[test]
    fn observation_frame_keeps_matrix_and_strips_heavy_traces() {
        assert_eq!(
            period(&Selection {
                view: Some("observation".into()),
                ..Selection::default()
            }),
            Duration::from_millis(500)
        );
        assert_eq!(
            period(&Selection {
                view: Some("observation".into()),
                profile: Some("high".into()),
                ..Selection::default()
            }),
            Duration::from_millis(200)
        );
        assert_eq!(
            period(&Selection {
                view: Some("observation".into()),
                profile: Some("low".into()),
                ..Selection::default()
            }),
            Duration::from_secs(1)
        );
        let raw_frame = json!({
            "science": {
                "sequence": "42",
                "bins": [0, 1, 2],
                "traces": [{"target": 1, "real": [1, 2, 3], "imag": [0, 0, 0]}],
                "auto_db": [[10.0, 11.0, 12.0]],
                "matrix": [{"i": 0, "j": 1, "mean": [0.0, -10.0], "coherence": 1.0, "count": "10", "flags": 0}],
                "contexts": {"valid_runs": []}
            },
            "fast": {"sequence": "99", "bins": [0, 1]}
        });
        let sel = Selection { view: Some("observation".into()), profile: Some("auto".into()), ..Selection::default() };
        let projected: Value = serde_json::from_slice(&frame(raw_frame, &sel, &json!({})).unwrap()).unwrap();
        assert!(projected["fast"].is_null());
        assert_eq!(projected["science"]["traces"], json!([]));
        assert_eq!(projected["science"]["bins"], json!([]));
        assert_eq!(projected["science"]["matrix"].as_array().unwrap().len(), 1);
    }
}

fn model_key(runs: &[Value]) -> String {
    let contexts: BTreeSet<_> = runs
        .iter()
        .map(|r| json!([r["block"], r["contexts"], r["output_scales"]]).to_string())
        .collect();
    let mut hash = DefaultHasher::new();
    contexts.hash(&mut hash);
    format!("{:x}", hash.finish())
}

fn coverage(catalog: &Value, runs: &[Value]) -> Value {
    let mut inputs = BTreeMap::<u64, Vec<usize>>::new();
    for (index, input) in catalog["inputs"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
    {
        if let Some(board) = input["board_id"].as_u64() {
            inputs.entry(board).or_default().push(index);
        }
    }
    let mut totals = BTreeMap::<(u64, u64), u64>::new();
    for run in runs {
        let Some(block) = run["block"]
            .as_u64()
            .or_else(|| run["block"].as_str()?.parse().ok())
        else {
            continue;
        };
        let count = run["spectra"]
            .as_str()
            .and_then(|v| v.parse().ok())
            .or_else(|| run["spectra"].as_u64())
            .unwrap_or(0);
        for (&board, indices) in &inputs {
            let valid = indices.iter().all(|&i| {
                let value = &run["valid_inputs"][i];
                value.as_str() == Some("1") || value.as_u64() == Some(1)
            });
            let total = totals.entry((board, block)).or_default();
            if valid {
                *total = total.saturating_add(count);
            }
        }
    }
    json!(totals
        .into_iter()
        .map(|((board, block), count)| (board, block, count.to_string()))
        .collect::<Vec<_>>())
}

fn sampled(values: &Value, indices: &[usize]) -> Value {
    Value::Array(indices.iter().map(|&i| values[i].clone()).collect())
}

fn thin(product: &mut Value, limit: usize) {
    let count = product["bins"].as_array().map_or(0, Vec::len);
    if count <= limit {
        return;
    }
    let step = count.div_ceil(limit.max(1));
    let indices: Vec<_> = (0..count).step_by(step).collect();
    product["transport_stride"] =
        json!(product["transport_stride"].as_u64().unwrap_or(1) * step as u64);
    product["bins"] = sampled(&product["bins"], &indices);
    if let Some(traces) = product["traces"].as_array_mut() {
        for trace in traces {
            for key in ["real", "imag", "count", "flags"] {
                if let Some(values) = trace.get(key) {
                    trace[key] = sampled(values, &indices);
                }
            }
        }
    }
    if let Some(autos) = product["auto_db"].as_array_mut() {
        for values in autos {
            *values = sampled(values, &indices);
        }
    }
    if let Some(powers) = product["power"].as_array_mut() {
        for power in powers {
            power["db"] = sampled(&power["db"], &indices);
        }
    }
}

pub(super) fn frame(mut frame: Value, selection: &Selection, catalog: &Value) -> Option<Vec<u8>> {
    frame["revision"] = json!(selection.revision);
    frame["profile"] = json!(selection.profile);
    if !fast_chart(selection) {
        frame["fast"] = Value::Null;
    }
    let weak = low(selection);
    if frame["science"].is_object() {
        let science = &mut frame["science"];
        let provenance = science["contexts"].take();
        let runs = provenance["valid_runs"]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        science["model_key"] = json!(format!("{}:{}:{}",science["data_source"].as_str().unwrap_or("raw"),science["template_id"].as_str().unwrap_or(""),model_key(runs)));
        if f_view(selection) {
            science["board_coverage"] = coverage(catalog, runs);
        } else if let Some(traces) = science["traces"].as_array_mut() {
            if let Some(target) = selection.spectrum_target.filter(|_|selection.chart.as_deref()!=Some("waterfall")) {
                traces.retain(|trace| trace["target"].as_u64() == Some(target as u64));
            }
        }
        if selection.chart.as_deref() != Some("autos") {
            science["auto_db"] = json!([]);
        }
        if f_view(selection) || obs_view(selection) || selection.chart.as_deref() == Some("trend") {
            science["traces"] = json!([]);
            if selection.chart.as_deref() != Some("autos") {
                science["bins"] = json!([]);
            }
        }
        if f_view(selection) || weak {
            if let Some(cells) = science["matrix"].as_array_mut() {
                let reference = selection.reference as u64;
                let targets: BTreeSet<u64> = selection
                    .targets
                    .split(',')
                    .filter_map(|v| v.parse().ok())
                    .collect();
                cells.retain(|cell| {
                    let (i, j) = (cell["i"].as_u64(), cell["j"].as_u64());
                    i == Some(reference) && j.is_some_and(|t| targets.contains(&t))
                        || j == Some(reference) && i.is_some_and(|t| targets.contains(&t))
                });
            }
        }
    }
    if let Some(fast) = frame["fast"].as_object_mut() {
        if !selection.details || weak {
            fast.remove("contexts");
        }
        if selection.chart.as_deref() == Some("fastTrend") {
            fast.remove("power");
            fast.remove("bins");
        }
    }

    frame.as_object_mut()?.remove("catalog");
    if !weak {
        return serde_json::to_vec(&frame).ok();
    }
    // Startup/catalog metadata is sent separately. Recurring frames reserve room
    // for the 1 Hz status message, even when a spectrum needs fewer plot points.
    let waterfall=matches!(selection.chart.as_deref(),Some("waterfall"|"fastWaterfall"));
    if waterfall && frame["science"].is_object() {
        frame["science"].as_object_mut()?.remove("board_coverage");
        if f_view(selection) {frame["science"]=Value::Null;}
    }
    for limit in [64, 24, 8, 4, 2] {
        if limit < 8 && !waterfall {break;}
        thin(&mut frame["science"], limit);
        thin(&mut frame["fast"], limit);
        let bytes = serde_json::to_vec(&frame).ok()?;
        if bytes.len() <= LOW_FRAME_BYTES {
            return Some(bytes);
        }
    }
    if let Some(science) = frame["science"].as_object_mut() {
        for key in ["board_coverage", "traces", "bins", "auto_db"] {
            science.remove(key);
        }
        if let Some(cells) = science.get_mut("matrix").and_then(Value::as_array_mut) {
            let (a, b) = (
                selection.reference,
                selection.spectrum_target.unwrap_or(selection.reference),
            );
            cells.retain(|c| {
                c["i"].as_u64() == Some(a.min(b) as u64) && c["j"].as_u64() == Some(a.max(b) as u64)
            });
        }
    }
    if let Some(fast) = frame["fast"].as_object_mut() {
        fast.remove("bins");
        fast.remove("power");
        if let Some(phases) = fast.get_mut("phases").and_then(Value::as_array_mut) {
            phases.retain(|p| p["target"].as_u64() == selection.spectrum_target.map(|v| v as u64));
        }
    }
    let object = frame.as_object_mut()?;
    object.insert("limited".into(), json!(true));
    let bytes = serde_json::to_vec(&frame).ok()?;
    (bytes.len() <= LOW_FRAME_BYTES).then_some(bytes)
}
