//! One on-demand, read-only spectrum for the Hub review dialog. Keep the
//! complex visibility payload on Spark and expose no control routes via CORS.
use super::*;
use anyhow::{ensure, Context, Result};
use axum::http::{header, HeaderMap};
use axum::response::Response;

#[derive(Deserialize)]
pub(super) struct Review {
    focus: Option<u16>,
    i: u16,
    j: u16,
    observation: String,
    template: String,
    stream: String,
}

fn project(data: &Value, catalog: &Value, q: &Review) -> Result<Value> {
    ensure!(
        data["observation_id"] == q.observation
            && data["receiver_session_id"] == catalog["receiver_session_id"]
            && data["stream_id"] == q.stream
            && data["template_id"] == q.template
            && data["pair"] == json!([q.i, q.j]),
        "snapshot identity mismatch"
    );
    let cells = data["cells"].as_array().context("missing cells")?;
    ensure!(
        !cells.is_empty() && cells.len() <= 4096,
        "invalid channel count"
    );
    let active = q.i != q.j && data["state"] == "ACTIVE" && data["applied"] == true;
    let mut points = Vec::with_capacity(cells.len());
    for cell in cells {
        let v = &cell["raw"];
        let mag = match (v[0].as_f64(), v[1].as_f64()) {
            (Some(a), Some(b)) if cell["raw_flags"] == 0 && cell["count"] != "0" => {
                Some(if q.i == q.j { a } else { a.hypot(b) }).filter(|x| *x > 0.)
            }
            _ => None,
        };
        let bin = cell["bin"].as_u64().context("missing bin")?;
        if active {
            // bgcal also puts raw values into corrected for passthrough bins.
            // Only an applied prediction qualifies as a residual.
            let z = &cell["corrected"];
            let residual = z[0]
                .as_f64()
                .zip(z[1].as_f64())
                .filter(|_| {
                    mag.is_some() && cell["quality"] == "APPLIED" && cell["background"].is_array()
                })
                .map(|(a, b)| a.hypot(b));
            let mut point = json!([bin, mag, residual, cell["quality"]]);
            if cell.get("trial").is_some() && mag.is_some() {
                point
                    .as_array_mut()
                    .unwrap()
                    .push(json!({"raw":v,"trial":cell["trial"],"review":cell["review"]}));
            }
            points.push(point);
        } else {
            points.push(json!([bin, mag]));
        }
    }
    Ok(
        json!({"observation":q.observation,"stream":q.stream,"template":q.template,"pair":[q.i,q.j],
        "center":catalog["center_hz"],"rate":catalog["sample_rate_hz"],"dump":data["dump_index"],
        "start":data["start_sample0"],"end":data["end_sample0"],"points":points,"applied":active}),
    )
}

pub(super) async fn spectrum(
    State(s): State<Arc<Shared>>,
    headers: HeaderMap,
    Query(q): Query<Review>,
) -> Response {
    let Ok(catalog) = read_catalog(&s).await else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let Some(url) = catalog["hub_base_url"]
        .as_str()
        .and_then(|u| reqwest::Url::parse(u).ok())
        .filter(|u| matches!(u.scheme(), "http" | "https") && u.has_host())
    else {
        return StatusCode::FORBIDDEN.into_response();
    };
    let origin = url.origin().ascii_serialization();
    if headers.get(header::ORIGIN).and_then(|h| h.to_str().ok()) != Some(origin.as_str()) {
        return StatusCode::FORBIDDEN.into_response();
    }
    let result = async {
        ensure!(
            q.i <= q.j
                && (q.j as usize) < catalog["inputs"].as_array().map_or(0, Vec::len)
                && catalog["observation_id"] == q.observation,
            "invalid selection"
        );
        if q.stream.is_empty() && q.template.is_empty() {
            return raw_snapshot(&s, &q, &catalog).await;
        }
        if let Some(bin) = q.focus {
            ensure!(bin < 4096, "invalid matrix channel");
            let response = s
                .client
                .get("http://127.0.0.1:50083/api/bgcal/v1/display")
                .query(&[
                    ("reference", 0),
                    ("targets", 0),
                    ("spectrum_target", 0),
                    ("bin", bin),
                    ("from", bin),
                    ("to", bin),
                ])
                .timeout(Duration::from_secs(2))
                .send()
                .await?
                .error_for_status()?;
            let data: Value = serde_json::from_slice(&bounded(response, 2 * 1024 * 1024).await?)?;
            let status = s.status.read();
            ensure!(
                status["state"] == "RECEIVING"
                    && status["valid_data"] == true
                    && status["observation_id"] == q.observation,
                "X unavailable"
            );
            let sample = |v: &Value| {
                v.as_str()
                    .and_then(|x| x.parse::<u64>().ok())
                    .context("invalid sample")
            };
            ensure!(
                sample(&status["latest_sample0"])?.saturating_sub(sample(&data["end_sample0"])?)
                    <= 960_000_000,
                "stale matrix"
            );
            return matrix(&data, &catalog, &q, bin);
        }
        let Json(raw) = background(
            State(s),
            Query(BackgroundQuery {
                i: Some(q.i),
                j: Some(q.j),
                bin: None,
            }),
        )
        .await;
        project(&raw, &catalog, &q)
    }
    .await;
    let mut res = match result {
        Ok(view) => Json(view).into_response(),
        Err(_) => StatusCode::CONFLICT.into_response(),
    };
    res.headers_mut()
        .insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, origin.parse().unwrap());
    res.headers_mut()
        .insert(header::CACHE_CONTROL, "no-store".parse().unwrap());
    res
}

#[test]
fn raw_magnitudes_exclude_invalid_support_and_foreign_templates() {
    let mut q = Review {
        focus: None,
        i: 0,
        j: 1,
        stream: "s".into(),
        template: "t".into(),
        observation: "o".into(),
    };
    let data = json!({"observation_id":"o","receiver_session_id":"o","stream_id":"s","template_id":"t","pair":[0,1],
       "cells":[{"bin":1,"count":"4","raw_flags":0,"raw":[3,-4]},{"bin":2,"count":"4","raw_flags":1,"raw":[8,8]}]});
    let cat = json!({"receiver_session_id":"o"});
    assert_eq!(
        project(&data, &cat, &q).unwrap()["points"],
        json!([[1, 5.0], [2, null]])
    );
    let mut live = data.clone();
    live["state"] = json!("ACTIVE");
    live["applied"] = json!(true);
    live["cells"][0]["quality"] = json!("APPLIED");
    live["cells"][0]["corrected"] = json!([0.3, 0.4]);
    live["cells"][0]["background"] = json!([2.7, -4.4]);
    live["cells"][1]["quality"] = json!("NO_RELIABLE_BACKGROUND");
    live["cells"][1]["raw_flags"] = json!(0);
    live["cells"][1]["corrected"] = json!([8, 8]);
    let output = project(&live, &cat, &q).unwrap();
    assert_eq!(output["points"][0], json!([1, 5., 0.5, "APPLIED"]));
    assert!(output["points"][1][2].is_null());
    q.template = "stale".into();
    assert!(project(&data, &cat, &q).is_err());
}

fn matrix(data: &Value, catalog: &Value, q: &Review, bin: u16) -> Result<Value> {
    let mut cells = Vec::new();
    for snap in data["snapshots"].as_array().context("missing matrix")? {
        ensure!(
            snap["observation_id"] == q.observation
                && snap["stream_id"] == q.stream
                && snap["template_id"] == q.template
                && snap["receiver_session_id"] == catalog["receiver_session_id"]
                && snap["dump_index"] == data["sequence"]
                && snap["cells"][0]["bin"] == bin,
            "matrix identity mismatch"
        );
        let c = &snap["cells"][0];
        let mag = match (c["raw"][0].as_f64(), c["raw"][1].as_f64()) {
            (Some(a), Some(b)) if c["raw_flags"] == 0 && c["count"] != "0" => Some(a.hypot(b)),
            _ => None,
        };
        cells.push(json!([snap["pair"][0], snap["pair"][1], mag, c["quality"]]));
    }
    ensure!(!cells.is_empty(), "empty matrix");
    Ok(json!({"bin":bin,"dump":data["sequence"],"inputs":catalog["inputs"],"cells":cells}))
}
#[test]
fn matrix_rejects_mixed_windows() {
    let q = Review {
        focus: Some(8),
        i: 0,
        j: 0,
        observation: "o".into(),
        stream: "s".into(),
        template: "t".into(),
    };
    let catalog = json!({"receiver_session_id":"r"});
    let mut data = json!({"sequence":"6","snapshots":[{"observation_id":"o","stream_id":"s","template_id":"t","receiver_session_id":"r","dump_index":"6","pair":[0,1],"cells":[{"bin":8,"raw":[3,4],"raw_flags":0,"count":"8"}]}]});
    assert_eq!(matrix(&data, &catalog, &q, 8).unwrap()["cells"][0][2], 5.);
    data["sequence"] = json!("7");
    assert!(matrix(&data, &catalog, &q, 8).is_err());
}

// Use the same bounded display lease as the standalone monitor. Isolating
// every other bin prevents the normal 8-channel preview averaging.
async fn raw_snapshot(s: &Arc<Shared>, q: &Review, catalog: &Value) -> Result<Value> {
    let slot = free_slot(s).context("all monitor slots busy")?;
    let _lease = Slot(s.clone(), slot);
    let bins = catalog["raw_bins"].as_array().context("missing bins")?;
    let focus = q
        .focus
        .map(u64::from)
        .or_else(|| bins.first()?.as_u64())
        .context("no owned bins")?;
    ensure!(bins.contains(&json!(focus)), "bin not owned");
    let sel = Selection {
        reference: q.i.into(),
        targets: q.j.to_string(),
        spectrum_target: Some(q.j.into()),
        bin: Some(focus as u32),
        from: q.focus.map(u32::from),
        to: q.focus.map(u32::from),
        split_bins: q.focus.is_none().then(|| (0..4096).step_by(2).collect()),
        ..Default::default()
    };
    // First request after idle starts the science subscription.
    let started = std::time::Instant::now();
    let data = loop {
        let r = s
            .client
            .get(format!("{}/api/monitor/v1/snapshot", s.url))
            .query(&sel.query(slot))
            .timeout(Duration::from_secs(3))
            .send()
            .await?
            .error_for_status()?;
        let data: Value = serde_json::from_slice(&bounded(r, 4 * 1024 * 1024).await?)?;
        if data["science"].is_object()
            && data["science_age_ms"].as_u64().is_some_and(|ms| ms <= 3000)
        {
            break data;
        }
        ensure!(
            started.elapsed() < Duration::from_secs(4),
            "waiting for first display integration"
        );
        tokio::time::sleep(Duration::from_millis(160)).await;
    };
    let row = &data["science"];
    ensure!(
        data["catalog"]["receiver_session_id"] == catalog["receiver_session_id"]
            && data["catalog"]["observation_id"] == q.observation
            && data["science_age_ms"].as_u64().is_some_and(|t| t <= 3000)
            && row["focus_bin"] == focus,
        "stale or foreign X frame"
    );
    if q.focus.is_some() {
        let cells = row["matrix"]
            .as_array()
            .context("missing matrix")?
            .iter()
            .map(|c| {
                let mag = c["mean"][0]
                    .as_f64()
                    .zip(c["mean"][1].as_f64())
                    .filter(|_| c["flags"] == 0)
                    .map(|(r, i)| r.hypot(i));
                json!([c["i"], c["j"], mag, "RAW"])
            })
            .collect::<Vec<_>>();
        return Ok(
            json!({"bin":focus,"inputs":catalog["inputs"],"dump":row["sequence"],"cells":cells}),
        );
    }
    let t = &row["traces"][0];
    ensure!(
        row["bins"] == catalog["raw_bins"] && t["reference"] == q.i && t["target"] == q.j,
        "incomplete X spectrum"
    );
    let points = bins
        .iter()
        .enumerate()
        .map(|(k, b)| {
            let mag = t["real"][k]
                .as_f64()
                .zip(t["imag"][k].as_f64())
                .filter(|_| t["flags"][k] == 0)
                .map(|(r, i)| r.hypot(i));
            json!([b, mag])
        })
        .collect::<Vec<_>>();
    Ok(
        json!({"observation":q.observation,"stream":"","template":"","pair":[q.i,q.j],"center":catalog["center_hz"],"rate":catalog["sample_rate_hz"],"dump":row["sequence"],"points":points}),
    )
}
