//! Presentation stays available when the CUDA/data-plane service faults.
use anyhow::Result;
use axum::{
    body::{to_bytes, Body},
    extract::{Request, State},
    http::{header, StatusCode},
    response::{Html, Response},
    routing::{any, get},
    Json, Router,
};
use serde_json::{json, Value};
use std::{
    path::PathBuf,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
struct Backend {
    url: String,
    client: reqwest::Client,
    failure_path: PathBuf,
}
pub async fn run(url: String, listen: String, boards: Option<PathBuf>) -> Result<()> {
    let display = super::display::router(url.clone(), boards)?;
    let state = Arc::new(Backend {
        url,
        failure_path: "/var/lib/xengine/failure.json".into(),
        client: reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(240))
            .build()?,
    });
    let app = Router::new()
        .route(
            "/",
            get(|| async {
                (
                    [(header::CACHE_CONTROL, "no-cache")],
                    Html(include_str!("../web/current.html")),
                )
            }),
        )
        .route(
            "/app.js",
            get(|| async {
                (
                    [
                        (header::CONTENT_TYPE, "text/javascript; charset=utf-8"),
                        (header::CACHE_CONTROL, "no-cache"),
                    ],
                    include_str!("../web/current.js"),
                )
            }),
        )
        .route(
            "/style.css",
            get(|| async {
                (
                    [
                        (header::CONTENT_TYPE, "text/css; charset=utf-8"),
                        (header::CACHE_CONTROL, "no-cache"),
                    ],
                    include_str!("../web/current.css"),
                )
            }),
        )
        .route("/performance.js", get(|| async {
            ([(header::CONTENT_TYPE,"text/javascript; charset=utf-8"), (header::CACHE_CONTROL,"no-cache")], include_str!("../web/performance.js"))
        }))
        .route("/performance.css", get(|| async {
            ([(header::CONTENT_TYPE,"text/css; charset=utf-8"), (header::CACHE_CONTROL,"no-cache")], include_str!("../web/performance.css"))
        }))
        .route(
            "/model.js",
            get(|| async {
                (
                    [
                        (header::CONTENT_TYPE, "text/javascript; charset=utf-8"),
                        (header::CACHE_CONTROL, "no-cache"),
                    ],
                    include_str!("../web/model.js"),
                )
            }),
        )
        .route(
            "/diagnostics.js",
            get(|| async {
                (
                    [
                        (header::CONTENT_TYPE, "text/javascript; charset=utf-8"),
                        (header::CACHE_CONTROL, "no-cache"),
                    ],
                    include_str!("../web/diagnostics.js"),
                )
            }),
        )
        .route(
            "/plots.js",
            get(|| async {
                (
                    [
                        (header::CONTENT_TYPE, "text/javascript; charset=utf-8"),
                        (header::CACHE_CONTROL, "no-cache"),
                    ],
                    include_str!("../web/plots.js"),
                )
            }),
        )
        .route(
            "/astro.js",
            get(|| async {
                (
                    [
                        (header::CONTENT_TYPE, "text/javascript; charset=utf-8"),
                        (header::CACHE_CONTROL, "no-cache"),
                    ],
                    include_str!("../web/astro.js"),
                )
            }),
        )
        .route(
            "/obs3d.js",
            get(|| async {
                (
                    [
                        (header::CONTENT_TYPE, "text/javascript; charset=utf-8"),
                        (header::CACHE_CONTROL, "no-cache"),
                    ],
                    include_str!("../web/obs3d.js"),
                )
            }),
        )
        .route("/favicon.ico", get(|| async { StatusCode::NO_CONTENT }))
        .route(
            "/health/live",
            get(|| async { Json(json!({"state":"alive","component":"xengine-monitor"})) }),
        )
        .route("/health/ready", get(ready))
        .route("/api/{*path}", any(proxy))
        .with_state(state)
        .merge(display);
    let listener = tokio::net::TcpListener::bind(listen).await?;
    axum::serve(listener, app).await?;
    Ok(())
}
async fn proxy(State(b): State<Arc<Backend>>, request: Request) -> Response {
    let method = request.method().clone();
    let status_read = method == axum::http::Method::GET && request.uri().path() == "/api/status";
    let path = request
        .uri()
        .path_and_query()
        .map(|v| v.as_str())
        .unwrap_or("/api/status")
        .to_owned();
    if method != axum::http::Method::GET {
        return Response::builder().status(StatusCode::FORBIDDEN).header(header::CONTENT_TYPE,"application/json")
            .body(Body::from(r#"{"error":"managed writes are local Processor Agent operations; use Center-HUB"}"#)).unwrap();
    }
    let qualification = request.headers().get("X-Xengine-Qualification").cloned();
    let body = match to_bytes(request.into_body(), 2 * 1024 * 1024).await {
        Ok(v) => v,
        Err(e) => {
            return response(
                StatusCode::PAYLOAD_TOO_LARGE,
                json!({"error":e.to_string()}),
            )
        }
    };
    let mut upstream = b
        .client
        .request(method, format!("{}{}", b.url, path))
        .header(header::CONTENT_TYPE, "application/json")
        .body(body);
    if status_read {
        upstream = upstream.timeout(Duration::from_secs(2));
    }
    if let Some(token) = qualification {
        upstream = upstream.header("X-Xengine-Qualification", token);
    }
    match upstream.send().await {
        Ok(r) => {
            let status = r.status();
            let content = r.headers().get(header::CONTENT_TYPE).cloned();
            match r.bytes().await {
                Ok(bytes) => {
                    let mut out = Response::builder()
                        .status(status)
                        .header(header::CACHE_CONTROL, "no-store");
                    if let Some(c) = content {
                        out = out.header(header::CONTENT_TYPE, c)
                    }
                    out.body(Body::from(bytes)).unwrap()
                }
                Err(e) => failure(&b, status_read, e.to_string()).await,
            }
        }
        Err(e) => failure(&b, status_read, e.to_string()).await,
    }
}
fn response(status: StatusCode, value: Value) -> Response {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::CACHE_CONTROL, "no-store")
        .body(Body::from(value.to_string()))
        .unwrap()
}
async fn ready(State(b): State<Arc<Backend>>) -> Response {
    let available = b
        .client
        .get(format!("{}/api/status", b.url))
        .timeout(Duration::from_secs(2))
        .send()
        .await
        .is_ok_and(|r| r.status().is_success());
    response(
        if available {
            StatusCode::OK
        } else {
            StatusCode::SERVICE_UNAVAILABLE
        },
        json!({"backend_available":available,"component":"xengine-monitor"}),
    )
}
async fn services() -> Value {
    // Observation writes belong to Hub. This fixed, read-only query never
    // starts X or the TIME receiver to make the panel appear healthy.
    let output = tokio::time::timeout(
        Duration::from_secs(1),
        tokio::process::Command::new("/usr/bin/systemctl")
            .args([
                "show",
                "xengine.service",
                "t510-time-rx.service",
                "--property=Id,LoadState,ActiveState,SubState,MainPID,Result",
            ])
            .kill_on_drop(true)
            .output(),
    )
    .await;
    let Ok(Ok(output)) = output else {
        return json!({});
    };
    if !output.status.success() {
        return json!({});
    }
    parse_services(&String::from_utf8_lossy(&output.stdout))
}
fn parse_services(text: &str) -> Value {
    let mut result = serde_json::Map::new();
    for block in text.split("\n\n") {
        let fields: serde_json::Map<String, Value> = block
            .lines()
            .filter_map(|line| line.split_once('='))
            .map(|(key, value)| (key.into(), json!(value)))
            .collect();
        let key = match fields.get("Id").and_then(Value::as_str) {
            Some("xengine.service") => "xengine",
            Some("t510-time-rx.service") => "time_receiver",
            _ => continue,
        };
        result.insert(key.into(), Value::Object(fields));
    }
    Value::Object(result)
}
fn offline_status(services: Value, prior: Option<Value>, error: String) -> Value {
    let service = &services["xengine"];
    let stopped = service["LoadState"] == "loaded"
        && service["ActiveState"] == "inactive"
        && service["MainPID"] == "0";
    let (state, message) = if stopped {
        (
            "backend_stopped",
            "X-engine服务已停止；当前没有数据接收或GPU计算。维护与资格状态请查看Center-HUB。",
        )
    } else if service["ActiveState"] == "failed" {
        (
            "backend_failed",
            "X-engine服务启动失败；当前没有实时数据。请查看服务与故障详情。",
        )
    } else {
        (
            "backend_disconnected",
            "X-engine控制接口暂不可用；当前无法确认接收或计算状态。",
        )
    };
    json!({"state":state,"running":false,"valid_data":false,"control_mode":"unknown",
        "error":message,"recording":{"state":"unavailable"},
        "backend":{"available":false,"message":message,"services":services,
            "technical_error":error,"checked_at_unix_ms":unix_ms(SystemTime::now())},
        "historical_failure":prior})
}
fn unix_ms(time: SystemTime) -> Option<String> {
    time.duration_since(UNIX_EPOCH)
        .ok()
        .map(|value| value.as_millis().to_string())
}
pub(super) async fn unavailable(path: &std::path::Path, error: String) -> Value {
    let prior = std::fs::read_to_string(path)
        .ok()
        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
        .map(|value| {
            json!({"historical":true,"details":value,
            "recorded_at_unix_ms":std::fs::metadata(path).ok()
                .and_then(|m| m.modified().ok()).and_then(unix_ms)})
        });
    offline_status(services().await, prior, error)
}
async fn failure(b: &Backend, status_read: bool, error: String) -> Response {
    // Status remains inspectable independently; data/control requests and
    // readiness still fail, and never expose cached products as live data.
    response(
        if status_read {
            StatusCode::OK
        } else {
            StatusCode::SERVICE_UNAVAILABLE
        },
        unavailable(&b.failure_path, error).await,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn stopped_status_separates_service_state_from_historical_failure() {
        let services = parse_services("MainPID=0\nId=xengine.service\nLoadState=loaded\nActiveState=inactive\nSubState=dead\n\nMainPID=0\nId=t510-time-rx.service\nLoadState=loaded\nActiveState=inactive\n");
        assert_eq!(services["xengine"]["MainPID"], "0");
        let prior = json!({"historical":true,"details":{"error":"old GPU error"},"recorded_at_unix_ms":"1760000000000"});
        let status = offline_status(services, Some(prior), "raw request error".into());
        assert_eq!(status["state"], "backend_stopped");
        assert_eq!(status["running"], false);
        assert_eq!(status["valid_data"], false);
        assert!(status["backend"]["checked_at_unix_ms"].is_string());
        assert!(status["error"].as_str().unwrap().contains("服务已停止"));
        assert!(!status["error"].as_str().unwrap().contains("old GPU"));
        assert_eq!(
            status["historical_failure"]["details"]["error"],
            "old GPU error"
        );
        assert!(status.get("counters").is_none());
    }
    #[tokio::test]
    async fn disconnected_backend_keeps_status_inspectable_but_not_ready_or_writable() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        drop(listener);
        let backend = Arc::new(Backend {
            url,
            client: reqwest::Client::new(),
            failure_path: "/nonexistent/monitor-test-failure.json".into(),
        });
        for (path, method, expected) in [
            ("/api/status", "GET", StatusCode::OK),
            ("/api/live", "GET", StatusCode::SERVICE_UNAVAILABLE),
            ("/api/observation/start", "POST", StatusCode::FORBIDDEN),
            ("/api/managed/prepare", "POST", StatusCode::FORBIDDEN),
        ] {
            let request = Request::builder()
                .uri(path)
                .method(method)
                .body(Body::empty())
                .unwrap();
            let result = proxy(State(backend.clone()), request).await;
            assert_eq!(result.status(), expected, "{method} {path}");
            if path == "/api/status" {
                let value: Value =
                    serde_json::from_slice(&to_bytes(result.into_body(), 8192).await.unwrap())
                        .unwrap();
                assert_eq!(value["backend"]["available"], false);
                assert_eq!(value["valid_data"], false);
            }
        }
        assert_eq!(
            ready(State(backend)).await.status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
    }
    #[tokio::test]
    async fn qualification_token_survives_same_origin_proxy() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend = Arc::new(Backend {
            url: format!("http://{}", listener.local_addr().unwrap()),
            client: reqwest::Client::new(),
            failure_path: "/nonexistent/monitor-test-failure.json".into(),
        });
        let server = tokio::spawn(async move {
            axum::serve(
                listener,
                Router::new().route(
                    "/api/test",
                    get(|headers: axum::http::HeaderMap| async move {
                        headers
                            .get("X-Xengine-Qualification")
                            .unwrap()
                            .to_str()
                            .unwrap()
                            .to_string()
                    }),
                ),
            )
            .await
            .unwrap()
        });
        let request = Request::builder()
            .uri("/api/test")
            .header("X-Xengine-Qualification", "test-token")
            .body(Body::empty())
            .unwrap();
        let response = proxy(State(backend), request).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            &to_bytes(response.into_body(), 1024).await.unwrap()[..],
            b"test-token"
        );
        server.abort();
    }
}
