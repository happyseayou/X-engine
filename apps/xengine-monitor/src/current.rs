//! Presentation stays available when the CUDA/data-plane service faults.
use anyhow::Result;
use axum::{
    body::{to_bytes, Body},
    extract::{Request, State},
    http::{header, StatusCode},
    response::{Html, Response},
    routing::{any, get},
    Router,
};
use std::sync::Arc;
struct Backend {
    url: String,
    client: reqwest::Client,
}
pub async fn run(url: String, listen: String) -> Result<()> {
    let state = Arc::new(Backend {
        url,
        client: reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(240))
            .build()?,
    });
    let app = Router::new()
        .route(
            "/",
            get(|| async { Html(include_str!("../web/current.html")) }),
        )
        .route(
            "/app.js",
            get(|| async {
                (
                    [(header::CONTENT_TYPE, "text/javascript; charset=utf-8")],
                    include_str!("../web/current.js"),
                )
            }),
        )
        .route(
            "/style.css",
            get(|| async {
                (
                    [(header::CONTENT_TYPE, "text/css; charset=utf-8")],
                    include_str!("../web/current.css"),
                )
            }),
        )
        .route("/favicon.ico", get(|| async { StatusCode::NO_CONTENT }))
        .route("/api/{*path}", any(proxy))
        .with_state(state);
    let listener = tokio::net::TcpListener::bind(listen).await?;
    axum::serve(listener, app).await?;
    Ok(())
}
async fn proxy(State(b): State<Arc<Backend>>, request: Request) -> Response {
    let method = request.method().clone();
    let path = request
        .uri()
        .path_and_query()
        .map(|v| v.as_str())
        .unwrap_or("/api/status")
        .to_owned();
    if path.starts_with("/api/managed/") && method != axum::http::Method::GET {
        return Response::builder().status(StatusCode::FORBIDDEN).header(header::CONTENT_TYPE,"application/json")
            .body(Body::from(r#"{"error":"managed writes are local Processor Agent operations; use Center-HUB"}"#)).unwrap();
    }
    let qualification = request.headers().get("X-Xengine-Qualification").cloned();
    let body = match to_bytes(request.into_body(), 2 * 1024 * 1024).await {
        Ok(v) => v,
        Err(e) => return failure(e.to_string()),
    };
    let mut upstream = b
        .client
        .request(method, format!("{}{}", b.url, path))
        .header(header::CONTENT_TYPE, "application/json")
        .body(body);
    if let Some(token) = qualification {
        upstream = upstream.header("X-Xengine-Qualification", token);
    }
    match upstream.send().await {
        Ok(r) => {
            let status = r.status();
            let content = r.headers().get(header::CONTENT_TYPE).cloned();
            match r.bytes().await {
                Ok(bytes) => {
                    let mut out = Response::builder().status(status);
                    if let Some(c) = content {
                        out = out.header(header::CONTENT_TYPE, c)
                    }
                    out.body(Body::from(bytes)).unwrap()
                }
                Err(e) => failure(e.to_string()),
            }
        }
        Err(e) => failure(e.to_string()),
    }
}
fn failure(error: String) -> Response {
    let prior = std::fs::read_to_string("/var/lib/xengine/failure.json")
        .ok()
        .and_then(|s| serde_json::from_str::<serde_json::Value>(&s).ok());
    Response::builder()
        .status(StatusCode::SERVICE_UNAVAILABLE)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            serde_json::json!({"state":"backend_disconnected","error":error,"failure":prior})
                .to_string(),
        ))
        .unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn qualification_token_survives_same_origin_proxy() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend = Arc::new(Backend {
            url: format!("http://{}", listener.local_addr().unwrap()),
            client: reqwest::Client::new(),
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
