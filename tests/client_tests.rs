use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use axum::body::Body;
use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Json, Response};
use axum::routing::get;
use axum::Router;
use serde::Deserialize;
use tokio::net::TcpListener;
use velox_client::{DownloadOptions, VeloxClient, VeloxConfig, VeloxError};

struct MockState {
    payload: Vec<u8>,
    range_calls: AtomicUsize,
}

#[derive(Deserialize)]
struct ResolveParams {
    v: Option<String>,
    q: Option<String>,
}

async fn spawn_mock_server() -> (String, Arc<MockState>) {
    // 1.1 MB synthetic payload so 262KB chunks spawn 5 parallel workers
    let mut payload = vec![0u8; 1_100_000];
    for (i, b) in payload.iter_mut().enumerate() {
        *b = ((i * 31 + 7) % 251) as u8;
    }
    let state = Arc::new(MockState {
        payload,
        range_calls: AtomicUsize::new(0),
    });

    let app = Router::new()
        .route("/api/quota", get(mock_quota))
        .route("/api/resolve", get(mock_resolve))
        .route("/api/search", get(mock_search))
        .route("/api/stream/:id", get(mock_stream).head(mock_stream_head))
        .route("/cdn/media", get(mock_cdn).head(mock_cdn_head))
        .route(
            "/cdn/forbidden",
            get(|| async { StatusCode::FORBIDDEN }).head(|| async { StatusCode::FORBIDDEN }),
        )
        .with_state(Arc::clone(&state));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://{addr}"), state)
}

fn check_auth(headers: &HeaderMap) -> Result<(), Response> {
    let auth = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if auth.is_empty() {
        return Err((
            StatusCode::UNAUTHORIZED,
            Json(
                serde_json::json!({"ok": false, "code": "MISSING_API_KEY", "error": "Missing key"}),
            ),
        )
            .into_response());
    }
    if auth != "Bearer vx_live_valid_test_token_123456" {
        return Err((
            StatusCode::FORBIDDEN,
            Json(serde_json::json!({"ok": false, "code": "INVALID_API_KEY", "error": "Bad key"})),
        )
            .into_response());
    }
    Ok(())
}

async fn mock_quota(headers: HeaderMap) -> Response {
    if let Err(r) = check_auth(&headers) {
        return r;
    }
    Json(serde_json::json!({
        "ok": true,
        "prefix": "vx_live_valid...3456",
        "label": "test-bot",
        "tier": "pro",
        "rpm_limit": 120,
        "daily_limit": 50000,
        "request_count": 3,
        "key_cache": "ram-hit"
    }))
    .into_response()
}

async fn mock_resolve(
    State(_st): State<Arc<MockState>>,
    headers: HeaderMap,
    Query(q): Query<ResolveParams>,
) -> Response {
    if let Err(r) = check_auth(&headers) {
        return r;
    }
    if q.q.as_deref() == Some("rate_limit_me") {
        return (
            StatusCode::TOO_MANY_REQUESTS,
            Json(serde_json::json!({
                "ok": false,
                "error": "rate_limit_exceeded",
                "bucket": "ip_resolve_miss",
                "retry_after": 3
            })),
        )
            .into_response();
    }
    let host = headers
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("127.0.0.1");
    let id = q.v.unwrap_or_else(|| "NJAv_7lHUIU".to_string());
    let cdn = if id == "FORBIDDEN_DIRECT" {
        format!("http://{host}/cdn/forbidden")
    } else {
        format!("http://{host}/cdn/media")
    };
    Json(serde_json::json!({
        "ok": true,
        "id": id,
        "title": "Test Track",
        "artist": "Test Artist",
        "duration": 180,
        "thumbnail": "https://i.ytimg.com/vi/NJAv_7lHUIU/hqdefault.jpg",
        "best_audio": {
            "itag": 251,
            "quality": "160kbps Opus",
            "codec": "opus",
            "bitrate": 160000,
            "mime": "audio/webm",
            "size": 1100000,
            "proxy_url": format!("http://{host}/api/stream/{id}?itag=251"),
            "url": cdn
        },
        "best_m4a": null,
        "audio_streams": [],
        "stream": {
            "audio": format!("http://{host}/api/stream/{id}?type=audio"),
            "video": format!("http://{host}/api/stream/{id}?type=video"),
            "dash": format!("http://{host}/api/dash/{id}.mpd")
        },
        "cached": false,
        "ms": 12,
        "best_video": {
            "itag": 248,
            "quality": "1080p WebM",
            "resolution": "1920x1080",
            "fps": 30,
            "codec": "vp9",
            "has_audio": false,
            "bitrate": 2000000,
            "mime": "video/webm",
            "size": 1100000,
            "proxy_url": format!("http://{host}/api/stream/{id}?itag=248"),
            "url": cdn
        },
        "best_muxed": null,
        "video_streams": []
    }))
    .into_response()
}

async fn mock_search(headers: HeaderMap) -> Response {
    if let Err(r) = check_auth(&headers) {
        return r;
    }
    Json(serde_json::json!({
        "ok": true,
        "query": "espresso",
        "cached": true,
        "ms": 0,
        "results": [{
            "id": "kIft-LUHHVA",
            "title": "Espresso",
            "artist": "Sabrina Carpenter",
            "duration": "2:56",
            "thumbnail": "https://example.com/t.jpg",
            "resolve_url": "http://127.0.0.1/api/resolve?v=kIft-LUHHVA",
            "stream_url": "http://127.0.0.1/api/stream/kIft-LUHHVA?type=audio"
        }]
    }))
    .into_response()
}

async fn mock_stream_head(State(st): State<Arc<MockState>>, headers: HeaderMap) -> Response {
    if let Err(r) = check_auth(&headers) {
        return r;
    }
    mock_cdn_head(State(st)).await
}

async fn mock_stream(
    State(st): State<Arc<MockState>>,
    Path(_id): Path<String>,
    headers: HeaderMap,
) -> Response {
    if let Err(r) = check_auth(&headers) {
        return r;
    }
    mock_cdn(State(st), headers).await
}

async fn mock_cdn_head(State(st): State<Arc<MockState>>) -> Response {
    Response::builder()
        .status(200)
        .header(header::CONTENT_LENGTH, st.payload.len().to_string())
        .header(header::ACCEPT_RANGES, "bytes")
        .body(Body::empty())
        .unwrap()
}

async fn mock_cdn(State(st): State<Arc<MockState>>, headers: HeaderMap) -> Response {
    let total = st.payload.len();
    if let Some(rng) = headers.get(header::RANGE).and_then(|v| v.to_str().ok()) {
        st.range_calls.fetch_add(1, Ordering::Relaxed);
        let parts: Vec<&str> = rng.trim_start_matches("bytes=").split('-').collect();
        let s: usize = parts[0].parse().unwrap();
        let e: usize = if parts.get(1).is_none_or(|p| p.is_empty()) {
            total - 1
        } else {
            parts[1].parse::<usize>().unwrap().min(total - 1)
        };
        let slice = st.payload[s..=e].to_vec();
        return Response::builder()
            .status(StatusCode::PARTIAL_CONTENT)
            .header(header::CONTENT_RANGE, format!("bytes {s}-{e}/{total}"))
            .header(header::CONTENT_LENGTH, slice.len().to_string())
            .body(Body::from(slice))
            .unwrap();
    }
    Response::builder()
        .status(200)
        .header(header::CONTENT_LENGTH, total.to_string())
        .body(Body::from(st.payload.clone()))
        .unwrap()
}

#[tokio::test]
async fn client_auth_quota_search_resolve_and_rate_limit_errors() {
    let (base, _) = spawn_mock_server().await;

    let bad = VeloxClient::with_config(VeloxConfig::new("vx_live_wrong_key").with_base_url(&base))
        .unwrap();
    let err = bad.quota().await.unwrap_err();
    assert!(matches!(err, VeloxError::InvalidApiKey(_)));

    let client = VeloxClient::with_config(
        VeloxConfig::new("vx_live_valid_test_token_123456").with_base_url(&base),
    )
    .unwrap();
    let quota = client.quota().await.unwrap();
    assert_eq!(quota.key_cache.as_deref(), Some("ram-hit"));

    let sr = client.search("espresso", 5, false).await.unwrap();
    assert_eq!(sr.results[0].id, "kIft-LUHHVA");

    let res = client.resolve("NJAv_7lHUIU").await.unwrap();
    assert_eq!(
        res.best_video.as_ref().unwrap().resolution.as_deref(),
        Some("1920x1080")
    );

    let rl_err = client.resolve("rate_limit_me").await.unwrap_err();
    assert!(matches!(
        rl_err,
        VeloxError::RateLimited {
            retry_after_sec: 3,
            ..
        }
    ));
}

#[tokio::test]
async fn parallel_range_downloader_writes_exact_bytes_to_disk_and_memory() {
    let (base, state) = spawn_mock_server().await;
    let client = VeloxClient::with_config(
        VeloxConfig::new("vx_live_valid_test_token_123456")
            .with_base_url(&base)
            .with_workers(6)
            .with_chunk_size_bytes(262_144),
    )
    .unwrap();

    let out_file = std::env::temp_dir().join("velox_parallel_test.bin");
    let _ = tokio::fs::remove_file(&out_file).await;

    let progress_hits = Arc::new(AtomicUsize::new(0));
    let p_clone = Arc::clone(&progress_hits);
    let report = client
        .download_audio(
            "NJAv_7lHUIU",
            &out_file,
            DownloadOptions {
                workers: Some(6),
                chunk_size_bytes: Some(262_144),
                on_progress: Some(Arc::new(move |_| {
                    p_clone.fetch_add(1, Ordering::Relaxed);
                })),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    assert_eq!(report.bytes_written, state.payload.len() as u64);
    assert_eq!(report.workers_used, 6);
    assert!(progress_hits.load(Ordering::Relaxed) >= 5);
    assert!(state.range_calls.load(Ordering::Relaxed) >= 5);

    let disk_bytes = tokio::fs::read(&out_file).await.unwrap();
    assert_eq!(disk_bytes, state.payload);
    let _ = tokio::fs::remove_file(&out_file).await;

    let mem_bytes = client
        .download_bytes(&format!("{base}/cdn/media"), Some(4), Some(262_144))
        .await
        .unwrap();
    assert_eq!(mem_bytes, state.payload);
}

#[tokio::test]
async fn download_falls_back_to_authenticated_proxy_on_403() {
    let (base, state) = spawn_mock_server().await;
    let client = VeloxClient::with_config(
        VeloxConfig::new("vx_live_valid_test_token_123456")
            .with_base_url(&base)
            .with_workers(4)
            .with_chunk_size_bytes(262_144),
    )
    .unwrap();

    let out_file = std::env::temp_dir().join("velox_proxy_fallback_test.bin");
    let _ = tokio::fs::remove_file(&out_file).await;

    let report = client
        .download_audio("FORBIDDEN_DIRECT", &out_file, DownloadOptions::default())
        .await
        .unwrap();

    assert_eq!(report.bytes_written, state.payload.len() as u64);
    assert_eq!(tokio::fs::read(&out_file).await.unwrap(), state.payload);
    let _ = tokio::fs::remove_file(&out_file).await;
}
