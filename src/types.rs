use serde::{Deserialize, Serialize};
use std::sync::Arc;

pub const DEFAULT_BASE_URL: &str = "https://velox.yukiapi.site";
pub const DEFAULT_CHUNK_BYTES: usize = 4 * 1024 * 1024;
pub const DEFAULT_WORKERS: usize = 6;

/// Client configuration for [`crate::VeloxClient`].
#[derive(Debug, Clone)]
pub struct VeloxConfig {
    pub base_url: String,
    pub api_key: String,
    pub timeout_ms: u64,
    pub workers: usize,
    pub chunk_size_bytes: usize,
    pub retry_on_429: bool,
    pub max_429_retries: usize,
    pub default_gl: Option<String>,
}

impl VeloxConfig {
    pub fn new(api_key: impl Into<String>) -> Self {
        Self {
            base_url: DEFAULT_BASE_URL.to_string(),
            api_key: api_key.into(),
            timeout_ms: 25_000,
            workers: DEFAULT_WORKERS,
            chunk_size_bytes: DEFAULT_CHUNK_BYTES,
            retry_on_429: false,
            max_429_retries: 2,
            default_gl: None,
        }
    }

    pub fn with_base_url(mut self, base_url: impl Into<String>) -> Self {
        self.base_url = base_url.into().trim_end_matches('/').to_string();
        self
    }

    pub fn with_workers(mut self, workers: usize) -> Self {
        self.workers = workers.clamp(1, 16);
        self
    }

    pub fn with_chunk_size_bytes(mut self, bytes: usize) -> Self {
        self.chunk_size_bytes = bytes.max(262_144);
        self
    }

    pub fn with_retry_on_429(mut self, enabled: bool) -> Self {
        self.retry_on_429 = enabled;
        self
    }

    pub fn with_country(mut self, gl: impl Into<String>) -> Self {
        self.default_gl = Some(gl.into());
        self
    }
}

#[derive(Debug, Clone, Default)]
pub struct ResolveOptions {
    pub nocache: bool,
    pub gl: Option<String>,
    pub include_all: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AudioStream {
    pub itag: i64,
    pub quality: String,
    #[serde(default)]
    pub codec: Option<String>,
    pub bitrate: u64,
    pub mime: String,
    #[serde(default)]
    pub size: Option<u64>,
    pub proxy_url: String,
    pub url: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VideoStream {
    pub itag: i64,
    pub quality: String,
    #[serde(default)]
    pub resolution: Option<String>,
    #[serde(default)]
    pub fps: Option<u64>,
    #[serde(default)]
    pub codec: Option<String>,
    #[serde(default)]
    pub has_audio: bool,
    pub bitrate: u64,
    pub mime: String,
    #[serde(default)]
    pub size: Option<u64>,
    pub proxy_url: String,
    pub url: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamEndpoints {
    pub audio: String,
    pub video: String,
    pub dash: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResolveResponse {
    pub ok: bool,
    pub id: String,
    pub title: String,
    pub artist: String,
    pub duration: u64,
    pub thumbnail: String,
    pub best_audio: Option<AudioStream>,
    pub best_m4a: Option<AudioStream>,
    pub audio_streams: Vec<AudioStream>,
    pub stream: StreamEndpoints,
    pub cached: bool,
    pub ms: u64,
    pub best_video: Option<VideoStream>,
    pub best_muxed: Option<VideoStream>,
    pub video_streams: Vec<VideoStream>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SearchTrack {
    pub id: String,
    pub title: String,
    pub artist: String,
    #[serde(default)]
    pub duration: Option<String>,
    #[serde(default)]
    pub thumbnail: Option<String>,
    pub resolve_url: String,
    pub stream_url: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SearchResponse {
    pub ok: bool,
    pub query: String,
    pub cached: bool,
    pub ms: u64,
    pub results: Vec<SearchTrack>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuotaResponse {
    pub ok: bool,
    #[serde(default)]
    pub prefix: Option<String>,
    #[serde(default)]
    pub label: Option<String>,
    #[serde(default)]
    pub tier: Option<String>,
    #[serde(default)]
    pub rpm_limit: Option<u64>,
    #[serde(default)]
    pub daily_limit: Option<u64>,
    #[serde(default)]
    pub request_count: Option<u64>,
    #[serde(default)]
    pub key_cache: Option<String>,
}

#[derive(Debug, Clone)]
pub struct DownloadProgress {
    pub downloaded_bytes: u64,
    pub total_bytes: u64,
    pub percent: f64,
    pub speed_bps: u64,
}

#[derive(Debug, Clone)]
pub struct DownloadReport {
    pub bytes_written: u64,
    pub workers_used: usize,
    pub elapsed_ms: u64,
    pub output_path: Option<String>,
}

pub type ProgressCallback = Arc<dyn Fn(DownloadProgress) + Send + Sync>;

#[derive(Clone, Default)]
pub struct DownloadOptions {
    pub workers: Option<usize>,
    pub chunk_size_bytes: Option<usize>,
    /// When true, streams through Velox stream proxy (`proxy_url`) instead of direct CDN `url`.
    pub use_proxy: bool,
    pub on_progress: Option<ProgressCallback>,
}
