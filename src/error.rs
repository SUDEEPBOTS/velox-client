use thiserror::Error;

/// Typed errors returned by [`crate::VeloxClient`].
#[derive(Debug, Error)]
pub enum VeloxError {
    #[error("Missing API key (pass a valid vx_live_* key)")]
    MissingApiKey,

    #[error("Invalid or revoked API key: {0}")]
    InvalidApiKey(String),

    #[error("Rate limit exceeded ({bucket}); retry after {retry_after_sec}s: {message}")]
    RateLimited {
        bucket: String,
        retry_after_sec: u64,
        message: String,
    },

    #[error("API error HTTP {status} ({code}): {message}")]
    Api {
        status: u16,
        code: String,
        message: String,
    },

    #[error("Stream not available: {0}")]
    StreamUnavailable(String),

    #[error("Download failed: {0}")]
    DownloadFailed(String),

    #[error("HTTP/network error: {0}")]
    Network(#[from] reqwest::Error),

    #[error("JSON parse error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("Filesystem I/O error: {0}")]
    Io(#[from] std::io::Error),
}
