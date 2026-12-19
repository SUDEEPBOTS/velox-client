use std::path::Path;
use std::time::{Duration, Instant};

use reqwest::header::{AUTHORIZATION, RETRY_AFTER};
use reqwest::Client;
use serde::de::DeserializeOwned;

use crate::downloader::{
    download_to_bytes_parallel, download_to_file_parallel, fetch_range_chunk, mux_video_and_audio,
};
use crate::error::VeloxError;
use crate::types::{
    DownloadOptions, DownloadReport, QuotaResponse, ResolveOptions, ResolveResponse,
    SearchResponse, VeloxConfig,
};

/// High-speed async HTTP/2 client for the Velox Media API (`https://velox.yukiapi.site`).
#[derive(Debug, Clone)]
pub struct VeloxClient {
    http: Client,
    config: VeloxConfig,
}

impl VeloxClient {
    /// Create a new client using the default endpoint (`https://velox.yukiapi.site`).
    pub fn new(api_key: impl Into<String>) -> Result<Self, VeloxError> {
        Self::with_config(VeloxConfig::new(api_key))
    }

    /// Create a client from explicit [`VeloxConfig`].
    pub fn with_config(config: VeloxConfig) -> Result<Self, VeloxError> {
        if config.api_key.trim().is_empty() {
            return Err(VeloxError::MissingApiKey);
        }
        let http = Client::builder()
            .pool_max_idle_per_host(32)
            .pool_idle_timeout(Duration::from_secs(90))
            .tcp_nodelay(true)
            .http2_adaptive_window(true)
            .connect_timeout(Duration::from_secs(6))
            .timeout(Duration::from_millis(config.timeout_ms))
            .build()?;

        Ok(Self { http, config })
    }

    pub fn config(&self) -> &VeloxConfig {
        &self.config
    }

    async fn get_json<T: DeserializeOwned>(&self, url: &str) -> Result<T, VeloxError> {
        let mut attempts = 0usize;
        loop {
            let resp = self
                .http
                .get(url)
                .header(AUTHORIZATION, format!("Bearer {}", self.config.api_key))
                .send()
                .await?;
            let status = resp.status();
            let retry_after_hdr = resp
                .headers()
                .get(RETRY_AFTER)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(1);
            let text = resp.text().await?;

            if status.is_success() {
                return Ok(serde_json::from_str::<T>(&text)?);
            }

            let val: serde_json::Value = serde_json::from_str(&text).unwrap_or_default();
            let code = val
                .get("code")
                .and_then(|v| v.as_str())
                .unwrap_or("API_ERROR")
                .to_string();
            let message = val
                .get("error")
                .or_else(|| val.get("detail"))
                .and_then(|v| v.as_str())
                .unwrap_or(&text)
                .to_string();

            if status == reqwest::StatusCode::UNAUTHORIZED {
                return Err(VeloxError::MissingApiKey);
            }
            if status == reqwest::StatusCode::FORBIDDEN && code == "INVALID_API_KEY" {
                return Err(VeloxError::InvalidApiKey(message));
            }
            if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
                let bucket = val
                    .get("bucket")
                    .and_then(|v| v.as_str())
                    .unwrap_or("rate_limit")
                    .to_string();
                let retry_sec = val
                    .get("retry_after")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(retry_after_hdr)
                    .min(60);
                if self.config.retry_on_429 && attempts < self.config.max_429_retries {
                    attempts += 1;
                    tokio::time::sleep(Duration::from_secs(retry_sec.max(1))).await;
                    continue;
                }
                return Err(VeloxError::RateLimited {
                    bucket,
                    retry_after_sec: retry_sec,
                    message,
                });
            }

            return Err(VeloxError::Api {
                status: status.as_u16(),
                code,
                message,
            });
        }
    }

    fn looks_like_id_or_url(input: &str) -> bool {
        let s = input.trim();
        let is_id = s.len() == 11
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-');
        is_id || s.starts_with("http://") || s.starts_with("https://")
    }

    /// Resolve a YouTube URL, 11-char video ID, or song search query.
    pub async fn resolve(&self, input: &str) -> Result<ResolveResponse, VeloxError> {
        self.resolve_with_options(input, ResolveOptions::default())
            .await
    }

    /// Resolve with explicit cache, region (`gl`), and format options.
    pub async fn resolve_with_options(
        &self,
        input: &str,
        opts: ResolveOptions,
    ) -> Result<ResolveResponse, VeloxError> {
        let param = if Self::looks_like_id_or_url(input) {
            "v"
        } else {
            "q"
        };
        let mut url = format!(
            "{}/api/resolve?{param}={}",
            self.config.base_url,
            urlencoding::encode(input.trim())
        );
        if opts.nocache {
            url.push_str("&nocache=1");
        }
        if let Some(gl) = opts.gl.as_deref().or(self.config.default_gl.as_deref()) {
            url.push_str("&gl=");
            url.push_str(&urlencoding::encode(gl));
        }
        if opts.include_all {
            url.push_str("&all=1");
        }
        self.get_json(&url).await
    }

    /// Search tracks on YouTube Music.
    pub async fn search(
        &self,
        query: &str,
        limit: usize,
        nocache: bool,
    ) -> Result<SearchResponse, VeloxError> {
        let mut url = format!(
            "{}/api/search?q={}&limit={}",
            self.config.base_url,
            urlencoding::encode(query.trim()),
            limit.clamp(1, 25)
        );
        if nocache {
            url.push_str("&nocache=1");
        }
        self.get_json(&url).await
    }

    /// Inspect remaining quota and rate-limit policy for the configured API key.
    pub async fn quota(&self) -> Result<QuotaResponse, VeloxError> {
        let url = format!("{}/api/quota", self.config.base_url);
        self.get_json(&url).await
    }

    /// Fetch the MPEG-DASH `.mpd` manifest XML for adaptive video+audio players.
    pub async fn dash_manifest(
        &self,
        video_id: &str,
        gl: Option<&str>,
    ) -> Result<String, VeloxError> {
        let mut url = format!(
            "{}/api/dash/{}.mpd",
            self.config.base_url,
            urlencoding::encode(video_id.trim())
        );
        if let Some(g) = gl.or(self.config.default_gl.as_deref()) {
            url.push_str("?gl=");
            url.push_str(&urlencoding::encode(g));
        }
        let resp = self
            .http
            .get(&url)
            .header(AUTHORIZATION, format!("Bearer {}", self.config.api_key))
            .send()
            .await?;
        if !resp.status().is_success() {
            let status = resp.status().as_u16();
            let msg = resp.text().await.unwrap_or_default();
            return Err(VeloxError::Api {
                status,
                code: "DASH_ERROR".into(),
                message: msg,
            });
        }
        Ok(resp.text().await?)
    }

    /// Download just the first `bytes_len` bytes of a stream URL (useful for instant playback probing).
    pub async fn first_chunk(&self, url: &str, bytes_len: u64) -> Result<Vec<u8>, VeloxError> {
        let auth = url
            .starts_with(&self.config.base_url)
            .then_some(self.config.api_key.as_str());
        let (bytes, _) =
            fetch_range_chunk(&self.http, url, 0, bytes_len.saturating_sub(1), auth).await?;
        Ok(bytes)
    }

    async fn download_stream_file(
        &self,
        direct_url: &str,
        proxy_url: &str,
        output_path: &Path,
        workers: usize,
        chunk_sz: usize,
        use_proxy: bool,
        on_progress: Option<crate::types::ProgressCallback>,
    ) -> Result<DownloadReport, VeloxError> {
        if use_proxy {
            return download_to_file_parallel(
                &self.http,
                proxy_url,
                output_path,
                workers,
                chunk_sz,
                Some(self.config.api_key.as_str()),
                on_progress,
            )
            .await;
        }
        match download_to_file_parallel(
            &self.http,
            direct_url,
            output_path,
            workers,
            chunk_sz,
            None,
            on_progress.clone(),
        )
        .await
        {
            Ok(report) => Ok(report),
            Err(VeloxError::DownloadFailed(ref msg))
                if !proxy_url.is_empty()
                    && proxy_url != direct_url
                    && (msg.contains("HTTP 401")
                        || msg.contains("HTTP 403")
                        || msg.contains("HTTP 410")) =>
            {
                download_to_file_parallel(
                    &self.http,
                    proxy_url,
                    output_path,
                    workers,
                    chunk_sz,
                    Some(self.config.api_key.as_str()),
                    on_progress,
                )
                .await
            }
            Err(e) => Err(e),
        }
    }

    /// Resolve (if given a query/ID) and download the best audio stream in parallel chunks to `output_path`.
    pub async fn download_audio(
        &self,
        input: &str,
        output_path: impl AsRef<Path>,
        opts: DownloadOptions,
    ) -> Result<DownloadReport, VeloxError> {
        let resolved = self.resolve(input).await?;
        let audio = resolved
            .best_audio
            .ok_or_else(|| VeloxError::StreamUnavailable("no best_audio stream".into()))?;
        self.download_stream_file(
            &audio.url,
            &audio.proxy_url,
            output_path.as_ref(),
            opts.workers.unwrap_or(self.config.workers),
            opts.chunk_size_bytes
                .unwrap_or(self.config.chunk_size_bytes),
            opts.use_proxy,
            opts.on_progress,
        )
        .await
    }

    /// Resolve and download the highest-resolution video (or muxed fallback) in parallel chunks.
    pub async fn download_video(
        &self,
        input: &str,
        output_path: impl AsRef<Path>,
        opts: DownloadOptions,
    ) -> Result<DownloadReport, VeloxError> {
        let resolved = self.resolve(input).await?;
        let video = resolved
            .best_video
            .or(resolved.best_muxed)
            .ok_or_else(|| VeloxError::StreamUnavailable("no best_video stream".into()))?;
        self.download_stream_file(
            &video.url,
            &video.proxy_url,
            output_path.as_ref(),
            opts.workers.unwrap_or(self.config.workers),
            opts.chunk_size_bytes
                .unwrap_or(self.config.chunk_size_bytes),
            opts.use_proxy,
            opts.on_progress,
        )
        .await
    }

    /// Download a raw URL directly into memory using multi-worker parallel Range requests.
    pub async fn download_bytes(
        &self,
        url: &str,
        workers: Option<usize>,
        chunk_size_bytes: Option<usize>,
    ) -> Result<Vec<u8>, VeloxError> {
        let auth = url
            .starts_with(&self.config.base_url)
            .then_some(self.config.api_key.as_str());
        download_to_bytes_parallel(
            &self.http,
            url,
            workers.unwrap_or(self.config.workers),
            chunk_size_bytes.unwrap_or(self.config.chunk_size_bytes),
            auth,
        )
        .await
    }

    /// Download highest-quality DASH video + best audio **concurrently in parallel** and mux via `ffmpeg`.
    pub async fn download_hd_muxed(
        &self,
        input: &str,
        output_path: impl AsRef<Path>,
        opts: DownloadOptions,
        ffmpeg_bin: Option<&str>,
    ) -> Result<DownloadReport, VeloxError> {
        let started = Instant::now();
        let resolved = self.resolve(input).await?;
        let video = resolved
            .best_video
            .ok_or_else(|| VeloxError::StreamUnavailable("no video stream".into()))?;
        let audio = resolved
            .best_audio
            .ok_or_else(|| VeloxError::StreamUnavailable("no audio stream".into()))?;

        let out_ref = output_path.as_ref();
        let workers = opts.workers.unwrap_or(self.config.workers);
        let chunk_sz = opts
            .chunk_size_bytes
            .unwrap_or(self.config.chunk_size_bytes);

        if video.has_audio {
            return self
                .download_stream_file(
                    &video.url,
                    &video.proxy_url,
                    out_ref,
                    workers,
                    chunk_sz,
                    opts.use_proxy,
                    opts.on_progress,
                )
                .await;
        }

        let tmp_dir = std::env::temp_dir();
        let stamp = started.elapsed().as_nanos();
        let tmp_vid = tmp_dir.join(format!("velox_{}_{}.vid", resolved.id, stamp));
        let tmp_aud = tmp_dir.join(format!("velox_{}_{}.aud", resolved.id, stamp));

        let (v_rep, a_rep) = tokio::try_join!(
            self.download_stream_file(
                &video.url,
                &video.proxy_url,
                &tmp_vid,
                workers,
                chunk_sz,
                opts.use_proxy,
                None,
            ),
            self.download_stream_file(
                &audio.url,
                &audio.proxy_url,
                &tmp_aud,
                workers,
                chunk_sz,
                opts.use_proxy,
                None,
            ),
        )?;

        let mux_res = mux_video_and_audio(&tmp_vid, &tmp_aud, out_ref, ffmpeg_bin).await;
        let _ = tokio::fs::remove_file(&tmp_vid).await;
        let _ = tokio::fs::remove_file(&tmp_aud).await;
        mux_res?;

        Ok(DownloadReport {
            bytes_written: v_rep.bytes_written + a_rep.bytes_written,
            workers_used: workers,
            elapsed_ms: started.elapsed().as_millis() as u64,
            output_path: Some(out_ref.display().to_string()),
        })
    }
}
