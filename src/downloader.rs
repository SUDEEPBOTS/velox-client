use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use reqwest::header::{HeaderMap, AUTHORIZATION, CONTENT_LENGTH, CONTENT_RANGE, RANGE, USER_AGENT};
use reqwest::Client;
use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

use crate::error::VeloxError;
use crate::types::{DownloadProgress, DownloadReport, ProgressCallback};

const BROWSER_UA: &str =
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36";

fn parse_total_from_content_range(cr: &str) -> Option<u64> {
    let (_, total_part) = cr.rsplit_once('/')?;
    total_part.trim().parse::<u64>().ok().filter(|&n| n > 0)
}

fn parse_clen_from_url(url: &str) -> Option<u64> {
    let query = url.split_once('?')?.1;
    for pair in query.split('&') {
        if let Some(val) = pair.strip_prefix("clen=") {
            if let Ok(len) = val.parse::<u64>() {
                if len > 0 {
                    return Some(len);
                }
            }
        }
    }
    None
}

fn effective_chunk_size(total: u64, requested_chunk: usize, workers: usize) -> u64 {
    let req = requested_chunk.max(262_144) as u64;
    if workers <= 1 || total < 524_288 {
        return req;
    }
    // Scale chunk size up for large video files (>16 MB) so a 250 MB 1080p stream
    // doesn't fire ~500 tiny 512 KB Range requests (caps at 4 MB per chunk).
    let scaled = if total > 16 * 1024 * 1024 {
        let target_chunks = (workers as u64) * 8;
        total.div_ceil(target_chunks).clamp(req, 4 * 1024 * 1024)
    } else {
        req
    };
    let split = (total / workers as u64).max(262_144);
    scaled.min(split).max(262_144)
}

pub async fn probe_content_length(
    http: &Client,
    url: &str,
    auth_bearer: Option<&str>,
) -> Option<u64> {
    if let Some(clen) = parse_clen_from_url(url) {
        return Some(clen);
    }
    let mut head_req = http.head(url).header(USER_AGENT, BROWSER_UA);
    if let Some(tok) = auth_bearer {
        head_req = head_req.header(AUTHORIZATION, format!("Bearer {tok}"));
    }
    if let Ok(resp) = head_req.send().await {
        if resp.status().is_success() {
            if let Some(len) = resp
                .headers()
                .get(CONTENT_LENGTH)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.parse::<u64>().ok())
                .filter(|&n| n > 0)
            {
                return Some(len);
            }
        }
    }

    let mut range_req = http
        .get(url)
        .header(USER_AGENT, BROWSER_UA)
        .header(RANGE, "bytes=0-0");
    if let Some(tok) = auth_bearer {
        range_req = range_req.header(AUTHORIZATION, format!("Bearer {tok}"));
    }
    if let Ok(resp) = range_req.send().await {
        if let Some(cr) = resp
            .headers()
            .get(CONTENT_RANGE)
            .and_then(|v| v.to_str().ok())
        {
            if let Some(total) = parse_total_from_content_range(cr) {
                return Some(total);
            }
        }
        if let Some(len) = resp
            .headers()
            .get(CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<u64>().ok())
            .filter(|&n| n > 1)
        {
            return Some(len);
        }
    }
    None
}

async fn fetch_range_with_retry(
    http: &Client,
    url: &str,
    start: u64,
    end: u64,
    auth_bearer: Option<&str>,
) -> Result<Vec<u8>, VeloxError> {
    let range_hdr = format!("bytes={start}-{end}");
    let mut last_err = String::new();
    for attempt in 1..=3usize {
        let mut req = http
            .get(url)
            .header(USER_AGENT, BROWSER_UA)
            .header(RANGE, &range_hdr);
        if let Some(tok) = auth_bearer {
            req = req.header(AUTHORIZATION, format!("Bearer {tok}"));
        }
        match req.send().await {
            Ok(resp) => {
                let status = resp.status();
                if status.is_success() || status == reqwest::StatusCode::PARTIAL_CONTENT {
                    match resp.bytes().await {
                        Ok(bytes) => return Ok(bytes.to_vec()),
                        Err(e) => last_err = e.to_string(),
                    }
                } else {
                    last_err = format!("HTTP {status}");
                    // 403/404/410 fail immediately so client.rs switches to proxy_url;
                    // allow one retry on transient 401 before failing over.
                    if matches!(status.as_u16(), 403 | 404 | 410)
                        || (status.as_u16() == 401 && attempt >= 2)
                    {
                        return Err(VeloxError::DownloadFailed(format!(
                            "chunk {start}-{end} failed: {last_err}"
                        )));
                    }
                }
            }
            Err(e) => last_err = e.to_string(),
        }
        if attempt < 3 {
            tokio::time::sleep(Duration::from_millis((350 * attempt) as u64)).await;
        }
    }
    Err(VeloxError::DownloadFailed(format!(
        "chunk {start}-{end} failed after 3 attempts: {last_err}"
    )))
}

fn emit_progress(cb: Option<&ProgressCallback>, downloaded: u64, total: u64, started: Instant) {
    if let Some(f) = cb {
        let elapsed_secs = started.elapsed().as_secs_f64().max(0.001);
        let speed_bps = (downloaded as f64 / elapsed_secs) as u64;
        let percent = if total > 0 {
            ((downloaded as f64 / total as f64) * 100.0).min(100.0)
        } else {
            0.0
        };
        f(DownloadProgress {
            downloaded_bytes: downloaded,
            total_bytes: total,
            percent,
            speed_bps,
        });
    }
}

#[cfg(unix)]
fn write_at_offset(file: &std::fs::File, offset: u64, data: &[u8]) -> Result<(), std::io::Error> {
    use std::os::unix::fs::FileExt;
    file.write_all_at(data, offset)
}

#[cfg(not(unix))]
fn write_at_offset(
    file: &std::sync::Mutex<std::fs::File>,
    offset: u64,
    data: &[u8],
) -> Result<(), std::io::Error> {
    use std::io::{Seek, SeekFrom, Write};
    let mut guard = file
        .lock()
        .map_err(|_| std::io::Error::other("file lock poisoned"))?;
    guard.seek(SeekFrom::Start(offset))?;
    guard.write_all(data)
}

/// Download `url` into `output_path` using multi-worker parallel HTTP Range requests with bounded RAM.
pub async fn download_to_file_parallel(
    http: &Client,
    url: &str,
    output_path: impl AsRef<Path>,
    workers: usize,
    chunk_size: usize,
    auth_bearer: Option<&str>,
    on_progress: Option<ProgressCallback>,
) -> Result<DownloadReport, VeloxError> {
    let out_path = output_path.as_ref();
    if let Some(parent) = out_path.parent() {
        if !parent.as_os_str().is_empty() {
            tokio::fs::create_dir_all(parent).await?;
        }
    }

    let started = Instant::now();
    let workers = workers.clamp(1, 16);
    let total_opt = probe_content_length(http, url, auth_bearer).await;
    let chunk_size = total_opt
        .map(|t| effective_chunk_size(t, chunk_size, workers))
        .unwrap_or_else(|| chunk_size.max(262_144) as u64);

    // Fallback single streaming pass for small or unknown-size responses
    if total_opt.is_none() || total_opt.is_some_and(|t| t <= chunk_size) || workers == 1 {
        let mut req = http.get(url).header(USER_AGENT, BROWSER_UA);
        if let Some(tok) = auth_bearer {
            req = req.header(AUTHORIZATION, format!("Bearer {tok}"));
        }
        let resp = req.send().await?;
        if !resp.status().is_success() {
            return Err(VeloxError::DownloadFailed(format!(
                "HTTP {} downloading {url}",
                resp.status()
            )));
        }
        let known_total = total_opt.or_else(|| {
            resp.headers()
                .get(CONTENT_LENGTH)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.parse::<u64>().ok())
        });
        let mut file = tokio::fs::File::create(out_path).await?;
        let mut stream = resp.bytes_stream();
        let mut downloaded = 0u64;
        while let Some(chunk) = stream.next().await {
            let data = chunk?;
            file.write_all(&data).await?;
            downloaded += data.len() as u64;
            emit_progress(
                on_progress.as_ref(),
                downloaded,
                known_total.unwrap_or(downloaded),
                started,
            );
        }
        file.flush().await?;
        return Ok(DownloadReport {
            bytes_written: downloaded,
            workers_used: 1,
            elapsed_ms: started.elapsed().as_millis() as u64,
            output_path: Some(out_path.display().to_string()),
        });
    }

    let total = total_opt.unwrap();
    let std_file = std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(out_path)?;
    std_file.set_len(total)?;
    #[cfg(unix)]
    let file_handle = Arc::new(std_file);
    #[cfg(not(unix))]
    let file_handle = Arc::new(std::sync::Mutex::new(std_file));

    let sem = Arc::new(Semaphore::new(workers));
    let downloaded = Arc::new(AtomicU64::new(0));
    let mut set = JoinSet::new();

    let mut start = 0u64;
    while start < total {
        let end = (start + chunk_size - 1).min(total - 1);
        let permit = Arc::clone(&sem)
            .acquire_owned()
            .await
            .map_err(|_| VeloxError::DownloadFailed("worker semaphore closed".into()))?;
        let c_http = http.clone();
        let c_url = url.to_string();
        let c_auth = auth_bearer.map(str::to_string);
        let c_file = Arc::clone(&file_handle);
        let c_dl = Arc::clone(&downloaded);
        let c_cb = on_progress.clone();

        set.spawn(async move {
            let _permit = permit;
            let bytes =
                fetch_range_with_retry(&c_http, &c_url, start, end, c_auth.as_deref()).await?;
            let len = bytes.len() as u64;
            let w_file = Arc::clone(&c_file);
            tokio::task::spawn_blocking(move || write_at_offset(&w_file, start, &bytes))
                .await
                .map_err(|e| VeloxError::DownloadFailed(e.to_string()))??;

            let total_so_far = c_dl.fetch_add(len, Ordering::Relaxed) + len;
            emit_progress(c_cb.as_ref(), total_so_far, total, started);
            Ok::<(), VeloxError>(())
        });
        start = end + 1;
    }

    while let Some(res) = set.join_next().await {
        match res {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                set.abort_all();
                let _ = tokio::fs::remove_file(out_path).await;
                return Err(err);
            }
            Err(join_err) => {
                set.abort_all();
                let _ = tokio::fs::remove_file(out_path).await;
                return Err(VeloxError::DownloadFailed(join_err.to_string()));
            }
        }
    }

    Ok(DownloadReport {
        bytes_written: downloaded.load(Ordering::Relaxed),
        workers_used: workers,
        elapsed_ms: started.elapsed().as_millis() as u64,
        output_path: Some(out_path.display().to_string()),
    })
}

/// Download `url` into memory using multi-worker parallel HTTP Range requests.
pub async fn download_to_bytes_parallel(
    http: &Client,
    url: &str,
    workers: usize,
    chunk_size: usize,
    auth_bearer: Option<&str>,
) -> Result<Vec<u8>, VeloxError> {
    let workers = workers.clamp(1, 16);
    let total_opt = probe_content_length(http, url, auth_bearer).await;
    let chunk_size = total_opt
        .map(|t| effective_chunk_size(t, chunk_size, workers))
        .unwrap_or_else(|| chunk_size.max(262_144) as u64);

    if total_opt.is_none() || total_opt.is_some_and(|t| t <= chunk_size) || workers == 1 {
        let mut req = http.get(url).header(USER_AGENT, BROWSER_UA);
        if let Some(tok) = auth_bearer {
            req = req.header(AUTHORIZATION, format!("Bearer {tok}"));
        }
        let resp = req.send().await?;
        if !resp.status().is_success() {
            return Err(VeloxError::DownloadFailed(format!(
                "HTTP {}",
                resp.status()
            )));
        }
        return Ok(resp.bytes().await?.to_vec());
    }

    let total = total_opt.unwrap() as usize;
    let mut out = vec![0u8; total];
    let sem = Arc::new(Semaphore::new(workers));
    let mut set = JoinSet::new();

    let mut idx = 0usize;
    let mut start = 0u64;
    while start < total as u64 {
        let end = (start + chunk_size - 1).min(total as u64 - 1);
        let permit = Arc::clone(&sem)
            .acquire_owned()
            .await
            .map_err(|_| VeloxError::DownloadFailed("worker semaphore closed".into()))?;
        let c_http = http.clone();
        let c_url = url.to_string();
        let c_auth = auth_bearer.map(str::to_string);
        let chunk_idx = idx;
        set.spawn(async move {
            let _permit = permit;
            let bytes =
                fetch_range_with_retry(&c_http, &c_url, start, end, c_auth.as_deref()).await?;
            Ok::<(usize, u64, Vec<u8>), VeloxError>((chunk_idx, start, bytes))
        });
        idx += 1;
        start = end + 1;
    }

    while let Some(res) = set.join_next().await {
        let (_idx, offset, bytes) =
            res.map_err(|e| VeloxError::DownloadFailed(e.to_string()))??;
        let off = offset as usize;
        let end = (off + bytes.len()).min(out.len());
        out[off..end].copy_from_slice(&bytes[..end - off]);
    }
    Ok(out)
}

pub async fn fetch_range_chunk(
    http: &Client,
    url: &str,
    start: u64,
    end: u64,
    auth_bearer: Option<&str>,
) -> Result<(Vec<u8>, HeaderMap), VeloxError> {
    let mut req = http
        .get(url)
        .header(USER_AGENT, BROWSER_UA)
        .header(RANGE, format!("bytes={start}-{end}"));
    if let Some(tok) = auth_bearer {
        req = req.header(AUTHORIZATION, format!("Bearer {tok}"));
    }
    let resp = req.send().await?;
    if !resp.status().is_success() && resp.status() != reqwest::StatusCode::PARTIAL_CONTENT {
        return Err(VeloxError::DownloadFailed(format!(
            "HTTP {}",
            resp.status()
        )));
    }
    let hdrs = resp.headers().clone();
    let bytes = resp.bytes().await?.to_vec();
    Ok((bytes, hdrs))
}

pub async fn mux_video_and_audio(
    video_path: &Path,
    audio_path: &Path,
    output_path: &Path,
    ffmpeg_bin: Option<&str>,
) -> Result<(), VeloxError> {
    let bin = ffmpeg_bin.unwrap_or("ffmpeg");
    let status = Command::new(bin)
        .arg("-y")
        .arg("-i")
        .arg(video_path)
        .arg("-i")
        .arg(audio_path)
        .arg("-c")
        .arg("copy")
        .arg(output_path)
        .output()
        .await?;

    if !status.status.success() {
        let stderr = String::from_utf8_lossy(&status.stderr);
        return Err(VeloxError::DownloadFailed(format!(
            "ffmpeg mux failed ({}): {}",
            status.status,
            stderr.trim()
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_clen_and_scales_chunk_size_for_parallel_audio() {
        let u = "https://rr1---sn-a5mlrnll.googlevideo.com/videoplayback?itag=251&clen=3507879&dur=185.3";
        assert_eq!(parse_clen_from_url(u), Some(3_507_879));
        assert_eq!(parse_clen_from_url("https://example.com/a.webm"), None);

        // Even if caller passes 4 MB chunk_size, 3.5 MB audio splits across parallel workers (~438 KB chunks).
        let eff = effective_chunk_size(3_507_879, 4 * 1024 * 1024, 8);
        assert!(eff <= 524_288);
        assert!(eff >= 262_144);

        // Large 250 MB video scales up toward 4 MB chunks instead of firing ~500 tiny 512 KB requests.
        let vid_eff = effective_chunk_size(250 * 1024 * 1024, 512 * 1024, 8);
        assert!(vid_eff >= 3 * 1024 * 1024 && vid_eff <= 4 * 1024 * 1024);
    }
}
