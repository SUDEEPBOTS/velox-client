# velox-client

Ultra-fast async **Rust SDK** and **multi-worker parallel HTTP Range downloader** for the **Velox Media API** (`https://velox.yukiapi.site`).

## Features

- **Persistent HTTP/2 Connection Pooling (`reqwest` + `rustls` + `tokio`):** Reuses multiplexed TLS sockets with `TCP_NODELAY` and adaptive HTTP/2 flow-control windows.
- **Zero-Delay Edge Key Auth:** Sends `Authorization: Bearer vx_live_...` backed by Cloudflare D1 + Edge isolate RAM cache (`~25ms` edge hit).
- **Multi-Worker Parallel Range Engine:** Splits downloads into bounded chunks (default `6` parallel workers × `4 MB` chunks) and writes directly to file offsets (`pwrite`) — keeping memory usage bounded even for multi-gigabyte 4K streams.
- **Concurrent HD Audio+Video Muxing:** `download_hd_muxed()` downloads `best_video` (4K/1080p) and `best_audio` (Opus/M4A) **simultaneously** and muxes via `ffmpeg`.
- **MPEG-DASH Manifests:** Fetch adaptive `.mpd` manifests directly via `dash_manifest()`.
- **Typed Error Handling & Auto-Backoff:** Clean `VeloxError` enum covering `MissingApiKey`, `InvalidApiKey`, `RateLimited { bucket, retry_after_sec }`, and `DownloadFailed`.

## Installation

Add to your `Cargo.toml`:

```toml
[dependencies]
velox-client = { git = "https://github.com/SUDEEPBOTS/velox-client" }
tokio = { version = "1", features = ["full"] }
```

## Quick Start

```rust
use std::sync::Arc;
use velox_client::{DownloadOptions, VeloxClient};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let api_key = std::env::var("VELOX_API_KEY")?;
    let client = VeloxClient::new(api_key)?;

    // 1. Resolve song or YouTube URL (auto-routes India callers to Mumbai gcr=in)
    let track = client.resolve("espresso").await?;
    println!("{} — {} ({}s)", track.title, track.artist, track.duration);

    // 2. Parallel 6-worker download directly to disk
    let report = client
        .download_audio(
            &track.id,
            "./espresso.webm",
            DownloadOptions {
                workers: Some(6),
                on_progress: Some(Arc::new(|p| {
                    println!("{:.1}% ({} KB/s)", p.percent, p.speed_bps / 1024);
                })),
                ..Default::default()
            },
        )
        .await?;

    println!("Saved {} bytes in {}ms", report.bytes_written, report.elapsed_ms);
    Ok(())
}
```

## Check Quota

```rust
let quota = client.quota().await?;
println!("Tier: {:?}, Used: {:?}/{:?}", quota.tier, quota.request_count, quota.daily_limit);
```

## License

MIT
