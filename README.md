# velox-client

Official async Rust SDK for the **Velox API** ([velox.yukiapi.site](https://velox.yukiapi.site)).

## Features

- **Async Tokio Client:** Ergonomic, thread-safe `VeloxClient` built for bots, CLI tools, and backend services.
- **Track Search & Resolution:** Search tracks and resolve audio/video metadata and stream links in one call.
- **Media Downloads:** Download best audio, best video, DASH manifests, or muxed HD output with progress callbacks.
- **Quota & Usage Inspection:** Check plan limits, tier details, and remaining quota programmatically.
- **Typed Errors:** Structured `VeloxError` variants for authentication failures, rate limits, and network errors.

## Installation

Add `velox-client` to your `Cargo.toml`:

```toml
[dependencies]
velox-client = { git = "https://github.com/SUDEEPBOTS/velox-client" }
tokio = { version = "1", features = ["full"] }
```

## Quick Start

```rust
use velox_client::{DownloadOptions, VeloxClient};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let api_key = std::env::var("VELOX_API_KEY")?;
    let client = VeloxClient::new(api_key)?;

    // Resolve a query or video ID
    let track = client.resolve("espresso").await?;
    println!("{} — {} ({}s)", track.title, track.artist, track.duration);

    // Download best audio stream
    let report = client
        .download_audio(&track.id, "./espresso.webm", DownloadOptions::default())
        .await?;

    println!("Saved {} bytes in {}ms", report.bytes_written, report.elapsed_ms);
    Ok(())
}
```

## Search & Quota

```rust
let results = client.search("espresso", 5, false).await?;
for item in results.results {
    println!("{} ({}) — {}", item.title, item.duration, item.id);
}

let quota = client.quota().await?;
println!("Tier: {:?}, Used: {:?}/{:?}", quota.tier, quota.request_count, quota.daily_limit);
```

## Documentation

- [Contributing Guide](CONTRIBUTING.md)
- [Code of Conduct](CODE_OF_CONDUCT.md)
- [Security Policy](SECURITY.md)
- [Changelog](CHANGELOG.md)

## License

Licensed under the [MIT License](LICENSE).
