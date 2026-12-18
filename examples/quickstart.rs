use std::sync::Arc;
use velox_client::{DownloadOptions, VeloxClient};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let api_key = std::env::var("VELOX_API_KEY").expect("Set VELOX_API_KEY=vx_live_...");
    let query = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "espresso".to_string());

    let client = VeloxClient::new(api_key)?;
    let info = client.resolve(&query).await?;
    println!(
        "Resolved: {} — {} ({}s)",
        info.title, info.artist, info.duration
    );
    if let Some(ref a) = info.best_audio {
        println!("Best Audio: {} ({} bytes)", a.quality, a.size.unwrap_or(0));
    }
    if let Some(ref v) = info.best_video {
        println!(
            "Best Video: {} ({})",
            v.quality,
            v.resolution.as_deref().unwrap_or("-")
        );
    }
    println!("DASH MPD: {}", info.stream.dash);

    let out = format!("/tmp/{}.webm", info.id);
    let report = client
        .download_audio(
            &info.id,
            &out,
            DownloadOptions {
                workers: Some(6),
                on_progress: Some(Arc::new(|p| {
                    eprintln!("progress: {:.1}% ({} KB/s)", p.percent, p.speed_bps / 1024);
                })),
                ..Default::default()
            },
        )
        .await?;

    println!(
        "Downloaded {} bytes in {}ms using {} workers -> {:?}",
        report.bytes_written, report.elapsed_ms, report.workers_used, report.output_path
    );
    Ok(())
}
