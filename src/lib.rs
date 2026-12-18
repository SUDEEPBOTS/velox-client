//! Official async Rust SDK and parallel multi-worker Range downloader for the
//! Velox Media API (`https://velox.yukiapi.site`).

pub mod client;
pub mod downloader;
pub mod error;
pub mod types;

pub use client::VeloxClient;
pub use error::VeloxError;
pub use types::{
    AudioStream, DownloadOptions, DownloadProgress, DownloadReport, QuotaResponse, ResolveOptions,
    ResolveResponse, SearchResponse, SearchTrack, StreamEndpoints, VeloxConfig, VideoStream,
};
