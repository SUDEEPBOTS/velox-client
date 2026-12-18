# Changelog

All notable changes to `velox-client` will be documented in this file.

## [0.1.0] - 2026-12-18

### Added
- Initial release of `velox-client` async Rust SDK.
- `VeloxClient` with `search`, `resolve`, `resolve_with_options`, `quota`, `dash_manifest`, `first_chunk`, `download_audio`, `download_video`, `download_bytes`, and `download_hd_muxed`.
- Typed `VeloxError` handling for auth, rate limits, API errors, and I/O.
- Progress reporting via `DownloadOptions::on_progress` and `DownloadReport`.
- Automated test suite and quickstart example.
