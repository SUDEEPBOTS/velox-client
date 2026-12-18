# Contributing to velox-client

Thank you for your interest in contributing to `velox-client`!

## Development Setup

1. Install a recent stable Rust toolchain via [rustup](https://rustup.rs/).
2. Clone the repository:
   ```bash
   git clone https://github.com/SUDEEPBOTS/velox-client.git
   cd velox-client
   ```
3. Run the test suite:
   ```bash
   cargo test --all-targets
   ```

## Pull Request Guidelines

- Run `cargo fmt` and `cargo test --all-targets` before submitting a PR.
- Keep commits focused and descriptive.
- Add or update unit/integration tests for any new behavior or bug fixes.
- Do not include API keys, credentials, or generated media files in commits.
