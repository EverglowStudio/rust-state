#!/usr/bin/env bash
# Build the CLI separately so cli-ohos does not enable N-API on the demo dylib.
set -euo pipefail
cd "$(dirname "$0")/.."
export CARGO_TARGET_DIR="$PWD/target"
cargo build --locked -p search-demo
cargo build --locked --manifest-path ../uniffi-rs/uniffi/Cargo.toml \
  --bin uniffi-bindgen --no-default-features --features cli-ohos
