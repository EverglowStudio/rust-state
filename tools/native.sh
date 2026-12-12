#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
cargo build --locked -p search-demo -p state-bindgen
target/debug/state-bindgen generate --no-format --language swift --language kotlin \
  --out-dir target/generated target/debug/libsearch_demo.dylib
