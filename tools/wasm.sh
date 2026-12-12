#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
cargo build --locked -p search-demo --target wasm32-unknown-unknown --release
"${WASM_BINDGEN:-wasm-bindgen}" --target web --out-dir ui/web/src/generated \
  target/wasm32-unknown-unknown/release/search_demo.wasm
