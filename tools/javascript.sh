#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
tools/build-bindgen.sh
target/debug/uniffi-bindgen javascript build \
  --manifest-path "$PWD/demo/Cargo.toml" --out-dir "$PWD/ui/generated" \
  --library-path "$PWD/target/debug/libsearch_demo.dylib" \
  --napi-flavor electron --target-dir "$PWD/target" --wasm-target-dir "$PWD/target" \
  --wasm-bindgen-target web --metadata-no-deps --no-format
