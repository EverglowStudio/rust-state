#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
cli=$(tools/build-bindgen.sh)
"$cli" generate --manifest-path demo/Cargo.toml \
  --no-format --language swift --language kotlin \
  --out-dir target/generated target/debug/libsearch_demo.dylib
