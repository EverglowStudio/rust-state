#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
tools/build-bindgen.sh
target/debug/uniffi-bindgen generate --no-format --language swift --language kotlin \
  --out-dir target/generated target/debug/libsearch_demo.dylib
