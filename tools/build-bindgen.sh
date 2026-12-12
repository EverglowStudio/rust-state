#!/usr/bin/env bash
# Build the CLI separately so cli-ohos does not enable N-API on the demo dylib.
set -euo pipefail
cd "$(dirname "$0")/.."
cargo build --locked -p search-demo
manifest=$(cargo metadata --locked --format-version 1 | python3 -c '
import json, sys
print(next(p["manifest_path"] for p in json.load(sys.stdin)["packages"] if p["name"] == "uniffi"))')
cargo build --locked --manifest-path "$manifest" --target-dir "$PWD/target" \
  --bin uniffi-bindgen --no-default-features --features cli-ohos
