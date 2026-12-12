#!/usr/bin/env bash
# Build the matching CLI from Cargo's immutable git revision. Never patch Cargo's
# checkout, the consumer's fork or generated ArkTS. Only target/ is writable here.
set -euo pipefail
cd "$(dirname "$0")/.."
cargo build --locked -p search-demo
manifest=$(cargo metadata --locked --format-version 1 | python3 -c '
import json, sys
print(next(p["manifest_path"] for p in json.load(sys.stdin)["packages"] if p["name"] == "uniffi"))')
checkout=$(dirname "$(dirname "$manifest")")
revision=$(git -C "$checkout" rev-parse HEAD)
patch="$PWD/tools/patches/ark-stream-owner.patch"
source_dir="$PWD/target/bindgen-$revision-$(git hash-object "$patch")"
if [[ ! -f "$source_dir/.ready" ]]; then
  mkdir -p "$source_dir"
  git -C "$checkout" archive "$revision" | tar -x -C "$source_dir"
  (cd "$source_dir" && git apply --no-index "$patch")
  touch "$source_dir/.ready"
fi
cargo build --locked --manifest-path "$source_dir/uniffi/Cargo.toml" --target-dir "$PWD/target" \
  --bin uniffi-bindgen --no-default-features --features cli-ohos
