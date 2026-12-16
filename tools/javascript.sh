#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
cli=$(tools/build-bindgen.sh)
# The Node host also builds search-demo with a different set of features.
# Keep its unversioned rlib separate from the native test binary.
"$cli" javascript build \
  --manifest-path "$PWD/demo/Cargo.toml" --out-dir "$PWD/ui/generated" \
  --library-path "$PWD/target/debug/libsearch_demo.dylib" \
  --napi-flavor electron --target-dir "$PWD/target/js" --wasm-target-dir "$PWD/target/js" \
  --wasm-bindgen-target web --metadata-no-deps --no-format
