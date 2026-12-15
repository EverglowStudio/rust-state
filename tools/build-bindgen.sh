#!/usr/bin/env bash
# Keep cli-ohos and its N-API symbols out of the demo dylib.
set -euo pipefail
cd "$(dirname "$0")/.."
export CARGO_TARGET_DIR="$PWD/target"

cargo build --locked --manifest-path demo/Cargo.toml
manifest=$(cargo metadata --locked --format-version 1 --manifest-path demo/Cargo.toml | python3 -c '
import json, sys

graph = json.load(sys.stdin)
root = graph["resolve"]["root"]
demo = next(node for node in graph["resolve"]["nodes"] if node["id"] == root)
package_id, = {dep["pkg"] for dep in demo["deps"] if dep["name"] == "uniffi"}
package = next(pkg for pkg in graph["packages"] if pkg["id"] == package_id)
if not (package["source"] or "").startswith("git+"):
    sys.exit("The demo requires a Git checkout of UniFFI")
print(package["manifest_path"])
')
cargo build --locked --manifest-path "$manifest" \
  --bin uniffi-bindgen --no-default-features --features cli-ohos
