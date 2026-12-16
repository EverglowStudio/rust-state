#!/usr/bin/env bash
# Keep cli-ohos and its N-API symbols out of the demo dylib.
set -euo pipefail
cd "$(dirname "$0")/.."
export CARGO_TARGET_DIR="$PWD/target"

cargo build --locked --manifest-path demo/Cargo.toml
resolved=$(cargo metadata --locked --format-version 1 --manifest-path demo/Cargo.toml | python3 -c '
import json, sys

graph = json.load(sys.stdin)
root = graph["resolve"]["root"]
demo = next(node for node in graph["resolve"]["nodes"] if node["id"] == root)
package_id, = {dep["pkg"] for dep in demo["deps"] if dep["name"] == "uniffi"}
package = next(pkg for pkg in graph["packages"] if pkg["id"] == package_id)
if not (package["source"] or "").startswith("git+"):
    sys.exit("The demo requires a Git checkout of UniFFI")
print(package["source"].rsplit("#", 1)[1])
print(package["manifest_path"])
')
# Cargo treats the CLI's own checkout as a path package. Key its output by
# the demo's locked revision so identical crate versions cannot reuse an old CLI.
revision=${resolved%%$'\n'*}
manifest=${resolved#*$'\n'}
[[ "$revision" =~ ^[0-9a-f]{40}$ ]]
target="$CARGO_TARGET_DIR/bindgen/$revision"
cargo build --locked --target-dir "$target" --manifest-path "$manifest" \
  --bin uniffi-bindgen --no-default-features --features cli-ohos
printf '%s\n' "$target/debug/uniffi-bindgen"
