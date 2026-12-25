#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
export CARGO_TARGET_DIR="$PWD/target"
consumer=consumers/autosave/Cargo.toml
demo=demo/Cargo.toml

for manifest in Cargo.toml "$consumer" "$demo"; do
  cargo fmt --manifest-path "$manifest" -- --check
done
cargo test --locked --offline --manifest-path "$consumer"
cargo run -q --locked --offline --manifest-path "$consumer" | grep -Fx 'save requested for revision 8 after 300 ms'

test "$(cargo tree --locked -e normal --depth 1 | wc -l)" -eq 1
cargo test --locked
cargo test --locked --no-default-features
cargo test --locked --features serde
cargo test --locked --no-default-features --features runtime-core
cargo test --locked --no-default-features --features runtime-core,runtime-events
cargo test --locked --no-default-features --features runtime-core,supervision
cargo test --locked --no-default-features --features runtime-core,host-bridge
cargo test --locked --no-default-features --features runtime-core-recording --test replay_env
cargo test --locked --no-default-features --features runtime-recording --test replay_env
cargo test --locked --features runtime
cargo test --locked --all-features
cargo +1.85.0 check --locked --all-targets --all-features --target-dir "$CARGO_TARGET_DIR/msrv"
cargo +1.85.0 check --locked --no-default-features --features runtime-core-recording --target-dir "$CARGO_TARGET_DIR/msrv"
node tools/qa-golden.mjs
for example in host_lease shared_request serial_write lagging_reader; do
  cargo run -q --locked --features runtime --example "$example"
done
cargo clippy --locked --all-targets --all-features -- -D warnings

cargo tree --locked --manifest-path "$demo" -e normal -i rust-runtime
cargo clippy --locked --manifest-path "$demo" --features qa --all-targets -- -D warnings
cargo test --locked --manifest-path "$demo" --features qa

dir=$(mktemp -d "$PWD/target/check.XXXXXXXX")
trap 'rm -rf "$dir"' EXIT
cargo run -q --locked --manifest-path "$demo" --features qa --example replay -- record "$dir/qa.rsta"
cargo run -q --locked --manifest-path "$demo" --features qa --example replay -- verify "$dir/qa.rsta" | grep -Fx 'replayed 7 steps, 44 rows'
cargo run -q --locked --manifest-path "$demo" --features qa --example replay -- inspect "$dir/qa.rsta" | grep -Fx 'verified 7 steps'
cargo run -q --locked --manifest-path "$demo" --example operation | grep -Fx 'verified 3 steps, 2 live metrics, 0 replay metrics'
