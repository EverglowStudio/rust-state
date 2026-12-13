#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
export CARGO_TARGET_DIR="$PWD/target"
cargo fmt -p rust-state -p search-demo -- --check
cargo fmt --manifest-path consumers/autosave/Cargo.toml -- --check
# The demo enables both features. Test the library separately before Cargo unifies them.
test "$(cargo tree --locked -p rust-state -e normal --depth 1 | wc -l)" -eq 1
cargo test --locked -p rust-state
cargo test --locked -p rust-state --features serde
cargo test --locked -p rust-state --features runtime
cargo tree --locked -p search-demo -e normal -i rust-runtime
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo test --locked --workspace --all-features
cargo test --locked --offline --manifest-path consumers/autosave/Cargo.toml
cargo run -q --locked --offline --manifest-path consumers/autosave/Cargo.toml
dir=$(mktemp -d "$PWD/target/check.XXXXXXXX")
trap 'rm -rf "$dir"' EXIT
cargo run -q --locked -p search-demo --example replay -- record "$dir/qa.json"
cargo run -q --locked -p search-demo --example replay -- verify "$dir/qa.json" | grep -Fx 'replayed 7 steps, 44 rows'
cargo run -q --locked -p search-demo --example replay -- inspect "$dir/qa.json" | grep -Fx 'verified 7 steps'
cargo run -q --locked -p search-demo --example operation | grep -Fx 'verified 3 steps, 2 live metrics, 0 replay metrics'
