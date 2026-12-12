#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
cargo fmt --all -- --check
cargo fmt --manifest-path consumers/autosave/Cargo.toml -- --check
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo test --locked --workspace --all-features
cargo test --locked --offline --manifest-path consumers/autosave/Cargo.toml
cargo run -q --locked --offline --manifest-path consumers/autosave/Cargo.toml
dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT
cargo run -q --locked -p search-demo --example replay -- record "$dir/qa.json"
cargo run -q --locked -p search-demo --example replay -- verify "$dir/qa.json" | grep -Fx 'replayed 7 steps, 44 rows'
cargo run -q --locked -p search-demo --example replay -- inspect "$dir/qa.json" | grep -Fx 'verified 7 steps'
cargo run -q --locked -p search-demo --example operation | grep -Fx 'verified 3 steps, 2 live metrics, 0 replay metrics'
