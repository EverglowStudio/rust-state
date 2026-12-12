#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
cargo fmt --all -- --check
cargo fmt --manifest-path consumers/autosave/Cargo.toml -- --check
cargo fmt --manifest-path ui/harmony/native/Cargo.toml -- --check
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo test --locked --workspace --all-features
cargo test --locked --offline --manifest-path consumers/autosave/Cargo.toml
dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT
cargo run -q --locked -p search-demo --example replay -- record "$dir/qa.json"
cargo run -q --locked -p search-demo --example replay -- verify "$dir/qa.json"
