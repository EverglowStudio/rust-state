#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
export OHOS_NDK_HOME="${OHOS_NDK_HOME:-/Applications/DevEco-Studio.app/Contents/sdk/default/openharmony}"
export CARGO_TARGET_AARCH64_UNKNOWN_LINUX_OHOS_LINKER="$OHOS_NDK_HOME/native/llvm/bin/aarch64-unknown-linux-ohos-clang"
export CARGO_TARGET_DIR="$PWD/target/ohos"
cargo build --locked --manifest-path ui/harmony/native/Cargo.toml --release --target aarch64-unknown-linux-ohos
file "$CARGO_TARGET_DIR/aarch64-unknown-linux-ohos/release/libsearch_ohos.so"
