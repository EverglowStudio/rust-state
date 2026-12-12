#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
studio="${DEVECO_HOME:-/Applications/DevEco-Studio.app/Contents}"
export JAVA_HOME="${JAVA_HOME:-$studio/jbr/Contents/Home}"
export PATH="$JAVA_HOME/bin:$studio/tools/node/bin:$studio/tools/hvigor/bin:$studio/tools/ohpm/bin:$PATH"
export DEVECO_SDK_HOME="${DEVECO_SDK_HOME:-$studio/sdk}"
export OHOS_NDK_HOME="${OHOS_NDK_HOME:-$DEVECO_SDK_HOME/default/openharmony}"
tools/build-bindgen.sh
stage=$(mktemp -d "$PWD/target/ohos.XXXXXXXX")
trap 'rm -rf "$stage"' EXIT
target/debug/uniffi-bindgen javascript build-ohos \
  --manifest-path "$PWD/demo/Cargo.toml" --out-dir "$stage" \
  --library-path "$PWD/target/debug/libsearch_demo.dylib" --target-dir "$PWD/target" \
  --dist-dir "$stage/dist" --arch aarch \
  --compatible-sdk-version '6.0.0(20)' --compatible-sdk-type HarmonyOS \
  --har-out "$stage/search-demo.har" \
  --package-name search-demo --package-version 0.1.0 --metadata-no-deps --no-format
mkdir -p ui/harmony/generated
cp "$stage/search-demo.har" ui/harmony/generated/
cd ui/harmony
ohpm install
hvigorw assembleHap --mode module -p module=entry@default -p product=default \
  -p buildMode=debug --no-daemon --no-incremental
