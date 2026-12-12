#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
tools/native.sh
gen="$PWD/target/generated"
swiftc -parse-as-library -swift-version 6 -Xcc "-fmodule-map-file=$gen/search_demoFFI.modulemap" \
  "$gen/search_demo.swift" ui/apple/{SearchPanel,Smoke}.swift -L target/debug -lsearch_demo \
  -Xlinker -rpath -Xlinker "$PWD/target/debug" -o target/swift-smoke
target/swift-smoke

jna="target/jna.jar"
if [[ ! -f "$jna" ]]; then
  curl -fsSL 'https://repo.maven.apache.org/maven2/net/java/dev/jna/jna/5.18.1/jna-5.18.1.jar' -o "$jna"
fi
echo "260c4b1e22b1db9e110ee441c4f13ce115f841fa48c41d78750986214b395557  $jna" | shasum -a 256 -c -
cp="$jna:${COROUTINES_JAR:-/opt/homebrew/opt/kotlin/libexec/lib/kotlinx-coroutines-core-jvm.jar}"
kotlinc "$gen/uniffi/search_demo/search_demo.kt" ui/android/Smoke.kt -cp "$cp" -d target/smoke.jar
kotlin -J-Djna.library.path="$PWD/target/debug" -cp "target/smoke.jar:$cp" demo.SmokeKt

sdk="$(xcrun --sdk iphonesimulator --show-sdk-path)"
xcrun --sdk iphonesimulator swiftc -typecheck -target arm64-apple-ios17.0-simulator \
  -sdk "$sdk" -swift-version 6 -Xcc "-fmodule-map-file=$gen/search_demoFFI.modulemap" \
  "$gen/search_demo.swift" ui/apple/SearchPanel.swift
