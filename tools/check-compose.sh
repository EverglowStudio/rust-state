#!/usr/bin/env bash
# Standalone consumer compile, without Android packaging or an emulator.
set -euo pipefail
cd "$(dirname "$0")/.."
test -f target/smoke.jar || tools/smoke-native.sh
kotlin_lib="${KOTLIN_LIB:-/opt/homebrew/opt/kotlin/libexec/lib}"
mkdir -p target/compose
function fetch_androidx_aar() {
  local group="$1" module="$2-android" version="$3"
  local base="https://dl.google.com/dl/android/maven2/androidx/compose/$group/$module/$version/$module-$version.aar"
  local file="target/compose/$module"
  if [[ ! -s "$file.jar" ]]; then
    curl --retry 2 -fsSL "$base" -o "$file.aar"
    unzip -p "$file.aar" classes.jar > "$file.jar"
  fi
}
jobs=()
for module in runtime/runtime foundation/foundation foundation/foundation-layout ui/ui ui/ui-text ui/ui-unit ui/ui-graphics ui/ui-geometry animation/animation-core; do
  fetch_androidx_aar "${module%/*}" "${module#*/}" 1.9.0 &
  jobs+=("$!")
done
fetch_androidx_aar material3 material3 1.3.2
for pid in "${jobs[@]}"; do wait "$pid"; done
deps="target/smoke.jar:target/jna.jar:$kotlin_lib/kotlinx-coroutines-core-jvm.jar"
for jar in target/compose/*.jar; do deps="$deps:$jar"; done
kotlinc -Xplugin="$kotlin_lib/compose-compiler-plugin.jar" ui/android/SearchPanel.kt \
  -cp "$deps" -d target/compose-panel.jar
