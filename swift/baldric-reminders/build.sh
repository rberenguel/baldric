#!/bin/sh
set -eu
DIR="$(cd "$(dirname "$0")" && pwd)"
OUT_DIR="$DIR/target"
OUT_BIN="$OUT_DIR/baldric-reminders"
mkdir -p "$OUT_DIR"

SWIFTC="/Library/Developer/CommandLineTools/usr/bin/swiftc"
SDK="/Library/Developer/CommandLineTools/SDKs/MacOSX.sdk"
if [ ! -x "$SWIFTC" ]; then
  SWIFTC="$(command -v swiftc)"
fi

MODULE_CACHE="/tmp/baldric-swift-module-cache"
mkdir -p "$MODULE_CACHE"

if [ -d "$SDK" ]; then
  "$SWIFTC" -O \
    -sdk "$SDK" \
    -module-cache-path "$MODULE_CACHE" \
    -framework EventKit \
    -framework Foundation \
    -Xlinker -sectcreate \
    -Xlinker __TEXT \
    -Xlinker __info_plist \
    -Xlinker "$DIR/Info.plist" \
    "$DIR/main.swift" \
    -o "$OUT_BIN"
else
  "$SWIFTC" -O \
    -module-cache-path "$MODULE_CACHE" \
    -framework EventKit \
    -framework Foundation \
    -Xlinker -sectcreate \
    -Xlinker __TEXT \
    -Xlinker __info_plist \
    -Xlinker "$DIR/Info.plist" \
    "$DIR/main.swift" \
    -o "$OUT_BIN"
fi

echo "Built $OUT_BIN"
