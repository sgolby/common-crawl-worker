#!/bin/bash
# build.sh - build the worker and the web UI natively on this machine.
# Output goes to /opt/common-crawl-appbite (override with OUT=/some/dir).
# Run as:  bash ./build.sh
set -euo pipefail
cd "$(dirname "$0")"
OUT="${OUT:-/opt/common-crawl-appbite}"
mkdir -p "$OUT"
go build -o "$OUT/common-crawl-worker" ./common-crawl/cmd/common-crawl-worker
go build -o "$OUT/common-crawl-appbite" ./web
echo "built into $OUT"
