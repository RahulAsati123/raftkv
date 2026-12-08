#!/usr/bin/env bash
# Build the browser demo into demo/site: the Go code compiled to WebAssembly
# plus Go's JavaScript loader. Serve demo/site with any static file server:
#
#   scripts/build-demo.sh && python3 -m http.server -d demo/site 8080
set -euo pipefail
cd "$(dirname "$0")/.."
GOOS=js GOARCH=wasm go build -ldflags="-s -w" -o demo/site/raftkv.wasm ./demo/wasm
root=$(go env GOROOT)
if [ -f "$root/lib/wasm/wasm_exec.js" ]; then
  cp "$root/lib/wasm/wasm_exec.js" demo/site/
else
  cp "$root/misc/wasm/wasm_exec.js" demo/site/   # Go 1.23 and older
fi
echo "built demo/site ($(du -h demo/site/raftkv.wasm | cut -f1) wasm)"
