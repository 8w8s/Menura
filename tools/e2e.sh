#!/usr/bin/env bash
# End to end run: real wasm client, real relay, real TCP upstream.
#
# Needs: cargo, the wasm32-unknown-unknown target, wasm-bindgen-cli matching the
# wasm-bindgen version in Cargo.lock, and node 22 or newer (global WebSocket).
set -euo pipefail
cd "$(dirname "$0")/.."

out=${MENURA_E2E_OUT:-/tmp/menura-e2e}
mkdir -p "$out"

cargo build -p menura-client --release --target wasm32-unknown-unknown
cargo build -p menura-server --release
wasm-bindgen --target nodejs --out-dir "$out" \
  target/wasm32-unknown-unknown/release/menura_client.wasm

sed "s#__PKG__#$out#" tools/e2e.cjs > "$out/e2e.cjs"
node "$out/e2e.cjs"
MENURA_STOCK=1 node "$out/e2e.cjs"
