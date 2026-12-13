#!/bin/bash
# Full local gate: format, lint, tests, wasm build. Prints GATE_EXIT <code>.
cd "$(dirname "$0")/.." || exit 1
export PATH=$PATH:/.sprite/languages/rust/cargo/bin
cargo fmt --all
cargo fmt --all --check && cargo clippy --all-targets -- -D warnings && cargo test --workspace && cargo build -p menura-client --target wasm32-unknown-unknown
echo "GATE_EXIT $?"
