# Menura

A WISP-compatible websocket proxy transport, written from scratch in Rust.

Menura speaks stock WISP 2.1 on the wire, plus its own negotiated extensions for
connection racing, channel picking, priority lanes, resume after drop, batching,
per-stream flow control, metering and diagnostics. A stock WISP relay sees a
stock client. A Menura relay sees the extensions.

## Layout

| Crate | Purpose |
| --- | --- |
| `menura-core` | Packet codec, stream state, extension helpers. No I/O. |
| `menura-client` | wasm32 client for the browser engine (not built yet). |
| `menura-server` | Native relay (not built yet). |

Only `menura-core` exists so far. Crates get added when their milestone starts.

## Status

M1 in progress: codec and conformance tests. Nothing here is production ready
and nothing is deployed.

## Non-goals for v1

UDP/QUIC relaying beyond stock WISP, tunnel compression, server-side TLS
termination, multi-path upstreams, `no_std`. TLS terminates in the browser and
Menura only carries encrypted bytes.

## Development

    cargo fmt --all --check
    cargo clippy --all-targets -- -D warnings
    cargo test --workspace

CI runs the same plus a wasm32 build check. Red CI never merges.
