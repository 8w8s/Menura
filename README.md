# Menura

```
    __  ___                           
   /  |/  /__  ____  __  ___________ _
  / /|_/ / _ \/ __ \/ / / / ___/ __ `/
 / /  / /  __/ / / / /_/ / /  / /_/ / 
/_/  /_/\___/_/ /_/\__,_/_/   \__,_/                                        
```

Menura is a Rust WISP 2.1 proxy transport. It ships a codec, a wasm client, a tokio relay and benchmarks. Stock WISP stays on the wire, and Menura extensions appear only when both peers negotiate them.

Workspace version: `0.1.2-alpha`.

`menura-core` holds the codec and negotiation. `menura-client` is the wasm client, `menura-server` is the relay with auth, resume, UDP and optional TURN, and `menura-bench` runs the benchmarks.

Docs: [spec.md](spec.md), [benchmarks.md](benchmarks.md), [WebTransport note](docs/webtransport.md).

## Build, test and bench

Requires Rust 1.85+, the `wasm32-unknown-unknown` target, Node 22+, and a `wasm-bindgen` matching `Cargo.lock`.

```bash
./tools/gate.sh
./tools/e2e.sh
cargo run -p menura-bench --release
```

## Run the relay

```bash
MENURA_LISTEN=127.0.0.1:8080 \
MENURA_USERNAME=menura \
MENURA_PASSWORD=secret \
cargo run -p menura-server
```

With no credentials configured, the relay has no auth, so keep it on loopback. Egress is deny by default. For a local test upstream, add `MENURA_EGRESS_ALLOW=127.0.0.1/32`.

## Limits

The wasm client is tested from Node, not a real browser page. WebTransport is designed but not built. The egress check is a connect-time filter, not a sandbox.
