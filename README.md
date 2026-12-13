# Menura

A WISP 2.1 proxy transport in Rust: a codec, a client that compiles to wasm, a
relay server, and a benchmark harness. Stock WISP 2.1 on the wire, plus an
optional extension set for speed and reliability that only appears when both
sides negotiated it.

## Layout

Four crates, one shared codec:

- `crates/menura-core` - packet codec, extension registry, negotiation, flow
  credit, channel pool with RTT picking, metering. Pure bytes in, pure bytes out,
  no runtime, no allocator surprises.
- `crates/menura-client` - wasm32 client for a browser service worker. Channel
  pool, racing, batching, flow credit, resume, JSON events.
- `crates/menura-server` - tokio relay. Stock v1 and v2 clients plus Menura
  clients, password and Ed25519 key auth, priority lanes, resume with byte
  replay, flow credit.
- `crates/menura-bench` - codec, batch, relay throughput, latency and soak
  measurements.

Extension set and packet formats: [spec.md](spec.md). Numbers and method:
[benchmarks.md](benchmarks.md).

## Build and gates

    cargo fmt --all --check
    cargo clippy --all-targets -- -D warnings
    cargo test --workspace
    cargo check -p menura-core -p menura-client --target wasm32-unknown-unknown

The wasm leg covers core and client only; the server is native by design.

## Run the relay

    MENURA_LISTEN=127.0.0.1:8080 \
    MENURA_USERNAME=menura \
    MENURA_PASSWORD=secret \
    cargo run -p menura-server

Environment: `MENURA_PASSWORD` (no password means no auth, which is only sane on
loopback), `MENURA_CLIENT_KEY` (64 hex characters of an Ed25519 public key),
`MENURA_MOTD`, `MENURA_BUFFER_PACKETS` (64), `MENURA_WINDOW_BYTES` (262144),
`MENURA_MAX_STREAMS` (256), `MENURA_RESUME_TTL_SECS` (30),
`MENURA_DISABLE_EXTENSIONS` (advertise stock only).

## End to end run

`tools/e2e.sh` builds the wasm client, generates the bindings with
`wasm-bindgen`, and drives it from node against the real relay binary and a real
TCP echo upstream. It runs twice: once with the full extension set and once with
`MENURA_DISABLE_EXTENSIONS` so the downgrade path is covered. Both runs send
1 MiB and check the SHA-256 of what came back.

    ./tools/e2e.sh

Last result on the build host: 1 MiB in, 1 MiB out, hashes equal, all eight
Menura extensions negotiated in the first run, none in the second.

Requires node 22 or newer for a global `WebSocket`, which is what stands in for
the browser here. The wasm module, the relay, the websocket and the upstream
socket are all real; only the page and the service worker are absent.

## Interop evidence

- Stock relay `anura.pro` answers INFO version 2.0 with UDP and MOTD, no Menura
  extensions. That frame is captured in
  `crates/menura-core/tests/fixtures/anura_info.hex` and asserted byte exact,
  including the re-encode.
- A stock relay on Render answers INFO 2.1 and CONTINUE with 128 buffer bytes.
- A stock client against our server: INFO, password auth, CONTINUE, CONNECT,
  echo. A missing password gets CLOSE 0xc2, a wrong one gets 0xc0, a bad key
  signature gets 0xc1.
- A Menura client gets batching, flow credit and priority lanes. Dropping the
  WebSocket mid stream and reconnecting with RESUME keeps the upstream socket,
  replays from the client's receive offset, and closes streams whose offset is
  older than the replay buffer instead of silently skipping bytes.

## Status

| Area | State |
| --- | --- |
| Codec, conformance fixtures | done, 17 tests |
| Extension negotiation, downgrade, close 0x04 | done, 16 tests |
| Server, password and key auth, stock interop, resume, replay | done, 10 integration tests + 3 unit |
| Channel pool, racing, RTT picking | done and tested in core |
| Batching, flow credit, priority lanes | done, covered by server tests and the e2e run |
| Metering, JSON-lines diag | done in core |
| wasm client | builds, loaded and driven end to end from node |
| Benchmarks | codec, batch, throughput, latency, 300 s soak, see benchmarks.md |
| Comparison against the JavaScript client | not run, needs the host product |
| Integration branches for the host products | not prepared |

## Honest limitations

- No real browser page load. The wasm module is executed by node with a real
  WebSocket, which covers the wasm boundary, the protocol and the relay, but not
  a service worker, a page, or a browser's websocket implementation.
- No UDP: the server does not advertise it and rejects UDP CONNECT with 0x41.
- Key auth verifies Ed25519 signatures against a single configured public key. No
  key rotation, no revocation list, no multiple keys.
- Replay is bounded at 256 KiB per stream. A client that falls further behind
  than that gets CLOSE 0x42 and has to reconnect the stream from scratch.
- Throughput and latency numbers are loopback. Nothing here measures loss or a
  real RTT.
- Server side TLS termination, compression, multipath and no_std are deliberate
  non-goals.
