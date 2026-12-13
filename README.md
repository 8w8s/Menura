# Menura

A WISP 2.1 proxy transport in Rust: a codec, a client that compiles to wasm, and
a relay server. Stock WISP 2.1 on the wire, plus an optional extension set for
speed and reliability that only appears when both sides negotiated it.

## Layout

Three crates, one shared codec:

- `crates/menura-core` - packet codec, extension registry, negotiation, flow
  credit, channel pool, metering. Pure bytes in, pure bytes out.
- `crates/menura-client` - wasm32 client for a browser service worker. Channel
  pool, racing, batching, resume, metering, JSON events out.
- `crates/menura-server` - tokio relay. Stock v1 and v2 clients plus Menura
  clients, password auth, priority lanes, resume, flow credit.

Extension set and packet formats: [spec.md](spec.md).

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
loopback), `MENURA_MOTD`, `MENURA_BUFFER_PACKETS` (64), `MENURA_WINDOW_BYTES`
(262144), `MENURA_MAX_STREAMS` (256), `MENURA_RESUME_TTL_SECS` (30),
`MENURA_DISABLE_EXTENSIONS` (advertise stock only).

## Interop evidence

- Stock relay `anura.pro` answers INFO version 2.0 with UDP and MOTD, no Menura
  extensions. That frame is captured in
  `crates/menura-core/tests/fixtures/anura_info.hex` and asserted byte exact,
  including the re-encode.
- A stock relay on Render answers INFO 2.1 and CONTINUE with 128 buffer bytes.
- A stock client against our server: INFO, password auth, CONTINUE, CONNECT,
  echo. A missing password gets CLOSE 0xc2, a wrong one gets 0xc0. A Menura
  client gets batching and flow credit. Dropping the WebSocket mid stream and
  reconnecting with RESUME keeps the upstream socket and the bytes keep flowing.

## Status

| Area | State |
| --- | --- |
| Codec, conformance fixtures | done, 17 tests |
| Extension negotiation, downgrade, close 0x04 | done, 15 tests |
| Server, auth, stock interop, resume | done, 5 tests |
| Channel pool, racing, RTT picking | logic done and tested in core |
| Batching, flow credit, priority lanes | done, covered by server tests |
| Metering, JSON-lines diag | done in core |
| wasm client | compiles for wasm32, not yet loaded in a browser |
| Benchmarks against the JavaScript client | not run, needs the host product |
| Integration branches for the host products | not prepared |

## Honest limitations

- No browser end to end run. The wasm client type checks and its logic is tested
  in core, but nothing here has driven a real page load.
- No UDP: the server does not advertise it and rejects UDP CONNECT with 0x41.
- Key auth (extension 0x03) is specified, not implemented. Password auth is.
- Resume offsets are carried but not used to trim retransmission. The upstream
  socket survives the drop; bytes sent by the client before the drop are not
  replayed.
- No soak test has been run yet. The relay is exercised by integration tests
  only.
- Server side TLS termination, compression and multipath are deliberate
  non-goals.
