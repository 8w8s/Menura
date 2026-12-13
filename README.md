# Menura

A WISP 2.1 proxy transport in Rust: a codec, a client that compiles to wasm, a
relay server, and a benchmark harness. Stock WISP 2.1 on the wire, plus an
optional extension set for speed and reliability that only appears when both
sides negotiated it.

Current version: `0.1.1-alpha` (tag `v0.1.1-alpha`).

## Layout

Four crates, one shared codec:

- `crates/menura-core` - packet codec, extension registry, negotiation, flow
  credit, channel pool with RTT picking. Pure bytes in, pure bytes out,
  no runtime, no allocator surprises.
- `crates/menura-client` - wasm32 client for a browser service worker. Channel
  pool, racing, batching, flow credit, resume, JSON events.
- `crates/menura-server` - tokio relay. Stock v1 and v2 clients plus Menura
  clients, password and Ed25519 key auth, priority lanes, resume with byte
  replay and upstream acks, flow credit, bounded per connection buffers.
- `crates/menura-bench` - codec, batch, relay throughput, latency, soak, and a
  site fetch comparison of stock WISP against the full extension set
  measurements.

Extension set and packet formats: [spec.md](spec.md). Numbers and method:
[benchmarks.md](benchmarks.md).

## Build and gates

    cargo fmt --all --check
    cargo clippy --all-targets -- -D warnings
    cargo test --workspace
    cargo check -p menura-core -p menura-client --target wasm32-unknown-unknown

Benchmarks, all of them or just the site fetch comparison:

    cargo run -p menura-bench --release
    cargo run -p menura-bench --release -- --fetch
    cargo run -p menura-bench --release -- --images

The wasm leg covers core and client only; the server is native by design.

## Run the relay

    MENURA_LISTEN=127.0.0.1:8080 \
    MENURA_USERNAME=menura \
    MENURA_PASSWORD=secret \
    cargo run -p menura-server

Environment: `MENURA_PASSWORD` (no password means no auth, which is only sane on
loopback), `MENURA_CLIENT_KEY` (64 hex characters of an Ed25519 public key; a
value that is not 64 hex characters stops the relay at startup instead of
quietly starting without key auth),
`MENURA_MOTD`, `MENURA_BUFFER_PACKETS` (64), `MENURA_WINDOW_BYTES` (262144),
`MENURA_MAX_STREAMS` (256), `MENURA_PATH` (when set, a websocket upgrade has to
arrive on exactly that path and everything else gets a 401: the one credential a
browser can carry, because an engine client cannot send auth metadata),
`MENURA_MAX_CONNECTIONS` (512, the cap on sessions open at once; handshakes above
it get a 503 while plain health probes still answer 200), `MENURA_RESUME_TTL_SECS` (30),
`MENURA_DISABLE_EXTENSIONS` (advertise stock only), `MENURA_EGRESS_ALLOW`
(comma separated CIDRs added to the default), `MENURA_EGRESS_OPEN` (no egress
check at all, for a trusted lab only), `MENURA_METRICS_ADDR` (optional
`host:port` for the metrics listener), `MENURA_HANDSHAKE_TIMEOUT_SECS` (10),
`MENURA_MAX_FRAME_BYTES` (8388608).

## Hardening and operations

- Egress is deny by default: a CONNECT target that resolves to a loopback,
  private, link local, CGNAT, multicast, documentation or otherwise non public
  address gets CLOSE 0x48 and the connection is counted as blocked. Add ranges
  with `MENURA_EGRESS_ALLOW`, for example `127.0.0.1/32` when the upstream is a
  local test server. The check runs on the addresses the DNS answer returned, so
  a hostname that resolves to a private address is blocked too.
- A relay on loopback blocks the loopback echo the benchmarks use, so
  `tools/e2e.cjs` and `tools/jsclient.cjs` pass
  `MENURA_EGRESS_ALLOW=127.0.0.1/32` to the relay they spawn. Anything else that
  dials a local upstream needs the same line.
- `MENURA_METRICS_ADDR` serves Prometheus text on `GET /metrics`:
  `menura_connections_total`, `menura_connections_active`,
  `menura_streams_total`, `menura_bytes_from_clients`, `menura_bytes_to_clients`,
  `menura_resumes`, `menura_auth_rejections`, `menura_egress_blocks`,
  `menura_early_streams` (streams that wrote before CONTINUE),
  `menura_uptime_seconds`.
- A v1 client on a relay that has any credential configured is refused instead
  of being upgraded to an unauthenticated stream. Before this round the check
  only looked at `MENURA_PASSWORD`, so a key only relay opened v1 streams for
  anybody. `crates/menura-server/tests/hardening.rs` holds that regression test.
- A connection that has not sent INFO within `MENURA_HANDSHAKE_TIMEOUT_SECS` is
  dropped, and a websocket frame larger than `MENURA_MAX_FRAME_BYTES` is refused
  by the websocket layer before it is buffered.
- Early data is a NATIVE only privilege. A client that negotiated NATIVE may
  write on a stream before CONTINUE, so a resource request costs one round trip
  instead of two. The relay buffers at most 64 KiB per stream that way and
  anything above that budget closes the stream with 0x49 throttled. A client
  without NATIVE that writes early is closed with 0x81 client error instead of
  having bytes queued that the origin never asked for.
- SIGTERM or ctrl-c stops accepting, tells every session to finish, and waits up
  to five seconds for the active connection count to reach zero. It cannot keep
  an upstream socket alive across a restart: resume covers a lost websocket, not
  a lost process.

## Run it as a container

`Dockerfile` builds the relay from the workspace, so the shipped binary matches
`Cargo.lock`, and `docker-entrypoint.sh` maps a platform `PORT` onto
`MENURA_LISTEN=0.0.0.0:$PORT`:

    docker build -t menura-relay .
    docker run --rm -p 8080:8080 \
      -e MENURA_PATH=/your-path-secret \
      -e MENURA_MAX_CONNECTIONS=128 \
      menura-relay

The image runs as uid 10001 and exposes 8080 (the websocket relay) and 9090
(`GET /metrics`). There is no TLS in the image on purpose: a platform edge
terminates TLS and forwards the `wss://` upgrade, which is what Render and
Northflank do.

Plain HTTP probes get an answer instead of a failed handshake: `GET /` and
`GET /
healthz` return 200 with `ok`, so a platform health check passes before
any client connects. Anything else that is not an upgrade gets 404, and an
upgrade on the wrong path (with `MENURA_PATH` set) gets 401.

For a relay that is reachable from the internet, set `MENURA_PATH`. An engine
client cannot send auth metadata, so the path is the one credential a browser
can carry, and the whole URL has to be treated as the secret. Leave
`MENURA_EGRESS_OPEN` unset: the deny by default policy already allows every
public address, and the switch only removes the guard on loopback, private and
CGNAT targets.

### Pointing a client at it

In the Xylene debug menu, set the WISP transport to `menura` and put the URL in
"Menura server", for example `wss://relay.example.com/your-path-secret`. The
mode comes from the offered subprotocol, not from the path: offering `wisp`
alone gets a stock session, offering `wisp` and then `wisp+menura` gets the
extension set. Clients offer `wisp` first on purpose, so a relay without Menura
support still answers.

## End to end run

`tools/e2e.sh` builds the wasm client, generates the bindings with
`wasm-bindgen`, and drives it from node against the real relay binary and a real
TCP echo upstream. It runs twice: once with the full extension set and once with
`MENURA_DISABLE_EXTENSIONS` so the downgrade path is covered. Both runs send
1 MiB and check the SHA-256 of what came back.

    ./tools/e2e.sh

In the full run the harness also drops both sockets with `reconnect()` after
384 KiB, while it keeps sending, and requires the transfer to finish byte exact
over the new sockets: no duplicate bytes, no gap, no stream close. The event
callback reads and sends from inside itself, which is what proves the client can
be called back into while it is delivering an event.

Last result on the build host: both runs 1 MiB in, 1 MiB out, hashes equal, zero
unexpected close events, all nine Menura extensions in the first run and none in
the second, one mid transfer reconnect in the first run.

`tools/jsclient.cjs` is a second, independent client: about 150 lines of plain
node that speak stock WISP 2.1 with no shared code, used to check the relay
throughput against something other than the Rust harness.

`tools/wispcheck.mjs` does one complete stock exchange (INFO, CONNECT, CONTINUE,
DATA, bytes back) against the local relay and against every public WISP relay
that answers, one line per relay. `tools/gate.sh` is the gate in one command:
fmt, clippy with `-D warnings`, the workspace tests and the wasm build.

    node tools/wispcheck.mjs ws://127.0.0.1:8080/wisp

Requires node 22 or newer for a global `WebSocket`, which is what stands in for
the browser here. The wasm module, the relay, the websocket and the upstream
socket are all real; only the page and the service worker are absent.

## Client contract

- `new MenuraClient(urls[, token])`. Without a token the client mints a 16 byte
  one from `globalThis.crypto`, which is the only sane default: a zero token
  makes the session unresumable.
- `on_event(callback)` receives one JSON object per event. The callback may call
  `read`, `send`, `stats` or `reconnect` while it runs; events are queued and
  delivered with no internal borrow held.
- `send(stream, bytes)` returns a bool. `false` means nothing was written (the
  channel is down, the stream is closed, the 256 KiB send window is full, or the
  stream has no CONTINUE yet and the relay did not negotiate NATIVE) and the
  caller must retry the same bytes later. With NATIVE the first write may follow
  CONNECT immediately, which is the round trip worth saving on a cold page. Bytes that were written are never
  lost: the client keeps the unacknowledged tail and resends it after a
  reconnect.
- `read(stream)` returns everything buffered for the stream and returns the
  consumed byte count to the relay as flow credit.
- A stream stays on the channel its CONNECT went out on. `reconnect()` rebuilds
  the sockets, re-pins the streams onto them and sends RESUME with the real
  offsets.
- `stats()` returns JSON: per channel open, RTT in microseconds, negotiated
  extensions; plus the union of extensions and the live stream count.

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
| Extension negotiation, downgrade, close 0x04 | done, 13 tests |
| Server, password and key auth, stock interop, resume, replay, upstream acks, stream id reuse | done, 13 integration tests, 6 unit |
| Channel pool, racing, RTT picking | done and tested in core |
| Batching, flow credit, priority lanes | done, covered by server tests and the e2e run |
| NativeTransit (0x48): half close, abort, write before CONTINUE | done, 3 unit and 2 integration tests, 64 KiB early budget |
| Metering, JSON-lines diag | ids negotiated, no counters shipped |
| Egress policy, deny by default | done, 9 unit tests, CLOSE 0x48 |
| Metrics endpoint, Prometheus text | done, counters move with traffic |
| Handshake deadline, frame cap, auth fail-fast | done, 7 hardening tests |
| Graceful drain on SIGTERM | done, 5 s bounded |
| Stock relay comparison, live | done, `tools/wispcheck.mjs` against `anura.pro` |
| wasm client | builds, driven end to end from node, resumes mid transfer with no byte loss |
| Benchmarks | codec, batch, throughput, latency, 180 s soak, see benchmarks.md |
| Comparison against a JavaScript client | done against a stock node client, see benchmarks.md |
| Site fetch comparison, WISP against Menura | done through one relay, three hosts, see benchmarks.md |
| Gallery page, 48 images, 6 and 24 streams | done, median of 3 lossy runs, see benchmarks.md |
| Comparison against the host product's relay | not run, needs that relay and a page |
| Integration branches for the host products | not prepared, the client API above is the surface |

## Honest limitations

- No real browser page load. The wasm module is executed by node with a real
  WebSocket, which covers the wasm boundary, the protocol and the relay, but not
  a service worker, a page, or a browser's websocket implementation.
- No UDP: the server does not advertise it and rejects UDP CONNECT with 0x41.
- Key auth verifies Ed25519 signatures against a single configured public key. No
  key rotation, no revocation list, no multiple keys.
- Replay is bounded at 256 KiB per stream. A client that falls further behind
  than that gets CLOSE 0x42 and has to reconnect the stream from scratch.
- The client send window is 256 KiB per stream. A caller that writes faster than
  the origin accepts gets `false` from `send` and has to wait; nothing is queued
  for it beyond that window.
- An ack means the relay wrote the bytes to the origin socket, not that the
  origin read them. A relay crash still loses the stream; resume covers network
  loss and connection replacement.
- The egress policy is a connect time filter, not a sandbox: it checks the
  address it is about to dial and it does not stop an upstream from redirecting
  or proxying further. It has no per client allowlist.
- No rate limit. `MENURA_MAX_STREAMS` is per connection and
  `MENURA_MAX_CONNECTIONS` caps the whole relay, but a client that opens many
  connections in a burst is refused, never slowed down.
- Throughput and latency numbers are loopback, plus one run at 40 ms RTT and
  0.5 % loss. Nothing here measures a real browser or a real network path.
- Server side TLS termination, compression, multipath and no_std are deliberate
  non-goals.
