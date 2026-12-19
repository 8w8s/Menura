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
it get a 503 while plain health probes still answer 200), `MENURA_TOKENS` (named
bearer tokens as `name:secret:expiry:budget`, comma separated, read from the
`token` query parameter; expiry is epoch seconds or `-` for never, budget is MiB
or `-` for unmetered, and a secret shorter than 16 characters stops startup),
`MENURA_RATE_LIMIT` (`<count>/<secs>@<max_wait_ms>` of handshakes per client
address, off unless set), `MENURA_TRUST_PROXY` (key the bucket on the last
`X-Forwarded-For` hop, for a relay behind one proxy), `MENURA_CLIENT_KEYS` (a comma separated list of Ed25519
public keys so a key can be rotated without downtime; `MENURA_CLIENT_KEY` is read
as a one element list), `MENURA_UDP_PORTS` (53,443; an empty value turns UDP off,
and the greeting only advertises UDP when the list is not empty),
`MENURA_UDP_IDLE_SECS` (60), `MENURA_TURN_LISTEN` (optional RFC 5766 TURN UDP
relay `host:port` for WebRTC `iceTransportPolicy: "relay"`, sharing `egress`
policy; optional `MENURA_TURN_RELAY_IP`, `MENURA_TURN_REALM`,
`MENURA_TURN_USERNAME`, `MENURA_TURN_PASSWORD`), `MENURA_RESUME_TTL_SECS` (30),
`MENURA_DISABLE_EXTENSIONS` (advertise stock only), `MENURA_DISABLE_HINTS`
(turn the warm pool off; it needs a token table to be offered at all), `MENURA_EGRESS_ALLOW`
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
  `menura_token_rejections`, `menura_token_quota_hits`, `menura_rate_waits`,
  `menura_rate_refusals`, `menura_udp_streams`, `menura_udp_blocked`,
  `menura_datagrams_up`, `menura_datagrams_down`, `menura_uptime_seconds`.
- `MENURA_TOKENS` turns the relay from one shared URL secret into a set of named
  credentials. A token is taken from the `token` query parameter, because a
  websocket upgrade from a service worker cannot carry an auth header, and a
  missing, unknown or expired token is answered with 401 before the upgrade. The
  budget is charged in both directions and a session that crosses it is closed
  with 0x49 throttled: one leaked link cannot burn the relay bandwidth. The expiry
  is also a live timer, so a token that runs out mid session stops there. An empty
  `MENURA_TOKENS` keeps the path secret as the only credential.
- `MENURA_RATE_LIMIT` is a token bucket per client address in front of the
  websocket handshake: a burst is served, a short bucket waits inside the allowed
  window, and only what is left over is refused, with `retry-after`. It is off by
  default, so a relay that never set it behaves exactly as before.
- HINTS (0x49) lets a client name hosts it will need next, and the relay dials
  them so the next CONNECT starts on a warm socket. It requires a token, it runs
  the same egress policy as a CONNECT, and it never answers, so the pool cannot
  be turned into a scanner. 16 entries per packet, a 64 entry session budget
  that refills one entry every 5 seconds, 64 sockets in the pool with 2 per
  host and port, 10 second lifetime. `MENURA_DISABLE_HINTS` turns it off.
- UDP CONNECT is supported for the ports in `MENURA_UDP_PORTS`, behind the same
  egress policy as TCP (the check runs on the resolved addresses, so a name that
  points at loopback is blocked). A datagram stream gets its CONTINUE like any
  other, carries no flow credit and no replay, and one datagram cannot exceed
  65507 bytes. Silence for `MENURA_UDP_IDLE_SECS` closes the stream with 0x47.
  DNS over the tunnel and QUIC to an origin work through it. A port outside the
  list is closed with 0x41.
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
- UDP is relay terminated and stateless per datagram: there is no credit, no
  retry and no ordering, so a lost datagram is lost. The port allowlist is one
  list for the whole relay, not per token.
- Key auth verifies Ed25519 signatures against the configured keys. Several keys
  can be listed at once, which is enough to rotate one, but there is no revocation
  list, no per key identity and no wire level KEY_ROTATION extension: a removed
  key simply stops verifying.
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
- The fairness bucket is per client address at the handshake, so it does not
  shape an already open session. It is off unless `MENURA_RATE_LIMIT` is set, and
  addresses behind one NAT share a bucket. Behind a proxy that terminates the
  connection the address the relay sees is the proxy, not the client: on the
  Northflank ingress one burst of twenty handshakes landed on four pods, so the
  bucket filled four times and the limit diluted by the pod count. Set
  `MENURA_TRUST_PROXY` behind that proxy: the request head is peeked
  before the bucket runs, so the key becomes the last `X-Forwarded-For` hop.
  The last one, not the first, because the edge appends and a client that sends
  its own header only writes to the left of what the edge wrote.
- No WebTransport binding. WebTransport is HTTP/3 over UDP and the current
  ingress passes HTTP/1.1 and HTTP/2 only, so the session request never reaches
  the container. The session entry is TCP shaped today: a TcpStream, a nodelay
  call, a peer address and the head peek. docs/webtransport.md names the seam,
  the raw frame mode that replaces a websocket inside a QUIC stream, and the
  dependency cost.
- Token budgets are per relay process and reset on restart. They are not a billing
  ledger, and the metrics listener is not published by the platform that runs the
  relay.
- Throughput and latency numbers are loopback, plus one run at 40 ms RTT and
  0.5 % loss. Nothing here measures a real browser or a real network path.
- The bundled wasm client does not send HINTS yet; the Zeolite engine does, from
  the document head it has already read. A relay treats the two identically.
- Server side TLS termination, compression, multipath and no_std are deliberate
  non-goals.
