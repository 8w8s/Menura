# Menura

Menura is a WISP 2.1 proxy transport in Rust. It ships a codec, a wasm client,
a tokio relay and a benchmark harness. Stock WISP 2.1 stays on the wire. The
optional extension set appears only when both peers negotiate it.

Workspace version: `0.1.2-alpha` (tag `v0.1.2-alpha`).

## Crates

| Crate | Role |
| --- | --- |
| `menura-core` | Packet codec, extension registry, negotiation, flow credit and channel pool with RTT picking. Pure bytes in, pure bytes out, no runtime. |
| `menura-client` | Wasm32 client for a browser service worker. Channel pool, racing, batching, flow credit, resume and JSON events. |
| `menura-server` | Tokio relay for stock v1 and v2 clients plus Menura clients. Password and Ed25519 key auth, priority lanes, resume with byte replay and upstream acks, flow credit and bounded buffers. |
| `menura-bench` | Codec, batch, relay throughput, latency, soak and site fetch comparisons of stock WISP against the full extension set. |

Wire formats: [spec.md](spec.md). Numbers and method: [benchmarks.md](benchmarks.md).
WebTransport design note: [docs/webtransport.md](docs/webtransport.md).

## Build and test

Prerequisites: Rust 1.85 or newer and the `wasm32-unknown-unknown` target.
Node 22 or newer is needed for the JavaScript clients. `tools/e2e.sh` also
needs `wasm-bindgen` matching `Cargo.lock`.

```bash
cargo fmt --all --check
cargo clippy --all-targets -- -D warnings
cargo test --workspace
cargo check -p menura-core -p menura-client --target wasm32-unknown-unknown
```

Benchmarks:

```bash
cargo run -p menura-bench --release
cargo run -p menura-bench --release -- --fetch
cargo run -p menura-bench --release -- --images
```

The wasm check covers core and client. The server is native by design.

## Run the relay

```bash
MENURA_LISTEN=127.0.0.1:8080 \
MENURA_USERNAME=menura \
MENURA_PASSWORD=secret \
cargo run -p menura-server
```

No password means no auth, which is only sane on loopback.

### Configuration

| Variable | Behavior |
| --- | --- |
| `MENURA_LISTEN` | Websocket listen address, default `127.0.0.1:8080`. |
| `MENURA_USERNAME` | Password auth username, default `menura`. |
| `MENURA_PASSWORD` | Password auth secret. No password means no auth, which is only sane on loopback. |
| `MENURA_CLIENT_KEY` | One Ed25519 public key, 64 hex characters. A malformed value stops startup. |
| `MENURA_CLIENT_KEYS` | Comma separated Ed25519 public keys for rotation. `MENURA_CLIENT_KEY` is read as a one element list. |
| `MENURA_TOKENS` | Named bearer tokens as `name:secret:expiry:budget`, comma separated and read from the `token` query parameter. Expiry is epoch seconds or `-`; budget is MiB or `-`. A secret shorter than 16 characters stops startup. |
| `MENURA_PATH` | Require an exact websocket path. Other upgrades get 401. This is one credential a browser can carry, because an engine client cannot send auth metadata. |
| `MENURA_MAX_CONNECTIONS` | Session cap, default 512. Handshakes above it get 503 while plain health probes still answer 200. |
| `MENURA_RATE_LIMIT` | Handshake token bucket as `<count>/<secs>@<max_wait_ms>` per client address. Off unless set. |
| `MENURA_TRUST_PROXY` | Key the bucket on the last `X-Forwarded-For` hop behind one proxy. |
| `MENURA_BUFFER_PACKETS` | CONTINUE buffer credit in packets, default 64. |
| `MENURA_WINDOW_BYTES` | Send window per stream, default 262144. |
| `MENURA_MAX_STREAMS` | Streams per connection, default 256. |
| `MENURA_MOTD` | Message of the day, default `menura relay`. |
| `MENURA_UDP_PORTS` | UDP ports, default `53,443`. An empty value turns UDP off and hides the greeting extension. |
| `MENURA_UDP_IDLE_SECS` | UDP stream idle timeout, default 60. |
| `MENURA_TURN_LISTEN` | Optional RFC 5766 TURN UDP relay `host:port` for WebRTC `iceTransportPolicy: "relay"`, sharing the egress policy. |
| `MENURA_TURN_RELAY_IP` | Optional TURN relay IP. |
| `MENURA_TURN_REALM` | TURN realm, default `menura`. |
| `MENURA_TURN_USERNAME` | TURN username, falling back to `MENURA_USERNAME` and then `menura`. |
| `MENURA_TURN_PASSWORD` | TURN password, falling back to `MENURA_PASSWORD`. |
| `MENURA_RESUME_TTL_SECS` | Resume TTL, default 30. |
| `MENURA_DISABLE_EXTENSIONS` | Advertise stock WISP only. |
| `MENURA_DISABLE_HINTS` | Turn off the warm pool. HINTS also needs a token table to be offered. |
| `MENURA_EGRESS_ALLOW` | Comma separated CIDRs added to the default egress policy. |
| `MENURA_EGRESS_OPEN` | Disable the egress check. Trusted lab use only. |
| `MENURA_METRICS_ADDR` | Optional `host:port` for the metrics listener. |
| `MENURA_HANDSHAKE_TIMEOUT_SECS` | Handshake deadline, default 10. |
| `MENURA_MAX_FRAME_BYTES` | Websocket frame cap, default 8388608. |

### Relay behavior

- Egress is deny by default. A CONNECT target that resolves to loopback,
  private, link local, CGNAT, multicast, documentation or otherwise non public
  address gets CLOSE 0x48 and is counted as blocked. Add ranges with
  `MENURA_EGRESS_ALLOW`, for example `127.0.0.1/32` for a local test server.
  The check runs on the DNS answer, so a public name that resolves inward is
  blocked too.
- A relay on loopback blocks the loopback echo the benchmarks use.
  `tools/e2e.cjs` and `tools/jsclient.cjs` pass
  `MENURA_EGRESS_ALLOW=127.0.0.1/32` to the relay they spawn. Anything else
  that dials a local upstream needs the same line.
- `MENURA_METRICS_ADDR` serves Prometheus text on `GET /metrics`. The current
  counters are:

```text
menura_connections_total
menura_connections_active
menura_streams_total
menura_bytes_from_clients
menura_bytes_to_clients
menura_resumes
menura_auth_rejections
menura_egress_blocks
menura_early_streams
menura_token_rejections
menura_token_quota_hits
menura_rate_waits
menura_rate_refusals
menura_udp_streams
menura_udp_blocked
menura_datagrams_up
menura_datagrams_down
menura_hint_packets
menura_hint_refused
menura_hints_used
menura_hints_warmed
menura_refused
menura_uptime_seconds
```

- `MENURA_TOKENS` turns one shared URL secret into named credentials. A
  missing, unknown or expired token gets 401 before the upgrade. The budget is
  charged in both directions and a session that crosses it closes with 0x49
  throttled. The expiry is a live timer, so a token that runs out mid session
  stops there. An empty table keeps the path secret as the only credential.
- `MENURA_RATE_LIMIT` is a token bucket per client address in front of the
  websocket handshake. A burst is served, a short bucket waits inside the allowed
  window, and only what is left over is refused with `retry-after`. It is off by
  default.
- HINTS 0x49 lets a client name hosts it will need next. The relay dials them so
  the next CONNECT starts on a warm socket. It requires a token, runs the same
  egress policy as CONNECT and never answers, so the pool cannot become a
  scanner. There are 16 entries per packet, a 64 entry session budget that
  refills one entry every 5 seconds, 64 sockets in the pool with 2 per host and
  port, and a 10 second lifetime. `MENURA_DISABLE_HINTS` turns it off.
- UDP CONNECT is supported for the ports in `MENURA_UDP_PORTS`, behind the same
  egress policy as TCP. A datagram stream gets its CONTINUE like any other, but
  carries no flow credit and no replay. One datagram cannot exceed 65507 bytes.
  Silence for `MENURA_UDP_IDLE_SECS` closes the stream with 0x47. DNS over the
  tunnel and QUIC to an origin work through it. A port outside the list closes
  with 0x41.
- The optional TURN relay uses RFC 5766 long-term credentials when a password is
  set. Allocations, permissions and channel bindings use the same egress policy
  as TCP and UDP streams.
- A v1 client on a relay with any credential configured is refused instead of
  being upgraded to an unauthenticated stream. `crates/menura-server/tests/hardening.rs`
  holds that regression test.
- A connection that has not sent INFO within `MENURA_HANDSHAKE_TIMEOUT_SECS` is
  dropped. A websocket frame larger than `MENURA_MAX_FRAME_BYTES` is refused by
  the websocket layer before it is buffered.
- Early data is a NATIVE only privilege. A client that negotiated NATIVE may
  write on a stream before CONTINUE, so a resource request costs one round trip
  instead of two. The relay buffers at most 64 KiB per stream that way and
  anything above that budget closes the stream with 0x49 throttled. A client
  without NATIVE that writes early is closed with 0x81 client error instead of
  having bytes queued that the origin never asked for.
- SIGTERM or ctrl-c stops accepting, tells every session to finish and waits up
  to five seconds for the active connection count to reach zero. It cannot keep
  an upstream socket alive across a restart: resume covers a lost websocket, not
  a lost process.

### End to end checks

`tools/e2e.sh` builds the wasm client, generates the bindings with
`wasm-bindgen` and drives it from node against the real relay binary and a real
TCP echo upstream. It runs twice: once with the full extension set and once with
`MENURA_DISABLE_EXTENSIONS` so the downgrade path is covered. Both runs send
1 MiB and check the SHA-256 of what came back.

```bash
./tools/e2e.sh
```

In the full run the harness also drops both sockets with `reconnect()` after
384 KiB while it keeps sending, and requires the transfer to finish byte exact
over the new sockets: no duplicate bytes, no gap, no stream close. The event
callback reads and sends from inside itself, which proves the client can be
called back into while it is delivering an event.

`tools/jsclient.cjs` is a second, independent client: about 150 lines of plain
node that speak stock WISP 2.1 with no shared code. It checks the relay
throughput against something other than the Rust harness.

`tools/wispcheck.mjs` does one complete stock exchange (INFO, CONNECT,
CONTINUE, DATA, bytes back) against the local relay and against every public WISP
relay that answers, one line per relay. `tools/gate.sh` runs fmt, clippy with
`-D warnings`, the workspace tests and the wasm build.

```bash
node tools/wispcheck.mjs ws://127.0.0.1:8080/wisp
```

Node 22 or newer provides the global `WebSocket` used here. The wasm module,
the relay, the websocket and the upstream socket are all real; only the page and
the service worker are absent.

### Client contract

- `new MenuraClient(urls[, token])`. Without a token the client mints a 16 byte
  one from `globalThis.crypto`, which is the only sane default: a zero token
  makes the session unresumable.
- `on_event(callback)` receives one JSON object per event. The callback may
  call `read`, `send`, `stats` or `reconnect` while it runs; events are
  queued and delivered with no internal borrow held.
- `send(stream, bytes)` returns a bool. `false` means nothing was written:
  the channel is down, the stream is closed, the 256 KiB send window is full, or
  the stream has no CONTINUE yet and the relay did not negotiate NATIVE. The
  caller must retry the same bytes later. With NATIVE the first write may follow
  CONNECT immediately. Bytes that were written are never lost: the client keeps
  the unacknowledged tail and resends it after a reconnect.
- `read(stream)` returns everything buffered for the stream and returns the
  consumed byte count to the relay as flow credit.
- A stream stays on the channel its CONNECT went out on. `reconnect()` rebuilds
  the sockets, re-pins the streams onto them and sends RESUME with the real
  offsets.
- `stats()` returns JSON: per channel open, RTT in microseconds and negotiated
  extensions, plus the union of extensions and the live stream count.

### Interop evidence

- Stock relay `anura.pro` answers INFO version 2.0 with UDP and MOTD and no
  Menura extensions. That frame is captured in
  `crates/menura-core/tests/fixtures/anura_info.hex` and asserted byte exact,
  including the re-encode.
- A stock relay on Render answers INFO 2.1 and CONTINUE with 128 buffer bytes.
- A stock client against this server does INFO, password auth, CONTINUE, CONNECT
  and echo. A missing password gets CLOSE 0xc2, a wrong one gets 0xc0, and a bad
  key signature gets 0xc1.
- A Menura client gets batching, flow credit and priority lanes. Dropping the
  websocket mid stream and reconnecting with RESUME keeps the upstream socket,
  replays from the client receive offset and closes streams whose offset is
  older than the replay buffer with 0x42 instead of silently skipping bytes.

### Honest limitations

- No real browser page load. The wasm module is executed by node with a real
  websocket, which covers the wasm boundary, the protocol and the relay, but not
  a service worker, a page or a browser websocket implementation.
- Metering and JSON-lines diag ids are negotiated, but no counters shipped.
- The comparison against the host product relay has not run, and integration
  branches are not prepared. The client API above is the surface.
- UDP is relay terminated and stateless per datagram: there is no credit, no
  retry and no ordering, so a lost datagram is lost. The port allowlist is one
  list for the whole relay, not per token.
- Key auth verifies Ed25519 signatures against the configured keys. Several keys
  can be listed at once for rotation, but there is no revocation list, no per key
  identity and no wire level KEY_ROTATION extension: a removed key simply stops
  verifying.
- Replay is bounded at 256 KiB per stream. A client that falls further behind
  than that gets CLOSE 0x42 and has to reconnect the stream from scratch.
- The client send window is 256 KiB per stream. A caller that writes faster than
  the origin accepts gets `false` from `send` and has to wait; nothing is
  queued beyond that window.
- An ack means the relay wrote the bytes to the origin socket, not that the
  origin read them. A relay crash still loses the stream; resume covers network
  loss and connection replacement.
- The egress policy is a connect-time filter, not a sandbox. It checks the
  address it is about to dial and does not stop an upstream from redirecting or
  proxying further. It has no per client allowlist.
- The fairness bucket is per client address at the handshake, so it does not
  shape an already open session. It is off unless `MENURA_RATE_LIMIT` is set,
  and addresses behind one NAT share a bucket. Behind a proxy that terminates the
  connection the relay sees the proxy, not the client. On the Northflank ingress
  one burst of twenty handshakes landed on four pods, so the bucket filled four
  times and the limit diluted by the pod count. Set `MENURA_TRUST_PROXY` behind
  that proxy: the request head is peeked before the bucket runs, so the key
  becomes the last `X-Forwarded-For` hop. The last one, not the first, because
  the edge appends and a client that sends its own header only writes to the left
  of what the edge wrote.
- No WebTransport binding. WebTransport is HTTP/3 over UDP and the current
  ingress passes HTTP/1.1 and HTTP/2 only, so the session request never reaches
  the container. The session entry is TCP shaped today: a TcpStream, a nodelay
  call, a peer address and the head peek. [docs/webtransport.md](docs/webtransport.md)
  names the seam, the raw frame mode that replaces a websocket inside a QUIC
  stream, and the dependency cost.
- Token budgets are per relay process and reset on restart. They are not a
  billing ledger, and the metrics listener is not published by the platform that
  runs the relay.
- Throughput and latency numbers are loopback, plus one run at 40 ms RTT and 0.5
  percent loss. Nothing here measures a real browser or a real network path.
- The bundled wasm client does not send HINTS yet; the Zeolite engine does, from
  the document head it has already read. A relay treats the two identically.
- Server side TLS termination, compression, multipath and no_std are deliberate
  non-goals.
