# WebTransport binding

Status: not implemented. This note records the seam, the work and the reason it was
not built, so the next round does not have to rediscover any of it.

## Why it is not in this version

The relay runs behind an edge that speaks HTTP/1.1 and HTTP/2 only. WebTransport is
HTTP/3 over UDP, so the session request never reaches the container no matter what the
binary does. A binding could be proven on loopback and still be dead code in the one
place it would be used, and an unverifiable transport is worse than an absent one.
It is also not a one-file change, see the seam below.

## What is welded to TCP today

- `session::serve` takes a `TcpStream` and does three TCP things before the session
  body: `set_nodelay`, `peer_addr`, and the 8 KiB head peek in
  `answer_plain_probe` that answers platform health probes and rejects a wrong path
  secret before the upgrade.
- The session sink and source are `WebSocketStream<TcpStream>` aliases. Every
  packet is bytes; the websocket is only the envelope.
- The upstream side is already transport free: tokio `TcpStream` for TCP and
  `UdpSocket` for datagrams. Nothing there changes.

## The seam

1. Split `serve` into `serve_over<S: AsyncRead + AsyncWrite + Unpin + Send>(stream,
   peer, ...)` plus a thin TCP entry point that keeps `answer_plain_probe`. A
   WebTransport stream has no platform health probe arriving on it, so the peek stays
   on the TCP path and out of the generic one.
2. Do not run a websocket handshake inside a QUIC stream. That is double framing for
   no benefit. The honest shape is a raw frame mode: a 4 byte little endian length
   prefix, then the packet bytes, one bidirectional stream per session. Negotiate it
   with a query parameter on the WebTransport request (`?framing=raw`), because
   there is no websocket subprotocol to offer.
3. `wtransport` hands out a `SendStream` and a `RecvStream`, not one object that is
   `AsyncRead + AsyncWrite`. A small duplex adapter is needed: `poll_read` drives the
   receive half, `poll_write` drives the send half, and `poll_flush` / `poll_shutdown`
   map onto `finish`.
4. A second listener: `wtransport::Endpoint::server` with a TLS certificate and
   `h3` ALPN, then `accept_bi` per session. Certificates would follow the pattern the
   config already uses: `MENURA_WEBTRANSPORT` for the address, a PEM pair in
   `MENURA_WEBTRANSPORT_CERT` / `MENURA_WEBTRANSPORT_KEY`, and a self signed pair
   generated at startup when both are unset, with a warning that no browser will
   trust it.
5. Client side is the bigger half. `menura-client` is a wasm websocket wrapper, and
   Zeolite has exactly one websocket shaped seam in `app/src/transport.ts`. A
   WebTransport path means a second framing implementation in the wasm crate and a
   second branch in the engine, which is why this is a lane and not a patch.

## What it costs

- A new dependency tree. The workspace has no TLS dependency today; quinn, rustls and
  a certificate generator add roughly a hundred crates to `Cargo.lock` and a few
  minutes to a cold build.
- The accept path is where the cap, the fairness bucket, the path secret, the
  handshake timeout and the connection counters live. A second listener either shares
  that code by moving it into the session entry point, or silently grows a second
  policy that drifts.
- Verification. Loopback with a self signed cert proves the framing and the session
  handshake. It does not prove the thing anyone cares about, which is a browser
  reaching the relay over HTTP/3 through a real edge.

## What would make it worth building

An ingress that passes HTTP/3, or a host where the container is directly reachable
over UDP. At that point the order is: raw framing first, the shared accept checks
second, the wasm client third, and Zeolite last behind its existing transport seam.
