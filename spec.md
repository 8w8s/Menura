# Menura wire extensions

Version 1, extension set 0.1. This document is normative for Menura peers. Stock
WISP 2.1 behaviour is unchanged and stays the compatibility floor.

## 1. Scope

Menura is a WISP 2.1 transport with negotiated extensions. A Menura peer must be
able to talk to a stock relay with byte-identical stock frames, and a stock peer
must be able to talk to a Menura relay without noticing anything beyond the
stock INFO packet.

Everything below 0x06 is stock WISP 2.1. Everything at 0x06 and above is Menura
and only exists after both sides agreed on the extension in INFO.

## 2. Transport and subprotocol

The transport is a WebSocket carrying binary messages. Each WebSocket message
carries one WISP packet, except when the batch extension is active (section 8).

The client offers these tokens in `Sec-WebSocket-Protocol`, in this order:

1. `wisp`
2. `wisp+menura`

The order matters. Several deployed relays only complete the upgrade when
`wisp` appears in the offer, so `wisp` is always present and always first.

The server echoes exactly one token:

- `wisp+menura` when it supports Menura and the token was offered,
- `wisp` otherwise.

The token the server echoes decides whether extensions may be used. A client
that sees `wisp` behaves like a stock client for the rest of the connection,
with no Menura bytes on the wire. A server that sees only `wisp` offers no
Menura extension in INFO.

## 3. Packet layout recap (stock)

Every packet starts with a 5 byte header: 1 byte type, 4 byte little endian
stream id.

| Type | Name | Payload |
| --- | --- | --- |
| 0x01 | CONNECT | stream type u8 (0x01 TCP, 0x02 UDP), port u16 LE, hostname UTF-8 to end |
| 0x02 | DATA | opaque bytes to end |
| 0x03 | CONTINUE | buffer remaining u32 LE |
| 0x04 | CLOSE | reason u8 |
| 0x05 | INFO | major u8, minor u8, extension entries to end |
| 0x0e | HINTS | count u8, then per entry: port u16 LE, host UTF-8, terminator 0x00 |

Stream id 0 is the handshake stream. INFO, HINTS and the session credit
CONTINUE travel on stream 0.

HINTS is one way: the client names hosts it expects to need, the relay dials
them and keeps the sockets warm, and it never answers, not even to say whether
a dial worked. See section 16.

Close reasons used here: 0x02 voluntary, 0x04 incompatible extensions, 0x41
invalid info, 0x42 unreachable, 0x48 blocked, 0x49 throttled, 0xc0 bad
credentials, 0xc1 bad signature, 0xc2 auth required. Unknown reason bytes are
preserved verbatim.

0x48 blocked means the relay declined the target on policy grounds, for example a
CONNECT to a loopback, private or otherwise non public address, or to a port the
operator did not allow. It is sent instead of a TCP attempt, and the client must
treat it as final for that stream: retrying the same host and port on the same
relay is pointless.

## 4. Extension entries

INFO carries a sequence of extension entries:

    id     u8
    length u32 little endian
    data   length bytes

An entry with an unknown id is ignored by both sides. This is how stock peers
survive a Menura INFO, and how future extensions stay additive.

## 5. Extension registry

| Id | Name | Direction | Meaning |
| --- | --- | --- | --- |
| 0x01 | UDP | both | UDP streams are supported; the server advertises it only when it will accept one |
| 0x02 | PASSWORD | both | password auth; server metadata byte 1 = required, client metadata = `len u8, username, password` |
| 0x03 | KEY | both | key auth; server metadata = `required u8, algorithms u8, challenge`, client metadata = `len u8, username, algorithm u8, public_key[32], signature[64]` |
| 0x04 | MOTD | server | UTF-8 message of the day |
| 0x05 | STREAM_OPEN | server | server confirms stream open with CONTINUE |
| 0x40 | RACING | both | connection racing accepted |
| 0x41 | PICKING | both | RTT based channel picking accepted |
| 0x42 | PRIORITY | both | priority lanes accepted |
| 0x43 | RESUME | both | resume accepted; client metadata = 16 byte token |
| 0x44 | METERING | both | reserved, no payload defined |
| 0x45 | DIAG | both | reserved, no payload defined |
| 0x46 | BATCH | both | batch envelope accepted |
| 0x47 | FLOW | both | WINDOW_UPDATE credit accepted |
| 0x48 | NATIVE | both | NativeTransit: HALF_CLOSE, ABORT, DATA before CONTINUE |
| 0x49 | HINTS | both | warm pool hint packet 0x0e; the server advertises it only when it has a token table |

Ids 0x06 to 0x3f stay clear for future stock revisions. Menura owns 0x40 to
0x4f. Any id outside the table is ignored.

## 6. Negotiation

1. Server sends INFO first, immediately after the upgrade, before reading
   anything. It lists the extensions it offers.
2. Client reads INFO, intersects the server set with its own, and records the
   result. It sends its own INFO listing only extensions it wants active.
3. Effective set = server offer ∩ client wish. Nothing outside the effective
   set may appear on the wire in either direction.
4. Version = min(server, client) per component. Clients and servers here speak
   2.1 and accept 2.0 from stock relays.
5. If the client requires an extension that the intersection lacks, it closes
   with reason 0x04 incompatible extensions and falls back to a stock relay or
   a stock connection.

A mandatory extension is a per-connection policy decision by the caller. The
core API exposes `negotiate(server_info, client_wish, required)`, which returns
the effective set or an incompatibility error. Required is empty everywhere in
this repository by default, so any stock relay works.

Fallback is silent and byte-clean: if the effective set is empty, no Menura
packet type, no batch envelope and no credit packet is ever emitted.

## 7. Menura packet types

All use the same 5 byte header. Ids start at 0x06.

### 0x06 WINDOW_UPDATE

    stream u32, credit u32 little endian

Adds byte credit to a stream. Only after FLOW is negotiated.

### 0x07 RESUME

    stream u32 = 0 (unused)
    then N times 20 bytes:
      stream      u32
      recv_offset u64 little endian
      send_offset u64 little endian

Sent by the client immediately after reconnecting and re-sending INFO with the
same token. The ids decide which upstream sockets survive; `recv_offset` is where
the replay starts for each surviving stream; `send_offset` is informational, the
relay counts bytes it received itself.

### 0x08 PING

    stream u32 = 0, nonce u64 little endian

Sent by either side to sample round trip time. Used by channel picking.

### 0x09 PONG

    stream u32 = 0, nonce u64 little endian

Echo of the nonce.

### 0x0a PRIORITY

    stream u32, class u8 (0 navigation, 1 script, 2 image, 3 other)

Declares the lane of a stream. Unknown class bytes map to 3.

### 0x0b RESUME_ACK

    stream u32, applied u64 little endian

Cumulative acknowledgement: the relay has written `applied` bytes of this
stream's DATA to the origin. Sent in answer to a RESUME and again every 64 KiB of
applied bytes, so the client can forget the part of its send window that can no
longer be lost. A client must ignore an `applied` value larger than what it
wrote; the count never goes backwards.

### 0x0c HALF_CLOSE

    stream u32

No more request bytes on this stream. Only after NATIVE is negotiated. The relay
writes nothing more to the origin, shuts down the write half so the origin sees
EOF, and answers with RESUME_ACK carrying the final applied offset. That answer is
the delivery evidence a browser engine needs: it proves the request body reached
the origin without closing the stream and losing the response half.

### 0x0d ABORT

    stream u32, reason u8

Cancel this stream now. Only after NATIVE is negotiated. The relay drops the
upstream socket and answers CLOSE with the same reason. The WebSocket and every
other stream stay up, so a page that cancels one image does not lose the rest.

## 8. Batch envelope

Active only when BATCH is in the effective set. A WebSocket binary message then
contains one or more packets:

    repeated: length u32 little endian, packet bytes

An empty message is invalid. A message whose lengths do not land exactly on the
end is invalid and closes the connection. The sender may coalesce up to 64
packets per message. Order inside a message is preserved, so HEADERS-like
ordering guarantees survive coalescing.

A receiver that has not negotiated BATCH treats the message as a single packet.
Batching is therefore invisible to stock peers and must never be used with them.

## 9. Flow control

Active only when FLOW is in the effective set. Each stream starts with byte
credit equal to the server's configured window, sent as a WINDOW_UPDATE right
after the CONTINUE that opens the stream. Stock CONTINUE still reports packet
buffer space and stays meaningful for stock peers.

Rules:

- A sender must not emit more DATA bytes on a stream than its outstanding
  credit.
- A receiver that consumed n bytes sends WINDOW_UPDATE with credit n.
- Credit is saturating: it never wraps. A peer that returns more credit than it
  was granted is clamped to the window.
- Streams never share credit. A fast stream cannot spend a slow stream's
  window.

FLOW bounds what the relay may hold for a client. The other direction is bounded
by the client on its own: the reference client keeps at most 256 KiB of written
but unacknowledged bytes per stream and refuses to write more until RESUME_ACK
catches up. That window is what makes a resend after a drop exact.

## 10. Resume

Active only when RESUME is in the effective set.

The client generates a 16 byte token per session and sends it as the metadata of
extension 0x43 in its INFO. The server keys its session registry on that token.

Lifecycle:

1. Client sends INFO with token, server registers the session.
2. Streams open normally.
3. The WebSocket dies. The server keeps the session and every upstream socket
   alive for the resume TTL (default 30 seconds).
4. Client reconnects, offers the same token, sends INFO, then RESUME with the
   live stream ids and its offsets.
5. Server re-attaches: streams listed in RESUME stay, streams the server still
   holds but RESUME does not list are closed, streams listed but unknown get
   CLOSE 0x42 unreachable.
6. No RESUME arrives within the TTL: every stream is closed and the session is
   dropped from the registry.

Replay: the relay keeps the last 256 KiB it sent per stream. On RESUME it
re-emits the buffered bytes from the offset the client reports, so a client that
already consumed part of the stream gets only the tail it missed.

`recv_offset` counts bytes the client has received on that stream, not bytes it
has handed to the application. Bytes buffered but not read still count as
received, which is what keeps a resumed stream contiguous.

If `recv_offset` is older than the start of the replay buffer, or ahead of what
the relay has sent, the gap cannot be repaired: the relay answers CLOSE 0x42
unreachable for that stream instead of skipping bytes, and the client has to open
a fresh stream.

Resume covers both directions, and they are repaired differently:

- Downstream, the replay buffer above does the work.
- Upstream, nothing on the relay can be trusted to have arrived, so the client
  keeps everything it wrote and has not yet seen acknowledged, and resends that
  tail on the new socket right after the RESUME packet. The relay writes it to
  the same upstream socket, in order, after whatever it already applied.
- The resend point comes from RESUME_ACK. The relay does not send it inline when
  it handles RESUME: it queues an ack request on the stream's own command lane,
  so the ack is emitted only after every DATA packet queued before it has been
  written. Acking early would make the client skip bytes the relay had accepted
  but not yet applied.
- A client byte is counted as applied once `write_all` to the origin returned.
  A relay crash therefore still loses the stream; resume survives network loss
  and connection replacement, not process loss.

Security rules: the token is a bearer secret for the session. It is never
logged. A token that is not exactly 16 bytes, or one that is all zeroes, is
ignored, which keeps that connection out of the registry entirely so no other
connection can attach to it. Clients must regenerate tokens per session and per
credential.

Malformed input never leaves the stream hanging: an undecodable frame or a bad
batch envelope is answered with CLOSE 0x81 on the handshake stream and the
connection is closed.

## 11. Priority lanes

Four lanes, strict priority, lower class first: navigation, script, image,
other. A writer drains the highest class that has work at the moment of the
write, and coalesces within the batch window. Strict priority is only safe
because flow control bounds a stream's outstanding bytes, so a chatty stream
cannot hold the socket forever.

Lane assignment is per stream, default 3. Unassigned or unknown streams go to
lane 3.

## 12. Metering and diagnostics

Reserved. 0.1.0-alpha negotiates both ids and sends nothing behind them. The
shape below is the intended design, kept here so a later version can implement it
without a new round of negotiation.

METERING exposes per channel bytes in, bytes out, RTT samples, last RTT in
microseconds, and resume count. DIAG exposes the same data plus per stream
counters as JSON lines, one object per line:

    {"kind":"channel","id":0,"bytes_in":123,"bytes_out":456,"rtt_samples":4,"rtt_micros":900,"resumes":0}

Field names are stable. New fields may be added, existing fields may not change
meaning.

## 13. Security

- Auth is enforced before any stream opens. With a password configured, a client
  that does not present extension 0x02 gets CLOSE 0xc2, and a wrong secret gets
  CLOSE 0xc0. Comparison is constant time over the password bytes.
- Key auth (0x03) is Ed25519, algorithm id 0x01. The challenge is 32 random
  bytes per connection. The signature covers the challenge and is checked with
  strict verification against the public key the operator configured. No KEY
  entry gets CLOSE 0xc2; a wrong signature, a foreign public key, an unknown
  algorithm or a malformed metadata blob gets CLOSE 0xc1. One key per server, no
  rotation, no revocation list.
- Menura never terminates TLS to destinations. The encrypted bytes stay
  encrypted end to end; the relay only sees ciphertext and the destination
  hostname.
- Resume tokens are bearer secrets. They are not logged, not echoed in INFO, and
  not written to diagnostics output.
- A server must not enable an extension it did not advertise, and must not
  accept an extension the client did not list. Extensions that arrive when not
  negotiated are a protocol error.

## 14. Not in this version

Tunnel compression, server side TLS termination, multipath upstreams, wire level
key rotation, replay buffers larger than 256 KiB, and server side deduplication of
client bytes across a resume. UDP is stock WISP, so it is implemented rather than
extended: the relay advertises 0x01 and accepts UDP CONNECT for its configured
ports, with the same egress policy as TCP.

## 15. NativeTransit (0x48)

NativeTransit is the browser engine's fast path: a resource that does not need
rewriting is transported as bytes, one stream per subresource. That makes the
round trip between CONNECT and CONTINUE the dominant cost, so NATIVE changes one
rule of stock WISP:

- With NATIVE in the effective set, a client MAY send DATA for a stream it has
  just opened with CONNECT, before the relay's CONTINUE arrives, up to 64 KiB per
  stream.
- The relay MUST hold those bytes in order and write them to the origin once the
  upstream is open, and MUST still send CONTINUE as usual.
- Early bytes count as sent for RESUME_ACK, replay and every other rule; they are
  not a separate credit bucket.
- If the dial fails, the relay closes the stream with the dial reason and the
  client must treat the early bytes as never applied.
- Past 64 KiB before CONTINUE the relay closes the stream with 0x49 throttled and
  discards the excess.
- Without NATIVE, DATA before CONTINUE is a protocol violation: the relay closes
  that stream with 0x81 client error and leaves the connection alone.

The 64 KiB budget is what keeps the extension honest: a client cannot use the
window before CONTINUE as a licence to queue unbounded bytes for a host that may
never answer. It is one full request for anything a browser opens.

## 16. HINTS (0x49)

A CONNECT pays a name lookup and a TCP handshake. A client that has just read a
document knows which hosts it is about to need, so it can name them before the
browser asks, and the next CONNECT for one of them starts on a socket that is
already open.

Rules, all of them load bearing:

1. HINTS requires a credential. A session without a token gets CLOSE 0xc2 on
   the handshake stream, because a warm pool driven by an unauthenticated
   handshake is an SSRF amplifier.
2. The relay advertises 0x49 only when it has a token table, so a client can
   offer hints only when the relay will take them.
3. Warming runs the same egress policy as a CONNECT, on the resolved addresses,
   so a hint cannot reach loopback, private, CGNAT or any other non public
   address that a CONNECT could not reach.
4. Every entry is dialled, never forwarded, and no result is reported back: no
   packet, no reason. Reuse does change the latency of the CONNECT that follows a
   hint, so a client can tell a warm socket from a cold one. What it never gets
   is a per entry answer: a refused hint, a dropped hint and an allowed one look
   the same.
5. Caps: 16 entries per packet, a 64 entry session budget that refills one
   entry every 5 seconds so a session that lives for hours keeps working, 64
   sockets in the pool across all hosts, 2 sockets per host and port so one
   origin a client keeps naming cannot own the pool, 10 second lifetime, 5
   second dial timeout. A hint beyond a cap is dropped, never queued, and a
   hint for a host that already holds its two sockets costs no dial.
6. A warm socket is handed to a CONNECT only if it is younger than the
   lifetime and the origin has not closed it. A stale or closed socket is
   dropped and the CONNECT dials as it normally would.
7. A torn entry or a missing terminator is a protocol error: CLOSE 0x81 once on
   the handshake stream, not a silently shorter list. An empty list is a no-op: no
   close, no dial.
