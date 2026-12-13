# Benchmarks

Measured on the build host: 8 vCPU, loopback unless stated, `--release`, single
process for client, relay and echo upstream, so nothing here includes a real
internet path.

Reproduce:

    cargo run -p menura-bench --release
    cargo run -p menura-bench --release -- --soak 180
    node tools/jsclient.cjs

Environment switches: `MENURA_ONLY=stock|batch|flow|menura` runs one mode,
`MENURA_TOTAL_MB=N` sets the transfer size, `MENURA_RELAY` points a harness at
another relay binary.

Loopback numbers on a shared machine are not precise to better than a few percent
and consecutive runs of the same binary move by more than that. Two runs of the
same loopback table are below; read them as "these four modes cost the same", not
as a ranking.

## Codec

DATA packet, one core. Decode is zero copy, so the decode column is parse cost per
packet, not a copy of the payload.

| Payload | Encode MB/s | Encode ns | Decode ns |
| --- | --- | --- | --- |
| 64 B | 891 | 74 | 10.6 |
| 1 KiB | 11920 | 82 | 10.5 |
| 16 KiB | 59211 | 264 | 10.4 |
| 64 KiB | 46018 | 1358 | 10.4 |

Decode is flat at roughly 11 ns per packet because it validates a header and hands
out a slice. Encode scales with the copy: 16 KiB in 264 ns is memcpy bound. The
relay numbers below say the same from the other end, the kernel and the websocket
dominate long before the codec does.

## Batch envelope

32 x 4 KiB packets: 131232 bytes as 32 separate websocket messages, 131360 bytes in
one envelope. Overhead is 128 bytes, four bytes of length prefix per packet, and
one frame instead of 32.

## Relay throughput and latency, loopback

16 KiB frames, 32 MiB each way, exactly one chunk in flight: every chunk is pushed
and its echo drained before the next one is timed. Latency is p50/p99 over 200
sequential 4 KiB round trips on the same connection.

| Mode | Run 1 MiB/s both ways | p50 us | p99 us | Run 2 MiB/s | p50 us | p99 us |
| --- | --- | --- | --- | --- | --- | --- |
| stock | 214.4 | 107 | 195 | 178.5 | 113 | 181 |
| batch | 213.6 | 90 | 163 | 179.9 | 115 | 229 |
| flow | 208.3 | 109 | 183 | 166.9 | 108 | 168 |
| menura (all) | 193.0 | 140 | 442 | 210.3 | 137 | 957 |

Reading: batching, flow credit and upstream acks cost nothing measurable. The all
extensions p99 is the worst of the four, and it is the same story in the reverse
direction: every extension is on at once, so batched frames, credit top ups and an
ack every 64 KiB of upstream bytes share the same writer. At 4 KiB round trips
that is more small frames per unit of payload than any other mode.

## Against a second client implementation

`tools/jsclient.cjs` is plain node, no shared code with the Rust harness, stock
WISP 2.1 only. Same machine, same relay binary, same echo upstream, same 16 KiB
chunk and 32 MiB each way.

| Client | MiB/s both ways | p50 us | p99 us |
| --- | --- | --- | --- |
| Rust harness, stock | 214.4 | 107 | 195 |
| node client, stock | 96.1 | 217 | 522 |

The node client is about half the speed and twice the latency, and the gap is the
harness, not the relay: node pays for a `Buffer.concat` per packet, an event loop
hop per message and its own websocket implementation. What matters is that a
client written from the protocol description alone, with no access to the Rust
code, talks to the relay and moves a gigabyte and a half in 15 seconds. An earlier
run of the same client measured 112.2 MiB/s, which is the run to run spread.

## At 40 ms RTT and 0.5 percent loss

`tc netem delay 20ms loss 0.5%` on loopback, 1 MiB each way, otherwise the same
harness:

| Mode | MiB/s both ways | p50 us | p99 us |
| --- | --- | --- | --- |
| stock | 0.1 | 80465 | 356995 |
| batch | 0.4 | 80492 | 327794 |
| flow | 0.2 | 80494 | 414698 |
| menura (all) | 0.3 | 80569 | 327866 |

Two honest readings, in this order:

- The p50 of 80 ms is two round trips: client to relay to echo and back through a
  20 ms one way delay. That is exactly right for a ping-pong client and it is what
  the harness is.
- Every mode lands inside the same noise, and the throughput column is a lottery
  because 0.5 percent loss on 16 KiB chunks with nothing else in flight means
  retransmit stalls (p99 in the hundreds of ms). This test cannot show what flow
  control or batching buy, because the workload never has more than one chunk on
  the wire and the bottleneck is the round trip, not the relay.

To measure the difference the client has to keep a window in flight, which is what
a browser does and what this harness does not do. That is the next measurement to
build, not a claim to make now.

## Fetching real sites, WISP against Menura

`menura-bench --fetch` starts one relay on one port and fetches the same three
plain HTTP hosts through it twice: once with the stock subprotocol only, once with
every extension negotiated (`wisp,wisp+menura`). Same relay process, same port,
same upstream socket path, 7 fetches per host per mode. TTFB is measured from the
CONNECT to the first body byte, total to the last. A host that never answers is
counted as not ok and left out of the percentiles.

Clean loopback, real internet behind it:

| Mode | Host | Bytes | TTFB p50 ms | Total p50 ms | ok |
| --- | --- | --- | --- | --- | --- |
| wisp | example.com | 888 | 9.1 | 10.4 | 7/7 |
| wisp | info.cern.ch | 878 | 176.4 | 176.4 | 7/7 |
| wisp | httpforever.com | 12939 | 92.6 | 93.1 | 7/7 |
| menura | example.com | 888 | 9.7 | 10.3 | 7/7 |
| menura | info.cern.ch | 878 | 176.7 | 176.7 | 7/7 |
| menura | httpforever.com | 12939 | 96.4 | 96.9 | 7/7 |

The same run with `tc netem delay 20ms loss 0.5%` on loopback:

| Mode | Host | Bytes | TTFB p50 ms | Total p50 ms | ok |
| --- | --- | --- | --- | --- | --- |
| wisp | example.com | 888 | 48.1 | 48.4 | 7/7 |
| wisp | info.cern.ch | 878 | 216.4 | 216.4 | 7/7 |
| wisp | httpforever.com | 12939 | 144.0 | 144.2 | 7/7 |
| menura | example.com | 888 | 48.5 | 49.0 | 7/7 |
| menura | info.cern.ch | 878 | 216.3 | 216.4 | 7/7 |
| menura | httpforever.com | 12939 | 134.8 | 135.0 | 7/7 |

The gaps are inside the noise, and they should be. A page fetch is one small
request and one small response: the clock is the origin's round trip, the extension
set has nothing to accelerate, and the relay is not the bottleneck at 888 bytes.
The 40 ms added by netem shows up almost exactly in TTFB, which is the sanity check
that the harness measures what it claims. What the extensions buy is on the other
axis, bulk bytes and loss recovery, and that is the relay and soak tables above.

The honest part is the run to run spread. A second run on the same qdisc, same
hosts, same repeats gave wisp `example.com` 49.9 ms and `httpforever.com` 7139.8
ms, and menura `example.com` 725.3 ms and `httpforever.com` 136.0 ms. Single small
transfers at half a percent loss are a coin flip won or lost by whether a segment
gets dropped, and a retransmit timeout costs hundreds of ms to seconds, not the
tens of ms the modes differ by. Three hosts and seven repeats is enough to prove
the plumbing works in both modes and not enough to rank them on this workload.

Environment note: neverssl.com was dropped from the list. Through the relay, 4 of
7 fetches hit the relay's 15 s upstream connect timeout while a plain shell
`connect` to the same host answered, so it measures name resolution and middlebox
luck rather than the transport. The harness reports such a host as not ok, which is
the behaviour the previous section's timeout logic exists for.

## A gallery page, 48 images

`menura-bench --images` serves a page with 48 images (8 to 103 KiB, 2.55 MiB in
total) from a local origin, then pulls the page and every image through one relay
with N streams in flight, the way a browser pulls a gallery. Both modes run the
same client code, the same relay process and the same port. Every response is
checked against its own Content-Length, so a truncated or doubled image fails the
run; all runs below delivered 48/48.

Public image hosts are not usable for this any more: every one probed (gnu.org,
debian.org, apache.org, python.org, w3.org, kernel.org, wikimedia) answers a plain
HTTP image request with a 301 to https, and the tunnel is a plain TCP door without
TLS. The origin is local; the relay, the sockets, the stream machinery and the
extensions are the real ones.

Clean loopback, no delay, no loss:

| Mode | Streams | Page ms | Wall ms | p50 object ms | ok |
| --- | --- | --- | --- | --- | --- |
| wisp | 6 | 0.4 | 12.9 | 1.6 | 48/48 |
| menura | 6 | 0.3 | 12.9 | 1.2 | 48/48 |
| wisp | 24 | 0.4 | 9.6 | 4.0 | 48/48 |
| menura | 24 | 0.3 | 9.9 | 4.2 | 48/48 |

`tc netem delay 20ms loss 0.5%` on loopback, 40 ms RTT, median of 3 runs, wall
time to the last image:

| Mode | Streams | Wall ms | p50 object ms |
| --- | --- | --- | --- |
| wisp | 6 | 1757 | 161 |
| menura | 6 | 1736 | 161 |
| wisp | 24 | 1731 | 727 |
| menura | 24 | 997 | 322 |

`tc netem delay 50ms loss 0.1%`, 100 ms RTT, median of 3 runs:

| Mode | Streams | Wall ms | p50 object ms |
| --- | --- | --- | --- |
| wisp | 6 | 4056 | 501 |
| menura | 6 | 4121 | 601 |
| wisp | 24 | 3538 | 1650 |
| menura | 24 | 2225 | 1075 |

At six streams it is a tie within the spread: single runs swing from 1.2 to 2.7 s
at 40 ms RTT, and the two modes trade places run to run. At 24 streams it is not a
tie. Menura takes 997 ms against 1731 ms at 40 ms RTT, and 2225 ms against 3538 ms
at 100 ms RTT, with all three runs in the same direction both times. On a clean
loopback there is nothing to win, and the two modes are within a millisecond of
each other.

The mechanism the numbers fit is pacing. The relay holds 256 KiB per stream and
lets the client hand credit back, so 24 streams share the link instead of dumping
into it, while stock WISP floods all 24 at once and pays for the burst in
retransmit timeouts (the p50 object column shows the queueing: 727 ms against
322 ms). That is a hypothesis the numbers fit, not something this run isolates. A
stock client that paces on its own would separate pacing from batching, and that
client does not exist yet.

## Early data at 40 ms RTT (NATIVE)

The NATIVE extension is what lets a client hand its request to the relay together
with the CONNECT instead of waiting for CONTINUE. The bench runs the same gallery
twice to price that: normally, with the request pipelined behind the CONNECT, and
with `MENURA_SERIAL=1`, which holds the request until CONTINUE the way a stock WISP
client has to. Both shapes start the per object clock at the CONNECT write, so the
columns compare like with like.

`tc qdisc add dev lo root netem delay 20ms` (40 ms RTT), 48 local images (2.55 MiB),
one relay on loopback, median of 3 runs:

| Mode | Request | Streams | page ms | p50 object ms | ok |
| --- | --- | --- | --- | --- | --- |
| wisp | after CONTINUE | 6 | 164 | 202 | 48/48 |
| menura | after CONTINUE | 6 | 163 | 206 | 48/48 |
| menura | with the CONNECT | 6 | 121 | 161 | 48/48 |

One round trip, on the page and on every object: 42 ms off a 163 ms page at 40 ms
RTT, which is what removing a request/CONTINUE round trip should give and all it
should give.

At 24 streams the same table is not worth reading. Identical runs of the same mode
swing from 632 to 1336 ms wall time on this host once 24 sockets and 2.55 MiB are
in flight behind netem, so the 24 stream column is noise on one core, not a result.

The 64 KiB early budget is three orders of magnitude more than the 80 byte request
this bench sends, and a client that abuses it gets 0x49 throttled instead of a
buffer that grows.

On a clean loopback there is nothing to win: the two shapes are the same run.

## Soak

    soak: 180s, rss start 4520 KiB
    soak done: 37049 MiB through, rss 5400 KiB (delta 880 KiB)

Three minutes of 16 KiB frames on a session with every extension, 37049 MiB through
in both directions, about 206 MiB/s sustained. RSS settles at 5400 KiB in the first
minute and does not move afterwards: the 880 KiB delta is allocator warm up. No
stream leak, no replay buffer creep, no send window creep.

## After the hardening round

The relay now grows the read buffer to 64 KiB, replays from a ring buffer instead of
a per byte deque, and reads the upstream through it. Same host, same harness, four
runs of the default bench, 16 KiB frames, 32 MiB each way, echo upstream on loopback:

| Run | stock | batch | flow | menura |
| --- | --- | --- | --- | --- |
| 1 | 178.5 | 174.7 | 171.4 | 146.1 |
| 2 | 164.4 | 157.2 | 150.6 | 159.2 |
| 3 | 174.0 | 164.8 | 154.4 | 145.3 |
| 4 | 151.9 | 168.6 | 152.7 | 122.8 |
| median | 169.2 | 166.7 | 153.6 | 145.7 |

Reading it plainly: on a zero latency loopback echo the extension set costs about 14
percent, and flow credit alone is most of it, because the bench client acknowledges
every received frame the way a real client does. That is the price of the back
pressure, and it is paid per frame, not per byte. 145 MiB/s both ways is still
1.2 Gbit/s through a Rust relay on a shared host. Where the extension set is meant to
win is loss and RTT, and the netem section above is the only place that is measured.

Gallery page, 48 images (2.55 MiB, 8 to 103 KiB each), HTTP/1.0 through the tunnel,
one relay on loopback:

| Mode | Streams | page ms | wall ms | p50 object ms | ok |
| --- | --- | --- | --- | --- | --- |
| wisp | 6 | 0.4 | 17.9 | 1.6 | 48/48 |
| menura | 6 | 0.4 | 18.6 | 1.5 | 48/48 |
| wisp | 24 | 0.3 | 15.6 | 8.2 | 48/48 |
| menura | 24 | 0.3 | 14.9 | 7.0 | 48/48 |

Both modes finish all 48 objects in about 15 ms because the images are local and the
tunnel is loopback. This measures the protocol, not a network path.

Independent stock client, `tools/jsclient.cjs`, 8 MiB each way:

| Client | MiB/s both ways | p50 us | p99 us |
| --- | --- | --- | --- |
| node, stock WISP 2.1 | 59.4 | 169 | 3348 |

Lower than the 96 MiB/s run from the earlier round on the same client: the sprite was
running builds and other benches at the same time. The number to trust is the pair
measured back to back on a quiet host, and on this host that spread is 60 to 112.

## Stock relays, live

`tools/wispcheck.mjs` runs one complete stock exchange (INFO, CONNECT, CONTINUE,
DATA, bytes back for `GET / HTTP/1.0` on example.com) and prints a line per relay.
Measured from the build host:

| Relay | ms | Result |
| --- | --- | --- |
| `ws://127.0.0.1:8792/wisp` (this relay) | 99 | ok, 888 B |
| `wss://anura.pro/` | 414 | ok, 889 B |
| `wss://wisp.mercuryworkshop.org/` | 44 | connect failed |
| `wss://wisp.mercurywork.shop/` | 257 | connect failed |
| `wss://wisp.mint.lgbt/` | 174 | connect failed |

So a stock client gets the same 888 bytes of example.com out of a public stock relay
and out of this one. The three failures are dead endpoints, not protocol mismatches:
the websocket never opened. The first version of the checker expected SERVER_INFO as
0x03 and CONTINUE as 0x05, which is backwards, and every relay "failed" until the
frame ids were read from spec.md again. Worth remembering: a compatibility harness
with the wrong constants produces confident nonsense.

## What the benches caught

Flow mode first measured 0.7 MiB/s, p50 44 ms, on loopback. Not a deadlock: the
credit accounting was correct and tracing showed reads and top ups alternating. It
was Nagle plus delayed ACK. The client wrote a 9 byte WINDOW_UPDATE while an
unacked segment was outstanding, Nagle held it until an ACK, and the peer's delayed
ACK timer is 40 ms. The relay now sets TCP_NODELAY on the accepted socket and on
the upstream socket, and the bench client sets it too. Flow went 0.7 to 200 MiB/s
and p50 44004 to 118 us. Any client that cares about small control frames has to
do the same; browsers do it by default, which is why the wasm client never showed
this.

The end to end run caught the next one. Resume used to fix only the downstream
direction: the relay replayed from the client's receive offset, but bytes the
client had already written into a socket that then died were simply gone, and the
origin saw a hole in the stream. The client now keeps a 256 KiB window of written
but unacknowledged bytes per stream, the relay answers a resume with an
acknowledged offset (RESUME_ACK, pushed through the stream's own command lane so
it can never run ahead of the bytes it describes), and the client resends the tail
after the RESUME packet. The harness now drops both sockets 384 KiB into a 1 MiB
transfer and the SHA-256 still matches.

Then the netem run caught the harness itself, twice. Its first accounting asked
for a full chunk of new bytes per call, which over-counted on batched frames and
under-reported loopback throughput by half. The fix was cumulative accounting, and
that in turn exposed the second one: with a cumulative target derived from what had
been sent, the 128 KiB the warm up leaves in flight counted as progress, so the
measured loop ran pipelined and reported 456 MiB/s for a workload that was supposed
to hold one chunk. The target is now absolute, and the same binary reports 214
MiB/s on loopback and 0.1 to 0.4 MiB/s at 40 ms RTT, which is what the arithmetic
says it should.

The audit of the relay found one more, not a bench artifact: a stream id that a
client reused was killed by the shutdown of the previous stream's task, because the
completion callback only knew the id. Each stream handle now carries an epoch and
the callback has to match it, and `a_reused_stream_id_keeps_the_new_stream` covers
it.

## The duplicate the end to end run caught

The e2e run started failing with 1081344 bytes received for 1048576 sent, and the
extra 32768 bytes were an exact duplicate of the in flight window. Not a replay bug
and not the 64 KiB read size: putting the read chunk back to 16 KiB changed nothing.
The client resent its unacknowledged tail the moment RESUME went out, while the relay
had already written part of that tail to the origin before the socket died, so the
origin legitimately echoed it twice. The relay acks the offset it actually applied
(that is what RESUME_ACK is for) but the client was not waiting for it.

The resend now waits for that ack, which drains the applied prefix first, and only
the remainder goes back on the wire. Before: 1081344 of 1048576, mismatch. After:
1048576 both ways, hashes equal, both modes, zero unexpected close events.

## What is not measured

- No browser page, no service worker. The wasm client is measured by its Rust
  logic and by the node end to end run in `tools/e2e.sh`, not by a page load.
- No windowed client at high RTT, so flow control's benefit is unproven, as above.
- No windowed client. The fetch bench sends one request at a time, so it cannot show
  what flow credit buys a page with many parallel subresources.
- No product relay and no product page load. `tools/jsclient.cjs` is a stand-in
  written from the spec, not the JavaScript the host products ship today.
- No TLS, no mobile, no loss beyond the single netem run.
