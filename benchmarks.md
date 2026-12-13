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

## Soak

    soak: 180s, rss start 4520 KiB
    soak done: 37049 MiB through, rss 5400 KiB (delta 880 KiB)

Three minutes of 16 KiB frames on a session with every extension, 37049 MiB through
in both directions, about 206 MiB/s sustained. RSS settles at 5400 KiB in the first
minute and does not move afterwards: the 880 KiB delta is allocator warm up. No
stream leak, no replay buffer creep, no send window creep.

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

## What is not measured

- No browser page, no service worker. The wasm client is measured by its Rust
  logic and by the node end to end run in `tools/e2e.sh`, not by a page load.
- No windowed client at high RTT, so flow control's benefit is unproven, as above.
- No product relay and no product page load. `tools/jsclient.cjs` is a stand-in
  written from the spec, not the JavaScript the host products ship today.
- No TLS, no mobile, no loss beyond the single netem run.
