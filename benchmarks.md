# Benchmarks

Measured on the build host: 8 vCPU, loopback only, `--release`, single process for
client, relay and echo upstream, so nothing here includes real internet latency.

Reproduce:

    cargo run -p menura-bench --release
    cargo run -p menura-bench --release -- --soak 300

Environment switches: `MENURA_ONLY=stock|batch|flow|menura` runs one mode,
`MENURA_TOTAL_MB=N` sets the transfer size, `MENURA_DEBUG=1` restores the relay's
per stream tracing.

Loopback numbers on a shared machine are not precise to better than a few
percent. Two consecutive runs of the same binary move the throughput column by
that much, so read the table as "these four modes cost the same", not as a
ranking.

## Codec

DATA packet, one core. Decode is zero copy, so the decode column is parse cost per
packet, not a copy of the payload.

| Payload | Encode MB/s | Encode ns | Decode ns |
| --- | --- | --- | --- |
| 64 B | 778 | 85 | 10.8 |
| 1 KiB | 7610 | 129 | 11.6 |
| 16 KiB | 41926 | 373 | 10.8 |
| 64 KiB | 41209 | 1517 | 10.5 |

Decode is flat at roughly 11 ns per packet because it validates a header and hands
out a slice. Encode scales with the copy: 16 KiB in 373 ns is memcpy bound. The
relay numbers below say the same from the other end, the kernel and the websocket
dominate long before the codec does.

## Batch envelope

32 x 4 KiB packets: 131232 bytes as 32 separate websocket messages, 131360 bytes in
one envelope. Overhead is 128 bytes, four bytes of length prefix per packet, and
one frame instead of 32.

## Relay throughput and latency

16 KiB frames, 32 MiB each way, every transfer pushed and the echo drained before
the next one is timed. Latency is p50/p99 over 200 sequential 4 KiB round trips on
the same connection.

| Mode | MiB/s both ways | p50 us | p99 us |
| --- | --- | --- | --- |
| stock | 214.7 | 99 | 171 |
| batch | 208.9 | 105 | 165 |
| flow | 200.5 | 118 | 180 |
| menura (all) | 213.8 | 119 | 386 |

Reading: batching, flow credit and upstream acks cost nothing measurable in
throughput. The all extensions p99 is the worst of the four: every extension is
on at once, which means batched frames, credit top ups and an ack every 64 KiB of
upstream bytes all share the same writer. At 4 KiB round trips that is more small
frames per unit of payload than any other mode.

## Soak

    soak: 180s, rss start 4396 KiB
    soak: 5280 KiB after the first minute, 5296 KiB for the rest of the run

Three minutes of 16 KiB frames on a session with every extension, roughly 19 GiB
through in both directions, about 148 MiB/s sustained. RSS settles at 5296 KiB
and does not move afterwards: the 900 KiB delta is allocator warm up, not growth.
No stream leak, no replay buffer creep, no send window creep.

## Two bugs this caught

Flow mode first measured 0.7 MiB/s, p50 44 ms, on loopback. Not a deadlock: the
credit accounting was correct and tracing showed reads and top ups alternating. It
was Nagle plus delayed ACK. The client wrote a 9 byte WINDOW_UPDATE while an
unacked segment was outstanding, Nagle held it until an ACK, and the peer's delayed
ACK timer is 40 ms. The relay now sets TCP_NODELAY on the accepted socket and on
the upstream socket, and the bench client sets it too. Flow went 0.7 to 200 MiB/s
and p50 44004 to 118 us. Any client that cares about small control frames has to
do the same; browsers do it by default, which is why the wasm client never showed
this.

The end to end run caught the other one. Resume used to fix only the downstream
direction: the relay replayed from the client's receive offset, but bytes the
client had already written into a socket that then died were simply gone, and the
origin saw a hole in the stream. The client now keeps a 256 KiB window of written
but unacknowledged bytes per stream, the relay answers a resume with an
acknowledged offset (RESUME_ACK, pushed through the stream's own command lane so
it can never run ahead of the bytes it describes), and the client resends the tail
after the RESUME packet. The harness now drops both sockets 384 KiB into a 1 MiB
transfer and the SHA-256 still matches.

## What is not measured

- No comparison against the JavaScript client the host products use today. That
  needs the product's relay, the same upstream and the same page. Numbers above
  are Menura against Menura.
- No real network numbers: no loss, no RTT above loopback, no mobile, no TLS.
- No browser run. The wasm client is measured by its Rust logic and by the node
  end to end run in `tools/e2e.sh`, not by a page load.
