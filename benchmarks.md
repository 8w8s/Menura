# Benchmarks

Measured on the build host: 8 vCPU, loopback only, `--release`, single process for
client, relay and echo upstream, so nothing here includes real internet latency.

Reproduce:

    cargo run -p menura-bench --release
    cargo run -p menura-bench --release -- --soak 300

Environment switches: `MENURA_ONLY=stock|batch|flow|menura` runs one mode,
`MENURA_TOTAL_MB=N` sets the transfer size, `MENURA_DEBUG=1` restores the relay's
per stream tracing.

## Codec

DATA packet, one core. Decode is zero copy, so the decode column is parse cost per
packet, not a copy of the payload.

| Payload | Encode MB/s | Encode ns | Decode ns |
| --- | --- | --- | --- |
| 64 B | 799 | 82 | 11.5 |
| 1 KiB | 6534 | 150 | 13.5 |
| 16 KiB | 32589 | 480 | 12.6 |
| 64 KiB | 38481 | 1624 | 12.6 |

Decode is flat at roughly 12 ns per packet because it validates a header and hands
out a slice. Encode scales with the copy: 16 KiB in 480 ns is memcpy bound. The
relay numbers below say the same thing from the other end, the kernel and the
websocket dominate long before the codec does.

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
| stock | 192.3 | 149 | 248 |
| batch | 186.4 | 129 | 198 |
| flow | 175.9 | 110 | 339 |
| menura (all) | 205.0 | 114 | 201 |

Reading: batching and flow control cost nothing measurable in throughput and cut
p50 round trip by about a quarter, because the server writes one coalesced frame
per tick instead of one message per packet. The flow p99 is the worst of the four:
credit top ups are tiny frames, so a single stream paces itself and scheduling
jitter lands in the tail. Throughput here is loopback, which says nothing about a
real network where the credit round trip is the cost that matters.

## Soak

    soak: 300s, rss start 4296 KiB
    soak done: 44635 MiB through, rss 5280 KiB (delta 984 KiB)

Five minutes of 16 KiB frames on a session with every extension, 43.6 GiB through
in both directions, about 148 MiB/s sustained. RSS settles at 5280 KiB after the
first minute and does not move for the rest of the run: the 984 KiB delta is
allocator warm up, not growth. No stream leak, no replay buffer creep.

## A bug this caught

Flow mode first measured 0.7 MiB/s, p50 44 ms, on loopback. Not a deadlock: the
credit accounting was correct and tracing showed reads and top ups alternating. It
was Nagle plus delayed ACK. The client wrote a 9 byte WINDOW_UPDATE while an
unacked segment was outstanding, Nagle held it until an ACK, and the peer's delayed
ACK timer is 40 ms. The relay now sets TCP_NODELAY on the accepted socket and on
the upstream socket, and the bench client sets it too. Flow went 0.7 to 176 MiB/s
and p50 44004 to 110 us. Any client that cares about small control frames has to
do the same; browsers do it by default, which is why the wasm client never showed
this in the first place.

## What is not measured

- No comparison against the JavaScript client the host products use today. That
  needs the product's relay, the same upstream and the same page. Numbers above
  are Menura against Menura.
- No real network numbers: no loss, no RTT above loopback, no mobile, no TLS.
- No browser run. The wasm client is measured by its Rust logic and by the node
  end to end run in `tools/e2e.sh`, not by a page load.
