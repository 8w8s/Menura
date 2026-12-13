//! Menura benchmarks: codec throughput, relay throughput, round trip latency.
//!
//! Run: cargo run -p menura-bench --release
//!      cargo run -p menura-bench --release -- --soak 300

use std::hint::black_box;
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use menura_core::{
    client_extensions, decode, decode_batch, encode_batch, ExtPacket, MenuraExt, MenuraExtensions,
    Packet, StreamId, StreamType,
};
use menura_server::Config;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{connect_async, MaybeTlsStream, WebSocketStream};

type Client = WebSocketStream<MaybeTlsStream<TcpStream>>;

fn rss_kib() -> u64 {
    let Ok(text) = std::fs::read_to_string("/proc/self/statm") else {
        return 0;
    };
    let pages: u64 = text
        .split_whitespace()
        .nth(1)
        .and_then(|value| value.parse().ok())
        .unwrap_or(0);
    pages * 4
}

async fn echo_upstream() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind echo");
    let port = listener.local_addr().expect("addr").port();
    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(async move {
                let mut buffer = vec![0u8; 64 * 1024];
                loop {
                    match socket.read(&mut buffer).await {
                        Ok(0) | Err(_) => return,
                        Ok(read) => {
                            if socket.write_all(&buffer[..read]).await.is_err() {
                                return;
                            }
                        }
                    }
                }
            });
        }
    });
    port
}

async fn relay() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind relay");
    let port = listener.local_addr().expect("addr").port();
    let mut config = Config::test_default();
    config.password = None;
    tokio::spawn(menura_server::run(listener, config));
    port
}

async fn connect(port: u16, protocols: &str) -> Client {
    let mut request = format!("ws://127.0.0.1:{port}/")
        .into_client_request()
        .expect("request");
    request.headers_mut().insert(
        "sec-websocket-protocol",
        HeaderValue::from_str(protocols).expect("header"),
    );
    let (ws, _) = timeout(Duration::from_secs(5), connect_async(request))
        .await
        .expect("connect timeout")
        .expect("connect");
    if let MaybeTlsStream::Plain(socket) = ws.get_ref() {
        let _ = socket.set_nodelay(true);
    }
    ws
}

async fn next_binary(ws: &mut Client) -> Vec<u8> {
    next_binary_within(ws, 10).await
}

async fn next_binary_within(ws: &mut Client, seconds: u64) -> Vec<u8> {
    loop {
        let message = timeout(Duration::from_secs(seconds), ws.next())
            .await
            .expect("frame timeout")
            .expect("frame")
            .expect("frame ok");
        if let Message::Binary(bytes) = message {
            return bytes;
        }
    }
}

fn codec_bench() {
    println!("codec, single core, DATA payloads (decode is zero copy, timed per packet)");
    println!("size      encode MB/s   encode ns   decode ns");
    for size in [64usize, 1024, 16 * 1024, 64 * 1024] {
        let payload = vec![0x5au8; size];
        let packet = Packet::Data {
            stream: StreamId(1),
            payload: &payload,
        };
        let bytes = packet.encode();
        let iterations = (64 * 1024 * 1024 / size).max(1000);

        let start = Instant::now();
        let mut total = 0usize;
        for _ in 0..iterations {
            total += black_box(packet.encode()).len();
        }
        let encode_wall = start.elapsed();

        let start = Instant::now();
        for _ in 0..iterations {
            let decoded = black_box(decode(black_box(&bytes)).expect("decode"));
            if let Packet::Data { payload, .. } = decoded {
                assert_eq!(payload.len(), size);
            }
        }
        let decode_wall = start.elapsed();

        let mb = |bytes: usize, wall: Duration| -> f64 {
            bytes as f64 / (1024.0 * 1024.0) / wall.as_secs_f64()
        };
        println!(
            "{size:>6}    {:>10.1}   {:>9.0}   {:>9.1}",
            mb(total, encode_wall),
            encode_wall.as_nanos() as f64 / iterations as f64,
            decode_wall.as_nanos() as f64 / iterations as f64
        );
    }
}

fn batch_bench() {
    let payload = vec![0x11u8; 4096];
    let packet = Packet::Data {
        stream: StreamId(1),
        payload: &payload,
    }
    .encode();
    let frames = vec![packet.clone(); 32];
    let separate: usize = frames.iter().map(Vec::len).sum();
    let envelope = encode_batch(&frames);
    let decoded = decode_batch(&envelope).expect("decode batch");
    assert_eq!(decoded.len(), 32);
    println!(
        "batch: 32 x 4 KiB, {separate} bytes as separate messages, {} bytes in one envelope ({} bytes of length prefixes, 1 frame instead of 32)",
        envelope.len(),
        envelope.len() - separate
    );
}

struct ModeResult {
    name: &'static str,
    mb_per_second: f64,
    p50_micros: u128,
    p99_micros: u128,
}

// Reads until the cumulative payload count reaches the target, and replenishes
// flow credit for what it consumed when the flow extension is active.
//
// Cumulative, not per call: a batched frame can carry the tail of the previous
// round trip, and counting that as progress for the current one lets the sender
// run ahead of its own echo. That over-counts throughput on high latency links.
async fn pump_back(
    ws: &mut Client,
    received: &mut usize,
    target: usize,
    batched: bool,
    flow: bool,
) {
    while *received < target {
        let frame = next_binary(ws).await;
        let packets: Vec<&[u8]> = if batched {
            decode_batch(&frame).unwrap_or_default()
        } else {
            vec![&frame[..]]
        };
        let mut bytes = 0usize;
        for packet in packets {
            if let Ok(Packet::Data { payload, .. }) = decode(packet) {
                bytes += payload.len();
            }
        }
        *received += bytes;
        if flow && bytes > 0 {
            let update = ExtPacket::WindowUpdate {
                stream: StreamId(1),
                credit: bytes as u32,
            }
            .encode();
            let out = if batched {
                encode_batch(&[update])
            } else {
                update
            };
            ws.send(Message::Binary(out)).await.expect("window update");
        }
    }
}

async fn throughput(mode: &'static str, protocols: &str, menura: MenuraExtensions) -> ModeResult {
    let echo = echo_upstream().await;
    let port = relay().await;
    let mut ws = connect(port, protocols).await;
    let _ = next_binary(&mut ws).await;

    let extensions = client_extensions(menura, false, None);
    ws.send(Message::Binary(
        Packet::Info {
            major: 2,
            minor: 1,
            extensions: &extensions,
        }
        .encode(),
    ))
    .await
    .expect("info");
    let _ = next_binary(&mut ws).await;

    let batched = menura.has(MenuraExt::Batch);
    let flow = menura.has(MenuraExt::Flow);
    let connect = Packet::Connect {
        stream: StreamId(1),
        kind: StreamType::Tcp,
        port: echo,
        hostname: "127.0.0.1",
    }
    .encode();
    let connect_frame = if batched {
        encode_batch(&[connect])
    } else {
        connect
    };
    ws.send(Message::Binary(connect_frame))
        .await
        .expect("connect");
    let _ = next_binary(&mut ws).await;

    let chunk = vec![0x42u8; 16 * 1024];
    let total_bytes = std::env::var("MENURA_TOTAL_MB")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(32)
        * 1024
        * 1024;

    let mut received = 0usize;
    for _ in 0..8 {
        let payload = Packet::Data {
            stream: StreamId(1),
            payload: &chunk,
        }
        .encode();
        let frame = if batched {
            encode_batch(&[payload])
        } else {
            payload
        };
        ws.send(Message::Binary(frame)).await.expect("send");
    }
    pump_back(&mut ws, &mut received, 8 * chunk.len(), batched, flow).await;

    // Absolute target, independent of what the warm up already delivered.
    // Deriving it from `sent` made the warm up's 128 KiB of in flight bytes
    // count as progress for the first chunks, so the measured loop ran with
    // eight chunks in flight and reported pipelined throughput as if it were
    // round trip throughput.
    let mut want = received;
    let start = Instant::now();
    let mut sent = 0usize;
    while sent < total_bytes {
        let payload = Packet::Data {
            stream: StreamId(1),
            payload: &chunk,
        }
        .encode();
        let frame = if batched {
            encode_batch(&[payload])
        } else {
            payload
        };
        ws.send(Message::Binary(frame)).await.expect("send");
        sent += chunk.len();
        want += chunk.len();
        pump_back(&mut ws, &mut received, want, batched, flow).await;
    }
    let wall = start.elapsed();
    let mb_per_second = (sent * 2) as f64 / (1024.0 * 1024.0) / wall.as_secs_f64();

    let small = vec![0x24u8; 4096];
    let mut want = received;
    let mut samples = Vec::with_capacity(200);
    for _ in 0..200 {
        let payload = Packet::Data {
            stream: StreamId(1),
            payload: &small,
        }
        .encode();
        let frame = if batched {
            encode_batch(&[payload])
        } else {
            payload
        };
        let tick = Instant::now();
        ws.send(Message::Binary(frame)).await.expect("send");
        want += small.len();
        pump_back(&mut ws, &mut received, want, batched, flow).await;
        samples.push(tick.elapsed().as_micros());
    }
    samples.sort_unstable();
    let p50 = samples[samples.len() / 2];
    let p99 = samples[(samples.len() * 99) / 100];

    let _ = ws.close(None).await;

    ModeResult {
        name: mode,
        mb_per_second,
        p50_micros: p50,
        p99_micros: p99,
    }
}

fn median(values: &mut [u128]) -> u128 {
    values.sort_unstable();
    values[values.len() / 2]
}

async fn send_frame(ws: &mut Client, packet: Vec<u8>, batched: bool) {
    let frame = if batched {
        encode_batch(&[packet])
    } else {
        packet
    };
    ws.send(Message::Binary(frame)).await.expect("send frame");
}

/// One real HTTP fetch through the tunnel: CONNECT host:80, send a GET, read
/// until the origin closes. Returns time to first byte, total time and the body.
async fn fetch_one(
    ws: &mut Client,
    host: &str,
    path: &str,
    batched: bool,
    flow: bool,
    stream: u32,
) -> (Duration, Duration, Vec<u8>) {
    let connect = Packet::Connect {
        stream: StreamId(stream),
        kind: StreamType::Tcp,
        port: 80,
        hostname: host,
    }
    .encode();
    send_frame(ws, connect, batched).await;
    let request = format!(
        "GET {path} HTTP/1.0\r\nHost: {host}\r\nUser-Agent: menura-bench\r\nConnection: close\r\n\r\n"
    );
    let start = Instant::now();
    let payload = Packet::Data {
        stream: StreamId(stream),
        payload: request.as_bytes(),
    }
    .encode();
    send_frame(ws, payload, batched).await;
    let mut ttfb = None;
    let mut body = Vec::new();
    loop {
        // The relay reports a dead upstream connect after 15 s, wait past that.
        let frame = next_binary_within(ws, 30).await;
        let packets: Vec<&[u8]> = if batched {
            decode_batch(&frame).unwrap_or_default()
        } else {
            vec![&frame[..]]
        };
        let mut got = 0usize;
        let mut closed = false;
        for packet in packets {
            match decode(packet) {
                Ok(Packet::Data { payload, .. }) => {
                    if ttfb.is_none() {
                        ttfb = Some(start.elapsed());
                    }
                    got += payload.len();
                    body.extend_from_slice(payload);
                }
                Ok(Packet::Close { .. }) => closed = true,
                _ => {}
            }
        }
        if flow && got > 0 {
            let update = ExtPacket::WindowUpdate {
                stream: StreamId(stream),
                credit: got as u32,
            }
            .encode();
            send_frame(ws, update, batched).await;
        }
        if closed {
            break;
        }
    }
    (
        ttfb.unwrap_or_else(|| start.elapsed()),
        start.elapsed(),
        body,
    )
}

/// WISP against Menura, same relay, same sites, same machine.
async fn fetch_bench() {
    let port = relay().await;
    // Plain HTTP hosts that answer reliably: two small pages and one 13 KiB one,
    // so the table shows both connection cost and a little transfer cost.
    let sites = [
        ("example.com", "/"),
        ("info.cern.ch", "/"),
        ("httpforever.com", "/"),
    ];
    let repeats = 7;
    println!("fetch, one relay on 127.0.0.1:{port}, HTTP/1.0 GET through the tunnel, {repeats} fetches per site");
    println!("mode    site            bytes   ttfb p50 ms   total p50 ms   ok");
    let mut summary = Vec::new();
    for (mode, protocols, extensions) in [
        ("wisp", "wisp", MenuraExtensions::none()),
        ("menura", "wisp,wisp+menura", MenuraExtensions::all()),
    ] {
        let mut ws = connect(port, protocols).await;
        let _ = next_binary(&mut ws).await;
        let info = client_extensions(extensions, false, None);
        let info_packet = Packet::Info {
            major: 2,
            minor: 1,
            extensions: &info,
        }
        .encode();
        ws.send(Message::Binary(info_packet)).await.expect("info");
        let _ = next_binary(&mut ws).await;
        let batched = extensions.has(MenuraExt::Batch);
        let flow = extensions.has(MenuraExt::Flow);
        let mut stream = 1u32;
        let mut all_ttfb = Vec::new();
        let mut all_total = Vec::new();
        for (host, path) in sites {
            let mut ttfb = Vec::with_capacity(repeats);
            let mut total = Vec::with_capacity(repeats);
            let mut bytes = 0usize;
            let mut ok = 0usize;
            let mut last_body = Vec::new();
            for _ in 0..repeats {
                let (first, done, body) =
                    fetch_one(&mut ws, host, path, batched, flow, stream).await;
                stream += 1;
                bytes = body.len();
                last_body = body.clone();
                if body.starts_with(b"HTTP/1.") {
                    ok += 1;
                }
                ttfb.push(first.as_micros());
                total.push(done.as_micros());
            }
            let ttfb_p50 = median(&mut ttfb);
            let total_p50 = median(&mut total);
            println!(
                "{mode:<7} {host:<15} {bytes:>6} {:<13.1} {:<14.1} {ok}/{repeats}",
                ttfb_p50 as f64 / 1000.0,
                total_p50 as f64 / 1000.0
            );
            assert!(
                ok > 0,
                "{mode} never fetched {host}: {:?}",
                String::from_utf8_lossy(&last_body[..last_body.len().min(80)])
            );
            all_ttfb.append(&mut ttfb);
            all_total.append(&mut total);
        }
        summary.push((mode, median(&mut all_ttfb), median(&mut all_total)));
        let _ = ws.close(None).await;
    }
    println!();
    println!("mode    ttfb p50 ms   total p50 ms");
    for (mode, ttfb, total) in &summary {
        println!(
            "{mode:<7} {:<13.1} {:.1}",
            *ttfb as f64 / 1000.0,
            *total as f64 / 1000.0
        );
    }
}

async fn soak(seconds: u64) {
    let echo = echo_upstream().await;
    let port = relay().await;
    let mut ws = connect(port, "wisp,wisp+menura").await;
    let _ = next_binary(&mut ws).await;
    let extensions = client_extensions(MenuraExtensions::all(), false, None);
    ws.send(Message::Binary(
        Packet::Info {
            major: 2,
            minor: 1,
            extensions: &extensions,
        }
        .encode(),
    ))
    .await
    .expect("info");
    let _ = next_binary(&mut ws).await;
    let connect = Packet::Connect {
        stream: StreamId(1),
        kind: StreamType::Tcp,
        port: echo,
        hostname: "127.0.0.1",
    }
    .encode();
    ws.send(Message::Binary(encode_batch(&[connect])))
        .await
        .expect("connect");
    let _ = next_binary(&mut ws).await;

    let chunk = vec![0x11u8; 16 * 1024];
    let deadline = Instant::now() + Duration::from_secs(seconds);
    let rss_start = rss_kib();
    let mut total = 0u64;
    let mut received = 0usize;
    let mut want = 0usize;
    let mut next_report = Instant::now() + Duration::from_secs(10);
    println!("soak: {seconds}s, rss start {rss_start} KiB");
    while Instant::now() < deadline {
        let payload = Packet::Data {
            stream: StreamId(1),
            payload: &chunk,
        }
        .encode();
        ws.send(Message::Binary(encode_batch(&[payload])))
            .await
            .expect("send");
        want += chunk.len();
        pump_back(&mut ws, &mut received, want, true, true).await;
        total += (chunk.len() * 2) as u64;
        if Instant::now() >= next_report {
            println!(
                "soak: {} MiB through, rss {} KiB",
                total / (1024 * 1024),
                rss_kib()
            );
            next_report += Duration::from_secs(10);
        }
    }
    println!(
        "soak done: {} MiB through, rss {} KiB (delta {} KiB)",
        total / (1024 * 1024),
        rss_kib(),
        rss_kib() as i64 - rss_start as i64
    );
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|arg| arg == "--fetch") {
        fetch_bench().await;
        return;
    }
    if let Some(index) = args.iter().position(|arg| arg == "--soak") {
        let seconds = args
            .get(index + 1)
            .and_then(|value| value.parse().ok())
            .unwrap_or(60);
        soak(seconds).await;
        return;
    }

    println!("menura benchmark, nocopy loopback, 8 threads");
    println!();
    codec_bench();
    println!();
    batch_bench();
    println!();
    println!("relay, echo upstream, 16 KiB frames, 32 MiB each way, ping pong accounting");
    println!("mode      MiB/s both ways   p50 us   p99 us");
    let mut batch_only = MenuraExtensions::none();
    batch_only.insert(MenuraExt::Batch);
    let mut flow_only = MenuraExtensions::none();
    flow_only.insert(MenuraExt::Flow);
    let only = std::env::var("MENURA_ONLY").ok();
    for (name, protocols, extensions) in [
        ("stock", "wisp", MenuraExtensions::none()),
        ("batch", "wisp,wisp+menura", batch_only),
        ("flow", "wisp,wisp+menura", flow_only),
        ("menura", "wisp,wisp+menura", MenuraExtensions::all()),
    ] {
        if let Some(only) = &only {
            if only != name {
                continue;
            }
        }
        let result = throughput(name, protocols, extensions).await;
        println!(
            "{:<9} {:>16.1} {:>8} {:>8}",
            result.name, result.mb_per_second, result.p50_micros, result.p99_micros
        );
    }
    println!();
    println!("rss {} KiB", rss_kib());
}
