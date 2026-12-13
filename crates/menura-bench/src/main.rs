//! Menura benchmarks: codec throughput, relay throughput, round trip latency.
//!
//! Run: cargo run -p menura-bench --release
//!      cargo run -p menura-bench --release -- --soak 300

use std::collections::HashMap;
use std::hint::black_box;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use menura_core::{
    client_extensions, decode, decode_batch, decode_ext_packet, encode_batch, ExtPacket, MenuraExt,
    MenuraExtensions, Packet, StreamId, StreamType,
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

async fn relay_config(max_streams: usize, window_bytes: u32) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind relay");
    let port = listener.local_addr().expect("addr").port();
    let mut config = Config::test_default();
    config.password = None;
    config.max_streams = max_streams;
    config.window_bytes = window_bytes;
    tokio::spawn(menura_server::run(listener, config));
    port
}

async fn relay() -> u16 {
    relay_config(16, 64 * 1024).await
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
    port: u16,
    path: &str,
    wire: Wire,
    stream: u32,
) -> (Duration, Duration, Vec<u8>) {
    let Wire { batched, flow, .. } = wire;
    let pipeline = wire.early && !wire.serialize;
    let connect = Packet::Connect {
        stream: StreamId(stream),
        kind: StreamType::Tcp,
        port,
        hostname: host,
    }
    .encode();
    // Everything below counts against the clock, so a client that can write
    // before CONTINUE shows the round trip it actually saved.
    let start = Instant::now();
    send_frame(ws, connect, batched).await;
    let request = format!(
        "GET {path} HTTP/1.0\r\nHost: {host}\r\nUser-Agent: menura-bench\r\nConnection: close\r\n\r\n"
    );
    if !pipeline {
        // Stock shape: the relay opens the upstream only after CONTINUE.
        wait_continue(ws, batched, stream).await;
    }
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

/// What this client negotiated, so one helper serves stock WISP and the full set.
#[derive(Clone, Copy, Default)]
struct Wire {
    batched: bool,
    flow: bool,
    /// Allowed to write the request before CONTINUE (NATIVE).
    early: bool,
    /// Holds the request until CONTINUE, the stock shape.
    serialize: bool,
}

/// Blocks until the relay lets the stream through.
async fn wait_continue(ws: &mut Client, batched: bool, stream: u32) {
    loop {
        let frame = next_binary_within(ws, 30).await;
        let packets: Vec<&[u8]> = if batched {
            decode_batch(&frame).unwrap_or_default()
        } else {
            vec![&frame[..]]
        };
        for packet in packets {
            if let Ok(Packet::Continue { stream: id, .. }) = decode(packet) {
                if id.0 == stream {
                    return;
                }
            }
        }
    }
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
        let early = extensions.has(MenuraExt::Native);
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
                let wire = Wire {
                    batched,
                    flow,
                    early,
                    serialize: !early,
                };
                let (first, done, body) = fetch_one(&mut ws, host, 80, path, wire, stream).await;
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

/// A local image origin: one HTML page plus `count` images of realistic sizes,
/// plain HTTP/1.0 on loopback. Every public image host redirects to https now and
/// the tunnel is a plain TCP door without TLS, so the bytes have to come from
/// here; what is measured is still the real relay and the real client path.
async fn image_origin(count: usize) -> (u16, Vec<usize>) {
    let sizes: Vec<usize> = (0..count)
        .map(|index| 8 * 1024 + ((index * 7919) % 96) * 1024)
        .collect();
    let images: Vec<Vec<u8>> = sizes
        .iter()
        .map(|size| {
            let mut body = Vec::with_capacity(*size);
            body.extend_from_slice(&[0xff, 0xd8, 0xff, 0xe0]);
            let mut state = 0x9e37_79b9u32 ^ *size as u32;
            while body.len() < *size {
                state ^= state << 13;
                state ^= state >> 17;
                state ^= state << 5;
                body.push((state & 0xff) as u8);
            }
            body
        })
        .collect();
    let page = format!(
        "<html><head><title>gallery</title></head><body>{}</body></html>",
        (0..count)
            .map(|index| format!("<img src=\"/img/{index}.jpg\">"))
            .collect::<String>()
    )
    .into_bytes();
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind image origin");
    let port = listener.local_addr().expect("addr").port();
    let images = Arc::new(images);
    let page = Arc::new(page);
    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            let images = images.clone();
            let page = page.clone();
            tokio::spawn(async move {
                let _ = socket.set_nodelay(true);
                let mut request = [0u8; 2048];
                let Ok(read) = socket.read(&mut request).await else {
                    return;
                };
                let text = String::from_utf8_lossy(&request[..read]).to_string();
                let path = text.split_whitespace().nth(1).unwrap_or("/").to_string();
                let found = path
                    .strip_prefix("/img/")
                    .and_then(|rest| rest.strip_suffix(".jpg"))
                    .and_then(|digits| digits.parse::<usize>().ok())
                    .filter(|index| *index < images.len());
                let (body, kind): (&[u8], &str) = match found {
                    Some(index) => (images[index].as_slice(), "image/jpeg"),
                    None => (page.as_slice(), "text/html"),
                };
                let header = format!(
                    "HTTP/1.0 200 OK\r\nContent-Type: {kind}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                if socket.write_all(header.as_bytes()).await.is_err() {
                    return;
                }
                let _ = socket.write_all(body).await;
                let _ = socket.shutdown().await;
            });
        }
    });
    (port, sizes)
}

/// A response is good when it starts with HTTP/1., carries a Content-Length, and
/// exactly that many body bytes arrived. That is the oracle: no byte missing, no
/// byte doubled, no truncated image.
fn response_ok(head: &[u8], got: usize) -> bool {
    if !head.starts_with(b"HTTP/1.") {
        return false;
    }
    let Some(end) = head.windows(4).position(|window| window == b"\r\n\r\n") else {
        return false;
    };
    let text = String::from_utf8_lossy(&head[..end]).to_ascii_lowercase();
    let declared = text.lines().find_map(|line| {
        line.strip_prefix("content-length:")
            .and_then(|value| value.trim().parse::<usize>().ok())
    });
    matches!(declared, Some(length) if got == end + 4 + length)
}

/// Fetches every path over one websocket, up to `concurrency` streams in flight,
/// the way a browser pulls a gallery. Returns wall time and per object times.
async fn fetch_gallery(
    ws: &mut Client,
    origin: u16,
    paths: &[String],
    concurrency: usize,
    wire: Wire,
    first_stream: u32,
) -> (Duration, Vec<(u128, bool)>) {
    let Wire {
        batched,
        flow,
        serialize,
        ..
    } = wire;
    let mut in_flight: HashMap<u32, usize> = HashMap::new();
    let mut got = vec![0usize; paths.len()];
    let mut head: Vec<Vec<u8>> = vec![Vec::new(); paths.len()];
    let mut started = vec![Instant::now(); paths.len()];
    let mut result: Vec<Option<(u128, bool)>> = vec![None; paths.len()];
    let mut next_path = 0usize;
    let mut next_stream = first_stream;
    // Serialized mode keeps the request here until CONTINUE arrives, which is
    // what a stock WISP client has to do. Pipelined mode sends it with the
    // CONNECT under NATIVE, and that difference is the round trip under test.
    let mut pending: HashMap<u32, String> = HashMap::new();
    let start = Instant::now();
    while result.iter().any(|slot| slot.is_none()) {
        while in_flight.len() < concurrency && next_path < paths.len() {
            let id = next_stream;
            next_stream += 1;
            let connect = Packet::Connect {
                stream: StreamId(id),
                kind: StreamType::Tcp,
                port: origin,
                hostname: "127.0.0.1",
            }
            .encode();
            send_frame(ws, connect, batched).await;
            let request = format!(
                "GET {} HTTP/1.0\r\nHost: images\r\nUser-Agent: menura-bench\r\nConnection: close\r\n\r\n",
                paths[next_path]
            );
            in_flight.insert(id, next_path);
            started[next_path] = Instant::now();
            if serialize {
                pending.insert(id, request);
            } else {
                let payload = Packet::Data {
                    stream: StreamId(id),
                    payload: request.as_bytes(),
                }
                .encode();
                send_frame(ws, payload, batched).await;
            }
            next_path += 1;
        }
        let frame = next_binary_within(ws, 30).await;
        let packets: Vec<&[u8]> = if batched {
            decode_batch(&frame).unwrap_or_default()
        } else {
            vec![&frame[..]]
        };
        for packet in packets {
            match decode(packet) {
                Ok(Packet::Data { stream, payload }) => {
                    let Some(&index) = in_flight.get(&stream.0) else {
                        continue;
                    };
                    if head[index].len() < 256 {
                        head[index].extend_from_slice(payload);
                    }
                    got[index] += payload.len();
                    if flow && !payload.is_empty() {
                        let update = ExtPacket::WindowUpdate {
                            stream,
                            credit: payload.len() as u32,
                        }
                        .encode();
                        send_frame(ws, update, batched).await;
                    }
                }
                Ok(Packet::Continue { stream, .. }) => {
                    let Some(request) = pending.remove(&stream.0) else {
                        continue;
                    };
                    let payload = Packet::Data {
                        stream,
                        payload: request.as_bytes(),
                    }
                    .encode();
                    send_frame(ws, payload, batched).await;
                }
                Ok(Packet::Close { stream, .. }) => {
                    if let Some(index) = in_flight.remove(&stream.0) {
                        result[index] = Some((
                            started[index].elapsed().as_micros(),
                            response_ok(&head[index], got[index]),
                        ));
                    }
                }
                _ => {}
            }
        }
    }
    (start.elapsed(), result.into_iter().flatten().collect())
}

/// A page with 48 images, browser-like concurrency, stock WISP against the full
/// extension set, same relay, same origin, same bytes.
async fn image_bench() {
    let count = 48usize;
    let (origin, sizes) = image_origin(count).await;
    let paths: Vec<String> = (0..count)
        .map(|index| format!("/img/{index}.jpg"))
        .collect();
    let total: usize = sizes.iter().sum();
    let port = relay_config(256, 256 * 1024).await;
    println!(
        "image page, one relay on 127.0.0.1:{port}, {count} local images ({:.2} MiB, 8 to 103 KiB each), HTTP/1.0 through the tunnel",
        total as f64 / (1024.0 * 1024.0)
    );
    let serialize = std::env::var("MENURA_SERIAL").is_ok();
    if serialize {
        println!("MENURA_SERIAL: requests wait for CONTINUE, the stock shape");
    }
    println!("mode    streams   page ms   wall ms   p50 obj ms   ok");
    for concurrency in [6usize, 24] {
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
            // Only a NATIVE client may send the request before CONTINUE.
            let early = !serialize && extensions.has(MenuraExt::Native);
            let wire = Wire {
                batched,
                flow,
                early,
                serialize: !early,
            };
            let (_, page_done, page) = fetch_one(&mut ws, "127.0.0.1", origin, "/", wire, 1).await;
            assert!(
                page.ends_with(b"</body></html>")
                    && page.windows(4).filter(|window| *window == b"<img").count() == count,
                "{mode} did not get the page, got {} bytes",
                page.len()
            );
            let (wall, objects) =
                fetch_gallery(&mut ws, origin, &paths, concurrency, wire, 100).await;
            let ok = objects.iter().filter(|(_, good)| *good).count();
            let mut times: Vec<u128> = objects.iter().map(|(micros, _)| *micros).collect();
            let p50 = median(&mut times);
            println!(
                "{mode:<7} {concurrency:>7} {:>9.1} {:>9.1} {:>12.1} {ok}/{count}",
                page_done.as_secs_f64() * 1000.0,
                wall.as_secs_f64() * 1000.0,
                p50 as f64 / 1000.0
            );
            assert_eq!(ok, count, "{mode} at {concurrency} streams damaged images");
            let _ = ws.close(None).await;
        }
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

/// Splits an incoming websocket frame into packets: batched if it parses as a
/// batch, otherwise a single packet.
fn split(frame: &[u8]) -> Vec<&[u8]> {
    match decode(frame) {
        Ok(_) => vec![frame],
        Err(_) => decode_batch(frame).unwrap_or_default(),
    }
}

/// Reads to EOF, answers with the byte count, closes. Proves a HALF_CLOSE
/// reaches the origin as EOF while the response half keeps working.
async fn eof_origin() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind eof");
    let port = listener.local_addr().expect("addr").port();
    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(async move {
                let mut buffer = vec![0u8; 16 * 1024];
                let mut total = 0usize;
                loop {
                    match socket.read(&mut buffer).await {
                        Ok(0) => break,
                        Ok(read) => total += read,
                        Err(_) => return,
                    }
                }
                let _ = socket.write_all(total.to_string().as_bytes()).await;
                let _ = socket.shutdown().await;
            });
        }
    });
    port
}

/// One byte every 50 ms and never finished: only an abort stops it.
async fn drip_origin() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind drip");
    let port = listener.local_addr().expect("addr").port();
    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(async move {
                loop {
                    if socket.write_all(b".").await.is_err() {
                        return;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            });
        }
    });
    port
}

async fn open_transit(ws: &mut Client, stream: StreamId, port: u16) {
    let connect = Packet::Connect {
        stream,
        kind: StreamType::Tcp,
        port,
        hostname: "127.0.0.1",
    }
    .encode();
    ws.send(Message::Binary(encode_batch(&[connect])))
        .await
        .expect("connect");
    loop {
        let frame = next_binary_within(ws, 5).await;
        if split(&frame)
            .into_iter()
            .any(|packet| matches!(decode(packet), Ok(Packet::Continue { .. })))
        {
            return;
        }
    }
}

fn percentiles(mut values: Vec<Duration>) -> (Duration, Duration) {
    values.sort();
    let p = |q: f64| {
        let index = ((values.len() as f64 - 1.0) * q).round() as usize;
        values[index]
    };
    (p(0.5), p(0.99))
}

/// NativeTransit lifecycle: does a half close reach the origin and come back as
/// delivery evidence, and does an abort free a stream without touching the
/// websocket?
async fn transit_bench() {
    const ROUNDS: usize = 50;
    const BODY: usize = 1024;
    let eof = eof_origin().await;
    let drip = drip_origin().await;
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

    println!("NativeTransit lifecycle, one relay, loopback, 1 KiB request body");
    println!("step                        p50 ms   p99 ms   ok");

    let payload = vec![0x42u8; BODY];
    let mut half_close = Vec::new();
    let mut answers = 0usize;
    for round in 0..ROUNDS {
        let stream = StreamId(10 + round as u32);
        open_transit(&mut ws, stream, eof).await;
        let mut frame = Packet::Data {
            stream,
            payload: &payload,
        }
        .encode();
        frame.extend(ExtPacket::HalfClose { stream }.encode());
        let started = Instant::now();
        ws.send(Message::Binary(encode_batch(&[frame])))
            .await
            .expect("data plus half close");
        let mut acked = false;
        let mut answer = Vec::new();
        while !acked || answer.is_empty() {
            let frame = next_binary_within(&mut ws, 5).await;
            for packet in split(&frame) {
                match decode(packet) {
                    Ok(Packet::Data { payload, .. }) => answer.extend_from_slice(payload),
                    Err(_) => {
                        if let Ok(ExtPacket::Ack {
                            stream: id,
                            applied,
                        }) = decode_ext_packet(packet)
                        {
                            if id == stream && applied == BODY as u64 && !acked {
                                acked = true;
                                half_close.push(started.elapsed());
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
        if answer == BODY.to_string().as_bytes() {
            answers += 1;
        }
    }
    let (p50, p99) = percentiles(half_close);
    println!(
        "half close, ack, answer    {:7.2}  {:7.2}   {}/{}",
        p50.as_secs_f64() * 1000.0,
        p99.as_secs_f64() * 1000.0,
        answers,
        ROUNDS
    );

    // Control: the same body without a half close. Nothing to acknowledge,
    // because a 1 KiB body never reaches the 64 KiB ack stride.
    let mut control_acks = 0usize;
    for round in 0..ROUNDS {
        let stream = StreamId(100 + round as u32);
        open_transit(&mut ws, stream, eof).await;
        ws.send(Message::Binary(
            Packet::Data {
                stream,
                payload: &payload,
            }
            .encode(),
        ))
        .await
        .expect("data only");
        let deadline = Instant::now() + Duration::from_millis(60);
        while Instant::now() < deadline {
            let Ok(Some(Ok(Message::Binary(frame)))) =
                timeout(Duration::from_millis(10), ws.next()).await
            else {
                continue;
            };
            for packet in split(&frame) {
                if let Ok(ExtPacket::Ack { stream: id, .. }) = decode_ext_packet(packet) {
                    if id == stream {
                        control_acks += 1;
                    }
                }
            }
        }
    }
    println!(
        "no half close, acks        {:>24}   {}/{}",
        "n/a", control_acks, ROUNDS
    );

    // Abort: a drip origin that never finishes, cancelled after its first byte.
    let mut aborts = Vec::new();
    let mut stopped = 0usize;
    for round in 0..5 {
        let stream = StreamId(200 + round as u32);
        open_transit(&mut ws, stream, drip).await;
        loop {
            let frame = next_binary_within(&mut ws, 5).await;
            if split(&frame)
                .into_iter()
                .any(|packet| matches!(decode(packet), Ok(Packet::Data { .. })))
            {
                break;
            }
        }
        let started = Instant::now();
        ws.send(Message::Binary(encode_batch(&[ExtPacket::Abort {
            stream,
            reason: menura_core::CloseReason::Voluntary,
        }
        .encode()])))
            .await
            .expect("abort");
        let mut closed = false;
        let mut extra_data = 0usize;
        let deadline = Instant::now() + Duration::from_secs(2);
        while !closed && Instant::now() < deadline {
            let Ok(Some(Ok(Message::Binary(frame)))) =
                timeout(Duration::from_millis(20), ws.next()).await
            else {
                continue;
            };
            for packet in split(&frame) {
                match decode(packet) {
                    Ok(Packet::Data { .. }) => extra_data += 1,
                    Ok(Packet::Close { stream: id, .. }) if id == stream => closed = true,
                    Err(_) => {}
                    _ => {}
                }
            }
        }
        if closed && extra_data == 0 {
            aborts.push(started.elapsed());
            stopped += 1;
        }
    }
    let (ap50, ap99) = percentiles(aborts);
    println!(
        "abort, close, no dribble   {:7.2}  {:7.2}   {}/{}",
        ap50.as_secs_f64() * 1000.0,
        ap99.as_secs_f64() * 1000.0,
        stopped,
        5
    );

    // The websocket must still work after those aborts.
    let stream = StreamId(500);
    open_transit(&mut ws, stream, echo).await;
    ws.send(Message::Binary(
        Packet::Data {
            stream,
            payload: b"still alive",
        }
        .encode(),
    ))
    .await
    .expect("echo data");
    let mut echoed = false;
    for _ in 0..8 {
        let frame = next_binary_within(&mut ws, 2).await;
        if split(&frame).into_iter().any(|packet| {
            matches!(decode(packet), Ok(Packet::Data { payload, .. }) if payload == b"still alive")
        }) {
            echoed = true;
            break;
        }
    }
    println!(
        "websocket after abort        {:>36}",
        if echoed { "alive" } else { "DEAD" }
    );
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|arg| arg == "--fetch") {
        fetch_bench().await;
        return;
    }
    if args.iter().any(|arg| arg == "--images") {
        image_bench().await;
        return;
    }
    if args.iter().any(|arg| arg == "--transit") {
        transit_bench().await;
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
