//! NativeTransit lifecycle gates (extension 0x48): half close, delivery
//! evidence, abort.

use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use menura_core::{
    client_extensions, decode, decode_batch, decode_ext_packet, CloseReason, ExtPacket,
    MenuraExtensions, Packet, StreamId, StreamType,
};
use menura_server::metrics::Stats;
use menura_server::session::Registry;
use menura_server::Config;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::sync::watch;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{connect_async, MaybeTlsStream, WebSocketStream};

type Client = WebSocketStream<MaybeTlsStream<TcpStream>>;

fn packets(frame: &[u8]) -> Vec<&[u8]> {
    match decode_batch(frame) {
        Ok(list) if !list.is_empty() => list,
        _ => vec![frame],
    }
}

async fn menura_server() -> u16 {
    menura_server_with_stats().await.0
}

async fn menura_server_with_stats() -> (u16, Arc<Stats>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let mut config = Config::test_default();
    config.password = None;
    let registry = Arc::new(Registry::default());
    let stats = Arc::new(Stats::new());
    let stats_loop = stats.clone();
    let (stop_tx, stop) = watch::channel(false);
    tokio::spawn(async move {
        // Keeping the sender alive means the relay never sees a closed channel
        // and treats it as a stop signal.
        let _keep_alive = stop_tx;
        let _ = menura_server::run_with(listener, config, registry, stats_loop, stop).await;
    });
    (port, stats)
}

async fn connect(port: u16) -> Client {
    let mut request = format!("ws://127.0.0.1:{port}/")
        .into_client_request()
        .expect("request");
    request.headers_mut().insert(
        "sec-websocket-protocol",
        HeaderValue::from_str("wisp,wisp+menura").expect("header"),
    );
    let (ws, _) = timeout(Duration::from_secs(5), connect_async(request))
        .await
        .expect("connect timeout")
        .expect("connect");
    ws
}

async fn next_frame(ws: &mut Client) -> Vec<u8> {
    loop {
        let message = timeout(Duration::from_secs(5), ws.next())
            .await
            .expect("frame timeout")
            .expect("frame")
            .expect("frame ok");
        if let Message::Binary(bytes) = message {
            return bytes;
        }
    }
}

async fn handshake(ws: &mut Client) {
    let _ = next_frame(ws).await;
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
    let _ = next_frame(ws).await;
}

async fn open(ws: &mut Client, stream: StreamId, port: u16) {
    ws.send(Message::Binary(menura_core::encode_batch(&[
        Packet::Connect {
            stream,
            kind: StreamType::Tcp,
            port,
            hostname: "127.0.0.1",
        }
        .encode(),
    ])))
    .await
    .expect("connect");
    loop {
        let frame = next_frame(ws).await;
        if packets(&frame)
            .into_iter()
            .any(|packet| matches!(decode(packet), Ok(Packet::Continue { .. })))
        {
            return;
        }
    }
}

/// Reads to EOF, answers with the byte count, closes.
async fn eof_origin() -> (u16, oneshot::Receiver<usize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind origin");
    let port = listener.local_addr().expect("addr").port();
    let (tx, rx) = oneshot::channel();
    tokio::spawn(async move {
        let Ok((mut socket, _)) = listener.accept().await else {
            return;
        };
        let mut buffer = [0u8; 4096];
        let mut total = 0usize;
        loop {
            match socket.read(&mut buffer).await {
                Ok(0) => break,
                Ok(read) => total += read,
                Err(_) => break,
            }
        }
        let _ = tx.send(total);
        let _ = socket.write_all(format!("got {total}").as_bytes()).await;
        let _ = socket.shutdown().await;
    });
    (port, rx)
}

/// One byte every 50 ms and never finished.
async fn drip_origin() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind drip");
    let port = listener.local_addr().expect("addr").port();
    tokio::spawn(async move {
        let Ok((mut socket, _)) = listener.accept().await else {
            return;
        };
        loop {
            if socket.write_all(b".").await.is_err() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    });
    port
}

async fn echo_server() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind echo");
    let port = listener.local_addr().expect("addr").port();
    tokio::spawn(async move {
        let Ok((mut socket, _)) = listener.accept().await else {
            return;
        };
        let mut buffer = [0u8; 4096];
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
    port
}

/// Zeolite's native path: the request goes out with the CONNECT, before the
/// relay has answered CONTINUE, and still lands on the origin.
#[tokio::test]
async fn early_data_beats_the_continue_and_still_reaches_the_origin() {
    let echo = echo_server().await;
    let (port, stats) = menura_server_with_stats().await;
    let mut ws = connect(port).await;
    handshake(&mut ws).await;

    let stream = StreamId(1);
    let body = "GET / HTTP/1.0
Host: echo

";
    let batch = menura_core::encode_batch(&[
        Packet::Connect {
            stream,
            kind: StreamType::Tcp,
            port: echo,
            hostname: "127.0.0.1",
        }
        .encode(),
        Packet::Data {
            stream,
            payload: body.as_bytes(),
        }
        .encode(),
    ]);
    ws.send(Message::Binary(batch))
        .await
        .expect("connect plus data");

    let mut answer = Vec::new();
    for _ in 0..12 {
        let frame = next_frame(&mut ws).await;
        for packet in packets(&frame) {
            match decode(packet) {
                Ok(Packet::Data { payload, .. }) => answer.extend_from_slice(payload),
                Ok(Packet::Close { stream: id, reason }) if id == stream => {
                    panic!("early data was refused with {reason:?}")
                }
                _ => {}
            }
        }
        if answer.len() >= body.len() {
            break;
        }
    }
    assert_eq!(answer, body.as_bytes(), "the early request was not echoed");
    assert_eq!(
        Stats::get(&stats.early_streams),
        1,
        "the relay did not count the stream as early"
    );
}

#[tokio::test]
async fn half_close_reaches_the_origin_and_the_ack_is_exact() {
    let (origin, seen) = eof_origin().await;
    let port = menura_server().await;
    let mut ws = connect(port).await;
    handshake(&mut ws).await;

    let stream = StreamId(1);
    open(&mut ws, stream, origin).await;

    let body = menura_core::encode_batch(&[
        Packet::Data {
            stream,
            payload: b"hello",
        }
        .encode(),
        ExtPacket::HalfClose { stream }.encode(),
    ]);
    ws.send(Message::Binary(body))
        .await
        .expect("data plus half close");

    let mut acked = None;
    let mut answer = Vec::new();
    for _ in 0..10 {
        let frame = next_frame(&mut ws).await;
        for packet in packets(&frame) {
            match decode(packet) {
                Ok(Packet::Data { payload, .. }) => answer.extend_from_slice(payload),
                Err(_) => {
                    if let Ok(ExtPacket::Ack {
                        stream: id,
                        applied,
                    }) = decode_ext_packet(packet)
                    {
                        if id == stream {
                            acked = Some(applied);
                        }
                    }
                }
                _ => {}
            }
        }
        if acked.is_some() && !answer.is_empty() {
            break;
        }
    }

    assert_eq!(
        acked,
        Some(5),
        "the relay never acked the exact body length"
    );
    assert_eq!(
        timeout(Duration::from_secs(2), seen)
            .await
            .expect("the origin never saw EOF")
            .expect("origin count"),
        5
    );
    assert_eq!(answer, b"got 5", "the response half did not survive");
}

#[tokio::test]
async fn abort_closes_the_stream_and_keeps_the_websocket() {
    let drip = drip_origin().await;
    let echo = echo_server().await;
    let port = menura_server().await;
    let mut ws = connect(port).await;
    handshake(&mut ws).await;

    let stream = StreamId(1);
    open(&mut ws, stream, drip).await;
    loop {
        let frame = next_frame(&mut ws).await;
        if packets(&frame)
            .into_iter()
            .any(|packet| matches!(decode(packet), Ok(Packet::Data { .. })))
        {
            break;
        }
    }

    ws.send(Message::Binary(menura_core::encode_batch(&[
        ExtPacket::Abort {
            stream,
            reason: CloseReason::Voluntary,
        }
        .encode(),
    ])))
    .await
    .expect("abort");

    let mut closed = None;
    let mut extra = 0usize;
    for _ in 0..10 {
        let frame = next_frame(&mut ws).await;
        for packet in packets(&frame) {
            match decode(packet) {
                Ok(Packet::Data { .. }) => extra += 1,
                Ok(Packet::Close { stream: id, reason }) if id == stream => closed = Some(reason),
                _ => {}
            }
        }
        if closed.is_some() {
            break;
        }
    }
    assert_eq!(
        closed,
        Some(CloseReason::Voluntary),
        "no close for the abort"
    );
    assert_eq!(extra, 0, "the drip origin kept delivering after the abort");

    let second = StreamId(2);
    open(&mut ws, second, echo).await;
    ws.send(Message::Binary(menura_core::encode_batch(&[
        Packet::Data {
            stream: second,
            payload: b"still here",
        }
        .encode(),
    ])))
    .await
    .expect("echo data");
    let mut echoed = false;
    for _ in 0..6 {
        let frame = next_frame(&mut ws).await;
        if packets(&frame).into_iter().any(|packet| {
            matches!(decode(packet), Ok(Packet::Data { payload, .. }) if payload == b"still here")
        }) {
            echoed = true;
            break;
        }
    }
    assert!(echoed, "the websocket did not survive the abort");
}
