//! HINTS gate: a warm socket serves the next CONNECT without a second dial.

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use menura_core::{encode_hints, CloseReason, Hint, Packet, StreamId, StreamType, EXT_HINTS};
use menura_server::hints::Hints;
use menura_server::tokens::Tokens;
use menura_server::Config;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{connect_async, MaybeTlsStream, WebSocketStream};

type Client = WebSocketStream<MaybeTlsStream<TcpStream>>;

const SECRET: &str = "0123456789abcdef0123";

async fn server_with(configure: impl FnOnce(&mut Config)) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let mut config = Config::test_default();
    configure(&mut config);
    tokio::spawn(menura_server::run(listener, config));
    port
}

async fn connect(url: &str) -> Client {
    let mut request = url.into_client_request().expect("request");
    request
        .headers_mut()
        .insert("sec-websocket-protocol", HeaderValue::from_static("wisp"));
    timeout(Duration::from_secs(5), connect_async(request))
        .await
        .expect("connect timeout")
        .expect("connect")
        .0
}

async fn next_frame(ws: &mut Client) -> Vec<u8> {
    loop {
        let message = timeout(Duration::from_secs(5), ws.next())
            .await
            .expect("frame timeout")
            .expect("frame")
            .expect("frame error");
        if let Message::Binary(bytes) = message {
            return bytes;
        }
    }
}

async fn echo_with_counter() -> (u16, Arc<AtomicU32>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let accepts = Arc::new(AtomicU32::new(0));
    let counter = Arc::clone(&accepts);
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            counter.fetch_add(1, Ordering::Relaxed);
            tokio::spawn(async move {
                let mut buf = [0u8; 512];
                loop {
                    match socket.read(&mut buf).await {
                        Ok(0) | Err(_) => return,
                        Ok(read) => {
                            if socket.write_all(&buf[..read]).await.is_err() {
                                return;
                            }
                        }
                    }
                }
            });
        }
    });
    (port, accepts)
}

/// Greeting, then the client INFO, then the session credit on stream 0.
async fn handshake(ws: &mut Client) {
    let greeting = next_frame(ws).await;
    assert_eq!(greeting[0], 0x05, "greeting comes first");
    ws.send(Message::Binary(
        Packet::Info {
            major: 2,
            minor: 1,
            extensions: &[],
        }
        .encode(),
    ))
    .await
    .expect("info");
    let credit = next_frame(ws).await;
    assert_eq!(credit[0], 0x03, "handshake continues");
    assert_eq!(credit[1], 0, "on the handshake stream");
}

#[tokio::test]
async fn a_hint_turns_the_next_connect_into_a_warm_socket() {
    let (echo_port, accepts) = echo_with_counter().await;
    let port = server_with(|config| {
        config.password = None;
        config.tokens = Arc::new(Tokens::parse(Some(&format!("t:{SECRET}:-:-"))).expect("tokens"));
        config.hints = Some(Arc::new(Hints::new()));
    })
    .await;
    let url = format!("ws://127.0.0.1:{port}/wisp?token={SECRET}");
    let mut ws = connect(&url).await;
    handshake(&mut ws).await;

    let hint = encode_hints(&[Hint {
        host: "127.0.0.1",
        port: echo_port,
    }]);
    ws.send(Message::Binary(hint)).await.expect("hint");
    for _ in 0..40 {
        if accepts.load(Ordering::Relaxed) >= 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        accepts.load(Ordering::Relaxed),
        1,
        "the hint dialled the origin once"
    );

    ws.send(Message::Binary(
        Packet::Connect {
            stream: StreamId(1),
            kind: StreamType::Tcp,
            port: echo_port,
            hostname: "127.0.0.1",
        }
        .encode(),
    ))
    .await
    .expect("connect");
    let mut opened = false;
    for _ in 0..20 {
        let frame = next_frame(&mut ws).await;
        if frame[0] == 0x04 {
            panic!("stream closed 0x{:02x}", frame[5]);
        }
        if frame[0] == 0x03 && frame[1] == 1 {
            opened = true;
            break;
        }
    }
    assert!(opened, "the stream opened");
    ws.send(Message::Binary(
        Packet::Data {
            stream: StreamId(1),
            payload: b"ping",
        }
        .encode(),
    ))
    .await
    .expect("data");
    let mut echoed = false;
    for _ in 0..20 {
        let frame = next_frame(&mut ws).await;
        if frame[0] == 0x02 && frame[1] == 1 && &frame[5..] == b"ping" {
            echoed = true;
            break;
        }
    }
    assert!(echoed, "the echo came back through the warm socket");
    assert_eq!(
        accepts.load(Ordering::Relaxed),
        1,
        "the CONNECT did not dial again"
    );
}

#[tokio::test]
async fn a_relay_without_a_token_refuses_hints() {
    let port = server_with(|config| {
        config.password = None;
        config.hints = Some(Arc::new(Hints::new()));
    })
    .await;
    let url = format!("ws://127.0.0.1:{port}/wisp");
    let mut ws = connect(&url).await;
    handshake(&mut ws).await;
    let hint = encode_hints(&[Hint {
        host: "127.0.0.1",
        port: 9,
    }]);
    ws.send(Message::Binary(hint)).await.expect("hint");
    let frame = next_frame(&mut ws).await;
    assert_eq!(frame[0], 0x04, "a close, not silence");
    assert_eq!(
        frame[5],
        CloseReason::AuthRequired.to_u8(),
        "auth required, got 0x{:02x}",
        frame[5]
    );
}

fn extension_ids(frame: &[u8]) -> Vec<u8> {
    let mut ids = Vec::new();
    let mut at = 7;
    while at + 5 <= frame.len() {
        let id = frame[at];
        let len = u32::from_le_bytes([frame[at + 1], frame[at + 2], frame[at + 3], frame[at + 4]])
            as usize;
        ids.push(id);
        at += 5 + len;
    }
    ids
}

#[tokio::test]
async fn a_warm_pool_is_advertised_only_when_it_will_run() {
    let with_tokens = server_with(|config| {
        config.password = None;
        config.tokens = Arc::new(Tokens::parse(Some(&format!("t:{SECRET}:-:-"))).expect("tokens"));
        config.hints = Some(Arc::new(Hints::new()));
    })
    .await;
    let mut ws = connect(&format!("ws://127.0.0.1:{with_tokens}/wisp?token={SECRET}")).await;
    let greeting = next_frame(&mut ws).await;
    assert_eq!(greeting[0], 0x05, "greeting comes first");
    assert!(
        extension_ids(&greeting).contains(&EXT_HINTS),
        "hints advertised when a token table exists, got {:02x?}",
        extension_ids(&greeting)
    );

    let no_tokens = server_with(|config| {
        config.password = None;
        config.hints = Some(Arc::new(Hints::new()));
    })
    .await;
    let mut ws = connect(&format!("ws://127.0.0.1:{no_tokens}/wisp")).await;
    let greeting = next_frame(&mut ws).await;
    assert!(
        !extension_ids(&greeting).contains(&EXT_HINTS),
        "no token table means no warm pool offered"
    );

    let disabled = server_with(|config| {
        config.password = None;
        config.tokens = Arc::new(Tokens::parse(Some(&format!("t:{SECRET}:-:-"))).expect("tokens"));
        config.hints = None;
    })
    .await;
    let mut ws = connect(&format!("ws://127.0.0.1:{disabled}/wisp?token={SECRET}")).await;
    let greeting = next_frame(&mut ws).await;
    assert!(
        !extension_ids(&greeting).contains(&EXT_HINTS),
        "a relay that does not run a pool must keep 0x49 off the wire"
    );
}

#[tokio::test]
async fn a_torn_hint_closes_once() {
    let port = server_with(|config| {
        config.password = None;
        config.tokens = Arc::new(Tokens::parse(Some(&format!("t:{SECRET}:-:-"))).expect("tokens"));
        config.hints = Some(Arc::new(Hints::new()));
    })
    .await;
    let mut ws = connect(&format!("ws://127.0.0.1:{port}/wisp?token={SECRET}")).await;
    handshake(&mut ws).await;
    ws.send(Message::Binary(vec![
        0x0e, 0, 0, 0, 0, 2, 0x50, 0x00, b'a', 0x00,
    ]))
    .await
    .expect("torn hint");
    let mut closes = 0;
    let deadline = tokio::time::Instant::now() + Duration::from_millis(400);
    while tokio::time::Instant::now() < deadline {
        match timeout(Duration::from_millis(80), ws.next()).await {
            Ok(Some(Ok(Message::Binary(bytes)))) if bytes.first() == Some(&0x04) => {
                closes += 1;
                assert_eq!(bytes[5], CloseReason::ClientError.to_u8());
            }
            _ => {}
        }
    }
    assert_eq!(closes, 1, "a torn hint closes once, not twice");
}
