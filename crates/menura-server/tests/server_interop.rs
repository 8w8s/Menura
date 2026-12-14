//! Server gates: stock handshake, auth, Menura negotiation, echo, resume.

use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use menura_core::{
    client_extensions, decode, decode_batch, decode_ext_packet, password_metadata, CloseReason,
    ExtPacket, MenuraExtensions, Packet, Priority, ServerInfo, StreamId, StreamType,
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

async fn echo_server() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind echo");
    let port = listener.local_addr().expect("addr").port();
    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(async move {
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
        }
    });
    port
}

async fn menura_server(password: Option<&str>) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let mut config = Config::test_default();
    config.password = password.map(str::to_owned);
    tokio::spawn(menura_server::run(listener, config));
    port
}

async fn connect(port: u16, subprotocols: &str) -> Client {
    let mut request = format!("ws://127.0.0.1:{port}/")
        .into_client_request()
        .expect("request");
    request.headers_mut().insert(
        "sec-websocket-protocol",
        HeaderValue::from_str(subprotocols).expect("header"),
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

async fn send(ws: &mut Client, packet: Packet<'_>) {
    ws.send(Message::Binary(packet.encode()))
        .await
        .expect("send");
}

async fn send_info(ws: &mut Client, menura: MenuraExtensions, password: Option<(&str, &str)>) {
    let mut extensions = client_extensions(menura, false, None);
    if let Some((user, pass)) = password {
        let blob = password_metadata(user, pass);
        let mut buffer = Vec::new();
        menura_core::encode_extensions(
            &[menura_core::Extension {
                id: menura_core::EXT_PASSWORD,
                metadata: &blob,
            }],
            &mut buffer,
        );
        extensions.extend_from_slice(&buffer);
    }
    let packet = Packet::Info {
        major: 2,
        minor: 1,
        extensions: &extensions,
    };
    send(ws, packet).await;
}

#[tokio::test]
async fn stock_client_handshake_and_echo() {
    let echo = echo_server().await;
    let port = menura_server(Some("secret")).await;
    let mut ws = connect(port, "wisp").await;

    let info = next_frame(&mut ws).await;
    let Packet::Info {
        major,
        minor,
        extensions,
    } = decode(&info).expect("info")
    else {
        panic!("expected info");
    };
    assert_eq!((major, minor), (2, 1));
    let parsed = ServerInfo::parse(major, minor, extensions).expect("parse");
    assert!(
        parsed.menura.is_empty(),
        "stock client sees no Menura extension"
    );
    assert_eq!(parsed.motd, Some("menura test relay"));
    assert!(parsed.password.expect("password extension").required);

    send_info(
        &mut ws,
        MenuraExtensions::none(),
        Some(("menura", "secret")),
    )
    .await;
    let continue_zero = next_frame(&mut ws).await;
    assert_eq!(
        decode(&continue_zero).expect("continue"),
        Packet::Continue {
            stream: StreamId::HANDSHAKE,
            buffer_remaining: 64
        }
    );

    send(
        &mut ws,
        Packet::Connect {
            stream: StreamId(1),
            kind: StreamType::Tcp,
            port: echo,
            hostname: "127.0.0.1",
        },
    )
    .await;
    let opened = next_frame(&mut ws).await;
    assert_eq!(
        decode(&opened).expect("continue"),
        Packet::Continue {
            stream: StreamId(1),
            buffer_remaining: 64
        }
    );

    send(
        &mut ws,
        Packet::Data {
            stream: StreamId(1),
            payload: b"hello menura",
        },
    )
    .await;
    let echoed = next_frame(&mut ws).await;
    match decode(&echoed).expect("data") {
        Packet::Data { stream, payload } => {
            assert_eq!(stream, StreamId(1));
            assert_eq!(payload, b"hello menura");
        }
        other => panic!("expected data, got {other:?}"),
    }
}

#[tokio::test]
async fn missing_credentials_are_refused() {
    let port = menura_server(Some("secret")).await;
    let mut ws = connect(port, "wisp").await;
    let _ = next_frame(&mut ws).await;
    send_info(&mut ws, MenuraExtensions::none(), None).await;
    let refusal = next_frame(&mut ws).await;
    assert_eq!(
        decode(&refusal).expect("close"),
        Packet::Close {
            stream: StreamId::HANDSHAKE,
            reason: CloseReason::AuthRequired
        }
    );
}

#[tokio::test]
async fn wrong_password_is_refused() {
    let port = menura_server(Some("secret")).await;
    let mut ws = connect(port, "wisp").await;
    let _ = next_frame(&mut ws).await;
    send_info(&mut ws, MenuraExtensions::none(), Some(("menura", "nope"))).await;
    let refusal = next_frame(&mut ws).await;
    assert_eq!(
        decode(&refusal).expect("close"),
        Packet::Close {
            stream: StreamId::HANDSHAKE,
            reason: CloseReason::AuthBadCredentials
        }
    );
}

#[tokio::test]
async fn menura_client_negotiates_batching_and_flow() {
    let echo = echo_server().await;
    let port = menura_server(Some("secret")).await;
    let mut ws = connect(port, "wisp,wisp+menura").await;

    let info = next_frame(&mut ws).await;
    let Packet::Info {
        major,
        minor,
        extensions,
    } = decode(&info).expect("info")
    else {
        panic!("expected info");
    };
    let parsed = ServerInfo::parse(major, minor, extensions).expect("parse");
    assert_eq!(
        parsed.menura,
        MenuraExtensions::all(),
        "menura offer is advertised"
    );

    send_info(&mut ws, MenuraExtensions::all(), Some(("menura", "secret"))).await;
    let continue_zero = next_frame(&mut ws).await;
    let handshake = decode_batch(&continue_zero).expect("batch envelope");
    assert!(matches!(decode(handshake[0]), Ok(Packet::Continue { .. })));

    let connect_bytes = Packet::Connect {
        stream: StreamId(2),
        kind: StreamType::Tcp,
        port: echo,
        hostname: "127.0.0.1",
    }
    .encode();
    let priority = ExtPacket::Priority {
        stream: StreamId(2),
        class: Priority::Navigation,
    }
    .encode();
    let envelope = menura_core::encode_batch(&[connect_bytes, priority]);
    ws.send(Message::Binary(envelope))
        .await
        .expect("send batch");

    let frame = next_frame(&mut ws).await;
    let packets = decode_batch(&frame).expect("batch envelope");
    let mut saw_continue = false;
    let mut saw_window = false;
    for packet in packets {
        if let Ok(Packet::Continue { .. }) = decode(packet) {
            saw_continue = true;
        }
        if let Ok(ExtPacket::WindowUpdate { credit, .. }) = decode_ext_packet(packet) {
            assert_eq!(credit, 64 * 1024);
            saw_window = true;
        }
    }
    assert!(saw_continue, "stream open confirmation");
    assert!(saw_window, "initial flow credit");

    let data = Packet::Data {
        stream: StreamId(2),
        payload: b"over menura",
    }
    .encode();
    let envelope = menura_core::encode_batch(&[data]);
    ws.send(Message::Binary(envelope)).await.expect("send data");
    let frame = next_frame(&mut ws).await;
    let packets = decode_batch(&frame).expect("batch");
    let mut echoed = None;
    for packet in packets {
        if let Ok(Packet::Data { payload, .. }) = decode(packet) {
            echoed = Some(payload.to_vec());
        }
    }
    assert_eq!(echoed.expect("echoed data"), b"over menura".to_vec());
}

#[tokio::test]
async fn resume_reattaches_after_websocket_drop() {
    let echo = echo_server().await;
    let port = menura_server(Some("secret")).await;
    let token = [7u8; 16];

    let mut ws = connect(port, "wisp,wisp+menura").await;
    let _ = next_frame(&mut ws).await;
    let mut extensions = client_extensions(MenuraExtensions::all(), false, Some(&token));
    let mut password_entry = Vec::new();
    let blob = password_metadata("menura", "secret");
    menura_core::encode_extensions(
        &[menura_core::Extension {
            id: menura_core::EXT_PASSWORD,
            metadata: &blob,
        }],
        &mut password_entry,
    );
    extensions.extend_from_slice(&password_entry);
    send(
        &mut ws,
        Packet::Info {
            major: 2,
            minor: 1,
            extensions: &extensions,
        },
    )
    .await;
    let _ = next_frame(&mut ws).await;

    let connect_packet = Packet::Connect {
        stream: StreamId(9),
        kind: StreamType::Tcp,
        port: echo,
        hostname: "127.0.0.1",
    }
    .encode();
    ws.send(Message::Binary(menura_core::encode_batch(&[
        connect_packet,
    ])))
    .await
    .expect("connect");
    let _ = next_frame(&mut ws).await;
    let data = Packet::Data {
        stream: StreamId(9),
        payload: b"before",
    }
    .encode();
    ws.send(Message::Binary(menura_core::encode_batch(&[data])))
        .await
        .expect("data");
    let frame = next_frame(&mut ws).await;
    assert!(frame.len() > 4, "echo before drop");

    drop(ws);

    let mut ws = connect(port, "wisp,wisp+menura").await;
    let _ = next_frame(&mut ws).await;
    send(
        &mut ws,
        Packet::Info {
            major: 2,
            minor: 1,
            extensions: &extensions,
        },
    )
    .await;
    let _ = next_frame(&mut ws).await;

    let mut resume = ExtPacket::Resume {
        entries: vec![menura_core::ResumeEntry {
            stream: StreamId(9),
            recv_offset: 6,
            send_offset: 6,
        }],
    }
    .encode();
    let mut resume_packets = Vec::new();
    resume_packets.append(&mut resume);
    ws.send(Message::Binary(menura_core::encode_batch(&[
        resume_packets,
    ])))
    .await
    .expect("resume");

    let data = Packet::Data {
        stream: StreamId(9),
        payload: b"after",
    }
    .encode();
    ws.send(Message::Binary(menura_core::encode_batch(&[data])))
        .await
        .expect("data after resume");
    // A resume is answered with the applied offset before the next echo, so
    // control frames can come first.
    let mut echoed = None;
    let mut applied = None;
    for _ in 0..4 {
        let frame = next_frame(&mut ws).await;
        let packets = decode_batch(&frame).expect("batch");
        for packet in packets {
            if let Ok(Packet::Data { payload, .. }) = decode(packet) {
                echoed = Some(payload.to_vec());
            }
            if let Ok(ExtPacket::Ack {
                applied: offset, ..
            }) = decode_ext_packet(packet)
            {
                applied = Some(offset);
            }
            if let Ok(Packet::Close { reason, .. }) = decode(packet) {
                panic!("stream closed after resume: {reason:?}");
            }
        }
        if echoed.is_some() && applied.is_some() {
            break;
        }
    }
    assert_eq!(echoed.expect("echo after resume"), b"after".to_vec());
    assert_eq!(
        applied.expect("ack after resume"),
        6,
        "the relay must report how much of the stream it wrote upstream"
    );
}

fn keypair(seed: u8) -> ed25519_dalek::SigningKey {
    ed25519_dalek::SigningKey::from_bytes(&[seed; 32])
}

async fn key_server(public_key: [u8; 32]) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let mut config = Config::test_default();
    config.password = None;
    config.client_keys = vec![public_key];
    tokio::spawn(menura_server::run(listener, config));
    port
}

async fn challenge_from(ws: &mut Client) -> Vec<u8> {
    let info = next_frame(ws).await;
    let Packet::Info {
        major,
        minor,
        extensions,
    } = decode(&info).expect("info")
    else {
        panic!("expected info");
    };
    let parsed = ServerInfo::parse(major, minor, extensions).expect("parse");
    parsed.key.expect("key challenge").challenge.to_vec()
}

async fn send_key_info(ws: &mut Client, key: &ed25519_dalek::SigningKey, challenge: &[u8]) {
    use ed25519_dalek::Signer;
    let public = key.verifying_key().to_bytes();
    let signature = key.sign(challenge).to_bytes();
    let blob =
        menura_core::key_auth_metadata("menura", menura_core::ALG_ED25519, &public, &signature);
    let mut extensions = client_extensions(MenuraExtensions::none(), false, None);
    let mut entry = Vec::new();
    menura_core::encode_extensions(
        &[menura_core::Extension {
            id: menura_core::EXT_KEY,
            metadata: &blob,
        }],
        &mut entry,
    );
    extensions.extend_from_slice(&entry);
    send(
        ws,
        Packet::Info {
            major: 2,
            minor: 1,
            extensions: &extensions,
        },
    )
    .await;
}

#[tokio::test]
async fn key_auth_accepts_a_valid_signature() {
    let key = keypair(42);
    let port = key_server(key.verifying_key().to_bytes()).await;
    let mut ws = connect(port, "wisp").await;
    let challenge = challenge_from(&mut ws).await;
    assert_eq!(challenge.len(), 32);
    send_key_info(&mut ws, &key, &challenge).await;
    assert_eq!(
        decode(&next_frame(&mut ws).await).expect("continue"),
        Packet::Continue {
            stream: StreamId::HANDSHAKE,
            buffer_remaining: 64
        }
    );
}

#[tokio::test]
async fn key_auth_rejects_a_foreign_key() {
    let key = keypair(42);
    let port = key_server(key.verifying_key().to_bytes()).await;
    let mut ws = connect(port, "wisp").await;
    let challenge = challenge_from(&mut ws).await;
    send_key_info(&mut ws, &keypair(7), &challenge).await;
    assert_eq!(
        decode(&next_frame(&mut ws).await).expect("close"),
        Packet::Close {
            stream: StreamId::HANDSHAKE,
            reason: CloseReason::AuthBadSignature
        }
    );
}

#[tokio::test]
async fn key_auth_rejects_missing_signature() {
    let key = keypair(42);
    let port = key_server(key.verifying_key().to_bytes()).await;
    let mut ws = connect(port, "wisp").await;
    let _ = challenge_from(&mut ws).await;
    send_info(&mut ws, MenuraExtensions::none(), None).await;
    assert_eq!(
        decode(&next_frame(&mut ws).await).expect("close"),
        Packet::Close {
            stream: StreamId::HANDSHAKE,
            reason: CloseReason::AuthRequired
        }
    );
}

fn stock_data(frame: &[u8]) -> Vec<u8> {
    match decode(frame) {
        Ok(Packet::Data { payload, .. }) => payload.to_vec(),
        other => panic!("expected data, got {other:?}"),
    }
}

async fn stock_session(port: u16, stream: StreamId) -> Client {
    let mut ws = connect(port, "wisp").await;
    let _ = next_frame(&mut ws).await;
    send_info(
        &mut ws,
        MenuraExtensions::none(),
        Some(("menura", "secret")),
    )
    .await;
    let _ = next_frame(&mut ws).await;
    let _ = stream;
    ws
}

#[tokio::test]
async fn sessions_without_a_token_do_not_share_state() {
    let echo = echo_server().await;
    let port = menura_server(Some("secret")).await;

    let mut first = stock_session(port, StreamId(1)).await;
    send(
        &mut first,
        Packet::Connect {
            stream: StreamId(1),
            kind: StreamType::Tcp,
            port: echo,
            hostname: "127.0.0.1",
        },
    )
    .await;
    let _ = next_frame(&mut first).await;

    // Same stream id on a second connection: without isolation this second
    // session would take over the first one's upstream socket.
    let mut second = stock_session(port, StreamId(1)).await;
    send(
        &mut second,
        Packet::Connect {
            stream: StreamId(1),
            kind: StreamType::Tcp,
            port: echo,
            hostname: "127.0.0.1",
        },
    )
    .await;
    let _ = next_frame(&mut second).await;

    send(
        &mut first,
        Packet::Data {
            stream: StreamId(1),
            payload: b"first",
        },
    )
    .await;
    send(
        &mut second,
        Packet::Data {
            stream: StreamId(1),
            payload: b"second",
        },
    )
    .await;

    assert_eq!(stock_data(&next_frame(&mut first).await), b"first".to_vec());
    assert_eq!(
        stock_data(&next_frame(&mut second).await),
        b"second".to_vec()
    );
}

#[tokio::test]
async fn refused_upstream_closes_the_stream() {
    let port = menura_server(Some("secret")).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let dead = listener.local_addr().expect("addr").port();
    drop(listener);

    let mut ws = stock_session(port, StreamId(4)).await;
    send(
        &mut ws,
        Packet::Connect {
            stream: StreamId(4),
            kind: StreamType::Tcp,
            port: dead,
            hostname: "127.0.0.1",
        },
    )
    .await;

    let mut reason = None;
    for _ in 0..4 {
        let frame = next_frame(&mut ws).await;
        if let Ok(Packet::Close { reason: closed, .. }) = decode(&frame) {
            reason = Some(closed);
            break;
        }
    }
    assert!(
        matches!(
            reason,
            Some(CloseReason::Refused) | Some(CloseReason::Unreachable)
        ),
        "a failed connect has to be reported, got {reason:?}"
    );
}

fn collect_data(frames: &[Vec<u8>]) -> Vec<u8> {
    let mut out = Vec::new();
    for frame in frames {
        let Ok(packets) = decode_batch(frame) else {
            continue;
        };
        for packet in packets {
            if let Ok(Packet::Data { payload, .. }) = decode(packet) {
                out.extend_from_slice(payload);
            }
        }
    }
    out
}

#[tokio::test]
async fn resume_replays_unacked_bytes_from_the_client_offset() {
    let echo = echo_server().await;
    let port = menura_server(Some("secret")).await;
    let token = [11u8; 16];
    let mut extensions = client_extensions(MenuraExtensions::all(), false, Some(&token));
    let blob = password_metadata("menura", "secret");
    let mut entry = Vec::new();
    menura_core::encode_extensions(
        &[menura_core::Extension {
            id: menura_core::EXT_PASSWORD,
            metadata: &blob,
        }],
        &mut entry,
    );
    extensions.extend_from_slice(&entry);

    let mut ws = connect(port, "wisp,wisp+menura").await;
    let _ = next_frame(&mut ws).await;
    send(
        &mut ws,
        Packet::Info {
            major: 2,
            minor: 1,
            extensions: &extensions,
        },
    )
    .await;
    let _ = next_frame(&mut ws).await;

    let connect_packet = Packet::Connect {
        stream: StreamId(5),
        kind: StreamType::Tcp,
        port: echo,
        hostname: "127.0.0.1",
    }
    .encode();
    ws.send(Message::Binary(menura_core::encode_batch(&[
        connect_packet,
    ])))
    .await
    .expect("connect");
    let _ = next_frame(&mut ws).await;

    let data = Packet::Data {
        stream: StreamId(5),
        payload: b"abcdef",
    }
    .encode();
    ws.send(Message::Binary(menura_core::encode_batch(&[data])))
        .await
        .expect("data");
    let echoed = collect_data(&[next_frame(&mut ws).await]);
    assert_eq!(echoed, b"abcdef".to_vec());

    drop(ws);

    let mut ws = connect(port, "wisp,wisp+menura").await;
    let _ = next_frame(&mut ws).await;
    send(
        &mut ws,
        Packet::Info {
            major: 2,
            minor: 1,
            extensions: &extensions,
        },
    )
    .await;
    let _ = next_frame(&mut ws).await;

    let resume = ExtPacket::Resume {
        entries: vec![menura_core::ResumeEntry {
            stream: StreamId(5),
            recv_offset: 2,
            send_offset: 6,
        }],
    }
    .encode();
    ws.send(Message::Binary(menura_core::encode_batch(&[resume])))
        .await
        .expect("resume");

    let mut replayed = Vec::new();
    for _ in 0..4 {
        if replayed.len() >= 4 {
            break;
        }
        let frame = next_frame(&mut ws).await;
        replayed.extend(collect_data(&[frame]));
    }
    assert_eq!(
        replayed,
        b"cdef".to_vec(),
        "resume replays from the client offset, not from zero"
    );
}

#[tokio::test]
async fn malformed_batch_closes_with_client_error() {
    let port = menura_server(Some("secret")).await;
    let mut ws = connect(port, "wisp,wisp+menura").await;
    let _ = next_frame(&mut ws).await;
    send_info(&mut ws, MenuraExtensions::all(), Some(("menura", "secret"))).await;
    let _ = next_frame(&mut ws).await;

    ws.send(Message::Binary(vec![0, 0, 0, 9, 1]))
        .await
        .expect("send garbage");
    let frame = next_frame(&mut ws).await;
    let packets = decode_batch(&frame).expect("batched close");
    let close = packets
        .iter()
        .find_map(|packet| match decode(packet) {
            Ok(Packet::Close { reason, .. }) => Some(reason),
            _ => None,
        })
        .expect("close packet");
    assert_eq!(close, CloseReason::ClientError);
}

#[tokio::test]
async fn a_reused_stream_id_keeps_the_new_stream() {
    let echo = echo_server().await;
    let port = menura_server(Some("secret")).await;
    let mut ws = stock_session(port, StreamId(3)).await;

    send(
        &mut ws,
        Packet::Connect {
            stream: StreamId(3),
            kind: StreamType::Tcp,
            port: echo,
            hostname: "127.0.0.1",
        },
    )
    .await;
    let _ = next_frame(&mut ws).await;
    send(
        &mut ws,
        Packet::Data {
            stream: StreamId(3),
            payload: b"one",
        },
    )
    .await;
    assert_eq!(stock_data(&next_frame(&mut ws).await), b"one".to_vec());

    // The same id again on the same session. The task of the old stream must not
    // tear the new one down when its socket finally closes.
    send(
        &mut ws,
        Packet::Connect {
            stream: StreamId(3),
            kind: StreamType::Tcp,
            port: echo,
            hostname: "127.0.0.1",
        },
    )
    .await;
    let reopened = next_frame(&mut ws).await;
    assert!(
        matches!(decode(&reopened), Ok(Packet::Continue { stream, .. }) if stream == StreamId(3)),
        "the reused id has to be opened again"
    );

    send(
        &mut ws,
        Packet::Data {
            stream: StreamId(3),
            payload: b"two",
        },
    )
    .await;
    let mut echoed = None;
    let mut closed = None;
    for _ in 0..4 {
        let frame = next_frame(&mut ws).await;
        match decode(&frame) {
            Ok(Packet::Data { payload, .. }) => {
                echoed = Some(payload.to_vec());
                break;
            }
            Ok(Packet::Close { reason, .. }) => {
                closed = Some(reason);
                break;
            }
            _ => {}
        }
    }
    assert_eq!(
        closed, None,
        "the reused id must not be closed by the old task"
    );
    assert_eq!(echoed.expect("echo on the reused id"), b"two".to_vec());
}
