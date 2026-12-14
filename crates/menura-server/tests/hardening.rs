//! Hardening gates: the things that used to be open.

use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use menura_core::{
    client_extensions, decode, decode_batch, encode_batch, CloseReason, MenuraExtensions, Packet,
    StreamId, StreamType,
};
use menura_server::metrics::Stats;
use menura_server::session::Registry;
use menura_server::Config;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{connect_async, MaybeTlsStream, WebSocketStream};

type Client = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// What a test cares about in the stream, independent of how it was framed.
#[derive(Debug, PartialEq, Eq)]
enum Seen {
    Continue,
    Data(Vec<u8>),
    Close(CloseReason),
}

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

/// Starts a relay with a config the test tweaked, and hands back the port plus
/// the counters so a test can read them.
async fn relay_with(tweak: impl FnOnce(&mut Config)) -> (u16, Arc<Stats>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let mut config = Config::test_default();
    config.password = None;
    tweak(&mut config);
    let registry = Arc::new(Registry::default());
    let stats = Arc::new(Stats::new());
    let (stop_tx, stop) = watch::channel(false);
    let stats_loop = stats.clone();
    tokio::spawn(async move {
        // The sender has to outlive the relay, or the accept loop sees a closed
        // channel and treats it as a stop signal.
        let _keep_alive = stop_tx;
        let _ = menura_server::run_with(listener, config, registry, stats_loop, stop).await;
    });
    (port, stats)
}

/// Connects without offering a subprotocol, which is what a WISP v1 client does.
async fn connect_v1(port: u16) -> Client {
    let request = format!("ws://127.0.0.1:{port}/")
        .into_client_request()
        .expect("request");
    let (ws, _) = timeout(Duration::from_secs(5), connect_async(request))
        .await
        .expect("connect timeout")
        .expect("connect");
    ws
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

/// Every packet in the next websocket message, batched or not.
async fn next_seen(ws: &mut Client) -> Vec<Seen> {
    let message = loop {
        let message = timeout(Duration::from_secs(5), ws.next())
            .await
            .expect("frame timeout")
            .expect("frame")
            .expect("frame ok");
        if let Message::Binary(bytes) = message {
            break bytes;
        }
    };
    let mut frames: Vec<&[u8]> = vec![&message[..]];
    if decode(&message).is_err() {
        frames = decode_batch(&message).unwrap_or_default();
    }
    let mut seen = Vec::new();
    for frame in frames {
        match decode(frame) {
            Ok(Packet::Continue { .. }) => seen.push(Seen::Continue),
            Ok(Packet::Data { payload, .. }) => seen.push(Seen::Data(payload.to_vec())),
            Ok(Packet::Close { reason, .. }) => seen.push(Seen::Close(reason)),
            _ => {}
        }
    }
    seen
}

/// Reads until the relay says something that is not a bare Continue.
async fn wait_for_close(ws: &mut Client) -> CloseReason {
    for _ in 0..12 {
        for seen in next_seen(ws).await {
            if let Seen::Close(reason) = seen {
                return reason;
            }
        }
    }
    panic!("the relay never closed the stream");
}

async fn send(ws: &mut Client, packet: Packet<'_>, batched: bool) {
    let frame = if batched {
        encode_batch(&[packet.encode()])
    } else {
        packet.encode()
    };
    ws.send(Message::Binary(frame)).await.expect("send");
}

async fn handshake(ws: &mut Client) {
    let extensions = client_extensions(MenuraExtensions::all(), false, None);
    send(
        ws,
        Packet::Info {
            major: 2,
            minor: 1,
            extensions: &extensions,
        },
        false,
    )
    .await;
    let _ = next_seen(ws).await;
}

fn connect_packet(port: u16) -> Packet<'static> {
    Packet::Connect {
        stream: StreamId(1),
        kind: StreamType::Tcp,
        port,
        hostname: "127.0.0.1",
    }
}

/// A v1 client never sends INFO, so it can never sign a challenge. With a key
/// configured the relay used to open the upstream stream anyway; that was an
/// auth bypass whenever key auth was the only credential.
#[tokio::test]
async fn a_v1_client_cannot_skip_key_auth() {
    let echo = echo_server().await;
    let (port, stats) = relay_with(|config| {
        config.password = None;
        config.client_keys = vec![[7u8; 32]];
    })
    .await;
    let mut ws = connect_v1(port).await;
    send(&mut ws, connect_packet(echo), false).await;
    assert_eq!(wait_for_close(&mut ws).await, CloseReason::AuthRequired);
    assert_eq!(Stats::get(&stats.rejects_auth), 1);
}

/// With a password configured, a v1 client was already refused. This keeps that
/// behaviour pinned while the key path above changed.
#[tokio::test]
async fn a_v1_client_without_credentials_is_refused_when_a_password_is_set() {
    let echo = echo_server().await;
    let (port, _) = relay_with(|config| config.password = Some("secret".to_owned())).await;
    let mut ws = connect_v1(port).await;
    send(&mut ws, connect_packet(echo), false).await;
    assert_eq!(wait_for_close(&mut ws).await, CloseReason::AuthRequired);
}

/// The egress policy is checked on the resolved address, so a target that is
/// inward is refused even though the client asked for it politely.
#[tokio::test]
async fn an_inward_target_is_blocked_by_the_default_policy() {
    let echo = echo_server().await;
    let (port, stats) = relay_with(|config| {
        config.egress = menura_core::Policy::public_only();
    })
    .await;
    let mut ws = connect(port, "wisp,wisp+menura").await;
    let _ = next_seen(&mut ws).await;
    handshake(&mut ws).await;
    send(&mut ws, connect_packet(echo), true).await;
    assert_eq!(wait_for_close(&mut ws).await, CloseReason::Blocked);
    assert_eq!(Stats::get(&stats.blocked), 1);
}

/// Loopback stays reachable when the operator allowed it, which is what every
/// test relay and the benchmark rely on.
#[tokio::test]
async fn an_allowed_target_still_connects() {
    let echo = echo_server().await;
    let (port, _) = relay_with(|_| {}).await;
    let mut ws = connect(port, "wisp,wisp+menura").await;
    let _ = next_seen(&mut ws).await;
    handshake(&mut ws).await;
    send(&mut ws, connect_packet(echo), true).await;
    let mut opened = false;
    for _ in 0..6 {
        for seen in next_seen(&mut ws).await {
            if seen == Seen::Continue {
                opened = true;
            }
        }
        if opened {
            break;
        }
    }
    assert!(opened, "an allowed upstream never opened");
}

/// A silent client used to hold a socket and a task forever. The handshake
/// deadline is what bounds that cost.
#[tokio::test]
async fn a_silent_client_is_dropped_after_the_handshake_deadline() {
    let (port, _) = relay_with(|config| {
        config.handshake_timeout = Duration::from_millis(200);
    })
    .await;
    let mut ws = connect(port, "wisp,wisp+menura").await;
    let closed = timeout(Duration::from_secs(5), async {
        loop {
            match ws.next().await {
                None | Some(Err(_)) | Some(Ok(Message::Close(_))) => return true,
                Some(Ok(_)) => continue,
            }
        }
    })
    .await
    .expect("the relay never closed a silent connection");
    assert!(closed);
}

/// An oversized message is refused at the websocket layer instead of being
/// buffered and forwarded upstream.
#[tokio::test]
async fn an_oversized_frame_does_not_get_processed() {
    let (port, _) = relay_with(|config| {
        config.max_frame_bytes = 1024;
    })
    .await;
    let mut ws = connect(port, "wisp,wisp+menura").await;
    let _ = next_seen(&mut ws).await;
    handshake(&mut ws).await;
    let _ = ws.send(Message::Binary(vec![0u8; 8192])).await;
    let closed = timeout(Duration::from_secs(5), async {
        loop {
            match ws.next().await {
                None | Some(Err(_)) | Some(Ok(Message::Close(_))) => return true,
                Some(Ok(_)) => continue,
            }
        }
    })
    .await
    .expect("the relay accepted an oversized frame");
    assert!(closed);
}

/// The counters an operator scrapes have to move when traffic does.
#[tokio::test]
async fn the_counters_move_with_traffic() {
    let echo = echo_server().await;
    let (port, stats) = relay_with(|_| {}).await;
    let mut ws = connect(port, "wisp,wisp+menura").await;
    let _ = next_seen(&mut ws).await;
    handshake(&mut ws).await;
    send(&mut ws, connect_packet(echo), true).await;
    let mut opened = false;
    for _ in 0..6 {
        for seen in next_seen(&mut ws).await {
            if seen == Seen::Continue {
                opened = true;
            }
        }
        if opened {
            break;
        }
    }
    assert!(opened, "the upstream never opened");
    send(
        &mut ws,
        Packet::Data {
            stream: StreamId(1),
            payload: b"hello relay",
        },
        true,
    )
    .await;
    let mut echoed = false;
    for _ in 0..8 {
        for seen in next_seen(&mut ws).await {
            if seen == Seen::Data(b"hello relay".to_vec()) {
                echoed = true;
            }
        }
        if echoed {
            break;
        }
    }
    assert!(echoed, "the echo never came back");
    assert!(Stats::get(&stats.bytes_up) >= 11);
    assert!(Stats::get(&stats.bytes_down) >= 11);
    assert_eq!(Stats::get(&stats.streams_total), 1);
}
