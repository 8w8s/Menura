//! Release 2 gates: token table, byte budget, fairness and UDP streams.
//!
//! These drive a real relay over a real websocket, because the parts that go
//! wrong here (which credential is looked at, when a counter trips, whether the
//! socket a datagram came back on still belongs to the stream) are exactly the
//! parts a unit test cannot see.

use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use menura_core::{
    client_extensions, decode, CloseReason, MenuraExtensions, Packet, ServerInfo, StreamId,
    StreamType,
};
use menura_server::fairness::Fairness;
use menura_server::tokens::Tokens;
use menura_server::Config;
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{connect_async, MaybeTlsStream, WebSocketStream};

type Client = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// Long enough to pass the sixteen character minimum.
const SECRET: &str = "0123456789abcdef0123";

async fn server_with(configure: impl FnOnce(&mut Config)) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let mut config = Config::test_default();
    configure(&mut config);
    tokio::spawn(menura_server::run(listener, config));
    port
}

async fn try_connect(url: &str) -> Result<Client, tokio_tungstenite::tungstenite::Error> {
    let mut request = url.into_client_request().expect("request");
    request
        .headers_mut()
        .insert("sec-websocket-protocol", HeaderValue::from_static("wisp"));
    timeout(Duration::from_secs(5), connect_async(request))
        .await
        .expect("connect timeout")
        .map(|(ws, _)| ws)
}

async fn connect_forwarded(
    url: &str,
    forwarded: &str,
) -> Result<Client, tokio_tungstenite::tungstenite::Error> {
    let mut request = url.into_client_request().expect("request");
    request
        .headers_mut()
        .insert("sec-websocket-protocol", HeaderValue::from_static("wisp"));
    request.headers_mut().insert(
        "x-forwarded-for",
        HeaderValue::from_str(forwarded).expect("header"),
    );
    timeout(Duration::from_secs(5), connect_async(request))
        .await
        .expect("connect timeout")
        .map(|(ws, _)| ws)
}

async fn connect(url: &str) -> Client {
    match try_connect(url).await {
        Ok(ws) => ws,
        Err(error) => panic!("connect failed: {error}"),
    }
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

/// Opens a stock session: INFO with no credentials, then the handshake CONTINUE.
///
/// Returns whether the greeting advertised UDP, because a client is only allowed
/// to try a datagram stream when the relay said it would take one.
async fn handshake(ws: &mut Client) -> bool {
    // The relay speaks first, so the greeting has to be read before the INFO.
    let hello = next_frame(ws).await;
    let udp = match decode(&hello) {
        Ok(Packet::Info {
            major,
            minor,
            extensions,
        }) => {
            ServerInfo::parse(major, minor, extensions)
                .expect("server info")
                .udp
        }
        other => panic!("expected the relay greeting, got {other:?}"),
    };
    let extensions = client_extensions(MenuraExtensions::none(), false, None);
    send(
        ws,
        Packet::Info {
            major: 2,
            minor: 1,
            extensions: &extensions,
        },
    )
    .await;
    let opened = next_frame(ws).await;
    assert_eq!(
        decode(&opened).expect("continue"),
        Packet::Continue {
            stream: StreamId::HANDSHAKE,
            buffer_remaining: 64
        }
    );
    udp
}

async fn tcp_echo_server() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind echo");
    let port = listener.local_addr().expect("addr").port();
    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(async move {
                let mut buffer = [0u8; 64 * 1024];
                loop {
                    match tokio::io::AsyncReadExt::read(&mut socket, &mut buffer).await {
                        Ok(0) | Err(_) => return,
                        Ok(read) => {
                            if tokio::io::AsyncWriteExt::write_all(&mut socket, &buffer[..read])
                                .await
                                .is_err()
                            {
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

async fn udp_echo_server() -> u16 {
    let socket = UdpSocket::bind("127.0.0.1:0").await.expect("bind udp echo");
    let port = socket.local_addr().expect("addr").port();
    tokio::spawn(async move {
        let mut buffer = [0u8; 2048];
        loop {
            let Ok((read, peer)) = socket.recv_from(&mut buffer).await else {
                return;
            };
            let _ = socket.send_to(&buffer[..read], peer).await;
        }
    });
    port
}

fn status_of(error: tokio_tungstenite::tungstenite::Error) -> u16 {
    match error {
        tokio_tungstenite::tungstenite::Error::Http(response) => response.status().as_u16(),
        other => panic!("expected an http refusal, got {other}"),
    }
}

#[tokio::test]
async fn the_token_table_gates_the_handshake() {
    let port = server_with(|config| {
        config.password = None;
        config.tokens =
            Arc::new(Tokens::parse(Some(&format!("alice:{SECRET}:-:-"))).expect("token table"));
    })
    .await;
    let base = format!("ws://127.0.0.1:{port}/");

    let missing = match try_connect(&base).await {
        Ok(_) => panic!("a handshake without a token must be refused"),
        Err(error) => status_of(error),
    };
    assert_eq!(missing, 401);

    let wrong = format!("{base}?token=not-the-secret-000");
    let wrong = match try_connect(&wrong).await {
        Ok(_) => panic!("a wrong token must be refused"),
        Err(error) => status_of(error),
    };
    assert_eq!(wrong, 401);

    let right = format!("{base}?token={SECRET}");
    let mut ws = connect(&right).await;
    let _udp = handshake(&mut ws).await;
}

#[tokio::test]
async fn a_spent_token_budget_closes_the_session_with_throttled() {
    let echo = tcp_echo_server().await;
    let port = server_with(|config| {
        config.password = None;
        config.tokens =
            Arc::new(Tokens::parse(Some(&format!("small:{SECRET}:-:1"))).expect("token table"));
    })
    .await;
    let mut ws = connect(&format!("ws://127.0.0.1:{port}/?token={SECRET}")).await;
    let _udp = handshake(&mut ws).await;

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
    let _ = next_frame(&mut ws).await;

    // Twice the one mebibyte budget in one packet. The charge happens before the
    // bytes reach the origin, so the echo never sees this payload.
    let payload = vec![7u8; 2 * 1024 * 1024];
    send(
        &mut ws,
        Packet::Data {
            stream: StreamId(1),
            payload: &payload,
        },
    )
    .await;

    let mut closed = None;
    for _ in 0..4 {
        let frame = next_frame(&mut ws).await;
        if let Ok(Packet::Close { stream, reason }) = decode(&frame) {
            closed = Some((stream, reason));
            break;
        }
    }
    assert_eq!(
        closed,
        Some((StreamId::HANDSHAKE, CloseReason::Throttled)),
        "the relay has to cut the session and say why"
    );
}

#[tokio::test]
async fn the_fairness_bucket_refuses_with_retry_after() {
    let port = server_with(|config| {
        config.fairness = Some(Arc::new(Fairness::parse("1/60@0").expect("fairness")));
    })
    .await;
    let url = format!("ws://127.0.0.1:{port}/");
    let first = connect(&url).await;

    match try_connect(&url).await {
        Ok(_) => panic!("the bucket holds one handshake, so the second must wait or go"),
        Err(tokio_tungstenite::tungstenite::Error::Http(response)) => {
            assert_eq!(response.status().as_u16(), 503);
            let retry = response
                .headers()
                .get("retry-after")
                .expect("a refusal has to say when to come back");
            let seconds: u64 = retry.to_str().expect("ascii").parse().expect("seconds");
            assert!(seconds >= 1, "retry-after was {seconds}");
        }
        Err(other) => panic!("expected 503, got {other}"),
    }
    drop(first);
}

#[tokio::test]
async fn a_udp_stream_carries_datagrams_both_ways() {
    let echo = udp_echo_server().await;
    let port = server_with(|config| {
        config.password = None;
        config.udp_ports = vec![echo];
    })
    .await;
    let mut ws = connect(&format!("ws://127.0.0.1:{port}/")).await;
    let udp = handshake(&mut ws).await;
    assert!(udp, "a relay that takes datagrams has to advertise it");

    send(
        &mut ws,
        Packet::Connect {
            stream: StreamId(1),
            kind: StreamType::Udp,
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
        },
        "a datagram stream still gets its CONTINUE"
    );

    send(
        &mut ws,
        Packet::Data {
            stream: StreamId(1),
            payload: b"ping through the tunnel",
        },
    )
    .await;
    let echoed = next_frame(&mut ws).await;
    match decode(&echoed).expect("data") {
        Packet::Data { stream, payload } => {
            assert_eq!(stream, StreamId(1));
            assert_eq!(payload, b"ping through the tunnel");
        }
        other => panic!("expected data, got {other:?}"),
    }
}

#[tokio::test]
async fn a_udp_port_outside_the_allowlist_is_refused() {
    let echo = udp_echo_server().await;
    let port = server_with(|config| {
        config.password = None;
        config.udp_ports = vec![53];
    })
    .await;
    let mut ws = connect(&format!("ws://127.0.0.1:{port}/")).await;
    let _udp = handshake(&mut ws).await;

    send(
        &mut ws,
        Packet::Connect {
            stream: StreamId(1),
            kind: StreamType::Udp,
            port: echo,
            hostname: "127.0.0.1",
        },
    )
    .await;
    let frame = next_frame(&mut ws).await;
    assert_eq!(
        decode(&frame).expect("close"),
        Packet::Close {
            stream: StreamId(1),
            reason: CloseReason::InvalidInfo
        }
    );
}

#[tokio::test]
async fn an_empty_udp_allowlist_hides_the_capability() {
    let port = server_with(|config| {
        config.password = None;
        config.udp_ports = Vec::new();
    })
    .await;
    let mut ws = connect(&format!("ws://127.0.0.1:{port}/")).await;
    let udp = handshake(&mut ws).await;
    assert!(
        !udp,
        "a relay that refuses every datagram must not advertise UDP"
    );

    send(
        &mut ws,
        Packet::Connect {
            stream: StreamId(1),
            kind: StreamType::Udp,
            port: 53,
            hostname: "127.0.0.1",
        },
    )
    .await;
    let frame = next_frame(&mut ws).await;
    assert_eq!(
        decode(&frame).expect("close"),
        Packet::Close {
            stream: StreamId(1),
            reason: CloseReason::InvalidInfo
        }
    );
}

#[tokio::test]
async fn a_trusted_forwarding_header_keys_the_bucket() {
    let port = server_with(|config| {
        config.fairness = Some(Arc::new(Fairness::parse("1/60@0").expect("limit")));
        config.trust_proxy = true;
    })
    .await;
    let url = format!("ws://127.0.0.1:{port}/wisp");
    assert!(connect_forwarded(&url, "203.0.113.7").await.is_ok());
    assert!(
        connect_forwarded(&url, "203.0.113.8").await.is_ok(),
        "a different client has its own bucket"
    );
    assert!(
        connect_forwarded(&url, "203.0.113.7").await.is_err(),
        "the same client is refused even though the socket is shared"
    );
}

#[tokio::test]
async fn a_forwarding_header_is_ignored_without_the_flag() {
    let port = server_with(|config| {
        config.fairness = Some(Arc::new(Fairness::parse("1/60@0").expect("limit")));
    })
    .await;
    let url = format!("ws://127.0.0.1:{port}/wisp");
    assert!(connect_forwarded(&url, "203.0.113.7").await.is_ok());
    assert!(
        connect_forwarded(&url, "203.0.113.8").await.is_err(),
        "the socket address is the key when the flag is off"
    );
}
