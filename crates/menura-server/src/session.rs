//! Per-connection handshake, packet dispatch, priority lanes, resume registry.

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use ed25519_dalek::{Signature, VerifyingKey};
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use menura_core::{
    decode, decode_batch, decode_ext_packet, decode_extensions, encode_batch, negotiate,
    parse_key_auth_metadata, parse_password_metadata, server_extensions, CloseReason, ExtPacket,
    MenuraExt, MenuraExtensions, Packet, Priority, ServerInfo, StreamId, StreamType, ALG_ED25519,
    EXT_KEY, EXT_PASSWORD, VERSION_MAJOR, VERSION_MINOR,
};
use rand::RngCore;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, watch, Mutex};
use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{accept_hdr_async_with_config, WebSocketStream};

use crate::hints::Hints;
use crate::metrics::Stats;
use crate::stream::{self, Offsets, StreamCmd, StreamHandle};
use crate::tokens::{now_epoch, Grant};
use crate::udp;
use crate::Config;

pub type Error = Box<dyn std::error::Error + Send + Sync>;

type Sink = SplitSink<WebSocketStream<TcpStream>, Message>;
type Source = SplitStream<WebSocketStream<TcpStream>>;
type Lane = mpsc::Sender<Vec<u8>>;

const LANES: usize = 4;
const MAX_BATCH: usize = 64;
/// Entries one HINTS packet may name, and one session may spend in total.
const HINT_PACKET_MAX: usize = 16;
const HINT_SESSION_BUDGET: u32 = 64;
const RESUME_TOKEN_LEN: usize = 16;
/// Packets a writer lane may hold before the producer waits. This is the relay's
/// memory bound per connection: without it a client that stops reading from the
/// websocket would let the upstream buffering grow without limit.
const LANE_CAPACITY: usize = 64;

#[derive(Default)]
pub struct Registry {
    sessions: std::sync::Mutex<HashMap<[u8; RESUME_TOKEN_LEN], Arc<SessionShared>>>,
}

impl Registry {
    pub fn get(&self, token: &[u8; RESUME_TOKEN_LEN]) -> Option<Arc<SessionShared>> {
        self.sessions.lock().expect("registry").get(token).cloned()
    }

    pub fn insert(&self, token: [u8; RESUME_TOKEN_LEN], session: Arc<SessionShared>) {
        self.sessions
            .lock()
            .expect("registry")
            .insert(token, session);
    }

    pub fn remove(&self, token: &[u8; RESUME_TOKEN_LEN]) {
        self.sessions.lock().expect("registry").remove(token);
    }
}

struct State {
    lanes: Option<[Lane; LANES]>,
    streams: HashMap<u32, StreamHandle>,
    /// Handed out to every CONNECT so a stream task can prove it still owns its
    /// id when it reports a close.
    next_epoch: u64,
    batch: bool,
    flow: bool,
    /// NATIVE negotiated: request bytes may arrive before CONTINUE.
    native: bool,
    buffer_packets: u32,
    window_bytes: u32,
    max_streams: usize,
}

pub struct SessionShared {
    token: [u8; RESUME_TOKEN_LEN],
    /// Only registered sessions take part in resume. A session without a real
    /// token must never be reachable from another connection.
    registered: bool,
    stats: Arc<Stats>,
    state: Mutex<State>,
    /// The token this session was admitted under, set once after the INFO.
    grant: std::sync::OnceLock<Arc<Grant>>,
    /// Latched when the token budget runs out, so the hot paths read one flag.
    budget_hit: AtomicBool,
}

impl SessionShared {
    fn new(
        token: [u8; RESUME_TOKEN_LEN],
        registered: bool,
        config: &Config,
        menura: MenuraExtensions,
        stats: Arc<Stats>,
    ) -> Self {
        Self {
            token,
            registered,
            stats,
            grant: std::sync::OnceLock::new(),
            budget_hit: AtomicBool::new(false),
            state: Mutex::new(State {
                lanes: None,
                streams: HashMap::new(),
                next_epoch: 1,
                batch: menura.has(MenuraExt::Batch),
                flow: menura.has(MenuraExt::Flow),
                native: menura.has(MenuraExt::Native),
                buffer_packets: config.buffer_packets,
                window_bytes: config.window_bytes,
                max_streams: config.max_streams,
            }),
        }
    }

    /// Books bytes against the token budget, in both directions.
    fn charge(&self, bytes: u64) -> bool {
        let Some(grant) = self.grant.get() else {
            return true;
        };
        if grant.charge(bytes) {
            return true;
        }
        self.budget_hit.store(true, Ordering::Relaxed);
        false
    }

    /// True once this session owes more than its token paid for.
    pub(crate) fn over_budget(&self) -> bool {
        self.budget_hit.load(Ordering::Relaxed)
    }

    pub const fn token(&self) -> &[u8; RESUME_TOKEN_LEN] {
        &self.token
    }

    pub fn stats(&self) -> &Arc<Stats> {
        &self.stats
    }

    /// Clones the lane sender for `id` in a single state-lock acquisition.
    async fn sender_for(&self, id: StreamId) -> Option<Lane> {
        let state = self.state.lock().await;
        let lane = state
            .streams
            .get(&id.0)
            .map_or(LANES - 1, |handle| handle.priority.to_u8() as usize);
        state
            .lanes
            .as_ref()
            .map(|lanes| lanes[lane.min(LANES - 1)].clone())
    }

    /// Sends one packet on a lane.
    ///
    /// The sender is cloned out of the state lock before awaiting, so a full
    /// lane parks this caller (back pressure up to TCP) without holding the
    /// session lock and without blocking other lanes.
    async fn send_lane(&self, lane: usize, bytes: Vec<u8>) {
        let sender = {
            let state = self.state.lock().await;
            state
                .lanes
                .as_ref()
                .map(|lanes| lanes[lane.min(LANES - 1)].clone())
        };
        if let Some(sender) = sender {
            let _ = sender.send(bytes).await;
        }
    }

    pub async fn on_stream_open(&self, id: StreamId, window: u32, flow: bool) {
        let (sender, buffer_packets) = {
            let state = self.state.lock().await;
            let lane = match state.streams.get(&id.0) {
                Some(handle) => {
                    handle.early.mark_opened();
                    handle.priority.to_u8() as usize
                }
                None => LANES - 1,
            };
            let sender = state
                .lanes
                .as_ref()
                .map(|lanes| lanes[lane.min(LANES - 1)].clone());
            (sender, state.buffer_packets)
        };
        let Some(sender) = sender else {
            return;
        };
        let opened = Packet::Continue {
            stream: id,
            buffer_remaining: buffer_packets,
        }
        .encode();
        let _ = sender.send(opened).await;
        if flow {
            let _ = sender
                .send(
                    ExtPacket::WindowUpdate {
                        stream: id,
                        credit: window,
                    }
                    .encode(),
                )
                .await;
        }
    }

    pub async fn on_stream_closed(&self, epoch: u64, id: StreamId, reason: CloseReason) {
        let lane = {
            let mut state = self.state.lock().await;
            match state.streams.get(&id.0) {
                // A newer CONNECT owns this id now. Reporting a close for it
                // would take down a stream this task no longer speaks for.
                Some(handle) if handle.epoch == epoch => {
                    let lane = handle.priority.to_u8() as usize;
                    state.streams.remove(&id.0);
                    Some(lane)
                }
                _ => None,
            }
        };
        let Some(lane) = lane else {
            return;
        };
        let closed = Packet::Close { stream: id, reason }.encode();
        self.send_lane(lane, closed).await;
    }

    /// Cumulative acknowledgement of the bytes written upstream on `id`.
    ///
    /// A client that resumes resends everything after the last ack, so this is
    /// the relay's promise about what it has already applied to the origin.
    pub async fn ack(&self, id: StreamId, applied: u64) {
        self.enqueue_system(
            ExtPacket::Ack {
                stream: id,
                applied,
            }
            .encode(),
        )
        .await;
    }

    pub async fn emit_data(&self, id: StreamId, chunk: Vec<u8>) {
        if self.budget_hit.load(Ordering::Relaxed) {
            return;
        }
        if !self.charge(chunk.len() as u64) {
            Stats::add(&self.stats.quota_hits, 1);
            // One close, then every later emit returns at the flag above, so a
            // busy upstream cannot flood a budget that is already spent.
            self.enqueue_system(
                Packet::Close {
                    stream: StreamId::HANDSHAKE,
                    reason: CloseReason::Throttled,
                }
                .encode(),
            )
            .await;
            return;
        }
        if let Some(sender) = self.sender_for(id).await {
            let packet = Packet::Data {
                stream: id,
                payload: &chunk,
            }
            .encode();
            let _ = sender.send(packet).await;
        }
    }

    pub(crate) async fn enqueue_system(&self, bytes: Vec<u8>) {
        self.send_lane(0, bytes).await;
    }
}

fn lanes() -> ([Lane; LANES], [mpsc::Receiver<Vec<u8>>; LANES]) {
    let mut senders = Vec::with_capacity(LANES);
    let mut receivers = Vec::with_capacity(LANES);
    for _ in 0..LANES {
        let (tx, rx) = mpsc::channel(LANE_CAPACITY);
        senders.push(tx);
        receivers.push(rx);
    }
    let senders: [Lane; LANES] = senders.try_into().expect("lanes");
    let receivers: [mpsc::Receiver<Vec<u8>>; LANES] = receivers.try_into().expect("lanes");
    (senders, receivers)
}

async fn attach(shared: &Arc<SessionShared>, sink: Sink, batch: bool) {
    let (senders, receivers) = lanes();
    shared.state.lock().await.lanes = Some(senders);
    tokio::spawn(writer(sink, receivers, batch));
}

async fn writer(mut sink: Sink, lanes: [mpsc::Receiver<Vec<u8>>; LANES], batch: bool) {
    let [mut r0, mut r1, mut r2, mut r3] = lanes;
    loop {
        let ready = tokio::select! {
            biased;
            value = r0.recv() => value.map(|packet| (0usize, packet)),
            value = r1.recv() => value.map(|packet| (1usize, packet)),
            value = r2.recv() => value.map(|packet| (2usize, packet)),
            value = r3.recv() => value.map(|packet| (3usize, packet)),
        };
        let Some((first_lane, first)) = ready else {
            return;
        };
        let mut packets = vec![first];
        if batch {
            let lanes = [&mut r0, &mut r1, &mut r2, &mut r3];
            'fill: for lane in lanes.into_iter().skip(first_lane) {
                while let Ok(packet) = lane.try_recv() {
                    packets.push(packet);
                    if packets.len() >= MAX_BATCH {
                        break 'fill;
                    }
                }
            }
            if sink
                .send(Message::Binary(encode_batch(&packets)))
                .await
                .is_err()
            {
                return;
            }
        } else {
            for packet in packets {
                if sink.send(Message::Binary(packet)).await.is_err() {
                    return;
                }
            }
        }
    }
}

fn choose_protocol(offered: &str, menura_enabled: bool) -> Option<&'static str> {
    let tokens: Vec<&str> = offered.split(',').map(str::trim).collect();
    if menura_enabled && tokens.contains(&"wisp+menura") {
        return Some("wisp+menura");
    }
    if tokens.contains(&"wisp") {
        return Some("wisp");
    }
    None
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut difference = 0u8;
    for (a, b) in left.iter().zip(right) {
        difference |= a ^ b;
    }
    difference == 0
}

fn password_from(extensions: &[u8]) -> Option<(String, String)> {
    let entries = decode_extensions(extensions).ok()?;
    let entry = entries.iter().find(|entry| entry.id == EXT_PASSWORD)?;
    let (username, password) = parse_password_metadata(entry.metadata)?;
    Some((username.to_owned(), password.to_owned()))
}

fn token_from(extensions: &[u8]) -> Option<[u8; RESUME_TOKEN_LEN]> {
    let entries = decode_extensions(extensions).ok()?;
    let entry = entries
        .iter()
        .find(|entry| entry.id == menura_core::EXT_RESUME)?;
    if entry.metadata.len() != RESUME_TOKEN_LEN {
        return None;
    }
    let mut token = [0u8; RESUME_TOKEN_LEN];
    token.copy_from_slice(entry.metadata);
    Some(token)
}

/// Drops one stream and tells the client why, leaving the connection alone.
///
/// Used for the early data rules: a client that writes before CONTINUE without
/// NATIVE, or past the early budget, loses that stream, not the session.
async fn close_stream(shared: &Arc<SessionShared>, stream: StreamId, reason: CloseReason) {
    let stopped = {
        let mut state = shared.state.lock().await;
        state.streams.remove(&stream.0).map(|handle| handle.cmd)
    };
    if let Some(command) = stopped {
        let _ = command.try_send(StreamCmd::Close);
    }
    shared
        .enqueue_system(Packet::Close { stream, reason }.encode())
        .await;
}

async fn protocol_error(session: &Option<Arc<SessionShared>>, reason: CloseReason) {
    if let Some(shared) = session {
        shared
            .enqueue_system(
                Packet::Close {
                    stream: StreamId::HANDSHAKE,
                    reason,
                }
                .encode(),
            )
            .await;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn reject(sink: &mut Option<Sink>, stats: &Stats, reason: CloseReason) -> Result<(), Error> {
    Stats::add(&stats.rejects_auth, 1);
    if let Some(sink) = sink.as_mut() {
        let packet = Packet::Close {
            stream: StreamId::HANDSHAKE,
            reason,
        }
        .encode();
        let _ = sink.send(Message::Binary(packet)).await;
        let _ = sink.close().await;
    }
    Ok(())
}

/// Response for a request that is not a WebSocket upgrade.
///
/// A host probes a deployment with a plain GET before routing traffic to it, and
/// a relay that only speaks WebSocket answers that probe with a failed handshake,
/// which reads as "service unhealthy". `None` means the head is a real upgrade
/// and must reach tungstenite untouched.
pub(crate) fn plain_reply(head: &str) -> Option<&'static str> {
    if head.is_empty() || head.to_ascii_lowercase().contains("upgrade: websocket") {
        return None;
    }
    let target = head.split_whitespace().nth(1).unwrap_or("/");
    let path = target.split('?').next().unwrap_or("/");
    match path {
        "/" | "/health" | "/healthz" | "/ready" | "/readyz" => Some(
            "HTTP/1.1 200 OK\r\ncontent-type: text/plain\r\ncontent-length: 3\r\nconnection: close\r\n\r\nok\n",
        ),
        _ => Some(
            "HTTP/1.1 404 Not Found\r\ncontent-type: text/plain\r\ncontent-length: 10\r\nconnection: close\r\n\r\nnot found\n",
        ),
    }
}

fn header_value<'a>(head: &'a str, name: &str) -> Option<&'a str> {
    head.lines().find_map(|line| {
        let (key, value) = line.split_once(':')?;
        key.trim().eq_ignore_ascii_case(name).then(|| value.trim())
    })
}

/// The address a bucket is keyed on: the client behind one trusted proxy, else
/// the socket peer.
///
/// The last entry of X-Forwarded-For is the one the edge appended, so a client
/// that sends its own header cannot rotate its key. A chain of proxies keys on
/// the closest hop, which is the safe direction.
pub(crate) fn client_address(
    head: &str,
    trust_proxy: bool,
    peer: Option<IpAddr>,
) -> Option<IpAddr> {
    if trust_proxy {
        if let Some(address) = header_value(head, "x-forwarded-for")
            .and_then(|value| value.rsplit(',').next())
            .and_then(|last| last.trim().parse().ok())
        {
            return Some(address);
        }
    }
    peer
}

fn head_complete(buf: &[u8]) -> bool {
    buf.windows(2).any(|w| w == b"\n\n") || buf.windows(4).any(|w| w == b"\r\n\r\n")
}

/// Answers a plain HTTP request here, or hands the peeked head back when the
/// request is a WebSocket upgrade the caller must carry on with.
pub(crate) async fn answer_plain_probe(socket: &mut TcpStream) -> std::io::Result<Option<String>> {
    const HEAD_MAX: usize = 8192;
    let mut buf = [0u8; HEAD_MAX];
    let mut filled = 0;
    for _ in 0..50 {
        match socket.peek(&mut buf).await {
            Ok(0) => break,
            Ok(n) => {
                filled = n;
                if head_complete(&buf[..filled]) || filled == HEAD_MAX {
                    break;
                }
            }
            Err(_) => return Ok(None),
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    if filled == 0 {
        return Ok(Some(String::new()));
    }
    let head = String::from_utf8_lossy(&buf[..filled]).into_owned();
    let Some(reply) = plain_reply(&head) else {
        return Ok(Some(head));
    };
    let mut consumed = vec![0u8; filled];
    if socket.read_exact(&mut consumed).await.is_err() {
        return Ok(Some(head));
    }
    socket.write_all(reply.as_bytes()).await?;
    let _ = socket.shutdown().await;
    Ok(None)
}

pub async fn serve(
    mut socket: TcpStream,
    config: Config,
    registry: Arc<Registry>,
    stats: Arc<Stats>,
    mut stop: watch::Receiver<bool>,
) -> Result<(), Error> {
    let _ = socket.set_nodelay(true);
    let peer = socket
        .peer_addr()
        .map(|addr| addr.to_string())
        .unwrap_or_else(|_| "?".to_owned());
    let head = match answer_plain_probe(&mut socket).await? {
        Some(head) => head,
        None => return Ok(()),
    };
    if Stats::get(&stats.connections_active) > config.max_connections {
        Stats::add(&stats.refused, 1);
        let _ = socket
            .write_all(b"HTTP/1.1 503 Service Unavailable\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
            .await;
        let _ = socket.shutdown().await;
        return Ok(());
    }
    if let Some(fairness) = &config.fairness {
        let peer = socket.peer_addr().ok().map(|address| address.ip());
        if let Some(address) = client_address(&head, config.trust_proxy, peer) {
            match fairness.admit_or_wait(address).await {
                Ok(false) => {}
                Ok(true) => Stats::add(&stats.rate_waited, 1),
                Err(retry) => {
                    Stats::add(&stats.refused, 1);
                    Stats::add(&stats.rate_refused, 1);
                    let seconds = (retry.as_secs_f64().ceil() as u64).max(1);
                    let reply = format!(
                        "HTTP/1.1 503 Service Unavailable\r\nretry-after: {seconds}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
                    );
                    let _ = socket.write_all(reply.as_bytes()).await;
                    let _ = socket.shutdown().await;
                    return Ok(());
                }
            }
        }
    }
    let max_frame_bytes = config.max_frame_bytes;
    let limits = Some(WebSocketConfig {
        max_message_size: Some(max_frame_bytes),
        max_frame_size: Some(max_frame_bytes),
        ..WebSocketConfig::default()
    });
    let offered = Arc::new(std::sync::Mutex::new(String::new()));
    let capture = offered.clone();
    let menura_enabled = config.menura;
    let path = config.path.clone();
    let refused = stats.clone();
    let token_table = config.tokens.clone();
    let grant_cell: Arc<std::sync::Mutex<Option<Arc<Grant>>>> =
        Arc::new(std::sync::Mutex::new(None));
    let grant_in = grant_cell.clone();
    let ws = accept_hdr_async_with_config(
        socket,
        move |request: &Request, mut response: Response| {
            if let Some(expected) = &path {
                if request.uri().path() != expected.as_str() {
                    Stats::add(&refused.refused, 1);
                    return Err(Response::builder()
                        .status(401u16)
                        .body(Some("wrong path\n".to_owned()))
                        .expect("static 401"));
                }
            }
            if !token_table.is_empty() {
                let secret = request.uri().query().and_then(|query| {
                    query
                        .split('&')
                        .find_map(|pair| pair.strip_prefix("token="))
                });
                match secret.and_then(|secret| token_table.find(secret)) {
                    Some(grant) if !grant.expired(now_epoch()) => {
                        *grant_in.lock().expect("grant") = Some(grant);
                    }
                    _ => {
                        Stats::add(&refused.refused, 1);
                        Stats::add(&refused.token_rejected, 1);
                        return Err(Response::builder()
                            .status(401u16)
                            .body(Some("bad token\n".to_owned()))
                            .expect("static 401"));
                    }
                }
            }
            let mut text = String::new();
            if let Some(header) = request.headers().get("sec-websocket-protocol") {
                text = header.to_str().unwrap_or_default().to_owned();
            }
            if let Some(protocol) = choose_protocol(&text, menura_enabled) {
                response.headers_mut().insert(
                    "sec-websocket-protocol",
                    HeaderValue::from_str(protocol).expect("static protocol"),
                );
            }
            *capture.lock().expect("offered") = text;
            Ok(response)
        },
        limits,
    )
    .await?;

    let grant = grant_cell.lock().expect("grant").clone();
    let hint_budget = Arc::new(crate::hints::Budget::new(HINT_SESSION_BUDGET));
    let offered = offered.lock().expect("offered").clone();
    let tokens: Vec<&str> = offered.split(',').map(str::trim).collect();
    let menura = menura_enabled && tokens.contains(&"wisp+menura");
    let v1 = tokens.iter().all(|token| token.is_empty());
    // One line per session, so an operator can see which mode a browser got
    // without a metrics scrape.
    eprintln!(
        "session {peer} offered [{offered}] mode {}",
        if v1 {
            "v1"
        } else if menura {
            "menura"
        } else {
            "wisp"
        }
    );

    let (sink, mut source): (Sink, Source) = ws.split();
    let mut sink = Some(sink);

    let challenge = (!config.client_keys.is_empty()).then(|| {
        let mut bytes = [0u8; 32];
        rand::thread_rng().fill_bytes(&mut bytes);
        bytes
    });

    if !v1 {
        let mut set = if menura {
            MenuraExtensions::all()
        } else {
            MenuraExtensions::none()
        };
        // A warm pool without a credential is an SSRF amplifier, so hints are
        // only offered to a relay that has a token table.
        if config.hints.is_some() && !config.tokens.is_empty() {
            set.insert(MenuraExt::Hints);
        }
        let extensions = server_extensions(
            set,
            !config.udp_ports.is_empty(),
            Some(&config.motd),
            config.password.is_some(),
            challenge.as_ref().map(|bytes| &bytes[..]),
        );
        let info = Packet::Info {
            major: VERSION_MAJOR,
            minor: VERSION_MINOR,
            extensions: &extensions,
        }
        .encode();
        if let Some(sink) = sink.as_mut() {
            sink.send(Message::Binary(info)).await?;
        }
    }

    let mut session: Option<Arc<SessionShared>> = None;
    let mut batch = false;
    let handshake_deadline = tokio::time::Instant::now() + config.handshake_timeout;

    loop {
        // Before the handshake finishes, a silent client holds a socket and a
        // task forever unless there is a deadline. After it, the session lives
        // until the client or the upstream goes away, or the relay drains.
        let next = if session.is_none() {
            match tokio::time::timeout_at(handshake_deadline, source.next()).await {
                Ok(message) => message,
                Err(_) => break,
            }
        } else {
            tokio::select! {
                biased;
                message = source.next() => message,
                _ = stop.changed() => break,
            }
        };
        let Some(message) = next else {
            break;
        };
        let Ok(message) = message else {
            break;
        };
        let Message::Binary(bytes) = message else {
            continue;
        };
        let frames: Vec<&[u8]> = if batch {
            match decode_batch(&bytes) {
                Ok(frames) => frames,
                Err(_) => {
                    protocol_error(&session, CloseReason::ClientError).await;
                    break;
                }
            }
        } else {
            vec![&bytes[..]]
        };
        let mut protocol_broken = false;
        for frame in frames {
            match decode(frame) {
                Ok(Packet::Info {
                    major,
                    minor,
                    extensions,
                }) => {
                    if session.is_some() {
                        continue;
                    }
                    if let Some(expected) = &config.password {
                        let Some((username, password)) = password_from(extensions) else {
                            reject(&mut sink, &stats, CloseReason::AuthRequired).await?;
                            return Ok(());
                        };
                        let user_ok = config.username.is_empty()
                            || constant_time_eq(username.as_bytes(), config.username.as_bytes());
                        let secret_ok = constant_time_eq(password.as_bytes(), expected.as_bytes());
                        if !(user_ok && secret_ok) {
                            reject(&mut sink, &stats, CloseReason::AuthBadCredentials).await?;
                            return Ok(());
                        }
                    }
                    if !config.client_keys.is_empty() {
                        let entries = decode_extensions(extensions)?;
                        let Some(entry) = entries.iter().find(|entry| entry.id == EXT_KEY) else {
                            reject(&mut sink, &stats, CloseReason::AuthRequired).await?;
                            return Ok(());
                        };
                        let verified = parse_key_auth_metadata(entry.metadata).is_some_and(
                            |(_user, algorithm, public_key, signature)| {
                                let Some(challenge) = challenge.as_ref() else {
                                    return false;
                                };
                                if algorithm != ALG_ED25519
                                    || !config.client_keys.contains(&public_key)
                                {
                                    return false;
                                }
                                let Ok(key) = VerifyingKey::from_bytes(&public_key) else {
                                    return false;
                                };
                                let Ok(signature) = Signature::from_slice(signature) else {
                                    return false;
                                };
                                key.verify_strict(challenge, &signature).is_ok()
                            },
                        );
                        if !verified {
                            reject(&mut sink, &stats, CloseReason::AuthBadSignature).await?;
                            return Ok(());
                        }
                    }
                    let info = ServerInfo::parse(major, minor, extensions)?;
                    let negotiated = negotiate(
                        &info,
                        if menura {
                            MenuraExtensions::all()
                        } else {
                            MenuraExtensions::none()
                        },
                        MenuraExtensions::none(),
                    )
                    .map_err(|_| "incompatible extensions")?;
                    batch = negotiated.menura.has(MenuraExt::Batch);
                    let token =
                        token_from(extensions).filter(|token| token.iter().any(|byte| *byte != 0));
                    let shared = match token {
                        Some(token) => match registry.get(&token) {
                            Some(existing) => existing,
                            None => {
                                let created = Arc::new(SessionShared::new(
                                    token,
                                    true,
                                    &config,
                                    negotiated.menura,
                                    stats.clone(),
                                ));
                                registry.insert(token, created.clone());
                                created
                            }
                        },
                        // No token, no resume. The session stays local to this
                        // connection so nothing else can find it or take it over.
                        None => Arc::new(SessionShared::new(
                            [0u8; RESUME_TOKEN_LEN],
                            false,
                            &config,
                            negotiated.menura,
                            stats.clone(),
                        )),
                    };
                    {
                        let mut state = shared.state.lock().await;
                        state.batch = batch;
                        state.flow = negotiated.menura.has(MenuraExt::Flow);
                    }
                    if let Some(sink) = sink.take() {
                        attach(&shared, sink, batch).await;
                    }
                    shared
                        .enqueue_system(
                            Packet::Continue {
                                stream: StreamId::HANDSHAKE,
                                buffer_remaining: config.buffer_packets,
                            }
                            .encode(),
                        )
                        .await;
                    if let Some(grant) = grant.clone() {
                        let _ = shared.grant.set(grant);
                    }
                    if let Some(deadline) = grant.as_ref().map(|grant| grant.expires_at()) {
                        if deadline != 0 {
                            let session = shared.clone();
                            tokio::spawn(async move {
                                let now = now_epoch();
                                if deadline > now {
                                    tokio::time::sleep(Duration::from_secs(deadline - now)).await;
                                }
                                session
                                    .enqueue_system(
                                        Packet::Close {
                                            stream: StreamId::HANDSHAKE,
                                            reason: CloseReason::AuthRequired,
                                        }
                                        .encode(),
                                    )
                                    .await;
                            });
                        }
                    }
                    session = Some(shared);
                }
                Ok(Packet::Hints { body }) => {
                    let Some(shared) = session.clone() else {
                        continue;
                    };
                    let Some(hints) = config.hints.clone() else {
                        continue;
                    };
                    Stats::add(&shared.stats().hint_packets, 1);
                    let Ok(entries) = menura_core::decode_hints(body) else {
                        protocol_broken = true;
                        continue;
                    };
                    if grant.is_none() {
                        Stats::add(&shared.stats().hint_refused, 1);
                        shared
                            .enqueue_system(
                                Packet::Close {
                                    stream: StreamId::HANDSHAKE,
                                    reason: CloseReason::AuthRequired,
                                }
                                .encode(),
                            )
                            .await;
                        continue;
                    }
                    let take = hint_budget.take(entries.len().min(HINT_PACKET_MAX));
                    if take == 0 {
                        Stats::add(&shared.stats().hint_refused, 1);
                        continue;
                    }
                    let list: Vec<(String, u16)> = entries
                        .iter()
                        .take(take)
                        .map(|hint| (hint.host.to_owned(), hint.port))
                        .collect();
                    let egress = config.egress.clone();
                    let stats = Arc::clone(shared.stats());
                    tokio::spawn(async move {
                        Hints::warm(&hints, &list, &egress, &stats).await;
                    });
                }
                Ok(Packet::Connect {
                    stream,
                    kind,
                    port,
                    hostname,
                }) => {
                    if kind == StreamType::Udp {
                        let Some(shared) = session.clone() else {
                            continue;
                        };
                        if !config.udp_ports.contains(&port) {
                            Stats::add(&shared.stats().udp_blocked, 1);
                            shared
                                .enqueue_system(
                                    Packet::Close {
                                        stream,
                                        reason: CloseReason::InvalidInfo,
                                    }
                                    .encode(),
                                )
                                .await;
                            continue;
                        }
                        let over_limit = {
                            let state = shared.state.lock().await;
                            state.streams.len() >= state.max_streams
                        };
                        if over_limit || shared.over_budget()
                        {
                            shared
                                .enqueue_system(
                                    Packet::Close {
                                        stream,
                                        reason: CloseReason::Throttled,
                                    }
                                    .encode(),
                                )
                                .await;
                            continue;
                        }
                        Stats::add(&shared.stats().streams_total, 1);
                        Stats::add(&shared.stats().udp_streams, 1);
                        let (command, receiver) = mpsc::channel(64);
                        let offsets = Arc::new(Offsets::default());
                        let early = Arc::new(stream::Early::default());
                        // Datagrams carry no credit, so the stream is open from
                        // the start and the early rule does not apply.
                        early.mark_opened();
                        let epoch = {
                            let mut state = shared.state.lock().await;
                            if let Some(old) = state.streams.remove(&stream.0) {
                                let _ = old.cmd.try_send(StreamCmd::Close);
                            }
                            let epoch = state.next_epoch;
                            state.next_epoch = epoch.wrapping_add(1);
                            state.streams.insert(
                                stream.0,
                                StreamHandle {
                                    cmd: command,
                                    early,
                                    priority: Priority::Other,
                                    offsets,
                                    epoch,
                                    udp: true,
                                },
                            );
                            epoch
                        };
                        udp::spawn(
                            shared.clone(),
                            udp::UdpSpec {
                                id: stream,
                                host: hostname.to_owned(),
                                port,
                                egress: config.egress.clone(),
                                idle: config.udp_idle,
                                epoch,
                            },
                            receiver,
                        );
                        continue;
                    }
                    if session.is_none() {
                        // A v1 client never sends INFO, so it can never present
                        // key auth. With a key configured, the only honest
                        // answer is to refuse the stream instead of opening it
                        // without authentication.
                        if config.password.is_some() || !config.client_keys.is_empty() {
                            reject(&mut sink, &stats, CloseReason::AuthRequired).await?;
                            return Ok(());
                        }
                        let created = Arc::new(SessionShared::new(
                            [0u8; RESUME_TOKEN_LEN],
                            false,
                            &config,
                            MenuraExtensions::none(),
                            stats.clone(),
                        ));
                        if let Some(sink) = sink.take() {
                            attach(&created, sink, false).await;
                        }
                        if let Some(grant) = grant.clone() {
                            let _ = created.grant.set(grant);
                        }
                        session = Some(created);
                    }
                    let Some(shared) = session.clone() else {
                        continue;
                    };
                    let (flow, window, over_limit) = {
                        let state = shared.state.lock().await;
                        (
                            state.flow,
                            state.window_bytes,
                            state.streams.len() >= state.max_streams,
                        )
                    };
                    if over_limit || shared.over_budget() {
                        shared
                            .enqueue_system(
                                Packet::Close {
                                    stream,
                                    reason: CloseReason::Throttled,
                                }
                                .encode(),
                            )
                            .await;
                        continue;
                    }
                    Stats::add(&shared.stats().streams_total, 1);
                    let spec = stream::StreamSpec {
                        id: stream,
                        host: hostname.to_owned(),
                        port,
                        window,
                        flow,
                        egress: config.egress.clone(),
                        hints: config.hints.clone(),
                    };
                    let (command, receiver) = mpsc::channel(64);
                    let offsets = Arc::new(Offsets::default());
                    let early = Arc::new(stream::Early::default());
                    let epoch = {
                        let mut state = shared.state.lock().await;
                        // A reused stream id replaces the old stream. Stop the
                        // old task first and give the new one a fresh epoch, so
                        // the old task's shutdown cannot remove the new handle.
                        if let Some(old) = state.streams.remove(&stream.0) {
                            let _ = old.cmd.try_send(StreamCmd::Close);
                        }
                        let epoch = state.next_epoch;
                        state.next_epoch = epoch.wrapping_add(1);
                        state.streams.insert(
                            stream.0,
                            StreamHandle {
                                cmd: command,
                                early: early.clone(),
                                priority: Priority::Other,
                                offsets: offsets.clone(),
                                epoch,
                                udp: false,
                            },
                        );
                        epoch
                    };
                    stream::spawn(shared.clone(), spec, receiver, offsets, epoch);
                }
                Ok(Packet::Data { stream, payload }) => {
                    let Some(shared) = session.clone() else {
                        continue;
                    };
                    let (native, handle) = {
                        let state = shared.state.lock().await;
                        (
                            state.native,
                            state.streams.get(&stream.0).map(|handle| {
                                (handle.cmd.clone(), handle.early.clone(), handle.udp)
                            }),
                        )
                    };
                    let Some((command, early, udp)) = handle else {
                        continue;
                    };
                    if !shared.charge(payload.len() as u64) {
                        Stats::add(&shared.stats().quota_hits, 1);
                        protocol_error(&session, CloseReason::Throttled).await;
                        break;
                    }
                    if !udp && !early.opened() {
                        // Before CONTINUE the stream has no credit to spend, so
                        // only a client that asked for NATIVE may write here and
                        // only inside the early budget. Anything else would let
                        // a connection queue bytes the origin never asked for.
                        if !native {
                            close_stream(&shared, stream, CloseReason::ClientError).await;
                            continue;
                        }
                        if !early.admit(payload.len()) {
                            close_stream(&shared, stream, CloseReason::Throttled).await;
                            continue;
                        }
                        if early.first() {
                            Stats::add(&shared.stats().early_streams, 1);
                        }
                    }
                    {
                        if command
                            .send(StreamCmd::Data(payload.to_vec()))
                            .await
                            .is_err()
                        {
                            shared
                                .enqueue_system(
                                    Packet::Close {
                                        stream,
                                        reason: CloseReason::Unreachable,
                                    }
                                    .encode(),
                                )
                                .await;
                        }
                    }
                }
                Ok(Packet::Close { stream, .. }) => {
                    if let Some(shared) = &session {
                        let mut state = shared.state.lock().await;
                        if let Some(handle) = state.streams.remove(&stream.0) {
                            let _ = handle.cmd.try_send(StreamCmd::Close);
                        }
                    }
                }
                Ok(Packet::Continue { .. }) => {}
                Err(_) => {
                    let Ok(packet) = decode_ext_packet(frame) else {
                        protocol_broken = true;
                        break;
                    };
                    let Some(shared) = session.clone() else {
                        continue;
                    };
                    match packet {
                        ExtPacket::WindowUpdate { stream, credit } => {
                            let state = shared.state.lock().await;
                            if let Some(handle) = state.streams.get(&stream.0) {
                                let _ = handle.cmd.try_send(StreamCmd::Window(credit));
                            }
                        }
                        ExtPacket::Priority { stream, class } => {
                            let mut state = shared.state.lock().await;
                            if let Some(handle) = state.streams.get_mut(&stream.0) {
                                handle.priority = class;
                            }
                        }
                        ExtPacket::HalfClose { stream } => {
                            let state = shared.state.lock().await;
                            if let Some(handle) = state.streams.get(&stream.0) {
                                let _ = handle.cmd.try_send(StreamCmd::HalfClose);
                            }
                        }
                        ExtPacket::Abort { stream, reason } => {
                            // Leave the handle in place: the stream task removes
                            // it and echoes CLOSE with the client's reason, which
                            // is how the client learns the abort landed.
                            let state = shared.state.lock().await;
                            if let Some(handle) = state.streams.get(&stream.0) {
                                let _ = handle.cmd.try_send(StreamCmd::Abort(reason));
                            }
                        }
                        ExtPacket::Resume { entries } => {
                            Stats::add(&shared.stats().resumes, 1);
                            let mut state = shared.state.lock().await;
                            let live: Vec<u32> =
                                entries.iter().map(|entry| entry.stream.0).collect();
                            let stale: Vec<u32> = state
                                .streams
                                .keys()
                                .copied()
                                .filter(|id| !live.contains(id))
                                .collect();
                            for id in stale {
                                if let Some(handle) = state.streams.remove(&id) {
                                    let _ = handle.cmd.try_send(StreamCmd::Close);
                                }
                            }
                            for entry in &entries {
                                if let Some(handle) = state.streams.get(&entry.stream.0) {
                                    let _ =
                                        handle.cmd.try_send(StreamCmd::Replay(entry.recv_offset));
                                    // Ask for the applied offset on the same lane, so
                                    // the ack is only sent after everything queued
                                    // here is written and the client's resend point
                                    // cannot skip bytes.
                                    let _ = handle.cmd.try_send(StreamCmd::Ack);
                                }
                            }
                            let missing: Vec<StreamId> = entries
                                .iter()
                                .map(|entry| entry.stream)
                                .filter(|stream| !state.streams.contains_key(&stream.0))
                                .collect();
                            drop(state);
                            for stream in missing {
                                shared
                                    .enqueue_system(
                                        Packet::Close {
                                            stream,
                                            reason: CloseReason::Unreachable,
                                        }
                                        .encode(),
                                    )
                                    .await;
                            }
                        }
                        ExtPacket::Ping { nonce } => {
                            shared
                                .enqueue_system(ExtPacket::Pong { nonce }.encode())
                                .await;
                        }
                        ExtPacket::Pong { .. } | ExtPacket::Ack { .. } => {}
                    }
                }
            }
        }
        if protocol_broken {
            protocol_error(&session, CloseReason::ClientError).await;
            break;
        }
    }

    if let Some(shared) = session {
        {
            let mut state = shared.state.lock().await;
            state.lanes = None;
        }
        let registered = shared.registered;
        let ttl = if registered {
            config.resume_ttl.max(Duration::from_millis(1))
        } else {
            Duration::from_millis(1)
        };
        let registry = registry.clone();
        tokio::spawn(async move {
            tokio::time::sleep(ttl).await;
            let mut state = shared.state.lock().await;
            if state.lanes.is_some() {
                return;
            }
            for (_, handle) in state.streams.drain() {
                let _ = handle.cmd.try_send(StreamCmd::Close);
            }
            let token = shared.token;
            drop(state);
            if registered {
                registry.remove(&token);
            }
        });
    }

    Ok(())
}
