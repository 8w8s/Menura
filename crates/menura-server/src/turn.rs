//! RFC 5766 TURN UDP relay for WebRTC (`iceTransportPolicy: "relay"`).
//!
//! Lets browser clients (like Zeolite) relay WebRTC media and DataChannels
//! through Menura without exposing the client's IP to remote peers, while
//! enforcing the same egress policy (`menura_core::Policy`) as TCP/UDP streams.

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, Instant};

use menura_core::Policy;
use tokio::net::UdpSocket;
use tokio::sync::{watch, RwLock};

const MAGIC_COOKIE: u32 = 0x2112_A442;
const DEFAULT_LIFETIME_SECS: u32 = 600;
const MAX_LIFETIME_SECS: u32 = 3600;
const PERMISSION_TTL: Duration = Duration::from_secs(300);
const CHANNEL_TTL: Duration = Duration::from_secs(600);
const MAX_ALLOCATIONS: usize = 512;

// STUN / TURN message types
const MSG_BINDING_REQ: u16 = 0x0001;
const MSG_BINDING_OK: u16 = 0x0101;
const MSG_ALLOCATE_REQ: u16 = 0x0003;
const MSG_ALLOCATE_OK: u16 = 0x0103;
const MSG_ALLOCATE_ERR: u16 = 0x0113;
const MSG_REFRESH_REQ: u16 = 0x0004;
const MSG_REFRESH_OK: u16 = 0x0104;
const MSG_REFRESH_ERR: u16 = 0x0114;
const MSG_SEND_IND: u16 = 0x0016;
const MSG_DATA_IND: u16 = 0x0017;
const MSG_CREATE_PERM_REQ: u16 = 0x0008;
const MSG_CREATE_PERM_OK: u16 = 0x0108;
const MSG_CREATE_PERM_ERR: u16 = 0x0118;
const MSG_CHANNEL_BIND_REQ: u16 = 0x0009;
const MSG_CHANNEL_BIND_OK: u16 = 0x0109;
const MSG_CHANNEL_BIND_ERR: u16 = 0x0119;

// STUN / TURN attributes
const ATTR_USERNAME: u16 = 0x0006;
const ATTR_MESSAGE_INTEGRITY: u16 = 0x0008;
const ATTR_ERROR_CODE: u16 = 0x0009;
const ATTR_CHANNEL_NUMBER: u16 = 0x000C;
const ATTR_LIFETIME: u16 = 0x000D;
const ATTR_XOR_PEER_ADDRESS: u16 = 0x0012;
const ATTR_DATA: u16 = 0x0013;
const ATTR_REALM: u16 = 0x0014;
const ATTR_NONCE: u16 = 0x0015;
const ATTR_XOR_RELAYED_ADDRESS: u16 = 0x0016;
const ATTR_REQUESTED_TRANSPORT: u16 = 0x0019;
const ATTR_XOR_MAPPED_ADDRESS: u16 = 0x0020;

const TRANSPORT_UDP: u8 = 17;

/// Configuration for the embedded TURN UDP relay.
#[derive(Clone, Debug)]
pub struct TurnConfig {
    pub listen: String,
    pub relay_ip: Option<IpAddr>,
    pub realm: String,
    pub username: String,
    pub password: Option<String>,
    pub egress: Policy,
}

struct Allocation {
    relay_socket: Arc<UdpSocket>,
    expires_at: Instant,
    permissions: HashMap<IpAddr, Instant>,
    channels: HashMap<u16, (SocketAddr, Instant)>,
    peer_to_channel: HashMap<SocketAddr, (u16, Instant)>,
    cancel: watch::Sender<bool>,
}

type AllocMap = Arc<RwLock<HashMap<SocketAddr, Arc<RwLock<Allocation>>>>>;

/// Runs the TURN UDP relay until `stop` becomes `true`.
pub async fn serve(
    socket: Arc<UdpSocket>,
    config: TurnConfig,
    mut stop: watch::Receiver<bool>,
) -> std::io::Result<()> {
    let local_ip = config.relay_ip.unwrap_or_else(|| {
        socket
            .local_addr()
            .map(|a| a.ip())
            .unwrap_or(IpAddr::V4(Ipv4Addr::LOCALHOST))
    });
    let nonce = format!("{:016x}", rand::random::<u64>());
    let key = config
        .password
        .as_deref()
        .map(|pw| long_term_key(&config.username, &config.realm, pw));
    let allocs: AllocMap = Arc::new(RwLock::new(HashMap::new()));

    let mut buf = vec![0u8; 65535];
    let mut sweep = tokio::time::interval(Duration::from_secs(15));
    loop {
        tokio::select! {
            recv = socket.recv_from(&mut buf) => {
                let (len, client) = match recv {
                    Ok(v) => v,
                    Err(_) => continue,
                };
                let packet = &buf[..len];
                if len >= 4 && (packet[0] & 0xC0) == 0x40 {
                    handle_channel_data(packet, client, &allocs).await;
                } else if len >= 20 && (packet[0] & 0xC0) == 0x00 {
                    handle_stun(
                        packet,
                        client,
                        &socket,
                        local_ip,
                        &config,
                        &nonce,
                        key.as_ref(),
                        &allocs,
                    )
                    .await;
                }
            }
            _ = sweep.tick() => {
                reap_expired(&allocs).await;
            }
            _ = stop.changed() => {
                if *stop.borrow() {
                    break;
                }
            }
        }
    }
    let drained: Vec<_> = allocs.write().await.drain().map(|(_, a)| a).collect();
    for a in drained {
        let _ = a.read().await.cancel.send(true);
    }
    Ok(())
}

async fn reap_expired(allocs: &AllocMap) {
    let now = Instant::now();
    let mut map = allocs.write().await;
    let mut dead = Vec::new();
    for (client, alloc) in map.iter() {
        if alloc.read().await.expires_at <= now {
            dead.push(*client);
        }
    }
    for client in dead {
        if let Some(alloc) = map.remove(&client) {
            let _ = alloc.read().await.cancel.send(true);
        }
    }
}

async fn handle_channel_data(packet: &[u8], client: SocketAddr, allocs: &AllocMap) {
    let channel = u16::from_be_bytes([packet[0], packet[1]]);
    let length = usize::from(u16::from_be_bytes([packet[2], packet[3]]));
    if !(0x4000..=0x7FFF).contains(&channel) || packet.len() < 4 + length {
        return;
    }
    let Some(alloc) = allocs.read().await.get(&client).cloned() else {
        return;
    };
    let (relay_socket, peer) = {
        let guard = alloc.read().await;
        let now = Instant::now();
        let Some((peer, exp)) = guard.channels.get(&channel) else {
            return;
        };
        if *exp <= now {
            return;
        }
        (guard.relay_socket.clone(), *peer)
    };
    let _ = relay_socket.send_to(&packet[4..4 + length], peer).await;
}

#[allow(clippy::too_many_arguments)]
async fn handle_stun(
    packet: &[u8],
    client: SocketAddr,
    server_socket: &Arc<UdpSocket>,
    local_ip: IpAddr,
    config: &TurnConfig,
    nonce: &str,
    key: Option<&[u8; 16]>,
    allocs: &AllocMap,
) {
    let msg_type = u16::from_be_bytes([packet[0], packet[1]]);
    let msg_len = usize::from(u16::from_be_bytes([packet[2], packet[3]]));
    let cookie = u32::from_be_bytes([packet[4], packet[5], packet[6], packet[7]]);
    if cookie != MAGIC_COOKIE || packet.len() < 20 + msg_len {
        return;
    }
    let tx_id: [u8; 12] = packet[8..20].try_into().unwrap_or([0; 12]);
    let attrs = parse_attrs(&packet[20..20 + msg_len]);

    if msg_type == MSG_BINDING_REQ {
        let mut resp = StunBuilder::new(MSG_BINDING_OK, tx_id);
        resp.push_xor_addr(ATTR_XOR_MAPPED_ADDRESS, client, &tx_id);
        let _ = server_socket.send_to(&resp.finish(None), client).await;
        return;
    }

    if msg_type == MSG_SEND_IND {
        let peer = attrs
            .iter()
            .find(|(t, _)| *t == ATTR_XOR_PEER_ADDRESS)
            .and_then(|(_, v)| decode_xor_addr(v, &tx_id));
        let data = attrs.iter().find(|(t, _)| *t == ATTR_DATA).map(|(_, v)| *v);
        if let (Some(peer), Some(data)) = (peer, data) {
            if let Some(alloc) = allocs.read().await.get(&client).cloned() {
                let relay_socket = {
                    let guard = alloc.read().await;
                    let now = Instant::now();
                    if guard
                        .permissions
                        .get(&peer.ip())
                        .is_some_and(|&exp| exp > now)
                    {
                        Some(guard.relay_socket.clone())
                    } else {
                        None
                    }
                };
                if let Some(rs) = relay_socket {
                    let _ = rs.send_to(data, peer).await;
                }
            }
        }
        return;
    }

    // All remaining TURN requests require long-term credentials when password is set.
    let err_type = match msg_type {
        MSG_ALLOCATE_REQ => MSG_ALLOCATE_ERR,
        MSG_REFRESH_REQ => MSG_REFRESH_ERR,
        MSG_CREATE_PERM_REQ => MSG_CREATE_PERM_ERR,
        MSG_CHANNEL_BIND_REQ => MSG_CHANNEL_BIND_ERR,
        _ => return,
    };

    if let Some(expected_key) = key {
        if !verify_integrity(packet, 20 + msg_len, &attrs, &config.username, expected_key) {
            let mut resp = StunBuilder::new(err_type, tx_id);
            resp.push_error(401, "Unauthorized");
            resp.push_bytes(ATTR_REALM, config.realm.as_bytes());
            resp.push_bytes(ATTR_NONCE, nonce.as_bytes());
            let _ = server_socket.send_to(&resp.finish(None), client).await;
            return;
        }
    }

    match msg_type {
        MSG_ALLOCATE_REQ => {
            let transport = attrs
                .iter()
                .find(|(t, _)| *t == ATTR_REQUESTED_TRANSPORT)
                .and_then(|(_, v)| v.first().copied());
            if transport != Some(TRANSPORT_UDP) {
                send_error(
                    server_socket,
                    client,
                    err_type,
                    tx_id,
                    442,
                    "Unsupported Transport",
                    key,
                )
                .await;
                return;
            }
            let lifetime = requested_lifetime(&attrs);
            if allocs.read().await.len() >= MAX_ALLOCATIONS
                && !allocs.read().await.contains_key(&client)
            {
                send_error(
                    server_socket,
                    client,
                    err_type,
                    tx_id,
                    486,
                    "Allocation Quota Reached",
                    key,
                )
                .await;
                return;
            }
            let bind_addr = match local_ip {
                IpAddr::V4(_) => "0.0.0.0:0",
                IpAddr::V6(_) => "[::]:0",
            };
            let Ok(relay_sock) = UdpSocket::bind(bind_addr).await else {
                send_error(
                    server_socket,
                    client,
                    err_type,
                    tx_id,
                    500,
                    "Server Error",
                    key,
                )
                .await;
                return;
            };
            let Ok(bound) = relay_sock.local_addr() else {
                send_error(
                    server_socket,
                    client,
                    err_type,
                    tx_id,
                    500,
                    "Server Error",
                    key,
                )
                .await;
                return;
            };
            let relay_addr = SocketAddr::new(local_ip, bound.port());
            let relay_sock = Arc::new(relay_sock);
            let (cancel_tx, cancel_rx) = watch::channel(false);
            let alloc = Arc::new(RwLock::new(Allocation {
                relay_socket: relay_sock.clone(),
                expires_at: Instant::now() + Duration::from_secs(u64::from(lifetime)),
                permissions: HashMap::new(),
                channels: HashMap::new(),
                peer_to_channel: HashMap::new(),
                cancel: cancel_tx,
            }));
            if let Some(old) = allocs.write().await.insert(client, alloc.clone()) {
                let _ = old.read().await.cancel.send(true);
            }
            tokio::spawn(forward_from_peers(
                relay_sock,
                server_socket.clone(),
                client,
                alloc,
                cancel_rx,
            ));

            let mut resp = StunBuilder::new(MSG_ALLOCATE_OK, tx_id);
            resp.push_xor_addr(ATTR_XOR_RELAYED_ADDRESS, relay_addr, &tx_id);
            resp.push_u32(ATTR_LIFETIME, lifetime);
            resp.push_xor_addr(ATTR_XOR_MAPPED_ADDRESS, client, &tx_id);
            let _ = server_socket.send_to(&resp.finish(key), client).await;
        }
        MSG_REFRESH_REQ => {
            let lifetime = attrs
                .iter()
                .find(|(t, _)| *t == ATTR_LIFETIME)
                .and_then(|(_, v)| v.get(..4))
                .map(|b| u32::from_be_bytes([b[0], b[1], b[2], b[3]]).min(MAX_LIFETIME_SECS))
                .unwrap_or(DEFAULT_LIFETIME_SECS);
            if lifetime == 0 {
                if let Some(old) = allocs.write().await.remove(&client) {
                    let _ = old.read().await.cancel.send(true);
                }
            } else if let Some(alloc) = allocs.read().await.get(&client).cloned() {
                alloc.write().await.expires_at =
                    Instant::now() + Duration::from_secs(u64::from(lifetime));
            } else {
                send_error(
                    server_socket,
                    client,
                    err_type,
                    tx_id,
                    437,
                    "Allocation Mismatch",
                    key,
                )
                .await;
                return;
            }
            let mut resp = StunBuilder::new(MSG_REFRESH_OK, tx_id);
            resp.push_u32(ATTR_LIFETIME, lifetime);
            let _ = server_socket.send_to(&resp.finish(key), client).await;
        }
        MSG_CREATE_PERM_REQ => {
            let Some(alloc) = allocs.read().await.get(&client).cloned() else {
                send_error(
                    server_socket,
                    client,
                    err_type,
                    tx_id,
                    437,
                    "Allocation Mismatch",
                    key,
                )
                .await;
                return;
            };
            let peers: Vec<SocketAddr> = attrs
                .iter()
                .filter(|(t, _)| *t == ATTR_XOR_PEER_ADDRESS)
                .filter_map(|(_, v)| decode_xor_addr(v, &tx_id))
                .collect();
            if peers.is_empty() {
                send_error(
                    server_socket,
                    client,
                    err_type,
                    tx_id,
                    400,
                    "Bad Request",
                    key,
                )
                .await;
                return;
            }
            for peer in &peers {
                if !config.egress.permits(peer.ip()) {
                    send_error(
                        server_socket,
                        client,
                        err_type,
                        tx_id,
                        403,
                        "Forbidden",
                        key,
                    )
                    .await;
                    return;
                }
            }
            let exp = Instant::now() + PERMISSION_TTL;
            let mut guard = alloc.write().await;
            for peer in peers {
                guard.permissions.insert(peer.ip(), exp);
            }
            drop(guard);
            let resp = StunBuilder::new(MSG_CREATE_PERM_OK, tx_id);
            let _ = server_socket.send_to(&resp.finish(key), client).await;
        }
        MSG_CHANNEL_BIND_REQ => {
            let Some(alloc) = allocs.read().await.get(&client).cloned() else {
                send_error(
                    server_socket,
                    client,
                    err_type,
                    tx_id,
                    437,
                    "Allocation Mismatch",
                    key,
                )
                .await;
                return;
            };
            let channel = attrs
                .iter()
                .find(|(t, _)| *t == ATTR_CHANNEL_NUMBER)
                .and_then(|(_, v)| v.get(..2))
                .map(|b| u16::from_be_bytes([b[0], b[1]]));
            let peer = attrs
                .iter()
                .find(|(t, _)| *t == ATTR_XOR_PEER_ADDRESS)
                .and_then(|(_, v)| decode_xor_addr(v, &tx_id));
            let (Some(channel), Some(peer)) = (channel, peer) else {
                send_error(
                    server_socket,
                    client,
                    err_type,
                    tx_id,
                    400,
                    "Bad Request",
                    key,
                )
                .await;
                return;
            };
            if !(0x4000..=0x7FFF).contains(&channel) {
                send_error(
                    server_socket,
                    client,
                    err_type,
                    tx_id,
                    400,
                    "Bad Channel",
                    key,
                )
                .await;
                return;
            }
            if !config.egress.permits(peer.ip()) {
                send_error(
                    server_socket,
                    client,
                    err_type,
                    tx_id,
                    403,
                    "Forbidden",
                    key,
                )
                .await;
                return;
            }
            let now = Instant::now();
            let mut guard = alloc.write().await;
            guard.permissions.insert(peer.ip(), now + PERMISSION_TTL);
            guard.channels.insert(channel, (peer, now + CHANNEL_TTL));
            guard
                .peer_to_channel
                .insert(peer, (channel, now + CHANNEL_TTL));
            drop(guard);
            let resp = StunBuilder::new(MSG_CHANNEL_BIND_OK, tx_id);
            let _ = server_socket.send_to(&resp.finish(key), client).await;
        }
        _ => {}
    }
}

async fn forward_from_peers(
    relay_socket: Arc<UdpSocket>,
    server_socket: Arc<UdpSocket>,
    client: SocketAddr,
    alloc: Arc<RwLock<Allocation>>,
    mut cancel: watch::Receiver<bool>,
) {
    let mut buf = vec![0u8; 65535];
    loop {
        tokio::select! {
            recv = relay_socket.recv_from(&mut buf) => {
                let (len, peer) = match recv {
                    Ok(v) => v,
                    Err(_) => break,
                };
                let (permitted, channel) = {
                    let guard = alloc.read().await;
                    let now = Instant::now();
                    if guard.expires_at <= now {
                        break;
                    }
                    let ok = guard.permissions.get(&peer.ip()).is_some_and(|&e| e > now);
                    let ch = guard
                        .peer_to_channel
                        .get(&peer)
                        .filter(|(_, e)| *e > now)
                        .map(|(c, _)| *c);
                    (ok, ch)
                };
                if !permitted {
                    continue;
                }
                if let Some(ch) = channel {
                    let Ok(u16_len) = u16::try_from(len) else {
                        continue;
                    };
                    let mut frame = Vec::with_capacity(4 + len);
                    frame.extend_from_slice(&ch.to_be_bytes());
                    frame.extend_from_slice(&u16_len.to_be_bytes());
                    frame.extend_from_slice(&buf[..len]);
                    let _ = server_socket.send_to(&frame, client).await;
                } else {
                    let tx_id: [u8; 12] = rand::random();
                    let mut ind = StunBuilder::new(MSG_DATA_IND, tx_id);
                    ind.push_xor_addr(ATTR_XOR_PEER_ADDRESS, peer, &tx_id);
                    ind.push_bytes(ATTR_DATA, &buf[..len]);
                    let _ = server_socket.send_to(&ind.finish(None), client).await;
                }
            }
            _ = cancel.changed() => {
                if *cancel.borrow() {
                    break;
                }
            }
        }
    }
}

async fn send_error(
    socket: &UdpSocket,
    client: SocketAddr,
    err_type: u16,
    tx_id: [u8; 12],
    code: u16,
    reason: &str,
    key: Option<&[u8; 16]>,
) {
    let mut resp = StunBuilder::new(err_type, tx_id);
    resp.push_error(code, reason);
    let _ = socket.send_to(&resp.finish(key), client).await;
}

fn requested_lifetime(attrs: &[(u16, &[u8])]) -> u32 {
    attrs
        .iter()
        .find(|(t, _)| *t == ATTR_LIFETIME)
        .and_then(|(_, v)| v.get(..4))
        .map(|b| u32::from_be_bytes([b[0], b[1], b[2], b[3]]).clamp(60, MAX_LIFETIME_SECS))
        .unwrap_or(DEFAULT_LIFETIME_SECS)
}

fn parse_attrs(mut slice: &[u8]) -> Vec<(u16, &[u8])> {
    let mut out = Vec::new();
    while slice.len() >= 4 {
        let kind = u16::from_be_bytes([slice[0], slice[1]]);
        let len = usize::from(u16::from_be_bytes([slice[2], slice[3]]));
        if slice.len() < 4 + len {
            break;
        }
        out.push((kind, &slice[4..4 + len]));
        let padded = (len + 3) & !3;
        if slice.len() < 4 + padded {
            break;
        }
        slice = &slice[4 + padded..];
    }
    out
}

fn decode_xor_addr(val: &[u8], tx_id: &[u8; 12]) -> Option<SocketAddr> {
    if val.len() < 8 {
        return None;
    }
    let family = val[1];
    let port = u16::from_be_bytes([val[2], val[3]]) ^ ((MAGIC_COOKIE >> 16) as u16);
    match family {
        0x01 => {
            let ip_raw = u32::from_be_bytes([val[4], val[5], val[6], val[7]]) ^ MAGIC_COOKIE;
            Some(SocketAddr::new(IpAddr::V4(Ipv4Addr::from(ip_raw)), port))
        }
        0x02 if val.len() >= 20 => {
            let mut mask = [0u8; 16];
            mask[..4].copy_from_slice(&MAGIC_COOKIE.to_be_bytes());
            mask[4..].copy_from_slice(tx_id);
            let mut ip = [0u8; 16];
            for i in 0..16 {
                ip[i] = val[4 + i] ^ mask[i];
            }
            Some(SocketAddr::new(IpAddr::V6(Ipv6Addr::from(ip)), port))
        }
        _ => None,
    }
}

struct StunBuilder {
    buf: Vec<u8>,
}

impl StunBuilder {
    fn new(msg_type: u16, tx_id: [u8; 12]) -> Self {
        let mut buf = Vec::with_capacity(64);
        buf.extend_from_slice(&msg_type.to_be_bytes());
        buf.extend_from_slice(&0u16.to_be_bytes());
        buf.extend_from_slice(&MAGIC_COOKIE.to_be_bytes());
        buf.extend_from_slice(&tx_id);
        Self { buf }
    }

    fn push_bytes(&mut self, attr: u16, data: &[u8]) {
        let Ok(len) = u16::try_from(data.len()) else {
            return;
        };
        self.buf.extend_from_slice(&attr.to_be_bytes());
        self.buf.extend_from_slice(&len.to_be_bytes());
        self.buf.extend_from_slice(data);
        let pad = (4 - (data.len() % 4)) % 4;
        for _ in 0..pad {
            self.buf.push(0);
        }
    }

    fn push_u32(&mut self, attr: u16, val: u32) {
        self.push_bytes(attr, &val.to_be_bytes());
    }

    fn push_error(&mut self, code: u16, reason: &str) {
        let class = (code / 100) as u8;
        let number = (code % 100) as u8;
        let mut val = Vec::with_capacity(4 + reason.len());
        val.extend_from_slice(&[0, 0, class, number]);
        val.extend_from_slice(reason.as_bytes());
        self.push_bytes(ATTR_ERROR_CODE, &val);
    }

    fn push_xor_addr(&mut self, attr: u16, addr: SocketAddr, tx_id: &[u8; 12]) {
        let xport = addr.port() ^ ((MAGIC_COOKIE >> 16) as u16);
        match addr.ip() {
            IpAddr::V4(v4) => {
                let xip = u32::from(v4) ^ MAGIC_COOKIE;
                let mut val = [0u8; 8];
                val[1] = 0x01;
                val[2..4].copy_from_slice(&xport.to_be_bytes());
                val[4..8].copy_from_slice(&xip.to_be_bytes());
                self.push_bytes(attr, &val);
            }
            IpAddr::V6(v6) => {
                let mut mask = [0u8; 16];
                mask[..4].copy_from_slice(&MAGIC_COOKIE.to_be_bytes());
                mask[4..].copy_from_slice(tx_id);
                let raw = v6.octets();
                let mut val = [0u8; 20];
                val[1] = 0x02;
                val[2..4].copy_from_slice(&xport.to_be_bytes());
                for i in 0..16 {
                    val[4 + i] = raw[i] ^ mask[i];
                }
                self.push_bytes(attr, &val);
            }
        }
    }

    fn finish(mut self, integrity_key: Option<&[u8; 16]>) -> Vec<u8> {
        if let Some(key) = integrity_key {
            let body_with_mi = (self.buf.len() - 20 + 24) as u16;
            self.buf[2..4].copy_from_slice(&body_with_mi.to_be_bytes());
            let mac = hmac_sha1(key, &self.buf);
            self.push_bytes(ATTR_MESSAGE_INTEGRITY, &mac);
        }
        let body_len = (self.buf.len() - 20) as u16;
        self.buf[2..4].copy_from_slice(&body_len.to_be_bytes());
        self.buf
    }
}

fn verify_integrity(
    packet: &[u8],
    total_len: usize,
    attrs: &[(u16, &[u8])],
    expected_user: &str,
    key: &[u8; 16],
) -> bool {
    let user_ok = attrs
        .iter()
        .find(|(t, _)| *t == ATTR_USERNAME)
        .is_some_and(|(_, v)| *v == expected_user.as_bytes());
    if !user_ok {
        return false;
    }
    // Walk raw bytes to find the exact offset of MESSAGE-INTEGRITY.
    let mut offset = 20usize;
    while offset + 4 <= total_len {
        let kind = u16::from_be_bytes([packet[offset], packet[offset + 1]]);
        let len = usize::from(u16::from_be_bytes([packet[offset + 2], packet[offset + 3]]));
        if offset + 4 + len > total_len {
            return false;
        }
        if kind == ATTR_MESSAGE_INTEGRITY {
            if len != 20 {
                return false;
            }
            let expected = &packet[offset + 4..offset + 24];
            let mut prefix = packet[..offset].to_vec();
            let adj_len = (offset - 20 + 24) as u16;
            prefix[2..4].copy_from_slice(&adj_len.to_be_bytes());
            let actual = hmac_sha1(key, &prefix);
            return constant_time_eq(expected, &actual);
        }
        let padded = (len + 3) & !3;
        offset += 4 + padded;
    }
    false
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// RFC 5389 long-term credential key: MD5(username:realm:password).
pub fn long_term_key(username: &str, realm: &str, password: &str) -> [u8; 16] {
    let input = format!("{username}:{realm}:{password}");
    md5(input.as_bytes())
}

fn hmac_sha1(key: &[u8], msg: &[u8]) -> [u8; 20] {
    let mut k = [0u8; 64];
    if key.len() > 64 {
        let h = sha1(key);
        k[..20].copy_from_slice(&h);
    } else {
        k[..key.len()].copy_from_slice(key);
    }
    let mut ipad = [0x36u8; 64];
    let mut opad = [0x5Cu8; 64];
    for i in 0..64 {
        ipad[i] ^= k[i];
        opad[i] ^= k[i];
    }
    let mut inner = Vec::with_capacity(64 + msg.len());
    inner.extend_from_slice(&ipad);
    inner.extend_from_slice(msg);
    let inner_hash = sha1(&inner);

    let mut outer = Vec::with_capacity(84);
    outer.extend_from_slice(&opad);
    outer.extend_from_slice(&inner_hash);
    sha1(&outer)
}

fn sha1(data: &[u8]) -> [u8; 20] {
    let mut h: [u32; 5] = [
        0x6745_2301,
        0xEFCD_AB89,
        0x98BA_DCFE,
        0x1032_5476,
        0xC3D2_E1F0,
    ];
    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut padded = data.to_vec();
    padded.push(0x80);
    while (padded.len() % 64) != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in padded.chunks_exact(64) {
        let mut w = [0u32; 80];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                chunk[i * 4],
                chunk[i * 4 + 1],
                chunk[i * 4 + 2],
                chunk[i * 4 + 3],
            ]);
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }
        let [mut a, mut b, mut c, mut d, mut e] = h;
        for (i, &wi) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | ((!b) & d), 0x5A82_7999u32),
                20..=39 => (b ^ c ^ d, 0x6ED9_EBA1u32),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1B_BCDC_u32),
                _ => (b ^ c ^ d, 0xCA62_C1D6u32),
            };
            let temp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(wi);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = temp;
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
    }
    let mut out = [0u8; 20];
    for (i, &word) in h.iter().enumerate() {
        out[i * 4..i * 4 + 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

fn md5(data: &[u8]) -> [u8; 16] {
    const S: [u32; 64] = [
        7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 5, 9, 14, 20, 5, 9, 14, 20, 5,
        9, 14, 20, 5, 9, 14, 20, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 6, 10,
        15, 21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
    ];
    const K: [u32; 64] = [
        0xd76a_a478,
        0xe8c7_b756,
        0x2420_70db,
        0xc1bd_ceee,
        0xf57c_0faf,
        0x4787_c62a,
        0xa830_4613,
        0xfd46_9501,
        0x6980_98d8,
        0x8b44_f7af,
        0xffff_5bb1,
        0x895c_d7be,
        0x6b90_1122,
        0xfd98_7193,
        0xa679_438e,
        0x49b4_0821,
        0xf61e_2562,
        0xc040_b340,
        0x265e_5a51,
        0xe9b6_c7aa,
        0xd62f_105d,
        0x0244_1453,
        0xd8a1_e681,
        0xe7d3_fbc8,
        0x21e1_cde6,
        0xc337_07d6,
        0xf4d5_0d87,
        0x455a_14ed,
        0xa9e3_e905,
        0xfcef_a3f8,
        0x676f_02d9,
        0x8d2a_4c8a,
        0xfffa_3942,
        0x8771_f681,
        0x6d9d_6122,
        0xfde5_380c,
        0xa4be_ea44,
        0x4bde_cfa9,
        0xf6bb_4b60,
        0xbebf_bc70,
        0x289b_7ec6,
        0xeaa1_27fa,
        0xd4ef_3085,
        0x0488_1d05,
        0xd9d4_d039,
        0xe6db_99e5,
        0x1fa2_7cf8,
        0xc4ac_5665,
        0xf429_2244,
        0x432a_ff97,
        0xab94_23a7,
        0xfc93_a039,
        0x655b_59c3,
        0x8f0c_cc92,
        0xffef_f47d,
        0x8584_5dd1,
        0x6fa8_7e4f,
        0xfe2c_e6e0,
        0xa301_4314,
        0x4e08_11a1,
        0xf753_7e82,
        0xbd3a_f235,
        0x2ad7_d2bb,
        0xeb86_d391,
    ];
    let mut a0: u32 = 0x6745_2301;
    let mut b0: u32 = 0xefcd_ab89;
    let mut c0: u32 = 0x98ba_dcfe;
    let mut d0: u32 = 0x1032_5476;

    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut padded = data.to_vec();
    padded.push(0x80);
    while (padded.len() % 64) != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_le_bytes());

    for chunk in padded.chunks_exact(64) {
        let mut m = [0u32; 16];
        for i in 0..16 {
            m[i] = u32::from_le_bytes([
                chunk[i * 4],
                chunk[i * 4 + 1],
                chunk[i * 4 + 2],
                chunk[i * 4 + 3],
            ]);
        }
        let (mut a, mut b, mut c, mut d) = (a0, b0, c0, d0);
        for i in 0..64 {
            let (f, g) = match i {
                0..=15 => ((b & c) | ((!b) & d), i),
                16..=31 => ((d & b) | ((!d) & c), (5 * i + 1) % 16),
                32..=47 => (b ^ c ^ d, (3 * i + 5) % 16),
                _ => (c ^ (b | (!d)), (7 * i) % 16),
            };
            let tmp = d;
            d = c;
            c = b;
            b = b.wrapping_add(
                a.wrapping_add(f)
                    .wrapping_add(K[i])
                    .wrapping_add(m[g])
                    .rotate_left(S[i]),
            );
            a = tmp;
        }
        a0 = a0.wrapping_add(a);
        b0 = b0.wrapping_add(b);
        c0 = c0.wrapping_add(c);
        d0 = d0.wrapping_add(d);
    }
    let mut out = [0u8; 16];
    out[0..4].copy_from_slice(&a0.to_le_bytes());
    out[4..8].copy_from_slice(&b0.to_le_bytes());
    out[8..12].copy_from_slice(&c0.to_le_bytes());
    out[12..16].copy_from_slice(&d0.to_le_bytes());
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    #[test]
    fn md5_and_hmac_sha1_match_rfc_vectors() {
        assert_eq!(hex(&md5(b"")), "d41d8cd98f00b204e9800998ecf8427e");
        assert_eq!(
            hex(&md5(b"menura:menura:secret")),
            hex(&long_term_key("menura", "menura", "secret"))
        );
        // RFC 2202 test case 2
        assert_eq!(
            hex(&hmac_sha1(b"Jefe", b"what do ya want for nothing?")),
            "effcdf6ae5eb2fa2d27416d5f184df9c259a7c79"
        );
    }

    #[tokio::test]
    async fn turn_relays_channel_data_and_enforces_egress_policy() {
        let server_sock = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let server_addr = server_sock.local_addr().unwrap();
        let peer_sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let peer_addr = peer_sock.local_addr().unwrap();

        let (stop_tx, stop_rx) = watch::channel(false);
        let cfg = TurnConfig {
            listen: server_addr.to_string(),
            relay_ip: Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
            realm: "menura".to_owned(),
            username: "u".to_owned(),
            password: Some("p".to_owned()),
            egress: Policy::parse("127.0.0.1/32").unwrap(),
        };
        let task = tokio::spawn(serve(server_sock, cfg, stop_rx));

        let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let key = long_term_key("u", "menura", "p");

        // 1. Unauthenticated Allocate gets 401 with realm+nonce.
        let tx1 = [1u8; 12];
        let mut req1 = StunBuilder::new(MSG_ALLOCATE_REQ, tx1);
        req1.push_bytes(ATTR_REQUESTED_TRANSPORT, &[TRANSPORT_UDP, 0, 0, 0]);
        client
            .send_to(&req1.finish(None), server_addr)
            .await
            .unwrap();
        let mut buf = [0u8; 1500];
        let (n, _) = client.recv_from(&mut buf).await.unwrap();
        assert_eq!(u16::from_be_bytes([buf[0], buf[1]]), MSG_ALLOCATE_ERR);
        assert!(n >= 20);

        // 2. Authenticated Allocate succeeds and returns XOR-RELAYED-ADDRESS.
        let tx2 = [2u8; 12];
        let mut req2 = StunBuilder::new(MSG_ALLOCATE_REQ, tx2);
        req2.push_bytes(ATTR_REQUESTED_TRANSPORT, &[TRANSPORT_UDP, 0, 0, 0]);
        req2.push_bytes(ATTR_USERNAME, b"u");
        req2.push_bytes(ATTR_REALM, b"menura");
        client
            .send_to(&req2.finish(Some(&key)), server_addr)
            .await
            .unwrap();
        let (n, _) = client.recv_from(&mut buf).await.unwrap();
        assert_eq!(u16::from_be_bytes([buf[0], buf[1]]), MSG_ALLOCATE_OK);
        let attrs = parse_attrs(&buf[20..n]);
        let relayed = attrs
            .iter()
            .find(|(t, _)| *t == ATTR_XOR_RELAYED_ADDRESS)
            .and_then(|(_, v)| decode_xor_addr(v, &tx2))
            .expect("relayed addr");
        assert_eq!(relayed.ip(), IpAddr::V4(Ipv4Addr::LOCALHOST));

        // 3. ChannelBind to a blocked private IP (10.0.0.1) is refused with 403.
        let tx3 = [3u8; 12];
        let mut req3 = StunBuilder::new(MSG_CHANNEL_BIND_REQ, tx3);
        req3.push_bytes(ATTR_CHANNEL_NUMBER, &[0x40, 0x00, 0, 0]);
        req3.push_xor_addr(
            ATTR_XOR_PEER_ADDRESS,
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 9999),
            &tx3,
        );
        req3.push_bytes(ATTR_USERNAME, b"u");
        client
            .send_to(&req3.finish(Some(&key)), server_addr)
            .await
            .unwrap();
        let (_, _) = client.recv_from(&mut buf).await.unwrap();
        assert_eq!(u16::from_be_bytes([buf[0], buf[1]]), MSG_CHANNEL_BIND_ERR);

        // 4. ChannelBind to allowed loopback peer succeeds and relays both ways.
        let tx4 = [4u8; 12];
        let mut req4 = StunBuilder::new(MSG_CHANNEL_BIND_REQ, tx4);
        req4.push_bytes(ATTR_CHANNEL_NUMBER, &[0x40, 0x00, 0, 0]);
        req4.push_xor_addr(ATTR_XOR_PEER_ADDRESS, peer_addr, &tx4);
        req4.push_bytes(ATTR_USERNAME, b"u");
        client
            .send_to(&req4.finish(Some(&key)), server_addr)
            .await
            .unwrap();
        let (_, _) = client.recv_from(&mut buf).await.unwrap();
        assert_eq!(u16::from_be_bytes([buf[0], buf[1]]), MSG_CHANNEL_BIND_OK);

        // Client -> Peer via ChannelData 0x4000
        let payload = b"hello-webrtc";
        let mut cd = vec![0x40, 0x00, 0x00, payload.len() as u8];
        cd.extend_from_slice(payload);
        client.send_to(&cd, server_addr).await.unwrap();
        let (pn, from) = peer_sock.recv_from(&mut buf).await.unwrap();
        assert_eq!(&buf[..pn], payload);
        assert_eq!(from, relayed);

        // Peer -> Client via relay socket returns framed ChannelData 0x4000
        peer_sock.send_to(b"pong-webrtc", from).await.unwrap();
        let (cn, _) = client.recv_from(&mut buf).await.unwrap();
        assert_eq!(&buf[..4], &[0x40, 0x00, 0x00, 11]);
        assert_eq!(&buf[4..cn], b"pong-webrtc");

        let _ = stop_tx.send(true);
        task.await.unwrap().unwrap();
    }
}
