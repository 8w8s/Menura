//! Menura wasm client for the browser engine's service worker.

use std::cell::RefCell;
use std::collections::{HashMap, VecDeque};
use std::rc::Rc;

use menura_core::{
    client_extensions, decode, decode_batch, encode_batch, encode_extensions, negotiate,
    password_metadata, CloseReason, ExtPacket, Extension, MenuraExt, MenuraExtensions, Packet,
    Pool, Priority, ResumeEntry, ServerInfo, StreamId, StreamType, EXT_PASSWORD, VERSION_MAJOR,
    VERSION_MINOR,
};
use wasm_bindgen::prelude::*;
use wasm_bindgen::JsCast;
use web_sys::{BinaryType, MessageEvent, WebSocket};

const CHANNELS: usize = 2;
/// Upper bound on callback passes per incoming message. A callback that keeps
/// producing events cannot spin the page forever.
const MAX_EVENT_PASSES: usize = 32;
/// Delay before a dead channel is rebuilt.
const RECONNECT_MS: i32 = 500;
/// Client bytes allowed on the wire without an acknowledgement. Everything in
/// this window is kept, so a reconnect can resend exactly what the relay never
/// applied. `send` returns false while the window is full.
const SEND_WINDOW: usize = 256 * 1024;
/// Size of one resent chunk after a reconnect.
const RESEND_CHUNK: usize = 16 * 1024;

struct Channel {
    socket: Option<WebSocket>,
    /// Bumped every time the socket is replaced. Handlers from a previous
    /// socket check this and ignore themselves, so a reconnect cannot end up
    /// with two live sockets scheduling each other forever.
    generation: u32,
    open: bool,
    rtt_start: f64,
    /// What this channel negotiated. Per channel, because a racing channel can
    /// still be handshaking while the other one is already batching.
    negotiated: MenuraExtensions,
}

struct StreamSlot {
    id: StreamId,
    origin: String,
    /// The channel the CONNECT went out on. Every later packet for this stream
    /// stays here; a proxy stream cannot move between connections.
    channel: u8,
    credit: u32,
    /// Bytes received and not yet handed to the application.
    pending: Vec<u8>,
    /// True once the relay answered CONTINUE, which is when the stream has a
    /// credit window. Before that, writes are only legal under NATIVE.
    opened: bool,
    /// Bytes received on this stream, which is the resume offset.
    offset: u64,
    /// Bytes handed to the relay on this stream.
    sent: u64,
    /// Bytes the relay has confirmed it wrote upstream. Everything after this is
    /// still in `out` and is resent when the channel comes back.
    acked: u64,
    /// Written but not yet acknowledged bytes, oldest first.
    out: VecDeque<u8>,
    /// A RESUME went out on a new channel and its ack has not come back yet.
    /// The tail in `out` is resent only after that ack, so bytes the relay
    /// already applied to the origin are not written there twice.
    awaiting_ack: bool,
    /// Set once the relay closed the stream. The slot survives until the
    /// application has drained what was already buffered.
    closed: Option<u8>,
}

struct Inner {
    urls: Vec<String>,
    token: Vec<u8>,
    pool: Pool,
    channels: Vec<Channel>,
    streams: HashMap<u32, StreamSlot>,
    callback: Option<js_sys::Function>,
    events: Vec<String>,
    next_id: u32,
    credentials: Option<(String, String)>,
}

impl Inner {
    /// Returns false when the packet did not reach a socket, so a caller that
    /// counts bytes only counts bytes that are actually on the wire.
    fn emit(&mut self, channel: u8, packet: Vec<u8>) -> bool {
        let Some(entry) = self.channels.get(channel as usize) else {
            return false;
        };
        if !entry.open {
            return false;
        }
        let payload = if entry.negotiated.has(MenuraExt::Batch) {
            encode_batch(&[packet])
        } else {
            packet
        };
        entry
            .socket
            .as_ref()
            .is_some_and(|socket| socket.send_with_u8_array(&payload).is_ok())
    }

    fn notify(&mut self, json: String) {
        self.events.push(json);
    }

    fn flow(&self, channel: u8) -> bool {
        self.channels
            .get(channel as usize)
            .is_some_and(|entry| entry.open && entry.negotiated.has(MenuraExt::Flow))
    }
}

/// 16 byte resume token from the host's CSPRNG.
///
/// Reaches `globalThis.crypto` rather than `window.crypto`, because this crate
/// runs inside a service worker where `window` does not exist.
fn random_token() -> Vec<u8> {
    let mut token = vec![0u8; 16];
    let global = js_sys::global();
    let crypto = js_sys::Reflect::get(&global, &JsValue::from_str("crypto")).ok();
    if let Some(crypto) = crypto {
        if let Ok(fill) = js_sys::Reflect::get(&crypto, &JsValue::from_str("getRandomValues")) {
            if let Ok(fill) = fill.dyn_into::<js_sys::Function>() {
                let array = js_sys::Uint8Array::new_with_length(16);
                if fill.call1(&crypto, &array).is_ok() {
                    array.copy_to(&mut token);
                    return token;
                }
            }
        }
    }
    for byte in token.iter_mut() {
        *byte = (js_sys::Math::random() * 256.0) as u8;
    }
    token
}

/// Runs the reconnect for a channel after `delay` ms using the host timer.
///
/// Same reasoning as [`random_token`]: no `window` dependency, so this works in
/// a page, in a worker and under a node host.
fn later(inner: Rc<RefCell<Inner>>, id: u8, delay: i32) {
    let callback = Closure::<dyn FnMut()>::new(move || reconnect_channel(&inner, id));
    let global = js_sys::global();
    let scheduled = js_sys::Reflect::get(&global, &JsValue::from_str("setTimeout"))
        .ok()
        .and_then(|value| value.dyn_into::<js_sys::Function>().ok())
        .is_some_and(|set_timeout| {
            set_timeout
                .call2(
                    &global,
                    callback.as_ref().unchecked_ref(),
                    &JsValue::from_f64(f64::from(delay)),
                )
                .is_ok()
        });
    if scheduled {
        callback.forget();
    }
}

/// Hands queued events to the JS callback with no borrow held.
///
/// A callback that calls back into the client (read, send, close) must never see
/// a borrowed RefCell, so events are queued and drained here.
fn flush(inner: &Rc<RefCell<Inner>>) {
    for _ in 0..MAX_EVENT_PASSES {
        let (callback, events) = {
            let mut inner = inner.borrow_mut();
            (inner.callback.clone(), std::mem::take(&mut inner.events))
        };
        if events.is_empty() {
            return;
        }
        let Some(callback) = callback else {
            return;
        };
        for event in events {
            let _ = callback.call1(&JsValue::NULL, &JsValue::from_str(&event));
        }
    }
}

#[wasm_bindgen]
pub struct MenuraClient {
    inner: Rc<RefCell<Inner>>,
}

#[wasm_bindgen]
impl MenuraClient {
    #[wasm_bindgen(constructor)]
    pub fn new(urls: Vec<String>, resume_token: Option<Vec<u8>>) -> MenuraClient {
        let token = resume_token
            .filter(|token| token.len() == 16 && token.iter().any(|byte| *byte != 0))
            .unwrap_or_else(random_token);
        let inner = Rc::new(RefCell::new(Inner {
            urls,
            token,
            pool: Pool::new(CHANNELS),
            channels: Vec::new(),
            streams: HashMap::new(),
            callback: None,
            events: Vec::new(),
            next_id: 1,
            credentials: None,
        }));
        let client = Self { inner };
        client.connect();
        client
    }

    pub fn set_credentials(&self, username: String, password: String) {
        self.inner.borrow_mut().credentials = Some((username, password));
    }

    pub fn on_event(&self, callback: js_sys::Function) {
        self.inner.borrow_mut().callback = Some(callback);
        flush(&self.inner);
    }

    pub fn open_stream(&self, host: String, port: u16, kind: u8) -> u32 {
        let mut inner = self.inner.borrow_mut();
        let origin = format!("{host}:{port}");
        let Some(channel) = inner.pool.pick(&origin) else {
            return 0;
        };
        let id = inner.next_id;
        inner.next_id += 1;
        let stream = StreamId(id);
        let stream_type = if kind == 2 {
            StreamType::Udp
        } else {
            StreamType::Tcp
        };
        let packet = Packet::Connect {
            stream,
            kind: stream_type,
            port,
            hostname: &host,
        }
        .encode();
        // A CONNECT that never reached a socket must not leave a stream slot
        // behind: nothing would ever answer it and the id would leak.
        if !inner.emit(channel, packet) {
            return 0;
        }
        inner.pool.bind(&origin, channel);
        inner.streams.insert(
            id,
            StreamSlot {
                id: stream,
                origin,
                channel,
                credit: 0,
                pending: Vec::new(),
                opened: false,
                offset: 0,
                sent: 0,
                acked: 0,
                out: VecDeque::new(),
                awaiting_ack: false,
                closed: None,
            },
        );
        id
    }

    pub fn set_priority(&self, stream: u32, class: u8) {
        let mut inner = self.inner.borrow_mut();
        let Some((id, channel)) = inner
            .streams
            .get(&stream)
            .map(|slot| (slot.id, slot.channel))
        else {
            return;
        };
        let packet = ExtPacket::Priority {
            stream: id,
            class: Priority::from_u8(class),
        }
        .encode();
        inner.emit(channel, packet);
    }

    /// Writes bytes to the stream.
    ///
    /// Returns false when nothing was written: the channel is down, the stream
    /// is gone, or the send window is full. The caller must not treat that as
    /// sent. Retry after the next `open` event, which is also when the stream is
    /// resumed with everything the relay has not acknowledged.
    /// No more bytes will be written on this stream.
    ///
    /// With NATIVE negotiated the relay half-closes the origin socket and
    /// answers with the final applied offset, which is proof the request
    /// reached the origin. Without it the only way to end a body is to close
    /// the stream, and that takes the response half with it.
    pub fn half_close(&self, stream: u32) -> bool {
        let mut inner = self.inner.borrow_mut();
        let Some((id, channel)) = inner
            .streams
            .get(&stream)
            .map(|slot| (slot.id, slot.channel))
        else {
            return false;
        };
        if !inner
            .channels
            .get(channel as usize)
            .is_some_and(|entry| entry.open)
        {
            return false;
        }
        inner.emit(channel, ExtPacket::HalfClose { stream: id }.encode())
    }

    /// Cancels a stream now. The websocket and every other stream stay up, so a
    /// page that aborts one request does not lose the rest.
    pub fn abort(&self, stream: u32, reason: u8) -> bool {
        let mut inner = self.inner.borrow_mut();
        let Some((id, channel)) = inner
            .streams
            .get(&stream)
            .map(|slot| (slot.id, slot.channel))
        else {
            return false;
        };
        if !inner
            .channels
            .get(channel as usize)
            .is_some_and(|entry| entry.open)
        {
            return false;
        }
        inner.emit(
            channel,
            ExtPacket::Abort {
                stream: id,
                reason: CloseReason::from_u8(reason),
            }
            .encode(),
        )
    }

    pub fn send(&self, stream: u32, data: &[u8]) -> bool {
        let mut inner = self.inner.borrow_mut();
        let Some((id, channel, closed, opened, room)) = inner.streams.get(&stream).map(|slot| {
            (
                slot.id,
                slot.channel,
                slot.closed.is_some(),
                slot.opened,
                slot.out.len() + data.len() <= SEND_WINDOW,
            )
        }) else {
            return false;
        };
        let channel_state = inner.channels.get(channel as usize);
        let live = channel_state.is_some_and(|entry| entry.open);
        // Before CONTINUE the stream has no credit. Only a relay that negotiated
        // NATIVE promised to take the bytes anyway, so a stock relay never sees
        // a DATA frame it did not ask for.
        let early_ok = channel_state.is_some_and(|entry| entry.negotiated.has(MenuraExt::Native));
        if closed || !room || !live || (!opened && !early_ok) {
            return false;
        }
        let packet = Packet::Data {
            stream: id,
            payload: data,
        }
        .encode();
        if !inner.emit(channel, packet) {
            return false;
        }
        if let Some(slot) = inner.streams.get_mut(&stream) {
            slot.out.extend(data.iter().copied());
            slot.sent += data.len() as u64;
        }
        true
    }

    /// Drains everything received on the stream and returns it.
    ///
    /// With flow control negotiated the returned length is also returned to the
    /// relay as window credit, so reading is what keeps the stream moving. Not
    /// reading a stream leaves at most one window of bytes buffered here.
    pub fn read(&self, stream: u32) -> Vec<u8> {
        let mut inner = self.inner.borrow_mut();
        let Some((id, channel, bytes, finished)) = inner.streams.get_mut(&stream).map(|slot| {
            let bytes = std::mem::take(&mut slot.pending);
            let finished = slot.closed.is_some() && bytes.is_empty();
            (slot.id, slot.channel, bytes, finished)
        }) else {
            return Vec::new();
        };
        if finished {
            inner.streams.remove(&stream);
            return bytes;
        }
        if bytes.is_empty() || !inner.flow(channel) {
            return bytes;
        }
        let update = ExtPacket::WindowUpdate {
            stream: id,
            credit: bytes.len() as u32,
        }
        .encode();
        inner.emit(channel, update);
        bytes
    }

    pub fn close_stream(&self, stream: u32) {
        let mut inner = self.inner.borrow_mut();
        let Some((id, channel)) = inner
            .streams
            .get(&stream)
            .map(|slot| (slot.id, slot.channel))
        else {
            return;
        };
        inner.streams.remove(&stream);
        let packet = Packet::Close {
            stream: id,
            reason: CloseReason::Voluntary,
        }
        .encode();
        inner.emit(channel, packet);
    }

    /// Rebuilds every channel.
    ///
    /// Live streams keep their ids and offsets and are resumed on the new
    /// sockets, which is what a network change needs. Safe to call at any time.
    pub fn reconnect(&self) {
        let ids: Vec<u8> = {
            let inner = self.inner.borrow();
            (0..inner.channels.len()).map(|id| id as u8).collect()
        };
        for id in ids {
            reconnect_channel(&self.inner, id);
        }
    }

    pub fn stats(&self) -> String {
        let inner = self.inner.borrow();
        let channels: Vec<String> = inner
            .channels
            .iter()
            .enumerate()
            .map(|(index, channel)| {
                let rtt = inner
                    .pool
                    .channel(index as u8)
                    .map_or(0, |entry| entry.rtt_micros);
                format!(
                    "{{\"channel\":{index},\"open\":{},\"rtt_micros\":{rtt},\"extensions\":\"{}\"}}",
                    channel.open,
                    channel.negotiated.names().join(",")
                )
            })
            .collect();
        let mut negotiated = MenuraExtensions::none();
        for channel in &inner.channels {
            if channel.open {
                negotiated = negotiated.union(channel.negotiated);
            }
        }
        format!(
            "{{\"channels\":[{}],\"streams\":{},\"extensions\":\"{}\"}}",
            channels.join(","),
            inner.streams.len(),
            negotiated.names().join(",")
        )
    }

    pub fn resume(&self) {
        let mut inner = self.inner.borrow_mut();
        let Some(channel) = inner.pool.best() else {
            return;
        };
        resume_on(&mut inner, channel);
    }

    fn connect(&self) {
        let urls = { self.inner.borrow().urls.clone() };
        {
            let mut inner = self.inner.borrow_mut();
            for index in 0..urls.len().min(CHANNELS) {
                inner.channels.push(Channel {
                    socket: None,
                    generation: 0,
                    open: false,
                    rtt_start: 0.0,
                    negotiated: MenuraExtensions::none(),
                });
                let _ = index;
            }
        }
        for id in 0..urls.len().min(CHANNELS) {
            reconnect_channel(&self.inner, id as u8);
        }
    }
}

fn reconnect_channel(inner: &Rc<RefCell<Inner>>, id: u8) {
    let (url, generation) = {
        let mut inner = inner.borrow_mut();
        if id as usize >= inner.channels.len() {
            return;
        }
        let url = inner
            .urls
            .get(id as usize)
            .or_else(|| inner.urls.first())
            .cloned();
        let channel = &mut inner.channels[id as usize];
        channel.generation = channel.generation.wrapping_add(1);
        let generation = channel.generation;
        channel.open = false;
        channel.rtt_start = 0.0;
        channel.negotiated = MenuraExtensions::none();
        if let Some(old) = channel.socket.take() {
            let _ = old.close();
        }
        (url, generation)
    };
    let Some(url) = url else {
        return;
    };
    let protocols = js_sys::Array::new();
    for protocol in menura_core::CLIENT_SUBPROTOCOLS {
        protocols.push(&JsValue::from_str(protocol));
    }
    match WebSocket::new_with_str_sequence(&url, &protocols.into()) {
        Ok(socket) => {
            socket.set_binary_type(BinaryType::Arraybuffer);
            install_handlers(inner.clone(), id, generation, &socket);
            let mut inner = inner.borrow_mut();
            if let Some(channel) = inner.channels.get_mut(id as usize) {
                if channel.generation == generation {
                    channel.socket = Some(socket);
                }
            }
            inner.notify(format!("{{\"kind\":\"connecting\",\"channel\":{id}}}"));
        }
        Err(_) => {
            inner
                .borrow_mut()
                .notify(format!("{{\"kind\":\"error\",\"channel\":{id}}}"));
            later(inner.clone(), id, RECONNECT_MS);
        }
    }
    flush(inner);
}

fn current_generation(inner: &Rc<RefCell<Inner>>, id: u8, generation: u32) -> bool {
    inner
        .borrow()
        .channels
        .get(id as usize)
        .is_some_and(|channel| channel.generation == generation)
}

fn install_handlers(inner: Rc<RefCell<Inner>>, id: u8, generation: u32, socket: &WebSocket) {
    let on_open = {
        let inner = inner.clone();
        Closure::<dyn FnMut()>::new(move || {
            if current_generation(&inner, id, generation) {
                on_channel_open(&inner, id);
            }
        })
    };
    socket.set_onopen(Some(on_open.as_ref().unchecked_ref()));
    let on_message = {
        let inner = inner.clone();
        Closure::<dyn FnMut(MessageEvent)>::new(move |event: MessageEvent| {
            if current_generation(&inner, id, generation) {
                on_channel_message(&inner, id, &event);
            }
        })
    };
    socket.set_onmessage(Some(on_message.as_ref().unchecked_ref()));
    let on_close = {
        let inner = inner.clone();
        Closure::<dyn FnMut()>::new(move || {
            if current_generation(&inner, id, generation) {
                on_channel_close(&inner, id);
            }
        })
    };
    socket.set_onclose(Some(on_close.as_ref().unchecked_ref()));
    // The handlers live as long as the socket they are attached to, and the
    // client rebuilds sockets rather than churning them per request.
    on_open.forget();
    on_message.forget();
    on_close.forget();
}

fn on_channel_open(inner: &Rc<RefCell<Inner>>, id: u8) {
    let (protocol, token, credentials) = {
        let mut inner = inner.borrow_mut();
        let mut protocol = String::new();
        if let Some(channel) = inner.channels.get_mut(id as usize) {
            channel.open = true;
            channel.rtt_start = js_sys::Date::now();
            protocol = channel
                .socket
                .as_ref()
                .map(|socket| socket.protocol())
                .unwrap_or_default();
        }
        inner.pool.on_open_ok(id);
        let token = if inner.token.iter().any(|byte| *byte != 0) {
            Some(inner.token.clone())
        } else {
            None
        };
        (protocol, token, inner.credentials.clone())
    };
    let offers = if protocol.contains("menura") {
        MenuraExtensions::all()
    } else {
        MenuraExtensions::none()
    };
    let mut extensions = client_extensions(offers, false, token.as_deref());
    if let Some((user, pass)) = credentials {
        let blob = password_metadata(&user, &pass);
        encode_extensions(
            &[Extension {
                id: EXT_PASSWORD,
                metadata: &blob,
            }],
            &mut extensions,
        );
    }
    let packet = Packet::Info {
        major: VERSION_MAJOR,
        minor: VERSION_MINOR,
        extensions: &extensions,
    }
    .encode();
    {
        let mut inner = inner.borrow_mut();
        inner.notify(format!(
            "{{\"kind\":\"open\",\"channel\":{id},\"protocol\":\"{protocol}\"}}"
        ));
        inner.emit(id, packet);
    }
    flush(inner);
}

fn on_channel_message(inner: &Rc<RefCell<Inner>>, id: u8, event: &MessageEvent) {
    let Some(buffer) = event.data().dyn_into::<js_sys::ArrayBuffer>().ok() else {
        return;
    };
    let bytes = js_sys::Uint8Array::new(&buffer).to_vec();
    {
        let mut inner = inner.borrow_mut();
        let sample = inner.channels.get_mut(id as usize).and_then(|channel| {
            if channel.rtt_start <= 0.0 {
                return None;
            }
            let micros = ((js_sys::Date::now() - channel.rtt_start) * 1000.0) as u32;
            channel.rtt_start = 0.0;
            Some(micros)
        });
        if let Some(micros) = sample {
            inner.pool.on_rtt_sample(id, micros);
        }
        let batch = inner
            .channels
            .get(id as usize)
            .is_some_and(|channel| channel.negotiated.has(MenuraExt::Batch));
        let frames: Vec<&[u8]> = if batch {
            decode_batch(&bytes).unwrap_or_default()
        } else {
            vec![&bytes[..]]
        };
        for frame in frames {
            handle_frame(&mut inner, id, frame);
        }
    }
    flush(inner);
}

fn handle_frame(inner: &mut Inner, channel: u8, frame: &[u8]) {
    match decode(frame) {
        Ok(Packet::Hints { .. }) => {}
        Ok(Packet::Info {
            major,
            minor,
            extensions,
        }) => {
            if let Ok(info) = ServerInfo::parse(major, minor, extensions) {
                let mut negotiated = MenuraExtensions::none();
                if let Ok(result) =
                    negotiate(&info, MenuraExtensions::all(), MenuraExtensions::none())
                {
                    negotiated = result.menura;
                }
                if let Some(state) = inner.channels.get_mut(channel as usize) {
                    state.negotiated = negotiated;
                }
                let motd = info.motd.unwrap_or("").to_owned();
                inner.notify(format!(
                    "{{\"kind\":\"server_info\",\"motd\":\"{}\",\"version\":\"{major}.{minor}\"}}",
                    motd.replace('"', "'")
                ));
                if !inner.streams.is_empty() {
                    resume_on(inner, channel);
                }
            }
        }
        Ok(Packet::Continue {
            stream,
            buffer_remaining,
        }) => {
            if let Some(slot) = inner.streams.get_mut(&stream.0) {
                slot.credit = buffer_remaining;
                slot.opened = true;
            }
            inner.notify(format!(
                "{{\"kind\":\"continue\",\"stream\":{},\"buffer\":{buffer_remaining}}}",
                stream.0
            ));
        }
        Ok(Packet::Data { stream, payload }) => {
            if let Some(slot) = inner.streams.get_mut(&stream.0) {
                slot.pending.extend_from_slice(payload);
                slot.offset += payload.len() as u64;
            }
            inner.notify(format!(
                "{{\"kind\":\"data\",\"stream\":{},\"len\":{}}}",
                stream.0,
                payload.len()
            ));
        }
        Ok(Packet::Close { stream, reason }) => {
            let done = match inner.streams.get_mut(&stream.0) {
                Some(slot) => {
                    slot.closed = Some(reason.to_u8());
                    slot.pending.is_empty()
                }
                None => false,
            };
            if done {
                inner.streams.remove(&stream.0);
            }
            inner.notify(format!(
                "{{\"kind\":\"close\",\"stream\":{},\"reason\":{}}}",
                stream.0,
                reason.to_u8()
            ));
        }
        Ok(Packet::Connect { .. }) => {}
        Err(_) => match menura_core::decode_ext_packet(frame) {
            Ok(ExtPacket::WindowUpdate { stream, credit }) => {
                if let Some(slot) = inner.streams.get_mut(&stream.0) {
                    slot.credit = slot.credit.saturating_add(credit);
                }
            }
            Ok(ExtPacket::Ack { stream, applied }) => {
                let mut resend: Vec<Vec<u8>> = Vec::new();
                if let Some(slot) = inner.streams.get_mut(&stream.0) {
                    // Never drop past what was written: a stale or bogus ack
                    // must not make the client forget bytes the relay still owes
                    // the origin.
                    let written = slot.acked.saturating_add(slot.out.len() as u64);
                    let applied = applied.min(written);
                    if applied > slot.acked {
                        let count = (applied - slot.acked) as usize;
                        slot.out.drain(..count);
                        slot.acked = applied;
                    }
                    if slot.awaiting_ack {
                        slot.awaiting_ack = false;
                        let bytes: Vec<u8> = slot.out.iter().copied().collect();
                        resend = bytes.chunks(RESEND_CHUNK).map(|c| c.to_vec()).collect();
                    }
                }
                for chunk in resend {
                    inner.emit(
                        channel,
                        Packet::Data {
                            stream,
                            payload: &chunk,
                        }
                        .encode(),
                    );
                }
            }
            _ => {}
        },
    }
}

/// Re-declares every live stream on a freshly opened channel.
fn resume_on(inner: &mut Inner, channel: u8) {
    if !inner.streams.values().any(|slot| slot.channel == channel) {
        return;
    }
    let mut entries = Vec::with_capacity(inner.streams.len());
    let mut origins = Vec::with_capacity(inner.streams.len());
    for slot in inner.streams.values_mut() {
        if slot.channel != channel {
            continue;
        }
        entries.push(ResumeEntry {
            stream: slot.id,
            recv_offset: slot.offset,
            send_offset: slot.sent,
        });
        origins.push(slot.origin.clone());
    }
    for origin in origins {
        inner.pool.bind(&origin, channel);
    }
    let packet = ExtPacket::Resume { entries }.encode();
    inner.emit(channel, packet);
    // The unacknowledged tail is resent by the ack handler, not here. The relay
    // acks the offset it actually applied to the origin, and resending before
    // that ack lands writes the overlap to the origin twice: the end to end run
    // caught exactly that as 32 KiB of duplicate echo.
    for slot in inner.streams.values_mut() {
        if slot.channel == channel {
            slot.awaiting_ack = true;
        }
    }
}

fn on_channel_close(inner: &Rc<RefCell<Inner>>, id: u8) {
    {
        let mut inner = inner.borrow_mut();
        if let Some(channel) = inner.channels.get_mut(id as usize) {
            channel.open = false;
            channel.socket = None;
            channel.negotiated = MenuraExtensions::none();
        }
        inner.pool.on_open_failed(id);
        inner.notify(format!("{{\"kind\":\"channel_closed\",\"channel\":{id}}}"));
    }
    flush(inner);
    later(inner.clone(), id, RECONNECT_MS);
}
