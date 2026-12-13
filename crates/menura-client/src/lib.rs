//! Menura wasm client for the browser engine's service worker.

use std::cell::RefCell;
use std::collections::HashMap;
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

struct Channel {
    socket: WebSocket,
    open: bool,
    rtt_start: f64,
}

struct StreamSlot {
    id: StreamId,
    origin: String,
    credit: u32,
    /// Bytes received and not yet handed to the application.
    pending: Vec<u8>,
    /// Bytes received on this stream, which is the resume offset.
    offset: u64,
    /// Bytes handed to the relay on this stream.
    sent: u64,
}

struct Inner {
    urls: Vec<String>,
    token: Vec<u8>,
    pool: Pool,
    channels: Vec<Channel>,
    streams: HashMap<u32, StreamSlot>,
    callback: Option<js_sys::Function>,
    negotiated: MenuraExtensions,
    batch: bool,
    next_id: u32,
    credentials: Option<(String, String)>,
}

impl Inner {
    fn emit(&mut self, channel: u8, packet: Vec<u8>) {
        let batch = self.batch;
        let Some(entry) = self.channels.get(channel as usize) else {
            return;
        };
        if !entry.open {
            return;
        }
        let payload = if batch {
            encode_batch(&[packet])
        } else {
            packet
        };
        let _ = entry.socket.send_with_u8_array(&payload);
    }

    fn notify(&self, json: String) {
        if let Some(callback) = &self.callback {
            let _ = callback.call1(&JsValue::NULL, &JsValue::from_str(&json));
        }
    }
}

fn route_of(inner: &mut Inner, stream: u32) -> Option<(StreamId, u8)> {
    let origin = inner.streams.get(&stream)?.origin.clone();
    let id = inner.streams.get(&stream)?.id;
    let channel = inner.pool.pick(&origin)?;
    Some((id, channel))
}

#[wasm_bindgen]
pub struct MenuraClient {
    inner: Rc<RefCell<Inner>>,
}

#[wasm_bindgen]
impl MenuraClient {
    #[wasm_bindgen(constructor)]
    pub fn new(urls: Vec<String>, resume_token: Option<Vec<u8>>) -> MenuraClient {
        let inner = Rc::new(RefCell::new(Inner {
            urls,
            token: resume_token.unwrap_or_else(|| vec![0u8; 16]),
            pool: Pool::new(CHANNELS),
            channels: Vec::new(),
            streams: HashMap::new(),
            callback: None,
            negotiated: MenuraExtensions::none(),
            batch: false,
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
    }

    pub fn open_stream(&self, host: String, port: u16, kind: u8) -> u32 {
        let mut inner = self.inner.borrow_mut();
        let id = inner.next_id;
        inner.next_id += 1;
        let origin = format!("{host}:{port}");
        let Some(channel) = inner.pool.pick(&origin) else {
            return 0;
        };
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
        inner.emit(channel, packet);
        inner.streams.insert(
            id,
            StreamSlot {
                id: stream,
                origin,
                credit: 0,
                pending: Vec::new(),
                offset: 0,
                sent: 0,
            },
        );
        id
    }

    pub fn set_priority(&self, stream: u32, class: u8) {
        let mut inner = self.inner.borrow_mut();
        let Some((id, channel)) = route_of(&mut inner, stream) else {
            return;
        };
        let packet = ExtPacket::Priority {
            stream: id,
            class: Priority::from_u8(class),
        }
        .encode();
        inner.emit(channel, packet);
    }

    pub fn send(&self, stream: u32, data: &[u8]) {
        let mut inner = self.inner.borrow_mut();
        let Some((id, channel)) = route_of(&mut inner, stream) else {
            return;
        };
        if let Some(slot) = inner.streams.get_mut(&stream) {
            slot.sent += data.len() as u64;
        }
        let packet = Packet::Data {
            stream: id,
            payload: data,
        }
        .encode();
        inner.emit(channel, packet);
    }

    /// Drains everything received on the stream and returns it.
    ///
    /// With flow control negotiated the returned length is also returned to the
    /// relay as window credit, so reading is what keeps the stream moving. Not
    /// reading a stream leaves at most one window of bytes buffered here.
    pub fn read(&self, stream: u32) -> Vec<u8> {
        let mut inner = self.inner.borrow_mut();
        let Some((id, origin, bytes)) = inner.streams.get_mut(&stream).map(|slot| {
            (
                slot.id,
                slot.origin.clone(),
                std::mem::take(&mut slot.pending),
            )
        }) else {
            return Vec::new();
        };
        if bytes.is_empty() || !inner.negotiated.has(MenuraExt::Flow) {
            return bytes;
        }
        if let Some(channel) = inner.pool.pick(&origin) {
            let update = ExtPacket::WindowUpdate {
                stream: id,
                credit: bytes.len() as u32,
            }
            .encode();
            inner.emit(channel, update);
        }
        bytes
    }

    pub fn close_stream(&self, stream: u32) {
        let mut inner = self.inner.borrow_mut();
        let Some((id, channel)) = route_of(&mut inner, stream) else {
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
                    "{{\"channel\":{index},\"open\":{},\"rtt_micros\":{rtt}}}",
                    channel.open
                )
            })
            .collect();
        format!(
            "{{\"channels\":[{}],\"streams\":{},\"extensions\":\"{}\"}}",
            channels.join(","),
            inner.streams.len(),
            inner.negotiated.names().join(",")
        )
    }

    pub fn resume(&self) {
        let mut inner = self.inner.borrow_mut();
        let entries: Vec<ResumeEntry> = inner
            .streams
            .values()
            .map(|slot| ResumeEntry {
                stream: slot.id,
                recv_offset: slot.offset,
                send_offset: slot.sent,
            })
            .collect();
        let Some(channel) = inner.pool.best() else {
            return;
        };
        if entries.is_empty() {
            return;
        }
        let packet = ExtPacket::Resume { entries }.encode();
        inner.emit(channel, packet);
    }

    fn connect(&self) {
        let mut inner = self.inner.borrow_mut();
        let urls = inner.urls.clone();
        for (index, url) in urls.iter().take(CHANNELS).enumerate() {
            let id = index as u8;
            let protocols = js_sys::Array::new();
            for protocol in menura_core::CLIENT_SUBPROTOCOLS {
                protocols.push(&JsValue::from_str(protocol));
            }
            match WebSocket::new_with_str_sequence(url, &protocols.into()) {
                Ok(socket) => {
                    socket.set_binary_type(BinaryType::Arraybuffer);
                    install_handlers(self.inner.clone(), id, &socket);
                    inner.channels.push(Channel {
                        socket,
                        open: false,
                        rtt_start: 0.0,
                    });
                }
                Err(_) => {
                    inner.notify(format!("{{\"kind\":\"error\",\"channel\":{id}}}"));
                }
            }
        }
    }
}

fn install_handlers(inner: Rc<RefCell<Inner>>, id: u8, socket: &WebSocket) {
    let on_open = {
        let inner = inner.clone();
        Closure::<dyn FnMut()>::new(move || on_channel_open(&inner, id))
    };
    socket.set_onopen(Some(on_open.as_ref().unchecked_ref()));
    let on_message = {
        let inner = inner.clone();
        Closure::<dyn FnMut(MessageEvent)>::new(move |event: MessageEvent| {
            on_channel_message(&inner, id, &event)
        })
    };
    socket.set_onmessage(Some(on_message.as_ref().unchecked_ref()));
    let on_close = {
        let inner = inner.clone();
        Closure::<dyn FnMut()>::new(move || on_channel_close(&inner, id))
    };
    socket.set_onclose(Some(on_close.as_ref().unchecked_ref()));
    // ponytail: handlers live as long as the page; a teardown pass is only
    // needed if a caller churns channels in a long-lived session.
    on_open.forget();
    on_message.forget();
    on_close.forget();
}

fn on_channel_open(inner: &Rc<RefCell<Inner>>, id: u8) {
    let mut inner = inner.borrow_mut();
    let mut protocol = String::new();
    if let Some(channel) = inner.channels.get_mut(id as usize) {
        channel.open = true;
        channel.rtt_start = js_sys::Date::now();
        protocol = channel.socket.protocol();
    }
    inner.pool.on_open_ok(id);
    let offers = if protocol.contains("menura") {
        MenuraExtensions::all()
    } else {
        MenuraExtensions::none()
    };
    let mut extensions = client_extensions(offers, false, Some(&inner.token.clone()));
    if let Some((user, pass)) = inner.credentials.clone() {
        let blob = password_metadata(&user, &pass);
        encode_extensions(
            &[Extension {
                id: EXT_PASSWORD,
                metadata: &blob,
            }],
            &mut extensions,
        );
    }
    inner.negotiated = MenuraExtensions::none();
    inner.batch = false;
    let packet = Packet::Info {
        major: VERSION_MAJOR,
        minor: VERSION_MINOR,
        extensions: &extensions,
    }
    .encode();
    inner.emit(id, packet);
    inner.notify(format!(
        "{{\"kind\":\"open\",\"channel\":{id},\"protocol\":\"{protocol}\"}}"
    ));
}

fn on_channel_message(inner: &Rc<RefCell<Inner>>, id: u8, event: &MessageEvent) {
    let Some(buffer) = event.data().dyn_into::<js_sys::ArrayBuffer>().ok() else {
        return;
    };
    let bytes = js_sys::Uint8Array::new(&buffer).to_vec();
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
    let batch = inner.batch;
    let frames: Vec<&[u8]> = if batch {
        decode_batch(&bytes).unwrap_or_default()
    } else {
        vec![&bytes[..]]
    };
    for frame in frames {
        handle_frame(&mut inner, frame);
    }
}

fn handle_frame(inner: &mut Inner, frame: &[u8]) {
    match decode(frame) {
        Ok(Packet::Info {
            major,
            minor,
            extensions,
        }) => {
            if let Ok(info) = ServerInfo::parse(major, minor, extensions) {
                if let Ok(negotiated) =
                    negotiate(&info, MenuraExtensions::all(), MenuraExtensions::none())
                {
                    inner.negotiated = negotiated.menura;
                    inner.batch = negotiated.menura.has(MenuraExt::Batch);
                }
                let motd = info.motd.unwrap_or("").to_owned();
                inner.notify(format!(
                    "{{\"kind\":\"server_info\",\"motd\":\"{}\",\"version\":\"{major}.{minor}\"}}",
                    motd.replace('"', "'")
                ));
            }
        }
        Ok(Packet::Continue {
            stream,
            buffer_remaining,
        }) => {
            if let Some(slot) = inner.streams.get_mut(&stream.0) {
                slot.credit = buffer_remaining;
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
            inner.streams.remove(&stream.0);
            inner.notify(format!(
                "{{\"kind\":\"close\",\"stream\":{},\"reason\":{}}}",
                stream.0,
                reason.to_u8()
            ));
        }
        Ok(Packet::Connect { .. }) => {}
        Err(_) => {
            if let Ok(ExtPacket::WindowUpdate { stream, credit }) =
                menura_core::decode_ext_packet(frame)
            {
                if let Some(slot) = inner.streams.get_mut(&stream.0) {
                    slot.credit = slot.credit.saturating_add(credit);
                }
            }
        }
    }
}

fn on_channel_close(inner: &Rc<RefCell<Inner>>, id: u8) {
    let mut inner = inner.borrow_mut();
    if let Some(channel) = inner.channels.get_mut(id as usize) {
        channel.open = false;
    }
    inner.pool.on_open_failed(id);
    inner.notify(format!("{{\"kind\":\"channel_closed\",\"channel\":{id}}}"));
}
