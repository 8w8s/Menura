//! Menura extension packets (0x06 and up) and the batch envelope.

use crate::codec::{CloseReason, CodecError, StreamId};

pub const TYPE_WINDOW_UPDATE: u8 = 0x06;
pub const TYPE_RESUME: u8 = 0x07;
pub const TYPE_PING: u8 = 0x08;
pub const TYPE_PONG: u8 = 0x09;
pub const TYPE_PRIORITY: u8 = 0x0a;
pub const TYPE_RESUME_ACK: u8 = 0x0b;
pub const TYPE_HALF_CLOSE: u8 = 0x0c;
pub const TYPE_ABORT: u8 = 0x0d;

const HEADER_LEN: usize = 5;
const RESUME_ENTRY_LEN: usize = 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Priority {
    Navigation,
    Script,
    Image,
    Other,
}

impl Priority {
    pub const ALL: [Self; 4] = [Self::Navigation, Self::Script, Self::Image, Self::Other];

    pub const fn to_u8(self) -> u8 {
        match self {
            Self::Navigation => 0,
            Self::Script => 1,
            Self::Image => 2,
            Self::Other => 3,
        }
    }

    pub const fn from_u8(byte: u8) -> Self {
        match byte {
            0 => Self::Navigation,
            1 => Self::Script,
            2 => Self::Image,
            _ => Self::Other,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResumeEntry {
    pub stream: StreamId,
    pub recv_offset: u64,
    pub send_offset: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExtPacket {
    WindowUpdate {
        stream: StreamId,
        credit: u32,
    },
    Resume {
        entries: Vec<ResumeEntry>,
    },
    Ping {
        nonce: u64,
    },
    Pong {
        nonce: u64,
    },
    /// Cumulative acknowledgement of the bytes the relay wrote upstream.
    ///
    /// The client keeps what it wrote until this arrives, so a reconnect can
    /// resend exactly the tail the relay never applied.
    Ack {
        stream: StreamId,
        applied: u64,
    },
    Priority {
        stream: StreamId,
        class: Priority,
    },
    /// No more DATA follows on this stream. Stock WISP ends a request body by
    /// closing the whole stream, which takes the response half with it; this
    /// says it without losing the connection, so the origin sees EOF and its
    /// answer still arrives.
    HalfClose {
        stream: StreamId,
    },
    /// Cancel the stream now. The websocket and every other stream stay up.
    Abort {
        stream: StreamId,
        reason: CloseReason,
    },
}

impl ExtPacket {
    pub fn encode(&self) -> Vec<u8> {
        let (packet_type, stream) = match self {
            Self::WindowUpdate { stream, .. } => (TYPE_WINDOW_UPDATE, *stream),
            Self::Resume { .. } => (TYPE_RESUME, StreamId::HANDSHAKE),
            Self::Ping { .. } => (TYPE_PING, StreamId::HANDSHAKE),
            Self::Pong { .. } => (TYPE_PONG, StreamId::HANDSHAKE),
            Self::Ack { stream, .. } => (TYPE_RESUME_ACK, *stream),
            Self::Priority { stream, .. } => (TYPE_PRIORITY, *stream),
            Self::HalfClose { stream } => (TYPE_HALF_CLOSE, *stream),
            Self::Abort { stream, .. } => (TYPE_ABORT, *stream),
        };
        let mut out = Vec::with_capacity(HEADER_LEN + RESUME_ENTRY_LEN);
        out.push(packet_type);
        out.extend_from_slice(&stream.0.to_le_bytes());
        match self {
            Self::WindowUpdate { credit, .. } => out.extend_from_slice(&credit.to_le_bytes()),
            Self::Resume { entries } => {
                for entry in entries {
                    out.extend_from_slice(&entry.stream.0.to_le_bytes());
                    out.extend_from_slice(&entry.recv_offset.to_le_bytes());
                    out.extend_from_slice(&entry.send_offset.to_le_bytes());
                }
            }
            Self::Ping { nonce } | Self::Pong { nonce } => {
                out.extend_from_slice(&nonce.to_le_bytes());
            }
            Self::Ack { applied, .. } => out.extend_from_slice(&applied.to_le_bytes()),
            Self::Priority { class, .. } => out.push(class.to_u8()),
            Self::HalfClose { .. } => {}
            Self::Abort { reason, .. } => out.push(reason.to_u8()),
        }
        out
    }
}

pub fn decode(buf: &[u8]) -> Result<ExtPacket, CodecError> {
    let header = buf.get(..HEADER_LEN).ok_or(CodecError::Truncated)?;
    let stream = StreamId(u32::from_le_bytes([
        header[1], header[2], header[3], header[4],
    ]));
    let body = &buf[HEADER_LEN..];
    let packet = match header[0] {
        TYPE_WINDOW_UPDATE => {
            let credit = body.get(..4).ok_or(CodecError::Truncated)?;
            ExtPacket::WindowUpdate {
                stream,
                credit: u32::from_le_bytes([credit[0], credit[1], credit[2], credit[3]]),
            }
        }
        TYPE_RESUME => {
            if body.len() % RESUME_ENTRY_LEN != 0 {
                return Err(CodecError::Truncated);
            }
            let mut entries = Vec::with_capacity(body.len() / RESUME_ENTRY_LEN);
            for chunk in body.chunks_exact(RESUME_ENTRY_LEN) {
                entries.push(ResumeEntry {
                    stream: StreamId(u32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]])),
                    recv_offset: u64::from_le_bytes(chunk[4..12].try_into().expect("8 bytes")),
                    send_offset: u64::from_le_bytes(chunk[12..20].try_into().expect("8 bytes")),
                });
            }
            ExtPacket::Resume { entries }
        }
        TYPE_PING | TYPE_PONG => {
            let nonce = body.get(..8).ok_or(CodecError::Truncated)?;
            let value = u64::from_le_bytes(nonce.try_into().expect("8 bytes"));
            if header[0] == TYPE_PING {
                ExtPacket::Ping { nonce: value }
            } else {
                ExtPacket::Pong { nonce: value }
            }
        }
        TYPE_RESUME_ACK => {
            let applied = body.get(..8).ok_or(CodecError::Truncated)?;
            ExtPacket::Ack {
                stream,
                applied: u64::from_le_bytes(applied.try_into().expect("8 bytes")),
            }
        }
        TYPE_PRIORITY => ExtPacket::Priority {
            stream,
            class: Priority::from_u8(*body.first().ok_or(CodecError::Truncated)?),
        },
        TYPE_HALF_CLOSE => ExtPacket::HalfClose { stream },
        TYPE_ABORT => ExtPacket::Abort {
            stream,
            reason: CloseReason::from_u8(*body.first().ok_or(CodecError::Truncated)?),
        },
        other => return Err(CodecError::UnknownPacketType(other)),
    };
    Ok(packet)
}

pub fn encode_batch(packets: &[Vec<u8>]) -> Vec<u8> {
    let mut out = Vec::new();
    for packet in packets {
        let len = u32::try_from(packet.len()).expect("packet fits u32");
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(packet);
    }
    out
}

pub fn decode_batch(mut buf: &[u8]) -> Result<Vec<&[u8]>, CodecError> {
    let mut packets = Vec::new();
    while !buf.is_empty() {
        let head = buf.get(..4).ok_or(CodecError::Truncated)?;
        let len = u32::from_le_bytes([head[0], head[1], head[2], head[3]]) as usize;
        let rest = &buf[4..];
        let packet = rest.get(..len).ok_or(CodecError::Truncated)?;
        packets.push(packet);
        buf = &rest[len..];
    }
    Ok(packets)
}

#[cfg(test)]
mod tests {
    use super::{decode, ExtPacket, HEADER_LEN};
    use crate::codec::StreamId;

    #[test]
    fn ack_round_trips() {
        let packet = ExtPacket::Ack {
            stream: StreamId(7),
            applied: 123_456,
        };
        let bytes = packet.encode();
        assert_eq!(bytes.len(), HEADER_LEN + 8);
        assert_eq!(decode(&bytes), Ok(packet));
    }

    #[test]
    fn ack_needs_all_eight_bytes() {
        let mut bytes = ExtPacket::Ack {
            stream: StreamId(1),
            applied: 9,
        }
        .encode();
        bytes.pop();
        assert!(decode(&bytes).is_err());
    }
}
