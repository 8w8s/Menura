//! WISP 2.1 wire codec. Bytes in, bytes out.

use core::str;

pub const VERSION_MAJOR: u8 = 2;
pub const VERSION_MINOR: u8 = 1;

pub const TYPE_CONNECT: u8 = 0x01;
pub const TYPE_DATA: u8 = 0x02;
pub const TYPE_CONTINUE: u8 = 0x03;
pub const TYPE_CLOSE: u8 = 0x04;
pub const TYPE_INFO: u8 = 0x05;

const HEADER_LEN: usize = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct StreamId(pub u32);

impl StreamId {
    pub const HANDSHAKE: Self = Self(0);

    pub const fn is_handshake(self) -> bool {
        self.0 == 0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamType {
    Tcp,
    Udp,
}

impl StreamType {
    pub const fn to_u8(self) -> u8 {
        match self {
            Self::Tcp => 0x01,
            Self::Udp => 0x02,
        }
    }

    pub fn from_u8(byte: u8) -> Result<Self, CodecError> {
        match byte {
            0x01 => Ok(Self::Tcp),
            0x02 => Ok(Self::Udp),
            other => Err(CodecError::UnknownStreamType(other)),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CloseReason {
    Unspecified,
    Voluntary,
    NetworkError,
    IncompatibleExtensions,
    InvalidInfo,
    Unreachable,
    ConnectTimeout,
    Refused,
    TransferTimeout,
    Blocked,
    Throttled,
    ClientError,
    AuthBadCredentials,
    AuthBadSignature,
    AuthRequired,
    Other(u8),
}

impl CloseReason {
    pub const fn to_u8(self) -> u8 {
        match self {
            Self::Unspecified => 0x01,
            Self::Voluntary => 0x02,
            Self::NetworkError => 0x03,
            Self::IncompatibleExtensions => 0x04,
            Self::InvalidInfo => 0x41,
            Self::Unreachable => 0x42,
            Self::ConnectTimeout => 0x43,
            Self::Refused => 0x44,
            Self::TransferTimeout => 0x47,
            Self::Blocked => 0x48,
            Self::Throttled => 0x49,
            Self::ClientError => 0x81,
            Self::AuthBadCredentials => 0xc0,
            Self::AuthBadSignature => 0xc1,
            Self::AuthRequired => 0xc2,
            Self::Other(raw) => raw,
        }
    }

    pub const fn from_u8(byte: u8) -> Self {
        match byte {
            0x01 => Self::Unspecified,
            0x02 => Self::Voluntary,
            0x03 => Self::NetworkError,
            0x04 => Self::IncompatibleExtensions,
            0x41 => Self::InvalidInfo,
            0x42 => Self::Unreachable,
            0x43 => Self::ConnectTimeout,
            0x44 => Self::Refused,
            0x47 => Self::TransferTimeout,
            0x48 => Self::Blocked,
            0x49 => Self::Throttled,
            0x81 => Self::ClientError,
            0xc0 => Self::AuthBadCredentials,
            0xc1 => Self::AuthBadSignature,
            0xc2 => Self::AuthRequired,
            other => Self::Other(other),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Extension<'a> {
    pub id: u8,
    pub metadata: &'a [u8],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Packet<'a> {
    Connect {
        stream: StreamId,
        kind: StreamType,
        port: u16,
        hostname: &'a str,
    },
    Data {
        stream: StreamId,
        payload: &'a [u8],
    },
    Continue {
        stream: StreamId,
        buffer_remaining: u32,
    },
    Close {
        stream: StreamId,
        reason: CloseReason,
    },
    Info {
        major: u8,
        minor: u8,
        extensions: &'a [u8],
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CodecError {
    Truncated,
    UnknownPacketType(u8),
    UnknownStreamType(u8),
    InvalidHostname,
    ExtensionLengthOverflow,
}

impl Packet<'_> {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        self.encode_into(&mut out);
        out
    }

    pub fn encode_into(&self, out: &mut Vec<u8>) {
        let (packet_type, stream) = match *self {
            Self::Connect { stream, .. } => (TYPE_CONNECT, stream),
            Self::Data { stream, .. } => (TYPE_DATA, stream),
            Self::Continue { stream, .. } => (TYPE_CONTINUE, stream),
            Self::Close { stream, .. } => (TYPE_CLOSE, stream),
            Self::Info { .. } => (TYPE_INFO, StreamId::HANDSHAKE),
        };
        out.push(packet_type);
        out.extend_from_slice(&stream.0.to_le_bytes());
        match *self {
            Self::Connect {
                kind,
                port,
                hostname,
                ..
            } => {
                out.push(kind.to_u8());
                out.extend_from_slice(&port.to_le_bytes());
                out.extend_from_slice(hostname.as_bytes());
            }
            Self::Data { payload, .. } => out.extend_from_slice(payload),
            Self::Continue {
                buffer_remaining, ..
            } => out.extend_from_slice(&buffer_remaining.to_le_bytes()),
            Self::Close { reason, .. } => out.push(reason.to_u8()),
            Self::Info {
                major,
                minor,
                extensions,
            } => {
                out.push(major);
                out.push(minor);
                out.extend_from_slice(extensions);
            }
        }
    }
}

pub fn decode(buf: &[u8]) -> Result<Packet<'_>, CodecError> {
    let header = buf.get(..HEADER_LEN).ok_or(CodecError::Truncated)?;
    let stream = StreamId(u32::from_le_bytes([
        header[1], header[2], header[3], header[4],
    ]));
    let body = &buf[HEADER_LEN..];
    let packet = match header[0] {
        TYPE_CONNECT => {
            let fixed = body.get(..3).ok_or(CodecError::Truncated)?;
            let kind = StreamType::from_u8(fixed[0])?;
            let port = u16::from_le_bytes([fixed[1], fixed[2]]);
            let hostname = str::from_utf8(&body[3..]).map_err(|_| CodecError::InvalidHostname)?;
            Packet::Connect {
                stream,
                kind,
                port,
                hostname,
            }
        }
        TYPE_DATA => Packet::Data {
            stream,
            payload: body,
        },
        TYPE_CONTINUE => {
            let fixed = body.get(..4).ok_or(CodecError::Truncated)?;
            Packet::Continue {
                stream,
                buffer_remaining: u32::from_le_bytes([fixed[0], fixed[1], fixed[2], fixed[3]]),
            }
        }
        TYPE_CLOSE => {
            let reason = *body.first().ok_or(CodecError::Truncated)?;
            Packet::Close {
                stream,
                reason: CloseReason::from_u8(reason),
            }
        }
        TYPE_INFO => {
            let fixed = body.get(..2).ok_or(CodecError::Truncated)?;
            Packet::Info {
                major: fixed[0],
                minor: fixed[1],
                extensions: &body[2..],
            }
        }
        other => return Err(CodecError::UnknownPacketType(other)),
    };
    Ok(packet)
}

pub fn decode_extensions(mut data: &[u8]) -> Result<Vec<Extension<'_>>, CodecError> {
    let mut extensions = Vec::new();
    while !data.is_empty() {
        let head = data.get(..HEADER_LEN).ok_or(CodecError::Truncated)?;
        let id = head[0];
        let len = u32::from_le_bytes([head[1], head[2], head[3], head[4]]) as usize;
        let rest = &data[HEADER_LEN..];
        let metadata = rest.get(..len).ok_or(CodecError::ExtensionLengthOverflow)?;
        extensions.push(Extension { id, metadata });
        data = &rest[len..];
    }
    Ok(extensions)
}

pub fn encode_extensions(extensions: &[Extension<'_>], out: &mut Vec<u8>) {
    for extension in extensions {
        let len = u32::try_from(extension.metadata.len()).expect("extension metadata fits u32");
        out.push(extension.id);
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(extension.metadata);
    }
}

impl core::fmt::Display for CodecError {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Truncated => write!(formatter, "packet truncated"),
            Self::UnknownPacketType(packet) => {
                write!(formatter, "unknown packet type 0x{packet:02x}")
            }
            Self::UnknownStreamType(kind) => write!(formatter, "unknown stream type 0x{kind:02x}"),
            Self::InvalidHostname => write!(formatter, "hostname is not utf-8"),
            Self::ExtensionLengthOverflow => {
                write!(formatter, "extension length past end of payload")
            }
        }
    }
}

impl std::error::Error for CodecError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn close_reason_round_trips_every_known_byte() {
        for raw in 0u8..=0xff {
            assert_eq!(CloseReason::from_u8(raw).to_u8(), raw);
        }
    }

    #[test]
    fn handshake_stream_id_is_reserved() {
        assert!(StreamId::HANDSHAKE.is_handshake());
        assert!(!StreamId(1).is_handshake());
    }
}
