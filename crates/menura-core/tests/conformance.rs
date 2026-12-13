//! Byte-exact vectors derived from the WISP 2.1 spec tables
//! (wisp-protocol v2 branch, protocol.md).

use menura_core::{
    CloseReason, CodecError, Extension, Packet, StreamId, StreamType, decode, decode_extensions,
    encode_extensions,
};

fn hex(bytes: &[u8]) -> String {
    bytes
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<Vec<_>>()
        .join(" ")
}

fn check(packet: Packet<'_>, expected: &str) {
    let encoded = packet.encode();
    assert_eq!(hex(&encoded), expected, "encode");
    assert_eq!(decode(&encoded).expect("decode"), packet, "decode");
}

#[test]
fn connect_tcp() {
    check(
        Packet::Connect {
            stream: StreamId(1),
            kind: StreamType::Tcp,
            port: 80,
            hostname: "example.com",
        },
        "01 01 00 00 00 01 50 00 65 78 61 6d 70 6c 65 2e 63 6f 6d",
    );
}

#[test]
fn connect_udp() {
    check(
        Packet::Connect {
            stream: StreamId(0xdead_beef),
            kind: StreamType::Udp,
            port: 53,
            hostname: "a.b",
        },
        "01 ef be ad de 02 35 00 61 2e 62",
    );
}

#[test]
fn data_carries_payload_after_header() {
    check(
        Packet::Data {
            stream: StreamId(0x0102_0304),
            payload: &[0xde, 0xad],
        },
        "02 04 03 02 01 de ad",
    );
}

#[test]
fn data_empty_payload_is_header_only() {
    check(
        Packet::Data {
            stream: StreamId(1),
            payload: &[],
        },
        "02 01 00 00 00",
    );
}

#[test]
fn continue_carries_buffer_remaining() {
    check(
        Packet::Continue {
            stream: StreamId(1),
            buffer_remaining: 0,
        },
        "03 01 00 00 00 00 00 00 00",
    );
    let packet = Packet::Continue {
        stream: StreamId(1),
        buffer_remaining: 16,
    };
    assert_eq!(packet.encode(), vec![0x03, 1, 0, 0, 0, 0x10, 0, 0, 0]);
}

#[test]
fn close_incompatible_extensions_on_handshake_stream() {
    check(
        Packet::Close {
            stream: StreamId::HANDSHAKE,
            reason: CloseReason::IncompatibleExtensions,
        },
        "04 00 00 00 00 04",
    );
}

#[test]
fn close_auth_required_reason_survives_the_wire() {
    let bytes = Packet::Close {
        stream: StreamId(0),
        reason: CloseReason::AuthRequired,
    }
    .encode();
    assert_eq!(hex(&bytes), "04 00 00 00 00 c2");
    assert_eq!(
        decode(&bytes).expect("decode"),
        Packet::Close {
            stream: StreamId::HANDSHAKE,
            reason: CloseReason::AuthRequired
        }
    );
}

#[test]
fn close_unknown_reason_is_preserved_verbatim() {
    let bytes = [0x04, 0x07, 0, 0, 0, 0x99];
    assert_eq!(
        decode(&bytes).expect("decode"),
        Packet::Close {
            stream: StreamId(7),
            reason: CloseReason::Other(0x99)
        }
    );
}

#[test]
fn info_without_extensions() {
    check(
        Packet::Info {
            major: 2,
            minor: 1,
            extensions: &[],
        },
        "05 00 00 00 00 02 01",
    );
}

#[test]
fn info_with_extension_entries() {
    let mut extensions = Vec::new();
    encode_extensions(
        &[
            Extension {
                id: 0x01,
                metadata: &[],
            },
            Extension {
                id: 0x05,
                metadata: &[],
            },
        ],
        &mut extensions,
    );
    check(
        Packet::Info {
            major: 2,
            minor: 1,
            extensions: &extensions,
        },
        "05 00 00 00 00 02 01 01 00 00 00 00 05 00 00 00 00",
    );
}

#[test]
fn info_with_key_auth_challenge_metadata() {
    let mut extensions = Vec::new();
    encode_extensions(
        &[Extension {
            id: 0x03,
            metadata: &[0x01, 0x01, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff],
        }],
        &mut extensions,
    );
    let bytes = Packet::Info {
        major: 2,
        minor: 1,
        extensions: &extensions,
    }
    .encode();
    assert_eq!(
        hex(&bytes),
        "05 00 00 00 00 02 01 03 08 00 00 00 01 01 aa bb cc dd ee ff"
    );
    let Packet::Info { extensions, .. } = decode(&bytes).expect("decode") else {
        panic!("expected info packet");
    };
    assert_eq!(
        decode_extensions(extensions).expect("decode extensions"),
        vec![Extension {
            id: 0x03,
            metadata: &[0x01, 0x01, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff],
        }]
    );
}

#[test]
fn decode_rejects_short_header() {
    assert_eq!(decode(&[]), Err(CodecError::Truncated));
    assert_eq!(decode(&[0x02, 0, 0, 0]), Err(CodecError::Truncated));
}

#[test]
fn decode_rejects_short_fixed_fields() {
    assert_eq!(
        decode(&[0x01, 1, 0, 0, 0, 0x01]),
        Err(CodecError::Truncated),
        "connect without port"
    );
    assert_eq!(
        decode(&[0x03, 1, 0, 0, 0, 0, 0]),
        Err(CodecError::Truncated),
        "continue without buffer size"
    );
    assert_eq!(
        decode(&[0x04, 1, 0, 0, 0]),
        Err(CodecError::Truncated),
        "close without reason"
    );
    assert_eq!(
        decode(&[0x05, 0, 0, 0, 0, 0x02]),
        Err(CodecError::Truncated),
        "info without minor version"
    );
}

#[test]
fn decode_rejects_unknown_packet_type() {
    assert_eq!(
        decode(&[0x00, 0, 0, 0, 0]),
        Err(CodecError::UnknownPacketType(0x00))
    );
    assert_eq!(
        decode(&[0x06, 0, 0, 0, 0]),
        Err(CodecError::UnknownPacketType(0x06))
    );
}

#[test]
fn decode_rejects_unknown_stream_type_and_bad_hostname() {
    assert_eq!(
        decode(&[0x01, 1, 0, 0, 0, 0x03, 0x50, 0x00, b'a']),
        Err(CodecError::UnknownStreamType(0x03))
    );
    assert_eq!(
        decode(&[0x01, 1, 0, 0, 0, 0x01, 0x50, 0x00, 0xff]),
        Err(CodecError::InvalidHostname)
    );
}

#[test]
fn decode_rejects_extension_length_past_end() {
    assert_eq!(
        decode_extensions(&[0x01, 0x04, 0x00, 0x00, 0x00, 0x00]),
        Err(CodecError::ExtensionLengthOverflow)
    );
    assert_eq!(
        decode_extensions(&[0x01, 0x00]),
        Err(CodecError::Truncated)
    );
}

#[test]
fn data_round_trips_across_stream_ids_and_lengths() {
    let mut payload = Vec::new();
    let mut state = 0x1234_5678u32;
    for len in 0..64usize {
        payload.clear();
        for _ in 0..len {
            state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
            payload.push((state >> 16) as u8);
        }
        let packet = Packet::Data {
            stream: StreamId(state),
            payload: &payload,
        };
        let bytes = packet.encode();
        assert_eq!(decode(&bytes).expect("decode"), packet);
    }
}
