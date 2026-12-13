//! Extension layer: real captured traffic, negotiation, extension packets.

use menura_core::{
    client_extensions, decode, decode_batch, decode_ext_packet, encode_batch, key_auth_metadata,
    negotiate, parse_password_metadata, password_metadata, server_extensions, ByteCredit,
    CloseReason, CodecError, ExtPacket, MenuraExt, MenuraExtensions, NegotiateError, Packet,
    Priority, ResumeEntry, ServerInfo, StreamId, CLIENT_SUBPROTOCOLS,
};

fn hex_bytes(text: &str) -> Vec<u8> {
    text.split_whitespace()
        .map(|byte| u8::from_str_radix(byte, 16).expect("hex byte"))
        .collect()
}

const ANURA_INFO: &str = include_str!("fixtures/anura_info.hex");

#[test]
fn live_anura_info_parses_and_reencodes_byte_exact() {
    let bytes = hex_bytes(ANURA_INFO);
    let Packet::Info {
        major,
        minor,
        extensions,
    } = decode(&bytes).expect("decode live info")
    else {
        panic!("not an info packet");
    };
    assert_eq!((major, minor), (2, 0), "live relay advertises 2.0");
    let info = ServerInfo::parse(major, minor, extensions).expect("parse extensions");
    assert!(info.udp, "anura advertises UDP");
    assert!(
        info.motd.expect("motd").starts_with("epoxy_server"),
        "motd carries the server banner"
    );
    assert!(
        info.menura.is_empty(),
        "stock relay advertises no Menura extension"
    );
    assert_eq!(
        Packet::Info {
            major,
            minor,
            extensions
        }
        .encode(),
        bytes,
        "re-encode of live traffic is byte exact"
    );
}

#[test]
fn live_stock_relay_downgrades_to_stock_behaviour() {
    let bytes = hex_bytes(ANURA_INFO);
    let Packet::Info {
        major,
        minor,
        extensions,
    } = decode(&bytes).expect("decode")
    else {
        panic!("not info");
    };
    let info = ServerInfo::parse(major, minor, extensions).expect("parse");
    let negotiated = negotiate(&info, MenuraExtensions::all(), MenuraExtensions::none())
        .expect("stock fallback must be allowed when nothing is required");
    assert!(negotiated.menura.is_empty());
    assert_eq!(negotiated.version, (2, 0));
    assert_eq!(
        negotiate(
            &info,
            MenuraExtensions::all(),
            MenuraExtensions::none().union({
                let mut set = MenuraExtensions::none();
                set.insert(MenuraExt::Flow);
                set
            })
        ),
        Err(NegotiateError::IncompatibleExtensions),
        "mandatory extension missing means CLOSE 0x04"
    );
    assert_eq!(CloseReason::IncompatibleExtensions.to_u8(), 0x04);
}

#[test]
fn menura_server_negotiates_all_extensions() {
    let challenge = [9u8; 32];
    let blob = server_extensions(
        MenuraExtensions::all(),
        true,
        Some("menura test relay"),
        true,
        Some(&challenge),
    );
    let info = ServerInfo::parse(2, 1, &blob).expect("parse");
    assert_eq!(info.menura, MenuraExtensions::all());
    assert_eq!(info.motd, Some("menura test relay"));
    let negotiated = negotiate(&info, MenuraExtensions::all(), MenuraExtensions::all())
        .expect("all required extensions supported");
    assert_eq!(negotiated.menura.bits(), MenuraExtensions::all().bits());
    assert_eq!(negotiated.version, (2, 1));
    assert_eq!(negotiated.menura.names().len(), 8);
    let key = info.key.expect("key challenge advertised");
    assert!(key.required);
    assert_eq!(key.challenge, &challenge[..]);
    assert!(info.auth_required());
}

#[test]
fn subprotocol_offer_puts_stock_wisp_first() {
    assert_eq!(CLIENT_SUBPROTOCOLS[0], "wisp");
    assert_eq!(CLIENT_SUBPROTOCOLS[1], "wisp+menura");
}

#[test]
fn client_extensions_layout() {
    let udp_only = client_extensions(MenuraExtensions::none(), true, None);
    assert_eq!(udp_only, vec![0x01, 0, 0, 0, 0]);
    let full = client_extensions(MenuraExtensions::all(), false, None);
    assert_eq!(full.len(), 8 * 5);
    assert_eq!(&full[..5], &[0x40, 0, 0, 0, 0]);
    assert_eq!(&full[35..40], &[0x47, 0, 0, 0, 0]);
}

#[test]
fn password_metadata_round_trips() {
    let blob = password_metadata("alice", "s3cret:with:colons");
    assert_eq!(blob[0], 5);
    let (user, pass) = parse_password_metadata(&blob).expect("parse");
    assert_eq!(user, "alice");
    assert_eq!(pass, "s3cret:with:colons");
    assert_eq!(parse_password_metadata(&[]), None);
    assert_eq!(parse_password_metadata(&[9, b'a']), None);
}

#[test]
fn key_auth_metadata_layout() {
    let hash = [7u8; 32];
    let blob = key_auth_metadata("bob", 1, &hash, &[0xaa, 0xbb]);
    assert_eq!(blob[0], 3);
    assert_eq!(&blob[1..4], b"bob");
    assert_eq!(blob[4], 1);
    assert_eq!(&blob[5..37], &hash);
    assert_eq!(&blob[37..], &[0xaa, 0xbb]);
    let (user, algorithm, public_key, signature) =
        menura_core::parse_key_auth_metadata(&blob).expect("parse key metadata");
    assert_eq!(user, "bob");
    assert_eq!(algorithm, 1);
    assert_eq!(public_key, hash);
    assert_eq!(signature, &[0xaa, 0xbb]);
    assert_eq!(menura_core::parse_key_auth_metadata(&[3, b'a']), None);
    assert_eq!(
        menura_core::parse_key_auth_metadata(&[0, 1, 0, 0]),
        None,
        "short public key is refused"
    );
}

#[test]
fn window_update_is_byte_exact() {
    let packet = ExtPacket::WindowUpdate {
        stream: StreamId(1),
        credit: 4096,
    };
    assert_eq!(
        packet.encode(),
        vec![0x06, 1, 0, 0, 0, 0x00, 0x10, 0x00, 0x00]
    );
    assert_eq!(decode_ext_packet(&packet.encode()).expect("decode"), packet);
}

#[test]
fn priority_and_ping_round_trip() {
    let priority = ExtPacket::Priority {
        stream: StreamId(2),
        class: Priority::Script,
    };
    assert_eq!(priority.encode(), vec![0x0a, 2, 0, 0, 0, 1]);
    assert_eq!(
        decode_ext_packet(&priority.encode()).expect("decode"),
        priority
    );

    let ping = ExtPacket::Ping {
        nonce: 0x0102_0304_0506_0708,
    };
    let bytes = ping.encode();
    assert_eq!(bytes.len(), 13);
    assert_eq!(&bytes[..5], &[0x08, 0, 0, 0, 0]);
    assert_eq!(decode_ext_packet(&bytes).expect("decode"), ping);
    assert_ne!(
        decode_ext_packet(&bytes).expect("decode"),
        ExtPacket::Pong { nonce: 1 }
    );
}

#[test]
fn resume_carries_stream_offsets() {
    let packet = ExtPacket::Resume {
        entries: vec![
            ResumeEntry {
                stream: StreamId(1),
                recv_offset: 10,
                send_offset: 20,
            },
            ResumeEntry {
                stream: StreamId(2),
                recv_offset: 0,
                send_offset: u64::MAX,
            },
        ],
    };
    let bytes = packet.encode();
    assert_eq!(bytes.len(), 5 + 40);
    assert_eq!(&bytes[..5], &[0x07, 0, 0, 0, 0]);
    assert_eq!(decode_ext_packet(&bytes).expect("decode"), packet);
    assert_eq!(
        decode_ext_packet(&[0x07, 0, 0, 0, 0, 1, 2, 3]),
        Err(CodecError::Truncated)
    );
}

#[test]
fn stock_packet_types_are_rejected_by_the_extension_decoder() {
    assert_eq!(
        decode_ext_packet(&[0x02, 0, 0, 0, 0, 0xaa]),
        Err(CodecError::UnknownPacketType(0x02))
    );
}

#[test]
fn batch_envelope_round_trips() {
    let packets = vec![
        vec![0x02, 1, 0, 0, 0, 0xaa],
        vec![0x03, 1, 0, 0, 0, 0x10, 0, 0, 0],
        vec![0x04, 2, 0, 0, 0, 0x02],
    ];
    let batch = encode_batch(&packets);
    let decoded = decode_batch(&batch).expect("decode batch");
    assert_eq!(decoded.len(), 3);
    for (index, packet) in packets.iter().enumerate() {
        assert_eq!(decoded[index], packet.as_slice());
    }
    assert_eq!(decode_batch(&[0, 0, 0, 9, 1]), Err(CodecError::Truncated));
}

#[test]
fn byte_credit_gates_sends_until_window_update() {
    let mut credit = ByteCredit::new(8);
    assert!(credit.can_send(8));
    assert!(!credit.can_send(9));
    credit.on_sent(8);
    assert_eq!(credit.available(), 0);
    assert!(!credit.can_send(1));
    credit.on_window_update(16);
    assert_eq!(credit.available(), 16);
    credit.release(4);
    assert_eq!(credit.available(), 20);
}

#[test]
fn race_first_open_wins_and_losers_are_known() {
    let mut race = menura_core::Race::new(0, 1);
    assert!(race.on_open(1), "first completed handshake wins");
    assert_eq!(race.winner(), Some(1));
    let mut race = menura_core::Race::new(0, 1);
    assert!(race.on_open(1));
    assert!(!race.on_open(0));
    assert_eq!(race.winner(), Some(1));
    assert_eq!(race.losers(), vec![0]);
}

#[test]
fn pool_routes_by_rtt_and_sticks_per_origin() {
    let mut pool = menura_core::Pool::new(4);
    assert_eq!(pool.len(), 4);
    pool.on_rtt_sample(0, 40_000);
    pool.on_rtt_sample(1, 10_000);
    pool.on_rtt_sample(2, 20_000);
    assert_eq!(pool.pick("https://a.example"), Some(1));
    pool.on_rtt_sample(1, 100_000);
    assert_eq!(
        pool.channel(1).expect("channel").rtt_micros,
        21_250,
        "ewma 1/8"
    );
    assert_eq!(
        pool.pick("https://a.example"),
        Some(1),
        "origin stays sticky once bound"
    );
    assert_eq!(pool.pick("https://b.example"), Some(2));
    pool.on_open_failed(2);
    assert_eq!(pool.pick("https://b.example"), Some(1));
    assert_eq!(
        pool.best(),
        Some(1),
        "1 has the lowest ewma after the failed 2"
    );
}
