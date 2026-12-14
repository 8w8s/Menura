//! Menura core: WISP 2.1 codec, stream state, Menura extension layer.

mod codec;
mod ext;
mod frame;
mod policy;
mod pool;

pub use codec::{
    decode, decode_extensions, decode_hints, encode_extensions, encode_hints, CloseReason,
    CodecError, Extension, Hint, Packet, StreamId, StreamType, HINT_HOST_MAX, TYPE_HINTS,
    VERSION_MAJOR, VERSION_MINOR,
};
pub use ext::{
    client_extensions, key_auth_metadata, negotiate, parse_key_auth_metadata,
    parse_password_metadata, password_metadata, server_extensions, KeyAuth, MenuraExt,
    MenuraExtensions, NegotiateError, Negotiated, PasswordAuth, ServerInfo, ALG_ED25519,
    CLIENT_SUBPROTOCOLS, EXT_BATCH, EXT_DIAG, EXT_FLOW, EXT_HINTS, EXT_KEY, EXT_METERING, EXT_MOTD,
    EXT_NATIVE, EXT_PASSWORD, EXT_PICKING, EXT_PRIORITY, EXT_RACING, EXT_RESUME, EXT_STREAM_OPEN,
    EXT_UDP, MENURA_SUBPROTOCOL,
};
pub use frame::decode as decode_ext_packet;
pub use frame::{
    decode_batch, encode_batch, ExtPacket, Priority, ResumeEntry, TYPE_ABORT, TYPE_HALF_CLOSE,
    TYPE_PING, TYPE_PONG, TYPE_PRIORITY, TYPE_RESUME, TYPE_WINDOW_UPDATE,
};
pub use policy::{is_public, Net, Policy};
pub use pool::{Channel, Pool, DEFAULT_CHANNELS, MAX_CHANNELS};
