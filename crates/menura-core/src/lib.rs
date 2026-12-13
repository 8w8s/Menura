//! Menura core: WISP 2.1 codec, stream state, extension helpers.

mod codec;
mod stream;

pub use codec::{
    CloseReason, CodecError, Extension, Packet, StreamId, StreamType, VERSION_MAJOR, VERSION_MINOR,
    decode, decode_extensions, encode_extensions,
};
pub use stream::StreamState;
