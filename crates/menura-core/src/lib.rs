//! Menura core: WISP 2.1 codec, stream state, extension helpers.

mod codec;
mod stream;

pub use codec::{
    decode, decode_extensions, encode_extensions, CloseReason, CodecError, Extension, Packet,
    StreamId, StreamType, VERSION_MAJOR, VERSION_MINOR,
};
pub use stream::StreamState;
