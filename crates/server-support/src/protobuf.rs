//! Encode and decode single Protobuf messages transported over HTTP.

use prost::Message;
pub use prost_types::Any;

/// The media type used for single-message Protobuf HTTP bodies.
pub const CONTENT_TYPE: &str = "application/x-protobuf";

/// The wire representation of `google.rpc.Status`.
#[derive(Clone, PartialEq, Message)]
pub struct Status {
    /// The canonical numeric RPC status code selected by the caller.
    #[prost(int32, tag = "1")]
    pub code: i32,
    /// A public error message safe to return to the caller.
    #[prost(string, tag = "2")]
    pub message: String,
    /// Typed details defined by the application.
    #[prost(message, repeated, tag = "3")]
    pub details: Vec<Any>,
}

/// Decode a bounded body after the transport has accepted the request.
///
/// # Errors
///
/// Returns a decoding error when the body is invalid for the expected message.
pub fn decode_body<T: Message + Default>(bounded_body: &[u8]) -> Result<T, prost::DecodeError> {
    T::decode(bounded_body)
}

/// Encode an application-mapped error using the `google.rpc.Status` wire format.
#[must_use]
pub fn encode_status(code: i32, message: impl Into<String>, details: Vec<Any>) -> Vec<u8> {
    Status {
        code,
        message: message.into(),
        details,
    }
    .encode_to_vec()
}
