use thiserror::Error;

use crate::encoding::{DecodeError, EncodeError};
use crate::framing::FrameError;
use crate::messaging::ResponseSplitError;

#[derive(Debug, Error)]
pub enum TransportError {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Encode(#[from] EncodeError),
    #[error(transparent)]
    Decode(#[from] DecodeError),
    #[error(transparent)]
    Frame(#[from] FrameError),
    #[error(transparent)]
    ResponseSplit(#[from] ResponseSplitError),
    #[error("connection closed in the middle of a frame")]
    UnexpectedEof,
    #[error("connection closed")]
    Closed,
    #[error("WebSocket protocol error: {0}")]
    WebSocket(String),
    #[error("connection interrupted in generation {generation}; reconnecting: {reason}")]
    Reconnect { generation: u64, reason: String },
    #[error("connection attempt failed: {0}")]
    Connect(String),
    #[error("invalid reconnect configuration: {0}")]
    InvalidConfiguration(String),
}
