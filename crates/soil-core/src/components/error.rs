use thiserror::Error;

use crate::storage::StorageError;
use crate::transport::TransportError;

#[derive(Debug, Error)]
pub enum ComponentError {
    #[error(transparent)]
    Transport(#[from] TransportError),
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error("remote storage connection is closed")]
    Closed,
    #[error("remote storage connection failed: {0}")]
    Remote(String),
    #[error("no request ID is available")]
    RequestIdExhausted,
}
