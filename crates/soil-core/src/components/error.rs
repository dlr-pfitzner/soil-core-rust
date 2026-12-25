use thiserror::Error;

use crate::data::ConversionError;
use crate::storage::StorageError;
use crate::transport::TransportError;

#[derive(Debug, Error)]
pub enum ComponentError {
    #[error(transparent)]
    Conversion(#[from] ConversionError),
    #[error(transparent)]
    Transport(#[from] TransportError),
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error("remote storage connection is closed")]
    Closed,
    #[error("remote storage connection failed: {0}")]
    Remote(String),
    #[error("component composition failed: {0}")]
    Composition(String),
    #[error("logging failed: {0}")]
    Logging(String),
    #[error("no request ID is available")]
    RequestIdExhausted,
}
