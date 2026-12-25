use thiserror::Error;

use crate::data::ConversionError;

#[derive(Debug, Error)]
pub enum StorageError {
    #[error(transparent)]
    Conversion(#[from] ConversionError),
    #[error("storage lock is poisoned")]
    Poisoned,
    #[error("storage I/O failed: {0}")]
    Io(#[from] std::io::Error),
    #[error("storage codec failed: {0}")]
    Codec(String),
    #[error("invalid persistent storage: {0}")]
    InvalidData(String),
    #[error("unsupported persistent storage feature: {0}")]
    Unsupported(String),
    #[error("storage task failed: {0}")]
    Task(String),
}
