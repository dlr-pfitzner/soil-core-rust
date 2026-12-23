use thiserror::Error;

use crate::storage::StorageError;
use crate::transport::TransportError;

#[derive(Debug, Error)]
pub enum ComponentError {
    #[error(transparent)]
    Transport(#[from] TransportError),
    #[error(transparent)]
    Storage(#[from] StorageError),
}
