use thiserror::Error;

#[derive(Debug, Error, Clone, Copy, Eq, PartialEq)]
pub enum StorageError {
    #[error("storage lock is poisoned")]
    Poisoned,
}
