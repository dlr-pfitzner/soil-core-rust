use async_trait::async_trait;

use crate::components::ComponentError;
use crate::storage::{SharedStorage, StorageError};
use crate::{Path, SampleTree};

pub trait Receiver {
    fn accept(&self, tree: &SampleTree, path: &Path) -> Result<(), StorageError>;
}

#[async_trait]
pub trait AsyncReceiver: Send + Sync {
    async fn accept(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError>;
}

#[async_trait]
impl<const HISTORY: bool> AsyncReceiver for SharedStorage<HISTORY> {
    async fn accept(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        Receiver::accept(self, &tree, &path)?;
        Ok(())
    }
}
