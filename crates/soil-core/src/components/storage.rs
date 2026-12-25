use async_trait::async_trait;

use crate::Path;
use crate::components::{AsyncProvider, AsyncReceiver, ComponentError, Provider, Receiver};
use crate::storage::{Query, SharedStorage, StorageError};

pub trait Storage: Receiver + Provider {
    fn delete(&self, query: &Query) -> Result<(), StorageError>;

    fn delete_history(&self, path: &Path) -> Result<(), StorageError> {
        self.delete(&Query::new(path.clone()).with_depth(Some(0)))
    }

    fn delete_tree(&self, path: &Path) -> Result<(), StorageError> {
        self.delete(&Query::new(path.clone()))
    }
}

#[async_trait]
pub trait AsyncStorage: AsyncReceiver + AsyncProvider {
    async fn delete(&self, query: Query) -> Result<(), ComponentError>;

    async fn delete_history(&self, path: Path) -> Result<(), ComponentError> {
        self.delete(Query::new(path).with_depth(Some(0))).await
    }

    async fn delete_tree(&self, path: Path) -> Result<(), ComponentError> {
        self.delete(Query::new(path)).await
    }
}

#[async_trait]
impl<const HISTORY: bool> AsyncStorage for SharedStorage<HISTORY> {
    async fn delete(&self, query: Query) -> Result<(), ComponentError> {
        Storage::delete(self, &query)?;
        Ok(())
    }
}
