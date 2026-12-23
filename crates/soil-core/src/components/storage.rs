use async_trait::async_trait;

use crate::components::{AsyncProvider, AsyncReceiver, ComponentError, Provider, Receiver};
use crate::storage::{Query, SharedStorage, StorageError};

pub trait Storage: Receiver + Provider {
    fn delete(&self, query: &Query) -> Result<(), StorageError>;
}

#[async_trait]
pub trait AsyncStorage: AsyncReceiver + AsyncProvider {
    async fn delete(&self, query: Query) -> Result<(), ComponentError>;
}

#[async_trait]
impl<const HISTORY: bool> AsyncStorage for SharedStorage<HISTORY> {
    async fn delete(&self, query: Query) -> Result<(), ComponentError> {
        Storage::delete(self, &query)?;
        Ok(())
    }
}
