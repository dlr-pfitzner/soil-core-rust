use async_trait::async_trait;

use crate::SampleTree;
use crate::components::ComponentError;
use crate::storage::{Query, SharedStorage, StorageError};

pub trait Provider {
    fn read(&self, query: &Query) -> Result<SampleTree, StorageError>;
}

#[async_trait]
pub trait AsyncProvider: Send + Sync {
    async fn read(&self, query: Query) -> Result<SampleTree, ComponentError>;
}

#[async_trait]
impl<const HISTORY: bool> AsyncProvider for SharedStorage<HISTORY> {
    async fn read(&self, query: Query) -> Result<SampleTree, ComponentError> {
        Ok(Provider::read(self, &query)?)
    }
}
