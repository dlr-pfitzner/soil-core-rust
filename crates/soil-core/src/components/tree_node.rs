use std::marker::PhantomData;
use std::sync::Arc;

use crate::components::{AsyncStorage, ComponentError, StorageNode};
use crate::data::SampleTreeConvertible;
use crate::storage::Query;
use crate::{Path, Timestamp};

pub struct TreeStorageNode<T: SampleTreeConvertible> {
    node: StorageNode,
    marker: PhantomData<T>,
}

impl<T: SampleTreeConvertible> TreeStorageNode<T> {
    pub fn new(storage: Arc<dyn AsyncStorage>, path: Path) -> Self {
        Self::from_node(StorageNode::new(storage, path))
    }

    pub fn from_node(node: StorageNode) -> Self {
        Self {
            node,
            marker: PhantomData,
        }
    }

    pub fn node(&self) -> &StorageNode {
        &self.node
    }

    pub fn path(&self) -> &Path {
        self.node.path()
    }

    pub fn child(&self, name: &str) -> StorageNode {
        self.node.child(name)
    }

    pub async fn set(&self, value: T, timestamp: Option<Timestamp>) -> Result<(), ComponentError> {
        let tree = value.to_tree()?;
        let tree = timestamp
            .map(|timestamp| tree.with_timestamp(timestamp))
            .unwrap_or(tree);
        self.node.set_tree(tree).await
    }

    pub async fn get(&self) -> Result<Option<T>, ComponentError> {
        Ok(T::from_tree(&self.node.current_tree(None).await?))
    }

    pub async fn value(&self) -> Result<Option<T>, ComponentError> {
        self.get().await
    }

    pub async fn set_null(&self) -> Result<(), ComponentError> {
        self.node.set_null().await
    }

    pub async fn delete(&self, query: Query) -> Result<(), ComponentError> {
        self.node.delete(query).await
    }

    pub async fn delete_history(&self) -> Result<(), ComponentError> {
        self.node.delete_history().await
    }

    pub async fn delete_tree(&self) -> Result<(), ComponentError> {
        self.node.delete_tree().await
    }
}

impl<T: SampleTreeConvertible> Clone for TreeStorageNode<T> {
    fn clone(&self) -> Self {
        Self::from_node(self.node.clone())
    }
}
