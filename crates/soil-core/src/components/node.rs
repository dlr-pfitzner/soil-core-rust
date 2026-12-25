use std::sync::Arc;

use async_trait::async_trait;

use crate::components::path::join;
use crate::components::tree_node::TreeStorageNode;
use crate::components::{AsyncProvider, AsyncReceiver, AsyncStorage, ComponentError};
use crate::logging::{HierarchicalLogger, LogLevel, SimpleLogger};
use crate::storage::Query;
use crate::{Path, Sample, SampleTree, SampleTreeConvertible, Timestamp, Value};

#[derive(Clone)]
pub struct ReceiverNode {
    receiver: Arc<dyn AsyncReceiver>,
    path: Path,
}

impl ReceiverNode {
    pub fn new(receiver: Arc<dyn AsyncReceiver>, path: Path) -> Self {
        Self { receiver, path }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn receiver(&self) -> Arc<dyn AsyncReceiver> {
        self.receiver.clone()
    }

    pub fn child(&self, name: &str) -> Self {
        let mut path = self.path.clone();
        path.push(name);
        Self::new(self.receiver.clone(), path)
    }

    pub fn logger(&self, level: LogLevel) -> SimpleLogger {
        SimpleLogger::new(self.receiver(), self.path.clone(), Some(level))
    }

    pub async fn set(
        &self,
        value: Value,
        timestamp: Option<Timestamp>,
    ) -> Result<(), ComponentError> {
        self.receiver
            .accept_value(value, self.path.clone(), timestamp)
            .await
    }

    pub async fn set_null(&self) -> Result<(), ComponentError> {
        self.set(Value::Null, None).await
    }

    pub async fn set_sample(&self, sample: Sample) -> Result<(), ComponentError> {
        self.receiver.accept_sample(sample, self.path.clone()).await
    }

    pub async fn set_samples(&self, samples: Vec<Sample>) -> Result<(), ComponentError> {
        self.receiver
            .accept_samples(samples, self.path.clone())
            .await
    }

    pub async fn set_tree(&self, tree: SampleTree) -> Result<(), ComponentError> {
        self.accept(tree, Path::empty()).await
    }

    pub async fn accept(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        self.receiver.accept(tree, join(&self.path, &path)).await
    }
}

#[async_trait]
impl AsyncReceiver for ReceiverNode {
    async fn accept(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        ReceiverNode::accept(self, tree, path).await
    }
}

#[derive(Clone)]
pub struct ProviderNode {
    provider: Arc<dyn AsyncProvider>,
    path: Path,
}

impl ProviderNode {
    pub fn new(provider: Arc<dyn AsyncProvider>, path: Path) -> Self {
        Self { provider, path }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn provider(&self) -> Arc<dyn AsyncProvider> {
        self.provider.clone()
    }

    pub fn child(&self, name: &str) -> Self {
        let mut path = self.path.clone();
        path.push(name);
        Self::new(self.provider.clone(), path)
    }

    pub async fn sample(
        &self,
        before_or_at: Option<Timestamp>,
    ) -> Result<Option<Sample>, ComponentError> {
        self.provider.sample(self.path.clone(), before_or_at).await
    }

    pub async fn current_sample(&self) -> Result<Option<Sample>, ComponentError> {
        self.provider.current_sample(self.path.clone()).await
    }

    pub async fn current_value(&self) -> Result<Option<Value>, ComponentError> {
        Ok(self.current_sample().await?.map(|sample| sample.value))
    }

    pub async fn current_tree(&self, depth: Option<u64>) -> Result<SampleTree, ComponentError> {
        self.provider.current_tree(self.path.clone(), depth).await
    }

    pub async fn is_null(&self) -> Result<Option<bool>, ComponentError> {
        Ok(self
            .current_value()
            .await?
            .map(|value| matches!(value, Value::Null)))
    }

    pub async fn read(&self, mut query: Query) -> Result<SampleTree, ComponentError> {
        query.path = join(&self.path, &query.path);
        self.provider.read(query).await
    }
}

#[async_trait]
impl AsyncProvider for ProviderNode {
    async fn read(&self, query: Query) -> Result<SampleTree, ComponentError> {
        ProviderNode::read(self, query).await
    }
}

#[derive(Clone)]
pub struct StorageNode {
    storage: Arc<dyn AsyncStorage>,
    path: Path,
}

impl StorageNode {
    pub fn new(storage: Arc<dyn AsyncStorage>, path: Path) -> Self {
        Self { storage, path }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn storage(&self) -> Arc<dyn AsyncStorage> {
        self.storage.clone()
    }

    pub fn receiver(&self) -> ReceiverNode {
        ReceiverNode::new(self.storage.clone(), self.path.clone())
    }

    pub fn provider(&self) -> ProviderNode {
        ProviderNode::new(self.storage.clone(), self.path.clone())
    }

    pub fn child(&self, name: &str) -> Self {
        let mut path = self.path.clone();
        path.push(name);
        Self::new(self.storage.clone(), path)
    }

    pub fn tree_node<T: SampleTreeConvertible>(&self) -> TreeStorageNode<T> {
        TreeStorageNode::from_node(self.clone())
    }

    pub fn tree_child<T: SampleTreeConvertible>(&self, name: &str) -> TreeStorageNode<T> {
        self.child(name).tree_node()
    }

    pub fn logger(&self) -> Result<HierarchicalLogger, ComponentError> {
        HierarchicalLogger::at_path(self.storage(), self.path.clone())
    }

    pub async fn set(
        &self,
        value: Value,
        timestamp: Option<Timestamp>,
    ) -> Result<(), ComponentError> {
        self.receiver().set(value, timestamp).await
    }

    pub async fn set_null(&self) -> Result<(), ComponentError> {
        self.receiver().set_null().await
    }

    pub async fn set_sample(&self, sample: Sample) -> Result<(), ComponentError> {
        self.receiver().set_sample(sample).await
    }

    pub async fn set_samples(&self, samples: Vec<Sample>) -> Result<(), ComponentError> {
        self.receiver().set_samples(samples).await
    }

    pub async fn set_tree(&self, tree: SampleTree) -> Result<(), ComponentError> {
        self.receiver().set_tree(tree).await
    }

    pub async fn sample(
        &self,
        before_or_at: Option<Timestamp>,
    ) -> Result<Option<Sample>, ComponentError> {
        self.provider().sample(before_or_at).await
    }

    pub async fn current_sample(&self) -> Result<Option<Sample>, ComponentError> {
        self.provider().current_sample().await
    }

    pub async fn current_value(&self) -> Result<Option<Value>, ComponentError> {
        self.provider().current_value().await
    }

    pub async fn current_tree(&self, depth: Option<u64>) -> Result<SampleTree, ComponentError> {
        self.provider().current_tree(depth).await
    }

    pub async fn is_null(&self) -> Result<Option<bool>, ComponentError> {
        self.provider().is_null().await
    }

    pub async fn accept(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        self.receiver().accept(tree, path).await
    }

    pub async fn read(&self, query: Query) -> Result<SampleTree, ComponentError> {
        self.provider().read(query).await
    }

    pub async fn delete(&self, mut query: Query) -> Result<(), ComponentError> {
        query.path = join(&self.path, &query.path);
        self.storage.delete(query).await
    }

    pub async fn delete_history(&self) -> Result<(), ComponentError> {
        self.delete(Query::new(Path::empty()).with_depth(Some(0)))
            .await
    }

    pub async fn delete_tree(&self) -> Result<(), ComponentError> {
        self.delete(Query::new(Path::empty())).await
    }
}

#[async_trait]
impl AsyncReceiver for StorageNode {
    async fn accept(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        StorageNode::accept(self, tree, path).await
    }
}

#[async_trait]
impl AsyncProvider for StorageNode {
    async fn read(&self, query: Query) -> Result<SampleTree, ComponentError> {
        StorageNode::read(self, query).await
    }
}

#[async_trait]
impl AsyncStorage for StorageNode {
    async fn delete(&self, query: Query) -> Result<(), ComponentError> {
        StorageNode::delete(self, query).await
    }
}
