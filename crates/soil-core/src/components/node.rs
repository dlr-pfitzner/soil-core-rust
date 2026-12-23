use std::sync::Arc;

use async_trait::async_trait;

use crate::components::path::join;
use crate::components::{AsyncProvider, AsyncReceiver, AsyncStorage, ComponentError};
use crate::storage::Query;
use crate::{Path, SampleTree};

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
