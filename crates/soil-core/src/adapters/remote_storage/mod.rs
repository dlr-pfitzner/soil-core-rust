mod pipelined;
mod receiver;
mod sequential;

#[cfg(test)]
mod response_tests;
#[cfg(test)]
mod tests;

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;

use crate::components::{AsyncProvider, AsyncReceiver, AsyncStorage, ComponentError};
use crate::messaging::{MessageConnection, SplittableMessageConnection};
use crate::storage::Query;
use crate::{Message, Path, SampleTree};
use pipelined::PipelinedStorage;
use sequential::SequentialStorage;

#[derive(Clone)]
pub struct RemoteStorage {
    inner: Inner,
}

#[derive(Clone)]
enum Inner {
    Sequential(Arc<SequentialStorage>),
    Pipelined(PipelinedStorage),
}

impl RemoteStorage {
    pub fn new(
        connection: Box<dyn MessageConnection>,
        request_timeout: Duration,
        idle_timeout: Duration,
    ) -> Self {
        Self {
            inner: Inner::Sequential(Arc::new(SequentialStorage::new(
                connection,
                request_timeout,
                idle_timeout,
            ))),
        }
    }

    pub fn pipelined(
        connection: Box<dyn SplittableMessageConnection>,
        request_timeout: Duration,
        idle_timeout: Duration,
    ) -> Self {
        Self {
            inner: Inner::Pipelined(PipelinedStorage::new(
                connection,
                request_timeout,
                idle_timeout,
            )),
        }
    }

    pub fn pipelined_with_limits(
        connection: Box<dyn SplittableMessageConnection>,
        request_timeout: Duration,
        idle_timeout: Duration,
        max_in_flight: usize,
    ) -> Self {
        Self {
            inner: Inner::Pipelined(PipelinedStorage::with_limits(
                connection,
                request_timeout,
                idle_timeout,
                max_in_flight,
            )),
        }
    }

    pub(crate) fn pipelined_with_updates(
        connection: Box<dyn SplittableMessageConnection>,
        request_timeout: Duration,
        idle_timeout: Duration,
        max_in_flight: usize,
        updates: Arc<dyn AsyncReceiver>,
    ) -> Self {
        Self {
            inner: Inner::Pipelined(PipelinedStorage::with_limits_and_updates(
                connection,
                request_timeout,
                idle_timeout,
                max_in_flight,
                Some(updates),
            )),
        }
    }

    pub(crate) async fn send_message(&self, message: Message) -> Result<(), ComponentError> {
        match &self.inner {
            Inner::Sequential(storage) => storage.send(message).await,
            Inner::Pipelined(storage) => storage.send(message).await,
        }
    }

    pub async fn accept(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        match &self.inner {
            Inner::Sequential(storage) => storage.accept(tree, path).await,
            Inner::Pipelined(storage) => storage.accept(tree, path).await,
        }
    }

    pub async fn read(&self, query: Query) -> Result<SampleTree, ComponentError> {
        match &self.inner {
            Inner::Sequential(storage) => storage.read(query).await,
            Inner::Pipelined(storage) => storage.read(query).await,
        }
    }

    pub async fn delete(&self, query: Query) -> Result<(), ComponentError> {
        match &self.inner {
            Inner::Sequential(storage) => storage.delete(query).await,
            Inner::Pipelined(storage) => storage.delete(query).await,
        }
    }
}

#[async_trait]
impl AsyncReceiver for RemoteStorage {
    async fn accept(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        RemoteStorage::accept(self, tree, path).await
    }
}

#[async_trait]
impl AsyncProvider for RemoteStorage {
    async fn read(&self, query: Query) -> Result<SampleTree, ComponentError> {
        RemoteStorage::read(self, query).await
    }
}

#[async_trait]
impl AsyncStorage for RemoteStorage {
    async fn delete(&self, query: Query) -> Result<(), ComponentError> {
        RemoteStorage::delete(self, query).await
    }
}
