use async_trait::async_trait;

use crate::Path;
use crate::components::{AsyncProvider, AsyncReceiver, ComponentError, Provider, Receiver};
use crate::data::{SampleTreeConvertible, Timestamp, ValueConvertible};
use crate::storage::{Query, StorageError};

pub trait ReceiverConvertibleExt: Receiver {
    fn accept_convertible<T: ValueConvertible>(
        &self,
        value: T,
        path: &Path,
        timestamp: Option<Timestamp>,
    ) -> Result<(), StorageError> {
        self.accept_value(value.to_value()?, path, timestamp)
    }

    fn accept_tree_convertible<T: SampleTreeConvertible>(
        &self,
        value: T,
        path: &Path,
        timestamp: Option<Timestamp>,
    ) -> Result<(), StorageError> {
        let tree = value.to_tree()?;
        let tree = timestamp
            .map(|timestamp| tree.with_timestamp(timestamp))
            .unwrap_or(tree);
        self.accept(&tree, path)
    }
}

impl<R: Receiver + ?Sized> ReceiverConvertibleExt for R {}

pub trait ProviderConvertibleExt: Provider {
    fn samples_as<T: ValueConvertible>(
        &self,
        query: &Query,
    ) -> Result<Vec<(T, Option<Timestamp>)>, StorageError> {
        Ok(self
            .samples(query)?
            .iter()
            .filter_map(|sample| {
                T::from_value(&sample.value).map(|value| (value, sample.timestamp))
            })
            .collect())
    }

    fn current_value_as<T: ValueConvertible>(
        &self,
        path: &Path,
    ) -> Result<Option<T>, StorageError> {
        Ok(self
            .current_value(path)?
            .and_then(|value| T::from_value(&value)))
    }

    fn current_tree_as<T: SampleTreeConvertible>(
        &self,
        path: &Path,
        depth: Option<u64>,
    ) -> Result<Option<T>, StorageError> {
        Ok(T::from_tree(&self.current_tree(path, depth)?))
    }
}

impl<P: Provider + ?Sized> ProviderConvertibleExt for P {}

#[async_trait]
pub trait AsyncReceiverConvertibleExt: AsyncReceiver {
    async fn accept_convertible<T>(
        &self,
        value: T,
        path: Path,
        timestamp: Option<Timestamp>,
    ) -> Result<(), ComponentError>
    where
        T: ValueConvertible + Send + Sync;

    async fn accept_tree_convertible<T>(
        &self,
        value: T,
        path: Path,
        timestamp: Option<Timestamp>,
    ) -> Result<(), ComponentError>
    where
        T: SampleTreeConvertible + Send + Sync;
}

#[async_trait]
impl<R: AsyncReceiver + ?Sized> AsyncReceiverConvertibleExt for R {
    async fn accept_convertible<T>(
        &self,
        value: T,
        path: Path,
        timestamp: Option<Timestamp>,
    ) -> Result<(), ComponentError>
    where
        T: ValueConvertible + Send + Sync,
    {
        self.accept_value(value.to_value()?, path, timestamp).await
    }

    async fn accept_tree_convertible<T>(
        &self,
        value: T,
        path: Path,
        timestamp: Option<Timestamp>,
    ) -> Result<(), ComponentError>
    where
        T: SampleTreeConvertible + Send + Sync,
    {
        let tree = value.to_tree()?;
        let tree = timestamp
            .map(|timestamp| tree.with_timestamp(timestamp))
            .unwrap_or(tree);
        self.accept(tree, path).await
    }
}

#[async_trait]
pub trait AsyncProviderConvertibleExt: AsyncProvider {
    async fn samples_as<T>(
        &self,
        query: Query,
    ) -> Result<Vec<(T, Option<Timestamp>)>, ComponentError>
    where
        T: ValueConvertible + Send + Sync;

    async fn current_value_as<T>(&self, path: Path) -> Result<Option<T>, ComponentError>
    where
        T: ValueConvertible + Send + Sync;

    async fn current_tree_as<T>(
        &self,
        path: Path,
        depth: Option<u64>,
    ) -> Result<Option<T>, ComponentError>
    where
        T: SampleTreeConvertible + Send + Sync;
}

#[async_trait]
impl<P: AsyncProvider + ?Sized> AsyncProviderConvertibleExt for P {
    async fn samples_as<T>(
        &self,
        query: Query,
    ) -> Result<Vec<(T, Option<Timestamp>)>, ComponentError>
    where
        T: ValueConvertible + Send + Sync,
    {
        Ok(self
            .samples(query)
            .await?
            .iter()
            .filter_map(|sample| {
                T::from_value(&sample.value).map(|value| (value, sample.timestamp))
            })
            .collect())
    }

    async fn current_value_as<T>(&self, path: Path) -> Result<Option<T>, ComponentError>
    where
        T: ValueConvertible + Send + Sync,
    {
        Ok(self
            .current_value(path)
            .await?
            .and_then(|value| T::from_value(&value)))
    }

    async fn current_tree_as<T>(
        &self,
        path: Path,
        depth: Option<u64>,
    ) -> Result<Option<T>, ComponentError>
    where
        T: SampleTreeConvertible + Send + Sync,
    {
        Ok(T::from_tree(&self.current_tree(path, depth).await?))
    }
}
