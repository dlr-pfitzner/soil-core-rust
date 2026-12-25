use async_trait::async_trait;

use crate::components::ComponentError;
use crate::storage::{Query, SharedStorage, StorageError};
use crate::{Path, Sample, SampleTree, Timestamp, Value};

pub trait Provider {
    fn read(&self, query: &Query) -> Result<SampleTree, StorageError>;

    fn samples(&self, query: &Query) -> Result<Vec<Sample>, StorageError> {
        let mut query = query.clone();
        query.depth = Some(0);
        Ok(self.read(&query)?.samples)
    }

    fn tree_at_time(
        &self,
        path: &Path,
        before_or_at: Option<Timestamp>,
        depth: Option<u64>,
    ) -> Result<SampleTree, StorageError> {
        self.read(
            &Query::new(path.clone())
                .with_range(None, before_or_at)
                .with_depth(depth)
                .with_count(Some(1)),
        )
    }

    fn sample(
        &self,
        path: &Path,
        before_or_at: Option<Timestamp>,
    ) -> Result<Option<Sample>, StorageError> {
        Ok(self
            .read(
                &Query::new(path.clone())
                    .with_range(None, before_or_at)
                    .with_depth(Some(0))
                    .with_count(Some(1)),
            )?
            .samples
            .into_iter()
            .next())
    }

    fn current_sample(&self, path: &Path) -> Result<Option<Sample>, StorageError> {
        self.sample(path, None)
    }

    fn current_value(&self, path: &Path) -> Result<Option<Value>, StorageError> {
        Ok(self.current_sample(path)?.map(|sample| sample.value))
    }

    fn current_tree(&self, path: &Path, depth: Option<u64>) -> Result<SampleTree, StorageError> {
        self.read(
            &Query::new(path.clone())
                .with_depth(depth)
                .with_count(Some(1)),
        )
    }
}

#[async_trait]
pub trait AsyncProvider: Send + Sync {
    async fn read(&self, query: Query) -> Result<SampleTree, ComponentError>;

    async fn samples(&self, query: Query) -> Result<Vec<Sample>, ComponentError> {
        let mut query = query;
        query.depth = Some(0);
        Ok(self.read(query).await?.samples)
    }

    async fn tree_at_time(
        &self,
        path: Path,
        before_or_at: Option<Timestamp>,
        depth: Option<u64>,
    ) -> Result<SampleTree, ComponentError> {
        self.read(
            Query::new(path)
                .with_range(None, before_or_at)
                .with_depth(depth)
                .with_count(Some(1)),
        )
        .await
    }

    async fn sample(
        &self,
        path: Path,
        before_or_at: Option<Timestamp>,
    ) -> Result<Option<Sample>, ComponentError> {
        Ok(self
            .read(
                Query::new(path)
                    .with_range(None, before_or_at)
                    .with_depth(Some(0))
                    .with_count(Some(1)),
            )
            .await?
            .samples
            .into_iter()
            .next())
    }

    async fn current_sample(&self, path: Path) -> Result<Option<Sample>, ComponentError> {
        self.sample(path, None).await
    }

    async fn current_value(&self, path: Path) -> Result<Option<Value>, ComponentError> {
        Ok(self.current_sample(path).await?.map(|sample| sample.value))
    }

    async fn current_tree(
        &self,
        path: Path,
        depth: Option<u64>,
    ) -> Result<SampleTree, ComponentError> {
        self.read(Query::new(path).with_depth(depth).with_count(Some(1)))
            .await
    }
}

#[async_trait]
impl<const HISTORY: bool> AsyncProvider for SharedStorage<HISTORY> {
    async fn read(&self, query: Query) -> Result<SampleTree, ComponentError> {
        Ok(Provider::read(self, &query)?)
    }
}
