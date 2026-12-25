use async_trait::async_trait;

use crate::components::ComponentError;
use crate::storage::{SharedStorage, StorageError};
use crate::{Path, Sample, SampleTree, Timestamp, Value};

pub trait Receiver {
    fn accept(&self, tree: &SampleTree, path: &Path) -> Result<(), StorageError>;

    fn accept_root_tree(&self, tree: &SampleTree) -> Result<(), StorageError> {
        self.accept(tree, &Path::empty())
    }

    fn accept_value(
        &self,
        value: Value,
        path: &Path,
        timestamp: Option<Timestamp>,
    ) -> Result<(), StorageError> {
        self.accept_sample(Sample::new(value, timestamp), path)
    }

    fn accept_sample(&self, sample: Sample, path: &Path) -> Result<(), StorageError> {
        self.accept_samples(vec![sample], path)
    }

    fn accept_samples(&self, samples: Vec<Sample>, path: &Path) -> Result<(), StorageError> {
        self.accept(&SampleTree::new(samples, Default::default()), path)
    }
}

#[async_trait]
pub trait AsyncReceiver: Send + Sync {
    async fn accept(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError>;

    async fn accept_root_tree(&self, tree: SampleTree) -> Result<(), ComponentError> {
        self.accept(tree, Path::empty()).await
    }

    async fn accept_value(
        &self,
        value: Value,
        path: Path,
        timestamp: Option<Timestamp>,
    ) -> Result<(), ComponentError> {
        self.accept_sample(Sample::new(value, timestamp), path)
            .await
    }

    async fn accept_sample(&self, sample: Sample, path: Path) -> Result<(), ComponentError> {
        self.accept_samples(vec![sample], path).await
    }

    async fn accept_samples(&self, samples: Vec<Sample>, path: Path) -> Result<(), ComponentError> {
        self.accept(SampleTree::new(samples, Default::default()), path)
            .await
    }
}

#[async_trait]
impl<const HISTORY: bool> AsyncReceiver for SharedStorage<HISTORY> {
    async fn accept(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        Receiver::accept(self, &tree, &path)?;
        Ok(())
    }
}
