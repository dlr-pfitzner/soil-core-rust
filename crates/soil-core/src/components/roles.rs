use std::sync::Arc;

use async_trait::async_trait;

use crate::components::{AsyncProvider, AsyncReceiver, ComponentError};
use crate::subscriptions::contained_tree;
use crate::{Path, SampleTree};

#[async_trait]
pub trait AsyncDistributor: Send + Sync {
    fn set_receiver(&self, receiver: Option<Arc<dyn AsyncReceiver>>) -> Result<(), ComponentError>;

    fn receiver(&self) -> Option<Arc<dyn AsyncReceiver>>;

    async fn distribute(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError>;
}

pub trait AsyncRequester: Send + Sync {
    fn set_provider(&self, provider: Option<Arc<dyn AsyncProvider>>) -> Result<(), ComponentError>;

    fn provider(&self) -> Option<Arc<dyn AsyncProvider>>;
}

pub trait AsyncSubscriber: Send + Sync {
    fn set_observable(
        &self,
        observable: Option<Arc<dyn AsyncObservable>>,
    ) -> Result<(), ComponentError>;

    fn observable(&self) -> Option<Arc<dyn AsyncObservable>>;
}

#[async_trait]
pub trait AsyncObservable: AsyncDistributor {
    async fn include(&self, path: Path, depth: Option<u64>) -> Result<(), ComponentError>;

    async fn exclude(&self, path: Path, depth: Option<u64>) -> Result<(), ComponentError>;

    async fn delete_rules(&self, path: Path, depth: Option<u64>) -> Result<(), ComponentError>;

    fn is_subscribed(&self, path: &Path) -> bool;

    fn reduce(&self, tree: &SampleTree, path: &Path) -> Option<SampleTree>;
}

pub(crate) async fn distribute_filtered<O>(
    observable: &O,
    tree: SampleTree,
    path: Path,
) -> Result<(), ComponentError>
where
    O: AsyncObservable + ?Sized,
{
    let Some(receiver) = observable.receiver() else {
        return Ok(());
    };
    let Some(reduced) = observable.reduce(&tree, &path) else {
        return Ok(());
    };
    let (subpath, subtree) = contained_tree(reduced);
    let mut update_path = path;
    for component in subpath.iter() {
        update_path.push(component);
    }
    receiver.accept(subtree, update_path).await
}
