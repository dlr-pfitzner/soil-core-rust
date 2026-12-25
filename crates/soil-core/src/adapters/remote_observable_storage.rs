use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;

use crate::adapters::RemoteStorage;
use crate::components::roles::distribute_filtered;
use crate::components::{
    AsyncDistributor, AsyncObservable, AsyncProvider, AsyncReceiver, AsyncStorage, ComponentError,
};
use crate::messaging::SplittableMessageConnection;
use crate::storage::Query;
use crate::subscriptions::{SubscriptionTree, contained_tree};
use crate::{Message, MessageType, Path, SampleTree};

const DEFAULT_MAX_IN_FLIGHT: usize = 64;

#[derive(Clone)]
pub struct RemoteObservableStorage {
    storage: RemoteStorage,
    rules: Arc<StdMutex<SubscriptionTree>>,
    receiver: Arc<StdMutex<Option<Arc<dyn AsyncReceiver>>>>,
}

struct UpdateReceiver {
    rules: Arc<StdMutex<SubscriptionTree>>,
    receiver: Arc<StdMutex<Option<Arc<dyn AsyncReceiver>>>>,
}

impl RemoteObservableStorage {
    pub fn new(
        connection: Box<dyn SplittableMessageConnection>,
        request_timeout: Duration,
        idle_timeout: Duration,
    ) -> Self {
        Self::pipelined_with_limits(connection, request_timeout, idle_timeout, 1)
    }

    pub fn pipelined(
        connection: Box<dyn SplittableMessageConnection>,
        request_timeout: Duration,
        idle_timeout: Duration,
    ) -> Self {
        Self::pipelined_with_limits(
            connection,
            request_timeout,
            idle_timeout,
            DEFAULT_MAX_IN_FLIGHT,
        )
    }

    pub fn pipelined_with_limits(
        connection: Box<dyn SplittableMessageConnection>,
        request_timeout: Duration,
        idle_timeout: Duration,
        max_in_flight: usize,
    ) -> Self {
        let rules = Arc::new(StdMutex::new(SubscriptionTree::new()));
        let receiver = Arc::new(StdMutex::new(None));
        let updates = Arc::new(UpdateReceiver {
            rules: rules.clone(),
            receiver: receiver.clone(),
        });
        let storage = RemoteStorage::pipelined_with_updates(
            connection,
            request_timeout,
            idle_timeout,
            max_in_flight,
            updates,
        );
        Self {
            storage,
            rules,
            receiver,
        }
    }

    pub fn is_open(&self) -> bool {
        self.storage.is_open()
    }

    pub fn on_close<F>(&self, callback: F)
    where
        F: Fn() + Send + Sync + 'static,
    {
        self.storage.on_close(callback);
    }

    pub fn clear_on_close(&self) {
        self.storage.clear_on_close();
    }

    pub async fn close(&self) -> Result<(), ComponentError> {
        self.storage.close().await
    }

    pub fn set_receiver(&self, receiver: Option<Arc<dyn AsyncReceiver>>) {
        *self.receiver.lock().expect("receiver lock poisoned") = receiver;
    }

    pub async fn include(&self, path: Path, depth: Option<u64>) -> Result<(), ComponentError> {
        self.rules
            .lock()
            .expect("subscription lock poisoned")
            .include(&path, depth);
        self.send_subscription(MessageType::SubscriptionInclusion, path, depth)
            .await
    }

    pub async fn exclude(&self, path: Path, depth: Option<u64>) -> Result<(), ComponentError> {
        self.rules
            .lock()
            .expect("subscription lock poisoned")
            .exclude(&path, depth);
        self.send_subscription(MessageType::SubscriptionExclusion, path, depth)
            .await
    }

    pub async fn delete_rules(&self, path: Path, depth: Option<u64>) -> Result<(), ComponentError> {
        self.rules
            .lock()
            .expect("subscription lock poisoned")
            .delete_rules(&path, depth);
        self.send_subscription(MessageType::SubscriptionDeletion, path, depth)
            .await
    }

    pub fn is_subscribed(&self, path: &Path) -> bool {
        self.rules
            .lock()
            .expect("subscription lock poisoned")
            .is_subscribed(path)
    }

    pub fn reduce(&self, tree: &SampleTree, path: &Path) -> Option<SampleTree> {
        self.rules
            .lock()
            .expect("subscription lock poisoned")
            .reduce(tree, path)
    }

    pub async fn accept(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        self.storage.accept(tree, path).await
    }

    pub async fn read(&self, query: Query) -> Result<SampleTree, ComponentError> {
        self.storage.read(query).await
    }

    pub async fn delete(&self, query: Query) -> Result<(), ComponentError> {
        self.storage.delete(query).await
    }

    async fn send_subscription(
        &self,
        message_type: MessageType,
        path: Path,
        depth: Option<u64>,
    ) -> Result<(), ComponentError> {
        let mut message = Message::new(message_type, path);
        message.depth = depth;
        self.storage.send_message(message).await
    }
}

#[async_trait]
impl AsyncReceiver for UpdateReceiver {
    async fn accept(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        let receiver = {
            self.receiver
                .lock()
                .expect("receiver lock poisoned")
                .clone()
        };
        let Some(receiver) = receiver else {
            return Ok(());
        };
        let reduced = {
            self.rules
                .lock()
                .expect("subscription lock poisoned")
                .reduce(&tree, &path)
        };
        let Some(reduced) = reduced else {
            return Ok(());
        };
        let (subpath, subtree) = contained_tree(reduced);
        let mut update_path = path;
        for component in subpath.iter() {
            update_path.push(component);
        }
        receiver.accept(subtree, update_path).await
    }
}

#[async_trait]
impl AsyncReceiver for RemoteObservableStorage {
    async fn accept(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        RemoteObservableStorage::accept(self, tree, path).await
    }
}

#[async_trait]
impl AsyncProvider for RemoteObservableStorage {
    async fn read(&self, query: Query) -> Result<SampleTree, ComponentError> {
        RemoteObservableStorage::read(self, query).await
    }
}

#[async_trait]
impl AsyncStorage for RemoteObservableStorage {
    async fn delete(&self, query: Query) -> Result<(), ComponentError> {
        RemoteObservableStorage::delete(self, query).await
    }
}

#[async_trait]
impl AsyncDistributor for RemoteObservableStorage {
    fn set_receiver(&self, receiver: Option<Arc<dyn AsyncReceiver>>) -> Result<(), ComponentError> {
        RemoteObservableStorage::set_receiver(self, receiver);
        Ok(())
    }

    fn receiver(&self) -> Option<Arc<dyn AsyncReceiver>> {
        self.receiver
            .lock()
            .expect("receiver lock poisoned")
            .clone()
    }

    async fn distribute(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        distribute_filtered(self, tree, path).await
    }
}

#[async_trait]
impl AsyncObservable for RemoteObservableStorage {
    async fn include(&self, path: Path, depth: Option<u64>) -> Result<(), ComponentError> {
        RemoteObservableStorage::include(self, path, depth).await
    }

    async fn exclude(&self, path: Path, depth: Option<u64>) -> Result<(), ComponentError> {
        RemoteObservableStorage::exclude(self, path, depth).await
    }

    async fn delete_rules(&self, path: Path, depth: Option<u64>) -> Result<(), ComponentError> {
        RemoteObservableStorage::delete_rules(self, path, depth).await
    }

    fn is_subscribed(&self, path: &Path) -> bool {
        RemoteObservableStorage::is_subscribed(self, path)
    }

    fn reduce(&self, tree: &SampleTree, path: &Path) -> Option<SampleTree> {
        RemoteObservableStorage::reduce(self, tree, path)
    }
}
