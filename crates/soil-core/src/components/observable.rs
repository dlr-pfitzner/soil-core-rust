use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, Weak};

use async_trait::async_trait;
use tokio::sync::{Notify, mpsc};

use crate::components::{AsyncProvider, AsyncReceiver, AsyncStorage, ComponentError};
use crate::storage::Query;
use crate::subscriptions::{SubscriptionTree, contained_tree};
use crate::{Path, SampleTree};

pub const DEFAULT_SUBSCRIPTION_QUEUE_SIZE: usize = 64;

#[derive(Clone, Debug, PartialEq)]
pub struct SubscriptionUpdate {
    pub tree: SampleTree,
    pub path: Path,
}

struct Subscriber {
    rules: SubscriptionTree,
    sender: mpsc::Sender<SubscriptionUpdate>,
    closed: Arc<AtomicBool>,
    notify: Arc<Notify>,
}

pub struct ObservableStorage {
    storage: Arc<dyn AsyncStorage>,
    subscribers: StdMutex<HashMap<u64, Subscriber>>,
    next_id: AtomicU64,
}

pub struct SubscriberHandle {
    id: u64,
    storage: Weak<ObservableStorage>,
    closed: Arc<AtomicBool>,
    notify: Arc<Notify>,
}

impl ObservableStorage {
    pub fn new(storage: Arc<dyn AsyncStorage>) -> Self {
        Self {
            storage,
            subscribers: StdMutex::new(HashMap::new()),
            next_id: AtomicU64::new(1),
        }
    }

    pub fn subscribe(
        self: &Arc<Self>,
        queue_size: usize,
    ) -> (SubscriberHandle, mpsc::Receiver<SubscriptionUpdate>) {
        assert!(queue_size > 0, "queue_size must be greater than zero");
        let (sender, receiver) = mpsc::channel(queue_size);
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let closed = Arc::new(AtomicBool::new(false));
        let notify = Arc::new(Notify::new());
        self.subscribers
            .lock()
            .expect("subscription lock poisoned")
            .insert(
                id,
                Subscriber {
                    rules: SubscriptionTree::new(),
                    sender,
                    closed: closed.clone(),
                    notify: notify.clone(),
                },
            );
        (
            SubscriberHandle {
                id,
                storage: Arc::downgrade(self),
                closed,
                notify,
            },
            receiver,
        )
    }

    pub async fn accept(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        if tree.total_samples() == 0 {
            return Ok(());
        }
        let update = if self
            .subscribers
            .lock()
            .expect("subscription lock poisoned")
            .is_empty()
        {
            None
        } else {
            Some((tree.clone(), path.clone()))
        };
        self.storage.accept(tree, path).await?;
        if let Some((tree, path)) = update {
            self.publish(&tree, &path);
        }
        Ok(())
    }

    pub async fn read(&self, query: Query) -> Result<SampleTree, ComponentError> {
        self.storage.read(query).await
    }

    pub async fn delete(&self, query: Query) -> Result<(), ComponentError> {
        self.storage.delete(query).await
    }

    fn publish(&self, tree: &SampleTree, path: &Path) {
        let mut subscribers = self.subscribers.lock().expect("subscription lock poisoned");
        let mut removed = Vec::new();
        for (id, subscriber) in subscribers.iter_mut() {
            let Some(reduced) = subscriber.rules.reduce(tree, path) else {
                continue;
            };
            let (subpath, subtree) = contained_tree(reduced);
            let mut update_path = path.clone();
            for component in subpath.iter() {
                update_path.push(component);
            }
            let update = SubscriptionUpdate {
                tree: subtree,
                path: update_path,
            };
            if subscriber.sender.try_send(update).is_err() {
                subscriber.closed.store(true, Ordering::Release);
                subscriber.notify.notify_one();
                removed.push(*id);
            }
        }
        for id in removed {
            subscribers.remove(&id);
        }
    }
}

impl SubscriberHandle {
    pub fn include(&self, path: &Path, depth: Option<u64>) {
        self.with_subscriber(|subscriber| subscriber.rules.include(path, depth));
    }

    pub fn exclude(&self, path: &Path, depth: Option<u64>) {
        self.with_subscriber(|subscriber| subscriber.rules.exclude(path, depth));
    }

    pub fn delete_rules(&self, path: &Path, depth: Option<u64>) {
        self.with_subscriber(|subscriber| subscriber.rules.delete_rules(path, depth));
    }

    pub fn is_subscribed(&self, path: &Path) -> bool {
        self.with_subscriber(|subscriber| subscriber.rules.is_subscribed(path))
            .unwrap_or(false)
    }

    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    pub async fn closed(&self) {
        let notified = self.notify.notified();
        if self.is_closed() {
            return;
        }
        notified.await;
    }

    fn with_subscriber<R>(&self, perform: impl FnOnce(&mut Subscriber) -> R) -> Option<R> {
        let storage = self.storage.upgrade()?;
        let mut subscribers = storage
            .subscribers
            .lock()
            .expect("subscription lock poisoned");
        let subscriber = subscribers.get_mut(&self.id)?;
        Some(perform(subscriber))
    }
}

impl Drop for SubscriberHandle {
    fn drop(&mut self) {
        let Some(storage) = self.storage.upgrade() else {
            return;
        };
        if let Ok(mut subscribers) = storage.subscribers.lock() {
            subscribers.remove(&self.id);
        }
    }
}

#[async_trait]
impl AsyncReceiver for ObservableStorage {
    async fn accept(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        ObservableStorage::accept(self, tree, path).await
    }
}

#[async_trait]
impl AsyncProvider for ObservableStorage {
    async fn read(&self, query: Query) -> Result<SampleTree, ComponentError> {
        ObservableStorage::read(self, query).await
    }
}

#[async_trait]
impl AsyncStorage for ObservableStorage {
    async fn delete(&self, query: Query) -> Result<(), ComponentError> {
        ObservableStorage::delete(self, query).await
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::time::Duration;

    use super::ObservableStorage;
    use crate::components::AsyncProvider;
    use crate::storage::{MemoryStorage, Query};
    use crate::{Path, Sample, SampleTree, Timestamp, Value};

    fn value_tree(value: i64) -> SampleTree {
        SampleTree::of_value(
            Value::Integer(value),
            Some(Timestamp::from_unix_micros(value)),
        )
    }

    #[tokio::test]
    async fn subscribers_receive_only_matching_trimmed_updates() {
        let inner = Arc::new(MemoryStorage::new());
        let storage = Arc::new(ObservableStorage::new(inner.clone()));
        let (subscriber, mut updates) = storage.subscribe(8);
        subscriber.include(&Path::from(["a"]), Some(1));
        let mut tree = SampleTree::new(
            vec![Sample::new(
                Value::Integer(1),
                Some(Timestamp::from_unix_micros(1)),
            )],
            BTreeMap::from([
                ("b".to_owned(), value_tree(2)),
                (
                    "deep".to_owned(),
                    SampleTree::new(
                        Vec::new(),
                        BTreeMap::from([("c".to_owned(), value_tree(3))]),
                    ),
                ),
            ]),
        );
        tree.children.insert("other".to_owned(), value_tree(4));
        storage.accept(tree, Path::from(["a"])).await.unwrap();
        let update = tokio::time::timeout(Duration::from_secs(1), updates.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(update.path, Path::from(["a"]));
        assert_eq!(update.tree.total_samples(), 3);
        assert!(!update.tree.children.contains_key("deep"));
        assert!(update.tree.children.contains_key("other"));
        assert_eq!(
            inner
                .read(Query::new(Path::from(["a"])))
                .await
                .unwrap()
                .total_samples(),
            4
        );
    }

    #[tokio::test]
    async fn clients_have_independent_rules_and_echoes() {
        let storage = Arc::new(ObservableStorage::new(Arc::new(MemoryStorage::new())));
        let (first, mut first_updates) = storage.subscribe(8);
        let (second, mut second_updates) = storage.subscribe(8);
        first.include(&Path::from(["x"]), None);
        second.include(&Path::from(["y"]), None);
        storage
            .accept(value_tree(1), Path::from(["x"]))
            .await
            .unwrap();
        storage
            .accept(value_tree(2), Path::from(["y"]))
            .await
            .unwrap();
        assert_eq!(first_updates.recv().await.unwrap().path, Path::from(["x"]));
        assert_eq!(second_updates.recv().await.unwrap().path, Path::from(["y"]));
        assert!(first_updates.try_recv().is_err());
        assert!(second_updates.try_recv().is_err());
        first.delete_rules(&Path::from(["x"]), None);
        storage
            .accept(value_tree(3), Path::from(["x"]))
            .await
            .unwrap();
        assert!(first_updates.try_recv().is_err());
    }

    #[tokio::test]
    async fn deletion_does_not_create_an_update() {
        let storage = Arc::new(ObservableStorage::new(Arc::new(MemoryStorage::new())));
        let (subscriber, mut updates) = storage.subscribe(8);
        subscriber.include(&Path::empty(), None);
        storage
            .accept(value_tree(1), Path::from(["x"]))
            .await
            .unwrap();
        updates.recv().await.unwrap();
        storage.delete(Query::new(Path::from(["x"]))).await.unwrap();
        assert!(updates.try_recv().is_err());
    }

    #[tokio::test]
    async fn dropping_a_subscriber_closes_its_update_stream() {
        let storage = Arc::new(ObservableStorage::new(Arc::new(MemoryStorage::new())));
        let (subscriber, mut updates) = storage.subscribe(8);
        subscriber.include(&Path::empty(), None);
        drop(subscriber);
        storage
            .accept(value_tree(1), Path::from(["x"]))
            .await
            .unwrap();
        assert!(updates.recv().await.is_none());
    }

    #[tokio::test]
    async fn a_full_client_queue_does_not_block_other_clients() {
        let storage = Arc::new(ObservableStorage::new(Arc::new(MemoryStorage::new())));
        let (slow, _slow_updates) = storage.subscribe(1);
        let (fast, mut fast_updates) = storage.subscribe(8);
        slow.include(&Path::empty(), None);
        fast.include(&Path::empty(), None);
        storage
            .accept(value_tree(1), Path::from(["x"]))
            .await
            .unwrap();
        storage
            .accept(value_tree(2), Path::from(["x"]))
            .await
            .unwrap();
        assert!(slow.is_closed());
        tokio::time::timeout(Duration::from_secs(1), slow.closed())
            .await
            .unwrap();
        let update = tokio::time::timeout(Duration::from_secs(1), fast_updates.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(update.tree.samples[0].value, Value::Integer(1));
        assert_eq!(
            fast_updates.recv().await.unwrap().tree.samples[0].value,
            Value::Integer(2)
        );
    }
}
