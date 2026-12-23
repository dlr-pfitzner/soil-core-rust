use std::collections::BTreeMap;
use std::sync::{Arc, Mutex as StdMutex, Weak};
use std::time::Duration;

use async_trait::async_trait;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Barrier, Notify};

use super::{
    AsyncDistributor, AsyncObservable, AsyncProvider, AsyncReceiver, AsyncRequester, AsyncStorage,
    AsyncSubscriber, ComponentError, ComponentRoles, CompositeComponent, ObservableStorage,
    ProviderNode, ReceiverNode, StorageNode,
};
use crate::adapters::{HostedObservableStorage, RemoteObservableStorage};
use crate::storage::{MemoryStorage, Query, read_node};
use crate::transport::BinaryTcpConnection;
use crate::{Path, SampleTree, Timestamp, Value};

#[derive(Default)]
struct Recorder {
    accepted: StdMutex<Vec<(SampleTree, Path)>>,
    notify: Notify,
}

impl Recorder {
    fn accepted(&self) -> Vec<(SampleTree, Path)> {
        self.accepted
            .lock()
            .expect("recorder lock poisoned")
            .clone()
    }

    fn len(&self) -> usize {
        self.accepted.lock().expect("recorder lock poisoned").len()
    }

    async fn wait_for_len(&self, expected: usize) {
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let notified = self.notify.notified();
                if self.len() >= expected {
                    break;
                }
                notified.await;
            }
        })
        .await
        .expect("timed out waiting for received data");
    }
}

#[async_trait]
impl AsyncReceiver for Recorder {
    async fn accept(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        self.accepted
            .lock()
            .expect("recorder lock poisoned")
            .push((tree, path));
        self.notify.notify_one();
        Ok(())
    }
}

#[derive(Default)]
struct Source {
    receiver: StdMutex<Option<Arc<dyn AsyncReceiver>>>,
}

impl Source {
    fn receiver(&self) -> Option<Arc<dyn AsyncReceiver>> {
        self.receiver.lock().expect("source lock poisoned").clone()
    }

    async fn send(&self, tree: SampleTree, path: Path) {
        self.receiver()
            .expect("missing prefix receiver")
            .accept(tree, path)
            .await
            .unwrap();
    }
}

#[async_trait]
impl AsyncDistributor for Source {
    fn set_receiver(&self, receiver: Option<Arc<dyn AsyncReceiver>>) -> Result<(), ComponentError> {
        *self.receiver.lock().expect("source lock poisoned") = receiver;
        Ok(())
    }

    fn receiver(&self) -> Option<Arc<dyn AsyncReceiver>> {
        Source::receiver(self)
    }

    async fn distribute(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        let Some(receiver) = self.receiver() else {
            return Ok(());
        };
        receiver.accept(tree, path).await
    }
}

struct FixedProvider {
    data: SampleTree,
    calls: StdMutex<Vec<(Path, Option<u64>)>>,
}

impl FixedProvider {
    fn new(data: SampleTree) -> Self {
        Self {
            data,
            calls: StdMutex::new(Vec::new()),
        }
    }

    fn calls(&self) -> Vec<(Path, Option<u64>)> {
        self.calls.lock().expect("provider lock poisoned").clone()
    }
}

#[async_trait]
impl AsyncProvider for FixedProvider {
    async fn read(&self, query: Query) -> Result<SampleTree, ComponentError> {
        self.calls
            .lock()
            .expect("provider lock poisoned")
            .push((query.path.clone(), query.depth));
        Ok(self
            .data
            .existing_node(&query.path)
            .map(|node| read_node(node, &query, query.depth))
            .unwrap_or_else(SampleTree::empty))
    }
}

#[derive(Default)]
struct Asker {
    provider: StdMutex<Option<Arc<dyn AsyncProvider>>>,
}

impl Asker {
    fn provider(&self) -> Option<Arc<dyn AsyncProvider>> {
        self.provider.lock().expect("asker lock poisoned").clone()
    }
}

impl AsyncRequester for Asker {
    fn set_provider(&self, provider: Option<Arc<dyn AsyncProvider>>) -> Result<(), ComponentError> {
        *self.provider.lock().expect("asker lock poisoned") = provider;
        Ok(())
    }

    fn provider(&self) -> Option<Arc<dyn AsyncProvider>> {
        Asker::provider(self)
    }
}

#[derive(Default)]
struct Watcher {
    observable: StdMutex<Option<Arc<dyn AsyncObservable>>>,
    received: Recorder,
}

impl Watcher {
    fn observable(&self) -> Option<Arc<dyn AsyncObservable>> {
        self.observable
            .lock()
            .expect("watcher lock poisoned")
            .clone()
    }

    fn received(&self) -> Vec<(SampleTree, Path)> {
        self.received.accepted()
    }
}

impl AsyncSubscriber for Watcher {
    fn set_observable(
        &self,
        observable: Option<Arc<dyn AsyncObservable>>,
    ) -> Result<(), ComponentError> {
        *self.observable.lock().expect("watcher lock poisoned") = observable;
        Ok(())
    }

    fn observable(&self) -> Option<Arc<dyn AsyncObservable>> {
        Watcher::observable(self)
    }
}

#[async_trait]
impl AsyncReceiver for Watcher {
    async fn accept(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        self.received.accept(tree, path).await
    }
}

fn value_tree(value: Value) -> SampleTree {
    SampleTree::of_value(value, Some(Timestamp::from_unix_micros(1)))
}

fn int_tree(value: i64) -> SampleTree {
    value_tree(Value::Integer(value))
}

fn tree(entries: &[(&str, i64)]) -> SampleTree {
    SampleTree::new(
        Vec::new(),
        entries
            .iter()
            .map(|(name, value)| ((*name).to_owned(), int_tree(*value)))
            .collect(),
    )
}

fn value_at(tree: &SampleTree, path: &[&str]) -> Option<Value> {
    tree.existing_node(&Path::new(path.iter().copied()))?
        .samples
        .first()
        .map(|sample| sample.value.clone())
}

fn number(tree: &SampleTree, path: &[&str]) -> Option<i64> {
    match value_at(tree, path) {
        Some(Value::Integer(value)) => Some(value),
        _ => None,
    }
}

fn memory_observable() -> Arc<ObservableStorage> {
    Arc::new(ObservableStorage::new(Arc::new(MemoryStorage::new())))
}

fn observable_roles(storage: &Arc<ObservableStorage>) -> ComponentRoles {
    ComponentRoles {
        storage: Some(storage.clone()),
        observable: Some(storage.clone()),
        ..ComponentRoles::new()
    }
}

fn receiver_roles(receiver: &Arc<Recorder>) -> ComponentRoles {
    ComponentRoles {
        receiver: Some(receiver.clone()),
        ..ComponentRoles::new()
    }
}

fn provider_roles(provider: &Arc<FixedProvider>) -> ComponentRoles {
    ComponentRoles {
        provider: Some(provider.clone()),
        ..ComponentRoles::new()
    }
}

fn watcher_roles(watcher: &Arc<Watcher>) -> ComponentRoles {
    ComponentRoles {
        receiver: Some(watcher.clone()),
        subscriber: Some(watcher.clone()),
        ..ComponentRoles::new()
    }
}

#[tokio::test]
async fn rejects_invalid_mounts() {
    let composite = CompositeComponent::new();
    let recorder = Arc::new(Recorder::default());
    composite
        .mount(Path::from(["root", "a"]), receiver_roles(&recorder), true)
        .unwrap();
    assert!(
        composite
            .mount(Path::empty(), receiver_roles(&recorder), true)
            .is_err()
    );
    assert!(
        composite
            .mount(Path::from(["root", "a"]), receiver_roles(&recorder), true)
            .is_err()
    );
    assert!(
        composite
            .mount(Path::from(["root"]), receiver_roles(&recorder), true)
            .is_err()
    );
    assert!(
        composite
            .mount(
                Path::from(["root", "a", "b"]),
                receiver_roles(&recorder),
                true
            )
            .is_err()
    );
    assert!(
        composite
            .mount(Path::from(["x"]), ComponentRoles::new(), true)
            .is_err()
    );
    composite
        .mount(Path::from(["root", "b"]), receiver_roles(&recorder), true)
        .unwrap();
    assert_eq!(
        composite.paths(),
        vec![Path::from(["root", "a"]), Path::from(["root", "b"])]
    );
}

#[tokio::test]
async fn unmount_removes_handles() {
    let composite = CompositeComponent::new();
    let source = Arc::new(Source::default());
    composite
        .mount(
            Path::from(["a"]),
            ComponentRoles {
                distributor: Some(source.clone()),
                ..ComponentRoles::new()
            },
            true,
        )
        .unwrap();
    assert!(source.receiver().is_some());
    assert!(
        composite
            .unmount(&Path::from(["a"]))
            .await
            .unwrap()
            .is_some()
    );
    assert!(source.receiver().is_none());
    assert!(
        composite
            .unmount(&Path::from(["a"]))
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn accept_inside_mount_strips_prefix() {
    let composite = CompositeComponent::new();
    let a = Arc::new(Recorder::default());
    let b = Arc::new(Recorder::default());
    composite
        .mount(Path::from(["root", "a"]), receiver_roles(&a), true)
        .unwrap();
    composite
        .mount(Path::from(["root", "b"]), receiver_roles(&b), true)
        .unwrap();
    let update = tree(&[("x", 1)]);
    composite
        .accept(update.clone(), Path::from(["root", "a", "sub"]))
        .await
        .unwrap();
    let accepted = a.accepted();
    assert_eq!(accepted.len(), 1);
    assert_eq!(accepted[0].0, update);
    assert_eq!(accepted[0].1, Path::from(["sub"]));
    assert_eq!(b.len(), 0);
}

#[tokio::test]
async fn accept_above_mounts_splits_tree_and_drops_unmounted_data() {
    let composite = CompositeComponent::new();
    let a = Arc::new(Recorder::default());
    let b = Arc::new(Recorder::default());
    composite
        .mount(Path::from(["root", "a"]), receiver_roles(&a), true)
        .unwrap();
    composite
        .mount(Path::from(["root", "b"]), receiver_roles(&b), true)
        .unwrap();
    let update = SampleTree::new(
        Vec::new(),
        BTreeMap::from([
            ("a".to_owned(), tree(&[("x", 1)])),
            ("b".to_owned(), tree(&[("y", 2)])),
            ("other".to_owned(), tree(&[("z", 3)])),
        ]),
    );
    composite
        .accept(update, Path::from(["root"]))
        .await
        .unwrap();
    let accepted_a = a.accepted();
    let accepted_b = b.accepted();
    assert_eq!(accepted_a[0].1, Path::empty());
    assert_eq!(number(&accepted_a[0].0, &["x"]), Some(1));
    assert_eq!(number(&accepted_b[0].0, &["y"]), Some(2));
    composite
        .accept(tree(&[("q", 1)]), Path::from(["unmounted"]))
        .await
        .unwrap();
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
}

#[tokio::test]
async fn accept_missing_subtree_is_not_forwarded() {
    let composite = CompositeComponent::new();
    let a = Arc::new(Recorder::default());
    composite
        .mount(Path::from(["a"]), receiver_roles(&a), true)
        .unwrap();
    composite
        .accept(
            SampleTree::new(
                Vec::new(),
                BTreeMap::from([("b".to_owned(), tree(&[("x", 1)]))]),
            ),
            Path::empty(),
        )
        .await
        .unwrap();
    assert_eq!(a.len(), 0);
}

#[tokio::test]
async fn read_inside_mount_strips_prefix() {
    let composite = CompositeComponent::new();
    let provider = Arc::new(FixedProvider::new(tree(&[("x", 5)])));
    composite
        .mount(Path::from(["root", "a"]), provider_roles(&provider), true)
        .unwrap();
    let result = composite
        .read(Query::new(Path::from(["root", "a", "x"])))
        .await
        .unwrap();
    assert_eq!(provider.calls(), vec![(Path::from(["x"]), None)]);
    assert_eq!(number(&result, &[]), Some(5));
}

#[tokio::test]
async fn read_above_mounts_merges_with_depth() {
    let composite = CompositeComponent::new();
    let a = Arc::new(FixedProvider::new(tree(&[("x", 1)])));
    let b = Arc::new(FixedProvider::new(tree(&[("y", 2)])));
    composite
        .mount(Path::from(["root", "a"]), provider_roles(&a), true)
        .unwrap();
    composite
        .mount(Path::from(["root", "b"]), provider_roles(&b), true)
        .unwrap();
    let full = composite
        .read(Query::new(Path::from(["root"])))
        .await
        .unwrap();
    assert_eq!(number(&full, &["a", "x"]), Some(1));
    assert_eq!(number(&full, &["b", "y"]), Some(2));
    let limited = composite
        .read(Query::new(Path::from(["root"])).with_depth(Some(1)))
        .await
        .unwrap();
    assert_eq!(a.calls().last(), Some(&(Path::empty(), Some(0))));
    assert_eq!(number(&limited, &["a", "x"]), None);
    let calls = a.calls().len();
    let empty = composite
        .read(Query::new(Path::from(["root"])).with_depth(Some(0)))
        .await
        .unwrap();
    assert_eq!(a.calls().len(), calls);
    assert!(empty.children.is_empty());
}

#[tokio::test]
async fn read_without_match_is_empty() {
    let composite = CompositeComponent::new();
    let provider = Arc::new(FixedProvider::new(tree(&[("x", 1)])));
    composite
        .mount(Path::from(["a"]), provider_roles(&provider), true)
        .unwrap();
    let result = composite.read(Query::new(Path::from(["b"]))).await.unwrap();
    assert!(result.children.is_empty());
}

#[tokio::test]
async fn storage_roundtrip_and_delete() {
    let composite = CompositeComponent::new();
    let first = memory_observable();
    let second = memory_observable();
    composite
        .mount(Path::from(["root", "s1"]), observable_roles(&first), true)
        .unwrap();
    composite
        .mount(Path::from(["root", "s2"]), observable_roles(&second), true)
        .unwrap();
    composite
        .accept(
            SampleTree::new(
                Vec::new(),
                BTreeMap::from([
                    ("s1".to_owned(), tree(&[("x", 1)])),
                    ("s2".to_owned(), tree(&[("x", 2)])),
                ]),
            ),
            Path::from(["root"]),
        )
        .await
        .unwrap();
    assert_eq!(
        number(
            &first.read(Query::new(Path::empty())).await.unwrap(),
            &["x"]
        ),
        Some(1)
    );
    assert_eq!(
        number(
            &composite
                .read(Query::new(Path::from(["root", "s2"])))
                .await
                .unwrap(),
            &["x"]
        ),
        Some(2)
    );
    composite
        .delete(Query::new(Path::from(["root", "s1", "x"])))
        .await
        .unwrap();
    assert_eq!(
        number(
            &first.read(Query::new(Path::empty())).await.unwrap(),
            &["x"]
        ),
        None
    );
    composite
        .delete(Query::new(Path::from(["root"])))
        .await
        .unwrap();
    assert_eq!(
        number(
            &second.read(Query::new(Path::empty())).await.unwrap(),
            &["x"]
        ),
        None
    );
}

#[tokio::test]
async fn distribute_adds_prefix_and_filters() {
    let composite = CompositeComponent::new();
    let peer = Arc::new(Recorder::default());
    composite.set_receiver(Some(peer.clone())).unwrap();
    let source = Arc::new(Source::default());
    composite
        .mount(
            Path::from(["root", "a"]),
            ComponentRoles {
                distributor: Some(source.clone()),
                ..ComponentRoles::new()
            },
            true,
        )
        .unwrap();
    source.send(tree(&[("x", 1)]), Path::from(["p"])).await;
    assert_eq!(peer.len(), 0);
    composite
        .include(Path::from(["root", "a"]), None)
        .await
        .unwrap();
    source.send(tree(&[("x", 1)]), Path::from(["p"])).await;
    let accepted = peer.accepted();
    assert_eq!(accepted.len(), 1);
    let mut full = SampleTree::empty();
    full.merge_at_path(&accepted[0].0, &accepted[0].1);
    assert_eq!(number(&full, &["root", "a", "p", "x"]), Some(1));
}

#[tokio::test]
async fn rules_are_forwarded_to_observable_children() {
    let composite = CompositeComponent::new();
    let a = memory_observable();
    let b = memory_observable();
    let peer = Arc::new(Recorder::default());
    composite.set_receiver(Some(peer.clone())).unwrap();
    composite
        .mount(Path::from(["root", "a"]), observable_roles(&a), true)
        .unwrap();
    composite
        .mount(Path::from(["root", "b"]), observable_roles(&b), true)
        .unwrap();
    composite.include(Path::from(["root"]), None).await.unwrap();
    assert!(a.is_subscribed(&Path::from(["x"])));
    assert!(b.is_subscribed(&Path::from(["x"])));
    composite
        .exclude(Path::from(["root", "b"]), None)
        .await
        .unwrap();
    assert!(a.is_subscribed(&Path::from(["x"])));
    assert!(!b.is_subscribed(&Path::from(["x"])));
    composite
        .accept(tree(&[("x", 1)]), Path::from(["root", "a"]))
        .await
        .unwrap();
    composite
        .accept(tree(&[("x", 1)]), Path::from(["root", "b"]))
        .await
        .unwrap();
    let accepted = peer.accepted();
    assert_eq!(accepted.len(), 1);
    assert_eq!(accepted[0].1[..2], Path::from(["root", "a"])[..]);
    let mut full = SampleTree::empty();
    full.merge_at_path(&accepted[0].0, &accepted[0].1);
    assert_eq!(number(&full, &["root", "a", "x"]), Some(1));
}

#[tokio::test]
async fn shallow_rule_does_not_reach_deeper_mounts() {
    let composite = CompositeComponent::new();
    let a = memory_observable();
    composite
        .mount(Path::from(["root", "a"]), observable_roles(&a), true)
        .unwrap();
    composite
        .include(Path::from(["root"]), Some(0))
        .await
        .unwrap();
    assert!(!a.is_subscribed(&Path::empty()));
    composite
        .include(Path::from(["root"]), Some(1))
        .await
        .unwrap();
    assert!(a.is_subscribed(&Path::empty()));
    assert!(!a.is_subscribed(&Path::from(["x"])));
    composite
        .delete_rules(Path::from(["root"]), None)
        .await
        .unwrap();
    assert!(!a.is_subscribed(&Path::empty()));
}

#[tokio::test]
async fn requests_are_prefixed() {
    let composite = CompositeComponent::new();
    let asker = Arc::new(Asker::default());
    composite
        .mount(
            Path::from(["root", "c"]),
            ComponentRoles {
                requester: Some(asker.clone()),
                ..ComponentRoles::new()
            },
            true,
        )
        .unwrap();
    let provider = asker.provider().expect("missing prefix provider");
    assert!(provider.read(Query::new(Path::from(["x"]))).await.is_err());
    let peer = Arc::new(FixedProvider::new(SampleTree::new(
        Vec::new(),
        BTreeMap::from([(
            "root".to_owned(),
            SampleTree::new(
                Vec::new(),
                BTreeMap::from([("c".to_owned(), tree(&[("x", 7)]))]),
            ),
        )]),
    )));
    composite.set_provider(Some(peer.clone())).unwrap();
    let result = provider.read(Query::new(Path::from(["x"]))).await.unwrap();
    assert_eq!(peer.calls(), vec![(Path::from(["root", "c", "x"]), None)]);
    assert_eq!(number(&result, &[]), Some(7));
}

#[tokio::test]
async fn subscriptions_are_prefixed_and_unmount_deletes_rules() {
    let composite = CompositeComponent::new();
    let watcher = Arc::new(Watcher::default());
    composite
        .mount(Path::from(["root", "w"]), watcher_roles(&watcher), true)
        .unwrap();
    let observable = watcher.observable().expect("missing prefix observable");
    assert!(observable.include(Path::empty(), None).await.is_err());
    let peer = memory_observable();
    composite.set_observable(Some(peer.clone())).unwrap();
    observable
        .include(Path::from(["temp"]), None)
        .await
        .unwrap();
    assert!(peer.is_subscribed(&Path::from(["root", "w", "temp", "x"])));
    assert!(!peer.is_subscribed(&Path::from(["root", "w", "other"])));
    assert!(!peer.is_subscribed(&Path::from(["temp"])));
    let sink = Arc::new(Recorder::default());
    observable.set_receiver(Some(sink.clone())).unwrap();
    composite
        .accept(tree(&[("temp", 1)]), Path::from(["root", "w"]))
        .await
        .unwrap();
    let received = watcher.received();
    assert_eq!(received.len(), 1);
    assert_eq!(received[0].1, Path::empty());
    assert_eq!(sink.len(), 1);
    composite.unmount(&Path::from(["root", "w"])).await.unwrap();
    assert!(!peer.is_subscribed(&Path::from(["root", "w", "temp", "x"])));
    assert!(watcher.observable().is_none());
}

#[tokio::test]
async fn no_duplicate_when_receiver_is_component() {
    let composite = CompositeComponent::new();
    let watcher = Arc::new(Watcher::default());
    composite
        .mount(Path::from(["w"]), watcher_roles(&watcher), true)
        .unwrap();
    let observable = watcher.observable().expect("missing prefix observable");
    composite.set_observable(Some(memory_observable())).unwrap();
    observable.set_receiver(Some(watcher.clone())).unwrap();
    observable.include(Path::empty(), None).await.unwrap();
    composite
        .accept(tree(&[("x", 1)]), Path::from(["w"]))
        .await
        .unwrap();
    assert_eq!(watcher.received().len(), 1);
}

#[tokio::test]
async fn unfiltered_component_always_sends() {
    let composite = CompositeComponent::new();
    let peer = Arc::new(Recorder::default());
    composite.set_receiver(Some(peer.clone())).unwrap();
    let filtered = Arc::new(Source::default());
    let unfiltered = Arc::new(Source::default());
    composite
        .mount(
            Path::from(["f"]),
            ComponentRoles {
                distributor: Some(filtered.clone()),
                ..ComponentRoles::new()
            },
            true,
        )
        .unwrap();
    composite
        .mount(
            Path::from(["u"]),
            ComponentRoles {
                distributor: Some(unfiltered.clone()),
                ..ComponentRoles::new()
            },
            false,
        )
        .unwrap();
    filtered.send(tree(&[("x", 1)]), Path::from(["p"])).await;
    unfiltered.send(tree(&[("x", 1)]), Path::from(["p"])).await;
    let paths: Vec<_> = peer.accepted().into_iter().map(|(_, path)| path).collect();
    assert_eq!(paths, vec![Path::from(["u", "p"])]);
}

#[tokio::test]
async fn unfiltered_without_receiver_is_dropped() {
    let composite = CompositeComponent::new();
    let source = Arc::new(Source::default());
    composite
        .mount(
            Path::from(["u"]),
            ComponentRoles {
                distributor: Some(source.clone()),
                ..ComponentRoles::new()
            },
            false,
        )
        .unwrap();
    source.send(tree(&[("x", 1)]), Path::empty()).await;
}

#[tokio::test]
async fn rules_are_replayed_below_mount() {
    let composite = CompositeComponent::new();
    let a = Arc::new(Watcher::default());
    let b = Arc::new(Watcher::default());
    composite
        .mount(Path::from(["root", "a"]), watcher_roles(&a), true)
        .unwrap();
    composite
        .mount(Path::from(["root", "b"]), watcher_roles(&b), true)
        .unwrap();
    composite.set_observable(Some(memory_observable())).unwrap();
    let a_observable = a.observable().expect("missing prefix observable");
    let b_observable = b.observable().expect("missing prefix observable");
    a_observable
        .include(Path::from(["cmd"]), None)
        .await
        .unwrap();
    a_observable
        .include(Path::from(["tmp"]), None)
        .await
        .unwrap();
    a_observable
        .delete_rules(Path::from(["tmp"]), None)
        .await
        .unwrap();
    b_observable
        .include(Path::from(["cmd"]), Some(0))
        .await
        .unwrap();
    let fresh = memory_observable();
    composite.set_observable(Some(fresh.clone())).unwrap();
    assert!(!fresh.is_subscribed(&Path::from(["root", "a", "cmd"])));
    composite.resubscribe().await.unwrap();
    assert!(fresh.is_subscribed(&Path::from(["root", "a", "cmd", "x"])));
    assert!(!fresh.is_subscribed(&Path::from(["root", "a", "tmp"])));
    assert!(fresh.is_subscribed(&Path::from(["root", "b", "cmd"])));
    assert!(!fresh.is_subscribed(&Path::from(["root", "b", "cmd", "x"])));
    composite.resubscribe().await.unwrap();
    assert!(fresh.is_subscribed(&Path::from(["root", "a", "cmd"])));
}

#[tokio::test]
async fn resubscribe_requires_observable() {
    assert!(CompositeComponent::new().resubscribe().await.is_err());
}

#[tokio::test]
async fn node_views_prefix_accept_read_and_delete() {
    let storage = Arc::new(MemoryStorage::new());
    let node = StorageNode::new(storage.clone(), Path::from(["root"]));
    node.accept(tree(&[("x", 1)]), Path::from(["sub"]))
        .await
        .unwrap();
    let result = node
        .read(Query::new(Path::from(["sub", "x"])))
        .await
        .unwrap();
    assert_eq!(number(&result, &[]), Some(1));
    assert_eq!(
        number(
            &storage
                .read(Query::new(Path::from(["root", "sub", "x"])))
                .await
                .unwrap(),
            &[]
        ),
        Some(1)
    );
    node.child("sub")
        .delete(Query::new(Path::from(["x"])))
        .await
        .unwrap();
    assert_eq!(
        number(
            &storage
                .read(Query::new(Path::from(["root", "sub", "x"])))
                .await
                .unwrap(),
            &[]
        ),
        None
    );
    let receiver = ReceiverNode::new(storage.clone(), Path::from(["other"]));
    receiver
        .child("child")
        .accept(int_tree(2), Path::empty())
        .await
        .unwrap();
    let provider = ProviderNode::new(storage.clone(), Path::from(["other", "child"]));
    assert_eq!(
        number(
            &provider.read(Query::new(Path::empty())).await.unwrap(),
            &[]
        ),
        Some(2)
    );
}

struct Device {
    self_weak: Weak<Device>,
    observable: StdMutex<Option<Arc<dyn AsyncObservable>>>,
    receiver: StdMutex<Option<Arc<dyn AsyncReceiver>>>,
    commands: StdMutex<Vec<(Path, Value)>>,
}

impl Device {
    fn new() -> Arc<Self> {
        Arc::new_cyclic(|weak| Self {
            self_weak: weak.clone(),
            observable: StdMutex::new(None),
            receiver: StdMutex::new(None),
            commands: StdMutex::new(Vec::new()),
        })
    }

    fn observable(&self) -> Option<Arc<dyn AsyncObservable>> {
        self.observable
            .lock()
            .expect("device lock poisoned")
            .clone()
    }

    fn receiver(&self) -> Option<Arc<dyn AsyncReceiver>> {
        self.receiver.lock().expect("device lock poisoned").clone()
    }

    fn commands(&self) -> Vec<(Path, Value)> {
        self.commands.lock().expect("device lock poisoned").clone()
    }

    async fn telemetry(&self, value: Value) {
        self.distribute(value_tree(value), Path::from(["tm"]))
            .await
            .unwrap();
    }
}

#[async_trait]
impl AsyncReceiver for Device {
    async fn accept(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        if path.len() == 2 && path[0] == "cmd" {
            if let Some(sample) = tree.samples.first() {
                self.commands
                    .lock()
                    .expect("device lock poisoned")
                    .push((path.clone(), sample.value.clone()));
            }
            return self
                .distribute(
                    value_tree(Value::String("done".to_owned())),
                    Path::from(["resp", path[1].as_str()]),
                )
                .await;
        }
        Ok(())
    }
}

#[async_trait]
impl AsyncDistributor for Device {
    fn set_receiver(&self, receiver: Option<Arc<dyn AsyncReceiver>>) -> Result<(), ComponentError> {
        *self.receiver.lock().expect("device lock poisoned") = receiver;
        Ok(())
    }

    fn receiver(&self) -> Option<Arc<dyn AsyncReceiver>> {
        Device::receiver(self)
    }

    async fn distribute(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        let Some(receiver) = self.receiver() else {
            return Ok(());
        };
        receiver.accept(tree, path).await
    }
}

impl AsyncSubscriber for Device {
    fn set_observable(
        &self,
        observable: Option<Arc<dyn AsyncObservable>>,
    ) -> Result<(), ComponentError> {
        *self.observable.lock().expect("device lock poisoned") = observable.clone();
        if let Some(observable) = observable {
            let device = self.self_weak.upgrade().expect("device is dropped");
            observable.set_receiver(Some(device))?;
        }
        Ok(())
    }

    fn observable(&self) -> Option<Arc<dyn AsyncObservable>> {
        Device::observable(self)
    }
}

struct WeakCompositeReceiver {
    composite: Weak<CompositeComponent>,
}

#[async_trait]
impl AsyncReceiver for WeakCompositeReceiver {
    async fn accept(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        let Some(composite) = self.composite.upgrade() else {
            return Ok(());
        };
        composite.accept(tree, path).await
    }
}

struct TmTc {
    composite: Arc<CompositeComponent>,
    a: Arc<Device>,
    b: Arc<Device>,
    incoming: Arc<ObservableStorage>,
    outgoing: Arc<Recorder>,
}

impl TmTc {
    async fn new() -> Self {
        let composite = Arc::new(CompositeComponent::new());
        let a = Device::new();
        let b = Device::new();
        composite
            .mount(Path::from(["root", "A"]), device_roles(&a), false)
            .unwrap();
        composite
            .mount(Path::from(["root", "B"]), device_roles(&b), true)
            .unwrap();
        let incoming = memory_observable();
        let outgoing = Arc::new(Recorder::default());
        composite.set_observable(Some(incoming.clone())).unwrap();
        composite.set_provider(Some(incoming.clone())).unwrap();
        composite.set_receiver(Some(outgoing.clone())).unwrap();
        incoming
            .set_receiver(Some(Arc::new(WeakCompositeReceiver {
                composite: Arc::downgrade(&composite),
            })))
            .unwrap();
        Self {
            composite,
            a,
            b,
            incoming,
            outgoing,
        }
    }

    async fn command(&self, device: &str, id: &str, value: i64) {
        self.incoming
            .accept(int_tree(value), Path::from(["root", device, "cmd", id]))
            .await
            .unwrap();
    }

    fn sent_value(&self, path: &[&str]) -> Option<Value> {
        for (tree, base) in self.outgoing.accepted() {
            let mut full = SampleTree::empty();
            full.merge_at_path(&tree, &base);
            if let Some(value) = value_at(&full, path) {
                return Some(value);
            }
        }
        None
    }
}

fn device_roles(device: &Arc<Device>) -> ComponentRoles {
    ComponentRoles {
        receiver: Some(device.clone()),
        distributor: Some(device.clone()),
        subscriber: Some(device.clone()),
        ..ComponentRoles::new()
    }
}

#[tokio::test]
async fn tmtc_commands_reach_only_their_device() {
    let setup = TmTc::new().await;
    setup
        .a
        .observable()
        .unwrap()
        .include(Path::from(["cmd"]), None)
        .await
        .unwrap();
    setup
        .b
        .observable()
        .unwrap()
        .include(Path::from(["cmd"]), None)
        .await
        .unwrap();
    setup.command("A", "1", 10).await;
    setup.command("B", "7", 20).await;
    assert_eq!(
        setup.a.commands(),
        vec![(Path::from(["cmd", "1"]), Value::Integer(10))]
    );
    assert_eq!(
        setup.b.commands(),
        vec![(Path::from(["cmd", "7"]), Value::Integer(20))]
    );
}

#[tokio::test]
async fn tmtc_commands_outside_the_subscription_are_not_delivered() {
    let setup = TmTc::new().await;
    setup
        .a
        .observable()
        .unwrap()
        .include(Path::from(["cmd"]), None)
        .await
        .unwrap();
    setup
        .incoming
        .accept(int_tree(1), Path::from(["root", "A", "other"]))
        .await
        .unwrap();
    assert!(setup.a.commands().is_empty());
}

#[tokio::test]
async fn tmtc_responses_and_telemetry_reach_the_controller() {
    let setup = TmTc::new().await;
    setup
        .a
        .observable()
        .unwrap()
        .include(Path::from(["cmd"]), None)
        .await
        .unwrap();
    setup.command("A", "1", 10).await;
    setup.a.telemetry(Value::Double(21.5)).await;
    assert_eq!(
        setup.sent_value(&["root", "A", "resp", "1"]),
        Some(Value::String("done".to_owned()))
    );
    assert_eq!(
        setup.sent_value(&["root", "A", "tm"]),
        Some(Value::Double(21.5))
    );
}

#[tokio::test]
async fn tmtc_filtered_device_sends_only_subscribed_telemetry() {
    let setup = TmTc::new().await;
    setup.b.telemetry(Value::Double(1.0)).await;
    assert_eq!(setup.sent_value(&["root", "B", "tm"]), None);
    setup
        .composite
        .include(Path::from(["root", "B", "tm"]), None)
        .await
        .unwrap();
    setup.b.telemetry(Value::Double(2.0)).await;
    assert_eq!(
        setup.sent_value(&["root", "B", "tm"]),
        Some(Value::Double(2.0))
    );
    assert!(
        !setup
            .composite
            .is_subscribed(&Path::from(["root", "A", "tm"]))
    );
}

#[tokio::test]
async fn tmtc_commands_recover_after_resubscribe() {
    let setup = TmTc::new().await;
    setup
        .a
        .observable()
        .unwrap()
        .include(Path::from(["cmd"]), None)
        .await
        .unwrap();
    setup
        .incoming
        .delete_rules(Path::empty(), None)
        .await
        .unwrap();
    setup.command("A", "1", 10).await;
    assert!(setup.a.commands().is_empty());
    setup.composite.resubscribe().await.unwrap();
    setup.command("A", "2", 11).await;
    assert_eq!(
        setup.a.commands(),
        vec![(Path::from(["cmd", "2"]), Value::Integer(11))]
    );
}

#[tokio::test]
async fn remote_observable_storage_connects_all_composition_roles() {
    let server_storage = memory_observable();
    server_storage
        .accept(int_tree(7), Path::from(["root", "c", "x"]))
        .await
        .unwrap();
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    let hosted_storage = server_storage.clone();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        HostedObservableStorage::new(hosted_storage, Box::new(BinaryTcpConnection::new(stream)))
            .run()
            .await
    });
    let stream = TcpStream::connect(address).await.unwrap();
    let remote = Arc::new(RemoteObservableStorage::new(
        Box::new(BinaryTcpConnection::new(stream)),
        Duration::from_secs(2),
        Duration::from_millis(50),
    ));
    let composite = Arc::new(CompositeComponent::new());
    let source = Arc::new(Source::default());
    let asker = Arc::new(Asker::default());
    let watcher = Arc::new(Watcher::default());
    composite
        .mount(
            Path::from(["root", "a"]),
            ComponentRoles {
                distributor: Some(source.clone()),
                ..ComponentRoles::new()
            },
            false,
        )
        .unwrap();
    composite
        .mount(
            Path::from(["root", "c"]),
            ComponentRoles {
                requester: Some(asker.clone()),
                ..ComponentRoles::new()
            },
            true,
        )
        .unwrap();
    composite
        .mount(Path::from(["root", "w"]), watcher_roles(&watcher), true)
        .unwrap();
    composite.set_receiver(Some(remote.clone())).unwrap();
    composite.set_provider(Some(remote.clone())).unwrap();
    composite.set_observable(Some(remote.clone())).unwrap();
    remote.set_receiver(Some(Arc::new(WeakCompositeReceiver {
        composite: Arc::downgrade(&composite),
    })));

    source.send(tree(&[("x", 1)]), Path::from(["p"])).await;
    let written = remote
        .read(Query::new(Path::from(["root", "a", "p", "x"])))
        .await
        .unwrap();
    assert_eq!(number(&written, &[]), Some(1));
    let requested = asker
        .provider()
        .unwrap()
        .read(Query::new(Path::from(["x"])))
        .await
        .unwrap();
    assert_eq!(number(&requested, &[]), Some(7));

    let observable = watcher.observable().unwrap();
    let sink = Arc::new(Recorder::default());
    observable.set_receiver(Some(sink.clone())).unwrap();
    observable
        .include(Path::from(["temp"]), None)
        .await
        .unwrap();
    remote.read(Query::new(Path::empty())).await.unwrap();
    server_storage
        .accept(int_tree(9), Path::from(["root", "w", "temp"]))
        .await
        .unwrap();
    sink.wait_for_len(1).await;
    let accepted = sink.accepted();
    assert_eq!(accepted[0].1, Path::from(["temp"]));
    assert_eq!(number(&accepted[0].0, &[]), Some(9));
    assert_eq!(watcher.received().len(), 1);

    composite.set_receiver(None).unwrap();
    composite.set_provider(None).unwrap();
    composite.set_observable(None).unwrap();
    drop(remote);
    tokio::time::timeout(Duration::from_secs(2), server)
        .await
        .expect("hosted storage did not stop")
        .unwrap()
        .unwrap();
}

struct BarrierComponent {
    barrier: Arc<Barrier>,
    tree: SampleTree,
    calls: StdMutex<usize>,
    receiver: StdMutex<Option<Arc<dyn AsyncReceiver>>>,
}

impl BarrierComponent {
    fn new(barrier: Arc<Barrier>, tree: SampleTree) -> Self {
        Self {
            barrier,
            tree,
            calls: StdMutex::new(0),
            receiver: StdMutex::new(None),
        }
    }

    fn record_call(&self) {
        *self.calls.lock().expect("barrier calls lock poisoned") += 1;
    }

    fn calls(&self) -> usize {
        *self.calls.lock().expect("barrier calls lock poisoned")
    }

    fn receiver(&self) -> Option<Arc<dyn AsyncReceiver>> {
        self.receiver
            .lock()
            .expect("barrier receiver lock poisoned")
            .clone()
    }
}

#[async_trait]
impl AsyncReceiver for BarrierComponent {
    async fn accept(&self, _tree: SampleTree, _path: Path) -> Result<(), ComponentError> {
        self.barrier.wait().await;
        self.record_call();
        Ok(())
    }
}

#[async_trait]
impl AsyncProvider for BarrierComponent {
    async fn read(&self, _query: Query) -> Result<SampleTree, ComponentError> {
        self.barrier.wait().await;
        self.record_call();
        Ok(self.tree.clone())
    }
}

#[async_trait]
impl AsyncStorage for BarrierComponent {
    async fn delete(&self, _query: Query) -> Result<(), ComponentError> {
        self.barrier.wait().await;
        self.record_call();
        Ok(())
    }
}

#[async_trait]
impl AsyncDistributor for BarrierComponent {
    fn set_receiver(&self, receiver: Option<Arc<dyn AsyncReceiver>>) -> Result<(), ComponentError> {
        *self
            .receiver
            .lock()
            .expect("barrier receiver lock poisoned") = receiver;
        Ok(())
    }

    fn receiver(&self) -> Option<Arc<dyn AsyncReceiver>> {
        BarrierComponent::receiver(self)
    }

    async fn distribute(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        let Some(receiver) = self.receiver() else {
            return Ok(());
        };
        receiver.accept(tree, path).await
    }
}

#[async_trait]
impl AsyncObservable for BarrierComponent {
    async fn include(&self, _path: Path, _depth: Option<u64>) -> Result<(), ComponentError> {
        self.barrier.wait().await;
        self.record_call();
        Ok(())
    }

    async fn exclude(&self, _path: Path, _depth: Option<u64>) -> Result<(), ComponentError> {
        self.barrier.wait().await;
        self.record_call();
        Ok(())
    }

    async fn delete_rules(&self, _path: Path, _depth: Option<u64>) -> Result<(), ComponentError> {
        self.barrier.wait().await;
        self.record_call();
        Ok(())
    }

    fn is_subscribed(&self, _path: &Path) -> bool {
        false
    }

    fn reduce(&self, _tree: &SampleTree, _path: &Path) -> Option<SampleTree> {
        None
    }
}

fn barrier_roles(component: &Arc<BarrierComponent>) -> ComponentRoles {
    ComponentRoles {
        receiver: Some(component.clone()),
        provider: Some(component.clone()),
        storage: Some(component.clone()),
        observable: Some(component.clone()),
        ..ComponentRoles::new()
    }
}

fn barrier_pair() -> (
    CompositeComponent,
    Arc<BarrierComponent>,
    Arc<BarrierComponent>,
) {
    let composite = CompositeComponent::new();
    let barrier = Arc::new(Barrier::new(2));
    let a = Arc::new(BarrierComponent::new(barrier.clone(), int_tree(1)));
    let b = Arc::new(BarrierComponent::new(barrier, int_tree(2)));
    composite
        .mount(Path::from(["root", "a"]), barrier_roles(&a), true)
        .unwrap();
    composite
        .mount(Path::from(["root", "b"]), barrier_roles(&b), true)
        .unwrap();
    (composite, a, b)
}

#[tokio::test]
async fn accept_fanout_polls_mounts_concurrently() {
    let (composite, a, b) = barrier_pair();
    let update = SampleTree::new(
        Vec::new(),
        BTreeMap::from([("a".to_owned(), int_tree(1)), ("b".to_owned(), int_tree(2))]),
    );
    tokio::time::timeout(
        Duration::from_secs(2),
        composite.accept(update, Path::from(["root"])),
    )
    .await
    .expect("accept fan-out was sequential")
    .unwrap();
    assert_eq!(a.calls(), 1);
    assert_eq!(b.calls(), 1);
}

#[tokio::test]
async fn read_fanout_polls_mounts_concurrently_and_merges_in_order() {
    let (composite, a, b) = barrier_pair();
    let result = tokio::time::timeout(
        Duration::from_secs(2),
        composite.read(Query::new(Path::from(["root"]))),
    )
    .await
    .expect("read fan-out was sequential")
    .unwrap();
    assert_eq!(number(&result, &["a"]), Some(1));
    assert_eq!(number(&result, &["b"]), Some(2));
    assert_eq!(a.calls(), 1);
    assert_eq!(b.calls(), 1);
}

#[tokio::test]
async fn delete_fanout_polls_mounts_concurrently() {
    let (composite, a, b) = barrier_pair();
    tokio::time::timeout(
        Duration::from_secs(2),
        composite.delete(Query::new(Path::from(["root"]))),
    )
    .await
    .expect("delete fan-out was sequential")
    .unwrap();
    assert_eq!(a.calls(), 1);
    assert_eq!(b.calls(), 1);
}

#[tokio::test]
async fn rule_forwarding_polls_mounts_concurrently() {
    let (composite, a, b) = barrier_pair();
    tokio::time::timeout(
        Duration::from_secs(2),
        composite.include(Path::from(["root"]), None),
    )
    .await
    .expect("rule forwarding was sequential")
    .unwrap();
    assert_eq!(a.calls(), 1);
    assert_eq!(b.calls(), 1);
}
