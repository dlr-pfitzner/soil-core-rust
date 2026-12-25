use std::collections::BTreeMap;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;

use crate::adapters::StoragePeer;
use crate::components::{
    AsyncDistributor, AsyncProvider, AsyncReceiver, AsyncRequester, ComponentError, ComponentRoles,
    CompositeComponent, ObservableStorage, SubscriptionUpdate,
};
use crate::storage::{MemoryStorage, Query};
use crate::transport::BinaryTcpConnection;
use crate::{Path, Sample, SampleTree, Timestamp, Value};

struct Collector {
    sender: mpsc::UnboundedSender<SubscriptionUpdate>,
}

#[async_trait]
impl AsyncReceiver for Collector {
    async fn accept(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        self.sender
            .send(SubscriptionUpdate { tree, path })
            .map_err(|_| ComponentError::Closed)
    }
}

fn collector() -> (Arc<Collector>, mpsc::UnboundedReceiver<SubscriptionUpdate>) {
    let (sender, receiver) = mpsc::unbounded_channel();
    (Arc::new(Collector { sender }), receiver)
}

fn memory() -> Arc<ObservableStorage> {
    Arc::new(ObservableStorage::new(Arc::new(MemoryStorage::new())))
}

fn storage_roles(storage: &Arc<ObservableStorage>) -> ComponentRoles {
    ComponentRoles {
        storage: Some(storage.clone()),
        observable: Some(storage.clone()),
        ..ComponentRoles::new()
    }
}

fn composite_roles(composite: &Arc<CompositeComponent>) -> ComponentRoles {
    ComponentRoles {
        receiver: Some(composite.clone()),
        provider: Some(composite.clone()),
        storage: Some(composite.clone()),
        observable: Some(composite.clone()),
        ..ComponentRoles::new()
    }
}

fn value_tree(value: i64) -> SampleTree {
    SampleTree::of_value(
        Value::Integer(value),
        Some(Timestamp::from_unix_micros(value)),
    )
}

fn number(tree: &SampleTree) -> Option<i64> {
    match tree.samples.first().map(|sample| &sample.value) {
        Some(Value::Integer(value)) => Some(*value),
        _ => None,
    }
}

async fn pair(
    client_roles: ComponentRoles,
    server_roles: ComponentRoles,
) -> (StoragePeer, StoragePeer) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    let (client_stream, server_stream) =
        tokio::join!(TcpStream::connect(address), listener.accept());
    let client_stream = client_stream.unwrap();
    let (server_stream, _) = server_stream.unwrap();
    let client = StoragePeer::new(
        client_roles,
        Box::new(BinaryTcpConnection::new(client_stream)),
        Duration::from_secs(5),
        Duration::from_millis(50),
    )
    .unwrap();
    let server = StoragePeer::new(
        server_roles,
        Box::new(BinaryTcpConnection::new(server_stream)),
        Duration::from_secs(5),
        Duration::from_millis(50),
    )
    .unwrap();
    (client, server)
}

async fn shutdown(client: &StoragePeer, server: &StoragePeer) {
    let (client_result, server_result) = tokio::join!(client.shutdown(), server.shutdown());
    client_result.unwrap();
    server_result.unwrap();
    assert!(!client.is_open());
    assert!(!server.is_open());
    assert!(!client.remote().is_open());
    assert!(!server.remote().is_open());
}

#[tokio::test]
async fn storage_subscriptions_and_split_responses_work_in_both_directions() {
    let client_storage = memory();
    let server_storage = memory();
    let (client, server) = pair(
        storage_roles(&client_storage),
        storage_roles(&server_storage),
    )
    .await;
    let client_remote = client.remote();
    let server_remote = server.remote();
    let first_path = Path::from(["first"]);
    let second_path = Path::from(["second"]);

    client_remote
        .accept(value_tree(1), first_path.clone())
        .await
        .unwrap();
    assert_eq!(
        number(&client_remote.read(Query::new(first_path)).await.unwrap()),
        Some(1)
    );
    server_remote
        .accept(value_tree(2), second_path.clone())
        .await
        .unwrap();
    assert_eq!(
        number(&server_remote.read(Query::new(second_path)).await.unwrap()),
        Some(2)
    );

    let samples = (0..6000)
        .map(|value| {
            Sample::new(
                Value::Integer(value),
                Some(Timestamp::from_unix_micros(value)),
            )
        })
        .collect();
    server_storage
        .accept(
            SampleTree::new(samples, BTreeMap::new()),
            Path::from(["large"]),
        )
        .await
        .unwrap();
    let large = client_remote
        .read(Query::new(Path::from(["large"])))
        .await
        .unwrap();
    assert_eq!(large.total_samples(), 6000);

    let (collector, mut updates) = collector();
    client_remote.set_receiver(Some(collector));
    let subscribed = Path::from(["subscribed"]);
    client_remote
        .include(subscribed.clone(), None)
        .await
        .unwrap();
    client_remote
        .read(Query::new(subscribed.clone()))
        .await
        .unwrap();
    server_storage
        .accept(value_tree(3), subscribed.clone())
        .await
        .unwrap();
    let update = tokio::time::timeout(Duration::from_secs(2), updates.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(update.path, subscribed);
    assert_eq!(number(&update.tree), Some(3));

    shutdown(&client, &server).await;
}

#[tokio::test]
async fn composite_can_be_hosted_with_routing_and_subscriptions() {
    let composite = Arc::new(CompositeComponent::new());
    let mounted = memory();
    composite
        .mount(Path::from(["root", "a"]), storage_roles(&mounted), true)
        .unwrap();
    let client_storage = memory();
    let (client, server) = pair(storage_roles(&client_storage), composite_roles(&composite)).await;
    let remote = client.remote();
    let path = Path::from(["root", "a", "x"]);

    remote.accept(value_tree(1), path.clone()).await.unwrap();
    assert_eq!(
        number(&remote.read(Query::new(path.clone())).await.unwrap()),
        Some(1)
    );

    let (collector, mut updates) = collector();
    remote.set_receiver(Some(collector));
    remote
        .include(Path::from(["root", "a"]), None)
        .await
        .unwrap();
    remote.read(Query::new(path.clone())).await.unwrap();
    remote.accept(value_tree(2), path.clone()).await.unwrap();
    let update = tokio::time::timeout(Duration::from_secs(2), updates.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(update.path, path);
    assert_eq!(number(&update.tree), Some(2));

    remote.delete(Query::new(path.clone())).await.unwrap();
    assert_eq!(number(&remote.read(Query::new(path)).await.unwrap()), None);
    shutdown(&client, &server).await;
}

#[derive(Default)]
struct RequestReceiver {
    provider: StdMutex<Option<Arc<dyn AsyncProvider>>>,
    receiver: StdMutex<Option<Arc<dyn AsyncReceiver>>>,
}

impl RequestReceiver {
    fn provider(&self) -> Option<Arc<dyn AsyncProvider>> {
        self.provider
            .lock()
            .expect("provider lock poisoned")
            .clone()
    }

    fn receiver(&self) -> Option<Arc<dyn AsyncReceiver>> {
        self.receiver
            .lock()
            .expect("receiver lock poisoned")
            .clone()
    }
}

impl AsyncRequester for RequestReceiver {
    fn set_provider(&self, provider: Option<Arc<dyn AsyncProvider>>) -> Result<(), ComponentError> {
        *self.provider.lock().expect("provider lock poisoned") = provider;
        Ok(())
    }

    fn provider(&self) -> Option<Arc<dyn AsyncProvider>> {
        RequestReceiver::provider(self)
    }
}

#[async_trait]
impl AsyncDistributor for RequestReceiver {
    fn set_receiver(&self, receiver: Option<Arc<dyn AsyncReceiver>>) -> Result<(), ComponentError> {
        *self.receiver.lock().expect("receiver lock poisoned") = receiver;
        Ok(())
    }

    fn receiver(&self) -> Option<Arc<dyn AsyncReceiver>> {
        RequestReceiver::receiver(self)
    }

    async fn distribute(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        let Some(receiver) = self.receiver() else {
            return Ok(());
        };
        receiver.accept(tree, path).await
    }
}

#[async_trait]
impl AsyncReceiver for RequestReceiver {
    async fn accept(&self, _tree: SampleTree, _path: Path) -> Result<(), ComponentError> {
        let provider = self.provider().expect("request provider missing");
        let result = provider.read(Query::new(Path::from(["x"]))).await?;
        self.distribute(result, Path::from(["resp"])).await
    }
}

#[tokio::test]
async fn nested_remote_read_during_accept_does_not_deadlock() {
    let composite = Arc::new(CompositeComponent::new());
    let requester = Arc::new(RequestReceiver::default());
    composite
        .mount(
            Path::from(["root", "device"]),
            ComponentRoles {
                receiver: Some(requester.clone()),
                distributor: Some(requester.clone()),
                requester: Some(requester.clone()),
                ..ComponentRoles::new()
            },
            false,
        )
        .unwrap();
    let client_storage = memory();
    client_storage
        .accept(value_tree(7), Path::from(["root", "device", "x"]))
        .await
        .unwrap();
    let (client, server) = pair(storage_roles(&client_storage), composite_roles(&composite)).await;
    composite
        .set_provider(Some(Arc::new(server.remote())))
        .unwrap();
    let remote = client.remote();
    let (collector, mut updates) = collector();
    remote.set_receiver(Some(collector));
    let response_path = Path::from(["root", "device", "resp"]);
    remote.include(response_path.clone(), None).await.unwrap();
    remote.read(Query::new(Path::empty())).await.unwrap();
    remote
        .accept(value_tree(0), Path::from(["root", "device", "ask"]))
        .await
        .unwrap();
    let update = tokio::time::timeout(Duration::from_secs(2), updates.recv())
        .await
        .expect("nested remote read deadlocked")
        .unwrap();
    assert_eq!(update.path, response_path);
    assert_eq!(number(&update.tree), Some(7));
    shutdown(&client, &server).await;
}
