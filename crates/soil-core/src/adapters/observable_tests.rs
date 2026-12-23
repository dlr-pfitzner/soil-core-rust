use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, mpsc};
use tokio::task::{JoinHandle, JoinSet};

use crate::adapters::{HostedObservableStorage, RemoteObservableStorage};
use crate::components::{AsyncReceiver, ComponentError, ObservableStorage, SubscriptionUpdate};
use crate::storage::{MemoryStorage, Query};
use crate::transport::{
    BinaryTcpConnection, MessageConnection, MessageReceiver, MessageSender,
    SplittableMessageConnection, TransportError,
};
use crate::{Message, MessageType, Path, Sample, SampleTree, Timestamp, Value};

struct Collector {
    sender: mpsc::Sender<SubscriptionUpdate>,
}

#[async_trait]
impl AsyncReceiver for Collector {
    async fn accept(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        self.sender
            .send(SubscriptionUpdate { tree, path })
            .await
            .map_err(|_| ComponentError::Closed)
    }
}

struct SlowConnection {
    incoming: mpsc::Receiver<Message>,
    started: Arc<Notify>,
    release: Arc<Notify>,
}

struct SlowSender {
    started: Arc<Notify>,
    release: Arc<Notify>,
}

struct SlowReceiver {
    incoming: mpsc::Receiver<Message>,
}

#[async_trait]
impl MessageConnection for SlowConnection {
    async fn send(&mut self, _message: &Message) -> Result<(), TransportError> {
        self.started.notify_one();
        self.release.notified().await;
        Ok(())
    }

    async fn receive(&mut self) -> Result<Option<Message>, TransportError> {
        Ok(self.incoming.recv().await)
    }
}

impl SplittableMessageConnection for SlowConnection {
    fn split(self: Box<Self>) -> (Box<dyn MessageSender>, Box<dyn MessageReceiver>) {
        (
            Box::new(SlowSender {
                started: self.started,
                release: self.release,
            }),
            Box::new(SlowReceiver {
                incoming: self.incoming,
            }),
        )
    }
}

#[async_trait]
impl MessageSender for SlowSender {
    async fn send(&mut self, _message: &Message) -> Result<(), TransportError> {
        self.started.notify_one();
        self.release.notified().await;
        Ok(())
    }
}

#[async_trait]
impl MessageReceiver for SlowReceiver {
    async fn receive(&mut self) -> Result<Option<Message>, TransportError> {
        Ok(self.incoming.recv().await)
    }
}

fn value_tree(value: i64) -> SampleTree {
    SampleTree::of_value(
        Value::Integer(value),
        Some(Timestamp::from_unix_micros(value)),
    )
}

fn collector() -> (Arc<Collector>, mpsc::Receiver<SubscriptionUpdate>) {
    let (sender, receiver) = mpsc::channel(32);
    (Arc::new(Collector { sender }), receiver)
}

async fn connected(
    storage: Arc<ObservableStorage>,
) -> (
    RemoteObservableStorage,
    JoinHandle<Result<(), ComponentError>>,
) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        HostedObservableStorage::new(storage, Box::new(BinaryTcpConnection::new(stream)))
            .run()
            .await
    });
    let stream = TcpStream::connect(address).await.unwrap();
    let remote = RemoteObservableStorage::new(
        Box::new(BinaryTcpConnection::new(stream)),
        Duration::from_secs(2),
        Duration::from_millis(50),
    );
    (remote, server)
}

async fn no_update(receiver: &mut mpsc::Receiver<SubscriptionUpdate>) {
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(receiver.try_recv().is_err());
}

#[tokio::test]
async fn observable_storage_routes_updates_and_responses_separately() {
    let storage = Arc::new(ObservableStorage::new(Arc::new(MemoryStorage::new())));
    let (remote, server) = connected(storage.clone()).await;
    let (collector, mut updates) = collector();
    remote.set_receiver(Some(collector));
    remote.include(Path::from(["a"]), Some(1)).await.unwrap();

    remote
        .accept(value_tree(1), Path::from(["a", "b"]))
        .await
        .unwrap();
    let update = tokio::time::timeout(Duration::from_secs(1), updates.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(update.path, Path::from(["a", "b"]));
    assert_eq!(update.tree.samples[0].value, Value::Integer(1));

    remote
        .accept(value_tree(2), Path::from(["a", "b", "c"]))
        .await
        .unwrap();
    remote
        .accept(value_tree(3), Path::from(["outside"]))
        .await
        .unwrap();
    let response = remote
        .read(Query::new(Path::from(["a", "b", "c"])))
        .await
        .unwrap();
    assert_eq!(response.samples[0].value, Value::Integer(2));
    no_update(&mut updates).await;

    storage
        .accept(value_tree(4), Path::from(["a", "local"]))
        .await
        .unwrap();
    let update = tokio::time::timeout(Duration::from_secs(1), updates.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(update.path, Path::from(["a", "local"]));

    remote
        .delete(Query::new(Path::from(["a", "local"])))
        .await
        .unwrap();
    no_update(&mut updates).await;
    remote.delete_rules(Path::from(["a"]), None).await.unwrap();
    remote
        .accept(value_tree(5), Path::from(["a", "after-clear"]))
        .await
        .unwrap();
    no_update(&mut updates).await;
    drop(remote);
    server.await.unwrap().unwrap();
}

#[tokio::test]
async fn multiple_clients_keep_independent_subscriptions_and_receive_echoes() {
    let storage = Arc::new(ObservableStorage::new(Arc::new(MemoryStorage::new())));
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    let server_storage = storage.clone();
    let server = tokio::spawn(async move {
        let mut hosted = JoinSet::new();
        for _ in 0..2 {
            let (stream, _) = listener.accept().await.unwrap();
            let storage = server_storage.clone();
            hosted.spawn(async move {
                HostedObservableStorage::new(storage, Box::new(BinaryTcpConnection::new(stream)))
                    .run()
                    .await
            });
        }
        while let Some(result) = hosted.join_next().await {
            result.unwrap().unwrap();
        }
    });

    let first_stream = TcpStream::connect(address).await.unwrap();
    let second_stream = TcpStream::connect(address).await.unwrap();
    let first = RemoteObservableStorage::new(
        Box::new(BinaryTcpConnection::new(first_stream)),
        Duration::from_secs(2),
        Duration::from_millis(50),
    );
    let second = RemoteObservableStorage::new(
        Box::new(BinaryTcpConnection::new(second_stream)),
        Duration::from_secs(2),
        Duration::from_millis(50),
    );
    let (first_collector, mut first_updates) = collector();
    let (second_collector, mut second_updates) = collector();
    first.set_receiver(Some(first_collector));
    second.set_receiver(Some(second_collector));
    first.include(Path::from(["x"]), None).await.unwrap();
    second.include(Path::from(["y"]), None).await.unwrap();

    first
        .accept(value_tree(1), Path::from(["x"]))
        .await
        .unwrap();
    second
        .accept(value_tree(2), Path::from(["y"]))
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), first_updates.recv())
            .await
            .unwrap()
            .unwrap()
            .path,
        Path::from(["x"])
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), second_updates.recv())
            .await
            .unwrap()
            .unwrap()
            .path,
        Path::from(["y"])
    );
    no_update(&mut first_updates).await;
    no_update(&mut second_updates).await;

    first.delete_rules(Path::from(["x"]), None).await.unwrap();
    second.include(Path::from(["x"]), None).await.unwrap();
    second
        .accept(value_tree(3), Path::from(["x"]))
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), second_updates.recv())
            .await
            .unwrap()
            .unwrap()
            .path,
        Path::from(["x"])
    );
    no_update(&mut first_updates).await;
    drop(first);
    drop(second);
    server.await.unwrap();
}

#[tokio::test]
async fn a_blocked_hosted_writer_is_disconnected_without_blocking_other_subscribers() {
    let storage = Arc::new(ObservableStorage::new(Arc::new(MemoryStorage::new())));
    let (fast, mut fast_updates) = storage.subscribe(8);
    fast.include(&Path::empty(), None);
    let (incoming_sender, incoming_receiver) = mpsc::channel(4);
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let connection = SlowConnection {
        incoming: incoming_receiver,
        started: started.clone(),
        release: release.clone(),
    };
    let hosted = HostedObservableStorage::with_queue_size(storage.clone(), Box::new(connection), 1);
    let task = tokio::spawn(hosted.run());
    incoming_sender
        .send(Message::new(
            MessageType::SubscriptionInclusion,
            Path::empty(),
        ))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;

    storage
        .accept(value_tree(1), Path::from(["x"]))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(1), started.notified())
        .await
        .unwrap();
    storage
        .accept(value_tree(2), Path::from(["x"]))
        .await
        .unwrap();
    storage
        .accept(value_tree(3), Path::from(["x"]))
        .await
        .unwrap();
    let result = tokio::time::timeout(Duration::from_secs(1), task)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(result, Err(ComponentError::Closed)));
    for value in 1..=3 {
        let update = tokio::time::timeout(Duration::from_secs(1), fast_updates.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(update.tree.samples[0].value, Value::Integer(value));
    }
    release.notify_one();
}

#[tokio::test]
async fn observable_hosted_responses_are_split_and_collected() {
    let storage = Arc::new(ObservableStorage::new(Arc::new(MemoryStorage::new())));
    let (remote, server) = connected(storage).await;
    let path = Path::from(["large"]);
    for start in (0..6000).step_by(128) {
        let end = (start + 128).min(6000);
        let samples = (start..end)
            .map(|index| {
                Sample::new(
                    Value::Integer(index),
                    Some(Timestamp::from_unix_micros(index)),
                )
            })
            .collect();
        remote
            .accept(SampleTree::new(samples, Default::default()), path.clone())
            .await
            .unwrap();
    }
    let result = remote.read(Query::new(path)).await.unwrap();
    assert_eq!(result.total_samples(), 6000);
    drop(remote);
    server.await.unwrap().unwrap();
}
