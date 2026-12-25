use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, mpsc};

use crate::adapters::{HostedObservable, RemoteDataConnection, RemoteObservable, RemoteStorage};
use crate::components::{
    AsyncObservable, AsyncReceiver, ComponentError, ObservableStorage, SubscriptionUpdate,
};
use crate::messaging::{
    MessageConnection, MessageReceiver, MessageSender, SplittableMessageConnection,
};
use crate::storage::{MemoryStorage, Query};
use crate::transport::{BinaryTcpConnection, TransportError};
use crate::{Message, Path, SampleTree, Timestamp, Value};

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

fn collector() -> (Arc<Collector>, mpsc::Receiver<SubscriptionUpdate>) {
    let (sender, receiver) = mpsc::channel(32);
    (Arc::new(Collector { sender }), receiver)
}

fn value_tree(value: i64) -> SampleTree {
    SampleTree::of_value(
        Value::Integer(value),
        Some(Timestamp::from_unix_micros(value)),
    )
}

async fn tcp_pair() -> (BinaryTcpConnection, BinaryTcpConnection) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    let (client, server) = tokio::join!(TcpStream::connect(address), listener.accept());
    let client = client.unwrap();
    let (server, _) = server.unwrap();
    (
        BinaryTcpConnection::new(client),
        BinaryTcpConnection::new(server),
    )
}

#[tokio::test]
async fn standalone_observable_adapters_route_filtered_updates_and_close() {
    let storage = Arc::new(ObservableStorage::new(Arc::new(MemoryStorage::new())));
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    let server_storage = storage.clone();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let observable: Arc<dyn AsyncObservable> = server_storage;
        let hosted =
            HostedObservable::new(observable, Box::new(BinaryTcpConnection::new(stream))).unwrap();
        hosted.run().await
    });
    let stream = TcpStream::connect(address).await.unwrap();
    let remote = RemoteObservable::new(Box::new(BinaryTcpConnection::new(stream)));
    let (collector, mut updates) = collector();
    remote.set_receiver(Some(collector));
    remote.include(Path::from(["a"]), Some(1)).await.unwrap();
    assert!(remote.is_subscribed(&Path::from(["a", "b"])));
    tokio::time::timeout(Duration::from_secs(1), async {
        while !storage.is_subscribed(&Path::from(["a", "b"])) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    storage
        .accept(value_tree(1), Path::from(["a", "b"]))
        .await
        .unwrap();
    let update = tokio::time::timeout(Duration::from_secs(1), updates.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(update.path, Path::from(["a", "b"]));
    assert_eq!(update.tree.samples[0].value, Value::Integer(1));
    storage
        .accept(value_tree(2), Path::from(["outside"]))
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(40), updates.recv())
            .await
            .is_err()
    );

    let closes = Arc::new(AtomicUsize::new(0));
    let registered = closes.clone();
    remote.on_close(move || {
        registered.fetch_add(1, Ordering::SeqCst);
    });
    remote.close().await.unwrap();
    assert!(!remote.is_open());
    assert_eq!(closes.load(Ordering::SeqCst), 1);
    tokio::time::timeout(Duration::from_secs(1), server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn remote_data_connection_forwards_data_and_combines_batches() {
    let (client, mut server) = tcp_pair().await;
    let remote = RemoteDataConnection::new(Box::new(client), Duration::from_millis(40));
    let (collector, mut updates) = collector();
    remote.set_receiver(Some(collector));

    AsyncReceiver::accept(&remote, value_tree(1), Path::from(["out"]))
        .await
        .unwrap();
    let outgoing = tokio::time::timeout(Duration::from_secs(1), server.receive())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(outgoing.path, Path::from(["out"]));

    server
        .send(&Message::data(Path::from(["direct"]), value_tree(2)))
        .await
        .unwrap();
    let direct = tokio::time::timeout(Duration::from_secs(1), updates.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(direct.path, Path::from(["direct"]));

    for (path, value) in [(Path::from(["a"]), 3), (Path::from(["a", "b"]), 4)] {
        server
            .send(&Message::samples_with_response(
                path,
                value_tree(value).samples,
                Some(7),
                Some(2),
            ))
            .await
            .unwrap();
    }
    let batch = tokio::time::timeout(Duration::from_secs(1), updates.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(batch.path, Path::from(["a"]));
    assert_eq!(batch.tree.total_samples(), 2);
    assert!(!remote.has_incomplete_batch(7).await);

    server
        .send(&Message::samples_with_response(
            Path::from(["partial"]),
            value_tree(5).samples,
            Some(8),
            Some(3),
        ))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(1), async {
        while !remote.has_incomplete_batch(8).await {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let partial = tokio::time::timeout(Duration::from_secs(1), updates.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(partial.path, Path::from(["partial"]));
    assert_eq!(partial.tree.total_samples(), 1);
    assert!(!remote.has_incomplete_batch(8).await);
    remote.close().await.unwrap();
}

async fn close_interrupts_pending_read(pipelined: bool) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    let (request_tx, mut request_rx) = mpsc::channel(1);
    let release = Arc::new(Notify::new());
    let server_release = release.clone();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut connection = BinaryTcpConnection::new(stream);
        let request = connection.receive().await.unwrap().unwrap();
        assert_eq!(request.id, Some(1));
        request_tx.send(()).await.unwrap();
        server_release.notified().await;
    });
    let stream = TcpStream::connect(address).await.unwrap();
    let connection = Box::new(BinaryTcpConnection::new(stream));
    let remote = if pipelined {
        RemoteStorage::pipelined(connection, Duration::from_secs(30), Duration::from_secs(30))
    } else {
        RemoteStorage::new(connection, Duration::from_secs(30), Duration::from_secs(30))
    };
    let pending = {
        let remote = remote.clone();
        tokio::spawn(async move { remote.read(Query::new(Path::from(["a"]))).await })
    };
    tokio::time::timeout(Duration::from_secs(1), request_rx.recv())
        .await
        .unwrap()
        .unwrap();
    let closes = Arc::new(AtomicUsize::new(0));
    let registered = closes.clone();
    remote.on_close(move || {
        registered.fetch_add(1, Ordering::SeqCst);
    });
    remote.close().await.unwrap();
    let result = tokio::time::timeout(Duration::from_secs(1), pending)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(result, Err(ComponentError::Closed)));
    assert!(!remote.is_open());
    assert_eq!(closes.load(Ordering::SeqCst), 1);
    assert!(matches!(
        remote.read(Query::new(Path::from(["a"]))).await,
        Err(ComponentError::Closed)
    ));
    release.notify_one();
    tokio::time::timeout(Duration::from_secs(1), server)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn sequential_close_interrupts_pending_reads() {
    close_interrupts_pending_read(false).await;
}

#[tokio::test]
async fn pipelined_close_interrupts_pending_reads() {
    close_interrupts_pending_read(true).await;
}

type ScriptedResult = Result<Option<Message>, TransportError>;
type ScriptedReceiverHandle = mpsc::Receiver<ScriptedResult>;
type ScriptedSenderHandle = mpsc::Sender<ScriptedResult>;

struct ScriptedConnection {
    sent: Arc<StdMutex<Vec<Message>>>,
    incoming: Option<ScriptedReceiverHandle>,
    open: Arc<AtomicBool>,
}

struct ScriptedSender {
    sent: Arc<StdMutex<Vec<Message>>>,
    open: Arc<AtomicBool>,
}

struct ScriptedReceiver {
    incoming: ScriptedReceiverHandle,
    open: Arc<AtomicBool>,
}

fn scripted_connection() -> (ScriptedConnection, ScriptedSenderHandle, Arc<AtomicBool>) {
    let (sender, receiver) = mpsc::channel(8);
    let open = Arc::new(AtomicBool::new(true));
    (
        ScriptedConnection {
            sent: Arc::new(StdMutex::new(Vec::new())),
            incoming: Some(receiver),
            open: open.clone(),
        },
        sender,
        open,
    )
}

#[async_trait]
impl MessageConnection for ScriptedConnection {
    async fn send(&mut self, message: &Message) -> Result<(), TransportError> {
        if !self.is_open() {
            return Err(TransportError::Closed);
        }
        self.sent.lock().unwrap().push(message.clone());
        Ok(())
    }

    async fn receive(&mut self) -> Result<Option<Message>, TransportError> {
        match self
            .incoming
            .as_mut()
            .expect("scripted receiver missing")
            .recv()
            .await
        {
            Some(result) => result,
            None => Ok(None),
        }
    }

    fn is_open(&self) -> bool {
        self.open.load(Ordering::Acquire)
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        self.open.store(false, Ordering::Release);
        Ok(())
    }
}

impl SplittableMessageConnection for ScriptedConnection {
    fn split(mut self: Box<Self>) -> (Box<dyn MessageSender>, Box<dyn MessageReceiver>) {
        (
            Box::new(ScriptedSender {
                sent: self.sent.clone(),
                open: self.open.clone(),
            }),
            Box::new(ScriptedReceiver {
                incoming: self.incoming.take().expect("scripted receiver missing"),
                open: self.open,
            }),
        )
    }
}

#[async_trait]
impl MessageSender for ScriptedSender {
    async fn send(&mut self, message: &Message) -> Result<(), TransportError> {
        if !self.is_open() {
            return Err(TransportError::Closed);
        }
        self.sent.lock().unwrap().push(message.clone());
        Ok(())
    }

    fn is_open(&self) -> bool {
        self.open.load(Ordering::Acquire)
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        self.open.store(false, Ordering::Release);
        Ok(())
    }
}

#[async_trait]
impl MessageReceiver for ScriptedReceiver {
    async fn receive(&mut self) -> Result<Option<Message>, TransportError> {
        match self.incoming.recv().await {
            Some(result) => result,
            None => Ok(None),
        }
    }

    fn is_reconnecting(&self) -> bool {
        self.is_open()
    }

    fn is_open(&self) -> bool {
        self.open.load(Ordering::Acquire)
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        self.open.store(false, Ordering::Release);
        Ok(())
    }
}

#[tokio::test]
async fn remote_observable_continues_after_reconnect_errors() {
    let (connection, incoming, open) = scripted_connection();
    let remote = RemoteObservable::new(Box::new(connection));
    let (collector, mut updates) = collector();
    remote.set_receiver(Some(collector));
    remote.include(Path::from(["a"]), None).await.unwrap();
    incoming
        .send(Err(TransportError::Reconnect {
            generation: 1,
            reason: "test reconnect".to_owned(),
        }))
        .await
        .unwrap();
    incoming
        .send(Ok(Some(Message::data(
            Path::from(["a", "b"]),
            value_tree(7),
        ))))
        .await
        .unwrap();
    let update = tokio::time::timeout(Duration::from_secs(1), updates.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(update.path, Path::from(["a", "b"]));
    assert_eq!(update.tree.samples[0].value, Value::Integer(7));
    assert!(remote.is_open());
    assert!(open.load(Ordering::Acquire));
    remote.close().await.unwrap();
}

#[tokio::test]
async fn remote_data_connection_continues_after_reconnect_errors() {
    let (connection, incoming, open) = scripted_connection();
    let remote = RemoteDataConnection::new(Box::new(connection), Duration::from_secs(1));
    let (collector, mut updates) = collector();
    remote.set_receiver(Some(collector));
    incoming
        .send(Err(TransportError::Reconnect {
            generation: 1,
            reason: "test reconnect".to_owned(),
        }))
        .await
        .unwrap();
    incoming
        .send(Ok(Some(Message::data(Path::from(["a"]), value_tree(8)))))
        .await
        .unwrap();
    let update = tokio::time::timeout(Duration::from_secs(1), updates.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(update.path, Path::from(["a"]));
    assert_eq!(update.tree.samples[0].value, Value::Integer(8));
    assert!(remote.is_open());
    assert!(open.load(Ordering::Acquire));
    remote.close().await.unwrap();
}
