use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, mpsc, watch};
use tokio::task::JoinHandle;

use super::{
    ConnectionFactory, ConnectionFuture, MessageConnection, MessageReceiver, MessageSender,
    ReconnectingConfig, ReconnectingConnection, SplittableMessageConnection,
};
use crate::adapters::{HostedStorage, RemoteObservableStorage, RemoteStorage};
use crate::encoding::EncodeError;
use crate::storage::{MemoryStorage, Query};
use crate::transport::{BinaryTcpConnection, TransportError};
use crate::{Message, MessageType, Path, SampleTree, Timestamp, Value};

struct CancelCounter(Arc<AtomicUsize>);

impl Drop for CancelCounter {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

struct MockShared {
    sent: StdMutex<Vec<Message>>,
    incoming_tx: mpsc::Sender<Message>,
    incoming_rx: Mutex<mpsc::Receiver<Message>>,
    open: watch::Sender<bool>,
    respond: AtomicBool,
    fail_next_send: StdMutex<Option<TransportError>>,
}

struct MockConnection {
    shared: Arc<MockShared>,
}

struct MockSender {
    shared: Arc<MockShared>,
}

struct MockReceiver {
    shared: Arc<MockShared>,
}

fn value_tree(index: i64) -> SampleTree {
    SampleTree::of_value(
        Value::Integer(index),
        Some(Timestamp::from_unix_micros(1_700_000_000_000_000 + index)),
    )
}

fn message(index: i64) -> Message {
    Message::data(Path::from(["a"]), value_tree(index))
}

fn mock(respond: bool) -> (MockConnection, Arc<MockShared>) {
    let (incoming_tx, incoming_rx) = mpsc::channel(64);
    let (open, _) = watch::channel(true);
    let shared = Arc::new(MockShared {
        sent: StdMutex::new(Vec::new()),
        incoming_tx,
        incoming_rx: Mutex::new(incoming_rx),
        open,
        respond: AtomicBool::new(respond),
        fail_next_send: StdMutex::new(None),
    });
    (
        MockConnection {
            shared: shared.clone(),
        },
        shared,
    )
}

async fn send_mock(shared: &MockShared, message: &Message) -> Result<(), TransportError> {
    if !*shared.open.borrow() {
        return Err(TransportError::Closed);
    }
    let failure = shared
        .fail_next_send
        .lock()
        .expect("failure lock poisoned")
        .take();
    if let Some(failure) = failure {
        return Err(failure);
    }
    shared
        .sent
        .lock()
        .expect("sent lock poisoned")
        .push(message.clone());
    if message.message_type == MessageType::Request && shared.respond.load(Ordering::Acquire) {
        let mut response = Message::data(message.path.clone(), value_tree(99));
        response.id = message.id;
        response.count = Some(1);
        let _ = shared.incoming_tx.send(response).await;
    }
    Ok(())
}

async fn receive_mock(shared: &MockShared) -> Result<Option<Message>, TransportError> {
    let mut open = shared.open.subscribe();
    if !*open.borrow() {
        return Ok(None);
    }
    let mut incoming = shared.incoming_rx.lock().await;
    tokio::select! {
        _ = open.changed() => Ok(None),
        message = incoming.recv() => Ok(message),
    }
}

#[async_trait]
impl MessageConnection for MockConnection {
    async fn send(&mut self, message: &Message) -> Result<(), TransportError> {
        send_mock(&self.shared, message).await
    }

    async fn receive(&mut self) -> Result<Option<Message>, TransportError> {
        receive_mock(&self.shared).await
    }
}

#[async_trait]
impl MessageSender for MockSender {
    async fn send(&mut self, message: &Message) -> Result<(), TransportError> {
        send_mock(&self.shared, message).await
    }
}

#[async_trait]
impl MessageReceiver for MockReceiver {
    async fn receive(&mut self) -> Result<Option<Message>, TransportError> {
        receive_mock(&self.shared).await
    }
}

impl SplittableMessageConnection for MockConnection {
    fn split(self: Box<Self>) -> (Box<dyn MessageSender>, Box<dyn MessageReceiver>) {
        (
            Box::new(MockSender {
                shared: self.shared.clone(),
            }),
            Box::new(MockReceiver {
                shared: self.shared,
            }),
        )
    }
}

fn factory(connections: Arc<StdMutex<VecDeque<Arc<MockShared>>>>) -> ConnectionFactory {
    Arc::new(move || {
        let connection = connections
            .lock()
            .expect("connections lock poisoned")
            .pop_front();
        Box::pin(async move {
            match connection {
                Some(shared) => {
                    Ok(Box::new(MockConnection { shared }) as Box<dyn SplittableMessageConnection>)
                }
                None => Err(TransportError::Connect("no mock connection".to_owned())),
            }
        }) as ConnectionFuture
    })
}

fn connections(shared: &[Arc<MockShared>]) -> Arc<StdMutex<VecDeque<Arc<MockShared>>>> {
    Arc::new(StdMutex::new(shared.iter().cloned().collect()))
}

fn config() -> ReconnectingConfig {
    ReconnectingConfig {
        retry_interval: Duration::from_millis(10),
        max_retry_interval: Duration::from_millis(40),
        retry_backoff: 1.0,
        ..ReconnectingConfig::default()
    }
}

async fn wait_until(mut condition: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(3), async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("condition timed out");
}

fn sent(shared: &MockShared) -> Vec<Message> {
    shared.sent.lock().expect("sent lock poisoned").clone()
}

fn sent_len(shared: &MockShared) -> usize {
    shared.sent.lock().expect("sent lock poisoned").len()
}

#[tokio::test]
async fn queues_before_start_and_reconnects_after_idle_drop() {
    let (_first_connection, first) = mock(false);
    let (_second_connection, second) = mock(false);
    let connection = ReconnectingConnection::from_factory(
        factory(connections(&[first.clone(), second.clone()])),
        config(),
    )
    .unwrap();
    let closes = Arc::new(AtomicUsize::new(0));
    let close_calls = closes.clone();
    connection.on_close(move || {
        close_calls.fetch_add(1, Ordering::SeqCst);
    });

    connection.send(message(1)).await.unwrap();
    assert_eq!(connection.queued_message_count(), 1);
    connection.start();
    wait_until(|| sent_len(&first) == 1).await;
    assert!(connection.is_open());

    first.open.send_replace(false);
    connection.send(message(2)).await.unwrap();
    wait_until(|| sent_len(&second) == 1).await;
    assert!(connection.is_open());
    assert_eq!(sent(&second)[0].data.samples[0].value, Value::Integer(2));

    connection.stop();
    assert!(!connection.is_open());
    assert_eq!(closes.load(Ordering::SeqCst), 1);
    connection.stop();
    assert_eq!(closes.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn on_open_runs_for_every_generation_and_ignores_errors() {
    let (_first_connection, first) = mock(false);
    let (_second_connection, second) = mock(false);
    let connection = ReconnectingConnection::from_factory(
        factory(connections(&[first.clone(), second.clone()])),
        config(),
    )
    .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let callback_calls = calls.clone();
    let callback_connection = connection.clone();
    connection.on_open(move || {
        let calls = callback_calls.clone();
        let connection = callback_connection.clone();
        async move {
            calls.fetch_add(1, Ordering::SeqCst);
            connection
                .send(Message::new(
                    MessageType::SubscriptionInclusion,
                    Path::from(["data"]),
                ))
                .await?;
            Err(TransportError::Connect("callback failed".to_owned()))
        }
    });

    connection.start();
    wait_until(|| sent_len(&first) == 1).await;
    first.open.send_replace(false);
    wait_until(|| sent_len(&second) == 1).await;
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        sent(&first)[0].message_type,
        MessageType::SubscriptionInclusion
    );
    assert_eq!(
        sent(&second)[0].message_type,
        MessageType::SubscriptionInclusion
    );
    connection.stop();
}

#[tokio::test]
async fn pending_on_open_is_cancelled_on_reconnect_and_stop() {
    let (_first_connection, first) = mock(false);
    let (_second_connection, second) = mock(false);
    let connection = ReconnectingConnection::from_factory(
        factory(connections(&[first.clone(), second])),
        config(),
    )
    .unwrap();
    let started = Arc::new(AtomicUsize::new(0));
    let cancelled = Arc::new(AtomicUsize::new(0));
    let callback_started = started.clone();
    let callback_cancelled = cancelled.clone();
    connection.on_open(move || {
        let started = callback_started.clone();
        let cancelled = callback_cancelled.clone();
        async move {
            started.fetch_add(1, Ordering::SeqCst);
            let _guard = CancelCounter(cancelled);
            std::future::pending::<()>().await;
            Ok(())
        }
    });

    connection.start();
    wait_until(|| started.load(Ordering::SeqCst) == 1).await;
    first.open.send_replace(false);
    wait_until(|| started.load(Ordering::SeqCst) == 2 && cancelled.load(Ordering::SeqCst) >= 1)
        .await;
    connection.stop();
    wait_until(|| cancelled.load(Ordering::SeqCst) >= 2).await;
}

#[tokio::test]
async fn connection_send_failure_requeues_message() {
    let (_first_connection, first) = mock(false);
    let (_second_connection, second) = mock(false);
    *first.fail_next_send.lock().expect("failure lock poisoned") =
        Some(std::io::Error::new(std::io::ErrorKind::ConnectionReset, "reset").into());
    let connection = ReconnectingConnection::from_factory(
        factory(connections(&[first, second.clone()])),
        config(),
    )
    .unwrap();
    connection.start();
    wait_until(|| connection.is_open()).await;

    connection.send(message(7)).await.unwrap();
    wait_until(|| sent_len(&second) == 1).await;
    assert_eq!(sent(&second)[0].data.samples[0].value, Value::Integer(7));
    connection.stop();
}

#[tokio::test]
async fn queue_drops_oldest_on_overflow() {
    let available = Arc::new(StdMutex::new(VecDeque::new()));
    let connection = ReconnectingConnection::from_factory(
        factory(available.clone()),
        ReconnectingConfig {
            max_queue_size: Some(2),
            ..config()
        },
    )
    .unwrap();
    connection.start();
    for index in 0..4 {
        connection.send(message(index)).await.unwrap();
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(connection.queued_message_count() <= 2);

    let (_mock_connection, shared) = mock(false);
    available
        .lock()
        .expect("connections lock poisoned")
        .push_back(shared.clone());
    wait_until(|| sent_len(&shared) == 2).await;
    let values = sent(&shared)
        .iter()
        .map(|message| message.data.samples[0].value.clone())
        .collect::<Vec<_>>();
    assert_eq!(values, vec![Value::Integer(2), Value::Integer(3)]);
    connection.stop();
}

#[tokio::test]
async fn queue_drops_expired_messages() {
    let available = Arc::new(StdMutex::new(VecDeque::new()));
    let connection = ReconnectingConnection::from_factory(
        factory(available.clone()),
        ReconnectingConfig {
            max_queue_age: Some(Duration::from_millis(60)),
            ..config()
        },
    )
    .unwrap();
    connection.start();
    connection.send(message(1)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(180)).await;

    let (_mock_connection, shared) = mock(false);
    available
        .lock()
        .expect("connections lock poisoned")
        .push_back(shared.clone());
    connection.send(message(2)).await.unwrap();
    wait_until(|| sent_len(&shared) == 1).await;
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(sent_len(&shared), 1);
    assert_eq!(sent(&shared)[0].data.samples[0].value, Value::Integer(2));
    connection.stop();
}

#[tokio::test]
async fn permanent_send_failure_does_not_block_next_message() {
    let (_mock_connection, shared) = mock(false);
    *shared.fail_next_send.lock().expect("failure lock poisoned") =
        Some(TransportError::Encode(EncodeError::NestingLimitExceeded));
    let connection = ReconnectingConnection::from_factory(
        factory(connections(std::slice::from_ref(&shared))),
        config(),
    )
    .unwrap();
    connection.start();
    wait_until(|| connection.is_open()).await;

    connection.send(message(1)).await.unwrap();
    connection.send(message(2)).await.unwrap();
    wait_until(|| sent_len(&shared) == 1).await;
    assert_eq!(sent(&shared)[0].data.samples[0].value, Value::Integer(2));
    assert!(connection.is_open());
    connection.stop();
}

#[tokio::test]
async fn stop_interrupts_pending_receive() {
    let (_mock_connection, shared) = mock(false);
    let connection =
        ReconnectingConnection::from_factory(factory(connections(&[shared])), config()).unwrap();
    connection.start();
    wait_until(|| connection.is_open()).await;

    let receiver = connection.clone();
    let task = tokio::spawn(async move { receiver.receive().await });
    tokio::time::sleep(Duration::from_millis(20)).await;
    connection.stop();
    let result = tokio::time::timeout(Duration::from_secs(1), task)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(result, Err(TransportError::Closed)));
    assert!(!connection.is_open());
    assert!(matches!(
        connection.send(message(3)).await,
        Err(TransportError::Closed)
    ));
}

#[tokio::test]
async fn pipelined_adapter_can_be_created_before_start() {
    let (_mock_connection, shared) = mock(true);
    let connection = ReconnectingConnection::from_factory(
        factory(connections(std::slice::from_ref(&shared))),
        config(),
    )
    .unwrap();
    let remote = RemoteStorage::pipelined_with_limits(
        Box::new(connection.clone()),
        Duration::from_secs(1),
        Duration::from_millis(20),
        1,
    );
    tokio::time::sleep(Duration::from_millis(20)).await;

    connection.start();
    let result = tokio::time::timeout(
        Duration::from_secs(2),
        remote.read(Query::new(Path::from(["a"]))),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(result.samples[0].value, Value::Integer(99));
    connection.stop();
}

#[tokio::test]
async fn start_after_stop_uses_a_new_connection() {
    let (_first_connection, first) = mock(false);
    let (_second_connection, second) = mock(false);
    let connection = ReconnectingConnection::from_factory(
        factory(connections(&[first, second.clone()])),
        config(),
    )
    .unwrap();
    connection.start();
    wait_until(|| connection.is_open()).await;
    connection.stop();
    assert!(!connection.is_open());
    let stopped = connection.generation();

    connection.start();
    wait_until(|| connection.is_open() && connection.generation() > stopped).await;
    connection.send(message(8)).await.unwrap();
    wait_until(|| sent_len(&second) == 1).await;
    assert_eq!(sent(&second)[0].data.samples[0].value, Value::Integer(8));
    connection.stop();
}

#[test]
fn validates_configuration_and_computes_backoff() {
    let backoff = ReconnectingConfig {
        retry_interval: Duration::from_secs(1),
        max_retry_interval: Duration::from_secs(5),
        retry_backoff: 2.0,
        ..ReconnectingConfig::default()
    };
    let delays = (1..=5)
        .map(|failures| backoff.retry_delay(failures))
        .collect::<Vec<_>>();
    assert_eq!(
        delays,
        vec![
            Duration::from_secs(1),
            Duration::from_secs(2),
            Duration::from_secs(4),
            Duration::from_secs(5),
            Duration::from_secs(5),
        ]
    );

    for invalid in [
        ReconnectingConfig {
            max_queue_size: Some(0),
            ..config()
        },
        ReconnectingConfig {
            max_queue_age: Some(Duration::ZERO),
            ..config()
        },
        ReconnectingConfig {
            retry_backoff: 0.5,
            ..config()
        },
        ReconnectingConfig {
            retry_interval: Duration::ZERO,
            ..config()
        },
    ] {
        let result = ReconnectingConnection::from_factory(factory(connections(&[])), invalid);
        assert!(matches!(
            result,
            Err(TransportError::InvalidConfiguration(_))
        ));
    }
}

#[tokio::test]
async fn pipelined_reads_clean_up_and_continue_after_reconnect() {
    let (_first_connection, first) = mock(false);
    let (_second_connection, second) = mock(true);
    let connection = ReconnectingConnection::from_factory(
        factory(connections(&[first.clone(), second.clone()])),
        config(),
    )
    .unwrap();
    connection.start();
    wait_until(|| connection.is_open()).await;
    let remote = RemoteStorage::pipelined_with_limits(
        Box::new(connection.clone()),
        Duration::from_secs(1),
        Duration::from_millis(20),
        1,
    );

    let pending_remote = remote.clone();
    let pending =
        tokio::spawn(async move { pending_remote.read(Query::new(Path::from(["a"]))).await });
    wait_until(|| sent_len(&first) == 1).await;
    first.open.send_replace(false);
    let interrupted = tokio::time::timeout(Duration::from_secs(2), pending)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(interrupted.total_samples(), 0);

    let next = tokio::time::timeout(
        Duration::from_secs(2),
        remote.read(Query::new(Path::from(["a"]))),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(next.samples[0].value, Value::Integer(99));

    second.respond.store(false, Ordering::Release);
    let pending_remote = remote.clone();
    let pending =
        tokio::spawn(async move { pending_remote.read(Query::new(Path::from(["a"]))).await });
    wait_until(|| sent_len(&second) == 2).await;
    connection.stop();
    let stopped = tokio::time::timeout(Duration::from_secs(2), pending)
        .await
        .unwrap()
        .unwrap();
    assert!(stopped.is_err());
    assert!(remote.read(Query::new(Path::from(["a"]))).await.is_err());
}

#[tokio::test]
async fn sequential_read_ignores_disconnect_from_before_operation() {
    let (_first_connection, first) = mock(false);
    let (_second_connection, second) = mock(true);
    let connection = ReconnectingConnection::from_factory(
        factory(connections(&[first.clone(), second.clone()])),
        config(),
    )
    .unwrap();
    connection.start();
    wait_until(|| connection.is_open()).await;
    let remote = RemoteStorage::new(
        Box::new(connection.clone()),
        Duration::from_secs(1),
        Duration::from_millis(20),
    );

    let previous = connection.generation();
    first.open.send_replace(false);
    wait_until(|| connection.is_open() && connection.generation() >= previous + 2).await;

    let result = tokio::time::timeout(
        Duration::from_secs(2),
        remote.read(Query::new(Path::from(["a"]))),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(result.samples[0].value, Value::Integer(99));
    connection.stop();
}

#[tokio::test]
async fn observable_rules_can_be_restored_with_on_open() {
    let (_first_connection, first) = mock(false);
    let (_second_connection, second) = mock(false);
    let connection = ReconnectingConnection::from_factory(
        factory(connections(&[first.clone(), second.clone()])),
        config(),
    )
    .unwrap();
    let remote = RemoteObservableStorage::new(
        Box::new(connection.clone()),
        Duration::from_secs(1),
        Duration::from_millis(20),
    );
    let path = Path::from(["data"]);
    remote.include(path.clone(), None).await.unwrap();
    connection.start();
    wait_until(|| sent_len(&first) == 1).await;

    let callback_connection = connection.clone();
    let callback_path = path.clone();
    connection.on_open(move || {
        let connection = callback_connection.clone();
        let path = callback_path.clone();
        async move {
            connection
                .send(Message::new(MessageType::SubscriptionInclusion, path))
                .await
        }
    });
    first.open.send_replace(false);
    wait_until(|| sent_len(&second) == 1).await;

    assert!(remote.is_subscribed(&path));
    assert_eq!(
        sent(&second)[0].message_type,
        MessageType::SubscriptionInclusion
    );
    assert_eq!(sent(&second)[0].path, path);
    connection.stop();
}

type ConnectionTasks = Arc<StdMutex<Vec<JoinHandle<()>>>>;

fn spawn_server(
    listener: TcpListener,
    storage: Arc<MemoryStorage>,
    accepted: Arc<AtomicUsize>,
    tasks: ConnectionTasks,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            accepted.fetch_add(1, Ordering::SeqCst);
            let storage = storage.clone();
            let task = tokio::spawn(async move {
                let mut hosted =
                    HostedStorage::new(storage, Box::new(BinaryTcpConnection::new(stream)));
                let _ = hosted.run().await;
            });
            tasks.lock().expect("server tasks lock poisoned").push(task);
        }
    })
}

async fn stop_server(task: JoinHandle<()>, tasks: ConnectionTasks) {
    task.abort();
    let _ = task.await;
    let pending = tasks
        .lock()
        .expect("server tasks lock poisoned")
        .drain(..)
        .collect::<Vec<_>>();
    for task in pending {
        task.abort();
        let _ = task.await;
    }
}

#[tokio::test]
async fn sequential_remote_survives_real_server_restart() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    let storage = Arc::new(MemoryStorage::new());
    let accepted = Arc::new(AtomicUsize::new(0));
    let tasks = ConnectionTasks::default();
    let server = spawn_server(listener, storage.clone(), accepted.clone(), tasks.clone());
    let connection = ReconnectingConnection::new(
        move || async move {
            let stream = TcpStream::connect(address).await?;
            let stream = BinaryTcpConnection::try_new(stream)?;
            Ok::<Box<dyn SplittableMessageConnection>, TransportError>(Box::new(stream))
        },
        config(),
    )
    .unwrap();
    connection.start();
    let remote = RemoteStorage::new(
        Box::new(connection.clone()),
        Duration::from_secs(2),
        Duration::from_millis(20),
    );
    wait_until(|| accepted.load(Ordering::SeqCst) == 1).await;
    let path = Path::from(["device"]);

    remote.accept(value_tree(1), path.clone()).await.unwrap();
    let result = tokio::time::timeout(
        Duration::from_secs(2),
        remote.read(Query::new(path.clone())),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(result.samples[0].value, Value::Integer(1));

    let previous = connection.generation();
    stop_server(server, tasks.clone()).await;
    wait_until(|| connection.generation() > previous && !connection.is_open()).await;

    accepted.store(0, Ordering::SeqCst);
    let listener = TcpListener::bind(address).await.unwrap();
    let server = spawn_server(listener, storage, accepted.clone(), tasks.clone());
    wait_until(|| accepted.load(Ordering::SeqCst) == 1 && connection.is_open()).await;

    remote.accept(value_tree(2), path.clone()).await.unwrap();
    let result = tokio::time::timeout(Duration::from_secs(2), remote.read(Query::new(path)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result.samples[0].value, Value::Integer(2));

    connection.stop();
    stop_server(server, tasks).await;
}

#[tokio::test]
async fn pipelined_read_ignores_disconnect_from_before_operation() {
    let (_first_connection, first) = mock(false);
    let (_second_connection, second) = mock(true);
    let connection = ReconnectingConnection::from_factory(
        factory(connections(&[first.clone(), second.clone()])),
        config(),
    )
    .unwrap();
    connection.start();
    wait_until(|| connection.is_open()).await;
    let remote = RemoteStorage::pipelined_with_limits(
        Box::new(connection.clone()),
        Duration::from_secs(1),
        Duration::from_millis(20),
        1,
    );

    let previous = connection.generation();
    first.open.send_replace(false);
    wait_until(|| connection.is_open() && connection.generation() >= previous + 2).await;

    let result = tokio::time::timeout(
        Duration::from_secs(2),
        remote.read(Query::new(Path::from(["a"]))),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(result.samples[0].value, Value::Integer(99));
    connection.stop();
}
