use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use super::RemoteStorage;
use crate::adapters::HostedStorage;
use crate::storage::{MemoryStorage, Query, Receiver};
use crate::transport::{
    BinaryTcpConnection, MessageConnection, MessageReceiver, MessageSender,
    SplittableMessageConnection, TransportError,
};
use crate::{Message, MessageType, Path, Sample, SampleTree, Timestamp, Value};

fn sample(index: i64) -> Sample {
    Sample::new(
        Value::Integer(index),
        Some(Timestamp::from_unix_micros(1_700_000_000_000_000 + index)),
    )
}

fn value_tree(index: i64) -> SampleTree {
    SampleTree::of_value(Value::Integer(index), sample(index).timestamp)
}

async fn connected_remote(
    storage: Arc<MemoryStorage>,
    request_timeout: Duration,
) -> (RemoteStorage, JoinHandle<()>) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut hosted = HostedStorage::new(storage, Box::new(BinaryTcpConnection::new(stream)));
        hosted.run().await.unwrap();
    });
    let stream = TcpStream::connect(address).await.unwrap();
    let remote = RemoteStorage::new(
        Box::new(BinaryTcpConnection::new(stream)),
        request_timeout,
        Duration::from_millis(20),
    );
    (remote, server)
}

#[tokio::test]
async fn local_and_remote_storage_work_over_loopback() {
    let local = Arc::new(MemoryStorage::new());
    let (remote, server) = connected_remote(local, Duration::from_secs(1)).await;
    let path = Path::from(["device", "temperature"]);
    let tree = SampleTree::of_value(
        Value::Double(21.5),
        Some(Timestamp::from_unix_seconds(1_700_000_000.0).unwrap()),
    );
    remote.accept(tree, path.clone()).await.unwrap();
    let result = remote.read(Query::new(path.clone())).await.unwrap();
    assert_eq!(result.samples.len(), 1);
    assert_eq!(result.samples[0].value, Value::Double(21.5));

    remote.delete(Query::new(path.clone())).await.unwrap();
    let result = remote.read(Query::new(path)).await.unwrap();
    assert!(result.samples.is_empty());
    drop(remote);
    server.await.unwrap();
}

#[tokio::test]
async fn large_responses_are_split_and_collected_over_loopback() {
    let local = Arc::new(MemoryStorage::new());
    let path = Path::from(["device", "history"]);
    let samples = (0..6000).map(sample).collect();
    local
        .accept(
            &SampleTree {
                samples,
                children: BTreeMap::new(),
            },
            &path,
        )
        .unwrap();
    let (remote, server) = connected_remote(local, Duration::from_secs(5)).await;
    let result = remote.read(Query::new(path)).await.unwrap();
    assert_eq!(result.total_samples(), 6000);
    assert_eq!(result.samples[0].value, Value::Integer(5999));
    assert_eq!(result.samples[5999].value, Value::Integer(0));
    drop(remote);
    server.await.unwrap();
}

#[tokio::test]
async fn mixed_small_and_large_workloads_make_progress() {
    let (remote, server) =
        connected_remote(Arc::new(MemoryStorage::new()), Duration::from_secs(5)).await;
    let large_path = Path::from(["large"]);
    for start in (0..6000).step_by(256) {
        let end = (start + 256).min(6000);
        let samples = (start..end).map(sample).collect();
        remote
            .accept(
                SampleTree {
                    samples,
                    children: BTreeMap::new(),
                },
                large_path.clone(),
            )
            .await
            .unwrap();

        let mut small_path = Path::from(["devices"]);
        small_path.push(format!("device-{start}"));
        remote
            .accept(value_tree(start), small_path.clone())
            .await
            .unwrap();
        let small = remote.read(Query::new(small_path)).await.unwrap();
        assert_eq!(small.samples[0].value, Value::Integer(start));
    }
    let large = remote.read(Query::new(large_path)).await.unwrap();
    assert_eq!(large.total_samples(), 6000);
    drop(remote);
    server.await.unwrap();
}

struct ScriptedShared {
    incoming: StdMutex<VecDeque<Message>>,
    sent: Arc<StdMutex<Vec<Message>>>,
    request_sent: Notify,
    responded: AtomicBool,
}

struct ScriptedConnection {
    shared: Arc<ScriptedShared>,
}

struct ScriptedSender {
    shared: Arc<ScriptedShared>,
}

struct ScriptedReceiver {
    shared: Arc<ScriptedShared>,
}

impl ScriptedConnection {
    fn new(incoming: VecDeque<Message>, sent: Arc<StdMutex<Vec<Message>>>) -> Self {
        Self {
            shared: Arc::new(ScriptedShared {
                incoming: StdMutex::new(incoming),
                sent,
                request_sent: Notify::new(),
                responded: AtomicBool::new(false),
            }),
        }
    }
}

fn send_scripted(shared: &ScriptedShared, message: &Message) -> Result<(), TransportError> {
    shared.sent.lock().unwrap().push(message.clone());
    if message.message_type == MessageType::Request {
        shared.responded.store(true, Ordering::Release);
        shared.request_sent.notify_one();
    }
    Ok(())
}

async fn receive_scripted(shared: &ScriptedShared) -> Result<Option<Message>, TransportError> {
    loop {
        if shared.responded.load(Ordering::Acquire) {
            let message = shared.incoming.lock().unwrap().pop_front();
            if let Some(message) = message {
                return Ok(Some(message));
            }
        }
        shared.request_sent.notified().await;
    }
}

#[async_trait]
impl MessageConnection for ScriptedConnection {
    async fn send(&mut self, message: &Message) -> Result<(), TransportError> {
        send_scripted(&self.shared, message)
    }

    async fn receive(&mut self) -> Result<Option<Message>, TransportError> {
        receive_scripted(&self.shared).await
    }
}

impl SplittableMessageConnection for ScriptedConnection {
    fn split(self: Box<Self>) -> (Box<dyn MessageSender>, Box<dyn MessageReceiver>) {
        (
            Box::new(ScriptedSender {
                shared: self.shared.clone(),
            }),
            Box::new(ScriptedReceiver {
                shared: self.shared.clone(),
            }),
        )
    }
}

#[async_trait]
impl MessageSender for ScriptedSender {
    async fn send(&mut self, message: &Message) -> Result<(), TransportError> {
        send_scripted(&self.shared, message)
    }
}

#[async_trait]
impl MessageReceiver for ScriptedReceiver {
    async fn receive(&mut self) -> Result<Option<Message>, TransportError> {
        receive_scripted(&self.shared).await
    }
}

#[tokio::test]
async fn remote_collects_split_responses() {
    let sent = Arc::new(StdMutex::new(Vec::new()));
    let mut first = Message::data(Path::from(["a", "b"]), value_tree(2));
    first.id = Some(1);
    first.count = Some(2);
    let mut second = Message::data(Path::from(["a"]), value_tree(1));
    second.id = Some(1);
    second.count = Some(2);
    let connection = ScriptedConnection::new(VecDeque::from([first, second]), sent.clone());
    let remote = RemoteStorage::new(
        Box::new(connection),
        Duration::from_secs(1),
        Duration::from_millis(10),
    );
    let result = remote.read(Query::new(Path::from(["a"]))).await.unwrap();
    assert_eq!(result.samples.len(), 1);
    assert_eq!(result.samples[0].value, Value::Integer(1));
    assert_eq!(result.children["b"].samples[0].value, Value::Integer(2));
    let sent = sent.lock().unwrap();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].message_type, MessageType::Request);
    assert_eq!(sent[0].id, Some(1));
}

#[tokio::test]
async fn remote_accepts_a_response_above_the_requested_path() {
    let sent = Arc::new(StdMutex::new(Vec::new()));
    let mut root = SampleTree::empty();
    root.children.insert("a".to_owned(), value_tree(1));
    let mut response = Message::data(Path::empty(), root);
    response.id = Some(1);
    let connection = ScriptedConnection::new(VecDeque::from([response]), sent);
    let remote = RemoteStorage::new(
        Box::new(connection),
        Duration::from_secs(1),
        Duration::from_millis(10),
    );
    let result = remote.read(Query::new(Path::from(["a"]))).await.unwrap();
    assert_eq!(result.samples.len(), 1);
    assert_eq!(result.samples[0].value, Value::Integer(1));
}

struct PipelineShared {
    sent: Arc<StdMutex<Vec<Message>>>,
    incoming: StdMutex<VecDeque<Message>>,
    prepared: AtomicBool,
    notify: Notify,
}

struct PipelineConnection {
    shared: Arc<PipelineShared>,
}

struct PipelineSender {
    shared: Arc<PipelineShared>,
}

struct PipelineReceiver {
    shared: Arc<PipelineShared>,
}

impl PipelineConnection {
    fn new(sent: Arc<StdMutex<Vec<Message>>>) -> Self {
        Self {
            shared: Arc::new(PipelineShared {
                sent,
                incoming: StdMutex::new(VecDeque::new()),
                prepared: AtomicBool::new(false),
                notify: Notify::new(),
            }),
        }
    }
}

fn prepare_pipeline(shared: &PipelineShared) {
    let sent = shared.sent.lock().unwrap().clone();
    let request = |path: &str| {
        sent.iter()
            .find(|message| {
                message.message_type == MessageType::Request && message.path == Path::from([path])
            })
            .unwrap()
            .clone()
    };
    let large = request("large");
    let small_a = request("small-a");
    let small_b = request("small-b");
    let response = |request: &Message, samples: Vec<Sample>, count: u64| {
        let mut message = Message::data(
            request.path.clone(),
            SampleTree {
                samples,
                children: BTreeMap::new(),
            },
        );
        message.id = request.id;
        message.count = Some(count);
        message
    };
    *shared.incoming.lock().unwrap() = VecDeque::from([
        response(&small_b, vec![sample(20)], 1),
        response(&large, vec![sample(1), sample(2)], 2),
        response(&small_a, vec![sample(10)], 1),
        response(&large, vec![sample(3), sample(4)], 2),
    ]);
    shared.prepared.store(true, Ordering::Release);
}

fn send_pipeline(shared: &PipelineShared, message: &Message) -> Result<(), TransportError> {
    shared.sent.lock().unwrap().push(message.clone());
    shared.notify.notify_one();
    Ok(())
}

async fn receive_pipeline(shared: &PipelineShared) -> Result<Option<Message>, TransportError> {
    loop {
        let request_count = shared
            .sent
            .lock()
            .unwrap()
            .iter()
            .filter(|message| message.message_type == MessageType::Request)
            .count();
        if !shared.prepared.load(Ordering::Acquire) && request_count == 3 {
            prepare_pipeline(shared);
        }
        let message = shared.incoming.lock().unwrap().pop_front();
        if let Some(message) = message {
            return Ok(Some(message));
        }
        shared.notify.notified().await;
    }
}

#[async_trait]
impl MessageConnection for PipelineConnection {
    async fn send(&mut self, message: &Message) -> Result<(), TransportError> {
        send_pipeline(&self.shared, message)
    }

    async fn receive(&mut self) -> Result<Option<Message>, TransportError> {
        receive_pipeline(&self.shared).await
    }
}

impl SplittableMessageConnection for PipelineConnection {
    fn split(self: Box<Self>) -> (Box<dyn MessageSender>, Box<dyn MessageReceiver>) {
        (
            Box::new(PipelineSender {
                shared: self.shared.clone(),
            }),
            Box::new(PipelineReceiver {
                shared: self.shared.clone(),
            }),
        )
    }
}

#[async_trait]
impl MessageSender for PipelineSender {
    async fn send(&mut self, message: &Message) -> Result<(), TransportError> {
        send_pipeline(&self.shared, message)
    }
}

#[async_trait]
impl MessageReceiver for PipelineReceiver {
    async fn receive(&mut self) -> Result<Option<Message>, TransportError> {
        receive_pipeline(&self.shared).await
    }
}

#[tokio::test]
async fn pipelines_out_of_order_and_interleaved_split_responses() {
    let sent = Arc::new(StdMutex::new(Vec::new()));
    let remote = RemoteStorage::pipelined_with_limits(
        Box::new(PipelineConnection::new(sent.clone())),
        Duration::from_secs(1),
        Duration::from_millis(10),
        3,
    );
    let (large, small_a, small_b) = tokio::time::timeout(Duration::from_secs(1), async {
        tokio::join!(
            remote.read(Query::new(Path::from(["large"]))),
            remote.read(Query::new(Path::from(["small-a"]))),
            remote.read(Query::new(Path::from(["small-b"]))),
        )
    })
    .await
    .unwrap();
    assert_eq!(large.unwrap().total_samples(), 4);
    assert_eq!(small_a.unwrap().samples[0].value, Value::Integer(10));
    assert_eq!(small_b.unwrap().samples[0].value, Value::Integer(20));
    assert_eq!(
        sent.lock()
            .unwrap()
            .iter()
            .filter(|message| message.message_type == MessageType::Request)
            .count(),
        3
    );
}

struct ControlledShared {
    requests: Arc<AtomicUsize>,
    request_notify: Arc<Notify>,
    releases: Arc<AtomicUsize>,
    release_notify: Arc<Notify>,
    incoming: StdMutex<VecDeque<Message>>,
    released: AtomicUsize,
}

struct ControlledConnection {
    shared: Arc<ControlledShared>,
}

struct ControlledSender {
    shared: Arc<ControlledShared>,
}

struct ControlledReceiver {
    shared: Arc<ControlledShared>,
}

fn send_controlled(shared: &ControlledShared, message: &Message) -> Result<(), TransportError> {
    if message.message_type == MessageType::Request {
        shared.requests.fetch_add(1, Ordering::SeqCst);
        shared.request_notify.notify_one();
    }
    Ok(())
}

async fn receive_controlled(shared: &ControlledShared) -> Result<Option<Message>, TransportError> {
    loop {
        if shared.released.load(Ordering::SeqCst) < shared.releases.load(Ordering::SeqCst) {
            let message = shared.incoming.lock().unwrap().pop_front();
            if let Some(message) = message {
                shared.released.fetch_add(1, Ordering::SeqCst);
                return Ok(Some(message));
            }
        }
        shared.release_notify.notified().await;
    }
}

#[async_trait]
impl MessageConnection for ControlledConnection {
    async fn send(&mut self, message: &Message) -> Result<(), TransportError> {
        send_controlled(&self.shared, message)
    }

    async fn receive(&mut self) -> Result<Option<Message>, TransportError> {
        receive_controlled(&self.shared).await
    }
}

impl SplittableMessageConnection for ControlledConnection {
    fn split(self: Box<Self>) -> (Box<dyn MessageSender>, Box<dyn MessageReceiver>) {
        (
            Box::new(ControlledSender {
                shared: self.shared.clone(),
            }),
            Box::new(ControlledReceiver {
                shared: self.shared.clone(),
            }),
        )
    }
}

#[async_trait]
impl MessageSender for ControlledSender {
    async fn send(&mut self, message: &Message) -> Result<(), TransportError> {
        send_controlled(&self.shared, message)
    }
}

#[async_trait]
impl MessageReceiver for ControlledReceiver {
    async fn receive(&mut self) -> Result<Option<Message>, TransportError> {
        receive_controlled(&self.shared).await
    }
}

async fn wait_for_count(count: &AtomicUsize, notify: &Notify, target: usize) {
    tokio::time::timeout(Duration::from_secs(1), async {
        while count.load(Ordering::SeqCst) < target {
            notify.notified().await;
        }
    })
    .await
    .unwrap();
}

fn controlled_connection() -> (
    ControlledConnection,
    Arc<AtomicUsize>,
    Arc<Notify>,
    Arc<AtomicUsize>,
    Arc<Notify>,
) {
    let requests = Arc::new(AtomicUsize::new(0));
    let request_notify = Arc::new(Notify::new());
    let releases = Arc::new(AtomicUsize::new(0));
    let release_notify = Arc::new(Notify::new());
    let mut first = Message::data(Path::from(["a"]), value_tree(1));
    first.id = Some(1);
    first.count = Some(1);
    let mut second = Message::data(Path::from(["b"]), value_tree(2));
    second.id = Some(2);
    second.count = Some(1);
    (
        ControlledConnection {
            shared: Arc::new(ControlledShared {
                requests: requests.clone(),
                request_notify: request_notify.clone(),
                releases: releases.clone(),
                release_notify: release_notify.clone(),
                incoming: StdMutex::new(VecDeque::from([first, second])),
                released: AtomicUsize::new(0),
            }),
        },
        requests,
        request_notify,
        releases,
        release_notify,
    )
}

#[tokio::test]
async fn default_mode_remains_serialized() {
    let (connection, requests, request_notify, releases, release_notify) = controlled_connection();
    let remote = RemoteStorage::new(
        Box::new(connection),
        Duration::from_secs(1),
        Duration::from_millis(10),
    );
    let first_remote = remote.clone();
    let first = tokio::spawn(async move { first_remote.read(Query::new(Path::from(["a"]))).await });
    wait_for_count(&requests, &request_notify, 1).await;

    let second_remote = remote.clone();
    let second =
        tokio::spawn(async move { second_remote.read(Query::new(Path::from(["b"]))).await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(requests.load(Ordering::SeqCst), 1);

    releases.fetch_add(1, Ordering::SeqCst);
    release_notify.notify_one();
    wait_for_count(&requests, &request_notify, 2).await;
    releases.fetch_add(1, Ordering::SeqCst);
    release_notify.notify_one();
    let first = first.await.unwrap().unwrap();
    let second = second.await.unwrap().unwrap();
    assert_eq!(first.samples[0].value, Value::Integer(1));
    assert_eq!(second.samples[0].value, Value::Integer(2));
}

#[tokio::test]
async fn in_flight_limit_backpressures_additional_reads() {
    let (connection, requests, request_notify, releases, release_notify) = controlled_connection();
    let remote = RemoteStorage::pipelined_with_limits(
        Box::new(connection),
        Duration::from_secs(1),
        Duration::from_millis(10),
        1,
    );
    let first_remote = remote.clone();
    let first = tokio::spawn(async move { first_remote.read(Query::new(Path::from(["a"]))).await });
    wait_for_count(&requests, &request_notify, 1).await;

    let second_remote = remote.clone();
    let second_started = Arc::new(Notify::new());
    let started = second_started.clone();
    let second = tokio::spawn(async move {
        started.notify_one();
        second_remote.read(Query::new(Path::from(["b"]))).await
    });
    second_started.notified().await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(requests.load(Ordering::SeqCst), 1);

    releases.fetch_add(1, Ordering::SeqCst);
    release_notify.notify_one();
    wait_for_count(&requests, &request_notify, 2).await;
    releases.fetch_add(1, Ordering::SeqCst);
    release_notify.notify_one();

    let first = tokio::time::timeout(Duration::from_secs(1), first)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let second = tokio::time::timeout(Duration::from_secs(1), second)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(first.samples[0].value, Value::Integer(1));
    assert_eq!(second.samples[0].value, Value::Integer(2));
}

#[tokio::test]
async fn cancelled_read_retains_its_slot_until_the_response() {
    let (connection, requests, request_notify, releases, release_notify) = controlled_connection();
    let remote = RemoteStorage::pipelined_with_limits(
        Box::new(connection),
        Duration::from_secs(1),
        Duration::from_millis(10),
        1,
    );
    let first_remote = remote.clone();
    let first = tokio::spawn(async move { first_remote.read(Query::new(Path::from(["a"]))).await });
    wait_for_count(&requests, &request_notify, 1).await;
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());

    let second_remote = remote.clone();
    let second_started = Arc::new(Notify::new());
    let started = second_started.clone();
    let second = tokio::spawn(async move {
        started.notify_one();
        second_remote.read(Query::new(Path::from(["b"]))).await
    });
    second_started.notified().await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(requests.load(Ordering::SeqCst), 1);

    releases.fetch_add(1, Ordering::SeqCst);
    release_notify.notify_one();
    wait_for_count(&requests, &request_notify, 2).await;
    releases.fetch_add(1, Ordering::SeqCst);
    release_notify.notify_one();
    let second = tokio::time::timeout(Duration::from_secs(1), second)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(second.samples[0].value, Value::Integer(2));
}

#[tokio::test]
async fn late_responses_are_dropped_after_timeout() {
    let (connection, requests, request_notify, releases, release_notify) = controlled_connection();
    let remote = RemoteStorage::pipelined_with_limits(
        Box::new(connection),
        Duration::from_millis(30),
        Duration::from_millis(10),
        2,
    );
    let first_remote = remote.clone();
    let first = tokio::spawn(async move { first_remote.read(Query::new(Path::from(["a"]))).await });
    wait_for_count(&requests, &request_notify, 1).await;
    let first = first.await.unwrap().unwrap();
    assert!(first.samples.is_empty());

    releases.fetch_add(1, Ordering::SeqCst);
    release_notify.notify_one();
    let second_remote = remote.clone();
    let second =
        tokio::spawn(async move { second_remote.read(Query::new(Path::from(["b"]))).await });
    wait_for_count(&requests, &request_notify, 2).await;
    releases.fetch_add(1, Ordering::SeqCst);
    release_notify.notify_one();
    let second = tokio::time::timeout(Duration::from_secs(1), second)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(second.samples[0].value, Value::Integer(2));
}

#[tokio::test]
async fn request_timeout_returns_the_partial_result() {
    let (connection, requests, request_notify, _, _) = controlled_connection();
    let remote = RemoteStorage::pipelined_with_limits(
        Box::new(connection),
        Duration::from_millis(30),
        Duration::from_millis(10),
        1,
    );
    let read = tokio::spawn(async move { remote.read(Query::new(Path::from(["a"]))).await });
    wait_for_count(&requests, &request_notify, 1).await;
    let result = tokio::time::timeout(Duration::from_secs(1), read)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(result.samples.is_empty());
}
