use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::Notify;

use super::RemoteStorage;
use crate::components::ComponentError;
use crate::storage::Query;
use crate::transport::{
    MessageConnection, MessageReceiver, MessageSender, SplittableMessageConnection, TransportError,
};
use crate::{Message, MessageType, Path, Sample, SampleTree, Timestamp, Value};

#[derive(Clone, Copy, Debug)]
enum Mode {
    Sequential,
    Pipelined,
}

enum Incoming {
    Message(Message),
    Delayed(Duration, Message),
    Eof,
    Error,
}

struct Shared {
    incoming: StdMutex<VecDeque<Incoming>>,
    sent: StdMutex<Vec<Message>>,
    request_sent: AtomicBool,
    notify: Notify,
}

struct TestConnection {
    shared: Arc<Shared>,
}

struct TestSender {
    shared: Arc<Shared>,
}

struct TestReceiver {
    shared: Arc<Shared>,
}

fn connection(incoming: Vec<Incoming>) -> (TestConnection, Arc<Shared>) {
    let shared = Arc::new(Shared {
        incoming: StdMutex::new(incoming.into()),
        sent: StdMutex::new(Vec::new()),
        request_sent: AtomicBool::new(false),
        notify: Notify::new(),
    });
    (
        TestConnection {
            shared: shared.clone(),
        },
        shared,
    )
}

fn send(shared: &Shared, message: &Message) -> Result<(), TransportError> {
    shared.sent.lock().unwrap().push(message.clone());
    if message.message_type == MessageType::Request {
        shared.request_sent.store(true, Ordering::Release);
    }
    shared.notify.notify_one();
    Ok(())
}

async fn receive(shared: &Shared) -> Result<Option<Message>, TransportError> {
    loop {
        if shared.request_sent.load(Ordering::Acquire) {
            let next = shared.incoming.lock().unwrap().pop_front();
            match next {
                Some(Incoming::Message(message)) => return Ok(Some(message)),
                Some(Incoming::Delayed(duration, message)) => {
                    tokio::time::sleep(duration).await;
                    return Ok(Some(message));
                }
                Some(Incoming::Eof) => return Ok(None),
                Some(Incoming::Error) => return Err(TransportError::UnexpectedEof),
                None => {}
            }
        }
        shared.notify.notified().await;
    }
}

#[async_trait]
impl MessageConnection for TestConnection {
    async fn send(&mut self, message: &Message) -> Result<(), TransportError> {
        send(&self.shared, message)
    }

    async fn receive(&mut self) -> Result<Option<Message>, TransportError> {
        receive(&self.shared).await
    }
}

impl SplittableMessageConnection for TestConnection {
    fn split(self: Box<Self>) -> (Box<dyn MessageSender>, Box<dyn MessageReceiver>) {
        (
            Box::new(TestSender {
                shared: self.shared.clone(),
            }),
            Box::new(TestReceiver {
                shared: self.shared,
            }),
        )
    }
}

#[async_trait]
impl MessageSender for TestSender {
    async fn send(&mut self, message: &Message) -> Result<(), TransportError> {
        send(&self.shared, message)
    }
}

#[async_trait]
impl MessageReceiver for TestReceiver {
    async fn receive(&mut self) -> Result<Option<Message>, TransportError> {
        receive(&self.shared).await
    }
}

fn sample(index: i64) -> Sample {
    Sample::new(
        Value::Integer(index),
        Some(Timestamp::from_unix_micros(1_700_000_000_000_000 + index)),
    )
}

fn response(value: i64, count: Option<u64>) -> Message {
    let mut message = Message::data(
        Path::from(["a"]),
        SampleTree::of_value(Value::Integer(value), sample(value).timestamp),
    );
    message.id = Some(1);
    message.count = count;
    message
}

fn empty_response(count: Option<u64>) -> Message {
    let mut message = Message::data(Path::from(["a"]), SampleTree::empty());
    message.id = Some(1);
    message.count = count;
    message
}

fn remote(
    mode: Mode,
    connection: TestConnection,
    request_timeout: Duration,
    idle_timeout: Duration,
) -> RemoteStorage {
    match mode {
        Mode::Sequential => RemoteStorage::new(Box::new(connection), request_timeout, idle_timeout),
        Mode::Pipelined => RemoteStorage::pipelined_with_limits(
            Box::new(connection),
            request_timeout,
            idle_timeout,
            4,
        ),
    }
}

async fn read(
    mode: Mode,
    incoming: Vec<Incoming>,
    request_timeout: Duration,
    idle_timeout: Duration,
) -> Result<SampleTree, ComponentError> {
    let (connection, shared) = connection(incoming);
    let remote = remote(mode, connection, request_timeout, idle_timeout);
    let result = remote.read(Query::new(Path::from(["a"]))).await;
    {
        let sent = shared.sent.lock().unwrap();
        assert_eq!(sent.len(), 1, "{mode:?}");
        assert_eq!(sent[0].message_type, MessageType::Request, "{mode:?}");
        assert_eq!(sent[0].id, Some(1), "{mode:?}");
    }
    shared.incoming.lock().unwrap().push_back(Incoming::Eof);
    shared.notify.notify_one();
    drop(remote);
    tokio::task::yield_now().await;
    result
}

fn values(tree: &SampleTree) -> Vec<i64> {
    tree.samples
        .iter()
        .map(|sample| match sample.value {
            Value::Integer(value) => value,
            _ => panic!("expected integer sample"),
        })
        .collect()
}

#[tokio::test]
async fn timeout_returns_empty_best_effort_in_both_modes() {
    for mode in [Mode::Sequential, Mode::Pipelined] {
        let result = read(
            mode,
            Vec::new(),
            Duration::from_millis(20),
            Duration::from_millis(5),
        )
        .await
        .unwrap();
        assert_eq!(result.total_samples(), 0, "{mode:?}");
    }
}

#[tokio::test]
async fn timeout_returns_received_prefix_in_both_modes() {
    for mode in [Mode::Sequential, Mode::Pipelined] {
        let result = read(
            mode,
            vec![
                Incoming::Message(response(1, Some(3))),
                Incoming::Message(response(2, Some(3))),
            ],
            Duration::from_millis(30),
            Duration::from_millis(5),
        )
        .await
        .unwrap();
        assert_eq!(values(&result), vec![2, 1], "{mode:?}");
    }
}

#[tokio::test]
async fn eof_returns_received_prefix_in_both_modes() {
    for mode in [Mode::Sequential, Mode::Pipelined] {
        let result = read(
            mode,
            vec![Incoming::Message(response(1, Some(3))), Incoming::Eof],
            Duration::from_secs(1),
            Duration::from_millis(5),
        )
        .await
        .unwrap();
        assert_eq!(values(&result), vec![1], "{mode:?}");
    }
}

#[tokio::test]
async fn transport_error_is_not_silent_success_in_both_modes() {
    for mode in [Mode::Sequential, Mode::Pipelined] {
        let result = read(
            mode,
            vec![Incoming::Error],
            Duration::from_secs(1),
            Duration::from_millis(5),
        )
        .await;
        assert!(result.is_err(), "{mode:?}");
    }
}

#[tokio::test]
async fn largest_count_controls_completion_in_both_modes() {
    for mode in [Mode::Sequential, Mode::Pipelined] {
        let result = read(
            mode,
            vec![
                Incoming::Message(response(1, Some(2))),
                Incoming::Message(response(2, Some(3))),
                Incoming::Message(response(3, Some(3))),
            ],
            Duration::from_secs(1),
            Duration::from_millis(5),
        )
        .await
        .unwrap();
        assert_eq!(values(&result), vec![3, 2, 1], "{mode:?}");
    }
}

#[tokio::test]
async fn excess_response_is_dropped_in_both_modes() {
    for mode in [Mode::Sequential, Mode::Pipelined] {
        let result = read(
            mode,
            vec![
                Incoming::Message(response(1, Some(1))),
                Incoming::Message(response(2, Some(1))),
            ],
            Duration::from_secs(1),
            Duration::from_millis(5),
        )
        .await
        .unwrap();
        assert_eq!(values(&result), vec![1], "{mode:?}");
    }
}

#[tokio::test]
async fn missing_count_waits_for_a_later_count_in_both_modes() {
    for mode in [Mode::Sequential, Mode::Pipelined] {
        let result = read(
            mode,
            vec![
                Incoming::Message(response(1, None)),
                Incoming::Delayed(Duration::from_millis(20), response(2, Some(2))),
            ],
            Duration::from_millis(500),
            Duration::from_millis(100),
        )
        .await
        .unwrap();
        assert_eq!(values(&result), vec![2, 1], "{mode:?}");
    }
}

#[tokio::test]
async fn missing_count_uses_idle_timeout_for_partial_result_in_both_modes() {
    for mode in [Mode::Sequential, Mode::Pipelined] {
        let started = tokio::time::Instant::now();
        let result = read(
            mode,
            vec![Incoming::Message(response(1, None))],
            Duration::from_millis(500),
            Duration::from_millis(40),
        )
        .await
        .unwrap();
        assert_eq!(values(&result), vec![1], "{mode:?}");
        assert!(
            started.elapsed() >= Duration::from_millis(25),
            "{mode:?} returned before the idle timeout"
        );
    }
}

#[tokio::test]
async fn zero_count_completes_with_an_empty_response_in_both_modes() {
    for mode in [Mode::Sequential, Mode::Pipelined] {
        let result = read(
            mode,
            vec![Incoming::Message(empty_response(Some(0)))],
            Duration::from_secs(1),
            Duration::from_millis(5),
        )
        .await
        .unwrap();
        assert_eq!(result.total_samples(), 0, "{mode:?}");
    }
}

#[tokio::test]
async fn data_without_an_id_is_not_a_response_in_both_modes() {
    for mode in [Mode::Sequential, Mode::Pipelined] {
        let mut update = response(1, None);
        update.id = None;
        let result = read(
            mode,
            vec![
                Incoming::Message(update),
                Incoming::Message(response(2, Some(1))),
            ],
            Duration::from_secs(1),
            Duration::from_millis(5),
        )
        .await
        .unwrap();
        assert_eq!(values(&result), vec![2], "{mode:?}");
    }
}
