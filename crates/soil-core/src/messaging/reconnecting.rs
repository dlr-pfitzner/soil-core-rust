use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::{Mutex, Notify, mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use super::connection::{
    MessageConnection, MessageReceiver, MessageSender, SplittableMessageConnection,
};
use crate::Message;
use crate::transport::TransportError;

pub type ConnectionFuture = Pin<
    Box<
        dyn Future<Output = Result<Box<dyn SplittableMessageConnection>, TransportError>>
            + Send
            + 'static,
    >,
>;
pub type ConnectionFactory = Arc<dyn Fn() -> ConnectionFuture + Send + Sync + 'static>;

type OnOpenFuture = Pin<Box<dyn Future<Output = Result<(), TransportError>> + Send + 'static>>;
type OnOpenCallback = Arc<dyn Fn() -> OnOpenFuture + Send + Sync + 'static>;
type OnCloseCallback = Arc<dyn Fn() + Send + Sync + 'static>;

#[derive(Clone, Debug)]
pub struct ReconnectingConfig {
    pub retry_interval: Duration,
    pub max_retry_interval: Duration,
    pub retry_backoff: f64,
    pub max_queue_size: Option<usize>,
    pub max_queue_age: Option<Duration>,
}

impl Default for ReconnectingConfig {
    fn default() -> Self {
        Self {
            retry_interval: Duration::from_secs(5),
            max_retry_interval: Duration::from_secs(60),
            retry_backoff: 2.0,
            max_queue_size: Some(1000),
            max_queue_age: None,
        }
    }
}

impl ReconnectingConfig {
    fn validate(&self) -> Result<(), TransportError> {
        if self.retry_interval.is_zero() {
            return Err(TransportError::InvalidConfiguration(
                "retry_interval must be positive".to_owned(),
            ));
        }
        if !self.retry_backoff.is_finite() || self.retry_backoff < 1.0 {
            return Err(TransportError::InvalidConfiguration(
                "retry_backoff must be finite and at least 1.0".to_owned(),
            ));
        }
        if self.max_queue_size == Some(0) {
            return Err(TransportError::InvalidConfiguration(
                "max_queue_size must be at least 1 or None".to_owned(),
            ));
        }
        if self.max_queue_age.is_some_and(|age| age.is_zero()) {
            return Err(TransportError::InvalidConfiguration(
                "max_queue_age must be positive or None".to_owned(),
            ));
        }
        Ok(())
    }

    pub(crate) fn retry_delay(&self, failed_attempts: u32) -> Duration {
        let maximum = self.max_retry_interval.max(self.retry_interval);
        let exponent = failed_attempts.saturating_sub(1);
        let seconds = self.retry_interval.as_secs_f64() * self.retry_backoff.powf(exponent.into());
        if !seconds.is_finite() || seconds >= maximum.as_secs_f64() {
            maximum
        } else {
            Duration::from_secs_f64(seconds)
        }
    }
}

struct QueuedMessage {
    enqueued: Instant,
    message: Message,
    response: bool,
}

enum Event {
    Message(Message),
    Disconnected(String),
}

enum Incoming {
    Message(Message),
    Disconnected { generation: u64, reason: String },
}

struct Inner {
    config: ReconnectingConfig,
    factory: ConnectionFactory,
    queue: StdMutex<VecDeque<QueuedMessage>>,
    queue_notify: Notify,
    incoming_tx: mpsc::Sender<Incoming>,
    incoming_rx: Mutex<mpsc::Receiver<Incoming>>,
    running: AtomicBool,
    connected: AtomicBool,
    stop_requested: AtomicBool,
    stop_tx: watch::Sender<bool>,
    generation: AtomicU64,
    reported_disconnect: AtomicU64,
    task: StdMutex<Option<JoinHandle<()>>>,
    read_task: StdMutex<Option<JoinHandle<()>>>,
    on_open: StdMutex<Option<OnOpenCallback>>,
    on_open_task: StdMutex<Option<JoinHandle<()>>>,
    on_close: StdMutex<Option<OnCloseCallback>>,
}

impl Inner {
    fn new(factory: ConnectionFactory, config: ReconnectingConfig) -> Self {
        let (incoming_tx, incoming_rx) = mpsc::channel(64);
        let (stop_tx, _) = watch::channel(false);
        Self {
            config,
            factory,
            queue: StdMutex::new(VecDeque::new()),
            queue_notify: Notify::new(),
            incoming_tx,
            incoming_rx: Mutex::new(incoming_rx),
            running: AtomicBool::new(false),
            connected: AtomicBool::new(false),
            stop_requested: AtomicBool::new(false),
            stop_tx,
            generation: AtomicU64::new(0),
            reported_disconnect: AtomicU64::new(0),
            task: StdMutex::new(None),
            read_task: StdMutex::new(None),
            on_open: StdMutex::new(None),
            on_open_task: StdMutex::new(None),
            on_close: StdMutex::new(None),
        }
    }

    fn enqueue(&self, message: Message, response: bool) {
        let mut queue = self.queue.lock().expect("reconnect queue lock poisoned");
        if let Some(maximum) = self.config.max_queue_size {
            while queue.len() >= maximum {
                queue.pop_front();
            }
        }
        queue.push_back(QueuedMessage {
            enqueued: Instant::now(),
            message,
            response,
        });
        drop(queue);
        self.queue_notify.notify_one();
    }

    fn queued_message_count(&self) -> usize {
        self.queue
            .lock()
            .expect("reconnect queue lock poisoned")
            .len()
    }

    fn is_expired(&self, message: &QueuedMessage) -> bool {
        self.config
            .max_queue_age
            .is_some_and(|maximum| message.enqueued.elapsed() > maximum)
    }

    fn expire(&self, pending: &mut Option<QueuedMessage>) {
        if pending
            .as_ref()
            .is_some_and(|message| self.is_expired(message))
        {
            *pending = None;
        }
        self.queue
            .lock()
            .expect("reconnect queue lock poisoned")
            .retain(|message| !self.is_expired(message));
    }

    fn pop(&self, pending: &mut Option<QueuedMessage>) {
        self.expire(pending);
        if pending.is_some() {
            return;
        }
        let mut queue = self.queue.lock().expect("reconnect queue lock poisoned");
        while let Some(message) = queue.pop_front() {
            if !self.is_expired(&message) {
                *pending = Some(message);
                break;
            }
        }
    }

    fn start_on_open(&self) {
        let callback = self.on_open.lock().expect("on_open lock poisoned").clone();
        let Some(callback) = callback else {
            return;
        };
        let previous = self
            .on_open_task
            .lock()
            .expect("on_open task lock poisoned")
            .take();
        if let Some(previous) = previous {
            previous.abort();
        }
        let task = tokio::spawn(async move {
            let _ = callback().await;
        });
        *self
            .on_open_task
            .lock()
            .expect("on_open task lock poisoned") = Some(task);
    }

    fn stop(&self) {
        if !self.running.swap(false, Ordering::AcqRel) {
            return;
        }
        self.stop_requested.store(true, Ordering::Release);
        self.connected.store(false, Ordering::Release);
        self.generation.fetch_add(1, Ordering::AcqRel);
        self.stop_tx.send_replace(true);
        self.queue_notify.notify_one();

        let task = self
            .task
            .lock()
            .expect("connection task lock poisoned")
            .take();
        if let Some(task) = task {
            task.abort();
        }
        let read_task = self
            .read_task
            .lock()
            .expect("receiver task lock poisoned")
            .take();
        if let Some(task) = read_task {
            task.abort();
        }
        let on_open_task = self
            .on_open_task
            .lock()
            .expect("on_open task lock poisoned")
            .take();
        if let Some(task) = on_open_task {
            task.abort();
        }
        let on_close = self
            .on_close
            .lock()
            .expect("on_close lock poisoned")
            .clone();
        if let Some(on_close) = on_close {
            on_close();
        }
    }

    async fn receive(&self) -> Result<Option<Message>, TransportError> {
        loop {
            if self.stop_requested.load(Ordering::Acquire) {
                return Err(TransportError::Closed);
            }
            let mut stop = self.stop_tx.subscribe();
            let event = {
                let mut incoming = self.incoming_rx.lock().await;
                tokio::select! {
                    _ = stop.changed() => None,
                    event = incoming.recv() => event,
                }
            };
            if self.stop_requested.load(Ordering::Acquire) {
                return Err(TransportError::Closed);
            }
            match event {
                Some(Incoming::Message(message)) => return Ok(Some(message)),
                Some(Incoming::Disconnected { generation, reason }) => {
                    let previous = self
                        .reported_disconnect
                        .fetch_max(generation, Ordering::AcqRel);
                    if previous < generation {
                        return Err(TransportError::Reconnect { generation, reason });
                    }
                }
                None => return Err(TransportError::Closed),
            }
        }
    }

    async fn forward(&self, event: Incoming, stop: &mut watch::Receiver<bool>) -> bool {
        if self.stop_requested.load(Ordering::Acquire) {
            return true;
        }
        tokio::select! {
            _ = stop.changed() => true,
            result = self.incoming_tx.send(event) => result.is_err(),
        }
    }

    fn mark_disconnected(&self) {
        self.connected.store(false, Ordering::Release);
        self.generation.fetch_add(1, Ordering::AcqRel);
    }

    async fn drive_generation(
        &self,
        generation: u64,
        mut sender: Box<dyn MessageSender>,
        mut events: mpsc::Receiver<Event>,
        pending: &mut Option<QueuedMessage>,
        stop: &mut watch::Receiver<bool>,
    ) {
        let mut expiration = tokio::time::interval(Duration::from_millis(50));
        expiration.tick().await;
        loop {
            if self.stop_requested.load(Ordering::Acquire) {
                return;
            }
            self.pop(pending);
            if pending.is_some() {
                let result = {
                    let queued = pending.as_ref().expect("pending message missing");
                    let send = if queued.response {
                        sender.send_response(&queued.message)
                    } else {
                        sender.send(&queued.message)
                    };
                    tokio::select! {
                        _ = stop.changed() => return,
                        result = send => result,
                    }
                };
                match result {
                    Ok(()) => {
                        *pending = None;
                        continue;
                    }
                    Err(error) if should_retry(&error) => {
                        self.mark_disconnected();
                        self.forward(
                            Incoming::Disconnected {
                                generation,
                                reason: error.to_string(),
                            },
                            stop,
                        )
                        .await;
                        return;
                    }
                    Err(_) => {
                        *pending = None;
                        continue;
                    }
                }
            }
            tokio::select! {
                _ = stop.changed() => return,
                _ = self.queue_notify.notified() => {},
                _ = expiration.tick() => self.expire(pending),
                event = events.recv() => {
                    match event {
                        Some(Event::Message(message)) => {
                            if self.forward(Incoming::Message(message), stop).await {
                                return;
                            }
                        }
                        Some(Event::Disconnected(reason)) => {
                            self.mark_disconnected();
                            self.forward(Incoming::Disconnected { generation, reason }, stop).await;
                            return;
                        }
                        None => {
                            self.mark_disconnected();
                            self.forward(
                                Incoming::Disconnected {
                                    generation,
                                    reason: "receiver stopped".to_owned(),
                                },
                                stop,
                            )
                            .await;
                            return;
                        }
                    }
                }
            }
        }
    }

    async fn run(self: Arc<Self>) {
        let mut stop = self.stop_tx.subscribe();
        let mut pending = None;
        let mut failures = 0u32;
        loop {
            if self.stop_requested.load(Ordering::Acquire) {
                break;
            }
            self.expire(&mut pending);
            let connect = (self.factory)();
            tokio::pin!(connect);
            let mut expiration = tokio::time::interval(Duration::from_millis(50));
            expiration.tick().await;
            let result = loop {
                tokio::select! {
                    _ = stop.changed() => return,
                    result = &mut connect => break result,
                    _ = expiration.tick() => self.expire(&mut pending),
                }
            };
            match result {
                Ok(connection) => {
                    failures = 0;
                    let (sender, receiver) = connection.split();
                    let generation = self.generation.fetch_add(1, Ordering::AcqRel) + 1;
                    let (event_tx, event_rx) = mpsc::channel(64);
                    let read_task = tokio::spawn(read_pump(receiver, event_tx));
                    *self.read_task.lock().expect("receiver task lock poisoned") = Some(read_task);
                    self.connected.store(true, Ordering::Release);
                    self.start_on_open();
                    self.drive_generation(generation, sender, event_rx, &mut pending, &mut stop)
                        .await;
                    self.connected.store(false, Ordering::Release);
                    let read_task = self
                        .read_task
                        .lock()
                        .expect("receiver task lock poisoned")
                        .take();
                    if let Some(task) = read_task {
                        task.abort();
                    }
                }
                Err(_) => {
                    failures = failures.saturating_add(1);
                    let deadline = Instant::now() + self.config.retry_delay(failures);
                    loop {
                        self.expire(&mut pending);
                        let now = Instant::now();
                        if now >= deadline {
                            break;
                        }
                        let sleep =
                            tokio::time::sleep_until(deadline.min(now + Duration::from_millis(50)));
                        tokio::select! {
                            _ = stop.changed() => return,
                            _ = sleep => {},
                        }
                    }
                }
            }
            if self.stop_requested.load(Ordering::Acquire) {
                break;
            }
        }
        self.connected.store(false, Ordering::Release);
    }
}

fn should_retry(error: &TransportError) -> bool {
    matches!(
        error,
        TransportError::Io(_)
            | TransportError::UnexpectedEof
            | TransportError::Closed
            | TransportError::Reconnect { .. }
            | TransportError::Connect(_)
    )
}

async fn read_pump(mut receiver: Box<dyn MessageReceiver>, events: mpsc::Sender<Event>) {
    loop {
        match receiver.receive().await {
            Ok(Some(message)) => {
                if events.send(Event::Message(message)).await.is_err() {
                    return;
                }
            }
            Ok(None) => {
                let _ = events
                    .send(Event::Disconnected("connection closed".to_owned()))
                    .await;
                return;
            }
            Err(error) => {
                let _ = events.send(Event::Disconnected(error.to_string())).await;
                return;
            }
        }
    }
}

#[derive(Clone)]
pub struct ReconnectingConnection {
    inner: Arc<Inner>,
}

impl ReconnectingConnection {
    pub fn new<F, Fut>(connect: F, config: ReconnectingConfig) -> Result<Self, TransportError>
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Box<dyn SplittableMessageConnection>, TransportError>>
            + Send
            + 'static,
    {
        let factory: ConnectionFactory = Arc::new(move || Box::pin(connect()) as ConnectionFuture);
        Self::from_factory(factory, config)
    }

    pub fn from_factory(
        factory: ConnectionFactory,
        config: ReconnectingConfig,
    ) -> Result<Self, TransportError> {
        config.validate()?;
        Ok(Self {
            inner: Arc::new(Inner::new(factory, config)),
        })
    }

    pub fn start(&self) {
        if self.inner.running.swap(true, Ordering::AcqRel) {
            return;
        }
        self.inner.stop_requested.store(false, Ordering::Release);
        self.inner.connected.store(false, Ordering::Release);
        let inner = self.inner.clone();
        let task = tokio::runtime::Handle::try_current()
            .expect("ReconnectingConnection must be started within a Tokio runtime")
            .spawn(async move { inner.run().await });
        *self
            .inner
            .task
            .lock()
            .expect("connection task lock poisoned") = Some(task);
    }

    pub fn stop(&self) {
        self.inner.stop();
    }

    pub fn is_open(&self) -> bool {
        self.inner.running.load(Ordering::Acquire) && self.inner.connected.load(Ordering::Acquire)
    }

    pub fn queued_message_count(&self) -> usize {
        self.inner.queued_message_count()
    }

    pub fn on_open<F, Fut>(&self, callback: F)
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), TransportError>> + Send + 'static,
    {
        let callback: OnOpenCallback = Arc::new(move || Box::pin(callback()) as OnOpenFuture);
        *self.inner.on_open.lock().expect("on_open lock poisoned") = Some(callback);
    }

    pub fn on_close<F>(&self, callback: F)
    where
        F: Fn() + Send + Sync + 'static,
    {
        *self.inner.on_close.lock().expect("on_close lock poisoned") = Some(Arc::new(callback));
    }

    pub async fn send(&self, message: Message) -> Result<(), TransportError> {
        if self.inner.stop_requested.load(Ordering::Acquire) {
            return Err(TransportError::Closed);
        }
        self.inner.enqueue(message, false);
        Ok(())
    }

    pub async fn send_response(&self, message: Message) -> Result<(), TransportError> {
        if self.inner.stop_requested.load(Ordering::Acquire) {
            return Err(TransportError::Closed);
        }
        self.inner.enqueue(message, true);
        Ok(())
    }

    pub async fn receive(&self) -> Result<Option<Message>, TransportError> {
        self.inner.receive().await
    }
}

#[async_trait]
impl MessageConnection for ReconnectingConnection {
    async fn send(&mut self, message: &Message) -> Result<(), TransportError> {
        ReconnectingConnection::send(self, message.clone()).await
    }

    async fn receive(&mut self) -> Result<Option<Message>, TransportError> {
        ReconnectingConnection::receive(self).await
    }

    async fn send_response(&mut self, message: &Message) -> Result<(), TransportError> {
        ReconnectingConnection::send_response(self, message.clone()).await
    }

    fn generation(&self) -> u64 {
        self.inner.generation.load(Ordering::Acquire)
    }

    fn is_open(&self) -> bool {
        ReconnectingConnection::is_open(self)
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        self.stop();
        Ok(())
    }
}

pub struct ReconnectingSender {
    inner: Arc<Inner>,
}

#[async_trait]
impl MessageSender for ReconnectingSender {
    async fn send(&mut self, message: &Message) -> Result<(), TransportError> {
        if self.inner.stop_requested.load(Ordering::Acquire) {
            return Err(TransportError::Closed);
        }
        self.inner.enqueue(message.clone(), false);
        Ok(())
    }

    async fn send_response(&mut self, message: &Message) -> Result<(), TransportError> {
        if self.inner.stop_requested.load(Ordering::Acquire) {
            return Err(TransportError::Closed);
        }
        self.inner.enqueue(message.clone(), true);
        Ok(())
    }

    fn generation(&self) -> u64 {
        self.inner.generation.load(Ordering::Acquire)
    }

    fn is_open(&self) -> bool {
        self.inner.running.load(Ordering::Acquire) && self.inner.connected.load(Ordering::Acquire)
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        self.inner.stop();
        Ok(())
    }
}

pub struct ReconnectingReceiver {
    inner: Arc<Inner>,
}

#[async_trait]
impl MessageReceiver for ReconnectingReceiver {
    async fn receive(&mut self) -> Result<Option<Message>, TransportError> {
        self.inner.receive().await
    }

    fn is_reconnecting(&self) -> bool {
        self.inner.running.load(Ordering::Acquire)
            && !self.inner.stop_requested.load(Ordering::Acquire)
    }

    fn is_open(&self) -> bool {
        self.is_reconnecting()
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        self.inner.stop();
        Ok(())
    }
}

impl SplittableMessageConnection for ReconnectingConnection {
    fn split(self: Box<Self>) -> (Box<dyn MessageSender>, Box<dyn MessageReceiver>) {
        (
            Box::new(ReconnectingSender {
                inner: self.inner.clone(),
            }),
            Box::new(ReconnectingReceiver { inner: self.inner }),
        )
    }
}
