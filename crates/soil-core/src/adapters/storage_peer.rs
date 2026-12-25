use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::{Mutex, Notify, mpsc};
use tokio::task::{JoinHandle, JoinSet};

use crate::adapters::RemoteObservableStorage;
use crate::adapters::query::query_from_message;
use crate::components::{AsyncObservable, AsyncReceiver, ComponentError, ComponentRoles};
use crate::messaging::{
    MessageConnection, MessageReceiver, MessageSender, SplittableMessageConnection,
};
use crate::transport::TransportError;
use crate::{Message, MessageType, Path, SampleTree};

const CHANNEL_SIZE: usize = 64;

type SharedSender = Arc<Mutex<Box<dyn MessageSender>>>;
type RouterHandle = JoinHandle<Result<(), ComponentError>>;

pub struct StoragePeer {
    remote: RemoteObservableStorage,
    local_observable: Arc<dyn AsyncObservable>,
    router: StdMutex<Option<RouterHandle>>,
    closed: Arc<AtomicBool>,
    notify: Arc<Notify>,
}

impl StoragePeer {
    pub fn new(
        roles: ComponentRoles,
        connection: Box<dyn SplittableMessageConnection>,
        request_timeout: Duration,
        idle_timeout: Duration,
    ) -> Result<Self, ComponentError> {
        let roles = roles.normalized();
        let receiver = roles.receiver.clone().ok_or_else(|| {
            ComponentError::Composition("StoragePeer requires a receiver".to_owned())
        })?;
        let provider = roles.provider.clone().ok_or_else(|| {
            ComponentError::Composition("StoragePeer requires a provider".to_owned())
        })?;
        let storage = roles.storage.clone().ok_or_else(|| {
            ComponentError::Composition("StoragePeer requires a storage".to_owned())
        })?;
        let observable = roles.observable.clone().ok_or_else(|| {
            ComponentError::Composition("StoragePeer requires an observable".to_owned())
        })?;
        if observable.receiver().is_some() {
            return Err(ComponentError::Composition(
                "the observable already has a receiver".to_owned(),
            ));
        }
        let (sender, receiver_transport) = connection.split();
        let sender = Arc::new(Mutex::new(sender));
        let (remote_outgoing_sender, remote_outgoing_receiver) = mpsc::channel(CHANNEL_SIZE);
        let (remote_incoming_sender, remote_incoming_receiver) = mpsc::channel(CHANNEL_SIZE);
        let endpoint = RemoteEndpoint {
            outgoing: Some(remote_outgoing_sender),
            incoming: Some(remote_incoming_receiver),
        };
        let remote =
            RemoteObservableStorage::new(Box::new(endpoint), request_timeout, idle_timeout);
        observable.set_receiver(Some(Arc::new(PeerSender {
            sender: sender.clone(),
        })))?;
        let closed = Arc::new(AtomicBool::new(false));
        let notify = Arc::new(Notify::new());
        let router = Router {
            context: RouteContext {
                receiver,
                provider,
                storage,
                observable: observable.clone(),
                sender,
                remote_incoming: remote_incoming_sender,
            },
            transport: receiver_transport,
            remote_outgoing: remote_outgoing_receiver,
            closed: closed.clone(),
            notify: notify.clone(),
            tasks: JoinSet::new(),
            next_sequence: 0,
            sequence: Arc::new(Sequence {
                completed: AtomicU64::new(0),
                notify: Notify::new(),
            }),
        };
        let handle = tokio::spawn(router.run());
        Ok(Self {
            remote,
            local_observable: observable,
            router: StdMutex::new(Some(handle)),
            closed,
            notify,
        })
    }

    pub fn remote(&self) -> RemoteObservableStorage {
        self.remote.clone()
    }

    pub fn is_open(&self) -> bool {
        !self.closed.load(Ordering::Acquire) && self.remote.is_open()
    }

    pub async fn run(self) -> Result<(), ComponentError> {
        self.wait_for_router(false).await
    }

    pub async fn shutdown(&self) -> Result<(), ComponentError> {
        self.wait_for_router(true).await
    }

    pub async fn close(&self) -> Result<(), ComponentError> {
        self.shutdown().await
    }

    async fn wait_for_router(&self, stop: bool) -> Result<(), ComponentError> {
        if stop {
            self.closed.store(true, Ordering::Release);
            self.notify.notify_one();
            self.remote.close().await?;
        }
        let handle = self.router.lock().expect("router lock poisoned").take();
        if let Some(handle) = handle {
            match handle.await {
                Ok(result) => result?,
                Err(error) => return Err(ComponentError::Remote(error.to_string())),
            }
        }
        self.local_observable.set_receiver(None)
    }
}

impl Drop for StoragePeer {
    fn drop(&mut self) {
        self.closed.store(true, Ordering::Release);
        self.notify.notify_one();
        if let Some(handle) = self.router.get_mut().expect("router lock poisoned").take() {
            handle.abort();
        }
        let _ = self.local_observable.set_receiver(None);
    }
}

struct PeerSender {
    sender: SharedSender,
}

#[async_trait]
impl AsyncReceiver for PeerSender {
    async fn accept(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        self.sender
            .lock()
            .await
            .send(&Message::data(path, tree))
            .await?;
        Ok(())
    }
}

struct RemoteEndpoint {
    outgoing: Option<mpsc::Sender<Message>>,
    incoming: Option<mpsc::Receiver<Message>>,
}

#[async_trait]
impl MessageConnection for RemoteEndpoint {
    async fn send(&mut self, message: &Message) -> Result<(), TransportError> {
        self.outgoing
            .as_ref()
            .expect("remote endpoint sender missing")
            .send(message.clone())
            .await
            .map_err(|_| TransportError::Closed)
    }

    async fn receive(&mut self) -> Result<Option<Message>, TransportError> {
        Ok(self
            .incoming
            .as_mut()
            .expect("remote endpoint receiver missing")
            .recv()
            .await)
    }
}

impl SplittableMessageConnection for RemoteEndpoint {
    fn split(mut self: Box<Self>) -> (Box<dyn MessageSender>, Box<dyn MessageReceiver>) {
        (
            Box::new(RemoteSender {
                outgoing: self.outgoing.take().expect("remote sender missing"),
            }),
            Box::new(RemoteReceiver {
                incoming: self.incoming.take().expect("remote receiver missing"),
            }),
        )
    }
}

struct RemoteSender {
    outgoing: mpsc::Sender<Message>,
}

#[async_trait]
impl MessageSender for RemoteSender {
    async fn send(&mut self, message: &Message) -> Result<(), TransportError> {
        self.outgoing
            .send(message.clone())
            .await
            .map_err(|_| TransportError::Closed)
    }
}

struct RemoteReceiver {
    incoming: mpsc::Receiver<Message>,
}

#[async_trait]
impl MessageReceiver for RemoteReceiver {
    async fn receive(&mut self) -> Result<Option<Message>, TransportError> {
        Ok(self.incoming.recv().await)
    }
}

#[derive(Clone)]
struct RouteContext {
    receiver: Arc<dyn crate::components::AsyncReceiver>,
    provider: Arc<dyn crate::components::AsyncProvider>,
    storage: Arc<dyn crate::components::AsyncStorage>,
    observable: Arc<dyn AsyncObservable>,
    sender: SharedSender,
    remote_incoming: mpsc::Sender<Message>,
}

impl RouteContext {
    async fn route(&self, message: Message) -> Result<(), ComponentError> {
        match message.message_type {
            MessageType::Data => {
                let hosted = self
                    .receiver
                    .accept(message.data.clone(), message.path.clone());
                let update = self.remote_incoming.send(message);
                let (hosted, update) = tokio::join!(hosted, update);
                hosted?;
                update.map_err(|_| ComponentError::Closed)
            }
            MessageType::Request => {
                let query = query_from_message(&message);
                let data = self.provider.read(query).await?;
                let mut response = Message::data(message.path, data);
                response.id = message.id;
                response.count = Some(1);
                self.sender.lock().await.send_response(&response).await?;
                Ok(())
            }
            MessageType::Deletion => self.storage.delete(query_from_message(&message)).await,
            MessageType::SubscriptionInclusion => {
                self.observable.include(message.path, message.depth).await
            }
            MessageType::SubscriptionExclusion => {
                self.observable.exclude(message.path, message.depth).await
            }
            MessageType::SubscriptionDeletion => {
                self.observable
                    .delete_rules(message.path, message.depth)
                    .await
            }
        }
    }
}

struct Sequence {
    completed: AtomicU64,
    notify: Notify,
}

impl Sequence {
    async fn wait(&self, sequence: u64) {
        loop {
            let notified = self.notify.notified();
            if self.completed.load(Ordering::Acquire) == sequence {
                return;
            }
            notified.await;
        }
    }

    fn complete(&self, sequence: u64) {
        self.completed.store(sequence + 1, Ordering::Release);
        self.notify.notify_waiters();
    }
}

struct Router {
    context: RouteContext,
    transport: Box<dyn MessageReceiver>,
    remote_outgoing: mpsc::Receiver<Message>,
    closed: Arc<AtomicBool>,
    notify: Arc<Notify>,
    tasks: JoinSet<Result<(), ComponentError>>,
    next_sequence: u64,
    sequence: Arc<Sequence>,
}

impl Router {
    async fn run(mut self) -> Result<(), ComponentError> {
        loop {
            if self.closed.load(Ordering::Acquire) {
                return Ok(());
            }
            tokio::select! {
                _ = self.notify.notified() => return Ok(()),
                outgoing = self.remote_outgoing.recv() => {
                    let Some(message) = outgoing else {
                        return Ok(());
                    };
                    self.context.sender.lock().await.send(&message).await?;
                }
                received = self.transport.receive() => {
                    match received {
                        Ok(Some(message)) => {
                            if message.message_type == MessageType::Data && message.id.is_some() {
                                self.context.remote_incoming.send(message).await.map_err(|_| ComponentError::Closed)?;
                                continue;
                            }
                            let sequence = self.next_sequence;
                            self.next_sequence += 1;
                            let context = self.context.clone();
                            let order = self.sequence.clone();
                            self.tasks.spawn(async move {
                                order.wait(sequence).await;
                                let result = context.route(message).await;
                                order.complete(sequence);
                                result
                            });
                        }
                        Ok(None) => return Ok(()),
                        Err(TransportError::Reconnect { .. })
                            if self.transport.is_reconnecting() =>
                        {
                            continue;
                        }
                        Err(error) => return Err(error.into()),
                    }
                }
                joined = self.tasks.join_next(), if !self.tasks.is_empty() => {
                    match joined {
                        Some(Ok(Ok(()))) | None => {}
                        Some(Ok(Err(error))) => return Err(error),
                        Some(Err(error)) => return Err(ComponentError::Remote(error.to_string())),
                    }
                }
            }
        }
    }
}
