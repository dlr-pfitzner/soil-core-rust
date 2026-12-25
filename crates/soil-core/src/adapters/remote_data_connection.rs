use std::collections::HashMap;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::Mutex;
use tokio::task::JoinHandle;

use super::lifecycle::Lifecycle;
use crate::components::{AsyncDistributor, AsyncReceiver, ComponentError};
use crate::messaging::{MessageReceiver, MessageSender, SplittableMessageConnection};
use crate::subscriptions::contained_tree;
use crate::transport::TransportError;
use crate::{Message, MessageType, Path, SampleTree};

type SharedReceiver = Arc<StdMutex<Option<Arc<dyn AsyncReceiver>>>>;
type Batches = Arc<Mutex<HashMap<i64, Batch>>>;

pub struct RemoteDataConnection {
    sender: Arc<Mutex<Box<dyn MessageSender>>>,
    receiver: SharedReceiver,
    batches: Batches,
    batch_timeout: Duration,
    lifecycle: Arc<Lifecycle>,
}

struct Batch {
    tree: SampleTree,
    received: u64,
    expected: Option<u64>,
    timeout: JoinHandle<()>,
}

impl RemoteDataConnection {
    pub fn new(connection: Box<dyn SplittableMessageConnection>, batch_timeout: Duration) -> Self {
        Self::with_receiver(connection, None, batch_timeout)
    }

    pub fn with_receiver(
        connection: Box<dyn SplittableMessageConnection>,
        receiver: Option<Arc<dyn AsyncReceiver>>,
        batch_timeout: Duration,
    ) -> Self {
        let (sender, incoming) = connection.split();
        let adapter = Self {
            sender: Arc::new(Mutex::new(sender)),
            receiver: Arc::new(StdMutex::new(receiver)),
            batches: Arc::new(Mutex::new(HashMap::new())),
            batch_timeout,
            lifecycle: Arc::new(Lifecycle::default()),
        };
        let task = adapter.clone();
        tokio::spawn(async move { task.run(incoming).await });
        adapter
    }

    pub fn is_open(&self) -> bool {
        self.lifecycle.is_open()
    }

    pub fn on_close<F>(&self, callback: F)
    where
        F: Fn() + Send + Sync + 'static,
    {
        self.lifecycle.on_close(Some(Arc::new(callback)));
    }

    pub fn clear_on_close(&self) {
        self.lifecycle.on_close(None);
    }

    pub async fn close(&self) -> Result<(), ComponentError> {
        self.lifecycle.close();
        self.clear_batches().await;
        self.sender.lock().await.close().await?;
        Ok(())
    }

    pub async fn send(&self, message: Message) -> Result<(), ComponentError> {
        if !self.lifecycle.is_open() {
            return Err(ComponentError::Closed);
        }
        self.sender.lock().await.send(&message).await?;
        Ok(())
    }

    pub fn set_receiver(&self, receiver: Option<Arc<dyn AsyncReceiver>>) {
        *self.receiver.lock().expect("receiver lock poisoned") = receiver;
    }

    pub fn receiver(&self) -> Option<Arc<dyn AsyncReceiver>> {
        self.receiver
            .lock()
            .expect("receiver lock poisoned")
            .clone()
    }

    pub async fn number_of_incomplete_batches(&self) -> usize {
        self.batches.lock().await.len()
    }

    pub async fn has_incomplete_batch(&self, id: i64) -> bool {
        self.batches.lock().await.contains_key(&id)
    }

    pub async fn accept_message(&self, message: Message) -> Result<(), ComponentError> {
        if message.message_type != MessageType::Data {
            return Ok(());
        }
        let Some(id) = message.id else {
            return deliver_shared(&self.receiver, message.data, message.path).await;
        };
        let batch_timeout = self.batch_timeout;
        let complete = {
            let mut batches = self.batches.lock().await;
            let batch = batches.entry(id).or_insert_with(|| {
                let batches = Arc::downgrade(&self.batches);
                let receiver = self.receiver.clone();
                let timeout = tokio::spawn(async move {
                    tokio::time::sleep(batch_timeout).await;
                    let Some(batches) = batches.upgrade() else {
                        return;
                    };
                    let batch = batches.lock().await.remove(&id);
                    if let Some(batch) = batch {
                        let (path, tree) = contained_tree(batch.tree);
                        let _ = deliver_shared(&receiver, tree, path).await;
                    }
                });
                Batch {
                    tree: SampleTree::empty(),
                    received: 0,
                    expected: None,
                    timeout,
                }
            });
            let count = message.count.unwrap_or(1);
            batch.expected = Some(batch.expected.map_or(count, |current| current.max(count)));
            batch.received += 1;
            batch.tree.merge_at_path(&message.data, &message.path);
            batch
                .expected
                .is_some_and(|expected| batch.received >= expected)
        };
        if complete {
            let batch = self.batches.lock().await.remove(&id);
            if let Some(batch) = batch {
                batch.timeout.abort();
                let (path, tree) = contained_tree(batch.tree);
                deliver_shared(&self.receiver, tree, path).await?;
            }
        }
        Ok(())
    }

    async fn run(&self, mut incoming: Box<dyn MessageReceiver>) {
        loop {
            let received = tokio::select! {
                _ = self.lifecycle.notified() => return,
                received = incoming.receive() => received,
            };
            match received {
                Ok(Some(message)) => {
                    if self.accept_message(message).await.is_err() {
                        self.lifecycle.close();
                        self.clear_batches().await;
                        return;
                    }
                }
                Ok(None) => {
                    self.lifecycle.close();
                    self.clear_batches().await;
                    return;
                }
                Err(TransportError::Reconnect { .. }) if incoming.is_reconnecting() => {
                    self.clear_batches().await;
                    continue;
                }
                Err(_) => {
                    self.lifecycle.close();
                    self.clear_batches().await;
                    return;
                }
            }
        }
    }

    async fn clear_batches(&self) {
        let batches = self
            .batches
            .lock()
            .await
            .drain()
            .map(|(_, batch)| batch)
            .collect::<Vec<_>>();
        for batch in batches {
            batch.timeout.abort();
        }
    }
}

impl Clone for RemoteDataConnection {
    fn clone(&self) -> Self {
        Self {
            sender: self.sender.clone(),
            receiver: self.receiver.clone(),
            batches: self.batches.clone(),
            batch_timeout: self.batch_timeout,
            lifecycle: self.lifecycle.clone(),
        }
    }
}

async fn deliver_shared(
    receiver: &SharedReceiver,
    tree: SampleTree,
    path: Path,
) -> Result<(), ComponentError> {
    let receiver = receiver.lock().expect("receiver lock poisoned").clone();
    if let Some(receiver) = receiver {
        receiver.accept(tree, path).await?;
    }
    Ok(())
}

#[async_trait]
impl AsyncReceiver for RemoteDataConnection {
    async fn accept(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        self.send(Message::data(path, tree)).await
    }
}

#[async_trait]
impl AsyncDistributor for RemoteDataConnection {
    fn set_receiver(&self, receiver: Option<Arc<dyn AsyncReceiver>>) -> Result<(), ComponentError> {
        RemoteDataConnection::set_receiver(self, receiver);
        Ok(())
    }

    fn receiver(&self) -> Option<Arc<dyn AsyncReceiver>> {
        RemoteDataConnection::receiver(self)
    }

    async fn distribute(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        deliver_shared(&self.receiver, tree, path).await
    }
}
