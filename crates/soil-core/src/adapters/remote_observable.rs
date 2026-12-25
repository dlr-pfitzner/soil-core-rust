use std::sync::{Arc, Mutex as StdMutex};

use async_trait::async_trait;
use tokio::sync::Mutex;

use super::lifecycle::Lifecycle;
use crate::components::roles::distribute_filtered;
use crate::components::{AsyncDistributor, AsyncObservable, AsyncReceiver, ComponentError};
use crate::messaging::{MessageReceiver, MessageSender, SplittableMessageConnection};
use crate::subscriptions::{SubscriptionTree, contained_tree};
use crate::transport::TransportError;
use crate::{Message, MessageType, Path, SampleTree};

#[derive(Clone)]
pub struct RemoteObservable {
    sender: Arc<Mutex<Box<dyn MessageSender>>>,
    rules: Arc<StdMutex<SubscriptionTree>>,
    receiver: Arc<StdMutex<Option<Arc<dyn AsyncReceiver>>>>,
    lifecycle: Arc<Lifecycle>,
}

impl RemoteObservable {
    pub fn new(connection: Box<dyn SplittableMessageConnection>) -> Self {
        let (sender, receiver) = connection.split();
        let adapter = Self {
            sender: Arc::new(Mutex::new(sender)),
            rules: Arc::new(StdMutex::new(SubscriptionTree::new())),
            receiver: Arc::new(StdMutex::new(None)),
            lifecycle: Arc::new(Lifecycle::default()),
        };
        let task = adapter.clone();
        tokio::spawn(async move { task.run(receiver).await });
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
        self.sender.lock().await.close().await?;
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

    pub async fn include(&self, path: Path, depth: Option<u64>) -> Result<(), ComponentError> {
        self.rules
            .lock()
            .expect("subscription lock poisoned")
            .include(&path, depth);
        self.send_subscription(MessageType::SubscriptionInclusion, path, depth)
            .await
    }

    pub async fn exclude(&self, path: Path, depth: Option<u64>) -> Result<(), ComponentError> {
        self.rules
            .lock()
            .expect("subscription lock poisoned")
            .exclude(&path, depth);
        self.send_subscription(MessageType::SubscriptionExclusion, path, depth)
            .await
    }

    pub async fn delete_rules(&self, path: Path, depth: Option<u64>) -> Result<(), ComponentError> {
        self.rules
            .lock()
            .expect("subscription lock poisoned")
            .delete_rules(&path, depth);
        self.send_subscription(MessageType::SubscriptionDeletion, path, depth)
            .await
    }

    pub fn is_subscribed(&self, path: &Path) -> bool {
        self.rules
            .lock()
            .expect("subscription lock poisoned")
            .is_subscribed(path)
    }

    pub fn reduce(&self, tree: &SampleTree, path: &Path) -> Option<SampleTree> {
        self.rules
            .lock()
            .expect("subscription lock poisoned")
            .reduce(tree, path)
    }

    async fn send_subscription(
        &self,
        message_type: MessageType,
        path: Path,
        depth: Option<u64>,
    ) -> Result<(), ComponentError> {
        if !self.lifecycle.is_open() {
            return Err(ComponentError::Closed);
        }
        let message = Message::subscription_request(message_type, path, depth);
        let result = self.sender.lock().await.send(&message).await;
        if let Err(error) = result {
            self.lifecycle.close();
            return Err(error.into());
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
                    if message.message_type != MessageType::Data {
                        continue;
                    }
                    if self.deliver(message.data, message.path).await.is_err() {
                        self.lifecycle.close();
                        return;
                    }
                }
                Ok(None) => {
                    self.lifecycle.close();
                    return;
                }
                Err(TransportError::Reconnect { .. }) if incoming.is_reconnecting() => continue,
                Err(_) => {
                    self.lifecycle.close();
                    return;
                }
            }
        }
    }

    async fn deliver(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        let receiver = self.receiver();
        let Some(receiver) = receiver else {
            return Ok(());
        };
        let Some(reduced) = self.reduce(&tree, &path) else {
            return Ok(());
        };
        let (subpath, subtree) = contained_tree(reduced);
        let mut update_path = path;
        update_path.extend(subpath.iter());
        receiver.accept(subtree, update_path).await
    }
}

#[async_trait]
impl AsyncDistributor for RemoteObservable {
    fn set_receiver(&self, receiver: Option<Arc<dyn AsyncReceiver>>) -> Result<(), ComponentError> {
        RemoteObservable::set_receiver(self, receiver);
        Ok(())
    }

    fn receiver(&self) -> Option<Arc<dyn AsyncReceiver>> {
        RemoteObservable::receiver(self)
    }

    async fn distribute(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        distribute_filtered(self, tree, path).await
    }
}

#[async_trait]
impl AsyncObservable for RemoteObservable {
    async fn include(&self, path: Path, depth: Option<u64>) -> Result<(), ComponentError> {
        RemoteObservable::include(self, path, depth).await
    }

    async fn exclude(&self, path: Path, depth: Option<u64>) -> Result<(), ComponentError> {
        RemoteObservable::exclude(self, path, depth).await
    }

    async fn delete_rules(&self, path: Path, depth: Option<u64>) -> Result<(), ComponentError> {
        RemoteObservable::delete_rules(self, path, depth).await
    }

    fn is_subscribed(&self, path: &Path) -> bool {
        RemoteObservable::is_subscribed(self, path)
    }

    fn reduce(&self, tree: &SampleTree, path: &Path) -> Option<SampleTree> {
        RemoteObservable::reduce(self, tree, path)
    }
}
