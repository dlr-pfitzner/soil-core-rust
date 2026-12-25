use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::Mutex;

use super::lifecycle::Lifecycle;
use crate::components::{AsyncObservable, AsyncReceiver, ComponentError};
use crate::messaging::{MessageReceiver, MessageSender, SplittableMessageConnection};
use crate::{Message, MessageType, Path, SampleTree};

pub struct HostedObservable {
    observable: Arc<dyn AsyncObservable>,
    sender: Arc<Mutex<Box<dyn MessageSender>>>,
    incoming: Mutex<Box<dyn MessageReceiver>>,
    lifecycle: Arc<Lifecycle>,
}

struct HostedReceiver {
    sender: Arc<Mutex<Box<dyn MessageSender>>>,
    lifecycle: Arc<Lifecycle>,
}

impl HostedObservable {
    pub fn new(
        observable: Arc<dyn AsyncObservable>,
        connection: Box<dyn SplittableMessageConnection>,
    ) -> Result<Self, ComponentError> {
        if observable.receiver().is_some() {
            return Err(ComponentError::Composition(
                "the observable already has a receiver".to_owned(),
            ));
        }
        let (sender, incoming) = connection.split();
        let sender = Arc::new(Mutex::new(sender));
        let lifecycle = Arc::new(Lifecycle::default());
        observable.set_receiver(Some(Arc::new(HostedReceiver {
            sender: sender.clone(),
            lifecycle: lifecycle.clone(),
        })))?;
        Ok(Self {
            observable,
            sender,
            incoming: Mutex::new(incoming),
            lifecycle,
        })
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
        let receiver_result = self.observable.set_receiver(None);
        self.sender.lock().await.close().await?;
        self.incoming.lock().await.close().await?;
        receiver_result
    }

    pub async fn run(&self) -> Result<(), ComponentError> {
        loop {
            let received = {
                let mut incoming = self.incoming.lock().await;
                tokio::select! {
                    _ = self.lifecycle.notified() => return Ok(()),
                    received = incoming.receive() => received,
                }
            };
            match received {
                Ok(Some(message)) => match message.message_type {
                    MessageType::SubscriptionInclusion => {
                        self.observable.include(message.path, message.depth).await?;
                    }
                    MessageType::SubscriptionExclusion => {
                        self.observable.exclude(message.path, message.depth).await?;
                    }
                    MessageType::SubscriptionDeletion => {
                        self.observable
                            .delete_rules(message.path, message.depth)
                            .await?;
                    }
                    MessageType::Data | MessageType::Request | MessageType::Deletion => {}
                },
                Ok(None) => {
                    self.lifecycle.close();
                    return Ok(());
                }
                Err(error) => {
                    self.lifecycle.close();
                    return Err(error.into());
                }
            }
        }
    }
}

impl Drop for HostedObservable {
    fn drop(&mut self) {
        let _ = self.observable.set_receiver(None);
    }
}

#[async_trait]
impl AsyncReceiver for HostedReceiver {
    async fn accept(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        if !self.lifecycle.is_open() {
            return Err(ComponentError::Closed);
        }
        self.sender
            .lock()
            .await
            .send(&Message::data(path, tree))
            .await?;
        Ok(())
    }
}
