use std::sync::Arc;

use tokio::sync::{Mutex, mpsc};

use super::lifecycle::Lifecycle;
use crate::adapters::query::query_from_message;
use crate::components::{
    ComponentError, DEFAULT_SUBSCRIPTION_QUEUE_SIZE, ObservableStorage, SubscriberHandle,
    SubscriptionUpdate,
};
use crate::messaging::{MessageReceiver, MessageSender, SplittableMessageConnection};
use crate::{Message, MessageType};

#[derive(Clone)]
pub struct HostedObservableStorage {
    observable: Arc<ObservableStorage>,
    sender: Arc<Mutex<Box<dyn MessageSender>>>,
    incoming: Arc<Mutex<Box<dyn MessageReceiver>>>,
    queue_size: usize,
    lifecycle: Arc<Lifecycle>,
}

impl HostedObservableStorage {
    pub fn new(
        observable: Arc<ObservableStorage>,
        connection: Box<dyn SplittableMessageConnection>,
    ) -> Self {
        Self::with_queue_size(observable, connection, DEFAULT_SUBSCRIPTION_QUEUE_SIZE)
    }

    pub fn with_queue_size(
        observable: Arc<ObservableStorage>,
        connection: Box<dyn SplittableMessageConnection>,
        queue_size: usize,
    ) -> Self {
        assert!(queue_size > 0, "queue_size must be greater than zero");
        let (sender, incoming) = connection.split();
        Self {
            observable,
            sender: Arc::new(Mutex::new(sender)),
            incoming: Arc::new(Mutex::new(incoming)),
            queue_size,
            lifecycle: Arc::new(Lifecycle::default()),
        }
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
        let (sender, incoming) =
            tokio::join!(async { self.sender.lock().await.close().await }, async {
                self.incoming.lock().await.close().await
            });
        sender?;
        incoming?;
        Ok(())
    }

    pub async fn run(self) -> Result<(), ComponentError> {
        let (subscriber, updates) = self.observable.subscribe(self.queue_size);
        let (response_sender, response_receiver) = mpsc::channel(self.queue_size);
        let mut writer = tokio::spawn(write_messages(
            self.sender.clone(),
            self.lifecycle.clone(),
            response_receiver,
            updates,
        ));
        let mut writer_done = false;
        let result = loop {
            tokio::select! {
                _ = self.lifecycle.notified() => break Ok(()),
                _ = subscriber.closed() => break Err(ComponentError::Closed),
                received = async {
                    let mut incoming = self.incoming.lock().await;
                    incoming.receive().await
                } => {
                    match received {
                        Ok(Some(message)) => {
                            if let Err(error) = handle_message(
                                &self.observable,
                                &subscriber,
                                &response_sender,
                                message,
                            ).await {
                                self.lifecycle.close();
                                break Err(error);
                            }
                        }
                        Ok(None) => {
                            self.lifecycle.close();
                            break Ok(());
                        }
                        Err(error) => {
                            self.lifecycle.close();
                            break Err(error.into());
                        }
                    }
                }
                joined = &mut writer => {
                    writer_done = true;
                    let was_open = self.lifecycle.is_open();
                    self.lifecycle.close();
                    break if !was_open {
                        Ok(())
                    } else {
                        match joined {
                            Ok(Ok(())) => Err(ComponentError::Closed),
                            Ok(Err(error)) => Err(error),
                            Err(error) => Err(ComponentError::Remote(error.to_string())),
                        }
                    };
                }
            }
        };
        drop(subscriber);
        drop(response_sender);
        if !writer_done {
            if result.is_err() {
                writer.abort();
            }
            let cleanup = writer.await;
            if result.is_ok() {
                match cleanup {
                    Ok(Ok(())) => {}
                    Ok(Err(error)) => return Err(error),
                    Err(error) => return Err(ComponentError::Remote(error.to_string())),
                }
            }
        }
        self.sender.lock().await.close().await?;
        result
    }
}

async fn handle_message(
    observable: &Arc<ObservableStorage>,
    subscriber: &SubscriberHandle,
    response_sender: &mpsc::Sender<Message>,
    message: Message,
) -> Result<(), ComponentError> {
    match message.message_type {
        MessageType::Data => observable.accept(message.data, message.path).await,
        MessageType::Request => {
            let query = query_from_message(&message);
            let data = observable.read(query).await?;
            let mut response = Message::data(message.path, data);
            response.id = message.id;
            response.count = Some(1);
            response_sender
                .send(response)
                .await
                .map_err(|_| ComponentError::Closed)
        }
        MessageType::Deletion => observable.delete(query_from_message(&message)).await,
        MessageType::SubscriptionInclusion => {
            subscriber.include(&message.path, message.depth);
            Ok(())
        }
        MessageType::SubscriptionExclusion => {
            subscriber.exclude(&message.path, message.depth);
            Ok(())
        }
        MessageType::SubscriptionDeletion => {
            subscriber.delete_rules(&message.path, message.depth);
            Ok(())
        }
    }
}

async fn write_messages(
    sender: Arc<Mutex<Box<dyn MessageSender>>>,
    lifecycle: Arc<Lifecycle>,
    mut responses: mpsc::Receiver<Message>,
    mut updates: mpsc::Receiver<SubscriptionUpdate>,
) -> Result<(), ComponentError> {
    let mut responses_open = true;
    let mut updates_open = true;
    while responses_open || updates_open {
        tokio::select! {
            _ = lifecycle.notified() => return Ok(()),
            message = responses.recv(), if responses_open => {
                match message {
                    Some(message) => {
                        let mut sender = sender.lock().await;
                        tokio::select! {
                            _ = lifecycle.notified() => return Ok(()),
                            result = sender.send_response(&message) => result?,
                        }
                    }
                    None => responses_open = false,
                }
            }
            update = updates.recv(), if updates_open => {
                match update {
                    Some(update) => {
                        let message = Message::data(update.path, update.tree);
                        let mut sender = sender.lock().await;
                        tokio::select! {
                            _ = lifecycle.notified() => return Ok(()),
                            result = sender.send(&message) => result?,
                        }
                    }
                    None => updates_open = false,
                }
            }
        }
    }
    Ok(())
}
