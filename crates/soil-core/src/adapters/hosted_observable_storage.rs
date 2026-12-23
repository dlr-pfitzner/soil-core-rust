use std::sync::Arc;

use tokio::sync::mpsc;

use crate::adapters::query::query_from_message;
use crate::components::{
    ComponentError, DEFAULT_SUBSCRIPTION_QUEUE_SIZE, ObservableStorage, SubscriberHandle,
    SubscriptionUpdate,
};
use crate::messaging::{MessageSender, SplittableMessageConnection};
use crate::{Message, MessageType};

pub struct HostedObservableStorage {
    observable: Arc<ObservableStorage>,
    connection: Box<dyn SplittableMessageConnection>,
    queue_size: usize,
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
        Self {
            observable,
            connection,
            queue_size,
        }
    }

    pub async fn run(self) -> Result<(), ComponentError> {
        let (sender, mut incoming) = self.connection.split();
        let (subscriber, updates) = self.observable.subscribe(self.queue_size);
        let (response_sender, response_receiver) = mpsc::channel(self.queue_size);
        let mut writer = tokio::spawn(write_messages(sender, response_receiver, updates));
        let mut writer_done = false;
        let result = loop {
            tokio::select! {
                _ = subscriber.closed() => {
                    break Err(ComponentError::Closed);
                }
                received = incoming.receive() => {
                    match received {
                        Ok(Some(message)) => {
                            if let Err(error) = handle_message(
                                &self.observable,
                                &subscriber,
                                &response_sender,
                                message,
                            ).await {
                                break Err(error);
                            }
                        }
                        Ok(None) => break Ok(()),
                        Err(error) => break Err(error.into()),
                    }
                }
                joined = &mut writer => {
                    writer_done = true;
                    break match joined {
                        Ok(Ok(())) => Err(ComponentError::Closed),
                        Ok(Err(error)) => Err(error),
                        Err(error) => Err(ComponentError::Remote(error.to_string())),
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
                return match cleanup {
                    Ok(Ok(())) => Ok(()),
                    Ok(Err(error)) => Err(error),
                    Err(error) => Err(ComponentError::Remote(error.to_string())),
                };
            }
        }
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
    mut sender: Box<dyn MessageSender>,
    mut responses: mpsc::Receiver<Message>,
    mut updates: mpsc::Receiver<SubscriptionUpdate>,
) -> Result<(), ComponentError> {
    let mut responses_open = true;
    let mut updates_open = true;
    while responses_open || updates_open {
        tokio::select! {
            message = responses.recv(), if responses_open => {
                match message {
                    Some(message) => sender.send_response(&message).await?,
                    None => responses_open = false,
                }
            }
            update = updates.recv(), if updates_open => {
                match update {
                    Some(update) => {
                        sender.send(&Message::data(update.path, update.tree)).await?;
                    }
                    None => updates_open = false,
                }
            }
        }
    }
    Ok(())
}
