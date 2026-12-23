use std::sync::Arc;

use crate::adapters::query::query_from_message;
use crate::components::{AsyncStorage, ComponentError};
use crate::messaging::MessageConnection;
use crate::{Message, MessageType};

pub struct HostedStorage {
    storage: Arc<dyn AsyncStorage>,
    connection: Box<dyn MessageConnection>,
}

impl HostedStorage {
    pub fn new(storage: Arc<dyn AsyncStorage>, connection: Box<dyn MessageConnection>) -> Self {
        Self {
            storage,
            connection,
        }
    }

    pub async fn run(&mut self) -> Result<(), ComponentError> {
        while let Some(message) = self.connection.receive().await? {
            match message.message_type {
                MessageType::Data => {
                    self.storage.accept(message.data, message.path).await?;
                }
                MessageType::Request => {
                    let query = query_from_message(&message);
                    let data = self.storage.read(query).await?;
                    let mut response = Message::data(message.path, data);
                    response.id = message.id;
                    response.count = Some(1);
                    self.connection.send_response(&response).await?;
                }
                MessageType::Deletion => {
                    self.storage.delete(query_from_message(&message)).await?;
                }
                _ => {}
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use async_trait::async_trait;
    use tokio::sync::Notify;

    use super::HostedStorage;
    use crate::messaging::MessageConnection;
    use crate::storage::MemoryStorage;
    use crate::transport::TransportError;
    use crate::{Message, Path, SampleTree};

    struct BlockingConnection {
        incoming: VecDeque<Message>,
        receives: Arc<AtomicUsize>,
        started: Arc<Notify>,
        release: Arc<Notify>,
    }

    #[async_trait]
    impl MessageConnection for BlockingConnection {
        async fn send(&mut self, _message: &Message) -> Result<(), TransportError> {
            self.started.notify_one();
            self.release.notified().await;
            Ok(())
        }

        async fn receive(&mut self) -> Result<Option<Message>, TransportError> {
            self.receives.fetch_add(1, Ordering::SeqCst);
            Ok(self.incoming.pop_front())
        }
    }

    #[tokio::test]
    async fn response_send_backpressures_incoming_messages() {
        let mut request = Message::request(Path::from(["device"]));
        request.id = Some(1);
        let incoming = VecDeque::from([
            request,
            Message::data(Path::from(["device"]), SampleTree::empty()),
        ]);
        let receives = Arc::new(AtomicUsize::new(0));
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let connection = BlockingConnection {
            incoming,
            receives: receives.clone(),
            started: started.clone(),
            release: release.clone(),
        };
        let mut hosted = HostedStorage::new(Arc::new(MemoryStorage::new()), Box::new(connection));
        let task = tokio::spawn(async move { hosted.run().await });

        tokio::time::timeout(Duration::from_secs(1), started.notified())
            .await
            .unwrap();
        assert_eq!(receives.load(Ordering::SeqCst), 1);
        release.notify_one();
        tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(receives.load(Ordering::SeqCst), 3);
    }
}
