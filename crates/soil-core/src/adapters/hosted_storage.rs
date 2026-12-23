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
                    self.connection.send(&response).await?;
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
