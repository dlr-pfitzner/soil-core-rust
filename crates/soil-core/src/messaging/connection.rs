use async_trait::async_trait;

use crate::Message;
use crate::transport::TransportError;

#[async_trait]
pub trait MessageSender: Send {
    async fn send(&mut self, message: &Message) -> Result<(), TransportError>;

    async fn send_response(&mut self, message: &Message) -> Result<(), TransportError> {
        self.send(message).await
    }
}

#[async_trait]
pub trait MessageReceiver: Send {
    async fn receive(&mut self) -> Result<Option<Message>, TransportError>;
}

#[async_trait]
pub trait MessageConnection: Send {
    async fn send(&mut self, message: &Message) -> Result<(), TransportError>;
    async fn receive(&mut self) -> Result<Option<Message>, TransportError>;

    async fn send_response(&mut self, message: &Message) -> Result<(), TransportError> {
        self.send(message).await
    }
}

pub trait SplittableMessageConnection: MessageConnection {
    fn split(self: Box<Self>) -> (Box<dyn MessageSender>, Box<dyn MessageReceiver>);
}
