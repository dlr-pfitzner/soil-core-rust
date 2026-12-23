mod connection;
mod data_message_splitter;
mod message;
mod reconnecting;

#[cfg(test)]
mod reconnecting_tests;

pub use connection::{
    MessageConnection, MessageReceiver, MessageSender, SplittableMessageConnection,
};
pub use data_message_splitter::ResponseSplitError;
pub use message::{Message, MessageType};
pub use reconnecting::{
    ConnectionFactory, ConnectionFuture, ReconnectingConfig, ReconnectingConnection,
    ReconnectingReceiver, ReconnectingSender,
};

pub(crate) use data_message_splitter::plan_response;
