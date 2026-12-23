mod binary_tcp;
mod error;

pub use binary_tcp::BinaryTcpConnection;
pub use error::TransportError;

pub use crate::messaging::{
    MessageConnection, MessageReceiver, MessageSender, SplittableMessageConnection,
};
