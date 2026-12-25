mod binary_tcp;
mod connection;
mod error;
mod tcp;
mod udp;
mod websocket;

#[cfg(test)]
mod connection_tests;

pub use binary_tcp::BinaryTcpConnection;
pub use connection::{
    DecodedConnection, DecodedStream, FrameConnection, FrameReceiver, FrameSender,
    SplittableFrameConnection, SplittableStreamConnection, StreamConnection, StreamReceiver,
    StreamSender,
};
pub use error::TransportError;
pub use tcp::{TcpSocketClient, TcpSocketConnection, TcpSocketServer};
pub use udp::{UdpConfig, UdpConnection, UdpMessageConnection, UdpSocket};
pub use websocket::{
    WebSocketClient, WebSocketConfig, WebSocketConnection, WebSocketMessageConnection,
    WebSocketServer,
};

pub use crate::messaging::{
    MessageConnection, MessageReceiver, MessageSender, SplittableMessageConnection,
};
