use std::collections::VecDeque;

use async_trait::async_trait;
use bytes::Bytes;
use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::Message;
use crate::encoding::{BinaryEncoding, DecodeError, EncodeError, MessageEncoding};
use crate::framing::{FrameError, SyncByteLengthFraming};

#[derive(Debug, Error)]
pub enum TransportError {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Encode(#[from] EncodeError),
    #[error(transparent)]
    Decode(#[from] DecodeError),
    #[error(transparent)]
    Frame(#[from] FrameError),
    #[error("connection closed in the middle of a frame")]
    UnexpectedEof,
}

#[async_trait]
pub trait MessageConnection: Send {
    async fn send(&mut self, message: &Message) -> Result<(), TransportError>;
    async fn receive(&mut self) -> Result<Option<Message>, TransportError>;
}

pub struct BinaryTcpConnection {
    stream: TcpStream,
    framing: SyncByteLengthFraming,
    encoding: BinaryEncoding,
    pending_frames: VecDeque<Bytes>,
}

impl BinaryTcpConnection {
    pub fn new(stream: TcpStream) -> Self {
        Self::with_layers(
            stream,
            SyncByteLengthFraming::default(),
            BinaryEncoding::default(),
        )
    }

    pub fn with_layers(
        stream: TcpStream,
        framing: SyncByteLengthFraming,
        encoding: BinaryEncoding,
    ) -> Self {
        Self {
            stream,
            framing,
            encoding,
            pending_frames: VecDeque::new(),
        }
    }

    pub async fn send(&mut self, message: &Message) -> Result<(), TransportError> {
        let encoded = self.encoding.encode(message)?;
        let frame = self.framing.encode_frame(&encoded)?;
        self.stream.write_all(&frame).await?;
        self.stream.flush().await?;
        Ok(())
    }

    pub async fn receive(&mut self) -> Result<Option<Message>, TransportError> {
        loop {
            if let Some(frame) = self.pending_frames.pop_front() {
                return self.encoding.decode(frame).map(Some).map_err(Into::into);
            }
            let mut buffer = [0u8; 8192];
            let count = self.stream.read(&mut buffer).await?;
            if count == 0 {
                if self.framing.is_empty() {
                    return Ok(None);
                }
                return Err(TransportError::UnexpectedEof);
            }
            self.pending_frames
                .extend(self.framing.process_bytes(&buffer[..count]));
        }
    }

    pub fn into_inner(self) -> TcpStream {
        self.stream
    }
}

#[async_trait]
impl MessageConnection for BinaryTcpConnection {
    async fn send(&mut self, message: &Message) -> Result<(), TransportError> {
        BinaryTcpConnection::send(self, message).await
    }

    async fn receive(&mut self) -> Result<Option<Message>, TransportError> {
        BinaryTcpConnection::receive(self).await
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use tokio::net::{TcpListener, TcpStream};

    use super::BinaryTcpConnection;
    use crate::{Message, Path, Sample, SampleTree, Timestamp, Value};

    #[tokio::test]
    async fn round_trips_messages_over_loopback() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut connection = BinaryTcpConnection::new(stream);
            for _ in 0..20 {
                let message = connection.receive().await.unwrap().unwrap();
                connection.send(&message).await.unwrap();
            }
        });

        let stream = TcpStream::connect(address).await.unwrap();
        let mut client = BinaryTcpConnection::new(stream);
        let time = Timestamp::from_unix_seconds(1_700_000_000.125).unwrap();
        let samples = (0..1000)
            .map(|index| {
                Sample::new(
                    Value::Integer(index),
                    Some(Timestamp::from_unix_micros(time.as_unix_micros() + index)),
                )
            })
            .collect();
        let message = Message::data(
            Path::from(["device", "history"]),
            SampleTree::new(samples, BTreeMap::new()),
        );
        assert_eq!(message.data.total_samples(), 1000);
        for _ in 0..20 {
            client.send(&message).await.unwrap();
        }
        for _ in 0..20 {
            assert_eq!(client.receive().await.unwrap(), Some(message.clone()));
        }
        server.await.unwrap();
    }
}
