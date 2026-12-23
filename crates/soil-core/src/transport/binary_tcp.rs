use std::collections::VecDeque;

use async_trait::async_trait;
use bytes::Bytes;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::Message;
use crate::encoding::{BinaryEncoding, MessageEncoding};
use crate::framing::SyncByteLengthFraming;
use crate::messaging::{MessageConnection, plan_response};
use crate::transport::TransportError;

pub struct BinaryTcpConnection {
    stream: TcpStream,
    framing: SyncByteLengthFraming,
    encoding: BinaryEncoding,
    pending_frames: VecDeque<Bytes>,
}

impl BinaryTcpConnection {
    pub fn new(stream: TcpStream) -> Self {
        Self::try_new(stream).expect("failed to configure TCP connection")
    }

    pub fn try_new(stream: TcpStream) -> Result<Self, TransportError> {
        Self::try_with_layers(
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
        Self::try_with_layers(stream, framing, encoding)
            .expect("failed to configure TCP connection")
    }

    pub fn try_with_layers(
        stream: TcpStream,
        framing: SyncByteLengthFraming,
        encoding: BinaryEncoding,
    ) -> Result<Self, TransportError> {
        stream.set_nodelay(true)?;
        Ok(Self {
            stream,
            framing,
            encoding,
            pending_frames: VecDeque::new(),
        })
    }

    pub async fn send(&mut self, message: &Message) -> Result<(), TransportError> {
        let encoded = self.encoding.encode(message)?;
        self.send_encoded(encoded).await
    }

    pub async fn send_response(&mut self, message: &Message) -> Result<(), TransportError> {
        let maximum = self.framing.max_payload_length();
        let encoded = self.encoding.encode(message)?;
        if encoded.len() <= maximum {
            self.send_encoded(encoded).await?;
            return Ok(());
        }
        drop(encoded);

        let plan = plan_response(message, &self.encoding, maximum)?;
        for chunk in &plan.chunks {
            let outgoing = plan.message(chunk);
            self.send(&outgoing).await?;
        }
        Ok(())
    }

    async fn send_encoded(&mut self, encoded: Bytes) -> Result<(), TransportError> {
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

    async fn send_response(&mut self, message: &Message) -> Result<(), TransportError> {
        BinaryTcpConnection::send_response(self, message).await
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use tokio::net::{TcpListener, TcpStream};

    use super::BinaryTcpConnection;
    use crate::{Message, Path, Sample, SampleTree, Timestamp, Value};

    #[tokio::test]
    async fn enables_nodelay() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let stream = TcpStream::connect(address).await.unwrap();
        let (server, _) = listener.accept().await.unwrap();
        let connection = BinaryTcpConnection::new(stream);
        assert!(connection.stream.nodelay().unwrap());
        drop(connection);
        drop(server);
    }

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
