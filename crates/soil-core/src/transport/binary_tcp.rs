use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use bytes::Bytes;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};

use crate::Message;
use crate::encoding::{BinaryEncoding, MessageEncoding};
use crate::framing::SyncByteLengthFraming;
use crate::messaging::{
    MessageConnection, MessageReceiver, MessageSender, SplittableMessageConnection, plan_response,
};
use crate::transport::TransportError;

pub struct BinaryTcpConnection {
    stream: TcpStream,
    framing: SyncByteLengthFraming,
    encoding: BinaryEncoding,
    pending_frames: VecDeque<Bytes>,
    open: Arc<AtomicBool>,
}

struct BinaryTcpSender {
    stream: OwnedWriteHalf,
    framing: SyncByteLengthFraming,
    encoding: BinaryEncoding,
    open: Arc<AtomicBool>,
}

struct BinaryTcpReceiver {
    stream: OwnedReadHalf,
    framing: SyncByteLengthFraming,
    encoding: BinaryEncoding,
    pending_frames: VecDeque<Bytes>,
    open: Arc<AtomicBool>,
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
            open: Arc::new(AtomicBool::new(true)),
        })
    }

    pub fn is_open(&self) -> bool {
        self.open.load(Ordering::Acquire)
    }

    pub async fn send(&mut self, message: &Message) -> Result<(), TransportError> {
        if !self.is_open() {
            return Err(TransportError::Closed);
        }
        let result = send_message(&mut self.stream, &self.framing, &self.encoding, message).await;
        if result.is_err() {
            self.open.store(false, Ordering::Release);
        }
        result
    }

    pub async fn send_response(&mut self, message: &Message) -> Result<(), TransportError> {
        if !self.is_open() {
            return Err(TransportError::Closed);
        }
        let result = send_response(&mut self.stream, &self.framing, &self.encoding, message).await;
        if result.is_err() {
            self.open.store(false, Ordering::Release);
        }
        result
    }

    pub async fn receive(&mut self) -> Result<Option<Message>, TransportError> {
        if !self.is_open() {
            return Ok(None);
        }
        let result = receive_message(
            &mut self.stream,
            &mut self.framing,
            &self.encoding,
            &mut self.pending_frames,
        )
        .await;
        if !matches!(result, Ok(Some(_))) {
            self.open.store(false, Ordering::Release);
        }
        result
    }

    pub async fn close(&mut self) -> Result<(), TransportError> {
        self.open.store(false, Ordering::Release);
        self.stream.shutdown().await?;
        Ok(())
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

    fn is_open(&self) -> bool {
        BinaryTcpConnection::is_open(self)
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        BinaryTcpConnection::close(self).await
    }
}

impl SplittableMessageConnection for BinaryTcpConnection {
    fn split(self: Box<Self>) -> (Box<dyn MessageSender>, Box<dyn MessageReceiver>) {
        let Self {
            stream,
            framing,
            encoding,
            pending_frames,
            open,
        } = *self;
        let (reader, writer) = stream.into_split();
        (
            Box::new(BinaryTcpSender {
                stream: writer,
                framing: framing.clone(),
                encoding: encoding.clone(),
                open: open.clone(),
            }),
            Box::new(BinaryTcpReceiver {
                stream: reader,
                framing,
                encoding,
                pending_frames,
                open,
            }),
        )
    }
}

#[async_trait]
impl MessageSender for BinaryTcpSender {
    async fn send(&mut self, message: &Message) -> Result<(), TransportError> {
        if !self.is_open() {
            return Err(TransportError::Closed);
        }
        let result = send_message(&mut self.stream, &self.framing, &self.encoding, message).await;
        if result.is_err() {
            self.open.store(false, Ordering::Release);
        }
        result
    }

    async fn send_response(&mut self, message: &Message) -> Result<(), TransportError> {
        if !self.is_open() {
            return Err(TransportError::Closed);
        }
        let result = send_response(&mut self.stream, &self.framing, &self.encoding, message).await;
        if result.is_err() {
            self.open.store(false, Ordering::Release);
        }
        result
    }

    fn is_open(&self) -> bool {
        self.open.load(Ordering::Acquire)
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        self.open.store(false, Ordering::Release);
        self.stream.shutdown().await?;
        Ok(())
    }
}

#[async_trait]
impl MessageReceiver for BinaryTcpReceiver {
    async fn receive(&mut self) -> Result<Option<Message>, TransportError> {
        if !self.is_open() {
            return Ok(None);
        }
        let result = receive_message(
            &mut self.stream,
            &mut self.framing,
            &self.encoding,
            &mut self.pending_frames,
        )
        .await;
        if !matches!(result, Ok(Some(_))) {
            self.open.store(false, Ordering::Release);
        }
        result
    }

    fn is_open(&self) -> bool {
        self.open.load(Ordering::Acquire)
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        self.open.store(false, Ordering::Release);
        Ok(())
    }
}

async fn send_message<S>(
    stream: &mut S,
    framing: &SyncByteLengthFraming,
    encoding: &BinaryEncoding,
    message: &Message,
) -> Result<(), TransportError>
where
    S: AsyncWrite + Unpin,
{
    let encoded = encoding.encode(message)?;
    send_encoded(stream, framing, encoded).await
}

async fn send_response<S>(
    stream: &mut S,
    framing: &SyncByteLengthFraming,
    encoding: &BinaryEncoding,
    message: &Message,
) -> Result<(), TransportError>
where
    S: AsyncWrite + Unpin,
{
    let maximum = framing.max_payload_length();
    let encoded = encoding.encode(message)?;
    if encoded.len() <= maximum {
        send_encoded(stream, framing, encoded).await?;
        return Ok(());
    }
    drop(encoded);

    let plan = plan_response(message, encoding, maximum)?;
    for chunk in &plan.chunks {
        let outgoing = plan.message(chunk);
        send_message(stream, framing, encoding, &outgoing).await?;
    }
    Ok(())
}

async fn send_encoded<S>(
    stream: &mut S,
    framing: &SyncByteLengthFraming,
    encoded: Bytes,
) -> Result<(), TransportError>
where
    S: AsyncWrite + Unpin,
{
    let frame = framing.encode_frame(&encoded)?;
    stream.write_all(&frame).await?;
    stream.flush().await?;
    Ok(())
}

async fn receive_message<S>(
    stream: &mut S,
    framing: &mut SyncByteLengthFraming,
    encoding: &BinaryEncoding,
    pending_frames: &mut VecDeque<Bytes>,
) -> Result<Option<Message>, TransportError>
where
    S: AsyncRead + Unpin,
{
    loop {
        if let Some(frame) = pending_frames.pop_front() {
            return encoding.decode(frame).map(Some).map_err(Into::into);
        }
        let mut buffer = [0u8; 8192];
        let count = stream.read(&mut buffer).await?;
        if count == 0 {
            if framing.is_empty() {
                return Ok(None);
            }
            return Err(TransportError::UnexpectedEof);
        }
        pending_frames.extend(framing.process_bytes(&buffer[..count]));
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use tokio::net::{TcpListener, TcpStream};

    use super::BinaryTcpConnection;
    use crate::messaging::SplittableMessageConnection;
    use crate::transport::TransportError;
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

    fn message() -> Message {
        let time = Timestamp::from_unix_seconds(1_700_000_000.125).unwrap();
        let samples = (0..1000)
            .map(|index| {
                Sample::new(
                    Value::Integer(index),
                    Some(Timestamp::from_unix_micros(time.as_unix_micros() + index)),
                )
            })
            .collect();
        Message::data(
            Path::from(["device", "history"]),
            SampleTree::new(samples, BTreeMap::new()),
        )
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
        let message = message();
        assert_eq!(message.data.total_samples(), 1000);
        for _ in 0..20 {
            client.send(&message).await.unwrap();
        }
        for _ in 0..20 {
            assert_eq!(client.receive().await.unwrap(), Some(message.clone()));
        }
        server.await.unwrap();
    }

    #[tokio::test]
    async fn split_round_trips_messages_over_loopback() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let (mut sender, mut receiver) = Box::new(BinaryTcpConnection::new(stream)).split();
            for _ in 0..20 {
                let message = receiver.receive().await.unwrap().unwrap();
                sender.send(&message).await.unwrap();
            }
        });

        let stream = TcpStream::connect(address).await.unwrap();
        let (mut sender, mut receiver) = Box::new(BinaryTcpConnection::new(stream)).split();
        let message = message();
        for _ in 0..20 {
            sender.send(&message).await.unwrap();
        }
        for _ in 0..20 {
            assert_eq!(receiver.receive().await.unwrap(), Some(message.clone()));
        }
        server.await.unwrap();
    }

    #[tokio::test]
    async fn close_updates_connection_and_split_handle_state() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let (client, server) = tokio::join!(TcpStream::connect(address), listener.accept());
        let client = client.unwrap();
        let (_server, _) = server.unwrap();
        let mut connection = BinaryTcpConnection::new(client);
        assert!(connection.is_open());
        connection.close().await.unwrap();
        assert!(!connection.is_open());
        assert_eq!(connection.receive().await.unwrap(), None);
        assert!(matches!(
            connection.send(&message()).await,
            Err(TransportError::Closed)
        ));

        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let (client, server) = tokio::join!(TcpStream::connect(address), listener.accept());
        let client = client.unwrap();
        let (_server, _) = server.unwrap();
        let (mut sender, mut receiver) = Box::new(BinaryTcpConnection::new(client)).split();
        assert!(sender.is_open());
        assert!(receiver.is_open());
        sender.close().await.unwrap();
        assert!(!sender.is_open());
        assert!(!receiver.is_open());
        assert_eq!(receiver.receive().await.unwrap(), None);
    }
}
