use std::collections::VecDeque;

use async_trait::async_trait;
use bytes::Bytes;

use crate::encoding::MessageEncoding;
use crate::framing::SyncByteLengthFraming;
use crate::messaging::{
    MessageConnection, MessageReceiver, MessageSender, SplittableMessageConnection, plan_response,
};
use crate::transport::TransportError;
use crate::{Message, MessageType};

#[async_trait]
pub trait StreamSender: Send {
    async fn send_bytes(&mut self, data: Bytes) -> Result<(), TransportError>;

    fn is_open(&self) -> bool {
        true
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        Ok(())
    }
}

#[async_trait]
pub trait StreamReceiver: Send {
    async fn receive_bytes(&mut self) -> Result<Option<Bytes>, TransportError>;

    fn is_open(&self) -> bool {
        true
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        Ok(())
    }
}

#[async_trait]
pub trait StreamConnection: Send {
    async fn send_bytes(&mut self, data: Bytes) -> Result<(), TransportError>;
    async fn receive_bytes(&mut self) -> Result<Option<Bytes>, TransportError>;

    fn is_open(&self) -> bool {
        true
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        Ok(())
    }
}

pub trait SplittableStreamConnection: StreamConnection {
    fn split(self: Box<Self>) -> (Box<dyn StreamSender>, Box<dyn StreamReceiver>);
}

#[async_trait]
impl StreamSender for Box<dyn StreamSender> {
    async fn send_bytes(&mut self, data: Bytes) -> Result<(), TransportError> {
        (**self).send_bytes(data).await
    }

    fn is_open(&self) -> bool {
        (**self).is_open()
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        (**self).close().await
    }
}

#[async_trait]
impl StreamReceiver for Box<dyn StreamReceiver> {
    async fn receive_bytes(&mut self) -> Result<Option<Bytes>, TransportError> {
        (**self).receive_bytes().await
    }

    fn is_open(&self) -> bool {
        (**self).is_open()
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        (**self).close().await
    }
}

#[async_trait]
impl<T> StreamSender for T
where
    T: StreamConnection + ?Sized,
{
    async fn send_bytes(&mut self, data: Bytes) -> Result<(), TransportError> {
        StreamConnection::send_bytes(self, data).await
    }

    fn is_open(&self) -> bool {
        StreamConnection::is_open(self)
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        StreamConnection::close(self).await
    }
}

#[async_trait]
impl<T> StreamReceiver for T
where
    T: StreamConnection + ?Sized,
{
    async fn receive_bytes(&mut self) -> Result<Option<Bytes>, TransportError> {
        StreamConnection::receive_bytes(self).await
    }

    fn is_open(&self) -> bool {
        StreamConnection::is_open(self)
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        StreamConnection::close(self).await
    }
}

#[async_trait]
pub trait FrameSender: Send {
    async fn send_frame(&mut self, frame: Bytes) -> Result<(), TransportError>;

    fn maximum_payload_length(&self) -> usize {
        65_535
    }

    fn is_open(&self) -> bool {
        true
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        Ok(())
    }
}

#[async_trait]
pub trait FrameReceiver: Send {
    async fn receive_frame(&mut self) -> Result<Option<Bytes>, TransportError>;

    fn is_open(&self) -> bool {
        true
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        Ok(())
    }
}

#[async_trait]
pub trait FrameConnection: Send {
    async fn send_frame(&mut self, frame: Bytes) -> Result<(), TransportError>;
    async fn receive_frame(&mut self) -> Result<Option<Bytes>, TransportError>;

    fn maximum_payload_length(&self) -> usize {
        65_535
    }

    fn is_open(&self) -> bool {
        true
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        Ok(())
    }
}

pub trait SplittableFrameConnection: FrameConnection {
    fn split(self: Box<Self>) -> (Box<dyn FrameSender>, Box<dyn FrameReceiver>);
}

#[async_trait]
impl FrameSender for Box<dyn FrameSender> {
    async fn send_frame(&mut self, frame: Bytes) -> Result<(), TransportError> {
        (**self).send_frame(frame).await
    }

    fn maximum_payload_length(&self) -> usize {
        (**self).maximum_payload_length()
    }

    fn is_open(&self) -> bool {
        (**self).is_open()
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        (**self).close().await
    }
}

#[async_trait]
impl FrameReceiver for Box<dyn FrameReceiver> {
    async fn receive_frame(&mut self) -> Result<Option<Bytes>, TransportError> {
        (**self).receive_frame().await
    }

    fn is_open(&self) -> bool {
        (**self).is_open()
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        (**self).close().await
    }
}

#[async_trait]
impl<T> FrameSender for T
where
    T: FrameConnection + ?Sized,
{
    async fn send_frame(&mut self, frame: Bytes) -> Result<(), TransportError> {
        FrameConnection::send_frame(self, frame).await
    }

    fn maximum_payload_length(&self) -> usize {
        FrameConnection::maximum_payload_length(self)
    }

    fn is_open(&self) -> bool {
        FrameConnection::is_open(self)
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        FrameConnection::close(self).await
    }
}

#[async_trait]
impl<T> FrameReceiver for T
where
    T: FrameConnection + ?Sized,
{
    async fn receive_frame(&mut self) -> Result<Option<Bytes>, TransportError> {
        FrameConnection::receive_frame(self).await
    }

    fn is_open(&self) -> bool {
        FrameConnection::is_open(self)
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        FrameConnection::close(self).await
    }
}

pub struct DecodedStream<S> {
    stream: S,
    framing: SyncByteLengthFraming,
    pending_frames: VecDeque<Bytes>,
}

impl<S> DecodedStream<S> {
    pub fn new(stream: S, framing: SyncByteLengthFraming) -> Self {
        Self {
            stream,
            framing,
            pending_frames: VecDeque::new(),
        }
    }

    pub fn apply<E>(self, encoding: E) -> DecodedConnection<Self, E> {
        DecodedConnection::new(self, encoding)
    }

    pub fn into_inner(self) -> S {
        self.stream
    }
}

struct DecodedStreamSender {
    stream: Box<dyn StreamSender>,
    framing: SyncByteLengthFraming,
}

struct DecodedStreamReceiver {
    stream: Box<dyn StreamReceiver>,
    framing: SyncByteLengthFraming,
    pending_frames: VecDeque<Bytes>,
}

#[async_trait]
impl<S> FrameConnection for DecodedStream<S>
where
    S: StreamConnection + 'static,
{
    async fn send_frame(&mut self, frame: Bytes) -> Result<(), TransportError> {
        send_frame(&mut self.stream, &self.framing, frame).await
    }

    async fn receive_frame(&mut self) -> Result<Option<Bytes>, TransportError> {
        receive_frame(
            &mut self.stream,
            &mut self.framing,
            &mut self.pending_frames,
        )
        .await
    }

    fn maximum_payload_length(&self) -> usize {
        self.framing.max_payload_length()
    }

    fn is_open(&self) -> bool {
        self.stream.is_open()
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        self.stream.close().await
    }
}

#[async_trait]
impl FrameSender for DecodedStreamSender {
    async fn send_frame(&mut self, frame: Bytes) -> Result<(), TransportError> {
        send_frame(&mut self.stream, &self.framing, frame).await
    }

    fn maximum_payload_length(&self) -> usize {
        self.framing.max_payload_length()
    }

    fn is_open(&self) -> bool {
        self.stream.is_open()
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        self.stream.close().await
    }
}

#[async_trait]
impl FrameReceiver for DecodedStreamReceiver {
    async fn receive_frame(&mut self) -> Result<Option<Bytes>, TransportError> {
        receive_frame(
            &mut self.stream,
            &mut self.framing,
            &mut self.pending_frames,
        )
        .await
    }

    fn is_open(&self) -> bool {
        self.stream.is_open()
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        self.stream.close().await
    }
}

impl<S> SplittableFrameConnection for DecodedStream<S>
where
    S: SplittableStreamConnection + 'static,
{
    fn split(self: Box<Self>) -> (Box<dyn FrameSender>, Box<dyn FrameReceiver>) {
        let Self {
            stream,
            framing,
            pending_frames,
        } = *self;
        let (sender, receiver) = Box::new(stream).split();
        (
            Box::new(DecodedStreamSender {
                stream: sender,
                framing: framing.clone(),
            }),
            Box::new(DecodedStreamReceiver {
                stream: receiver,
                framing,
                pending_frames,
            }),
        )
    }
}

pub struct DecodedConnection<F, E> {
    connection: F,
    encoding: E,
}

impl<F, E> DecodedConnection<F, E> {
    pub fn new(connection: F, encoding: E) -> Self {
        Self {
            connection,
            encoding,
        }
    }

    pub fn into_inner(self) -> F {
        self.connection
    }
}

struct DecodedConnectionSender<E> {
    connection: Box<dyn FrameSender>,
    encoding: E,
}

struct DecodedConnectionReceiver<E> {
    connection: Box<dyn FrameReceiver>,
    encoding: E,
}

#[async_trait]
impl<F, E> MessageConnection for DecodedConnection<F, E>
where
    F: FrameConnection + 'static,
    E: MessageEncoding + Send + Sync + 'static,
{
    async fn send(&mut self, message: &Message) -> Result<(), TransportError> {
        send_message(&mut self.connection, &self.encoding, message).await
    }

    async fn receive(&mut self) -> Result<Option<Message>, TransportError> {
        receive_message(&mut self.connection, &self.encoding).await
    }

    async fn send_response(&mut self, message: &Message) -> Result<(), TransportError> {
        send_response(&mut self.connection, &self.encoding, message).await
    }

    fn is_open(&self) -> bool {
        self.connection.is_open()
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        self.connection.close().await
    }
}

#[async_trait]
impl<E> MessageSender for DecodedConnectionSender<E>
where
    E: MessageEncoding + Send + Sync + 'static,
{
    async fn send(&mut self, message: &Message) -> Result<(), TransportError> {
        send_message(&mut self.connection, &self.encoding, message).await
    }

    async fn send_response(&mut self, message: &Message) -> Result<(), TransportError> {
        send_response(&mut self.connection, &self.encoding, message).await
    }

    fn is_open(&self) -> bool {
        self.connection.is_open()
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        self.connection.close().await
    }
}

#[async_trait]
impl<E> MessageReceiver for DecodedConnectionReceiver<E>
where
    E: MessageEncoding + Send + Sync + 'static,
{
    async fn receive(&mut self) -> Result<Option<Message>, TransportError> {
        receive_message(&mut self.connection, &self.encoding).await
    }

    fn is_open(&self) -> bool {
        self.connection.is_open()
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        self.connection.close().await
    }
}

impl<F, E> SplittableMessageConnection for DecodedConnection<F, E>
where
    F: SplittableFrameConnection + 'static,
    E: MessageEncoding + Clone + Send + Sync + 'static,
{
    fn split(self: Box<Self>) -> (Box<dyn MessageSender>, Box<dyn MessageReceiver>) {
        let Self {
            connection,
            encoding,
        } = *self;
        let (sender, receiver) = Box::new(connection).split();
        (
            Box::new(DecodedConnectionSender {
                connection: sender,
                encoding: encoding.clone(),
            }),
            Box::new(DecodedConnectionReceiver {
                connection: receiver,
                encoding,
            }),
        )
    }
}

async fn send_frame<S>(
    stream: &mut S,
    framing: &SyncByteLengthFraming,
    frame: Bytes,
) -> Result<(), TransportError>
where
    S: StreamSender + ?Sized,
{
    if !stream.is_open() {
        return Err(TransportError::Closed);
    }
    let encoded = framing.encode_frame(&frame)?;
    stream.send_bytes(encoded).await
}

async fn receive_frame<S>(
    stream: &mut S,
    framing: &mut SyncByteLengthFraming,
    pending_frames: &mut VecDeque<Bytes>,
) -> Result<Option<Bytes>, TransportError>
where
    S: StreamReceiver + ?Sized,
{
    loop {
        if let Some(frame) = pending_frames.pop_front() {
            return Ok(Some(frame));
        }
        let Some(data) = stream.receive_bytes().await? else {
            if framing.is_empty() {
                return Ok(None);
            }
            return Err(TransportError::UnexpectedEof);
        };
        pending_frames.extend(framing.process_bytes(&data));
    }
}

async fn send_message<F, E>(
    connection: &mut F,
    encoding: &E,
    message: &Message,
) -> Result<(), TransportError>
where
    F: FrameSender + ?Sized,
    E: MessageEncoding + ?Sized,
{
    if !connection.is_open() {
        return Err(TransportError::Closed);
    }
    connection.send_frame(encoding.encode(message)?).await
}

async fn send_response<F, E>(
    connection: &mut F,
    encoding: &E,
    message: &Message,
) -> Result<(), TransportError>
where
    F: FrameSender + ?Sized,
    E: MessageEncoding + ?Sized,
{
    if message.message_type != MessageType::Data || message.id.is_none() {
        return send_message(connection, encoding, message).await;
    }
    let maximum = connection.maximum_payload_length();
    let encoded = encoding.encode(message)?;
    if encoded.len() <= maximum {
        connection.send_frame(encoded).await?;
        return Ok(());
    }
    drop(encoded);
    let plan = plan_response(message, encoding, maximum)?;
    for chunk in &plan.chunks {
        let outgoing = plan.message(chunk);
        send_message(connection, encoding, &outgoing).await?;
    }
    Ok(())
}

async fn receive_message<F, E>(
    connection: &mut F,
    encoding: &E,
) -> Result<Option<Message>, TransportError>
where
    F: FrameReceiver + ?Sized,
    E: MessageEncoding + ?Sized,
{
    let Some(frame) = connection.receive_frame().await? else {
        return Ok(None);
    };
    encoding.decode(frame).map(Some).map_err(Into::into)
}
