mod frame;
mod handshake;

#[cfg(test)]
mod tests;

use std::future::Future;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

use crate::Message;
use crate::encoding::{BinaryEncoding, MessageEncoding};
use crate::messaging::{
    MessageConnection, MessageReceiver, MessageSender, SplittableMessageConnection, plan_response,
};
use crate::transport::TransportError;
use frame::{FrameReader, FrameWriter};
use handshake::{client_handshake, normalize_path, server_handshake};

const DEFAULT_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

async fn run_handshake<T, F>(future: F, duration: Duration) -> Result<T, TransportError>
where
    F: Future<Output = Result<T, TransportError>>,
{
    match timeout(duration, future).await {
        Ok(result) => result,
        Err(_) => Err(TransportError::Connect(
            "WebSocket handshake timed out".to_owned(),
        )),
    }
}

#[derive(Clone, Debug)]
pub struct WebSocketConfig {
    pub max_message_size: usize,
    pub path: Option<String>,
}

impl Default for WebSocketConfig {
    fn default() -> Self {
        Self {
            max_message_size: 1_048_576,
            path: None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct WebSocketClient {
    config: WebSocketConfig,
    handshake_timeout: Duration,
}

impl Default for WebSocketClient {
    fn default() -> Self {
        Self {
            config: WebSocketConfig::default(),
            handshake_timeout: DEFAULT_HANDSHAKE_TIMEOUT,
        }
    }
}

impl WebSocketClient {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_config(config: WebSocketConfig) -> Self {
        Self {
            config,
            handshake_timeout: DEFAULT_HANDSHAKE_TIMEOUT,
        }
    }

    pub fn with_handshake_timeout(mut self, timeout: Duration) -> Self {
        self.handshake_timeout = timeout;
        self
    }

    pub async fn connect(&self, address: &str) -> Result<WebSocketConnection, TransportError> {
        let mut stream = TcpStream::connect(address).await?;
        let path = normalize_path(self.config.path.as_deref());
        run_handshake(
            client_handshake(&mut stream, address, &path),
            self.handshake_timeout,
        )
        .await?;
        Ok(WebSocketConnection::new(
            stream,
            true,
            false,
            self.config.max_message_size,
        ))
    }
}

pub struct WebSocketServer {
    listener: Option<TcpListener>,
    config: WebSocketConfig,
    handshake_timeout: Duration,
}

impl WebSocketServer {
    pub async fn bind(address: &str) -> Result<Self, TransportError> {
        Self::bind_with_config(address, WebSocketConfig::default()).await
    }

    pub async fn bind_with_config(
        address: &str,
        config: WebSocketConfig,
    ) -> Result<Self, TransportError> {
        Ok(Self {
            listener: Some(TcpListener::bind(address).await?),
            config,
            handshake_timeout: DEFAULT_HANDSHAKE_TIMEOUT,
        })
    }

    pub fn with_handshake_timeout(mut self, timeout: Duration) -> Self {
        self.handshake_timeout = timeout;
        self
    }

    pub fn local_addr(&self) -> Result<std::net::SocketAddr, TransportError> {
        self.listener
            .as_ref()
            .ok_or(TransportError::Closed)?
            .local_addr()
            .map_err(Into::into)
    }

    pub fn is_open(&self) -> bool {
        self.listener.is_some()
    }

    pub fn close(&mut self) {
        self.listener.take();
    }

    pub async fn accept(&self) -> Result<WebSocketConnection, TransportError> {
        let listener = self.listener.as_ref().ok_or(TransportError::Closed)?;
        let (mut stream, _) = listener.accept().await?;
        let actual_path =
            run_handshake(server_handshake(&mut stream), self.handshake_timeout).await?;
        let connection =
            WebSocketConnection::new(stream, false, true, self.config.max_message_size);
        if let Some(expected) = self
            .config
            .path
            .as_deref()
            .map(|path| normalize_path(Some(path)))
            && actual_path != expected
        {
            connection.writer.close(1008).await?;
            return Err(TransportError::Connect(format!(
                "invalid WebSocket path {actual_path}"
            )));
        }
        Ok(connection)
    }
}

pub struct WebSocketConnection {
    reader: FrameReader,
    writer: FrameWriter,
}

impl WebSocketConnection {
    fn new(
        stream: TcpStream,
        mask_outgoing: bool,
        require_masked: bool,
        max_message_size: usize,
    ) -> Self {
        let (reader, writer) =
            frame::channel(stream, mask_outgoing, require_masked, max_message_size);
        Self { reader, writer }
    }

    pub fn is_open(&self) -> bool {
        self.writer.is_open()
    }

    pub async fn close(&mut self) -> Result<(), TransportError> {
        self.writer.close(1000).await
    }

    pub async fn send_frame(&mut self, frame: Bytes) -> Result<(), TransportError> {
        self.writer.send_binary(frame).await
    }

    pub async fn receive_frame(&mut self) -> Result<Option<Bytes>, TransportError> {
        self.reader.receive().await
    }

    pub fn with_encoding<E>(self, encoding: E) -> WebSocketMessageConnection<E> {
        WebSocketMessageConnection {
            connection: self,
            encoding,
        }
    }

    pub fn binary(self) -> WebSocketMessageConnection<BinaryEncoding> {
        self.with_encoding(BinaryEncoding::default())
    }
}

pub struct WebSocketMessageConnection<E> {
    connection: WebSocketConnection,
    encoding: E,
}

impl<E> WebSocketMessageConnection<E> {
    pub fn into_inner(self) -> WebSocketConnection {
        self.connection
    }

    pub fn is_open(&self) -> bool {
        self.connection.is_open()
    }

    pub async fn close(&mut self) -> Result<(), TransportError> {
        self.connection.close().await
    }

    pub async fn send(&mut self, message: &Message) -> Result<(), TransportError>
    where
        E: MessageEncoding,
    {
        send_message(&self.connection.writer, &self.encoding, message).await
    }

    pub async fn receive(&mut self) -> Result<Option<Message>, TransportError>
    where
        E: MessageEncoding,
    {
        receive_message(&mut self.connection.reader, &self.encoding).await
    }

    pub async fn send_response(&mut self, message: &Message) -> Result<(), TransportError>
    where
        E: MessageEncoding,
    {
        send_response(&self.connection.writer, &self.encoding, message).await
    }
}

#[async_trait]
impl<E> MessageConnection for WebSocketMessageConnection<E>
where
    E: MessageEncoding + Send + Sync + 'static,
{
    async fn send(&mut self, message: &Message) -> Result<(), TransportError> {
        WebSocketMessageConnection::send(self, message).await
    }

    async fn receive(&mut self) -> Result<Option<Message>, TransportError> {
        WebSocketMessageConnection::receive(self).await
    }

    async fn send_response(&mut self, message: &Message) -> Result<(), TransportError> {
        WebSocketMessageConnection::send_response(self, message).await
    }

    fn is_open(&self) -> bool {
        self.connection.is_open()
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        self.connection.close().await
    }
}

impl<E> SplittableMessageConnection for WebSocketMessageConnection<E>
where
    E: MessageEncoding + Clone + Send + Sync + 'static,
{
    fn split(self: Box<Self>) -> (Box<dyn MessageSender>, Box<dyn MessageReceiver>) {
        let WebSocketConnection { reader, writer } = self.connection;
        (
            Box::new(WebSocketMessageSender {
                writer,
                encoding: self.encoding.clone(),
            }),
            Box::new(WebSocketMessageReceiver {
                reader,
                encoding: self.encoding,
            }),
        )
    }
}

struct WebSocketMessageSender<E> {
    writer: FrameWriter,
    encoding: E,
}

#[async_trait]
impl<E> MessageSender for WebSocketMessageSender<E>
where
    E: MessageEncoding + Send + Sync + 'static,
{
    async fn send(&mut self, message: &Message) -> Result<(), TransportError> {
        send_message(&self.writer, &self.encoding, message).await
    }

    async fn send_response(&mut self, message: &Message) -> Result<(), TransportError> {
        send_response(&self.writer, &self.encoding, message).await
    }

    fn is_open(&self) -> bool {
        self.writer.is_open()
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        self.writer.close(1000).await
    }
}

struct WebSocketMessageReceiver<E> {
    reader: FrameReader,
    encoding: E,
}

#[async_trait]
impl<E> MessageReceiver for WebSocketMessageReceiver<E>
where
    E: MessageEncoding + Send + Sync + 'static,
{
    async fn receive(&mut self) -> Result<Option<Message>, TransportError> {
        receive_message(&mut self.reader, &self.encoding).await
    }

    fn is_open(&self) -> bool {
        self.reader.is_open()
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        self.reader.close().await
    }
}

async fn send_message<E>(
    writer: &FrameWriter,
    encoding: &E,
    message: &Message,
) -> Result<(), TransportError>
where
    E: MessageEncoding + ?Sized,
{
    writer.send_binary(encoding.encode(message)?).await
}

async fn send_response<E>(
    writer: &FrameWriter,
    encoding: &E,
    message: &Message,
) -> Result<(), TransportError>
where
    E: MessageEncoding + ?Sized,
{
    let maximum = writer.max_message_size();
    let encoded = encoding.encode(message)?;
    if encoded.len() <= maximum {
        writer.send_binary(encoded).await?;
        return Ok(());
    }
    drop(encoded);
    let plan = plan_response(message, encoding, maximum)?;
    for chunk in &plan.chunks {
        let outgoing = plan.message(chunk);
        send_message(writer, encoding, &outgoing).await?;
    }
    Ok(())
}

async fn receive_message<E>(
    reader: &mut FrameReader,
    encoding: &E,
) -> Result<Option<Message>, TransportError>
where
    E: MessageEncoding + ?Sized,
{
    let Some(frame) = reader.receive().await? else {
        return Ok(None);
    };
    encoding.decode(frame).map(Some).map_err(Into::into)
}
