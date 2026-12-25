use std::future::Future;
use std::hash::{Hash, Hasher};
use std::net::Shutdown;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, Weak};

use async_trait::async_trait;
use bytes::Bytes;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};

use crate::framing::SyncByteLengthFraming;
use crate::transport::TransportError;
use crate::transport::connection::{
    DecodedStream, SplittableStreamConnection, StreamConnection, StreamReceiver, StreamSender,
};

static NEXT_CONNECTION_ID: AtomicU64 = AtomicU64::new(1);

type OnCloseCallback = Arc<dyn Fn() + Send + Sync + 'static>;

struct TcpState {
    id: u64,
    control: std::net::TcpStream,
    open: AtomicBool,
    received: AtomicU64,
    transmitted: AtomicU64,
    callbacks: StdMutex<Vec<OnCloseCallback>>,
}

impl TcpState {
    fn is_open(&self) -> bool {
        self.open.load(Ordering::Acquire)
    }

    fn close(&self) {
        if self.open.swap(false, Ordering::AcqRel) {
            let _ = self.control.shutdown(Shutdown::Both);
            let callbacks = {
                let mut registered = self.callbacks.lock().expect("close callback lock poisoned");
                std::mem::take(&mut *registered)
            };
            for callback in callbacks {
                let _ = catch_unwind(AssertUnwindSafe(|| callback()));
            }
        }
    }

    fn on_close(&self, callback: Option<OnCloseCallback>) {
        let mut registered = self.callbacks.lock().expect("close callback lock poisoned");
        if self.is_open() {
            match callback {
                Some(callback) => registered.push(callback),
                None => registered.clear(),
            }
            return;
        }
        drop(registered);
        if let Some(callback) = callback {
            let _ = catch_unwind(AssertUnwindSafe(|| callback()));
        }
    }
}

pub struct TcpSocketConnection {
    stream: TcpStream,
    state: Arc<TcpState>,
}

struct TcpSocketSender {
    stream: OwnedWriteHalf,
    state: Arc<TcpState>,
}

struct TcpSocketReceiver {
    stream: OwnedReadHalf,
    state: Arc<TcpState>,
}

impl TcpSocketConnection {
    pub fn new(stream: TcpStream) -> Self {
        Self::try_new(stream).expect("failed to configure TCP connection")
    }

    pub fn try_new(stream: TcpStream) -> Result<Self, TransportError> {
        stream.set_nodelay(true)?;
        let standard = stream.into_std()?;
        let control = standard.try_clone()?;
        let stream = TcpStream::from_std(standard)?;
        Ok(Self {
            stream,
            state: Arc::new(TcpState {
                id: NEXT_CONNECTION_ID.fetch_add(1, Ordering::Relaxed),
                control,
                open: AtomicBool::new(true),
                received: AtomicU64::new(0),
                transmitted: AtomicU64::new(0),
                callbacks: StdMutex::new(Vec::new()),
            }),
        })
    }

    pub fn id(&self) -> u64 {
        self.state.id
    }

    pub fn is_open(&self) -> bool {
        self.state.is_open()
    }

    pub fn received_bytes(&self) -> u64 {
        self.state.received.load(Ordering::Acquire)
    }

    pub fn transmitted_bytes(&self) -> u64 {
        self.state.transmitted.load(Ordering::Acquire)
    }

    pub fn reset_counters(&self) {
        self.state.received.store(0, Ordering::Release);
        self.state.transmitted.store(0, Ordering::Release);
    }

    pub fn local_addr(&self) -> Result<std::net::SocketAddr, TransportError> {
        self.stream.local_addr().map_err(Into::into)
    }

    pub fn peer_addr(&self) -> Result<std::net::SocketAddr, TransportError> {
        self.stream.peer_addr().map_err(Into::into)
    }

    pub fn on_close<F>(&self, callback: F)
    where
        F: Fn() + Send + Sync + 'static,
    {
        self.state.on_close(Some(Arc::new(callback)));
    }

    pub fn clear_on_close(&self) {
        self.state.on_close(None);
    }

    pub async fn close(&self) -> Result<(), TransportError> {
        self.state.close();
        Ok(())
    }

    pub async fn send_bytes(&mut self, data: Bytes) -> Result<(), TransportError> {
        send_stream(&mut self.stream, &self.state, data).await
    }

    pub async fn receive_bytes(&mut self) -> Result<Option<Bytes>, TransportError> {
        receive_stream(&mut self.stream, &self.state).await
    }

    pub fn apply(self, framing: SyncByteLengthFraming) -> DecodedStream<Self> {
        DecodedStream::new(self, framing)
    }

    pub fn into_inner(self) -> TcpStream {
        self.stream
    }
}

impl PartialEq for TcpSocketConnection {
    fn eq(&self, other: &Self) -> bool {
        self.id() == other.id()
    }
}

impl Eq for TcpSocketConnection {}

impl Hash for TcpSocketConnection {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.id().hash(state);
    }
}

#[async_trait]
impl StreamConnection for TcpSocketConnection {
    async fn send_bytes(&mut self, data: Bytes) -> Result<(), TransportError> {
        TcpSocketConnection::send_bytes(self, data).await
    }

    async fn receive_bytes(&mut self) -> Result<Option<Bytes>, TransportError> {
        TcpSocketConnection::receive_bytes(self).await
    }

    fn is_open(&self) -> bool {
        TcpSocketConnection::is_open(self)
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        TcpSocketConnection::close(self).await
    }
}

impl SplittableStreamConnection for TcpSocketConnection {
    fn split(self: Box<Self>) -> (Box<dyn StreamSender>, Box<dyn StreamReceiver>) {
        let Self { stream, state } = *self;
        let (reader, writer) = stream.into_split();
        (
            Box::new(TcpSocketSender {
                stream: writer,
                state: state.clone(),
            }),
            Box::new(TcpSocketReceiver {
                stream: reader,
                state,
            }),
        )
    }
}

#[async_trait]
impl StreamSender for TcpSocketSender {
    async fn send_bytes(&mut self, data: Bytes) -> Result<(), TransportError> {
        send_stream(&mut self.stream, &self.state, data).await
    }

    fn is_open(&self) -> bool {
        self.state.is_open()
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        self.state.close();
        Ok(())
    }
}

#[async_trait]
impl StreamReceiver for TcpSocketReceiver {
    async fn receive_bytes(&mut self) -> Result<Option<Bytes>, TransportError> {
        receive_stream(&mut self.stream, &self.state).await
    }

    fn is_open(&self) -> bool {
        self.state.is_open()
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        self.state.close();
        Ok(())
    }
}

async fn send_stream<S>(stream: &mut S, state: &TcpState, data: Bytes) -> Result<(), TransportError>
where
    S: AsyncWrite + Unpin,
{
    if !state.is_open() {
        return Err(TransportError::Closed);
    }
    let result = async {
        stream.write_all(&data).await?;
        stream.flush().await
    }
    .await;
    if let Err(error) = result {
        state.close();
        return Err(error.into());
    }
    state
        .transmitted
        .fetch_add(data.len() as u64, Ordering::AcqRel);
    Ok(())
}

async fn receive_stream<S>(
    stream: &mut S,
    state: &TcpState,
) -> Result<Option<Bytes>, TransportError>
where
    S: AsyncRead + Unpin,
{
    if !state.is_open() {
        return Ok(None);
    }
    let mut buffer = [0u8; 8192];
    match stream.read(&mut buffer).await {
        Ok(0) => {
            state.close();
            Ok(None)
        }
        Ok(count) => {
            state.received.fetch_add(count as u64, Ordering::AcqRel);
            Ok(Some(Bytes::copy_from_slice(&buffer[..count])))
        }
        Err(error) => {
            state.close();
            Err(error.into())
        }
    }
}

#[derive(Clone, Debug)]
pub struct TcpSocketClient {
    host: String,
    port: u16,
}

impl TcpSocketClient {
    pub fn new(host: impl Into<String>, port: u16) -> Self {
        Self {
            host: host.into(),
            port,
        }
    }

    pub async fn connect(&self) -> Result<TcpSocketConnection, TransportError> {
        let stream = TcpStream::connect((self.host.as_str(), self.port)).await?;
        TcpSocketConnection::try_new(stream)
    }
}

pub struct TcpSocketServer {
    host: String,
    port: u16,
    listener: Option<TcpListener>,
    connections: StdMutex<Vec<Weak<TcpState>>>,
}

impl TcpSocketServer {
    pub fn new(host: impl Into<String>, port: u16) -> Self {
        Self {
            host: host.into(),
            port,
            listener: None,
            connections: StdMutex::new(Vec::new()),
        }
    }

    pub async fn bind(address: &str) -> Result<Self, TransportError> {
        let listener = TcpListener::bind(address).await?;
        let local = listener.local_addr()?;
        let mut server = Self::new(local.ip().to_string(), local.port());
        server.listener = Some(listener);
        Ok(server)
    }

    pub async fn start(&mut self) -> Result<bool, TransportError> {
        if self.is_running() {
            return Ok(false);
        }
        self.listener = Some(TcpListener::bind((self.host.as_str(), self.port)).await?);
        Ok(true)
    }

    pub fn stop(&mut self) -> bool {
        self.listener.take();
        let connections = {
            let mut registered = self
                .connections
                .lock()
                .expect("connection list lock poisoned");
            std::mem::take(&mut *registered)
        };
        for connection in connections.iter().filter_map(Weak::upgrade) {
            connection.close();
        }
        true
    }

    pub fn is_running(&self) -> bool {
        self.listener.is_some()
    }

    pub fn local_addr(&self) -> Result<std::net::SocketAddr, TransportError> {
        self.listener
            .as_ref()
            .ok_or(TransportError::Closed)?
            .local_addr()
            .map_err(Into::into)
    }

    pub fn local_port(&self) -> Result<u16, TransportError> {
        Ok(self.local_addr()?.port())
    }

    pub fn number_of_connections(&self) -> usize {
        self.connections
            .lock()
            .expect("connection list lock poisoned")
            .iter()
            .filter_map(Weak::upgrade)
            .count()
    }

    pub fn number_of_active_connections(&self) -> usize {
        let mut registered = self
            .connections
            .lock()
            .expect("connection list lock poisoned");
        registered.retain(|connection| {
            connection
                .upgrade()
                .is_some_and(|connection| connection.is_open())
        });
        registered.len()
    }

    pub async fn accept(&self) -> Result<TcpSocketConnection, TransportError> {
        let listener = self.listener.as_ref().ok_or(TransportError::Closed)?;
        let (stream, _) = listener.accept().await?;
        let connection = TcpSocketConnection::try_new(stream)?;
        self.connections
            .lock()
            .expect("connection list lock poisoned")
            .push(Arc::downgrade(&connection.state));
        Ok(connection)
    }

    pub async fn serve<F, Fut>(&self, mut on_connection: F) -> Result<(), TransportError>
    where
        F: FnMut(TcpSocketConnection) -> Fut,
        Fut: Future<Output = Result<(), TransportError>>,
    {
        loop {
            let connection = self.accept().await?;
            on_connection(connection).await?;
        }
    }
}

impl Drop for TcpSocketServer {
    fn drop(&mut self) {
        self.stop();
    }
}
