use std::collections::{BTreeMap, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};

use async_trait::async_trait;
use bytes::Bytes;
use tokio::net::{ToSocketAddrs, UdpSocket as TokioUdpSocket};
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use crate::Message;
use crate::encoding::{BinaryEncoding, MessageEncoding};
use crate::messaging::{
    MessageConnection, MessageReceiver, MessageSender, SplittableMessageConnection, plan_response,
};
use crate::transport::TransportError;

#[derive(Clone, Copy, Debug)]
pub struct UdpConfig {
    pub maximum_payload_length: usize,
    pub max_pending_frames: usize,
    pub max_consecutive_errors: usize,
}

impl Default for UdpConfig {
    fn default() -> Self {
        Self {
            maximum_payload_length: 65_535,
            max_pending_frames: 1_000,
            max_consecutive_errors: 10,
        }
    }
}

pub struct UdpSocket {
    inner: Arc<UdpSocketInner>,
}

struct UdpSocketInner {
    socket: Mutex<Option<Arc<TokioUdpSocket>>>,
    connections: Mutex<BTreeMap<SocketAddr, Weak<UdpConnectionInner>>>,
    incoming: Mutex<VecDeque<Arc<UdpConnectionInner>>>,
    incoming_notify: Notify,
    task: Mutex<Option<JoinHandle<()>>>,
    closed: AtomicBool,
    config: UdpConfig,
}

impl UdpSocket {
    pub async fn bind(address: impl ToSocketAddrs) -> Result<Self, TransportError> {
        Self::bind_with_config(address, UdpConfig::default()).await
    }

    pub async fn bind_with_config(
        address: impl ToSocketAddrs,
        config: UdpConfig,
    ) -> Result<Self, TransportError> {
        if config.maximum_payload_length > 65_535 {
            return Err(TransportError::InvalidConfiguration(
                "UDP maximum payload length exceeds 65535 bytes".to_owned(),
            ));
        }
        let socket = Arc::new(TokioUdpSocket::bind(address).await?);
        let inner = Arc::new(UdpSocketInner {
            socket: Mutex::new(Some(socket.clone())),
            connections: Mutex::new(BTreeMap::new()),
            incoming: Mutex::new(VecDeque::new()),
            incoming_notify: Notify::new(),
            task: Mutex::new(None),
            closed: AtomicBool::new(false),
            config,
        });
        let task = tokio::spawn(receive_loop(inner.clone(), socket));
        *inner.task.lock().unwrap() = Some(task);
        Ok(Self { inner })
    }

    pub fn local_addr(&self) -> Result<SocketAddr, TransportError> {
        let socket = self.inner.socket.lock().unwrap();
        socket
            .as_ref()
            .ok_or(TransportError::Closed)?
            .local_addr()
            .map_err(Into::into)
    }

    pub fn is_open(&self) -> bool {
        self.inner.is_open()
    }

    pub fn connect(&self, remote: SocketAddr) -> Result<UdpConnection, TransportError> {
        self.inner
            .get_or_create(remote)
            .map(|(inner, _)| UdpConnection { inner })
    }

    pub async fn accept(&self) -> Result<UdpConnection, TransportError> {
        loop {
            let notified = self.inner.incoming_notify.notified();
            tokio::pin!(notified);
            if let Some(inner) = self.inner.incoming.lock().unwrap().pop_front() {
                if inner.is_open() {
                    return Ok(UdpConnection { inner });
                }
                continue;
            }
            if !self.inner.is_open() {
                return Err(TransportError::Closed);
            }
            notified.await;
        }
    }

    pub async fn close(&self) {
        if let Some(task) = self.inner.close_inner() {
            task.abort();
            let _ = task.await;
        }
    }
}

impl Drop for UdpSocket {
    fn drop(&mut self) {
        if let Some(task) = self.inner.close_inner() {
            task.abort();
        }
    }
}

impl UdpSocketInner {
    fn is_open(&self) -> bool {
        !self.closed.load(Ordering::Acquire) && self.socket.lock().unwrap().is_some()
    }

    fn socket(&self) -> Result<Arc<TokioUdpSocket>, TransportError> {
        self.socket
            .lock()
            .unwrap()
            .clone()
            .ok_or(TransportError::Closed)
    }

    fn get_or_create(
        self: &Arc<Self>,
        remote: SocketAddr,
    ) -> Result<(Arc<UdpConnectionInner>, bool), TransportError> {
        if !self.is_open() {
            return Err(TransportError::Closed);
        }
        let mut connections = self.connections.lock().unwrap();
        if !self.is_open() {
            return Err(TransportError::Closed);
        }
        if let Some(existing) = connections.get(&remote).and_then(Weak::upgrade) {
            if existing.is_open() {
                return Ok((existing, false));
            }
        }
        connections.remove(&remote);
        let connection = self.create_connection(remote, &mut connections);
        Ok((connection, true))
    }

    fn create_connection(
        self: &Arc<Self>,
        remote: SocketAddr,
        connections: &mut BTreeMap<SocketAddr, Weak<UdpConnectionInner>>,
    ) -> Arc<UdpConnectionInner> {
        let connection = Arc::new(UdpConnectionInner {
            remote,
            socket: Arc::downgrade(self),
            pending: Mutex::new(VecDeque::new()),
            notify: Notify::new(),
            closed: AtomicBool::new(false),
            max_pending_frames: self.config.max_pending_frames,
        });
        connections.insert(remote, Arc::downgrade(&connection));
        connection
    }

    fn deliver(self: &Arc<Self>, remote: SocketAddr, frame: Bytes) -> Result<(), TransportError> {
        let (connection, created) = self.get_or_create(remote)?;
        if created && connection.is_open() {
            self.incoming.lock().unwrap().push_back(connection.clone());
            self.incoming_notify.notify_one();
        }
        connection.deliver(frame);
        Ok(())
    }

    fn close_inner(&self) -> Option<JoinHandle<()>> {
        if self.closed.swap(true, Ordering::AcqRel) {
            return None;
        }
        self.socket.lock().unwrap().take();
        let connections = {
            let mut guard = self.connections.lock().unwrap();
            std::mem::take(&mut *guard)
        };
        self.incoming.lock().unwrap().clear();
        for connection in connections.values().filter_map(Weak::upgrade) {
            connection.close();
        }
        self.incoming_notify.notify_waiters();
        self.task.lock().unwrap().take()
    }
}

async fn receive_loop(inner: Arc<UdpSocketInner>, socket: Arc<TokioUdpSocket>) {
    let mut buffer = vec![0u8; inner.config.maximum_payload_length + 1];
    let mut consecutive_errors = 0usize;
    loop {
        if !inner.is_open() {
            break;
        }
        match socket.recv_from(&mut buffer).await {
            Ok((count, remote)) => {
                consecutive_errors = 0;
                if count > inner.config.maximum_payload_length {
                    continue;
                }
                let frame = Bytes::copy_from_slice(&buffer[..count]);
                if inner.deliver(remote, frame).is_err() {
                    break;
                }
            }
            Err(_) => {
                if !inner.is_open() {
                    break;
                }
                consecutive_errors += 1;
                let maximum = inner.config.max_consecutive_errors;
                if maximum > 0 && consecutive_errors >= maximum {
                    break;
                }
            }
        }
    }
    if let Some(task) = inner.close_inner() {
        task.abort();
    }
}

#[derive(Clone)]
pub struct UdpConnection {
    inner: Arc<UdpConnectionInner>,
}

struct UdpConnectionInner {
    remote: SocketAddr,
    socket: Weak<UdpSocketInner>,
    pending: Mutex<VecDeque<Bytes>>,
    notify: Notify,
    closed: AtomicBool,
    max_pending_frames: usize,
}

impl UdpConnection {
    pub fn remote(&self) -> SocketAddr {
        self.inner.remote
    }

    pub fn is_open(&self) -> bool {
        self.inner.is_open()
    }

    pub fn close(&self) {
        self.inner.close();
    }

    pub async fn send_frame(&self, frame: Bytes) -> Result<(), TransportError> {
        if !self.is_open() {
            return Err(TransportError::Closed);
        }
        let socket = self.inner.socket()?.socket()?;
        let sent = socket.send_to(&frame, self.inner.remote).await?;
        if sent != frame.len() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "incomplete UDP datagram send",
            )
            .into());
        }
        Ok(())
    }

    pub async fn receive_frame(&self) -> Result<Option<Bytes>, TransportError> {
        loop {
            let notified = self.inner.notify.notified();
            tokio::pin!(notified);
            if !self.is_open() {
                return Ok(None);
            }
            if let Some(frame) = self.inner.pending.lock().unwrap().pop_front() {
                return Ok(Some(frame));
            }
            notified.await;
        }
    }

    pub fn with_encoding<E>(self, encoding: E) -> UdpMessageConnection<E> {
        UdpMessageConnection {
            connection: self,
            encoding,
        }
    }

    pub fn binary(self) -> UdpMessageConnection<BinaryEncoding> {
        self.with_encoding(BinaryEncoding::default())
    }

    fn maximum_payload_length(&self) -> Result<usize, TransportError> {
        Ok(self
            .inner
            .socket()?
            .config
            .maximum_payload_length
            .min(65_507))
    }
}

impl UdpConnectionInner {
    fn socket(&self) -> Result<Arc<UdpSocketInner>, TransportError> {
        self.socket.upgrade().ok_or(TransportError::Closed)
    }

    fn is_open(&self) -> bool {
        !self.closed.load(Ordering::Acquire)
            && self.socket.upgrade().is_some_and(|socket| socket.is_open())
    }

    fn deliver(&self, frame: Bytes) {
        if !self.is_open() || self.max_pending_frames == 0 {
            return;
        }
        let mut pending = self.pending.lock().unwrap();
        if self.closed.load(Ordering::Acquire) {
            return;
        }
        if pending.len() >= self.max_pending_frames {
            pending.pop_front();
        }
        pending.push_back(frame);
        drop(pending);
        self.notify.notify_one();
    }

    fn close(&self) {
        if self.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        self.pending.lock().unwrap().clear();
        if let Some(socket) = self.socket.upgrade() {
            let mut connections = socket.connections.lock().unwrap();
            let remove = connections
                .get(&self.remote)
                .and_then(Weak::upgrade)
                .is_some_and(|existing| std::ptr::eq(Arc::as_ptr(&existing), self));
            if remove {
                connections.remove(&self.remote);
            }
        }
        self.notify.notify_waiters();
    }
}

impl Drop for UdpConnectionInner {
    fn drop(&mut self) {
        if let Some(socket) = self.socket.upgrade() {
            let mut connections = socket.connections.lock().unwrap();
            let remove = connections.get(&self.remote).is_some_and(|existing| {
                std::ptr::eq(existing.as_ptr(), self as *const UdpConnectionInner)
            });
            if remove {
                connections.remove(&self.remote);
            }
        }
    }
}

pub struct UdpMessageConnection<E> {
    connection: UdpConnection,
    encoding: E,
}

impl<E> UdpMessageConnection<E> {
    pub fn into_inner(self) -> UdpConnection {
        self.connection
    }

    pub async fn send(&mut self, message: &Message) -> Result<(), TransportError>
    where
        E: MessageEncoding,
    {
        send_message(&self.connection, &self.encoding, message).await
    }

    pub async fn receive(&mut self) -> Result<Option<Message>, TransportError>
    where
        E: MessageEncoding,
    {
        receive_message(&self.connection, &self.encoding).await
    }

    pub async fn send_response(&mut self, message: &Message) -> Result<(), TransportError>
    where
        E: MessageEncoding,
    {
        send_response(&self.connection, &self.encoding, message).await
    }
}

#[async_trait]
impl<E> MessageConnection for UdpMessageConnection<E>
where
    E: MessageEncoding + Send + Sync + 'static,
{
    async fn send(&mut self, message: &Message) -> Result<(), TransportError> {
        UdpMessageConnection::send(self, message).await
    }

    async fn receive(&mut self) -> Result<Option<Message>, TransportError> {
        UdpMessageConnection::receive(self).await
    }

    async fn send_response(&mut self, message: &Message) -> Result<(), TransportError> {
        UdpMessageConnection::send_response(self, message).await
    }

    fn is_open(&self) -> bool {
        self.connection.is_open()
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        self.connection.close();
        Ok(())
    }
}

impl<E> SplittableMessageConnection for UdpMessageConnection<E>
where
    E: MessageEncoding + Clone + Send + Sync + 'static,
{
    fn split(self: Box<Self>) -> (Box<dyn MessageSender>, Box<dyn MessageReceiver>) {
        let sender = UdpMessageSender {
            connection: self.connection.clone(),
            encoding: self.encoding.clone(),
        };
        let receiver = UdpMessageReceiver {
            connection: self.connection,
            encoding: self.encoding,
        };
        (Box::new(sender), Box::new(receiver))
    }
}

struct UdpMessageSender<E> {
    connection: UdpConnection,
    encoding: E,
}

#[async_trait]
impl<E> MessageSender for UdpMessageSender<E>
where
    E: MessageEncoding + Send + Sync + 'static,
{
    async fn send(&mut self, message: &Message) -> Result<(), TransportError> {
        send_message(&self.connection, &self.encoding, message).await
    }

    async fn send_response(&mut self, message: &Message) -> Result<(), TransportError> {
        send_response(&self.connection, &self.encoding, message).await
    }

    fn is_open(&self) -> bool {
        self.connection.is_open()
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        self.connection.close();
        Ok(())
    }
}

struct UdpMessageReceiver<E> {
    connection: UdpConnection,
    encoding: E,
}

#[async_trait]
impl<E> MessageReceiver for UdpMessageReceiver<E>
where
    E: MessageEncoding + Send + Sync + 'static,
{
    async fn receive(&mut self) -> Result<Option<Message>, TransportError> {
        receive_message(&self.connection, &self.encoding).await
    }

    fn is_open(&self) -> bool {
        self.connection.is_open()
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        self.connection.close();
        Ok(())
    }
}

async fn send_message<E>(
    connection: &UdpConnection,
    encoding: &E,
    message: &Message,
) -> Result<(), TransportError>
where
    E: MessageEncoding + ?Sized,
{
    let encoded = encoding.encode(message)?;
    connection.send_frame(encoded).await
}

async fn send_response<E>(
    connection: &UdpConnection,
    encoding: &E,
    message: &Message,
) -> Result<(), TransportError>
where
    E: MessageEncoding + ?Sized,
{
    let maximum = connection.maximum_payload_length()?;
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

async fn receive_message<E>(
    connection: &UdpConnection,
    encoding: &E,
) -> Result<Option<Message>, TransportError>
where
    E: MessageEncoding + ?Sized,
{
    let Some(frame) = connection.receive_frame().await? else {
        return Ok(None);
    };
    encoding.decode(frame).map(Some).map_err(Into::into)
}

#[cfg(test)]
mod tests;
