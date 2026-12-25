use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::Notify;

use crate::Message;
use crate::adapters::{HostedObservableStorage, HostedStorage};
use crate::components::ObservableStorage;
use crate::messaging::{
    MessageConnection, MessageReceiver, MessageSender, SplittableMessageConnection,
};
use crate::storage::MemoryStorage;
use crate::transport::TransportError;

struct PendingConnection {
    receive_started: Arc<Notify>,
    send_started: Arc<Notify>,
    open: Arc<AtomicBool>,
}

struct PendingSender {
    started: Arc<Notify>,
    open: Arc<AtomicBool>,
}

struct PendingReceiver {
    started: Arc<Notify>,
    open: Arc<AtomicBool>,
}

fn pending_connection() -> (PendingConnection, Arc<Notify>, Arc<AtomicBool>) {
    let receive_started = Arc::new(Notify::new());
    let open = Arc::new(AtomicBool::new(true));
    (
        PendingConnection {
            receive_started: receive_started.clone(),
            send_started: Arc::new(Notify::new()),
            open: open.clone(),
        },
        receive_started,
        open,
    )
}

#[async_trait]
impl MessageConnection for PendingConnection {
    async fn send(&mut self, _message: &Message) -> Result<(), TransportError> {
        self.send_started.notify_one();
        std::future::pending().await
    }

    async fn receive(&mut self) -> Result<Option<Message>, TransportError> {
        self.receive_started.notify_one();
        std::future::pending().await
    }

    fn is_open(&self) -> bool {
        self.open.load(Ordering::Acquire)
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        self.open.store(false, Ordering::Release);
        Ok(())
    }
}

impl SplittableMessageConnection for PendingConnection {
    fn split(self: Box<Self>) -> (Box<dyn MessageSender>, Box<dyn MessageReceiver>) {
        (
            Box::new(PendingSender {
                started: self.send_started,
                open: self.open.clone(),
            }),
            Box::new(PendingReceiver {
                started: self.receive_started,
                open: self.open,
            }),
        )
    }
}

#[async_trait]
impl MessageSender for PendingSender {
    async fn send(&mut self, _message: &Message) -> Result<(), TransportError> {
        self.started.notify_one();
        std::future::pending().await
    }

    fn is_open(&self) -> bool {
        self.open.load(Ordering::Acquire)
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        self.open.store(false, Ordering::Release);
        Ok(())
    }
}

#[async_trait]
impl MessageReceiver for PendingReceiver {
    async fn receive(&mut self) -> Result<Option<Message>, TransportError> {
        self.started.notify_one();
        std::future::pending().await
    }

    fn is_open(&self) -> bool {
        self.open.load(Ordering::Acquire)
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        self.open.store(false, Ordering::Release);
        Ok(())
    }
}

#[tokio::test]
async fn hosted_storage_close_interrupts_a_pending_receive() {
    let (connection, started, open) = pending_connection();
    let mut hosted = HostedStorage::new(Arc::new(MemoryStorage::new()), Box::new(connection));
    let close = hosted.clone();
    let task = tokio::spawn(async move { hosted.run().await });
    tokio::time::timeout(Duration::from_secs(1), started.notified())
        .await
        .unwrap();
    let closes = Arc::new(AtomicUsize::new(0));
    let registered = closes.clone();
    close.on_close(move || {
        registered.fetch_add(1, Ordering::SeqCst);
    });
    close.close().await.unwrap();
    tokio::time::timeout(Duration::from_secs(1), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(!close.is_open());
    assert!(!open.load(Ordering::Acquire));
    assert_eq!(closes.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn hosted_observable_storage_close_interrupts_a_pending_receive() {
    let (connection, started, open) = pending_connection();
    let hosted = HostedObservableStorage::new(
        Arc::new(ObservableStorage::new(Arc::new(MemoryStorage::new()))),
        Box::new(connection),
    );
    let close = hosted.clone();
    let task = tokio::spawn(hosted.run());
    tokio::time::timeout(Duration::from_secs(1), started.notified())
        .await
        .unwrap();
    let closes = Arc::new(AtomicUsize::new(0));
    let registered = closes.clone();
    close.on_close(move || {
        registered.fetch_add(1, Ordering::SeqCst);
    });
    close.close().await.unwrap();
    tokio::time::timeout(Duration::from_secs(1), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(!close.is_open());
    assert!(!open.load(Ordering::Acquire));
    assert_eq!(closes.load(Ordering::SeqCst), 1);
}
