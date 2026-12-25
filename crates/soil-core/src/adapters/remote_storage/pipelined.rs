use std::collections::HashMap;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use tokio::sync::{Mutex, Semaphore, oneshot};

use super::super::lifecycle::{Lifecycle, OnCloseCallback};
use super::receiver;
use super::receiver::{PendingMap, PendingRequest};
use crate::adapters::query::apply_query;
use crate::components::{AsyncReceiver, ComponentError};
use crate::messaging::{MessageSender, SplittableMessageConnection};
use crate::storage::Query;
use crate::{Message, MessageType, Path, SampleTree};

const DEFAULT_MAX_IN_FLIGHT: usize = 64;

struct Shared {
    sender: Mutex<Box<dyn MessageSender>>,
    pending: PendingMap,
    lifecycle: Arc<Lifecycle>,
    next_id: StdMutex<i64>,
    request_timeout: Duration,
    idle_timeout: Duration,
}

#[derive(Clone)]
pub struct PipelinedStorage {
    shared: Arc<Shared>,
    in_flight: Arc<Semaphore>,
}

impl PipelinedStorage {
    pub fn new(
        connection: Box<dyn SplittableMessageConnection>,
        request_timeout: Duration,
        idle_timeout: Duration,
    ) -> Self {
        Self::with_limits(
            connection,
            request_timeout,
            idle_timeout,
            DEFAULT_MAX_IN_FLIGHT,
        )
    }

    pub fn with_limits(
        connection: Box<dyn SplittableMessageConnection>,
        request_timeout: Duration,
        idle_timeout: Duration,
        max_in_flight: usize,
    ) -> Self {
        Self::with_limits_and_updates(
            connection,
            request_timeout,
            idle_timeout,
            max_in_flight,
            None,
        )
    }

    pub(super) fn with_limits_and_updates(
        connection: Box<dyn SplittableMessageConnection>,
        request_timeout: Duration,
        idle_timeout: Duration,
        max_in_flight: usize,
        updates: Option<Arc<dyn AsyncReceiver>>,
    ) -> Self {
        assert!(max_in_flight > 0, "max_in_flight must be greater than zero");
        let (sender, receiver) = connection.split();
        let pending = Arc::new(Mutex::new(HashMap::new()));
        let lifecycle = Arc::new(Lifecycle::default());
        let runtime = tokio::runtime::Handle::try_current()
            .expect("PipelinedStorage must be created within a Tokio runtime");
        runtime.spawn(receiver::run(
            receiver,
            pending.clone(),
            lifecycle.clone(),
            updates,
        ));
        Self {
            shared: Arc::new(Shared {
                sender: Mutex::new(sender),
                pending,
                lifecycle,
                next_id: StdMutex::new(1),
                request_timeout,
                idle_timeout,
            }),
            in_flight: Arc::new(Semaphore::new(max_in_flight)),
        }
    }

    pub fn is_open(&self) -> bool {
        self.shared.lifecycle.is_open()
    }

    pub fn on_close(&self, callback: Option<OnCloseCallback>) {
        self.shared.lifecycle.on_close(callback);
    }

    pub async fn close(&self) -> Result<(), ComponentError> {
        self.shared.lifecycle.close();
        receiver::fail_all_closed(&self.shared.pending).await;
        self.shared.sender.lock().await.close().await?;
        Ok(())
    }

    pub async fn accept(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        self.send(Message::data(path, tree)).await
    }

    pub async fn read(&self, query: Query) -> Result<SampleTree, ComponentError> {
        let permit = self
            .in_flight
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| ComponentError::Closed)?;
        let (done, result) = oneshot::channel();
        let (id, request) = self.register(query, done, permit).await?;
        if let Err(error) = self.shared.sender.lock().await.send(&request).await {
            let removed = self.shared.pending.lock().await.remove(&id);
            if let Some(request) = removed {
                request
                    .lock()
                    .await
                    .fail(ComponentError::Remote(error.to_string()));
            }
            return Err(error.into());
        }
        let timeout = tokio::spawn(receiver::expire(self.shared.pending.clone(), id));
        let result = result.await.map_err(|_| ComponentError::Closed)?;
        timeout.abort();
        result
    }

    pub async fn delete(&self, query: Query) -> Result<(), ComponentError> {
        let mut message = Message::new(MessageType::Deletion, query.path.clone());
        apply_query(&mut message, &query);
        self.send(message).await
    }

    pub(super) async fn send(&self, message: Message) -> Result<(), ComponentError> {
        if !self.shared.lifecycle.is_open() {
            return Err(ComponentError::Closed);
        }
        self.shared.sender.lock().await.send(&message).await?;
        Ok(())
    }

    async fn register(
        &self,
        query: Query,
        done: oneshot::Sender<Result<SampleTree, ComponentError>>,
        permit: tokio::sync::OwnedSemaphorePermit,
    ) -> Result<(i64, Message), ComponentError> {
        let generation = self.shared.sender.lock().await.generation();
        let mut requests = self.shared.pending.lock().await;
        if !self.shared.lifecycle.is_open() {
            return Err(ComponentError::Closed);
        }
        let selected = {
            let mut next_id = self
                .shared
                .next_id
                .lock()
                .expect("request ID lock poisoned");
            let mut selected = None;
            for _ in 0..=requests.len() {
                let id = *next_id;
                *next_id = if id == i64::MAX { 1 } else { id + 1 };
                if !requests.contains_key(&id) {
                    selected = Some(id);
                    break;
                }
            }
            selected
        };
        let id = selected.ok_or(ComponentError::RequestIdExhausted)?;
        let mut request = Message::request(query.path.clone());
        request.id = Some(id);
        apply_query(&mut request, &query);
        let pending = PendingRequest::new(
            query,
            generation,
            done,
            permit,
            self.shared.request_timeout,
            self.shared.idle_timeout,
        );
        requests.insert(id, Arc::new(Mutex::new(pending)));
        Ok((id, request))
    }
}
