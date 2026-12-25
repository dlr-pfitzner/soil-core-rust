use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{Mutex, OwnedSemaphorePermit, oneshot};
use tokio::time::Instant;

use super::super::lifecycle::Lifecycle;
use crate::components::{AsyncReceiver, ComponentError};
use crate::messaging::MessageReceiver;
use crate::storage::{Query, read_node};
use crate::transport::TransportError;
use crate::{Message, MessageType, SampleTree};

pub(super) type SharedRequest = Arc<Mutex<PendingRequest>>;
pub(super) type PendingMap = Arc<Mutex<HashMap<i64, SharedRequest>>>;

pub(super) struct PendingRequest {
    query: Query,
    generation: u64,
    result: SampleTree,
    received: u64,
    expected: Option<u64>,
    deadline: Instant,
    last_activity: Instant,
    idle_timeout: Duration,
    done: Option<oneshot::Sender<Result<SampleTree, ComponentError>>>,
    permit: Option<OwnedSemaphorePermit>,
}

impl PendingRequest {
    pub(super) fn new(
        query: Query,
        generation: u64,
        done: oneshot::Sender<Result<SampleTree, ComponentError>>,
        permit: OwnedSemaphorePermit,
        request_timeout: Duration,
        idle_timeout: Duration,
    ) -> Self {
        let now = Instant::now();
        Self {
            query,
            generation,
            result: SampleTree::empty(),
            received: 0,
            expected: None,
            deadline: now + request_timeout,
            last_activity: now,
            idle_timeout,
            done: Some(done),
            permit: Some(permit),
        }
    }

    fn accept(&mut self, message: Message) -> bool {
        self.result.merge_at_path(&message.data, &message.path);
        self.received += 1;
        self.last_activity = Instant::now();
        if let Some(count) = message.count {
            self.expected = Some(
                self.expected
                    .map_or(count, |current: u64| current.max(count)),
            );
        }
        self.expected
            .is_some_and(|count| self.received >= count.max(1))
    }

    pub(super) fn next_deadline(&self) -> Instant {
        if self.expected.is_none() && self.received > 0 {
            self.deadline.min(self.last_activity + self.idle_timeout)
        } else {
            self.deadline
        }
    }

    pub(super) fn finish(&mut self) {
        let result = std::mem::take(&mut self.result);
        let result = result
            .existing_node(&self.query.path)
            .map(|node| read_node(node, &self.query, self.query.depth))
            .unwrap_or_else(SampleTree::empty);
        self.permit.take();
        if let Some(done) = self.done.take() {
            let _ = done.send(Ok(result));
        }
    }

    pub(super) fn fail(&mut self, error: ComponentError) {
        self.permit.take();
        if let Some(done) = self.done.take() {
            let _ = done.send(Err(error));
        }
    }
}

pub(super) async fn run(
    mut receiver: Box<dyn MessageReceiver>,
    pending: PendingMap,
    lifecycle: Arc<Lifecycle>,
    updates: Option<Arc<dyn AsyncReceiver>>,
) {
    loop {
        if !lifecycle.is_open() {
            fail_all_closed(&pending).await;
            return;
        }
        let received = tokio::select! {
            _ = lifecycle.notified() => {
                fail_all_closed(&pending).await;
                return;
            }
            received = receiver.receive() => received,
        };
        match received {
            Ok(Some(message)) => {
                if let Err(error) = route(message, &pending, updates.as_ref()).await {
                    lifecycle.close();
                    fail_all(&pending, error.to_string()).await;
                    return;
                }
            }
            Ok(None) => {
                finish_all(&pending).await;
                if receiver.is_reconnecting() {
                    continue;
                }
                lifecycle.close();
                return;
            }
            Err(TransportError::Reconnect { generation, .. }) => {
                finish_disconnected(&pending, generation).await;
                if receiver.is_reconnecting() {
                    continue;
                }
                lifecycle.close();
                return;
            }
            Err(error) => {
                lifecycle.close();
                fail_all(&pending, error.to_string()).await;
                return;
            }
        }
    }
}

pub(super) async fn expire(pending: PendingMap, id: i64) {
    loop {
        let deadline = {
            let requests = pending.lock().await;
            let Some(request) = requests.get(&id).cloned() else {
                return;
            };
            request.lock().await.next_deadline()
        };
        tokio::time::sleep_until(deadline).await;
        let removed = {
            let mut requests = pending.lock().await;
            let Some(request) = requests.get(&id).cloned() else {
                return;
            };
            if request.lock().await.next_deadline() <= Instant::now() {
                requests.remove(&id)
            } else {
                None
            }
        };
        if let Some(request) = removed {
            request.lock().await.finish();
            return;
        }
    }
}

async fn route(
    message: Message,
    pending: &PendingMap,
    updates: Option<&Arc<dyn AsyncReceiver>>,
) -> Result<(), ComponentError> {
    if message.message_type != MessageType::Data {
        return Ok(());
    }
    let Some(id) = message.id else {
        if let Some(updates) = updates {
            updates.accept(message.data, message.path).await?;
        }
        return Ok(());
    };
    let request = pending.lock().await.get(&id).cloned();
    let Some(request) = request else {
        return Ok(());
    };
    let complete = request.lock().await.accept(message);
    if complete {
        let removed = pending.lock().await.remove(&id);
        if let Some(request) = removed {
            request.lock().await.finish();
        }
    }
    Ok(())
}

async fn finish_disconnected(pending: &PendingMap, generation: u64) {
    let requests = pending
        .lock()
        .await
        .iter()
        .map(|(id, request)| (*id, request.clone()))
        .collect::<Vec<_>>();
    let mut affected = Vec::new();
    for (id, request) in requests {
        if request.lock().await.generation <= generation {
            affected.push(id);
        }
    }
    for id in affected {
        let request = pending.lock().await.remove(&id);
        if let Some(request) = request {
            request.lock().await.finish();
        }
    }
}

async fn finish_all(pending: &PendingMap) {
    let requests = pending
        .lock()
        .await
        .drain()
        .map(|(_, request)| request)
        .collect::<Vec<_>>();
    for request in requests {
        request.lock().await.finish();
    }
}

pub(super) async fn fail_all_closed(pending: &PendingMap) {
    let requests = pending
        .lock()
        .await
        .drain()
        .map(|(_, request)| request)
        .collect::<Vec<_>>();
    for request in requests {
        request.lock().await.fail(ComponentError::Closed);
    }
}

async fn fail_all(pending: &PendingMap, message: String) {
    let requests = pending
        .lock()
        .await
        .drain()
        .map(|(_, request)| request)
        .collect::<Vec<_>>();
    for request in requests {
        request
            .lock()
            .await
            .fail(ComponentError::Remote(message.clone()));
    }
}
