use std::time::Duration;

use tokio::sync::Mutex;
use tokio::time::Instant;

use crate::adapters::query::apply_query;
use crate::components::ComponentError;
use crate::messaging::MessageConnection;
use crate::storage::{Query, read_node};
use crate::transport::TransportError;
use crate::{Message, MessageType, Path, SampleTree};

pub(super) struct SequentialStorage {
    inner: Mutex<SequentialInner>,
}

struct SequentialInner {
    connection: Box<dyn MessageConnection>,
    next_id: i64,
    request_timeout: Duration,
    idle_timeout: Duration,
}

impl SequentialStorage {
    pub(super) fn new(
        connection: Box<dyn MessageConnection>,
        request_timeout: Duration,
        idle_timeout: Duration,
    ) -> Self {
        Self {
            inner: Mutex::new(SequentialInner {
                connection,
                next_id: 1,
                request_timeout,
                idle_timeout,
            }),
        }
    }

    pub(super) async fn send(&self, message: Message) -> Result<(), ComponentError> {
        self.inner.lock().await.connection.send(&message).await?;
        Ok(())
    }

    pub(super) async fn accept(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        let message = Message::data(path, tree);
        self.send(message).await
    }

    pub(super) async fn read(&self, query: Query) -> Result<SampleTree, ComponentError> {
        let mut inner = self.inner.lock().await;
        read_remote(&mut inner, query).await
    }

    pub(super) async fn delete(&self, query: Query) -> Result<(), ComponentError> {
        let mut message = Message::new(MessageType::Deletion, query.path.clone());
        apply_query(&mut message, &query);
        self.inner.lock().await.connection.send(&message).await?;
        Ok(())
    }
}

async fn read_remote(
    inner: &mut SequentialInner,
    query: Query,
) -> Result<SampleTree, ComponentError> {
    let id = inner.next_id;
    inner.next_id = if inner.next_id == i64::MAX {
        1
    } else {
        inner.next_id + 1
    };
    let mut request = Message::request(query.path.clone());
    request.id = Some(id);
    apply_query(&mut request, &query);
    let operation_generation = inner.connection.generation();
    inner.connection.send(&request).await?;

    let started = Instant::now();
    let mut result = SampleTree::empty();
    let mut received = 0u64;
    let mut expected = None;
    loop {
        let remaining = inner.request_timeout.saturating_sub(started.elapsed());
        if remaining.is_zero() {
            break;
        }
        let wait = if expected.is_none() && received > 0 {
            remaining.min(inner.idle_timeout)
        } else {
            remaining
        };
        let next = tokio::time::timeout(wait, inner.connection.receive()).await;
        let message = match next {
            Ok(Ok(Some(message))) => message,
            Ok(Ok(None)) | Err(_) => break,
            Ok(Err(TransportError::Reconnect {
                generation: disconnected,
                ..
            })) => {
                if operation_generation <= disconnected {
                    break;
                }
                continue;
            }
            Ok(Err(error)) => return Err(error.into()),
        };
        if message.message_type != MessageType::Data || message.id != Some(id) {
            continue;
        }
        result.merge_at_path(&message.data, &message.path);
        received += 1;
        if let Some(count) = message.count {
            expected = Some(expected.map_or(count, |current: u64| current.max(count)));
        }
        if expected.is_some_and(|count| received >= count.max(1)) {
            break;
        }
    }
    Ok(result
        .existing_node(&query.path)
        .map(|node| read_node(node, &query, query.depth))
        .unwrap_or_else(SampleTree::empty))
}
