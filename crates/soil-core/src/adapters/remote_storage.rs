use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::Mutex;
use tokio::time::Instant;

use crate::adapters::query::apply_query;
use crate::components::{AsyncProvider, AsyncReceiver, AsyncStorage, ComponentError};
use crate::messaging::MessageConnection;
use crate::storage::{Query, read_node};
use crate::{Message, MessageType, Path, SampleTree};

pub struct RemoteStorage {
    inner: Mutex<RemoteInner>,
}

struct RemoteInner {
    connection: Box<dyn MessageConnection>,
    next_id: i64,
    request_timeout: Duration,
    idle_timeout: Duration,
}

impl RemoteStorage {
    pub fn new(
        connection: Box<dyn MessageConnection>,
        request_timeout: Duration,
        idle_timeout: Duration,
    ) -> Self {
        Self {
            inner: Mutex::new(RemoteInner {
                connection,
                next_id: 1,
                request_timeout,
                idle_timeout,
            }),
        }
    }

    pub async fn accept(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        let message = Message::data(path, tree);
        self.inner.lock().await.connection.send(&message).await?;
        Ok(())
    }

    pub async fn read(&self, query: Query) -> Result<SampleTree, ComponentError> {
        let mut inner = self.inner.lock().await;
        read_remote(&mut inner, query).await
    }

    pub async fn delete(&self, query: Query) -> Result<(), ComponentError> {
        let mut message = Message::new(MessageType::Deletion, query.path.clone());
        apply_query(&mut message, &query);
        self.inner.lock().await.connection.send(&message).await?;
        Ok(())
    }
}

#[async_trait]
impl AsyncReceiver for RemoteStorage {
    async fn accept(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        RemoteStorage::accept(self, tree, path).await
    }
}

#[async_trait]
impl AsyncProvider for RemoteStorage {
    async fn read(&self, query: Query) -> Result<SampleTree, ComponentError> {
        RemoteStorage::read(self, query).await
    }
}

#[async_trait]
impl AsyncStorage for RemoteStorage {
    async fn delete(&self, query: Query) -> Result<(), ComponentError> {
        RemoteStorage::delete(self, query).await
    }
}

async fn read_remote(inner: &mut RemoteInner, query: Query) -> Result<SampleTree, ComponentError> {
    let id = inner.next_id;
    inner.next_id = if inner.next_id == i64::MAX {
        1
    } else {
        inner.next_id + 1
    };
    let mut request = Message::request(query.path.clone());
    request.id = Some(id);
    apply_query(&mut request, &query);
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
            Ok(Err(error)) => return Err(error.into()),
        };
        if message.message_type != MessageType::Data || message.id != Some(id) {
            continue;
        }
        result.merge_at_path(&message.data, &message.path);
        received += 1;
        let count = message.count.unwrap_or(1);
        expected = Some(expected.map_or(count, |current: u64| current.max(count)));
        if expected.is_some_and(|count| received >= count.max(1)) {
            break;
        }
    }
    Ok(result
        .existing_node(&query.path)
        .map(|node| read_node(node, &query, query.depth))
        .unwrap_or_else(SampleTree::empty))
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Mutex as StdMutex;
    use std::time::Duration;

    use async_trait::async_trait;
    use tokio::net::{TcpListener, TcpStream};

    use super::RemoteStorage;
    use crate::adapters::HostedStorage;
    use crate::storage::{MemoryStorage, Query};
    use crate::transport::{BinaryTcpConnection, MessageConnection, TransportError};
    use crate::{Message, MessageType, Path, SampleTree, Timestamp, Value};

    #[tokio::test]
    async fn local_and_remote_storage_work_over_loopback() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let local = std::sync::Arc::new(MemoryStorage::new());
        let server_storage = local.clone();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut hosted =
                HostedStorage::new(server_storage, Box::new(BinaryTcpConnection::new(stream)));
            hosted.run().await.unwrap();
        });

        let stream = TcpStream::connect(address).await.unwrap();
        let remote = RemoteStorage::new(
            Box::new(BinaryTcpConnection::new(stream)),
            Duration::from_secs(1),
            Duration::from_millis(20),
        );
        let path = Path::from(["device", "temperature"]);
        let tree = SampleTree::of_value(
            Value::Double(21.5),
            Some(Timestamp::from_unix_seconds(1_700_000_000.0).unwrap()),
        );
        remote.accept(tree, path.clone()).await.unwrap();
        let result = remote.read(Query::new(path.clone())).await.unwrap();
        assert_eq!(result.samples.len(), 1);
        assert_eq!(result.samples[0].value, Value::Double(21.5));

        remote.delete(Query::new(path.clone())).await.unwrap();
        let result = remote.read(Query::new(path)).await.unwrap();
        assert!(result.samples.is_empty());
        drop(remote);
        server.await.unwrap();
    }

    struct ScriptedConnection {
        incoming: VecDeque<Message>,
        sent: std::sync::Arc<StdMutex<Vec<Message>>>,
    }

    #[async_trait]
    impl MessageConnection for ScriptedConnection {
        async fn send(&mut self, message: &Message) -> Result<(), TransportError> {
            self.sent.lock().unwrap().push(message.clone());
            Ok(())
        }

        async fn receive(&mut self) -> Result<Option<Message>, TransportError> {
            Ok(self.incoming.pop_front())
        }
    }

    #[tokio::test]
    async fn remote_collects_split_responses() {
        let sent = std::sync::Arc::new(StdMutex::new(Vec::new()));
        let mut first = Message::data(
            Path::from(["a", "b"]),
            SampleTree::of_value(
                Value::Integer(2),
                Some(Timestamp::from_unix_seconds(2.0).unwrap()),
            ),
        );
        first.id = Some(1);
        first.count = Some(2);
        let mut second = Message::data(
            Path::from(["a"]),
            SampleTree::of_value(
                Value::Integer(1),
                Some(Timestamp::from_unix_seconds(1.0).unwrap()),
            ),
        );
        second.id = Some(1);
        second.count = Some(2);
        let connection = ScriptedConnection {
            incoming: VecDeque::from([first, second]),
            sent: sent.clone(),
        };
        let remote = RemoteStorage::new(
            Box::new(connection),
            Duration::from_secs(1),
            Duration::from_millis(10),
        );
        let result = remote.read(Query::new(Path::from(["a"]))).await.unwrap();
        assert_eq!(result.samples.len(), 1);
        assert_eq!(result.samples[0].value, Value::Integer(1));
        assert_eq!(result.children["b"].samples[0].value, Value::Integer(2));
        let sent = sent.lock().unwrap();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].message_type, MessageType::Request);
        assert_eq!(sent[0].id, Some(1));
    }

    #[tokio::test]
    async fn remote_accepts_a_response_above_the_requested_path() {
        let sent = std::sync::Arc::new(StdMutex::new(Vec::new()));
        let mut root = SampleTree::empty();
        root.children.insert(
            "a".to_owned(),
            SampleTree::of_value(
                Value::Integer(1),
                Some(Timestamp::from_unix_seconds(1.0).unwrap()),
            ),
        );
        let mut response = Message::data(Path::empty(), root);
        response.id = Some(1);
        let connection = ScriptedConnection {
            incoming: VecDeque::from([response]),
            sent,
        };
        let remote = RemoteStorage::new(
            Box::new(connection),
            Duration::from_secs(1),
            Duration::from_millis(10),
        );
        let result = remote.read(Query::new(Path::from(["a"]))).await.unwrap();
        assert_eq!(result.samples.len(), 1);
        assert_eq!(result.samples[0].value, Value::Integer(1));
    }
}
