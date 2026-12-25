use std::collections::HashMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use async_trait::async_trait;

use super::MessageConnection;
use crate::transport::TransportError;
use crate::{Message, MessageType, Path, Sample, SampleTree};

pub struct MessageSequence {
    pub request: Option<i64>,
    pub path: Option<Path>,
    pub messages: Vec<(Path, Option<Sample>)>,
    pub received: u64,
    pub total: u64,
}

impl MessageSequence {
    pub fn new(request: Option<i64>) -> Self {
        Self {
            request,
            path: None,
            messages: Vec::new(),
            received: 0,
            total: 0,
        }
    }

    pub fn add(&mut self, message: &Message) {
        if let Some(count) = message.count {
            self.total = self.total.max(count);
        }
        if self.path.is_none() {
            self.path = Some(message.path.clone());
        }
        self.add_tree(&message.data, &message.path);
        self.received += 1;
        self.total = self.total.max(self.received);
    }

    pub fn is_complete(&self) -> bool {
        self.received == self.total
    }

    pub fn count_and_id(&self) -> (Option<u64>, Option<i64>) {
        if self.request.is_some() {
            (Some(self.messages.len() as u64), self.request)
        } else {
            (None, None)
        }
    }

    fn add_tree(&mut self, tree: &SampleTree, path: &Path) {
        for sample in &tree.samples {
            self.messages.push((path.clone(), Some(sample.clone())));
        }
        let empty_leaf = tree.samples.is_empty() && tree.children.is_empty();
        let empty_response = self.path.as_ref() == Some(path) && self.messages.is_empty();
        if empty_leaf && self.request.is_some() && !empty_response {
            self.messages.push((path.clone(), None));
        }
        for (name, child) in &tree.children {
            self.add_tree(child, &path.appending_component(name));
        }
    }
}

type OnCloseCallback = Arc<dyn Fn() + Send + Sync>;

pub struct DataMessageSplitter {
    connection: Box<dyn MessageConnection>,
    outgoing: HashMap<i64, MessageSequence>,
    open: bool,
    callbacks: Vec<OnCloseCallback>,
}

impl DataMessageSplitter {
    pub fn new(connection: Box<dyn MessageConnection>) -> Self {
        Self {
            connection,
            outgoing: HashMap::new(),
            open: true,
            callbacks: Vec::new(),
        }
    }

    pub fn is_open(&self) -> bool {
        self.open && self.connection.is_open()
    }

    pub fn on_close<F>(&mut self, callback: F)
    where
        F: Fn() + Send + Sync + 'static,
    {
        let callback: OnCloseCallback = Arc::new(callback);
        if self.is_open() {
            self.callbacks.push(callback);
        } else {
            let _ = catch_unwind(AssertUnwindSafe(|| callback()));
        }
    }

    pub fn clear_on_close(&mut self) {
        self.callbacks.clear();
    }

    pub async fn close(&mut self) -> Result<(), TransportError> {
        self.close_inner().await
    }

    async fn close_inner(&mut self) -> Result<(), TransportError> {
        self.outgoing.clear();
        let result = self.connection.close().await;
        self.notify_closed();
        result
    }

    fn notify_closed(&mut self) {
        self.open = false;
        self.outgoing.clear();
        for callback in std::mem::take(&mut self.callbacks) {
            let _ = catch_unwind(AssertUnwindSafe(|| callback()));
        }
    }

    async fn send_data(&mut self, message: &Message) -> Result<(), TransportError> {
        if let Some(id) = message.id {
            let complete = {
                let sequence = self
                    .outgoing
                    .entry(id)
                    .or_insert_with(|| MessageSequence::new(Some(id)));
                sequence.add(message);
                sequence.is_complete()
            };
            if complete {
                let sequence = self.outgoing.remove(&id).unwrap();
                self.send_sequence(&sequence).await?;
            }
            return Ok(());
        }
        let mut sequence = MessageSequence::new(None);
        sequence.add(message);
        if sequence.is_complete() {
            self.send_sequence(&sequence).await?;
        }
        Ok(())
    }

    async fn send_sequence(&mut self, sequence: &MessageSequence) -> Result<(), TransportError> {
        let (count, id) = sequence.count_and_id();
        let path = sequence.path.clone().unwrap_or_default();
        if id.is_some() && sequence.messages.is_empty() {
            self.connection
                .send(&Message::samples_with_response(
                    path,
                    Vec::new(),
                    id,
                    Some(1),
                ))
                .await?;
            return Ok(());
        }
        for (path, sample) in &sequence.messages {
            let samples = sample.iter().cloned().collect();
            self.connection
                .send(&Message::samples_with_response(
                    path.clone(),
                    samples,
                    id,
                    count,
                ))
                .await?;
        }
        Ok(())
    }
}

#[async_trait]
impl MessageConnection for DataMessageSplitter {
    async fn send(&mut self, message: &Message) -> Result<(), TransportError> {
        if !self.is_open() {
            return Err(TransportError::Closed);
        }
        if message.message_type == MessageType::Data {
            self.send_data(message).await
        } else {
            self.connection.send(message).await
        }
    }

    async fn receive(&mut self) -> Result<Option<Message>, TransportError> {
        let result = self.connection.receive().await;
        match &result {
            Ok(Some(_)) => {}
            Ok(None) => self.notify_closed(),
            Err(TransportError::Reconnect { .. }) => self.outgoing.clear(),
            Err(_) if !self.connection.is_open() => self.notify_closed(),
            Err(_) => {}
        }
        result
    }

    async fn send_response(&mut self, message: &Message) -> Result<(), TransportError> {
        self.send(message).await
    }

    fn generation(&self) -> u64 {
        self.connection.generation()
    }

    fn is_open(&self) -> bool {
        DataMessageSplitter::is_open(self)
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        self.close_inner().await
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, VecDeque};
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    };

    use async_trait::async_trait;

    use super::{DataMessageSplitter, MessageSequence};
    use crate::messaging::MessageConnection;
    use crate::transport::TransportError;
    use crate::{Message, MessageType, Path, Sample, SampleTree, Timestamp, Value};

    #[derive(Default)]
    struct MockConnection {
        sent: Arc<Mutex<Vec<Message>>>,
        incoming: VecDeque<Message>,
        open: bool,
        reconnect: bool,
    }

    #[async_trait]
    impl MessageConnection for MockConnection {
        async fn send(&mut self, message: &Message) -> Result<(), TransportError> {
            self.sent.lock().unwrap().push(message.clone());
            Ok(())
        }

        async fn receive(&mut self) -> Result<Option<Message>, TransportError> {
            if std::mem::take(&mut self.reconnect) {
                return Err(TransportError::Reconnect {
                    generation: 1,
                    reason: "test reconnect".to_owned(),
                });
            }
            Ok(self.incoming.pop_front())
        }

        fn is_open(&self) -> bool {
            self.open
        }

        async fn close(&mut self) -> Result<(), TransportError> {
            self.open = false;
            Ok(())
        }
    }

    fn sample(value: i64) -> Sample {
        Sample::new(
            Value::Integer(value),
            Some(Timestamp::from_unix_micros(value)),
        )
    }

    #[test]
    fn sequence_tracks_samples_empty_leaves_and_counts() {
        let mut sequence = MessageSequence::new(Some(7));
        let tree = SampleTree::new(
            vec![sample(1)],
            BTreeMap::from([("empty".to_owned(), SampleTree::empty())]),
        );
        let mut message = Message::tree_with_response(Path::from(["a"]), tree, Some(7), Some(1));
        message.message_type = MessageType::Data;
        sequence.add(&message);
        assert!(sequence.is_complete());
        assert_eq!(sequence.messages.len(), 2);
        assert_eq!(sequence.messages[1].1, None);
        assert_eq!(sequence.count_and_id(), (Some(2), Some(7)));
    }

    #[tokio::test]
    async fn splitter_sends_single_sample_messages_and_batches_responses() {
        let sent = Arc::new(Mutex::new(Vec::new()));
        let connection = MockConnection {
            sent: sent.clone(),
            open: true,
            ..MockConnection::default()
        };
        let mut splitter = DataMessageSplitter::new(Box::new(connection));
        let tree = SampleTree::new(
            vec![sample(1), sample(2)],
            BTreeMap::from([(
                "child".to_owned(),
                SampleTree::new(vec![sample(3)], BTreeMap::new()),
            )]),
        );
        splitter
            .send(&Message::tree(Path::from(["a"]), tree))
            .await
            .unwrap();
        {
            let messages = sent.lock().unwrap();
            assert_eq!(messages.len(), 3);
            assert!(
                messages
                    .iter()
                    .all(|message| message.data.samples.len() == 1)
            );
            assert!(messages.iter().all(|message| message.id.is_none()));
        }

        let first =
            Message::samples_with_response(Path::from(["r"]), vec![sample(4)], Some(9), Some(2));
        splitter.send(&first).await.unwrap();
        assert_eq!(sent.lock().unwrap().len(), 3);
        let second =
            Message::samples_with_response(Path::from(["r"]), vec![sample(5)], Some(9), Some(2));
        splitter.send(&second).await.unwrap();
        let messages = sent.lock().unwrap();
        assert_eq!(messages.len(), 5);
        assert!(messages[3..].iter().all(|message| message.id == Some(9)));
        assert!(messages[3..].iter().all(|message| message.count == Some(2)));
    }

    #[tokio::test]
    async fn empty_responses_and_close_are_forwarded() {
        let sent = Arc::new(Mutex::new(Vec::new()));
        let connection = MockConnection {
            sent: sent.clone(),
            open: true,
            ..MockConnection::default()
        };
        let mut splitter = DataMessageSplitter::new(Box::new(connection));
        splitter
            .send(&Message::samples_with_response(
                Path::from(["empty"]),
                Vec::new(),
                Some(3),
                Some(1),
            ))
            .await
            .unwrap();
        assert_eq!(sent.lock().unwrap().len(), 1);
        let calls = Arc::new(AtomicUsize::new(0));
        let registered = calls.clone();
        splitter.on_close(move || {
            registered.fetch_add(1, Ordering::SeqCst);
        });
        splitter.close().await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(!splitter.is_open());
    }

    #[tokio::test]
    async fn reconnect_errors_do_not_permanently_close_the_splitter() {
        let sent = Arc::new(Mutex::new(Vec::new()));
        let connection = MockConnection {
            sent: sent.clone(),
            open: true,
            reconnect: true,
            ..MockConnection::default()
        };
        let mut splitter = DataMessageSplitter::new(Box::new(connection));
        assert!(matches!(
            splitter.receive().await,
            Err(TransportError::Reconnect { .. })
        ));
        assert!(splitter.is_open());
        splitter
            .send(&Message::samples(Path::from(["a"]), vec![sample(1)]))
            .await
            .unwrap();
        assert_eq!(sent.lock().unwrap().len(), 1);
    }
}
