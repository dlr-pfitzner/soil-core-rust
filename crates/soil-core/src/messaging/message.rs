use crate::{Path, Sample, SampleTree, Timestamp, Value};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
#[repr(u8)]
pub enum MessageType {
    Data = 0,
    Request = 1,
    Deletion = 2,
    SubscriptionInclusion = 3,
    SubscriptionExclusion = 4,
    SubscriptionDeletion = 5,
}

impl MessageType {
    pub(crate) fn from_u8(raw: u8) -> Option<Self> {
        match raw {
            0 => Some(Self::Data),
            1 => Some(Self::Request),
            2 => Some(Self::Deletion),
            3 => Some(Self::SubscriptionInclusion),
            4 => Some(Self::SubscriptionExclusion),
            5 => Some(Self::SubscriptionDeletion),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Message {
    pub message_type: MessageType,
    pub id: Option<i64>,
    pub count: Option<u64>,
    pub depth: Option<u64>,
    pub time: Option<crate::Timestamp>,
    pub end: Option<crate::Timestamp>,
    pub path: Path,
    pub data: SampleTree,
}

impl Message {
    pub fn new(message_type: MessageType, path: Path) -> Self {
        Self {
            message_type,
            id: None,
            count: None,
            depth: None,
            time: None,
            end: None,
            path,
            data: SampleTree::empty(),
        }
    }

    pub fn data(path: Path, data: SampleTree) -> Self {
        Self {
            data,
            ..Self::new(MessageType::Data, path)
        }
    }

    pub fn value(path: Path, value: impl Into<Value>, timestamp: Option<Timestamp>) -> Self {
        Self::data(path, SampleTree::of_value(value, timestamp))
    }

    pub fn samples(path: Path, samples: Vec<Sample>) -> Self {
        Self::data(
            path,
            SampleTree::new(samples, std::collections::BTreeMap::new()),
        )
    }

    pub fn tree(path: Path, tree: SampleTree) -> Self {
        Self::data(path, tree)
    }

    pub fn acknowledge(request: i64, path: Path, timestamp: Option<Timestamp>) -> Self {
        let mut message = Self::new(MessageType::Data, path);
        message.id = Some(request);
        message.count = Some(1);
        message.time = timestamp;
        message
    }

    pub fn value_with_response(
        path: Path,
        value: impl Into<Value>,
        timestamp: Option<Timestamp>,
        request: Option<i64>,
        total_messages: Option<u64>,
    ) -> Self {
        Self::value(path, value, timestamp).with_response(request, total_messages)
    }

    pub fn samples_with_response(
        path: Path,
        samples: Vec<Sample>,
        request: Option<i64>,
        total_messages: Option<u64>,
    ) -> Self {
        Self::samples(path, samples).with_response(request, total_messages)
    }

    pub fn tree_with_response(
        path: Path,
        tree: SampleTree,
        request: Option<i64>,
        total_messages: Option<u64>,
    ) -> Self {
        Self::tree(path, tree).with_response(request, total_messages)
    }

    pub fn with_response(mut self, request: Option<i64>, total_messages: Option<u64>) -> Self {
        self.id = request;
        self.count = total_messages;
        self
    }

    pub fn with_range(mut self, start: Option<Timestamp>, end: Option<Timestamp>) -> Self {
        self.time = start;
        self.end = end;
        self
    }

    pub fn with_depth(mut self, depth: Option<u64>) -> Self {
        self.depth = depth;
        self
    }

    pub fn with_count(mut self, count: Option<u64>) -> Self {
        self.count = count;
        self
    }

    pub fn with_id(mut self, id: Option<i64>) -> Self {
        self.id = id;
        self
    }

    pub fn request(path: Path) -> Self {
        Self::new(MessageType::Request, path)
    }

    pub fn request_with_options(
        path: Path,
        start: Option<Timestamp>,
        end: Option<Timestamp>,
        limit: Option<u64>,
        depth: Option<u64>,
        id: Option<i64>,
    ) -> Self {
        Self::request(path)
            .with_range(start, end)
            .with_count(limit)
            .with_depth(depth)
            .with_id(id)
    }

    pub fn delete(path: Path) -> Self {
        Self::new(MessageType::Deletion, path)
    }

    pub fn delete_with_options(
        path: Path,
        start: Option<Timestamp>,
        end: Option<Timestamp>,
        depth: Option<u64>,
        count: Option<u64>,
        id: Option<i64>,
    ) -> Self {
        Self::delete(path)
            .with_range(start, end)
            .with_depth(depth)
            .with_count(count)
            .with_id(id)
    }

    pub fn subscription_request(message_type: MessageType, path: Path, depth: Option<u64>) -> Self {
        Self::new(message_type, path).with_depth(depth)
    }

    pub fn include(path: Path, depth: Option<u64>) -> Self {
        Self::subscription_request(MessageType::SubscriptionInclusion, path, depth)
    }

    pub fn exclude(path: Path, depth: Option<u64>) -> Self {
        Self::subscription_request(MessageType::SubscriptionExclusion, path, depth)
    }

    pub fn delete_rules(path: Path, depth: Option<u64>) -> Self {
        Self::subscription_request(MessageType::SubscriptionDeletion, path, depth)
    }
}

#[cfg(test)]
mod tests {
    use super::{Message, MessageType};
    use crate::{Path, Sample, SampleTree, Timestamp, Value};

    #[test]
    fn constructors_cover_data_requests_deletes_and_subscriptions() {
        let timestamp = Timestamp::from_unix_micros(1_000_000);
        let acknowledge = Message::acknowledge(7, Path::from(["a"]), Some(timestamp));
        assert_eq!(acknowledge.message_type, MessageType::Data);
        assert_eq!(acknowledge.id, Some(7));
        assert_eq!(acknowledge.count, Some(1));
        assert_eq!(acknowledge.time, Some(timestamp));
        assert!(acknowledge.data.is_empty());

        let value = Message::value_with_response(
            Path::from(["a"]),
            Value::Integer(1),
            Some(timestamp),
            Some(8),
            Some(2),
        );
        assert_eq!(value.id, Some(8));
        assert_eq!(value.count, Some(2));
        assert_eq!(value.data.samples.len(), 1);
        let samples = Message::samples_with_response(
            Path::from(["a"]),
            vec![Sample::new(Value::Integer(1), Some(timestamp))],
            Some(9),
            Some(3),
        );
        assert_eq!(samples.id, Some(9));
        assert_eq!(samples.count, Some(3));
        assert_eq!(samples.data.samples.len(), 1);
        let tree =
            Message::tree_with_response(Path::from(["a"]), SampleTree::empty(), Some(10), Some(4));
        assert_eq!(tree.id, Some(10));
        assert_eq!(tree.count, Some(4));

        let request = Message::request_with_options(
            Path::from(["a"]),
            Some(timestamp),
            None,
            Some(5),
            Some(2),
            Some(11),
        );
        assert_eq!(request.message_type, MessageType::Request);
        assert_eq!(request.time, Some(timestamp));
        assert_eq!(request.count, Some(5));
        assert_eq!(request.depth, Some(2));
        assert_eq!(request.id, Some(11));
        let delete = Message::delete_with_options(
            Path::from(["a"]),
            None,
            Some(timestamp),
            Some(1),
            Some(6),
            Some(12),
        );
        assert_eq!(delete.message_type, MessageType::Deletion);
        assert_eq!(delete.end, Some(timestamp));
        assert_eq!(delete.depth, Some(1));
        assert_eq!(delete.count, Some(6));
        assert_eq!(delete.id, Some(12));

        assert_eq!(
            Message::include(Path::from(["a"]), Some(2)).message_type,
            MessageType::SubscriptionInclusion
        );
        assert_eq!(
            Message::exclude(Path::from(["a"]), None).message_type,
            MessageType::SubscriptionExclusion
        );
        assert_eq!(
            Message::delete_rules(Path::from(["a"]), Some(0)).message_type,
            MessageType::SubscriptionDeletion
        );
    }
}
