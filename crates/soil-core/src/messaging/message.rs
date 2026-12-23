use crate::{Path, SampleTree};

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

    pub fn value(
        path: Path,
        value: impl Into<crate::Value>,
        timestamp: Option<crate::Timestamp>,
    ) -> Self {
        Self::data(path, SampleTree::of_value(value, timestamp))
    }

    pub fn request(path: Path) -> Self {
        Self::new(MessageType::Request, path)
    }
}
