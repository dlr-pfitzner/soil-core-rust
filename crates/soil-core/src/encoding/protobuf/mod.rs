mod reader;
mod writer;

#[cfg(test)]
mod tests;

use bytes::Bytes;

use super::ValueEncoding;
use super::binary::{DecodeError, EncodeError, MessageEncoding};
use crate::{Message, Value, ValueType};

#[derive(Clone, Debug)]
pub struct ProtobufEncoding {
    max_nesting: usize,
}

impl ProtobufEncoding {
    pub fn new(max_nesting: usize) -> Self {
        Self { max_nesting }
    }

    pub fn encode_value(&self, value: &Value) -> Result<Bytes, EncodeError> {
        writer::encode_tagged_value(value, self.max_nesting)
    }

    pub fn decode_value(&self, data: Bytes) -> Result<Value, DecodeError> {
        reader::decode_tagged_value(&data, self.max_nesting)
    }

    pub fn encode_value_content(&self, value: &Value) -> Result<Bytes, EncodeError> {
        writer::encode_value_content(value, self.max_nesting)
    }

    pub fn decode_value_content(
        &self,
        data: Bytes,
        value_type: ValueType,
    ) -> Result<Value, DecodeError> {
        reader::decode_value_content(&data, value_type, self.max_nesting)
    }
}

impl Default for ProtobufEncoding {
    fn default() -> Self {
        Self::new(256)
    }
}

impl MessageEncoding for ProtobufEncoding {
    fn encode(&self, message: &Message) -> Result<Bytes, EncodeError> {
        writer::encode_message(message, self.max_nesting)
    }

    fn decode(&self, data: Bytes) -> Result<Message, DecodeError> {
        reader::decode_message(&data, self.max_nesting)
    }
}

impl ValueEncoding for ProtobufEncoding {
    fn encode_value(&self, value: &Value) -> Result<Bytes, EncodeError> {
        ProtobufEncoding::encode_value(self, value)
    }

    fn decode_value(&self, data: Bytes) -> Result<Value, DecodeError> {
        ProtobufEncoding::decode_value(self, data)
    }

    fn encode_value_content(&self, value: &Value) -> Result<Bytes, EncodeError> {
        ProtobufEncoding::encode_value_content(self, value)
    }

    fn decode_value_content(
        &self,
        data: Bytes,
        value_type: ValueType,
    ) -> Result<Value, DecodeError> {
        ProtobufEncoding::decode_value_content(self, data, value_type)
    }
}

pub(super) fn invalid(message: impl Into<String>) -> DecodeError {
    DecodeError::InvalidProtobuf(message.into())
}
