mod binary;
mod json;
mod protobuf;

use bytes::Bytes;

use crate::{Value, ValueType};

pub use binary::{BinaryEncoding, DecodeError, EncodeError, MessageEncoding};
pub(crate) use json::format_float;
pub use json::{CompactJsonEncoding, JsonEncoding};
pub use protobuf::ProtobufEncoding;

pub trait ValueEncoding: Send + Sync {
    fn encode_value(&self, value: &Value) -> Result<Bytes, EncodeError>;
    fn decode_value(&self, data: Bytes) -> Result<Value, DecodeError>;
    fn encode_value_content(&self, value: &Value) -> Result<Bytes, EncodeError>;
    fn decode_value_content(
        &self,
        data: Bytes,
        value_type: ValueType,
    ) -> Result<Value, DecodeError>;
}
