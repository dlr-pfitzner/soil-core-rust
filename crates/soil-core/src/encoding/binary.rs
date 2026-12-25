use bytes::{BufMut, Bytes, BytesMut};
use thiserror::Error;

use crate::data::{Path, TimestampError, compare_timestamps, normalize_name};
use crate::messaging::{Message, MessageType};
use crate::{Sample, SampleTree, Timestamp, Value, ValueType};

#[derive(Debug, Error, Clone, Eq, PartialEq)]
pub enum EncodeError {
    #[error("nesting limit exceeded")]
    NestingLimitExceeded,
    #[error("length does not fit into the wire format")]
    LengthOverflow,
    #[error("invalid value: {0}")]
    InvalidValue(String),
}

#[derive(Debug, Error, Clone, Eq, PartialEq)]
pub enum DecodeError {
    #[error("unexpected end of input")]
    UnexpectedEof,
    #[error("trailing bytes after the encoded value")]
    TrailingBytes,
    #[error("unknown message type {0}")]
    UnknownMessageType(u8),
    #[error("unknown value type {0}")]
    UnknownValueType(u8),
    #[error("element count exceeds the remaining input")]
    CountExceedsRemaining,
    #[error("length does not fit into this platform")]
    LengthOverflow,
    #[error("nesting limit exceeded")]
    NestingLimitExceeded,
    #[error("invalid JSON: {0}")]
    InvalidJson(String),
    #[error("invalid protobuf: {0}")]
    InvalidProtobuf(String),
    #[error(transparent)]
    Timestamp(#[from] TimestampError),
}

pub trait MessageEncoding {
    fn encode(&self, message: &Message) -> Result<Bytes, EncodeError>;
    fn decode(&self, data: Bytes) -> Result<Message, DecodeError>;
}

#[derive(Clone, Debug)]
pub struct BinaryEncoding {
    max_nesting: usize,
}

impl BinaryEncoding {
    pub fn new(max_nesting: usize) -> Self {
        Self { max_nesting }
    }

    pub fn encode_value(&self, value: &Value) -> Result<Bytes, EncodeError> {
        let mut encoder = Encoder::new(self.max_nesting);
        encoder.encode_typed_value(value, 0)?;
        Ok(encoder.output.freeze())
    }

    pub fn encode_value_content(&self, value: &Value) -> Result<Bytes, EncodeError> {
        let mut encoder = Encoder::new(self.max_nesting);
        encoder.encode_value_content(value, 0)?;
        Ok(encoder.output.freeze())
    }

    pub fn decode_value(&self, data: Bytes) -> Result<Value, DecodeError> {
        let mut decoder = Decoder::new(data, self.max_nesting);
        let value = decoder.read_typed_value(0)?;
        decoder.expect_end()?;
        Ok(value)
    }

    pub fn decode_value_content(
        &self,
        data: Bytes,
        value_type: ValueType,
    ) -> Result<Value, DecodeError> {
        let mut decoder = Decoder::new(data, self.max_nesting);
        let value = decoder.read_value_content(value_type, 0)?;
        decoder.expect_end()?;
        Ok(value)
    }
}

impl Default for BinaryEncoding {
    fn default() -> Self {
        Self::new(256)
    }
}

impl super::ValueEncoding for BinaryEncoding {
    fn encode_value(&self, value: &Value) -> Result<Bytes, EncodeError> {
        BinaryEncoding::encode_value(self, value)
    }

    fn decode_value(&self, data: Bytes) -> Result<Value, DecodeError> {
        BinaryEncoding::decode_value(self, data)
    }

    fn encode_value_content(&self, value: &Value) -> Result<Bytes, EncodeError> {
        BinaryEncoding::encode_value_content(self, value)
    }

    fn decode_value_content(
        &self,
        data: Bytes,
        value_type: ValueType,
    ) -> Result<Value, DecodeError> {
        BinaryEncoding::decode_value_content(self, data, value_type)
    }
}

impl MessageEncoding for BinaryEncoding {
    fn encode(&self, message: &Message) -> Result<Bytes, EncodeError> {
        let mut encoder = Encoder::new(self.max_nesting);
        encoder.encode_message(message)?;
        Ok(encoder.output.freeze())
    }

    fn decode(&self, data: Bytes) -> Result<Message, DecodeError> {
        let mut decoder = Decoder::new(data, self.max_nesting);
        let message = decoder.read_message()?;
        decoder.expect_end()?;
        Ok(message)
    }
}

struct Encoder {
    output: BytesMut,
    max_nesting: usize,
}

impl Encoder {
    fn new(max_nesting: usize) -> Self {
        Self {
            output: BytesMut::new(),
            max_nesting,
        }
    }

    fn ensure_nesting(&self, depth: usize) -> Result<(), EncodeError> {
        if depth > self.max_nesting {
            Err(EncodeError::NestingLimitExceeded)
        } else {
            Ok(())
        }
    }

    fn encode_message(&mut self, message: &Message) -> Result<(), EncodeError> {
        let header_index = self.output.len();
        self.output.put_u8((message.message_type as u8) << 5);
        if let Some(id) = message.id {
            self.output[header_index] |= 0x10;
            self.encode_varint(id as u64);
        }
        if let Some(count) = message.count {
            self.output[header_index] |= 0x08;
            self.encode_varint(count);
        }
        if let Some(depth) = message.depth {
            self.output[header_index] |= 0x04;
            self.encode_varint(depth);
        }
        if let Some(time) = message.time {
            self.output[header_index] |= 0x02;
            self.encode_timestamp(time);
        }
        if let Some(end) = message.end {
            self.output[header_index] |= 0x01;
            self.encode_timestamp(end);
        }
        self.encode_path(&message.path)?;
        if message.message_type == MessageType::Data {
            self.encode_tree(&message.data, 0)?;
        }
        Ok(())
    }

    fn encode_varint(&mut self, mut value: u64) {
        for _ in 0..8 {
            if value < 0x80 {
                self.output.put_u8(value as u8);
                return;
            }
            self.output.put_u8(((value & 0x7f) as u8) | 0x80);
            value >>= 7;
        }
        self.output.put_u8(value as u8);
    }

    fn encode_integer(&mut self, value: i64) {
        let zigzag = ((value as u64) << 1) ^ ((value >> 63) as u64);
        self.encode_varint(zigzag);
    }

    fn encode_timestamp(&mut self, timestamp: Timestamp) {
        self.output
            .extend_from_slice(&timestamp.as_unix_seconds().to_be_bytes());
    }

    fn encode_length(&mut self, length: usize) -> Result<(), EncodeError> {
        let length = u64::try_from(length).map_err(|_| EncodeError::LengthOverflow)?;
        self.encode_varint(length);
        Ok(())
    }

    fn encode_bytes(&mut self, value: &[u8]) -> Result<(), EncodeError> {
        self.encode_length(value.len())?;
        self.output.extend_from_slice(value);
        Ok(())
    }

    fn encode_string(&mut self, value: &str) -> Result<(), EncodeError> {
        self.encode_bytes(value.as_bytes())
    }

    fn encode_path(&mut self, path: &Path) -> Result<(), EncodeError> {
        self.encode_length(path.len())?;
        for component in path.iter() {
            self.encode_string(component)?;
        }
        Ok(())
    }

    fn encode_typed_value(&mut self, value: &Value, depth: usize) -> Result<(), EncodeError> {
        self.output.put_u8(value.value_type() as u8);
        self.encode_value_content(value, depth)
    }

    fn encode_value_content(&mut self, value: &Value, depth: usize) -> Result<(), EncodeError> {
        match value {
            Value::Null => {}
            Value::Integer(value) => self.encode_integer(*value),
            Value::Double(value) => self.output.extend_from_slice(&value.to_be_bytes()),
            Value::String(value) => self.encode_string(value)?,
            Value::Data(value) => self.encode_bytes(value)?,
            Value::Path(value) => self.encode_path(value)?,
            Value::List(values) => {
                self.ensure_nesting(depth)?;
                self.encode_length(values.len())?;
                for value in values {
                    self.encode_typed_value(value, depth + 1)?;
                }
            }
            Value::Map(values) => {
                self.ensure_nesting(depth)?;
                self.encode_length(values.len())?;
                for (key, value) in values {
                    self.encode_string(key)?;
                    self.encode_typed_value(value, depth + 1)?;
                }
            }
        }
        Ok(())
    }

    fn encode_sample(&mut self, sample: &Sample, depth: usize) -> Result<(), EncodeError> {
        self.output.put_u8(
            sample.value.value_type() as u8 | if sample.timestamp.is_some() { 0x80 } else { 0 },
        );
        if let Some(timestamp) = sample.timestamp {
            self.encode_timestamp(timestamp);
        }
        self.encode_value_content(&sample.value, depth)
    }

    fn encode_tree(&mut self, tree: &SampleTree, depth: usize) -> Result<(), EncodeError> {
        self.ensure_nesting(depth)?;
        let sorted = tree
            .samples
            .windows(2)
            .all(|pair| !compare_timestamps(pair[0].timestamp, pair[1].timestamp).is_gt());

        let child_count = tree.children.len();
        let sample_count = tree.samples.len();
        let mut header = 0u8;
        if child_count < 15 {
            header |= (child_count as u8) << 4;
        } else {
            header |= 0xf0;
        }
        if sample_count < 15 {
            header |= sample_count as u8;
        } else {
            header |= 0x0f;
        }
        self.output.put_u8(header);
        if child_count >= 15 {
            self.encode_length(child_count)?;
        }
        if sample_count >= 15 {
            self.encode_length(sample_count)?;
        }
        if sorted {
            for sample in &tree.samples {
                self.encode_sample(sample, depth)?;
            }
        } else {
            let mut samples: Vec<&Sample> = tree.samples.iter().collect();
            samples.sort_by(|left, right| compare_timestamps(left.timestamp, right.timestamp));
            for sample in samples {
                self.encode_sample(sample, depth)?;
            }
        }
        for (name, child) in &tree.children {
            self.encode_string(name)?;
            self.encode_tree(child, depth + 1)?;
        }
        Ok(())
    }
}

struct Decoder {
    data: Bytes,
    position: usize,
    max_nesting: usize,
}

impl Decoder {
    fn new(data: Bytes, max_nesting: usize) -> Self {
        Self {
            data,
            position: 0,
            max_nesting,
        }
    }

    fn remaining(&self) -> usize {
        self.data.len() - self.position
    }

    fn expect_end(&self) -> Result<(), DecodeError> {
        if self.remaining() == 0 {
            Ok(())
        } else {
            Err(DecodeError::TrailingBytes)
        }
    }

    fn ensure_nesting(&self, depth: usize) -> Result<(), DecodeError> {
        if depth > self.max_nesting {
            Err(DecodeError::NestingLimitExceeded)
        } else {
            Ok(())
        }
    }

    fn next_byte(&mut self) -> Result<u8, DecodeError> {
        if self.remaining() == 0 {
            return Err(DecodeError::UnexpectedEof);
        }
        let byte = self.data[self.position];
        self.position += 1;
        Ok(byte)
    }

    fn next_bytes(&mut self, count: usize) -> Result<Bytes, DecodeError> {
        let end = self
            .position
            .checked_add(count)
            .ok_or(DecodeError::LengthOverflow)?;
        if end > self.data.len() {
            return Err(DecodeError::UnexpectedEof);
        }
        let result = self.data.slice(self.position..end);
        self.position = end;
        Ok(result)
    }

    fn read_varint(&mut self) -> Result<u64, DecodeError> {
        let mut value = 0u64;
        for shift in (0..56).step_by(7) {
            let byte = self.next_byte()?;
            value |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return Ok(value);
            }
        }
        let byte = self.next_byte()?;
        Ok(value | (u64::from(byte) << 56))
    }

    fn read_integer(&mut self) -> Result<i64, DecodeError> {
        let raw = self.read_varint()?;
        Ok(((raw >> 1) as i64) ^ -((raw & 1) as i64))
    }

    fn read_count(&mut self) -> Result<usize, DecodeError> {
        let raw = self.read_varint()?;
        let count = usize::try_from(raw).map_err(|_| DecodeError::LengthOverflow)?;
        if count > self.remaining() {
            return Err(DecodeError::CountExceedsRemaining);
        }
        Ok(count)
    }

    fn read_bytes(&mut self) -> Result<Bytes, DecodeError> {
        let count = self.read_count()?;
        self.next_bytes(count)
    }

    fn read_string(&mut self) -> Result<String, DecodeError> {
        let data = self.read_bytes()?;
        Ok(String::from_utf8_lossy(&data).into_owned())
    }

    fn read_name(&mut self) -> Result<String, DecodeError> {
        Ok(normalize_name(&self.read_string()?))
    }

    fn read_timestamp(&mut self) -> Result<Timestamp, DecodeError> {
        let data = self.next_bytes(8)?;
        let bytes: [u8; 8] = data
            .as_ref()
            .try_into()
            .map_err(|_| DecodeError::UnexpectedEof)?;
        Timestamp::from_unix_seconds(f64::from_be_bytes(bytes)).map_err(Into::into)
    }

    fn read_path(&mut self) -> Result<Path, DecodeError> {
        let count = self.read_count()?;
        let mut components = Vec::with_capacity(count);
        for _ in 0..count {
            components.push(self.read_name()?);
        }
        Ok(Path::from(components))
    }

    fn read_message(&mut self) -> Result<Message, DecodeError> {
        let header = self.next_byte()?;
        let message_type = MessageType::from_u8(header >> 5)
            .ok_or(DecodeError::UnknownMessageType(header >> 5))?;
        let id = if header & 0x10 != 0 {
            Some(self.read_varint()? as i64)
        } else {
            None
        };
        let count = if header & 0x08 != 0 {
            Some(self.read_varint()?)
        } else {
            None
        };
        let depth = if header & 0x04 != 0 {
            Some(self.read_varint()?)
        } else {
            None
        };
        let time = if header & 0x02 != 0 {
            Some(self.read_timestamp()?)
        } else {
            None
        };
        let end = if header & 0x01 != 0 {
            Some(self.read_timestamp()?)
        } else {
            None
        };
        let path = self.read_path()?;
        let data = if message_type == MessageType::Data {
            self.read_tree(0)?
        } else {
            SampleTree::empty()
        };
        Ok(Message {
            message_type,
            id,
            count,
            depth,
            time,
            end,
            path,
            data,
        })
    }

    fn read_typed_value(&mut self, depth: usize) -> Result<Value, DecodeError> {
        let raw = self.next_byte()?;
        let value_type = ValueType::from_u8(raw).ok_or(DecodeError::UnknownValueType(raw))?;
        self.read_value_content(value_type, depth)
    }

    fn read_value_content(
        &mut self,
        value_type: ValueType,
        depth: usize,
    ) -> Result<Value, DecodeError> {
        match value_type {
            ValueType::Null => Ok(Value::Null),
            ValueType::Integer => Ok(Value::Integer(self.read_integer()?)),
            ValueType::Double => {
                let data = self.next_bytes(8)?;
                let bytes: [u8; 8] = data
                    .as_ref()
                    .try_into()
                    .map_err(|_| DecodeError::UnexpectedEof)?;
                Ok(Value::Double(f64::from_be_bytes(bytes)))
            }
            ValueType::String => Ok(Value::String(self.read_string()?)),
            ValueType::Data => Ok(Value::Data(self.read_bytes()?)),
            ValueType::Path => Ok(Value::Path(self.read_path()?)),
            ValueType::List => {
                self.ensure_nesting(depth)?;
                let count = self.read_count()?;
                let mut values = Vec::with_capacity(count);
                for _ in 0..count {
                    values.push(self.read_typed_value(depth + 1)?);
                }
                Ok(Value::List(values))
            }
            ValueType::Map => {
                self.ensure_nesting(depth)?;
                let count = self.read_count()?;
                let mut values = std::collections::BTreeMap::new();
                for _ in 0..count {
                    let key = self.read_name()?;
                    let value = self.read_typed_value(depth + 1)?;
                    values.insert(key, value);
                }
                Ok(Value::Map(values))
            }
        }
    }

    fn read_sample(&mut self, depth: usize) -> Result<Sample, DecodeError> {
        let header = self.next_byte()?;
        let value_type = ValueType::from_u8(header & 0x7f)
            .ok_or(DecodeError::UnknownValueType(header & 0x7f))?;
        let timestamp = if header & 0x80 != 0 {
            Some(self.read_timestamp()?)
        } else {
            None
        };
        let value = self.read_value_content(value_type, depth)?;
        Ok(Sample { value, timestamp })
    }

    fn read_tree(&mut self, depth: usize) -> Result<SampleTree, DecodeError> {
        self.ensure_nesting(depth)?;
        let header = self.next_byte()?;
        let mut child_count = usize::from(header >> 4);
        if child_count == 15 {
            child_count = self.read_count()?;
        }
        let mut sample_count = usize::from(header & 0x0f);
        if sample_count == 15 {
            sample_count = self.read_count()?;
        }
        if child_count > self.remaining() || sample_count > self.remaining() {
            return Err(DecodeError::CountExceedsRemaining);
        }
        let mut samples = Vec::with_capacity(sample_count);
        for _ in 0..sample_count {
            samples.push(self.read_sample(depth)?);
        }
        let sorted_unique = samples
            .windows(2)
            .all(|pair| compare_timestamps(pair[0].timestamp, pair[1].timestamp).is_lt());
        let mut children = std::collections::BTreeMap::new();
        for _ in 0..child_count {
            let name = self.read_name()?;
            let child = self.read_tree(depth + 1)?;
            children.insert(name, child);
        }
        if sorted_unique {
            Ok(SampleTree { samples, children })
        } else {
            Ok(SampleTree::new(samples, children))
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use bytes::Bytes;

    use super::{BinaryEncoding, DecodeError, MessageEncoding};
    use crate::{Message, MessageType, Path, Sample, SampleTree, Timestamp, Value};

    fn decode_hex(value: &str) -> Result<Vec<u8>, hex::FromHexError> {
        hex::decode(value.split_whitespace().collect::<String>())
    }

    fn round_trip(message: &Message) {
        let encoding = BinaryEncoding::default();
        let encoded = encoding.encode(message).unwrap();
        let decoded = encoding.decode(encoded).unwrap();
        assert_eq!(&decoded, message);
    }

    #[test]
    fn specification_examples() {
        let encoding = BinaryEncoding::default();
        let cases = [
            (Message::value(Path::empty(), 42, None), "00 00 01 01 54"),
            (
                Message::value(
                    Path::from(["a"]),
                    1.5,
                    Some(Timestamp::from_unix_seconds(1_700_000_000.125).unwrap()),
                ),
                "00 01 01 61 01 82 41 D9 54 FC 40 08 00 00 3F F8 00 00 00 00 00 00",
            ),
            (
                Message::request(Path::from(["sensor"])),
                "20 01 06 73 65 6E 73 6F 72",
            ),
        ];
        for (message, expected) in cases {
            let expected = decode_hex(expected).unwrap();
            assert_eq!(encoding.encode(&message).unwrap().as_ref(), expected);
            assert_eq!(encoding.decode(Bytes::from(expected)).unwrap(), message);
        }

        let mut request = Message::request(Path::from(["sensor"]));
        request.id = Some(7);
        request.depth = Some(2);
        assert_eq!(
            encoding.encode(&request).unwrap().as_ref(),
            decode_hex("34 07 02 01 06 73 65 6E 73 6F 72").unwrap()
        );
        assert_eq!(
            encoding
                .encode(&Message::new(
                    MessageType::SubscriptionInclusion,
                    Path::empty()
                ))
                .unwrap()
                .as_ref(),
            decode_hex("60 00").unwrap()
        );
    }

    #[test]
    fn values_round_trip() {
        let encoding = BinaryEncoding::default();
        let values = vec![
            Value::Null,
            Value::Integer(i64::MIN),
            Value::Integer(-123),
            Value::Integer(0),
            Value::Integer(i64::MAX),
            Value::Double(3.15),
            Value::String("héllo ✓".to_owned()),
            Value::Data(Bytes::from_static(&[0, 1, 2, 0xfe])),
            Value::Path(Path::from(["a", "b"])),
            Value::List(vec![Value::Integer(1), Value::String("a".to_owned())]),
            Value::map([("one", Value::Integer(1)), ("two", Value::from("zwei"))]),
        ];
        for value in values {
            let encoded = encoding.encode_value(&value).unwrap();
            assert_eq!(encoding.decode_value(encoded).unwrap(), value);
        }
        assert_eq!(
            encoding
                .encode_value(&Value::Integer(123))
                .unwrap()
                .as_ref(),
            decode_hex("01 F6 01").unwrap()
        );
        assert_eq!(
            encoding
                .encode_value_content(&Value::Integer(123))
                .unwrap()
                .as_ref(),
            decode_hex("F6 01").unwrap()
        );
    }

    #[test]
    fn trees_and_extended_counts_round_trip() {
        let time = Timestamp::from_unix_seconds(1_700_000_000.0).unwrap();
        let samples = (0..15)
            .map(|index| {
                Sample::new(
                    Value::Integer(index),
                    Some(Timestamp::from_unix_micros(time.as_unix_micros() + index)),
                )
            })
            .collect();
        let children = (0..15)
            .map(|index| {
                (
                    format!("child{index}"),
                    SampleTree::of_value(Value::Integer(index), Some(time)),
                )
            })
            .collect::<BTreeMap<_, _>>();
        let message = Message::data(
            Path::from(["some", "path"]),
            SampleTree::new(samples, children),
        );
        assert_eq!(message.data.total_samples(), 30);
        round_trip(&message);
    }

    #[test]
    fn encoding_sorts_unsorted_samples_to_the_same_wire_format() {
        let encoding = BinaryEncoding::default();
        let first = Sample::new(Value::Integer(1), Some(Timestamp::from_unix_micros(1)));
        let second = Sample::new(Value::Integer(2), Some(Timestamp::from_unix_micros(2)));
        let sorted = Message::data(
            Path::from(["device"]),
            SampleTree {
                samples: vec![first.clone(), second.clone()],
                children: BTreeMap::new(),
            },
        );
        let unsorted = Message::data(
            Path::from(["device"]),
            SampleTree {
                samples: vec![second, first],
                children: BTreeMap::new(),
            },
        );
        assert_eq!(
            encoding.encode(&unsorted).unwrap(),
            encoding.encode(&sorted).unwrap()
        );
    }

    #[test]
    fn decoding_preserves_duplicate_sample_resolution() {
        let encoding = BinaryEncoding::default();
        let message = Message::data(
            Path::from(["device"]),
            SampleTree {
                samples: vec![
                    Sample::new(Value::Integer(1), Some(Timestamp::from_unix_micros(2))),
                    Sample::new(Value::Integer(2), Some(Timestamp::from_unix_micros(1))),
                    Sample::new(Value::Integer(3), Some(Timestamp::from_unix_micros(2))),
                ],
                children: BTreeMap::new(),
            },
        );
        let decoded = encoding.decode(encoding.encode(&message).unwrap()).unwrap();
        assert_eq!(
            decoded.data.samples,
            vec![
                Sample::new(Value::Integer(2), Some(Timestamp::from_unix_micros(1))),
                Sample::new(Value::Integer(3), Some(Timestamp::from_unix_micros(2))),
            ]
        );
    }

    #[test]
    fn decoding_sorted_samples_still_normalizes_child_names() {
        let encoding = BinaryEncoding::default();
        let mut children = BTreeMap::new();
        children.insert(
            "e\u{301}".to_owned(),
            SampleTree::of_value(Value::Integer(7), Some(Timestamp::from_unix_micros(1))),
        );
        let message = Message::data(
            Path::from(["device"]),
            SampleTree {
                samples: vec![Sample::new(
                    Value::Integer(1),
                    Some(Timestamp::from_unix_micros(1)),
                )],
                children,
            },
        );
        let decoded = encoding.decode(encoding.encode(&message).unwrap()).unwrap();
        assert!(decoded.data.children.contains_key("\u{e9}"));
    }

    #[test]
    fn rejects_invalid_input() {
        let encoding = BinaryEncoding::default();
        for data in [
            "",
            "00",
            "00 00 00 FF",
            "60 00 FF",
            "E0 00",
            "00 00 01 08 00",
        ] {
            assert!(
                encoding
                    .decode(Bytes::from(decode_hex(data).unwrap()))
                    .is_err()
            );
        }
        assert_eq!(
            encoding.decode(Bytes::from_static(&[0x60, 0x00, 0xff])),
            Err(DecodeError::TrailingBytes)
        );
    }

    #[test]
    fn invalid_utf8_is_replaced_and_names_are_normalized() {
        let encoding = BinaryEncoding::default();
        let decoded = encoding
            .decode(Bytes::from(decode_hex("00 01 01 FF 01 03 01 FF").unwrap()))
            .unwrap();
        assert_eq!(decoded.path, Path::from(["\u{fffd}"]));
        assert_eq!(decoded.data.samples[0].value, Value::from("\u{fffd}"));

        let entries = Bytes::from(decode_hex("07 02 02 C3 A9 01 02 03 65 CC 81 01 04").unwrap());
        let decoded = encoding.decode_value(entries).unwrap();
        let Value::Map(map) = decoded else {
            panic!("expected map");
        };
        assert_eq!(map.len(), 1);
        assert_eq!(map.get("\u{e9}"), Some(&Value::Integer(2)));
    }

    #[test]
    fn rejects_non_finite_timestamps() {
        let encoding = BinaryEncoding::default();
        for value in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let mut data = vec![0x23];
            data.extend_from_slice(&value.to_be_bytes());
            data.extend_from_slice(&0.0f64.to_be_bytes());
            data.push(0);
            assert!(encoding.decode(Bytes::from(data)).is_err());
        }
    }
}
