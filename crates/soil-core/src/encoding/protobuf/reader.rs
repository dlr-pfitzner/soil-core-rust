use std::cell::Cell;
use std::collections::BTreeMap;

use bytes::Bytes;

use super::super::binary::DecodeError;
use super::invalid;
use crate::data::normalize_name;
use crate::messaging::{Message, MessageType};
use crate::{Path, Sample, SampleTree, Timestamp, Value, ValueType};

const WIRE_VARINT: u64 = 0;
const WIRE_FIXED64: u64 = 1;
const WIRE_LEN: u64 = 2;
const WIRE_START_GROUP: u64 = 3;
const WIRE_END_GROUP: u64 = 4;
const WIRE_FIXED32: u64 = 5;

const MSG_TYPE: u64 = 1;
const MSG_PATH: u64 = 2;
const MSG_START_TIME: u64 = 3;
const MSG_END_TIME: u64 = 4;
const MSG_COUNT: u64 = 5;
const MSG_DEPTH: u64 = 6;
const MSG_ID: u64 = 7;
const MSG_DATA: u64 = 8;
const TREE_SAMPLES: u64 = 8;
const TREE_CHILDREN: u64 = 9;
const SAMPLE_TIME: u64 = 1;
const VALUE_INTEGER: u64 = 2;
const VALUE_DOUBLE: u64 = 3;
const VALUE_STRING: u64 = 4;
const VALUE_DATA: u64 = 5;
const VALUE_PATH: u64 = 6;
const VALUE_LIST: u64 = 7;
const VALUE_MAP: u64 = 8;
const VALUE_NULL: u64 = 9;
const PATH_COMPONENTS: u64 = 1;
const LIST_VALUES: u64 = 1;
const MAP_VALUES: u64 = 1;
const ENTRY_KEY: u64 = 1;
const ENTRY_VALUE: u64 = 2;

pub(super) fn decode_message(data: &[u8], max_nesting: usize) -> Result<Message, DecodeError> {
    let nesting = Cell::new(0);
    let mut decoder = Decoder::new(data, &nesting, max_nesting);
    let message = decoder.read_message()?;
    decoder.expect_end()?;
    Ok(message)
}

pub(super) fn decode_tagged_value(data: &[u8], max_nesting: usize) -> Result<Value, DecodeError> {
    let nesting = Cell::new(0);
    let mut decoder = Decoder::new(data, &nesting, max_nesting);
    let value = decoder.read_value()?;
    decoder.expect_end()?;
    Ok(value)
}

pub(super) fn decode_value_content(
    data: &[u8],
    value_type: ValueType,
    max_nesting: usize,
) -> Result<Value, DecodeError> {
    let nesting = Cell::new(0);
    let mut decoder = Decoder::new(data, &nesting, max_nesting);
    let value = decoder.read_value_content(value_type)?;
    decoder.expect_end()?;
    Ok(value)
}

struct Decoder<'a> {
    data: &'a [u8],
    position: usize,
    end: usize,
    nesting: &'a Cell<usize>,
    max_nesting: usize,
}

impl<'a> Decoder<'a> {
    fn new(data: &'a [u8], nesting: &'a Cell<usize>, max_nesting: usize) -> Self {
        Self {
            data,
            position: 0,
            end: data.len(),
            nesting,
            max_nesting,
        }
    }

    fn read_message(&mut self) -> Result<Message, DecodeError> {
        let mut raw_type = 0u64;
        let mut path = Vec::new();
        let mut time = None;
        let mut end_time = None;
        let mut count = None;
        let mut depth = None;
        let mut id = None;
        let mut tree_data = Vec::new();
        while self.has_more() {
            let tag = self.read_tag()?;
            match (field_number(tag), wire_type(tag)) {
                (MSG_TYPE, WIRE_VARINT) => raw_type = self.read_varint()?,
                (MSG_PATH, WIRE_LEN) => path.push(self.read_string_field()?),
                (MSG_START_TIME, WIRE_FIXED64) => time = Some(self.read_double()?),
                (MSG_END_TIME, WIRE_FIXED64) => end_time = Some(self.read_double()?),
                (MSG_COUNT, WIRE_VARINT) => count = Some(self.read_varint()?),
                (MSG_DEPTH, WIRE_VARINT) => depth = Some(self.read_varint()?),
                (MSG_ID, WIRE_VARINT) => id = Some(self.read_varint()? as i64),
                (MSG_DATA, WIRE_LEN) => tree_data.push(self.read_nested()?),
                _ => self.skip(tag)?,
            }
        }
        let message_type = message_type(raw_type)?;
        let data = if message_type == MessageType::Data && !tree_data.is_empty() {
            let bytes = Self::merge(&tree_data)?;
            let mut decoder = Decoder::new(&bytes, self.nesting, self.max_nesting);
            decoder.read_tree()?
        } else {
            SampleTree::empty()
        };
        Ok(Message {
            message_type,
            id,
            count,
            depth,
            time: optional_timestamp(time)?,
            end: optional_timestamp(end_time)?,
            path: Path::new(path),
            data,
        })
    }

    fn read_tree(&mut self) -> Result<SampleTree, DecodeError> {
        self.enter_nested()?;
        let result = self.read_tree_inner();
        self.leave_nested();
        result
    }

    fn read_tree_inner(&mut self) -> Result<SampleTree, DecodeError> {
        let mut samples = Vec::new();
        let mut children = BTreeMap::new();
        while self.has_more() {
            let tag = self.read_tag()?;
            match (field_number(tag), wire_type(tag)) {
                (TREE_SAMPLES, WIRE_LEN) => {
                    let mut sample = self.read_nested()?;
                    samples.push(sample.read_sample()?);
                }
                (TREE_CHILDREN, WIRE_LEN) => {
                    let mut entry = self.read_nested()?;
                    let mut name = String::new();
                    let mut child_data = Vec::new();
                    while entry.has_more() {
                        let entry_tag = entry.read_tag()?;
                        match (field_number(entry_tag), wire_type(entry_tag)) {
                            (ENTRY_KEY, WIRE_LEN) => name = entry.read_string_field()?,
                            (ENTRY_VALUE, WIRE_LEN) => {
                                child_data.push(entry.read_nested()?);
                            }
                            _ => entry.skip(entry_tag)?,
                        }
                    }
                    let child = if child_data.is_empty() {
                        SampleTree::empty()
                    } else {
                        let bytes = Self::merge(&child_data)?;
                        let mut decoder = Decoder::new(&bytes, entry.nesting, entry.max_nesting);
                        decoder.read_tree()?
                    };
                    children.insert(normalize_name(&name), child);
                }
                _ => self.skip(tag)?,
            }
        }
        Ok(SampleTree::new(samples, children))
    }

    fn read_sample(&mut self) -> Result<Sample, DecodeError> {
        let mut time = None;
        let mut fields = ValueFields::default();
        while self.has_more() {
            let tag = self.read_tag()?;
            if (field_number(tag), wire_type(tag)) == (SAMPLE_TIME, WIRE_FIXED64) {
                time = Some(self.read_double()?);
            } else {
                fields.read(self, tag)?;
            }
        }
        let value = fields
            .value()?
            .ok_or_else(|| invalid("sample without value"))?;
        Ok(Sample {
            value,
            timestamp: optional_timestamp(time)?,
        })
    }

    fn read_value(&mut self) -> Result<Value, DecodeError> {
        let mut fields = ValueFields::default();
        while self.has_more() {
            let tag = self.read_tag()?;
            fields.read(self, tag)?;
        }
        fields
            .value()?
            .ok_or_else(|| invalid("value without content"))
    }

    fn read_value_content(&mut self, value_type: ValueType) -> Result<Value, DecodeError> {
        match value_type {
            ValueType::Null => {
                if self.has_more() {
                    Err(invalid("a null value has no content"))
                } else {
                    Ok(Value::Null)
                }
            }
            ValueType::Integer => Ok(Value::Integer(decode_zigzag(self.read_varint()?))),
            ValueType::Double => Ok(Value::Double(self.read_double()?)),
            ValueType::String => {
                let string = decode_utf8(self.take(self.remaining())?)?.to_owned();
                Ok(Value::String(string))
            }
            ValueType::Data => Ok(Value::Data(Bytes::copy_from_slice(
                self.take(self.remaining())?,
            ))),
            ValueType::Path => Ok(Value::Path(self.read_path()?)),
            ValueType::List => Ok(Value::List(self.read_list()?)),
            ValueType::Map => Ok(Value::Map(self.read_map()?)),
        }
    }

    fn read_path(&mut self) -> Result<Path, DecodeError> {
        let mut components = Vec::new();
        while self.has_more() {
            let tag = self.read_tag()?;
            if (field_number(tag), wire_type(tag)) == (PATH_COMPONENTS, WIRE_LEN) {
                components.push(self.read_string_field()?);
            } else {
                self.skip(tag)?;
            }
        }
        Ok(Path::new(components))
    }

    fn read_list(&mut self) -> Result<Vec<Value>, DecodeError> {
        self.enter_nested()?;
        let result = self.read_list_inner();
        self.leave_nested();
        result
    }

    fn read_list_inner(&mut self) -> Result<Vec<Value>, DecodeError> {
        let mut values = Vec::new();
        while self.has_more() {
            let tag = self.read_tag()?;
            if (field_number(tag), wire_type(tag)) == (LIST_VALUES, WIRE_LEN) {
                let mut value = self.read_nested()?;
                values.push(value.read_value()?);
            } else {
                self.skip(tag)?;
            }
        }
        Ok(values)
    }

    fn read_map(&mut self) -> Result<BTreeMap<String, Value>, DecodeError> {
        self.enter_nested()?;
        let result = self.read_map_inner();
        self.leave_nested();
        result
    }

    fn read_map_inner(&mut self) -> Result<BTreeMap<String, Value>, DecodeError> {
        let mut values = BTreeMap::new();
        while self.has_more() {
            let tag = self.read_tag()?;
            if (field_number(tag), wire_type(tag)) != (MAP_VALUES, WIRE_LEN) {
                self.skip(tag)?;
                continue;
            }
            let mut entry = self.read_nested()?;
            let mut key = String::new();
            let mut value_data = Vec::new();
            while entry.has_more() {
                let entry_tag = entry.read_tag()?;
                match (field_number(entry_tag), wire_type(entry_tag)) {
                    (ENTRY_KEY, WIRE_LEN) => key = entry.read_string_field()?,
                    (ENTRY_VALUE, WIRE_LEN) => value_data.push(entry.read_nested()?),
                    _ => entry.skip(entry_tag)?,
                }
            }
            if value_data.is_empty() {
                return Err(invalid("map entry without value"));
            }
            let bytes = Self::merge(&value_data)?;
            let mut decoder = Decoder::new(&bytes, entry.nesting, entry.max_nesting);
            values.insert(normalize_name(&key), decoder.read_value()?);
        }
        Ok(values)
    }

    fn merge(parts: &[Decoder<'a>]) -> Result<Vec<u8>, DecodeError> {
        let capacity = parts.iter().map(Decoder::remaining).sum();
        let mut output = Vec::with_capacity(capacity);
        for part in parts {
            part.check_fields()?;
            output.extend_from_slice(&part.data[part.position..part.end]);
        }
        Ok(output)
    }

    fn check_fields(&self) -> Result<(), DecodeError> {
        let mut reader = Decoder {
            data: self.data,
            position: self.position,
            end: self.end,
            nesting: self.nesting,
            max_nesting: self.max_nesting,
        };
        while reader.has_more() {
            let tag = reader.read_tag()?;
            reader.skip(tag)?;
        }
        Ok(())
    }

    fn expect_end(&self) -> Result<(), DecodeError> {
        if self.position == self.end {
            Ok(())
        } else {
            Err(DecodeError::TrailingBytes)
        }
    }

    fn has_more(&self) -> bool {
        self.position < self.end
    }

    fn remaining(&self) -> usize {
        self.end - self.position
    }

    fn read_tag(&mut self) -> Result<u64, DecodeError> {
        let tag = self.read_varint()?;
        let field = tag >> 3;
        if field == 0 || field > 0x1fff_ffff {
            return Err(invalid("invalid field tag"));
        }
        Ok(tag)
    }

    fn read_string_field(&mut self) -> Result<String, DecodeError> {
        let length = self.read_length()?;
        Ok(decode_utf8(self.take(length)?)?.to_owned())
    }

    fn read_bytes_field(&mut self) -> Result<Bytes, DecodeError> {
        let length = self.read_length()?;
        Ok(Bytes::copy_from_slice(self.take(length)?))
    }

    fn read_nested(&mut self) -> Result<Decoder<'a>, DecodeError> {
        let length = self.read_length()?;
        let start = self.position;
        self.skip_bytes(length)?;
        Ok(Decoder {
            data: self.data,
            position: start,
            end: start + length,
            nesting: self.nesting,
            max_nesting: self.max_nesting,
        })
    }

    fn read_length(&mut self) -> Result<usize, DecodeError> {
        let length = self.read_varint()?;
        if length > self.remaining() as u64 {
            return Err(invalid("length exceeds the remaining input"));
        }
        Ok(length as usize)
    }

    fn skip(&mut self, tag: u64) -> Result<(), DecodeError> {
        match wire_type(tag) {
            WIRE_VARINT => {
                self.read_varint()?;
                Ok(())
            }
            WIRE_FIXED64 => self.skip_bytes(8),
            WIRE_LEN => {
                let length = self.read_length()?;
                self.skip_bytes(length)
            }
            WIRE_START_GROUP => self.skip_group(field_number(tag)),
            WIRE_FIXED32 => self.skip_bytes(4),
            wire => Err(invalid(format!("unsupported wire type {wire}"))),
        }
    }

    fn skip_group(&mut self, field: u64) -> Result<(), DecodeError> {
        self.enter_nested()?;
        let result = self.skip_group_inner(field);
        self.leave_nested();
        result
    }

    fn skip_group_inner(&mut self, field: u64) -> Result<(), DecodeError> {
        loop {
            let tag = self.read_tag()?;
            if wire_type(tag) == WIRE_END_GROUP {
                let end_field = field_number(tag);
                if end_field != field {
                    return Err(invalid(format!(
                        "group of field {field} ends with field {end_field}"
                    )));
                }
                return Ok(());
            }
            self.skip(tag)?;
        }
    }

    fn skip_bytes(&mut self, count: usize) -> Result<(), DecodeError> {
        if count > self.remaining() {
            return Err(DecodeError::UnexpectedEof);
        }
        self.position += count;
        Ok(())
    }

    fn take(&mut self, count: usize) -> Result<&'a [u8], DecodeError> {
        let start = self.position;
        self.skip_bytes(count)?;
        Ok(&self.data[start..start + count])
    }

    fn read_double(&mut self) -> Result<f64, DecodeError> {
        let bytes: [u8; 8] = self
            .take(8)?
            .try_into()
            .map_err(|_| DecodeError::UnexpectedEof)?;
        Ok(f64::from_le_bytes(bytes))
    }

    fn read_varint(&mut self) -> Result<u64, DecodeError> {
        let mut value = 0u64;
        for index in 0..10 {
            if !self.has_more() {
                return Err(DecodeError::UnexpectedEof);
            }
            let byte = self.data[self.position];
            self.position += 1;
            value |= u64::from(byte & 0x7f) << (index * 7);
            if byte & 0x80 == 0 {
                return Ok(value);
            }
        }
        Err(invalid("varint too long"))
    }

    fn enter_nested(&self) -> Result<(), DecodeError> {
        let nesting = self.nesting.get() + 1;
        if nesting > self.max_nesting {
            return Err(DecodeError::NestingLimitExceeded);
        }
        self.nesting.set(nesting);
        Ok(())
    }

    fn leave_nested(&self) {
        self.nesting.set(self.nesting.get() - 1);
    }
}

#[derive(Default)]
struct ValueFields<'a> {
    member: u64,
    number: u64,
    floating: f64,
    string: Option<String>,
    bytes: Option<Bytes>,
    messages: Vec<Decoder<'a>>,
}

impl<'a> ValueFields<'a> {
    fn read(&mut self, decoder: &mut Decoder<'a>, tag: u64) -> Result<(), DecodeError> {
        let field = field_number(tag);
        let expected = match field {
            VALUE_INTEGER | VALUE_NULL => WIRE_VARINT,
            VALUE_DOUBLE => WIRE_FIXED64,
            VALUE_STRING | VALUE_DATA | VALUE_PATH | VALUE_LIST | VALUE_MAP => WIRE_LEN,
            _ => return decoder.skip(tag),
        };
        if wire_type(tag) != expected {
            return decoder.skip(tag);
        }
        if field != self.member && !self.messages.is_empty() {
            self.value()?;
            self.messages.clear();
        }
        match field {
            VALUE_INTEGER | VALUE_NULL => self.number = decoder.read_varint()?,
            VALUE_DOUBLE => self.floating = decoder.read_double()?,
            VALUE_STRING => self.string = Some(decoder.read_string_field()?),
            VALUE_DATA => self.bytes = Some(decoder.read_bytes_field()?),
            _ => self.messages.push(decoder.read_nested()?),
        }
        self.member = field;
        Ok(())
    }

    fn value(&self) -> Result<Option<Value>, DecodeError> {
        match self.member {
            VALUE_INTEGER => Ok(Some(Value::Integer(decode_zigzag(self.number)))),
            VALUE_DOUBLE => Ok(Some(Value::Double(self.floating))),
            VALUE_STRING => Ok(Some(Value::String(self.string.clone().unwrap_or_default()))),
            VALUE_DATA => Ok(Some(Value::Data(self.bytes.clone().unwrap_or_default()))),
            VALUE_PATH | VALUE_LIST | VALUE_MAP => {
                let bytes = Decoder::merge(&self.messages)?;
                let first = &self.messages[0];
                let mut decoder = Decoder::new(&bytes, first.nesting, first.max_nesting);
                let value = match self.member {
                    VALUE_PATH => Value::Path(decoder.read_path()?),
                    VALUE_LIST => Value::List(decoder.read_list()?),
                    VALUE_MAP => Value::Map(decoder.read_map()?),
                    _ => unreachable!(),
                };
                Ok(Some(value))
            }
            VALUE_NULL => {
                if self.number != 0 {
                    Err(invalid("invalid null value"))
                } else {
                    Ok(Some(Value::Null))
                }
            }
            _ => Ok(None),
        }
    }
}

fn field_number(tag: u64) -> u64 {
    tag >> 3
}

fn wire_type(tag: u64) -> u64 {
    tag & 7
}

fn decode_zigzag(value: u64) -> i64 {
    ((value >> 1) as i64) ^ -((value & 1) as i64)
}

fn message_type(raw: u64) -> Result<MessageType, DecodeError> {
    match raw {
        0 => Ok(MessageType::Data),
        1 => Ok(MessageType::Request),
        2 => Ok(MessageType::Deletion),
        3 => Ok(MessageType::SubscriptionInclusion),
        4 => Ok(MessageType::SubscriptionExclusion),
        5 => Ok(MessageType::SubscriptionDeletion),
        _ => Err(invalid(format!("unknown message type {raw}"))),
    }
}

fn optional_timestamp(seconds: Option<f64>) -> Result<Option<Timestamp>, DecodeError> {
    seconds
        .map(Timestamp::from_unix_seconds)
        .transpose()
        .map_err(Into::into)
}

fn decode_utf8(data: &[u8]) -> Result<&str, DecodeError> {
    std::str::from_utf8(data).map_err(|_| invalid("invalid UTF-8 string"))
}
