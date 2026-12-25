use bytes::{BufMut, Bytes, BytesMut};

use super::super::binary::EncodeError;
use crate::data::compare_timestamps;
use crate::messaging::{Message, MessageType};
use crate::{Path, Sample, SampleTree, Timestamp, Value};

const WIRE_VARINT: u64 = 0;
const WIRE_FIXED64: u64 = 1;
const WIRE_LEN: u64 = 2;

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

pub(super) fn encode_message(message: &Message, max_nesting: usize) -> Result<Bytes, EncodeError> {
    let mut writer = Writer::new(max_nesting);
    writer.write_message(message)?;
    Ok(writer.output.freeze())
}

pub(super) fn encode_tagged_value(value: &Value, max_nesting: usize) -> Result<Bytes, EncodeError> {
    let mut writer = Writer::new(max_nesting);
    writer.write_value_field(value, 0)?;
    Ok(writer.output.freeze())
}

pub(super) fn encode_value_content(
    value: &Value,
    max_nesting: usize,
) -> Result<Bytes, EncodeError> {
    let mut writer = Writer::new(max_nesting);
    writer.write_value_content(value, 0)?;
    Ok(writer.output.freeze())
}

struct Writer {
    output: BytesMut,
    max_nesting: usize,
}

impl Writer {
    fn new(max_nesting: usize) -> Self {
        Self {
            output: BytesMut::new(),
            max_nesting,
        }
    }

    fn ensure_nesting(&self, depth: usize) -> Result<(), EncodeError> {
        if depth >= self.max_nesting {
            Err(EncodeError::NestingLimitExceeded)
        } else {
            Ok(())
        }
    }

    fn write_message(&mut self, message: &Message) -> Result<(), EncodeError> {
        if message.message_type != MessageType::Data {
            self.write_tag(MSG_TYPE, WIRE_VARINT);
            self.write_varint(message.message_type as u64);
        }
        for component in message.path.iter() {
            self.write_string_field(MSG_PATH, component)?;
        }
        if let Some(time) = message.time {
            self.write_timestamp_field(MSG_START_TIME, time);
        }
        if let Some(end) = message.end {
            self.write_timestamp_field(MSG_END_TIME, end);
        }
        if let Some(count) = message.count {
            self.write_tag(MSG_COUNT, WIRE_VARINT);
            self.write_varint(count);
        }
        if let Some(depth) = message.depth {
            self.write_tag(MSG_DEPTH, WIRE_VARINT);
            self.write_varint(depth);
        }
        if let Some(id) = message.id {
            self.write_tag(MSG_ID, WIRE_VARINT);
            self.write_varint(id as u64);
        }
        if message.message_type == MessageType::Data
            && (!message.data.samples.is_empty() || !message.data.children.is_empty())
        {
            let mut tree = Writer::new(self.max_nesting);
            tree.write_tree(&message.data, 0)?;
            self.write_bytes_field(MSG_DATA, &tree.output)?;
        }
        Ok(())
    }

    fn write_tree(&mut self, tree: &SampleTree, depth: usize) -> Result<(), EncodeError> {
        self.ensure_nesting(depth)?;
        let mut samples = tree.samples.iter().collect::<Vec<_>>();
        samples.sort_by(|left, right| compare_timestamps(left.timestamp, right.timestamp));
        for sample in samples {
            let mut writer = Writer::new(self.max_nesting);
            writer.write_sample(sample, depth)?;
            self.write_bytes_field(TREE_SAMPLES, &writer.output)?;
        }
        for (name, child) in &tree.children {
            let mut entry = Writer::new(self.max_nesting);
            entry.write_string_field(ENTRY_KEY, name)?;
            let mut writer = Writer::new(self.max_nesting);
            writer.write_tree(child, depth + 1)?;
            entry.write_bytes_field(ENTRY_VALUE, &writer.output)?;
            self.write_bytes_field(TREE_CHILDREN, &entry.output)?;
        }
        Ok(())
    }

    fn write_sample(&mut self, sample: &Sample, depth: usize) -> Result<(), EncodeError> {
        if let Some(timestamp) = sample.timestamp {
            self.write_timestamp_field(SAMPLE_TIME, timestamp);
        }
        self.write_value_field(&sample.value, depth + 1)
    }

    fn write_value_field(&mut self, value: &Value, depth: usize) -> Result<(), EncodeError> {
        match value {
            Value::Null => {
                self.write_tag(VALUE_NULL, WIRE_VARINT);
                self.write_varint(0);
            }
            Value::Integer(value) => {
                self.write_tag(VALUE_INTEGER, WIRE_VARINT);
                self.write_integer(*value);
            }
            Value::Double(value) => {
                self.write_tag(VALUE_DOUBLE, WIRE_FIXED64);
                self.write_double(*value);
            }
            Value::String(value) => self.write_string_field(VALUE_STRING, value)?,
            Value::Data(value) => self.write_bytes_field(VALUE_DATA, value)?,
            Value::Path(value) => {
                let mut writer = Writer::new(self.max_nesting);
                writer.write_path(value)?;
                self.write_bytes_field(VALUE_PATH, &writer.output)?;
            }
            Value::List(values) => {
                let mut writer = Writer::new(self.max_nesting);
                writer.write_list(values, depth)?;
                self.write_bytes_field(VALUE_LIST, &writer.output)?;
            }
            Value::Map(values) => {
                let mut writer = Writer::new(self.max_nesting);
                writer.write_map(values, depth)?;
                self.write_bytes_field(VALUE_MAP, &writer.output)?;
            }
        }
        Ok(())
    }

    fn write_value_content(&mut self, value: &Value, depth: usize) -> Result<(), EncodeError> {
        match value {
            Value::Null => {}
            Value::Integer(value) => self.write_integer(*value),
            Value::Double(value) => self.write_double(*value),
            Value::String(value) => self.output.extend_from_slice(value.as_bytes()),
            Value::Data(value) => self.output.extend_from_slice(value),
            Value::Path(value) => self.write_path(value)?,
            Value::List(values) => self.write_list(values, depth)?,
            Value::Map(values) => self.write_map(values, depth)?,
        }
        Ok(())
    }

    fn write_path(&mut self, path: &Path) -> Result<(), EncodeError> {
        for component in path.iter() {
            self.write_string_field(PATH_COMPONENTS, component)?;
        }
        Ok(())
    }

    fn write_list(&mut self, values: &[Value], depth: usize) -> Result<(), EncodeError> {
        self.ensure_nesting(depth)?;
        for value in values {
            let mut writer = Writer::new(self.max_nesting);
            writer.write_value_field(value, depth + 1)?;
            self.write_bytes_field(LIST_VALUES, &writer.output)?;
        }
        Ok(())
    }

    fn write_map(
        &mut self,
        values: &std::collections::BTreeMap<String, Value>,
        depth: usize,
    ) -> Result<(), EncodeError> {
        self.ensure_nesting(depth)?;
        for (key, value) in values {
            let mut entry = Writer::new(self.max_nesting);
            entry.write_string_field(ENTRY_KEY, key)?;
            let mut writer = Writer::new(self.max_nesting);
            writer.write_value_field(value, depth + 1)?;
            entry.write_bytes_field(ENTRY_VALUE, &writer.output)?;
            self.write_bytes_field(MAP_VALUES, &entry.output)?;
        }
        Ok(())
    }

    fn write_timestamp_field(&mut self, field: u64, timestamp: Timestamp) {
        self.write_tag(field, WIRE_FIXED64);
        self.write_double(timestamp.as_unix_seconds());
    }

    fn write_string_field(&mut self, field: u64, value: &str) -> Result<(), EncodeError> {
        self.write_bytes_field(field, value.as_bytes())
    }

    fn write_bytes_field(&mut self, field: u64, value: &[u8]) -> Result<(), EncodeError> {
        self.write_tag(field, WIRE_LEN);
        self.write_length(value.len())?;
        self.output.extend_from_slice(value);
        Ok(())
    }

    fn write_tag(&mut self, field: u64, wire_type: u64) {
        self.write_varint((field << 3) | wire_type);
    }

    fn write_double(&mut self, value: f64) {
        self.output.extend_from_slice(&value.to_le_bytes());
    }

    fn write_integer(&mut self, value: i64) {
        let zigzag = ((value as u64) << 1) ^ ((value >> 63) as u64);
        self.write_varint(zigzag);
    }

    fn write_length(&mut self, length: usize) -> Result<(), EncodeError> {
        let length = u64::try_from(length).map_err(|_| EncodeError::LengthOverflow)?;
        self.write_varint(length);
        Ok(())
    }

    fn write_varint(&mut self, mut value: u64) {
        while value >= 0x80 {
            self.output.put_u8(((value & 0x7f) as u8) | 0x80);
            value >>= 7;
        }
        self.output.put_u8(value as u8);
    }
}
