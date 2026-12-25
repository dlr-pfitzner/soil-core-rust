use std::collections::BTreeMap;
use std::fmt::Write as _;

use bytes::Bytes;
use serde::Deserialize;
use serde::de::{self, MapAccess, Visitor};
use serde_json::value::RawValue;

use super::ValueEncoding;
use super::binary::{DecodeError, EncodeError, MessageEncoding};
use crate::data::normalize_name;
use crate::messaging::{Message, MessageType};
use crate::{Path, Sample, SampleTree, Timestamp, Value, ValueType};

#[cfg(test)]
mod compact_tests;
#[cfg(test)]
mod tests;

const MAX_NESTING: usize = 128;
const BASE64_ALPHABET: &[u8; 64] =
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

#[derive(Clone, Debug)]
enum JsonValue {
    Null,
    Bool(bool),
    Number(String),
    String(String),
    Array(Vec<JsonValue>),
    Object(Vec<(String, JsonValue)>),
}

struct OrderedObject(Vec<(String, Box<RawValue>)>);

struct ObjectVisitor;

impl<'de> Visitor<'de> for ObjectVisitor {
    type Value = OrderedObject;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a JSON object")
    }

    fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
    where
        A: MapAccess<'de>,
    {
        let mut entries = Vec::new();
        while let Some(key) = map.next_key::<String>()? {
            entries.push((key, map.next_value()?));
        }
        Ok(OrderedObject(entries))
    }
}

impl<'de> Deserialize<'de> for OrderedObject {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        deserializer.deserialize_map(ObjectVisitor)
    }
}

impl<'de> Deserialize<'de> for JsonValue {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let raw = Box::<RawValue>::deserialize(deserializer)?;
        parse_raw(raw.get(), 0).map_err(de::Error::custom)
    }
}

fn parse_raw(raw: &str, depth: usize) -> Result<JsonValue, DecodeError> {
    if depth > MAX_NESTING {
        return Err(DecodeError::NestingLimitExceeded);
    }
    match raw {
        "null" => return Ok(JsonValue::Null),
        "true" => return Ok(JsonValue::Bool(true)),
        "false" => return Ok(JsonValue::Bool(false)),
        _ => {}
    }
    match raw.as_bytes().first() {
        Some(b'"') => serde_json::from_str(raw)
            .map(JsonValue::String)
            .map_err(|error| invalid_json(error.to_string())),
        Some(b'[') => {
            let values: Vec<Box<RawValue>> =
                serde_json::from_str(raw).map_err(|error| invalid_json(error.to_string()))?;
            values
                .iter()
                .map(|value| parse_raw(value.get(), depth + 1))
                .collect::<Result<Vec<_>, _>>()
                .map(JsonValue::Array)
        }
        Some(b'{') => {
            let OrderedObject(entries) =
                serde_json::from_str(raw).map_err(|error| invalid_json(error.to_string()))?;
            entries
                .into_iter()
                .map(|(key, value)| Ok((key, parse_raw(value.get(), depth + 1)?)))
                .collect::<Result<Vec<_>, DecodeError>>()
                .map(JsonValue::Object)
        }
        Some(b'-' | b'0'..=b'9') => Ok(JsonValue::Number(raw.to_owned())),
        _ => Err(invalid_json("expected a JSON value")),
    }
}

#[derive(Clone, Copy)]
struct JsonKeys {
    message: &'static str,
    value_type: &'static str,
    path: &'static str,
    count: &'static str,
    depth: &'static str,
    time: &'static str,
    end: &'static str,
    id: &'static str,
    samples: &'static str,
    children: &'static str,
    value: &'static str,
}

#[derive(Clone, Copy)]
struct JsonFormat {
    keys: &'static JsonKeys,
    numeric_types: bool,
}

static STANDARD_KEYS: JsonKeys = JsonKeys {
    message: "message",
    value_type: "type",
    path: "path",
    count: "count",
    depth: "depth",
    time: "time",
    end: "end",
    id: "id",
    samples: "samples",
    children: "children",
    value: "value",
};

static COMPACT_KEYS: JsonKeys = JsonKeys {
    message: "m",
    value_type: "h",
    path: "p",
    count: "c",
    depth: "d",
    time: "t",
    end: "e",
    id: "i",
    samples: "s",
    children: "n",
    value: "v",
};

const STANDARD: JsonFormat = JsonFormat {
    keys: &STANDARD_KEYS,
    numeric_types: false,
};
const COMPACT: JsonFormat = JsonFormat {
    keys: &COMPACT_KEYS,
    numeric_types: true,
};

#[derive(Clone, Copy, Debug, Default)]
pub struct JsonEncoding;

#[derive(Clone, Copy, Debug, Default)]
pub struct CompactJsonEncoding;

impl JsonEncoding {
    pub fn new() -> Self {
        Self
    }

    pub fn encode_value(&self, value: &Value) -> Result<Bytes, EncodeError> {
        encode_tagged_bytes(STANDARD, value)
    }

    pub fn decode_value(&self, data: Bytes) -> Result<Value, DecodeError> {
        decode_tagged_bytes(STANDARD, data)
    }

    pub fn encode_value_content(&self, value: &Value) -> Result<Bytes, EncodeError> {
        encode_content_bytes(STANDARD, value)
    }

    pub fn decode_value_content(
        &self,
        data: Bytes,
        value_type: ValueType,
    ) -> Result<Value, DecodeError> {
        decode_content_bytes(STANDARD, data, value_type)
    }
}

impl CompactJsonEncoding {
    pub fn new() -> Self {
        Self
    }

    pub fn encode_value(&self, value: &Value) -> Result<Bytes, EncodeError> {
        encode_tagged_bytes(COMPACT, value)
    }

    pub fn decode_value(&self, data: Bytes) -> Result<Value, DecodeError> {
        decode_tagged_bytes(COMPACT, data)
    }

    pub fn encode_value_content(&self, value: &Value) -> Result<Bytes, EncodeError> {
        encode_content_bytes(COMPACT, value)
    }

    pub fn decode_value_content(
        &self,
        data: Bytes,
        value_type: ValueType,
    ) -> Result<Value, DecodeError> {
        decode_content_bytes(COMPACT, data, value_type)
    }
}

impl MessageEncoding for JsonEncoding {
    fn encode(&self, message: &Message) -> Result<Bytes, EncodeError> {
        encode_message_bytes(STANDARD, message)
    }

    fn decode(&self, data: Bytes) -> Result<Message, DecodeError> {
        decode_message_bytes(STANDARD, data)
    }
}

impl MessageEncoding for CompactJsonEncoding {
    fn encode(&self, message: &Message) -> Result<Bytes, EncodeError> {
        encode_message_bytes(COMPACT, message)
    }

    fn decode(&self, data: Bytes) -> Result<Message, DecodeError> {
        decode_message_bytes(COMPACT, data)
    }
}

impl ValueEncoding for JsonEncoding {
    fn encode_value(&self, value: &Value) -> Result<Bytes, EncodeError> {
        JsonEncoding::encode_value(self, value)
    }

    fn decode_value(&self, data: Bytes) -> Result<Value, DecodeError> {
        JsonEncoding::decode_value(self, data)
    }

    fn encode_value_content(&self, value: &Value) -> Result<Bytes, EncodeError> {
        JsonEncoding::encode_value_content(self, value)
    }

    fn decode_value_content(
        &self,
        data: Bytes,
        value_type: ValueType,
    ) -> Result<Value, DecodeError> {
        JsonEncoding::decode_value_content(self, data, value_type)
    }
}

impl ValueEncoding for CompactJsonEncoding {
    fn encode_value(&self, value: &Value) -> Result<Bytes, EncodeError> {
        CompactJsonEncoding::encode_value(self, value)
    }

    fn decode_value(&self, data: Bytes) -> Result<Value, DecodeError> {
        CompactJsonEncoding::decode_value(self, data)
    }

    fn encode_value_content(&self, value: &Value) -> Result<Bytes, EncodeError> {
        CompactJsonEncoding::encode_value_content(self, value)
    }

    fn decode_value_content(
        &self,
        data: Bytes,
        value_type: ValueType,
    ) -> Result<Value, DecodeError> {
        CompactJsonEncoding::decode_value_content(self, data, value_type)
    }
}

fn encode_tagged_bytes(format: JsonFormat, value: &Value) -> Result<Bytes, EncodeError> {
    let content = encode_content(value, 0, format)?;
    write_json(&JsonValue::Array(vec![
        encode_value_type_tag(format, value.value_type()),
        content,
    ]))
}

fn decode_tagged_bytes(format: JsonFormat, data: Bytes) -> Result<Value, DecodeError> {
    let raw = parse_json(&data)?;
    let JsonValue::Array(elements) = &raw else {
        return Err(invalid_json("a tagged value must be an array"));
    };
    if elements.len() != 2 {
        return Err(invalid_json("a tagged value must contain type and value"));
    }
    decode_tagged(&elements[0], &elements[1], format)
}

fn encode_content_bytes(format: JsonFormat, value: &Value) -> Result<Bytes, EncodeError> {
    write_json(&encode_content(value, 0, format)?)
}

fn decode_content_bytes(
    format: JsonFormat,
    data: Bytes,
    value_type: ValueType,
) -> Result<Value, DecodeError> {
    let raw = parse_json(&data)?;
    decode_content(Some(&raw), value_type, format)
}

fn encode_message_bytes(format: JsonFormat, message: &Message) -> Result<Bytes, EncodeError> {
    write_json(&encode_message(message, format)?)
}

fn decode_message_bytes(format: JsonFormat, data: Bytes) -> Result<Message, DecodeError> {
    decode_message(&parse_json(&data)?, format)
}

fn invalid_json(message: impl Into<String>) -> DecodeError {
    DecodeError::InvalidJson(message.into())
}

fn parse_json(data: &[u8]) -> Result<JsonValue, DecodeError> {
    let data = data.strip_prefix(&[0xef, 0xbb, 0xbf]).unwrap_or(data);
    let mut deserializer = serde_json::Deserializer::from_slice(data);
    let value = JsonValue::deserialize(&mut deserializer)
        .map_err(|error| invalid_json(error.to_string()))?;
    deserializer
        .end()
        .map_err(|error| invalid_json(error.to_string()))?;
    ensure_decode_nesting(&value, 0)?;
    Ok(value)
}

fn ensure_decode_nesting(value: &JsonValue, depth: usize) -> Result<(), DecodeError> {
    if depth > MAX_NESTING {
        return Err(DecodeError::NestingLimitExceeded);
    }
    match value {
        JsonValue::Array(values) => {
            for value in values {
                ensure_decode_nesting(value, depth + 1)?;
            }
        }
        JsonValue::Object(entries) => {
            for (_, value) in entries {
                ensure_decode_nesting(value, depth + 1)?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn ensure_encode_depth(depth: usize) -> Result<(), EncodeError> {
    if depth > MAX_NESTING {
        Err(EncodeError::NestingLimitExceeded)
    } else {
        Ok(())
    }
}

fn ensure_encode_nesting(value: &JsonValue, depth: usize) -> Result<(), EncodeError> {
    if depth > MAX_NESTING {
        return Err(EncodeError::NestingLimitExceeded);
    }
    match value {
        JsonValue::Array(values) => {
            for value in values {
                ensure_encode_nesting(value, depth + 1)?;
            }
        }
        JsonValue::Object(entries) => {
            for (_, value) in entries {
                ensure_encode_nesting(value, depth + 1)?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn field<'a>(object: &'a [(String, JsonValue)], key: &str) -> Option<&'a JsonValue> {
    object
        .iter()
        .rev()
        .find(|(name, _)| name == key)
        .map(|(_, value)| value)
}

fn non_null_field<'a>(object: &'a [(String, JsonValue)], key: &str) -> Option<&'a JsonValue> {
    field(object, key).filter(|value| !matches!(value, JsonValue::Null))
}

fn has_field(object: &[(String, JsonValue)], key: &str) -> bool {
    field(object, key).is_some()
}

fn put(object: &mut Vec<(String, JsonValue)>, key: &str, value: JsonValue) {
    if let Some((_, current)) = object.iter_mut().find(|(name, _)| name == key) {
        *current = value;
    } else {
        object.push((key.to_owned(), value));
    }
}

fn as_object(value: &JsonValue) -> Result<&[(String, JsonValue)], DecodeError> {
    let JsonValue::Object(object) = value else {
        return Err(invalid_json("expected a JSON object"));
    };
    Ok(object)
}

fn as_array(value: &JsonValue) -> Result<&[JsonValue], DecodeError> {
    let JsonValue::Array(array) = value else {
        return Err(invalid_json("expected a JSON array"));
    };
    Ok(array)
}

fn message_type_name(message_type: MessageType) -> &'static str {
    match message_type {
        MessageType::Data => "data",
        MessageType::Request => "read",
        MessageType::Deletion => "delete",
        MessageType::SubscriptionInclusion => "include",
        MessageType::SubscriptionExclusion => "exclude",
        MessageType::SubscriptionDeletion => "clear",
    }
}

fn value_type_name(value_type: ValueType) -> &'static str {
    match value_type {
        ValueType::Null => "null",
        ValueType::Integer => "integer",
        ValueType::Double => "double",
        ValueType::String => "string",
        ValueType::Data => "data",
        ValueType::Path => "path",
        ValueType::List => "list",
        ValueType::Map => "map",
    }
}

fn encode_message_type_tag(format: JsonFormat, message_type: MessageType) -> JsonValue {
    if format.numeric_types {
        JsonValue::Number((message_type as u8).to_string())
    } else {
        JsonValue::String(message_type_name(message_type).to_owned())
    }
}

fn encode_value_type_tag(format: JsonFormat, value_type: ValueType) -> JsonValue {
    if format.numeric_types {
        JsonValue::Number((value_type as u8).to_string())
    } else {
        JsonValue::String(value_type_name(value_type).to_owned())
    }
}

fn numeric_tag(value: &JsonValue, maximum: u8, kind: &str) -> Result<u8, DecodeError> {
    let JsonValue::Number(number) = value else {
        return Err(invalid_json(format!("{kind} type must be an integer")));
    };
    let normalized = if number == "-0" { "0" } else { number };
    if normalized.len() == 1 {
        let digit = normalized.as_bytes()[0];
        if digit.is_ascii_digit() && digit - b'0' <= maximum {
            return Ok(digit - b'0');
        }
    }
    Err(invalid_json(format!("unknown {kind} type {number:?}")))
}

fn decode_value_type(format: JsonFormat, value: &JsonValue) -> Result<ValueType, DecodeError> {
    if format.numeric_types {
        return match numeric_tag(value, 7, "value")? {
            0 => Ok(ValueType::Null),
            1 => Ok(ValueType::Integer),
            2 => Ok(ValueType::Double),
            3 => Ok(ValueType::String),
            4 => Ok(ValueType::Data),
            5 => Ok(ValueType::Path),
            6 => Ok(ValueType::List),
            7 => Ok(ValueType::Map),
            _ => Err(invalid_json("unknown value type")),
        };
    }
    let JsonValue::String(name) = value else {
        return Err(invalid_json("value type must be a string"));
    };
    match name.as_str() {
        "null" => Ok(ValueType::Null),
        "integer" => Ok(ValueType::Integer),
        "double" => Ok(ValueType::Double),
        "string" => Ok(ValueType::String),
        "data" => Ok(ValueType::Data),
        "path" => Ok(ValueType::Path),
        "list" => Ok(ValueType::List),
        "map" => Ok(ValueType::Map),
        _ => Err(invalid_json(format!("unknown value type {name:?}"))),
    }
}

fn number_text(value: &JsonValue) -> Result<&str, DecodeError> {
    let JsonValue::Number(number) = value else {
        return Err(invalid_json("expected a JSON number"));
    };
    Ok(number)
}

fn number_to_f64(value: &JsonValue) -> Result<f64, DecodeError> {
    number_text(value)?
        .parse::<f64>()
        .map_err(|_| invalid_json("invalid JSON number"))
}

fn integer_text(number: &str) -> bool {
    !number
        .bytes()
        .any(|byte| matches!(byte, b'.' | b'e' | b'E'))
}

fn parse_digits(digits: &str, limit: u128) -> Result<Option<u128>, DecodeError> {
    let mut value = 0u128;
    for byte in digits.bytes() {
        if !byte.is_ascii_digit() {
            return Err(invalid_json("invalid integer"));
        }
        let digit = u128::from(byte - b'0');
        if value > limit / 10 || (value == limit / 10 && digit > limit % 10) {
            return Ok(None);
        }
        value = value * 10 + digit;
    }
    Ok(Some(value))
}

fn parse_i64_text(number: &str) -> Result<i64, DecodeError> {
    let (negative, digits) = number
        .strip_prefix('-')
        .map_or((false, number), |digits| (true, digits));
    let limit = if negative {
        i64::MAX as u128 + 1
    } else {
        i64::MAX as u128
    };
    let Some(value) = parse_digits(digits, limit)? else {
        return Ok(if negative { i64::MIN } else { i64::MAX });
    };
    if negative {
        if value == i64::MAX as u128 + 1 {
            Ok(i64::MIN)
        } else {
            Ok(-(value as i64))
        }
    } else {
        Ok(value as i64)
    }
}

fn integer_from_f64(value: f64) -> Result<i64, DecodeError> {
    if value.is_finite() && value.fract() != 0.0 {
        return Err(invalid_json("number is not an integer"));
    }
    if value <= i64::MIN as f64 {
        Ok(i64::MIN)
    } else if value >= i64::MAX as f64 {
        Ok(i64::MAX)
    } else {
        Ok(value as i64)
    }
}

fn number_to_i64(value: &JsonValue) -> Result<i64, DecodeError> {
    let number = number_text(value)?;
    if integer_text(number) {
        parse_i64_text(number)
    } else {
        integer_from_f64(number_to_f64(value)?)
    }
}

fn number_to_u64(value: &JsonValue) -> Result<u64, DecodeError> {
    let number = number_text(value)?;
    if integer_text(number) {
        if number.starts_with('-') {
            return Ok(0);
        }
        return Ok(match parse_digits(number, u64::MAX as u128)? {
            Some(value) => value as u64,
            None => u64::MAX,
        });
    }
    let value = number_to_f64(value)?;
    if value.is_finite() && value.fract() != 0.0 {
        return Err(invalid_json("number is not an integer"));
    }
    if value <= 0.0 {
        Ok(0)
    } else if value >= u64::MAX as f64 {
        Ok(u64::MAX)
    } else {
        Ok(value as u64)
    }
}

fn decode_optional_i64(
    object: &[(String, JsonValue)],
    key: &str,
) -> Result<Option<i64>, DecodeError> {
    non_null_field(object, key).map(number_to_i64).transpose()
}

fn decode_optional_u64(
    object: &[(String, JsonValue)],
    key: &str,
) -> Result<Option<u64>, DecodeError> {
    non_null_field(object, key).map(number_to_u64).transpose()
}

fn decode_timestamp(value: &JsonValue) -> Result<Timestamp, DecodeError> {
    let seconds = number_to_f64(value)?;
    if seconds == f64::INFINITY {
        return Ok(Timestamp::from_unix_micros(Timestamp::MAX_UNIX_MICROS));
    }
    if seconds == f64::NEG_INFINITY {
        return Ok(Timestamp::from_unix_micros(Timestamp::MIN_UNIX_MICROS));
    }
    Timestamp::from_unix_seconds(seconds).map_err(|error| invalid_json(error.to_string()))
}

fn decode_optional_timestamp(
    object: &[(String, JsonValue)],
    key: &str,
) -> Result<Option<Timestamp>, DecodeError> {
    non_null_field(object, key)
        .map(decode_timestamp)
        .transpose()
}

fn decode_path(value: &JsonValue) -> Result<Path, DecodeError> {
    match value {
        JsonValue::String(component) => Ok(Path::new([component])),
        JsonValue::Array(components) => {
            let mut path = Vec::with_capacity(components.len());
            for component in components {
                let JsonValue::String(component) = component else {
                    return Err(invalid_json("path components must be strings"));
                };
                path.push(component.clone());
            }
            Ok(Path::new(path))
        }
        _ => Err(invalid_json("path must be a string or an array")),
    }
}

fn decode_optional_path(
    object: &[(String, JsonValue)],
    format: JsonFormat,
) -> Result<Path, DecodeError> {
    non_null_field(object, format.keys.path).map_or_else(|| Ok(Path::empty()), decode_path)
}

fn decode_message_type(
    format: JsonFormat,
    object: &[(String, JsonValue)],
) -> Result<MessageType, DecodeError> {
    let Some(value) = non_null_field(object, format.keys.message) else {
        return Ok(MessageType::Data);
    };
    if format.numeric_types {
        return match numeric_tag(value, 5, "message")? {
            0 => Ok(MessageType::Data),
            1 => Ok(MessageType::Request),
            2 => Ok(MessageType::Deletion),
            3 => Ok(MessageType::SubscriptionInclusion),
            4 => Ok(MessageType::SubscriptionExclusion),
            5 => Ok(MessageType::SubscriptionDeletion),
            _ => Err(invalid_json("unknown message type")),
        };
    }
    let JsonValue::String(name) = value else {
        return Err(invalid_json("message type must be a string"));
    };
    match name.as_str() {
        "data" => Ok(MessageType::Data),
        "read" => Ok(MessageType::Request),
        "delete" => Ok(MessageType::Deletion),
        "include" => Ok(MessageType::SubscriptionInclusion),
        "exclude" => Ok(MessageType::SubscriptionExclusion),
        "clear" => Ok(MessageType::SubscriptionDeletion),
        _ => Err(invalid_json(format!("unknown message type {name:?}"))),
    }
}

fn has_sample(object: &[(String, JsonValue)], format: JsonFormat) -> bool {
    has_field(object, format.keys.value) || has_field(object, format.keys.value_type)
}

fn decode_message(value: &JsonValue, format: JsonFormat) -> Result<Message, DecodeError> {
    let object = as_object(value)?;
    let message_type = decode_message_type(format, object)?;
    let path = decode_optional_path(object, format)?;
    let count = decode_optional_u64(object, format.keys.count)?;
    let depth = decode_optional_u64(object, format.keys.depth)?;
    let id = decode_optional_i64(object, format.keys.id)?;
    let end = decode_optional_timestamp(object, format.keys.end)?;
    let data = if message_type == MessageType::Data {
        decode_tree(object, format)?
    } else {
        SampleTree::empty()
    };
    let time = if message_type == MessageType::Data && has_sample(object, format) {
        None
    } else {
        decode_optional_timestamp(object, format.keys.time)?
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

fn decode_tree(
    object: &[(String, JsonValue)],
    format: JsonFormat,
) -> Result<SampleTree, DecodeError> {
    let mut samples = Vec::new();
    if let Some(raw) = non_null_field(object, format.keys.samples) {
        for element in as_array(raw)? {
            let sample = as_object(element)?;
            if has_sample(sample, format) {
                samples.push(decode_sample(sample, format)?);
            }
        }
    }
    if has_sample(object, format) {
        samples.insert(0, decode_sample(object, format)?);
    }
    let mut children = BTreeMap::new();
    if let Some(raw) = non_null_field(object, format.keys.children) {
        for (name, value) in as_object(raw)? {
            children.insert(
                normalize_name(name),
                decode_tree(as_object(value)?, format)?,
            );
        }
    }
    let mut tree = SampleTree::new(samples, children);
    tree.canonicalize();
    Ok(tree)
}

fn decode_sample(
    object: &[(String, JsonValue)],
    format: JsonFormat,
) -> Result<Sample, DecodeError> {
    Ok(Sample::new(
        decode_value_from_container(object, format)?,
        decode_optional_timestamp(object, format.keys.time)?,
    ))
}

fn decode_value_from_container(
    object: &[(String, JsonValue)],
    format: JsonFormat,
) -> Result<Value, DecodeError> {
    if has_field(object, format.keys.value_type) {
        let value_type = decode_value_type(
            format,
            field(object, format.keys.value_type)
                .ok_or_else(|| invalid_json("missing value type"))?,
        )?;
        return decode_content(field(object, format.keys.value), value_type, format);
    }
    match field(object, format.keys.value) {
        None | Some(JsonValue::Null) => Ok(Value::Null),
        Some(JsonValue::Bool(value)) => Ok(Value::Integer(i64::from(*value))),
        Some(value @ JsonValue::Number(_)) => Ok(Value::Double(number_to_f64(value)?)),
        Some(JsonValue::String(value)) => Ok(Value::String(value.clone())),
        Some(value @ JsonValue::Array(_)) => Ok(Value::Path(decode_path(value)?)),
        Some(JsonValue::Object(_)) => Err(invalid_json("JSON objects are not SOIL values")),
    }
}

fn decode_tagged(
    raw_type: &JsonValue,
    raw_value: &JsonValue,
    format: JsonFormat,
) -> Result<Value, DecodeError> {
    decode_content(
        Some(raw_value),
        decode_value_type(format, raw_type)?,
        format,
    )
}

fn decode_content(
    raw: Option<&JsonValue>,
    value_type: ValueType,
    format: JsonFormat,
) -> Result<Value, DecodeError> {
    match value_type {
        ValueType::Null => match raw {
            None | Some(JsonValue::Null) => Ok(Value::Null),
            _ => Err(invalid_json("null type requires a null value")),
        },
        ValueType::Integer => match raw {
            Some(JsonValue::Bool(value)) => Ok(Value::Integer(i64::from(*value))),
            Some(value @ JsonValue::Number(_)) => Ok(Value::Integer(number_to_i64(value)?)),
            _ => Err(invalid_json("integer type requires a number or boolean")),
        },
        ValueType::Double => match raw {
            Some(JsonValue::String(value)) if value == "nan" => Ok(Value::Double(f64::NAN)),
            Some(JsonValue::String(value)) if value == "inf" => Ok(Value::Double(f64::INFINITY)),
            Some(JsonValue::String(value)) if value == "-inf" => {
                Ok(Value::Double(f64::NEG_INFINITY))
            }
            Some(value @ JsonValue::Number(_)) => Ok(Value::Double(number_to_f64(value)?)),
            _ => Err(invalid_json("double type requires a number")),
        },
        ValueType::String => match raw {
            Some(JsonValue::String(value)) => Ok(Value::String(value.clone())),
            _ => Err(invalid_json("string type requires a string")),
        },
        ValueType::Data => match raw {
            Some(JsonValue::String(value)) => Ok(Value::Data(decode_base64(value)?)),
            _ => Err(invalid_json("data type requires base64 text")),
        },
        ValueType::Path => match raw {
            Some(value) => Ok(Value::Path(decode_path(value)?)),
            None => Err(invalid_json("path type requires a value")),
        },
        ValueType::List => {
            let Some(JsonValue::Array(items)) = raw else {
                return Err(invalid_json("list type requires an array"));
            };
            if items.len() % 2 != 0 {
                return Err(invalid_json("list requires type/value pairs"));
            }
            let mut values = Vec::with_capacity(items.len() / 2);
            for pair in items.chunks_exact(2) {
                values.push(decode_tagged(&pair[0], &pair[1], format)?);
            }
            Ok(Value::List(values))
        }
        ValueType::Map => {
            let Some(JsonValue::Array(items)) = raw else {
                return Err(invalid_json("map type requires an array"));
            };
            if items.len() % 3 != 0 {
                return Err(invalid_json("map requires key/type/value triples"));
            }
            let mut entries = Vec::with_capacity(items.len() / 3);
            for triple in items.chunks_exact(3) {
                let JsonValue::String(key) = &triple[0] else {
                    return Err(invalid_json("map keys must be strings"));
                };
                entries.push((key.clone(), decode_tagged(&triple[1], &triple[2], format)?));
            }
            Ok(Value::map(entries))
        }
    }
}

fn encode_content(
    value: &Value,
    depth: usize,
    format: JsonFormat,
) -> Result<JsonValue, EncodeError> {
    match value {
        Value::Null => Ok(JsonValue::Null),
        Value::Integer(value) => Ok(JsonValue::Number(value.to_string())),
        Value::Double(value) if value.is_finite() => Ok(JsonValue::Number(format_float(*value)?)),
        Value::Double(value) if value.is_nan() => Ok(JsonValue::String("nan".to_owned())),
        Value::Double(value) if value.is_sign_positive() => Ok(JsonValue::String("inf".to_owned())),
        Value::Double(_) => Ok(JsonValue::String("-inf".to_owned())),
        Value::String(value) => Ok(JsonValue::String(value.clone())),
        Value::Data(value) => Ok(JsonValue::String(encode_base64(value))),
        Value::Path(path) => Ok(JsonValue::Array(
            path.iter()
                .map(|component| JsonValue::String(component.clone()))
                .collect(),
        )),
        Value::List(values) => {
            ensure_encode_depth(depth)?;
            let mut items = Vec::with_capacity(values.len() * 2);
            for value in values {
                items.push(encode_value_type_tag(format, value.value_type()));
                items.push(encode_content(value, depth + 1, format)?);
            }
            Ok(JsonValue::Array(items))
        }
        Value::Map(values) => {
            ensure_encode_depth(depth)?;
            let mut items = Vec::with_capacity(values.len() * 3);
            for (key, value) in values {
                items.push(JsonValue::String(key.clone()));
                items.push(encode_value_type_tag(format, value.value_type()));
                items.push(encode_content(value, depth + 1, format)?);
            }
            Ok(JsonValue::Array(items))
        }
    }
}

fn encode_value_into(
    value: &Value,
    object: &mut Vec<(String, JsonValue)>,
    depth: usize,
    format: JsonFormat,
) -> Result<(), EncodeError> {
    let needs_type = matches!(
        value,
        Value::Integer(_) | Value::Data(_) | Value::List(_) | Value::Map(_)
    ) || matches!(value, Value::Double(value) if !value.is_finite());
    if needs_type {
        put(
            object,
            format.keys.value_type,
            encode_value_type_tag(format, value.value_type()),
        );
    }
    put(
        object,
        format.keys.value,
        encode_content(value, depth, format)?,
    );
    Ok(())
}

fn encode_sample_into(
    sample: &Sample,
    object: &mut Vec<(String, JsonValue)>,
    depth: usize,
    format: JsonFormat,
) -> Result<(), EncodeError> {
    encode_value_into(&sample.value, object, depth, format)?;
    if let Some(timestamp) = sample.timestamp {
        put(
            object,
            format.keys.time,
            JsonValue::Number(format_float(timestamp.as_unix_seconds())?),
        );
    }
    Ok(())
}

fn encode_tree_into(
    tree: &SampleTree,
    object: &mut Vec<(String, JsonValue)>,
    can_use_root: bool,
    depth: usize,
    format: JsonFormat,
) -> Result<(), EncodeError> {
    ensure_encode_depth(depth)?;
    if tree.samples.len() == 1 && can_use_root {
        encode_sample_into(&tree.samples[0], object, depth, format)?;
    } else if !tree.samples.is_empty() {
        let mut samples = Vec::with_capacity(tree.samples.len());
        for sample in &tree.samples {
            let mut encoded = Vec::new();
            encode_sample_into(sample, &mut encoded, depth, format)?;
            samples.push(JsonValue::Object(encoded));
        }
        put(object, format.keys.samples, JsonValue::Array(samples));
    }
    if !tree.children.is_empty() {
        let mut children = Vec::with_capacity(tree.children.len());
        for (name, child) in &tree.children {
            let mut encoded = Vec::new();
            encode_tree_into(child, &mut encoded, true, depth + 1, format)?;
            children.push((name.clone(), JsonValue::Object(encoded)));
        }
        put(object, format.keys.children, JsonValue::Object(children));
    }
    Ok(())
}

fn encode_message(message: &Message, format: JsonFormat) -> Result<JsonValue, EncodeError> {
    let mut object = Vec::new();
    if message.message_type != MessageType::Data {
        put(
            &mut object,
            format.keys.message,
            encode_message_type_tag(format, message.message_type),
        );
    }
    if !message.path.is_empty() {
        let path = if message.path.len() == 1 {
            JsonValue::String(message.path[0].clone())
        } else {
            JsonValue::Array(
                message
                    .path
                    .iter()
                    .map(|component| JsonValue::String(component.clone()))
                    .collect(),
            )
        };
        put(&mut object, format.keys.path, path);
    }
    if message.message_type == MessageType::Data {
        encode_tree_into(
            &message.data,
            &mut object,
            message.time.is_none(),
            0,
            format,
        )?;
    }
    if let Some(count) = message.count {
        put(
            &mut object,
            format.keys.count,
            JsonValue::Number(count.to_string()),
        );
    }
    if let Some(depth) = message.depth {
        put(
            &mut object,
            format.keys.depth,
            JsonValue::Number(depth.to_string()),
        );
    }
    if let Some(time) = message.time {
        put(
            &mut object,
            format.keys.time,
            JsonValue::Number(format_float(time.as_unix_seconds())?),
        );
    }
    if let Some(end) = message.end {
        put(
            &mut object,
            format.keys.end,
            JsonValue::Number(format_float(end.as_unix_seconds())?),
        );
    }
    if let Some(id) = message.id {
        put(
            &mut object,
            format.keys.id,
            JsonValue::Number(id.to_string()),
        );
    }
    Ok(JsonValue::Object(object))
}

fn encode_base64(data: &[u8]) -> String {
    let mut output = String::with_capacity(data.len().div_ceil(3) * 4);
    for chunk in data.chunks(3) {
        let first = chunk[0];
        let second = chunk.get(1).copied().unwrap_or(0);
        let third = chunk.get(2).copied().unwrap_or(0);
        output.push(char::from(BASE64_ALPHABET[(first >> 2) as usize]));
        output.push(char::from(
            BASE64_ALPHABET[(((first & 0x03) << 4) | (second >> 4)) as usize],
        ));
        if chunk.len() > 1 {
            output.push(char::from(
                BASE64_ALPHABET[(((second & 0x0f) << 2) | (third >> 6)) as usize],
            ));
        } else {
            output.push('=');
        }
        if chunk.len() > 2 {
            output.push(char::from(BASE64_ALPHABET[(third & 0x3f) as usize]));
        } else {
            output.push('=');
        }
    }
    output
}

fn base64_digit(byte: u8) -> Option<u8> {
    match byte {
        b'A'..=b'Z' => Some(byte - b'A'),
        b'a'..=b'z' => Some(byte - b'a' + 26),
        b'0'..=b'9' => Some(byte - b'0' + 52),
        b'+' => Some(62),
        b'/' => Some(63),
        _ => None,
    }
}

fn decode_base64(text: &str) -> Result<Bytes, DecodeError> {
    if text.len() % 4 != 0 {
        return Err(invalid_json("base64 length must be a multiple of four"));
    }
    let chunks = text.as_bytes().chunks(4);
    let chunk_count = chunks.len();
    let mut output = Vec::with_capacity(text.len() / 4 * 3);
    for (index, chunk) in chunks.enumerate() {
        let last = index + 1 == chunk_count;
        let padding = match (chunk[2] == b'=', chunk[3] == b'=') {
            (false, false) => 0,
            (false, true) => 1,
            (true, true) => 2,
            (true, false) => return Err(invalid_json("invalid base64 padding")),
        };
        if chunk[0] == b'=' || chunk[1] == b'=' || (padding > 0 && !last) {
            return Err(invalid_json("invalid base64 padding"));
        }
        let first = base64_digit(chunk[0]).ok_or_else(|| invalid_json("invalid base64"))?;
        let second = base64_digit(chunk[1]).ok_or_else(|| invalid_json("invalid base64"))?;
        let third = if padding < 2 {
            base64_digit(chunk[2]).ok_or_else(|| invalid_json("invalid base64"))?
        } else {
            0
        };
        let fourth = if padding < 1 {
            base64_digit(chunk[3]).ok_or_else(|| invalid_json("invalid base64"))?
        } else {
            0
        };
        output.push((first << 2) | (second >> 4));
        if padding < 2 {
            output.push((second << 4) | (third >> 2));
        }
        if padding < 1 {
            output.push((third << 6) | fourth);
        }
    }
    if encode_base64(&output) != text {
        return Err(invalid_json("non-canonical base64 encoding"));
    }
    Ok(output.into())
}

pub(crate) fn format_float(value: f64) -> Result<String, EncodeError> {
    if !value.is_finite() {
        return Err(EncodeError::InvalidValue(
            "JSON numbers must be finite".to_owned(),
        ));
    }
    if value == 0.0 {
        return Ok(if value.is_sign_negative() {
            "-0.0".to_owned()
        } else {
            "0.0".to_owned()
        });
    }
    let negative = value.is_sign_negative();
    let scientific = format!("{:e}", value.abs());
    let (mantissa, exponent) = scientific
        .split_once('e')
        .ok_or_else(|| EncodeError::InvalidValue("invalid float representation".to_owned()))?;
    let exponent = exponent
        .parse::<i32>()
        .map_err(|_| EncodeError::InvalidValue("invalid float exponent".to_owned()))?;
    let digits = mantissa.replace('.', "");
    let mut output = String::new();
    if negative {
        output.push('-');
    }
    if (-4..16).contains(&exponent) {
        let position = exponent + 1;
        if position <= 0 {
            output.push_str("0.");
            for _ in 0..-position {
                output.push('0');
            }
            output.push_str(&digits);
        } else if position as usize >= digits.len() {
            output.push_str(&digits);
            for _ in digits.len()..position as usize {
                output.push('0');
            }
            output.push_str(".0");
        } else {
            let position = position as usize;
            output.push_str(&digits[..position]);
            output.push('.');
            output.push_str(&digits[position..]);
        }
    } else {
        output.push_str(&digits[..1]);
        if digits.len() > 1 {
            output.push('.');
            output.push_str(&digits[1..]);
        }
        output.push('e');
        output.push(if exponent < 0 { '-' } else { '+' });
        write!(output, "{:02}", exponent.abs())
            .map_err(|_| EncodeError::InvalidValue("invalid float exponent".to_owned()))?;
    }
    Ok(output)
}

fn write_json(value: &JsonValue) -> Result<Bytes, EncodeError> {
    ensure_encode_nesting(value, 0)?;
    let mut output = String::new();
    write_json_into(value, &mut output);
    Ok(output.into())
}

fn write_json_into(value: &JsonValue, output: &mut String) {
    match value {
        JsonValue::Null => output.push_str("null"),
        JsonValue::Bool(value) => output.push_str(if *value { "true" } else { "false" }),
        JsonValue::Number(value) => output.push_str(value),
        JsonValue::String(value) => write_json_string(value, output),
        JsonValue::Array(values) => {
            output.push('[');
            for (index, value) in values.iter().enumerate() {
                if index > 0 {
                    output.push(',');
                }
                write_json_into(value, output);
            }
            output.push(']');
        }
        JsonValue::Object(entries) => {
            output.push('{');
            for (index, (key, value)) in entries.iter().enumerate() {
                if index > 0 {
                    output.push(',');
                }
                write_json_string(key, output);
                output.push(':');
                write_json_into(value, output);
            }
            output.push('}');
        }
    }
}

fn write_json_string(value: &str, output: &mut String) {
    output.push('"');
    for character in value.chars() {
        match character {
            '"' => output.push_str("\\\""),
            '\\' => output.push_str("\\\\"),
            '\u{08}' => output.push_str("\\b"),
            '\u{0c}' => output.push_str("\\f"),
            '\n' => output.push_str("\\n"),
            '\r' => output.push_str("\\r"),
            '\t' => output.push_str("\\t"),
            '\u{00}'..='\u{1f}' => write_unicode_escape(character as u32, output),
            '\u{20}'..='\u{7e}' => output.push(character),
            _ => write_unicode_escape(character as u32, output),
        }
    }
    output.push('"');
}

fn write_unicode_escape(value: u32, output: &mut String) {
    if value <= 0xffff {
        let _ = write!(output, "\\u{value:04x}");
        return;
    }
    let value = value - 0x10000;
    let high = 0xd800 + (value >> 10);
    let low = 0xdc00 + (value & 0x3ff);
    let _ = write!(output, "\\u{high:04x}\\u{low:04x}");
}
