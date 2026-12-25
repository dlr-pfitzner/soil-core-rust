use std::collections::BTreeMap;

use bytes::Bytes;

use super::CompactJsonEncoding;
use crate::encoding::{DecodeError, JsonEncoding, MessageEncoding};
use crate::messaging::{Message, MessageType};
use crate::{Path, Sample, SampleTree, Timestamp, Value};

fn bytes(text: &str) -> Bytes {
    Bytes::copy_from_slice(text.as_bytes())
}

fn decode(text: &str) -> Result<Message, DecodeError> {
    CompactJsonEncoding.decode(bytes(text))
}

fn values(text: &str) -> Vec<Value> {
    decode(text)
        .unwrap()
        .data
        .samples
        .into_iter()
        .map(|sample| sample.value)
        .collect()
}

fn assert_tagged_roundtrip(value: Value, expected: &str) {
    let encoding = CompactJsonEncoding;
    let encoded = encoding.encode_value(&value).unwrap();
    assert_eq!(encoded, bytes(expected));
    assert_eq!(encoding.decode_value(encoded).unwrap(), value);
    let content = encoding.encode_value_content(&value).unwrap();
    assert_eq!(
        encoding
            .decode_value_content(content, value.value_type())
            .unwrap(),
        value
    );
}

fn nested_lists(depth: usize) -> Value {
    let mut value = Value::Null;
    for _ in 0..depth {
        value = Value::List(vec![value]);
    }
    value
}

#[test]
fn tagged_values_use_numeric_types() {
    assert_tagged_roundtrip(Value::Null, "[0,null]");
    assert_tagged_roundtrip(Value::Integer(5), "[1,5]");
    assert_tagged_roundtrip(Value::Double(1.5), "[2,1.5]");
    assert_tagged_roundtrip(Value::Double(f64::INFINITY), r#"[2,"inf"]"#);
    assert_tagged_roundtrip(Value::Double(f64::NEG_INFINITY), r#"[2,"-inf"]"#);
    assert_tagged_roundtrip(Value::from("x"), r#"[3,"x"]"#);
    assert_tagged_roundtrip(Value::Data(Bytes::from_static(&[1, 2, 3])), r#"[4,"AQID"]"#);
    assert_tagged_roundtrip(Value::Path(Path::new(["a", "b"])), r#"[5,["a","b"]]"#);
    assert_tagged_roundtrip(
        Value::List(vec![Value::Integer(1), Value::from("x")]),
        r#"[6,[1,1,3,"x"]]"#,
    );
    assert_tagged_roundtrip(Value::map([("a", Value::Integer(1))]), r#"[7,["a",1,1]]"#);

    let nan = CompactJsonEncoding
        .decode_value(bytes(r#"[2,"nan"]"#))
        .unwrap();
    assert!(matches!(nan, Value::Double(value) if value.is_nan()));
    assert_eq!(
        CompactJsonEncoding.encode_value(&nan).unwrap(),
        bytes(r#"[2,"nan"]"#)
    );
}

#[test]
fn primitive_content_matches_standard_json() {
    for value in [
        Value::Null,
        Value::Integer(-5),
        Value::Double(1.5),
        Value::from("x"),
        Value::Data(Bytes::from_static(&[0, 255])),
        Value::Path(Path::new(["a", "b"])),
    ] {
        assert_eq!(
            CompactJsonEncoding.encode_value_content(&value).unwrap(),
            JsonEncoding.encode_value_content(&value).unwrap()
        );
    }
}

#[test]
fn message_wire_format_uses_compact_keys_and_tags() {
    let message = Message::data(
        Path::new(["a"]),
        SampleTree::of_value(Value::Integer(123), None),
    );
    assert_eq!(
        CompactJsonEncoding.encode(&message).unwrap(),
        bytes(r#"{"p":"a","h":1,"v":123}"#)
    );

    let request = Message {
        id: Some(-7),
        count: Some(123),
        depth: Some(4),
        time: Some(Timestamp::from_unix_seconds(1000.5).unwrap()),
        end: Some(Timestamp::from_unix_seconds(2000.25).unwrap()),
        ..Message::request(Path::new(["a", "b"]))
    };
    assert_eq!(
        CompactJsonEncoding.encode(&request).unwrap(),
        bytes(r#"{"m":1,"p":["a","b"],"c":123,"d":4,"t":1000.5,"e":2000.25,"i":-7}"#)
    );

    let mut child = SampleTree::of_value(Value::Double(f64::NAN), None);
    child.children.insert(
        "nested".to_owned(),
        SampleTree::of_value(Value::from("x"), None),
    );
    let tree = SampleTree::new(
        vec![
            Sample::new(
                Value::Integer(1),
                Some(Timestamp::from_unix_seconds(10.0).unwrap()),
            ),
            Sample::new(Value::from("late"), None),
        ],
        BTreeMap::from([("child".to_owned(), child)]),
    );
    let encoded = CompactJsonEncoding
        .encode(&Message::data(Path::new(["root"]), tree))
        .unwrap();
    let raw: serde_json::Value = serde_json::from_slice(&encoded).unwrap();
    assert!(raw.get("s").is_some());
    assert!(raw.get("n").is_some());
    assert!(raw.get("samples").is_none());
    assert!(raw.get("children").is_none());
    assert_eq!(raw["n"]["child"]["h"], 2);
    assert_eq!(raw["n"]["child"]["v"], "nan");
    assert_eq!(raw["n"]["child"]["n"]["nested"]["v"], "x");
}

#[test]
fn all_message_types_roundtrip() {
    for message_type in [
        MessageType::Data,
        MessageType::Request,
        MessageType::Deletion,
        MessageType::SubscriptionInclusion,
        MessageType::SubscriptionExclusion,
        MessageType::SubscriptionDeletion,
    ] {
        let mut message = Message::new(message_type, Path::new(["a", "b"]));
        message.id = Some(42);
        message.count = Some(123);
        message.depth = Some(4);
        message.time = Some(Timestamp::from_unix_micros(1_700_000_000_000_000));
        message.end = Some(Timestamp::from_unix_micros(1_700_000_001_000_000));
        if message_type == MessageType::Data {
            message.time = None;
            message.data = SampleTree::new(
                vec![
                    Sample::new(
                        Value::from("first"),
                        Some(Timestamp::from_unix_micros(1_600_000_000_000_000)),
                    ),
                    Sample::new(Value::Double(2.5), None),
                ],
                BTreeMap::from([(
                    "child".to_owned(),
                    SampleTree::of_value(Value::Integer(7), None),
                )]),
            );
        }
        let encoded = CompactJsonEncoding.encode(&message).unwrap();
        assert_eq!(CompactJsonEncoding.decode(encoded).unwrap(), message);
    }
}

#[test]
fn full_json_field_names_are_ignored() {
    let message =
        decode(r#"{"message":"read","path":["a"],"value":1,"type":"integer","count":3}"#).unwrap();
    assert_eq!(message.message_type, MessageType::Data);
    assert_eq!(message.path, Path::empty());
    assert_eq!(message.count, None);
    assert!(message.data.samples.is_empty());

    assert_eq!(
        values(r#"{"p":"a","v":1,"value":2,"type":"integer"}"#),
        vec![Value::Double(1.0)]
    );
    let standard = JsonEncoding
        .decode(bytes(r#"{"m":1,"p":"a","h":1,"v":5}"#))
        .unwrap();
    assert_eq!(standard.message_type, MessageType::Data);
    assert_eq!(standard.path, Path::empty());
    assert!(standard.data.samples.is_empty());
}

#[test]
fn numeric_tags_reject_other_json_types() {
    for text in [
        r#"{"m":"1"}"#,
        r#"{"m":true}"#,
        r#"{"m":1.0}"#,
        r#"{"m":1e0}"#,
        r#"{"m":99}"#,
        r#"{"h":"integer","v":1}"#,
        r#"{"h":true,"v":1}"#,
        r#"{"h":1.0,"v":1}"#,
        r#"{"h":1e0,"v":1}"#,
        r#"{"h":99,"v":1}"#,
        r#"{"h":null,"v":1}"#,
    ] {
        assert!(decode(text).is_err(), "{text} should fail");
    }
    for text in [
        r#"["1",5]"#,
        r#"[true,5]"#,
        r#"[1.0,5]"#,
        r#"[1e0,5]"#,
        r#"[99,5]"#,
    ] {
        assert!(
            CompactJsonEncoding.decode_value(bytes(text)).is_err(),
            "{text} should fail"
        );
    }
    assert_eq!(
        CompactJsonEncoding
            .decode_value(bytes("[-0,null]"))
            .unwrap(),
        Value::Null
    );
    assert_eq!(
        decode(r#"{"m":-0}"#).unwrap().message_type,
        MessageType::Data
    );
}

#[test]
fn non_data_messages_ignore_compact_data_fields() {
    let message = decode(r#"{"m":1,"t":4,"v":{},"s":5,"n":5,"h":99}"#).unwrap();
    assert_eq!(message.message_type, MessageType::Request);
    assert_eq!(message.time, Timestamp::from_unix_seconds(4.0).ok());
    assert!(message.data.samples.is_empty());
    assert!(message.data.children.is_empty());
}

#[test]
fn duplicates_and_equivalent_names_match_standard_json() {
    let message = decode(r#"{"h":0,"t":5}"#).unwrap();
    assert_eq!(message.time, None);
    assert_eq!(message.data.samples[0].value, Value::Null);
    assert_eq!(
        message.data.samples[0].timestamp,
        Timestamp::from_unix_seconds(5.0).ok()
    );
    assert_eq!(
        values(r#"{"s":[{"v":2,"t":3}],"v":1,"t":3}"#),
        vec![Value::Double(2.0)]
    );

    let message = decode("{\"n\":{\"\\u00e9\":{\"v\":1},\"e\\u0301\":{\"v\":2}}}").unwrap();
    assert_eq!(message.data.children.len(), 1);
    assert_eq!(
        message.data.children["\u{e9}"].samples[0].value,
        Value::Double(2.0)
    );
    assert_eq!(
        values("{\"h\":7,\"v\":[\"\\u00e9\",1,1,\"e\\u0301\",1,2]}"),
        vec![Value::map([("\u{e9}", Value::Integer(2))])]
    );
}

#[test]
fn malformed_compact_values_are_rejected() {
    for text in [
        r#"{"h":1}"#,
        r#"{"h":6,"v":[1]}"#,
        r#"{"h":7,"v":["key",1]}"#,
        r#"{"h":2,"v":true}"#,
        r#"{"h":4,"v":"not base64"}"#,
    ] {
        assert!(decode(text).is_err(), "{text} should fail");
    }
    for text in ["[1]", "[1,5,6]", "{}", "[1,5] true"] {
        assert!(
            CompactJsonEncoding.decode_value(bytes(text)).is_err(),
            "{text} should fail"
        );
    }
}

#[test]
fn nesting_boundaries_match_standard_json() {
    for depth in 0..=127 {
        let value = nested_lists(depth);
        let encoded = CompactJsonEncoding.encode_value(&value).unwrap();
        assert_eq!(CompactJsonEncoding.decode_value(encoded).unwrap(), value);
    }
    assert!(
        CompactJsonEncoding
            .encode_value(&nested_lists(128))
            .is_err()
    );
    let deep = format!("{}0{}", "[".repeat(1000), "]".repeat(1000));
    assert!(CompactJsonEncoding.decode_value(bytes(&deep)).is_err());
    assert!(
        CompactJsonEncoding
            .encode_value(&nested_lists(1000))
            .is_err()
    );
}
