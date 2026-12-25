use std::collections::BTreeMap;

use bytes::Bytes;

use super::{JsonEncoding, format_float};
use crate::encoding::{DecodeError, MessageEncoding};
use crate::messaging::{Message, MessageType};
use crate::{Path, Sample, SampleTree, Timestamp, Value, ValueType};

fn bytes(text: &str) -> Bytes {
    Bytes::copy_from_slice(text.as_bytes())
}

fn decode(text: &str) -> Result<Message, DecodeError> {
    JsonEncoding.decode(bytes(text))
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

fn data_message(value: Value) -> Message {
    Message::data(Path::empty(), SampleTree::of_value(value, None))
}

fn nested_lists(depth: usize) -> Value {
    let mut value = Value::Null;
    for _ in 0..depth {
        value = Value::List(vec![value]);
    }
    value
}

fn assert_tagged_roundtrip(value: Value, expected: &str) {
    let encoding = JsonEncoding;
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

#[test]
fn tagged_values_match_the_reference() {
    assert_tagged_roundtrip(Value::Null, r#"["null",null]"#);
    assert_tagged_roundtrip(Value::Integer(5), r#"["integer",5]"#);
    assert_tagged_roundtrip(Value::Double(1.5), r#"["double",1.5]"#);
    assert_tagged_roundtrip(Value::Double(f64::INFINITY), r#"["double","inf"]"#);
    assert_tagged_roundtrip(Value::Double(f64::NEG_INFINITY), r#"["double","-inf"]"#);
    assert_tagged_roundtrip(Value::from("x"), r#"["string","x"]"#);
    assert_tagged_roundtrip(
        Value::Data(Bytes::from_static(&[1, 2, 3])),
        r#"["data","AQID"]"#,
    );
    assert_tagged_roundtrip(Value::Path(Path::new(["a", "b"])), r#"["path",["a","b"]]"#);
    assert_tagged_roundtrip(
        Value::List(vec![Value::Integer(1), Value::from("x")]),
        r#"["list",["integer",1,"string","x"]]"#,
    );
    assert_tagged_roundtrip(
        Value::map([("a", Value::Integer(1))]),
        r#"["map",["a","integer",1]]"#,
    );

    let nan = JsonEncoding
        .decode_value(bytes(r#"["double","nan"]"#))
        .unwrap();
    assert!(matches!(nan, Value::Double(value) if value.is_nan()));
    assert_eq!(
        JsonEncoding.encode_value(&nan).unwrap(),
        bytes(r#"["double","nan"]"#)
    );
}

#[test]
fn value_content_accepts_single_component_paths() {
    assert_eq!(
        JsonEncoding
            .decode_value_content(bytes(r#""a""#), ValueType::Path)
            .unwrap(),
        Value::Path(Path::new(["a"]))
    );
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
            let mut children = BTreeMap::new();
            children.insert(
                "child".to_owned(),
                SampleTree::of_value(
                    Value::Integer(7),
                    Some(Timestamp::from_unix_micros(1_700_000_000_000_000)),
                ),
            );
            message.data = SampleTree::new(
                vec![
                    Sample::new(
                        Value::from("first"),
                        Some(Timestamp::from_unix_micros(1_600_000_000_000_000)),
                    ),
                    Sample::new(Value::Double(2.5), None),
                ],
                children,
            );
        }
        let encoded = JsonEncoding.encode(&message).unwrap();
        assert_eq!(JsonEncoding.decode(encoded).unwrap(), message);
    }
}

#[test]
fn non_data_messages_ignore_data_fields() {
    let message =
        decode(r#"{"message":"read","time":4,"value":{},"samples":5,"children":5}"#).unwrap();
    assert_eq!(message.message_type, MessageType::Request);
    assert_eq!(message.time, Timestamp::from_unix_seconds(4.0).ok());
    assert!(message.data.samples.is_empty());
    assert!(message.data.children.is_empty());

    let mut request = Message::request(Path::empty());
    request.data = SampleTree::of_value(Value::Integer(1), None);
    assert_eq!(
        JsonEncoding.encode(&request).unwrap(),
        bytes(r#"{"message":"read"}"#)
    );
}

#[test]
fn sample_presence_and_duplicate_resolution_match_python() {
    let message = decode(r#"{"type":"null","time":5}"#).unwrap();
    assert_eq!(message.time, None);
    assert_eq!(message.data.samples.len(), 1);
    assert_eq!(message.data.samples[0].value, Value::Null);
    assert_eq!(
        message.data.samples[0].timestamp,
        Timestamp::from_unix_seconds(5.0).ok()
    );
    assert!(values(r#"{"samples":[{},{"time":3}]}"#).is_empty());

    assert_eq!(
        values(r#"{"samples":[{"value":2,"time":3}],"value":1,"time":3}"#),
        vec![Value::Double(2.0)]
    );
    assert_eq!(
        values(r#"{"samples":[{"value":1},{"value":2}]}"#),
        vec![Value::Double(2.0)]
    );

    for text in [
        r#"{"type":"integer"}"#,
        r#"{"type":"foo"}"#,
        r#"{"type":null}"#,
        r#"{"type":null,"value":1}"#,
    ] {
        assert!(decode(text).is_err(), "{text} should fail");
    }
}

#[test]
fn numbers_are_clamped_and_whole_floats_are_accepted() {
    let message = decode(r#"{"id":1e2,"count":3.0,"depth":-2}"#).unwrap();
    assert_eq!(message.id, Some(100));
    assert_eq!(message.count, Some(3));
    assert_eq!(message.depth, Some(0));
    assert_eq!(
        values(r#"{"type":"integer","value":3.0}"#),
        vec![Value::Integer(3)]
    );
    assert!(decode(r#"{"id":1.5}"#).is_err());

    let huge = "9".repeat(5000);
    assert_eq!(
        decode(&format!(r#"{{"id":{huge}}}"#)).unwrap().id,
        Some(i64::MAX)
    );
    assert_eq!(
        decode(&format!(r#"{{"id":-{huge}}}"#)).unwrap().id,
        Some(i64::MIN)
    );
    assert_eq!(decode(r#"{"count":1e400}"#).unwrap().count, Some(u64::MAX));
    assert_eq!(
        decode(r#"{"count":18446744073709551616}"#).unwrap().count,
        Some(u64::MAX)
    );
    assert_eq!(
        values(&format!(r#"{{"value":{}}}"#, "9".repeat(400))),
        vec![Value::Double(f64::INFINITY)]
    );
    assert_eq!(
        values(&format!(
            r#"{{"type":"integer","value":{}}}"#,
            "9".repeat(400)
        )),
        vec![Value::Integer(i64::MAX)]
    );
}

#[test]
fn timestamps_clamp_and_invalid_times_fail() {
    for huge in ["1e20", "1e400", &"9".repeat(400)] {
        let message = decode(&format!(
            r#"{{"message":"read","time":-{huge},"end":{huge}}}"#
        ))
        .unwrap();
        assert_eq!(
            message.time.map(Timestamp::as_unix_micros),
            Some(Timestamp::MIN_UNIX_MICROS)
        );
        assert_eq!(
            message.end.map(Timestamp::as_unix_micros),
            Some(Timestamp::MAX_UNIX_MICROS)
        );
    }
    let sample = decode(r#"{"value":1,"time":1e20}"#).unwrap();
    assert_eq!(
        sample.data.samples[0]
            .timestamp
            .map(Timestamp::as_unix_micros),
        Some(Timestamp::MAX_UNIX_MICROS)
    );
    for text in [
        r#"{"time":true}"#,
        r#"{"end":true}"#,
        r#"{"time":"inf"}"#,
        r#"{"time":NaN}"#,
    ] {
        assert!(decode(text).is_err(), "{text} should fail");
    }
}

#[test]
fn equivalent_names_use_the_last_occurrence() {
    let message = decode(
        "{\"path\":\"e\\u0301\",\"children\":{\"\\u00e9\":{\"value\":1},\"e\\u0301\":{\"value\":2}}}",
    )
    .unwrap();
    assert_eq!(message.path, Path::new(["\u{e9}"]));
    assert_eq!(message.data.children.len(), 1);
    assert_eq!(
        message.data.children["\u{e9}"].samples[0].value,
        Value::Double(2.0)
    );
    assert_eq!(
        values(
            "{\"type\":\"map\",\"value\":[\"\\u00e9\",\"integer\",1,\"e\\u0301\",\"integer\",2]}",
        ),
        vec![Value::map([("\u{e9}", Value::Integer(2))])]
    );
}

#[test]
fn booleans_and_non_finite_doubles_follow_the_reference() {
    assert_eq!(values(r#"{"value":true}"#), vec![Value::Integer(1)]);
    assert_eq!(
        values(r#"{"type":"integer","value":false}"#),
        vec![Value::Integer(0)]
    );
    assert_eq!(
        JsonEncoding
            .encode(&data_message(Value::Integer(1)))
            .unwrap(),
        bytes(r#"{"type":"integer","value":1}"#)
    );
    assert!(decode(r#"{"type":"double","value":true}"#).is_err());
    for text in [
        r#"{"value":NaN}"#,
        r#"{"value":Infinity}"#,
        r#"{"type":"double","value":"NaN"}"#,
    ] {
        assert!(decode(text).is_err(), "{text} should fail");
    }
}

#[test]
fn malformed_tagged_values_and_base64_are_rejected() {
    for text in [
        r#"["integer"]"#,
        r#"["integer",1,2]"#,
        r#"["integer",1] 2"#,
        r#"{}"#,
        r#"["integer",1.5]"#,
        r#"["string",1]"#,
        r#"["list",["integer",1,"string"]]"#,
        r#"["map",["a","integer"]]"#,
        r#"["map",[1,"integer",2]]"#,
    ] {
        assert!(
            JsonEncoding.decode_value(bytes(text)).is_err(),
            "{text} should fail"
        );
    }
    for text in [
        r#"["data","AQID "]"#,
        r#"["data","AQID\n"]"#,
        r#"["data","AR=="]"#,
        r#"["data","AQ==AAAA"]"#,
        r#"["data","____"]"#,
        r#"["data","AQI"]"#,
    ] {
        assert!(
            JsonEncoding.decode_value(bytes(text)).is_err(),
            "{text} should fail"
        );
    }
    assert_eq!(
        JsonEncoding.decode_value(bytes(r#"["data",""]"#)).unwrap(),
        Value::Data(Bytes::new())
    );
}

#[test]
fn duplicate_fields_use_the_last_value() {
    let message = decode(r#"{"id":1,"id":2,"value":1,"value":3}"#).unwrap();
    assert_eq!(message.id, Some(2));
    assert_eq!(message.data.samples[0].value, Value::Double(3.0));
    let message = decode(r#"{"message":"read","message":null}"#).unwrap();
    assert_eq!(message.message_type, MessageType::Data);
}

#[test]
fn unknown_objects_and_internal_number_token_names_are_not_special() {
    for text in [
        r#"{"$serde_json::private::Number":"5"}"#,
        r#"{"unknown":{"$serde_json::private::Number":"5"}}"#,
        r#"{"$serde_json::private::Number":"5","value":1}"#,
    ] {
        let message = decode(text).unwrap();
        assert_eq!(message.message_type, MessageType::Data);
    }
    assert_eq!(
        values(r#"{"$serde_json::private::Number":"5","value":1}"#),
        vec![Value::Double(1.0)]
    );
}

#[test]
fn bom_utf8_and_number_syntax_are_checked() {
    let mut bom = vec![0xef, 0xbb, 0xbf];
    bom.extend_from_slice(br#"{"value":1}"#);
    assert_eq!(
        JsonEncoding.decode(Bytes::from(bom)).unwrap().data.samples[0].value,
        Value::Double(1.0)
    );
    assert!(
        JsonEncoding
            .decode(Bytes::from_static(b"{\"value\":\"\xff\"}"))
            .is_err()
    );
    for number in ["01", "1.", ".1", "1e", "+1", "--1"] {
        let text = format!(r#"{{"value":{number}}}"#);
        assert!(decode(&text).is_err(), "{text} should fail");
    }
    assert!(decode(r#"{"value":1} true"#).is_err());
}

#[test]
fn nesting_limit_has_identical_encode_and_decode_boundaries() {
    for depth in 0..=127 {
        let value = nested_lists(depth);
        let encoded = JsonEncoding.encode_value(&value).unwrap();
        assert_eq!(JsonEncoding.decode_value(encoded).unwrap(), value);
    }
    assert!(JsonEncoding.encode_value(&nested_lists(128)).is_err());

    for depth in 0..=128 {
        let value = nested_lists(depth);
        let encoded = JsonEncoding.encode_value_content(&value).unwrap();
        assert_eq!(
            JsonEncoding
                .decode_value_content(encoded, value.value_type())
                .unwrap(),
            value
        );
    }
    assert!(
        JsonEncoding
            .encode_value_content(&nested_lists(129))
            .is_err()
    );
}

#[test]
fn nesting_beyond_the_limit_is_rejected() {
    let deep = format!("{}0{}", "[".repeat(1000), "]".repeat(1000));
    assert!(JsonEncoding.decode_value(bytes(&deep)).is_err());
    assert!(JsonEncoding.encode_value(&nested_lists(1000)).is_err());
}

#[test]
fn float_formatting_matches_python() {
    for (value, expected) in [
        (1e20, "1e+20"),
        (1e16, "1e+16"),
        (1e15, "1000000000000000.0"),
        (1e-5, "1e-05"),
        (1e-4, "0.0001"),
        (-0.0, "-0.0"),
        (5e-324, "5e-324"),
        (1.7976931348623157e308, "1.7976931348623157e+308"),
        (1764240001.0, "1764240001.0"),
        (1.2345678901234567, "1.2345678901234567"),
        (1.2e-7, "1.2e-07"),
        (1.2e20, "1.2e+20"),
    ] {
        assert_eq!(format_float(value).unwrap(), expected, "{value:?}");
    }
    assert!(format_float(f64::NAN).is_err());
    assert!(format_float(f64::INFINITY).is_err());
}

#[test]
fn strings_use_python_style_escapes() {
    let value = Value::from("a\n\u{1}\u{7f}\u{80}\u{1f600}");
    assert_eq!(
        JsonEncoding.encode_value(&value).unwrap(),
        bytes(r#"["string","a\n\u0001\u007f\u0080\ud83d\ude00"]"#)
    );
    assert_eq!(
        JsonEncoding
            .decode_value(JsonEncoding.encode_value(&value).unwrap())
            .unwrap(),
        value
    );
}
