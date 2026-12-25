use std::collections::BTreeMap;

use bytes::Bytes;

use super::super::binary::MessageEncoding;
use super::ProtobufEncoding;
use crate::{Message, MessageType, Path, Sample, SampleTree, Timestamp, Value, ValueType};

fn hex(value: &str) -> Bytes {
    Bytes::from(hex::decode(value.split_whitespace().collect::<String>()).unwrap())
}

fn hex_string(data: &[u8]) -> String {
    hex::encode_upper(data)
        .as_bytes()
        .chunks(2)
        .map(|chunk| std::str::from_utf8(chunk).unwrap())
        .collect::<Vec<_>>()
        .join(" ")
}

fn time(seconds: f64) -> Timestamp {
    Timestamp::from_unix_seconds(seconds).unwrap()
}

fn decode_message(encoding: &ProtobufEncoding, value: &str) -> Message {
    encoding.decode(hex(value)).unwrap()
}

fn decode_value(encoding: &ProtobufEncoding, value: &str) -> Value {
    encoding.decode_value(hex(value)).unwrap()
}

fn check_tagged(encoding: &ProtobufEncoding, value: Value, expected: &str) {
    let encoded = encoding.encode_value(&value).unwrap();
    assert_eq!(hex_string(&encoded), expected);
    assert_eq!(encoding.decode_value(encoded).unwrap(), value);
    assert_eq!(decode_value(encoding, expected), value);
}

fn check_content(encoding: &ProtobufEncoding, value: Value, expected: &str) {
    let value_type = value.value_type();
    let encoded = encoding.encode_value_content(&value).unwrap();
    assert_eq!(hex_string(&encoded), expected);
    assert_eq!(
        encoding.decode_value_content(encoded, value_type).unwrap(),
        value
    );
    assert_eq!(
        encoding
            .decode_value_content(hex(expected), value_type)
            .unwrap(),
        value
    );
}

#[test]
fn specification_examples() {
    let encoding = ProtobufEncoding::default();
    let integer = Message::value(Path::empty(), 42, None);
    assert_eq!(
        hex_string(&encoding.encode(&integer).unwrap()),
        "42 04 42 02 10 54"
    );
    let decoded = decode_message(&encoding, "42 04 42 02 10 54");
    assert_eq!(decoded.data.samples[0].value, Value::Integer(42));
    assert_eq!(decoded.data.samples[0].timestamp, None);

    let timestamp = time(1_700_000_000.125);
    let double = Message::value(Path::from(["a"]), 1.5, Some(timestamp));
    let expected = "12 01 61 42 14 42 12 09 00 00 08 40 FC 54 D9 41 19 00 00 00 00 00 00 F8 3F";
    assert_eq!(hex_string(&encoding.encode(&double).unwrap()), expected);
    assert_eq!(decode_message(&encoding, expected), double);

    let mut tree = SampleTree::empty();
    tree.children.insert(
        "a".to_owned(),
        SampleTree::of_value(Value::Integer(1), None),
    );
    tree.children
        .insert("b".to_owned(), SampleTree::of_value(Value::Null, None));
    let children = Message::data(Path::empty(), tree);
    let expected = "42 16 4A 09 0A 01 61 12 04 42 02 10 02 4A 09 0A 01 62 12 04 42 02 48 00";
    assert_eq!(hex_string(&encoding.encode(&children).unwrap()), expected);
    let decoded = decode_message(&encoding, expected);
    assert_eq!(
        decoded.data.children["a"].samples[0].value,
        Value::Integer(1)
    );
    assert_eq!(decoded.data.children["b"].samples[0].value, Value::Null);

    let mut request = Message::request(Path::from(["sensor"]));
    request.depth = Some(2);
    request.id = Some(7);
    let expected = "08 01 12 06 73 65 6E 73 6F 72 30 02 38 07";
    assert_eq!(hex_string(&encoding.encode(&request).unwrap()), expected);
    assert_eq!(decode_message(&encoding, expected), request);

    let subscription = Message::new(MessageType::SubscriptionInclusion, Path::empty());
    assert_eq!(
        hex_string(&encoding.encode(&subscription).unwrap()),
        "08 03"
    );
    assert_eq!(decode_message(&encoding, "08 03"), subscription);
}

#[test]
fn tagged_values_match_the_specification() {
    let encoding = ProtobufEncoding::default();
    check_tagged(&encoding, Value::Null, "48 00");
    check_tagged(&encoding, Value::Integer(5), "10 0A");
    check_tagged(&encoding, Value::Double(1.5), "19 00 00 00 00 00 00 F8 3F");
    check_tagged(&encoding, Value::from("x"), "22 01 78");
    check_tagged(
        &encoding,
        Value::Data(Bytes::from_static(&[1, 2, 3])),
        "2A 03 01 02 03",
    );
    check_tagged(
        &encoding,
        Value::Path(Path::from(["a", "b"])),
        "32 06 0A 01 61 0A 01 62",
    );
    check_tagged(
        &encoding,
        Value::List(vec![Value::Integer(1), Value::from("x")]),
        "3A 09 0A 02 10 02 0A 03 22 01 78",
    );
    check_tagged(
        &encoding,
        Value::map([("a", Value::Integer(1))]),
        "42 09 0A 07 0A 01 61 12 02 10 02",
    );
}

#[test]
fn value_content_matches_the_specification() {
    let encoding = ProtobufEncoding::default();
    check_content(&encoding, Value::Null, "");
    check_content(&encoding, Value::Integer(5), "0A");
    check_content(&encoding, Value::Double(1.5), "00 00 00 00 00 00 F8 3F");
    check_content(&encoding, Value::from("x"), "78");
    check_content(
        &encoding,
        Value::Data(Bytes::from_static(&[1, 2, 3])),
        "01 02 03",
    );
    check_content(
        &encoding,
        Value::Path(Path::from(["a", "b"])),
        "0A 01 61 0A 01 62",
    );
    check_content(
        &encoding,
        Value::List(vec![Value::Integer(1), Value::from("x")]),
        "0A 02 10 02 0A 03 22 01 78",
    );
    check_content(
        &encoding,
        Value::map([("a", Value::Integer(1))]),
        "0A 07 0A 01 61 12 02 10 02",
    );

    for (data, value_type) in [
        ("0A 0A", ValueType::Integer),
        ("00", ValueType::Null),
        ("00 00 00 00 00 00 F8 3F 00", ValueType::Double),
        ("00 00", ValueType::Double),
    ] {
        assert!(
            encoding
                .decode_value_content(hex(data), value_type)
                .is_err()
        );
    }
}

#[test]
fn values_round_trip_including_extremes() {
    let encoding = ProtobufEncoding::default();
    check_tagged(&encoding, Value::Integer(0), "10 00");
    check_tagged(&encoding, Value::from(""), "22 00");
    check_tagged(&encoding, Value::List(Vec::new()), "3A 00");
    check_tagged(&encoding, Value::Map(BTreeMap::new()), "42 00");
    check_tagged(&encoding, Value::Double(0.0), "19 00 00 00 00 00 00 00 00");
    for value in [i64::MIN, i64::MAX, -1, 1] {
        let value = Value::Integer(value);
        assert_eq!(
            encoding
                .decode_value(encoding.encode_value(&value).unwrap())
                .unwrap(),
            value
        );
    }
    for value in [f64::NEG_INFINITY, f64::INFINITY, f64::NAN] {
        let decoded = encoding
            .decode_value(encoding.encode_value(&Value::Double(value)).unwrap())
            .unwrap();
        let Value::Double(decoded) = decoded else {
            panic!("expected double");
        };
        if value.is_nan() {
            assert!(decoded.is_nan());
        } else {
            assert_eq!(decoded, value);
        }
    }
    let nested = Value::map([
        ("n", Value::Null),
        (
            "l",
            Value::List(vec![
                Value::Null,
                Value::List(vec![Value::Integer(1)]),
                Value::Map(BTreeMap::new()),
            ]),
        ),
        ("p", Value::Path(Path::from(["x", "y"]))),
    ]);
    assert_eq!(
        encoding
            .decode_value(encoding.encode_value(&nested).unwrap())
            .unwrap(),
        nested
    );
}

#[test]
fn messages_round_trip_all_types_and_fields() {
    let encoding = ProtobufEncoding::default();
    let first = time(1_700_000_000.123456);
    let second = time(1_700_000_005.123456);
    let mut tree = SampleTree::new(
        vec![
            Sample::new(Value::from("a"), Some(first)),
            Sample::new(Value::Integer(2), Some(second)),
            Sample::new(Value::Null, None),
        ],
        BTreeMap::new(),
    );
    tree.children.insert(
        "\u{e9}".to_owned(),
        SampleTree::of_value(Value::Double(1.25), Some(first)),
    );
    let message = Message {
        message_type: MessageType::Data,
        id: Some(-5),
        count: Some(3),
        depth: Some(0),
        time: Some(first),
        end: Some(second),
        path: Path::from(["x", "y"]),
        data: tree,
    };
    assert_eq!(
        encoding.decode(encoding.encode(&message).unwrap()).unwrap(),
        message
    );

    for message_type in [
        MessageType::Data,
        MessageType::Request,
        MessageType::Deletion,
        MessageType::SubscriptionInclusion,
        MessageType::SubscriptionExclusion,
        MessageType::SubscriptionDeletion,
    ] {
        let message = Message {
            depth: Some(1),
            ..Message::new(message_type, Path::from(["a"]))
        };
        assert_eq!(
            encoding.decode(encoding.encode(&message).unwrap()).unwrap(),
            message
        );
    }

    let zero = Message {
        depth: Some(0),
        ..Message::request(Path::empty())
    };
    assert_eq!(hex_string(&encoding.encode(&zero).unwrap()), "08 01 30 00");
    let negative_id = Message {
        id: Some(-1),
        ..Message::request(Path::empty())
    };
    let expected = "08 01 38 FF FF FF FF FF FF FF FF FF 01";
    assert_eq!(
        hex_string(&encoding.encode(&negative_id).unwrap()),
        expected
    );
    assert_eq!(decode_message(&encoding, expected).id, Some(-1));
    assert_eq!(
        decode_message(&encoding, "08 01 28 FF FF FF FF FF FF FF FF FF 01").count,
        Some(u64::MAX)
    );
}

#[test]
fn generated_defaults_and_empty_structures_are_preserved() {
    let encoding = ProtobufEncoding::default();
    let decoded = decode_message(&encoding, "19 00 00 00 00 00 00 00 00 28 00 30 00 38 00");
    assert_eq!(decoded.message_type, MessageType::Data);
    assert_eq!(decoded.time, Some(time(0.0)));
    assert_eq!(decoded.count, Some(0));
    assert_eq!(decoded.depth, Some(0));
    assert_eq!(decoded.id, Some(0));

    let mut tree = SampleTree::empty();
    tree.children.insert("a".to_owned(), SampleTree::empty());
    let message = Message::data(Path::empty(), tree);
    let decoded = encoding.decode(encoding.encode(&message).unwrap()).unwrap();
    assert!(decoded.data.children.contains_key("a"));

    let request = Message {
        data: SampleTree::of_value(Value::Integer(1), None),
        ..Message::request(Path::empty())
    };
    assert_eq!(hex_string(&encoding.encode(&request).unwrap()), "08 01");
    let decoded = decode_message(&encoding, "08 01 42 04 42 02 10 54");
    assert_eq!(decoded.data, SampleTree::empty());
    assert_eq!(decode_message(&encoding, "").data, SampleTree::empty());
    assert_eq!(
        decode_message(&encoding, "").message_type,
        MessageType::Data
    );
}

#[test]
fn unknown_types_fields_and_missing_values_are_handled() {
    let encoding = ProtobufEncoding::default();
    assert!(encoding.decode(hex("08 06")).is_err());
    let decoded = decode_message(&encoding, "08 01 50 05 62 02 AA BB 6D 00 00 00 00 12 01 61");
    assert_eq!(decoded.path, Path::from(["a"]));
    assert_eq!(decoded.message_type, MessageType::Request);

    for data in [
        "42 02 42 00",
        "42 0B 42 09 09 00 00 00 00 00 00 00 00",
        "50 01",
        "42 03 0A 01 61",
    ] {
        let result = if data.starts_with("42 03") || data == "50 01" {
            encoding.decode_value(hex(data)).map(|_| ())
        } else {
            encoding.decode(hex(data)).map(|_| ())
        };
        assert!(result.is_err(), "{data}");
    }
    assert!(encoding.decode_value(Bytes::new()).is_err());
}

#[test]
fn duplicate_scalars_use_only_the_last_occurrence() {
    let encoding = ProtobufEncoding::default();
    assert_eq!(decode_value(&encoding, "10 02 10 04"), Value::Integer(2));
    assert_eq!(decode_value(&encoding, "10 02 22 01 78"), Value::from("x"));
    assert_eq!(decode_message(&encoding, "08 01 38 07 38 09").id, Some(9));
    assert_eq!(
        decode_message(&encoding, "08 06 08 01").message_type,
        MessageType::Request
    );
    assert_eq!(
        decode_message(
            &encoding,
            "19 00 00 00 00 00 00 F8 7F 19 00 00 00 00 00 00 F0 3F"
        )
        .time,
        Some(time(1.0))
    );
    assert_eq!(decode_value(&encoding, "48 01 48 00"), Value::Null);
}

#[test]
fn repeated_messages_are_merged() {
    let encoding = ProtobufEncoding::default();
    let message = decode_message(
        &encoding,
        "42 16 4A 09 0A 01 61 12 04 42 02 10 02 4A 09 0A 01 62 12 04 42 02 10 02 42 0B 4A 09 0A 01 61 12 04 42 02 10 04",
    );
    assert_eq!(message.data.children.len(), 2);
    assert_eq!(
        message.data.children["a"].samples[0].value,
        Value::Integer(2)
    );
    assert_eq!(
        message.data.children["b"].samples[0].value,
        Value::Integer(1)
    );

    let message = decode_message(
        &encoding,
        "42 1F 4A 1D 0A 01 61 12 0B 4A 09 0A 01 78 12 04 42 02 10 02 12 0B 4A 09 0A 01 79 12 04 42 02 10 04",
    );
    assert_eq!(message.data.children["a"].children.len(), 2);

    assert_eq!(
        decode_value(&encoding, "3A 04 0A 02 10 02 3A 04 0A 02 10 04"),
        Value::List(vec![Value::Integer(1), Value::Integer(2)])
    );
    assert_eq!(
        decode_value(&encoding, "32 03 0A 01 61 32 03 0A 01 62"),
        Value::Path(Path::from(["a", "b"]))
    );
    assert_eq!(
        decode_value(
            &encoding,
            "42 09 0A 07 0A 01 61 12 02 10 02 42 09 0A 07 0A 01 62 12 02 10 04"
        ),
        Value::map([("a", Value::Integer(1)), ("b", Value::Integer(2))])
    );
    assert_eq!(
        decode_value(
            &encoding,
            "42 09 0A 07 0A 01 61 12 02 10 02 42 09 0A 07 0A 01 61 12 02 10 04"
        ),
        Value::map([("a", Value::Integer(2))])
    );
    assert_eq!(
        decode_value(
            &encoding,
            "42 15 0A 13 0A 01 61 12 06 3A 04 0A 02 10 02 12 06 3A 04 0A 02 10 04"
        ),
        Value::map([("a", Value::List(vec![Value::Integer(1), Value::Integer(2)]))])
    );
}

#[test]
fn oneof_replacement_validates_discarded_messages() {
    let encoding = ProtobufEncoding::default();
    assert_eq!(
        decode_value(&encoding, "3A 04 0A 02 10 02 10 0A 3A 04 0A 02 10 04"),
        Value::List(vec![Value::Integer(2)])
    );
    assert!(encoding.decode_value(hex("3A 01 0A 10 00")).is_err());
    assert!(
        encoding
            .decode_value(hex("3A 01 0A 3A 03 02 10 02"))
            .is_err()
    );
}

#[test]
fn duplicate_and_equivalent_names_use_the_last_entry() {
    let encoding = ProtobufEncoding::default();
    assert_eq!(
        decode_value(
            &encoding,
            "42 12 0A 07 0A 01 61 12 02 10 02 0A 07 0A 01 61 12 02 10 04"
        ),
        Value::map([("a", Value::Integer(2))])
    );
    let message = decode_message(
        &encoding,
        "42 16 4A 09 0A 01 61 12 04 42 02 10 02 4A 09 0A 01 61 12 04 42 02 10 04",
    );
    assert_eq!(message.data.children.len(), 1);
    assert_eq!(
        message.data.children["a"].samples[0].value,
        Value::Integer(2)
    );
    let message = decode_message(
        &encoding,
        "42 19 4A 0A 0A 02 C3 A9 12 04 42 02 10 02 4A 0B 0A 03 65 CC 81 12 04 42 02 10 04",
    );
    assert_eq!(message.data.children.len(), 1);
    assert_eq!(
        message.data.children["\u{e9}"].samples[0].value,
        Value::Integer(2)
    );
}

#[test]
fn timestamps_are_checked_clamped_and_deduplicated() {
    let encoding = ProtobufEncoding::default();
    for data in [
        "19 00 00 00 00 00 00 F8 7F",
        "19 00 00 00 00 00 00 F0 7F",
        "19 00 00 00 00 00 00 F0 FF",
    ] {
        assert!(encoding.decode(hex(data)).is_err());
    }
    let message = decode_message(
        &encoding,
        "19 FF FF FF FF FF FF EF FF 21 FF FF FF FF FF FF EF 7F",
    );
    assert_eq!(
        message.time.unwrap().as_unix_micros(),
        Timestamp::MIN_UNIX_MICROS
    );
    assert_eq!(
        message.end.unwrap().as_unix_micros(),
        Timestamp::MAX_UNIX_MICROS
    );
    let roundtrip = encoding.decode(encoding.encode(&message).unwrap()).unwrap();
    assert_eq!(roundtrip.time, message.time);
    assert_eq!(roundtrip.end, message.end);

    let samples = decode_message(
        &encoding,
        "42 1A 42 0B 09 FF FF FF FF FF FF EF 7F 10 02 42 0B 09 00 00 00 00 00 00 F0 7E 10 04",
    );
    assert_eq!(samples.data.samples.len(), 1);
    assert_eq!(samples.data.samples[0].value, Value::Integer(2));
    assert_eq!(
        samples.data.samples[0].timestamp.unwrap().as_unix_micros(),
        Timestamp::MAX_UNIX_MICROS
    );
}

#[test]
fn microsecond_timestamps_round_trip() {
    let encoding = ProtobufEncoding::default();
    for seconds in [-1_000_000_000, -1, 0, 1, 1_700_000_000, 4_102_444_800] {
        for micros in [0, 1, 499, 500, 501, 123_456, 999_999] {
            let micros = seconds * 1_000_000 + micros;
            if !(Timestamp::MIN_UNIX_MICROS..=Timestamp::MAX_UNIX_MICROS).contains(&micros) {
                continue;
            }
            let message = Message {
                time: Some(Timestamp::from_unix_micros(micros)),
                ..Message::request(Path::empty())
            };
            let decoded = encoding.decode(encoding.encode(&message).unwrap()).unwrap();
            assert_eq!(decoded.time, message.time, "{micros}");
        }
    }
}

#[test]
fn malformed_input_and_invalid_utf8_are_rejected() {
    let encoding = ProtobufEncoding::default();
    assert!(encoding.decode_value(hex("22 01 FF")).is_err());
    for data in [
        "12",
        "12 05 61",
        "08",
        "19 00 00",
        "08 FF FF FF FF FF FF FF FF FF FF 01",
        "00 01",
    ] {
        assert!(encoding.decode(hex(data)).is_err(), "{data}");
    }
}

#[test]
fn fields_with_an_unexpected_wire_type_are_ignored() {
    let encoding = ProtobufEncoding::default();
    let message = decode_message(&encoding, "0A 01 01 10 05 12 01 61 18 01");
    assert_eq!(message.message_type, MessageType::Data);
    assert_eq!(message.path, Path::from(["a"]));
    assert_eq!(message.time, None);
    let message = decode_message(&encoding, "42 06 42 04 08 05 10 02");
    assert_eq!(message.data.samples[0].timestamp, None);
    assert_eq!(
        decode_value(&encoding, "10 02 20 05 30 00"),
        Value::Integer(1)
    );
    assert!(encoding.decode_value(hex("20 05")).is_err());
}

#[test]
fn unknown_groups_are_ignored() {
    let encoding = ProtobufEncoding::default();
    assert_eq!(
        decode_value(&encoding, "53 08 01 54 10 02"),
        Value::Integer(1)
    );
    assert_eq!(decode_value(&encoding, "13 14 10 02"), Value::Integer(1));
    for data in ["10 02 53", "10 02 53 5C", "10 02 54"] {
        assert!(encoding.decode_value(hex(data)).is_err());
    }
}

#[test]
fn nesting_limits_apply_to_encoding_and_decoding() {
    let mut value = Value::Null;
    for _ in 0..256 {
        value = Value::List(vec![value]);
    }
    let encoding = ProtobufEncoding::default();
    let encoded = encoding.encode_value(&value).unwrap();
    assert_eq!(encoding.decode_value(encoded).unwrap(), value);

    value = Value::List(vec![value]);
    assert!(encoding.encode_value(&value).is_err());
    let encoded = ProtobufEncoding::new(1000).encode_value(&value).unwrap();
    assert!(encoding.decode_value(encoded).is_err());
}

#[test]
fn combined_tree_and_value_nesting_is_limited() {
    let mut value = Value::Null;
    for _ in 0..255 {
        value = Value::List(vec![value]);
    }
    let message = Message::data(Path::empty(), SampleTree::of_value(value.clone(), None));
    let encoding = ProtobufEncoding::default();
    let encoded = encoding.encode(&message).unwrap();
    assert_eq!(encoding.decode(encoded).unwrap(), message);

    value = Value::List(vec![value]);
    let message = Message::data(Path::empty(), SampleTree::of_value(value, None));
    assert!(encoding.encode(&message).is_err());
}

#[test]
fn children_and_map_entries_have_deterministic_order() {
    let encoding = ProtobufEncoding::default();
    let mut tree = SampleTree::empty();
    tree.children.insert(
        "b".to_owned(),
        SampleTree::of_value(Value::Integer(1), None),
    );
    tree.children.insert(
        "a".to_owned(),
        SampleTree::of_value(Value::Integer(1), None),
    );
    let encoded = encoding
        .encode(&Message::data(Path::empty(), tree))
        .unwrap();
    assert!(hex_string(&encoded).starts_with("42 16 4A 09 0A 01 61"));
    assert_eq!(
        hex_string(
            &encoding
                .encode_value(&Value::map([
                    ("b", Value::Integer(2)),
                    ("a", Value::Integer(1)),
                ]))
                .unwrap()
        ),
        "42 12 0A 07 0A 01 61 12 02 10 02 0A 07 0A 01 62 12 02 10 04"
    );
}
