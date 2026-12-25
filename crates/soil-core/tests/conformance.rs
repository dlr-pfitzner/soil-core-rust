use std::collections::BTreeMap;

use bytes::Bytes;
use serde::Deserialize;
use soil_core::encoding::{
    BinaryEncoding, CompactJsonEncoding, JsonEncoding, MessageEncoding, ProtobufEncoding,
};
use soil_core::{Message, MessageType, Path, Sample, SampleTree, Timestamp, Value};

#[derive(Deserialize)]
struct VectorFile {
    cases: Vec<VectorCase>,
}

#[derive(Deserialize)]
struct VectorCase {
    name: String,
    binary: Option<String>,
    json: Option<String>,
    json_roundtrip: Option<String>,
    protobuf: Option<String>,
}

fn time(seconds: f64) -> Timestamp {
    Timestamp::from_unix_seconds(seconds).unwrap()
}

fn data(path: Path, tree: SampleTree) -> Message {
    Message::data(path, tree)
}

fn typed(message_type: MessageType, path: Path) -> Message {
    Message::new(message_type, path)
}

fn message_for_case(name: &str) -> Message {
    match name {
        "data_null_root" => data(Path::empty(), SampleTree::of_value(Value::Null, None)),
        "data_integer_42_root" => data(
            Path::empty(),
            SampleTree::of_value(Value::Integer(42), None),
        ),
        "data_double_timestamp" => data(
            Path::from(["a"]),
            SampleTree::of_value(Value::Double(1.5), Some(time(1_700_000_000.125))),
        ),
        "data_string_unicode" => data(
            Path::from(["telemetry", "text"]),
            SampleTree::of_value(Value::from("héllo ✓"), None),
        ),
        "data_bytes" => data(
            Path::from(["blob"]),
            SampleTree::of_value(Value::Data(Bytes::from_static(&[0, 1, 2, 0xfe])), None),
        ),
        "data_path_value" => data(
            Path::from(["config"]),
            SampleTree::of_value(Value::Path(Path::from(["uplink", "bitrate"])), None),
        ),
        "data_list_value" => data(
            Path::from(["list"]),
            SampleTree::of_value(
                Value::List(vec![
                    Value::Integer(1),
                    Value::from("two"),
                    Value::Data(Bytes::from_static(&[0])),
                ]),
                None,
            ),
        ),
        "data_map_value" => data(
            Path::from(["map"]),
            SampleTree::of_value(
                Value::map([("alpha", Value::Integer(7)), ("beta", Value::Double(2.5))]),
                None,
            ),
        ),
        "data_nested_tree" => {
            let nested = SampleTree::of_value(
                Value::List(vec![Value::Integer(1), Value::from("a")]),
                Some(time(20.0)),
            );
            let mut child = SampleTree::of_value(Value::from("x"), None);
            child.children.insert("nested".to_owned(), nested);
            let mut root = SampleTree::of_value(Value::Integer(1), Some(time(10.0)));
            root.children.insert("child".to_owned(), child);
            data(Path::from(["root"]), root)
        }
        "data_extended_counts" => {
            let samples = (0..15)
                .map(|index| Sample::new(Value::Integer(index), Some(time(1000.0 + index as f64))))
                .collect();
            let children = (0..15)
                .map(|index| {
                    (
                        format!("child{index:02}"),
                        SampleTree::of_value(
                            Value::Integer(index),
                            Some(time(2000.0 + index as f64)),
                        ),
                    )
                })
                .collect::<BTreeMap<_, _>>();
            data(Path::from(["extended"]), SampleTree::new(samples, children))
        }
        "data_untimed_and_timed_samples" => data(
            Path::from(["history"]),
            SampleTree::new(
                vec![
                    Sample::new(Value::from("late"), Some(time(20.0))),
                    Sample::new(Value::from("untimed"), None),
                    Sample::new(Value::from("early"), Some(time(10.0))),
                ],
                BTreeMap::new(),
            ),
        ),
        "data_all_header_fields" => Message {
            id: Some(5),
            count: Some(1),
            depth: Some(2),
            time: Some(time(3.0)),
            end: Some(time(4.0)),
            ..data(Path::from(["a"]), SampleTree::empty())
        },
        "request_all_fields" => Message {
            id: Some(-7),
            count: Some(123),
            depth: Some(2),
            time: Some(time(1000.5)),
            end: Some(time(2000.25)),
            ..typed(MessageType::Request, Path::from(["sensor", "temperature"]))
        },
        "request_negative_id" => Message {
            id: Some(-1),
            ..typed(MessageType::Request, Path::empty())
        },
        "deletion" => Message {
            count: Some(0),
            depth: Some(0),
            time: Some(time(10.0)),
            end: Some(time(20.0)),
            ..typed(MessageType::Deletion, Path::from(["old"]))
        },
        "subscription_inclusion" => typed(MessageType::SubscriptionInclusion, Path::from(["tm"])),
        "subscription_exclusion" => Message {
            depth: Some(2),
            ..typed(
                MessageType::SubscriptionExclusion,
                Path::from(["tm", "demo"]),
            )
        },
        "subscription_deletion" => Message {
            depth: Some(0),
            ..typed(MessageType::SubscriptionDeletion, Path::from(["tm"]))
        },
        _ => panic!("unknown conformance case {name}"),
    }
}

#[test]
fn python_reference_vectors() {
    let input = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../conformance/vectors/binary.json"
    ))
    .unwrap();
    let vectors: VectorFile = serde_json::from_str(&input).unwrap();
    let encoding = BinaryEncoding::default();
    assert_eq!(vectors.cases.len(), 18);
    for case in vectors.cases {
        let message = message_for_case(&case.name);
        let expected = hex::decode(case.binary.as_deref().unwrap()).unwrap();
        let encoded = encoding.encode(&message).unwrap();
        assert_eq!(
            encoded.as_ref(),
            expected.as_slice(),
            "{} encode",
            case.name
        );
        let decoded = encoding
            .decode(Bytes::from(expected.clone()))
            .unwrap_or_else(|error| panic!("{} decode: {error}", case.name));
        let reencoded = encoding.encode(&decoded).unwrap();
        assert_eq!(
            reencoded.as_ref(),
            expected.as_slice(),
            "{} decode/re-encode",
            case.name
        );
    }
}

fn assert_same_json(actual: &[u8], expected: &str, label: &str) {
    let actual: serde_json::Value = serde_json::from_slice(actual).unwrap();
    let expected: serde_json::Value = serde_json::from_str(expected).unwrap();
    assert_eq!(actual, expected, "{label}");
}

fn verify_json_vectors(path: &str, encoding: &dyn MessageEncoding) {
    let input = std::fs::read_to_string(path).unwrap();
    let vectors: VectorFile = serde_json::from_str(&input).unwrap();
    assert_eq!(vectors.cases.len(), 18);
    for case in vectors.cases {
        let message = message_for_case(&case.name);
        let expected = case.json.as_deref().unwrap();
        let encoded = encoding.encode(&message).unwrap();
        assert_same_json(&encoded, expected, &format!("{} encode", case.name));
        let decoded = encoding
            .decode(Bytes::copy_from_slice(expected.as_bytes()))
            .unwrap_or_else(|error| panic!("{} decode: {error}", case.name));
        let reencoded = encoding.encode(&decoded).unwrap();
        assert_same_json(
            &reencoded,
            case.json_roundtrip.as_deref().unwrap(),
            &format!("{} decode/re-encode", case.name),
        );
    }
}

#[test]
fn java_protobuf_reference_vectors() {
    let input = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../conformance/vectors/protobuf.json"
    ))
    .unwrap();
    let vectors: VectorFile = serde_json::from_str(&input).unwrap();
    let encoding = ProtobufEncoding::default();
    assert_eq!(vectors.cases.len(), 18);
    for case in vectors.cases {
        let message = message_for_case(&case.name);
        let expected = hex::decode(case.protobuf.as_deref().unwrap()).unwrap();
        let encoded = encoding.encode(&message).unwrap();
        assert_eq!(
            encoded.as_ref(),
            expected.as_slice(),
            "{} encode",
            case.name
        );
        let decoded = encoding
            .decode(Bytes::from(expected.clone()))
            .unwrap_or_else(|error| panic!("{} decode: {error}", case.name));
        let reencoded = encoding.encode(&decoded).unwrap();
        assert_eq!(
            reencoded.as_ref(),
            expected.as_slice(),
            "{} decode/re-encode",
            case.name
        );
    }
}

#[test]
fn python_json_reference_vectors() {
    verify_json_vectors(
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../conformance/vectors/json.json"
        ),
        &JsonEncoding::new(),
    );
}

#[test]
fn python_compact_json_reference_vectors() {
    verify_json_vectors(
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../conformance/vectors/compact-json.json"
        ),
        &CompactJsonEncoding::new(),
    );
}
