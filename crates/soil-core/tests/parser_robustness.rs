use std::panic::catch_unwind;

use bytes::Bytes;
use soil_core::encoding::{BinaryEncoding, CompactJsonEncoding, JsonEncoding, MessageEncoding};
use soil_core::framing::SyncByteLengthFraming;
use soil_core::{Message, Path, SampleTree, Timestamp, Value};

fn pseudo_random(length: usize, mut state: u64) -> Vec<u8> {
    (0..length)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 24) as u8
        })
        .collect()
}

fn assert_no_panic(data: &[u8]) {
    let decoded = catch_unwind(|| {
        let _ = BinaryEncoding::default().decode(Bytes::copy_from_slice(data));
    });
    assert!(decoded.is_ok(), "binary decoder panicked for {data:02x?}");

    let json = catch_unwind(|| {
        let encoding = JsonEncoding::new();
        let _ = encoding.decode(Bytes::copy_from_slice(data));
        let _ = encoding.decode_value(Bytes::copy_from_slice(data));
        let compact = CompactJsonEncoding::new();
        let _ = compact.decode(Bytes::copy_from_slice(data));
        let _ = compact.decode_value(Bytes::copy_from_slice(data));
    });
    assert!(json.is_ok(), "JSON decoder panicked for {data:02x?}");

    let framed = catch_unwind(|| {
        let mut framing = SyncByteLengthFraming::default();
        let _ = framing.process_bytes(data);
    });
    assert!(framed.is_ok(), "framing panicked for {data:02x?}");
}

#[test]
fn arbitrary_inputs_do_not_panic() {
    for index in 0..512usize {
        let data = pseudo_random(index % 130, index as u64 + 1);
        assert_no_panic(&data);
    }
    for sync_length in [1usize, 2, 7] {
        let data = pseudo_random(256, sync_length as u64);
        let result = catch_unwind(|| {
            let mut framing = SyncByteLengthFraming::new(vec![0xaa; sync_length], 32).unwrap();
            let _ = framing.process_bytes(&data);
        });
        assert!(result.is_ok());
    }
}

#[test]
fn every_strict_prefix_of_a_complex_message_is_rejected() {
    let encoding = BinaryEncoding::default();
    let mut tree = SampleTree::of_value(
        Value::String("hello".to_owned()),
        Some(Timestamp::from_unix_micros(1_700_000_000_000_000)),
    );
    tree.children.insert(
        "child".to_owned(),
        SampleTree::of_value(
            Value::List(vec![Value::Integer(1), Value::Null]),
            Some(Timestamp::from_unix_micros(1_700_000_000_000_001)),
        ),
    );
    let mut message = Message::data(Path::from(["a", "b"]), tree);
    message.id = Some(-7);
    message.count = Some(3);
    message.depth = Some(2);
    message.time = Some(Timestamp::from_unix_micros(1_700_000_000_000_000));
    message.end = Some(Timestamp::from_unix_micros(1_700_000_000_000_001));
    let encoded = encoding.encode(&message).unwrap();
    for end in 0..encoded.len() {
        assert!(
            encoding
                .decode(Bytes::copy_from_slice(&encoded[..end]))
                .is_err(),
            "accepted strict prefix of length {end}"
        );
    }
    assert_eq!(encoding.decode(encoded).unwrap(), message);
}

#[test]
fn overlong_varints_are_accepted_and_reencoded_canonically() {
    let encoding = BinaryEncoding::default();
    let expected = Message::request(Path::empty());
    for encoded in [
        vec![0x20, 0x80, 0x00],
        vec![0x20, 0x80, 0x80, 0x00],
        vec![0x20, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x00],
    ] {
        let decoded = encoding.decode(Bytes::from(encoded)).unwrap();
        assert_eq!(decoded, expected);
        assert_eq!(encoding.encode(&decoded).unwrap().as_ref(), &[0x20, 0x00]);
    }
}

#[test]
fn varint_upper_boundaries_round_trip() {
    let encoding = BinaryEncoding::default();
    let mut message = Message::request(Path::empty());
    message.id = Some(i64::MIN);
    message.count = Some(u64::MAX);
    message.depth = Some(u64::MAX);
    let encoded = encoding.encode(&message).unwrap();
    assert_eq!(encoding.decode(encoded).unwrap(), message);
}

#[test]
fn impossible_counts_and_excess_nesting_are_rejected() {
    let encoding = BinaryEncoding::default();
    assert!(encoding.decode(Bytes::from_static(&[0x00, 0x7f])).is_err());

    let value = Value::List(vec![Value::List(vec![Value::Null])]);
    let encoded = encoding.encode_value(&value).unwrap();
    assert!(BinaryEncoding::new(0).decode_value(encoded).is_err());
}

#[test]
fn every_two_part_fragmentation_preserves_frames_and_payload_sync_bytes() {
    let framing = SyncByteLengthFraming::default();
    let first = framing.encode_frame(b"\xaa\x55\x00\xaa\x55").unwrap();
    let second = framing.encode_frame(b"").unwrap();
    let third = framing.encode_frame(b"tail").unwrap();
    let data = [first.as_ref(), second.as_ref(), third.as_ref()].concat();
    for split in 0..=data.len() {
        let mut decoder = SyncByteLengthFraming::default();
        let mut frames = decoder.process_bytes(&data[..split]);
        frames.extend(decoder.process_bytes(&data[split..]));
        assert_eq!(
            frames,
            vec![
                Bytes::from_static(b"\xaa\x55\x00\xaa\x55"),
                Bytes::from_static(b""),
                Bytes::from_static(b"tail"),
            ],
            "split {split}"
        );
        assert!(decoder.is_empty(), "split {split}");
    }
}

#[test]
fn invalid_length_resynchronizes_at_the_next_valid_frame() {
    let mut framing = SyncByteLengthFraming::new(vec![0xaa, 0x55], 2).unwrap();
    let valid = framing.encode_frame(b"ok").unwrap();
    let mut data = vec![0xaa, 0x55, 0x00, 0x03, 0xff];
    data.extend_from_slice(&valid);
    assert_eq!(
        framing.process_bytes(&data),
        vec![Bytes::from_static(b"ok")]
    );
}

#[test]
fn incomplete_frames_remain_buffered_until_their_payload_arrives() {
    let framing = SyncByteLengthFraming::default();
    let encoded = framing.encode_frame(b"payload").unwrap();
    let mut decoder = SyncByteLengthFraming::default();
    assert!(decoder.process_bytes(&encoded[..6]).is_empty());
    assert!(decoder.buffered_bytes() > 0);
    assert_eq!(
        decoder.process_bytes(&encoded[6..]),
        vec![Bytes::from_static(b"payload")]
    );
    assert!(decoder.is_empty());
}

#[test]
fn custom_sync_sequences_and_empty_payloads_round_trip() {
    let framing = SyncByteLengthFraming::new(vec![0x00, 0xff, 0x00], 32).unwrap();
    let encoded = framing.encode_frame(b"\x00\xff\x00body").unwrap();
    let mut decoder = SyncByteLengthFraming::new(vec![0x00, 0xff, 0x00], 32).unwrap();
    assert_eq!(
        decoder.process_bytes(&encoded),
        vec![Bytes::from_static(b"\x00\xff\x00body")]
    );
    let empty = framing.encode_frame(b"").unwrap();
    assert_eq!(decoder.process_bytes(&empty), vec![Bytes::from_static(b"")]);
}
