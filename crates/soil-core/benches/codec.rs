use std::collections::BTreeMap;

use bytes::Bytes;
use criterion::{BenchmarkId, Criterion, Throughput, black_box, criterion_group, criterion_main};
use soil_core::encoding::{BinaryEncoding, MessageEncoding};
use soil_core::framing::SyncByteLengthFraming;
use soil_core::{Message, Path, Sample, SampleTree, Timestamp, Value};

fn large_message(children: usize, samples_per_child: usize) -> Message {
    let timestamp = 1_700_000_000_000_000i64;
    let children = (0..children)
        .map(|child_index| {
            let samples = (0..samples_per_child)
                .map(|sample_index| {
                    Sample::new(
                        Value::map([
                            (
                                "temperature",
                                Value::Double(20.0 + sample_index as f64 * 0.1),
                            ),
                            ("status", Value::from(format!("value-{sample_index}"))),
                            (
                                "sequence",
                                Value::List(vec![
                                    Value::Integer(child_index as i64),
                                    Value::Integer(sample_index as i64),
                                    Value::Data(Bytes::from_static(b"abc")),
                                ]),
                            ),
                        ]),
                        Some(Timestamp::from_unix_micros(
                            timestamp + (child_index * samples_per_child + sample_index) as i64,
                        )),
                    )
                })
                .collect();
            (
                format!("node-{child_index:03}"),
                SampleTree::new(samples, BTreeMap::new()),
            )
        })
        .collect();
    Message::data(Path::from(["root"]), SampleTree::new(Vec::new(), children))
}

fn benchmark(criterion: &mut Criterion) {
    let encoding = BinaryEncoding::default();
    let small = Message::value(
        Path::from(["device", "temperature"]),
        Value::Double(21.5),
        Some(Timestamp::from_unix_seconds(1_700_000_000.125).unwrap()),
    );
    let small_encoded = encoding.encode(&small).unwrap();
    let large = large_message(40, 25);
    assert_eq!(large.data.total_samples(), 1000);
    let large_encoded = encoding.encode(&large).unwrap();
    let flat = large_message(1, 1000);
    assert_eq!(flat.data.total_samples(), 1000);
    let flat_encoded = encoding.encode(&flat).unwrap();

    let mut binary = criterion.benchmark_group("binary");
    binary.throughput(Throughput::Elements(1));
    binary.bench_function("encode_small", |bencher| {
        bencher.iter(|| encoding.encode(black_box(&small)).unwrap())
    });
    binary.bench_function("decode_small", |bencher| {
        bencher.iter(|| encoding.decode(black_box(small_encoded.clone())).unwrap())
    });
    binary.throughput(Throughput::Elements(large.data.total_samples() as u64));
    binary.bench_function("encode_large_1000_samples", |bencher| {
        bencher.iter(|| encoding.encode(black_box(&large)).unwrap())
    });
    binary.bench_function("decode_large_1000_samples", |bencher| {
        bencher.iter(|| encoding.decode(black_box(large_encoded.clone())).unwrap())
    });
    binary.bench_function("encode_flat_1000_samples", |bencher| {
        bencher.iter(|| encoding.encode(black_box(&flat)).unwrap())
    });
    binary.bench_function("decode_flat_1000_samples", |bencher| {
        bencher.iter(|| encoding.decode(black_box(flat_encoded.clone())).unwrap())
    });
    binary.finish();

    let mut framing = criterion.benchmark_group("framing");
    for size in [64, 1024, 65_535] {
        let payload = vec![0x5a; size];
        let framing_encoder = SyncByteLengthFraming::default();
        let frame = framing_encoder.encode_frame(&payload).unwrap();
        let data = frame.repeat(128);
        framing.throughput(Throughput::Bytes(data.len() as u64));
        framing.bench_with_input(BenchmarkId::from_parameter(size), &data, |bencher, data| {
            bencher.iter(|| {
                let mut decoder = SyncByteLengthFraming::default();
                black_box(decoder.process_bytes(black_box(data)))
            })
        });
    }
    framing.finish();
}

criterion_group!(benches, benchmark);
criterion_main!(benches);
