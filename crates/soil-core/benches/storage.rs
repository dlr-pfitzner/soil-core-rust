use std::collections::BTreeMap;

use criterion::{BatchSize, Criterion, black_box, criterion_group, criterion_main};
use soil_core::components::{Provider, Storage};
use soil_core::storage::{MemoryStorage, Query};
use soil_core::{Path, Sample, SampleTree, Timestamp, Value};

fn sample_tree(count: i64) -> SampleTree {
    let samples = (0..count)
        .map(|index| {
            Sample::new(
                Value::Integer(index),
                Some(Timestamp::from_unix_micros(1_700_000_000_000_000 + index)),
            )
        })
        .collect();
    SampleTree::new(samples, BTreeMap::new())
}

fn filled_storage(count: i64) -> MemoryStorage {
    let storage = MemoryStorage::new();
    storage
        .accept_at(
            &sample_tree(count),
            &Path::from(["a"]),
            Timestamp::from_unix_micros(1_800_000_000_000_000),
        )
        .unwrap();
    storage
}

fn benchmark(criterion: &mut Criterion) {
    let mut group = criterion.benchmark_group("storage");
    let tree = sample_tree(1000);
    let now = Timestamp::from_unix_micros(1_800_000_000_000_000);
    group.bench_function("batch_write_1000", |bencher| {
        bencher.iter(|| {
            let storage = MemoryStorage::new();
            storage
                .accept_at(black_box(&tree), black_box(&Path::from(["a"])), now)
                .unwrap();
            black_box(storage)
        })
    });
    group.bench_function("query_all_1000", |bencher| {
        bencher.iter_batched(
            || filled_storage(1000),
            |storage| {
                black_box(
                    storage
                        .read(black_box(&Query::new(Path::from(["a"]))))
                        .unwrap(),
                )
            },
            BatchSize::SmallInput,
        )
    });
    group.bench_function("delete_all_1000", |bencher| {
        bencher.iter_batched(
            || filled_storage(1000),
            |storage| {
                storage
                    .delete(black_box(&Query::new(Path::from(["a"]))))
                    .unwrap();
                black_box(storage)
            },
            BatchSize::SmallInput,
        )
    });
    group.bench_function("delete_newest_1000", |bencher| {
        bencher.iter_batched(
            || filled_storage(1000),
            |storage| {
                storage
                    .delete(black_box(
                        &Query::new(Path::from(["a"])).with_count(Some(1)),
                    ))
                    .unwrap();
                black_box(storage)
            },
            BatchSize::SmallInput,
        )
    });
    group.finish();
}

criterion_group!(benches, benchmark);
criterion_main!(benches);
