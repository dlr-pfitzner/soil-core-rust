use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use criterion::{BatchSize, Criterion, black_box, criterion_group, criterion_main};
use soil_core::components::Provider;
use soil_core::storage::{FileDurability, FileStorage, Query};
use soil_core::{Path, Sample, SampleTree, Timestamp, Value};

const BASE_MICROS: i64 = 1_700_000_000_000_000;
const SEGMENT_MAXIMUM: u64 = 256;
static NEXT_DIRECTORY: AtomicU64 = AtomicU64::new(0);

struct TestDirectory(PathBuf);

impl TestDirectory {
    fn new() -> Self {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "soil-core-file-storage-bench-{}-{nonce}-{}",
            std::process::id(),
            NEXT_DIRECTORY.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for TestDirectory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn sample_tree(start: i64, count: i64) -> SampleTree {
    let samples = (start..start + count)
        .map(|index| {
            Sample::new(
                Value::Integer(index),
                Some(Timestamp::from_unix_micros(BASE_MICROS + index)),
            )
        })
        .collect();
    SampleTree::new(samples, BTreeMap::new())
}

fn segmented_sample_tree(start: i64, count: i64) -> SampleTree {
    let samples = (start..start + count)
        .map(|index| {
            Sample::new(
                Value::Integer(index),
                Some(Timestamp::from_unix_micros(BASE_MICROS + index * 1000)),
            )
        })
        .collect();
    SampleTree::new(samples, BTreeMap::new())
}

fn empty_storage() -> (TestDirectory, FileStorage) {
    let temporary = TestDirectory::new();
    let storage = FileStorage::new(temporary.0.join("data"));
    (temporary, storage)
}

fn filled_storage(count: i64) -> (TestDirectory, FileStorage) {
    filled_durable_storage(count, FileDurability::BestEffort)
}

fn filled_durable_storage(count: i64, durability: FileDurability) -> (TestDirectory, FileStorage) {
    let temporary = TestDirectory::new();
    let storage = FileStorage::with_durability(temporary.0.join("data"), durability);
    storage
        .accept_at(
            &sample_tree(0, count),
            &Path::from(["a"]),
            Timestamp::from_unix_micros(BASE_MICROS + count + 1000),
        )
        .unwrap();
    (temporary, storage)
}

fn empty_segmented_storage() -> (TestDirectory, FileStorage) {
    let temporary = TestDirectory::new();
    let storage =
        FileStorage::with_maximum_file_size(temporary.0.join("data"), SEGMENT_MAXIMUM).unwrap();
    (temporary, storage)
}

fn filled_segmented_storage(count: i64) -> (TestDirectory, FileStorage) {
    let (temporary, storage) = empty_segmented_storage();
    storage
        .accept_at(
            &segmented_sample_tree(0, count),
            &Path::from(["a"]),
            Timestamp::from_unix_micros(BASE_MICROS + count * 1000 + 1000),
        )
        .unwrap();
    (temporary, storage)
}

fn benchmark(criterion: &mut Criterion) {
    let mut group = criterion.benchmark_group("file_storage");
    let path = Path::from(["a"]);
    let now = Timestamp::from_unix_micros(BASE_MICROS + 10_000);
    let batch = sample_tree(0, 1000);
    group.bench_function("batch_append_1000", |bencher| {
        bencher.iter_batched(
            empty_storage,
            |(temporary, storage)| {
                storage
                    .accept_at(black_box(&batch), black_box(&path), now)
                    .unwrap();
                black_box((temporary, storage))
            },
            BatchSize::SmallInput,
        )
    });
    let append = sample_tree(999, 1);
    group.bench_function("append_1", |bencher| {
        bencher.iter_batched(
            || filled_storage(999),
            |(temporary, storage)| {
                storage
                    .accept_at(black_box(&append), black_box(&path), now)
                    .unwrap();
                black_box((temporary, storage))
            },
            BatchSize::SmallInput,
        )
    });
    for (name, durability) in [
        ("best_effort", FileDurability::BestEffort),
        ("sync_files", FileDurability::SyncFiles),
        ("sync_directories", FileDurability::SyncFilesAndDirectories),
    ] {
        group.bench_function(format!("durability_{name}_append_1"), |bencher| {
            bencher.iter_batched(
                || filled_durable_storage(999, durability),
                |(temporary, storage)| {
                    storage
                        .accept_at(black_box(&append), black_box(&path), now)
                        .unwrap();
                    black_box((temporary, storage))
                },
                BatchSize::SmallInput,
            )
        });
    }
    let query = Query::new(path.clone());
    group.bench_function("query_all_1000", |bencher| {
        bencher.iter_batched(
            || filled_storage(1000),
            |(temporary, storage)| {
                let tree = storage.read(black_box(&query)).unwrap();
                black_box((temporary, tree))
            },
            BatchSize::SmallInput,
        )
    });
    let backfill = SampleTree::of_value(
        Value::Integer(-1),
        Some(Timestamp::from_unix_micros(BASE_MICROS - 1)),
    );
    group.bench_function("backfill_rewrite_1000", |bencher| {
        bencher.iter_batched(
            || filled_storage(1000),
            |(temporary, storage)| {
                storage
                    .accept_at(black_box(&backfill), black_box(&path), now)
                    .unwrap();
                black_box((temporary, storage))
            },
            BatchSize::SmallInput,
        )
    });
    for (name, durability) in [
        ("best_effort", FileDurability::BestEffort),
        ("sync_files", FileDurability::SyncFiles),
        ("sync_directories", FileDurability::SyncFilesAndDirectories),
    ] {
        group.bench_function(format!("durability_{name}_backfill_1000"), |bencher| {
            bencher.iter_batched(
                || filled_durable_storage(1000, durability),
                |(temporary, storage)| {
                    storage
                        .accept_at(black_box(&backfill), black_box(&path), now)
                        .unwrap();
                    black_box((temporary, storage))
                },
                BatchSize::SmallInput,
            )
        });
    }
    let segmented_batch = segmented_sample_tree(0, 1000);
    group.bench_function("segmented_batch_append_1000", |bencher| {
        bencher.iter_batched(
            empty_segmented_storage,
            |(temporary, storage)| {
                storage
                    .accept_at(black_box(&segmented_batch), black_box(&path), now)
                    .unwrap();
                black_box((temporary, storage))
            },
            BatchSize::SmallInput,
        )
    });
    let segmented_append = segmented_sample_tree(999, 1);
    group.bench_function("segmented_append_1", |bencher| {
        bencher.iter_batched(
            || filled_segmented_storage(999),
            |(temporary, storage)| {
                storage
                    .accept_at(black_box(&segmented_append), black_box(&path), now)
                    .unwrap();
                black_box((temporary, storage))
            },
            BatchSize::SmallInput,
        )
    });
    group.bench_function("segmented_query_all_1000", |bencher| {
        bencher.iter_batched(
            || filled_segmented_storage(1000),
            |(temporary, storage)| {
                let tree = storage.read(black_box(&query)).unwrap();
                black_box((temporary, tree))
            },
            BatchSize::SmallInput,
        )
    });
    let selective_query = Query::new(path.clone()).with_count(Some(100));
    group.bench_function("segmented_query_recent_100", |bencher| {
        bencher.iter_batched(
            || filled_segmented_storage(1000),
            |(temporary, storage)| {
                let tree = storage.read(black_box(&selective_query)).unwrap();
                black_box((temporary, tree))
            },
            BatchSize::SmallInput,
        )
    });
    group.bench_function("segmented_backfill_1000", |bencher| {
        bencher.iter_batched(
            || filled_segmented_storage(1000),
            |(temporary, storage)| {
                storage
                    .accept_at(black_box(&backfill), black_box(&path), now)
                    .unwrap();
                black_box((temporary, storage))
            },
            BatchSize::SmallInput,
        )
    });
    group.finish();
}

criterion_group!(benches, benchmark);
criterion_main!(benches);
