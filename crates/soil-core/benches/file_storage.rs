use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use criterion::{BatchSize, Criterion, black_box, criterion_group, criterion_main};
use soil_core::components::Provider;
use soil_core::storage::{FileStorage, Query};
use soil_core::{Path, Sample, SampleTree, Timestamp, Value};

const BASE_MICROS: i64 = 1_700_000_000_000_000;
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

fn empty_storage() -> (TestDirectory, FileStorage) {
    let temporary = TestDirectory::new();
    let storage = FileStorage::new(temporary.0.join("data"));
    (temporary, storage)
}

fn filled_storage(count: i64) -> (TestDirectory, FileStorage) {
    let (temporary, storage) = empty_storage();
    storage
        .accept_at(
            &sample_tree(0, count),
            &Path::from(["a"]),
            Timestamp::from_unix_micros(BASE_MICROS + count + 1000),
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
            |(_temporary, storage)| {
                storage
                    .accept_at(black_box(&batch), black_box(&path), now)
                    .unwrap();
                black_box(storage)
            },
            BatchSize::SmallInput,
        )
    });
    let append = sample_tree(999, 1);
    group.bench_function("append_1", |bencher| {
        bencher.iter_batched(
            || filled_storage(999),
            |(_temporary, storage)| {
                storage
                    .accept_at(black_box(&append), black_box(&path), now)
                    .unwrap();
                black_box(storage)
            },
            BatchSize::SmallInput,
        )
    });
    let query = Query::new(path.clone());
    group.bench_function("query_all_1000", |bencher| {
        bencher.iter_batched(
            || filled_storage(1000),
            |(_temporary, storage)| black_box(storage.read(black_box(&query)).unwrap()),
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
            |(_temporary, storage)| {
                storage
                    .accept_at(black_box(&backfill), black_box(&path), now)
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
