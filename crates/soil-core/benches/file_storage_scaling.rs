use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use criterion::{BatchSize, Criterion, black_box, criterion_group, criterion_main};
use soil_core::storage::FileStorage;
use soil_core::{Path, SampleTree, Timestamp, Value};

const BASE_MICROS: i64 = 1_700_000_000_000_000;
const DEVICE_COUNTS: [usize; 3] = [100, 1_000, 10_000];

static NEXT_DIRECTORY: AtomicU64 = AtomicU64::new(0);

struct TestDirectory(PathBuf);

impl TestDirectory {
    fn new() -> Self {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "soil-core-file-storage-scaling-{}-{nonce}-{}",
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

fn empty_storage() -> (TestDirectory, FileStorage) {
    let temporary = TestDirectory::new();
    let storage = FileStorage::new(temporary.0.join("data"));
    (temporary, storage)
}

fn device_paths(count: usize) -> Vec<Path> {
    (0..count)
        .map(|index| Path::from(vec!["devices".to_owned(), format!("device-{index}")]))
        .collect()
}

fn sample(value: i64, offset_micros: i64) -> SampleTree {
    SampleTree::of_value(
        Value::Integer(value),
        Some(Timestamp::from_unix_micros(BASE_MICROS + offset_micros)),
    )
}

fn filled_devices(
    paths: &[Path],
    initial: &SampleTree,
    now: Timestamp,
) -> (TestDirectory, FileStorage) {
    let (temporary, storage) = empty_storage();
    for path in paths {
        storage.accept_at(initial, path, now).unwrap();
    }
    (temporary, storage)
}

fn append_devices(storage: &FileStorage, paths: &[Path], append: &SampleTree, now: Timestamp) {
    for path in paths {
        storage
            .accept_at(black_box(append), black_box(path), now)
            .unwrap();
    }
}

fn benchmark(criterion: &mut Criterion) {
    let mut group = criterion.benchmark_group("file_storage_scaling");
    group.sample_size(10);
    group.warm_up_time(Duration::from_secs(1));
    group.measurement_time(Duration::from_secs(2));

    let now = Timestamp::from_unix_micros(BASE_MICROS + 2_000);
    for count in DEVICE_COUNTS {
        let paths = device_paths(count);
        let initial = sample(0, 0);
        let append = sample(1, 1_000);

        let cold_paths = paths.clone();
        let cold_append = append.clone();
        group.bench_function(format!("cold_append_{count}_devices"), move |bencher| {
            bencher.iter_batched(
                empty_storage,
                |(temporary, storage)| {
                    append_devices(&storage, &cold_paths, &cold_append, now);
                    black_box((temporary, storage))
                },
                BatchSize::LargeInput,
            )
        });

        let setup_paths = paths.clone();
        let setup_initial = initial.clone();
        let warm_paths = paths.clone();
        let warm_append = append.clone();
        group.bench_function(format!("warm_append_{count}_devices"), move |bencher| {
            bencher.iter_batched(
                || filled_devices(&setup_paths, &setup_initial, now),
                |(temporary, storage)| {
                    append_devices(&storage, &warm_paths, &warm_append, now);
                    black_box((temporary, storage))
                },
                BatchSize::LargeInput,
            )
        });
    }
    group.finish();
}

criterion_group!(benches, benchmark);
criterion_main!(benches);
