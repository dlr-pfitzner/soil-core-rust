use std::collections::BTreeMap;
use std::fs;
use std::path::{Path as FilePath, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use criterion::{BatchSize, Criterion, black_box, criterion_group, criterion_main};
use soil_core::components::Provider;
use soil_core::storage::{FileStorage, Query};
use soil_core::{Path, Sample, SampleTree, Timestamp, Value};

const BASE_MICROS: i64 = 1_700_000_000_000_000;
const HISTORY_SAMPLES: i64 = 10_000;
const DEVICE_COUNT: usize = 100;
const DEVICE_HISTORY: i64 = 300;

#[derive(Clone, Copy)]
struct Config {
    name: &'static str,
    maximum: Option<u64>,
}

const CONFIGS: [Config; 4] = [
    Config {
        name: "unlimited",
        maximum: None,
    },
    Config {
        name: "4kib",
        maximum: Some(4 * 1024),
    },
    Config {
        name: "64kib",
        maximum: Some(64 * 1024),
    },
    Config {
        name: "1mib",
        maximum: Some(1024 * 1024),
    },
];

static NEXT_DIRECTORY: AtomicU64 = AtomicU64::new(0);

struct TestDirectory(PathBuf);

impl TestDirectory {
    fn new() -> Self {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "soil-core-file-storage-baseline-{}-{nonce}-{}",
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
                Some(Timestamp::from_unix_micros(BASE_MICROS + index * 1000)),
            )
        })
        .collect();
    SampleTree::new(samples, BTreeMap::new())
}

fn empty_storage(maximum: Option<u64>) -> (TestDirectory, FileStorage) {
    let temporary = TestDirectory::new();
    let directory = temporary.0.join("data");
    let storage = match maximum {
        Some(maximum) => FileStorage::with_maximum_file_size(directory, maximum).unwrap(),
        None => FileStorage::new(directory),
    };
    (temporary, storage)
}

fn filled_storage(maximum: Option<u64>, count: i64) -> (TestDirectory, FileStorage) {
    let (temporary, storage) = empty_storage(maximum);
    storage
        .accept_at(
            &sample_tree(0, count),
            &Path::from(["device"]),
            Timestamp::from_unix_micros(BASE_MICROS + (count + 1) * 1000),
        )
        .unwrap();
    (temporary, storage)
}

fn device_paths() -> Vec<Path> {
    (0..DEVICE_COUNT)
        .map(|index| Path::from(vec!["devices".to_owned(), format!("device-{index}")]))
        .collect()
}

fn filled_devices(maximum: Option<u64>, paths: &[Path]) -> (TestDirectory, FileStorage) {
    let (temporary, storage) = empty_storage(maximum);
    for path in paths {
        storage
            .accept_at(
                &sample_tree(0, DEVICE_HISTORY),
                path,
                Timestamp::from_unix_micros(BASE_MICROS + (DEVICE_HISTORY + 1) * 1000),
            )
            .unwrap();
    }
    (temporary, storage)
}

fn sample_file_count(directory: &FilePath) -> usize {
    let Ok(entries) = fs::read_dir(directory) else {
        return 0;
    };
    entries
        .filter_map(Result::ok)
        .map(|entry| {
            if entry.file_type().is_ok_and(|file_type| file_type.is_dir()) {
                return sample_file_count(&entry.path());
            }
            let name = entry.file_name();
            let name = name.to_string_lossy();
            usize::from(
                name == "samples.bin" || (name.starts_with("samples-") && name.ends_with(".bin")),
            )
        })
        .sum()
}

fn print_layouts(config: Config, paths: &[Path]) {
    let (temporary, storage) = filled_storage(config.maximum, HISTORY_SAMPLES);
    let files = sample_file_count(&temporary.0);
    eprintln!(
        "baseline layout {}: {files} sample files for {HISTORY_SAMPLES} samples",
        config.name
    );
    drop(storage);
    drop(temporary);

    let (temporary, storage) = filled_devices(config.maximum, paths);
    let files = sample_file_count(&temporary.0);
    eprintln!(
        "baseline devices layout {}: {files} sample files for {DEVICE_COUNT} devices with {DEVICE_HISTORY} samples each",
        config.name
    );
    drop(storage);
    drop(temporary);
}

fn benchmark(criterion: &mut Criterion) {
    let mut group = criterion.benchmark_group("file_storage_baseline");
    group.sample_size(30);
    group.warm_up_time(Duration::from_secs(2));
    group.measurement_time(Duration::from_secs(2));
    let now = Timestamp::from_unix_micros(BASE_MICROS + (HISTORY_SAMPLES + 1) * 1000);
    let paths = device_paths();
    for config in CONFIGS {
        print_layouts(config, &paths);

        let batch = sample_tree(0, HISTORY_SAMPLES);
        let path = Path::from(["device"]);
        group.bench_function(
            format!("{}/batch_append_10000", config.name),
            move |bencher| {
                bencher.iter_batched(
                    || empty_storage(config.maximum),
                    |(temporary, storage)| {
                        storage
                            .accept_at(black_box(&batch), black_box(&path), now)
                            .unwrap();
                        black_box((temporary, storage))
                    },
                    BatchSize::SmallInput,
                )
            },
        );

        let append = sample_tree(HISTORY_SAMPLES, 1);
        let path = Path::from(["device"]);
        group.bench_function(
            format!("{}/append_1_to_10000", config.name),
            move |bencher| {
                bencher.iter_batched(
                    || filled_storage(config.maximum, HISTORY_SAMPLES),
                    |(temporary, storage)| {
                        storage
                            .accept_at(black_box(&append), black_box(&path), now)
                            .unwrap();
                        black_box((temporary, storage))
                    },
                    BatchSize::SmallInput,
                )
            },
        );

        let query = Query::new(Path::from(["device"]));
        group.bench_function(format!("{}/query_all_10000", config.name), move |bencher| {
            bencher.iter_batched(
                || filled_storage(config.maximum, HISTORY_SAMPLES),
                |(temporary, storage)| {
                    let tree = storage.read(black_box(&query)).unwrap();
                    black_box((temporary, tree))
                },
                BatchSize::SmallInput,
            )
        });

        let query = Query::new(Path::from(["device"])).with_count(Some(100));
        group.bench_function(
            format!("{}/query_recent_100", config.name),
            move |bencher| {
                bencher.iter_batched(
                    || filled_storage(config.maximum, HISTORY_SAMPLES),
                    |(temporary, storage)| {
                        let tree = storage.read(black_box(&query)).unwrap();
                        black_box((temporary, tree))
                    },
                    BatchSize::SmallInput,
                )
            },
        );

        let backfill = SampleTree::of_value(
            Value::Integer(-1),
            Some(Timestamp::from_unix_micros(BASE_MICROS - 1000)),
        );
        let path = Path::from(["device"]);
        group.bench_function(
            format!("{}/backfill_1_to_10000", config.name),
            move |bencher| {
                bencher.iter_batched(
                    || filled_storage(config.maximum, HISTORY_SAMPLES),
                    |(temporary, storage)| {
                        storage
                            .accept_at(black_box(&backfill), black_box(&path), now)
                            .unwrap();
                        black_box((temporary, storage))
                    },
                    BatchSize::SmallInput,
                )
            },
        );

        let setup_paths = paths.clone();
        let device_paths = paths.clone();
        let appends = (0..DEVICE_COUNT)
            .map(|_| sample_tree(DEVICE_HISTORY, 1))
            .collect::<Vec<_>>();
        group.bench_function(
            format!("{}/append_100_devices", config.name),
            move |bencher| {
                bencher.iter_batched(
                    || filled_devices(config.maximum, &setup_paths),
                    |(temporary, storage)| {
                        for (path, append) in device_paths.iter().zip(&appends) {
                            storage
                                .accept_at(black_box(append), black_box(path), now)
                                .unwrap();
                        }
                        black_box((temporary, storage))
                    },
                    BatchSize::SmallInput,
                )
            },
        );
    }
    group.finish();
}

criterion_group!(benches, benchmark);
criterion_main!(benches);
