#![no_main]

use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use libfuzzer_sys::fuzz_target;
use soil_core::components::{Provider, Receiver};
use soil_core::storage::{FileStorage, Query};
use soil_core::{Path, SampleTree, Timestamp, Value};

static NEXT_DIRECTORY: AtomicU64 = AtomicU64::new(0);

struct TestDirectory(PathBuf);

impl TestDirectory {
    fn new() -> Self {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "soil-core-file-storage-fuzz-{}-{nonce}-{}",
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

fn exercise_single_file(data: &[u8]) {
    let directory = TestDirectory::new();
    let node = directory.0.join("node");
    fs::create_dir(&node).unwrap();
    let file = node.join("samples.bin");
    fs::write(&file, data).unwrap();

    let storage = FileStorage::new(&directory.0);
    let path = Path::from(["node"]);
    let query = Query::new(path.clone());
    let readable = storage.read(&query).is_ok();
    let _ = storage.accept(
        &SampleTree::of_value(
            Value::Integer(1),
            Some(Timestamp::from_unix_micros(1_700_000_000_000_000)),
        ),
        &path,
    );
    if !readable {
        assert_eq!(fs::read(&file).unwrap(), data);
        assert_eq!(fs::read_dir(&node).unwrap().count(), 1);
    }
    let _ = storage.read(&query);
}

fn exercise_segments(data: &[u8]) {
    let directory = TestDirectory::new();
    let node = directory.0.join("node");
    fs::create_dir(&node).unwrap();
    let first = node.join("samples.bin");
    let newest = node.join("samples-1700000000.000.bin");
    let newest_data = data.iter().rev().copied().collect::<Vec<_>>();
    fs::write(&first, data).unwrap();
    fs::write(&newest, &newest_data).unwrap();

    let storage = FileStorage::new(&directory.0);
    let path = Path::from(["node"]);
    let _ = storage.read(&Query::new(path.clone()));
    let newest_query = Query::new(path.clone()).with_range(
        Some(Timestamp::from_unix_seconds(1_700_000_000.0).unwrap()),
        None,
    );
    let newest_readable = storage.read(&newest_query).is_ok();
    let result = storage.accept(
        &SampleTree::of_value(
            Value::Integer(1),
            Some(Timestamp::from_unix_micros(Timestamp::MAX_UNIX_MICROS)),
        ),
        &path,
    );
    if newest_readable {
        result.unwrap();
        assert_eq!(fs::read(&first).unwrap(), data);
    } else {
        assert!(result.is_err());
        assert_eq!(fs::read(&first).unwrap(), data);
        assert_eq!(fs::read(&newest).unwrap(), newest_data);
    }
    assert_eq!(fs::read_dir(&node).unwrap().count(), 2);
    let _ = storage.read(&Query::new(path));
}

fuzz_target!(|data: &[u8]| {
    exercise_single_file(data);
    exercise_segments(data);
});
