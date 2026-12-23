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

fuzz_target!(|data: &[u8]| {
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
});
