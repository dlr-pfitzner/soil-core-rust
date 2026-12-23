use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::Deserialize;
use soil_core::components::Storage;
use soil_core::storage::{FileStorage, MemoryStorage, Query};
use soil_core::{Path, Sample, SampleTree, Timestamp, Value};

static NEXT_DIRECTORY: AtomicU64 = AtomicU64::new(0);

struct TestDirectory(PathBuf);

impl TestDirectory {
    fn new() -> Self {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "soil-core-storage-conformance-{}-{nonce}-{}",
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

#[derive(Deserialize)]
struct VectorFile {
    cases: Vec<StorageCase>,
}

#[derive(Deserialize)]
struct StorageCase {
    name: String,
    path: Vec<String>,
    tree: TreeData,
    queries: Vec<QueryCase>,
    delete: Option<QueryData>,
    expected_after_delete: Option<TreeData>,
}

#[derive(Deserialize)]
struct QueryCase {
    name: String,
    #[serde(flatten)]
    query: QueryData,
    expected: TreeData,
}

#[derive(Deserialize, Clone)]
struct QueryData {
    start: Option<f64>,
    end: Option<f64>,
    depth: Option<u64>,
    count: Option<u64>,
}

#[derive(Deserialize)]
struct TreeData {
    #[serde(default)]
    samples: Vec<SampleData>,
    #[serde(default)]
    children: BTreeMap<String, TreeData>,
}

#[derive(Deserialize)]
struct SampleData {
    value: i64,
    time: Option<f64>,
}

fn timestamp(value: Option<f64>) -> Option<Timestamp> {
    value.map(|value| Timestamp::from_unix_seconds(value).unwrap())
}

fn tree(data: &TreeData) -> SampleTree {
    let samples = data
        .samples
        .iter()
        .map(|sample| Sample {
            value: Value::Integer(sample.value),
            timestamp: timestamp(sample.time),
        })
        .collect();
    let children = data
        .children
        .iter()
        .map(|(name, child)| (name.clone(), tree(child)))
        .collect();
    SampleTree::new(samples, children)
}

fn query(data: &QueryData, path: &Path) -> Query {
    Query::new(path.clone())
        .with_range(timestamp(data.start), timestamp(data.end))
        .with_depth(data.depth)
        .with_count(data.count)
}

fn accept_case(case: &StorageCase, storage: &dyn Storage) {
    storage
        .accept(&tree(&case.tree), &Path::from(case.path.clone()))
        .unwrap();
}

fn verify_case(case: &StorageCase, storage: &dyn Storage) {
    let path = Path::from(case.path.clone());
    for item in &case.queries {
        let actual = storage.read(&query(&item.query, &path)).unwrap();
        assert_eq!(
            actual,
            tree(&item.expected),
            "{} / {}",
            case.name,
            item.name
        );
    }
    if let Some(delete) = &case.delete {
        storage.delete(&query(delete, &path)).unwrap();
        let actual = storage.read(&Query::new(path)).unwrap();
        assert_eq!(
            actual,
            tree(case.expected_after_delete.as_ref().unwrap()),
            "{} / delete",
            case.name
        );
    }
}

#[test]
fn python_storage_vectors() {
    let input = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../conformance/vectors/storage.json"
    ))
    .unwrap();
    let vectors: VectorFile = serde_json::from_str(&input).unwrap();
    assert_eq!(vectors.cases.len(), 6);
    for case in &vectors.cases {
        let memory = MemoryStorage::new();
        accept_case(case, &memory);
        verify_case(case, &memory);

        for maximum_file_size in [None, Some(40)] {
            let temporary = TestDirectory::new();
            let directory = temporary.0.join("data");
            let file = match maximum_file_size {
                Some(maximum) => FileStorage::with_maximum_file_size(&directory, maximum).unwrap(),
                None => FileStorage::new(&directory),
            };
            accept_case(case, &file);
            drop(file);
            let reopened = match maximum_file_size {
                Some(maximum) => FileStorage::with_maximum_file_size(&directory, maximum).unwrap(),
                None => FileStorage::new(&directory),
            };
            verify_case(case, &reopened);
        }
    }
}
