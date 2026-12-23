use std::collections::BTreeMap;

use serde::Deserialize;
use soil_core::components::{Provider, Storage};
use soil_core::storage::{MemoryStorage, Query};
use soil_core::{Path, Sample, SampleTree, Timestamp, Value};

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

#[test]
fn python_storage_vectors() {
    let input = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../conformance/vectors/storage.json"
    ))
    .unwrap();
    let vectors: VectorFile = serde_json::from_str(&input).unwrap();
    assert_eq!(vectors.cases.len(), 6);
    for case in vectors.cases {
        let storage = MemoryStorage::new();
        let path = Path::from(case.path.clone());
        storage
            .accept_at(
                &tree(&case.tree),
                &path,
                Timestamp::from_unix_seconds(1000.0).unwrap(),
            )
            .unwrap();
        for item in case.queries {
            let actual = storage.read(&query(&item.query, &path)).unwrap();
            assert_eq!(
                actual,
                tree(&item.expected),
                "{} / {}",
                case.name,
                item.name
            );
        }
        if let Some(delete) = case.delete {
            storage.delete(&query(&delete, &path)).unwrap();
            let actual = storage.read(&Query::new(path.clone())).unwrap();
            assert_eq!(
                actual,
                tree(&case.expected_after_delete.unwrap()),
                "{} / delete",
                case.name
            );
        }
    }
}
