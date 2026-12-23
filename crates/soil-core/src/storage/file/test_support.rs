use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::components::Provider;
use crate::storage::{FileStorage, Query};
use crate::{Path, Sample, SampleTree, Timestamp, Value};

static NEXT_DIRECTORY: AtomicU64 = AtomicU64::new(0);

pub(super) struct TestDirectory {
    root: PathBuf,
}

impl TestDirectory {
    pub(super) fn new() -> Self {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = std::env::temp_dir().join(format!(
            "soil-core-file-storage-{}-{nonce}-{}",
            std::process::id(),
            NEXT_DIRECTORY.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&root).unwrap();
        Self { root }
    }

    pub(super) fn storage_directory(&self) -> PathBuf {
        self.root.join("data")
    }
}

impl Drop for TestDirectory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

pub(super) fn time(seconds: f64) -> Timestamp {
    Timestamp::from_unix_seconds(seconds).unwrap()
}

pub(super) fn values(storage: &FileStorage, path: &Path) -> Vec<Value> {
    let tree = storage
        .read(&Query::new(path.clone()).with_depth(Some(0)))
        .unwrap();
    tree.samples
        .iter()
        .rev()
        .map(|sample| sample.value.clone())
        .collect()
}

pub(super) fn pruned(tree: &SampleTree) -> SampleTree {
    let children = tree
        .children
        .iter()
        .map(|(name, child)| (name.clone(), pruned(child)))
        .filter(|(_, child)| !child.samples.is_empty() || !child.children.is_empty())
        .collect::<BTreeMap<_, _>>();
    SampleTree::new(tree.samples.clone(), children)
}

pub(super) fn example_tree() -> SampleTree {
    SampleTree::new(
        (1..=5)
            .map(|value| Sample::new(Value::Integer(value), Some(time(value as f64))))
            .collect(),
        BTreeMap::from([(
            "a".to_owned(),
            SampleTree::new(
                vec![
                    Sample::new(Value::from("x"), Some(time(2.0))),
                    Sample::new(Value::from("y"), Some(time(4.0))),
                ],
                BTreeMap::from([(
                    "b".to_owned(),
                    SampleTree::of_value(Value::Integer(9), Some(time(3.0))),
                )]),
            ),
        )]),
    )
}
