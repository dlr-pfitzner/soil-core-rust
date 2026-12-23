use std::cmp::Ordering;
use std::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};

use crate::components::{Provider, Receiver, Storage};
use crate::data::compare_timestamps;
use crate::storage::node::{delete_node, merge_history, read_node, stamp_tree};
use crate::storage::{Query, StorageError};
use crate::{Path, SampleTree, Timestamp};

pub struct SharedStorage<const HISTORY: bool> {
    core: RwLock<StorageCore>,
}

pub type MemoryStorage = SharedStorage<true>;
pub type CurrentStateStorage = SharedStorage<false>;

impl<const HISTORY: bool> SharedStorage<HISTORY> {
    pub fn new() -> Self {
        Self {
            core: RwLock::new(StorageCore {
                root: SampleTree::empty(),
                keep_history: HISTORY,
            }),
        }
    }

    pub fn accept_at(
        &self,
        tree: &SampleTree,
        path: &Path,
        now: Timestamp,
    ) -> Result<(), StorageError> {
        self.write_core()?.accept(tree, path, now);
        Ok(())
    }

    fn read_core(&self) -> Result<RwLockReadGuard<'_, StorageCore>, StorageError> {
        self.core.read().map_err(|_| StorageError::Poisoned)
    }

    fn write_core(&self) -> Result<RwLockWriteGuard<'_, StorageCore>, StorageError> {
        self.core.write().map_err(|_| StorageError::Poisoned)
    }
}

impl<const HISTORY: bool> Default for SharedStorage<HISTORY> {
    fn default() -> Self {
        Self::new()
    }
}

impl<const HISTORY: bool> Receiver for SharedStorage<HISTORY> {
    fn accept(&self, tree: &SampleTree, path: &Path) -> Result<(), StorageError> {
        self.accept_at(tree, path, Timestamp::now())
    }
}

impl<const HISTORY: bool> Provider for SharedStorage<HISTORY> {
    fn read(&self, query: &Query) -> Result<SampleTree, StorageError> {
        let core = self.read_core()?;
        Ok(core
            .root
            .existing_node(&query.path)
            .map(|node| read_node(node, query, query.depth))
            .unwrap_or_else(SampleTree::empty))
    }
}

impl<const HISTORY: bool> Storage for SharedStorage<HISTORY> {
    fn delete(&self, query: &Query) -> Result<(), StorageError> {
        let mut core = self.write_core()?;
        if let Some(node) = core.root.existing_node_mut(&query.path) {
            delete_node(node, query, query.depth);
        }
        Ok(())
    }
}

struct StorageCore {
    root: SampleTree,
    keep_history: bool,
}

impl StorageCore {
    fn accept(&mut self, tree: &SampleTree, path: &Path, now: Timestamp) {
        let keep_history = self.keep_history;
        let mut stamped = stamp_tree(tree, now);
        if keep_history {
            stamped.canonicalize();
        }
        let target = self.root.find_or_create_node_mut(path);
        if keep_history {
            merge_history(target, &stamped);
        } else {
            merge_current(target, &stamped);
        }
    }
}

fn merge_current(target: &mut SampleTree, added: &SampleTree) {
    if let Some(newest) = added
        .samples
        .iter()
        .max_by(|left, right| compare_timestamps(left.timestamp, right.timestamp))
    {
        let replace = target.samples.first().is_none_or(|current| {
            compare_timestamps(newest.timestamp, current.timestamp) != Ordering::Less
        });
        if replace {
            target.samples.clear();
            target.samples.push(newest.clone());
        }
    }
    for (name, child) in &added.children {
        merge_current(target.children.entry(name.clone()).or_default(), child);
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::{CurrentStateStorage, MemoryStorage};
    use crate::components::{Provider, Receiver, Storage};
    use crate::storage::Query;
    use crate::storage::node::select_samples;
    use crate::{Path, Sample, SampleTree, Timestamp, Value};

    fn time(seconds: i64) -> Timestamp {
        Timestamp::from_unix_micros(seconds * 1_000_000)
    }

    #[test]
    fn history_queries_and_delete() {
        let storage = MemoryStorage::new();
        let tree = SampleTree::new(
            vec![
                Sample::new(Value::Integer(1), Some(time(1))),
                Sample::new(Value::Integer(2), Some(time(2))),
                Sample::new(Value::Integer(3), Some(time(3))),
            ],
            BTreeMap::new(),
        );
        storage.accept(&tree, &Path::from(["a"])).unwrap();

        let all = storage.read(&Query::new(Path::from(["a"]))).unwrap();
        assert_eq!(
            all.samples
                .iter()
                .map(|sample| sample.value.clone())
                .collect::<Vec<_>>(),
            vec![Value::Integer(3), Value::Integer(2), Value::Integer(1)]
        );
        let ascending = storage
            .read(
                &Query::new(Path::from(["a"]))
                    .with_range(Some(time(1)), Some(time(3)))
                    .with_count(Some(1)),
            )
            .unwrap();
        assert_eq!(ascending.samples[0].value, Value::Integer(2));
        let descending = storage
            .read(&Query::new(Path::from(["a"])).with_range(Some(time(3)), Some(time(1))))
            .unwrap();
        assert_eq!(descending.samples.len(), 2);
        assert_eq!(descending.samples[0].value, Value::Integer(2));

        storage
            .delete(&Query::new(Path::from(["a"])).with_count(Some(1)))
            .unwrap();
        let remaining = storage.read(&Query::new(Path::from(["a"]))).unwrap();
        assert_eq!(remaining.samples.len(), 2);
        assert_eq!(remaining.samples[0].value, Value::Integer(2));
    }

    #[test]
    fn current_state_keeps_only_the_newest_sample() {
        let storage = CurrentStateStorage::new();
        let path = Path::from(["device"]);
        storage
            .accept_at(
                &SampleTree::of_value(Value::Integer(2), Some(time(2))),
                &path,
                time(100),
            )
            .unwrap();
        storage
            .accept_at(
                &SampleTree::of_value(Value::Integer(1), Some(time(1))),
                &path,
                time(100),
            )
            .unwrap();
        storage
            .accept_at(
                &SampleTree::of_value(Value::Integer(3), None),
                &path,
                time(100),
            )
            .unwrap();
        let result = storage.read(&Query::new(path.clone())).unwrap();
        assert_eq!(result.samples.len(), 1);
        assert_eq!(result.samples[0].value, Value::Integer(3));
        assert_eq!(result.samples[0].timestamp, Some(time(100)));
        storage
            .accept_at(
                &SampleTree::of_value(Value::Integer(4), Some(time(100))),
                &path,
                time(100),
            )
            .unwrap();
        let result = storage.read(&Query::new(path)).unwrap();
        assert_eq!(result.samples[0].value, Value::Integer(4));
    }

    #[test]
    fn untimed_samples_are_end_of_time() {
        let samples = vec![
            Sample::new(Value::Integer(1), Some(time(1))),
            Sample::new(Value::Integer(2), Some(time(2))),
            Sample::new(Value::Integer(3), None),
        ];
        let all = select_samples(&samples, None, None, None);
        assert_eq!(
            all.iter()
                .map(|sample| sample.value.clone())
                .collect::<Vec<_>>(),
            vec![Value::Integer(3), Value::Integer(2), Value::Integer(1)]
        );
        let ascending = select_samples(&samples, Some(time(0)), None, None);
        assert_eq!(
            ascending
                .iter()
                .map(|sample| sample.value.clone())
                .collect::<Vec<_>>(),
            vec![Value::Integer(1), Value::Integer(2), Value::Integer(3)]
        );
        let bounded = select_samples(&samples, None, Some(time(2)), None);
        assert_eq!(bounded.len(), 2);
        assert!(bounded.iter().all(|sample| sample.timestamp.is_some()));
    }

    #[test]
    fn depth_and_count_zero_preserve_structure() {
        let storage = MemoryStorage::new();
        let mut tree = SampleTree::of_value(Value::Integer(1), Some(time(1)));
        tree.children.insert(
            "child".to_owned(),
            SampleTree::of_value(Value::Integer(2), Some(time(2))),
        );
        storage.accept(&tree, &Path::empty()).unwrap();
        let result = storage
            .read(
                &Query::new(Path::empty())
                    .with_depth(Some(0))
                    .with_count(Some(0)),
            )
            .unwrap();
        assert!(result.samples.is_empty());
        assert!(result.children.is_empty());
        let result = storage
            .read(
                &Query::new(Path::empty())
                    .with_depth(Some(1))
                    .with_count(Some(0)),
            )
            .unwrap();
        assert!(result.children.contains_key("child"));
        assert!(result.children["child"].samples.is_empty());
    }
}
