use std::cmp::Ordering;
use std::collections::HashSet;
use std::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};

use thiserror::Error;

use crate::tree::compare_timestamps;
use crate::{Path, Sample, SampleTree, Timestamp};

#[derive(Debug, Error, Clone, Copy, Eq, PartialEq)]
pub enum StorageError {
    #[error("storage lock is poisoned")]
    Poisoned,
}

#[derive(Clone, Debug)]
pub struct Query {
    pub path: Path,
    pub start: Option<Timestamp>,
    pub end: Option<Timestamp>,
    pub depth: Option<u64>,
    pub count: Option<u64>,
}

impl Query {
    pub fn new(path: Path) -> Self {
        Self {
            path,
            start: None,
            end: None,
            depth: None,
            count: None,
        }
    }

    pub fn with_range(mut self, start: Option<Timestamp>, end: Option<Timestamp>) -> Self {
        self.start = start;
        self.end = end;
        self
    }

    pub fn with_depth(mut self, depth: Option<u64>) -> Self {
        self.depth = depth;
        self
    }

    pub fn with_count(mut self, count: Option<u64>) -> Self {
        self.count = count;
        self
    }
}

pub trait Receiver {
    fn accept(&self, tree: &SampleTree, path: &Path) -> Result<(), StorageError>;
}

pub trait Provider {
    fn read(&self, query: &Query) -> Result<SampleTree, StorageError>;
}

pub trait Storage: Receiver + Provider {
    fn delete(&self, query: &Query) -> Result<(), StorageError>;
}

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

fn stamp_tree(tree: &SampleTree, now: Timestamp) -> SampleTree {
    let samples = tree
        .samples
        .iter()
        .map(|sample| Sample {
            value: sample.value.clone(),
            timestamp: Some(sample.timestamp.unwrap_or(now)),
        })
        .collect();
    let children = tree
        .children
        .iter()
        .map(|(name, child)| (name.clone(), stamp_tree(child, now)))
        .collect();
    SampleTree::new(samples, children)
}

fn merge_history(target: &mut SampleTree, added: &SampleTree) {
    merge_samples(&mut target.samples, &added.samples);
    for (name, child) in &added.children {
        merge_history(target.children.entry(name.clone()).or_default(), child);
    }
}

fn merge_samples(target: &mut Vec<Sample>, added: &[Sample]) {
    if added.is_empty() {
        return;
    }
    let can_append = target.last().is_none_or(|last| {
        compare_timestamps(last.timestamp, added[0].timestamp) == Ordering::Less
    });
    if can_append {
        target.extend_from_slice(added);
        return;
    }

    let mut merged = Vec::with_capacity(target.len() + added.len());
    let mut left = 0;
    let mut right = 0;
    while left < target.len() && right < added.len() {
        match compare_timestamps(target[left].timestamp, added[right].timestamp) {
            Ordering::Less => {
                merged.push(target[left].clone());
                left += 1;
            }
            Ordering::Greater => {
                merged.push(added[right].clone());
                right += 1;
            }
            Ordering::Equal => {
                merged.push(added[right].clone());
                left += 1;
                right += 1;
            }
        }
    }
    merged.extend_from_slice(&target[left..]);
    merged.extend_from_slice(&added[right..]);
    *target = merged;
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

pub(crate) fn read_node(node: &SampleTree, query: &Query, depth: Option<u64>) -> SampleTree {
    let samples = select_samples(&node.samples, query.start, query.end, query.count);
    if depth == Some(0) {
        return SampleTree::new(samples, Default::default());
    }
    let child_depth = depth.map(|depth| depth - 1);
    let children = node
        .children
        .iter()
        .map(|(name, child)| (name.clone(), read_node(child, query, child_depth)))
        .collect();
    SampleTree::new(samples, children)
}

fn delete_node(node: &mut SampleTree, query: &Query, depth: Option<u64>) {
    let selected = select_samples(&node.samples, query.start, query.end, query.count);
    match selected.len() {
        0 => {}
        1 => {
            let timestamp = selected[0].timestamp;
            node.samples.retain(|sample| sample.timestamp != timestamp);
        }
        _ => {
            let timestamps: HashSet<Option<Timestamp>> = selected
                .into_iter()
                .map(|sample| sample.timestamp)
                .collect();
            node.samples
                .retain(|sample| !timestamps.contains(&sample.timestamp));
        }
    }
    if depth == Some(0) {
        return;
    }
    let child_depth = depth.map(|depth| depth - 1);
    for child in node.children.values_mut() {
        delete_node(child, query, child_depth);
    }
}

fn select_samples(
    samples: &[Sample],
    start: Option<Timestamp>,
    end: Option<Timestamp>,
    count: Option<u64>,
) -> Vec<Sample> {
    if start.is_some() && start == end {
        return Vec::new();
    }
    let descending = start.is_none() || (start.is_some() && end.is_some() && start >= end);
    let mut selected: Vec<Sample> = samples
        .iter()
        .filter(|sample| in_interval(sample.timestamp, start, end))
        .cloned()
        .collect();
    selected.sort_by(|left, right| {
        let ordering = compare_timestamps(left.timestamp, right.timestamp);
        if descending {
            ordering.reverse()
        } else {
            ordering
        }
    });
    if let Some(count) = count {
        selected.truncate(usize::try_from(count).unwrap_or(usize::MAX));
    }
    selected
}

fn in_interval(
    timestamp: Option<Timestamp>,
    start: Option<Timestamp>,
    end: Option<Timestamp>,
) -> bool {
    match (start, end) {
        (None, None) => true,
        (Some(start), None) => compare_timestamps(timestamp, Some(start)) == Ordering::Greater,
        (None, Some(end)) => compare_timestamps(timestamp, Some(end)) != Ordering::Greater,
        (Some(start), Some(end)) if start < end => {
            compare_timestamps(timestamp, Some(start)) == Ordering::Greater
                && compare_timestamps(timestamp, Some(end)) != Ordering::Greater
        }
        (Some(start), Some(end)) if start > end => {
            compare_timestamps(timestamp, Some(end)) != Ordering::Less
                && compare_timestamps(timestamp, Some(start)) == Ordering::Less
        }
        (Some(_), Some(_)) => false,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::{
        CurrentStateStorage, MemoryStorage, Provider, Query, Receiver, Storage, select_samples,
    };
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
