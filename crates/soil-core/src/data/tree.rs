use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};
use std::fmt;

use crate::data::{
    ConversionError, Path, SampleTreeConvertible, Timestamp, TimestampError, Value,
    ValueConvertible, normalize_name,
};
use crate::storage::Query;
use crate::storage::node::{delete_node, read_node, select_samples};

#[derive(Clone, Debug, PartialEq)]
pub struct Sample {
    pub value: Value,
    pub timestamp: Option<Timestamp>,
}

impl Sample {
    pub fn new(value: impl Into<Value>, timestamp: Option<Timestamp>) -> Self {
        Self {
            value: value.into(),
            timestamp,
        }
    }

    pub fn try_new<T: ValueConvertible>(
        value: T,
        timestamp: Option<Timestamp>,
    ) -> Result<Self, ConversionError> {
        Ok(Self::new(value.to_value()?, timestamp))
    }

    pub fn value_as<T: ValueConvertible>(&self) -> Option<T> {
        T::from_value(&self.value)
    }

    pub fn from_unix_timestamp(
        value: impl Into<Value>,
        seconds: f64,
    ) -> Result<Self, TimestampError> {
        Ok(Self::new(
            value,
            Some(Timestamp::from_unix_seconds(seconds)?),
        ))
    }

    pub fn time(&self) -> Timestamp {
        self.timestamp.unwrap_or_else(Timestamp::now)
    }

    pub fn with_time_set(&self) -> Self {
        self.with_time_set_at(Timestamp::now())
    }

    pub fn with_time_set_at(&self, now: Timestamp) -> Self {
        Self {
            value: self.value.clone(),
            timestamp: Some(self.timestamp.unwrap_or(now)),
        }
    }

    pub fn is_very_close_to(&self, other: Timestamp, max_difference: f64) -> bool {
        self.time().is_very_close_to(other, max_difference)
    }
}

impl fmt::Display for Sample {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let timestamp = self
            .timestamp
            .map(|timestamp| timestamp.format())
            .unwrap_or_else(|| "now".to_owned());
        write!(formatter, "{} ({timestamp})", self.value)
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct SampleTree {
    pub samples: Vec<Sample>,
    pub children: BTreeMap<String, SampleTree>,
}

impl SampleTree {
    pub fn new(samples: Vec<Sample>, children: BTreeMap<String, SampleTree>) -> Self {
        let mut tree = Self {
            samples: Vec::new(),
            children: BTreeMap::new(),
        };
        let sample_count = samples.len();
        extend_samples(&mut tree.samples, samples, sample_count);
        for (name, child) in children {
            tree.children.insert(normalize_name(&name), child);
        }
        tree
    }

    pub fn empty() -> Self {
        Self::default()
    }

    pub fn of_value(value: impl Into<Value>, timestamp: Option<Timestamp>) -> Self {
        Self::new(vec![Sample::new(value, timestamp)], BTreeMap::new())
    }

    pub fn try_of_value<T: ValueConvertible>(
        value: T,
        timestamp: Option<Timestamp>,
    ) -> Result<Self, ConversionError> {
        Ok(Self::new(
            vec![Sample::try_new(value, timestamp)?],
            BTreeMap::new(),
        ))
    }

    pub fn newest_sample(&self) -> Option<&Sample> {
        let mut newest = None;
        for sample in &self.samples {
            if newest.is_none_or(|current: &Sample| {
                compare_timestamps(current.timestamp, sample.timestamp) == Ordering::Less
            }) {
                newest = Some(sample);
            }
        }
        newest
    }

    pub fn newest_value(&self) -> Option<&Value> {
        self.newest_sample().map(|sample| &sample.value)
    }

    pub fn newest_value_as<T: ValueConvertible>(&self) -> Option<T> {
        self.newest_sample().and_then(Sample::value_as)
    }

    pub fn with_timestamp(&self, timestamp: Timestamp) -> Self {
        let samples = self
            .samples
            .iter()
            .map(|sample| Sample {
                value: sample.value.clone(),
                timestamp: Some(sample.timestamp.unwrap_or(timestamp)),
            })
            .collect();
        let children = self
            .children
            .iter()
            .map(|(name, child)| (name.clone(), child.with_timestamp(timestamp)))
            .collect();
        Self::new(samples, children)
    }

    pub fn merge_convertible<T: SampleTreeConvertible>(
        &mut self,
        other: &T,
    ) -> Result<(), ConversionError> {
        self.merge(&other.to_tree()?);
        Ok(())
    }

    pub fn merge_convertible_at_path<T: SampleTreeConvertible>(
        &mut self,
        other: &T,
        path: &Path,
    ) -> Result<(), ConversionError> {
        self.merge_at_path(&other.to_tree()?, path);
        Ok(())
    }

    pub fn insert_sample(&mut self, sample: Sample) {
        insert_sample(&mut self.samples, sample);
    }

    pub fn merge(&mut self, other: &SampleTree) {
        extend_samples(
            &mut self.samples,
            other.samples.iter().cloned(),
            other.samples.len(),
        );
        for (name, child) in &other.children {
            self.children
                .entry(normalize_name(name))
                .or_default()
                .merge(child);
        }
    }

    pub fn merge_at_path(&mut self, other: &SampleTree, path: &Path) {
        self.find_or_create_node_mut(path).merge(other);
    }

    pub fn existing_node(&self, path: &Path) -> Option<&SampleTree> {
        let mut node = self;
        for component in path.iter() {
            node = node.children.get(&normalize_name(component))?;
        }
        Some(node)
    }

    pub fn existing_node_mut(&mut self, path: &Path) -> Option<&mut SampleTree> {
        let mut node = self;
        for component in path.iter() {
            node = node.children.get_mut(&normalize_name(component))?;
        }
        Some(node)
    }

    pub fn find_or_create_node_mut(&mut self, path: &Path) -> &mut SampleTree {
        let mut node = self;
        for component in path.iter() {
            node = node.children.entry(normalize_name(component)).or_default();
        }
        node
    }

    pub fn of_sample(sample: Sample, children: BTreeMap<String, SampleTree>) -> Self {
        Self::new(vec![sample], children)
    }

    pub fn is_empty(&self) -> bool {
        self.samples.is_empty() && self.children.values().all(Self::is_empty)
    }

    pub fn current_sample(&self) -> Option<&Sample> {
        let now = Timestamp::now();
        let mut result = None;
        for sample in &self.samples {
            let Some(timestamp) = sample.timestamp else {
                return Some(sample);
            };
            if timestamp > now {
                continue;
            }
            if result.is_some_and(|current: &Sample| {
                current.timestamp.is_some_and(|current| current > timestamp)
            }) {
                continue;
            }
            result = Some(sample);
        }
        result
    }

    pub fn current_value(&self) -> Option<&Value> {
        self.current_sample().map(|sample| &sample.value)
    }

    pub fn number_of_nodes_with_samples(&self) -> usize {
        usize::from(!self.samples.is_empty())
            + self
                .children
                .values()
                .map(Self::number_of_nodes_with_samples)
                .sum::<usize>()
    }

    pub fn contained_tree(&self) -> (Path, &Self) {
        let mut path = Path::empty();
        let mut current = self;
        while current.samples.is_empty() && current.children.len() == 1 {
            let (name, child) = current.children.iter().next().unwrap();
            path.push(name);
            current = child;
        }
        (path, current)
    }

    pub fn contained_tree_at_path<'a>(&'a self, path: &Path) -> (Path, &'a Self) {
        let (suffix, tree) = self.contained_tree();
        (path.appending(&suffix), tree)
    }

    pub fn describe(&self, indent_level: usize, indent: &str) -> Vec<String> {
        let base = indent.repeat(indent_level);
        let mut result = Vec::new();
        if !self.samples.is_empty() {
            result.push(format!("{base}samples:"));
            for sample in &self.samples {
                result.push(format!("{base}{indent}{sample}"));
            }
        }
        if !self.children.is_empty() {
            result.push(format!("{base}children:"));
            for (name, child) in &self.children {
                result.push(format!("{base}{indent}{name}:"));
                result.extend(child.describe(indent_level + 2, indent));
            }
        }
        result
    }

    pub fn insert(&mut self, samples: &[Sample], path: &Path) {
        let target = self.find_or_create_node_mut(path);
        extend_samples(&mut target.samples, samples.iter().cloned(), samples.len());
    }

    pub fn existing_child(&self, name: &str) -> Option<&SampleTree> {
        self.children.get(&normalize_name(name))
    }

    pub fn existing_child_mut(&mut self, name: &str) -> Option<&mut SampleTree> {
        self.children.get_mut(&normalize_name(name))
    }

    pub fn existing_nodes<'a>(&'a self, path: &Path) -> Vec<&'a SampleTree> {
        let mut result = vec![self];
        let mut current = self;
        for component in path {
            let Some(child) = current.existing_child(component) else {
                break;
            };
            result.push(child);
            current = child;
        }
        result
    }

    pub fn create_child(&mut self, name: &str) -> &mut SampleTree {
        let name = normalize_name(name);
        self.children.insert(name.clone(), Self::empty());
        self.children.get_mut(&name).unwrap()
    }

    pub fn add(&mut self, child: SampleTree, name: &str) {
        self.children.insert(normalize_name(name), child);
    }

    pub fn child_mut(&mut self, name: &str) -> &mut SampleTree {
        self.children.entry(normalize_name(name)).or_default()
    }

    pub fn child_with_value(&mut self, name: &str, value: impl Into<Value>) -> &mut SampleTree {
        let child = self.child_mut(name);
        child.insert_sample_into_history(Sample::new(value, Some(Timestamp::now())));
        child
    }

    pub fn save(&mut self, tree: &SampleTree) {
        self.save_samples(&tree.samples);
        for (name, child) in &tree.children {
            self.child_mut(name).save(child);
        }
    }

    pub fn save_samples(&mut self, samples: &[Sample]) {
        for sample in samples {
            self.insert_sample_into_history(sample.with_time_set());
        }
    }

    pub fn insert_sample_into_history(&mut self, sample: Sample) {
        let index = self.samples.partition_point(|existing| {
            compare_timestamps(existing.timestamp, sample.timestamp) == Ordering::Less
        });
        if index < self.samples.len()
            && compare_timestamps(self.samples[index].timestamp, sample.timestamp)
                == Ordering::Equal
        {
            self.samples[index] = sample;
        } else {
            self.samples.insert(index, sample);
        }
    }

    pub fn tree(
        &self,
        start: Option<Timestamp>,
        end: Option<Timestamp>,
        depth: Option<u64>,
        limit_per_node: Option<u64>,
    ) -> SampleTree {
        let query = Query::new(Path::empty())
            .with_range(start, end)
            .with_count(limit_per_node);
        read_node(self, &query, depth)
    }

    pub fn get_samples(
        &self,
        start: Option<Timestamp>,
        end: Option<Timestamp>,
        limit: Option<u64>,
    ) -> Vec<Sample> {
        select_samples(&self.samples, start, end, limit)
    }

    pub fn select_ascending(&self, start: usize, end: usize, limit: Option<usize>) -> Vec<Sample> {
        let end = end.min(self.samples.len());
        let start = start.min(end);
        let end = limit.map_or(end, |limit| end.min(start.saturating_add(limit)));
        self.samples[start..end].to_vec()
    }

    pub fn select_descending(&self, start: usize, end: usize, limit: Option<usize>) -> Vec<Sample> {
        let end = end.min(self.samples.len());
        let start = start.min(end);
        let start = limit.map_or(start, |limit| start.max(end.saturating_sub(limit)));
        self.samples[start..end].iter().rev().cloned().collect()
    }

    pub fn delete(
        &mut self,
        start: Option<Timestamp>,
        end: Option<Timestamp>,
        depth: Option<u64>,
        count: Option<u64>,
    ) {
        let query = Query::new(Path::empty())
            .with_range(start, end)
            .with_count(count);
        delete_node(self, &query, depth);
    }

    pub fn delete_samples(
        &mut self,
        start: Option<Timestamp>,
        end: Option<Timestamp>,
        count: Option<u64>,
    ) {
        self.delete(start, end, Some(0), count);
    }

    pub fn add_child_value(
        &mut self,
        name: &str,
        value: impl Into<Value>,
        timestamp: Option<Timestamp>,
    ) -> &mut SampleTree {
        let name = normalize_name(name);
        self.children
            .insert(name.clone(), SampleTree::of_value(value, timestamp));
        self.children.get_mut(&name).unwrap()
    }

    pub fn get_child_value(&self, name: &str) -> Option<&Value> {
        self.existing_child(name)?.current_value()
    }

    pub fn add_child_samples(&mut self, name: &str, samples: Vec<Sample>) -> &mut SampleTree {
        let name = normalize_name(name);
        self.children
            .insert(name.clone(), SampleTree::new(samples, BTreeMap::new()));
        self.children.get_mut(&name).unwrap()
    }

    pub fn get_child_samples(&self, name: &str) -> Option<Vec<Sample>> {
        Some(self.existing_child(name)?.samples.clone())
    }

    pub fn add_sample(&mut self, value: impl Into<Value>, timestamp: Option<Timestamp>) {
        self.insert_sample_into_history(Sample::new(value, timestamp));
    }

    pub fn value_at_path(&self, path: &Path) -> Option<&Value> {
        self.existing_node(path)?.current_value()
    }

    pub fn sample_at_path(&self, path: &Path) -> Option<&Sample> {
        self.existing_node(path)?.current_sample()
    }

    pub fn merge_child(&mut self, name: &str, tree: &SampleTree) -> &mut SampleTree {
        let child = self.child_mut(name);
        child.merge(tree);
        child
    }

    pub fn first_sample(&self) -> Option<&Sample> {
        self.samples.first()
    }

    pub fn get_child_sample(&self, name: &str) -> Option<&Sample> {
        self.existing_child(name)?.current_sample()
    }

    pub fn samples_at_path(&self, path: &Path) -> Option<Vec<Sample>> {
        Some(self.existing_node(path)?.samples.clone())
    }

    pub fn find_nodes<'a>(&'a self, name: &str) -> Vec<(Path, &'a SampleTree)> {
        let mut result = Vec::new();
        find_nodes_recursive(self, &Path::empty(), name, &mut result);
        result
    }

    pub fn nodes_below<'a>(&'a self, prefix: &Path) -> Vec<(Path, &'a SampleTree)> {
        let Some(root) = self.existing_node(prefix) else {
            return Vec::new();
        };
        let mut result = Vec::new();
        nodes_below_recursive(root, prefix, &mut result);
        result
    }

    pub fn canonicalize(&mut self) {
        self.samples
            .sort_by(|left, right| compare_timestamps(left.timestamp, right.timestamp));
        for child in self.children.values_mut() {
            child.canonicalize();
        }
    }

    pub fn total_samples(&self) -> usize {
        self.samples.len()
            + self
                .children
                .values()
                .map(SampleTree::total_samples)
                .sum::<usize>()
    }
}

impl fmt::Display for SampleTree {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.describe(0, "  ").join("\n"))
    }
}

fn find_nodes_recursive<'a>(
    node: &'a SampleTree,
    prefix: &Path,
    name: &str,
    result: &mut Vec<(Path, &'a SampleTree)>,
) {
    for (child_name, child) in &node.children {
        let path = prefix.appending_component(child_name);
        if child_name == name {
            result.push((path.clone(), child));
        }
        find_nodes_recursive(child, &path, name, result);
    }
}

fn nodes_below_recursive<'a>(
    node: &'a SampleTree,
    path: &Path,
    result: &mut Vec<(Path, &'a SampleTree)>,
) {
    result.push((path.clone(), node));
    for (name, child) in &node.children {
        nodes_below_recursive(child, &path.appending_component(name), result);
    }
}

fn insert_sample(samples: &mut Vec<Sample>, sample: Sample) {
    if let Some(existing) = samples
        .iter_mut()
        .find(|existing| existing.timestamp == sample.timestamp)
    {
        *existing = sample;
    } else {
        samples.push(sample);
    }
}

fn extend_samples<I>(target: &mut Vec<Sample>, added: I, added_len: usize)
where
    I: IntoIterator<Item = Sample>,
{
    if target.len().saturating_add(added_len) <= 64 {
        for sample in added {
            insert_sample(target, sample);
        }
        return;
    }

    let mut indices = HashMap::with_capacity(target.len().saturating_add(added_len));
    for (index, sample) in target.iter().enumerate() {
        indices.entry(sample.timestamp).or_insert(index);
    }
    for sample in added {
        if let Some(index) = indices.get(&sample.timestamp).copied() {
            target[index] = sample;
        } else {
            indices.insert(sample.timestamp, target.len());
            target.push(sample);
        }
    }
}

pub(crate) fn compare_timestamps(left: Option<Timestamp>, right: Option<Timestamp>) -> Ordering {
    match (left, right) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => Ordering::Greater,
        (Some(_), None) => Ordering::Less,
        (Some(left), Some(right)) => left.cmp(&right),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::{Sample, SampleTree};
    use crate::{Timestamp, Value};

    fn samplewise_merge(target: &mut Vec<Sample>, added: &[Sample]) {
        for sample in added {
            if let Some(existing) = target
                .iter_mut()
                .find(|existing| existing.timestamp == sample.timestamp)
            {
                *existing = sample.clone();
            } else {
                target.push(sample.clone());
            }
        }
    }

    #[test]
    fn bulk_merge_matches_samplewise_merge() {
        let target = (0..100)
            .map(|index| {
                Sample::new(
                    Value::Integer(index),
                    Some(Timestamp::from_unix_micros(index % 40)),
                )
            })
            .collect::<Vec<_>>();
        let added = (0..120)
            .map(|index| {
                Sample::new(
                    Value::Integer(1000 + index),
                    Some(Timestamp::from_unix_micros((index * 7) % 50)),
                )
            })
            .collect::<Vec<_>>();
        let mut actual = SampleTree {
            samples: target.clone(),
            children: BTreeMap::new(),
        };
        actual.merge(&SampleTree {
            samples: added.clone(),
            children: BTreeMap::new(),
        });
        let mut expected = target;
        samplewise_merge(&mut expected, &added);
        assert_eq!(actual.samples, expected);

        let constructed = SampleTree::new(added.clone(), BTreeMap::new());
        let mut expected = Vec::new();
        samplewise_merge(&mut expected, &added);
        assert_eq!(constructed.samples, expected);
    }

    #[test]
    fn last_duplicate_wins() {
        let time = Timestamp::from_unix_micros(1);
        let mut tree = SampleTree::new(
            vec![
                Sample::new(Value::Integer(1), Some(time)),
                Sample::new(Value::Integer(2), Some(time)),
            ],
            BTreeMap::new(),
        );
        assert_eq!(tree.samples.len(), 1);
        assert_eq!(tree.samples[0].value, Value::Integer(2));
        tree.canonicalize();
        assert_eq!(tree.samples.len(), 1);
    }
}
