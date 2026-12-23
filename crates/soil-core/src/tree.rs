use std::cmp::Ordering;
use std::collections::BTreeMap;

use crate::path::{Path, normalize_name};
use crate::{Timestamp, Value};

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
        for sample in samples {
            tree.insert_sample(sample);
        }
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

    pub fn insert_sample(&mut self, sample: Sample) {
        if let Some(existing) = self
            .samples
            .iter_mut()
            .find(|existing| existing.timestamp == sample.timestamp)
        {
            *existing = sample;
        } else {
            self.samples.push(sample);
        }
    }

    pub fn merge(&mut self, other: &SampleTree) {
        for sample in &other.samples {
            self.insert_sample(sample.clone());
        }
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
