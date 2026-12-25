use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};

use crate::data::{
    ConversionError, Path, SampleTreeConvertible, Timestamp, Value, ValueConvertible,
    normalize_name,
};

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
