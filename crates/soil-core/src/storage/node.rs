use std::cmp::Ordering;
use std::collections::HashSet;

use crate::data::compare_timestamps;
use crate::storage::Query;
use crate::{Sample, SampleTree, Timestamp};

pub(crate) fn stamp_tree(tree: &SampleTree, now: Timestamp) -> SampleTree {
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

pub(crate) fn merge_history(target: &mut SampleTree, added: &SampleTree) {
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

pub(crate) fn delete_node(node: &mut SampleTree, query: &Query, depth: Option<u64>) {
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

pub(crate) fn select_sorted_unique_samples(
    samples: &[Sample],
    start: Option<Timestamp>,
    end: Option<Timestamp>,
    count: Option<u64>,
) -> Vec<Sample> {
    debug_assert!(samples.windows(2).all(|pair| {
        compare_timestamps(pair[0].timestamp, pair[1].timestamp) == Ordering::Less
    }));
    let limit = count
        .map(|count| usize::try_from(count).unwrap_or(usize::MAX))
        .unwrap_or(usize::MAX);
    if limit == 0 {
        return Vec::new();
    }
    let Some((lower, upper, descending)) = sorted_selection_bounds(samples, start, end) else {
        return Vec::new();
    };
    let mut selected = Vec::with_capacity((upper - lower).min(limit));
    if descending {
        selected.extend(samples[lower..upper].iter().rev().take(limit).cloned());
    } else {
        selected.extend(samples[lower..upper].iter().take(limit).cloned());
    }
    selected
}

fn sorted_selection_bounds(
    samples: &[Sample],
    start: Option<Timestamp>,
    end: Option<Timestamp>,
) -> Option<(usize, usize, bool)> {
    match (start, end) {
        (None, None) => Some((0, samples.len(), true)),
        (Some(start), None) => Some((upper_bound(samples, start), samples.len(), false)),
        (None, Some(end)) => Some((0, upper_bound(samples, end), true)),
        (Some(start), Some(end)) if start == end => None,
        (Some(start), Some(end)) if start < end => Some((
            upper_bound(samples, start),
            upper_bound(samples, end),
            false,
        )),
        (Some(start), Some(end)) => {
            Some((lower_bound(samples, end), lower_bound(samples, start), true))
        }
    }
}

fn lower_bound(samples: &[Sample], bound: Timestamp) -> usize {
    samples.partition_point(|sample| {
        compare_timestamps(sample.timestamp, Some(bound)) == Ordering::Less
    })
}

fn upper_bound(samples: &[Sample], bound: Timestamp) -> usize {
    samples.partition_point(|sample| {
        compare_timestamps(sample.timestamp, Some(bound)) != Ordering::Greater
    })
}

pub(crate) fn select_samples(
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
    use super::{select_samples, select_sorted_unique_samples};
    use crate::{Sample, Timestamp, Value};

    fn time(seconds: i64) -> Timestamp {
        Timestamp::from_unix_micros(seconds * 1_000_000)
    }

    #[test]
    fn sorted_unique_selection_matches_general_selection() {
        let samples = vec![
            Sample::new(Value::Integer(0), Some(time(1))),
            Sample::new(Value::Integer(1), Some(time(2))),
            Sample::new(Value::Integer(2), Some(time(3))),
            Sample::new(Value::Integer(3), None),
        ];
        let bounds = [
            None,
            Some(time(0)),
            Some(time(1)),
            Some(time(2)),
            Some(time(3)),
            Some(time(4)),
        ];
        let counts = [
            None,
            Some(0),
            Some(1),
            Some(2),
            Some(3),
            Some(20),
            Some(u64::MAX),
        ];
        for start in bounds.iter().copied() {
            for end in bounds.iter().copied() {
                for count in counts.iter().copied() {
                    assert_eq!(
                        select_sorted_unique_samples(&samples, start, end, count),
                        select_samples(&samples, start, end, count),
                        "start={start:?}, end={end:?}, count={count:?}"
                    );
                }
            }
        }
    }
}
