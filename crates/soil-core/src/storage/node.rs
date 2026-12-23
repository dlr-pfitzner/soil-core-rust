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
