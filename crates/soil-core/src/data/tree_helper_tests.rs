use std::collections::BTreeMap;

use crate::{Path, Sample, SampleTree, Timestamp, Value};

fn sample(value: i64, seconds: i64) -> Sample {
    Sample::new(
        Value::Integer(value),
        Some(Timestamp::from_unix_micros(seconds * 1_000_000)),
    )
}

#[test]
fn newest_and_current_samples_use_their_distinct_reference_semantics() {
    let now = Timestamp::now();
    let past = Sample::new(Value::Integer(1), Some(now.adding(-10.0).unwrap()));
    let future = Sample::new(Value::Integer(2), Some(now.adding(10.0).unwrap()));
    let tree = SampleTree::new(vec![past.clone(), future.clone()], BTreeMap::new());
    assert_eq!(tree.newest_sample(), Some(&future));
    assert_eq!(tree.current_sample(), Some(&past));
    assert_eq!(tree.current_value(), Some(&Value::Integer(1)));

    let untimed = Sample::new(Value::Integer(3), None);
    let tree = SampleTree::new(vec![future, untimed.clone()], BTreeMap::new());
    assert_eq!(tree.current_sample(), Some(&untimed));
}

#[test]
fn history_helpers_insert_replace_and_stamp_samples() {
    let mut tree = SampleTree::empty();
    tree.add_sample(
        Value::Integer(2),
        Some(Timestamp::from_unix_micros(2_000_000)),
    );
    tree.add_sample(
        Value::Integer(1),
        Some(Timestamp::from_unix_micros(1_000_000)),
    );
    tree.add_sample(Value::Integer(3), None);
    assert_eq!(
        tree.samples
            .iter()
            .map(|sample| sample.value.int_value())
            .collect::<Vec<_>>(),
        vec![Some(1), Some(2), Some(3)]
    );
    tree.insert_sample_into_history(sample(4, 2));
    assert_eq!(tree.samples.len(), 3);
    assert_eq!(tree.samples[1].value, Value::Integer(4));
    assert_eq!(tree.first_sample().unwrap().value, Value::Integer(1));

    let now = Timestamp::from_unix_micros(5_000_000);
    let stamped = Sample::new(Value::Integer(5), None).with_time_set_at(now);
    assert_eq!(stamped.timestamp, Some(now));
    assert_eq!(
        sample(6, 6).with_time_set_at(now).timestamp,
        sample(6, 6).timestamp
    );
    assert_eq!(
        Sample::from_unix_timestamp(Value::Integer(7), 7.0)
            .unwrap()
            .timestamp,
        Some(Timestamp::from_unix_micros(7_000_000))
    );
    assert_eq!(sample(1, 1).to_string(), "1 (01.01.1970 00:00:01)");
    assert_eq!(Sample::new(Value::Integer(1), None).to_string(), "1 (now)");
}

#[test]
fn selection_tree_and_delete_helpers_share_query_semantics() {
    let mut tree = SampleTree::new(
        vec![
            sample(1, 1),
            sample(2, 2),
            sample(3, 3),
            Sample::new(Value::Integer(4), None),
        ],
        BTreeMap::from([(
            "child".to_owned(),
            SampleTree::of_value(
                Value::Integer(5),
                Some(Timestamp::from_unix_micros(2_000_000)),
            ),
        )]),
    );
    let values = |samples: &[Sample]| {
        samples
            .iter()
            .map(|sample| sample.value.int_value().unwrap())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        values(&tree.get_samples(None, None, None)),
        vec![4, 3, 2, 1]
    );
    assert_eq!(
        values(&tree.get_samples(
            Some(Timestamp::from_unix_micros(1_000_000)),
            Some(Timestamp::from_unix_micros(3_000_000)),
            None,
        )),
        vec![2, 3]
    );
    assert_eq!(
        values(&tree.get_samples(
            Some(Timestamp::from_unix_micros(3_000_000)),
            Some(Timestamp::from_unix_micros(1_000_000)),
            None,
        )),
        vec![2, 1]
    );
    assert_eq!(values(&tree.select_ascending(0, 3, Some(2))), vec![1, 2]);
    assert_eq!(values(&tree.select_descending(0, 3, Some(2))), vec![3, 2]);

    let selected = tree.tree(None, None, Some(0), Some(1));
    assert_eq!(values(&selected.samples), vec![4]);
    assert!(selected.children.is_empty());
    let selected = tree.tree(None, None, None, Some(1));
    assert_eq!(selected.children["child"].samples.len(), 1);

    tree.delete_samples(None, None, Some(1));
    assert_eq!(values(&tree.samples), vec![1, 2, 3]);
    tree.delete(None, None, Some(0), None);
    assert!(tree.samples.is_empty());
    assert_eq!(tree.children["child"].samples.len(), 1);
    tree.delete(None, None, None, None);
    assert!(tree.is_empty());
}

#[test]
fn child_search_containment_and_description_helpers_cover_nested_trees() {
    let mut tree = SampleTree::empty();
    tree.add_child_value(
        "a",
        Value::Integer(1),
        Some(Timestamp::from_unix_micros(1_000_000)),
    )
    .add_child_value(
        "b",
        Value::Integer(2),
        Some(Timestamp::from_unix_micros(2_000_000)),
    );
    tree.add_child_samples("list", vec![sample(3, 3)]);
    tree.child_mut("a").add_sample(
        Value::Integer(4),
        Some(Timestamp::from_unix_micros(4_000_000)),
    );
    assert_eq!(tree.get_child_value("a"), Some(&Value::Integer(4)));
    assert_eq!(tree.get_child_samples("list"), Some(vec![sample(3, 3)]));
    assert_eq!(tree.get_child_sample("a").unwrap().value, Value::Integer(4));
    assert_eq!(
        tree.value_at_path(&Path::from(["a"])),
        Some(&Value::Integer(4))
    );
    assert_eq!(
        tree.sample_at_path(&Path::from(["a"])).unwrap().value,
        Value::Integer(4)
    );
    assert_eq!(tree.samples_at_path(&Path::from(["a"])).unwrap().len(), 2);
    assert_eq!(tree.number_of_nodes_with_samples(), 3);
    assert!(!tree.is_empty());

    let found = tree.find_nodes("b");
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].0, Path::from(["a", "b"]));
    let below = tree.nodes_below(&Path::from(["a"]));
    assert_eq!(
        below
            .iter()
            .map(|(path, _)| path.clone())
            .collect::<Vec<_>>(),
        vec![Path::from(["a"]), Path::from(["a", "b"])]
    );
    assert!(tree.nodes_below(&Path::from(["missing"])).is_empty());
    assert_eq!(tree.existing_nodes(&Path::from(["a", "b"])).len(), 3);

    let (path, contained) = tree.contained_tree();
    assert!(path.is_empty());
    assert_eq!(contained.children.len(), 2);
    let description = tree.describe(0, "  ");
    assert!(description.iter().any(|line| line == "children:"));
    assert_eq!(tree.to_string(), description.join("\n"));

    tree.merge_child(
        "a",
        &SampleTree::of_value(
            Value::Integer(8),
            Some(Timestamp::from_unix_micros(8_000_000)),
        ),
    );
    assert_eq!(tree.get_child_value("a"), Some(&Value::Integer(8)));
    tree.create_child("a");
    assert!(tree.existing_child("a").unwrap().samples.is_empty());
}
