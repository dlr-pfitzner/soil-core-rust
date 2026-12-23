use std::collections::BTreeMap;

use serde::Deserialize;
use soil_core::subscriptions::SubscriptionTree;
use soil_core::{Path, Sample, SampleTree, Timestamp, Value};

#[derive(Deserialize)]
struct VectorFile {
    cases: Vec<SubscriptionCase>,
}

#[derive(Deserialize)]
struct SubscriptionCase {
    name: String,
    rules: Vec<RuleData>,
    queries: Vec<QueryCase>,
    reductions: Vec<ReductionCase>,
}

#[derive(Deserialize)]
struct RuleData {
    kind: String,
    path: Vec<String>,
    depth: Option<u64>,
}

#[derive(Deserialize)]
struct QueryCase {
    path: Vec<String>,
    expected: bool,
}

#[derive(Deserialize)]
struct ReductionCase {
    path: Vec<String>,
    tree: TreeData,
    expected: Option<TreeData>,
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

fn rules(data: &[RuleData]) -> SubscriptionTree {
    let mut rules = SubscriptionTree::new();
    for item in data {
        let path = Path::from(item.path.clone());
        match item.kind.as_str() {
            "include" => rules.include(&path, item.depth),
            "exclude" => rules.exclude(&path, item.depth),
            "clear" => rules.delete_rules(&path, item.depth),
            kind => panic!("unknown rule kind: {kind}"),
        }
    }
    rules
}

#[test]
fn python_subscription_vectors() {
    let input = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../conformance/vectors/subscriptions.json"
    ))
    .unwrap();
    let vectors: VectorFile = serde_json::from_str(&input).unwrap();
    assert_eq!(vectors.cases.len(), 8);
    for case in vectors.cases {
        let rules = rules(&case.rules);
        for query in case.queries {
            assert_eq!(
                rules.is_subscribed(&Path::from(query.path.clone())),
                query.expected,
                "{} / {:?}",
                case.name,
                query.path
            );
        }
        for reduction in case.reductions {
            let actual = rules.reduce(&tree(&reduction.tree), &Path::from(reduction.path.clone()));
            let expected = reduction.expected.as_ref().map(tree);
            assert_eq!(
                actual, expected,
                "{} / reduction at {:?}",
                case.name, reduction.path
            );
        }
    }
}
