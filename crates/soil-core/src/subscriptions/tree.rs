use std::cmp::Ordering;
use std::collections::BTreeMap;

use crate::data::normalize_name;
use crate::{Path, SampleTree};

#[derive(Clone, Debug, Default)]
pub struct SubscriptionTree {
    children: BTreeMap<String, SubscriptionTree>,
    inclusions: Vec<Option<u64>>,
    exclusions: Vec<Option<u64>>,
}

impl SubscriptionTree {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn include(&mut self, path: &Path, depth: Option<u64>) {
        self.find_or_create_node(path).include_depth(depth);
    }

    pub fn exclude(&mut self, path: &Path, depth: Option<u64>) {
        self.find_or_create_node(path).exclude_depth(depth);
    }

    pub fn delete_rules(&mut self, path: &Path, depth: Option<u64>) {
        if self.existing_node(path).is_none() {
            return;
        }
        if let Some(node) = self.find_existing_node_mut(path) {
            node.delete_rules_depth(depth);
        }
        self.prune_empty_path(path);
    }

    pub fn is_subscribed(&self, path: &Path) -> bool {
        let chain = self.chain(path);
        chain_included(&chain)
    }

    pub fn reduce(&self, tree: &SampleTree, path: &Path) -> Option<SampleTree> {
        let mut chain = self.chain(path);
        reduce_chain(tree, &mut chain)
    }

    pub fn has_rules(&self) -> bool {
        !self.inclusions.is_empty() || !self.exclusions.is_empty()
    }

    pub fn number_of_rules(&self) -> usize {
        self.inclusions.len() + self.exclusions.len()
    }

    pub fn total_number_of_rules(&self) -> usize {
        self.number_of_rules()
            + self
                .children
                .values()
                .map(Self::total_number_of_rules)
                .sum::<usize>()
    }

    pub fn has_subscription_rules_in_tree(&self) -> bool {
        self.has_rules()
            || self
                .children
                .values()
                .any(Self::has_subscription_rules_in_tree)
    }

    pub fn number_of_nodes(&self) -> usize {
        1 + self
            .children
            .values()
            .map(Self::number_of_nodes)
            .sum::<usize>()
    }

    pub fn delete_all_rules(&mut self) {
        *self = Self::default();
    }

    pub fn described(&self, indent: &str) -> Vec<String> {
        let mut lines = Vec::new();
        if self.has_rules() {
            lines.push("rules".to_owned());
            for depth in &self.inclusions {
                lines.push(format!("- include({})", format_depth(*depth)));
            }
            for depth in &self.exclusions {
                lines.push(format!("- exclude({})", format_depth(*depth)));
            }
        }
        if !self.children.is_empty() {
            lines.push("children".to_owned());
            for (name, child) in &self.children {
                lines.push(format!("{indent}{name}"));
                lines.extend(
                    child
                        .described(indent)
                        .into_iter()
                        .map(|line| format!("{indent}{indent}{line}")),
                );
            }
        }
        lines
    }

    pub fn is_empty(&self) -> bool {
        self.inclusions.is_empty() && self.exclusions.is_empty() && self.children.is_empty()
    }

    pub fn include_depth(&mut self, depth: Option<u64>) {
        if self.inclusions.contains(&depth) {
            return;
        }
        if let Some(index) = self.exclusions.iter().position(|rule| *rule == depth) {
            self.exclusions.remove(index);
        }
        insert_sorted(&mut self.inclusions, depth);
    }

    pub fn exclude_depth(&mut self, depth: Option<u64>) {
        if self.exclusions.contains(&depth) {
            return;
        }
        if let Some(index) = self.inclusions.iter().position(|rule| *rule == depth) {
            self.inclusions.remove(index);
        }
        insert_sorted(&mut self.exclusions, depth);
    }

    pub fn delete_rules_depth(&mut self, depth: Option<u64>) {
        self.inclusions.clear();
        self.exclusions.clear();
        if depth == Some(0) {
            return;
        }
        let child_depth = depth.map(|depth| depth - 1);
        self.children.retain(|_, child| {
            child.delete_rules_depth(child_depth);
            !child.is_empty()
        });
    }

    pub fn child_mut(&mut self, name: &str) -> &mut Self {
        self.children.entry(normalize_name(name)).or_default()
    }

    pub fn existing_child(&self, name: &str) -> Option<&Self> {
        self.children.get(&normalize_name(name))
    }

    pub fn existing_nodes<'a>(&'a self, path: &Path) -> Vec<&'a Self> {
        let mut result = vec![self];
        let mut current = self;
        for component in path {
            let Some(child) = current.children.get(component) else {
                break;
            };
            result.push(child);
            current = child;
        }
        result
    }

    pub fn find_or_create_node(&mut self, path: &Path) -> &mut Self {
        let mut node = self;
        for component in path.iter() {
            node = node.children.entry(component.clone()).or_default();
        }
        node
    }

    pub fn existing_node(&self, path: &Path) -> Option<&Self> {
        let mut node = self;
        for component in path.iter() {
            node = node.children.get(component)?;
        }
        Some(node)
    }

    fn find_existing_node_mut(&mut self, path: &Path) -> Option<&mut Self> {
        let mut node = self;
        for component in path.iter() {
            node = node.children.get_mut(component)?;
        }
        Some(node)
    }

    fn prune_empty_path(&mut self, path: &Path) -> bool {
        let Some((first, remaining)) = path.split_first() else {
            return self.is_empty();
        };
        let Some(child) = self.children.get_mut(first) else {
            return false;
        };
        if child.prune_empty_path(&Path::from(remaining.to_vec())) {
            self.children.remove(first);
        }
        self.is_empty()
    }

    fn chain(&self, path: &Path) -> Vec<Option<&Self>> {
        let mut chain = Vec::with_capacity(path.len() + 1);
        let mut current = Some(self);
        chain.push(current);
        for component in path.iter() {
            current = current.and_then(|node| node.children.get(component));
            chain.push(current);
        }
        chain
    }

    fn is_included(&self, depth: usize) -> Option<bool> {
        let depth = u64::try_from(depth).unwrap_or(u64::MAX);
        let inclusion = self
            .inclusions
            .iter()
            .copied()
            .find(|rule| applies(*rule, depth));
        let exclusion = self
            .exclusions
            .iter()
            .copied()
            .find(|rule| applies(*rule, depth));
        match (inclusion, exclusion) {
            (None, None) => None,
            (None, Some(_)) => Some(false),
            (Some(_), None) => Some(true),
            (Some(inclusion), Some(exclusion)) => Some(match (inclusion, exclusion) {
                (None, None) => true,
                (None, Some(_)) => false,
                (Some(_), None) => true,
                (Some(inclusion), Some(exclusion)) => inclusion < exclusion,
            }),
        }
    }
}

fn format_depth(depth: Option<u64>) -> String {
    depth.map_or_else(|| "None".to_owned(), |depth| depth.to_string())
}

fn applies(rule: Option<u64>, depth: u64) -> bool {
    rule.is_none_or(|rule| rule >= depth)
}

fn compare_depth(left: Option<u64>, right: Option<u64>) -> Ordering {
    match (left, right) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => Ordering::Greater,
        (Some(_), None) => Ordering::Less,
        (Some(left), Some(right)) => left.cmp(&right),
    }
}

fn insert_sorted(values: &mut Vec<Option<u64>>, value: Option<u64>) {
    let index = values
        .iter()
        .position(|existing| compare_depth(*existing, value) == Ordering::Greater)
        .unwrap_or(values.len());
    values.insert(index, value);
}

fn chain_included(chain: &[Option<&SubscriptionTree>]) -> bool {
    let last = chain.len().saturating_sub(1);
    for level in (0..chain.len()).rev() {
        let Some(node) = chain[level] else {
            continue;
        };
        if let Some(included) = node.is_included(last - level) {
            return included;
        }
    }
    false
}

fn reduce_chain(
    tree: &SampleTree,
    chain: &mut Vec<Option<&SubscriptionTree>>,
) -> Option<SampleTree> {
    let current = chain.last().copied().flatten();
    let mut children = BTreeMap::new();
    for (name, child) in &tree.children {
        let subscription_child = current.and_then(|node| node.children.get(name));
        chain.push(subscription_child);
        let reduced = reduce_chain(child, chain);
        chain.pop();
        if let Some(reduced) = reduced {
            children.insert(name.clone(), reduced);
        }
    }
    let samples = if chain_included(chain) {
        tree.samples.clone()
    } else {
        Vec::new()
    };
    if samples.is_empty() && children.is_empty() {
        return None;
    }
    Some(SampleTree::new(samples, children))
}

pub(crate) fn contained_tree(mut tree: SampleTree) -> (Path, SampleTree) {
    let mut path = Path::empty();
    while tree.samples.is_empty() && tree.children.len() == 1 {
        let (name, child) = tree
            .children
            .pop_first()
            .expect("a single child must exist");
        path.push(name);
        tree = child;
    }
    (path, tree)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::SubscriptionTree;
    use crate::{Path, Sample, SampleTree, Timestamp, Value};

    fn sample(value: i64) -> Sample {
        Sample::new(
            Value::Integer(value),
            Some(Timestamp::from_unix_micros(value)),
        )
    }

    fn tree() -> SampleTree {
        let mut b = SampleTree::of_value(Value::Integer(2), Some(Timestamp::from_unix_micros(2)));
        b.children.insert(
            "c".to_owned(),
            SampleTree::of_value(Value::Integer(3), Some(Timestamp::from_unix_micros(3))),
        );
        SampleTree::new(
            vec![sample(1)],
            BTreeMap::from([
                ("b".to_owned(), b),
                (
                    "x".to_owned(),
                    SampleTree::of_value(Value::Integer(4), Some(Timestamp::from_unix_micros(4))),
                ),
            ]),
        )
    }

    fn paths(tree: &SampleTree, prefix: &Path) -> Vec<Path> {
        let mut result = Vec::new();
        if !tree.samples.is_empty() {
            result.push(prefix.clone());
        }
        for (name, child) in &tree.children {
            let mut path = prefix.clone();
            path.push(name);
            result.extend(paths(child, &path));
        }
        result
    }

    #[test]
    fn depth_and_overrides_match_the_reference() {
        let mut rules = SubscriptionTree::new();
        rules.include(&Path::from(["a"]), Some(1));
        assert!(rules.is_subscribed(&Path::from(["a"])));
        assert!(rules.is_subscribed(&Path::from(["a", "b"])));
        assert!(!rules.is_subscribed(&Path::from(["a", "b", "c"])));

        rules.include(&Path::from(["a"]), None);
        rules.exclude(&Path::from(["a"]), Some(1));
        assert!(!rules.is_subscribed(&Path::from(["a", "b"])));
        assert!(rules.is_subscribed(&Path::from(["a", "b", "c"])));

        rules.exclude(&Path::from(["a", "b"]), None);
        assert!(!rules.is_subscribed(&Path::from(["a", "b", "c"])));
        rules.include(&Path::from(["a", "b"]), Some(0));
        assert!(rules.is_subscribed(&Path::from(["a", "b"])));
        assert!(!rules.is_subscribed(&Path::from(["a", "b", "c"])));
    }

    #[test]
    fn same_path_and_depth_replaces_the_previous_rule() {
        let mut rules = SubscriptionTree::new();
        rules.include(&Path::from(["a"]), None);
        rules.exclude(&Path::from(["a"]), None);
        assert!(!rules.is_subscribed(&Path::from(["a"])));
        assert_eq!(rules.total_number_of_rules(), 1);
        rules.include(&Path::from(["a"]), None);
        assert!(rules.is_subscribed(&Path::from(["a", "b"])));
        assert_eq!(rules.total_number_of_rules(), 1);
    }

    #[test]
    fn clear_honors_depth_and_prunes_empty_nodes() {
        let mut rules = SubscriptionTree::new();
        rules.include(&Path::from(["a"]), Some(2));
        rules.include(&Path::from(["a", "b"]), None);
        rules.exclude(&Path::from(["a", "b", "c"]), Some(0));
        rules.delete_rules(&Path::from(["a"]), Some(0));
        assert!(!rules.is_subscribed(&Path::from(["a"])));
        assert!(rules.is_subscribed(&Path::from(["a", "b"])));
        assert_eq!(rules.total_number_of_rules(), 2);
        rules.delete_rules(&Path::from(["a"]), None);
        assert!(rules.is_empty());
    }

    #[test]
    fn reduce_trims_samples_and_empty_nodes() {
        let mut rules = SubscriptionTree::new();
        rules.include(&Path::from(["a"]), Some(1));
        let reduced = rules
            .reduce(&tree(), &Path::from(["a"]))
            .expect("the root and direct children match");
        assert_eq!(
            paths(&reduced, &Path::empty()),
            vec![Path::empty(), Path::from(["b"]), Path::from(["x"])]
        );
        assert!(!reduced.children["b"].children.contains_key("c"));

        rules.include(&Path::from(["a"]), None);
        rules.exclude(&Path::from(["a"]), Some(1));
        let reduced = rules
            .reduce(&tree(), &Path::from(["a"]))
            .expect("the deeper child remains included");
        assert_eq!(
            paths(&reduced, &Path::empty()),
            vec![Path::from(["b", "c"])]
        );
    }

    #[test]
    fn reduce_uses_the_absolute_update_path() {
        let mut rules = SubscriptionTree::new();
        rules.include(&Path::from(["a"]), Some(1));
        let update = SampleTree::of_value(Value::Integer(1), Some(Timestamp::from_unix_micros(1)));
        assert!(rules.reduce(&update, &Path::from(["a", "b"])).is_some());
        assert!(
            rules
                .reduce(&update, &Path::from(["a", "b", "c"]))
                .is_none()
        );
    }
}
