use std::collections::BTreeMap;

use crate::data::{Path, normalize_name};

#[derive(Clone, Debug, PartialEq)]
pub struct Tree<T> {
    pub value: Option<T>,
    pub children: BTreeMap<String, Tree<T>>,
}

impl<T> Tree<T> {
    pub fn new(value: Option<T>, children: BTreeMap<String, Tree<T>>) -> Self {
        Self {
            value,
            children: children
                .into_iter()
                .map(|(name, child)| (normalize_name(&name), child))
                .collect(),
        }
    }

    pub fn empty() -> Self {
        Self {
            value: None,
            children: BTreeMap::new(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.value.is_none() && self.children.values().all(Self::is_empty)
    }

    pub fn contained_tree(&self) -> (Path, &Self) {
        let mut path = Path::empty();
        let mut current = self;
        while current.value.is_none() && current.children.len() == 1 {
            let (name, child) = current.children.iter().next().unwrap();
            path.push(name);
            current = child;
        }
        (path, current)
    }

    pub fn contained_tree_at_path(&self, path: &Path) -> (Path, &Self) {
        let (suffix, tree) = self.contained_tree();
        (path.appending(&suffix), tree)
    }

    pub fn existing_node(&self, path: &Path) -> Option<&Self> {
        let mut current = self;
        for component in path {
            current = current.existing_child(component)?;
        }
        Some(current)
    }

    pub fn existing_node_mut(&mut self, path: &Path) -> Option<&mut Self> {
        let mut current = self;
        for component in path {
            current = current.children.get_mut(&normalize_name(component))?;
        }
        Some(current)
    }

    pub fn existing_child(&self, name: &str) -> Option<&Self> {
        self.children.get(&normalize_name(name))
    }

    pub fn existing_nodes(&self, path: &Path) -> Vec<&Self> {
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

    pub fn find_or_create_node_mut(&mut self, path: &Path) -> &mut Self {
        let mut current = self;
        for component in path {
            current = current
                .children
                .entry(normalize_name(component))
                .or_default();
        }
        current
    }

    pub fn create_child(&mut self, name: &str) -> &mut Self {
        let name = normalize_name(name);
        self.children.insert(name.clone(), Self::empty());
        self.children.get_mut(&name).unwrap()
    }

    pub fn add(&mut self, child: Self, name: &str) {
        self.children.insert(normalize_name(name), child);
    }

    pub fn child_mut(&mut self, name: &str) -> &mut Self {
        self.children.entry(normalize_name(name)).or_default()
    }

    pub fn insert(&mut self, value: Option<T>, path: &Path) {
        self.find_or_create_node_mut(path).value = value;
    }

    pub fn merge_at_path(&mut self, tree: &Self, path: &Path)
    where
        T: Clone,
    {
        self.find_or_create_node_mut(path).merge(tree);
    }

    pub fn merge(&mut self, tree: &Self)
    where
        T: Clone,
    {
        if let Some(value) = &tree.value {
            self.value = Some(value.clone());
        }
        for (name, child) in &tree.children {
            self.child_mut(name).merge(child);
        }
    }
}

impl<T> Default for Tree<T> {
    fn default() -> Self {
        Self::empty()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::Tree;
    use crate::Path;

    #[test]
    fn generic_tree_supports_path_mutation_search_and_merge() {
        let mut tree = Tree::empty();
        tree.insert(Some(1), &Path::from(["a", "b"]));
        tree.child_mut("a").child_mut("c").value = Some(2);
        assert_eq!(
            tree.existing_node(&Path::from(["a", "b"])).unwrap().value,
            Some(1)
        );
        assert_eq!(
            tree.existing_child("a")
                .unwrap()
                .existing_child("c")
                .unwrap()
                .value,
            Some(2)
        );
        assert_eq!(
            tree.existing_nodes(&Path::from(["a", "b", "missing"]))
                .len(),
            3
        );
        assert!(!tree.is_empty());

        let (path, contained) = tree.contained_tree();
        assert_eq!(path, Path::from(["a"]));
        assert_eq!(contained.children.len(), 2);
        assert_eq!(
            tree.contained_tree_at_path(&Path::from(["root"])).0,
            Path::from(["root", "a"])
        );

        let mut other = Tree::new(None, BTreeMap::new());
        other.insert(Some(3), &Path::from(["a", "b"]));
        other.insert(Some(4), &Path::from(["d"]));
        tree.merge(&other);
        assert_eq!(
            tree.existing_node(&Path::from(["a", "b"])).unwrap().value,
            Some(3)
        );
        assert_eq!(
            tree.existing_node(&Path::from(["d"])).unwrap().value,
            Some(4)
        );

        let mut replaced = Tree::empty();
        replaced.add(Tree::new(Some(5), BTreeMap::new()), "e\u{301}");
        assert_eq!(replaced.existing_child("é").unwrap().value, Some(5));
        replaced.create_child("new").value = Some(6);
        assert_eq!(replaced.existing_child("new").unwrap().value, Some(6));
    }

    #[test]
    fn empty_tree_and_single_child_containment_match_the_reference() {
        let mut tree = Tree::<i32>::empty();
        assert!(tree.is_empty());
        let (path, contained) = tree.contained_tree();
        assert!(path.is_empty());
        assert!(contained.is_empty());
        tree.child_mut("a").child_mut("b").value = Some(1);
        let (path, contained) = tree.contained_tree();
        assert_eq!(path, Path::from(["a", "b"]));
        assert_eq!(contained.value, Some(1));
    }
}
