use std::fmt;
use std::ops::Deref;

use unicode_normalization::{UnicodeNormalization, is_nfc};

#[derive(Clone, Default, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct Path(Vec<String>);

impl Path {
    pub fn new<I, S>(components: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        Self(
            components
                .into_iter()
                .map(|component| normalize_name(component.as_ref()))
                .collect(),
        )
    }

    pub fn empty() -> Self {
        Self::default()
    }

    pub fn push(&mut self, component: impl AsRef<str>) {
        self.0.push(normalize_name(component.as_ref()));
    }

    pub fn append(&mut self, component: impl AsRef<str>) {
        self.push(component);
    }

    pub fn extend<I, S>(&mut self, components: I)
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        for component in components {
            self.push(component);
        }
    }

    pub fn insert(&mut self, index: usize, component: impl AsRef<str>) {
        self.0.insert(index, normalize_name(component.as_ref()));
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn size(&self) -> usize {
        self.0.len()
    }

    pub fn appending(&self, suffix: &Path) -> Path {
        let mut result = self.clone();
        result.extend(suffix.iter());
        result
    }

    pub fn appending_component(&self, suffix: impl AsRef<str>) -> Path {
        let mut result = self.clone();
        result.push(suffix);
        result
    }

    pub fn prepending(&self, prefix: &Path) -> Path {
        prefix.appending(self)
    }

    pub fn prepending_component(&self, prefix: impl AsRef<str>) -> Path {
        Path::new(std::iter::once(prefix.as_ref())).appending(self)
    }

    pub fn drop_first(&self, count: usize) -> Path {
        Path::from(self.0[self.0.len().min(count)..].to_vec())
    }

    pub fn drop_last(&self, count: usize) -> Path {
        Path::from(self.0[..self.0.len().saturating_sub(count)].to_vec())
    }

    pub fn has_prefix(&self, prefix: &Path) -> bool {
        self.0.len() >= prefix.0.len() && self.0[..prefix.0.len()] == prefix.0
    }

    pub fn removing_prefix(&self, prefix: &Path) -> Path {
        if self.has_prefix(prefix) {
            self.drop_first(prefix.size())
        } else {
            self.clone()
        }
    }

    pub fn common_prefix(&self, other: &Path) -> Path {
        let count = self
            .0
            .iter()
            .zip(&other.0)
            .take_while(|(left, right)| left == right)
            .count();
        Path::from(self.0[..count].to_vec())
    }

    pub fn extract_common_prefix(&self, other: &Path) -> (Path, Path, Path) {
        let prefix = self.common_prefix(other);
        (
            prefix.clone(),
            self.drop_first(prefix.size()),
            other.drop_first(prefix.size()),
        )
    }

    pub fn into_components(self) -> Vec<String> {
        self.0
    }
}

impl Deref for Path {
    type Target = [String];

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<T: AsRef<str>> FromIterator<T> for Path {
    fn from_iter<I: IntoIterator<Item = T>>(iter: I) -> Self {
        Self::new(iter)
    }
}

impl<const N: usize> From<[&str; N]> for Path {
    fn from(components: [&str; N]) -> Self {
        Self::new(components)
    }
}

impl From<Vec<String>> for Path {
    fn from(components: Vec<String>) -> Self {
        Self::new(components)
    }
}

impl IntoIterator for Path {
    type Item = String;
    type IntoIter = std::vec::IntoIter<String>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

impl<'a> IntoIterator for &'a Path {
    type Item = &'a String;
    type IntoIter = std::slice::Iter<'a, String>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}

impl fmt::Display for Path {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0.join(" > "))
    }
}

pub(crate) fn normalize_name(name: &str) -> String {
    if is_nfc(name) {
        name.to_owned()
    } else {
        name.nfc().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::Path;

    #[test]
    fn normalizes_components() {
        let path = Path::new(["e\u{301}", "x"]);
        assert_eq!(path, Path::new(["\u{e9}", "x"]));
    }

    #[test]
    fn prefix_and_mutation_helpers_preserve_normalization() {
        let mut path = Path::from(["a", "b"]);
        path.append("e\u{301}");
        path.insert(1, "x");
        path.extend(["c", "d"]);
        assert_eq!(path, Path::from(["a", "x", "b", "é", "c", "d"]));
        assert_eq!(path.size(), 6);
        assert!(!path.is_empty());
        assert_eq!(path.drop_first(2), Path::from(["b", "é", "c", "d"]));
        assert_eq!(path.drop_last(2), Path::from(["a", "x", "b", "é"]));
        assert_eq!(path.drop_last(0), path);

        let prefix = Path::from(["a", "x"]);
        assert!(path.has_prefix(&prefix));
        assert_eq!(
            path.removing_prefix(&prefix),
            Path::from(["b", "é", "c", "d"])
        );
        assert_eq!(path.removing_prefix(&Path::from(["other"])), path);
        assert_eq!(
            path.appending(&Path::from(["e"])),
            Path::from(["a", "x", "b", "é", "c", "d", "e"])
        );
        assert_eq!(
            path.appending_component("f"),
            Path::from(["a", "x", "b", "é", "c", "d", "f"])
        );
        assert_eq!(
            path.prepending(&Path::from(["root"])),
            Path::from(["root", "a", "x", "b", "é", "c", "d"])
        );
        assert_eq!(
            path.prepending_component("root"),
            Path::from(["root", "a", "x", "b", "é", "c", "d"])
        );

        let other = Path::from(["a", "x", "other"]);
        assert_eq!(path.common_prefix(&other), prefix);
        assert_eq!(
            path.extract_common_prefix(&other),
            (
                Path::from(["a", "x"]),
                Path::from(["b", "é", "c", "d"]),
                Path::from(["other"]),
            )
        );
    }
}
