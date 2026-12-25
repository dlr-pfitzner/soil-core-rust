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
}
