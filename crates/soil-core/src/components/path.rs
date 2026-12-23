use crate::Path;

pub(crate) fn starts_with(path: &Path, prefix: &Path) -> bool {
    path.len() >= prefix.len() && path[..prefix.len()] == prefix[..]
}

pub(crate) fn join(prefix: &Path, path: &Path) -> Path {
    let mut result = prefix.clone();
    for component in path.iter() {
        result.push(component);
    }
    result
}

pub(crate) fn strip_prefix(path: &Path, prefix: &Path) -> Path {
    debug_assert!(starts_with(path, prefix));
    Path::from(path[prefix.len()..].to_vec())
}
