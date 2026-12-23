use std::collections::BTreeMap;
use std::fs::{self, DirEntry, OpenOptions};
use std::io::Write;
use std::path::{Path as FilePath, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::{Bytes, BytesMut};

use super::format::BinarySampleFileFormat;
use super::naming::{component_for_directory_name, directory_name};
use super::segments::{
    SAMPLE_FILE_NAME, SampleRange, bounds, segment_file_key, segments as list_segments,
};
use crate::components::{
    AsyncProvider, AsyncReceiver, AsyncStorage, ComponentError, Provider, Receiver, Storage,
};
use crate::data::compare_timestamps;
use crate::storage::node::{delete_node, merge_history, select_samples, stamp_tree};
use crate::storage::{Query, StorageError};
use crate::{Path, Sample, SampleTree, Timestamp};

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Clone)]
pub struct FileStorage {
    inner: Arc<Inner>,
}

struct Inner {
    directory: PathBuf,
    format: BinarySampleFileFormat,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    append: BTreeMap<PathBuf, AppendState>,
}

#[derive(Clone, Copy)]
struct AppendState {
    newest: Option<Timestamp>,
    file_exists: bool,
    file_size: u64,
}

impl FileStorage {
    pub fn new(directory: impl Into<PathBuf>) -> Self {
        Self {
            inner: Arc::new(Inner {
                directory: directory.into(),
                format: BinarySampleFileFormat::new(),
                state: Mutex::new(State::default()),
            }),
        }
    }

    pub fn accept_at(
        &self,
        tree: &SampleTree,
        path: &Path,
        now: Timestamp,
    ) -> Result<(), StorageError> {
        let Inner {
            directory,
            format,
            state,
        } = &*self.inner;
        let mut state = state.lock().map_err(|_| StorageError::Poisoned)?;
        let mut stamped = stamp_tree(tree, now);
        stamped.canonicalize();
        let directory = directory_for(directory, path)?;
        ensure_supported_write_tree(&directory, &stamped)?;
        write_tree(&directory, format, &mut state, &stamped)
    }

    fn read_sync(&self, query: &Query) -> Result<SampleTree, StorageError> {
        let Inner {
            directory,
            format,
            state,
        } = &*self.inner;
        let _state = state.lock().map_err(|_| StorageError::Poisoned)?;
        let directory = directory_for(directory, &query.path)?;
        load_tree(&directory, format, query, query.depth)
    }

    fn delete_sync(&self, query: &Query) -> Result<(), StorageError> {
        let Inner {
            directory,
            format,
            state,
        } = &*self.inner;
        let mut state = state.lock().map_err(|_| StorageError::Poisoned)?;
        let root = directory.clone();
        let directory = directory_for(&root, &query.path)?;
        ensure_supported_delete_tree(&directory, query.depth)?;
        delete_tree(&directory, format, &mut state, query, query.depth)?;
        prune_empty_ancestors(&directory, &root)
    }
}

impl Receiver for FileStorage {
    fn accept(&self, tree: &SampleTree, path: &Path) -> Result<(), StorageError> {
        self.accept_at(tree, path, Timestamp::now())
    }
}

impl Provider for FileStorage {
    fn read(&self, query: &Query) -> Result<SampleTree, StorageError> {
        self.read_sync(query)
    }
}

impl Storage for FileStorage {
    fn delete(&self, query: &Query) -> Result<(), StorageError> {
        self.delete_sync(query)
    }
}

#[async_trait]
impl AsyncReceiver for FileStorage {
    async fn accept(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        let storage = self.clone();
        run_blocking(move || storage.accept_at(&tree, &path, Timestamp::now())).await
    }
}

#[async_trait]
impl AsyncProvider for FileStorage {
    async fn read(&self, query: Query) -> Result<SampleTree, ComponentError> {
        let storage = self.clone();
        run_blocking(move || storage.read_sync(&query)).await
    }
}

#[async_trait]
impl AsyncStorage for FileStorage {
    async fn delete(&self, query: Query) -> Result<(), ComponentError> {
        let storage = self.clone();
        run_blocking(move || storage.delete_sync(&query)).await
    }
}

async fn run_blocking<T, F>(operation: F) -> Result<T, ComponentError>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, StorageError> + Send + 'static,
{
    let result = tokio::task::spawn_blocking(operation)
        .await
        .map_err(|error| StorageError::Task(error.to_string()))?;
    Ok(result?)
}

fn directory_for(root: &FilePath, path: &Path) -> Result<PathBuf, StorageError> {
    let mut directory = root.to_path_buf();
    for component in path.iter() {
        directory.push(directory_name(component)?);
    }
    Ok(directory)
}

fn ensure_supported_write_tree(
    directory: &FilePath,
    tree: &SampleTree,
) -> Result<(), StorageError> {
    ensure_no_segments(directory)?;
    for (name, child) in &tree.children {
        if child.samples.is_empty() && child.children.is_empty() {
            continue;
        }
        ensure_supported_write_tree(&directory.join(directory_name(name)?), child)?;
    }
    Ok(())
}

fn write_tree(
    directory: &FilePath,
    format: &BinarySampleFileFormat,
    state: &mut State,
    tree: &SampleTree,
) -> Result<(), StorageError> {
    if !tree.samples.is_empty() {
        write_samples(directory, format, state, &tree.samples)?;
    }
    for (name, child) in &tree.children {
        if child.samples.is_empty() && child.children.is_empty() {
            continue;
        }
        write_tree(&directory.join(directory_name(name)?), format, state, child)?;
    }
    Ok(())
}

fn write_samples(
    directory: &FilePath,
    format: &BinarySampleFileFormat,
    state: &mut State,
    samples: &[Sample],
) -> Result<(), StorageError> {
    let encoded = samples
        .iter()
        .map(|sample| format.roundtrip_sample(sample))
        .collect::<Result<Vec<_>, _>>()?;
    let result = write_encoded_samples(directory, format, state, &encoded);
    if result.is_err() {
        state.append.remove(directory);
    }
    result
}

fn write_encoded_samples(
    directory: &FilePath,
    format: &BinarySampleFileFormat,
    state: &mut State,
    encoded: &[(Sample, Bytes)],
) -> Result<(), StorageError> {
    if encoded.is_empty() {
        return Ok(());
    }
    let cached = state.append.get(directory).copied();
    let (append, existing) = match cached {
        Some(append) => (append, None),
        None => {
            let existing = read_samples(directory, format)?;
            let (file_exists, file_size) = sample_file_status(directory)?;
            let append = AppendState {
                newest: existing.last().and_then(|sample| sample.timestamp),
                file_exists,
                file_size,
            };
            state.append.insert(directory.to_path_buf(), append);
            (append, Some(existing))
        }
    };
    let sorted = encoded.windows(2).all(|pair| {
        compare_timestamps(pair[0].0.timestamp, pair[1].0.timestamp) != std::cmp::Ordering::Greater
    });
    let first = encoded[0].0.timestamp;
    let can_append = sorted
        && match (append.newest, first) {
            (Some(newest), Some(first)) => first >= newest,
            (None, Some(_)) => !append.file_exists,
            (_, None) => false,
        };
    if can_append {
        return append_encoded(directory, state, append, encoded);
    }

    let existing = match existing {
        Some(existing) => existing,
        None => read_samples(directory, format)?,
    };
    let mut merged = SampleTree::new(existing, BTreeMap::new());
    let mut added = SampleTree::new(
        encoded.iter().map(|(sample, _)| sample.clone()).collect(),
        BTreeMap::new(),
    );
    merged.canonicalize();
    added.canonicalize();
    merge_history(&mut merged, &added);
    rewrite_samples(directory, format, state, &merged.samples)
}

fn append_encoded(
    directory: &FilePath,
    state: &mut State,
    append: AppendState,
    encoded: &[(Sample, Bytes)],
) -> Result<(), StorageError> {
    let mut data = BytesMut::new();
    for (_, encoded) in encoded {
        data.extend_from_slice(encoded);
    }
    let path = directory.join(SAMPLE_FILE_NAME);
    if append.file_exists {
        let mut file = OpenOptions::new().append(true).open(path)?;
        file.write_all(&data)?;
    } else {
        atomic_write(&path, &data)?;
    }
    state.append.insert(
        directory.to_path_buf(),
        AppendState {
            newest: encoded.last().and_then(|(sample, _)| sample.timestamp),
            file_exists: true,
            file_size: append.file_size + data.len() as u64,
        },
    );
    Ok(())
}

fn rewrite_samples(
    directory: &FilePath,
    format: &BinarySampleFileFormat,
    state: &mut State,
    samples: &[Sample],
) -> Result<(), StorageError> {
    let result = (|| {
        let path = directory.join(SAMPLE_FILE_NAME);
        if samples.is_empty() {
            match fs::remove_file(&path) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
            state.append.remove(directory);
            return Ok(());
        }
        let mut data = BytesMut::new();
        for sample in samples {
            data.extend_from_slice(&format.encode_sample(sample)?);
        }
        atomic_write(&path, &data)?;
        state.append.insert(
            directory.to_path_buf(),
            AppendState {
                newest: samples.last().and_then(|sample| sample.timestamp),
                file_exists: true,
                file_size: data.len() as u64,
            },
        );
        Ok(())
    })();
    if result.is_err() {
        state.append.remove(directory);
    }
    result
}

fn sample_file_status(directory: &FilePath) -> Result<(bool, u64), StorageError> {
    match fs::metadata(directory.join(SAMPLE_FILE_NAME)) {
        Ok(metadata) => Ok((true, metadata.len())),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok((false, 0)),
        Err(error) => Err(error.into()),
    }
}

fn read_samples(
    directory: &FilePath,
    format: &BinarySampleFileFormat,
) -> Result<Vec<Sample>, StorageError> {
    ensure_no_segments(directory)?;
    read_segment(&directory.join(SAMPLE_FILE_NAME), format).map(|tree| tree.samples)
}

fn read_segment(
    path: &FilePath,
    format: &BinarySampleFileFormat,
) -> Result<SampleTree, StorageError> {
    let data = match fs::read(path) {
        Ok(data) => data,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(SampleTree::empty());
        }
        Err(error) => return Err(error.into()),
    };
    let mut tree = SampleTree::new(format.decode_samples(data.into())?, BTreeMap::new());
    tree.canonicalize();
    Ok(tree)
}

fn read_query_samples(
    directory: &FilePath,
    format: &BinarySampleFileFormat,
    query: &Query,
) -> Result<Vec<Sample>, StorageError> {
    let limit = query
        .count
        .map(|count| usize::try_from(count).unwrap_or(usize::MAX));
    if limit == Some(0) {
        return Ok(Vec::new());
    }
    let segments = list_segments(directory)?;
    let range = SampleRange::new(query.start, query.end);
    let descending = query.start.is_none()
        || (query.start.is_some() && query.end.is_some() && query.start >= query.end);
    let mut indices = segments
        .iter()
        .enumerate()
        .filter(|(index, _)| range.overlaps(bounds(&segments, *index)))
        .map(|(index, _)| index)
        .collect::<Vec<_>>();
    if descending {
        indices.reverse();
    }
    let mut result = Vec::new();
    for index in indices {
        if limit.is_some_and(|limit| result.len() >= limit) {
            break;
        }
        let remaining = limit.map(|limit| (limit - result.len()) as u64);
        let segment = read_segment(&segments[index].path, format)?;
        result.extend(select_samples(
            &segment.samples,
            query.start,
            query.end,
            remaining,
        ));
    }
    Ok(result)
}

fn load_tree(
    directory: &FilePath,
    format: &BinarySampleFileFormat,
    query: &Query,
    depth: Option<u64>,
) -> Result<SampleTree, StorageError> {
    let samples = read_query_samples(directory, format, query)?;
    let mut children = BTreeMap::new();
    if depth != Some(0) {
        let child_depth = depth.map(|depth| depth - 1);
        for (name, child) in child_directories(directory)? {
            children.insert(name, load_tree(&child, format, query, child_depth)?);
        }
    }
    Ok(SampleTree::new(samples, children))
}

fn child_directories(directory: &FilePath) -> Result<BTreeMap<String, PathBuf>, StorageError> {
    let mut children = BTreeMap::new();
    for entry in directory_entries(directory)? {
        if !entry.file_type()?.is_dir() {
            continue;
        }
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let Some(component) = component_for_directory_name(name) else {
            continue;
        };
        children.insert(component, entry.path());
    }
    Ok(children)
}

fn ensure_no_segments(directory: &FilePath) -> Result<(), StorageError> {
    for entry in directory_entries(directory)? {
        let name = entry.file_name();
        if name
            .to_str()
            .is_some_and(|name| segment_file_key(name).is_some())
        {
            return Err(StorageError::Unsupported(format!(
                "segmented sample file {} requires segmented writes",
                entry.path().display()
            )));
        }
    }
    Ok(())
}

fn ensure_supported_delete_tree(
    directory: &FilePath,
    depth: Option<u64>,
) -> Result<(), StorageError> {
    let entries = directory_entries(directory)?;
    if depth == Some(0) {
        return Ok(());
    }
    let child_depth = depth.map(|depth| depth - 1);
    for entry in entries {
        if !entry.file_type()?.is_dir() {
            continue;
        }
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if component_for_directory_name(name).is_some() {
            ensure_supported_delete_tree(&entry.path(), child_depth)?;
        }
    }
    Ok(())
}

fn directory_entries(directory: &FilePath) -> Result<Vec<DirEntry>, StorageError> {
    let entries = match fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    let mut result = Vec::new();
    for entry in entries {
        result.push(entry?);
    }
    Ok(result)
}

fn delete_tree(
    directory: &FilePath,
    format: &BinarySampleFileFormat,
    state: &mut State,
    query: &Query,
    depth: Option<u64>,
) -> Result<(), StorageError> {
    let existing = read_samples(directory, format)?;
    let mut node = SampleTree::new(existing, BTreeMap::new());
    let previous = node.samples.len();
    delete_node(&mut node, query, Some(0));
    if node.samples.len() != previous {
        rewrite_samples(directory, format, state, &node.samples)?;
    }
    if depth == Some(0) {
        return Ok(());
    }
    let child_depth = depth.map(|depth| depth - 1);
    for (_, child) in child_directories(directory)? {
        delete_tree(&child, format, state, query, child_depth)?;
        remove_if_empty(&child)?;
    }
    Ok(())
}

fn prune_empty_ancestors(directory: &FilePath, root: &FilePath) -> Result<(), StorageError> {
    let mut current = directory.to_path_buf();
    while current != root {
        if !remove_if_empty(&current)? {
            break;
        }
        let Some(parent) = current.parent() else {
            break;
        };
        current = parent.to_path_buf();
    }
    Ok(())
}

fn remove_if_empty(directory: &FilePath) -> Result<bool, StorageError> {
    let mut entries = match fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error.into()),
    };
    if entries.next().transpose()?.is_some() {
        return Ok(false);
    }
    match fs::remove_dir(directory) {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::DirectoryNotEmpty => Ok(false),
        Err(error) => Err(error.into()),
    }
}

fn atomic_write(path: &FilePath, data: &[u8]) -> Result<(), StorageError> {
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| FilePath::new("."));
    fs::create_dir_all(parent)?;
    let file_name = path
        .file_name()
        .ok_or_else(|| StorageError::InvalidData("sample file path has no file name".to_owned()))?
        .to_string_lossy();
    let temporary = parent.join(format!(
        ".{file_name}.{}.{}.{}.tmp",
        std::process::id(),
        Timestamp::now().as_unix_micros(),
        TEMP_COUNTER.fetch_add(1, Ordering::Relaxed)
    ));
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temporary)?;
    let result = (|| {
        file.write_all(data)?;
        drop(file);
        fs::rename(&temporary, path)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    result
}
