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
    SAMPLE_FILE_NAME, SampleRange, Segment, bounds, segment_file_key, segment_key,
    segments as list_segments,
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
    maximum_file_size: Option<u64>,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    append: BTreeMap<PathBuf, AppendState>,
}

#[derive(Clone)]
struct AppendState {
    segment: Segment,
    newest: Option<Timestamp>,
    file_exists: bool,
    file_size: u64,
}

impl AppendState {
    fn new(segment: Segment) -> Self {
        Self {
            segment,
            newest: None,
            file_exists: false,
            file_size: 0,
        }
    }
}

impl FileStorage {
    pub fn new(directory: impl Into<PathBuf>) -> Self {
        Self::with_optional_maximum_file_size(directory, None)
    }

    pub fn with_maximum_file_size(
        directory: impl Into<PathBuf>,
        maximum: u64,
    ) -> Result<Self, StorageError> {
        if maximum == 0 {
            return Err(StorageError::InvalidData(
                "maximum file size must be greater than zero".to_owned(),
            ));
        }
        Ok(Self::with_optional_maximum_file_size(
            directory,
            Some(maximum),
        ))
    }

    fn with_optional_maximum_file_size(
        directory: impl Into<PathBuf>,
        maximum_file_size: Option<u64>,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                directory: directory.into(),
                format: BinarySampleFileFormat::new(),
                maximum_file_size,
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
            maximum_file_size,
            state,
        } = &*self.inner;
        let mut state = state.lock().map_err(|_| StorageError::Poisoned)?;
        let mut stamped = stamp_tree(tree, now);
        stamped.canonicalize();
        let directory = directory_for(directory, path)?;
        write_tree(&directory, format, *maximum_file_size, &mut state, &stamped)
    }

    fn read_sync(&self, query: &Query) -> Result<SampleTree, StorageError> {
        let Inner {
            directory,
            format,
            maximum_file_size: _,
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
            maximum_file_size,
            state,
        } = &*self.inner;
        let mut state = state.lock().map_err(|_| StorageError::Poisoned)?;
        let root = directory.clone();
        let directory = directory_for(&root, &query.path)?;
        ensure_supported_delete_tree(&directory, query.depth)?;
        delete_tree(
            &directory,
            format,
            *maximum_file_size,
            &mut state,
            query,
            query.depth,
        )?;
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

fn write_tree(
    directory: &FilePath,
    format: &BinarySampleFileFormat,
    maximum_file_size: Option<u64>,
    state: &mut State,
    tree: &SampleTree,
) -> Result<(), StorageError> {
    if !tree.samples.is_empty() {
        write_samples(directory, format, maximum_file_size, state, &tree.samples)?;
    }
    for (name, child) in &tree.children {
        if child.samples.is_empty() && child.children.is_empty() {
            continue;
        }
        write_tree(
            &directory.join(directory_name(name)?),
            format,
            maximum_file_size,
            state,
            child,
        )?;
    }
    Ok(())
}

fn write_samples(
    directory: &FilePath,
    format: &BinarySampleFileFormat,
    maximum_file_size: Option<u64>,
    state: &mut State,
    samples: &[Sample],
) -> Result<(), StorageError> {
    let encoded = samples
        .iter()
        .map(|sample| format.roundtrip_sample(sample))
        .collect::<Result<Vec<_>, _>>()?;
    let result = write_encoded_samples(directory, format, maximum_file_size, state, &encoded);
    if result.is_err() {
        state.append.remove(directory);
    }
    result
}

fn write_encoded_samples(
    directory: &FilePath,
    format: &BinarySampleFileFormat,
    maximum_file_size: Option<u64>,
    state: &mut State,
    encoded: &[(Sample, Bytes)],
) -> Result<(), StorageError> {
    if encoded.is_empty() {
        return Ok(());
    }
    let segments = list_segments(directory)?;
    let cached = state.append.get(directory).cloned();
    let (append, existing) = match cached {
        Some(append) if append_cache_is_valid(&append, &segments) => (append, None),
        _ => {
            let (append, existing) = load_append_state(directory, format, &segments)?;
            state.append.insert(directory.to_path_buf(), append.clone());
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
        return append_encoded(directory, maximum_file_size, state, append, encoded);
    }
    if append.segment.key.is_some() {
        return Err(StorageError::Unsupported(format!(
            "backfill into segmented sample directory {} requires segment splitting",
            directory.display()
        )));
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
    rewrite_samples(directory, format, maximum_file_size, state, &merged.samples)
}

fn append_cache_is_valid(append: &AppendState, segments: &[Segment]) -> bool {
    match segments.last() {
        Some(segment) => {
            append.file_exists
                && segment.key == append.segment.key
                && segment.path == append.segment.path
        }
        None => !append.file_exists && append.segment.key.is_none(),
    }
}

fn load_append_state(
    directory: &FilePath,
    format: &BinarySampleFileFormat,
    segments: &[Segment],
) -> Result<(AppendState, Vec<Sample>), StorageError> {
    let Some(segment) = segments.last().cloned() else {
        return Ok((AppendState::new(Segment::new(directory, None)), Vec::new()));
    };
    let existing = read_segment(&segment.path, format)?.samples;
    let (file_exists, file_size) = sample_file_status(&segment.path)?;
    let append = AppendState {
        segment,
        newest: existing.last().and_then(|sample| sample.timestamp),
        file_exists,
        file_size,
    };
    Ok((append, existing))
}

fn append_encoded(
    directory: &FilePath,
    maximum_file_size: Option<u64>,
    state: &mut State,
    mut append: AppendState,
    encoded: &[(Sample, Bytes)],
) -> Result<(), StorageError> {
    let mut pending = BytesMut::new();
    for (sample, data) in encoded {
        let timestamp = sample.timestamp.ok_or_else(|| {
            StorageError::InvalidData("cannot append a sample without a timestamp".to_owned())
        })?;
        let key = segment_key(timestamp);
        let size = append.file_size.saturating_add(pending.len() as u64);
        let rollover = maximum_file_size.is_some_and(|maximum| {
            append.newest.is_some_and(|newest| {
                size > 0
                    && size.saturating_add(data.len() as u64) > maximum
                    && key > segment_key(newest)
            })
        });
        if rollover {
            append_data(directory, &mut append, &pending)?;
            pending.clear();
            append = AppendState::new(Segment::new(directory, Some(key)));
        }
        pending.extend_from_slice(data);
        append.newest = Some(timestamp);
    }
    append_data(directory, &mut append, &pending)?;
    state.append.insert(directory.to_path_buf(), append);
    Ok(())
}

fn append_data(
    directory: &FilePath,
    append: &mut AppendState,
    data: &[u8],
) -> Result<(), StorageError> {
    if data.is_empty() {
        return Ok(());
    }
    if append.file_exists {
        let mut file = OpenOptions::new().append(true).open(&append.segment.path)?;
        file.write_all(data)?;
    } else {
        fs::create_dir_all(directory)?;
        atomic_write(&append.segment.path, data)?;
        append.file_exists = true;
    }
    append.file_size += data.len() as u64;
    Ok(())
}

fn rewrite_samples(
    directory: &FilePath,
    format: &BinarySampleFileFormat,
    maximum_file_size: Option<u64>,
    state: &mut State,
    samples: &[Sample],
) -> Result<(), StorageError> {
    let result = (|| {
        ensure_no_segments(directory)?;
        let segment = Segment::new(directory, None);
        if samples.is_empty() {
            match fs::remove_file(&segment.path) {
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
        if maximum_file_size.is_some_and(|maximum| data.len() as u64 > maximum) {
            return Err(StorageError::Unsupported(format!(
                "rewriting {} would exceed the maximum file size; segment splitting is required",
                segment.path.display()
            )));
        }
        atomic_write(&segment.path, &data)?;
        state.append.insert(
            directory.to_path_buf(),
            AppendState {
                segment,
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

fn sample_file_status(path: &FilePath) -> Result<(bool, u64), StorageError> {
    match fs::metadata(path) {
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
    ensure_no_segments(directory)?;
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
    maximum_file_size: Option<u64>,
    state: &mut State,
    query: &Query,
    depth: Option<u64>,
) -> Result<(), StorageError> {
    let existing = read_samples(directory, format)?;
    let mut node = SampleTree::new(existing, BTreeMap::new());
    let previous = node.samples.len();
    delete_node(&mut node, query, Some(0));
    if node.samples.len() != previous {
        rewrite_samples(directory, format, maximum_file_size, state, &node.samples)?;
    }
    if depth == Some(0) {
        return Ok(());
    }
    let child_depth = depth.map(|depth| depth - 1);
    for (_, child) in child_directories(directory)? {
        delete_tree(&child, format, maximum_file_size, state, query, child_depth)?;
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
