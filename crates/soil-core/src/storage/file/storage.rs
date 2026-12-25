use std::collections::{BTreeMap, HashSet};
use std::fs::{self, DirEntry, OpenOptions};
use std::io::Write;
use std::path::{Path as FilePath, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::{Bytes, BytesMut};

use super::config::FileStorageConfig;
use super::format::{BINARY_SAMPLE_FILE_NAME, SampleFileFormat, TEXT_SAMPLE_FILE_NAME};
use super::naming::FileNaming;
use super::process::{PROCESS_LOCK_FILE_NAME, ProcessLock, ProcessLockKind};
use super::segments::{
    SampleRange, Segment, SegmentFileNames, bounds, newest_segment, segment_key,
    segments as list_segments,
};
use crate::components::{
    AsyncProvider, AsyncReceiver, AsyncStorage, ComponentError, Provider, Receiver, Storage,
};
use crate::data::compare_timestamps;
use crate::storage::node::{delete_node, merge_history, select_sorted_unique_samples, stamp_tree};
use crate::storage::{Query, StorageError};
use crate::{Path, Sample, SampleTree, Timestamp};

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum FileDurability {
    #[default]
    BestEffort,
    SyncFiles,
    SyncFilesAndDirectories,
}

impl FileDurability {
    fn syncs_files(self) -> bool {
        matches!(self, Self::SyncFiles | Self::SyncFilesAndDirectories)
    }

    fn syncs_directories(self) -> bool {
        matches!(self, Self::SyncFilesAndDirectories)
    }
}

#[derive(Clone)]
pub struct FileStorage {
    inner: Arc<Inner>,
}

struct Inner {
    directory: PathBuf,
    layout: FileLayout,
    maximum_file_size: Option<u64>,
    multi_process: bool,
    state: Mutex<State>,
}

struct FileLayout {
    format: Arc<dyn SampleFileFormat>,
    segment_names: SegmentFileNames,
    reserved_segment_names: Vec<SegmentFileNames>,
}

impl FileLayout {
    fn new(format: Arc<dyn SampleFileFormat>, multi_process: bool) -> Result<Self, StorageError> {
        let file_name = format.file_name().to_owned();
        validate_sample_file_name(&file_name)?;
        if multi_process && file_name == PROCESS_LOCK_FILE_NAME {
            return Err(StorageError::InvalidData(format!(
                "sample file name {file_name:?} is reserved for multi-process locking"
            )));
        }
        let segment_names = SegmentFileNames::new(&file_name);
        let mut reserved_segment_names = [
            file_name.as_str(),
            BINARY_SAMPLE_FILE_NAME,
            TEXT_SAMPLE_FILE_NAME,
        ]
        .into_iter()
        .map(SegmentFileNames::new)
        .collect::<Vec<_>>();
        if multi_process {
            reserved_segment_names.push(SegmentFileNames::new(PROCESS_LOCK_FILE_NAME));
        }
        Ok(Self {
            format,
            segment_names,
            reserved_segment_names,
        })
    }
}

struct State {
    append: BTreeMap<PathBuf, AppendState>,
    durability: FileDurability,
    naming: Arc<dyn FileNaming>,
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
        Self::with_config_unchecked(directory, FileStorageConfig::default())
    }

    pub fn with_multi_process(directory: impl Into<PathBuf>) -> Self {
        Self::with_config_unchecked(
            directory,
            FileStorageConfig::default().with_multi_process(true),
        )
    }

    pub fn with_durability(directory: impl Into<PathBuf>, durability: FileDurability) -> Self {
        Self::with_config_unchecked(
            directory,
            FileStorageConfig::default().with_durability(durability),
        )
    }

    pub fn with_naming(directory: impl Into<PathBuf>, naming: Arc<dyn FileNaming>) -> Self {
        Self::with_config_unchecked(directory, FileStorageConfig::default().with_naming(naming))
    }

    pub fn with_format(
        directory: impl Into<PathBuf>,
        format: Arc<dyn SampleFileFormat>,
    ) -> Result<Self, StorageError> {
        Self::with_config(directory, FileStorageConfig::default().with_format(format))
    }

    pub fn with_config(
        directory: impl Into<PathBuf>,
        config: FileStorageConfig,
    ) -> Result<Self, StorageError> {
        if config.maximum_file_size == Some(0) {
            return Err(StorageError::InvalidData(
                "maximum file size must be greater than zero".to_owned(),
            ));
        }
        Self::try_with_config(directory, config)
    }

    pub fn with_maximum_file_size(
        directory: impl Into<PathBuf>,
        maximum: u64,
    ) -> Result<Self, StorageError> {
        Self::with_config(
            directory,
            FileStorageConfig::default().with_maximum_file_size(maximum),
        )
    }

    pub fn with_maximum_file_size_and_durability(
        directory: impl Into<PathBuf>,
        maximum: u64,
        durability: FileDurability,
    ) -> Result<Self, StorageError> {
        Self::with_config(
            directory,
            FileStorageConfig::default()
                .with_durability(durability)
                .with_maximum_file_size(maximum),
        )
    }

    pub fn with_maximum_file_size_and_naming(
        directory: impl Into<PathBuf>,
        maximum: u64,
        naming: Arc<dyn FileNaming>,
    ) -> Result<Self, StorageError> {
        Self::with_config(
            directory,
            FileStorageConfig::default()
                .with_naming(naming)
                .with_maximum_file_size(maximum),
        )
    }

    pub fn with_maximum_file_size_and_format(
        directory: impl Into<PathBuf>,
        maximum: u64,
        format: Arc<dyn SampleFileFormat>,
    ) -> Result<Self, StorageError> {
        Self::with_config(
            directory,
            FileStorageConfig::default()
                .with_format(format)
                .with_maximum_file_size(maximum),
        )
    }

    fn with_config_unchecked(directory: impl Into<PathBuf>, config: FileStorageConfig) -> Self {
        Self::try_with_config(directory, config)
            .expect("default file storage configuration must be valid")
    }

    fn try_with_config(
        directory: impl Into<PathBuf>,
        config: FileStorageConfig,
    ) -> Result<Self, StorageError> {
        let FileStorageConfig {
            format,
            naming,
            durability,
            maximum_file_size,
            multi_process,
        } = config;
        let layout = FileLayout::new(format, multi_process)?;
        Ok(Self {
            inner: Arc::new(Inner {
                directory: directory.into(),
                layout,
                maximum_file_size,
                multi_process,
                state: Mutex::new(State {
                    append: BTreeMap::new(),
                    durability,
                    naming,
                }),
            }),
        })
    }

    pub fn accept_at(
        &self,
        tree: &SampleTree,
        path: &Path,
        now: Timestamp,
    ) -> Result<(), StorageError> {
        let Inner {
            directory,
            layout,
            maximum_file_size,
            multi_process,
            state,
        } = &*self.inner;
        let mut state = state.lock().map_err(|_| StorageError::Poisoned)?;
        let _process_lock = acquire_process_lock(
            directory,
            *multi_process,
            state.durability,
            ProcessLockKind::Exclusive,
        )?;
        if *multi_process {
            state.append.clear();
        }
        let mut stamped = stamp_tree(tree, now);
        stamped.canonicalize();
        let directory = directory_for(
            directory,
            path,
            state.naming.as_ref(),
            &layout.reserved_segment_names,
        )?;
        write_tree(&directory, layout, *maximum_file_size, &mut state, &stamped)
    }

    fn read_sync(&self, query: &Query) -> Result<SampleTree, StorageError> {
        let Inner {
            directory,
            layout,
            maximum_file_size: _,
            multi_process,
            state,
        } = &*self.inner;
        let state = state.lock().map_err(|_| StorageError::Poisoned)?;
        let _process_lock = acquire_process_lock(
            directory,
            *multi_process,
            state.durability,
            ProcessLockKind::Shared,
        )?;
        let directory = directory_for(
            directory,
            &query.path,
            state.naming.as_ref(),
            &layout.reserved_segment_names,
        )?;
        load_tree(
            &directory,
            layout,
            query,
            query.depth,
            state.naming.as_ref(),
        )
    }

    fn delete_sync(&self, query: &Query) -> Result<(), StorageError> {
        let Inner {
            directory,
            layout,
            maximum_file_size,
            multi_process,
            state,
        } = &*self.inner;
        let mut state = state.lock().map_err(|_| StorageError::Poisoned)?;
        let _process_lock = acquire_process_lock(
            directory,
            *multi_process,
            state.durability,
            ProcessLockKind::Exclusive,
        )?;
        if *multi_process {
            state.append.clear();
        }
        let root = directory.clone();
        let directory = directory_for(
            &root,
            &query.path,
            state.naming.as_ref(),
            &layout.reserved_segment_names,
        )?;
        delete_tree(
            &directory,
            layout,
            *maximum_file_size,
            &mut state,
            query,
            query.depth,
        )?;
        prune_empty_ancestors(&directory, &root, state.durability)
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

fn acquire_process_lock(
    directory: &FilePath,
    enabled: bool,
    durability: FileDurability,
    kind: ProcessLockKind,
) -> Result<Option<ProcessLock>, StorageError> {
    if !enabled {
        return Ok(None);
    }
    create_directories(directory, durability)?;
    let lock = ProcessLock::acquire(directory, kind)?;
    if durability.syncs_directories() {
        sync_directory(directory)?;
    }
    Ok(Some(lock))
}

fn directory_for(
    root: &FilePath,
    path: &Path,
    naming: &dyn FileNaming,
    reserved: &[SegmentFileNames],
) -> Result<PathBuf, StorageError> {
    let mut directory = root.to_path_buf();
    for component in path.iter() {
        directory = child_directory(&directory, component, naming, reserved)?;
    }
    Ok(directory)
}

fn child_directory(
    directory: &FilePath,
    component: &str,
    naming: &dyn FileNaming,
    reserved: &[SegmentFileNames],
) -> Result<PathBuf, StorageError> {
    let name = naming.directory_name(component)?;
    validate_directory_name(&name, reserved)?;
    Ok(directory.join(name))
}

fn has_unsafe_file_name(name: &str) -> bool {
    name.is_empty()
        || name.len() > 255
        || matches!(name, "." | "..")
        || FilePath::new(name).is_absolute()
        || name
            .chars()
            .any(|character| matches!(character, '/' | '\\' | ':' | '\0'))
}

fn validate_sample_file_name(name: &str) -> Result<(), StorageError> {
    if has_unsafe_file_name(name) {
        return Err(StorageError::InvalidData(format!(
            "sample format returned an unsafe file name {name:?}"
        )));
    }
    Ok(())
}

pub(crate) fn validate_directory_name(
    name: &str,
    reserved: &[SegmentFileNames],
) -> Result<(), StorageError> {
    if has_unsafe_file_name(name) {
        return Err(StorageError::InvalidData(format!(
            "directory naming returned an unsafe path component {name:?}"
        )));
    }
    if reserved.iter().any(|names| names.is_segment_name(name)) {
        return Err(StorageError::InvalidData(format!(
            "directory naming returned a reserved sample file name {name:?}"
        )));
    }
    Ok(())
}

fn write_tree(
    directory: &FilePath,
    layout: &FileLayout,
    maximum_file_size: Option<u64>,
    state: &mut State,
    tree: &SampleTree,
) -> Result<(), StorageError> {
    if !tree.samples.is_empty() {
        write_samples(directory, layout, maximum_file_size, state, &tree.samples)?;
    }
    for (name, child) in &tree.children {
        if child.samples.is_empty() && child.children.is_empty() {
            continue;
        }
        let child_path = child_directory(
            directory,
            name,
            state.naming.as_ref(),
            &layout.reserved_segment_names,
        )?;
        write_tree(&child_path, layout, maximum_file_size, state, child)?;
    }
    Ok(())
}

fn write_samples(
    directory: &FilePath,
    layout: &FileLayout,
    maximum_file_size: Option<u64>,
    state: &mut State,
    samples: &[Sample],
) -> Result<(), StorageError> {
    let encoded = samples
        .iter()
        .map(|sample| layout.format.roundtrip_sample(sample))
        .collect::<Result<Vec<_>, _>>()?;
    let result = write_encoded_samples(directory, layout, maximum_file_size, state, &encoded);
    if result.is_err() {
        state.append.remove(directory);
    }
    result
}

fn write_encoded_samples(
    directory: &FilePath,
    layout: &FileLayout,
    maximum_file_size: Option<u64>,
    state: &mut State,
    encoded: &[(Sample, Bytes)],
) -> Result<(), StorageError> {
    if encoded.is_empty() {
        return Ok(());
    }
    let newest = newest_segment(directory, &layout.segment_names)?;
    let cached = state.append.get(directory).cloned();
    let append = match cached {
        Some(append) if append_cache_is_valid(&append, newest.as_ref()) => append,
        _ => {
            let append = load_append_state(directory, layout, newest)?;
            state.append.insert(directory.to_path_buf(), append.clone());
            append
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
        return append_encoded(directory, layout, maximum_file_size, state, append, encoded);
    }
    insert_samples(directory, layout, maximum_file_size, state, encoded)
}

fn append_cache_is_valid(append: &AppendState, newest: Option<&Segment>) -> bool {
    match newest {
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
    layout: &FileLayout,
    newest: Option<Segment>,
) -> Result<AppendState, StorageError> {
    let Some(segment) = newest else {
        return Ok(AppendState::new(Segment::new(
            directory,
            None,
            &layout.segment_names,
        )));
    };
    let existing = read_segment(&segment.path, layout)?.samples;
    let (file_exists, file_size) = sample_file_status(&segment.path)?;
    Ok(AppendState {
        segment,
        newest: existing.last().and_then(|sample| sample.timestamp),
        file_exists,
        file_size,
    })
}

fn append_encoded(
    directory: &FilePath,
    layout: &FileLayout,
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
            append_data(directory, &mut append, &pending, state.durability)?;
            pending.clear();
            append = AppendState::new(Segment::new(directory, Some(key), &layout.segment_names));
        }
        pending.extend_from_slice(data);
        append.newest = Some(timestamp);
    }
    append_data(directory, &mut append, &pending, state.durability)?;
    state.append.insert(directory.to_path_buf(), append);
    Ok(())
}

fn append_data(
    directory: &FilePath,
    append: &mut AppendState,
    data: &[u8],
    durability: FileDurability,
) -> Result<(), StorageError> {
    if data.is_empty() {
        return Ok(());
    }
    if append.file_exists {
        let mut file = OpenOptions::new().append(true).open(&append.segment.path)?;
        file.write_all(data)?;
        if durability.syncs_files() {
            file.sync_all()?;
        }
    } else {
        create_directories(directory, durability)?;
        atomic_write(&append.segment.path, data, durability)?;
        append.file_exists = true;
    }
    append.file_size += data.len() as u64;
    Ok(())
}

fn insert_samples(
    directory: &FilePath,
    layout: &FileLayout,
    maximum_file_size: Option<u64>,
    state: &mut State,
    encoded: &[(Sample, Bytes)],
) -> Result<(), StorageError> {
    state.append.remove(directory);
    let segments = list_segments(directory, &layout.segment_names)?;
    let mut groups = BTreeMap::<isize, Vec<Sample>>::new();
    for (sample, _) in encoded {
        let key = required_segment_key(sample)?;
        let index = segments
            .partition_point(|segment| segment.key.is_none_or(|segment_key| segment_key <= key))
            as isize
            - 1;
        groups.entry(index).or_default().push(sample.clone());
    }
    for (index, new_samples) in groups {
        let segment = if index >= 0 {
            segments[index as usize].clone()
        } else {
            Segment::new(directory, None, &layout.segment_names)
        };
        let mut content = if index >= 0 {
            read_segment(&segment.path, layout)?
        } else {
            SampleTree::empty()
        };
        let mut added = SampleTree::new(new_samples, BTreeMap::new());
        added.canonicalize();
        merge_history(&mut content, &added);
        write_segment(
            directory,
            layout,
            maximum_file_size,
            state,
            &segment,
            &content.samples,
        )?;
    }
    Ok(())
}

fn required_segment_key(sample: &Sample) -> Result<i128, StorageError> {
    sample
        .timestamp
        .map(segment_key)
        .ok_or_else(|| StorageError::InvalidData("sample has no timestamp".to_owned()))
}

fn write_segment(
    directory: &FilePath,
    layout: &FileLayout,
    maximum_file_size: Option<u64>,
    state: &mut State,
    segment: &Segment,
    samples: &[Sample],
) -> Result<(), StorageError> {
    state.append.remove(directory);
    let result = (|| {
        if samples.is_empty() {
            remove_file(&segment.path, state.durability)?;
            return Ok(());
        }
        let encoded = samples
            .iter()
            .map(|sample| layout.format.encode_sample(sample))
            .collect::<Result<Vec<_>, _>>()?;
        let total_size = encoded.iter().try_fold(0u64, |total, data| {
            total
                .checked_add(data.len() as u64)
                .ok_or_else(|| StorageError::InvalidData("sample segment is too large".to_owned()))
        })?;
        let chunk_count =
            maximum_file_size.map_or(1, |maximum| total_size.div_ceil(maximum).max(1));
        let chunk_size = total_size / chunk_count;
        let mut chunks = vec![(segment.key, BytesMut::new())];
        for (index, (sample, data)) in samples.iter().zip(&encoded).enumerate() {
            if chunk_count > 1
                && index > 0
                && chunks
                    .last()
                    .is_some_and(|(_, content)| content.len() as u64 >= chunk_size)
            {
                let key = required_segment_key(sample)?;
                let previous = required_segment_key(&samples[index - 1])?;
                if key > previous {
                    chunks.push((Some(key), BytesMut::new()));
                }
            }
            let (_, content) = chunks
                .last_mut()
                .ok_or_else(|| StorageError::InvalidData("segment chunk is missing".to_owned()))?;
            content.extend_from_slice(data);
        }
        create_directories(directory, state.durability)?;
        for (key, content) in chunks.iter().skip(1) {
            atomic_write(
                &Segment::new(directory, *key, &layout.segment_names).path,
                content,
                state.durability,
            )?;
        }
        let (_, content) = chunks
            .first()
            .ok_or_else(|| StorageError::InvalidData("segment chunk is missing".to_owned()))?;
        atomic_write(&segment.path, content, state.durability)?;
        Ok(())
    })();
    state.append.remove(directory);
    result
}

fn sample_file_status(path: &FilePath) -> Result<(bool, u64), StorageError> {
    match fs::metadata(path) {
        Ok(metadata) => Ok((true, metadata.len())),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok((false, 0)),
        Err(error) => Err(error.into()),
    }
}

fn read_segment(path: &FilePath, layout: &FileLayout) -> Result<SampleTree, StorageError> {
    let data = match fs::read(path) {
        Ok(data) => data,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(SampleTree::empty());
        }
        Err(error) => return Err(error.into()),
    };
    let mut tree = SampleTree::new(layout.format.decode_samples(data.into())?, BTreeMap::new());
    tree.canonicalize();
    Ok(tree)
}

fn read_query_samples(
    directory: &FilePath,
    layout: &FileLayout,
    query: &Query,
) -> Result<Vec<Sample>, StorageError> {
    let limit = query
        .count
        .map(|count| usize::try_from(count).unwrap_or(usize::MAX));
    if limit == Some(0) {
        return Ok(Vec::new());
    }
    let segments = list_segments(directory, &layout.segment_names)?;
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
        let segment = read_segment(&segments[index].path, layout)?;
        result.extend(select_sorted_unique_samples(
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
    layout: &FileLayout,
    query: &Query,
    depth: Option<u64>,
    naming: &dyn FileNaming,
) -> Result<SampleTree, StorageError> {
    let samples = read_query_samples(directory, layout, query)?;
    let mut children = BTreeMap::new();
    if depth != Some(0) {
        let child_depth = depth.map(|depth| depth - 1);
        for (name, child) in child_directories(directory, naming, &layout.reserved_segment_names)? {
            children.insert(name, load_tree(&child, layout, query, child_depth, naming)?);
        }
    }
    Ok(SampleTree::new(samples, children))
}

fn child_directories(
    directory: &FilePath,
    naming: &dyn FileNaming,
    reserved: &[SegmentFileNames],
) -> Result<BTreeMap<String, PathBuf>, StorageError> {
    let mut children = BTreeMap::new();
    for entry in directory_entries(directory)? {
        if !entry.file_type()?.is_dir() {
            continue;
        }
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if validate_directory_name(name, reserved).is_err() {
            continue;
        }
        let Some(component) = naming.component_for_directory_name(name) else {
            continue;
        };
        children.insert(component, entry.path());
    }
    Ok(children)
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
    layout: &FileLayout,
    maximum_file_size: Option<u64>,
    state: &mut State,
    query: &Query,
    depth: Option<u64>,
) -> Result<(), StorageError> {
    if query.count.is_some() {
        delete_first_samples(directory, layout, maximum_file_size, state, query)?;
    } else {
        delete_samples(directory, layout, maximum_file_size, state, query)?;
    }
    if depth == Some(0) {
        return Ok(());
    }
    let child_depth = depth.map(|depth| depth - 1);
    for (_, child) in child_directories(
        directory,
        state.naming.as_ref(),
        &layout.reserved_segment_names,
    )? {
        delete_tree(&child, layout, maximum_file_size, state, query, child_depth)?;
        remove_if_empty(&child, state.durability)?;
    }
    Ok(())
}

fn delete_samples(
    directory: &FilePath,
    layout: &FileLayout,
    maximum_file_size: Option<u64>,
    state: &mut State,
    query: &Query,
) -> Result<(), StorageError> {
    state.append.remove(directory);
    let segments = list_segments(directory, &layout.segment_names)?;
    let interval = SampleRange::new(query.start, query.end);
    for (index, segment) in segments.iter().enumerate() {
        let bounds = bounds(&segments, index);
        if interval.covers(bounds) {
            remove_file(&segment.path, state.durability)?;
        } else if interval.overlaps(bounds) {
            let mut content = read_segment(&segment.path, layout)?;
            let previous = content.samples.len();
            delete_node(&mut content, query, Some(0));
            if content.samples.len() != previous {
                write_segment(
                    directory,
                    layout,
                    maximum_file_size,
                    state,
                    segment,
                    &content.samples,
                )?;
            }
        }
    }
    Ok(())
}

fn delete_first_samples(
    directory: &FilePath,
    layout: &FileLayout,
    maximum_file_size: Option<u64>,
    state: &mut State,
    query: &Query,
) -> Result<(), StorageError> {
    let selected = read_query_samples(directory, layout, query)?
        .into_iter()
        .map(|sample| sample.timestamp)
        .collect::<HashSet<_>>();
    if selected.is_empty() {
        return Ok(());
    }
    state.append.remove(directory);
    let segments = list_segments(directory, &layout.segment_names)?;
    let interval = SampleRange::new(query.start, query.end);
    for (index, segment) in segments.iter().enumerate() {
        if !interval.overlaps(bounds(&segments, index)) {
            continue;
        }
        let content = read_segment(&segment.path, layout)?;
        let previous = content.samples.len();
        let remaining = content
            .samples
            .into_iter()
            .filter(|sample| !selected.contains(&sample.timestamp))
            .collect::<Vec<_>>();
        if remaining.len() != previous {
            write_segment(
                directory,
                layout,
                maximum_file_size,
                state,
                segment,
                &remaining,
            )?;
        }
    }
    Ok(())
}

fn prune_empty_ancestors(
    directory: &FilePath,
    root: &FilePath,
    durability: FileDurability,
) -> Result<(), StorageError> {
    let mut current = directory.to_path_buf();
    while current != root {
        if !remove_if_empty(&current, durability)? {
            break;
        }
        let Some(parent) = current.parent() else {
            break;
        };
        current = parent.to_path_buf();
    }
    Ok(())
}

fn remove_if_empty(directory: &FilePath, durability: FileDurability) -> Result<bool, StorageError> {
    let mut entries = match fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error.into()),
    };
    if entries.next().transpose()?.is_some() {
        return Ok(false);
    }
    match fs::remove_dir(directory) {
        Ok(()) => {
            if durability.syncs_directories() {
                sync_directory(parent_directory(directory))?;
            }
            Ok(true)
        }
        Err(error) if error.kind() == std::io::ErrorKind::DirectoryNotEmpty => Ok(false),
        Err(error) => Err(error.into()),
    }
}

fn parent_directory(path: &FilePath) -> &FilePath {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| FilePath::new("."))
}

fn sync_directory(path: &FilePath) -> Result<(), StorageError> {
    fs::File::open(path)?.sync_all()?;
    Ok(())
}

fn sync_directory_chain(path: &FilePath) -> Result<(), StorageError> {
    let mut directories = vec![path];
    let mut current = path;
    while let Some(parent) = current.parent() {
        if parent.as_os_str().is_empty() {
            if current != FilePath::new(".") {
                directories.push(FilePath::new("."));
            }
            break;
        }
        directories.push(parent);
        current = parent;
    }
    for directory in directories.into_iter().rev() {
        sync_directory(directory)?;
    }
    Ok(())
}

fn create_directories(path: &FilePath, durability: FileDurability) -> Result<(), StorageError> {
    fs::create_dir_all(path)?;
    if durability.syncs_directories() {
        sync_directory_chain(path)?;
    }
    Ok(())
}

fn remove_file(path: &FilePath, durability: FileDurability) -> Result<(), StorageError> {
    match fs::remove_file(path) {
        Ok(()) => {
            if durability.syncs_directories() {
                sync_directory(parent_directory(path))?;
            }
            Ok(())
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

fn atomic_write(
    path: &FilePath,
    data: &[u8],
    durability: FileDurability,
) -> Result<(), StorageError> {
    let parent = parent_directory(path);
    create_directories(parent, durability)?;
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
        if durability.syncs_files() {
            file.sync_all()?;
        }
        if durability.syncs_directories() {
            sync_directory(parent)?;
        }
        drop(file);
        fs::rename(&temporary, path)?;
        if durability.syncs_directories() {
            sync_directory(parent)?;
        }
        Ok(())
    })();
    if result.is_err() {
        let _ = remove_file(&temporary, durability);
    }
    result
}
