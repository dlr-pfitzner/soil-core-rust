use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Write};
use std::path::{Path as FilePath, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use bytes::Bytes;

use super::naming::{FileNaming, PlainFileNaming};
use super::storage::validate_directory_name;
use crate::components::{
    AsyncProvider, AsyncReceiver, AsyncStorage, ComponentError, Provider, Receiver, Storage,
};
use crate::encoding::format_float;
use crate::storage::node::select_samples;
use crate::storage::{Query, StorageError};
use crate::{Path, Sample, SampleTree, Timestamp, Value, ValueType};

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Debug)]
pub struct FileExtensions {
    typed: Vec<(String, ValueType)>,
    text: BTreeSet<String>,
}

impl FileExtensions {
    pub fn new(
        typed: Vec<(String, ValueType)>,
        text: BTreeSet<String>,
    ) -> Result<Self, StorageError> {
        let mut seen = BTreeSet::new();
        for (extension, value_type) in &typed {
            validate_extension(extension)?;
            if !seen.insert(extension.clone()) {
                return Err(StorageError::InvalidData(format!(
                    "duplicate file extension {extension:?}"
                )));
            }
            if !matches!(
                value_type,
                ValueType::String
                    | ValueType::Integer
                    | ValueType::Double
                    | ValueType::Null
                    | ValueType::Data
            ) {
                return Err(StorageError::InvalidData(format!(
                    "file extension {extension:?} has unsupported type {value_type:?}"
                )));
            }
        }
        for extension in &text {
            validate_extension(extension)?;
            if seen.contains(extension) {
                return Err(StorageError::InvalidData(format!(
                    "file extension {extension:?} is both typed and text"
                )));
            }
        }
        for required in [
            ValueType::String,
            ValueType::Integer,
            ValueType::Double,
            ValueType::Null,
            ValueType::Data,
        ] {
            if !typed.iter().any(|(_, value_type)| *value_type == required) {
                return Err(StorageError::InvalidData(format!(
                    "no file extension for {required:?}"
                )));
            }
        }
        Ok(Self { typed, text })
    }

    pub fn classify(&self, name: &str) -> (String, ValueType) {
        let extension = extension(name).to_ascii_lowercase();
        if let Some((_, value_type)) = self
            .typed
            .iter()
            .find(|(candidate, _)| candidate == &extension)
        {
            return (name[..name.len() - extension.len()].to_owned(), *value_type);
        }
        if self.text.contains(&extension) {
            return (name.to_owned(), ValueType::String);
        }
        (name.to_owned(), ValueType::Data)
    }

    pub fn file_name(&self, name: &str, value_type: ValueType) -> Result<String, StorageError> {
        let extension = extension(name).to_ascii_lowercase();
        if value_type == ValueType::String && self.text.contains(&extension) {
            return Ok(name.to_owned());
        }
        if value_type == ValueType::Data
            && !extension.is_empty()
            && !self
                .typed
                .iter()
                .any(|(candidate, _)| candidate == &extension)
            && !self.text.contains(&extension)
        {
            return Ok(name.to_owned());
        }
        let suffix = self
            .typed
            .iter()
            .find(|(_, candidate)| *candidate == value_type)
            .map(|(extension, _)| extension.as_str())
            .ok_or_else(|| {
                StorageError::InvalidData(format!("values of type {value_type:?} cannot be stored"))
            })?;
        Ok(format!("{name}{suffix}"))
    }
}

impl Default for FileExtensions {
    fn default() -> Self {
        Self {
            typed: vec![
                (".txt".to_owned(), ValueType::String),
                (".int".to_owned(), ValueType::Integer),
                (".float".to_owned(), ValueType::Double),
                (".null".to_owned(), ValueType::Null),
                (".bin".to_owned(), ValueType::Data),
            ],
            text: [
                ".json", ".md", ".csv", ".tsv", ".xml", ".yaml", ".yml", ".toml", ".ini", ".cfg",
                ".conf", ".html", ".log", ".rst",
            ]
            .into_iter()
            .map(str::to_owned)
            .collect(),
        }
    }
}

#[derive(Clone)]
pub struct FileSystemStorage {
    inner: Arc<Inner>,
}

struct Inner {
    directory: PathBuf,
    naming: Arc<dyn FileNaming>,
    extensions: FileExtensions,
    lock: Mutex<()>,
}

#[derive(Default)]
struct Entry {
    files: Vec<FileEntry>,
    directory: Option<PathBuf>,
}

struct FileEntry {
    path: PathBuf,
    value_type: ValueType,
    modified: i128,
}

impl Entry {
    fn newest(&self) -> Option<&FileEntry> {
        self.files.iter().max_by(|left, right| {
            left.modified
                .cmp(&right.modified)
                .then_with(|| left.path.cmp(&right.path))
        })
    }
}

impl FileSystemStorage {
    pub fn new(directory: impl Into<PathBuf>) -> Self {
        Self::with_options(
            directory,
            Arc::new(PlainFileNaming::new()),
            FileExtensions::default(),
        )
    }

    pub fn with_naming(directory: impl Into<PathBuf>, naming: Arc<dyn FileNaming>) -> Self {
        Self::with_options(directory, naming, FileExtensions::default())
    }

    pub fn with_extensions(directory: impl Into<PathBuf>, extensions: FileExtensions) -> Self {
        Self::with_options(directory, Arc::new(PlainFileNaming::new()), extensions)
    }

    pub fn with_options(
        directory: impl Into<PathBuf>,
        naming: Arc<dyn FileNaming>,
        extensions: FileExtensions,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                directory: directory.into(),
                naming,
                extensions,
                lock: Mutex::new(()),
            }),
        }
    }

    pub fn read_sync(&self, query: &Query) -> Result<SampleTree, StorageError> {
        let _guard = self.inner.lock.lock().map_err(|_| StorageError::Poisoned)?;
        self.read_query(query)
    }

    pub fn accept_at(
        &self,
        tree: &SampleTree,
        path: &Path,
        now: Timestamp,
    ) -> Result<(), StorageError> {
        let _guard = self.inner.lock.lock().map_err(|_| StorageError::Poisoned)?;
        self.accept_tree(tree, path, now)
    }

    pub fn delete_sync(&self, query: &Query) -> Result<(), StorageError> {
        let _guard = self.inner.lock.lock().map_err(|_| StorageError::Poisoned)?;
        self.delete_query(query)
    }

    fn read_query(&self, query: &Query) -> Result<SampleTree, StorageError> {
        if query.path.is_empty() {
            return self.read_entry(
                &Entry {
                    files: Vec::new(),
                    directory: Some(self.inner.directory.clone()),
                },
                query,
                query.depth,
            );
        }
        let Some((component, parent)) = query.path.split_last() else {
            return Ok(SampleTree::empty());
        };
        let directory = self.directory_of(parent)?;
        let Some(entry) = self.scan(&directory)?.remove(component) else {
            return Ok(SampleTree::empty());
        };
        self.read_entry(&entry, query, query.depth)
    }

    fn read_entry(
        &self,
        entry: &Entry,
        query: &Query,
        depth: Option<u64>,
    ) -> Result<SampleTree, StorageError> {
        let samples = match entry.newest() {
            Some(file) => {
                let sample = self.read_sample(file)?;
                select_samples(&[sample], query.start, query.end, query.count)
            }
            None => Vec::new(),
        };
        let mut children = BTreeMap::new();
        if let Some(directory) = &entry.directory
            && depth != Some(0)
        {
            let child_depth = depth.map(|depth| depth - 1);
            for (component, child) in self.scan(directory)? {
                children.insert(component, self.read_entry(&child, query, child_depth)?);
            }
        }
        Ok(SampleTree::new(samples, children))
    }

    fn read_sample(&self, file: &FileEntry) -> Result<Sample, StorageError> {
        let data = fs::read(&file.path)?;
        Ok(Sample::new(
            decode_value(&data, file.value_type)?,
            Some(timestamp_from_nanos(file.modified)),
        ))
    }

    fn accept_tree(
        &self,
        tree: &SampleTree,
        path: &Path,
        now: Timestamp,
    ) -> Result<(), StorageError> {
        if path.is_empty() {
            if !tree.samples.is_empty() {
                return Err(StorageError::InvalidData(
                    "the root node cannot have a value".to_owned(),
                ));
            }
            return self.save_children(tree, &self.inner.directory, now);
        }
        let Some((component, parent)) = path.split_last() else {
            return Ok(());
        };
        let parent = self.directory_of(parent)?;
        self.save_node(tree, &parent, component, now)
    }

    fn save_children(
        &self,
        tree: &SampleTree,
        directory: &FilePath,
        now: Timestamp,
    ) -> Result<(), StorageError> {
        for (component, child) in &tree.children {
            self.save_node(child, directory, component, now)?;
        }
        Ok(())
    }

    fn save_node(
        &self,
        tree: &SampleTree,
        parent: &FilePath,
        component: &str,
        now: Timestamp,
    ) -> Result<(), StorageError> {
        let name = self.valid_name(component)?;
        if !tree.samples.is_empty() {
            self.save_sample(&tree.samples, parent, component, &name, now)?;
        }
        self.save_children(tree, &parent.join(name), now)
    }

    fn save_sample(
        &self,
        samples: &[Sample],
        parent: &FilePath,
        component: &str,
        name: &str,
        now: Timestamp,
    ) -> Result<(), StorageError> {
        let mut newest: Option<Sample> = None;
        for sample in samples {
            let candidate =
                Sample::new(sample.value.clone(), Some(sample.timestamp.unwrap_or(now)));
            if newest
                .as_ref()
                .is_none_or(|current| candidate.timestamp >= current.timestamp)
            {
                newest = Some(candidate);
            }
        }
        let Some(newest) = newest else {
            return Ok(());
        };
        let timestamp = newest.timestamp.unwrap_or(now);
        let modified = nanos_from_timestamp(timestamp);
        let mut entry = self.scan(parent)?.remove(component).unwrap_or_default();
        if entry
            .newest()
            .is_some_and(|current| current.modified > modified)
        {
            return Ok(());
        }
        let data = encode_value(&newest.value)?;
        let value_type = newest.value.value_type();
        let existing = entry
            .files
            .iter()
            .filter(|file| file.value_type == value_type)
            .min_by(|left, right| left.path.cmp(&right.path))
            .map(|file| file.path.clone());
        let target = match existing {
            Some(path) => path,
            None => parent.join(self.inner.extensions.file_name(name, value_type)?),
        };
        let file_name = target
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| {
                StorageError::InvalidData("file system target has no valid file name".to_owned())
            })?;
        if file_name.len() > 255 {
            return Err(StorageError::InvalidData(format!(
                "the file name for {component:?} is too long"
            )));
        }
        atomic_write(&target, &data, timestamp)?;
        for file in &entry.files {
            if file.path != target {
                match fs::remove_file(&file.path) {
                    Ok(()) => {}
                    Err(error) if error.kind() == ErrorKind::NotFound => {}
                    Err(error) => return Err(error.into()),
                }
            }
        }
        entry.files.clear();
        Ok(())
    }

    fn delete_query(&self, query: &Query) -> Result<(), StorageError> {
        if query.path.is_empty() {
            let entry = Entry {
                files: Vec::new(),
                directory: Some(self.inner.directory.clone()),
            };
            return self.delete_entry(&entry, query, query.depth);
        }
        let Some((component, parent)) = query.path.split_last() else {
            return Ok(());
        };
        let parent_directory = self.directory_of(parent)?;
        let Some(entry) = self.scan(&parent_directory)?.remove(component) else {
            return Ok(());
        };
        self.delete_entry(&entry, query, query.depth)?;
        let mut ancestor = parent_directory;
        while ancestor != self.inner.directory && remove_if_empty(&ancestor) {
            let Some(parent) = ancestor.parent() else {
                break;
            };
            ancestor = parent.to_path_buf();
        }
        Ok(())
    }

    fn delete_entry(
        &self,
        entry: &Entry,
        query: &Query,
        depth: Option<u64>,
    ) -> Result<(), StorageError> {
        if let Some(file) = entry.newest() {
            let sample = Sample::new(Value::Null, Some(timestamp_from_nanos(file.modified)));
            if !select_samples(&[sample], query.start, query.end, query.count).is_empty() {
                for file in &entry.files {
                    match fs::remove_file(&file.path) {
                        Ok(()) => {}
                        Err(error) if error.kind() == ErrorKind::NotFound => {}
                        Err(error) => return Err(error.into()),
                    }
                }
            }
        }
        let Some(directory) = &entry.directory else {
            return Ok(());
        };
        if depth == Some(0) {
            return Ok(());
        }
        let child_depth = depth.map(|depth| depth - 1);
        for child in self.scan(directory)?.values() {
            self.delete_entry(child, query, child_depth)?;
        }
        if directory != &self.inner.directory {
            remove_if_empty(directory);
        }
        Ok(())
    }

    fn scan(&self, directory: &FilePath) -> Result<BTreeMap<String, Entry>, StorageError> {
        let iterator = match fs::read_dir(directory) {
            Ok(iterator) => iterator,
            Err(error)
                if matches!(error.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) =>
            {
                return Ok(BTreeMap::new());
            }
            Err(error) => return Err(error.into()),
        };
        let mut items = iterator.collect::<Result<Vec<_>, _>>()?;
        items.sort_by_key(|entry| entry.file_name());
        let mut result = BTreeMap::<String, Entry>::new();
        for item in items {
            let Some(name) = item.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            if name.starts_with('.') {
                continue;
            }
            let metadata = match fs::metadata(item.path()) {
                Ok(metadata) => metadata,
                Err(error) if error.kind() == ErrorKind::NotFound => continue,
                Err(error) => return Err(error.into()),
            };
            if metadata.is_dir() {
                let Some(component) = self.component(&name)? else {
                    continue;
                };
                result.entry(component).or_default().directory = Some(item.path());
            } else if metadata.is_file() {
                let (name, value_type) = self.inner.extensions.classify(&name);
                let Some(component) = self.component(&name)? else {
                    continue;
                };
                let modified = system_time_nanos(metadata.modified()?);
                result.entry(component).or_default().files.push(FileEntry {
                    path: item.path(),
                    value_type,
                    modified,
                });
            }
        }
        Ok(result)
    }

    fn component(&self, name: &str) -> Result<Option<String>, StorageError> {
        let Some(component) = self.inner.naming.component_for_directory_name(name) else {
            return Ok(None);
        };
        let Ok(canonical) = self.inner.naming.directory_name(&component) else {
            return Ok(None);
        };
        if canonical != name || validate_directory_name(&canonical, &[]).is_err() {
            return Ok(None);
        }
        Ok(Some(component))
    }

    fn directory_of(&self, path: &[String]) -> Result<PathBuf, StorageError> {
        let mut directory = self.inner.directory.clone();
        for component in path {
            directory = directory.join(self.valid_name(component)?);
        }
        Ok(directory)
    }

    fn valid_name(&self, component: &str) -> Result<String, StorageError> {
        let name = self.inner.naming.directory_name(component)?;
        if name.starts_with('.') {
            return Err(StorageError::InvalidData(format!(
                "hidden path component {component:?} cannot be stored"
            )));
        }
        validate_directory_name(&name, &[])?;
        Ok(name)
    }
}

impl Receiver for FileSystemStorage {
    fn accept(&self, tree: &SampleTree, path: &Path) -> Result<(), StorageError> {
        self.accept_at(tree, path, Timestamp::now())
    }
}

impl Provider for FileSystemStorage {
    fn read(&self, query: &Query) -> Result<SampleTree, StorageError> {
        self.read_sync(query)
    }
}

impl Storage for FileSystemStorage {
    fn delete(&self, query: &Query) -> Result<(), StorageError> {
        self.delete_sync(query)
    }
}

#[async_trait]
impl AsyncReceiver for FileSystemStorage {
    async fn accept(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        let storage = self.clone();
        run_blocking(move || storage.accept_at(&tree, &path, Timestamp::now())).await
    }
}

#[async_trait]
impl AsyncProvider for FileSystemStorage {
    async fn read(&self, query: Query) -> Result<SampleTree, ComponentError> {
        let storage = self.clone();
        run_blocking(move || storage.read_sync(&query)).await
    }
}

#[async_trait]
impl AsyncStorage for FileSystemStorage {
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

fn validate_extension(extension: &str) -> Result<(), StorageError> {
    if extension.len() < 2
        || !extension.starts_with('.')
        || extension != extension.to_ascii_lowercase()
        || extension.contains('/')
    {
        return Err(StorageError::InvalidData(format!(
            "invalid file extension {extension:?}"
        )));
    }
    Ok(())
}

fn extension(name: &str) -> &str {
    name.rfind('.').map_or("", |index| &name[index..])
}

fn encode_value(value: &Value) -> Result<Vec<u8>, StorageError> {
    match value {
        Value::Null => Ok(Vec::new()),
        Value::Integer(value) => Ok(value.to_string().into_bytes()),
        Value::Double(value) if value.is_nan() => Ok(b"nan".to_vec()),
        Value::Double(value) if *value == f64::INFINITY => Ok(b"inf".to_vec()),
        Value::Double(value) if *value == f64::NEG_INFINITY => Ok(b"-inf".to_vec()),
        Value::Double(value) => format_float(*value)
            .map(String::into_bytes)
            .map_err(|error| StorageError::Codec(error.to_string())),
        Value::String(value) => Ok(value.as_bytes().to_vec()),
        Value::Data(value) => Ok(value.to_vec()),
        Value::Path(_) | Value::List(_) | Value::Map(_) => Err(StorageError::InvalidData(format!(
            "values of type {:?} cannot be stored",
            value.value_type()
        ))),
    }
}

fn decode_value(data: &[u8], value_type: ValueType) -> Result<Value, StorageError> {
    match value_type {
        ValueType::Null => Ok(Value::Null),
        ValueType::Integer => std::str::from_utf8(data)
            .ok()
            .and_then(|text| text.trim().parse::<i64>().ok())
            .map(Value::Integer)
            .ok_or_else(|| StorageError::Codec("invalid integer file content".to_owned())),
        ValueType::Double => std::str::from_utf8(data)
            .ok()
            .and_then(|text| text.trim().parse::<f64>().ok())
            .map(Value::Double)
            .ok_or_else(|| StorageError::Codec("invalid double file content".to_owned())),
        ValueType::String => String::from_utf8(data.to_vec())
            .map(Value::String)
            .map_err(|error| StorageError::Codec(error.to_string())),
        ValueType::Data => Ok(Value::Data(Bytes::copy_from_slice(data))),
        ValueType::Path | ValueType::List | ValueType::Map => Err(StorageError::InvalidData(
            format!("values of type {value_type:?} cannot be stored"),
        )),
    }
}

fn atomic_write(path: &FilePath, data: &[u8], timestamp: Timestamp) -> Result<(), StorageError> {
    let parent = path.parent().ok_or_else(|| {
        StorageError::InvalidData("file system target has no parent directory".to_owned())
    })?;
    fs::create_dir_all(parent)?;
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| StorageError::InvalidData("invalid target file name".to_owned()))?;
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
        file.set_modified(system_time(timestamp)?)?;
        drop(file);
        fs::rename(&temporary, path)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    result
}

fn remove_if_empty(directory: &FilePath) -> bool {
    match fs::remove_dir(directory) {
        Ok(()) => true,
        Err(error) if error.kind() == ErrorKind::NotFound => true,
        Err(_) => false,
    }
}

fn system_time_nanos(time: SystemTime) -> i128 {
    match time.duration_since(UNIX_EPOCH) {
        Ok(duration) => duration.as_nanos() as i128,
        Err(error) => -(error.duration().as_nanos() as i128),
    }
}

fn timestamp_from_nanos(nanoseconds: i128) -> Timestamp {
    let micros = (nanoseconds + 500).div_euclid(1_000);
    let micros = micros.clamp(
        Timestamp::MIN_UNIX_MICROS as i128,
        Timestamp::MAX_UNIX_MICROS as i128,
    ) as i64;
    Timestamp::from_unix_micros(micros)
}

fn nanos_from_timestamp(timestamp: Timestamp) -> i128 {
    timestamp.as_unix_micros() as i128 * 1_000
}

fn system_time(timestamp: Timestamp) -> Result<SystemTime, StorageError> {
    let nanoseconds = nanos_from_timestamp(timestamp);
    let (base, duration, add) = if nanoseconds >= 0 {
        (UNIX_EPOCH, duration_from_nanos(nanoseconds as u128), true)
    } else {
        (
            UNIX_EPOCH,
            duration_from_nanos(nanoseconds.unsigned_abs()),
            false,
        )
    };
    let result = if add {
        base.checked_add(duration)
    } else {
        base.checked_sub(duration)
    };
    result.ok_or_else(|| {
        StorageError::InvalidData("timestamp is outside the system time range".to_owned())
    })
}

fn duration_from_nanos(nanoseconds: u128) -> Duration {
    Duration::new(
        (nanoseconds / 1_000_000_000) as u64,
        (nanoseconds % 1_000_000_000) as u32,
    )
}
