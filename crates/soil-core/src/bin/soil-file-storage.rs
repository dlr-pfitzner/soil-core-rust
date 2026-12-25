use std::collections::BTreeMap;
use std::path::Path as FilePath;
use std::sync::Arc;

use bytes::Bytes;
use soil_core::components::{Provider, Storage};
use soil_core::encoding::{CompactJsonEncoding, JsonEncoding};
use soil_core::storage::{
    BinarySampleFileFormat, FileStorage, FileStorageConfig, MemoryStorage, Query, SampleFileFormat,
    StorageError, TextSampleFileFormat,
};
use soil_core::{Path, Sample, SampleTree, Timestamp, Value};

const USAGE: &str = "usage: soil-file-storage write|verify <directory> [maximum-file-size] [format-file-name] [binary|binary-json|binary-compact-json|text|compact-text]";

fn time(seconds: f64) -> Timestamp {
    Timestamp::from_unix_seconds(seconds).unwrap()
}

fn scenario() -> SampleTree {
    let samples = vec![
        Sample::new(Value::Null, Some(time(1000.0))),
        Sample::new(Value::Integer(-5), Some(time(1001.0))),
        Sample::new(Value::Double(1.5), Some(time(1002.0))),
        Sample::new(
            Value::String("two\nlines 🌱".to_owned()),
            Some(time(1003.0)),
        ),
        Sample::new(
            Value::Data(Bytes::from_static(&[0, 255])),
            Some(time(1004.0)),
        ),
        Sample::new(Value::Path(Path::from(["a", "b"])), Some(time(1005.0))),
        Sample::new(
            Value::List(vec![Value::Integer(1), Value::from("x")]),
            Some(time(1006.0)),
        ),
        Sample::new(
            Value::map([("b", Value::Integer(2)), ("a", Value::List(Vec::new()))]),
            Some(time(1007.0)),
        ),
    ];
    let children = BTreeMap::from([
        (
            "A".to_owned(),
            SampleTree::of_value(Value::Integer(100), Some(time(1001.0))),
        ),
        (
            "Grüße 🌱".to_owned(),
            SampleTree::of_value(Value::from("child"), Some(time(1002.0))),
        ),
        (
            String::new(),
            SampleTree::of_value(Value::Integer(102), Some(time(1003.0))),
        ),
        (
            "samples.bin".to_owned(),
            SampleTree::of_value(Value::Integer(103), Some(time(1004.0))),
        ),
        (
            "nested".to_owned(),
            SampleTree::new(
                Vec::new(),
                BTreeMap::from([(
                    "a/b".to_owned(),
                    SampleTree::of_value(Value::Path(Path::from(["x", "y"])), Some(time(1005.0))),
                )]),
            ),
        ),
    ]);
    SampleTree::new(samples, children)
}

fn apply_operations(storage: &dyn Storage) -> Result<(), StorageError> {
    let root = Path::from(["root"]);
    storage.accept(&scenario(), &root)?;
    storage.accept(
        &SampleTree::of_value(Value::from("newest"), Some(time(2000.0))),
        &root,
    )?;
    storage.accept(
        &SampleTree::of_value(Value::from("backfill"), Some(time(1002.5))),
        &root,
    )?;
    storage.accept(
        &SampleTree::of_value(Value::Integer(999), Some(time(1002.0))),
        &root,
    )?;
    storage.accept(
        &SampleTree::of_value(Value::Integer(101), Some(time(2001.0))),
        &Path::from(["root", "A"]),
    )?;
    storage.delete(
        &Query::new(root.clone())
            .with_range(Some(time(1001.0)), Some(time(1004.0)))
            .with_depth(Some(0))
            .with_count(Some(1)),
    )?;
    storage.delete(&Query::new(Path::from(["root", "samples.bin"])))?;
    Ok(())
}

fn queries() -> Vec<Query> {
    let root = Path::from(["root"]);
    vec![
        Query::new(root.clone()),
        Query::new(root.clone())
            .with_range(Some(time(1001.0)), Some(time(1005.0)))
            .with_depth(Some(0))
            .with_count(Some(2)),
        Query::new(root.clone())
            .with_range(Some(time(2002.0)), Some(time(1001.0)))
            .with_depth(Some(1))
            .with_count(Some(1)),
        Query::new(root).with_depth(Some(1)).with_count(Some(0)),
    ]
}

fn pruned(tree: &SampleTree) -> SampleTree {
    let children = tree
        .children
        .iter()
        .map(|(name, child)| (name.clone(), pruned(child)))
        .filter(|(_, child)| !child.samples.is_empty() || !child.children.is_empty())
        .collect::<BTreeMap<_, _>>();
    SampleTree::new(tree.samples.clone(), children)
}

fn file_storage(
    directory: &FilePath,
    maximum_file_size: Option<u64>,
    format_file_name: Option<&str>,
    format_kind: &str,
) -> Result<FileStorage, StorageError> {
    let mut config = FileStorageConfig::default();
    if let Some(maximum) = maximum_file_size {
        config = config.with_maximum_file_size(maximum);
    }
    let format: Arc<dyn SampleFileFormat> = match format_kind {
        "binary" => match format_file_name {
            Some(file_name) => Arc::new(BinarySampleFileFormat::with_file_name(file_name)),
            None => Arc::new(BinarySampleFileFormat::new()),
        },
        "binary-json" => Arc::new(BinarySampleFileFormat::with_value_encoding_and_file_name(
            Arc::new(JsonEncoding::new()),
            format_file_name.unwrap_or("samples.bin"),
        )),
        "binary-compact-json" => {
            Arc::new(BinarySampleFileFormat::with_value_encoding_and_file_name(
                Arc::new(CompactJsonEncoding::new()),
                format_file_name.unwrap_or("samples.bin"),
            ))
        }
        "text" => Arc::new(TextSampleFileFormat::with_file_name(
            format_file_name.unwrap_or("samples.txt"),
        )),
        "compact-text" => Arc::new(TextSampleFileFormat::with_value_encoding_and_file_name(
            Arc::new(CompactJsonEncoding::new()),
            format_file_name.unwrap_or("samples.txt"),
        )),
        _ => {
            return Err(StorageError::Unsupported(format!(
                "unknown sample format {format_kind}"
            )));
        }
    };
    FileStorage::with_config(directory, config.with_format(format))
}

fn write(
    directory: &FilePath,
    maximum_file_size: Option<u64>,
    format_file_name: Option<&str>,
    format_kind: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let storage = file_storage(directory, maximum_file_size, format_file_name, format_kind)?;
    apply_operations(&storage)?;
    drop(storage);
    let reopened = file_storage(directory, maximum_file_size, format_file_name, format_kind)?;
    for query in queries() {
        reopened.read(&query)?;
    }
    println!("ok Rust FileStorage write");
    Ok(())
}

fn verify(
    directory: &FilePath,
    maximum_file_size: Option<u64>,
    format_file_name: Option<&str>,
    format_kind: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let reference = MemoryStorage::new();
    apply_operations(&reference)?;
    let storage = file_storage(directory, maximum_file_size, format_file_name, format_kind)?;
    for query in queries() {
        let actual = storage.read(&query)?;
        let expected = reference.read(&query)?;
        if pruned(&actual) != pruned(&expected) {
            return Err(format!("file storage query mismatch: {query:?}").into());
        }
    }
    println!("ok Rust FileStorage verify");
    Ok(())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut arguments = std::env::args().skip(1);
    let command = arguments.next().ok_or("missing command")?;
    let directory = arguments.next().ok_or("missing directory")?;
    let maximum_file_size = arguments
        .next()
        .map(|value| value.parse::<u64>())
        .transpose()?;
    let format_file_name = arguments.next();
    let format_kind = arguments.next().unwrap_or_else(|| "binary".to_owned());
    if arguments.next().is_some() {
        return Err(USAGE.into());
    }
    match command.as_str() {
        "write" => write(
            FilePath::new(&directory),
            maximum_file_size,
            format_file_name.as_deref(),
            &format_kind,
        ),
        "verify" => verify(
            FilePath::new(&directory),
            maximum_file_size,
            format_file_name.as_deref(),
            &format_kind,
        ),
        _ => Err(USAGE.into()),
    }
}
