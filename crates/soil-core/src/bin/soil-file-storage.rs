use std::collections::BTreeMap;
use std::path::Path as FilePath;

use bytes::Bytes;
use soil_core::components::{Provider, Storage};
use soil_core::storage::{FileStorage, MemoryStorage, Query, StorageError};
use soil_core::{Path, Sample, SampleTree, Timestamp, Value};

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
) -> Result<FileStorage, StorageError> {
    match maximum_file_size {
        Some(maximum) => FileStorage::with_maximum_file_size(directory, maximum),
        None => Ok(FileStorage::new(directory)),
    }
}

fn write(
    directory: &FilePath,
    maximum_file_size: Option<u64>,
) -> Result<(), Box<dyn std::error::Error>> {
    let storage = file_storage(directory, maximum_file_size)?;
    apply_operations(&storage)?;
    drop(storage);
    let reopened = file_storage(directory, maximum_file_size)?;
    for query in queries() {
        reopened.read(&query)?;
    }
    println!("ok Rust FileStorage write");
    Ok(())
}

fn verify(
    directory: &FilePath,
    maximum_file_size: Option<u64>,
) -> Result<(), Box<dyn std::error::Error>> {
    let reference = MemoryStorage::new();
    apply_operations(&reference)?;
    let storage = file_storage(directory, maximum_file_size)?;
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
    if arguments.next().is_some() {
        return Err("usage: soil-file-storage write|verify <directory> [maximum-file-size]".into());
    }
    match command.as_str() {
        "write" => write(FilePath::new(&directory), maximum_file_size),
        "verify" => verify(FilePath::new(&directory), maximum_file_size),
        _ => Err("usage: soil-file-storage write|verify <directory> [maximum-file-size]".into()),
    }
}
