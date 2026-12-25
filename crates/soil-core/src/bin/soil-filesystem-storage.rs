use std::fs;
use std::path::Path as FilePath;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use bytes::Bytes;
use serde_json::{Value as JsonValue, json};
use soil_core::components::{Provider, Storage};
use soil_core::storage::{
    EscapedFileNaming, FileNaming, FileSystemStorage, PlainFileNaming, Query,
};
use soil_core::{Path, SampleTree, Timestamp, Value};

const BASE: i64 = 1_700_000_000_000_000;

fn time(offset: i64) -> Timestamp {
    Timestamp::from_unix_micros(BASE + offset)
}

fn put(storage: &dyn Storage, path: &[&str], value: Value, offset: i64) {
    storage
        .accept(
            &SampleTree::of_value(value, Some(time(offset))),
            &path.iter().copied().collect::<Path>(),
        )
        .unwrap();
}

fn write_existing(directory: &FilePath, name: &str, content: &[u8], offset: i64) {
    let path = directory.join(name);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(&path, content).unwrap();
    let modified = UNIX_EPOCH + Duration::from_micros((BASE + offset) as u64);
    fs::File::options()
        .write(true)
        .open(path)
        .unwrap()
        .set_modified(modified)
        .unwrap();
}

fn apply_operations(storage: &FileSystemStorage, directory: &FilePath, escaped: bool) {
    if escaped {
        let values: Vec<(&str, Value)> = vec![
            ("Config.json", Value::from("x")),
            ("a.tar.gz", Value::Data(Bytes::from_static(b"x"))),
            ("Photo.PNG", Value::Data(Bytes::from_static(b"x"))),
            ("v1.2", Value::Integer(1)),
            ("Name", Value::from("n")),
            (".hidden", Value::Integer(1)),
            ("a.", Value::Integer(2)),
            ("", Value::Integer(3)),
        ];
        for (index, (component, value)) in values.into_iter().enumerate() {
            put(
                storage,
                &["d.x", component],
                value,
                1_000_000 + index as i64,
            );
        }
        return;
    }

    put(storage, &["room", "temperature"], Value::Double(21.5), 1);
    put(storage, &["room", "name"], Value::from("Living room"), 2);
    put(storage, &["room", "light"], Value::Integer(1), 3);
    put(storage, &["room", "nothing"], Value::Null, 4);
    put(
        storage,
        &["room", "photo"],
        Value::Data(Bytes::from_static(&[0, 255])),
        5,
    );
    put(
        storage,
        &["room", "config.json"],
        Value::from("{\"a\":1}"),
        6,
    );
    put(
        storage,
        &["room", "README"],
        Value::Data(Bytes::from_static(b"readme")),
        7,
    );
    put(storage, &["mutable"], Value::Integer(1), 8);
    put(storage, &["mutable"], Value::from("new"), 9);
    put(storage, &["obsolete"], Value::Integer(9), 10);
    put(storage, &["room", "temperature"], Value::Double(20.0), 0);
    put(storage, &["room", "temperature"], Value::Double(23.5), 11);
    storage
        .delete(&Query::new(Path::from(["obsolete"])))
        .unwrap();
    write_existing(directory, "existing/count.int", b" 7\n", 12);
    write_existing(directory, "existing/config.json", b"{\"a\":1}", 13);
    write_existing(directory, "existing/photo.png", b"\x89PNG", 14);
    write_existing(directory, ".hidden", b"ignored", 15);
}

fn naming(escaped: bool) -> Arc<dyn FileNaming> {
    if escaped {
        Arc::new(EscapedFileNaming::with_options(true, true))
    } else {
        Arc::new(PlainFileNaming::new())
    }
}

fn value_data(value: &Value) -> (String, JsonValue) {
    match value {
        Value::Null => ("null".to_owned(), JsonValue::Null),
        Value::Integer(value) => ("integer".to_owned(), json!(value)),
        Value::Double(value) => ("double".to_owned(), json!(value)),
        Value::String(value) => ("string".to_owned(), json!(value)),
        Value::Data(value) => ("data".to_owned(), json!(hex::encode(value))),
        _ => panic!("unsupported value in filesystem scenario"),
    }
}

fn flatten(
    tree: &SampleTree,
    prefix: &mut Vec<String>,
    entries: &mut Vec<(Vec<String>, JsonValue)>,
) {
    for sample in &tree.samples {
        let (kind, value) = value_data(&sample.value);
        entries.push((
            prefix.clone(),
            json!({
                "path": prefix,
                "type": kind,
                "value": value,
                "timestamp": sample.timestamp.unwrap().as_unix_micros(),
            }),
        ));
    }
    for (name, child) in &tree.children {
        prefix.push(name.clone());
        flatten(child, prefix, entries);
        prefix.pop();
    }
}

fn dump(storage: &FileSystemStorage) {
    let tree = storage.read(&Query::new(Path::default())).unwrap();
    let mut entries = Vec::new();
    flatten(&tree, &mut Vec::new(), &mut entries);
    entries.sort_by(|left, right| left.0.cmp(&right.0));
    let entries = entries
        .into_iter()
        .map(|(_, entry)| entry)
        .collect::<Vec<_>>();
    println!("{}", JsonValue::Array(entries));
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut arguments = std::env::args().skip(1);
    let command = arguments.next().ok_or("missing command")?;
    let directory = arguments.next().ok_or("missing directory")?;
    let escaped = match arguments.next().as_deref() {
        None | Some("plain") => false,
        Some("escaped") => true,
        _ => return Err("naming must be plain or escaped".into()),
    };
    if arguments.next().is_some() {
        return Err("usage: soil-filesystem-storage write|dump <directory> [plain|escaped]".into());
    }
    let directory = FilePath::new(&directory);
    let storage = FileSystemStorage::with_naming(directory, naming(escaped));
    match command.as_str() {
        "write" => apply_operations(&storage, directory, escaped),
        "dump" => dump(&storage),
        _ => return Err("command must be write or dump".into()),
    }
    Ok(())
}
