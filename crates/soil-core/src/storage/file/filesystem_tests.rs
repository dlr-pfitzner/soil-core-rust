use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, OpenOptions};
use std::path::Path as FilePath;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use super::test_support::{TestDirectory, time};
use super::{EscapedFileNaming, FileExtensions, FileStorage, FileSystemStorage};
use bytes::Bytes;

use crate::components::{Provider, Receiver, Storage};
use crate::storage::Query;
use crate::{Path, Sample, SampleTree, Timestamp, Value, ValueType};

fn data(content: &[u8]) -> Value {
    Value::Data(Bytes::copy_from_slice(content))
}

fn put(storage: &FileSystemStorage, path: &[&str], value: Value, seconds: f64) {
    storage
        .accept(
            &SampleTree::of_value(value, Some(time(seconds))),
            &Path::new(path.iter().copied()),
        )
        .unwrap();
}

fn read(storage: &FileSystemStorage, path: &[&str]) -> SampleTree {
    storage
        .read(&Query::new(Path::new(path.iter().copied())))
        .unwrap()
}

fn write(root: &FilePath, name: &str, content: &[u8], seconds: f64) {
    let path = root.join(name);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(&path, content).unwrap();
    set_modified(&path, time(seconds));
}

fn set_modified(path: &FilePath, timestamp: Timestamp) {
    let micros = timestamp.as_unix_micros();
    let time = if micros >= 0 {
        UNIX_EPOCH + Duration::from_micros(micros as u64)
    } else {
        UNIX_EPOCH - Duration::from_micros(micros.unsigned_abs())
    };
    OpenOptions::new()
        .write(true)
        .open(path)
        .unwrap()
        .set_modified(time)
        .unwrap();
}

fn names(path: &FilePath) -> Vec<String> {
    let mut names = fs::read_dir(path)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect::<Vec<_>>();
    names.sort();
    names
}

#[test]
fn writes_supported_types_and_uses_modification_times() {
    let temporary = TestDirectory::new();
    let root = temporary.storage_directory();
    let storage = FileSystemStorage::new(&root);
    let stamp = time(1_700_000_001.123456);
    let values = [
        ("s", Value::from("text"), "s.txt", &b"text"[..]),
        ("i", Value::Integer(42), "i.int", &b"42"[..]),
        ("f", Value::Double(2.5), "f.float", &b"2.5"[..]),
        ("n", Value::Null, "n.null", &b""[..]),
        ("d", data(b"\x00\xff\n"), "d.bin", &b"\x00\xff\n"[..]),
    ];
    for (name, value, _, _) in &values {
        storage
            .accept(
                &SampleTree::of_value(value.clone(), Some(stamp)),
                &Path::from(["room", name]),
            )
            .unwrap();
    }
    assert_eq!(
        names(&root.join("room")),
        vec!["d.bin", "f.float", "i.int", "n.null", "s.txt"]
    );
    for (_, _, file, content) in &values {
        assert_eq!(fs::read(root.join("room").join(file)).unwrap(), *content);
    }
    let tree = read(&storage, &["room"]);
    for (name, value, _, _) in &values {
        assert_eq!(
            tree.children[*name].samples,
            vec![Sample::new(value.clone(), Some(stamp))]
        );
    }
    let modified = fs::metadata(root.join("room").join("i.int"))
        .unwrap()
        .modified()
        .unwrap()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    assert_eq!(modified, 1_700_000_001_123_456_000);
}

#[test]
fn keeps_the_newest_sample_and_replaces_equal_timestamps() {
    let temporary = TestDirectory::new();
    let storage = FileSystemStorage::new(temporary.storage_directory());
    let path = Path::from(["a"]);
    let samples = [1, 3, 2]
        .into_iter()
        .map(|value| {
            Sample::new(
                Value::Integer(value),
                Some(time(1_700_000_000.0 + value as f64)),
            )
        })
        .collect();
    storage
        .accept(&SampleTree::new(samples, BTreeMap::new()), &path)
        .unwrap();
    put(&storage, &["a"], Value::Integer(0), 1_700_000_000.0);
    assert_eq!(read(&storage, &["a"]).samples[0].value, Value::Integer(3));
    put(&storage, &["a"], Value::Integer(4), 1_700_000_003.0);
    assert_eq!(read(&storage, &["a"]).samples[0].value, Value::Integer(4));
    put(&storage, &["a"], Value::from("x"), 1_700_000_004.0);
    assert_eq!(names(&temporary.storage_directory()), vec!["a.txt"]);
    assert_eq!(read(&storage, &["a"]).samples[0].value, Value::from("x"));
}

#[test]
fn writes_values_and_children_and_rejects_invalid_writes() {
    let temporary = TestDirectory::new();
    let root = temporary.storage_directory();
    let storage = FileSystemStorage::new(&root);
    let tree = SampleTree::new(
        vec![Sample::new(Value::Integer(1), Some(time(1_700_000_001.0)))],
        BTreeMap::from([(
            "b".to_owned(),
            SampleTree::of_value(Value::from("x"), Some(time(1_700_000_002.0))),
        )]),
    );
    storage
        .accept(
            &SampleTree::new(Vec::new(), BTreeMap::from([("a".to_owned(), tree.clone())])),
            &Path::empty(),
        )
        .unwrap();
    assert_eq!(names(&root), vec!["a", "a.int"]);
    assert_eq!(read(&storage, &[]).children["a"], tree);

    let invalid = TestDirectory::new();
    let invalid_root = invalid.storage_directory();
    let invalid_storage = FileSystemStorage::new(&invalid_root);
    assert!(
        invalid_storage
            .accept(
                &SampleTree::of_value(Value::Integer(1), Some(time(1_700_000_001.0))),
                &Path::empty(),
            )
            .is_err()
    );
    for (component, value) in [
        ("a", Value::Path(Path::from(["a"]))),
        ("b", Value::List(vec![Value::Integer(1)])),
        ("", Value::Integer(1)),
        (".hidden", Value::Integer(1)),
        ("a/b", Value::Integer(1)),
    ] {
        assert!(
            invalid_storage
                .accept(
                    &SampleTree::of_value(value, Some(time(1_700_000_001.0))),
                    &Path::from([component]),
                )
                .is_err()
        );
    }
    assert!(!invalid_root.exists());
}

#[test]
fn reads_existing_files_verbatim_and_ignores_hidden_files() {
    let temporary = TestDirectory::new();
    let root = temporary.storage_directory();
    write(&root, "notes.txt", "héllo\n".as_bytes(), 1_700_000_001.0);
    write(&root, "count.int", b" 7\n", 1_700_000_002.0);
    write(&root, "level.float", b"1e3", 1_700_000_003.0);
    write(&root, "empty.null", b"ignored", 1_700_000_004.0);
    write(&root, "config.json", b"{\"a\": 1}", 1_700_000_005.0);
    write(&root, "photo.png", b"\x89PNG", 1_700_000_006.0);
    write(&root, "README", b"readme", 1_700_000_007.0);
    write(&root, ".DS_Store", b"x", 1_700_000_008.0);
    write(&root, "sub/a.bin", b"\x01", 1_700_000_009.0);
    let storage = FileSystemStorage::new(&root);
    let tree = read(&storage, &[]);
    assert_eq!(
        tree.children.keys().map(String::as_str).collect::<Vec<_>>(),
        vec![
            "README",
            "config.json",
            "count",
            "empty",
            "level",
            "notes",
            "photo.png",
            "sub",
        ]
    );
    let expected = [
        ("notes", Value::from("héllo\n"), 1.0),
        ("count", Value::Integer(7), 2.0),
        ("level", Value::Double(1000.0), 3.0),
        ("empty", Value::Null, 4.0),
        ("config.json", Value::from("{\"a\": 1}"), 5.0),
        ("photo.png", data(b"\x89PNG"), 6.0),
        ("README", data(b"readme"), 7.0),
    ];
    for (name, value, offset) in expected {
        assert_eq!(
            tree.children[name].samples,
            vec![Sample::new(value, Some(time(1_700_000_000.0 + offset)))]
        );
    }
    assert_eq!(
        tree.children["sub"].children["a"].samples,
        vec![Sample::new(data(b"\x01"), Some(time(1_700_000_009.0)),)]
    );
}

#[test]
fn newest_file_wins_and_invalid_content_is_an_error() {
    let temporary = TestDirectory::new();
    let root = temporary.storage_directory();
    write(&root, "a.int", b"1", 1_700_000_001.0);
    write(&root, "a.txt", b"two", 1_700_000_002.0);
    let storage = FileSystemStorage::new(&root);
    assert_eq!(
        read(&storage, &["a"]).samples,
        vec![Sample::new(Value::from("two"), Some(time(1_700_000_002.0)),)]
    );
    write(&root, "broken.int", b"abc", 1_700_000_003.0);
    assert!(storage.read(&Query::new(Path::empty())).is_err());
}

#[test]
fn writing_preserves_existing_names_and_dotted_components() {
    let temporary = TestDirectory::new();
    let root = temporary.storage_directory();
    write(&root, "config.json", b"old", 1_700_000_001.0);
    write(&root, "README", b"old", 1_700_000_001.0);
    let storage = FileSystemStorage::new(&root);
    put(
        &storage,
        &["config.json"],
        Value::from("new"),
        1_700_000_002.0,
    );
    put(&storage, &["README"], data(b"new"), 1_700_000_002.0);
    put(&storage, &["photo.png"], data(b"png"), 1_700_000_002.0);
    put(&storage, &["new.json"], Value::from("x"), 1_700_000_002.0);
    put(&storage, &["a.json"], Value::Integer(1), 1_700_000_002.0);
    assert_eq!(
        names(&root),
        vec![
            "README",
            "a.json.int",
            "config.json",
            "new.json",
            "photo.png"
        ]
    );
    assert_eq!(fs::read(root.join("config.json")).unwrap(), b"new");

    for (index, (component, value)) in [
        ("a.int", Value::from("x")),
        ("a.int", Value::Integer(1)),
        ("v1.2", data(b"x")),
        ("b.json", data(b"x")),
    ]
    .into_iter()
    .enumerate()
    {
        let root = temporary.storage_directory().join(index.to_string());
        let storage = FileSystemStorage::new(&root);
        put(&storage, &[component], value.clone(), 1_700_000_001.0);
        assert_eq!(
            read(&storage, &[component]).samples,
            vec![Sample::new(value, Some(time(1_700_000_001.0)))]
        );
    }
}

#[test]
fn queries_and_deletes_keep_reference_semantics() {
    let temporary = TestDirectory::new();
    let root = temporary.storage_directory();
    let storage = FileSystemStorage::new(&root);
    put(&storage, &["a"], Value::Integer(1), 1_700_000_005.0);
    let path = Path::from(["a"]);
    let stamp = time(1_700_000_005.0);
    assert!(
        storage
            .read(&Query::new(path.clone()).with_range(Some(stamp), None))
            .unwrap()
            .samples
            .is_empty()
    );
    assert_eq!(
        storage
            .read(&Query::new(path.clone()).with_range(Some(time(1_700_000_004.0)), Some(stamp)),)
            .unwrap()
            .samples
            .len(),
        1
    );
    assert!(
        storage
            .read(&Query::new(path.clone()).with_range(None, Some(time(1_700_000_004.0))))
            .unwrap()
            .samples
            .is_empty()
    );
    assert!(
        storage
            .read(&Query::new(path.clone()).with_count(Some(0)))
            .unwrap()
            .samples
            .is_empty()
    );
    assert!(
        storage
            .read(&Query::new(Path::empty()).with_depth(Some(0)))
            .unwrap()
            .children
            .is_empty()
    );

    storage
        .delete(&Query::new(path.clone()).with_count(Some(0)))
        .unwrap();
    assert_eq!(read(&storage, &[]).total_samples(), 1);
    storage
        .delete(&Query::new(path.clone()).with_range(Some(time(1_700_000_006.0)), None))
        .unwrap();
    assert_eq!(read(&storage, &[]).total_samples(), 1);
    storage.delete(&Query::new(path.clone())).unwrap();
    assert!(!root.join("a.int").exists());
}

#[test]
fn delete_honors_depth_and_preserves_unrelated_content() {
    let temporary = TestDirectory::new();
    let root = temporary.storage_directory();
    let storage = FileSystemStorage::new(&root);
    let tree = SampleTree::new(
        vec![Sample::new(Value::Integer(1), Some(time(1_700_000_001.0)))],
        BTreeMap::from([(
            "b".to_owned(),
            SampleTree::of_value(Value::Integer(2), Some(time(1_700_000_001.0))),
        )]),
    );
    storage.accept(&tree, &Path::from(["a"])).unwrap();
    storage
        .delete(&Query::new(Path::from(["a"])).with_depth(Some(0)))
        .unwrap();
    assert_eq!(names(&root), vec!["a"]);
    assert_eq!(read(&storage, &[]).total_samples(), 1);
    write(&root, "a/.keep", b"", 1_700_000_001.0);
    storage.delete(&Query::new(Path::from(["a"]))).unwrap();
    assert_eq!(names(&root.join("a")), vec![".keep"]);

    let shadowed = TestDirectory::new();
    let shadowed_root = shadowed.storage_directory();
    write(&shadowed_root, "a.int", b"1", 1_700_000_001.0);
    write(&shadowed_root, "a.txt", b"two", 1_700_000_002.0);
    FileSystemStorage::new(&shadowed_root)
        .delete(&Query::new(Path::from(["a"])))
        .unwrap();
    assert!(!shadowed_root.join("a.int").exists());
    assert!(!shadowed_root.join("a.txt").exists());
}

#[test]
fn custom_extensions_are_validated_and_used() {
    let temporary = TestDirectory::new();
    let root = temporary.storage_directory();
    let extensions = FileExtensions::new(
        vec![
            (".s".to_owned(), ValueType::String),
            (".i".to_owned(), ValueType::Integer),
            (".f".to_owned(), ValueType::Double),
            (".n".to_owned(), ValueType::Null),
            (".d".to_owned(), ValueType::Data),
        ],
        BTreeSet::new(),
    )
    .unwrap();
    let storage = FileSystemStorage::with_extensions(&root, extensions);
    put(&storage, &["a"], Value::Integer(1), 1_700_000_001.0);
    assert_eq!(names(&root), vec!["a.i"]);
    assert!(
        FileExtensions::new(
            vec![(".txt".to_owned(), ValueType::String)],
            BTreeSet::new(),
        )
        .is_err()
    );
    assert!(
        FileExtensions::new(
            vec![
                (".s".to_owned(), ValueType::String),
                (".i".to_owned(), ValueType::Integer),
                (".f".to_owned(), ValueType::Double),
                (".n".to_owned(), ValueType::Null),
                (".d".to_owned(), ValueType::Data),
            ],
            BTreeSet::from([".s".to_owned()]),
        )
        .is_err()
    );
}

#[test]
fn escaped_naming_preserves_extensions() {
    let temporary = TestDirectory::new();
    let root = temporary.storage_directory();
    let naming = || Arc::new(EscapedFileNaming::with_options(true, true));
    let storage = FileSystemStorage::with_naming(&root, naming());
    let values = [
        ("Config.json", Value::from("x")),
        ("a.tar.gz", data(b"x")),
        ("Photo.PNG", data(b"x")),
        ("v1.2", Value::Integer(1)),
        ("Name", Value::from("n")),
        (".hidden", Value::Integer(1)),
        ("a.", Value::Integer(2)),
        ("", Value::Integer(3)),
    ];
    for (component, value) in &values {
        put(
            &storage,
            &["d.x", component],
            value.clone(),
            1_700_000_001.0,
        );
    }
    assert_eq!(
        names(&root.join("d.x")),
        vec![
            "%.int",
            "%2Ehidden.int",
            "^config.json",
            "^name.txt",
            "^photo%2E^p^n^g.bin",
            "a%2E.int",
            "a%2Etar.gz",
            "v1.2.int",
        ]
    );
    let reopened = FileSystemStorage::with_naming(&root, naming());
    let tree = read(&reopened, &["d.x"]);
    assert_eq!(tree.children.len(), values.len());
    for (component, value) in values {
        assert_eq!(
            tree.children[component].samples,
            vec![Sample::new(value, Some(time(1_700_000_001.0)))]
        );
    }
}

#[test]
fn file_storage_files_are_exposed_as_ordinary_data() {
    let temporary = TestDirectory::new();
    let root = temporary.storage_directory();
    let file_storage = FileStorage::new(&root);
    file_storage
        .accept(
            &SampleTree::of_value(Value::Integer(1), Some(time(1_700_000_001.0))),
            &Path::from(["a"]),
        )
        .unwrap();
    let tree = read(&FileSystemStorage::new(&root), &[]);
    assert_eq!(
        tree.children["a"]
            .children
            .keys()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        vec!["samples"]
    );
}

#[tokio::test]
async fn async_traits_delegate_to_the_filesystem() {
    let temporary = TestDirectory::new();
    let storage = FileSystemStorage::new(temporary.storage_directory());
    crate::components::AsyncReceiver::accept(
        &storage,
        SampleTree::of_value(Value::Integer(7), Some(time(1_700_000_001.0))),
        Path::from(["a"]),
    )
    .await
    .unwrap();
    let tree = crate::components::AsyncProvider::read(&storage, Query::new(Path::from(["a"])))
        .await
        .unwrap();
    assert_eq!(tree.samples[0].value, Value::Integer(7));
    crate::components::AsyncStorage::delete(&storage, Query::new(Path::from(["a"])))
        .await
        .unwrap();
    assert_eq!(
        crate::components::AsyncProvider::read(&storage, Query::new(Path::from(["a"])))
            .await
            .unwrap()
            .total_samples(),
        0
    );
}

#[test]
fn untimed_samples_use_the_supplied_current_time() {
    let temporary = TestDirectory::new();
    let root = temporary.storage_directory();
    let storage = FileSystemStorage::new(&root);
    let now = time(1_700_000_001.0);
    storage
        .accept_at(
            &SampleTree::of_value(Value::Integer(1), None),
            &Path::from(["a"]),
            now,
        )
        .unwrap();
    assert_eq!(
        read(&storage, &["a"]).samples,
        vec![Sample::new(Value::Integer(1), Some(now))]
    );
}

#[test]
fn missing_paths_are_empty() {
    let temporary = TestDirectory::new();
    let storage = FileSystemStorage::new(temporary.storage_directory());
    assert_eq!(read(&storage, &["nothing", "here"]).total_samples(), 0);
    assert!(read(&storage, &["nothing", "here"]).children.is_empty());
}
