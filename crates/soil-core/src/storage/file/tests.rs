use std::collections::BTreeSet;
use std::fs;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};

use super::test_support::{TestDirectory, example_tree, pruned, time, values};
use super::{
    BinarySampleFileFormat, EscapedFileNaming, FileDurability, FileNaming, FileStorage,
    FileStorageConfig, SampleFileFormat, TextSampleFileFormat,
};
use crate::components::{Provider, Storage};
use crate::encoding::BinaryEncoding;
use crate::storage::{MemoryStorage, Query, StorageError};
use crate::{Path, Sample, SampleTree, Value};

struct PrefixedNaming;

impl FileNaming for PrefixedNaming {
    fn directory_name(&self, component: &str) -> Result<String, StorageError> {
        Ok(format!("x{}", super::naming::directory_name(component)?))
    }

    fn component_for_directory_name(&self, name: &str) -> Option<String> {
        super::naming::component_for_directory_name(name.strip_prefix('x')?)
    }
}

struct FixedNaming(&'static str);

impl FileNaming for FixedNaming {
    fn directory_name(&self, _component: &str) -> Result<String, StorageError> {
        Ok(self.0.to_owned())
    }

    fn component_for_directory_name(&self, _name: &str) -> Option<String> {
        None
    }
}

struct ValuesOnlyFormat;

impl SampleFileFormat for ValuesOnlyFormat {
    fn file_name(&self) -> &str {
        "values.bin"
    }

    fn encode_sample(&self, sample: &Sample) -> Result<Bytes, StorageError> {
        let value = BinaryEncoding::default()
            .encode_value(&sample.value)
            .map_err(|error| StorageError::Codec(error.to_string()))?;
        let count = u32::try_from(value.len()).map_err(|_| {
            StorageError::InvalidData("encoded value exceeds the 32-bit file length".to_owned())
        })?;
        let mut encoded = BytesMut::with_capacity(4 + value.len());
        encoded.extend_from_slice(&count.to_le_bytes());
        encoded.extend_from_slice(&value);
        Ok(encoded.freeze())
    }

    fn decode_samples(&self, data: Bytes) -> Result<Vec<Sample>, StorageError> {
        let mut samples = Vec::new();
        let mut index = 0;
        while index < data.len() {
            if data.len() - index < 4 {
                return Err(StorageError::InvalidData(
                    "sample file ends within a header".to_owned(),
                ));
            }
            let mut count_bytes = [0; 4];
            count_bytes.copy_from_slice(&data[index..index + 4]);
            let count = u32::from_le_bytes(count_bytes) as usize;
            index += 4;
            let end = index.checked_add(count).ok_or_else(|| {
                StorageError::InvalidData("sample length overflows the file length".to_owned())
            })?;
            if end > data.len() {
                return Err(StorageError::InvalidData(
                    "sample file ends within a value".to_owned(),
                ));
            }
            let value = BinaryEncoding::default()
                .decode_value(data.slice(index..end))
                .map_err(|error| StorageError::Codec(error.to_string()))?;
            samples.push(Sample::new(value, Some(time(0.0))));
            index = end;
        }
        Ok(samples)
    }
}

fn values_only_format() -> Arc<dyn SampleFileFormat> {
    Arc::new(ValuesOnlyFormat)
}

fn binary_format_with_name(name: &str) -> Arc<dyn SampleFileFormat> {
    Arc::new(BinarySampleFileFormat::with_file_name(name))
}

#[test]
fn all_value_types_and_special_paths_survive_reopen() {
    let temporary = TestDirectory::new();
    let directory = temporary.storage_directory();
    let components = [
        "",
        ".",
        "..",
        "samples.bin",
        "samples.txt",
        "a/b",
        "a\\b",
        "A",
        "a",
        "^a",
        "%",
        "%61",
        "Grüße 🌱",
        "with space",
    ];
    let all_values = [
        Value::Null,
        Value::Integer(-5),
        Value::Double(1.5),
        Value::String("two\nlines 🌱".to_owned()),
        Value::Data(Bytes::from_static(&[0, 255])),
        Value::Path(Path::from(["a", "b"])),
        Value::List(vec![Value::Integer(1), Value::from("x")]),
        Value::map([("b", Value::Integer(2)), ("a", Value::List(Vec::new()))]),
    ];
    let storage = FileStorage::new(&directory);
    for (index, component) in components.into_iter().enumerate() {
        storage
            .accept_at(
                &SampleTree::of_value(
                    all_values[index % all_values.len()].clone(),
                    Some(time(1000.0 + index as f64)),
                ),
                &Path::new(["root", component]),
                time(2000.0),
            )
            .unwrap();
    }
    drop(storage);

    let reopened = FileStorage::new(&directory);
    let tree = reopened
        .read(&Query::new(Path::from(["root"])).with_depth(Some(1)))
        .unwrap();
    assert_eq!(tree.children.len(), components.len());
    for (index, component) in components.into_iter().enumerate() {
        let child = &tree.children[component];
        assert_eq!(child.samples.len(), 1, "{component}");
        assert_eq!(
            child.samples[0].value,
            all_values[index % all_values.len()],
            "{component}"
        );
    }

    reopened.delete(&Query::new(Path::from(["root"]))).unwrap();
    assert!(!directory.join("root").exists());
}

#[test]
fn custom_naming_is_used_for_writes_reads_and_deletes() {
    let temporary = TestDirectory::new();
    let directory = temporary.storage_directory();
    let path = Path::from(["root", "Room", "a/b"]);
    let storage =
        FileStorage::with_maximum_file_size_and_naming(&directory, 100, Arc::new(PrefixedNaming))
            .unwrap();
    accept_value(&storage, &path, 7, 1.0).unwrap();

    let node = directory.join("xroot").join("x^room").join("xa%2Fb");
    assert_eq!(file_names(&node), vec!["samples.bin"]);
    drop(storage);

    let reopened = FileStorage::with_naming(&directory, Arc::new(PrefixedNaming));
    assert_eq!(values(&reopened, &path), vec![Value::Integer(7)]);
    let default = FileStorage::with_naming(&directory, Arc::new(EscapedFileNaming::new()));
    assert_eq!(
        default
            .read(&Query::new(Path::from(["root"])))
            .unwrap()
            .total_samples(),
        0
    );

    reopened.delete(&Query::new(Path::from(["root"]))).unwrap();
    assert!(!directory.join("xroot").exists());
}

#[test]
fn custom_naming_rejects_unsafe_directory_names() {
    let temporary = TestDirectory::new();
    let directory = temporary.storage_directory();
    for name in [
        "",
        ".",
        "..",
        "../escape",
        "a/b",
        "a\\b",
        "/tmp/escape",
        "C:escape",
    ] {
        let storage = FileStorage::with_naming(&directory, Arc::new(FixedNaming(name)));
        assert!(matches!(
            accept_value(&storage, &Path::from(["root"]), 7, 1.0),
            Err(StorageError::InvalidData(_))
        ));
        assert!(!directory.exists(), "{name:?}");
    }
}

#[test]
fn custom_format_combines_with_naming_durability_and_reopen() {
    let temporary = TestDirectory::new();
    let directory = temporary.storage_directory();
    let path = Path::from(["root", "Room", "a/b"]);
    let config = || {
        FileStorageConfig::default()
            .with_format(values_only_format())
            .with_naming(Arc::new(PrefixedNaming))
            .with_durability(FileDurability::SyncFilesAndDirectories)
    };
    let storage = FileStorage::with_config(&directory, config()).unwrap();
    accept_value(&storage, &path, 1, 1.0).unwrap();
    accept_value(&storage, &path, 2, 2.0).unwrap();

    let node = directory.join("xroot").join("x^room").join("xa%2Fb");
    assert_eq!(file_names(&node), vec!["values.bin"]);
    assert_eq!(values(&storage, &path), vec![Value::Integer(2)]);
    drop(storage);

    let reopened = FileStorage::with_config(&directory, config()).unwrap();
    assert_eq!(values(&reopened, &path), vec![Value::Integer(2)]);
    let default = FileStorage::with_naming(&directory, Arc::new(PrefixedNaming));
    assert_eq!(
        default
            .read(&Query::new(Path::from(["root"])))
            .unwrap()
            .total_samples(),
        0
    );
    reopened.delete(&Query::new(Path::from(["root"]))).unwrap();
    assert!(!directory.join("xroot").exists());
}

#[test]
fn custom_binary_file_name_is_used_for_segments_and_reopen() {
    let temporary = TestDirectory::new();
    let directory = temporary.storage_directory();
    let path = Path::from(["node"]);
    let storage = FileStorage::with_maximum_file_size_and_format(
        &directory,
        30,
        binary_format_with_name("values.data.bin"),
    )
    .unwrap();
    for value in 0..5 {
        accept_value(&storage, &path, value, value as f64).unwrap();
    }
    assert_eq!(
        file_names(&directory.join("node")),
        vec![
            "values.data-2.000.bin",
            "values.data-4.000.bin",
            "values.data.bin",
        ]
    );
    let expected = (0..5).map(Value::Integer).collect::<Vec<_>>();
    assert_eq!(values(&storage, &path), expected);
    drop(storage);

    let reopened =
        FileStorage::with_format(&directory, binary_format_with_name("values.data.bin")).unwrap();
    assert_eq!(values(&reopened, &path), expected);
    assert_eq!(
        FileStorage::new(&directory)
            .read(&Query::new(path))
            .unwrap()
            .total_samples(),
        0
    );
}

#[test]
fn text_format_reads_edited_files_and_appends_in_storage_order() {
    let temporary = TestDirectory::new();
    let directory = temporary.storage_directory();
    fs::create_dir_all(&directory).unwrap();
    fs::write(
        directory.join("samples.txt"),
        b"\n1002 [\"integer\",2]\r\n\n1001 [\"integer\",1]\n",
    )
    .unwrap();
    let format = || Arc::new(TextSampleFileFormat::new()) as Arc<dyn SampleFileFormat>;
    let storage = FileStorage::with_format(&directory, format()).unwrap();
    let path = Path::empty();
    assert_eq!(
        values(&storage, &path),
        vec![Value::Integer(1), Value::Integer(2)]
    );
    accept_value(&storage, &path, 3, 2000.0).unwrap();
    assert_eq!(
        values(&storage, &path),
        vec![Value::Integer(1), Value::Integer(2), Value::Integer(3)]
    );
    drop(storage);

    let reopened = FileStorage::with_format(&directory, format()).unwrap();
    assert_eq!(
        values(&reopened, &path),
        vec![Value::Integer(1), Value::Integer(2), Value::Integer(3)]
    );
}

#[test]
fn custom_format_rejects_unsafe_file_names() {
    let temporary = TestDirectory::new();
    let directory = temporary.storage_directory();
    for name in [
        "",
        ".",
        "..",
        "../escape",
        "a/b",
        "a\\b",
        "/tmp/escape",
        "C:escape",
        "a\0b",
    ] {
        assert!(matches!(
            FileStorage::with_format(&directory, binary_format_with_name(name)),
            Err(StorageError::InvalidData(_))
        ));
        assert!(!directory.exists(), "{name:?}");
    }
}

#[test]
fn sample_file_names_are_reserved_for_custom_naming() {
    let temporary = TestDirectory::new();
    let directory = temporary.storage_directory();
    for name in [
        "values.data.bin",
        "values.data-1.000.bin",
        "samples.bin",
        "samples-1.000.bin",
        "samples.txt",
        "samples-1.000.txt",
    ] {
        let storage = FileStorage::with_config(
            &directory,
            FileStorageConfig::default()
                .with_format(binary_format_with_name("values.data.bin"))
                .with_naming(Arc::new(FixedNaming(name))),
        )
        .unwrap();
        assert!(matches!(
            accept_value(&storage, &Path::from(["root"]), 1, 1.0),
            Err(StorageError::InvalidData(_))
        ));
        assert!(!directory.exists(), "{name:?}");
    }
}

#[test]
fn custom_format_samples_are_independently_concatenable() {
    let format = ValuesOnlyFormat;
    let samples = vec![
        Sample::new(Value::Integer(1), Some(time(1.0))),
        Sample::new(Value::from("x"), Some(time(2.0))),
    ];
    let encoded = format.encode_samples(&samples).unwrap();
    let separate = samples
        .iter()
        .map(|sample| format.encode_sample(sample))
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
        .concat();
    assert_eq!(encoded.as_ref(), separate.as_slice());
    let decoded = format.decode_samples(encoded).unwrap();
    assert_eq!(decoded.len(), 2);
    assert_eq!(decoded[0].value, Value::Integer(1));
    assert_eq!(decoded[1].value, Value::from("x"));
    assert!(
        decoded
            .iter()
            .all(|sample| sample.timestamp == Some(time(0.0)))
    );
}

#[test]
fn newer_samples_append_and_backfill_rewrites() {
    let temporary = TestDirectory::new();
    let directory = temporary.storage_directory();
    let path = Path::from(["a"]);
    let file = directory.join("a").join("samples.bin");
    let storage = FileStorage::new(&directory);
    storage
        .accept_at(
            &SampleTree::of_value(Value::Integer(1), Some(time(1.0))),
            &path,
            time(10.0),
        )
        .unwrap();
    let initial = fs::read(&file).unwrap();
    storage
        .accept_at(
            &SampleTree::of_value(Value::Integer(2), Some(time(2.0))),
            &path,
            time(10.0),
        )
        .unwrap();
    storage
        .accept_at(
            &SampleTree::of_value(Value::Integer(3), Some(time(2.0))),
            &path,
            time(10.0),
        )
        .unwrap();
    let appended = fs::read(&file).unwrap();
    assert!(appended.starts_with(&initial));
    assert!(appended.len() > initial.len());
    assert_eq!(
        values(&storage, &path),
        vec![Value::Integer(1), Value::Integer(3)]
    );
    drop(storage);

    let reopened = FileStorage::new(&directory);
    reopened
        .accept_at(
            &SampleTree::of_value(Value::Integer(4), Some(time(3.0))),
            &path,
            time(10.0),
        )
        .unwrap();
    let reopened_append = fs::read(&file).unwrap();
    assert!(reopened_append.starts_with(&appended));
    reopened
        .accept_at(
            &SampleTree::of_value(Value::Integer(0), Some(time(0.0))),
            &path,
            time(10.0),
        )
        .unwrap();
    let rewritten = fs::read(&file).unwrap();
    assert!(!rewritten.starts_with(&reopened_append));
    assert_eq!(
        values(&reopened, &path),
        vec![
            Value::Integer(0),
            Value::Integer(1),
            Value::Integer(3),
            Value::Integer(4),
        ]
    );
    assert_eq!(
        fs::read_dir(file.parent().unwrap())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect::<Vec<_>>(),
        vec!["samples.bin"]
    );
}

#[test]
fn queries_match_memory_storage_after_reopen() {
    let temporary = TestDirectory::new();
    let directory = temporary.storage_directory();
    let path = Path::from(["root"]);
    let file = FileStorage::new(&directory);
    let memory = MemoryStorage::new();
    file.accept_at(&example_tree(), &path, time(1000.0))
        .unwrap();
    memory
        .accept_at(&example_tree(), &path, time(1000.0))
        .unwrap();
    drop(file);
    let file = FileStorage::new(&directory);
    let queries = vec![
        Query::new(path.clone()),
        Query::new(path.clone()).with_count(Some(2)),
        Query::new(path.clone())
            .with_range(Some(time(3.0)), Some(time(0.0)))
            .with_count(Some(1)),
        Query::new(path.clone())
            .with_range(Some(time(3.5)), None)
            .with_count(Some(2)),
        Query::new(path.clone())
            .with_range(Some(time(1.0)), None)
            .with_count(Some(2)),
        Query::new(path.clone())
            .with_range(Some(time(1.0)), Some(time(4.0)))
            .with_depth(Some(1)),
        Query::new(path.clone())
            .with_range(Some(time(4.0)), Some(time(1.0)))
            .with_count(Some(2)),
        Query::new(path.clone()).with_range(Some(time(2.0)), Some(time(2.0))),
        Query::new(path.clone()).with_count(Some(0)),
        Query::new(path.clone())
            .with_depth(Some(1))
            .with_count(Some(0)),
    ];
    for query in queries {
        assert_eq!(file.read(&query).unwrap(), memory.read(&query).unwrap());
    }
}

#[test]
fn deletions_match_pruned_memory_storage() {
    let deletions = vec![
        (None, None, Some(0), None),
        (None, Some(3.0), Some(0), None),
        (Some(2.0), None, Some(0), None),
        (Some(1.0), Some(4.0), Some(0), None),
        (Some(4.0), Some(1.0), Some(0), None),
        (None, None, Some(1), None),
        (None, Some(3.0), Some(1), None),
        (Some(1.0), Some(4.0), None, None),
        (None, None, None, Some(1)),
        (None, None, Some(0), Some(2)),
        (None, Some(3.0), None, Some(1)),
        (Some(2.0), None, None, Some(1)),
        (Some(1.0), Some(4.0), None, Some(2)),
        (Some(4.0), Some(1.0), None, Some(1)),
        (None, None, None, Some(0)),
    ];
    for (start, end, depth, count) in deletions {
        let temporary = TestDirectory::new();
        let directory = temporary.storage_directory();
        let path = Path::from(["root"]);
        let file = FileStorage::new(&directory);
        let memory = MemoryStorage::new();
        file.accept_at(&example_tree(), &path, time(1000.0))
            .unwrap();
        memory
            .accept_at(&example_tree(), &path, time(1000.0))
            .unwrap();
        let query = Query::new(path.clone())
            .with_range(start.map(time), end.map(time))
            .with_depth(depth)
            .with_count(count);
        file.delete(&query).unwrap();
        memory.delete(&query).unwrap();
        drop(file);
        let reopened = FileStorage::new(&directory);
        assert_eq!(
            pruned(&reopened.read(&Query::new(path.clone())).unwrap()),
            pruned(&memory.read(&Query::new(path)).unwrap()),
            "start={start:?}, end={end:?}, depth={depth:?}, count={count:?}"
        );
    }
}

#[test]
fn corrupted_and_segmented_files_are_not_overwritten() {
    let temporary = TestDirectory::new();
    let directory = temporary.storage_directory();
    let corrupted_directory = directory.join("corrupted");
    fs::create_dir_all(&corrupted_directory).unwrap();
    let corrupted_file = corrupted_directory.join("samples.bin");
    fs::write(&corrupted_file, [1, 2, 3]).unwrap();
    let corrupted = FileStorage::new(&directory);
    let path = Path::from(["corrupted"]);
    assert!(corrupted.read(&Query::new(path.clone())).is_err());
    assert!(
        corrupted
            .accept_at(
                &SampleTree::of_value(Value::Integer(2), Some(time(2.0))),
                &path,
                time(3.0),
            )
            .is_err()
    );
    assert_eq!(fs::read(&corrupted_file).unwrap(), vec![1, 2, 3]);

    let segmented = FileStorage::new(&directory);
    let segmented_path = Path::from(["segmented"]);
    segmented
        .accept_at(
            &SampleTree::of_value(Value::Integer(1), Some(time(1.0))),
            &segmented_path,
            time(2.0),
        )
        .unwrap();
    let segmented_directory = directory.join("segmented");
    let sample_file = segmented_directory.join("samples.bin");
    let segment_file = segmented_directory.join("samples-1.000.bin");
    let original = fs::read(&sample_file).unwrap();
    fs::write(&segment_file, b"segment").unwrap();
    assert!(segmented.read(&Query::new(segmented_path.clone())).is_err());
    assert!(
        segmented
            .accept_at(
                &SampleTree::of_value(Value::Integer(2), Some(time(2.0))),
                &segmented_path,
                time(3.0),
            )
            .is_err()
    );
    assert_eq!(fs::read(&sample_file).unwrap(), original);
    assert_eq!(fs::read(&segment_file).unwrap(), b"segment");
}

#[test]
fn manually_unsorted_segments_are_canonicalized_before_selection() {
    let temporary = TestDirectory::new();
    let directory = temporary.storage_directory().join("node");
    write_test_segment(
        &directory,
        "samples.bin",
        &[(2.0, 2), (1.0, 1), (3.0, 3), (2.0, 20)],
    );
    let storage = FileStorage::new(temporary.storage_directory());
    let path = Path::from(["node"]);

    let descending = storage
        .read(&Query::new(path.clone()).with_depth(Some(0)))
        .unwrap();
    assert_eq!(test_values(&descending), vec![3, 20, 1]);

    let ascending = storage
        .read(
            &Query::new(path)
                .with_range(Some(time(0.0)), Some(time(3.0)))
                .with_depth(Some(0)),
        )
        .unwrap();
    assert_eq!(test_values(&ascending), vec![1, 20, 3]);
}

#[test]
fn cross_segment_duplicates_keep_reference_order_and_count_behavior() {
    let temporary = TestDirectory::new();
    let directory = temporary.storage_directory().join("node");
    write_test_segment(&directory, "samples.bin", &[(1.5, 99)]);
    write_test_segment(&directory, "samples-1.000.bin", &[(1.5, 2)]);
    let storage = FileStorage::new(temporary.storage_directory());
    let path = Path::from(["node"]);

    let descending = storage
        .read(&Query::new(path.clone()).with_depth(Some(0)))
        .unwrap();
    assert_eq!(test_values(&descending), vec![99]);
    let descending_limited = storage
        .read(
            &Query::new(path.clone())
                .with_depth(Some(0))
                .with_count(Some(1)),
        )
        .unwrap();
    assert_eq!(test_values(&descending_limited), vec![2]);

    let ascending_query = || {
        Query::new(path.clone())
            .with_range(Some(time(0.0)), None)
            .with_depth(Some(0))
    };
    let ascending = storage.read(&ascending_query()).unwrap();
    assert_eq!(test_values(&ascending), vec![2]);
    let ascending_limited = storage
        .read(&ascending_query().with_count(Some(1)))
        .unwrap();
    assert_eq!(test_values(&ascending_limited), vec![99]);
}

#[test]
fn segmented_reads_preserve_query_order_and_limits() {
    let temporary = TestDirectory::new();
    let directory = temporary.storage_directory().join("node");
    write_test_segment(&directory, "samples.bin", &[(0.5, 0)]);
    write_test_segment(&directory, "samples-1.000.bin", &[(1.0, 1), (1.5, 2)]);
    write_test_segment(&directory, "samples-2.000.bin", &[(2.0, 3)]);
    write_test_segment(&directory, "samples-3.000.bin", &[(3.0, 4)]);
    let storage = FileStorage::new(temporary.storage_directory());
    let path = Path::from(["node"]);

    let newest = storage
        .read(
            &Query::new(path.clone())
                .with_depth(Some(0))
                .with_count(Some(3)),
        )
        .unwrap();
    assert_eq!(test_values(&newest), vec![4, 3, 2]);

    let ascending = storage
        .read(
            &Query::new(path.clone())
                .with_range(Some(time(0.0)), Some(time(2.5)))
                .with_depth(Some(0)),
        )
        .unwrap();
    assert_eq!(test_values(&ascending), vec![0, 1, 2, 3]);

    let descending = storage
        .read(
            &Query::new(path.clone())
                .with_range(Some(time(2.5)), Some(time(0.5)))
                .with_depth(Some(0)),
        )
        .unwrap();
    assert_eq!(test_values(&descending), vec![3, 2, 1, 0]);

    let empty = storage
        .read(&Query::new(path).with_depth(Some(0)).with_count(Some(0)))
        .unwrap();
    assert!(empty.samples.is_empty());
}

#[test]
fn segmented_reads_only_decode_overlapping_segments() {
    let temporary = TestDirectory::new();
    let directory = temporary.storage_directory().join("node");
    write_test_segment(&directory, "samples.bin", &[(0.5, 0)]);
    write_test_segment(&directory, "samples-1.000.bin", &[(1.0, 1), (1.5, 2)]);
    fs::write(directory.join("samples-2.000.bin"), b"corrupt").unwrap();
    fs::write(directory.join("samples-3.000.bin"), b"corrupt").unwrap();
    let storage = FileStorage::new(temporary.storage_directory());
    let path = Path::from(["node"]);

    let unaffected = storage
        .read(
            &Query::new(path.clone())
                .with_range(Some(time(0.0)), Some(time(1.5)))
                .with_depth(Some(0)),
        )
        .unwrap();
    assert_eq!(test_values(&unaffected), vec![0, 1, 2]);
    assert!(
        storage
            .read(&Query::new(path.clone()).with_depth(Some(0)))
            .is_err()
    );
    assert!(
        storage
            .read(
                &Query::new(path.clone())
                    .with_range(Some(time(1.5)), Some(time(2.5)))
                    .with_depth(Some(0)),
            )
            .is_err()
    );
    let empty = storage
        .read(&Query::new(path).with_depth(Some(0)).with_count(Some(0)))
        .unwrap();
    assert!(empty.samples.is_empty());
}

#[test]
fn covered_corrupt_segments_are_deleted_without_reading() {
    let temporary = TestDirectory::new();
    let root = temporary.storage_directory();
    let directory = root.join("node");
    let path = Path::from(["node"]);
    let storage = FileStorage::with_maximum_file_size(&root, 30).unwrap();
    for index in 0..6 {
        accept_value(&storage, &path, index, 1_764_240_000.0 + index as f64).unwrap();
    }
    fs::write(directory.join("samples-1764240002.000.bin"), [0xff]).unwrap();
    let storage = FileStorage::with_maximum_file_size(&root, 30).unwrap();
    storage
        .delete(&Query::new(path.clone()).with_count(Some(0)))
        .unwrap();
    assert!(directory.join("samples-1764240002.000.bin").exists());

    let newest = storage
        .read(
            &Query::new(path.clone())
                .with_depth(Some(0))
                .with_count(Some(1)),
        )
        .unwrap();
    assert_eq!(test_values(&newest), vec![5]);
    let before = storage
        .read(
            &Query::new(path.clone())
                .with_range(None, Some(time(1_764_240_001.0)))
                .with_depth(Some(0)),
        )
        .unwrap();
    assert_eq!(test_values(&before), vec![1, 0]);
    let after = storage
        .read(
            &Query::new(path.clone())
                .with_range(Some(time(1_764_240_004.0)), None)
                .with_depth(Some(0)),
        )
        .unwrap();
    assert_eq!(test_values(&after), vec![5]);
    assert!(storage.read(&Query::new(path.clone())).is_err());

    storage
        .delete(
            &Query::new(path.clone())
                .with_range(Some(time(1_764_240_000.5)), Some(time(1_764_240_004.0)))
                .with_depth(Some(0)),
        )
        .unwrap();
    assert_eq!(
        file_names(&directory),
        vec!["samples-1764240004.000.bin", "samples.bin"]
    );
    assert_eq!(
        values(&storage, &path),
        vec![Value::Integer(0), Value::Integer(5)]
    );

    storage
        .delete(
            &Query::new(path.clone())
                .with_range(None, Some(time(1_764_240_000.0)))
                .with_depth(Some(0)),
        )
        .unwrap();
    accept_value(&storage, &path, -1, 1_764_239_999.0).unwrap();
    assert_eq!(
        values(&storage, &path),
        vec![Value::Integer(-1), Value::Integer(5)]
    );
    assert_eq!(
        file_names(&directory),
        vec!["samples-1764240004.000.bin", "samples.bin"]
    );
}

#[test]
fn limited_delete_selects_across_segments_in_query_order() {
    let temporary = TestDirectory::new();
    let root = temporary.storage_directory();
    let path = Path::from(["node"]);
    let storage = FileStorage::with_maximum_file_size(&root, 30).unwrap();
    for index in 0..6 {
        accept_value(&storage, &path, index, index as f64).unwrap();
    }

    storage
        .delete(
            &Query::new(path.clone())
                .with_range(Some(time(0.0)), None)
                .with_depth(Some(0))
                .with_count(Some(2)),
        )
        .unwrap();
    assert_eq!(
        values(&storage, &path),
        vec![
            Value::Integer(0),
            Value::Integer(3),
            Value::Integer(4),
            Value::Integer(5),
        ]
    );

    storage
        .delete(
            &Query::new(path.clone())
                .with_depth(Some(0))
                .with_count(Some(2)),
        )
        .unwrap();
    assert_eq!(
        values(&storage, &path),
        vec![Value::Integer(0), Value::Integer(3)]
    );
    let reopened = FileStorage::with_maximum_file_size(&root, 30).unwrap();
    assert_eq!(
        values(&reopened, &path),
        vec![Value::Integer(0), Value::Integer(3)]
    );
}

#[test]
fn appending_rolls_over_into_canonical_segments() {
    let temporary = TestDirectory::new();
    let root = temporary.storage_directory();
    let directory = root.join("node");
    let path = Path::from(["node"]);
    let storage = FileStorage::with_maximum_file_size(&root, 30).unwrap();
    for index in 0..5 {
        accept_value(
            &storage,
            &path,
            index,
            1_764_240_000.0 + index as f64 + 0.25,
        )
        .unwrap();
    }

    assert_eq!(
        file_names(&directory),
        vec![
            "samples-1764240002.250.bin",
            "samples-1764240004.250.bin",
            "samples.bin",
        ]
    );
    for name in file_names(&directory) {
        assert!(fs::metadata(directory.join(name)).unwrap().len() <= 30);
    }
    assert_eq!(
        values(&storage, &path),
        (0..5).map(Value::Integer).collect::<Vec<_>>()
    );
    let reopened = FileStorage::with_maximum_file_size(&root, 30).unwrap();
    assert_eq!(
        values(&reopened, &path),
        (0..5).map(Value::Integer).collect::<Vec<_>>()
    );
}

#[test]
fn one_millisecond_is_not_split_and_allows_soft_limit_overflow() {
    let temporary = TestDirectory::new();
    let root = temporary.storage_directory();
    let path = Path::from(["node"]);
    let storage = FileStorage::with_maximum_file_size(&root, 30).unwrap();
    for index in 0..5 {
        accept_value(
            &storage,
            &path,
            index,
            1_764_240_000.0 + index as f64 / 10_000.0,
        )
        .unwrap();
    }

    assert_eq!(file_names(&root.join("node")), vec!["samples.bin"]);
    assert!(fs::metadata(root.join("node/samples.bin")).unwrap().len() > 30);
    assert_eq!(values(&storage, &path).len(), 5);

    accept_value(&storage, &path, -1, 1_764_240_000.000_05).unwrap();
    assert_eq!(file_names(&root.join("node")), vec!["samples.bin"]);
    assert_eq!(
        values(&storage, &path),
        vec![
            Value::Integer(0),
            Value::Integer(-1),
            Value::Integer(1),
            Value::Integer(2),
            Value::Integer(3),
            Value::Integer(4),
        ]
    );
}

#[test]
fn append_uses_the_actual_newest_segment_after_reopen() {
    let temporary = TestDirectory::new();
    let root = temporary.storage_directory();
    let path = Path::from(["node"]);
    let unlimited = FileStorage::new(&root);
    for index in 0..2 {
        accept_value(&unlimited, &path, index, index as f64).unwrap();
    }
    assert_eq!(file_names(&root.join("node")), vec!["samples.bin"]);

    let limited = FileStorage::with_maximum_file_size(&root, 30).unwrap();
    for index in 2..4 {
        accept_value(&limited, &path, index, index as f64).unwrap();
    }
    assert_eq!(
        file_names(&root.join("node")),
        vec!["samples-2.000.bin", "samples.bin"]
    );

    let unlimited = FileStorage::new(&root);
    accept_value(&unlimited, &path, 4, 4.0).unwrap();
    assert_eq!(
        file_names(&root.join("node")),
        vec!["samples-2.000.bin", "samples.bin"]
    );
    assert_eq!(values(&unlimited, &path).len(), 5);
}

#[test]
fn append_supports_negative_segment_names() {
    let temporary = TestDirectory::new();
    let root = temporary.storage_directory();
    let path = Path::from(["node"]);
    let storage = FileStorage::with_maximum_file_size(&root, 1).unwrap();
    for (index, seconds) in [-2.5, -1.0005, 0.0].into_iter().enumerate() {
        accept_value(&storage, &path, index as i64, seconds).unwrap();
    }

    assert_eq!(
        file_names(&root.join("node")),
        vec!["samples--1.001.bin", "samples-0.000.bin", "samples.bin"]
    );
    assert_eq!(
        values(&storage, &path),
        vec![Value::Integer(0), Value::Integer(1), Value::Integer(2)]
    );
}

#[test]
fn inserting_older_samples_splits_segments() {
    let temporary = TestDirectory::new();
    let root = temporary.storage_directory();
    let directory = root.join("node");
    let path = Path::from(["node"]);
    let storage = FileStorage::with_maximum_file_size(&root, 100).unwrap();
    for index in (0..50).rev() {
        accept_value(&storage, &path, index, index as f64).unwrap();
    }

    let names = file_names(&directory);
    assert!(names.len() > 7, "{names:?}");
    for name in &names {
        assert!(fs::metadata(directory.join(name)).unwrap().len() <= 114);
    }
    let expected = (0..50).map(Value::Integer).collect::<Vec<_>>();
    assert_eq!(values(&storage, &path), expected);
    let reopened = FileStorage::with_maximum_file_size(&root, 100).unwrap();
    assert_eq!(values(&reopened, &path), expected);
}

#[test]
fn maximum_file_size_can_be_changed_across_reopen() {
    let temporary = TestDirectory::new();
    let root = temporary.storage_directory();
    let directory = root.join("node");
    let path = Path::from(["node"]);
    let unlimited = FileStorage::new(&root);
    for index in 0..50 {
        accept_value(&unlimited, &path, index, index as f64).unwrap();
    }
    assert_eq!(file_names(&directory), vec!["samples.bin"]);

    let limited = FileStorage::with_maximum_file_size(&root, 100).unwrap();
    accept_value(&limited, &path, -1, -1.0).unwrap();
    assert!(file_names(&directory).len() > 7);
    let expected = std::iter::once(Value::Integer(-1))
        .chain((0..50).map(Value::Integer))
        .collect::<Vec<_>>();
    assert_eq!(values(&limited, &path), expected);
    let unlimited = FileStorage::new(&root);
    assert_eq!(values(&unlimited, &path), expected);
}

#[test]
fn maximum_file_size_must_be_positive() {
    let temporary = TestDirectory::new();
    assert!(matches!(
        FileStorage::with_maximum_file_size(temporary.storage_directory(), 0),
        Err(StorageError::InvalidData(_))
    ));
    assert!(matches!(
        FileStorage::with_maximum_file_size_and_durability(
            temporary.storage_directory(),
            0,
            FileDurability::SyncFilesAndDirectories,
        ),
        Err(StorageError::InvalidData(_))
    ));
    assert!(matches!(
        FileStorage::with_maximum_file_size_and_naming(
            temporary.storage_directory(),
            0,
            Arc::new(EscapedFileNaming::new()),
        ),
        Err(StorageError::InvalidData(_))
    ));
    assert!(matches!(
        FileStorage::with_maximum_file_size_and_format(
            temporary.storage_directory(),
            0,
            binary_format_with_name("values.bin"),
        ),
        Err(StorageError::InvalidData(_))
    ));
    assert!(matches!(
        FileStorage::with_config(
            temporary.storage_directory(),
            FileStorageConfig::default().with_maximum_file_size(0),
        ),
        Err(StorageError::InvalidData(_))
    ));
}

#[test]
fn foreign_files_are_ignored_and_preserved() {
    let temporary = TestDirectory::new();
    let directory = temporary.storage_directory();
    let storage = FileStorage::new(&directory);
    let path = Path::from(["a"]);
    storage
        .accept_at(
            &SampleTree::of_value(Value::Integer(1), Some(time(1.0))),
            &path,
            time(2.0),
        )
        .unwrap();
    let node = directory.join("a");
    fs::write(node.join(".DS_Store"), b"foreign").unwrap();
    fs::write(node.join("samples-01.000.bin"), b"foreign").unwrap();
    fs::write(node.join("samples--0.000.bin"), b"foreign").unwrap();
    fs::create_dir(node.join("Invalid")).unwrap();
    fs::create_dir(node.join("%61")).unwrap();
    let tree = storage
        .read(&Query::new(path.clone()).with_depth(Some(1)))
        .unwrap();
    assert!(tree.children.is_empty());
    storage.delete(&Query::new(path)).unwrap();
    assert!(node.join(".DS_Store").exists());
    assert!(node.join("samples-01.000.bin").exists());
    assert!(node.join("samples--0.000.bin").exists());
    assert!(node.join("Invalid").exists());
    assert!(node.join("%61").exists());
    assert!(!node.join("samples.bin").exists());
}

#[test]
fn empty_trees_do_not_create_directories() {
    let temporary = TestDirectory::new();
    let directory = temporary.storage_directory();
    let storage = FileStorage::new(&directory);
    let mut tree = SampleTree::empty();
    tree.children
        .insert("empty".to_owned(), SampleTree::empty());
    storage.accept_at(&tree, &Path::empty(), time(1.0)).unwrap();
    assert!(!directory.exists());
    assert_eq!(
        storage
            .read(&Query::new(Path::empty()))
            .unwrap()
            .total_samples(),
        0
    );
}

#[test]
fn sample_tree_children_are_written_recursively() {
    let temporary = TestDirectory::new();
    let directory = temporary.storage_directory();
    let storage = FileStorage::new(&directory);
    storage
        .accept_at(&example_tree(), &Path::from(["root"]), time(10.0))
        .unwrap();
    assert!(directory.join("root").join("samples.bin").exists());
    assert!(
        directory
            .join("root")
            .join("a")
            .join("samples.bin")
            .exists()
    );
    assert!(
        directory
            .join("root")
            .join("a")
            .join("b")
            .join("samples.bin")
            .exists()
    );
    let tree = storage.read(&Query::new(Path::from(["root"]))).unwrap();
    assert_eq!(tree.children["a"].children["b"].samples.len(), 1);
    assert_eq!(tree.children["a"].samples.len(), 2);
    assert_eq!(tree.samples.len(), 5);
}

#[test]
fn durability_policies_preserve_append_rollover_rewrite_delete_and_reopen() {
    assert_eq!(FileDurability::default(), FileDurability::BestEffort);
    for durability in [
        FileDurability::BestEffort,
        FileDurability::SyncFiles,
        FileDurability::SyncFilesAndDirectories,
    ] {
        let temporary = TestDirectory::new();
        let directory = temporary.storage_directory();
        let path = Path::from(["root", "device"]);
        let storage =
            FileStorage::with_maximum_file_size_and_durability(&directory, 100, durability)
                .unwrap();
        for value in 1..=20 {
            accept_value(&storage, &path, value, value as f64).unwrap();
        }
        accept_value(&storage, &path, 0, 0.5).unwrap();
        let expected = (0..=20).map(Value::Integer).collect::<Vec<_>>();
        assert_eq!(values(&storage, &path), expected, "{durability:?}");
        drop(storage);

        let reopened = FileStorage::with_durability(&directory, durability);
        assert_eq!(values(&reopened, &path), expected, "{durability:?}");
        reopened.delete(&Query::new(path.clone())).unwrap();
        assert_eq!(
            values(&reopened, &path),
            Vec::<Value>::new(),
            "{durability:?}"
        );
        assert!(!directory.join("root").exists(), "{durability:?}");
    }
}

const PROCESS_DIRECTORY: &str = "SOIL_TEST_MULTI_PROCESS_DIRECTORY";
const PROCESS_INDEX: &str = "SOIL_TEST_MULTI_PROCESS_INDEX";
const PROCESS_WORKERS: i64 = 4;
const PROCESS_SAMPLES: i64 = 25;

fn multi_process_storage(directory: &std::path::Path) -> FileStorage {
    FileStorage::with_config(
        directory,
        FileStorageConfig::default().with_multi_process(true),
    )
    .unwrap()
}

#[test]
fn multi_process_is_opt_in() {
    let temporary = TestDirectory::new();
    let directory = temporary.storage_directory();
    let path = Path::from(["node"]);
    let storage = FileStorage::new(&directory);
    accept_value(&storage, &path, 1, 1.0).unwrap();
    assert!(!directory.join(".soil.lock").exists());

    let storage = multi_process_storage(&directory);
    accept_value(&storage, &path, 2, 2.0).unwrap();
    assert!(directory.join(".soil.lock").is_file());
}

#[test]
fn multi_process_reloads_append_state_between_instances() {
    let temporary = TestDirectory::new();
    let directory = temporary.storage_directory();
    let first = multi_process_storage(&directory);
    let second = multi_process_storage(&directory);
    let path = Path::from(["node"]);
    accept_value(&first, &path, 1, 1.0).unwrap();
    accept_value(&second, &path, 100, 100.0).unwrap();
    accept_value(&first, &path, 50, 50.0).unwrap();

    let data = fs::read(directory.join("node/samples.bin")).unwrap();
    let samples = BinarySampleFileFormat::new()
        .decode_samples(data.into())
        .unwrap();
    let actual = samples
        .iter()
        .map(|sample| match &sample.value {
            Value::Integer(value) => *value,
            value => panic!("unexpected value: {value:?}"),
        })
        .collect::<Vec<_>>();
    assert_eq!(actual, [1, 50, 100]);
}

#[test]
fn multi_process_reserves_its_lock_file() {
    let temporary = TestDirectory::new();
    let directory = temporary.storage_directory();
    let result = FileStorage::with_config(
        &directory,
        FileStorageConfig::default()
            .with_multi_process(true)
            .with_format(binary_format_with_name(".soil.lock")),
    );
    assert!(matches!(result, Err(StorageError::InvalidData(_))));

    let storage = FileStorage::with_config(
        &directory,
        FileStorageConfig::default()
            .with_multi_process(true)
            .with_naming(Arc::new(FixedNaming(".soil.lock"))),
    )
    .unwrap();
    assert!(matches!(
        accept_value(&storage, &Path::from(["node"]), 1, 1.0),
        Err(StorageError::InvalidData(_))
    ));
}

#[test]
fn multi_process_worker() {
    let Ok(directory) = std::env::var(PROCESS_DIRECTORY) else {
        return;
    };
    let index = std::env::var(PROCESS_INDEX)
        .unwrap()
        .parse::<i64>()
        .unwrap();
    let storage = FileStorage::with_config(
        std::path::Path::new(&directory),
        FileStorageConfig::default()
            .with_multi_process(true)
            .with_maximum_file_size(64),
    )
    .unwrap();
    let path = Path::from(["root", "device"]);
    for sample in 0..PROCESS_SAMPLES {
        let value = index * PROCESS_SAMPLES + sample;
        accept_value(&storage, &path, value, 1_700_000_000.0 + value as f64).unwrap();
        storage
            .read(&Query::new(path.clone()).with_depth(Some(0)))
            .unwrap();
    }
    for sample in (0..PROCESS_SAMPLES).step_by(10) {
        let value = index * PROCESS_SAMPLES + sample;
        let seconds = 1_700_000_000.0 + value as f64;
        storage
            .delete(
                &Query::new(path.clone())
                    .with_range(Some(time(seconds - 0.5)), Some(time(seconds)))
                    .with_depth(Some(0)),
            )
            .unwrap();
    }
}

#[test]
fn multi_process_coordinates_real_processes() {
    let temporary = TestDirectory::new();
    let directory = temporary.storage_directory();
    let executable = std::env::current_exe().unwrap();
    let mut children = (0..PROCESS_WORKERS)
        .map(|index| {
            Command::new(&executable)
                .args([
                    "--exact",
                    "storage::file::tests::multi_process_worker",
                    "--nocapture",
                ])
                .env(PROCESS_DIRECTORY, &directory)
                .env(PROCESS_INDEX, index.to_string())
                .stdout(Stdio::null())
                .stderr(Stdio::inherit())
                .spawn()
                .unwrap()
        })
        .map(|child| (child, false))
        .collect::<Vec<_>>();
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut completed = 0;
    while completed < children.len() {
        for (child, done) in &mut children {
            if *done {
                continue;
            }
            if let Some(status) = child.try_wait().unwrap() {
                assert!(status.success());
                *done = true;
                completed += 1;
            }
        }
        if completed < children.len() && Instant::now() >= deadline {
            for (child, done) in &mut children {
                if !*done {
                    let _ = child.kill();
                    let _ = child.wait();
                }
            }
            panic!("multi-process workers did not finish before the deadline");
        }
        thread::yield_now();
    }

    let expected = (0..PROCESS_WORKERS * PROCESS_SAMPLES)
        .filter(|value| !matches!(value % PROCESS_SAMPLES, 0 | 10 | 20))
        .collect::<BTreeSet<_>>();
    let storage = multi_process_storage(&directory);
    let tree = storage
        .read(&Query::new(Path::from(["root", "device"])).with_depth(Some(0)))
        .unwrap();
    let actual = test_values(&tree).into_iter().collect::<BTreeSet<_>>();
    assert_eq!(actual, expected);
    assert_eq!(tree.total_samples(), expected.len());

    let mut segment_count = 0;
    let mut raw_count = 0;
    for entry in fs::read_dir(directory.join("root/device")).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if name != "samples.bin" && !(name.starts_with("samples-") && name.ends_with(".bin")) {
            continue;
        }
        segment_count += 1;
        let data = fs::read(entry.path()).unwrap();
        let samples = BinarySampleFileFormat::new()
            .decode_samples(data.into())
            .unwrap();
        raw_count += samples.len();
        let mut previous = None;
        for sample in samples {
            let timestamp = sample.timestamp.unwrap().as_unix_micros();
            if let Some(previous) = previous {
                assert!(previous <= timestamp);
            }
            previous = Some(timestamp);
        }
    }
    assert!(segment_count > 1);
    assert_eq!(raw_count, expected.len());
}

fn accept_value(
    storage: &FileStorage,
    path: &Path,
    value: i64,
    seconds: f64,
) -> Result<(), StorageError> {
    storage.accept_at(
        &SampleTree::of_value(Value::Integer(value), Some(time(seconds))),
        path,
        time(seconds),
    )
}

fn file_names(directory: &std::path::Path) -> Vec<String> {
    let mut names = fs::read_dir(directory)
        .unwrap()
        .map(|entry| {
            entry
                .unwrap()
                .file_name()
                .into_string()
                .expect("UTF-8 file name")
        })
        .collect::<Vec<_>>();
    names.sort();
    names
}

fn write_test_segment(directory: &std::path::Path, name: &str, samples: &[(f64, i64)]) {
    fs::create_dir_all(directory).unwrap();
    let format = BinarySampleFileFormat::new();
    let mut data = BytesMut::new();
    for (timestamp, value) in samples {
        let sample = Sample::new(Value::Integer(*value), Some(time(*timestamp)));
        data.extend_from_slice(&format.encode_sample(&sample).unwrap());
    }
    fs::write(directory.join(name), data).unwrap();
}

fn test_values(tree: &SampleTree) -> Vec<i64> {
    tree.samples
        .iter()
        .map(|sample| match sample.value {
            Value::Integer(value) => value,
            ref value => panic!("unexpected value: {value:?}"),
        })
        .collect()
}
