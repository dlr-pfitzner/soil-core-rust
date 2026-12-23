use std::sync::Arc;

use bytes::Bytes;

use super::{
    DataProviderNode, DataReceiverNode, DataStorageNode, DoubleProviderNode, DoubleReceiverNode,
    DoubleStorageNode, IntProviderNode, IntReceiverNode, IntStorageNode, PathProviderNode,
    PathReceiverNode, PathStorageNode, StringProviderNode, StringReceiverNode, StringStorageNode,
};
use crate::components::AsyncProvider;
use crate::storage::{MemoryStorage, Query};
use crate::{Path, SampleTree, Timestamp, Value};

fn time(value: i64) -> Option<Timestamp> {
    Some(Timestamp::from_unix_micros(value))
}

#[tokio::test]
async fn typed_storage_aliases_roundtrip_all_supported_values() {
    let storage = Arc::new(MemoryStorage::new());
    let integer = IntStorageNode::new(storage.clone(), Path::from(["integer"]));
    integer.set(42, time(1)).await.unwrap();
    assert_eq!(integer.get().await.unwrap(), Some(42));

    let double = DoubleStorageNode::new(storage.clone(), Path::from(["double"]));
    double.set(3.25, time(2)).await.unwrap();
    assert_eq!(double.get().await.unwrap(), Some(3.25));

    let string = StringStorageNode::new(storage.clone(), Path::from(["string"]));
    string.set("hello".to_owned(), time(3)).await.unwrap();
    assert_eq!(string.get().await.unwrap(), Some("hello".to_owned()));

    let data = DataStorageNode::new(storage.clone(), Path::from(["data"]));
    data.set(Bytes::from_static(b"hello"), time(4))
        .await
        .unwrap();
    assert_eq!(
        data.get().await.unwrap(),
        Some(Bytes::from_static(b"hello"))
    );

    let path_value = Path::from(["a", "b"]);
    let path = PathStorageNode::new(storage.clone(), Path::from(["path"]));
    path.set(path_value.clone(), time(5)).await.unwrap();
    assert_eq!(path.get().await.unwrap(), Some(path_value.clone()));

    for (path, expected) in [
        (Path::from(["integer"]), Value::Integer(42)),
        (Path::from(["double"]), Value::Double(3.25)),
        (Path::from(["string"]), Value::String("hello".to_owned())),
        (
            Path::from(["data"]),
            Value::Data(Bytes::from_static(b"hello")),
        ),
        (Path::from(["path"]), Value::Path(path_value)),
    ] {
        let tree = storage.read(Query::new(path)).await.unwrap();
        assert_eq!(tree.samples[0].value, expected);
    }
}

#[tokio::test]
async fn typed_receiver_and_provider_aliases_work_together() {
    let storage = Arc::new(MemoryStorage::new());
    let integer_receiver = IntReceiverNode::new(storage.clone(), Path::from(["integer"]));
    let integer_provider = IntProviderNode::new(storage.clone(), Path::from(["integer"]));
    integer_receiver.set(1, None).await.unwrap();
    assert_eq!(integer_provider.get().await.unwrap(), Some(1));

    let double_receiver = DoubleReceiverNode::new(storage.clone(), Path::from(["double"]));
    let double_provider = DoubleProviderNode::new(storage.clone(), Path::from(["double"]));
    double_receiver.set(2.5, None).await.unwrap();
    assert_eq!(double_provider.get().await.unwrap(), Some(2.5));

    let string_receiver = StringReceiverNode::new(storage.clone(), Path::from(["string"]));
    let string_provider = StringProviderNode::new(storage.clone(), Path::from(["string"]));
    string_receiver.set("value".to_owned(), None).await.unwrap();
    assert_eq!(
        string_provider.get().await.unwrap(),
        Some("value".to_owned())
    );

    let data_receiver = DataReceiverNode::new(storage.clone(), Path::from(["data"]));
    let data_provider = DataProviderNode::new(storage.clone(), Path::from(["data"]));
    data_receiver
        .set(Bytes::from_static(b"value"), None)
        .await
        .unwrap();
    assert_eq!(
        data_provider.get().await.unwrap(),
        Some(Bytes::from_static(b"value"))
    );

    let expected_path = Path::from(["x", "y"]);
    let path_receiver = PathReceiverNode::new(storage.clone(), Path::from(["path"]));
    let path_provider = PathProviderNode::new(storage.clone(), Path::from(["path"]));
    path_receiver
        .set(expected_path.clone(), None)
        .await
        .unwrap();
    assert_eq!(path_provider.get().await.unwrap(), Some(expected_path));
}

#[tokio::test]
async fn get_checks_only_the_newest_value_and_returns_none_on_mismatch() {
    let storage = Arc::new(MemoryStorage::new());
    let node = IntStorageNode::new(storage.clone(), Path::from(["value"]));
    assert_eq!(node.get().await.unwrap(), None);
    node.set(42, time(1)).await.unwrap();
    assert_eq!(node.get().await.unwrap(), Some(42));
    node.accept(
        SampleTree::of_value(Value::String("newest".to_owned()), time(2)),
        Path::empty(),
    )
    .await
    .unwrap();
    assert_eq!(node.get().await.unwrap(), None);
    let double = DoubleProviderNode::new(storage.clone(), Path::from(["value"]));
    assert_eq!(double.get().await.unwrap(), None);
    node.set(43, time(3)).await.unwrap();
    assert_eq!(node.get().await.unwrap(), Some(43));
}

#[tokio::test]
async fn typed_children_keep_their_type_and_delete_relative_paths() {
    let storage = Arc::new(MemoryStorage::new());
    let node = StringStorageNode::new(storage.clone(), Path::from(["root"]));
    let child = node.child("child");
    child.set("value".to_owned(), time(1)).await.unwrap();
    assert_eq!(child.path(), &Path::from(["root", "child"]));
    assert_eq!(child.get().await.unwrap(), Some("value".to_owned()));
    assert_eq!(
        storage
            .read(Query::new(Path::from(["root", "child"])))
            .await
            .unwrap()
            .samples[0]
            .value,
        Value::String("value".to_owned())
    );
    child.delete(Query::new(Path::empty())).await.unwrap();
    assert_eq!(child.get().await.unwrap(), None);
}
