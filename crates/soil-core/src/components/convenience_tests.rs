use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;

use super::{
    AsyncProvider, AsyncReceiver, AsyncStorage, Provider, ProviderNode, Receiver, ReceiverNode,
    Storage, StorageNode,
};
use crate::components::ComponentError;
use crate::storage::{MemoryStorage, Query, StorageError};
use crate::{Path, Sample, SampleTree, Timestamp, Value};

fn time(seconds: i64) -> Timestamp {
    Timestamp::from_unix_micros(seconds * 1_000_000)
}

fn sample(value: i64, seconds: i64) -> Sample {
    Sample::new(Value::Integer(value), Some(time(seconds)))
}

fn tree(samples: Vec<Sample>) -> SampleTree {
    SampleTree::new(samples, BTreeMap::new())
}

struct RecordingProvider {
    result: SampleTree,
    queries: Mutex<Vec<Query>>,
}

impl RecordingProvider {
    fn new(result: SampleTree) -> Self {
        Self {
            result,
            queries: Mutex::new(Vec::new()),
        }
    }

    fn queries(&self) -> Vec<Query> {
        self.queries.lock().unwrap().clone()
    }
}

impl Provider for RecordingProvider {
    fn read(&self, query: &Query) -> Result<SampleTree, StorageError> {
        self.queries.lock().unwrap().push(query.clone());
        Ok(self.result.clone())
    }
}

#[async_trait]
impl AsyncProvider for RecordingProvider {
    async fn read(&self, query: Query) -> Result<SampleTree, ComponentError> {
        self.queries.lock().unwrap().push(query);
        Ok(self.result.clone())
    }
}

fn assert_query(
    query: &Query,
    path: &Path,
    start: Option<Timestamp>,
    end: Option<Timestamp>,
    depth: Option<u64>,
    count: Option<u64>,
) {
    assert_eq!(&query.path, path);
    assert_eq!(query.start, start);
    assert_eq!(query.end, end);
    assert_eq!(query.depth, depth);
    assert_eq!(query.count, count);
}

#[test]
fn sync_provider_defaults_build_reference_queries() {
    let provider = RecordingProvider::new(tree(vec![sample(1, 1), sample(2, 2)]));
    let path = Path::from(["a", "b"]);
    Provider::samples(
        &provider,
        &Query::new(path.clone())
            .with_range(Some(time(1)), Some(time(3)))
            .with_count(Some(2)),
    )
    .unwrap();
    Provider::tree_at_time(&provider, &path, Some(time(2)), Some(2)).unwrap();
    assert_eq!(
        Provider::sample(&provider, &path, None).unwrap(),
        Some(sample(1, 1))
    );
    Provider::current_sample(&provider, &path).unwrap();
    assert_eq!(
        Provider::current_value(&provider, &path).unwrap(),
        Some(Value::Integer(1))
    );
    Provider::current_tree(&provider, &path, Some(2)).unwrap();

    let queries = provider.queries();
    assert_eq!(queries.len(), 6);
    assert_query(
        &queries[0],
        &path,
        Some(time(1)),
        Some(time(3)),
        Some(0),
        Some(2),
    );
    assert_query(&queries[1], &path, None, Some(time(2)), Some(2), Some(1));
    for query in &queries[2..5] {
        assert_query(query, &path, None, None, Some(0), Some(1));
    }
    assert_query(&queries[5], &path, None, None, Some(2), Some(1));
}

#[tokio::test]
async fn async_provider_defaults_build_reference_queries() {
    let provider = RecordingProvider::new(tree(vec![sample(1, 1), sample(2, 2)]));
    let path = Path::from(["a", "b"]);
    AsyncProvider::samples(
        &provider,
        Query::new(path.clone())
            .with_range(Some(time(1)), Some(time(3)))
            .with_count(Some(2)),
    )
    .await
    .unwrap();
    AsyncProvider::tree_at_time(&provider, path.clone(), Some(time(2)), Some(2))
        .await
        .unwrap();
    assert_eq!(
        AsyncProvider::sample(&provider, path.clone(), None)
            .await
            .unwrap(),
        Some(sample(1, 1))
    );
    AsyncProvider::current_sample(&provider, path.clone())
        .await
        .unwrap();
    assert_eq!(
        AsyncProvider::current_value(&provider, path.clone())
            .await
            .unwrap(),
        Some(Value::Integer(1))
    );
    AsyncProvider::current_tree(&provider, path.clone(), Some(2))
        .await
        .unwrap();

    let queries = provider.queries();
    assert_eq!(queries.len(), 6);
    assert_query(
        &queries[0],
        &path,
        Some(time(1)),
        Some(time(3)),
        Some(0),
        Some(2),
    );
    assert_query(&queries[1], &path, None, Some(time(2)), Some(2), Some(1));
    for query in &queries[2..5] {
        assert_query(query, &path, None, None, Some(0), Some(1));
    }
    assert_query(&queries[5], &path, None, None, Some(2), Some(1));
}

#[tokio::test]
async fn provider_defaults_use_normative_current_and_interval_semantics() {
    let storage = MemoryStorage::new();
    let path = Path::from(["value"]);
    for (value, seconds) in [(1, 1), (2, 2), (3, 3)] {
        storage
            .accept_at(
                &SampleTree::of_value(Value::Integer(value), Some(time(seconds))),
                &path,
                time(100),
            )
            .unwrap();
    }
    let future = Timestamp::from_unix_micros(Timestamp::MAX_UNIX_MICROS);
    storage
        .accept_at(
            &SampleTree::of_value(Value::Integer(4), Some(future)),
            &path,
            time(100),
        )
        .unwrap();

    assert_eq!(
        AsyncProvider::sample(&storage, path.clone(), Some(time(2)))
            .await
            .unwrap()
            .unwrap()
            .value,
        Value::Integer(2)
    );
    assert!(
        AsyncProvider::sample(&storage, path.clone(), Some(time(0)))
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        AsyncProvider::current_value(&storage, path.clone())
            .await
            .unwrap(),
        Some(Value::Integer(4))
    );
    assert_eq!(
        AsyncProvider::tree_at_time(&storage, path.clone(), Some(time(2)), Some(0))
            .await
            .unwrap()
            .samples[0]
            .value,
        Value::Integer(2)
    );
    assert_eq!(
        AsyncProvider::current_tree(&storage, path.clone(), Some(0))
            .await
            .unwrap()
            .samples[0]
            .value,
        Value::Integer(4)
    );
    let samples = AsyncProvider::samples(
        &storage,
        Query::new(path)
            .with_range(Some(time(1)), Some(time(3)))
            .with_count(Some(1)),
    )
    .await
    .unwrap();
    assert_eq!(samples, vec![sample(2, 2)]);
}

#[test]
fn sync_receiver_defaults_accept_root_values_samples_and_trees() {
    let storage = MemoryStorage::new();
    Receiver::accept_root_tree(
        &storage,
        &SampleTree::of_value(Value::Integer(1), Some(time(1))),
    )
    .unwrap();
    let value_path = Path::from(["value"]);
    Receiver::accept_value(&storage, Value::Integer(2), &value_path, Some(time(2))).unwrap();
    let sample_path = Path::from(["sample"]);
    Receiver::accept_sample(&storage, sample(3, 3), &sample_path).unwrap();
    let samples_path = Path::from(["samples"]);
    Receiver::accept_samples(&storage, vec![sample(4, 4), sample(5, 5)], &samples_path).unwrap();

    assert_eq!(
        Provider::read(&storage, &Query::new(Path::empty()).with_depth(Some(0)))
            .unwrap()
            .samples,
        vec![sample(1, 1)]
    );
    assert_eq!(
        Provider::read(&storage, &Query::new(value_path).with_depth(Some(0)))
            .unwrap()
            .samples,
        vec![sample(2, 2)]
    );
    assert_eq!(
        Provider::read(&storage, &Query::new(sample_path).with_depth(Some(0)))
            .unwrap()
            .samples,
        vec![sample(3, 3)]
    );
    assert_eq!(
        Provider::read(&storage, &Query::new(samples_path).with_depth(Some(0)))
            .unwrap()
            .samples,
        vec![sample(5, 5), sample(4, 4)]
    );
}

#[tokio::test]
async fn async_receiver_defaults_accept_root_values_samples_and_trees() {
    let storage = MemoryStorage::new();
    AsyncReceiver::accept_root_tree(
        &storage,
        SampleTree::of_value(Value::Integer(1), Some(time(1))),
    )
    .await
    .unwrap();
    let value_path = Path::from(["value"]);
    AsyncReceiver::accept_value(
        &storage,
        Value::Integer(2),
        value_path.clone(),
        Some(time(2)),
    )
    .await
    .unwrap();
    let sample_path = Path::from(["sample"]);
    AsyncReceiver::accept_sample(&storage, sample(3, 3), sample_path.clone())
        .await
        .unwrap();
    let samples_path = Path::from(["samples"]);
    AsyncReceiver::accept_samples(
        &storage,
        vec![sample(4, 4), sample(5, 5)],
        samples_path.clone(),
    )
    .await
    .unwrap();

    assert_eq!(
        AsyncProvider::read(&storage, Query::new(Path::empty()).with_depth(Some(0)),)
            .await
            .unwrap()
            .samples,
        vec![sample(1, 1)]
    );
    assert_eq!(
        AsyncProvider::read(&storage, Query::new(value_path).with_depth(Some(0)))
            .await
            .unwrap()
            .samples,
        vec![sample(2, 2)]
    );
    assert_eq!(
        AsyncProvider::read(&storage, Query::new(sample_path).with_depth(Some(0)))
            .await
            .unwrap()
            .samples,
        vec![sample(3, 3)]
    );
    assert_eq!(
        AsyncProvider::read(&storage, Query::new(samples_path).with_depth(Some(0)))
            .await
            .unwrap()
            .samples,
        vec![sample(5, 5), sample(4, 4)]
    );
}

fn nested_tree() -> SampleTree {
    SampleTree::new(
        vec![sample(1, 1)],
        BTreeMap::from([("child".to_owned(), tree(vec![sample(2, 2)]))]),
    )
}

#[test]
fn sync_storage_defaults_delete_history_and_tree() {
    let storage = MemoryStorage::new();
    let path = Path::from(["root"]);
    Receiver::accept(&storage, &nested_tree(), &path).unwrap();
    Storage::delete_history(&storage, &path).unwrap();
    let result = Provider::read(&storage, &Query::new(path.clone())).unwrap();
    assert!(result.samples.is_empty());
    assert_eq!(result.children["child"].samples, vec![sample(2, 2)]);

    Storage::delete_tree(&storage, &path).unwrap();
    assert_eq!(
        Provider::read(&storage, &Query::new(path))
            .unwrap()
            .total_samples(),
        0
    );
}

#[tokio::test]
async fn async_storage_defaults_delete_history_and_tree() {
    let storage = MemoryStorage::new();
    let path = Path::from(["root"]);
    AsyncReceiver::accept(&storage, nested_tree(), path.clone())
        .await
        .unwrap();
    AsyncStorage::delete_history(&storage, path.clone())
        .await
        .unwrap();
    let result = AsyncProvider::read(&storage, Query::new(path.clone()))
        .await
        .unwrap();
    assert!(result.samples.is_empty());
    assert_eq!(result.children["child"].samples, vec![sample(2, 2)]);

    AsyncStorage::delete_tree(&storage, path.clone())
        .await
        .unwrap();
    assert_eq!(
        AsyncProvider::read(&storage, Query::new(path))
            .await
            .unwrap()
            .total_samples(),
        0
    );
}

#[tokio::test]
async fn receiver_node_helpers_preserve_relative_paths() {
    let storage = Arc::new(MemoryStorage::new());
    let node = ReceiverNode::new(storage.clone(), Path::from(["root"]));
    node.set(Value::Integer(1), Some(time(1))).await.unwrap();
    node.child("null").set_null().await.unwrap();
    node.child("sample").set_sample(sample(2, 2)).await.unwrap();
    node.child("samples")
        .set_samples(vec![sample(3, 3), sample(4, 4)])
        .await
        .unwrap();
    node.child("tree").set_tree(nested_tree()).await.unwrap();

    assert_eq!(
        AsyncProvider::read(
            storage.as_ref(),
            Query::new(Path::from(["root"])).with_depth(Some(0)),
        )
        .await
        .unwrap()
        .samples,
        vec![sample(1, 1)]
    );
    assert!(matches!(
        AsyncProvider::read(
            storage.as_ref(),
            Query::new(Path::from(["root", "null"])).with_depth(Some(0)),
        )
        .await
        .unwrap()
        .samples[0]
            .value,
        Value::Null
    ));
    assert_eq!(
        AsyncProvider::read(
            storage.as_ref(),
            Query::new(Path::from(["root", "sample"])).with_depth(Some(0)),
        )
        .await
        .unwrap()
        .samples,
        vec![sample(2, 2)]
    );
    assert_eq!(
        AsyncProvider::read(
            storage.as_ref(),
            Query::new(Path::from(["root", "samples"])).with_depth(Some(0)),
        )
        .await
        .unwrap()
        .samples,
        vec![sample(4, 4), sample(3, 3)]
    );
    let tree = AsyncProvider::read(storage.as_ref(), Query::new(Path::from(["root", "tree"])))
        .await
        .unwrap();
    assert_eq!(tree.total_samples(), 2);
    assert_eq!(tree.children["child"].samples, vec![sample(2, 2)]);
}

#[tokio::test]
async fn provider_node_helpers_match_reference_semantics() {
    let storage = Arc::new(MemoryStorage::new());
    let path = Path::from(["root", "node"]);
    for value in [sample(1, 1), sample(2, 2)] {
        AsyncReceiver::accept_sample(storage.as_ref(), value, path.clone())
            .await
            .unwrap();
    }
    let future = Timestamp::from_unix_micros(Timestamp::MAX_UNIX_MICROS);
    AsyncReceiver::accept_sample(
        storage.as_ref(),
        Sample::new(Value::Integer(4), Some(future)),
        path.clone(),
    )
    .await
    .unwrap();
    let child_path = Path::from(["root", "node", "child"]);
    for value in [sample(5, 1), sample(6, 2)] {
        AsyncReceiver::accept_sample(storage.as_ref(), value, child_path.clone())
            .await
            .unwrap();
    }
    let node = ProviderNode::new(storage.clone(), path);

    assert_eq!(
        node.sample(Some(time(2))).await.unwrap().unwrap().value,
        Value::Integer(2)
    );
    assert!(node.sample(Some(time(0))).await.unwrap().is_none());
    assert_eq!(
        node.sample(None).await.unwrap().unwrap().value,
        Value::Integer(4)
    );
    assert_eq!(
        node.current_sample().await.unwrap().unwrap().value,
        Value::Integer(4)
    );
    assert_eq!(node.current_value().await.unwrap(), Some(Value::Integer(4)));
    assert_eq!(node.is_null().await.unwrap(), Some(false));
    let shallow = node.current_tree(Some(0)).await.unwrap();
    assert_eq!(shallow.samples[0].value, Value::Integer(4));
    assert!(shallow.children.is_empty());
    let deep = node.current_tree(Some(1)).await.unwrap();
    assert_eq!(deep.samples[0].value, Value::Integer(4));
    assert_eq!(deep.children["child"].samples, vec![sample(6, 2)]);

    let null_path = Path::from(["root", "null"]);
    AsyncReceiver::accept_value(
        storage.as_ref(),
        Value::Null,
        null_path.clone(),
        Some(time(1)),
    )
    .await
    .unwrap();
    assert_eq!(
        ProviderNode::new(storage.clone(), null_path)
            .is_null()
            .await
            .unwrap(),
        Some(true)
    );
    assert_eq!(
        ProviderNode::new(storage, Path::from(["missing"]))
            .is_null()
            .await
            .unwrap(),
        None
    );
}

#[tokio::test]
async fn storage_node_helpers_delegate_and_delete() {
    let storage = Arc::new(MemoryStorage::new());
    let node = StorageNode::new(storage.clone(), Path::from(["root"]));
    node.set(Value::Integer(1), Some(time(1))).await.unwrap();
    assert_eq!(node.current_value().await.unwrap(), Some(Value::Integer(1)));
    node.set_sample(sample(2, 2)).await.unwrap();
    assert_eq!(
        node.sample(Some(time(2))).await.unwrap().unwrap().value,
        Value::Integer(2)
    );
    assert_eq!(
        node.current_sample().await.unwrap().unwrap().value,
        Value::Integer(2)
    );
    node.set_samples(vec![sample(3, 3), sample(4, 4)])
        .await
        .unwrap();
    node.set_null().await.unwrap();
    assert_eq!(node.is_null().await.unwrap(), Some(true));
    node.set_tree(nested_tree()).await.unwrap();
    assert_eq!(
        node.current_tree(Some(1)).await.unwrap().children["child"].samples,
        vec![sample(2, 2)]
    );

    node.delete_history().await.unwrap();
    let result = node.read(Query::new(Path::empty())).await.unwrap();
    assert!(result.samples.is_empty());
    assert_eq!(result.children["child"].samples, vec![sample(2, 2)]);
    node.delete_tree().await.unwrap();
    assert_eq!(
        node.read(Query::new(Path::empty()))
            .await
            .unwrap()
            .total_samples(),
        0
    );
}

#[tokio::test]
async fn typed_child_factories_cover_every_node_role() {
    let storage = Arc::new(MemoryStorage::new());
    let receiver = ReceiverNode::new(storage.clone(), Path::from(["root"]));
    let provider = ProviderNode::new(storage.clone(), Path::from(["root"]));
    let storage_node = StorageNode::new(storage.clone(), Path::from(["root"]));
    let children = [
        ("int", receiver.int_child("int").path().clone()),
        ("double", receiver.double_child("double").path().clone()),
        ("string", receiver.string_child("string").path().clone()),
        ("data", receiver.data_child("data").path().clone()),
        ("path", receiver.path_child("path").path().clone()),
        ("int", provider.int_child("int").path().clone()),
        ("double", provider.double_child("double").path().clone()),
        ("string", provider.string_child("string").path().clone()),
        ("data", provider.data_child("data").path().clone()),
        ("path", provider.path_child("path").path().clone()),
        ("int", storage_node.int_child("int").path().clone()),
        ("double", storage_node.double_child("double").path().clone()),
        ("string", storage_node.string_child("string").path().clone()),
        ("data", storage_node.data_child("data").path().clone()),
        ("path", storage_node.path_child("path").path().clone()),
    ];
    for (name, path) in children {
        let mut expected = Path::from(["root"]);
        expected.push(name);
        assert_eq!(path, expected);
    }

    receiver
        .int_child("number")
        .set(42, Some(time(1)))
        .await
        .unwrap();
    assert_eq!(provider.int_child("number").get().await.unwrap(), Some(42));
    storage_node
        .string_child("text")
        .set("hello".to_owned(), Some(time(1)))
        .await
        .unwrap();
    assert_eq!(
        storage_node.string_child("text").get().await.unwrap(),
        Some("hello".to_owned())
    );
}

#[tokio::test]
async fn tree_at_time_none_preserves_an_open_end_in_both_apis() {
    let path = Path::from(["root"]);
    let synchronous = RecordingProvider::new(SampleTree::empty());
    Provider::tree_at_time(&synchronous, &path, None, Some(1)).unwrap();
    let asynchronous = RecordingProvider::new(SampleTree::empty());
    AsyncProvider::tree_at_time(&asynchronous, path.clone(), None, Some(1))
        .await
        .unwrap();

    for query in [
        synchronous.queries().remove(0),
        asynchronous.queries().remove(0),
    ] {
        assert_query(&query, &path, None, None, Some(1), Some(1));
    }
}
