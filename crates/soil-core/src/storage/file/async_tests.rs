use std::sync::Arc;

use super::FileStorage;
use super::test_support::{TestDirectory, time};
use crate::components::{AsyncProvider, AsyncReceiver, AsyncStorage, ObservableStorage};
use crate::storage::Query;
use crate::{Path, SampleTree, Value};

#[tokio::test]
async fn async_storage_and_observable_use_the_persistent_backend() {
    let temporary = TestDirectory::new();
    let directory = temporary.storage_directory();
    let storage = FileStorage::new(&directory);
    let path = Path::from(["device"]);
    AsyncReceiver::accept(
        &storage,
        SampleTree::of_value(Value::Integer(1), Some(time(1.0))),
        path.clone(),
    )
    .await
    .unwrap();
    let observable = Arc::new(ObservableStorage::new(Arc::new(storage.clone())));
    let (subscriber, mut updates) = observable.subscribe(4);
    subscriber.include(&path, None);
    observable
        .accept(
            SampleTree::of_value(Value::Integer(2), Some(time(2.0))),
            path.clone(),
        )
        .await
        .unwrap();
    let update = updates.try_recv().unwrap();
    assert_eq!(update.path, path);
    assert_eq!(update.tree.samples[0].value, Value::Integer(2));
    drop(observable);
    drop(storage);

    let reopened = FileStorage::new(&directory);
    let tree = AsyncProvider::read(&reopened, Query::new(path.clone()))
        .await
        .unwrap();
    assert_eq!(tree.samples.len(), 2);
    AsyncStorage::delete(&reopened, Query::new(path.clone()))
        .await
        .unwrap();
    assert_eq!(
        AsyncProvider::read(&reopened, Query::new(path))
            .await
            .unwrap()
            .total_samples(),
        0
    );
}

#[tokio::test]
async fn async_multi_process_instances_coordinate() {
    let temporary = TestDirectory::new();
    let directory = temporary.storage_directory();
    let first = FileStorage::with_multi_process(&directory);
    let second = FileStorage::with_multi_process(&directory);
    let path = Path::from(["device"]);
    let (first_result, second_result) = tokio::join!(
        AsyncReceiver::accept(
            &first,
            SampleTree::of_value(Value::Integer(1), Some(time(1.0))),
            path.clone(),
        ),
        AsyncReceiver::accept(
            &second,
            SampleTree::of_value(Value::Integer(2), Some(time(2.0))),
            path.clone(),
        )
    );
    first_result.unwrap();
    second_result.unwrap();
    assert_eq!(
        AsyncProvider::read(&first, Query::new(path.clone()))
            .await
            .unwrap()
            .total_samples(),
        2
    );

    let (first_result, second_result) = tokio::join!(
        AsyncStorage::delete(
            &first,
            Query::new(path.clone())
                .with_range(Some(time(0.5)), Some(time(1.0)))
                .with_depth(Some(0)),
        ),
        AsyncStorage::delete(
            &second,
            Query::new(path.clone())
                .with_range(Some(time(1.5)), Some(time(2.0)))
                .with_depth(Some(0)),
        )
    );
    first_result.unwrap();
    second_result.unwrap();
    assert_eq!(
        AsyncProvider::read(&second, Query::new(path))
            .await
            .unwrap()
            .total_samples(),
        0
    );
}
