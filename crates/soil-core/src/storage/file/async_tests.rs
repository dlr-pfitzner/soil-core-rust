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
