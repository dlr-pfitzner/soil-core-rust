use std::collections::BTreeMap;
use std::sync::Arc;

use super::{
    AsyncProvider, AsyncProviderConvertibleExt, AsyncReceiver, AsyncReceiverConvertibleExt,
    ComponentError, DoubleStorageNode, IntStorageNode, Provider, ProviderConvertibleExt,
    ReceiverConvertibleExt,
};
use crate::data::{ConversionError, SampleTreeConvertible, ValueConvertible};
use crate::storage::{MemoryStorage, Query, StorageError};
use crate::{Path, SampleTree, Timestamp, Value};

#[derive(Clone, Debug, PartialEq)]
struct Position {
    x: i64,
    y: i64,
}

impl SampleTreeConvertible for Position {
    fn from_tree(tree: &SampleTree) -> Option<Self> {
        Some(Self {
            x: tree.children.get("x")?.newest_value_as()?,
            y: tree.children.get("y")?.newest_value_as()?,
        })
    }

    fn to_tree(&self) -> Result<SampleTree, ConversionError> {
        Ok(SampleTree::new(
            Vec::new(),
            BTreeMap::from([
                ("x".to_owned(), SampleTree::of_value(self.x, None)),
                ("y".to_owned(), SampleTree::of_value(self.y, None)),
            ]),
        ))
    }
}

#[test]
fn sync_component_extensions_convert_values_trees_and_samples() {
    let storage = MemoryStorage::new();
    let time = Timestamp::from_unix_micros(1_000_000);
    let path = Path::from(["position"]);
    let position = Position { x: 1, y: 2 };
    ReceiverConvertibleExt::accept_tree_convertible(&storage, position.clone(), &path, Some(time))
        .unwrap();
    assert_eq!(
        ProviderConvertibleExt::current_tree_as::<Position>(&storage, &path, None).unwrap(),
        Some(position)
    );
    let tree = Provider::read(&storage, &Query::new(path)).unwrap();
    assert_eq!(tree.children["x"].samples[0].timestamp, Some(time));
    assert_eq!(tree.children["y"].samples[0].timestamp, Some(time));

    let answer = Path::from(["answer"]);
    ReceiverConvertibleExt::accept_convertible(&storage, 42u8, &answer, Some(time)).unwrap();
    assert_eq!(
        ProviderConvertibleExt::current_value_as::<u8>(&storage, &answer).unwrap(),
        Some(42)
    );
    assert_eq!(
        ProviderConvertibleExt::current_value_as::<String>(&storage, &answer).unwrap(),
        None
    );
    assert!(matches!(
        ReceiverConvertibleExt::accept_convertible(&storage, u64::MAX, &Path::from(["big"]), None,),
        Err(StorageError::Conversion(_))
    ));

    let values = Path::from(["values"]);
    ReceiverConvertibleExt::accept_convertible(
        &storage,
        1i64,
        &values,
        Some(Timestamp::from_unix_micros(1)),
    )
    .unwrap();
    ReceiverConvertibleExt::accept_convertible(
        &storage,
        "a".to_owned(),
        &values,
        Some(Timestamp::from_unix_micros(2)),
    )
    .unwrap();
    ReceiverConvertibleExt::accept_convertible(
        &storage,
        3i64,
        &values,
        Some(Timestamp::from_unix_micros(3)),
    )
    .unwrap();
    assert_eq!(
        ProviderConvertibleExt::samples_as::<i64>(&storage, &Query::new(values)).unwrap(),
        vec![
            (3, Some(Timestamp::from_unix_micros(3))),
            (1, Some(Timestamp::from_unix_micros(1))),
        ]
    );
}

#[tokio::test]
async fn async_component_extensions_work_on_trait_objects() {
    let storage = Arc::new(MemoryStorage::new());
    let receiver: Arc<dyn AsyncReceiver> = storage.clone();
    let provider: Arc<dyn AsyncProvider> = storage.clone();
    let time = Timestamp::from_unix_micros(1_000_000);
    let answer = Path::from(["answer"]);
    AsyncReceiverConvertibleExt::accept_convertible(
        receiver.as_ref(),
        42u8,
        answer.clone(),
        Some(time),
    )
    .await
    .unwrap();
    assert_eq!(
        AsyncProviderConvertibleExt::current_value_as::<u8>(provider.as_ref(), answer)
            .await
            .unwrap(),
        Some(42)
    );

    let path = Path::from(["position"]);
    let position = Position { x: 3, y: 4 };
    AsyncReceiverConvertibleExt::accept_tree_convertible(
        receiver.as_ref(),
        position.clone(),
        path.clone(),
        Some(time),
    )
    .await
    .unwrap();
    assert_eq!(
        AsyncProviderConvertibleExt::current_tree_as::<Position>(provider.as_ref(), path, None,)
            .await
            .unwrap(),
        Some(position)
    );
    assert!(matches!(
        AsyncReceiverConvertibleExt::accept_convertible(
            receiver.as_ref(),
            u64::MAX,
            Path::from(["big"]),
            None,
        )
        .await,
        Err(ComponentError::Conversion(_))
    ));

    let values = Path::from(["values"]);
    AsyncReceiverConvertibleExt::accept_convertible(
        receiver.as_ref(),
        1i64,
        values.clone(),
        Some(Timestamp::from_unix_micros(1)),
    )
    .await
    .unwrap();
    AsyncReceiverConvertibleExt::accept_convertible(
        receiver.as_ref(),
        "a".to_owned(),
        values.clone(),
        Some(Timestamp::from_unix_micros(2)),
    )
    .await
    .unwrap();
    AsyncReceiverConvertibleExt::accept_convertible(
        receiver.as_ref(),
        3i64,
        values.clone(),
        Some(Timestamp::from_unix_micros(3)),
    )
    .await
    .unwrap();
    assert_eq!(
        AsyncProviderConvertibleExt::samples_as::<i64>(provider.as_ref(), Query::new(values),)
            .await
            .unwrap(),
        vec![
            (3, Some(Timestamp::from_unix_micros(3))),
            (1, Some(Timestamp::from_unix_micros(1))),
        ]
    );
}

#[tokio::test]
async fn typed_numeric_nodes_share_value_convertible_semantics() {
    let storage = Arc::new(MemoryStorage::new());
    let integers = IntStorageNode::new(storage.clone(), Path::from(["integer"]));
    integers.set(7, None).await.unwrap();
    integers
        .accept(
            SampleTree::of_value(Value::Double(8.0), None),
            Path::empty(),
        )
        .await
        .unwrap();
    assert_eq!(integers.get().await.unwrap(), Some(8));
    integers
        .accept(
            SampleTree::of_value(Value::Double(8.5), None),
            Path::empty(),
        )
        .await
        .unwrap();
    assert_eq!(integers.get().await.unwrap(), None);

    let doubles = DoubleStorageNode::new(storage, Path::from(["double"]));
    doubles
        .accept(SampleTree::of_value(Value::Integer(3), None), Path::empty())
        .await
        .unwrap();
    assert_eq!(doubles.get().await.unwrap(), Some(3.0));
    assert_eq!(i64::from_value(&Value::Double(8.0)), Some(8));
    assert_eq!(i64::from_value(&Value::Double(8.5)), None);
}
