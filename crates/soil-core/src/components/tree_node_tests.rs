use std::collections::BTreeMap;
use std::sync::Arc;

use super::{ComponentError, Provider, StorageNode, TreeStorageNode};
use crate::data::{ConversionError, SampleTreeConvertible};
use crate::storage::{MemoryStorage, Query};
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

#[derive(Clone, Debug, PartialEq)]
struct Robot {
    name: String,
    position: Position,
}

impl SampleTreeConvertible for Robot {
    fn from_tree(tree: &SampleTree) -> Option<Self> {
        Some(Self {
            name: tree.children.get("name")?.newest_value_as()?,
            position: Position::from_tree(tree.children.get("position")?)?,
        })
    }

    fn to_tree(&self) -> Result<SampleTree, ConversionError> {
        Ok(SampleTree::new(
            Vec::new(),
            BTreeMap::from([
                (
                    "name".to_owned(),
                    SampleTree::of_value(self.name.clone(), None),
                ),
                ("position".to_owned(), self.position.to_tree()?),
            ]),
        ))
    }
}

fn robot() -> Robot {
    Robot {
        name: "R2".to_owned(),
        position: Position { x: 1, y: 2 },
    }
}

#[tokio::test]
async fn tree_storage_node_roundtrips_nested_values_and_partial_updates() {
    let storage = Arc::new(MemoryStorage::new());
    let node = TreeStorageNode::<Robot>::new(storage.clone(), Path::from(["robot"]));
    assert_eq!(node.path(), &Path::from(["robot"]));
    assert_eq!(node.get().await.unwrap(), None);

    let time = Timestamp::from_unix_micros(1_000_000);
    node.set(robot(), Some(time)).await.unwrap();
    assert_eq!(node.value().await.unwrap(), Some(robot()));
    let tree = Provider::read(storage.as_ref(), &Query::new(Path::from(["robot"]))).unwrap();
    assert!(tree.samples.is_empty());
    assert_eq!(tree.children["name"].samples[0].timestamp, Some(time));
    assert_eq!(
        tree.children["position"].children["x"].samples[0].timestamp,
        Some(time)
    );
    assert_eq!(
        tree.children["position"].children["y"].samples[0].timestamp,
        Some(time)
    );

    let position = node.child("position").tree_node::<Position>();
    position
        .set(Position { x: 1, y: 5 }, Some(time))
        .await
        .unwrap();
    let updated = node.get().await.unwrap().unwrap();
    assert_eq!(updated.position, Position { x: 1, y: 5 });
    assert_eq!(updated.name, "R2");

    node.child("position")
        .child("y")
        .set(Value::String("invalid".to_owned()), Some(time))
        .await
        .unwrap();
    assert_eq!(node.get().await.unwrap(), None);
}

#[tokio::test]
async fn storage_node_factories_and_generic_children_preserve_paths() {
    let storage = Arc::new(MemoryStorage::new());
    let root = StorageNode::new(storage, Path::from(["robot"]));
    let robot_node = root.tree_node::<Robot>();
    let position_node = root.tree_child::<Position>("position");
    assert_eq!(robot_node.path(), &Path::from(["robot"]));
    assert_eq!(position_node.path(), &Path::from(["robot", "position"]));

    let position = Position { x: 3, y: 4 };
    position_node.set(position.clone(), None).await.unwrap();
    assert_eq!(position_node.get().await.unwrap(), Some(position));

    let generic = robot_node.child("meta");
    assert_eq!(generic.path(), &Path::from(["robot", "meta"]));
    generic
        .set(Value::String("ok".to_owned()), None)
        .await
        .unwrap();
    assert_eq!(
        generic.current_value().await.unwrap(),
        Some(Value::String("ok".to_owned()))
    );
}

#[tokio::test]
async fn null_and_delete_operations_keep_reference_tree_semantics() {
    let storage = Arc::new(MemoryStorage::new());
    let node = StorageNode::new(storage.clone(), Path::from(["robot"])).tree_node::<Robot>();
    node.set(robot(), None).await.unwrap();
    node.set_null().await.unwrap();
    assert_eq!(
        node.node().current_value().await.unwrap(),
        Some(Value::Null)
    );
    assert!(
        node.node()
            .current_tree(None)
            .await
            .unwrap()
            .children
            .contains_key("position")
    );

    node.delete_history().await.unwrap();
    assert_eq!(node.node().current_value().await.unwrap(), None);
    assert!(
        node.node()
            .current_tree(None)
            .await
            .unwrap()
            .children
            .contains_key("position")
    );

    node.delete(Query::new(Path::from(["position", "x"])).with_depth(Some(0)))
        .await
        .unwrap();
    assert_eq!(node.get().await.unwrap(), None);
    assert_eq!(
        node.child("position")
            .child("y")
            .current_value()
            .await
            .unwrap(),
        Some(Value::Integer(2))
    );

    node.delete_tree().await.unwrap();
    assert_eq!(
        Provider::read(storage.as_ref(), &Query::new(Path::from(["robot"])))
            .unwrap()
            .total_samples(),
        0
    );
    assert_eq!(node.get().await.unwrap(), None);
}

#[tokio::test]
async fn conversion_errors_are_returned_without_writing_data() {
    let storage = Arc::new(MemoryStorage::new());
    let node = TreeStorageNode::<u64>::new(storage.clone(), Path::from(["big"]));
    assert!(matches!(
        node.set(u64::MAX, None).await,
        Err(ComponentError::Conversion(_))
    ));
    assert_eq!(node.get().await.unwrap(), None);
    assert_eq!(
        Provider::read(storage.as_ref(), &Query::new(Path::from(["big"])))
            .unwrap()
            .total_samples(),
        0
    );
}
