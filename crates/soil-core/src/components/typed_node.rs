use std::fmt::Debug;
use std::marker::PhantomData;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;

use crate::components::{AsyncProvider, AsyncReceiver, AsyncStorage, ComponentError};
use crate::components::{ProviderNode, ReceiverNode, StorageNode};
use crate::storage::Query;
use crate::{Path, SampleTree, Timestamp, Value};

pub trait NodeValue: Clone + Send + Sync + 'static {
    type Owned: Clone + Debug + PartialEq + Send + Sync + 'static;

    fn into_value(value: Self::Owned) -> Value;
    fn from_value(value: &Value) -> Option<Self::Owned>;
}

#[derive(Clone, Copy, Debug, Default)]
pub struct IntegerValue;

impl NodeValue for IntegerValue {
    type Owned = i64;

    fn into_value(value: Self::Owned) -> Value {
        Value::Integer(value)
    }

    fn from_value(value: &Value) -> Option<Self::Owned> {
        match value {
            Value::Integer(value) => Some(*value),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct DoubleValue;

impl NodeValue for DoubleValue {
    type Owned = f64;

    fn into_value(value: Self::Owned) -> Value {
        Value::Double(value)
    }

    fn from_value(value: &Value) -> Option<Self::Owned> {
        match value {
            Value::Double(value) => Some(*value),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct StringValue;

impl NodeValue for StringValue {
    type Owned = String;

    fn into_value(value: Self::Owned) -> Value {
        Value::String(value)
    }

    fn from_value(value: &Value) -> Option<Self::Owned> {
        match value {
            Value::String(value) => Some(value.clone()),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct DataValue;

impl NodeValue for DataValue {
    type Owned = Bytes;

    fn into_value(value: Self::Owned) -> Value {
        Value::Data(value)
    }

    fn from_value(value: &Value) -> Option<Self::Owned> {
        match value {
            Value::Data(value) => Some(value.clone()),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct PathValue;

impl NodeValue for PathValue {
    type Owned = Path;

    fn into_value(value: Self::Owned) -> Value {
        Value::Path(value)
    }

    fn from_value(value: &Value) -> Option<Self::Owned> {
        match value {
            Value::Path(value) => Some(value.clone()),
            _ => None,
        }
    }
}

#[derive(Clone)]
pub struct TypedReceiverNode<T: NodeValue> {
    node: ReceiverNode,
    marker: PhantomData<T>,
}

impl<T: NodeValue> TypedReceiverNode<T> {
    pub fn new(receiver: Arc<dyn AsyncReceiver>, path: Path) -> Self {
        Self::from_node(ReceiverNode::new(receiver, path))
    }

    pub fn from_node(node: ReceiverNode) -> Self {
        Self {
            node,
            marker: PhantomData,
        }
    }

    pub fn node(&self) -> &ReceiverNode {
        &self.node
    }

    pub fn path(&self) -> &Path {
        self.node.path()
    }

    pub fn child(&self, name: &str) -> Self {
        Self::from_node(self.node.child(name))
    }

    pub async fn set(
        &self,
        value: T::Owned,
        timestamp: Option<Timestamp>,
    ) -> Result<(), ComponentError> {
        self.node.set(T::into_value(value), timestamp).await
    }

    pub async fn accept(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        self.node.accept(tree, path).await
    }
}

#[async_trait]
impl<T: NodeValue> AsyncReceiver for TypedReceiverNode<T> {
    async fn accept(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        TypedReceiverNode::accept(self, tree, path).await
    }
}

#[derive(Clone)]
pub struct TypedProviderNode<T: NodeValue> {
    node: ProviderNode,
    marker: PhantomData<T>,
}

impl<T: NodeValue> TypedProviderNode<T> {
    pub fn new(provider: Arc<dyn AsyncProvider>, path: Path) -> Self {
        Self::from_node(ProviderNode::new(provider, path))
    }

    pub fn from_node(node: ProviderNode) -> Self {
        Self {
            node,
            marker: PhantomData,
        }
    }

    pub fn node(&self) -> &ProviderNode {
        &self.node
    }

    pub fn path(&self) -> &Path {
        self.node.path()
    }

    pub fn child(&self, name: &str) -> Self {
        Self::from_node(self.node.child(name))
    }

    pub async fn get(&self) -> Result<Option<T::Owned>, ComponentError> {
        Ok(self
            .node
            .current_value()
            .await?
            .and_then(|value| T::from_value(&value)))
    }

    pub async fn read(&self, query: Query) -> Result<SampleTree, ComponentError> {
        self.node.read(query).await
    }
}

#[async_trait]
impl<T: NodeValue> AsyncProvider for TypedProviderNode<T> {
    async fn read(&self, query: Query) -> Result<SampleTree, ComponentError> {
        TypedProviderNode::read(self, query).await
    }
}

#[derive(Clone)]
pub struct TypedStorageNode<T: NodeValue> {
    node: StorageNode,
    marker: PhantomData<T>,
}

impl<T: NodeValue> TypedStorageNode<T> {
    pub fn new(storage: Arc<dyn AsyncStorage>, path: Path) -> Self {
        Self::from_node(StorageNode::new(storage, path))
    }

    pub fn from_node(node: StorageNode) -> Self {
        Self {
            node,
            marker: PhantomData,
        }
    }

    pub fn node(&self) -> &StorageNode {
        &self.node
    }

    pub fn path(&self) -> &Path {
        self.node.path()
    }

    pub fn child(&self, name: &str) -> Self {
        Self::from_node(self.node.child(name))
    }

    pub fn receiver(&self) -> TypedReceiverNode<T> {
        TypedReceiverNode::from_node(self.node.receiver())
    }

    pub fn provider(&self) -> TypedProviderNode<T> {
        TypedProviderNode::from_node(self.node.provider())
    }

    pub async fn set(
        &self,
        value: T::Owned,
        timestamp: Option<Timestamp>,
    ) -> Result<(), ComponentError> {
        self.receiver().set(value, timestamp).await
    }

    pub async fn get(&self) -> Result<Option<T::Owned>, ComponentError> {
        self.provider().get().await
    }

    pub async fn accept(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        self.node.accept(tree, path).await
    }

    pub async fn read(&self, query: Query) -> Result<SampleTree, ComponentError> {
        self.node.read(query).await
    }

    pub async fn delete(&self, query: Query) -> Result<(), ComponentError> {
        self.node.delete(query).await
    }
}

#[async_trait]
impl<T: NodeValue> AsyncReceiver for TypedStorageNode<T> {
    async fn accept(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        TypedStorageNode::accept(self, tree, path).await
    }
}

#[async_trait]
impl<T: NodeValue> AsyncProvider for TypedStorageNode<T> {
    async fn read(&self, query: Query) -> Result<SampleTree, ComponentError> {
        TypedStorageNode::read(self, query).await
    }
}

#[async_trait]
impl<T: NodeValue> AsyncStorage for TypedStorageNode<T> {
    async fn delete(&self, query: Query) -> Result<(), ComponentError> {
        TypedStorageNode::delete(self, query).await
    }
}

pub type IntReceiverNode = TypedReceiverNode<IntegerValue>;
pub type DoubleReceiverNode = TypedReceiverNode<DoubleValue>;
pub type StringReceiverNode = TypedReceiverNode<StringValue>;
pub type DataReceiverNode = TypedReceiverNode<DataValue>;
pub type PathReceiverNode = TypedReceiverNode<PathValue>;
pub type IntProviderNode = TypedProviderNode<IntegerValue>;
pub type DoubleProviderNode = TypedProviderNode<DoubleValue>;
pub type StringProviderNode = TypedProviderNode<StringValue>;
pub type DataProviderNode = TypedProviderNode<DataValue>;
pub type PathProviderNode = TypedProviderNode<PathValue>;
pub type IntStorageNode = TypedStorageNode<IntegerValue>;
pub type DoubleStorageNode = TypedStorageNode<DoubleValue>;
pub type StringStorageNode = TypedStorageNode<StringValue>;
pub type DataStorageNode = TypedStorageNode<DataValue>;
pub type PathStorageNode = TypedStorageNode<PathValue>;

impl ReceiverNode {
    pub fn int_child(&self, name: &str) -> IntReceiverNode {
        IntReceiverNode::from_node(self.child(name))
    }

    pub fn double_child(&self, name: &str) -> DoubleReceiverNode {
        DoubleReceiverNode::from_node(self.child(name))
    }

    pub fn string_child(&self, name: &str) -> StringReceiverNode {
        StringReceiverNode::from_node(self.child(name))
    }

    pub fn data_child(&self, name: &str) -> DataReceiverNode {
        DataReceiverNode::from_node(self.child(name))
    }

    pub fn path_child(&self, name: &str) -> PathReceiverNode {
        PathReceiverNode::from_node(self.child(name))
    }
}

impl ProviderNode {
    pub fn int_child(&self, name: &str) -> IntProviderNode {
        IntProviderNode::from_node(self.child(name))
    }

    pub fn double_child(&self, name: &str) -> DoubleProviderNode {
        DoubleProviderNode::from_node(self.child(name))
    }

    pub fn string_child(&self, name: &str) -> StringProviderNode {
        StringProviderNode::from_node(self.child(name))
    }

    pub fn data_child(&self, name: &str) -> DataProviderNode {
        DataProviderNode::from_node(self.child(name))
    }

    pub fn path_child(&self, name: &str) -> PathProviderNode {
        PathProviderNode::from_node(self.child(name))
    }
}

impl StorageNode {
    pub fn int_child(&self, name: &str) -> IntStorageNode {
        IntStorageNode::from_node(self.child(name))
    }

    pub fn double_child(&self, name: &str) -> DoubleStorageNode {
        DoubleStorageNode::from_node(self.child(name))
    }

    pub fn string_child(&self, name: &str) -> StringStorageNode {
        StringStorageNode::from_node(self.child(name))
    }

    pub fn data_child(&self, name: &str) -> DataStorageNode {
        DataStorageNode::from_node(self.child(name))
    }

    pub fn path_child(&self, name: &str) -> PathStorageNode {
        PathStorageNode::from_node(self.child(name))
    }
}
