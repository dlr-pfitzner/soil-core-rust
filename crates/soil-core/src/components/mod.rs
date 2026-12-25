mod convertible;
mod error;
mod node;
mod observable;
mod path;
mod provider;
mod receiver;
pub(crate) mod roles;
mod storage;
mod tree_node;
mod typed_node;

pub use convertible::{
    AsyncProviderConvertibleExt, AsyncReceiverConvertibleExt, ProviderConvertibleExt,
    ReceiverConvertibleExt,
};
pub use error::ComponentError;
pub use node::{ProviderNode, ReceiverNode, StorageNode};
pub use observable::{
    DEFAULT_SUBSCRIPTION_QUEUE_SIZE, ObservableStorage, SubscriberHandle, SubscriptionUpdate,
};
pub use provider::{AsyncProvider, Provider};
pub use receiver::{AsyncReceiver, Receiver};
pub use roles::{AsyncDistributor, AsyncObservable, AsyncRequester, AsyncSubscriber};
pub use storage::{AsyncStorage, Storage};
pub use tree_node::TreeStorageNode;
pub use typed_node::{
    DataProviderNode, DataReceiverNode, DataStorageNode, DataValue, DoubleProviderNode,
    DoubleReceiverNode, DoubleStorageNode, DoubleValue, IntProviderNode, IntReceiverNode,
    IntStorageNode, IntegerValue, NodeValue, PathProviderNode, PathReceiverNode, PathStorageNode,
    PathValue, StringProviderNode, StringReceiverNode, StringStorageNode, StringValue,
    TypedProviderNode, TypedReceiverNode, TypedStorageNode,
};

mod composition;
#[cfg(test)]
mod composition_tests;
#[cfg(test)]
mod convenience_tests;
#[cfg(test)]
mod convertible_tests;
#[cfg(test)]
mod tree_node_tests;
#[cfg(test)]
mod typed_node_tests;

pub use composition::{ComponentRoles, CompositeComponent};
