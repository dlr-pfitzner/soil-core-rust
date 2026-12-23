mod error;
mod node;
mod observable;
mod path;
mod provider;
mod receiver;
pub(crate) mod roles;
mod storage;

pub use error::ComponentError;
pub use node::{ProviderNode, ReceiverNode, StorageNode};
pub use observable::{
    DEFAULT_SUBSCRIPTION_QUEUE_SIZE, ObservableStorage, SubscriberHandle, SubscriptionUpdate,
};
pub use provider::{AsyncProvider, Provider};
pub use receiver::{AsyncReceiver, Receiver};
pub use roles::{AsyncDistributor, AsyncObservable, AsyncRequester, AsyncSubscriber};
pub use storage::{AsyncStorage, Storage};

mod composition;
#[cfg(test)]
mod composition_tests;

pub use composition::{ComponentRoles, CompositeComponent};
