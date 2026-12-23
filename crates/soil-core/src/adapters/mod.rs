mod hosted_observable_storage;
mod hosted_storage;
mod query;
mod remote_observable_storage;
mod remote_storage;
mod storage_peer;

#[cfg(test)]
mod storage_peer_tests;

#[cfg(test)]
mod observable_tests;

pub use hosted_observable_storage::HostedObservableStorage;
pub use hosted_storage::HostedStorage;
pub use remote_observable_storage::RemoteObservableStorage;
pub use remote_storage::RemoteStorage;
pub use storage_peer::StoragePeer;
