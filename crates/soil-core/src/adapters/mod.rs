mod hosted_observable;
mod hosted_observable_storage;
mod hosted_storage;
mod lifecycle;
mod query;
mod remote_data_connection;
mod remote_observable;
mod remote_observable_storage;
mod remote_storage;
mod storage_peer;

#[cfg(test)]
mod storage_peer_tests;

#[cfg(test)]
mod lifecycle_tests;
#[cfg(test)]
mod new_adapter_tests;
#[cfg(test)]
mod observable_tests;

pub use hosted_observable::HostedObservable;
pub use hosted_observable_storage::HostedObservableStorage;
pub use hosted_storage::HostedStorage;
pub use remote_data_connection::RemoteDataConnection;
pub use remote_observable::RemoteObservable;
pub use remote_observable_storage::RemoteObservableStorage;
pub use remote_storage::RemoteStorage;
pub use storage_peer::StoragePeer;
