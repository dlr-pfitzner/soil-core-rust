use std::sync::{Arc, Mutex as StdMutex, Weak};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value as JsonValue, json};
use soil_core::adapters::StoragePeer;
use soil_core::components::{
    AsyncDistributor, AsyncObservable, AsyncProvider, AsyncReceiver, AsyncRequester,
    AsyncSubscriber, ComponentError, ComponentRoles, CompositeComponent, ObservableStorage,
    SubscriptionUpdate,
};
use soil_core::storage::{MemoryStorage, Query};
use soil_core::transport::BinaryTcpConnection;
use soil_core::{Path, SampleTree, Timestamp, Value};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;

struct Device {
    self_weak: Weak<Device>,
    observable: StdMutex<Option<Arc<dyn AsyncObservable>>>,
    provider: StdMutex<Option<Arc<dyn AsyncProvider>>>,
    receiver: StdMutex<Option<Arc<dyn AsyncReceiver>>>,
}

impl Device {
    fn new() -> Arc<Self> {
        Arc::new_cyclic(|weak| Self {
            self_weak: weak.clone(),
            observable: StdMutex::new(None),
            provider: StdMutex::new(None),
            receiver: StdMutex::new(None),
        })
    }

    fn observable(&self) -> Option<Arc<dyn AsyncObservable>> {
        self.observable
            .lock()
            .expect("device observable lock poisoned")
            .clone()
    }

    fn provider(&self) -> Option<Arc<dyn AsyncProvider>> {
        self.provider
            .lock()
            .expect("device provider lock poisoned")
            .clone()
    }

    fn receiver(&self) -> Option<Arc<dyn AsyncReceiver>> {
        self.receiver
            .lock()
            .expect("device receiver lock poisoned")
            .clone()
    }

    async fn send(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        let Some(receiver) = self.receiver() else {
            return Ok(());
        };
        receiver.accept(tree, path).await
    }
}

#[async_trait]
impl AsyncReceiver for Device {
    async fn accept(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        if path.len() != 1 {
            return Ok(());
        }
        match path[0].as_str() {
            "start" => {
                let observable = self.observable().ok_or_else(|| {
                    ComponentError::Composition("device observable is missing".to_owned())
                })?;
                observable.include(Path::from(["temp"]), None).await?;
                self.send(value_tree(0), Path::from(["ready"])).await
            }
            "cmd" => self.send(value_tree(1), Path::from(["resp"])).await,
            "ask" => {
                let provider = self.provider().ok_or_else(|| {
                    ComponentError::Composition("device provider is missing".to_owned())
                })?;
                let result = provider.read(Query::new(Path::from(["x"]))).await?;
                self.send(result, Path::from(["askResp"])).await
            }
            "temp" => {
                let sample = tree.samples.first().ok_or_else(|| {
                    ComponentError::Composition("temperature sample is missing".to_owned())
                })?;
                self.send(
                    SampleTree::of_value(sample.value.clone(), sample.timestamp),
                    Path::from(["seen"]),
                )
                .await
            }
            _ => Ok(()),
        }
    }
}

#[async_trait]
impl AsyncDistributor for Device {
    fn set_receiver(&self, receiver: Option<Arc<dyn AsyncReceiver>>) -> Result<(), ComponentError> {
        *self.receiver.lock().expect("device receiver lock poisoned") = receiver;
        Ok(())
    }

    fn receiver(&self) -> Option<Arc<dyn AsyncReceiver>> {
        Device::receiver(self)
    }

    async fn distribute(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        self.send(tree, path).await
    }
}

impl AsyncRequester for Device {
    fn set_provider(&self, provider: Option<Arc<dyn AsyncProvider>>) -> Result<(), ComponentError> {
        *self.provider.lock().expect("device provider lock poisoned") = provider;
        Ok(())
    }

    fn provider(&self) -> Option<Arc<dyn AsyncProvider>> {
        Device::provider(self)
    }
}

impl AsyncSubscriber for Device {
    fn set_observable(
        &self,
        observable: Option<Arc<dyn AsyncObservable>>,
    ) -> Result<(), ComponentError> {
        *self
            .observable
            .lock()
            .expect("device observable lock poisoned") = observable.clone();
        if let Some(observable) = observable {
            let device = self.self_weak.upgrade().expect("device is dropped");
            observable.set_receiver(Some(device))?;
        }
        Ok(())
    }

    fn observable(&self) -> Option<Arc<dyn AsyncObservable>> {
        Device::observable(self)
    }
}

struct Collector {
    updates: StdMutex<Vec<SubscriptionUpdate>>,
    notify: Notify,
}

impl Collector {
    fn new() -> Self {
        Self {
            updates: StdMutex::new(Vec::new()),
            notify: Notify::new(),
        }
    }

    async fn wait_for(
        &self,
        path: &Path,
    ) -> Result<SubscriptionUpdate, Box<dyn std::error::Error>> {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let notified = self.notify.notified();
                let update = self
                    .updates
                    .lock()
                    .expect("collector lock poisoned")
                    .iter()
                    .find(|update| update.path == *path)
                    .cloned();
                if let Some(update) = update {
                    return update;
                }
                notified.await;
            }
        })
        .await
        .map_err(Into::into)
    }

    fn count(&self, path: &Path) -> usize {
        self.updates
            .lock()
            .expect("collector lock poisoned")
            .iter()
            .filter(|update| update.path == *path)
            .count()
    }

    fn summary(&self) -> JsonValue {
        let updates = self
            .updates
            .lock()
            .expect("collector lock poisoned")
            .iter()
            .map(|update| {
                json!({
                    "path": update.path.iter().collect::<Vec<_>>(),
                    "values": values(&update.tree),
                })
            })
            .collect::<Vec<_>>();
        json!(updates)
    }
}

#[async_trait]
impl AsyncReceiver for Collector {
    async fn accept(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        self.updates
            .lock()
            .expect("collector lock poisoned")
            .push(SubscriptionUpdate { tree, path });
        self.notify.notify_one();
        Ok(())
    }
}

fn time(value: i64) -> Timestamp {
    Timestamp::from_unix_micros(value)
}

fn value_tree(value: i64) -> SampleTree {
    SampleTree::of_value(Value::Integer(value), Some(time(value)))
}

fn values(tree: &SampleTree) -> Vec<JsonValue> {
    tree.samples
        .iter()
        .map(|sample| match &sample.value {
            Value::Integer(value) => json!(value),
            _ => JsonValue::Null,
        })
        .collect()
}

fn storage_roles(storage: &Arc<ObservableStorage>) -> ComponentRoles {
    ComponentRoles {
        storage: Some(storage.clone()),
        observable: Some(storage.clone()),
        ..ComponentRoles::new()
    }
}

fn composite_roles(composite: &Arc<CompositeComponent>) -> ComponentRoles {
    ComponentRoles {
        receiver: Some(composite.clone()),
        provider: Some(composite.clone()),
        storage: Some(composite.clone()),
        observable: Some(composite.clone()),
        ..ComponentRoles::new()
    }
}

fn device_roles(device: &Arc<Device>) -> ComponentRoles {
    ComponentRoles {
        receiver: Some(device.clone()),
        distributor: Some(device.clone()),
        requester: Some(device.clone()),
        subscriber: Some(device.clone()),
        ..ComponentRoles::new()
    }
}

fn memory() -> Arc<ObservableStorage> {
    Arc::new(ObservableStorage::new(Arc::new(MemoryStorage::new())))
}

fn device_peer(
    connection: Box<dyn soil_core::messaging::SplittableMessageConnection>,
) -> Result<StoragePeer, Box<dyn std::error::Error>> {
    let composite = Arc::new(CompositeComponent::new());
    let device = Device::new();
    let storage = memory();
    composite.mount(
        Path::from(["root", "storage"]),
        storage_roles(&storage),
        true,
    )?;
    composite.mount(Path::from(["root", "device"]), device_roles(&device), false)?;
    let peer = StoragePeer::new(
        composite_roles(&composite),
        connection,
        Duration::from_secs(5),
        Duration::from_millis(50),
    )?;
    let remote = Arc::new(peer.remote());
    composite.set_provider(Some(remote.clone()))?;
    composite.set_observable(Some(remote))?;
    Ok(peer)
}

async fn serve(address: &str) -> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind(address).await?;
    println!("{}", listener.local_addr()?);
    let (stream, _) = listener.accept().await?;
    let peer = device_peer(Box::new(BinaryTcpConnection::new(stream)))?;
    peer.run().await?;
    Ok(())
}

async fn run_controller(
    local: &Arc<ObservableStorage>,
    remote: &soil_core::adapters::RemoteObservableStorage,
    collector: &Arc<Collector>,
) -> Result<JsonValue, Box<dyn std::error::Error>> {
    for path in [
        Path::from(["root", "device", "ready"]),
        Path::from(["root", "device", "resp"]),
        Path::from(["root", "device", "askResp"]),
        Path::from(["root", "device", "seen"]),
        Path::from(["root", "storage"]),
    ] {
        remote.include(path, None).await?;
    }
    remote.read(Query::new(Path::empty())).await?;
    local
        .accept(value_tree(7), Path::from(["root", "device", "x"]))
        .await?;

    remote
        .accept(value_tree(0), Path::from(["root", "device", "start"]))
        .await?;
    let ready = collector
        .wait_for(&Path::from(["root", "device", "ready"]))
        .await?;
    assert_eq!(values(&ready.tree), vec![json!(0)]);

    remote
        .accept(value_tree(0), Path::from(["root", "device", "cmd"]))
        .await?;
    let response = collector
        .wait_for(&Path::from(["root", "device", "resp"]))
        .await?;
    assert_eq!(values(&response.tree), vec![json!(1)]);

    remote
        .accept(value_tree(0), Path::from(["root", "device", "ask"]))
        .await?;
    let asked = collector
        .wait_for(&Path::from(["root", "device", "askResp"]))
        .await?;
    assert_eq!(values(&asked.tree), vec![json!(7)]);

    local
        .accept(value_tree(9), Path::from(["root", "device", "temp"]))
        .await?;
    let seen_path = Path::from(["root", "device", "seen"]);
    let seen = collector.wait_for(&seen_path).await?;
    assert_eq!(values(&seen.tree), vec![json!(9)]);

    let storage_path = Path::from(["root", "storage", "x"]);
    remote.accept(value_tree(2), storage_path.clone()).await?;
    let stored_update = collector.wait_for(&storage_path).await?;
    assert_eq!(values(&stored_update.tree), vec![json!(2)]);
    let stored = remote.read(Query::new(storage_path.clone())).await?;
    remote.delete(Query::new(storage_path.clone())).await?;
    let deleted = remote.read(Query::new(storage_path)).await?;
    let seen_count = collector.count(&seen_path);
    assert_eq!(seen_count, 1);
    Ok(json!({
        "updates": collector.summary(),
        "stored": values(&stored),
        "deleted": values(&deleted),
        "seenCount": seen_count,
    }))
}

async fn client(address: &str) -> Result<(), Box<dyn std::error::Error>> {
    let stream = TcpStream::connect(address).await?;
    let local = memory();
    let peer = StoragePeer::new(
        storage_roles(&local),
        Box::new(BinaryTcpConnection::new(stream)),
        Duration::from_secs(5),
        Duration::from_millis(50),
    )?;
    let remote = peer.remote();
    let collector = Arc::new(Collector::new());
    remote.set_receiver(Some(collector.clone()));
    let result = run_controller(&local, &remote, &collector).await?;
    println!("{result}");
    peer.shutdown().await?;
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut arguments = std::env::args().skip(1);
    let command = arguments.next().ok_or("missing command")?;
    let address = arguments.next().ok_or("missing address")?;
    match command.as_str() {
        "serve" => serve(&address).await,
        "client" => client(&address).await,
        _ => Err("usage: soil-composition-node serve|client <address>".into()),
    }
}
