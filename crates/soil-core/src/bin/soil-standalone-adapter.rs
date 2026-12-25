use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use soil_core::adapters::{HostedObservable, RemoteDataConnection, RemoteObservable};
use soil_core::components::{
    AsyncObservable, AsyncReceiver, ComponentError, ObservableStorage, SubscriptionUpdate,
};
use soil_core::encoding::JsonEncoding;
use soil_core::framing::SyncByteLengthFraming;
use soil_core::storage::MemoryStorage;
use soil_core::transport::{DecodedConnection, DecodedStream, TcpSocketConnection};
use soil_core::{Message, Path, SampleTree, Timestamp, Value};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;

type JsonConnection = DecodedConnection<DecodedStream<TcpSocketConnection>, JsonEncoding>;
type UpdateSender = mpsc::Sender<SubscriptionUpdate>;

struct Collector {
    sender: UpdateSender,
}

#[async_trait]
impl AsyncReceiver for Collector {
    async fn accept(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        self.sender
            .send(SubscriptionUpdate { tree, path })
            .await
            .map_err(|_| ComponentError::Closed)
    }
}

fn connection(stream: TcpStream) -> JsonConnection {
    TcpSocketConnection::new(stream)
        .apply(SyncByteLengthFraming::default())
        .apply(JsonEncoding)
}

fn value_tree(value: i64) -> SampleTree {
    SampleTree::of_value(
        Value::Integer(value),
        Some(Timestamp::from_unix_micros(value)),
    )
}

fn collector() -> (Arc<Collector>, mpsc::Receiver<SubscriptionUpdate>) {
    let (sender, receiver) = mpsc::channel(16);
    (Arc::new(Collector { sender }), receiver)
}

async fn wait_until(mut condition: impl FnMut() -> bool) -> Result<(), Box<dyn std::error::Error>> {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !condition() {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    Ok(())
}

fn integer_update(update: &SubscriptionUpdate, path: &[&str], value: i64) -> bool {
    update.path == path.iter().copied().collect::<Path>()
        && update.tree.samples.len() == 1
        && update.tree.samples[0].value == Value::Integer(value)
}

async fn publish_observable(
    storage: Arc<ObservableStorage>,
) -> Result<(), Box<dyn std::error::Error>> {
    let included = Path::from(["a", "b"]);
    wait_until(|| storage.is_subscribed(&included)).await?;
    storage
        .accept(value_tree(1), Path::from(["outside"]))
        .await?;
    storage.accept(value_tree(42), included.clone()).await?;
    storage
        .accept(value_tree(99), Path::from(["outside"]))
        .await?;
    storage.accept(value_tree(44), included).await?;
    Ok(())
}

async fn observable_server(address: &str) -> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind(address).await?;
    println!("{}", listener.local_addr()?);
    let (stream, _) = listener.accept().await?;
    let storage = Arc::new(ObservableStorage::new(Arc::new(MemoryStorage::new())));
    let observable: Arc<dyn AsyncObservable> = storage.clone();
    let hosted = HostedObservable::new(observable, Box::new(connection(stream)))?;
    let publisher = publish_observable(storage);
    let (received, published) = tokio::join!(hosted.run(), publisher);
    received?;
    published?;
    hosted.close().await?;
    Ok(())
}

async fn observable_client(address: &str) -> Result<(), Box<dyn std::error::Error>> {
    let stream = TcpStream::connect(address).await?;
    let remote = RemoteObservable::new(Box::new(connection(stream)));
    let (collector, mut updates) = collector();
    remote.set_receiver(Some(collector));
    remote.include(Path::from(["a"]), None).await?;
    for expected in [42, 44] {
        let update = tokio::time::timeout(Duration::from_secs(5), updates.recv())
            .await?
            .ok_or("observable update channel closed")?;
        if !integer_update(&update, &["a", "b"], expected) {
            return Err(format!("unexpected observable update: {update:?}").into());
        }
    }
    remote.close().await?;
    Ok(())
}

fn batch_messages() -> [Message; 2] {
    [
        Message::tree_with_response(Path::from(["batch"]), value_tree(10), Some(42), Some(2)),
        Message::tree_with_response(
            Path::from(["batch", "child"]),
            value_tree(11),
            Some(42),
            Some(2),
        ),
    ]
}

fn valid_batch(update: &SubscriptionUpdate) -> bool {
    if update.path != Path::from(["batch"]) || update.tree.total_samples() != 2 {
        return false;
    }
    let Some(child) = update.tree.children.get("child") else {
        return false;
    };
    update.tree.samples.len() == 1
        && update.tree.samples[0].value == Value::Integer(10)
        && child.samples.len() == 1
        && child.samples[0].value == Value::Integer(11)
}

async fn run_data(
    connection: JsonConnection,
    role: &str,
    own_value: i64,
    other_role: &str,
    other_value: i64,
) -> Result<(), Box<dyn std::error::Error>> {
    let (collector, mut updates) = collector();
    let remote = RemoteDataConnection::with_receiver(
        Box::new(connection),
        Some(collector),
        Duration::from_secs(1),
    );
    remote
        .send(Message::data(
            Path::from(["hello", role]),
            value_tree(own_value),
        ))
        .await?;
    let other_hello = Path::from(["hello", other_role]);
    loop {
        let update = tokio::time::timeout(Duration::from_secs(5), updates.recv())
            .await?
            .ok_or("data update channel closed")?;
        if update.path == other_hello {
            if !integer_update(&update, &["hello", other_role], other_value) {
                return Err(format!("unexpected ready update: {update:?}").into());
            }
            for message in batch_messages() {
                remote.send(message).await?;
            }
        } else if update.path == Path::from(["batch"]) {
            if !valid_batch(&update) {
                return Err(format!("unexpected batch update: {update:?}").into());
            }
            remote.close().await?;
            return Ok(());
        } else {
            return Err(format!("unexpected data update: {update:?}").into());
        }
    }
}

async fn data_server(address: &str) -> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind(address).await?;
    println!("{}", listener.local_addr()?);
    let (stream, _) = listener.accept().await?;
    run_data(connection(stream), "rust", 1, "python", 2).await
}

async fn data_client(address: &str) -> Result<(), Box<dyn std::error::Error>> {
    let stream = TcpStream::connect(address).await?;
    run_data(connection(stream), "rust", 1, "python", 2).await
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut arguments = std::env::args().skip(1);
    let mode = arguments.next().ok_or("missing mode")?;
    let address = arguments.next().ok_or("missing address")?;
    if arguments.next().is_some() {
        return Err("usage: soil-standalone-adapter <mode> <address>".into());
    }
    match mode.as_str() {
        "observable-server" => observable_server(&address).await,
        "observable-client" => observable_client(&address).await,
        "data-server" => data_server(&address).await,
        "data-client" => data_client(&address).await,
        _ => Err("unknown mode".into()),
    }
}
