use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value as JsonValue, json};
use soil_core::adapters::{HostedObservableStorage, RemoteObservableStorage};
use soil_core::components::{AsyncReceiver, ComponentError, ObservableStorage, SubscriptionUpdate};
use soil_core::storage::{MemoryStorage, Query};
use soil_core::transport::BinaryTcpConnection;
use soil_core::{Path, SampleTree, Timestamp, Value};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;

struct Collector {
    updates: StdMutex<Vec<SubscriptionUpdate>>,
}

#[async_trait]
impl AsyncReceiver for Collector {
    async fn accept(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        self.updates
            .lock()
            .expect("collector lock poisoned")
            .push(SubscriptionUpdate { tree, path });
        Ok(())
    }
}

fn time(value: i64) -> Timestamp {
    Timestamp::from_unix_micros(value)
}

fn value_tree(value: i64) -> SampleTree {
    SampleTree::of_value(Value::Integer(value), Some(time(value)))
}

async fn settle() {
    tokio::time::sleep(Duration::from_millis(50)).await;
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

async fn serve(address: &str) -> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind(address).await?;
    println!("{}", listener.local_addr()?);
    let (stream, _) = listener.accept().await?;
    let storage = Arc::new(ObservableStorage::new(Arc::new(MemoryStorage::new())));
    HostedObservableStorage::new(storage, Box::new(BinaryTcpConnection::new(stream)))
        .run()
        .await?;
    Ok(())
}

async fn serve_multi(address: &str) -> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind(address).await?;
    println!("{}", listener.local_addr()?);
    let storage = Arc::new(ObservableStorage::new(Arc::new(MemoryStorage::new())));
    let mut hosted = JoinSet::new();
    for _ in 0..2 {
        let (stream, _) = listener.accept().await?;
        let storage = storage.clone();
        hosted.spawn(async move {
            HostedObservableStorage::new(storage, Box::new(BinaryTcpConnection::new(stream)))
                .run()
                .await
        });
    }
    while let Some(result) = hosted.join_next().await {
        result??;
    }
    Ok(())
}

async fn client(address: &str) -> Result<(), Box<dyn std::error::Error>> {
    let stream = TcpStream::connect(address).await?;
    let remote = RemoteObservableStorage::new(
        Box::new(BinaryTcpConnection::new(stream)),
        Duration::from_secs(2),
        Duration::from_millis(50),
    );
    let collector = Arc::new(Collector {
        updates: StdMutex::new(Vec::new()),
    });
    remote.set_receiver(Some(collector.clone()));
    settle().await;
    let included = Path::from(["a"]);
    let excluded = Path::from(["a", "x"]);
    remote.accept(value_tree(0), excluded.clone()).await?;
    settle().await;
    remote.include(included.clone(), None).await?;
    settle().await;
    remote.accept(value_tree(1), Path::from(["a", "x"])).await?;
    settle().await;
    remote
        .accept(value_tree(2), Path::from(["outside"]))
        .await?;
    settle().await;
    remote
        .accept(value_tree(3), Path::from(["a", "x", "deep"]))
        .await?;
    settle().await;
    let response = remote.read(Query::new(excluded.clone())).await?;
    remote.delete(Query::new(excluded.clone())).await?;
    settle().await;
    remote.exclude(excluded.clone(), None).await?;
    settle().await;
    remote.accept(value_tree(4), excluded).await?;
    settle().await;
    remote.delete_rules(included, None).await?;
    settle().await;
    remote.accept(value_tree(5), Path::from(["a", "y"])).await?;
    settle().await;
    let stored = remote.read(Query::new(Path::from(["a", "y"]))).await?;
    let updates = collector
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
    println!(
        "{}",
        json!({
            "updates": updates,
            "response": values(&response),
            "stored": values(&stored),
        })
    );
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut arguments = std::env::args().skip(1);
    let command = arguments.next().ok_or("missing command")?;
    let address = arguments.next().ok_or("missing address")?;
    match command.as_str() {
        "serve" => serve(&address).await,
        "serve-multi" => serve_multi(&address).await,
        "client" => client(&address).await,
        _ => Err("usage: soil-subscription-node serve|serve-multi|client <address>".into()),
    }
}
