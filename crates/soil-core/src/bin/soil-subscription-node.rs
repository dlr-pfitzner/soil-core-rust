use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value as JsonValue, json};
use soil_core::adapters::{HostedObservableStorage, RemoteObservableStorage};
use soil_core::components::{AsyncReceiver, ComponentError, ObservableStorage, SubscriptionUpdate};
use soil_core::messaging::{
    ReconnectingConfig, ReconnectingConnection, SplittableMessageConnection,
};
use soil_core::storage::{MemoryStorage, Query};
use soil_core::transport::{BinaryTcpConnection, TransportError};
use soil_core::{Message, MessageType, Path, SampleTree, Timestamp, Value};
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

async fn wait_until(mut condition: impl FnMut() -> bool) -> Result<(), Box<dyn std::error::Error>> {
    tokio::time::timeout(Duration::from_secs(2), async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await?;
    Ok(())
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

fn update_summary(collector: &Collector) -> JsonValue {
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
    json!(updates)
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

async fn wait_for_updates(
    collector: &Collector,
    expected: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    wait_until(|| {
        collector
            .updates
            .lock()
            .expect("collector lock poisoned")
            .len()
            >= expected
    })
    .await
}

async fn java_client(address: &str) -> Result<(), Box<dyn std::error::Error>> {
    let stream = TcpStream::connect(address).await?;
    let remote = RemoteObservableStorage::new(
        Box::new(BinaryTcpConnection::new(stream)),
        Duration::from_secs(15),
        Duration::from_millis(50),
    );
    let collector = Arc::new(Collector {
        updates: StdMutex::new(Vec::new()),
    });
    remote.set_receiver(Some(collector.clone()));
    let included = Path::from(["a"]);
    let excluded = Path::from(["a", "x"]);
    let deep = Path::from(["a", "x", "deep"]);
    let outside = Path::from(["outside"]);
    let stored_path = Path::from(["a", "y"]);
    let sentinel = Path::from(["sentinel"]);

    remote.accept(value_tree(0), excluded.clone()).await?;
    remote.read(Query::new(excluded.clone())).await?;
    remote.include(included.clone(), None).await?;
    remote.read(Query::new(excluded.clone())).await?;
    remote.accept(value_tree(1), excluded.clone()).await?;
    wait_for_updates(&collector, 1).await?;
    remote.accept(value_tree(2), outside.clone()).await?;
    remote.read(Query::new(outside)).await?;
    remote.accept(value_tree(3), deep).await?;
    wait_for_updates(&collector, 2).await?;
    let response = remote.read(Query::new(excluded.clone())).await?;
    remote.delete(Query::new(excluded.clone())).await?;
    remote.read(Query::new(excluded.clone())).await?;
    remote.exclude(excluded.clone(), None).await?;
    remote.read(Query::new(excluded.clone())).await?;
    remote.accept(value_tree(4), excluded.clone()).await?;
    remote.read(Query::new(excluded.clone())).await?;
    remote.delete_rules(included.clone(), None).await?;
    remote.read(Query::new(included)).await?;
    remote.accept(value_tree(5), stored_path.clone()).await?;
    let stored = remote.read(Query::new(stored_path)).await?;
    remote.include(sentinel.clone(), None).await?;
    remote.read(Query::new(sentinel.clone())).await?;
    remote.accept(value_tree(6), sentinel).await?;
    wait_for_updates(&collector, 3).await?;
    println!(
        "{}",
        json!({
            "updates": update_summary(&collector),
            "response": values(&response),
            "stored": values(&stored),
        })
    );
    Ok(())
}

async fn java_multi_client(address: &str) -> Result<(), Box<dyn std::error::Error>> {
    let first_stream = TcpStream::connect(address).await?;
    let second_stream = TcpStream::connect(address).await?;
    let first = RemoteObservableStorage::new(
        Box::new(BinaryTcpConnection::new(first_stream)),
        Duration::from_secs(15),
        Duration::from_millis(50),
    );
    let second = RemoteObservableStorage::new(
        Box::new(BinaryTcpConnection::new(second_stream)),
        Duration::from_secs(15),
        Duration::from_millis(50),
    );
    let first_collector = Arc::new(Collector {
        updates: StdMutex::new(Vec::new()),
    });
    let second_collector = Arc::new(Collector {
        updates: StdMutex::new(Vec::new()),
    });
    first.set_receiver(Some(first_collector.clone()));
    second.set_receiver(Some(second_collector.clone()));
    let x = Path::from(["x"]);
    let y = Path::from(["y"]);
    let z = Path::from(["z"]);

    first.include(x.clone(), None).await?;
    first.read(Query::new(x.clone())).await?;
    second.include(y.clone(), None).await?;
    second.read(Query::new(y.clone())).await?;
    first.accept(value_tree(1), x.clone()).await?;
    wait_for_updates(&first_collector, 1).await?;
    second.accept(value_tree(2), y.clone()).await?;
    wait_for_updates(&second_collector, 1).await?;
    first.delete_rules(x.clone(), None).await?;
    first.read(Query::new(x.clone())).await?;
    second.include(x.clone(), None).await?;
    second.read(Query::new(x.clone())).await?;
    second.accept(value_tree(3), x).await?;
    wait_for_updates(&second_collector, 2).await?;
    first.include(z.clone(), None).await?;
    first.read(Query::new(z.clone())).await?;
    first.accept(value_tree(4), z).await?;
    wait_for_updates(&first_collector, 2).await?;
    println!(
        "{}",
        json!({
            "first": update_summary(&first_collector),
            "second": update_summary(&second_collector),
        })
    );
    Ok(())
}

async fn reconnect_client(address: &str) -> Result<(), Box<dyn std::error::Error>> {
    let factory_address = address.to_owned();
    let connection = ReconnectingConnection::new(
        move || {
            let address = factory_address.clone();
            async move {
                let stream = TcpStream::connect(address.as_str()).await?;
                let stream = BinaryTcpConnection::try_new(stream)?;
                Ok::<Box<dyn SplittableMessageConnection>, TransportError>(Box::new(stream))
            }
        },
        ReconnectingConfig {
            retry_interval: Duration::from_millis(50),
            max_retry_interval: Duration::from_millis(200),
            ..ReconnectingConfig::default()
        },
    )?;
    let remote = RemoteObservableStorage::new(
        Box::new(connection.clone()),
        Duration::from_secs(5),
        Duration::from_millis(50),
    );
    let collector = Arc::new(Collector {
        updates: StdMutex::new(Vec::new()),
    });
    remote.set_receiver(Some(collector.clone()));
    connection.start();
    let included = Path::from(["a"]);
    let excluded = Path::from(["a", "x"]);

    remote.include(included.clone(), None).await?;
    remote.accept(value_tree(1), excluded.clone()).await?;
    wait_until(|| {
        !collector
            .updates
            .lock()
            .expect("collector lock poisoned")
            .is_empty()
    })
    .await?;
    remote.read(Query::new(excluded.clone())).await?;

    let callback_connection = connection.clone();
    let callback_path = included.clone();
    let callback_calls = Arc::new(AtomicUsize::new(0));
    let on_open_calls = callback_calls.clone();
    connection.on_open(move || {
        let connection = callback_connection.clone();
        let path = callback_path.clone();
        let calls = on_open_calls.clone();
        async move {
            connection
                .send(Message::new(MessageType::SubscriptionInclusion, path))
                .await?;
            calls.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    });
    println!("{}", json!({"updates": update_summary(&collector)}));

    let command = tokio::task::spawn_blocking(|| {
        let mut command = String::new();
        std::io::stdin().read_line(&mut command)?;
        Ok::<String, std::io::Error>(command)
    })
    .await??;
    if command.trim() != "next" {
        return Err("expected next command".into());
    }
    wait_until(|| callback_calls.load(Ordering::SeqCst) >= 1).await?;

    remote.accept(value_tree(2), excluded.clone()).await?;
    wait_until(|| {
        collector
            .updates
            .lock()
            .expect("collector lock poisoned")
            .len()
            >= 2
    })
    .await?;
    let stored = remote.read(Query::new(excluded)).await?;
    println!(
        "{}",
        json!({
            "updates": update_summary(&collector),
            "stored": values(&stored),
        })
    );
    connection.stop();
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
        "java-client" => java_client(&address).await,
        "java-multi-client" => java_multi_client(&address).await,
        "reconnect-client" => reconnect_client(&address).await,
        _ => Err(
            "usage: soil-subscription-node serve|serve-multi|client|java-client|java-multi-client|reconnect-client <address>"
                .into(),
        ),
    }
}
