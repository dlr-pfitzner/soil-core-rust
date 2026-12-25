use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Map as JsonMap, Value as JsonValue, json};
use soil_core::adapters::{HostedStorage, RemoteStorage};
use soil_core::components::AsyncStorage;
use soil_core::encoding::JsonEncoding;
use soil_core::messaging::{
    ReconnectingConfig, ReconnectingConnection, SplittableMessageConnection,
};
use soil_core::storage::{FileStorage, MemoryStorage, Query};
use soil_core::transport::{
    BinaryTcpConnection, TransportError, UdpSocket, WebSocketClient, WebSocketServer,
};
use soil_core::{Path, Sample, SampleTree, Timestamp, Value};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;

const LARGE_SAMPLES: i64 = 6000;
const LARGE_CHUNK: i64 = 128;

fn time(seconds: f64) -> Timestamp {
    Timestamp::from_unix_seconds(seconds).unwrap()
}

fn large_samples(start: i64, end: i64) -> Vec<Sample> {
    (start..end)
        .map(|index| {
            Sample::new(
                Value::Integer(index),
                Some(time(1_700_000_000.0 + index as f64)),
            )
        })
        .collect()
}

fn scenario_tree() -> SampleTree {
    let mut root = SampleTree::new(
        vec![
            Sample::new(Value::Integer(10), Some(time(1.0))),
            Sample::new(Value::Integer(20), Some(time(2.0))),
        ],
        BTreeMap::new(),
    );
    root.children.insert(
        "child".to_owned(),
        SampleTree::of_value(Value::Integer(30), Some(time(3.0))),
    );
    root
}

fn value_json(value: &Value) -> JsonValue {
    match value {
        Value::Null => JsonValue::Null,
        Value::Integer(value) => json!(value),
        Value::Double(value) => json!(value),
        Value::String(value) => json!(value),
        _ => JsonValue::Null,
    }
}

fn tree_json(tree: &SampleTree) -> JsonValue {
    let samples = tree
        .samples
        .iter()
        .map(|sample| {
            json!({
                "value": value_json(&sample.value),
                "time": sample.timestamp.map(Timestamp::as_unix_seconds),
            })
        })
        .collect::<Vec<_>>();
    let mut children = JsonMap::new();
    for (name, child) in &tree.children {
        children.insert(name.clone(), tree_json(child));
    }
    json!({"samples": samples, "children": children})
}

fn large_summary(tree: &SampleTree) -> JsonValue {
    let values = tree
        .samples
        .iter()
        .map(|sample| value_json(&sample.value))
        .collect::<Vec<_>>();
    json!({"count": tree.total_samples(), "values": values})
}

async fn serve(address: &str) -> Result<(), Box<dyn std::error::Error>> {
    serve_with_storage(address, Arc::new(MemoryStorage::new())).await
}

async fn serve_persistent(
    address: &str,
    directory: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    serve_with_storage(address, Arc::new(FileStorage::new(directory))).await
}

async fn serve_with_storage(
    address: &str,
    storage: Arc<dyn AsyncStorage>,
) -> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind(address).await?;
    println!("{}", listener.local_addr()?);
    let (stream, _) = listener.accept().await?;
    let mut hosted = HostedStorage::new(storage, Box::new(BinaryTcpConnection::new(stream)));
    hosted.run().await?;
    Ok(())
}

async fn udp_serve(address: &str) -> Result<(), Box<dyn std::error::Error>> {
    let socket = UdpSocket::bind(address).await?;
    println!("{}", socket.local_addr()?);
    let connection = socket.accept().await?;
    let mut hosted = HostedStorage::new(
        Arc::new(MemoryStorage::new()),
        Box::new(connection.binary()),
    );
    hosted.run().await?;
    socket.close().await;
    Ok(())
}

async fn websocket_serve(address: &str) -> Result<(), Box<dyn std::error::Error>> {
    let mut server = WebSocketServer::bind(address).await?;
    println!("{}", server.local_addr()?);
    let connection = server.accept().await?;
    let mut hosted = HostedStorage::new(
        Arc::new(MemoryStorage::new()),
        Box::new(connection.with_encoding(JsonEncoding::new())),
    );
    hosted.run().await?;
    server.close();
    Ok(())
}

async fn read_until(
    remote: &RemoteStorage,
    path: &Path,
    expected: usize,
) -> Result<SampleTree, Box<dyn std::error::Error>> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let result = remote.read(Query::new(path.clone())).await?;
        let count = result.total_samples();
        if count == expected {
            return Ok(result);
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!("timed out waiting for {expected} samples, got {count}").into());
        }
        tokio::task::yield_now().await;
    }
}

async fn client(address: &str) -> Result<(), Box<dyn std::error::Error>> {
    let stream = TcpStream::connect(address).await?;
    let remote = RemoteStorage::new(
        Box::new(BinaryTcpConnection::new(stream)),
        Duration::from_secs(2),
        Duration::from_millis(50),
    );
    let path = Path::from(["interop"]);
    remote.accept(scenario_tree(), path.clone()).await?;
    let result = read_until(&remote, &path, 3).await?;
    println!("{}", tree_json(&result));
    remote.delete(Query::new(path.clone())).await?;
    let result = read_until(&remote, &path, 0).await?;
    println!("{}", result.total_samples());
    Ok(())
}

async fn udp_client(address: &str) -> Result<(), Box<dyn std::error::Error>> {
    let remote_address = address.parse()?;
    let socket = UdpSocket::bind("127.0.0.1:0").await?;
    let connection = socket.connect(remote_address)?.binary();
    let remote = RemoteStorage::new(
        Box::new(connection),
        Duration::from_secs(2),
        Duration::from_millis(50),
    );
    let path = Path::from(["interop"]);
    remote.accept(scenario_tree(), path.clone()).await?;
    let result = read_until(&remote, &path, 3).await?;
    println!("{}", tree_json(&result));
    remote.delete(Query::new(path.clone())).await?;
    let result = read_until(&remote, &path, 0).await?;
    println!("{}", result.total_samples());
    drop(remote);
    socket.close().await;
    Ok(())
}

async fn websocket_client(address: &str) -> Result<(), Box<dyn std::error::Error>> {
    let connection = WebSocketClient::new()
        .connect(address)
        .await?
        .with_encoding(JsonEncoding::new());
    let remote = RemoteStorage::new(
        Box::new(connection),
        Duration::from_secs(2),
        Duration::from_millis(50),
    );
    let path = Path::from(["interop"]);
    remote.accept(scenario_tree(), path.clone()).await?;
    let result = read_until(&remote, &path, 3).await?;
    println!("{}", tree_json(&result));
    remote.delete(Query::new(path.clone())).await?;
    let result = read_until(&remote, &path, 0).await?;
    println!("{}", result.total_samples());
    drop(remote);
    Ok(())
}

async fn write_large(
    remote: &RemoteStorage,
    path: &Path,
) -> Result<(), Box<dyn std::error::Error>> {
    for start in (0..LARGE_SAMPLES).step_by(LARGE_CHUNK as usize) {
        let end = (start + LARGE_CHUNK).min(LARGE_SAMPLES);
        let tree = SampleTree {
            samples: large_samples(start, end),
            children: BTreeMap::new(),
        };
        remote.accept(tree, path.clone()).await?;
    }
    Ok(())
}

async fn large_client(address: &str) -> Result<(), Box<dyn std::error::Error>> {
    let stream = TcpStream::connect(address).await?;
    let remote = RemoteStorage::new(
        Box::new(BinaryTcpConnection::new(stream)),
        Duration::from_secs(30),
        Duration::from_millis(50),
    );
    let path = Path::from(["interop-large"]);
    write_large(&remote, &path).await?;
    let result = read_until(&remote, &path, LARGE_SAMPLES as usize).await?;
    println!("{}", large_summary(&result));
    remote.delete(Query::new(path.clone())).await?;
    let result = read_until(&remote, &path, 0).await?;
    println!("{}", result.total_samples());
    Ok(())
}

async fn pipeline_client(address: &str) -> Result<(), Box<dyn std::error::Error>> {
    let stream = TcpStream::connect(address).await?;
    let remote = RemoteStorage::pipelined(
        Box::new(BinaryTcpConnection::new(stream)),
        Duration::from_secs(5),
        Duration::from_millis(50),
    );
    let large_path = Path::from(["pipeline-large"]);
    write_large(&remote, &large_path).await?;
    let mut small_paths = Vec::new();
    for index in 0..32 {
        let path = Path::new([format!("pipeline-{index}")]);
        remote
            .accept(
                SampleTree::of_value(
                    Value::Integer(index),
                    Some(time(1_800_000_000.0 + index as f64)),
                ),
                path.clone(),
            )
            .await?;
        small_paths.push((index, path));
    }

    let large_remote = remote.clone();
    let large_query = large_path.clone();
    let large_task = tokio::spawn(async move { large_remote.read(Query::new(large_query)).await });
    let mut small_tasks = JoinSet::new();
    for (index, path) in small_paths {
        let remote = remote.clone();
        small_tasks.spawn(async move { (index, remote.read(Query::new(path)).await) });
    }
    let large = large_task.await??;
    let mut small = Vec::new();
    while let Some(result) = small_tasks.join_next().await {
        let (index, tree) = result?;
        let tree = tree?;
        let value = match &tree.samples[0].value {
            Value::Integer(value) => *value,
            _ => return Err("unexpected small value".into()),
        };
        small.push((index, value));
    }
    small.sort_by_key(|(index, _)| *index);
    let values = small
        .into_iter()
        .map(|(_, value)| value)
        .collect::<Vec<_>>();
    println!(
        "{}",
        json!({"large": large.total_samples(), "small": values})
    );
    Ok(())
}

async fn reconnect_client(
    address: &str,
    pipelined: bool,
) -> Result<(), Box<dyn std::error::Error>> {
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
    let remote = if pipelined {
        RemoteStorage::pipelined(
            Box::new(connection.clone()),
            Duration::from_secs(5),
            Duration::from_millis(50),
        )
    } else {
        RemoteStorage::new(
            Box::new(connection.clone()),
            Duration::from_secs(5),
            Duration::from_millis(50),
        )
    };
    connection.start();
    let path = Path::from(["reconnect"]);

    remote
        .accept(
            SampleTree::of_value(Value::Integer(1), Some(time(1.0))),
            path.clone(),
        )
        .await?;
    let first = remote.read(Query::new(path.clone())).await?;
    println!("{}", large_summary(&first));

    let command = tokio::task::spawn_blocking(|| {
        let mut command = String::new();
        std::io::stdin().read_line(&mut command)?;
        Ok::<String, std::io::Error>(command)
    })
    .await??;
    if command.trim() != "next" {
        return Err("expected next command".into());
    }

    remote
        .accept(
            SampleTree::of_value(Value::Integer(2), Some(time(2.0))),
            path.clone(),
        )
        .await?;
    let second = remote.read(Query::new(path)).await?;
    println!("{}", large_summary(&second));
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
        "udp-serve" => udp_serve(&address).await,
        "udp-client" => udp_client(&address).await,
        "websocket-serve" => websocket_serve(&address).await,
        "websocket-client" => websocket_client(&address).await,
        "serve-persistent" => {
            let directory = arguments.next().ok_or("missing directory")?;
            serve_persistent(&address, &directory).await
        }
        "client" => client(&address).await,
        "large-client" => large_client(&address).await,
        "pipeline-client" => pipeline_client(&address).await,
        "reconnect-client" => reconnect_client(&address, false).await,
        "reconnect-pipeline-client" => reconnect_client(&address, true).await,
        _ => Err(
            "usage: soil-storage-node serve|udp-serve|websocket-serve|serve-persistent|client|udp-client|websocket-client|large-client|pipeline-client|reconnect-client|reconnect-pipeline-client <address> [directory]"
                .into(),
        ),
    }
}
