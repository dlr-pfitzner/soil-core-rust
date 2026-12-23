use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Map as JsonMap, Value as JsonValue, json};
use soil_core::component::HostedStorage;
use soil_core::component::RemoteStorage;
use soil_core::storage::{MemoryStorage, Query};
use soil_core::transport::BinaryTcpConnection;
use soil_core::{Path, Sample, SampleTree, Timestamp, Value};
use tokio::net::{TcpListener, TcpStream};

fn time(seconds: f64) -> Timestamp {
    Timestamp::from_unix_seconds(seconds).unwrap()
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

async fn serve(address: &str) -> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind(address).await?;
    println!("{}", listener.local_addr()?);
    let (stream, _) = listener.accept().await?;
    let storage = Arc::new(MemoryStorage::new());
    let mut hosted = HostedStorage::new(storage, Box::new(BinaryTcpConnection::new(stream)));
    hosted.run().await?;
    Ok(())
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
    let result = remote.read(Query::new(path.clone())).await?;
    println!("{}", tree_json(&result));
    remote.delete(Query::new(path.clone())).await?;
    let result = remote.read(Query::new(path)).await?;
    println!("{}", result.total_samples());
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
        _ => Err("usage: soil-storage-node serve|client <address>".into()),
    }
}
