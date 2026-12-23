use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{Map as JsonMap, Value as JsonValue, json};
use soil_core::adapters::{HostedStorage, RemoteStorage};
use soil_core::storage::{MemoryStorage, Query};
use soil_core::transport::BinaryTcpConnection;
use soil_core::{Path, Sample, SampleTree, Timestamp, Value};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::{JoinHandle, JoinSet};

const SCENARIOS: [&str; 6] = [
    "small_sequential",
    "large",
    "nested_large",
    "mixed",
    "reads_sequential",
    "reads_pipelined",
];

struct Config {
    iterations: usize,
    warmup: usize,
    small_devices: i64,
    large_samples: i64,
    scenario: String,
}

impl Config {
    fn parse() -> Result<Self, Box<dyn std::error::Error>> {
        let mut config = Self {
            iterations: 7,
            warmup: 2,
            small_devices: 100,
            large_samples: 6000,
            scenario: "all".to_owned(),
        };
        let mut arguments = std::env::args().skip(1);
        while let Some(argument) = arguments.next() {
            let value = arguments
                .next()
                .ok_or_else(|| format!("missing value for {argument}"))?;
            match argument.as_str() {
                "--iterations" => config.iterations = value.parse()?,
                "--warmup" => config.warmup = value.parse()?,
                "--small-devices" => config.small_devices = value.parse()?,
                "--large-samples" => config.large_samples = value.parse()?,
                "--scenario" => config.scenario = value,
                _ => return Err(format!("unknown argument {argument}").into()),
            }
        }
        if config.iterations == 0 {
            return Err("iterations must be greater than zero".into());
        }
        if config.small_devices <= 0 || config.large_samples <= 0 {
            return Err("workload sizes must be greater than zero".into());
        }
        if config.scenario != "all" && !SCENARIOS.contains(&config.scenario.as_str()) {
            return Err(format!("unknown scenario {}", config.scenario).into());
        }
        Ok(config)
    }

    fn enabled(&self, scenario: &str) -> bool {
        self.scenario == "all" || self.scenario == scenario
    }
}

fn large_samples(start: i64, end: i64) -> Vec<Sample> {
    (start..end)
        .map(|index| {
            Sample::new(
                Value::Integer(index),
                Some(Timestamp::from_unix_seconds(1_700_000_000.0 + index as f64).unwrap()),
            )
        })
        .collect()
}

fn device_path(index: i64) -> Path {
    let mut path = Path::from(["devices"]);
    path.push(format!("device-{index}"));
    path
}

fn nested_path() -> Path {
    Path::from(["nested"])
}

fn nested_child_path(index: i64) -> Path {
    let mut path = nested_path();
    path.push(format!("child-{index}"));
    path
}

fn nested_layout(total: i64) -> Vec<(i64, i64, i64)> {
    let children = total.min(40);
    let base = total / children;
    let remainder = total % children;
    (0..children)
        .map(|index| {
            (
                index,
                index * base + index.min(remainder),
                base + if index < remainder { 1 } else { 0 },
            )
        })
        .collect()
}

async fn connected(
    pipelined: bool,
) -> Result<(RemoteStorage, JoinHandle<()>), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
    let address = listener.local_addr()?;
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut hosted = HostedStorage::new(
            Arc::new(MemoryStorage::new()),
            Box::new(BinaryTcpConnection::new(stream)),
        );
        hosted.run().await.unwrap();
    });
    let stream = TcpStream::connect(address).await?;
    let connection = BinaryTcpConnection::new(stream);
    let remote = if pipelined {
        RemoteStorage::pipelined(
            Box::new(connection),
            Duration::from_secs(30),
            Duration::from_millis(50),
        )
    } else {
        RemoteStorage::new(
            Box::new(connection),
            Duration::from_secs(30),
            Duration::from_millis(50),
        )
    };
    Ok((remote, server))
}

async fn finish(
    remote: RemoteStorage,
    server: JoinHandle<()>,
) -> Result<(), Box<dyn std::error::Error>> {
    drop(remote);
    server.await?;
    Ok(())
}

async fn write_small(remote: &RemoteStorage, index: i64) {
    remote
        .accept(
            SampleTree::of_value(
                Value::Integer(index),
                Some(Timestamp::from_unix_seconds(1_800_000_000.0 + index as f64).unwrap()),
            ),
            device_path(index),
        )
        .await
        .unwrap();
}

async fn read_small(remote: &RemoteStorage, index: i64) {
    let result = remote.read(Query::new(device_path(index))).await.unwrap();
    assert_eq!(result.samples.len(), 1);
    assert_eq!(result.samples[0].value, Value::Integer(index));
}

async fn small_device(remote: &RemoteStorage, index: i64) {
    write_small(remote, index).await;
    read_small(remote, index).await;
}

async fn write_large_chunk(remote: &RemoteStorage, path: &Path, start: i64, end: i64) {
    remote
        .accept(
            SampleTree {
                samples: large_samples(start, end),
                children: BTreeMap::new(),
            },
            path.clone(),
        )
        .await
        .unwrap();
}

async fn write_large(remote: &RemoteStorage, path: &Path, total: i64, chunk: i64) {
    for start in (0..total).step_by(chunk as usize) {
        write_large_chunk(remote, path, start, (start + chunk).min(total)).await;
    }
}

async fn read_large(remote: &RemoteStorage, path: &Path, expected: i64) {
    let result = remote.read(Query::new(path.clone())).await.unwrap();
    assert_eq!(result.total_samples(), expected as usize);
}

async fn small_sequential(config: &Config) -> Result<(), Box<dyn std::error::Error>> {
    let (remote, server) = connected(false).await?;
    for index in 0..config.small_devices {
        small_device(&remote, index).await;
    }
    finish(remote, server).await
}

async fn large(config: &Config) -> Result<(), Box<dyn std::error::Error>> {
    let (remote, server) = connected(false).await?;
    let path = Path::from(["large"]);
    write_large(&remote, &path, config.large_samples, 128).await;
    read_large(&remote, &path, config.large_samples).await;
    finish(remote, server).await
}

async fn nested_large(config: &Config) -> Result<(), Box<dyn std::error::Error>> {
    let (remote, server) = connected(false).await?;
    let layout = nested_layout(config.large_samples);
    for (child, start, count) in &layout {
        let path = nested_child_path(*child);
        for offset in (0..*count).step_by(128) {
            let chunk_start = start + offset;
            write_large_chunk(
                &remote,
                &path,
                chunk_start,
                (chunk_start + 128).min(start + count),
            )
            .await;
        }
    }
    let result = remote.read(Query::new(nested_path())).await.unwrap();
    assert_eq!(result.total_samples(), config.large_samples as usize);
    assert_eq!(result.children.len(), layout.len());
    for (child, _, count) in layout {
        let child_tree = result.children.get(&format!("child-{child}")).unwrap();
        assert_eq!(child_tree.total_samples(), count as usize);
    }
    finish(remote, server).await
}

async fn mixed(config: &Config) -> Result<(), Box<dyn std::error::Error>> {
    let (remote, server) = connected(false).await?;
    let large_path = Path::from(["large"]);
    let mixed_small = config.small_devices.min(48);
    let mut small_index = 0;
    for start in (0..config.large_samples).step_by(256) {
        let end = (start + 256).min(config.large_samples);
        write_large_chunk(&remote, &large_path, start, end).await;
        for _ in 0..2 {
            if small_index < mixed_small {
                small_device(&remote, small_index).await;
                small_index += 1;
            }
        }
    }
    while small_index < mixed_small {
        small_device(&remote, small_index).await;
        small_index += 1;
    }
    read_large(&remote, &large_path, config.large_samples).await;
    finish(remote, server).await
}

async fn reads(config: &Config, pipelined: bool) -> Result<(), Box<dyn std::error::Error>> {
    let (remote, server) = connected(pipelined).await?;
    for index in 0..config.small_devices {
        write_small(&remote, index).await;
    }
    if pipelined {
        let mut tasks = JoinSet::new();
        for index in 0..config.small_devices {
            let remote = remote.clone();
            tasks.spawn(async move { read_small(&remote, index).await });
        }
        while let Some(result) = tasks.join_next().await {
            result?;
        }
    } else {
        for index in 0..config.small_devices {
            read_small(&remote, index).await;
        }
    }
    finish(remote, server).await
}

async fn run_scenario(config: &Config, scenario: &str) -> Result<(), Box<dyn std::error::Error>> {
    match scenario {
        "small_sequential" => small_sequential(config).await,
        "large" => large(config).await,
        "nested_large" => nested_large(config).await,
        "mixed" => mixed(config).await,
        "reads_sequential" => reads(config, false).await,
        "reads_pipelined" => reads(config, true).await,
        _ => Err(format!("unknown scenario {scenario}").into()),
    }
}

async fn measure(config: &Config, scenario: &str) -> Result<Vec<f64>, Box<dyn std::error::Error>> {
    for _ in 0..config.warmup {
        run_scenario(config, scenario).await?;
    }
    let mut durations = Vec::with_capacity(config.iterations);
    for _ in 0..config.iterations {
        let started = Instant::now();
        run_scenario(config, scenario).await?;
        durations.push(started.elapsed().as_secs_f64() * 1_000_000.0);
    }
    Ok(durations)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::parse()?;
    let mut output = JsonMap::new();
    for scenario in SCENARIOS {
        if config.enabled(scenario) {
            let durations = measure(&config, scenario).await?;
            output.insert(scenario.to_owned(), json!(durations));
        }
    }
    println!("{}", JsonValue::Object(output));
    Ok(())
}
