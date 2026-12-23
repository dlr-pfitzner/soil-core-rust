use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use criterion::{Criterion, black_box, criterion_group, criterion_main};
use soil_core::adapters::{HostedStorage, RemoteStorage};
use soil_core::storage::{MemoryStorage, Query};
use soil_core::transport::BinaryTcpConnection;
use soil_core::{Path, Sample, SampleTree, Timestamp, Value};
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::Runtime;
use tokio::task::{JoinHandle, JoinSet};

const LARGE_SAMPLES: i64 = 6000;
const WRITE_CHUNK: i64 = 128;

fn samples(start: i64, end: i64) -> Vec<Sample> {
    (start..end)
        .map(|index| {
            Sample::new(
                Value::Integer(index),
                Some(Timestamp::from_unix_micros(1_700_000_000_000_000 + index)),
            )
        })
        .collect()
}

async fn connected_remote() -> (RemoteStorage, JoinHandle<()>) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut hosted = HostedStorage::new(
            Arc::new(MemoryStorage::new()),
            Box::new(BinaryTcpConnection::new(stream)),
        );
        hosted.run().await.unwrap();
    });
    let stream = TcpStream::connect(address).await.unwrap();
    let remote = RemoteStorage::new(
        Box::new(BinaryTcpConnection::new(stream)),
        Duration::from_secs(5),
        Duration::from_millis(20),
    );
    (remote, server)
}

async fn connected_pipelined_remote() -> (RemoteStorage, JoinHandle<()>) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut hosted = HostedStorage::new(
            Arc::new(MemoryStorage::new()),
            Box::new(BinaryTcpConnection::new(stream)),
        );
        hosted.run().await.unwrap();
    });
    let stream = TcpStream::connect(address).await.unwrap();
    let remote = RemoteStorage::pipelined(
        Box::new(BinaryTcpConnection::new(stream)),
        Duration::from_secs(5),
        Duration::from_millis(20),
    );
    (remote, server)
}

async fn finish(remote: RemoteStorage, server: JoinHandle<()>) {
    drop(remote);
    server.await.unwrap();
}

async fn write_large_chunk(remote: &RemoteStorage, path: &Path, start: i64, end: i64) {
    remote
        .accept(
            SampleTree {
                samples: samples(start, end),
                children: BTreeMap::new(),
            },
            path.clone(),
        )
        .await
        .unwrap();
}

async fn write_large(remote: &RemoteStorage, path: &Path) {
    for start in (0..LARGE_SAMPLES).step_by(WRITE_CHUNK as usize) {
        write_large_chunk(
            remote,
            path,
            start,
            (start + WRITE_CHUNK).min(LARGE_SAMPLES),
        )
        .await;
    }
}

async fn read_large(remote: &RemoteStorage, path: &Path) {
    let result = remote.read(Query::new(path.clone())).await.unwrap();
    assert_eq!(result.total_samples(), LARGE_SAMPLES as usize);
    black_box(result.total_samples());
}

fn device_path(index: i64) -> Path {
    let mut path = Path::from(["devices"]);
    path.push(format!("device-{index}"));
    path
}

async fn write_small_device(remote: &RemoteStorage, index: i64) {
    remote
        .accept(
            SampleTree::of_value(
                Value::Integer(index),
                Some(Timestamp::from_unix_micros(1_800_000_000_000_000 + index)),
            ),
            device_path(index),
        )
        .await
        .unwrap();
}

async fn read_small_device(remote: &RemoteStorage, index: i64) {
    let result = remote.read(Query::new(device_path(index))).await.unwrap();
    assert_eq!(result.samples[0].value, Value::Integer(index));
    black_box(result.total_samples());
}

async fn small_device(remote: &RemoteStorage, index: i64) {
    write_small_device(remote, index).await;
    read_small_device(remote, index).await;
}

async fn many_small_devices() {
    let (remote, server) = connected_remote().await;
    for index in 0..100 {
        small_device(&remote, index).await;
    }
    finish(remote, server).await;
}

async fn sequential_reads_100_devices() {
    let (remote, server) = connected_remote().await;
    for index in 0..100 {
        write_small_device(&remote, index).await;
    }
    for index in 0..100 {
        read_small_device(&remote, index).await;
    }
    finish(remote, server).await;
}

async fn pipelined_reads_100_devices() {
    let (remote, server) = connected_pipelined_remote().await;
    for index in 0..100 {
        write_small_device(&remote, index).await;
    }
    let mut tasks = JoinSet::new();
    for index in 0..100 {
        let remote = remote.clone();
        tasks.spawn(async move { read_small_device(&remote, index).await });
    }
    while let Some(result) = tasks.join_next().await {
        result.unwrap();
    }
    finish(remote, server).await;
}

async fn one_large_device() {
    let (remote, server) = connected_remote().await;
    let path = Path::from(["large"]);
    write_large(&remote, &path).await;
    read_large(&remote, &path).await;
    finish(remote, server).await;
}

async fn mixed_workload() {
    let (remote, server) = connected_remote().await;
    let large_path = Path::from(["large"]);
    let mut small_index = 0;
    for start in (0..LARGE_SAMPLES).step_by(256) {
        write_large_chunk(
            &remote,
            &large_path,
            start,
            (start + 256).min(LARGE_SAMPLES),
        )
        .await;
        for _ in 0..2 {
            small_device(&remote, small_index).await;
            small_index += 1;
        }
    }
    read_large(&remote, &large_path).await;
    finish(remote, server).await;
}

fn benchmark(criterion: &mut Criterion) {
    let runtime = Runtime::new().unwrap();
    let mut group = criterion.benchmark_group("network");
    group.bench_function("many_small_100_devices", |bencher| {
        bencher.iter(|| runtime.block_on(many_small_devices()));
    });
    group.bench_function("sequential_reads_100_devices", |bencher| {
        bencher.iter(|| runtime.block_on(sequential_reads_100_devices()));
    });
    group.bench_function("pipelined_reads_100_devices", |bencher| {
        bencher.iter(|| runtime.block_on(pipelined_reads_100_devices()));
    });
    group.bench_function("one_large_6000_samples", |bencher| {
        bencher.iter(|| runtime.block_on(one_large_device()));
    });
    group.bench_function("mixed_48_small_and_6000_large", |bencher| {
        bencher.iter(|| runtime.block_on(mixed_workload()));
    });
    group.finish();
}

criterion_group!(benches, benchmark);
criterion_main!(benches);
