use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tokio::net::UdpSocket as TokioUdpSocket;
use tokio::sync::oneshot;
use tokio::time::timeout;

use super::{UdpConfig, UdpMessageConnection, UdpSocket};
use crate::adapters::{HostedStorage, RemoteStorage};
use crate::encoding::{BinaryEncoding, MessageEncoding};
use crate::messaging::SplittableMessageConnection;
use crate::storage::{MemoryStorage, Query};
use crate::transport::TransportError;
use crate::{Message, Path, Sample, SampleTree, Timestamp, Value};

const WAIT: Duration = Duration::from_secs(2);

fn address() -> std::net::SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

fn config(maximum_payload_length: usize) -> UdpConfig {
    UdpConfig {
        maximum_payload_length,
        ..UdpConfig::default()
    }
}

fn message(value: i64) -> Message {
    Message::value(
        Path::from(["device", "value"]),
        Value::Integer(value),
        Some(Timestamp::from_unix_micros(1_700_000_000_000_000 + value)),
    )
}

async fn receive<E>(connection: &mut UdpMessageConnection<E>) -> Message
where
    E: MessageEncoding,
{
    timeout(WAIT, connection.receive())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn messages_round_trip_with_split_handles() {
    let server = UdpSocket::bind(address()).await.unwrap();
    let client = UdpSocket::bind(address()).await.unwrap();
    let connection = client.connect(server.local_addr().unwrap()).unwrap();
    let (mut sender, mut receiver) = Box::new(connection.binary()).split();
    let expected = message(42);

    sender.send(&expected).await.unwrap();
    let mut server_connection = timeout(WAIT, server.accept())
        .await
        .unwrap()
        .unwrap()
        .binary();
    assert_eq!(receive(&mut server_connection).await, expected);
    server_connection.send(&expected).await.unwrap();
    assert_eq!(
        timeout(WAIT, receiver.receive()).await.unwrap().unwrap(),
        Some(expected)
    );

    let server_connection = server_connection.into_inner();
    server_connection.close();
    assert!(!server_connection.is_open());
    server.close().await;
    client.close().await;
    assert!(!sender.is_open());
    assert!(!receiver.is_open());
    sender.close().await.unwrap();
    receiver.close().await.unwrap();
    assert!(
        timeout(WAIT, receiver.receive())
            .await
            .unwrap()
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn frames_are_buffered_and_closed_connections_are_replaced() {
    let server = UdpSocket::bind(address()).await.unwrap();
    let raw = TokioUdpSocket::bind(address()).await.unwrap();
    let server_address = server.local_addr().unwrap();
    raw.send_to(b"one", server_address).await.unwrap();
    raw.send_to(b"two", server_address).await.unwrap();

    let connection = timeout(WAIT, server.accept()).await.unwrap().unwrap();
    let mut frames = vec![
        timeout(WAIT, connection.receive_frame())
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        timeout(WAIT, connection.receive_frame())
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
    ];
    frames.sort();
    assert_eq!(
        frames,
        vec![Bytes::from_static(b"one"), Bytes::from_static(b"two")]
    );
    assert!(server.inner.incoming.lock().unwrap().is_empty());

    connection.close();
    assert!(!connection.is_open());
    raw.send_to(b"three", server_address).await.unwrap();
    let replacement = timeout(WAIT, server.accept()).await.unwrap().unwrap();
    assert!(replacement.is_open());
    assert_eq!(replacement.remote(), raw.local_addr().unwrap());
    assert_eq!(
        timeout(WAIT, replacement.receive_frame())
            .await
            .unwrap()
            .unwrap(),
        Some(Bytes::from_static(b"three"))
    );
    server.close().await;
    assert!(
        timeout(WAIT, replacement.receive_frame())
            .await
            .unwrap()
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn oversized_datagrams_are_dropped_without_creating_connections() {
    let server = UdpSocket::bind_with_config(address(), config(4))
        .await
        .unwrap();
    let raw = TokioUdpSocket::bind(address()).await.unwrap();
    let server_address = server.local_addr().unwrap();
    raw.send_to(b"too long", server_address).await.unwrap();
    raw.send_to(b"ok", server_address).await.unwrap();

    let connection = timeout(WAIT, server.accept()).await.unwrap().unwrap();
    assert_eq!(
        timeout(WAIT, connection.receive_frame())
            .await
            .unwrap()
            .unwrap(),
        Some(Bytes::from_static(b"ok"))
    );
    assert!(server.inner.incoming.lock().unwrap().is_empty());
    server.close().await;
}

#[tokio::test]
async fn pending_frames_are_bounded_and_drop_the_oldest() {
    let config = UdpConfig {
        max_pending_frames: 2,
        ..UdpConfig::default()
    };
    let socket = UdpSocket::bind_with_config(address(), config)
        .await
        .unwrap();
    let connection = socket.connect("127.0.0.1:9".parse().unwrap()).unwrap();
    for value in 0..5 {
        connection.inner.deliver(Bytes::from(vec![value]));
    }
    assert_eq!(
        connection.receive_frame().await.unwrap(),
        Some(Bytes::from(vec![3]))
    );
    assert_eq!(
        connection.receive_frame().await.unwrap(),
        Some(Bytes::from(vec![4]))
    );
    socket.close().await;
}

#[tokio::test]
async fn outgoing_connections_are_not_queued_as_incoming() {
    let socket = UdpSocket::bind(address()).await.unwrap();
    let raw = TokioUdpSocket::bind(address()).await.unwrap();
    let connection = socket.connect(raw.local_addr().unwrap()).unwrap();
    raw.send_to(b"x", socket.local_addr().unwrap())
        .await
        .unwrap();
    assert_eq!(
        timeout(WAIT, connection.receive_frame())
            .await
            .unwrap()
            .unwrap(),
        Some(Bytes::from_static(b"x"))
    );
    assert!(socket.inner.incoming.lock().unwrap().is_empty());
    socket.close().await;
}

#[tokio::test]
async fn dropping_the_last_connection_removes_it_and_close_is_idempotent() {
    let socket = UdpSocket::bind(address()).await.unwrap();
    let remote = "127.0.0.1:9".parse().unwrap();
    let connection = socket.connect(remote).unwrap();
    let clone = connection.clone();
    drop(connection);
    assert_eq!(socket.inner.connections.lock().unwrap().len(), 1);
    drop(clone);
    assert!(socket.inner.connections.lock().unwrap().is_empty());

    let replacement = socket.connect(remote).unwrap();
    assert!(replacement.is_open());
    socket.close().await;
    socket.close().await;
    assert!(!socket.is_open());
    assert!(socket.connect(remote).is_err());
}

#[tokio::test]
async fn rejects_payload_limits_beyond_the_wire_format() {
    let result = UdpSocket::bind_with_config(address(), config(65_536)).await;
    assert!(matches!(
        result,
        Err(TransportError::InvalidConfiguration(_))
    ));
}

#[tokio::test]
async fn responses_are_split_to_the_configured_datagram_limit() {
    let server = UdpSocket::bind_with_config(address(), config(128))
        .await
        .unwrap();
    let client = UdpSocket::bind_with_config(address(), config(128))
        .await
        .unwrap();
    let samples = (0..100)
        .map(|index| {
            Sample::new(
                Value::Integer(index),
                Some(Timestamp::from_unix_micros(1_700_000_000_000_000 + index)),
            )
        })
        .collect();
    let mut expected = Message::data(
        Path::from(["history"]),
        SampleTree::new(samples, Default::default()),
    );
    expected.id = Some(7);
    expected.count = Some(1);
    let encoding = BinaryEncoding::default();
    assert!(encoding.encode(&expected).unwrap().len() > 128);

    let mut client_connection = client
        .connect(server.local_addr().unwrap())
        .unwrap()
        .binary();
    client_connection.send_response(&expected).await.unwrap();
    let mut server_connection = timeout(WAIT, server.accept())
        .await
        .unwrap()
        .unwrap()
        .binary();
    let mut chunks = Vec::new();
    let mut expected_count = None;
    while expected_count.is_none_or(|count| chunks.len() < count) {
        let chunk = receive(&mut server_connection).await;
        assert!(encoding.encode(&chunk).unwrap().len() <= 128);
        assert_eq!(chunk.id, Some(7));
        let count = chunk.count.unwrap() as usize;
        assert!(count > 1);
        expected_count = Some(expected_count.map_or(count, |current: usize| current.max(count)));
        chunks.push(chunk);
    }
    let mut actual = SampleTree::empty();
    let mut values = BTreeSet::new();
    for chunk in &chunks {
        actual.merge_at_path(&chunk.data, &chunk.path);
        for sample in &chunk.data.samples {
            let Value::Integer(value) = sample.value else {
                panic!("expected integer");
            };
            values.insert(value);
        }
    }
    assert_eq!(actual.total_samples(), 100);
    assert_eq!(
        values.into_iter().collect::<Vec<_>>(),
        (0..100).collect::<Vec<_>>()
    );
    server.close().await;
    client.close().await;
}

#[tokio::test]
async fn hosted_and_remote_storage_work_over_udp() {
    let server = UdpSocket::bind(address()).await.unwrap();
    let client = UdpSocket::bind(address()).await.unwrap();
    let server_address = server.local_addr().unwrap();
    let storage = Arc::new(MemoryStorage::new());
    let (accepted_sender, accepted_receiver) = oneshot::channel();
    let server_task = tokio::spawn({
        let storage = storage.clone();
        async move {
            let connection = server.accept().await.unwrap();
            assert!(accepted_sender.send(connection.clone()).is_ok());
            let mut hosted = HostedStorage::new(storage, Box::new(connection.binary()));
            hosted.run().await.unwrap();
            server.close().await;
        }
    });
    let connection = client.connect(server_address).unwrap().binary();
    let remote = RemoteStorage::new(
        Box::new(connection),
        Duration::from_secs(2),
        Duration::from_millis(50),
    );
    let path = Path::from(["device", "temperature"]);
    let tree = SampleTree::of_value(
        Value::Double(21.5),
        Some(Timestamp::from_unix_seconds(1_700_000_000.0).unwrap()),
    );

    remote.accept(tree, path.clone()).await.unwrap();
    let server_connection = timeout(WAIT, accepted_receiver).await.unwrap().unwrap();
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        let result = remote.read(Query::new(path.clone())).await.unwrap();
        if result.samples.len() == 1 && result.samples[0].value == Value::Double(21.5) {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline);
        tokio::task::yield_now().await;
    }
    remote.delete(Query::new(path.clone())).await.unwrap();
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        if remote
            .read(Query::new(path.clone()))
            .await
            .unwrap()
            .samples
            .is_empty()
        {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline);
        tokio::task::yield_now().await;
    }

    server_connection.close();
    timeout(WAIT, server_task).await.unwrap().unwrap();
    drop(remote);
    client.close().await;
}
