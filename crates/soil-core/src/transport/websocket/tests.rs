use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

use super::frame::{CLOSE, CONTINUATION, PING, TEXT};
use super::handshake::{accept_key, base64_encode, normalize_path};
use super::{
    WebSocketClient, WebSocketConfig, WebSocketConnection, WebSocketMessageConnection,
    WebSocketServer,
};
use crate::adapters::{HostedStorage, RemoteStorage};
use crate::encoding::{BinaryEncoding, MessageEncoding};
use crate::messaging::SplittableMessageConnection;
use crate::storage::{MemoryStorage, Query};
use crate::transport::TransportError;
use crate::{Message, Path, Sample, SampleTree, Timestamp, Value};

const WAIT: Duration = Duration::from_secs(2);

fn config(max_message_size: usize, path: Option<&str>) -> WebSocketConfig {
    WebSocketConfig {
        max_message_size,
        path: path.map(str::to_owned),
    }
}

fn message(value: i64) -> Message {
    Message::value(
        Path::from(["device", "value"]),
        Value::Integer(value),
        Some(Timestamp::from_unix_micros(1_700_000_000_000_000 + value)),
    )
}

async fn pair(
    client_config: WebSocketConfig,
    server_config: WebSocketConfig,
) -> (WebSocketServer, WebSocketConnection, WebSocketConnection) {
    let server = WebSocketServer::bind_with_config("127.0.0.1:0", server_config)
        .await
        .unwrap();
    let address = server.local_addr().unwrap().to_string();
    let client = WebSocketClient::with_config(client_config);
    let (server_connection, client_connection) =
        tokio::join!(server.accept(), client.connect(&address));
    (
        server,
        server_connection.unwrap(),
        client_connection.unwrap(),
    )
}

async fn pair_default() -> (WebSocketServer, WebSocketConnection, WebSocketConnection) {
    pair(WebSocketConfig::default(), WebSocketConfig::default()).await
}

async fn receive<E>(connection: &mut WebSocketMessageConnection<E>) -> Message
where
    E: MessageEncoding,
{
    timeout(WAIT, connection.receive())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
}

#[test]
fn handshake_vectors_and_paths_match_the_standard() {
    assert_eq!(base64_encode(b"hello"), "aGVsbG8=");
    assert_eq!(
        accept_key("dGhlIHNhbXBsZSBub25jZQ=="),
        "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
    );
    assert_eq!(normalize_path(None), "/");
    assert_eq!(normalize_path(Some("")), "/");
    assert_eq!(normalize_path(Some("//some/path//")), "/some/path");
}

#[tokio::test]
async fn server_handshake_timeout_rejects_incomplete_headers() {
    let server = WebSocketServer::bind("127.0.0.1:0")
        .await
        .unwrap()
        .with_handshake_timeout(Duration::from_millis(25));
    let address = server.local_addr().unwrap();
    let mut stream = TcpStream::connect(address).await.unwrap();
    stream.write_all(b"GET / HTTP/1.1\r\n").await.unwrap();
    let result = timeout(WAIT, server.accept())
        .await
        .expect("server handshake did not time out");
    assert!(matches!(
        result,
        Err(TransportError::Connect(message)) if message == "WebSocket handshake timed out"
    ));
}

#[tokio::test]
async fn client_handshake_timeout_rejects_missing_response() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let (_stream, _) = listener.accept().await.unwrap();
        let _ = release_rx.await;
    });
    let client = WebSocketClient::new().with_handshake_timeout(Duration::from_millis(25));
    let result = timeout(WAIT, client.connect(&address.to_string()))
        .await
        .expect("client handshake did not time out");
    release_tx.send(()).unwrap();
    server.await.unwrap();
    assert!(matches!(
        result,
        Err(TransportError::Connect(message)) if message == "WebSocket handshake timed out"
    ));
}

#[tokio::test]
async fn binary_messages_round_trip_with_split_handles() {
    let (mut listener, server, client) = pair_default().await;
    let (mut sender, mut receiver) = Box::new(client.binary()).split();
    let expected = message(42);
    sender.send(&expected).await.unwrap();
    let mut server = server.binary();
    assert_eq!(receive(&mut server).await, expected);
    server.send(&expected).await.unwrap();
    assert_eq!(
        timeout(WAIT, receiver.receive()).await.unwrap().unwrap(),
        Some(expected)
    );
    sender.close().await.unwrap();
    assert!(!sender.is_open());
    assert!(!receiver.is_open());
    receiver.close().await.unwrap();
    assert!(
        timeout(WAIT, server.receive())
            .await
            .unwrap()
            .unwrap()
            .is_none()
    );
    listener.close();
}

#[tokio::test]
async fn text_fragmentation_and_interleaved_ping_are_supported() {
    let (mut listener, mut server, client) = pair_default().await;
    client
        .writer
        .write_frame(false, TEXT, b"h\xc3".to_vec())
        .await
        .unwrap();
    client
        .writer
        .write_frame(true, PING, b"x".to_vec())
        .await
        .unwrap();
    client
        .writer
        .write_frame(true, CONTINUATION, b"\xa9llo".to_vec())
        .await
        .unwrap();
    assert_eq!(
        timeout(WAIT, server.receive_frame())
            .await
            .unwrap()
            .unwrap(),
        Some(Bytes::from("héllo".as_bytes()))
    );
    listener.close();
}

#[tokio::test]
async fn close_is_idempotent_and_remote_close_is_detected() {
    let (mut listener, mut server, mut client) = pair_default().await;
    client.close().await.unwrap();
    client.close().await.unwrap();
    assert!(!client.is_open());
    assert!(
        timeout(WAIT, server.receive_frame())
            .await
            .unwrap()
            .unwrap()
            .is_none()
    );
    assert!(!server.is_open());
    server.close().await.unwrap();
    listener.close();
}

#[tokio::test]
async fn configured_path_is_enforced_after_the_upgrade() {
    let server = WebSocketServer::bind_with_config("127.0.0.1:0", config(1_048_576, Some("some")))
        .await
        .unwrap();
    let address = server.local_addr().unwrap().to_string();
    let client = WebSocketClient::with_config(config(1_048_576, Some("other")));
    let (server_connection, client_connection) =
        tokio::join!(server.accept(), client.connect(&address));
    assert!(server_connection.is_err());
    let mut client = client_connection.unwrap();
    let _ = timeout(WAIT, client.receive_frame()).await.unwrap();
    assert!(!client.is_open());
}

#[tokio::test]
async fn default_server_accepts_any_path() {
    let (_listener, _server, _client) = pair(
        config(1_048_576, Some("any/path")),
        WebSocketConfig::default(),
    )
    .await;
}

#[tokio::test]
async fn listener_close_keeps_established_connections_open() {
    let (mut listener, mut server, mut client) = pair_default().await;
    let address = listener.local_addr().unwrap().to_string();
    listener.close();
    assert!(!listener.is_open());
    client.send_frame(Bytes::from_static(b"x")).await.unwrap();
    assert_eq!(
        timeout(WAIT, server.receive_frame())
            .await
            .unwrap()
            .unwrap(),
        Some(Bytes::from_static(b"x"))
    );
    assert!(WebSocketClient::new().connect(&address).await.is_err());
}

#[tokio::test]
async fn excessive_incoming_messages_are_rejected_with_a_close() {
    let (mut listener, mut server, mut client) = pair(config(1_024, None), config(4, None)).await;
    client
        .send_frame(Bytes::from_static(b"toolong"))
        .await
        .unwrap();
    assert!(
        timeout(WAIT, server.receive_frame())
            .await
            .unwrap()
            .is_err()
    );
    let _ = timeout(WAIT, client.receive_frame()).await.unwrap();
    assert!(!client.is_open());
    listener.close();
}

#[tokio::test]
async fn excessive_outgoing_messages_are_rejected_before_sending() {
    let (mut listener, _server, mut client) = pair(config(4, None), config(4, None)).await;
    assert!(
        client
            .send_frame(Bytes::from_static(b"toolong"))
            .await
            .is_err()
    );
    assert!(client.is_open());
    listener.close();
}

#[tokio::test]
async fn incorrect_mask_direction_is_a_protocol_error() {
    let (mut listener, mut server, mut client) = pair_default().await;
    client.writer.set_mask_outgoing(false);
    client.send_frame(Bytes::from_static(b"x")).await.unwrap();
    assert!(
        timeout(WAIT, server.receive_frame())
            .await
            .unwrap()
            .is_err()
    );
    let _ = timeout(WAIT, client.receive_frame()).await.unwrap();
    assert!(!client.is_open());
    listener.close();
}

#[tokio::test]
async fn non_minimal_payload_lengths_are_protocol_errors() {
    let (mut listener, mut server, mut client) = pair_default().await;
    client
        .writer
        .write_raw(&[0x82, 0xfe, 0, 1, 1, 2, 3, 4, b'x' ^ 1])
        .await
        .unwrap();
    assert!(
        timeout(WAIT, server.receive_frame())
            .await
            .unwrap()
            .is_err()
    );
    let _ = timeout(WAIT, client.receive_frame()).await.unwrap();
    assert!(!client.is_open());
    listener.close();
}

#[tokio::test]
async fn invalid_close_codes_are_protocol_errors() {
    let (mut listener, mut server, mut client) = pair_default().await;
    assert!(client.writer.close(1005).await.is_err());
    assert!(client.is_open());
    client
        .writer
        .write_frame(true, CLOSE, 1005u16.to_be_bytes().to_vec())
        .await
        .unwrap();
    assert!(
        timeout(WAIT, server.receive_frame())
            .await
            .unwrap()
            .is_err()
    );
    let _ = timeout(WAIT, client.receive_frame()).await.unwrap();
    assert!(!client.is_open());
    listener.close();
}

#[tokio::test]
async fn responses_are_split_to_the_message_limit() {
    let (mut listener, server, client) = pair(config(128, None), config(128, None)).await;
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
    let mut client = client.binary();
    client.send_response(&expected).await.unwrap();
    let mut server = server.binary();
    let mut chunks = Vec::new();
    let mut expected_count = None;
    while expected_count.is_none_or(|count| chunks.len() < count) {
        let chunk = receive(&mut server).await;
        assert!(encoding.encode(&chunk).unwrap().len() <= 128);
        let count = chunk.count.unwrap() as usize;
        assert!(count > 1);
        expected_count = Some(expected_count.map_or(count, |current: usize| current.max(count)));
        chunks.push(chunk);
    }
    let mut values = BTreeSet::new();
    for chunk in &chunks {
        for sample in &chunk.data.samples {
            let Value::Integer(value) = sample.value else {
                panic!("expected integer");
            };
            values.insert(value);
        }
    }
    assert_eq!(
        values.into_iter().collect::<Vec<_>>(),
        (0..100).collect::<Vec<_>>()
    );
    listener.close();
}

#[tokio::test]
async fn hosted_and_remote_storage_work_over_websocket() {
    let (mut listener, server, client) = pair_default().await;
    let storage = Arc::new(MemoryStorage::new());
    let server_task = tokio::spawn(async move {
        let mut hosted = HostedStorage::new(storage, Box::new(server.binary()));
        hosted.run().await.unwrap();
    });
    let remote = RemoteStorage::new(
        Box::new(client.binary()),
        Duration::from_secs(2),
        Duration::from_millis(50),
    );
    let path = Path::from(["device", "temperature"]);
    let tree = SampleTree::of_value(
        Value::Double(21.5),
        Some(Timestamp::from_unix_seconds(1_700_000_000.0).unwrap()),
    );
    remote.accept(tree, path.clone()).await.unwrap();
    let result = remote.read(Query::new(path.clone())).await.unwrap();
    assert_eq!(result.samples.len(), 1);
    assert_eq!(result.samples[0].value, Value::Double(21.5));
    remote.delete(Query::new(path.clone())).await.unwrap();
    assert!(
        remote
            .read(Query::new(path))
            .await
            .unwrap()
            .samples
            .is_empty()
    );
    drop(remote);
    timeout(WAIT, server_task).await.unwrap().unwrap();
    listener.close();
}
