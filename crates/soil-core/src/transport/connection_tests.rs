use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use tokio::net::{TcpListener, TcpStream};

use crate::adapters::{HostedStorage, RemoteStorage};
use crate::encoding::JsonEncoding;
use crate::framing::SyncByteLengthFraming;
use crate::messaging::MessageConnection;
use crate::storage::{MemoryStorage, Query};
use crate::transport::{
    DecodedConnection, DecodedStream, FrameConnection, StreamConnection, TcpSocketClient,
    TcpSocketConnection, TcpSocketServer, TransportError,
};
use crate::{Message, Path, Sample, SampleTree, Timestamp, Value};

struct MockStream {
    incoming: VecDeque<Bytes>,
    sent: Arc<Mutex<Vec<Bytes>>>,
    open: bool,
}

#[async_trait]
impl StreamConnection for MockStream {
    async fn send_bytes(&mut self, data: Bytes) -> Result<(), TransportError> {
        self.sent.lock().unwrap().push(data);
        Ok(())
    }

    async fn receive_bytes(&mut self) -> Result<Option<Bytes>, TransportError> {
        Ok(self.incoming.pop_front())
    }

    fn is_open(&self) -> bool {
        self.open
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        self.open = false;
        Ok(())
    }
}

type JsonConnection = DecodedConnection<DecodedStream<TcpSocketConnection>, JsonEncoding>;

#[tokio::test]
async fn decoded_stream_buffers_frames_and_sends_encoded_frames() {
    let framing = SyncByteLengthFraming::default();
    let first = framing.encode_frame(b"one").unwrap();
    let second = framing.encode_frame(b"two").unwrap();
    let incoming = [first.as_ref(), second.as_ref()].concat();
    let sent = Arc::new(Mutex::new(Vec::new()));
    let stream = MockStream {
        incoming: VecDeque::from([Bytes::from(incoming)]),
        sent: sent.clone(),
        open: true,
    };
    let mut decoded = DecodedStream::new(stream, framing.clone());
    assert_eq!(
        decoded.receive_frame().await.unwrap(),
        Some(Bytes::from_static(b"one"))
    );
    assert_eq!(
        decoded.receive_frame().await.unwrap(),
        Some(Bytes::from_static(b"two"))
    );
    decoded
        .send_frame(Bytes::from_static(b"three"))
        .await
        .unwrap();
    assert_eq!(
        sent.lock().unwrap().as_slice(),
        &[framing.encode_frame(b"three").unwrap()]
    );
    decoded.close().await.unwrap();
    assert!(!decoded.is_open());
}

#[tokio::test]
async fn tcp_counts_bytes_and_runs_close_callbacks_once() {
    let mut server = TcpSocketServer::new("127.0.0.1", 0);
    assert!(!server.is_running());
    assert!(server.local_port().is_err());
    assert!(server.start().await.unwrap());
    assert!(!server.start().await.unwrap());
    let port = server.local_port().unwrap();
    let client = TcpSocketClient::new("127.0.0.1", port);
    let (client, accepted) = tokio::join!(client.connect(), server.accept());
    let mut client = client.unwrap();
    let mut accepted = accepted.unwrap();
    assert_eq!(server.number_of_active_connections(), 1);

    let client_closes = Arc::new(AtomicUsize::new(0));
    let registered = client_closes.clone();
    client.on_close(move || {
        registered.fetch_add(1, Ordering::SeqCst);
    });
    let server_closes = Arc::new(AtomicUsize::new(0));
    let registered = server_closes.clone();
    accepted.on_close(move || {
        registered.fetch_add(1, Ordering::SeqCst);
    });

    client
        .send_bytes(Bytes::from_static(b"hello"))
        .await
        .unwrap();
    let received = tokio::time::timeout(Duration::from_secs(1), accepted.receive_bytes())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(received, Some(Bytes::from_static(b"hello")));
    accepted
        .send_bytes(Bytes::from_static(b"world!"))
        .await
        .unwrap();
    let received = tokio::time::timeout(Duration::from_secs(1), client.receive_bytes())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(received, Some(Bytes::from_static(b"world!")));
    assert_eq!(client.transmitted_bytes(), 5);
    assert_eq!(client.received_bytes(), 6);
    assert_eq!(accepted.transmitted_bytes(), 6);
    assert_eq!(accepted.received_bytes(), 5);
    client.reset_counters();
    assert_eq!(client.transmitted_bytes(), 0);
    assert_eq!(client.received_bytes(), 0);

    client.close().await.unwrap();
    client.close().await.unwrap();
    assert!(!client.is_open());
    assert_eq!(client_closes.load(Ordering::SeqCst), 1);
    let eof = tokio::time::timeout(Duration::from_secs(1), accepted.receive_bytes())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(eof, None);
    assert!(!accepted.is_open());
    assert_eq!(server_closes.load(Ordering::SeqCst), 1);
    assert_eq!(server.number_of_active_connections(), 0);

    let late_closes = Arc::new(AtomicUsize::new(0));
    let registered = late_closes.clone();
    client.on_close(move || {
        registered.fetch_add(1, Ordering::SeqCst);
    });
    assert_eq!(late_closes.load(Ordering::SeqCst), 1);
    assert!(server.stop());
    assert!(server.stop());
}

#[tokio::test]
async fn server_stop_closes_active_clients_and_allows_restart() {
    let mut server = TcpSocketServer::new("127.0.0.1", 0);
    server.start().await.unwrap();
    let port = server.local_port().unwrap();
    let client = TcpSocketClient::new("127.0.0.1", port);
    let (client, accepted) = tokio::join!(client.connect(), server.accept());
    let mut client = client.unwrap();
    let accepted = accepted.unwrap();
    let closes = Arc::new(AtomicUsize::new(0));
    let registered = closes.clone();
    client.on_close(move || {
        registered.fetch_add(1, Ordering::SeqCst);
    });

    assert!(server.stop());
    assert!(!server.is_running());
    assert!(!accepted.is_open());
    assert_eq!(server.number_of_active_connections(), 0);
    let received = tokio::time::timeout(Duration::from_secs(1), client.receive_bytes())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(received, None);
    assert!(!client.is_open());
    assert_eq!(closes.load(Ordering::SeqCst), 1);

    assert!(server.start().await.unwrap());
    let port = server.local_port().unwrap();
    let client = TcpSocketClient::new("127.0.0.1", port);
    let (client, accepted) = tokio::join!(client.connect(), server.accept());
    let _client = client.unwrap();
    let _accepted = accepted.unwrap();
    assert_eq!(server.number_of_active_connections(), 1);
    assert!(server.stop());
}

#[tokio::test]
async fn json_layers_round_trip_and_split_large_responses() {
    let (mut client, mut server) = json_pair(128).await;
    let small = message(2);
    client.send(&small).await.unwrap();
    assert_eq!(server.receive().await.unwrap(), Some(small));

    let large = Message::tree_with_response(
        Path::from(["device", "history"]),
        message(1000).data,
        Some(7),
        Some(1),
    );
    let send = client.send_response(&large);
    let receive = async {
        let mut messages = 0u64;
        let mut samples = 0usize;
        let mut expected = None;
        loop {
            let message = server.receive().await.unwrap().unwrap();
            assert_eq!(message.id, Some(7));
            messages += 1;
            samples += message.data.total_samples();
            if let Some(count) = message.count {
                expected = Some(expected.map_or(count, |current: u64| current.max(count)));
            }
            if expected == Some(messages) {
                break;
            }
        }
        (messages, samples, expected)
    };
    let (sent, received) = tokio::join!(send, receive);
    sent.unwrap();
    let (messages, samples, expected) = received;
    assert!(messages > 1);
    assert_eq!(samples, 1000);
    assert_eq!(expected, Some(messages));
}

#[tokio::test]
async fn json_layers_work_with_split_remote_adapters() {
    let (client, server) = json_pair(65_535).await;
    let mut hosted = HostedStorage::new(Arc::new(MemoryStorage::new()), Box::new(server));
    let server_task = tokio::spawn(async move { hosted.run().await });
    let remote = RemoteStorage::pipelined(
        Box::new(client),
        Duration::from_secs(1),
        Duration::from_millis(50),
    );
    let path = Path::from(["device", "value"]);
    remote
        .accept(
            SampleTree::of_value(Value::Integer(42), Some(Timestamp::from_unix_micros(1))),
            path.clone(),
        )
        .await
        .unwrap();
    let tree = tokio::time::timeout(Duration::from_secs(1), remote.read(Query::new(path)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(tree.samples[0].value, Value::Integer(42));
    remote.close().await.unwrap();
    tokio::time::timeout(Duration::from_secs(1), server_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

async fn json_pair(maximum_payload_length: usize) -> (JsonConnection, JsonConnection) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    let (client, server) = tokio::join!(TcpStream::connect(address), listener.accept());
    let client = client.unwrap();
    let (server, _) = server.unwrap();
    let framing = || SyncByteLengthFraming::new(vec![0xaa, 0x55], maximum_payload_length).unwrap();
    (
        TcpSocketConnection::new(client)
            .apply(framing())
            .apply(JsonEncoding),
        TcpSocketConnection::new(server)
            .apply(framing())
            .apply(JsonEncoding),
    )
}

fn message(count: i64) -> Message {
    let samples = (0..count)
        .map(|value| {
            Sample::new(
                Value::Integer(value),
                Some(Timestamp::from_unix_micros(value)),
            )
        })
        .collect();
    Message::samples(Path::from(["device", "history"]), samples)
}
