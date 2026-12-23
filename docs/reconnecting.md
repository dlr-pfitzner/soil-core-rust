# Reconnecting connections

`ReconnectingConnection` is an opt-in wrapper for applications that need to survive connection drops and server restarts. Existing `RemoteStorage` constructors and direct connections keep their current behavior.

## Setup

The factory must create a fresh `SplittableMessageConnection` for every attempt. `start()` must be called inside a Tokio runtime. Keep a clone of the wrapper to control its lifecycle after passing another clone to an adapter. Adapters and their receiver tasks may be created before `start()`; starting the wrapper is not a close event.

```rust
use std::net::SocketAddr;
use std::time::Duration;

use soil_core::messaging::{
    ReconnectingConfig, ReconnectingConnection, SplittableMessageConnection,
};
use soil_core::transport::{BinaryTcpConnection, TransportError};
use soil_core::{Message, MessageType, Path};
use tokio::net::TcpStream;

async fn connect(
    address: SocketAddr,
) -> Result<ReconnectingConnection, TransportError> {
    let connection = ReconnectingConnection::new(
        move || async move {
            let stream = TcpStream::connect(address).await?;
            let stream = BinaryTcpConnection::try_new(stream)?;
            Ok::<Box<dyn SplittableMessageConnection>, TransportError>(Box::new(stream))
        },
        ReconnectingConfig {
            retry_interval: Duration::from_millis(250),
            ..ReconnectingConfig::default()
        },
    )?;

    let callback_connection = connection.clone();
    connection.on_open(move || {
        let connection = callback_connection.clone();
        async move {
            connection
                .send(Message::new(
                    MessageType::SubscriptionInclusion,
                    Path::from(["devices"]),
                ))
                .await
        }
    });
    connection.start();
    Ok(connection)
}
```

Pass `Box::new(connection.clone())` to `RemoteStorage::new` for serialized requests or to `RemoteStorage::pipelined` / `pipelined_with_limits` for pipelined requests. `RemoteObservableStorage` accepts the same splittable wrapper. Call `connection.stop()` during shutdown.

## Lifecycle and queue semantics

- The first connect starts immediately. Failed attempts use `retry_interval`, multiplied by `retry_backoff` after consecutive failures and capped at `max_retry_interval`. Defaults are 5 seconds, factor 2 and 60 seconds.
- `send` and `send_response` enqueue messages and return before the socket result is known. The default queue holds 1,000 messages and drops the oldest on overflow. `max_queue_size` and `max_queue_age` configure this behavior.
- Connection failures retain the current message for the next generation. This is at-least-once behavior: if the old peer processed a message before the drop, the retry can duplicate it. Permanent encoding, framing and response-splitting errors drop the affected message without blocking later messages.
- Request timeouts start when the adapter hands the request to the wrapper, so time spent disconnected in the queue counts toward the timeout.
- Incoming messages use a bounded queue of 64 events and apply backpressure to the connection reader.
- A network drop completes affected pending reads with the existing SOIL best-effort result. Requests registered after that drop are not completed by the stale event and can wait for the next generation. Generation checks prevent old disconnects from finishing newer requests.
- `stop()` interrupts pending receives, fails pending pipelined requests and makes `is_open()` false. Subsequent receives fail with `Closed`, and the pipelined adapter rejects new operations. Serialized sends can still be queued for a later `start()`. Waiting queue entries are retained, but a message currently being transmitted is discarded. `on_close` runs only for explicit stops, not for ordinary reconnects.
- `on_open` runs for the first connection and every reconnect after the new receiver is active. Its task is cancelled on the next generation or `stop()`, and callback errors do not stop reconnection.

Server-side state is not restored automatically. Applications must use `on_open` to recreate subscriptions and any other per-connection state. Local subscription rules remain available in `RemoteObservableStorage`, but the inclusion and exclusion messages must be sent again for each new connection.

## Python interoperability verification

The live conformance modes keep the Rust client process alive while Python stops the listener and active connection, then starts a new host on the same port with the same underlying storage.

```bash
cargo build --bin soil-storage-node --bin soil-subscription-node
python3 conformance/storage_live_python.py \
  --python-core /path/to/soil-core-python \
  --rust-binary target/debug/soil-storage-node \
  --mode reconnect
python3 conformance/subscriptions_live_python.py \
  --python-core /path/to/soil-core-python \
  --rust-binary target/debug/soil-subscription-node \
  --mode reconnect
```

The storage run covers serialized and pipelined clients and verifies persisted plus newly written samples after reconnect. The subscription run uses fresh server-side rules after restart and verifies that `on_open` restores the inclusion before a second update arrives.

## Java interoperability verification

`java_reconnect.py` applies the same scenarios to the pinned Java reference. The Java runner closes its listener and active connection, then binds the **same actual port** again while the Rust client process stays alive. Listener and per-connection state are recreated in the same JVM; the shared `InMemoryStorage` survives. This is a host-generation restart, not a full JVM process restart.

```bash
cargo build --bin soil-storage-node --bin soil-subscription-node
python3 conformance/java_reconnect.py \
  --java-core /path/to/soil-core-java \
  --storage-binary target/debug/soil-storage-node \
  --subscription-binary target/debug/soil-subscription-node \
  --mode all
```

Storage covers serialized and pipelined Rust clients and verifies persisted plus newly written samples. The subscription host receives fresh `ObservingStorage` rules for the new connection while sharing the old storage, and the test verifies that `on_open` restores the inclusion before the second update. All listeners bind explicitly to loopback.
