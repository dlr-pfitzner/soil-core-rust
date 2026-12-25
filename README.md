# soil-core-rust

The SOIL core implementation in Rust.

This project implements SOIL as a layered, interoperable component model. It does not define a new wire protocol. Python, Java, Swift and Rust implementations exchange the same messages, encodings and frames.

## Architecture

```text
Components: Receiver · Provider · Storage · Distributor · Requester · Subscriber · Observable · Nodes · Composition · Logging
                         ↕
               Hosted / Remote Components
                         ↕
Messages: Data · Request · Deletion · Include · Exclude · Clear
                         ↕
Encoding: Binary · JSON · Compact JSON · Protobuf / custom
                         ↕
Framing: Sync-Byte Framing / custom, optional for datagram transports
                         ↕
Transport: TCP · UDP · WebSocket / custom
```

Layers are described by traits and composed generically. Dynamic dispatch is intended for runtime plugin boundaries rather than every hot-path call. Encoding and framing are synchronous; asynchronous execution belongs at waiting I/O boundaries.

## Project layout

The crate mirrors the SOIL layers and keeps each component in its own file:

- `data/`: values, paths, timestamps, samples, sample trees and value/tree conversions
- `components/`: component roles, observable storage, node views and composition
- `logging/`: log levels, receiver loggers and hierarchical storage loggers
- `storage/`: query model, in-memory storage, segmented file storage and filesystem-backed current-state storage
- `subscriptions/`: hierarchical inclusion, exclusion and rule-deletion trees
- `adapters/`: hosted and remote storage, observable and standalone data adapters
- `messaging/`: messages, connections, response splitting and single-sample message splitting
- `encoding/`, `framing/`, `transport/`: replaceable wire layers and composable stream/frame/message connections

## Current increment

The first vertical slice contains:

- `Value`, `Path`, `Timestamp`, `Sample`, `SampleTree` and all six message types
- `ValueConvertible` and `SampleTreeConvertible` with exact primitive/container conversions, custom type implementations and sync/async component extensions
- Unicode NFC handling for path components, child names and map keys
- Binary, standard JSON, Compact JSON and Protobuf message/value encodings with deterministic output and format-specific duplicate handling
- Strict JSON UTF-8/base64 and arbitrary-length number parsing, plus strict Protobuf UTF-8, wire-type, message-merge and `oneof` handling
- Validation for truncation, trailing data, counts, unknown types, timestamps and nesting
- Deterministic response-state, parser/framing and response-splitting boundary tests
- Bounded `cargo-fuzz` smoke targets for binary and Protobuf decoding, framing and single/segmented persistent sample files in a separate fuzz workspace
- Sync-byte framing with fragmentation and resynchronization, plus datagram-preserving UDP without an additional framing layer
- UDP sockets with per-remote logical connections, bounded buffering, payload limits, generic encodings, split handles and size-aware response splitting
- Synchronous history and current-state memory storage with range, depth and count queries
- `FileStorage` with sync/async traits, optional size-bounded segments, selective reads, append rollover, per-segment backfill/delete rewrites, restart persistence, interchangeable directory naming and custom sample formats
- Opt-in multi-process `FileStorage` access with OS-backed shared/exclusive locks, append-cache invalidation and real multi-process read/write/delete tests
- `FileSystemStorage` with sync/async traits, current-value-per-node semantics, atomic file replacement, modification-time timestamps, configurable extensions, plain/escaped naming and bidirectional Python tree/file/mtime comparison
- Python/Swift-compatible binary sample encoding, standard and compact JSON value encodings in binary files and editable JSON-lines text files, with canonical segment names and default escaped directory names
- Bidirectional Python file exchange in unlimited and segmented modes for binary, binary-JSON, binary-compact-JSON, text and compact-text formats
- Linear batch merges and direct deletion without cloning subtrees
- A binary TCP connection codec tested over loopback, plus composable `StreamConnection` → `DecodedStream` → `DecodedConnection` layers with generic encodings and split handles
- `TcpSocketClient`/`TcpSocketServer` with byte counters, close callbacks, active-connection tracking, restart support and server-stop propagation to established clients
- Opt-in reconnecting connections with retry backoff, bounded/aging queues, generation-safe pending requests, explicit start/stop and per-generation `on_open` callbacks, including Python same-address restart interoperability
- Async component traits with hosted and remote storage, request IDs, timeouts and split-response collection
- Opt-in request pipelining with bounded in-flight requests, out-of-order response routing and independent timeouts
- Size-aware response splitting with standard Data messages and per-chunk TCP backpressure
- `TCP_NODELAY` for small request/response latency and linear bulk merges for large trees
- Live TCP write/read/delete interoperability with Python in both directions, including 6,000-sample split responses and concurrent large/small reads
- Live UDP write/read/delete interoperability with Python and Java in both directions over explicitly loopback-bound sockets
- Dependency-free WebSocket handshake and RFC 6455 framing with generic encodings, split handles, control frames, fragmentation, message limits and size-aware response splitting
- Live WebSocket JSON write/read/delete interoperability with Python in both directions over explicitly loopback-bound sockets
- Java binary and Protobuf codec interoperability plus `InMemoryStorage` interoperability over loopback TCP in both directions, including 6,000-sample split responses
- Java observable-storage interoperability in both directions, including independent subscribers and rule isolation
- Java same-port host-generation reconnects with serialized, pipelined and subscription-restoring Rust clients
- Hierarchical subscriptions with scoped exclusions, depth limits, rule clearing, trimmed updates without request IDs and per-connection isolation
- Shared observable storage with independent client queues, echoes and slow-client disconnects instead of head-of-line blocking for other clients
- Hosted and remote observable storage with response/update demultiplexing and live Python interoperability in both directions
- Standalone `HostedObservable`/`RemoteObservable` and `RemoteDataConnection` with filtering, ID batching, partial-batch timeouts, reconnect handling and live Python JSON-TCP interoperability in both directions
- Public `DataMessageSplitter`/`MessageSequence` for one-sample-per-message conversion, distinct from size-aware response splitting
- Consistent open/close state and callbacks across hosted/remote adapters and TCP, UDP, WebSocket and reconnecting transports, including interruption of pending receives and requests
- Sync/async receiver, provider and storage convenience defaults for values, samples, current trees and deletion
- Generic and typed receiver, provider and storage nodes with relative path views, node convenience helpers and typed child factories; typed variants cover Int, Double, String, Data and Path
- `TreeStorageNode<T>` for custom `SampleTreeConvertible` types with nested set/get, null/delete operations and `tree_node`/`tree_child` factories
- Generic `Tree<T>` plus path, timestamp, sample, sample-tree, message and subscription inspection/mutation helpers, including distinct clock-independent `newest_sample()` and clock-aware `current_sample()` semantics
- `PrintReceiver`, `PrintLogger`, `LoggerProvider`, `LogContainer`, printf-style `format_message`/`log_formatted` and `LoggingFraming` for diagnostics
- Logging with the five normative levels, timestamped string samples, simple/default receiver loggers, hierarchical storage loggers with persisted and inherited levels, and no-op/optional logger wrappers
- Nodes and composition with validated mounts, tree splitting and read merging, delete routing, filtered/unfiltered distribution, requester/subscriber prefixing, rule history, `resubscribe` and duplicate-delivery suppression
- Concurrent accept, read, delete and rule-forwarding fan-out in the current task, with mount-ordered results and no additional runtime or dependency requirement
- Python-reference composition and TM/TC scenarios ported to Rust, plus loopback verification of all composition roles through `RemoteObservableStorage`
- Trait-based `StoragePeer` for full-duplex hosted and remote roles on one connection, with ordered commands and response bypass for nested requests
- Live Python composition interoperability in both directions, covering mounts, storage routing, distributor/requester/subscriber prefixes, subscriptions, responses and deletion
- Rust-hosted composition interoperability with Java and Swift conformance peers, covering mount routing, distributor/requester/subscriber prefixes, nested reads, storage echoes, deletion and duplicate suppression
- 18 binary vectors checked in both directions with Python and through Java/Rust decode/re-encode, 18 standard JSON and 18 Compact JSON vectors compared semantically in both directions, 18 Protobuf vectors checked byte-identically with Java and Rust, six storage operation sequences against memory and unlimited/segmented file backends, and eight subscription rule/reduction cases cross-checked with Python
- Criterion benchmarks for small messages, large trees, framing, memory/file storage operations, segmented selective reads and end-to-end network workloads
- A matched Python/Java/Swift/Rust benchmark runner with warmup, repeated measurements and p50/p95/p99 statistics
- Ruff linting for the Python conformance tools

This is a foundation, not yet the complete SOIL core. Hosted Java/Swift composition suites and further production hardening are still planned. `FileStorage::new` retains one unbounded `samples.bin` per node for compatibility; `FileStorage::with_maximum_file_size` enables canonical time-based segments with a soft size limit. Samples within one millisecond are never split and required corrupt segments return errors. Directories retain the exclusive-access default unless multi-process mode is explicitly enabled for every cooperating instance. `FileStorage::with_naming` and `FileStorage::with_maximum_file_size_and_naming` accept an `Arc<dyn FileNaming>` for alternative directory names. Strategies must reversibly and canonically map path components to safe single path components; reopening requires the same strategy. `EscapedFileNaming` remains the default and preserves Python/Swift interoperability. `RemoteStorage::new` retains the serialized behavior. `RemoteStorage::pipelined` opts into request pipelining with up to 64 in-flight requests; `pipelined_with_limits` configures the bound and requires a `SplittableMessageConnection`. Hosted storage still processes incoming messages sequentially. Independent Data messages are not split automatically by the size-aware transport layer and must fit the frame limit or be chunked by the application. The separate opt-in `DataMessageSplitter` converts independent Data messages and collected responses into one-sample-per-message sequences for encodings or peers that require that representation.

Async concurrency is not the same as parallel CPU execution. Composition fan-out currently polls affected mounts in the current task, while Tokio multi-thread runtimes can execute independently spawned tasks on multiple workers and blocking file APIs use `spawn_blocking`. A fresh main-versus-feature performance baseline, hotspot profile and 1/2/4/8-worker scaling measurement are still required before claiming parallel performance scaling or absence of regressions.

`FileDurability::BestEffort` remains the default. `FileStorage::with_durability` and `FileStorage::with_maximum_file_size_and_durability` opt into `SyncFiles` for file-content syncs or `SyncFilesAndDirectories` for additional directory-entry syncs. These policies do not make multi-node or multi-segment operations transactional and do not provide a comprehensive power-loss guarantee.

`FileStorage::with_multi_process` and `FileStorageConfig::with_multi_process(true)` opt into coordinated access between cooperating Rust instances. A `.soil.lock` file in the storage root provides shared locks for reads and exclusive locks for accepts and deletes using `flock` on Unix or `LockFileEx` on Windows. The OS releases locks when the file closes or the process exits; the empty lock file remains and is reused. Append caches are cleared after each exclusive lock is acquired so one instance cannot append from another instance's stale segment state. The root must be writable and is created on the first operation, including reads. Other platforms return `Unsupported`.

Multi-process locks are advisory and local to the OS/filesystem: default Rust instances, Python/Swift references and external writers do not participate and must not access the directory concurrently. Network-filesystem and multi-host guarantees depend on the filesystem and are not provided. The lock file is preserved as a foreign file during sequential format exchange. Multi-node and multi-segment operations remain non-transactional, and a crash can still leave the same partial or duplicate writes as before.

`FileSystemStorage` exposes an ordinary directory tree as current-state SOIL data. Files contain verbatim string, integer, double, null or data values and their modification time supplies the timestamp. `PlainFileNaming` is the default; `EscapedFileNaming::with_options` configures uppercase escaping and extension preservation, while `FileExtensions` configures typed and text suffixes. Writes keep only the newest sample per node and replace files atomically. Sync and async traits are provided, with async calls using `spawn_blocking`. Invalid content and failed operations return explicit `Result` errors instead of Python's log-and-continue behavior. `conformance/filesystem_storage_python.py` compares trees, relative file names, contents and modification times in both directions for plain and escaped naming.

`SampleFileFormat` defines independent, concatenatable sample encodings for custom persistent formats. `BinarySampleFileFormat::with_file_name` customizes binary sample and segment file names; `with_value_encoding` and `with_value_encoding_and_file_name` accept an `Arc<dyn ValueEncoding>` such as `JsonEncoding`, `CompactJsonEncoding` or `ProtobufEncoding`. `TextSampleFileFormat` stores one Unix timestamp and tagged value per UTF-8 line in `samples.txt`, uses `JsonEncoding` by default, accepts blank lines and CRLF when reading, and rejects encoded values containing invalid UTF-8 or line breaks. `FileStorageConfig` combines format, naming, durability, size limit and multi-process locking through `FileStorage::with_config`; `with_format` and `with_maximum_file_size_and_format` provide shortcuts. The same format is required when reopening a directory. Format file names must be safe single path components, and custom plus default sample/segment names are reserved against directory collisions.

`JsonEncoding` and `CompactJsonEncoding` implement both `MessageEncoding` and `ValueEncoding`. Compact JSON uses single-character field names and numeric message/value tags; full standard JSON field names are ignored. Both variants share strict UTF-8/base64 handling, arbitrary-length number parsing and a fixed 128-level nesting limit. `BinaryTcpConnection` remains binary; `TcpSocketConnection` with `DecodedStream` and `DecodedConnection` supports generic message encodings and is covered with live Python JSON interoperability.

`ProtobufEncoding` also implements both traits for all six messages and all value types, including tagged values and value content. It writes deterministic field, sample, child and map ordering; follows standard Protobuf scalar, merged-message, `oneof`, unknown-field and group rules; rejects invalid UTF-8 and malformed wire data; and uses a configurable nesting limit of 256 by default. The pinned Java reference checks 18 vectors byte-identically in both directions. The pinned Python and Swift references do not provide Protobuf codecs. Protobuf can be used through the generic composable TCP layers; the convenience `BinaryTcpConnection` remains binary.

`UdpSocket::bind` and `bind_with_config` provide shared datagram sockets. `connect` returns an outgoing logical connection and `accept` waits for the first datagram from a new remote; each remote address has at most one open connection. `UdpConnection` sends and receives one frame per datagram and converts through `with_encoding` or `binary` into a `MessageConnection`, including split sender/receiver handles. Incoming frames are buffered before acceptance, with the oldest frames dropped beyond `max_pending_frames` (1,000 by default). Oversized incoming datagrams are dropped rather than truncated. `send_response` splits responses to the configured payload limit, capped at 65,507 bytes for IPv4 UDP; independent Data messages are not split.

UDP does not guarantee delivery, order, freedom from duplicates or remote close detection. Applications that require those properties must add reliability above UDP. `max_consecutive_errors` closes a socket after repeated receive errors (10 by default, zero disables the limit). Python and Java storage interoperability is tested in both directions over loopback. The Java harness uses the reference `UdpConnection` with an explicitly loopback-bound `DatagramSocket`, not the reference `UdpSocket` constructor that binds a wildcard address.

`WebSocketClient` and `WebSocketServer` provide dependency-free `ws://` connections without TLS, extensions or subprotocols. The implementation validates the HTTP upgrade and RFC 6455 framing, including masking direction, binary/text messages, fragmentation, ping/pong, close, UTF-8 and message limits. `WebSocketConfig` defaults to 1,048,576 bytes per message and no path restriction; handshake headers are limited to 16 KiB. Once TCP is connected, client and server handshakes time out after 10 seconds by default. `with_handshake_timeout(Duration)` configures the bound on either client or server; expiration returns a connection error and does not cover the initial TCP connect. A configured path mismatch closes after upgrade with code 1008, and closing the server listener leaves established connections open. `with_encoding` and `binary` provide generic message connections and split handles. `send_response` splits to the configured limit, while independent Data messages must fit. Python JSON storage interoperability is tested in both directions over loopback.

`TcpSocketClient` and `TcpSocketServer` expose byte-stream connections with transmission/reception counters and close callbacks. `TcpSocketConnection::apply` adds `SyncByteLengthFraming`, and `DecodedStream::apply` adds any `MessageEncoding`; the resulting connection supports direct use and `split()` for full-duplex adapters. The server tracks active connections, supports restart and closes established clients when stopped. Remote close is observed by the pull-based receive API, after which `is_open()` becomes false and registered callbacks run.

Use `ObservableStorage` with `HostedObservableStorage` and `RemoteObservableStorage` for subscriptions. Each hosted connection gets its own rules and bounded update queue; a queue overflow closes that client rather than delaying or silently dropping updates for other clients. Subscription updates contain only new matching data, not an initial snapshot, and deletions are not published, matching the current SOIL specification. The remote observable adapter requires a `SplittableMessageConnection`; its default mode allows one in-flight read and its `pipelined` mode allows up to 64. `ObservableStorage` also has one optional role receiver alongside its independent subscriber queues; leaving it unset preserves the existing behavior. See [the compatibility profile](docs/compatibility.md) for the remaining limits.

`HostedObservable` and `RemoteObservable` expose a single observable role without storage request routing. `RemoteDataConnection` exchanges unsolicited Data messages and combines ID-based batches, delivers partial batches after its bounded timeout and discards old-generation batches on reconnect. Both provide explicit open/close state and callbacks. `conformance/standalone_adapters_python.py` verifies both directions over composable JSON TCP connections, including subscription filtering, ready handshakes and two-message batch merges.

`Receiver` and `AsyncReceiver` provide `accept_root_tree`, `accept_value`, `accept_sample` and `accept_samples`. `Provider` and `AsyncProvider` add `samples`, `tree_at_time`, `sample`, `current_sample`, `current_value` and `current_tree`; `Storage` and `AsyncStorage` add `delete_history` and `delete_tree`. Component current-value helpers select the newest sample with `count = 1` and no start/end, independent of the clock, following `Docs/Messages.md` and the Java/Swift references. The separate `SampleTree::newest_sample()` helper is also clock-independent, while `SampleTree::current_sample()` follows the reference's clock-aware behavior, skips future samples and returns an untimed sample immediately. `sample` and `tree_at_time` use an inclusive optional end; `None` means no end. The pinned Python reference uses `Timestamp.current()` for some corresponding helpers, so future-dated samples can differ; this deviation is recorded in the compatibility profile.

`ValueConvertible` and `SampleTreeConvertible` convert custom types to and from SOIL data. `from_value`/`from_tree` return `None` for incompatible input, while `to_value`/`to_tree` return a `ConversionError` for values that cannot be represented. Implementations cover `Value`, null, booleans, signed and unsigned integers, floats, strings, bytes, paths, timestamps, optionals, vectors, arrays, sets and string-keyed maps. Integer conversions are exact and never clamp; floating-point overflow is rejected, while supported NaN and infinity values are preserved. Nested optionals distinguish invalid input from null. Custom types can implement both traits independently with different value and tree representations; automatic Serde/Codable mapping is not implied.

`Sample` adds `try_new` and `value_as`; `SampleTree` adds `try_of_value`, newest-sample/value conversion helpers, recursive `with_timestamp` and convertible merge helpers. `ReceiverConvertibleExt`/`AsyncReceiverConvertibleExt` add `accept_convertible` and `accept_tree_convertible`; `ProviderConvertibleExt`/`AsyncProviderConvertibleExt` add `samples_as`, `current_value_as` and `current_tree_as`. The extensions also work on the existing async trait objects. Tree timestamps are applied only to samples that do not already have one.

`TreeStorageNode<T>` stores a custom `SampleTreeConvertible` value across a node and its children. `set` converts the value and applies the optional timestamp only to previously untimed samples; `get` and `value` read the full current tree and return `None` when conversion fails. The wrapper provides `set_null`, relative `delete`, `delete_history`, `delete_tree` and generic `child` access. `StorageNode::tree_node` and `tree_child` create typed wrappers. Matching the Swift reference, it does not add separate async component roles; `node()` exposes the underlying generic `StorageNode` for untyped operations.

`ReceiverNode` and `StorageNode` provide `set`, `set_null`, `set_sample`, `set_samples` and `set_tree`. `ProviderNode` and `StorageNode` provide `sample`, `current_sample`, `current_value`, `current_tree` and `is_null`; storage nodes also provide `delete_history` and `delete_tree`. Generic receiver, provider and storage nodes have `int_child`, `double_child`, `string_child`, `data_child` and `path_child` factories.

`TypedReceiverNode<T>`, `TypedProviderNode<T>` and `TypedStorageNode<T>` provide typed `set`/`get` convenience methods over the generic nodes. Aliases such as `IntStorageNode` and `StringProviderNode` cover Int, Double, String, Data and Path. A typed `get` inspects only the newest sample and returns `None` when no value exists or its type differs, even if an older sample matches. Custom `NodeValue` markers can add other conversions. Numeric built-ins share `ValueConvertible` semantics, so integers accept exactly integral doubles and doubles accept integer values without clamping.

`SimpleLogger` and `DefaultLogger` filter messages through a non-persistent atomic level and write timestamped strings to `<path>/<level>`. `ReceiverNode::logger(level)` creates one at the node path. Simple child loggers snapshot the current parent level; `child_with_level` overrides it without changing the parent. `HierarchicalLogger` instead stores an optional string level at `<path>/level`, writes null to restore inheritance and reads the effective level for every message. Missing, null, incorrectly typed and unknown levels inherit from the parent, with `warning` as the root default. The child name `level` is rejected. `HierarchicalLogger::at_path` and `StorageNode::logger()` build the complete parent chain, while `HierarchicalLogger::new` creates a logger at the supplied path without additional parents. All loggers expose `trace`, `debug`, `info`, `warning`, `warn` and `error` through the object-safe `Logger` trait. Formatted messages can use Rust's `format!` at the call site; `format_message` and `Logger::log_formatted` additionally support the reference-style `%s`, `%r`, `%d`, `%i`, `%f` and `%%` placeholders and preserve formatting failures in the log message. `NoLogger` discards every message and receiver input while retaining an independent atomic level; its children snapshot the current level. `OptionalLogger` wraps a replaceable `Arc<dyn Logger>` and delegates paths, receivers, levels, messages and children. An empty optional logger is a no-op with level `warning`, and its children remain empty, including `child_with_level`. The object-safe `Logger::path()` returns an owned `Path` so optional wrappers can delegate without holding a lock.

`CompositeComponent` takes explicit `ComponentRoles` because Rust has no runtime role inspection. Its `set_observable` only forwards subscription rules; when the peer is a standalone `RemoteObservableStorage`, also set that remote's receiver to the composite so updates arrive. A `StoragePeer` instead hosts the local roles and passes incoming data to the composite automatically. Mount components before the peer subscribes and call `resubscribe` after replacing the peer connection. Applications must prevent echo loops. Accept, read, delete and rule forwarding poll affected mounts concurrently in the current task; read results and errors retain mount order. `resubscribe` remains sequential, matching the Python reference.

`StoragePeer` exposes a local component with receiver, provider, storage and observable roles while providing a `RemoteObservableStorage` for the other direction on the same connection. Data without a request ID is delivered to both hosted and remote receivers, as in Python. Non-response messages retain wire order; response Data bypasses pending hosted work so a component can perform a nested remote read without deadlocking the router. The local observable has one receiver per peer, and router state is not preserved across reconnects.

Java and Swift clients use small conformance-only full-duplex routers around their remote and hosted observable-storage adapters. Against the Rust-hosted composite they cover mount routing, distributor/requester/subscriber prefixes, nested reads and storage reads/deletes. The pinned references do not provide `CompositeComponent` or `StoragePeer`; these routers are test harness code, and hosted cross-language composition remains open.

`ReconnectingConnection` adds opt-in retry/backoff, bounded queues and generation-safe pending requests for serialized and pipelined adapters. Server-side subscriptions must be recreated with `on_open`; retries are at least once and can duplicate a message whose old transmission succeeded before a drop. See [the reconnecting guide](docs/reconnecting.md) for setup and lifecycle semantics.

## Build and test

```bash
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all -- --check
cargo bench --workspace --no-run
cargo fuzz run binary_decode --sanitizer none -- -runs=10000 -seed=1 -max_len=4096
cargo fuzz run protobuf_decode --sanitizer none -- -runs=10000 -seed=1 -max_len=4096
cargo fuzz run framing --sanitizer none -- -runs=10000 -seed=1 -max_len=4096
cargo fuzz run file_storage --sanitizer none -- -runs=10000 -seed=1 -max_len=4096
```

Run the Python interoperability check with a local Python core checkout:

```bash
cargo build --bin soil-codec
python3 conformance/python_reference.py \
  --python-core /path/to/soil-core-python \
  --vectors conformance/vectors/binary.json \
  --rust-cli target/debug/soil-codec
python3 conformance/python_reference.py \
  --python-core /path/to/soil-core-python \
  --vectors conformance/vectors/json.json \
  --rust-cli target/debug/soil-codec
python3 conformance/python_reference.py \
  --python-core /path/to/soil-core-python \
  --vectors conformance/vectors/compact-json.json \
  --rust-cli target/debug/soil-codec
cargo build --bin soil-subscription-node --bin soil-composition-node --bin soil-storage-node
python3 conformance/subscriptions_live_python.py \
  --python-core /path/to/soil-core-python \
  --rust-binary target/debug/soil-subscription-node \
  --mode all
python3 conformance/composition_live_python.py \
  --python-core /path/to/soil-core-python \
  --rust-binary target/debug/soil-composition-node \
  --mode all
python3 conformance/udp_interop.py \
  --python-core /path/to/soil-core-python \
  --rust-binary target/debug/soil-storage-node \
  --mode python
python3 conformance/websocket_interop.py \
  --python-core /path/to/soil-core-python \
  --rust-binary target/debug/soil-storage-node
cargo build --bin soil-file-storage --bin soil-storage-node
python3 conformance/file_storage_python.py \
  --python-core /path/to/soil-core-python \
  --rust-cli target/debug/soil-file-storage
python3 conformance/file_storage_live_python.py \
  --python-core /path/to/soil-core-python \
  --rust-binary target/debug/soil-storage-node
cargo build --bin soil-filesystem-storage --bin soil-standalone-adapter
python3 conformance/filesystem_storage_python.py \
  --python-core /path/to/soil-core-python \
  --rust-cli target/debug/soil-filesystem-storage
python3 conformance/standalone_adapters_python.py \
  --python-core /path/to/soil-core-python \
  --rust-binary target/debug/soil-standalone-adapter
```

Run the Java interoperability check with Java 21+, Maven and a local Java core checkout at the pinned commit:

```bash
cargo build --bin soil-codec --bin soil-storage-node --bin soil-subscription-node --bin soil-composition-node
python3 conformance/java_interop.py \
  --java-core /path/to/soil-core-java \
  --vectors conformance/vectors/binary.json \
  --rust-cli target/debug/soil-codec \
  --rust-binary target/debug/soil-storage-node \
  --mode all
python3 conformance/java_protobuf.py \
  --java-core /path/to/soil-core-java \
  --vectors conformance/vectors/protobuf.json \
  --rust-cli target/debug/soil-codec
python3 conformance/java_subscriptions.py \
  --java-core /path/to/soil-core-java \
  --rust-binary target/debug/soil-subscription-node \
  --mode all
python3 conformance/java_reconnect.py \
  --java-core /path/to/soil-core-java \
  --storage-binary target/debug/soil-storage-node \
  --subscription-binary target/debug/soil-subscription-node \
  --mode all
python3 conformance/composition_live_java.py \
  --java-core /path/to/soil-core-java \
  --rust-binary target/debug/soil-composition-node
python3 conformance/udp_interop.py \
  --java-core /path/to/soil-core-java \
  --rust-binary target/debug/soil-storage-node \
  --mode java
```

Run the Swift composition client check with Swift 6.2+ and a local Swift core checkout at the pinned commit:

```bash
python3 conformance/composition_live_swift.py \
  --swift-core /path/to/soil-core-swift \
  --rust-binary target/debug/soil-composition-node \
  --configuration debug
```

See [the implementation status](docs/status.md), [the compatibility profile](docs/compatibility.md), [the conformance suite](conformance/README.md) and [the benchmark plan](docs/benchmarks.md) for scope, reference commits and commands.

## Performance goals

Two workload classes are first-class benchmarks:

- many small messages from many devices: low per-message overhead, reusable buffers, batched writes and independent shards
- large data from one device: zero-copy buffers, bulk operations, independent subtree processing, response splitting and backpressure

Optimizations must preserve the compatibility profile and must not improve one workload by regressing the other without an explicit decision.

## License

MIT
