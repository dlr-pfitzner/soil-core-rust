# Implementation status

The Rust implementation is an **alpha with a broad vertical slice**, not a feature-complete drop-in replacement for the other SOIL cores. A single completion percentage would be misleading because the remaining components differ substantially in scope.

## Implemented and executable

- SOIL values, paths, timestamps, samples and sample trees
- All six message types
- Binary, standard JSON, Compact JSON and Protobuf message and value encodings
- Standard and compact JSON value encodings in binary sample files and editable JSON-lines text sample files
- Sync-byte framing, binary TCP, datagram-preserving UDP and WebSocket
- Composable stream/frame/message layers with generic encodings, split handles and TCP client/server byte counters, close callbacks and active-connection lifecycle
- UDP logical connections with bounded buffering, payload limits, generic encodings, split handles and response splitting
- Dependency-free WebSocket handshake and RFC 6455 framing with generic encodings, split handles, control frames, fragmentation, message limits and response splitting
- History and current-state memory storage with queries and deletion
- `FileStorage` with unlimited or size-bounded canonical segments, selective reads, append rollover, segment-aware backfill/splitting/deletion, restart persistence, alternative directory naming and custom sample formats
- `FileSystemStorage` with current-value-per-node files, modification-time timestamps, atomic replacement, configurable extensions, plain/escaped naming and sync/async traits
- Opt-in multi-process `FileStorage` access with OS-backed shared/exclusive locks, append-cache invalidation and real multi-process read/write/delete tests
- Python/Swift-compatible binary sample files, canonical segment names and default escaped directory names, plus bidirectional Python standard/compact JSON binary-file and text-file exchange
- Hosted and remote storage over TCP, UDP and WebSocket
- Hierarchical subscriptions and observable storage with per-connection rules
- Hosted and remote observable storage over TCP with response/update demultiplexing
- Standalone hosted/remote observables and remote data connections with filtering, ID batching, partial-batch timeouts and reconnect handling
- Public single-sample `DataMessageSplitter`, generic data/message/subscription helpers, print/log formatting helpers and logging framing
- Consistent open/close state and callbacks across adapters and TCP, UDP, WebSocket and reconnecting transports
- Sync/async receiver, provider and storage convenience defaults for values, samples, current trees and deletion
- `ValueConvertible` and `SampleTreeConvertible` with exact primitive/container conversions, custom representations, sample/tree helpers and object-safe sync/async component extensions
- `TreeStorageNode<T>` with nested custom-tree set/get, partial updates, null/delete operations and `tree_node`/`tree_child` factories
- Generic and typed receiver, provider and storage node views for Int, Double, String, Data and Path, including node helpers and typed child factories
- Simple/default receiver logging and hierarchical storage logging with five levels, timestamped string entries, persisted level state and dynamic inheritance, plus no-op and replaceable optional logger wrappers with reference-focused tests
- Nodes and composition with mounts, bidirectional path routing, observable proxies, rule history and `resubscribe`
- Concurrent accept, read, delete and rule-forwarding fan-out with deterministic mount ordering
- Python-reference composition and TM/TC scenarios ported to Rust, plus remote-adapter loopback coverage
- Trait-based `StoragePeer` for full-duplex hosted and remote roles with nested-request deadlock prevention
- Live Python composition interoperability in both directions across all component roles
- Rust-hosted composition interoperability with Java and Swift conformance peers for mount routing, distributor/requester/subscriber prefixes, nested reads and storage reads/deletes
- Size-aware response splitting, collection and backpressure
- Response state-machine, parser/framing and response-splitting boundary tests
- Bounded `cargo-fuzz` smoke jobs for binary and Protobuf decoding, framing and persistent sample files
- Serialized remote storage by default and opt-in bounded request pipelining
- Opt-in reconnecting connections with retry backoff, bounded/aging queues, explicit lifecycle callbacks and generation-safe pending requests
- Python binary, standard JSON and Compact JSON vectors, storage, binary/standard-JSON/compact-JSON/text file storage, subscription, live TCP/UDP/WebSocket and same-address reconnect interoperability
- Bidirectional Python `FileSystemStorage` tree/file/content/mtime comparison for plain and escaped naming, plus bidirectional standalone observable/data-adapter interoperability over composable JSON TCP
- Java binary codec and `InMemoryStorage` live TCP/UDP interoperability in both directions, including 6,000-sample split responses over TCP
- Java Protobuf codec interoperability with 18 byte-identical vectors in both directions
- Java observable-storage interoperability in both directions, including independent subscribers, rule isolation, response/update demultiplexing and no initial/deletion updates
- Java host-generation restarts on the same port with persistent Rust storage clients, pipelining and subscription restoration through `on_open`
- Rust Criterion benchmarks and a matched Python/Java/Swift/Rust benchmark runner
- Ruff linting for the Python conformance tools

## Partially implemented

- **Replaceable layers:** Binary/TCP, Binary/UDP and WebSocket are complete executable transport stack proofs. Standard JSON, compact JSON and Protobuf are available as codecs, binary sample-file value encodings and generic encodings over UDP, WebSocket and the composable TCP layers. The convenience `BinaryTcpConnection` remains binary; `TcpSocketConnection` with `DecodedStream` and `DecodedConnection` supports generic message encodings and split handles.
- **UDP:** datagram boundaries and logical per-remote connections are implemented, but UDP itself does not guarantee lossless delivery, ordering, duplicate suppression or remote close detection. Applications must add reliability where required. Independent Data messages are not split; `send_response` splits to the configured limit, capped at 65,507 bytes for IPv4.
- **WebSocket:** `ws://` is implemented without TLS, extensions or subprotocols. The default message limit is 1,048,576 bytes and the handshake-header limit is 16 KiB. Client and server handshakes time out after 10 seconds by default once TCP is connected; `with_handshake_timeout` configures the bound and a timeout returns a connection error. A default server accepts arbitrary paths; configured path mismatches close after upgrade with 1008. Listener close leaves established connections open. Independent Data messages are not split; `send_response` uses the configured message limit.
- **Performance validation:** earlier local Rust and matched Python/Java/Swift/Rust results exist, but this feature branch still needs a fresh `main`-versus-feature baseline and hotspot profile. Async composition fan-out currently polls in the current task and is not proof of parallel CPU scaling. A 1/2/4/8-worker scaling comparison, broader workloads, hardware and cross-direction measurements remain open. Swift teardown measurements include the reference socket's 50 ms poll overhead.
- **Fuzz validation:** fixed-seed smoke runs cover binary and Protobuf decoding, framing and independent single-file/two-segment persistent directories with Stable Rust and no sanitizer. They are bounded checks, not exhaustive proof or an ASAN campaign.
- **Interoperability:** Python, Java and Swift checks are executable in CI. Python covers 18 binary, 18 standard JSON and 18 Compact JSON vectors, bidirectional unlimited/segmented file-storage exchange with identical relative segment paths for binary, custom-name binary, standard/compact JSON binary files and standard/compact text formats, and a hosted restart. Java covers binary and Protobuf vectors, `InMemoryStorage` and observable storage over TCP in both directions, independent subscribers, same-port host-generation reconnects, matched benchmarks and a Rust-hosted composition client scenario; the pinned Java reference has no `FileStorage`, and the pinned Python/Swift references have no Protobuf codec. Python and Java also cover bidirectional UDP storage over explicit loopback sockets; the Java harness uses the reference `UdpConnection` with a loopback-bound `DatagramSocket`, not the wildcard-binding `UdpSocket` constructor. Python additionally covers bidirectional WebSocket storage with standard JSON messages over explicit loopback sockets. The persistent binary layout has exact Python/Swift vectors. Swift runs a matched benchmark and a Rust-hosted composition client scenario. The pinned Java/Swift references have no `CompositeComponent` or `StoragePeer`; conformance-only full-duplex routers cover the client requester-provider direction, while hosted cross-language composition remains open.
- **Persistent storage:** `FileStorage::new` remains unbounded, while `with_maximum_file_size` enables canonical segments, selective reads, rollover, backfill splitting and segment-aware deletion with the default escaped naming. `FileNaming` supports alternative reversible directory naming, and `SampleFileFormat` supports custom sample encodings and file names. `FileStorageConfig` combines format, naming, durability, size limit and the opt-in multi-process flag. `FileDurability` offers unchanged `BestEffort` behavior plus opt-in file and directory sync policies. The size limit is soft across one millisecond. Binary sample files accept custom `Arc<dyn ValueEncoding>` implementations, and `TextSampleFileFormat` provides editable JSON lines with strict single-line UTF-8 validation. Multi-process access uses advisory OS locks and is limited to cooperating Rust instances with the flag enabled; multi-node/multi-segment transactions and comprehensive power-loss guarantees remain open. Required corrupt segments return errors; unaffected corrupt segments are not read.
- **Filesystem current-state storage:** `FileSystemStorage` keeps one current value per node in ordinary files and uses modification times as timestamps. Plain and escaped naming, extension preservation, custom extensions, atomic replacement and sync/async access are implemented. Invalid content and failed operations return explicit errors rather than following Python's log-and-continue behavior. Python interoperability compares trees, file names, contents and mtime values in both directions.
- **Subscriptions:** inclusion, exclusion, depth, clearing, trimming, echoes and multiple clients are implemented. Initial snapshots and deletion updates are not added automatically; they are not part of the current subscription specification. A slow hosted client is disconnected when its bounded queue overflows.
- **Nodes and composition:** generic and typed nodes and the Python mounting, routing and observable-proxy semantics are implemented and tested, including TM/TC flows, remote-adapter loopback, live Python interoperability in both directions and concurrent fan-out barrier tests. Rust-hosted Java/Swift client interop covers mount routing, distributor/requester/subscriber prefixes, nested reads and storage reads/deletes through conformance-only peer routers; hosted Java/Swift composition remains open.
- **Reconnecting:** the opt-in wrapper supports serialized and pipelined adapters, but sends are asynchronous and retries are at least once rather than exactly once. Subscription and other server-side state must be recreated with `on_open`; it is not restored implicitly. See [the reconnecting guide](reconnecting.md).

## Not implemented yet

- Multi-node/multi-segment transactions and comprehensive power-loss guarantees
- Hosted Java/Swift composition suites
- Additional Swift interoperability runners
- Production hardening, deployment guidance and a stable compatibility release

## Current practical assessment

The implemented vertical path is suitable for experiments, conformance work and performance comparisons. It should not yet be treated as a complete or stable replacement for the Python, Java or Swift implementations.

The next technical priorities are a fresh performance baseline and hotspot profile, measured single-thread and parallel optimizations, multi-node/multi-segment transactions, hosted Java/Swift composition interoperability and broader cross-language performance evidence.
