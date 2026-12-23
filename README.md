# soil-core-rust

The SOIL core implementation in Rust.

This project implements SOIL as a layered, interoperable component model. It does not define a new wire protocol. Python, Java, Swift and Rust implementations exchange the same messages, encodings and frames.

## Architecture

```text
Components: Receiver · Provider · Storage · Distributor · Observable · Nodes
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

- `data/`: values, paths, timestamps, samples and sample trees
- `components/`: receiver, provider and storage interfaces
- `storage/`: query model and in-memory storage implementations
- `adapters/`: hosted and remote storage
- `messaging/`: messages, connections and response splitting
- `encoding/`, `framing/`, `transport/`: replaceable wire layers

## Current increment

The first vertical slice contains:

- `Value`, `Path`, `Timestamp`, `Sample`, `SampleTree` and all six message types
- Unicode NFC handling for path components, child names and map keys
- Binary message and value encodings with deterministic output
- Validation for truncation, trailing data, counts, unknown types, timestamps and nesting
- Sync-byte framing with fragmentation and resynchronization
- Synchronous history and current-state memory storage with range, depth and count queries
- Linear batch merges and direct deletion without cloning subtrees
- A binary TCP connection codec tested over loopback
- Async component traits with hosted and remote storage, request IDs, timeouts and split-response collection
- Opt-in request pipelining with bounded in-flight requests, out-of-order response routing and independent timeouts
- Size-aware response splitting with standard Data messages and per-chunk TCP backpressure
- `TCP_NODELAY` for small request/response latency and linear bulk merges for large trees
- Live TCP write/read/delete interoperability with Python in both directions, including 6,000-sample split responses and concurrent large/small reads
- 18 binary vectors checked in both directions and six storage operation sequences cross-checked with Python
- Criterion benchmarks for small messages, large trees, framing, storage operations and end-to-end network workloads
- A matched Rust/Python benchmark runner with warmup, repeated measurements and p50/p95/p99 statistics
- Ruff linting for the Python conformance tools

This is a foundation, not yet the complete SOIL core. JSON, Compact JSON, Protobuf, subscriptions, nodes, composition, reconnecting, additional transports and persistent storage are still planned. `RemoteStorage::new` retains the serialized behavior. `RemoteStorage::pipelined` opts into request pipelining with up to 64 in-flight requests; `pipelined_with_limits` configures the bound and requires a `SplittableMessageConnection`. Hosted storage still processes incoming messages sequentially. Independent Data messages are not split automatically and must fit the frame limit or be chunked by the application.

## Build and test

```bash
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all -- --check
cargo bench --workspace --no-run
```

Run the Python interoperability check with a local Python core checkout:

```bash
cargo build --bin soil-codec
python3 conformance/python_reference.py \
  --python-core /path/to/soil-core-python \
  --vectors conformance/vectors/binary.json \
  --rust-cli target/debug/soil-codec
```

See [the implementation status](docs/status.md), [the compatibility profile](docs/compatibility.md), [the conformance suite](conformance/README.md) and [the benchmark plan](docs/benchmarks.md) for scope, reference commits and commands.

## Performance goals

Two workload classes are first-class benchmarks:

- many small messages from many devices: low per-message overhead, reusable buffers, batched writes and independent shards
- large data from one device: zero-copy buffers, bulk operations, independent subtree processing, response splitting and backpressure

Optimizations must preserve the compatibility profile and must not improve one workload by regressing the other without an explicit decision.

## License

MIT
