# Conformance suite

The vectors in `vectors/binary.json`, `vectors/json.json` and `vectors/compact-json.json` are generated from named messages with the pinned Python reference. The same names are constructed independently by the Rust integration test. This keeps the vectors readable and prevents the Rust test from merely replaying its own output. Binary vectors compare exact bytes. JSON vectors compare parsed values semantically and also record Python's canonical decode/re-encode result, since decoding sorts samples.

Each verification checks:

1. Python encodes the named message to the expected bytes or JSON text.
2. Python decodes and deterministically re-encodes that input.
3. Rust encodes the independently constructed message to the same bytes or semantic JSON value.
4. Rust decodes the Python input and re-encodes it to the same binary bytes or semantic JSON roundtrip result.

## Run

```bash
cargo test --workspace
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
```

The Python core must provide the commit recorded in the vector file. CI installs that exact commit.

## Update vectors deliberately

```bash
python3 conformance/python_reference.py \
  --python-core /path/to/soil-core-python \
  --vectors conformance/vectors/binary.json \
  --generate
python3 conformance/python_reference.py \
  --python-core /path/to/soil-core-python \
  --vectors conformance/vectors/json.json \
  --generate --encoding json
python3 conformance/python_reference.py \
  --python-core /path/to/soil-core-python \
  --vectors conformance/vectors/compact-json.json \
  --generate --encoding compact-json
```

Review the resulting diff and update the Rust case constructor in `crates/soil-core/tests/conformance.rs` in the same change. Vector updates must not silently weaken existing coverage.

## Storage vectors

`vectors/storage.json` contains six operation sequences generated with the pinned Python `InMemoryStorage`. They cover selection order, forward and reverse intervals, count limits, depth, empty structures, duplicate timestamps and deletion. `crates/soil-core/tests/storage_conformance.rs` independently constructs and evaluates the same operations against `MemoryStorage` and a `FileStorage` that is reopened between writing and reading, both with the compatible unlimited default and a 40-byte segment limit.

```bash
python3 conformance/storage_python_reference.py \
  --python-core /path/to/soil-core-python \
  --vectors conformance/vectors/storage.json \
  --check
```

Use `--generate` instead of `--check` only for a deliberate vector update. Current-state replacement and untimed-sample ordering have additional focused Rust unit tests.

## Live storage interoperability

`storage_live_python.py` runs write/read/delete scenarios over real loopback TCP connections in both directions. It compares returned samples while allowing implementation-specific empty-node preservation. The large scenario transfers 6,000 samples, chunks independent writes to 128 samples and verifies split responses in both directions. The pipeline scenario issues one 6,000-sample read and 32 small reads concurrently in both directions. The Python host uses `samplesPerMessage=64` to exercise collection of many response chunks.

```bash
cargo build --bin soil-storage-node
python3 conformance/storage_live_python.py \
  --python-core /path/to/soil-core-python \
  --rust-binary target/debug/soil-storage-node \
  --mode all
```

The modes `rust-server` and `python-server` can also be run independently. CI executes both directions with the pinned Python reference. The additional `reconnect` mode keeps the Rust client process alive while the Python host and its active connection are restarted on the same port. Serialized and pipelined clients must both reconnect and return the persisted samples plus the new write; this also checks that an old disconnect does not complete the new read as empty.

```bash
python3 conformance/storage_live_python.py \
  --python-core /path/to/soil-core-python \
  --rust-binary target/debug/soil-storage-node \
  --mode reconnect
```

## Java interoperability

`java_interop.py` builds the pinned Java reference with Maven and compiles the small runner in `conformance/java/`. Java 21 or newer and Maven are required; the script rejects a Java checkout whose commit differs from the pinned baseline. It checks all 18 binary vectors through Java and Rust decode/re-encode and runs write/read/delete scenarios over real loopback TCP in both directions. The large scenario transfers 6,000 samples and verifies split-response collection in both directions. The Java host uses its `DataMessageSplitter`, and its test server binds explicitly to the loopback address.

```bash
cargo build --bin soil-codec --bin soil-storage-node
python3 conformance/java_interop.py \
  --java-core /path/to/soil-core-java \
  --vectors conformance/vectors/binary.json \
  --rust-cli target/debug/soil-codec \
  --rust-binary target/debug/soil-storage-node \
  --mode all
```

The modes `codec`, `rust-server` and `java-server` can also be run independently. The pinned Java reference has no `FileStorage`, so this suite covers binary messages and `InMemoryStorage` over TCP, not persistent file exchange. Its `RemoteStorage` also preserves response arrival order instead of applying the requested final ordering when a request completes. The runner therefore sorts the collected Java samples into storage order and applies `SampleTree.tree(null, null, null, null)` before comparison; raw Java client result ordering remains a reference limitation. Matched Java benchmarks are covered by `benchmark_compare.py`.

### Java subscriptions

`java_subscriptions.py` uses the same pinned Java runner for live `RemoteObservableStorage` and `HostedObservableStorage` checks in both directions. The scenario covers inclusion, exclusion, depth, rule clearing, echoes, response/update demultiplexing, no initial snapshot and no deletion update. Read barriers order control messages without fixed sleeps, and a final sentinel update makes missing or erroneous earlier updates visible. Java clients disable their local reception filter so unexpected server updates remain visible in the comparison. Two independent subscribers are also tested against each host, including rule clearing on one connection and inclusion on the other. The Java multi-client host uses `MultiSubscriberStorage` with one `StorageSubscription` per connection; all test listeners bind explicitly to loopback. The Java test host serializes incoming messages and uses synchronous joins around `InMemoryStorage` so the read barriers are deterministic; this is test harness behavior, not a claim about production Java hosting concurrency.

```bash
cargo build --bin soil-subscription-node
python3 conformance/java_subscriptions.py \
  --java-core /path/to/soil-core-java \
  --rust-binary target/debug/soil-subscription-node \
  --mode all
```

The modes `rust-server` and `java-server` run the basic and two-subscriber scenarios in the selected direction.

### Java reconnect

`java_reconnect.py` keeps the Rust client process alive while the Java runner closes its listener and active connection and rebinds the same actual port. The restart creates a new host generation in the same JVM: storage is shared, while connection adapters and subscription rules are fresh. This is not a full JVM process restart. Storage verifies serialized and pipelined reconnects with persisted plus newly written samples; the subscription scenario verifies that `on_open` restores inclusion before the second update. The `ready` handshake coordinates the restart without fixed sleeps, and all listeners bind explicitly to loopback.

```bash
cargo build --bin soil-storage-node --bin soil-subscription-node
python3 conformance/java_reconnect.py \
  --java-core /path/to/soil-core-java \
  --storage-binary target/debug/soil-storage-node \
  --subscription-binary target/debug/soil-subscription-node \
  --mode all
```

The modes `storage` and `subscription` run the corresponding scenarios independently.

## Persistent file storage interoperability

`file_storage_python.py` executes the same all-value-type scenario in both directions: Python `FileStorage` writes and Rust verifies, then Rust writes and Python verifies. Both sides apply identical appends, backfills, duplicate timestamps and deletions, reopen the directory and compare four queries against their independent `InMemoryStorage` reference. Special path components and the exact Python/Swift binary layout are included. The script retains the original `maximumFileSize=None` exchange and adds a 60-byte segmented exchange in both directions. It repeats the segmented exchange with `BinarySampleFileFormat(fileName="values.data.bin")`, standard and compact `JsonEncoding` in binary files, and standard and compact JSON in `TextSampleFileFormat` on both sides. For each pinned scenario it compares every relative file path between the Python and Rust directories; default and custom-name binary scenarios produce nine identical files each, standard JSON binary/text produces eleven each, compact JSON binary produces ten and compact text produces nine. Comparison prunes implementation-specific empty nodes.

`file_storage_live_python.py` starts a Rust `HostedStorage` with `FileStorage`, writes through a Python `RemoteStorage`, stops the process, starts a new process on the same directory and verifies reading and deletion through a new connection.

```bash
cargo build --bin soil-file-storage --bin soil-storage-node
python3 conformance/file_storage_python.py \
  --python-core /path/to/soil-core-python \
  --rust-cli target/debug/soil-file-storage
python3 conformance/file_storage_live_python.py \
  --python-core /path/to/soil-core-python \
  --rust-binary target/debug/soil-storage-node
```

The file checks demonstrate controlled-restart persistence and Python interoperability. Durability tests exercise append, rollover, rewrite, delete and reopen for every policy, but are not crash or power-loss proof and do not provide multi-segment transactions or multi-process access. They use the default `EscapedFileNaming`; Rust also accepts a custom `Arc<dyn FileNaming>` through `with_naming` and `with_maximum_file_size_and_naming`. A custom strategy must reversibly and canonically map components to safe single path components, and the same strategy is required to reopen its directories. Empty, absolute, parent-relative and separator-containing names are rejected. Custom naming and custom format implementations are covered by Rust unit tests; the Python exchange additionally covers a custom binary file name, standard and compact JSON values in binary sample files and editable JSON-lines text files with their segments.

## Subscription vectors

`vectors/subscriptions.json` contains eight rule sequences generated with the pinned Python `SubscriptionTree`. They cover depth boundaries, scoped exclusions, depth and path overrides, same-path replacement, exact and subtree clearing, and reduction relative to an update path. `crates/soil-core/tests/subscription_conformance.rs` independently applies the same operations and compares both `is_subscribed` and reduced trees.

```bash
python3 conformance/subscription_python_reference.py \
  --python-core /path/to/soil-core-python \
  --vectors conformance/vectors/subscriptions.json \
  --check
```

Use `--generate` instead of `--check` only for a deliberate vector update.

## Live subscription interoperability

`subscriptions_live_python.py` runs the same include/write/read/exclude/clear/delete scenario over real loopback TCP in both directions. It verifies matching echoes, filtered updates, response/update separation, no deletion update and no initial snapshot. A second Rust-hosted scenario connects two Python subscribers to one shared storage and verifies independent rules, echoes and clear isolation. Dependent steps are allowed to settle because SOIL does not guarantee processing order or acknowledgements.

```bash
cargo build --bin soil-subscription-node
python3 conformance/subscriptions_live_python.py \
  --python-core /path/to/soil-core-python \
  --rust-binary target/debug/soil-subscription-node \
  --mode all
```

The modes `rust-server` and `python-server` can be run independently. CI executes both directions with the pinned Python reference. The `reconnect` mode restarts the Python observable host on the same port with fresh per-connection rules but shared underlying storage. The Rust `on_open` callback must register the inclusion again before a second update arrives; the final read also verifies that the original samples survived the restart.

```bash
python3 conformance/subscriptions_live_python.py \
  --python-core /path/to/soil-core-python \
  --rust-binary target/debug/soil-subscription-node \
  --mode reconnect
```

## Live composition interoperability

`composition_live_python.py` runs the same deterministic TM/TC scenario in both directions: Rust `CompositeComponent` with Python `StoragePeer`, then Python `CompositeComponent` with Rust `StoragePeer`. Each side mounts an observable storage and a device implementing receiver, distributor, requester and subscriber roles. The scenario covers mount accept/read/delete routing, filtered storage echoes, unfiltered distributor responses, a nested requester read, subscriber prefixing and duplicate suppression. A `start` command makes the device install its temperature subscription and emit a ready update; later steps wait for one exact update each, so no fixed sleeps are used. The final result compares all update paths and values, stored and deleted samples, and exactly one `seen` update.

```bash
cargo build --bin soil-composition-node
python3 conformance/composition_live_python.py \
  --python-core /path/to/soil-core-python \
  --rust-binary target/debug/soil-composition-node \
  --mode all
```

The modes `rust-server` and `python-server` run one direction independently. `StoragePeer` delivers Data without a request ID to both hosted and remote receivers, retains wire order for non-response messages and lets response Data bypass pending hosted work. This prevents a nested remote read during hosted accept from deadlocking the router. All listeners bind explicitly to loopback.

### Java and Swift composition clients

`composition_live_java.py` and `composition_live_swift.py` connect the pinned reference remote and hosted adapters through conformance-only full-duplex peer routers to the Rust-hosted `CompositeComponent`/`StoragePeer`. The shared scenario covers mount accept routing, unfiltered distributor responses, a nested requester read returning `askResp=7`, subscriber prefixing, a device-installed temperature rule with a locally published update, storage echoes, reads, deletion and exactly one `seen` update. Response Data goes only to the remote adapter, requests/deletions/rules go to the hosted adapter, and Data without an ID goes to both, matching `StoragePeer`. Java uses a blocking queue and Swift uses an `NSCondition`; both wait at most 15 seconds for each expected update instead of using fixed sleeps. All listeners bind explicitly to loopback.

```bash
cargo build --bin soil-composition-node
python3 conformance/composition_live_java.py \
  --java-core /path/to/soil-core-java \
  --rust-binary target/debug/soil-composition-node
python3 conformance/composition_live_swift.py \
  --swift-core /path/to/soil-core-swift \
  --rust-binary target/debug/soil-composition-node \
  --configuration debug
```

The pinned Java and Swift references do not provide `CompositeComponent` or `StoragePeer`. The peer routers exist only in these conformance runners and do not claim additional reference APIs. The suites verify the complete client direction, including requester-provider prefixing, against a Rust host; hosted Java/Swift composition remains open. CI runs both clients against their pinned references.

## Response and parser hardening

`crates/soil-core/src/adapters/remote_storage/response_tests.rs` runs response timeout, EOF, transport-error, count, late-chunk and missing-count cases in both sequential and pipelined modes. Incomplete responses remain best-effort successes. A response without a count uses the configured idle timeout, so a later count can still be considered.

`crates/soil-core/tests/parser_robustness.rs` covers arbitrary binary, standard JSON and Compact JSON inputs without panics, strict binary message prefixes, overlong VarInt acceptance with canonical re-encoding, upper VarInt boundaries, impossible counts, excessive nesting, fragmentation, payload sync bytes, invalid lengths, incomplete frames and custom sync sequences. `data_message_splitter.rs` additionally checks sample-count/VarInt boundaries, variable-width values and empty trees.

The separate `fuzz/` workspace contains `binary_decode`, `framing` and `file_storage` targets. The file-storage target exercises arbitrary bytes in two independent temporary directories: one with `samples.bin` and one with `samples.bin` plus `samples-1700000000.000.bin`. It calls read and accept through the public `FileStorage` API, checks the per-segment corruption guarantees, verifies that unreadable input is not overwritten and asserts that no additional files are created. A corrupt newest segment must reject the append without changing either file; if only the older segment is corrupt, an append confined to the newest segment may succeed. CI installs `cargo-fuzz` 0.13.2 and runs each target for 10,000 iterations with seed 1 and a 4,096-byte input limit. Stable Rust is used with `--sanitizer none`; these are bounded smoke checks, not an ASAN campaign or exhaustive proof.

```bash
cargo install cargo-fuzz --version 0.13.2 --locked
cargo fmt --manifest-path fuzz/Cargo.toml --all -- --check
cargo clippy --manifest-path fuzz/Cargo.toml --all-targets -- -D warnings
cargo fuzz run binary_decode --sanitizer none -- -runs=10000 -seed=1 -max_len=4096
cargo fuzz run framing --sanitizer none -- -runs=10000 -seed=1 -max_len=4096
cargo fuzz run file_storage --sanitizer none -- -runs=10000 -seed=1 -max_len=4096
```

## Matched Python/Java/Swift/Rust benchmarks

`crates/soil-core/benches/file_storage.rs` provides Criterion baselines for a 1,000-sample batch append, a single append, a full read and a backfill. Additional 256-byte segmented cases use timestamps one millisecond apart and compare batch/single append, full reads, a selective newest-100 read and segment-aware backfill. Temporary directory cleanup is kept outside the timed routine. Preliminary results and the trade-offs are recorded in `docs/benchmarks.md`:

```bash
cargo bench --bench file_storage
```

`crates/soil-core/benches/file_storage_baseline.rs` adds the realistic baseline with unlimited, 4 KiB, 64 KiB and 1 MiB limits, 10,000-sample histories and 100 devices with 300 samples each. It reports actual segment-file counts and measures batch/single appends, full and selective reads, backfill and 100-device appends with 30 samples per case. The recorded matrix and its limitations are in `docs/benchmarks.md`:

```bash
cargo bench -p soil-core --bench file_storage_baseline
```

`benchmark_compare.py` runs identical scenarios against Rust and the pinned Python core, with optional pinned Java and Swift measurements through `--java-core` and `--swift-core`. All runners use the same paths, integer values, whole-second timestamps, write chunks and loopback TCP with `TCP_NODELAY`. Connection setup and teardown are included in every measurement. In the flat `large` scenario at 6,000 samples, all four response strategies split the result into 5,957 + 43 samples near the 65,535-byte limit. Rust unit tests and the Java/Swift self-tests keep this boundary synchronized with the runners; the self-tests also check request IDs, message counts and unchanged independent Data messages. The pinned Python API has no public nodelay setter, so the runner configures the socket through its existing writer. `SoilSocket` enables nodelay itself; the Swift runner uses a custom splitter instead of the reference splitter's one-sample-per-message behavior. `nested_large` distributes the workload over up to 40 children with 128-sample write chunks and verifies the total, child count and per-child counts in every implementation.

```bash
cargo build --release --bin soil-benchmark
python3 conformance/benchmark_compare.py \
  --python-core /path/to/soil-core-python \
  --java-core /path/to/soil-core-java \
  --swift-core /path/to/soil-core-swift \
  --rust-binary target/release/soil-benchmark \
  --iterations 15 --warmup 3 \
  --small-devices 100 --large-samples 6000 \
  --json-out /tmp/soil-benchmark.json
```

Java 21+ and Maven are required when `--java-core` is used; Swift 6.2+ is required when `--swift-core` is used. Omitting both preserves the Python/Rust-only mode, and `--swift-debug` selects a debug Swift build for a faster smoke test. The runner reports mean, p50, p95 and p99 using nearest-rank percentiles and prints pairwise time factors. `--json-out` preserves the raw measurements, statistics and optional Java/Swift reference commits. Rust pipelining is limited to 64 requests, while Python, Java and Swift start all 100 reads concurrently. The Java and Swift hosts serialize incoming messages and use synchronous storage, so their results describe these harnesses rather than production concurrency. Swift teardown can additionally include the reference socket's 50 ms poll interval. CI runs only small correctness smoke tests with one iteration and no performance thresholds.

Run the Python linter with:

```bash
uv tool run ruff check conformance
```

## Planned extensions

- Larger cross-language differential fuzz campaigns
- Protobuf vectors
- Hosted Java/Swift composition and additional Swift interoperability runners
