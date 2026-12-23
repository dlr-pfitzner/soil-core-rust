# Conformance suite

The vectors in `vectors/binary.json` are generated from named messages with the pinned Python reference. The same names are constructed independently by the Rust integration test. This keeps the vectors readable and prevents the Rust test from merely replaying its own output.

Each verification checks:

1. Python encodes the named message to the expected bytes.
2. Python decodes and deterministically re-encodes those bytes.
3. Rust encodes the independently constructed message to the same bytes.
4. Rust decodes the Python bytes and deterministically re-encodes them to the same bytes.

## Run

```bash
cargo test --workspace
cargo build --bin soil-codec
python3 conformance/python_reference.py \
  --python-core /path/to/soil-core-python \
  --vectors conformance/vectors/binary.json \
  --rust-cli target/debug/soil-codec
```

The Python core must provide the commit recorded in the vector file. CI installs that exact commit.

## Update vectors deliberately

```bash
python3 conformance/python_reference.py \
  --python-core /path/to/soil-core-python \
  --vectors conformance/vectors/binary.json \
  --generate
```

Review the resulting diff and update the Rust case constructor in `crates/soil-core/tests/conformance.rs` in the same change. Vector updates must not silently weaken existing coverage.

## Storage vectors

`vectors/storage.json` contains six operation sequences generated with the pinned Python `InMemoryStorage`. They cover selection order, forward and reverse intervals, count limits, depth, empty structures, duplicate timestamps and deletion. `crates/soil-core/tests/storage_conformance.rs` independently constructs and evaluates the same operations in Rust.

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

The modes `rust-server` and `python-server` can also be run independently. CI executes both directions with the pinned Python reference.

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

The modes `rust-server` and `python-server` can be run independently. CI executes both directions with the pinned Python reference.

## Matched Rust/Python benchmarks

`benchmark_compare.py` runs identical scenarios against Rust and the pinned Python core. Both sides use the same paths, integer values, whole-second timestamps, write chunks and loopback TCP with `TCP_NODELAY`. Connection setup and teardown are included in every measurement. The Python host uses 5,957 samples per response message, calculated from the binary wire size and newest-first query order at the default workload. At 6,000 samples both implementations therefore split the response into 5,957 + 43 samples near the 65,535-byte limit. A Rust unit test keeps this boundary synchronized with the runner. The pinned Python API has no public nodelay setter, so the runner configures the socket through its existing writer.

```bash
cargo build --release --bin soil-benchmark
python3 conformance/benchmark_compare.py \
  --python-core /path/to/soil-core-python \
  --rust-binary target/release/soil-benchmark \
  --iterations 15 --warmup 3 \
  --small-devices 100 --large-samples 6000 \
  --json-out /tmp/soil-benchmark.json
```

The runner reports mean, p50, p95 and p99 using nearest-rank percentiles and prints Python/Rust time factors. `--json-out` preserves the raw measurements and statistics. CI runs only a small correctness smoke test with one iteration and no performance thresholds.

Run the Python linter with:

```bash
uv tool run ruff check conformance
```

## Planned extensions

- Framing vectors with fragmentation and resynchronization
- JSON and Compact JSON vectors
- Invalid and non-canonical inputs with expected acceptance or rejection
- Java and Swift runners
- Reconnect lifecycle cases
