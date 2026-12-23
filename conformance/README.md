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

## Planned extensions

- Framing vectors with fragmentation and resynchronization
- JSON and Compact JSON vectors
- Invalid and non-canonical inputs with expected acceptance or rejection
- Java and Swift runners
- Subscriptions and reconnect lifecycle cases
