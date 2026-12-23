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

## Planned extensions

- Framing vectors with fragmentation and resynchronization
- JSON and Compact JSON vectors
- Invalid and non-canonical inputs with expected acceptance or rejection
- Java and Swift runners
- Live TCP interoperability in both directions
- Split responses, subscriptions and reconnect lifecycle cases
