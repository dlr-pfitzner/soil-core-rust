# Implementation status

The Rust implementation is an **alpha with a broad vertical slice**, not a feature-complete drop-in replacement for the other SOIL cores. A single completion percentage would be misleading because the remaining components differ substantially in scope.

## Implemented and executable

- SOIL values, paths, timestamps, samples and sample trees
- All six message types
- Binary message and value encodings
- Sync-byte framing and binary TCP
- History and current-state memory storage with queries and deletion
- Single-segment `FileStorage` with append, atomic rewrites, deletion and restart persistence
- Python/Swift-compatible binary sample files and escaped directory names
- Hosted and remote storage over TCP
- Hierarchical subscriptions and observable storage with per-connection rules
- Hosted and remote observable storage over TCP with response/update demultiplexing
- Size-aware response splitting, collection and backpressure
- Response state-machine, parser/framing and response-splitting boundary tests
- Bounded `cargo-fuzz` smoke jobs for binary decoding, framing and persistent sample files
- Serialized remote storage by default and opt-in bounded request pipelining
- Python binary, storage, file-storage, subscription and live TCP interoperability
- Rust Criterion benchmarks and a matched Rust/Python benchmark runner
- Ruff linting for the Python conformance tools

## Partially implemented

- **Replaceable layers:** the architecture supports them, but Binary/TCP is currently the only complete executable stack proof.
- **Performance validation:** local Rust and matched Python results exist; broader workloads, hardware and Java/Swift comparisons are still missing.
- **Fuzz validation:** fixed-seed smoke runs cover binary decoding, framing and persistent sample files with Stable Rust and no sanitizer. They are bounded checks, not exhaustive proof or an ASAN campaign.
- **Interoperability:** Python is executable in CI, including bidirectional file-storage exchange and a hosted restart. Java and Swift runners are still open; the persistent binary layout has an exact Python/Swift vector but no executable Swift runner yet.
- **Persistent storage:** `FileStorage` currently supports one unbounded `samples.bin` per node with the default escaped naming. Segmentation, text/custom formats, alternative naming, multi-process access and power-loss durability are not implemented. Canonical segment files are rejected explicitly rather than ignored.
- **Subscriptions:** inclusion, exclusion, depth, clearing, trimming, echoes and multiple clients are implemented. Initial snapshots, deletion updates and reconnecting are not added automatically; the first two are not part of the current subscription specification. A slow hosted client is disconnected when its bounded queue overflows.

## Not implemented yet

- JSON, Compact JSON and Protobuf encodings
- Nodes and composition
- Reconnecting connections
- Additional transports such as UDP and WebSocket
- Segmented and custom persistent storage formats
- Java and Swift interoperability runners
- Production hardening, deployment guidance and a stable compatibility release

## Current practical assessment

The implemented vertical path is suitable for experiments, conformance work and performance comparisons. It should not yet be treated as a complete or stable replacement for the Python, Java or Swift implementations.

The next technical priorities are persistent-storage segmentation, broader cross-language performance evidence and additional encoding stacks.
