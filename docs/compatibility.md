# Compatibility profile

## Reference baselines

| Reference | Commit |
| --- | --- |
| SOIL documentation | `81da5b845f754fe65ecea184920d5e6de50c5f12` |
| Python core | `3280d33ad2a07d6b7b029e5cdb93ddae01ed0d0d` |
| Java core | `6f9a8c58af368121e0b4f2bdd3a96d84b579ffd9` |
| Swift core | `cf9d6bb829a82833543585f516d1a74b57c6890b` |

The normative references are the SOIL documentation files for the data model, components, messages, connections, framing and encodings. Internal APIs and persistent file formats are implementation-specific unless a separate shared format is specified.

## Implemented behavior

- All SOIL value types: Null, Integer, Double, String, Data, Path, List and Map
- Signed 64-bit integers and IEEE 754 64-bit doubles, including NaN and infinity for values
- All six message types and all optional binary header fields
- Microsecond timestamp storage with clamping to years 1 through 9999
- Unicode NFC for path components, child names and map keys
- Replacement of invalid UTF-8 with U+FFFD during decoding
- Last occurrence wins for duplicate samples, children and map keys
- Deterministic encoding through sorted samples, children and map entries
- Rejection of unknown types, truncation, trailing bytes, impossible counts and excessive nesting
- Configurable nesting limit, defaulting to 256
- Sync-byte framing with a configurable sync sequence and payload limit up to 65,535 bytes
- History and current-state memory storage with interval, order, depth, count and deletion semantics checked against six Python operation sequences
- Single-segment `FileStorage` with the Python/Swift binary sample layout and escaped directory naming, checked against the same six vectors after reopen and through bidirectional Python file exchange with all value types, special path components, backfills, duplicates, queries and deletes
- Persistent hosted storage checked over loopback TCP with a Python client across a full Rust process restart; the generic observable layer is also tested with the file backend
- Hierarchical subscription inclusion, exclusion, depth limits, same-path replacement and rule clearing checked against eight Python rule/reduction cases
- Per-connection subscription isolation, trimmed Data updates without request IDs, echoes, independent multi-client delivery and remote response/update demultiplexing checked over loopback TCP in both Python directions, including two Python subscribers sharing one Rust storage

## Limits and open compatibility work

- Timestamps use microsecond integers internally and IEEE 754 seconds on the wire and in persistent binary sample files. Exact microsecond round trips are tested for contemporary dates. Very early and very distant dates can lose precision because of the floating-point representation; this needs an explicit compatibility decision before a stable release. File writes normalize each timestamp through the file encoding before append or merge decisions.
- Binary decoding currently copies string data but slices binary `Data` values from the input `Bytes` without copying their payload.
- JSON, Compact JSON and Protobuf are not implemented yet.
- `FileStorage` currently writes one unbounded `samples.bin` per node with the default escaped naming. Canonical segment files are rejected with `StorageError::Unsupported`; they are never silently ignored. Segment splitting and selective segment reads, text/custom formats, alternative naming and multi-process access are open. The directory must be trusted and used exclusively by one storage instance or process.
- File appends and rewrites are serialized per instance, with async trait calls executed through `spawn_blocking`. Rewrites use a temporary file and rename. Multi-node operations are not atomic. Append failures can leave a partial record; subsequent access reports the corruption instead of returning silent data loss. Controlled reopen persistence is tested, but power-loss durability and `fsync` policies are not implemented. Foreign files are ignored and preserved, while empty storage directories are pruned after deletion.
- Hosted and remote storage support write, read and delete over binary TCP, including best-effort timeouts and split-response collection. Responses that exceed the configured frame payload limit are split into standard Data messages using their actual encoded size; every chunk carries the same request ID and the final total count. Sending awaits each chunk, so no unbounded outgoing queue is used. Responses without a `count` use the configured idle timeout before completing, and a later count can still increase the expected total; incomplete results remain best-effort successes as required by SOIL.
- Independent Data messages are not split automatically. Applications must chunk them to the transport limit. A response whose path or single sample cannot fit even alone is rejected instead of introducing a proprietary fragmentation format.
- `RemoteStorage::new` retains serialized request handling. `RemoteStorage::pipelined` and `pipelined_with_limits` opt into direct sends with a dedicated receiver, out-of-order response demultiplexing and a bounded number of in-flight requests (64 by default). Pending requests own their permits until completion, failure or timeout, including when callers are cancelled. Pipelined mode requires `SplittableMessageConnection`; existing serialized connections do not.
- Hosted storage still processes incoming messages sequentially. `HostedObservableStorage` also handles each connection's incoming messages sequentially, but uses an independent bounded writer queue so one slow client does not block other clients. The default queue size is 64; overflow closes the affected client instead of silently losing updates. `RemoteObservableStorage` awaits its local update receiver on that connection.
- Subscriptions do not send an initial snapshot and do not publish deletions, matching the current SOIL documentation. Clients must explicitly read current or historic data. Independent update Data messages are not split automatically and must fit the transport frame limit.
- `RemoteObservableStorage::new` uses a dedicated split receiver with one in-flight read; `pipelined` and `pipelined_with_limits` enable bounded concurrent reads. Both require `SplittableMessageConnection`. Existing `RemoteStorage` behavior is unchanged and does not expose subscriptions.
- Reconnecting and further capability limits are not complete yet. Java and Swift interoperability runners are planned. The current executable cross-language check uses the pinned Python reference.
- Criterion provides the Rust baseline, and `conformance/benchmark_compare.py` provides matched Rust/Python measurements. Java and Swift benchmark runners are still planned.
- Fuzz CI uses fixed seeds and bounded run counts with Stable Rust and `--sanitizer none`. Targets cover binary messages and values, framing, and arbitrary persistent sample files through the public `FileStorage` API, including verification that unreadable files are not overwritten by a subsequent accept. These checks supplement deterministic boundary tests but are not an exhaustive fuzz campaign or an ASAN guarantee.

Every stable release must revisit this document and either implement or explicitly document each limit.
