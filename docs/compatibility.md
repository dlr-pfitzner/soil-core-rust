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
- All 18 binary vectors checked through Java and Rust decode/re-encode, plus Java/Rust `InMemoryStorage` write, read and delete over loopback TCP in both directions with 6,000-sample split responses
- `FileStorage` with the Python/Swift binary sample layout, canonical time-based segments and escaped directory naming, checked against the same six vectors after reopen in unlimited and 40-byte modes and through bidirectional Python file exchange with all value types, special path components, backfills, duplicates, queries, deletes and identical segmented relative paths
- Persistent hosted storage checked over loopback TCP with a Python client across a full Rust process restart; the generic observable layer is also tested with the file backend
- Hierarchical subscription inclusion, exclusion, depth limits, same-path replacement and rule clearing checked against eight Python rule/reduction cases
- Per-connection subscription isolation, trimmed Data updates without request IDs, echoes, independent multi-client delivery and remote response/update demultiplexing checked over loopback TCP in both Python directions, including two Python subscribers sharing one Rust storage
- Java observable-storage inclusion, exclusion, depth, clearing, echoes, response/update demultiplexing and independent two-subscriber scenarios checked in both directions, with no initial snapshot or deletion update

## Limits and open compatibility work

- Timestamps use microsecond integers internally and IEEE 754 seconds on the wire and in persistent binary sample files. Exact microsecond round trips are tested for contemporary dates. Very early and very distant dates can lose precision because of the floating-point representation; this needs an explicit compatibility decision before a stable release. File writes normalize each timestamp through the file encoding before append or merge decisions.
- Binary decoding currently copies string data but slices binary `Data` values from the input `Bytes` without copying their payload.
- JSON, Compact JSON and Protobuf are not implemented yet.
- `FileStorage::new` retains one unbounded `samples.bin` per node. `FileStorage::with_maximum_file_size` validates a nonzero limit and enables canonical segments: the first file remains `samples.bin`, later files use `samples-<seconds>.<milliseconds>.bin`, including negative keys. Reads decode only conservatively overlapping segments in query order and apply `count` per node. Append rolls over only at a strictly newer millisecond; backfills are grouped by their covering segment and oversized rewrites use similar-sized chunks. Samples within one millisecond are never split, so the maximum is a soft limit and one sample or millisecond group may exceed it. Unlimited deletes remove fully covered segments without decoding them; limited deletes select timestamps in query order across segments. Canonical segment files are never silently ignored, and noncanonical lookalikes remain preserved foreign files. Text/custom formats, alternative naming and multi-process access remain open. The directory must be trusted and used exclusively by one storage instance or process.
- File appends and rewrites are serialized per instance, with async trait calls executed through `spawn_blocking`. Each file rewrite uses a temporary file and rename, but multi-node and multi-segment operations are not transactions. Splitting writes new later segments before the original first chunk, favoring duplicates over loss on interruption; no power-loss durability or `fsync` policy is guaranteed. Append failures can leave a partial record. Required corrupt segments return strict I/O/codec errors instead of Python/Swift's logged skip/partial-success behavior, while unaffected corrupt segments need not be read. Subsequent access reports corruption instead of returning silent data loss. Controlled reopen persistence is tested. Foreign files are ignored and preserved, while genuinely empty storage directories are pruned after deletion.
- Hosted and remote storage support write, read and delete over binary TCP, including best-effort timeouts and split-response collection. Responses that exceed the configured frame payload limit are split into standard Data messages using their actual encoded size; every chunk carries the same request ID and the final total count. Sending awaits each chunk, so no unbounded outgoing queue is used. Responses without a `count` use the configured idle timeout before completing, and a later count can still increase the expected total; incomplete results remain best-effort successes as required by SOIL.
- `ReconnectingConnection` is opt-in and supports serialized and pipelined adapters through a fresh `SplittableMessageConnection` factory. Sends are queued before the socket result is known, retries are at least once and can duplicate messages, and request timeouts include queue time. Network drops complete only requests from the affected generation with best-effort results; `stop()` fails pending requests and prevents further receives and pipelined operations. `on_open` must recreate subscriptions and other server-side state for every generation. Python hosted storage and observable hosts verify serialized, pipelined and subscription reconnects across same-address restarts. Java host-generation tests rebind the same actual port in the same JVM with shared storage and fresh per-connection rules, covering serialized, pipelined and `on_open` subscription restoration. See [the reconnecting guide](reconnecting.md) for queue, backoff and lifecycle semantics.
- Independent Data messages are not split automatically. Applications must chunk them to the transport limit. A response whose path or single sample cannot fit even alone is rejected instead of introducing a proprietary fragmentation format.
- `RemoteStorage::new` retains serialized request handling. `RemoteStorage::pipelined` and `pipelined_with_limits` opt into direct sends with a dedicated receiver, out-of-order response demultiplexing and a bounded number of in-flight requests (64 by default). Pending requests own their permits until completion, failure or timeout, including when callers are cancelled. Pipelined mode requires `SplittableMessageConnection`; existing serialized connections do not.
- Hosted storage still processes incoming messages sequentially. `HostedObservableStorage` also handles each connection's incoming messages sequentially, but uses an independent bounded writer queue so one slow client does not block other clients. The default queue size is 64; overflow closes the affected client instead of silently losing updates. `RemoteObservableStorage` awaits its local update receiver on that connection.
- Subscriptions do not send an initial snapshot and do not publish deletions, matching the current SOIL documentation. Clients must explicitly read current or historic data. Independent update Data messages are not split automatically and must fit the transport frame limit.
- `RemoteObservableStorage::new` uses a dedicated split receiver with one in-flight read; `pipelined` and `pipelined_with_limits` enable bounded concurrent reads. Both require `SplittableMessageConnection`. Existing `RemoteStorage` behavior is unchanged and does not expose subscriptions.
- Further capability limits are not complete yet. Python and Java checks execute in CI against their pinned references. The Java reference has no `FileStorage`; its `RemoteStorage` preserves response arrival order instead of applying the requested final ordering when collection finishes, so the Java runner sorts the collected samples into storage order and applies `SampleTree.tree(null, null, null, null)` before comparison. Matched Java and Swift benchmark coverage executes in CI; an executable Swift interoperability suite remains open.
- Criterion provides the Rust baseline, including single-file/segmented append, selective-read and backfill comparisons; `conformance/benchmark_compare.py` provides matched Python/Java/Swift/Rust network measurements. Swift measurements include the reference socket's 50 ms teardown poll overhead, and a general Swift interoperability suite is still planned.
- Fuzz CI uses fixed seeds and bounded run counts with Stable Rust and `--sanitizer none`. Targets cover binary messages and values, framing, and arbitrary persistent files in independent single-file and two-segment directories through the public `FileStorage` API. They check per-segment corruption guarantees, preservation of unreadable input and that no additional files are created. These checks supplement deterministic boundary tests but are not an exhaustive fuzz campaign or an ASAN guarantee.

Every stable release must revisit this document and either implement or explicitly document each limit.
