# Benchmark plan

## Run the Rust baseline

```bash
cargo bench --workspace
```

Compile the benchmarks without running them:

```bash
cargo bench --workspace --no-run
```

Criterion output is written under `target/criterion` and is not committed.

## Workloads

| Group | Workload | Purpose |
| --- | --- | --- |
| `binary` | One small double value with path and timestamp | Per-message overhead for many devices |
| `binary` | 40 children with 25 nested samples each | Bulk encoding and decoding for one large device |
| `framing` | 128 frames with 64, 1,024 or 65,535 bytes each | Small-frame overhead and large-buffer throughput |
| `storage` | Batch-write, query, delete-all and delete-newest with 1,000 samples | Storage algorithm and allocation overhead |
| `network` | 100 small devices, sequential vs. pipelined reads, one 6,000-sample device and mixed traffic | End-to-end TCP latency, request pipelining, response splitting and mixed-load progress |

Run only the storage or network benchmarks:

```bash
cargo bench -p soil-core --bench storage -- --quick
cargo bench -p soil-core --bench network
```

## Local storage sanity check

Environment: Rust 1.100.1, Linux 6.18.62 x86_64, Intel Xeon Platinum 8581C at 2.30 GHz, Criterion 0.5.1, optimized bench profile. These are short local quick runs, not statistically robust or cross-language results.

| Workload | Before | After | Approximate change |
| --- | ---: | ---: | ---: |
| Batch-write 1,000 samples | 408.6 µs | 211.6 µs | −48% |
| Query all 1,000 samples | 216.0 µs | 223.0 µs | +3%, within noise |
| Delete all 1,000 samples | 220.3 µs | 41.7 µs | −81% |
| Delete newest of 1,000 samples | 24.4 µs | 14.6 µs | −40% |

A later full Criterion run after the PR C bulk-merge change measured:

| Workload | PR C full run |
| --- | ---: |
| Batch-write 1,000 samples | 42.910 µs |
| Query all 1,000 samples | 50.558 µs |
| Delete all 1,000 samples | 46.789 µs |
| Delete newest of 1,000 samples | 15.606 µs |

Write and query improve substantially. The delete results are not claimed as improvements; the older delete values came from quick runs, so a controlled deletion baseline remains a follow-up for the next optimization increment.

Record the Rust version, operating system, CPU, criterion version and release profile with every published result. A shared cross-language runner should additionally record p50/p95/p99 end-to-end latency.

## Loopback network results

Environment: the same Rust 1.100.1, Linux x86_64, Intel Xeon Platinum 8581C and Criterion 0.5.1 setup as above, optimized bench profile, TCP over `127.0.0.1`. Each iteration includes connection setup. Independent writes are chunked to 128 samples; large reads use automatic response splitting.

| Workload | Initial quick run | After `TCP_NODELAY` quick run | Final full Criterion run |
| --- | ---: | ---: | ---: |
| 100 small devices, one write and read each | 4.3638 s | 4.8248 ms | 4.8275 ms |
| One large device, 6,000 samples written and read | 33.954 ms | 33.320 ms | 4.1140 ms |
| Mixed: 48 small devices and 6,000 large samples | 2.0989 s | 34.320 ms | 6.9566 ms |

The first two columns are short quick runs and the final column uses 100 measured samples per workload, so the columns are not a controlled statistical comparison. The final large-result improvement comes from replacing quadratic sample-wise merges with the semantics-checked bulk merge. These are Rust loopback results, not cross-language performance claims.

### PR D request pipelining

A later full Criterion run used the same environment and 100 measured samples per workload:

| Workload | Mode | Time |
| --- | --- | ---: |
| 100 small devices, one write and read each | Serialized default | 5.0632 ms |
| 100 reads after identical writes | Serialized default | 4.8548 ms |
| 100 reads after identical writes | Pipelined, limit 64 | 2.3678 ms |
| One large device, 6,000 samples written and read | Serialized default | 3.7133 ms |
| Mixed: 48 small devices and 6,000 large samples | Serialized default | 6.4998 ms |

The matched pipelined read workload is approximately **2.05× faster** than the serialized default (about 51% lower elapsed time). `RemoteStorage::new` remains serialized, so existing users do not implicitly pay the pipelining coordination cost. These are single-environment Rust loopback results, not cross-language claims.

## Cross-language matrix

The shared matrix will run the same named workloads against pinned Python, Java, Swift and Rust references:

- many independent small messages
- one large nested tree
- mixed small and large traffic
- fragmented frames
- memory storage writes and queries
- TCP throughput and latency
- subscriber fan-out and slow-receiver isolation

Java and Swift runners and the shared result format are not implemented in this increment. No cross-language performance winner is claimed yet.
