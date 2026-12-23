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

Run only the storage benchmarks:

```bash
cargo bench -p soil-core --bench storage -- --quick
```

## Local storage sanity check

Environment: Rust 1.100.1, Linux 6.18.62 x86_64, Intel Xeon Platinum 8581C at 2.30 GHz, Criterion 0.5.1, optimized bench profile. These are short local quick runs, not statistically robust or cross-language results.

| Workload | Before | After | Approximate change |
| --- | ---: | ---: | ---: |
| Batch-write 1,000 samples | 408.6 µs | 211.6 µs | −48% |
| Query all 1,000 samples | 216.0 µs | 223.0 µs | +3%, within noise |
| Delete all 1,000 samples | 220.3 µs | 41.7 µs | −81% |
| Delete newest of 1,000 samples | 24.4 µs | 14.6 µs | −40% |

Record the Rust version, operating system, CPU, criterion version and release profile with every published result. Compare p50/p95/p99 end-to-end latency as well as average microbenchmark throughput when network benchmarks are added.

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
