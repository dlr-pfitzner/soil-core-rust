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
