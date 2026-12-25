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
| `binary` | One leaf containing 1,000 samples | Sorted-tree encoding and decoding without per-child sorting noise |
| `framing` | 128 frames with 64, 1,024 or 65,535 bytes each | Small-frame overhead and large-buffer throughput |
| `storage` | Batch-write, query, delete-all and delete-newest with 1,000 samples | Storage algorithm and allocation overhead |
| `file_storage` | Single-file and 256-byte segmented batch/single append, full/selective queries and backfill with 1,000 samples, plus append/backfill durability-policy comparisons | File encoding, segment overhead, selective I/O, rewrite costs and opt-in sync overhead |
| `file_storage_baseline` | Unlimited, 4 KiB, 64 KiB and 1 MiB limits with 10,000-sample histories and 100 devices | Repeatable baseline for realistic segment sizes, selective I/O, write amplification and many-device appends |
| `file_storage_scaling` | Cold and warm appends of one sample to 100, 1,000 and 10,000 devices | Device-count scaling, append-cache effects and global lookup bottlenecks |
| `network` | 100 small devices, sequential vs. pipelined reads, one 6,000-sample device and mixed traffic | End-to-end TCP latency, request pipelining, response splitting and mixed-load progress |

Run only the storage or network benchmarks:

```bash
cargo bench -p soil-core --bench storage -- --quick
cargo bench -p soil-core --bench file_storage
cargo bench -p soil-core --bench file_storage_scaling
cargo bench -p soil-core --bench network
```

The scaling target's 10,000-device cases intentionally take several minutes and create and remove 10,000 device directories per iteration. Run a single size while iterating, for example with the Criterion filter `1000_devices`.

## Normalized-name fast path

Environment: Rust 1.100.1, Linux 6.18.62 x86_64, Intel Xeon Platinum 8581C at 2.30 GHz, Criterion 0.5.1 and the optimized bench profile. Two alternating baseline and optimized runs used 30 measured samples, two seconds of warmup and four seconds of measurement per workload:

```bash
cargo bench -p soil-core --bench codec -- --sample-size 30 --warm-up-time 2 --measurement-time 4
```

Name normalization now returns an already NFC-normalized string without running the normalization iterator again. Decomposed names still use the same NFC normalization as before. Central Criterion estimates were:

| Workload | `main` run 1 / run 2 | Optimized run 1 / run 2 | Reduction |
| --- | ---: | ---: | ---: |
| Decode one small message | 672.64 / 678.89 ns | 203.41 / 206.71 ns | 69.6–69.8% |
| Decode 1,000 nested samples | 870.54 / 831.71 µs | 484.57 / 477.53 µs | 42.6–44.3% |

The corresponding encode workloads remained within their run-to-run noise. These are preliminary single-environment measurements, not a universal performance guarantee.

## Sorted binary-tree fast paths

Environment: Rust 1.100.1, Linux 6.18.62 x86_64, Intel Xeon Platinum 8581C at 2.30 GHz, Criterion 0.5.1 and the optimized bench profile. Three alternating baseline and optimized pairs were pinned to one CPU with `taskset -c 0`. Each workload used 30 measured samples, two seconds of warmup and four seconds of measurement. The new benchmark case was applied unchanged to both revisions for the comparison:

```bash
taskset -c 0 cargo bench -p soil-core --bench codec -- flat_1000 --sample-size 30 --warm-up-time 2 --measurement-time 4
```

The encoder now checks for nondecreasing timestamp order and allocates and sorts a temporary sample list only when required. The decoder constructs the tree directly only for strictly increasing, unique timestamps; all other inputs retain the existing duplicate resolution and name normalization. Tests cover identical wire output for unsorted input, duplicate resolution and child-name normalization. Central Criterion estimates were:

| Workload | `main` run 1 / 2 / 3 | Optimized run 1 / 2 / 3 | Reduction |
| --- | ---: | ---: | ---: |
| Encode one leaf with 1,000 samples | 79.487 / 79.125 / 79.431 µs | 78.283 / 72.301 / 75.712 µs | 1.5–8.6% |
| Decode one leaf with 1,000 samples | 481.37 / 495.37 / 477.21 µs | 461.44 / 454.71 / 460.94 µs | 3.4–8.2% |

The existing 40-children-by-25-samples case did not show a consistent direction across runs, so no improvement is claimed for that layout. These are preliminary single-environment measurements, not a universal performance guarantee.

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

## Local file-storage sanity check

Environment: the same Rust 1.100.1, Linux x86_64, Intel Xeon Platinum 8581C and Criterion 0.5.1 setup as above, optimized bench profile. The command used one second of warmup, two seconds of measurement and ten samples per workload, so these are preliminary local values rather than robust performance claims.

| Workload | Mean time |
| --- | ---: |
| Batch append of 1,000 samples | 1.9533 ms |
| Append one sample to 999 existing samples | 1.4458 ms |
| Query all 1,000 samples | 1.7561 ms |
| Backfill one sample and rewrite 1,000 samples | 2.5226 ms |

Run with `cargo bench --bench file_storage -- --warm-up-time 1 --measurement-time 2 --sample-size 10`. Filesystem, hardware and Criterion settings significantly affect these values.

### Segmented file-storage sanity check

A later run used the same environment and Criterion version with one second of warmup, one second of measurement and ten samples per workload:

```bash
cargo bench -p soil-core --bench file_storage -- --warm-up-time 1 --measurement-time 1 --sample-size 10
```

The segmented cases use a 256-byte soft limit and timestamps one millisecond apart, producing many files to stress segment overhead. Temporary directory cleanup is returned outside the timed routine. These are preliminary local values, not robust performance claims or a recommended production limit.

| Workload | Single file | Segmented, 256 bytes |
| --- | ---: | ---: |
| Batch append of 1,000 samples | 1.0887 ms | 26.938 ms |
| Append one sample to 999 existing samples | 427.77 µs | 758.82 µs |
| Query all 1,000 samples | 799.72 µs | 12.133 ms |
| Query newest 100 samples | not separately measured | 2.3594 ms |
| Backfill one sample | 1.3488 ms | 2.2642 ms |

The selective segmented read takes about one fifth of the segmented full-read time in this layout, and backfill avoids rewriting all 1,000 samples. The same small-limit layout makes batch append and full reads substantially more expensive because of file creation, directory and per-file decoding overhead. Segmentation is therefore a workload-dependent trade-off, not a universal speedup; larger realistic limits and longer controlled runs remain performance-work items.

### Durability policy sanity check

Environment: Rust 1.100.1, Linux 6.18.62 x86_64, five Intel Xeon Platinum 8581C CPUs at 2.30 GHz, Criterion 0.5.1 and the optimized bench profile. The command used one second of warmup, one second of measurement and ten samples per workload:

```bash
cargo bench -p soil-core --bench file_storage -- durability_ --warm-up-time 1 --measurement-time 1 --sample-size 10
```

Setup and temporary directory cleanup are returned outside the timed routine. Central estimates were:

| Workload | `BestEffort` | `SyncFiles` | `SyncFilesAndDirectories` |
| --- | ---: | ---: | ---: |
| Append one sample to 999 existing samples | 445.53 µs | 1.7236 ms | 1.5836 ms |
| Backfill one sample and rewrite 1,000 samples | 1.5569 ms | 2.9437 ms | 6.2192 ms |

These are preliminary single-environment values with recorded outliers, not statistically robust production guidance. The two sync append results do not support a reliable ranking between file-only and file-plus-directory syncing. The backfill case shows the additional cost of directory synchronization more clearly. `BestEffort` retains the previous default behavior; these measurements are not crash or power-loss tests.

### Realistic file-storage baseline

Environment: Rust/Cargo 1.100.1, Linux 6.18.62 x86_64 with five Intel Xeon Platinum 8581C CPUs at 2.30 GHz, Criterion 0.5.1 and the optimized bench profile. Each case uses 30 measured samples with two seconds of warmup and two seconds of measurement. Setup and temporary directory cleanup are outside the timed routine. The target contains these settings as defaults:

```bash
cargo bench -p soil-core --bench file_storage_baseline
```

The recorded run used the equivalent explicit `--warm-up-time 2 --measurement-time 2 --sample-size 30` arguments. All timestamps are one millisecond apart. The actual layouts were:

| Workload | Unlimited | 4 KiB | 64 KiB | 1 MiB |
| --- | ---: | ---: | ---: | ---: |
| One history with 10,000 samples | 1 file | 38 files | 3 files | 1 file |
| 100 devices with 300 samples each | 100 files | 200 files | 100 files | 100 files |

Central Criterion time estimates from the recorded run:

| Operation | Unlimited | 4 KiB | 64 KiB | 1 MiB |
| --- | ---: | ---: | ---: | ---: |
| Batch append of 10,000 samples | 3.7408 ms | 20.735 ms | 4.7342 ms | 3.5336 ms |
| Append one sample to 10,000 existing samples | 496.99 µs | 688.58 µs | 487.62 µs | 500.35 µs |
| Query all 10,000 samples | 2.4826 ms | 9.1393 ms | 2.8909 ms | 2.5960 ms |
| Query newest 100 samples | 1.9811 ms | 1.3109 ms | 912.68 µs | 1.9392 ms |
| Backfill one older sample | 3.6643 ms | 2.2261 ms | 2.8038 ms | 3.4120 ms |
| Append once to each of 100 devices, total | 42.719 ms | 42.705 ms | 41.136 ms | 41.836 ms |

The 100-device row is the total for 100 writes, approximately 411–427 µs per append. The main observations are:

- The 64 KiB selective read is about **54% faster** than unlimited, and 4 KiB about **34% faster**. The 1 MiB case still has only one file and therefore does not measure a multi-segment read.
- Backfill takes about **39% less time at 4 KiB** and **23% less at 64 KiB** than rewriting the unlimited file.
- The 4 KiB full read takes about **3.68× as long**, and its batch append about **5.54× as long**, as unlimited. At 64 KiB these operations are approximately 16% and 27% slower, respectively.
- Single-appends and the 100-device totals are comparatively close and include outliers. They do not support a universal winner or a claim that segmentation is always beneficial.

These are preliminary single-environment measurements, not cross-language results or statistically robust production guidance. The next optimization increment should use this target for before/after comparisons, especially for repeated sorting/cloning, directory enumeration and append-cache overhead. This baseline change does not optimize the implementation.

### File-read selection optimization

The file backend now selects from its already canonicalized, deduplicated segments with binary interval bounds and clones only returned samples. The general Memory/Remote selection is unchanged, as is the initial canonicalization required for manually edited files. The same 30-sample benchmark settings were used before and after the change.

| Operation | Before | After | Central change |
| --- | ---: | ---: | ---: |
| Unlimited, query all 10,000 | 2.4826 ms | 2.2809 ms | −8.1% |
| Unlimited, query newest 100 | 1.9811 ms | 1.8054 ms | −8.9% |
| 4 KiB, query all 10,000 | 9.1393 ms | 9.2898 ms | +1.6%, within noise |
| 4 KiB, query newest 100 | 1.3109 ms | 1.3348 ms | +1.8%, within noise |
| 64 KiB, query all 10,000 | 2.8909 ms | 2.7322 ms | −5.5% |
| 64 KiB, query newest 100 | 912.68 µs | 796.66 µs | −12.7% |
| 1 MiB, query all 10,000 | 2.5960 ms | 2.3484 ms | −9.5% |
| 1 MiB, query newest 100 | 1.9392 ms | 1.7767 ms | −8.4% |

A repeated optimization run showed lower central read times in most cases; the 4 KiB results remained inside their original noise intervals. These are central-estimate ratios, not a formal significance claim. Append, backfill and device workloads were not changed by this patch and varied substantially between runs, so those variations are not attributed to the read optimization. The following append optimization evaluates the remaining directory enumeration and cache overhead.

### Append newest-segment lookup

Append and append-cache initialization now find the newest segment in one linear directory pass instead of allocating and sorting the complete segment list. Sorted lists are still built for reads and backfills, and external canonical segment additions still invalidate the append cache. Public APIs and file formats are unchanged.

Three optimized runs used the same 30-sample settings as the immediate `main` baseline. Central estimates for the 4 KiB case with 38 history files and 200 device files were:

| Operation | `main` | Run 1 | Run 2 | Run 3 |
| --- | ---: | ---: | ---: | ---: |
| Batch append of 10,000 samples | 21.471 ms | 19.967 ms | 20.416 ms | 20.381 ms |
| Append one sample to 10,000 existing samples | 773.75 µs | 754.74 µs | 684.86 µs | 706.48 µs |
| Append once to each of 100 devices, total | 44.329 ms | 42.053 ms | 41.076 ms | 43.096 ms |

The optimized central values are approximately 5–7% lower for batch append, 3–12% lower for single append, and 3–7% lower for the 100-device total. Other limits and unchanged read/backfill workloads varied too much between runs for a reliable conclusion, so no improvement is claimed for them. These remain preliminary local measurements rather than a universal performance guarantee.

### Primitive file-write roundtrips

File writes still encode every sample and normalize each timestamp with the same file-seconds conversion. Null, integer, double, string, data and path values now clone the value instead of decoding their own output; lists and maps retain the full decode for nested name normalization. Public APIs and file formats are unchanged.

Three baseline and five optimized runs used the same 30-sample settings, including two immediately alternating A/B pairs. Central Criterion estimates ranged as follows:

| Configuration | Baseline, three runs | Optimized, five runs |
| --- | ---: | ---: |
| Unlimited, batch append of 10,000 | 3.7074–3.8033 ms | 2.3104–2.9553 ms |
| 4 KiB, batch append of 10,000 | 20.128–20.801 ms | 19.085–19.747 ms |
| 64 KiB, batch append of 10,000 | 4.6039–5.0218 ms | 3.3622–3.9221 ms |
| 1 MiB, batch append of 10,000 | 3.4749–3.7658 ms | 2.4114–3.2255 ms |

The ranges do not overlap. In the two alternating control pairs, central reductions were 33.1–39.3% unlimited, 3.3–6.1% at 4 KiB, 23.2–33.0% at 64 KiB and 14.6–27.6% at 1 MiB. Single-sample appends and 100-device totals remained inconsistent across configurations and controls, so no improvement is claimed for those workloads. These remain preliminary local measurements rather than cross-language results or a universal performance guarantee.

### Many-device append scaling

The `file_storage_scaling` target measures one append per device with unlimited file size. Cold cases start with empty storage; warm cases first write one sample per device and therefore start with an existing file and a populated append cache. Each case uses ten measured samples, one second of warmup and two seconds of measurement. Setup and temporary-directory cleanup are outside the timed routine, and `BatchSize::LargeInput` avoids retaining multiple large setups.

```bash
cargo bench -p soil-core --bench file_storage_scaling -- --warm-up-time 1 --measurement-time 2 --sample-size 10
```

Central Criterion estimates from the recorded run were:

| Devices | Cold total | Cold per append | Warm total | Warm per append |
| --- | ---: | ---: | ---: | ---: |
| 100 | 62.684 ms | 626.84 µs | 43.771 ms | 437.71 µs |
| 1,000 | 627.94 ms | 627.94 µs | 430.07 ms | 430.07 µs |
| 10,000 | 6.2583 s | 625.83 µs | 4.3780 s | 437.80 µs |

Per-append time remains nearly constant as device count grows: 625.83–627.94 µs cold and 430.07–437.80 µs warm. Total time therefore scales approximately linearly, with no visible superlinear cost from the global `BTreeMap` append cache. A warm cache lowers total time by about 30–32% in this layout, but the warm path still performs per-device directory and file operations.

These measurements do not justify replacing the append-cache map with a `HashMap`; such a change would address only a small constant-cost candidate, not an observed scaling bottleneck. Per-device directory enumeration and file handling are the next candidates to measure. This is a preliminary single-environment result with ten samples per case, not a universal performance guarantee.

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

## Matched Python/Java/Swift/Rust results

`conformance/benchmark_compare.py` runs the same six scenarios against each implementation with its own client and host over loopback TCP; these are not cross-direction measurements. The recorded run used Rust 1.100.1 in release mode, Python 3.12.14 with core commit `3280d33ad2a07d6b7b029e5cdb93ddae01ed0d0d`, Temurin Java 21.0.13.1 with core commit `6f9a8c58af368121e0b4f2bdd3a96d84b579ffd9`, Swift 6.2.3 in release mode with core commit `cf9d6bb829a82833543585f516d1a74b57c6890b`, and Linux 6.18.62 x86_64 on an Intel Xeon Platinum 8581C at 2.30 GHz. It used 15 measured iterations and 3 warmup iterations per scenario.

All four runners used identical paths, integer values, whole-second timestamps and write chunks, `TCP_NODELAY` on client and server sockets, and connection setup/teardown inside the measured region. In the flat `large` scenario at 6,000 samples, every response strategy produced two messages split into 5,957 + 43 samples, not 6,000 independent messages. The Swift runner uses a custom splitter because the reference `DataMessageSplitter` emits one message per sample. `nested_large` distributes 6,000 samples over 40 children with 128-sample write chunks per child; every runner verifies the total, child count and per-child counts. Cells below show mean / p95 in milliseconds.

| Scenario | Python mean / p95 | Java mean / p95 | Swift mean / p95 | Rust mean / p95 |
| --- | ---: | ---: | ---: | ---: |
| 100 small devices, sequential write/read | 36.573 / 41.583 ms | 61.924 / 104.941 ms | 50.585 / 50.691 ms | 5.052 / 5.280 ms |
| 6,000 samples, chunked write and read | 145.489 / 172.035 ms | 12.791 / 15.428 ms | 50.654 / 50.806 ms | 4.446 / 5.152 ms |
| 6,000 samples over 40 children, chunked write and read | 148.230 / 159.731 ms | 17.726 / 20.597 ms | 50.729 / 50.968 ms | 3.795 / 4.603 ms |
| Mixed 48 small devices and 6,000 large samples | 163.219 / 176.868 ms | 29.951 / 36.239 ms | 50.686 / 51.268 ms | 6.811 / 7.511 ms |
| 100 sequential reads after identical writes | 34.987 / 37.004 ms | 45.918 / 74.518 ms | 54.429 / 102.608 ms | 5.556 / 11.290 ms |
| 100 pipelined reads after identical writes | 31.505 / 46.254 ms | 15.481 / 18.865 ms | 50.849 / 52.228 ms | 1.637 / 1.821 ms |

Mean elapsed-time factors against Rust are:

| Scenario | Python/Rust | Java/Rust | Swift/Rust |
| --- | ---: | ---: | ---: |
| 100 small devices, sequential write/read | 7.24× | 12.26× | 10.01× |
| 6,000 samples, chunked write and read | 32.72× | 2.88× | 11.39× |
| 6,000 samples over 40 children, chunked write and read | 39.06× | 4.67× | 13.37× |
| Mixed 48 small devices and 6,000 large samples | 23.96× | 4.40× | 7.44× |
| 100 sequential reads after identical writes | 6.30× | 8.26× | 9.80× |
| 100 pipelined reads after identical writes | 19.24× | 9.46× | 31.06× |

Important comparability limits are:

- Rust pipelining is capped at 64 in-flight requests, while the Python, Java and Swift runners start all 100 reads concurrently.
- The Java test host serializes incoming messages and uses synchronous storage joins. This is harness behavior, not a statement about production Java concurrency.
- The Swift test host also serializes incoming messages and uses `InMemorySynchronousStorage`; the production Swift `HostedStorage` explicitly processes messages concurrently.
- The pinned Swift `SystemSocket` uses a 50 ms poll interval. `TcpServer.stop()` can therefore add approximately 50 ms, occasionally 100 ms, to every measured iteration and mask small-workload differences. These values include real test-harness teardown overhead, not just SOIL message processing.
- Actor models, storage algorithms, response collection, connection lifecycle, compiler optimizations and hardware all affect the results.

These are preliminary single-environment measurements, not a universal language ranking. The raw data can be regenerated with `--json-out`; CI runs only correctness smoke tests and has no performance-ratio threshold.

## Remaining cross-language matrix

The shared matrix now covers the pinned Python, Java, Swift and Rust references for the six network workloads above. Additional workloads and measurements remain open:

- fragmented frames
- subscriber fan-out and slow-receiver isolation
- additional hardware, longer runs and cross-direction measurements

No universal cross-language performance winner is claimed beyond the documented scenario results.
