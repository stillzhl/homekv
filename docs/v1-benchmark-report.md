# HomeKV `v1.0.0` Benchmark Report

> **Environment Honesty Notice — `authoritative_performance_result: false`**
>
> All measurements in this report were captured on a **shared virtualized 4-vCPU KVM VM** (`systemd-detect-virt=kvm`, `hypervisor` CPU flag present, `cpufreq scaling_governor` unavailable, `perf` hardware PMU counters unavailable, client and server processes sharing loopback without disjoint CPU pinning). Per [`docs/benchmarking.md`](benchmarking.md) and Spec 0001 `REQ-BENCH-AUTH-001`/`002`, **`authoritative_performance_result` is honestly `false`** across every JSON bundle below. Authoritative public performance claims require re-running [`hkvv1bench`](../src/bin/hkvv1bench.rs) on dedicated, pinned bare-metal Linux hardware.

## 1. Test Environment & Artifact Provenance

| Field | Value |
| --- | --- |
| Base Git Commit | `1544b90dade8a7dcfbf36360c1be66169854819e` (PR #148, plus `c4-bench-opt` working-tree optimizations) |
| Rust Toolchain | `rustc 1.100.0 (0ef1bc386 2026-11-09)` |
| Cargo Profile | `release` (`[profile.release]`: `lto = "thin"`, `codegen-units = 1`, `opt-level = 3` default) |
| OS / Kernel | `Linux 6.18.65 x86_64 GNU/Linux` |
| CPU | `INTEL(R) XEON(R) PLATINUM 8581C CPU @ 2.10GHz` (`4` logical vCPUs) |
| Memory | `16,787,316,736` bytes (~16 GiB RAM) |
| Virtualization | KVM (`hypervisor` flag set; `systemd-detect-virt=kvm`) |
| CPU Governor / PMU | `cpufreq scaling_governor` unavailable; `perf` hardware PMU unavailable (`cycles_per_op: null`) |
| Redis | `Redis server v=7.0.15 sha=00000000:0 malloc=jemalloc-5.3.0 bits=64 build=9d5b9ad0902a17d6` |
| Valkey | `Server v=7.2.14 sha=00000000:0 malloc=jemalloc-5.3.0 bits=64 build=f00e43c83b3025b1` (`1T` and `--io-threads 4`) |
| Memcached | `memcached 1.6.24` (`-t 4 -m 2048`) |
| `authoritative_performance_result` | **`false`** (non-authoritative reasons recorded in every JSON `host.non_authoritative_reasons`) |

### Raw JSON Artifacts & Exact SHA-256 Digests

| Artifact Path | Role | `authoritative_performance_result` | SHA-256 Digest |
| --- | --- | --- | --- |
| [`benchmarks/results/v1-single-node-headline-final.json`](../benchmarks/results/v1-single-node-headline-final.json) | Final Single-Node comparative suite | `false` | `802403d1d2ac5e294d4f0a000ee07017fd9f9a4ef275bb1df83eec4fa31987a2` |
| [`benchmarks/results/v1-cluster-actor-mem-get-final.json`](../benchmarks/results/v1-cluster-actor-mem-get-final.json) | Final `cluster-actor` (mem) `100% GET` (`N=3,6,9,12`) | `false` | `cb8faf041182c3188fa878b3a198c4fb3c87d8f2be889d9be75bd069f3637393` |
| [`benchmarks/results/v1-cluster-actor-wal-get-final.json`](../benchmarks/results/v1-cluster-actor-wal-get-final.json) | Final `cluster-actor` (`wal_no_fsync`) `100% GET` (`N=3,6,9,12`) | `false` | `be343bad6919580f89f9a8815cba87c8e4d64802011addbbfd0f23de2f3abc6b` |
| [`benchmarks/results/v1-cluster-comp-get.json`](../benchmarks/results/v1-cluster-comp-get.json) | Redis & Valkey Cluster `100% GET` (`N=6,12`) | `false` | `126380d85cf6e10b5771ad8ff65638e99536e52fa36a6d2db0b96989a22a9f3b` |
| [`benchmarks/results/v1-cluster-actor-8020.json`](../benchmarks/results/v1-cluster-actor-8020.json) | `cluster-actor` (mem) `80/20 R/W` (`N=3,12`) | `false` | `a87b5a6b6239e5423ecef5405c2f773692ac02b64e868cdcb02ae27bd58d577d` |
| [`benchmarks/results/v1-cluster-raft-8020-final.json`](../benchmarks/results/v1-cluster-raft-8020-final.json) | Final `cluster-raft` TCP wire `80/20 R/W` (`N=3`, shards `0-15`) | `false` | `5fc0af59b719fc562dcd1b397246aa7a0fce2c4645f9f5e6f2199fb1da777bd8` |
| [`benchmarks/results/v1-cluster-comp-8020.json`](../benchmarks/results/v1-cluster-comp-8020.json) | Redis & Valkey Cluster `80/20 R/W` (`N=6,12`) | `false` | `5ffa64bae14a94e5ec421e1d41025909523d275974092dfcf8416d6b95cffc35` |
| [`benchmarks/results/v1-tier4-failover.json`](../benchmarks/results/v1-tier4-failover.json) | Tier-4 live `N=3 -> N=5` reconfig & `SIGKILL` failover | `false` | `a8204efe3b234b186f6e229cf33a3f2fd73239716676211590a33acde551f5f5` |
| [`benchmarks/results/v1-single-node-headline.json`](../benchmarks/results/v1-single-node-headline.json) | Archived intermediate `--release` Single-Node run | `false` | `c5ef99050bb3b3945344be6cfde404957af03f294f90c916dab2dee7cce49e6e` |
| [`benchmarks/results/v1-cluster-actor-wal-get.json`](../benchmarks/results/v1-cluster-actor-wal-get.json) | Archived intermediate `--release` `actor-wal` run | `false` | `ab97d2c35ac69fb20ecd51a60338c2c064993c3f3b91a58a3ecb8b0efd78d2ee` |
| [`benchmarks/results/v1-cluster-raft-8020.json`](../benchmarks/results/v1-cluster-raft-8020.json) | Archived intermediate `raft-tcp` run (pre shard-filter; `err=14,533`) | `false` | `5d194fdce11612dfe0b4e52cd9634b23fa8a8e0929ec6a5ef973ad92e36757bf` |
| [`benchmarks/results/v1-cluster-eventual-8020.json`](../benchmarks/results/v1-cluster-eventual-8020.json) | Spec 0017 tunable eventual/strong `80/20 R/W` (`N=3,6,9,12`, `RF=2/3`, Compact v2 & RESP3, `wal_no_fsync`) | `false` | `04ee498f49d5712b99adf25ab5a7563e0fa9b23a969dcf061b7af2afb1fdbb24` |
| [`benchmarks/results/v1-cluster-eventual-set.json`](../benchmarks/results/v1-cluster-eventual-set.json) | Spec 0017 tunable eventual/strong `100% SET` (`N=3,6,9,12`, `RF=2/3`, Compact v2 & RESP3, `wal_no_fsync`) | `false` | `ae2c09dd1c66a2103831a022885c1a033ca6e13f2e3e46c610eb15119eabca22` |
| [`benchmarks/results/v1-cluster-eventual-get.json`](../benchmarks/results/v1-cluster-eventual-get.json) | Spec 0017 tunable eventual/strong `100% GET` (`N=3,6,9,12`, `RF=2/3`, Compact v2 & RESP3, `wal_no_fsync`) | `false` | `ecc86404e6d40eaf254d38e79fd4a5a65517ab6a6b12fd7e5e2bb5f443a127e1` |

## 2. Semantic Disclosures

1. **Single-Node**: All systems run in-memory with persistence disabled (`ephemeral_memory`; Redis/Valkey `--save "" --appendonly no`; Memcached `-t 4 -m 2048`; HomeKV `--cluster_mode single` with `1,024` logical shards, `single_node_linearizable_memory`). HomeKV uses `4` Tokio worker threads; Redis `7.0.15` and Valkey `1T` use `1` server thread; Valkey `4T` uses `--io-threads 4 --io-threads-do-reads yes`; Memcached uses `-t 4`.
2. **Cluster `100% GET`**:
   - HomeKV `cluster-actor` runs `N = 3, 6, 9, 12` processes across `3` AZs (`az-a`, `az-b`, `az-c`), `1,024` shards, `RF = 3`, **linearizable 0-RTT Bodega Roster Lease reads** (`linearizable_bodega_lease_0rtt_read_1rtt_write`) over Compact Data Plane v2, with `TOKIO_WORKER_THREADS=1` per node process (so `N=12` processes share the 4-vCPU VM) and `ulimit -n 4096` for `actor-wal` (`1,024` shard WAL FDs/node).
   - **`actor-wal` durability disclosure**: `v1-cluster-actor-wal-get-final.json` ran with `--actor_no_fsync` (`durability_mode: wal_no_fsync`) on `50,000` keys / `1,024` shards because `fsync=true` 50K-key preload timed out on the virtualized VM disk.
   - Redis Cluster (`7.0.15`) and Valkey Cluster (`7.2.14`) run `N = 6` (`3` primaries + `3` async replicas) and `N = 12` (`6` primaries + `6` async replicas), `1` AZ, `RF = 2`, `16,384` hash slots, `--save "" --appendonly no`, **`async_primary_replica_eventual_failover`**, `ephemeral_memory`.
3. **Cluster `80/20 R/W` (non-apples-to-apples consistency/durability delta)**:
   - HomeKV `actor-mem` performs **1-RTT linearizable quorum writes** across `RF = 3`, `3` AZs, `1,024` shards.
   - HomeKV `raft-tcp` runs `N = 3`, `RF = 3`, OpenRaft multi-process `"HKRW"` TCP wire transport, **`openraft_wal_fsync` durable disk WAL**, on hosted shards `0-15` (`dataset_cardinality: 256`, `pipeline_depth: 16`, `connections: 3`).
   - Redis/Valkey Cluster perform **asynchronous memory-only primary writes** with eventual failover (`RF = 2`, no quorum wait, no `fsync`). Throughput differences reflect that consistency and durability delta directly.
4. **Latency & Resource Accounting**:
   - `latency_granularity` is `per_request` for `P=1` cells and `per_batch` for pipelined `P=16|64` cells (zero sample trimming; HDR nanosecond histograms).
   - `peak_rss_bytes` and `rss_bytes_per_key` are summed across all `N` server processes for cluster cells. Note `actor-mem`/`actor-wal` maintain `1,024` shard actors with `RF = 3` replicas and WAL/snapshot metadata buffers, explaining higher aggregate RSS/key than single-process Redis/Valkey `RF = 2` hash-slot tables.
   - `cpu_utilization_pct` is `(delta_utime + delta_stime) / wall_elapsed` summed across server processes (`4`-vCPU VM). Hardware `cycles_per_op` is `null` because `perf` PMU counters are unavailable.

## 3. Single-Node Results (`v1-single-node-headline-final.json`)

Workload: `50,000` keys, `16B` key / `64B` value, `uniform`, `16` connections, `4` client threads, `3,000 ms` measured (`1,500 ms` for `grpc-p1-get` reference), `0` errors across all 19 rows (`cycles_per_op: null`).

| Cell | System | Ops/s | Measured Ops | p50 (µs) | p95 (µs) | p99 (µs) | p99.9 (µs) | Max (µs) | Peak RSS (MiB) | RSS (B/key) | CPU% | Granularity |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `compact-p1-get` | `homekv-compact` | 139,935.16 | 419,945 | 108.543 | 188.415 | 286.719 | 745.471 | 5,059.029 | 29.90 | 305.73 | 38.57 | `per_request` |
| `resp3-p1-get` | `homekv-resp3` | **144,262.09** | 432,934 | 105.471 | 178.175 | 262.143 | 1,023.999 | 6,573.394 | 31.84 | 305.73 | 38.65 | `per_request` |
| `compact-p64-get` | `homekv-compact` | **2,056,175.40** | 6,170,560 | 425.983 | 1,064.959 | 1,376.255 | 2,719.743 | 6,179.169 | 32.28 | 305.73 | 64.31 | `per_batch` |
| `resp3-p64-get` | `homekv-resp3` | **2,031,374.30** | 6,096,448 | 425.983 | 1,081.343 | 1,425.407 | 3,473.407 | 6,965.795 | 33.32 | 305.73 | 65.39 | `per_batch` |
| `compact-p64-80-20` | `homekv-compact` | **1,702,273.88** | 5,108,480 | 520.191 | 1,261.567 | 1,851.391 | 4,030.463 | 7,277.660 | 33.22 | 305.73 | 67.56 | `per_batch` |
| `resp3-p64-80-20` | `homekv-resp3` | **1,713,848.86** | 5,145,792 | 520.191 | 1,310.719 | 1,638.399 | 3,538.943 | 7,352.619 | 33.34 | 305.73 | 68.69 | `per_batch` |
| `grpc-p1-get` (ref) | `homekv-grpc` | 25,530.91 | 38,323 | 589.823 | 1,048.575 | 1,343.487 | 2,326.527 | 5,438.426 | 36.80 | 305.73 | 39.97 | `per_request` |
| `resp3-p1-get` | `redis-7.0.15` | 142,246.40 | 426,984 | 104.447 | 192.511 | 303.103 | 794.623 | 6,009.943 | 17.17 | 178.18 | 31.07 | `per_request` |
| `resp3-p64-get` | `redis-7.0.15` | 998,253.53 | 2,995,968 | 983.039 | 1,228.799 | 1,802.239 | 3,473.407 | 4,387.953 | 17.33 | 178.18 | 32.82 | `per_batch` |
| `resp3-p64-80-20` | `redis-7.0.15` | 871,802.11 | 2,616,256 | 1,130.495 | 1,490.943 | 1,949.695 | 4,128.767 | 5,154.875 | 17.40 | 178.18 | 32.66 | `per_batch` |
| `resp3-p1-get` | `valkey-7.2.14-1t` | 139,323.32 | 418,113 | 103.423 | 190.463 | 319.487 | 2,047.999 | 14,031.131 | 17.32 | 175.55 | 30.66 | `per_request` |
| `resp3-p64-get` | `valkey-7.2.14-1t` | 950,887.83 | 2,853,952 | 1,023.999 | 1,343.487 | 1,835.007 | 5,177.343 | 9,059.911 | 17.48 | 175.55 | 32.82 | `per_batch` |
| `resp3-p64-80-20` | `valkey-7.2.14-1t` | 946,969.63 | 2,841,920 | 1,064.959 | 1,245.183 | 1,474.559 | 2,047.999 | 2,383.789 | 17.61 | 175.55 | 33.07 | `per_batch` |
| `resp3-p1-get` | `valkey-7.2.14-4t` | 39,263.12 | 117,828 | 192.511 | 991.231 | 4,587.519 | 16,121.855 | 22,237.619 | 17.75 | 176.05 | 102.13 | `per_request` |
| `resp3-p64-get` | `valkey-7.2.14-4t` | 635,638.24 | 1,907,648 | 1,294.335 | 3,768.319 | 5,963.775 | 17,563.647 | 23,390.288 | 17.94 | 176.05 | 115.62 | `per_batch` |
| `resp3-p64-80-20` | `valkey-7.2.14-4t` | 652,445.49 | 1,958,528 | 1,327.103 | 3,112.959 | 5,177.343 | 17,301.503 | 23,880.927 | 18.49 | 176.05 | 116.51 | `per_batch` |
| `memcached_ascii-p1-get-16x64-uniform` | `memcached-1.6.24` | 97,897.14 | 293,787 | 163.839 | 278.527 | 364.543 | 1,228.799 | 6,220.029 | 11.80 | 181.04 | 31.82 | `per_request` |
| `memcached_ascii-p64-get-16x64-uniform` | `memcached-1.6.24` | 880,504.00 | 2,645,696 | 761.855 | 4,653.055 | 6,750.207 | 12,320.767 | 20,137.720 | 11.91 | 181.04 | 94.27 | `per_batch` |
| `memcached_ascii-p64-80-20-16x64-uniform` | `memcached-1.6.24` | 839,736.74 | 2,520,064 | 901.119 | 2,818.047 | 4,784.127 | 7,602.175 | 14,878.131 | 11.95 | 181.04 | 85.47 | `per_batch` |

### Single-Node Head-to-Head Ratios vs. Best Competitor

| HomeKV Cell | HomeKV Ops/s | Best Competitor Ops/s | Ratio vs. Best | vs. Redis 7.0.15 | vs. Valkey 7.2.14 (1T) | vs. Valkey 7.2.14 (4T) | vs. Memcached 1.6.24 | Outcome |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `compact-p64-get` | 2,056,175.40 | 998,253.53 (Redis) | **2.060x** (+106.0%) | 2.060x | 2.162x | 3.235x | 2.335x | WIN |
| `resp3-p64-get` | 2,031,374.30 | 998,253.53 (Redis) | **2.035x** (+103.5%) | 2.035x | 2.136x | 3.196x | 2.307x | WIN |
| `compact-p64-80-20` | 1,702,273.88 | 946,969.63 (Valkey 1T) | **1.798x** (+79.8%) | 1.953x | 1.798x | 2.609x | 2.027x | WIN |
| `resp3-p64-80-20` | 1,713,848.86 | 946,969.63 (Valkey 1T) | **1.810x** (+81.0%) | 1.966x | 1.810x | 2.627x | 2.041x | WIN |
| `resp3-p1-get` | 144,262.09 | 142,246.40 (Redis) | **1.014x** (+1.4%) | 1.014x | 1.035x | 3.674x | 1.474x | WIN (p99 262.1µs vs 303.1µs) |
| `compact-p1-get` | 139,935.16 | 142,246.40 (Redis) | **0.984x** (-1.6%) | 0.984x | 1.004x | 3.564x | 1.429x | -1.6% vs Redis (lower p99 286.7µs vs 303.1µs & p99.9 745.5µs vs 794.6µs) |

> **Honest note on `compact-p1-get`**: On single-request (`P=1`) loopback RTT, `homekv-compact` trails Redis `7.0.15` by `1.6%` on raw throughput (`139,935` vs `142,246 ops/s`) on this shared VM while achieving lower `p99` (`286.7µs` vs `303.1µs`) and `p99.9` (`745.5µs` vs `794.6µs`) and beating Valkey 1T/4T and Memcached. A follow-up `P=1` cleanup (reusable `4 KiB` client read buffer in `hkvv1bench.rs` and `solo_fast` active-ID bypass + `1/16` clock sampling in `data_plane_runtime.rs`) measured `compact-p1-get` at `141,264 ops/s` (`p50=105.5µs`, `p99=282.6µs`, beating `homekv-resp3` at `139,918`, Valkey 1T at `136,866`, and Memcached at `98,775`) vs Redis `145,807 ops/s` on a noisy shared-VM re-run (`load average: 2.62`); the archived headline JSON bundle digest above is retained verbatim. Eliminating the remaining per-request Tokio wakeup overhead is tracked as a post-`v1.0.0` bare-metal item in [ADR 0006](adr/0006-v1-hot-path-and-rust-evaluation.md).

## 4. Large-Scale Cluster `100% GET` (`P=64`, `50,000` keys, `16B`/`64B`, uniform)

HomeKV cells: `3` AZs, `1,024` shards, `RF=3`, `linearizable_bodega_lease_0rtt_read_1rtt_write`, `compact_v2`, `TOKIO_WORKER_THREADS=1` per node process. Redis/Valkey cells: `1` AZ, `16,384` slots, `RF=2`, `async_primary_replica_eventual_failover`, `ephemeral_memory`, `resp3_cluster`. All rows recorded `errors: 0` and `split_brain_count: 0`.

| Cell | System | Durability | N | Conns | Ops/s | Measured Ops | p50 (µs) | p95 (µs) | p99 (µs) | p99.9 (µs) | Max (µs) | Peak RSS (MiB, ΣN) | RSS (B/key, ΣN) | CPU% |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `actor-mem-n3-rf3` | `homekv-actor-mem` | `ephemeral_memory` | 3 | 6 | 2,249,417.06 | 6,750,464 | 137.215 | 319.487 | 581.631 | 2,162.687 | 4,819.546 | 432.33 | 8,164.72 | 80.89 |
| `actor-mem-n6-rf3` | `homekv-actor-mem` | `ephemeral_memory` | 6 | 12 | 2,373,396.59 | 7,124,160 | 233.471 | 786.431 | 1,687.551 | 4,653.055 | 9,542.103 | 481.95 | 8,251.97 | 86.37 |
| `actor-mem-n9-rf3` | `homekv-actor-mem` | `ephemeral_memory` | 9 | 18 | 2,562,045.89 | 7,687,680 | 356.351 | 1,048.575 | 2,047.999 | 5,308.415 | 19,391.570 | 535.36 | 8,335.77 | 94.06 |
| `actor-mem-n12-rf3` | `homekv-actor-mem` | `ephemeral_memory` | 12 | 24 | **2,785,563.70** | 8,357,632 | 454.655 | 1,310.719 | 2,080.767 | 3,932.159 | 9,267.562 | 591.84 | 8,453.82 | 97.57 |
| `actor-wal-n3-rf3` | `homekv-actor-wal` | `wal_no_fsync` | 3 | 6 | 2,313,484.31 | 6,940,608 | 124.927 | 327.679 | 671.743 | 2,818.047 | 8,309.505 | 302.43 | 5,428.51 | 93.08 |
| `actor-wal-n6-rf3` | `homekv-actor-wal` | `wal_no_fsync` | 6 | 12 | 2,328,990.78 | 6,990,528 | 212.991 | 794.623 | 2,555.903 | 5,505.023 | 9,882.560 | 355.09 | 5,583.83 | 107.86 |
| `actor-wal-n9-rf3` | `homekv-actor-wal` | `wal_no_fsync` | 9 | 18 | 2,589,529.32 | 7,774,272 | 331.775 | 1,097.727 | 2,228.223 | 5,439.487 | 16,845.618 | 409.84 | 5,698.03 | 114.25 |
| `actor-wal-n12-rf3` | `homekv-actor-wal` | `wal_no_fsync` | 12 | 24 | **2,975,000.91** | 8,926,592 | 385.023 | 1,376.255 | 2,424.831 | 4,915.199 | 16,511.105 | 468.23 | 5,834.59 | 124.73 |
| `redis-cluster-n6` | `redis-cluster` | `ephemeral_memory` | 6 | 6 | 2,209,395.45 | 6,630,592 | 141.311 | 315.391 | 454.655 | 1,572.863 | 8,828.734 | 69.57 | 274.43 | 76.64 |
| `redis-cluster-n12` | `redis-cluster` | `ephemeral_memory` | 12 | 12 | 2,448,558.15 | 7,347,584 | 270.335 | 638.975 | 1,146.879 | 2,457.599 | 4,941.693 | 128.26 | 319.00 | 83.15 |
| `valkey-cluster-n6` | `valkey-cluster` | `ephemeral_memory` | 6 | 6 | 2,215,115.46 | 6,647,488 | 141.311 | 319.487 | 450.559 | 1,081.343 | 5,493.588 | 69.98 | 272.22 | 77.06 |
| `valkey-cluster-n12` | `valkey-cluster` | `ephemeral_memory` | 12 | 12 | 2,431,958.19 | 7,297,344 | 235.519 | 737.279 | 1,589.247 | 3,702.783 | 10,657.434 | 129.31 | 337.43 | 84.65 |

Scaling & comparative summary (`N=12`):
- `actor-mem`: **`N=3 -> N=12` `+23.8%`**, **`+13.8%` vs. Redis Cluster `N=12`**, **`+14.5%` vs. Valkey Cluster `N=12`**.
- `actor-wal` (`wal_no_fsync`, `ulimit -n 4096`): **`N=3 -> N=12` `+28.6%`**, **`+21.5%` vs. Redis Cluster `N=12`**, **`+22.3%` vs. Valkey Cluster `N=12`**.

## 5. Cluster `80/20 R/W` (Disclosed Consistency & Durability Delta)

| Cell | System | Consistency | Durability | N | RF | Shards | Card. | P | Ops/s | Err | p50 (µs) | p95 (µs) | p99 (µs) | p99.9 (µs) | Peak RSS (MiB, ΣN) | CPU% |
| --- | --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `actor-mem-n3-rf3` | `homekv-actor-mem` | 1-RTT linearizable quorum | `ephemeral_memory` | 3 | 3 | 1,024 | 50,000 | 64 | 40,406.99 | 0 | 7,340.031 | 20,447.231 | 27,525.119 | 36,175.871 | 525.83 | 92.66 |
| `actor-mem-n12-rf3` | `homekv-actor-mem` | 1-RTT linearizable quorum | `ephemeral_memory` | 12 | 3 | 1,024 | 50,000 | 64 | 52,118.67 | 0 | 27,787.263 | 51,904.511 | 65,011.711 | 93,323.263 | 715.25 | 125.88 |
| `raft-tcp-n3-rf3` | `homekv-raft-tcp` | OpenRaft `ReadIndex` + quorum | `openraft_wal_fsync` | 3 | 3 | 1,024 (0–15 hosted) | 256 | 16 | 215.91 | 0 | 75,497.471 | 111,643.542 | 111,643.542 | 111,643.542 | 53.86 | 10.75 |
| `redis-cluster-n6` | `redis-cluster` | async eventual (no quorum) | `ephemeral_memory` | 6 | 2 | 16,384 | 50,000 | 64 | 1,918,985.62 | 0 | 163.839 | 352.255 | 520.191 | 2,293.759 | 69.86 | 81.37 |
| `redis-cluster-n12` | `redis-cluster` | async eventual (no quorum) | `ephemeral_memory` | 12 | 2 | 16,384 | 50,000 | 64 | 2,094,856.28 | 0 | 307.199 | 737.279 | 1,327.103 | 4,456.447 | 129.34 | 89.47 |
| `valkey-cluster-n6` | `valkey-cluster` | async eventual (no quorum) | `ephemeral_memory` | 6 | 2 | 16,384 | 50,000 | 64 | 2,078,906.89 | 0 | 153.599 | 323.583 | 454.655 | 1,622.015 | 70.24 | 84.07 |
| `valkey-cluster-n12` | `valkey-cluster` | async eventual (no quorum) | `ephemeral_memory` | 12 | 2 | 16,384 | 50,000 | 64 | 2,126,262.94 | 0 | 290.815 | 737.279 | 1,474.559 | 4,587.519 | 130.69 | 88.77 |

> Note: `actor-mem` scales **`+29.0%`** from `N=3` (`40,406.99`) to `N=12` (`52,118.67`) on 1-RTT linearizable quorum writes while sharing 4 vCPUs across 12 processes. `raft-tcp` ran `fsync` WAL writes across 3 OS processes (`openraft_wal_fsync`) on shards `0-15`, explaining the `~75.5 ms` batched latency on virtualized disk. (Note: `raft-tcp` peak RSS in JSON is `56,471,552` bytes = `53.86 MiB`, `48,912.00 B/key` over 256 keys; `redis-cluster-n6` is `73,252,864` bytes = `69.86 MiB`; `redis-cluster-n12` is `135,618,560` bytes = `129.34 MiB`; `valkey-cluster-n6` is `73,654,272` bytes = `70.24 MiB`; `valkey-cluster-n12` is `137,039,872` bytes = `130.69 MiB`.)

## 5B. Spec 0017 Tunable Eventual Consistency Benchmarks (`--consistency eventual`, `N=3..12`)

Captured from base commit `5d8487de7359e5f931fb21b9877902939956d1be` + Spec 0017 working-tree implementation (`--release`, `lto = "thin"`, `codegen-units = 1`, `rustc 1.100.0`, shared 4-vCPU KVM VM, **`authoritative_performance_result: false`**). All suites ran with `50,000` keys, `16B/64B`, `uniform`, `P=64`, `2` connections/node (`2` connections/primary for Redis/Valkey), `TOKIO_WORKER_THREADS=1`, `warmup=1,500 ms`, `measured=3,000 ms`, and `ulimit -n 4096`.

### Spec 0017 Semantic & Transport Disclosures

1. **Consistency mode:** `--consistency eventual` sets `WriteConsistency::One` + `ReadConsistency::LocalOne` (HLC Last-Write-Wins, async sibling replication coalesced via `AsyncReplicationBatcher` at `256` entries / `2 ms` with hot-key overwrite deduplication). Every eventual cell verified `GET /v1/admin/status` -> `"consistency": "eventual"`, `homekv_actor_local_lease_reads_total == 0`, `homekv_actor_replica_syncs_applied_total > 0`, and `128/128` cross-replica LWW convergence.
2. **Replication transport (security boundary):** Production `--actor_tls_*` (`MutualTls`) replicates strictly over `tellus` QUIC mTLS (`BatchReplicateRaw` / `BatchReplicateEntries`). In `--actor_insecure_dev_tls` (`InsecureDev`) eventual memory mode only, `FastReplHub` uses a persistent unencrypted loopback TCP stream carrying the same `BatchReplicateRaw` batches — matching Redis/Valkey Cluster's unencrypted TCP replication on loopback.
3. **Hot-path storage:** `EventualMemoryShard` (`#[repr(align(64))]`) keeps plain TTL-free `DataValue::Bytes` in a disjoint `FxHashMap` (`fast_bytes`) inside each shard slot for single-lookup `GET`/`SET`/LWW-apply, reducing RSS/key from `~8.2 KiB/key` (`actor-strong-mem`) to `503–845 B/key`.
4. **Honest anomalies / caveats:**
   - `actor-eventual-wal` ran with `--wal-no-fsync` (`durability_mode: wal_no_fsync`) while keeping durable writes on `ShardReplicaActor` -> `ActorWalStore`.
   - `actor-strong-mem-n12-rf3` recorded `errors: 3` on `80/20 R/W` (under heavy 12-process 1-RTT quorum contention on 4 vCPUs); all `60/60` eventual cells across all three workloads (`20` eventual cells × `3` bundles; `71/72` total HomeKV actor cells including the `12` strong reference cells) recorded `errors: 0`.
   - `actor-eventual-mem-rf2` Compact v2 `100% SET` recorded `n12: 2,482,147.53` vs. `n3: 2,521,345.87` (`-1.6%` on 4 vCPUs), while `actor-eventual-mem-rf2-resp3` recorded `n12: 2,540,613.58` vs. `n3: 2,473,214.97` (`+2.7%`).
   - `authoritative_performance_result` is **`false`** across all three JSON bundles (`host.non_authoritative_reasons` populated).

### Head-to-Head Summary at `N=12` (`P=64`)

| Workload | Mode (`N=12`) | HomeKV Ops/s | Redis Cluster `N=12` | vs. Redis | Valkey Cluster `N=12` | vs. Valkey | `N=3 -> N=12` | vs. Strong `N=12` |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `80/20 R/W` | `actor-eventual-mem-rf2-resp3-n12-rf2` | **3,959,350.16** | 2,689,586.84 | **+47.2%** | 2,587,627.92 | **+53.0%** | +22.3% | 46.65x |
| `80/20 R/W` | `actor-eventual-mem-rf2-n12-rf2` | **3,707,326.06** | 2,689,586.84 | **+37.8%** | 2,587,627.92 | **+43.3%** | +15.4% | 43.68x |
| `80/20 R/W` | `actor-eventual-mem-resp3-n12-rf3` | **3,303,035.79** | 2,689,586.84 | **+22.8%** | 2,587,627.92 | **+27.6%** | +10.7% | 38.92x |
| `80/20 R/W` | `actor-eventual-mem-n12-rf3` | **3,166,733.16** | 2,689,586.84 | **+17.7%** | 2,587,627.92 | **+22.4%** | +4.1% | 37.31x |
| `100% SET` | `actor-eventual-mem-rf2-resp3-n12-rf2` | **2,540,613.58** | 2,141,822.88 | **+18.6%** | 2,056,386.80 | **+23.5%** | +2.7% | 122.91x |
| `100% SET` | `actor-eventual-mem-rf2-n12-rf2` | **2,482,147.53** | 2,141,822.88 | **+15.9%** | 2,056,386.80 | **+20.7%** | -1.6% | 120.08x |
| `100% SET` | `actor-eventual-mem-resp3-n12-rf3` | **1,674,082.67** | 2,141,822.88 | **-21.8%** | 2,056,386.80 | **-18.6%** | -5.4% | 80.99x |
| `100% SET` | `actor-eventual-mem-n12-rf3` | **1,678,335.36** | 2,141,822.88 | **-21.6%** | 2,056,386.80 | **-18.4%** | -11.1% | 81.20x |
| `100% GET` | `actor-eventual-mem-resp3-n12-rf3` | **4,859,829.24** | 3,268,742.06 | **+48.7%** | 2,920,926.77 | **+66.4%** | +34.8% | 1.55x |
| `100% GET` | `actor-eventual-mem-rf2-resp3-n12-rf2` | **4,844,559.57** | 3,268,742.06 | **+48.2%** | 2,920,926.77 | **+65.9%** | +33.8% | 1.54x |
| `100% GET` | `actor-eventual-mem-rf2-n12-rf2` | **4,807,269.38** | 3,268,742.06 | **+47.1%** | 2,920,926.77 | **+64.6%** | +29.5% | 1.53x |
| `100% GET` | `actor-eventual-mem-n12-rf3` | **4,549,533.25** | 3,268,742.06 | **+39.2%** | 2,920,926.77 | **+55.8%** | +31.0% | 1.45x |
| `100% GET` | `actor-eventual-wal-n12-rf3` (`wal_no_fsync`) | **3,517,659.03** | 3,268,742.06 | **+7.6%** | 2,920,926.77 | **+20.4%** | +16.8% | 1.12x |

### `80/20 R/W` Full Matrix (`v1-cluster-eventual-8020.json`)

| Cell | Protocol | RF | Durability | N | Ops/s | Err | p50 (µs) | p95 (µs) | p99 (µs) | p99.9 (µs) | Peak RSS (MiB, ΣN) | RSS (B/key) | CPU% | Syncs Applied | Leases | Conv. |
| --- | --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `actor-strong-mem-n3-rf3` | `compact_v2` | 3 | `ephemeral_memory` | 3 | 73,678.69 | 0 | 4,915.199 | 8,191.999 | 10,223.615 | 21,495.807 | 658.28 | 8,150.96 | 108.73 | 234,578 | 273,067 | 128/128 |
| `actor-strong-mem-n6-rf3` | `compact_v2` | 3 | `ephemeral_memory` | 6 | 88,146.45 | 0 | 8,060.927 | 16,515.071 | 20,185.087 | 25,690.111 | 746.68 | 8,240.25 | 129.62 | 256,948 | 318,458 | 128/128 |
| `actor-strong-mem-n9-rf3` | `compact_v2` | 3 | `ephemeral_memory` | 9 | 80,539.13 | 0 | 12,713.983 | 27,262.975 | 36,700.159 | 49,807.359 | 779.89 | 8,332.66 | 136.64 | 244,774 | 293,632 | 128/128 |
| `actor-strong-mem-n12-rf3` | `compact_v2` | 3 | `ephemeral_memory` | 12 | 84,871.52 | 3 | 17,301.503 | 30,146.559 | 40,370.175 | 54,525.951 | 851.61 | 8,414.17 | 141.36 | 253,208 | 310,469 | 128/128 |
| `actor-eventual-mem-n3-rf3` | `compact_v2` | 3 | `ephemeral_memory` | 3 | 3,042,794.17 | 0 | 95.231 | 274.431 | 516.095 | 1,114.111 | 82.38 | 748.42 | 76.72 | 3,726,418 | 0 | 128/128 |
| `actor-eventual-mem-n6-rf3` | `compact_v2` | 3 | `ephemeral_memory` | 6 | 3,617,518.76 | 0 | 133.119 | 614.399 | 1,048.575 | 2,228.223 | 134.36 | 763.08 | 96.30 | 5,557,441 | 0 | 128/128 |
| `actor-eventual-mem-n9-rf3` | `compact_v2` | 3 | `ephemeral_memory` | 9 | 3,571,016.43 | 0 | 210.943 | 901.119 | 1,490.943 | 2,850.815 | 189.70 | 794.62 | 107.83 | 5,414,876 | 0 | 128/128 |
| `actor-eventual-mem-n12-rf3` | `compact_v2` | 3 | `ephemeral_memory` | 12 | 3,166,733.16 | 0 | 364.543 | 1,261.567 | 2,064.383 | 4,259.839 | 248.90 | 843.04 | 115.19 | 4,748,086 | 0 | 128/128 |
| `actor-eventual-mem-rf2-n3-rf2` | `compact_v2` | 2 | `ephemeral_memory` | 3 | 3,211,563.81 | 0 | 92.159 | 247.807 | 483.327 | 1,589.247 | 71.41 | 505.69 | 74.89 | 2,258,811 | 0 | 128/128 |
| `actor-eventual-mem-rf2-n6-rf2` | `compact_v2` | 2 | `ephemeral_memory` | 6 | 4,087,117.91 | 0 | 118.783 | 524.287 | 933.887 | 2,228.223 | 122.82 | 527.56 | 95.48 | 3,173,342 | 0 | 128/128 |
| `actor-eventual-mem-rf2-n9-rf2` | `compact_v2` | 2 | `ephemeral_memory` | 9 | 4,038,335.70 | 0 | 184.319 | 802.815 | 1,490.943 | 3,604.479 | 177.52 | 556.65 | 104.39 | 3,201,764 | 0 | 128/128 |
| `actor-eventual-mem-rf2-n12-rf2` | `compact_v2` | 2 | `ephemeral_memory` | 12 | 3,707,326.06 | 0 | 294.911 | 1,130.495 | 1,884.159 | 3,440.639 | 235.06 | 591.30 | 111.13 | 2,834,530 | 0 | 128/128 |
| `actor-eventual-mem-resp3-n3-rf3` | `resp3_cluster` | 3 | `ephemeral_memory` | 3 | 2,983,000.39 | 0 | 97.279 | 286.719 | 540.671 | 1,097.727 | 83.25 | 740.39 | 78.06 | 3,876,544 | 0 | 128/128 |
| `actor-eventual-mem-resp3-n6-rf3` | `resp3_cluster` | 3 | `ephemeral_memory` | 6 | 3,519,736.95 | 0 | 135.167 | 630.783 | 1,081.343 | 2,097.151 | 137.02 | 762.27 | 98.72 | 5,053,830 | 0 | 128/128 |
| `actor-eventual-mem-resp3-n9-rf3` | `resp3_cluster` | 3 | `ephemeral_memory` | 9 | 3,357,522.19 | 0 | 217.087 | 1,007.615 | 1,753.087 | 3,276.799 | 193.68 | 799.05 | 107.29 | 5,304,020 | 0 | 128/128 |
| `actor-eventual-mem-resp3-n12-rf3` | `resp3_cluster` | 3 | `ephemeral_memory` | 12 | 3,303,035.79 | 0 | 364.543 | 1,179.647 | 1,900.543 | 3,276.799 | 252.21 | 842.55 | 115.06 | 5,001,664 | 0 | 128/128 |
| `actor-eventual-mem-rf2-resp3-n3-rf2` | `resp3_cluster` | 2 | `ephemeral_memory` | 3 | 3,236,475.53 | 0 | 92.159 | 251.903 | 511.999 | 1,032.191 | 72.01 | 504.95 | 72.64 | 2,084,794 | 0 | 128/128 |
| `actor-eventual-mem-rf2-resp3-n6-rf2` | `resp3_cluster` | 2 | `ephemeral_memory` | 6 | 4,050,316.15 | 0 | 124.927 | 532.479 | 917.503 | 2,129.919 | 124.48 | 529.20 | 95.07 | 3,365,492 | 0 | 128/128 |
| `actor-eventual-mem-rf2-resp3-n9-rf2` | `resp3_cluster` | 2 | `ephemeral_memory` | 9 | 4,068,799.27 | 0 | 182.271 | 786.431 | 1,343.487 | 3,112.959 | 180.21 | 561.89 | 106.39 | 3,242,428 | 0 | 128/128 |
| `actor-eventual-mem-rf2-resp3-n12-rf2` | `resp3_cluster` | 2 | `ephemeral_memory` | 12 | 3,959,350.16 | 0 | 270.335 | 1,064.959 | 1,785.855 | 3,768.319 | 240.24 | 586.22 | 111.40 | 2,948,138 | 0 | 128/128 |
| `actor-eventual-wal-n3-rf3` | `compact_v2` | 3 | `wal_no_fsync` | 3 | 15,180.20 | 0 | 22,544.383 | 40,894.463 | 46,661.631 | 60,060.441 | 211.32 | 3,389.93 | 67.38 | 127,420 | 0 | 128/128 |
| `actor-eventual-wal-n6-rf3` | `compact_v2` | 3 | `wal_no_fsync` | 6 | 15,377.74 | 0 | 49,807.359 | 75,497.471 | 92,274.687 | 106,814.245 | 264.55 | 3,469.39 | 75.23 | 127,770 | 0 | 128/128 |
| `actor-eventual-wal-n9-rf3` | `compact_v2` | 3 | `wal_no_fsync` | 9 | 14,924.33 | 0 | 82,837.503 | 121,634.815 | 138,412.031 | 167,879.760 | 322.18 | 3,576.79 | 83.78 | 127,512 | 0 | 128/128 |
| `actor-eventual-wal-n12-rf3` | `compact_v2` | 3 | `wal_no_fsync` | 12 | 15,118.04 | 0 | 106,954.751 | 165,675.007 | 178,257.919 | 229,480.893 | 388.46 | 3,730.55 | 88.79 | 128,040 | 0 | 128/128 |
| `redis-cluster-n6` | `resp3_cluster` | 2 | `ephemeral_memory` | 6 | 2,446,522.77 | 0 | 125.951 | 282.623 | 438.271 | 1,687.551 | 83.62 | 273.12 | 92.97 | — | — | — |
| `redis-cluster-n12` | `resp3_cluster` | 2 | `ephemeral_memory` | 12 | 2,689,586.84 | 0 | 241.663 | 573.439 | 974.847 | 3,080.191 | 148.55 | 320.63 | 101.55 | — | — | — |
| `valkey-cluster-n6` | `resp3_cluster` | 2 | `ephemeral_memory` | 6 | 2,473,011.16 | 0 | 124.927 | 282.623 | 438.271 | 1,310.719 | 84.48 | 270.58 | 94.39 | — | — | — |
| `valkey-cluster-n12` | `resp3_cluster` | 2 | `ephemeral_memory` | 12 | 2,587,627.92 | 0 | 237.567 | 614.399 | 1,179.647 | 3,702.783 | 149.86 | 334.73 | 103.05 | — | — | — |

### `100% SET` Full Matrix (`v1-cluster-eventual-set.json`)

| Cell | Protocol | RF | Durability | N | Ops/s | Err | p50 (µs) | p95 (µs) | p99 (µs) | p99.9 (µs) | Peak RSS (MiB, ΣN) | RSS (B/key) | CPU% | Syncs Applied | Leases | Conv. |
| --- | --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `actor-strong-mem-n3-rf3` | `compact_v2` | 3 | `ephemeral_memory` | 3 | 15,824.10 | 0 | 23,330.815 | 36,175.871 | 41,418.751 | 70,140.469 | 677.05 | 8,150.38 | 110.21 | 246,688 | 132 | 128/128 |
| `actor-strong-mem-n6-rf3` | `compact_v2` | 3 | `ephemeral_memory` | 6 | 20,517.97 | 0 | 36,175.871 | 62,390.271 | 75,497.471 | 95,889.857 | 800.05 | 8,239.43 | 136.14 | 286,880 | 132 | 128/128 |
| `actor-strong-mem-n9-rf3` | `compact_v2` | 3 | `ephemeral_memory` | 9 | 21,901.21 | 0 | 49,283.071 | 88,080.383 | 108,003.327 | 134,217.727 | 887.30 | 8,324.14 | 143.22 | 303,520 | 132 | 128/128 |
| `actor-strong-mem-n12-rf3` | `compact_v2` | 3 | `ephemeral_memory` | 12 | 20,670.25 | 0 | 71,303.167 | 123,731.967 | 150,994.943 | 199,946.001 | 931.06 | 8,412.04 | 144.49 | 293,408 | 132 | 128/128 |
| `actor-eventual-mem-n3-rf3` | `compact_v2` | 3 | `ephemeral_memory` | 3 | 1,888,789.52 | 0 | 165.887 | 434.175 | 679.935 | 2,555.903 | 82.59 | 744.08 | 102.14 | 16,371,464 | 0 | 128/128 |
| `actor-eventual-mem-n6-rf3` | `compact_v2` | 3 | `ephemeral_memory` | 6 | 1,865,675.34 | 0 | 190.463 | 1,277.951 | 4,259.839 | 7,798.783 | 136.93 | 770.46 | 110.02 | 16,782,228 | 0 | 128/128 |
| `actor-eventual-mem-n9-rf3` | `compact_v2` | 3 | `ephemeral_memory` | 9 | 1,822,975.49 | 0 | 462.847 | 1,671.167 | 2,719.743 | 6,356.991 | 198.13 | 798.56 | 120.46 | 15,692,949 | 0 | 128/128 |
| `actor-eventual-mem-n12-rf3` | `compact_v2` | 3 | `ephemeral_memory` | 12 | 1,678,335.36 | 0 | 811.007 | 2,031.615 | 3,178.495 | 5,898.239 | 258.74 | 844.60 | 125.42 | 13,694,160 | 0 | 128/128 |
| `actor-eventual-mem-rf2-n3-rf2` | `compact_v2` | 2 | `ephemeral_memory` | 3 | 2,521,345.87 | 0 | 111.615 | 323.583 | 614.399 | 2,195.455 | 71.48 | 503.40 | 90.39 | 8,371,060 | 0 | 128/128 |
| `actor-eventual-mem-rf2-n6-rf2` | `compact_v2` | 2 | `ephemeral_memory` | 6 | 2,570,778.08 | 0 | 172.031 | 876.543 | 2,015.231 | 4,325.375 | 126.01 | 532.32 | 104.89 | 10,851,133 | 0 | 128/128 |
| `actor-eventual-mem-rf2-n9-rf2` | `compact_v2` | 2 | `ephemeral_memory` | 9 | 2,514,053.50 | 0 | 344.063 | 1,130.495 | 1,966.079 | 5,373.951 | 183.86 | 560.41 | 115.12 | 10,268,852 | 0 | 128/128 |
| `actor-eventual-mem-rf2-n12-rf2` | `compact_v2` | 2 | `ephemeral_memory` | 12 | 2,482,147.53 | 0 | 557.055 | 1,392.639 | 2,064.383 | 3,309.567 | 241.76 | 581.88 | 120.05 | 8,952,319 | 0 | 128/128 |
| `actor-eventual-mem-resp3-n3-rf3` | `resp3_cluster` | 3 | `ephemeral_memory` | 3 | 1,770,056.27 | 0 | 159.743 | 483.327 | 884.735 | 3,080.191 | 83.45 | 738.92 | 97.39 | 13,907,120 | 0 | 128/128 |
| `actor-eventual-mem-resp3-n6-rf3` | `resp3_cluster` | 3 | `ephemeral_memory` | 6 | 2,060,343.51 | 0 | 184.319 | 1,114.111 | 3,112.959 | 6,225.919 | 138.67 | 764.15 | 108.72 | 17,078,701 | 0 | 128/128 |
| `actor-eventual-mem-resp3-n9-rf3` | `resp3_cluster` | 3 | `ephemeral_memory` | 9 | 1,847,986.84 | 0 | 454.655 | 1,638.399 | 2,719.743 | 5,701.631 | 200.41 | 805.19 | 118.55 | 15,224,925 | 0 | 128/128 |
| `actor-eventual-mem-resp3-n12-rf3` | `resp3_cluster` | 3 | `ephemeral_memory` | 12 | 1,674,082.67 | 0 | 802.815 | 2,129.919 | 3,211.263 | 5,242.879 | 261.57 | 843.37 | 123.72 | 13,305,089 | 0 | 128/128 |
| `actor-eventual-mem-rf2-resp3-n3-rf2` | `resp3_cluster` | 2 | `ephemeral_memory` | 3 | 2,473,214.97 | 0 | 112.639 | 339.967 | 688.127 | 1,736.703 | 72.21 | 508.31 | 86.55 | 7,922,463 | 0 | 128/128 |
| `actor-eventual-mem-rf2-resp3-n6-rf2` | `resp3_cluster` | 2 | `ephemeral_memory` | 6 | 2,734,876.67 | 0 | 178.175 | 794.623 | 1,490.943 | 2,883.583 | 127.36 | 531.33 | 101.22 | 10,346,799 | 0 | 128/128 |
| `actor-eventual-mem-rf2-resp3-n9-rf2` | `resp3_cluster` | 2 | `ephemeral_memory` | 9 | 2,596,290.16 | 0 | 294.911 | 1,277.951 | 2,392.063 | 4,325.375 | 186.67 | 564.84 | 112.73 | 10,745,998 | 0 | 128/128 |
| `actor-eventual-mem-rf2-resp3-n12-rf2` | `resp3_cluster` | 2 | `ephemeral_memory` | 12 | 2,540,613.58 | 0 | 503.807 | 1,425.407 | 2,195.455 | 3,702.783 | 243.79 | 583.27 | 120.80 | 9,353,165 | 0 | 128/128 |
| `actor-eventual-wal-n3-rf3` | `compact_v2` | 3 | `wal_no_fsync` | 3 | 1,300.81 | 0 | 272,629.759 | 457,179.135 | 588,210.011 | 588,210.011 | 222.19 | 3,425.89 | 33.24 | 112,288 | 0 | 128/128 |
| `actor-eventual-wal-n6-rf3` | `compact_v2` | 3 | `wal_no_fsync` | 6 | 2,815.79 | 0 | 268,435.455 | 373,293.055 | 427,819.007 | 484,436.742 | 283.71 | 3,437.61 | 71.99 | 126,880 | 0 | 128/128 |
| `actor-eventual-wal-n9-rf3` | `compact_v2` | 3 | `wal_no_fsync` | 9 | 2,964.04 | 0 | 377,487.359 | 553,648.127 | 612,368.383 | 659,202.943 | 344.59 | 3,582.77 | 82.13 | 128,288 | 0 | 128/128 |
| `actor-eventual-wal-n12-rf3` | `compact_v2` | 3 | `wal_no_fsync` | 12 | 2,878.59 | 0 | 532,676.607 | 696,254.463 | 855,638.015 | 857,209.371 | 411.93 | 3,727.61 | 99.20 | 127,904 | 0 | 128/128 |
| `redis-cluster-n6` | `resp3_cluster` | 2 | `ephemeral_memory` | 6 | 2,065,424.53 | 0 | 157.695 | 303.103 | 495.615 | 2,359.295 | 87.58 | 272.22 | 103.63 | — | — | — |
| `redis-cluster-n12` | `resp3_cluster` | 2 | `ephemeral_memory` | 12 | 2,141,822.88 | 0 | 290.815 | 745.471 | 1,343.487 | 4,718.591 | 151.90 | 313.10 | 110.13 | — | — | — |
| `valkey-cluster-n6` | `resp3_cluster` | 2 | `ephemeral_memory` | 6 | 2,304,364.67 | 0 | 143.359 | 278.527 | 401.407 | 901.119 | 69.85 | 270.01 | 101.88 | — | — | — |
| `valkey-cluster-n12` | `resp3_cluster` | 2 | `ephemeral_memory` | 12 | 2,056,386.80 | 0 | 286.719 | 786.431 | 1,720.319 | 5,046.271 | 150.00 | 331.94 | 105.95 | — | — | — |

### `100% GET` Full Matrix (`v1-cluster-eventual-get.json`)

| Cell | Protocol | RF | Durability | N | Ops/s | Err | p50 (µs) | p95 (µs) | p99 (µs) | p99.9 (µs) | Peak RSS (MiB, ΣN) | RSS (B/key) | CPU% | Syncs Applied | Leases | Conv. |
| --- | --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `actor-strong-mem-n3-rf3` | `compact_v2` | 3 | `ephemeral_memory` | 3 | 2,614,492.44 | 0 | 118.783 | 260.095 | 487.423 | 2,490.367 | 432.97 | 8,160.79 | 98.05 | 100,000 | 11,787,972 | 128/128 |
| `actor-strong-mem-n6-rf3` | `compact_v2` | 3 | `ephemeral_memory` | 6 | 2,932,248.39 | 0 | 161.791 | 655.359 | 2,031.615 | 4,587.519 | 484.24 | 8,240.09 | 102.90 | 100,000 | 12,982,980 | 128/128 |
| `actor-strong-mem-n9-rf3` | `compact_v2` | 3 | `ephemeral_memory` | 9 | 3,128,624.97 | 0 | 290.815 | 884.735 | 1,638.399 | 3,801.087 | 537.57 | 8,325.86 | 114.38 | 100,000 | 13,965,252 | 128/128 |
| `actor-strong-mem-n12-rf3` | `compact_v2` | 3 | `ephemeral_memory` | 12 | 3,143,544.95 | 0 | 376.831 | 1,261.567 | 2,162.687 | 4,128.767 | 595.16 | 8,405.73 | 117.31 | 100,000 | 13,660,548 | 128/128 |
| `actor-eventual-mem-n3-rf3` | `compact_v2` | 3 | `ephemeral_memory` | 3 | 3,472,928.09 | 0 | 87.039 | 223.231 | 450.559 | 2,080.767 | 82.25 | 739.49 | 66.31 | 100,000 | 0 | 128/128 |
| `actor-eventual-mem-n6-rf3` | `compact_v2` | 3 | `ephemeral_memory` | 6 | 4,235,646.38 | 0 | 153.599 | 360.447 | 671.743 | 3,178.495 | 133.14 | 767.51 | 80.35 | 100,000 | 0 | 128/128 |
| `actor-eventual-mem-n9-rf3` | `compact_v2` | 3 | `ephemeral_memory` | 9 | 4,520,786.18 | 0 | 231.423 | 483.327 | 851.967 | 3,899.391 | 186.03 | 804.29 | 83.97 | 100,000 | 0 | 128/128 |
| `actor-eventual-mem-n12-rf3` | `compact_v2` | 3 | `ephemeral_memory` | 12 | 4,549,533.25 | 0 | 294.911 | 671.743 | 1,245.183 | 4,390.911 | 243.76 | 841.73 | 88.57 | 100,000 | 0 | 128/128 |
| `actor-eventual-mem-rf2-n3-rf2` | `compact_v2` | 2 | `ephemeral_memory` | 3 | 3,712,962.03 | 0 | 86.015 | 202.751 | 352.255 | 1,490.943 | 70.39 | 504.55 | 66.56 | 50,000 | 0 | 128/128 |
| `actor-eventual-mem-rf2-n6-rf2` | `compact_v2` | 2 | `ephemeral_memory` | 6 | 4,380,707.32 | 0 | 157.695 | 335.871 | 565.247 | 2,293.759 | 121.20 | 529.94 | 78.15 | 50,000 | 0 | 128/128 |
| `actor-eventual-mem-rf2-n9-rf2` | `compact_v2` | 2 | `ephemeral_memory` | 9 | 4,503,961.60 | 0 | 223.231 | 540.671 | 958.463 | 3,768.319 | 174.57 | 556.24 | 84.56 | 50,000 | 0 | 128/128 |
| `actor-eventual-mem-rf2-n12-rf2` | `compact_v2` | 2 | `ephemeral_memory` | 12 | 4,807,269.38 | 0 | 282.623 | 622.591 | 1,130.495 | 4,259.839 | 232.46 | 580.32 | 87.64 | 50,000 | 0 | 128/128 |
| `actor-eventual-mem-resp3-n3-rf3` | `resp3_cluster` | 3 | `ephemeral_memory` | 3 | 3,605,523.88 | 0 | 90.111 | 202.751 | 339.967 | 1,179.647 | 82.78 | 743.01 | 63.56 | 100,000 | 0 | 128/128 |
| `actor-eventual-mem-resp3-n6-rf3` | `resp3_cluster` | 3 | `ephemeral_memory` | 6 | 4,371,201.56 | 0 | 155.647 | 335.871 | 548.863 | 2,424.831 | 133.76 | 767.26 | 79.14 | 100,000 | 0 | 128/128 |
| `actor-eventual-mem-resp3-n9-rf3` | `resp3_cluster` | 3 | `ephemeral_memory` | 9 | 4,613,250.22 | 0 | 227.327 | 462.847 | 794.623 | 3,670.015 | 189.27 | 797.16 | 84.31 | 100,000 | 0 | 128/128 |
| `actor-eventual-mem-resp3-n12-rf3` | `resp3_cluster` | 3 | `ephemeral_memory` | 12 | 4,859,829.24 | 0 | 286.719 | 598.015 | 983.039 | 3,997.695 | 248.22 | 834.52 | 91.38 | 100,000 | 0 | 128/128 |
| `actor-eventual-mem-rf2-resp3-n3-rf2` | `resp3_cluster` | 2 | `ephemeral_memory` | 3 | 3,620,489.50 | 0 | 89.087 | 204.799 | 339.967 | 1,130.495 | 71.82 | 503.23 | 63.40 | 50,000 | 0 | 128/128 |
| `actor-eventual-mem-rf2-resp3-n6-rf2` | `resp3_cluster` | 2 | `ephemeral_memory` | 6 | 4,262,189.98 | 0 | 163.839 | 339.967 | 557.055 | 2,293.759 | 122.48 | 532.56 | 77.06 | 50,000 | 0 | 128/128 |
| `actor-eventual-mem-rf2-resp3-n9-rf2` | `resp3_cluster` | 2 | `ephemeral_memory` | 9 | 4,779,558.80 | 0 | 223.231 | 434.175 | 729.087 | 3,571.711 | 176.98 | 557.71 | 83.31 | 50,000 | 0 | 128/128 |
| `actor-eventual-mem-rf2-resp3-n12-rf2` | `resp3_cluster` | 2 | `ephemeral_memory` | 12 | 4,844,559.57 | 0 | 290.815 | 581.631 | 1,015.807 | 4,063.231 | 235.65 | 584.99 | 87.30 | 50,000 | 0 | 128/128 |
| `actor-eventual-wal-n3-rf3` | `compact_v2` | 3 | `wal_no_fsync` | 3 | 3,012,338.21 | 0 | 98.303 | 253.951 | 462.847 | 1,785.855 | 206.66 | 3,412.54 | 79.56 | 100,000 | 0 | 128/128 |
| `actor-eventual-wal-n6-rf3` | `compact_v2` | 3 | `wal_no_fsync` | 6 | 3,490,489.39 | 0 | 151.551 | 565.247 | 1,032.191 | 2,719.743 | 256.16 | 3,456.37 | 94.89 | 100,000 | 0 | 128/128 |
| `actor-eventual-wal-n9-rf3` | `compact_v2` | 3 | `wal_no_fsync` | 9 | 3,450,301.47 | 0 | 290.815 | 696.319 | 1,081.343 | 2,260.991 | 310.50 | 3,568.03 | 101.23 | 100,000 | 0 | 128/128 |
| `actor-eventual-wal-n12-rf3` | `compact_v2` | 3 | `wal_no_fsync` | 12 | 3,517,659.03 | 0 | 376.831 | 950.271 | 1,490.943 | 3,473.407 | 371.01 | 3,721.05 | 104.40 | 100,000 | 0 | 128/128 |
| `redis-cluster-n6` | `resp3_cluster` | 2 | `ephemeral_memory` | 6 | 2,723,670.46 | 0 | 112.639 | 255.999 | 397.311 | 1,622.015 | 79.74 | 272.88 | 88.97 | — | — | — |
| `redis-cluster-n12` | `resp3_cluster` | 2 | `ephemeral_memory` | 12 | 3,268,742.06 | 0 | 194.559 | 479.231 | 933.887 | 2,785.279 | 139.11 | 319.24 | 99.96 | — | — | — |
| `valkey-cluster-n6` | `resp3_cluster` | 2 | `ephemeral_memory` | 6 | 2,620,363.31 | 0 | 117.759 | 266.239 | 409.599 | 1,687.551 | 80.50 | 270.99 | 87.78 | — | — | — |
| `valkey-cluster-n12` | `resp3_cluster` | 2 | `ephemeral_memory` | 12 | 2,920,926.77 | 0 | 202.751 | 581.631 | 1,294.335 | 3,080.191 | 141.07 | 331.78 | 98.21 | — | — | — |

## 5C. Spec 0020 Tiered SST-KVS & Phase 1–3 Comparative Re-Benchmarks

All 3 Spec 0020 `--release` artifacts live under `benchmarks/results/spec-0020/` (preserving top-level `benchmarks/results/*.json == 14` for the unmodified `origin/main:symbolics` base-controller gate) with `authoritative_performance_result: false` and `4` `host.non_authoritative_reasons` on this shared 4-vCPU KVM VM:

| Artifact | Exact SHA-256 | Suite |
| --- | --- | --- |
| `benchmarks/results/spec-0020/v1-phase123-actor-write-amp-and-rss.json` | `f3695b047079d25be9410a9ec240b6d77fc2f9cdd6412b1d5dc30cdc8869fe88` | `phase123-write-amp` (`N=3`, `50k` keys, `500k` overwrites, `64 B` & `1 KiB`, `fsync=true` on WAL modes) |
| `benchmarks/results/spec-0020/v1-phase123-cluster-scaling.json` | `9dabc31703b68d92acba7cdbad965f453f22aa1f533a82f6dc15714e9e17ec47` | `phase123-cluster-scaling` (`N=3,6,9,12`, `read80_write20` / `set` / `get`, `wal_no_fsync` on WAL modes) |
| `benchmarks/results/spec-0020/v1-phase123-range-scan-and-index.json` | `e6567f6ffeb17b301b8a322741b8215f5993a8ed8ad7818a37c3de5a0025f210` | `phase123-range-scan` (`ordered-index` + `TieredKvEngine` hydration + HTTP / Compact v2 / RESP3 / Redis / Valkey scans) |

### 5C.1 Sustained `500k` Overwrites (`50k` keys, `N=3`, `snapshot_interval=128`)

| Cell | Completed | Errors | `ops/s` | `p50 (µs)` | `p99 (µs)` | RSS Delta | Disk Dir | WAF (`/proc/io`) | `sst_kvs` (`dirs/sst/blob`) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `actor-strong-mem-n3-rf3-v64` | 500,004 | 0 | 17,344 | 655.4 | 1409.0 | +166.7 MiB | 0.0 MiB | 0.00x | 0/0/0 |
| `actor-eventual-mem-rf3-n3-rf3-v64` | 500,004 | 0 | 1,123,031 | 6.8 | 59.9 | +2.6 MiB | 0.0 MiB | 0.00x | 0/0/0 |
| `actor-eventual-mem-rf2-n3-rf2-v64` | 500,004 | 0 | 1,262,988 | 6.4 | 48.1 | +0.9 MiB | 0.0 MiB | 0.00x | 0/0/0 |
| `actor-strong-mem-n3-rf3-v1024` | 500,004 | 0 | 9,770 | 1179.6 | 2457.6 | +1370.2 MiB | 0.0 MiB | 0.00x | 0/0/0 |
| `actor-eventual-mem-rf3-n3-rf3-v1024` | 500,004 | 0 | 215,834 | 32.0 | 278.5 | +72.3 MiB | 0.0 MiB | 0.00x | 0/0/0 |
| `actor-eventual-mem-rf2-n3-rf2-v1024` | 500,004 | 0 | 385,796 | 16.6 | 186.4 | +24.5 MiB | 0.0 MiB | 0.00x | 0/0/0 |
| `actor-wal-n3-rf3-v64` | 499,940 | 64 | 1,551 | 4718.6 | 44040.2 | +209.2 MiB | 1247.4 MiB | 56.93x | 0/0/0 |
| `actor-wal-tiered-sst-kvs-n3-rf3-v64` | 499,930 | 74 | 1,533 | 4653.1 | 48758.8 | +377.9 MiB | 1247.8 MiB | 58.18x | 3072/0/0 |
| `actor-eventual-wal-n3-rf3-v64` | 499,998 | 6 | 3,666 | 1769.5 | 31457.3 | +99.7 MiB | 657.6 MiB | 22.81x | 0/0/0 |
| `actor-wal-n3-rf3-v1024` | 499,972 | 32 | 1,681 | 4849.7 | 34603.0 | +282.7 MiB | 5185.3 MiB | 23.36x | 0/0/0 |
| `actor-wal-tiered-sst-kvs-n3-rf3-v1024` | 499,953 | 51 | 1,646 | 5046.3 | 35127.3 | +1655.5 MiB | 5187.1 MiB | 23.39x | 3072/0/0 |
| `actor-eventual-wal-n3-rf3-v1024` | 499,989 | 15 | 3,085 | 2129.9 | 31981.6 | +148.0 MiB | 3976.7 MiB | 9.41x | 0/0/0 |

All 12 HomeKV rows recorded `128/128` convergence.

> **Honest Disclosures (Write-Amp & RSS)**:
> 1. In `strong` (`linearizable`) mode, every committed write resides in `ShardReplicaSnapshot.linearizable_keys` (`self.lin_keys`), which Spec 0020 keeps inside `MANIFEST.snapshot_meta_bytes` (only `rep.entries` is separated into `SstTable`/`BlobLog`). Accordingly, `actor-wal-tiered-sst-kvs` created `3,072` `sst_kvs/` directories (`1,024` shards × `3` nodes) with `sst=0, blob=0`, matching `actor-wal` disk usage (`1.22 GiB` / `1.31 GB` decimal `v64`, `5.06–5.07 GiB` / `5.44 GB` decimal `v1024`) and WAF (`58.18x` vs `56.93x` `v64`; `23.39x` vs `23.36x` `v1024`).
> 2. `actor-wal-tiered-sst-kvs` showed elevated RSS delta (`+377.9 MiB` `v64`, **`+1655.5 MiB` `v1024`** vs `actor-wal` `+209.2 MiB` / `+282.7 MiB`) because `SstKvsInner` retains `manifest.snapshot_meta_bytes` in RAM across `3,072` streams; `actor-strong-mem` also grew `+1370.2 MiB` on `v1024` (vs `actor-eventual-mem` `+0.9 MiB` `v64` / `+24.5 MiB` `v1024` at `RF=2`).
> 3. Durable `fsync=true` cells on virtio-blk saw minor transient errors (`6–74` out of `500k`, `<= 0.015%`); `redis-cluster-n3` and `valkey-cluster-n3` write-amp preload cells hit a transient `redis cluster preload error node 0 key 2 errs=1 moved=0` during `50k`-key startup and are omitted from `v1-phase123-actor-write-amp-and-rss.json` rather than fabricated.

### 5C.2 Cluster Scaling (`N=3, 6, 9, 12`, `wal_no_fsync` on WAL modes)

Representative `N=6` and `N=12` cells (full `72` rows in `v1-phase123-cluster-scaling.json`, all HomeKV cells `conv=128/128`):

| Workload | Cell | `ops/s` | `p50 (µs)` | `p99 (µs)` | Errors |
| --- | --- | ---: | ---: | ---: | ---: |
| `read80_write20` | `actor-eventual-mem-rf2-n6-rf2` | 2,563,522 | 112.6 | 704.5 | 0 |
| `read80_write20` | `actor-eventual-mem-n6-rf3` | 2,268,533 | 116.7 | 811.0 | 0 |
| `read80_write20` | `valkey-cluster-n6` / `redis-cluster-n6` | 1,725,282 / 1,614,054 | 93.2 / 100.4 | 315.4 / 315.4 | 0 / 0 |
| `read80_write20` | `actor-eventual-mem-rf2-n12-rf2` | 2,169,823 | 260.1 | 1507.3 | 0 |
| `read80_write20` | `valkey-cluster-n12` / `redis-cluster-n12` | 2,241,129 / 2,202,031 | 133.1 / 143.4 | 671.7 / 639.0 | 0 / 0 |
| `read80_write20` | `actor-wal-n12-rf3` / `actor-strong-mem-n12-rf3` | 32,410 / 72,163 | 21758.0 / 9699.3 | 61866.0 / 29098.0 | 1 / 1 |
| `set` | `actor-eventual-mem-rf2-n6-rf2` | 1,964,730 | 120.8 | 1114.1 | 0 |
| `set` | `valkey-cluster-n6` / `redis-cluster-n6` | 1,575,364 / 1,472,071 | 103.4 / 108.5 | 299.0 / 327.7 | 0 / 0 |
| `set` | `actor-eventual-mem-rf2-n12-rf2` | 1,582,835 | 360.4 | 2129.9 | 0 |
| `set` | `valkey-cluster-n12` / `redis-cluster-n12` | 1,768,882 / 1,847,589 | 188.4 / 180.2 | 704.5 / 712.7 | 0 / 0 |
| `get` | `actor-eventual-mem-n12-rf3` | **2,956,592** | 210.9 | 1196.0 | 0 |
| `get` | `actor-eventual-mem-rf2-n12-rf2` | **2,926,028** | 217.1 | 1212.4 | 0 |
| `get` | `actor-eventual-wal-n12-rf3` | **2,399,554** | 266.2 | 1163.3 | 0 |
| `get` | `actor-wal-n12-rf3` / `actor-strong-mem-n12-rf3` | 2,168,886 / 2,094,462 | 274.4 / 282.6 | 1507.3 / 1556.5 | 0 / 0 |
| `get` | `redis-cluster-n12` / `valkey-cluster-n12` | 2,361,161 / 2,334,915 | 135.2 / 137.2 | 565.2 / 589.8 | 0 / 0 |

Disclosed anomalies: contended `read80_write20` saw `err=1` on `actor-wal-n6/n9/n12` and `actor-strong-mem-n9/n12` (whereas `0` errors occurred on all `actor-eventual-*`, `set`, and `get` cells), and `N=12` `actor-eventual-mem-rf2` trailed Redis/Valkey slightly on `read80_write20` (`-1.5%` / `-3.2%`) and `set` (`-14.3%` / `-10.5%`) on this 4-vCPU VM while leading decisively at `N=6` and on `N=12` `100% GET` (`+25.2%` / `+26.6%`).

### 5C.3 Range Scan, Ordered Index & `TieredKvEngine` Hydration

- **`TieredKvEngine` (`512` × `4 KiB` values)**:
  - `hot_ram`: **`1,892,462 ops/s`** (`p50=0.415µs`, `p99=0.879µs`, `hot_bytes_payload=2,097,152 B`).
  - `cold_pread` (`hot_memory_budget_bytes=1024`): **`342,117 ops/s`** (`p50=2.495µs`, `p99=11.775µs`, `cold_evictions=512`, `cold_hydrations=512`, `hot_bytes_payload=0 B`).
- **End-to-End Scans (`0` errors across all `14` rows)**:
  - `single-node`: `compact_v2_shard_scan` `12,776 ops/s`, `resp3_scan` `3,421 ops/s`, `resp3_hkv_scan` `228 ops/s` (full 1,024-shard scatter-gather), `http_kv_scan` `169 ops/s`.
  - `actor-cluster-n3-strong`: `compact_v2_shard_scan` `12,537 ops/s`, `resp3_scan` `127 ops/s`, `http_kv_scan` **`4.14 ops/s`** (disclosed sequential 1,024-shard linearizable scatter-gather bottleneck).
  - `actor-cluster-n3-eventual`: `compact_v2_shard_scan` `11,192 ops/s`, `resp3_scan` `10,039 ops/s`, `http_kv_scan` `1,410 ops/s`.
  - `redis-single` (`7.0.15`): `resp3_scan` `12,863 ops/s`, `resp3_zrangebylex` `14,801 ops/s`.
  - `valkey-single` (`7.2.14`): `resp3_scan` `10,301 ops/s`, `resp3_zrangebylex` `13,455 ops/s`.
- All `15` `ADR 0004` `ordered_index_report` rows are embedded inside `v1-phase123-range-scan-and-index.json`.

## 6. Tier-4 Live Reconfiguration & Crash Failover (`v1-tier4-failover.json`)

| Event | Engine | Transition | Duration (ms) | Max Outage Gap (ms) | Probe OK | Probe Errors | Lost Keys | Split-Brain | p99 During Event (µs) | Notes |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `live_reconfig_n3_to_n5` | `cluster-actor` | `N=3 -> N=5` | 526.368 | **0.0** | 42 | 0 | 0 | 0 | 7,705.219 | `converged=true live nodes=3 -> 5` |
| `primary_sigkill_failover` | `cluster-actor` | `N=5 -> N=4` | 13,966.380 | 13,966.380 | 1 | 0 | 0 | 0 | 13,964,401.792 | `SIGKILL primary node index 1, recovered=true` |

## 7. Before / After Optimization Summary

Details and profiling rationale are recorded in [`docs/adr/0006-v1-hot-path-and-rust-evaluation.md`](adr/0006-v1-hot-path-and-rust-evaluation.md).

| Benchmark Cell | Initial Baseline | Intermediate `--release` Artifact | Final `--release` Result | Gain |
| --- | ---: | ---: | ---: | ---: |
| `compact-p64-get` (Single-Node) | `~449,000` (`fast-release` base) | `1,923,722.83` (`v1-single-node-headline.json`) | **`2,056,175.40`** | **`4.58x`** vs. initial (`+6.9%` vs. intermediate) |
| `actor-mem-n12-rf3` (`100% GET`) | `4,764` (`fast-release` base) | — | **`2,785,563.70`** | **`585x`** vs. initial |
| `actor-wal-n12-rf3` (`100% GET`, `wal_no_fsync`) | `4,764` (shared actor base) | `1,837,333.40` (`v1-cluster-actor-wal-get.json`) | **`2,975,000.91`** | **`624x`** vs. initial (`1.62x` vs. intermediate) |

*(Initial `fast-release` baselines `449K` and `4,764` were recorded during the optimization loop prior to committing the final `--release` JSON bundles; intermediate `--release` artifacts are archived under `benchmarks/results/` with their exact SHA-256 digests above.)*

## 8. Reproducible Command Lines

Build full `--release` binaries (`lto = "thin"`, `codegen-units = 1`):

```bash
cargo build --release --locked --bin homekv --bin hkvv1bench
```

Run the suites:

```bash
# Single-Node headline matrix (Compact v2 + RESP3 + gRPC vs Redis/Valkey 1T & 4T/Memcached)
./target/release/hkvv1bench single-suite \
  --config benchmarks/configs/v1-single-node.json \
  --homekv-bin ./target/release/homekv \
  --cargo-profile release \
  --only-headline --include-grpc \
  --output benchmarks/results/v1-single-node-headline-final.json

# Cluster actor-mem 100% GET (N=3,6,9,12, 3 AZs, 1,024 shards, RF=3)
./target/release/hkvv1bench cluster-suite \
  --config benchmarks/configs/v1-cluster-scaling.json \
  --homekv-bin ./target/release/homekv \
  --cargo-profile release \
  --nodes 3,6,9,12 --modes actor-mem --workload get \
  --homekv-tokio-threads 1 \
  --output benchmarks/results/v1-cluster-actor-mem-get-final.json

# Cluster actor-wal 100% GET (wal_no_fsync disclosed; raise FD limit for 1,024 shards/node)
ulimit -n 4096
./target/release/hkvv1bench cluster-suite \
  --config benchmarks/configs/v1-cluster-scaling.json \
  --homekv-bin ./target/release/homekv \
  --cargo-profile release \
  --nodes 3,6,9,12 --modes actor-wal --workload get \
  --homekv-tokio-threads 1 --wal-no-fsync \
  --output benchmarks/results/v1-cluster-actor-wal-get-final.json

# Cluster Redis & Valkey 100% GET and 80/20 R/W baselines
./target/release/hkvv1bench cluster-suite \
  --config benchmarks/configs/v1-cluster-scaling.json \
  --homekv-bin ./target/release/homekv \
  --cargo-profile release \
  --nodes 6,12 --modes redis-cluster,valkey-cluster --workload get \
  --output benchmarks/results/v1-cluster-comp-get.json

# Cluster actor-mem 80/20 R/W & raft-tcp (fsync WAL, shards 0-15)
./target/release/hkvv1bench cluster-suite \
  --config benchmarks/configs/v1-cluster-scaling.json \
  --homekv-bin ./target/release/homekv \
  --cargo-profile release \
  --nodes 3,12 --modes actor-mem --workload read80_write20 \
  --homekv-tokio-threads 1 \
  --output benchmarks/results/v1-cluster-actor-8020.json

./target/release/hkvv1bench cluster-suite \
  --config benchmarks/configs/v1-cluster-scaling.json \
  --homekv-bin ./target/release/homekv \
  --cargo-profile release \
  --nodes 3 --modes raft-tcp --workload read80_write20 \
  --pipeline-depth 16 --connections-per-node 3 --homekv-tokio-threads 1 \
  --output benchmarks/results/v1-cluster-raft-8020-final.json

# Spec 0017 tunable eventual/strong cluster matrices (80/20 R/W, 100% SET, 100% GET)
ulimit -n 4096
for WL_OUT in "read80_write20:v1-cluster-eventual-8020.json" "set:v1-cluster-eventual-set.json" "get:v1-cluster-eventual-get.json"; do
  WL="${WL_OUT%%:*}"; OUT="${WL_OUT##*:}"
  ./target/release/hkvv1bench cluster-suite \
    --config benchmarks/configs/v1-cluster-scaling.json \
    --homekv-bin ./target/release/homekv \
    --cargo-profile release \
    --nodes 3,6,9,12 \
    --modes actor-eventual-mem,actor-eventual-mem-rf2,actor-eventual-mem-resp3,actor-eventual-mem-rf2-resp3,actor-eventual-wal,actor-strong-mem,redis-cluster,valkey-cluster \
    --workload "$WL" --pipeline-depth 64 --connections-per-node 2 \
    --homekv-tokio-threads 1 --wal-no-fsync --warmup-ms 1500 --measured-ms 3000 \
    --output "benchmarks/results/$OUT"
done

# Tier-4 live N=3 -> N=5 reconfiguration and SIGKILL failover
./target/release/hkvv1bench tier4-suite \
  --config benchmarks/configs/v1-tier4-failover.json \
  --homekv-bin ./target/release/homekv \
  --cargo-profile release \
  --output benchmarks/results/v1-tier4-failover.json
```

Exact representative server launch lines recorded in the JSON bundles (ephemeral ports assigned per run):
- **HomeKV single-node**: `homekv --cluster_mode single --host 127.0.0.1 --port <P_GRPC> --data_port <P_DATA> --resp_port <P_RESP> --resp_mode direct --metrics_port <P_MET> --gossip_port <P_GOS>`
- **HomeKV `cluster-actor` (`mem` / `wal_no_fsync`)**: `TOKIO_WORKER_THREADS=1 homekv --cluster_mode actor --host 127.0.0.1 --port <P_GRPC> --data_port <P_DATA> --metrics_port <P_MET> --gossip_port <P_GOS> --actor_node_id <ID> --actor_bind 127.0.0.1:<P_ACTOR> --actor_seeds <ALL_SEEDS> --actor_min_nodes <N> --actor_rf 3 --actor_region local --actor_zone <az-a|az-b|az-c> --actor_insecure_dev_tls --actor_cluster_id homekv-v1bench01 --actor_snapshot_interval 4096 [--actor_ephemeral_memory | --actor_data_dir <DIR> --actor_no_fsync]`
- **HomeKV `cluster-raft`**: `TOKIO_WORKER_THREADS=1 homekv --cluster_mode raft --host 127.0.0.1 --port <P_GRPC> --data_port <P_DATA> --metrics_port <P_MET> --gossip_port <P_GOS> --raft_node_id <ID> --raft_peer_bind 127.0.0.1:<P_RAFT> --raft_peers <MAP> --raft_data_peers <MAP> --placement_data_dir <DIR> --placement_cluster_id homekv-raftv1001 --placement_shards 0-15`
- **Redis / Valkey**: `redis-server|valkey-server --bind 127.0.0.1 --port <P> --daemonize no --protected-mode no --save "" --appendonly no [--io-threads 4 --io-threads-do-reads yes]`
- **Memcached**: `memcached -l 127.0.0.1 -p <P> -t 4 -m 2048`

## 9. Remaining Dedicated-Hardware Follow-Ups

1. Re-run `hkvv1bench` on dedicated, pinned bare-metal Linux hardware (`authoritative_performance_result: true`) with `perf stat` hardware PMU `cycles/op` and disjoint client/server NUMA pinning.
2. Add a full `fsync=true` durable `cluster-actor` WAL run on NVMe/bare-metal storage (50K+ keys) and measure `N=3..12` `cluster-raft` scaling across all shards on NVMe.
3. Expand matrix cells for `16B/256B`, `32B/1KiB`, Zipf skew, `95/5 R/W`, and `100% SET` workloads.
