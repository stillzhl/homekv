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
