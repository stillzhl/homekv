# ADR 0006 — `v1.0.0` Hot-Path Profiling Optimizations & Rust vs. Zig Evaluation

- Status: Accepted
- Date: 2026-12-26
- Related: [`ADR 0001`](0001-rust-vs-zig.md), [`ADR 0003`](0003-io-uring-data-plane.md), [`ADR 0005`](0005-tellus-actor-cluster-model.md), [`docs/v1-benchmark-report.md`](../v1-benchmark-report.md), [`Spec 0016`](../../specs/0016-v100-benchmarks-and-release/requirements.md)

## Context

[ADR 0001](0001-rust-vs-zig.md) kept HomeKV Rust-first until four revisit triggers held: (1) M0 baseline benchmarks exist, (2) the shard-owned memory engine exists, (3) at least one replicated-shard benchmark exists, and (4) profiling identifies stable CPU/memory/I/O hotspots. As of Checkpoint 4 (`v1.0.0`), **all four triggers are satisfied**.

During `v1.0.0` comparative benchmarking (`hkvv1bench`), iterative profiling (`--profile fast-release`, finalized on full `--release` with `lto = "thin"`, `codegen-units = 1`) exposed concrete architectural and runtime bottlenecks — none of which were language-bound to Rust.

## Profiling Bottlenecks Eliminated in `v1.0.0`

All optimizations stayed strictly outside the 16 protected `symbolics/models/architecture.edn` modules and preserved linearizability, fence monotonicity, fixed metrics cardinality (`ActorClusterMetricsSnapshot::SERIES_COUNT == 24`, `DataPlaneV2MetricsSnapshot::SERIES_COUNT == 24`), and fail-closed validation.

### 1. Single-Node & Shared Compact Data Plane v2

Files: `src/storage/shard_engine.rs`, `src/storage/shard_store.rs`, `src/data_plane_adapter.rs`, `src/data_plane_runtime.rs`, `src/resp_gateway.rs`.

| Bottleneck | Fix | Effect |
| --- | --- | --- |
| Triple `xxh3_64` shard hashing per request across adapter/store/engine | Added `try_execute_fast_at_on_shard` and `get_fast_v2_bytes_into_on_shard` verifying the pre-computed `shard_id` once | Removed redundant hashing and bounds work per `GET`/`SET` |
| Per-operation `Instant::now()` timing syscall/vDSO calls | Batched timing capture across pipelined batches | Cut clock overhead on high-RPS `P=64` batches |
| 7+ cross-core atomic `DataPlaneV2Metrics` RMWs per operation | Introduced `BatchV2Metrics` accumulated locally and flushed once per batch, plus `flush_fast_get_metrics` | Eliminated cache-line ping-pong on shared atomic counters |
| `O(P²)` scan inside `LocalActiveIds` duplicate tracker | Raised `LOCAL_ACTIVE_IDS_INLINE_CAP` (`32 -> 128`) and replaced linear scan with an `O(1)` 256-slot table (skipping 2 KiB memset when `P <= 16`) | Removed quadratic per-pipeline bookkeeping |
| Double-`Vec` allocations during v2 `GET` response encoding | Added zero-alloc inline `RequestHandlerV2::try_handle_v2_get_into_batched` writing directly into `write_buf` | Eliminated per-reply heap allocation and extra copy |
| 64 KiB `chunk` double-copy and generic parser allocations in `resp_gateway.rs` | Switched to a single sliding `read_buf` with `copy_within` compaction and a zero-alloc `*2\r\n$3\r\nGET\r\n` fast parser directly into `store.get_fast_v2_bytes_into` | Closed the gap between RESP3 and native binary framing (`2.03M` vs `2.06M ops/s`) |

### 2. `cluster-actor` Lease-Renewal & Read Fast Paths

Files: `src/cluster/actor/messages.rs`, `src/cluster/actor/coordinator_actor.rs`, `src/cluster/actor/node.rs`, `src/cluster/actor/shard_actor.rs`.

| Bottleneck | Fix | Effect |
| --- | --- | --- |
| 1,024 individual per-shard lease-renewal QUIC RPCs per `(primary, peer)` tick | Added `ClusterWireMessage::BatchLeaseRenew` / `LeaseRenewEntryWire` / `BatchLeaseRenewReplyWire` coalescing renewals into **1 RPC per `(primary, peer)` every `55 ms`** (`ask_timeout = 80 ms`; previously `35 ms` per-shard) | **~1,000x QUIC RPC reduction** across 1,024 shards |
| Duplicate `Effect::persist(FencePromised)` and `fast_view.invalidate()` on same-fence renewals | Skipped redundant persistence/invalidation when the fence ballot is unchanged; kept primary `fast_view` eligible until `primary_lease_until` expires | Stopped lease-renewal storms from knocking hot reads off the 0-RTT path |
| Actor mailbox hops and task spawns on clean same-fence renewals | Added **Dekker-fenced (`Ordering::SeqCst`)** lock-free `try_grant_same_fence_lease` (grantor writes `guard_until` before re-checking `mirrored_in_reconfig` / `mirrored_promised_*`) and `try_extend_primary_lease_fast` on `ShardReadFastView`; falls back cleanly to `HandlePrimaryLeaseRenew` / `ApplyPrimaryLeaseRenew` on any mismatch, dirty state, or joint reconfiguration | Zero actor mailbox hops or task spawns on clean steady-state renewals |
| Redundant clocks, `BTreeMap` lookups, and copies on 0-RTT reads | Wait-free `publish_from_actor` deadline extension, single-clock post-read `try_read_bytes_into`, and `AllReplicas` `BTreeMap` lookup skip | Sustained linearizable 0-RTT reads at `2.79M–2.98M ops/s` across 12 nodes |

### Measured Before / After Gains (`docs/v1-benchmark-report.md`)

| Cell | Initial Baseline | Intermediate `--release` | Final `--release` | Total Gain |
| --- | ---: | ---: | ---: | ---: |
| `compact-p64-get` (Single-Node) | `~449,000` (`fast-release` base) | `1,923,722.83` | **`2,056,175.40`** | **`4.58x`** (`+6.9%` vs. intermediate) |
| `actor-mem-n12-rf3` (`100% GET`) | `4,764` (`fast-release` base) | — | **`2,785,563.70`** | **`585x`** |
| `actor-wal-n12-rf3` (`100% GET`, `wal_no_fsync`) | `4,764` (shared base) | `1,837,333.40` | **`2,975,000.91`** | **`624x`** (`1.62x` vs. intermediate) |

Final `--release` comparative standing (shared 4-vCPU KVM VM, `authoritative_performance_result: false`):
- **Single-Node pipelined (`P=64`)**: **`1.80x–2.06x`** faster than C-based Redis `7.0.15`, Valkey `7.2.14` (`1T` and `4T`), and Memcached `1.6.24` on all 4 cells (`compact-p64-get`, `resp3-p64-get`, `compact-p64-80-20`, `resp3-p64-80-20`).
- **Single-Node `P=1` RTT**: `resp3-p1-get` **`+1.4%`** faster than Redis (`144,262` vs `142,246 ops/s`, lower `p99` `262.1µs` vs `303.1µs`); `compact-p1-get` `-1.6%` vs Redis (`139,935` vs `142,246 ops/s`, lower `p99` `286.7µs` and `p99.9` `745.5µs`).
- **Cluster `N=12` `100% GET`**: `actor-mem` **`+13.8%` vs. Redis Cluster / `+14.5%` vs. Valkey Cluster**; `actor-wal` (`wal_no_fsync`) **`+21.5%` vs. Redis / `+22.3%` vs. Valkey** — while delivering linearizable Bodega Roster Lease reads vs. competitors' async eventual replication.

## Rust vs. Zig & Kernel-Bypass Evaluation (`REQ-LANG-001`)

### Why No Zig Hot-Path Replacement Ships in `v1.0.0`

1. **Architecture dominated language cost**: Fixing hashing, batching, atomics, allocations, and QUIC RPC coalescing yielded **`4.58x`** (single-node) and **`585x–624x`** (cluster) gains purely inside Rust.
2. **Rust already beats C baselines decisively**: Safe, idiomatic Rust (plus standard `Ordering::SeqCst` atomic fencing) outperforms C-based Redis `7.0.15`, Valkey `7.2.14`, and Memcached `1.6.24` by `1.80x–2.06x` single-node (`P=64`) and `+13.8%–+22.3%` cluster (`N=12`).
3. **No valid hardware baseline for a controlled Zig microbenchmark**: On this shared virtualized KVM VM, `perf` PMU counters are unavailable, loopback shares vCPUs without disjoint pinning, and `authoritative_performance_result` is `false`. Per [`docs/benchmarking.md`](../benchmarking.md) and ADR 0001, a Zig vs. Rust experiment requires identical hardware pinning and `cycles/op` attribution to justify FFI, build-toolchain, safety, and maintenance costs.
4. **Kernel-bypass (`io_uring` / DPDK) deferred**: Consistent with [ADR 0003](0003-io-uring-data-plane.md), `io_uring` adds kernel-version portability risk and unsafe buffer-lifetime complexity without proving a syscall-bound ceiling on dedicated bare-metal Linux.

## Decision

1. **Keep HomeKV `v1.0.0` 100% Rust** with zero Zig FFI components and zero kernel-bypass dependencies (`tokio` epoll + `BatchV2Metrics` + zero-alloc inline framing + `BatchLeaseRenew` + Dekker-fenced `ShardReadFastView`).
2. **Revisit Zig / `io_uring` only after dedicated bare-metal profiling** (`authoritative_performance_result: true` with `perf` `cycles/op`) identifies a repeatable, material bottleneck in one of these remaining candidates:
   - `P=1` per-request syscall/executor wakeup RTT floor (where `compact-p1-get` trails Redis by `-1.6%` on the shared VM);
   - per-key memory layout (`305.7 B/key` single-node vs Redis `178.2 B/key`, and multi-shard actor RSS overhead across 1,024 shards);
   - `fsync`-bound OpenRaft group-commit WAL serialization (`io_uring` fixed files / `SQPOLL` on NVMe).

## Consequences

- **Positive**: Single-language Cargo build (`rustc 1.100.0`, zero FFI boundary, `0` new `Cargo.lock` packages), memory safety retained on wire parsing and consensus paths, and competitive throughput already verified against C baselines.
- **Negative**: Single-request `P=1` latency floor and per-key memory density remain slightly behind single-threaded C Redis on this VM; dedicated bare-metal numbers remain a post-`v1.0.0` follow-up.

## Spec 0017 Addendum — Tunable Eventual Mode & Hot-Path Choices

Spec 0017 (`--consistency {strong,eventual}`, default `strong`) keeps HomeKV **100% Rust** (`Cargo.lock` unchanged at `330` `[[package]]` entries, zero `parking_lot`, zero Zig FFI, zero `io_uring`) while adding an explicit eventual-consistency fast path for `cluster-actor`:

- **`EventualMemoryShard` (`src/cluster/actor/coordinator_actor.rs`)**: `1,024` `#[repr(align(64))]` cache-line-aligned slots guarded by `std::sync::RwLock<EventualShardState>` (never `parking_lot`), active strictly when `ActorPersistenceConfig::Memory` + `WriteConsistency::One` + `ReadConsistency::LocalOne` + no idle passivation. Plain TTL-free `DataValue::Bytes` live in a disjoint single-lookup `FxHashMap` (`fast_bytes`, merging seamlessly on snapshots, LWW reads, and demotion for rich/TTL/token/delete ops), cutting actor memory RSS from `~8.2 KiB/key` (`actor-strong-mem`) to `503–845 B/key` (`~10x` reduction).
- **`AsyncReplicationBatcher` & `BatchReplicateRaw` (`src/cluster/actor/{coordinator_actor,messages}.rs`)**: Per-node `std::sync::Mutex` batcher coalesces `WriteConsistency::One` sibling syncs up to `256` entries or `2 ms` (zero-alloc `InlineKey` `<=24B` hot-key overwrite dedup keeping strictly highest `ReplicaStamp`, clean `flush_replication()` drain in `ActorClusterNode::shutdown()`). Flat `ClusterWireMessage::BatchReplicateRaw` (`48B` header) avoids per-entry bincode framing alongside `BatchReplicateEntries`, and `ShardReadFastView` serves disk-mode `LocalOne` reads without lease checks while keeping durable writes in `ShardReplicaActor` (`ActorWalStore`).
- **`FastReplHub` security boundary (`src/cluster/actor/{coordinator_actor,node,transport}.rs`)**: Persistent loopback TCP delivery of `BatchReplicateRaw` (with `128 KiB` sliding `read_buf` and recycled buffer pool) is enabled **strictly under `ActorQuicTlsMode::InsecureDev` + `EventualMemoryShard`** (matching unencrypted Redis/Valkey Cluster loopback replication). Production `ActorQuicTlsMode::MutualTls` never binds, dials, emits, or accepts `SetFastReplEndpoint` / `FastReplHub` and replicates strictly over `tellus` QUIC mTLS.
- **Measured standing (shared 4-vCPU KVM VM, `--release`, `authoritative_performance_result: false`)**: See [`docs/v1-benchmark-report.md`](../v1-benchmark-report.md) Section 5B (`v1-cluster-eventual-{8020,set,get}.json`); `actor-eventual-mem` beats Redis Cluster `7.0.15` and Valkey Cluster `7.2.14` at `N=12` on `80/20 R/W` (`RF=2` & `RF=3`, up to `+47.2%` / `+53.0%`), `100% GET` (`RF=2` & `RF=3`, up to `+48.7%` / `+66.4%`), and `100% SET` (`RF=2` parity, up to `+18.6%` / `+23.5%`, disclosing `-1.6%` `n12` vs `n3` on `RF=2` Compact `SET`, `RF=3` `SET` 2x-fanout vs `RF=2` competitors, and `errors: 3` on contended `actor-strong-mem-n12-rf3` `80/20`; `60/60` eventual cells recorded `errors: 0`, `local_lease_reads_total: 0`, `replica_syncs_applied_total > 0`, and `128/128` convergence).

## Spec 0018–0020 Addendum — Pluggable Tiered KV-Separated SST Checkpoint Engine & Phase 1–3 Re-Benchmark

Specs 0018–0020 keep HomeKV **100% Rust** (`Cargo.lock` unchanged at `330` `[[package]]` entries, zero `parking_lot`, zero Zig FFI, zero `io_uring`, default `ActorWalConfig::new(dir)` preserved as `PerStream` + `AtomicSnapshot`) while adding:

- **Spec 0018 (`SharedLog` + slot-reference commits + unified `ShardReadFastView`)**: Node-level group-commit `shared_wal/` eliminating per-stream `meta.bin` writes, shrinking linearizable slot records via `LinearizableSlotCommitted`, and unifying `Arc<RwLock<ShardData>>` fast reads.
- **Spec 0020 (`src/storage/sst_kvs.rs` + `ActorCheckpointEngine::TieredSstKvs`)**: Optional WiscKey-style `BlobLog` (`HKVBLB01`, positional `pread` with inode-pinning `Arc<File>` handles), `SstTable` (`HKVSST01`, `4 KiB`-target sorted blocks, sparse index, `10 bits/key` XXH3 Bloom filter, fixed `53 B` checksummed footer), `MANIFEST` (`HKVMNF01`, atomic rename before unlink), `L0 -> L1` merge compaction (`0` blob bytes rewritten for unchanged `BlobPtr`s, bottommost-only tombstone drop), `< 50%` sealed-segment Blob GC (draining `L0 -> L1` first with single-source-of-truth `live_bytes`), `TieredKvEngine` cold-value eviction (`1.89M ops/s` hot RAM `p50=0.415µs, p99=0.879µs` vs `342k ops/s` cold `pread` `p50=2.495µs, p99=11.775µs` with `512/512` `4 KiB` values evicted and `0 B` hot payload), and zero-mutation `hkvwal` R3 verification (`exit 2` on `verify` corrupt).
- **Honest measured follow-ups (`docs/v1-benchmark-report.md` Section 5C, `authoritative_performance_result: false`)**:
  - `actor-eventual-mem` `50k` keys / `500k` overwrites stays nearly flat on `64 B` (`+0.9 MiB` `RF=2` at `1.26M ops/s`, `+2.6 MiB` `RF=3` at `1.12M ops/s`), while `actor-eventual-mem-n12` `100% GET` reaches `2.96M ops/s` (`+25.2%` vs Redis Cluster `7.0.15`, `+26.6%` vs Valkey Cluster `7.2.14`) and `actor-eventual-mem-rf2-n6` leads `80/20` (`2.56M ops/s`) and `100% SET` (`1.96M ops/s`).
  - **Open Spec 0021 follow-up**: In `strong` (`linearizable`) mode, `ShardReplicaSnapshot.linearizable_keys` remains inside `MANIFEST.snapshot_meta_bytes` (only `rep.entries` is separated into `SstTable`/`BlobLog` in Spec 0020), so `actor-wal-tiered-sst-kvs` recorded `sst_kvs_dirs=3072, sst=0, blob=0`, `waf=23.39x` vs `actor-wal` `23.36x` (`v1024`), and `+1.62 GiB` RSS delta (`v1024`, vs `actor-wal` `+282.7 MiB`) because `SstKvsInner` retains `manifest.snapshot_meta_bytes` in RAM. Moving `linearizable_keys` into `SstTable`/`BlobLog` and releasing `snapshot_meta_bytes` from RAM after commit will eliminate both the write amplification and RSS overhead for durable `strong` workloads.
  - Cross-node `strong` `GET /v1/kv/scan` scatter-gather (`4.14 ops/s`, `p50=234.9ms` across 1,024 shards) should be parallelized/hedged to match single-shard `compact_v2_shard_scan` (`12,537 ops/s`, `p50=65.0µs`) and `eventual` HTTP scan (`1,410 ops/s`).

