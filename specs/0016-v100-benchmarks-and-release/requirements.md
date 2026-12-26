# Spec 0016 — Requirements

- Status: Review
- Scope: Checkpoint 4 (`v1.0.0` release): head-to-head Single-Node & Large-Scale Cluster comparative benchmark harness (`hkvv1bench`), iterative hot-path profiling/optimization loop, reproducible benchmark publication & ADR 0006 (Rust vs. Zig / kernel-bypass evaluation), `v1.0.0` version/docs/CI release cut, Spec 0001 promotion, and 24th bounded Axiom certification model (`v1_release_certification`).
- Companion Docs: [`design.md`](design.md), [`tasks.md`](tasks.md), [`verification.md`](verification.md)
- Axiom Meta-Harness: `symbolics/axl/v100_release_{defer,deny,allow}.axl`

## Overview

Specs `0002`–`0015` establish HomeKV's shard-owned engine, Compact Data Plane v2, `HomeKvClient` SDK, OpenRaft Multi-Raft + multi-process TCP peer wire transport, `tellus` `cluster-actor` mode with 0-RTT Bodega Roster Leases + joint-quorum (`N > RF`) dynamic reconfiguration, dual-mode `hkvsim` VOPR simulator, rustls TLS/mTLS + RBAC auth, pure `/v1/*` HTTP-JSON & `homekv.v1` gRPC APIs, SIMD RESP2/RESP3 gateway, and feature-portable `hkvwal` Actor WAL inspection.

Checkpoint 4 completes HomeKV `v1.0.0` by:
1. Building a reproducible multi-protocol comparative benchmark harness (`hkvv1bench`) and executing head-to-head Single-Node and Large-Scale Cluster (`N = 3, 6, 9, 12`, 3 AZs, `1,024` shards, `RF = 3`) showdowns against Redis, Valkey, and Memcached under full `--release` (`lto = "thin"`, `codegen-units = 1`).
2. Running a mandatory profiling and optimization loop until HomeKV achieves **#1 throughput** on headline Single-Node (native Compact binary + apples-to-apples RESP3) and Large-Scale Cluster (`cluster-actor` 0-RTT reads + linearizable cluster ops) benchmarks without weakening consistency, durability, or protected boundaries.
3. Publishing reproducible benchmark results and ADR 0006 (evaluating Rust vs. Zig per [ADR 0001](../../docs/adr/0001-rust-vs-zig.md)).
4. Cutting `v1.0.0` (`Cargo.toml`/`Cargo.lock`, existing `specs/0001-homekv-v1/verification.md` promoted from `Accepted` to `Verified` without modifying `requirements.md`, `specs/0016-v100-benchmarks-and-release/verification.md`, `docs/roadmap.md`, `README.md`, `CHANGELOG.md`, `.github/workflows/release.yml`).
5. Certifying the release via `tests/v100_release_certification.rs` and the 24th bounded Axiom model `symbolics/models/v1_release_certification.axl`.

## Normative Requirements

### `REQ-C4-001` — Multi-Protocol Benchmark Harness & Environment Honesty
- `src/bin/hkvv1bench.rs` and JSON configs under `benchmarks/configs/v1-*.json` MUST provide a multi-threaded async/pipelined load generator supporting:
  - Native **Compact Data Plane v2** (`--data_port`, alias `--compact_port`, default `20003`; strictly `VERSION_V2` only).
  - **RESP2/RESP3** (`--resp_port`, including `HELLO 2|3`, pipelining, and `-MOVED` cluster routing).
  - **Memcached ASCII protocol** (`get` / `set` pipelining for Memcached comparison).
  - **`homekv.v1` gRPC** (`--port`, default `20001`) for control/API-overhead context.
- All compared systems MUST execute against **identical seed-deterministic pre-generated workload corpora** (uniform and Zipf-like key distributions, `16B/64B`, `16B/256B`, `32B/1KiB`, mixes `100% GET`, `100% SET`, `80/20 R/W`, `95/5 R/W`).
- Every result JSON bundle MUST record:
  - throughput (`ops/sec`)
  - HDR-accurate nanosecond latency histograms (`p50`, `p95`, `p99`, `p99.9` where sample size permits; zero sample trimming)
  - process memory from `/proc/<pid>/status` (`VmRSS`) and computed bytes/key (`rss_per_key_recorded: true`)
  - process CPU utilization (and cycles/op where hardware counters are available)
  - explicit semantic disclosures: `consistency_mode`, `durability_mode`, `replication_factor`, `node_count`, `az_count`, `shard_count`, `pipeline_depth`, `thread_count`, `dataset_cardinality`, `key_size`, `value_size`, `workload`, `protocol`, `cargo_profile`, exact `git_commit`, compiler/OS/kernel/CPU/RAM identity, and raw command lines
  - fail-closed **`authoritative_performance_result`** boolean computed from host checks (hypervisor/virtualization detection, CPU affinity/pinning availability, governor/turbo metadata): MUST honestly evaluate to **`false`** on shared virtualized devboxes and may only evaluate to **`true`** on dedicated pinned bare-metal Linux hosts per [`docs/benchmarking.md`](../../docs/benchmarking.md) and Spec 0001 `REQ-BENCH-AUTH-001`/`002`.
- `hkvv1bench` MUST compile cleanly with **zero new `[[package]]` entries in `Cargo.lock`** (using in-tree fixed-precision log-linear HDR histogram recording and existing workspace dependencies).

### `REQ-C4-002` — Single-Node Comparative Showdown Victory Gate
- Final gate measurements MUST run binaries built with full **`--release`** (`lto = "thin"`, `codegen-units = 1` per `[profile.release]` in `Cargo.toml`).
- HomeKV `--cluster_mode single` (note: actual CLI flag in `src/bin/homekv.rs:1818` is `--cluster_mode`, not `--mode`) MUST be benchmarked over both:
  - native **Compact Data Plane v2** binary protocol (`--data_port`)
  - apples-to-apples **RESP2/RESP3** (`--resp_port --resp_mode direct`)
- Comparison baseline configurations (pinned versions; explicit persistence/threading disclosure):
  - **Redis `7.0.15`**: `--save "" --appendonly no`
  - **Valkey `7.2.14`**: single-threaded AND `--io-threads 4`, both with `--save "" --appendonly no`
  - **Memcached `1.6.24`**: `-t 4 -m 2048`
- Matrix dimensions: pipeline depths `P = 1` (low-latency RTT) and `P = 16..64` (pipelined throughput); workloads `100% GET`, `100% SET`, `80/20 R/W`, `95/5 R/W`; distributions uniform & Zipf; payload shapes `16B/64B`, `16B/256B`, `32B/1KiB`.
- **Fail-closed headline victory gate**: on every declared headline Single-Node cell (`compact-p1-get`, `compact-p64-get`, `compact-p64-80-20`, `resp3-p1-get`, `resp3-p64-get`, `resp3-p64-80-20`), HomeKV throughput MUST strictly exceed every competitor:
  `homekv_ops_sec > max(redis_ops_sec, valkey_ops_sec, memcached_ops_sec)`.
  Any tie or loss exits `:deny` (`2`) in `v100_release_*.axl` and blocks release certification.

### `REQ-C4-003` — Large-Scale Distributed Cluster Showdown & Scaling Gate
- Topology: **`N = 3, 6, 9, 12` nodes across `3` AZs**, **`1,024` logical shards**, **`RF = 3`** (`--actor_rf 3` / OpenRaft RF=3 groups).
- Systems compared (with explicit consistency/durability/replication disclosures per `REQ-PERF-006`):
  - HomeKV **`cluster-actor`** (strictly linearizable 0-RTT Bodega Roster Lease local reads + 1-RTT primary writes), measured in both ephemeral memory (`--actor_ephemeral_memory`) and durable disk WAL (`--actor_data_dir`) modes.
  - HomeKV **`cluster-raft`** (multi-process TCP wire `ReadIndex` + quorum writes).
  - **Redis Cluster** (`6` and `12` nodes, pinned `7.0.15`, `--save "" --appendonly no`, explicit disclosure of async primary-replica replication & eventual consistency under failover).
  - **Valkey Cluster** (`6` and `12` nodes, pinned `7.2.14`, `--save "" --appendonly no`, same semantic disclosure).
- Tier-4 failure/reconfiguration benchmark: live **`N = 3 -> N = 5`** joint-quorum membership reconfiguration and primary crash failover measuring failover duration, election/recovery latency, and zero split-brain (`split_brain == 0`).
- **Fail-closed headline cluster gates**:
  - On headline `cluster-actor` `N = 12` cells (`actor-mem-n12-rf3`, `actor-wal-n12-rf3`), HomeKV throughput MUST strictly exceed both cluster baselines:
    `homekv_cluster_ops_sec > max(redis_cluster_ops_sec, valkey_cluster_ops_sec)`.
  - On all three `N = 12` modes (`actor-mem-n12-rf3`, `actor-wal-n12-rf3`, `raft-tcp-n12-rf3`), horizontal scaling MUST hold:
    `cluster_n12_ops_sec > cluster_n3_ops_sec`.
  - Split-brain count across all cluster and Tier-4 cells MUST equal `0`.

### `REQ-C4-004` — Mandatory Iterative Profiling & Hot-Path Optimization Loop
- Iterative compile/profile/tune cycles SHOULD use **`--profile fast-release`** (`opt-level = 2`, `codegen-units = 256`, `lto = false`, `incremental = true`, already defined in `Cargo.toml:287-292`) for rapid feedback, while **every published gate measurement** MUST be re-run on full **`--release`** (`lto = "thin"`, `codegen-units = 1`).
- Optimization targets include: heap allocations, syscall batching, lock/channel contention, hashing overhead, read/write buffer reuse, `SO_REUSEPORT` / per-core accept sharding, RESP fast-path framing/serialization, and `ActorDataPlaneHandler` zero-copy read path.
- Optimizations MUST NOT weaken linearizability, durability, fail-closed error handling, fixed metrics cardinality, or touch any of the 16 protected `symbolics/models/architecture.edn` modules or 4 pinned `requirements.md` blobs.

### `REQ-C4-005` — Benchmark Publication & ADR 0006
- **`docs/v1-benchmark-report.md`** MUST publish reproducible tables for Single-Node, Cluster (`N = 3, 6, 9, 12`), and Tier-4 failure/reconfig runs, including full host/kernel/CPU/RAM/compiler identity, exact CLI commands, consistency/durability/replication disclosures, `p50`/`p95`/`p99`/`p99.9` latencies, `VmRSS` bytes/key, CPU utilization, `authoritative_performance_result` status, and raw JSON artifact SHA-256 digests.
- **`docs/adr/0006-v1-hot-path-and-rust-evaluation.md`** MUST record profiling findings, before/after `--release` gains per optimization, and a controlled Rust vs. Zig / kernel-bypass (`io_uring` / DPDK) evaluation following [ADR 0001](../../docs/adr/0001-rust-vs-zig.md) revisit criteria and `REQ-LANG-001`.

### `REQ-C4-006` — `v1.0.0` Version Bump, Documentation & Release CI
- Bump `Cargo.toml` and `Cargo.lock` package version from `"0.4.0"` to `"1.0.0"`. (Note: `symbolics/probes/release_readiness.rs:242` already accepts both `"0.4.0"` and `"1.0.0"`.)
- Promote existing **`specs/0001-homekv-v1/verification.md`** from `Status: Accepted` to `Status: Verified` by populating requirement-to-evidence rows pointing to verified child specs `0002`–`0016` and `docs/v1-benchmark-report.md`. **`specs/0001-homekv-v1/requirements.md` MUST NOT be modified.**
- Promote **`specs/0016-v100-benchmarks-and-release/verification.md`** to `Status: Verified` (bringing total verified specs `0001`–`0016` to **`16`**).
- Update **`docs/roadmap.md`** so all `6` remaining `v1.0.0` tracks are marked `Verified`.
- Update **`README.md`** to reflect `v1.0.0`, pure `/v1/*` HTTP-JSON APIs, `homekv.v1` gRPC, RESP2/RESP3 gateway (`--resp_port`), TLS/mTLS & RBAC auth, feature-portable `hkvwal`, `--profile fast-release`, and link `docs/v1-benchmark-report.md` & ADR 0006.
- Update **`CHANGELOG.md`** with a complete `[1.0.0]` Keep-a-Changelog section covering Specs `0013`–`0016`.
- Update **`.github/workflows/release.yml`** to build, smoke-check (`--help`), and package all `5` release binaries (`homekv`, `hkvctl`, `hkvwal`, `hkvsim`, `hkvv1bench`) across the matrix (respecting Cargo feature requirements so `single-node`, `cluster-actor`, `cluster-raft`, and `combined` all build and pass `--locked`).

### `REQ-C4-007` — Release Certification Test, 24th Axiom Model & Protected Boundaries
- Add **`tests/v100_release_certification.rs`** validating `version == "1.0.0"`, pure `/v1/*` + `homekv.v1` + live v2-only data plane, unchanged Prometheus sample counts (`single = 33`, `actor = 61`, `raft = 31`, `DataPlaneV2MetricsSnapshot::SERIES_COUNT = 24`, `ActorClusterMetricsSnapshot::SERIES_COUNT = 24`), `16/16` verified specs, `docs/v1-benchmark-report.md` & ADR 0006 digest integrity, and `hkvv1bench` CLI/JSON schema compliance (including fail-closed `authoritative_performance_result`).
- Add the **24th bounded Axiom model** `symbolics/models/v1_release_certification.axl` + probe `symbolics/probes/v1_release_certification.rs`, wired into `symbolics/{models.lisp,probe,README.md,tests/relation_test.lisp}`, achieving **`24/24` `:allow`** and **`72/72` Z3 obligations** passing.
- Maintain **`0` diff bytes** on all **`16`** protected `symbolics/models/architecture.edn` modules and all **`4`** pinned `requirements.md` blobs (`specs/0001-homekv-v1/requirements.md`, `specs/0005-three-node-openraft/requirements.md`, `specs/0006-multi-raft-placement/requirements.md`, `specs/0007-persistence-hardening/requirements.md`).

## Non-Goals & Residual Honesty Disclosures
- Cross-shard multi-key ACID transactions, SQL, secondary indexes, and gossip-driven authoritative shard ownership remain out of scope for `v1.0.0`.
- On shared virtualized devboxes (such as the current 4-vCPU Linux VM where `redis-server`, `valkey-server`, `memcached`, and `perf` are not pre-installed), `authoritative_performance_result` MUST remain honestly `false`. Authoritative public leadership claims require re-running `hkvv1bench` on a dedicated, pinned bare-metal host matching [`docs/benchmarking.md`](../../docs/benchmarking.md).
- Bounded `.axl` models and benchmark runs certify declared obligations over observed executions; they do not constitute universal formal proof over arbitrary hardware faults or workloads.
- Wave 1 `.axl` models and specs MUST pass review (target: Claude Opus 5.5 Review Gate) before Wave 2 implementation begins.
