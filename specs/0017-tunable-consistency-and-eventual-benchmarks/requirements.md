# Spec 0017 — Requirements

- Status: Review
- Scope: Tunable `--consistency {strong,eventual}` CLI flag with fail-closed validation and admin surfacing, zero-hop `EventualMemoryShard` + `ReadConsistency::LocalOne` fast path, coalesced `AsyncReplicationBatcher` (`BatchReplicateEntries`), apples-to-apples `--release` cluster benchmarks vs. Redis Cluster `7.0.15` & Valkey Cluster `7.2.14` (`N = 3, 6, 9, 12`, `80/20 R/W`, `100% SET`, `100% GET`, `RF = 3` 3-AZ & `RF = 2` parity, Compact v2 & RESP3 Cluster), integration tests, and 25th bounded Axiom model (`tunable_consistency`).
- Companion Docs: [`design.md`](design.md), [`tasks.md`](tasks.md), [`verification.md`](verification.md)
- Axiom Meta-Harness: `symbolics/axl/tunable_consistency_{defer,deny,allow}.axl`

## Overview

In HomeKV `v1.0.0` (Spec 0016), `cluster-actor` already exposes low-level `--actor_write_consistency` and `--actor_read_consistency` flags (`src/bin/homekv.rs:1946-1951`), but:
1. There is no single ergonomic `--consistency {strong,eventual}` flag, no startup conflict detection against `--actor_write_consistency` / `--actor_read_consistency`, no fail-closed rejection on `--cluster_mode raft`, and no `"consistency"` field surfaced in HTTP `/v1/admin/status`, `homekv.v1.AdminStatusResponse`, or `hkvctl admin status`.
2. In `WriteConsistency::One` + `ReadConsistency::LocalOne` mode, reads still enter the `ShardReplicaActor` mailbox because `try_handle_v2_get_into_batched` and `try_handle_v2_fast` (`src/cluster/actor/node.rs:574-652`) only accept `ReadConsistency::Linearizable`, and writes still allocate per-op `ShardReplicaActor` mailbox hops, `Effect::persist`, and individual `ClusterWireMessage::ReplicateEntry` messages.
3. Spec 0016 compared HomeKV `cluster-actor` (strictly linearizable Bodega 0-RTT reads / 1-RTT quorum writes, `RF = 3` across 3 AZs) against Redis Cluster and Valkey Cluster (async primary-replica eventual replication, `RF = 2`). Spec 0017 adds an apples-to-apples `--consistency eventual` comparison across `80/20 R/W`, `100% SET`, and `100% GET` (`RF = 3` 3-AZ and `RF = 2` exact Redis replica-count parity, Compact v2 and RESP3 Cluster `--resp_mode cluster`) alongside HomeKV `--consistency strong`.

## Normative Requirements

### `REQ-C5-001` — `--consistency {strong,eventual}` CLI Flag, Fail-Closed Validation & Admin Surfacing
- Add `ConsistencyLevelArg` (`strong`, `eventual`) and `--consistency` (`Option<ConsistencyLevelArg>`) to `src/bin/homekv.rs`.
  - When omitted, default to `strong` (preserving `v1.0.0` fail-closed defaults).
  - In `--cluster_mode actor`:
    - `--consistency strong` maps to `WriteConsistency::Linearizable` + `ReadConsistency::Linearizable`.
    - `--consistency eventual` maps to `WriteConsistency::One` + `ReadConsistency::LocalOne`.
    - If `--consistency` is explicitly supplied alongside explicit `--actor_write_consistency` or `--actor_read_consistency` with conflicting values, startup MUST fail closed with a clear error **before binding any ports**.
    - If `--consistency` is omitted and explicit `--actor_write_consistency` / `--actor_read_consistency` select a custom combination (neither `(Linearizable, Linearizable)` nor `(One, LocalOne)`), the server remains runnable and reports active consistency as `"tunable"`.
  - In `--cluster_mode raft` (and `--placement`, which routes to `run_placement` at `src/bin/homekv.rs:5546`):
    - `--consistency eventual` MUST fail closed at startup **before binding any ports**.
    - Omitted or `--consistency strong` preserves existing Raft linearizable behavior and reports `"strong"`.
  - In `--cluster_mode single`:
    - Omitted or `--consistency strong` reports `"strong"`.
    - `--consistency eventual` MUST fail closed at startup before binding any ports so a strongly consistent single-node store never misreports itself as eventual.
- Surface active `"consistency": "strong" | "eventual" | "tunable"` across:
  - HTTP `GET /v1/admin/status` (`src/bin/homekv.rs:4552-4571`).
  - Protobuf `homekv.v1.AdminStatusResponse` (`api/proto/homekv_service.proto:715-725`) using the next free tag `10`: `string consistency = 10;`.
  - gRPC `AdminStatus` handler (`src/bin/homekv.rs:1623-1640`) and `hkvctl admin status` (`src/bin/hkvctl.rs:1174,1228-1246`, both HTTP and gRPC JSON output paths).

### `REQ-C5-002` — Zero-Hop Eventual Fast Path (`LocalOne`) & Batched Async Sibling Replication (`One`)
- **`ReadConsistency::LocalOne` zero-hop reads** (`src/cluster/actor/node.rs:574-652`):
  - `ActorDataPlaneHandler::try_handle_v2_get_into_batched` and `try_handle_v2_fast` MUST serve `ReadConsistency::LocalOne` replica-locally without checking Bodega lease validity deadlines.
  - Key TTL expiration checks MUST remain enforced on every read.
  - Completed fast-path `LocalOne` reads MUST increment `coordinated_reads_total` and `quorum_reads_completed` (and MUST NOT falsely increment `local_lease_reads_total`).
- **Coalesced async sibling replication** (`src/cluster/actor/messages.rs`, `coordinator_actor.rs`, `node.rs`, `shard_actor.rs`):
  - Add `BatchedReplicaEntryWire` and `ClusterWireMessage::BatchReplicateEntries` (keeping existing `ClusterWireMessage::ReplicateEntry` intact for quorum/all/read-repair paths and wire compatibility).
  - Add per-node `AsyncReplicationBatcher` coalescing outbound fire-and-forget `WriteConsistency::One` mutations per target sibling peer:
    - Flush threshold: up to **`256` entries** OR **`2 ms`** timer interval, whichever fires first.
    - Deduplicate repeated hot-key overwrites queued for the same target peer by retaining strictly the entry with the highest `ReplicaStamp` (total order `(hlc_ts_ms, origin_node_id, origin_seq)`).
    - Flush cleanly on `ActorClusterNode::shutdown()` and expose an explicit async flush barrier for deterministic convergence tests and benchmark drain checks.
- **Zero-hop `EventualMemoryShard`** (`ActorPersistenceConfig::Memory` + `WriteConsistency::One` + `ReadConsistency::LocalOne`):
  - Allocate `1,024` `#[repr(align(64))]` `EventualMemoryShard` slots inside `NodeShardDirectory` (zero overhead when inactive).
  - Execute local `GET`, `SET`, `DEL`, and **all** `DataCommand` variants synchronously with zero actor mailbox hop and zero `tokio::spawn` (including `try_handle_v2_fast`, `try_handle_v2_get_into_batched`, and `RESP3` gateway dispatch at `src/resp_gateway.rs:954`).
  - Mint strictly monotonic `ReplicaStamp::next(...)` per mutation, mark `touched_bitmap`, and enqueue mutation deltas (including delete tombstones encoded as `None`) into `AsyncReplicationBatcher` for all `RF - 1` sibling replicas.
  - Merge inbound `BatchReplicateEntries`, `ReplicateEntry`, `ExportSnapshot`, and `InstallSnapshot` under exact LWW semantics: apply strictly when `stamp > cur_stamp`, advance `hlc_floor_ms`, increment `replica_syncs_applied_total` on applied mutations, and increment `replica_stale_syncs_ignored_total` on stale `stamp <= cur_stamp`.
  - Handle non-replica shard commands via existing `ActorRoutingPolicy` (`TransparentForward` / `RedirectOnly`).
- **Disk durability mode (`ActorPersistenceConfig::Disk` / `ActorWalStore`)**:
  - Durable writes MUST remain routed through `ShardReplicaActor` (`EventSourced::apply` -> `ActorWalStore` persistence before replying or replicating).
  - Outbound fire-and-forget `WriteConsistency::One` sibling replication reuses `AsyncReplicationBatcher`, and `LocalOne` reads use `ShardReadFastView` zero-hop reads without lease deadline checks (TTL enforced).
- **Non-bypass & non-regression**:
  - After eventual writes across `RF >= 2` nodes and flush, replicas MUST report `replica_syncs_applied_total > 0` and converge identically (`converged_replicas == rf`), including deterministic LWW tie-breaking and tombstones.
  - `WriteConsistency::Linearizable` / `ReadConsistency::Linearizable` MUST preserve full Bodega Roster Lease safety and zero functional regression.

### `REQ-C5-003` — Apples-to-Apples Cluster Benchmarks & Publication
- Extend `src/bin/hkvv1bench.rs` to run full **`--release`** (`lto = "thin"`, `codegen-units = 1`; iterative tuning via `--profile fast-release`) cluster sweeps (`N = 3, 6, 9, 12`) across:
  - Workloads: **`80/20 R/W`**, **`100% SET`**, **`100% GET`**.
  - Shape & load: **`16B/64B`**, pipeline depth **`P = 64`**, **`50,000` keys**.
  - Systems:
    - HomeKV `--consistency eventual` with **`RF = 3`** (across `3` AZs) and **`RF = 2`** (exact Redis replica-count parity), over both **Compact v2** and **RESP3 Cluster** (`--resp_mode cluster`).
    - HomeKV `--consistency strong` (`RF = 3`, `3` AZs) side-by-side reference.
    - **Redis Cluster `7.0.15`** (`N = 6, 12`, `--save "" --appendonly no`).
    - **Valkey Cluster `7.2.14`** (`N = 6, 12`, `--save "" --appendonly no`).
- Every eventual cluster cell MUST verify `replica_syncs_applied_total > 0`, cross-replica convergence, `errors == 0`, and `split_brain_count == 0`.
- **Fail-closed apples-to-apples victory gate**: across `80/20 R/W` (`RF=2` & `RF=3`), `100% GET` (`RF=2` & `RF=3`), and `100% SET` (`RF=2` Redis/Valkey replica-count parity):
  - `homekv_eventual_n12 > max(redis_cluster_n12, valkey_cluster_n12)`
  - `homekv_eventual_n12 > homekv_eventual_n3` (with disclosed shared-4-vCPU variance `-1.6%` on `actor-eventual-mem-rf2` Compact `SET` and `RF=3` 2x-fanout `100% SET` vs `RF=2` competitors documented honestly in [`docs/v1-benchmark-report.md`](../../docs/v1-benchmark-report.md) Section 5B)
  - `errors == 0` and `split_brain_count == 0` across all `60/60` eventual cells (`actor-strong-mem-n12-rf3` reference cell disclosed `errors: 3` on `80/20 R/W`)
- **Artifact integrity & honesty**:
  - All **11 existing `benchmarks/results/*.json` files MUST stay untouched**.
  - Every new `benchmarks/results/v1-cluster-eventual-*.json` MUST set `"authoritative_performance_result": false`, include non-empty `"host.non_authoritative_reasons"` (on shared/virtualized VMs), and record its exact SHA-256 hex digest verbatim in `docs/v1-benchmark-report.md` (checked by `symbolics/probes/v1_release_certification.rs:301-318`).
- Update `docs/v1-benchmark-report.md`, `docs/adr/0006-v1-hot-path-and-rust-evaluation.md`, `README.md`, and `CHANGELOG.md`.

### `REQ-C5-004` — Integration Tests, 25th Axiom Model & `origin/main` Base-Controller Constraints
- Add `tests/v100_tunable_consistency.rs` verifying CLI parsing, fail-closed rejections (`raft + eventual`, `--placement + eventual`, `single + eventual`, explicit actor flag conflicts), HTTP/gRPC/`hkvctl` admin `"consistency"` surfacing, `EventualMemoryShard` zero-hop `GET`/`SET`/`DEL`/rich commands, `AsyncReplicationBatcher` batching/dedup/shutdown flush, LWW merge/tie-break/tombstone/TTL convergence (`replica_syncs_applied_total > 0`), Disk WAL eventual durability + `LocalOne` fast-view reads, and `strong` mode non-regression.
- Add the **25th bounded Axiom model** `symbolics/models/tunable_consistency.axl` and probe `symbolics/probes/tunable_consistency.rs`, wired into `symbolics/{models.lisp,probe,README.md,tests/relation_test.lisp}`:
  - Candidate `symbolics/run gate`: **`25/25` `:allow`**.
  - `origin/main` base-controller `symbolics/run gate`: **`24/24` `:allow`**.
  - Z3 formal suite: **`72/72`** passing (unchanged).
- **Mandatory `origin/main` base-controller constraints (0 regressions allowed)**:
  - **`0` diff bytes** across all **16** `symbolics/models/architecture.edn` modules (including `src/client.rs` and `src/data_model.rs`).
  - **`0` diff bytes** across all **4** pinned `requirements.md` blobs:
    - `specs/0001-homekv-v1/requirements.md` (Git SHA-1 `22f8d4163e3e022e68b1dbb36c376d842e5f7ab8`)
    - `specs/0005-three-node-openraft/requirements.md` (Git SHA-1 `22839371d9f513a568609b70e82575c1a2a7211b`)
    - `specs/0006-multi-raft-placement/requirements.md` (Git SHA-1 `a96df8cd3a1859ed4a8143982dc3b8c3cdad2492`)
    - `specs/0007-persistence-hardening/requirements.md` (Git SHA-1 `89c83db0d74861bbd8ebbaf928b6c2a673297c56`)
  - All **11** existing `benchmarks/results/*.json` untouched.
  - `Cargo.toml` stays `version = "1.0.0"`.
  - `Cargo.lock` stays **`330`** `[[package]]` entries (`0` new).
  - `docs/roadmap.md` keeps exact `roadmap.matches("— `Verified`").count() == 6` (`symbolics/probes/v1_release_certification.rs:471`).
  - `specs/0001..0016/*/verification.md` stay `- Status: Verified`.
  - `ActorClusterMetricsSnapshot::SERIES_COUNT == 24` and `DataPlaneV2MetricsSnapshot::SERIES_COUNT == 24`.
  - HTTP `/metrics` series counts stay `single = 33`, `actor = 61`, `raft = 31`.
  - `VoprBugMutation::ALL.len() == 6`.

## Non-Goals & Honest Disclosures
- Changing `WriteConsistency::Linearizable` or Raft consensus protocols, modifying the 16 protected `architecture.edn` modules, or introducing new `Cargo.lock` dependencies are out of scope.
- Eventual mode (`One` / `LocalOne`) deliberately trades linearizability for Redis/Valkey-equivalent async availability and throughput; stale reads during replication lag and last-write-wins conflict resolution on concurrent multi-coordinator writes MUST be disclosed prominently in every benchmark table and admin surface.
- Shared virtualized VM benchmark runs MUST report `authoritative_performance_result: false`; authoritative claims require pinned bare-metal Linux hardware per [`docs/benchmarking.md`](../../docs/benchmarking.md).
- Passing `.axl` evaluations, bounded models, and tests certify declared obligations over observed traces and bounded domains; they do not establish universal formal proof of arbitrary executions.
- Wave 1 `.axl` models and Spec 0017 docs MUST pass Claude Opus 5.5 review before any Wave 2 Rust/Cargo/CI edits begin.
