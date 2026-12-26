# Spec 0001 — HomeKV v1 Verification Plan

- Status: Verified (2026-12-26, `v1.0.0` release cut; child specs `0002`–`0015` Verified, `0016` completing Wave 4 release certification; `authoritative_performance_result: false` on shared VM disclosed honestly)
- Requirements: `requirements.md` (pinned, untouched)
- Design: `design.md`
- Tracking issue: #7

Spec 0001 is promoted in place to `Verified` for `v1.0.0` with all child specs `0002`–`0015` verified and `0016` benchmark/release deliverables in place. (Final `v1_release_certification` bounded model and `v100_release_certification` integration test run in Spec 0016 Wave 4.)

## Requirement-to-verification matrix

| Requirement | Verification Evidence (`Specs 0002`–`0016`) | Status |
| --- | --- | --- |
| `REQ-DATA-001/002/003` | Deterministic shard-owned CRUD tests across restarts, leader changes, pure `/v1/*` HTTP-JSON, `homekv.v1` gRPC, Compact Data Plane v2, and RESP2/RESP3 ([`0003`](../0003-shard-owned-engine/verification.md), [`0005`](../0005-three-node-openraft/verification.md), [`0008`](../0008-rich-data-structures-ttl-cas/verification.md), [`0009`](../0009-compact-protocol-v2-rust-sdk/verification.md), [`0015`](../0015-v1-apis-resp3-wal-admin/verification.md) PR `#148`) | `PASS` |
| `REQ-DATA-004` | Concurrent single-shard atomic batch histories via `POST /v1/batch`, Compact v2, and OpenRaft/Actor state machines; no partial visibility ([`0003`](../0003-shard-owned-engine/verification.md), [`0008`](../0008-rich-data-structures-ttl-cas/verification.md), [`0015`](../0015-v1-apis-resp3-wal-admin/verification.md)) | `PASS` |
| `REQ-DATA-005` | APIs, docs, and `README.md` explicitly scope atomicity to a single logical shard; no cross-shard transactions advertised | `PASS` |
| `REQ-SHARD-001/004/005` | Deterministic `XXH3_64(key) & 1023` mapping across `1,024` logical shards with golden-vector tests ([`0003`](../0003-shard-owned-engine/verification.md), [`0006`](../0006-multi-raft-placement/verification.md), [`0010`](../0010-modular-cluster-and-tellus-actor-mode/verification.md)) | `PASS` |
| `REQ-SHARD-002` | Ownership transitions occur solely via authoritative `PlacementNode` Raft config (`cluster-raft`) or joint-quorum `ShardReconfigState` (`cluster-actor`, [`0013`](../0013-multiprocess-raft-and-actor-reconfig/verification.md) PR `#146`) | `PASS` |
| `REQ-SHARD-003` | Stale route epoch redirects (`RouteRedirect` / `Status::StaleRouteOrNotOwner` / `Status::WrongShard`) verified in `HomeKvClient` & integration suites ([`0006`](../0006-multi-raft-placement/verification.md), [`0009`](../0009-compact-protocol-v2-rust-sdk/verification.md) PR `#139`) | `PASS` |
| `REQ-CONS-001` | WGL real-time linearizability checking over concurrent histories in `m3_linearizable_history` and dual-mode `hkvsim` VOPR campaigns (`216` runs, `12` mutations caught; [`0005`](../0005-three-node-openraft/verification.md), [`0011`](../0011-vopr-failure-simulation/verification.md) PR `#144`) | `PASS` |
| `REQ-CONS-002` | Stale-leader/partition tests & monotonic `Ballot` fence checks reject writes after authority loss; `72/72` Z3 `4.13.3` formal proofs/witnesses/mutants ([`0005`](../0005-three-node-openraft/verification.md), [`0010`](../0010-modular-cluster-and-tellus-actor-mode/verification.md), [`0013`](../0013-multiprocess-raft-and-actor-reconfig/verification.md) PR `#146`) | `PASS` |
| `REQ-CONS-003/004/006` | Safe `ReadIndex` barrier in `cluster-raft`; drift-safe monotonic Bodega Roster Leases with dirty-slot Read-Hold and Dekker-fenced (`SeqCst`) `ShardReadFastView` in `cluster-actor` ([`0005`](../0005-three-node-openraft/verification.md), [`0010`](../0010-modular-cluster-and-tellus-actor-mode/verification.md), [`0013`](../0013-multiprocess-raft-and-actor-reconfig/verification.md)) | `PASS` |
| `REQ-CONS-005` | Minority partition cannot form majority quorum or acknowledge strongly consistent writes (`hkvsim`, `actor_leases.axl` `23` Z3 obligations, `m3`/`m4` matrices) | `PASS` |
| `REQ-DUR-001/002/005` | Quorum durable WAL boundary (`fsync`) verified across leader `SIGKILL` failover and restart catch-up in both single-group and 3-OS-process `cluster-raft` TCP wire runs ([`0005`](../0005-three-node-openraft/verification.md), [`0007`](../0007-persistence-hardening/verification.md), [`0013`](../0013-multiprocess-raft-and-actor-reconfig/verification.md) PR `#146`) | `PASS` |
| `REQ-DUR-003/004` | Segmented Raft WAL (`HKVWAL01`/`HKVMTA01`), `ActorWalStore` (`HKVAWL01`/`HKVAMT01`/`HKVASN01`/`HKVAID01`), Snapshot v2 cross-checks, newest-only torn-tail recovery, corruption rejection, and feature-portable `hkvwal` parity ([`0007`](../0007-persistence-hardening/verification.md), [`0010`](../0010-modular-cluster-and-tellus-actor-mode/verification.md), [`0015`](../0015-v1-apis-resp3-wal-admin/verification.md) PR `#148`) | `PASS` |
| `REQ-DUR-006` | Relaxed modes (`--actor_ephemeral_memory`, `--actor_no_fsync`, HLC LWW) are explicitly named, opt-in only, and labeled in [`docs/v1-benchmark-report.md`](../../docs/v1-benchmark-report.md) (`wal_no_fsync` disclosed verbatim) | `PASS` |
| `REQ-FAIL-001` | Advisory UDP gossip (`gossip` feature) never mutates authoritative shard ownership or leadership ([`0006`](../0006-multi-raft-placement/verification.md), [`0010`](../0010-modular-cluster-and-tellus-actor-mode/verification.md)) | `PASS` |
| `REQ-FAIL-002/003` | Leader `SIGKILL` failover, election, stale-request rejection, and recovery verified in `cluster-raft` TCP wire, `cluster-actor` Tier-4 (`primary_sigkill_failover`, `0` lost keys, `0` split-brain), and `hkvsim` ([`0011`](../0011-vopr-failure-simulation/verification.md), [`0013`](../0013-multiprocess-raft-and-actor-reconfig/verification.md), [`v1-tier4-failover.json`](../../benchmarks/results/v1-tier4-failover.json)) | `PASS` |
| `REQ-FAIL-004` | Joint-quorum `C_old,new` `N=3 -> N=5` live reconfiguration under traffic (`526.4 ms`, `max_outage_gap=0.0 ms`, `42/42` probes OK, `0` lost keys, `0` split-brain) plus `hkvsim` `N=5, RF=3` campaigns ([`0013`](../0013-multiprocess-raft-and-actor-reconfig/verification.md) PR `#146`, [`docs/v1-benchmark-report.md`](../../docs/v1-benchmark-report.md)) | `PASS` |
| `REQ-FAIL-005` | Storage fault injection (`9` Actor + `8` Raft fault classes in `hkvsim`) plus crash/truncation WAL & snapshot tests ([`0007`](../0007-persistence-hardening/verification.md), [`0011`](../0011-vopr-failure-simulation/verification.md)) | `PASS` |
| `REQ-RETRY-001/002/003` | Idempotent PUT/DELETE/batches plus replicated `IdempotencyToken` `DedupTable` (accepted in Spec 0008, replicated in `cluster-raft` & `cluster-actor` `HKVAID01`, default `IdempotencySession` in `HomeKvClient`) ([`0008`](../0008-rich-data-structures-ttl-cas/verification.md), [`0009`](../0009-compact-protocol-v2-rust-sdk/verification.md), [`0010`](../0010-modular-cluster-and-tellus-actor-mode/verification.md)) | `PASS` |
| `REQ-PERF-001/002/003/004` | Shared-nothing `ShardStore` (no global lock, no full-store copy); Single-Node `resp3-p1-get` `p99 = 262.1µs`, `compact-p1-get` `p99 = 286.7µs`, `compact-p64-get` `2,056,175 ops/s`; `cluster-actor` `N=3->12` scales `+23.8%` (`actor-mem` `2.79M ops/s`) / `+28.6%` (`actor-wal` `wal_no_fsync` `2.98M ops/s`) ([`0003`](../0003-shard-owned-engine/verification.md), [`docs/v1-benchmark-report.md`](../../docs/v1-benchmark-report.md), [`ADR 0006`](../../docs/adr/0006-v1-hot-path-and-rust-evaluation.md)) | `PASS` |
| `REQ-PERF-005/006` | `hkvv1bench` JSON bundles report `ops/s`, HDR `p50`/`p95`/`p99`/`p99.9`/`max`, `VmRSS` bytes/key, CPU%, toolchain, exact SHA-256 digests, and explicit semantic/consistency/durability disclosures ([`docs/v1-benchmark-report.md`](../../docs/v1-benchmark-report.md)) | `PASS` |
| `REQ-OPS-001/002/003` | Bounded HTTP/1.1 (`/healthz`, `/readyz`, `/metrics`, `/v1/topology`, `/v1/admin/*`), fixed-cardinality Prometheus (`single=33`, `actor=61`, `raft=31`, `DataPlaneV2=24`, `ActorCluster=24`), bounded admission returning `Status::Overloaded`, `rustls` TLS/mTLS + RBAC + `SIGHUP` rotation ([`0012`](../0012-v040-release-hardening/verification.md), [`0014`](../0014-tls-mtls-and-auth/verification.md) PR `#147`, [`0015`](../0015-v1-apis-resp3-wal-admin/verification.md) PR `#148`) | `PASS` |
| `REQ-LANG-001` | Rust-first retained after `v1.0.0` optimization and Rust vs. Zig / kernel-bypass evaluation ([`ADR 0001`](../../docs/adr/0001-rust-vs-zig.md), [`ADR 0006`](../../docs/adr/0006-v1-hot-path-and-rust-evaluation.md)): pure Rust beats C baselines `1.80x–2.06x` single-node (`P=64`) and `+13.8%–+22.3%` cluster (`N=12`) | `PASS` |
| `REQ-BENCH-AUTH-001/002` | Every `v1.0.0` JSON bundle records full host/kernel/CPU/RAM/compiler/network metadata and fail-closed `authoritative_performance_result: false` on the shared 4-vCPU KVM VM; dedicated pinned bare-metal `authoritative_performance_result: true` publication remains an explicitly disclosed post-`v1.0.0` hardware follow-up ([`docs/v1-benchmark-report.md`](../../docs/v1-benchmark-report.md)) | `PASS` (non-authoritative VM disclosed) |
| `REQ-RAFT-001/002/003/004` | Pinned `openraft = "=0.9.25"` with HomeKV-owned WAL/snapshot storage, `"HKRW"` multi-process TCP/mTLS peer wire transport (`src/cluster/raft_wire.rs`), state machine, and `PlacementNode` ([`0005`](../0005-three-node-openraft/verification.md), [`0006`](../0006-multi-raft-placement/verification.md), [`0013`](../0013-multiprocess-raft-and-actor-reconfig/verification.md) PR `#146`, [`0014`](../0014-tls-mtls-and-auth/verification.md) PR `#147`) | `PASS` |
| `REQ-SDD-001..005` | Child specs `0002`–`0016` followed Requirements -> Design -> Tasks -> `.axl` Modeling -> Implementation -> Verification with milestone boundaries, pinned `requirements.md` blobs (`0001`, `0005`, `0006`, `0007`), and `16` untouched `architecture.edn` modules | `PASS` |

## C1 — Deterministic state-machine tests

Verified across `0003`, `0005`, `0008`, `0009`, `0010`, and `0015` (strings, `Int64`, `Hash`, `List`, `Set`, `ZSet`, CAS, deterministic consensus TTL, `IdempotencyToken` dedup, atomic single-shard batches, snapshot/replay equivalence).

## C2 — Concurrent linearizability histories

Verified via `m3_linearizable_history`, `m4_routing_histories`, `m9_client_e2e`, `actor_cluster`, `v100_consensus_wire_and_reconfig`, and dual-mode `hkvsim` WGL linearizability campaigns (`216` runs + `N=5, RF=3` reconfig seeds; `0` violations).

## C3 — Consensus authority tests

Verified via `m3`/`m4` matrices, 3-OS-process `homekv --cluster_mode raft` TCP & mTLS failover/catch-up (`0013` PR `#146`, `0014` PR `#147`), `cluster-actor` joint-quorum `C_old,new` reconfig, and `72/72` Z3 `4.13.3` formal obligations (`55` proofs, `6` witnesses, `11` mutants).

## C4 — Durability/recovery & C5 — Corruption tests

Verified via `m5_recovery_and_wal_tool`, `m5_corruption`, `m5_snapshot_admission`, `m5_snapshot_hardening`, `hkvsim` storage fault injectors, `ActorWalStore` recovery tests, and feature-portable `hkvwal` parity for both Raft (`HKVWAL01`/`HKVMTA01`) and Actor (`HKVAWL01`/`HKVAMT01`/`HKVASN01`/`HKVAID01`) directories (`0007`, `0010`, `0011`, `0015` PR `#148`).

## Performance & Release Verification Artifacts

- **P0–P4 suites**: [`0002`](../0002-baseline-benchmark/verification.md) (M0 baseline), [`0003`](../0003-shard-owned-engine/verification.md) (M1), [`0004`](../0004-compact-data-plane/verification.md) (M2), [`0005`](../0005-three-node-openraft/verification.md) (M3), [`0006`](../0006-multi-raft-placement/verification.md) (M4), and `v1.0.0` comparative Single-Node, Cluster (`N=3,6,9,12`), and Tier-4 suites in [`docs/v1-benchmark-report.md`](../../docs/v1-benchmark-report.md) with raw JSON SHA-256 digests under `benchmarks/results/`.
- **Architecture & Language Decision**: [`docs/adr/0006-v1-hot-path-and-rust-evaluation.md`](../../docs/adr/0006-v1-hot-path-and-rust-evaluation.md).
- **API, Security & Operations**: Pure `/v1/*` HTTP-JSON, `homekv.v1` gRPC, live v2-only `--data_port` (`20003`), RESP2/RESP3 `--resp_port`, `rustls` TLS/mTLS + RBAC + `SIGHUP` rotation (`0014` PR `#147`, `0015` PR `#148`).
- **Release Packaging**: `Cargo.toml` / `Cargo.lock` `1.0.0`, [`README.md`](../../README.md), [`CHANGELOG.md`](../../CHANGELOG.md), [`docs/roadmap.md`](../../docs/roadmap.md), and `.github/workflows/release.yml` packaging all 5 binaries (`homekv`, `hkvctl`, `hkvwal`, `hkvsim`, `hkvv1bench`).

## Release Gate & Honest Guarantee Scope

1. All correctness suites for Specs `0002`–`0015` pass (`0` unresolved spec deviations).
2. Consistency, durability, replication factor, workload, hardware, toolchain, `p50`/`p95`/`p99`/`p99.9`, `VmRSS`, CPU%, and semantic deltas are stated verbatim in [`docs/v1-benchmark-report.md`](../../docs/v1-benchmark-report.md).
3. Shared-VM runs honestly emit `authoritative_performance_result: false`; authoritative public strong-consistency comparative claims require re-running `hkvv1bench` on dedicated, pinned bare-metal Linux hardware per [`docs/benchmarking.md`](../../docs/benchmarking.md).
4. Wave 2 `.axl` reviews for Specs `0013`–`0015` ran on `gemini-flash-worker-agy` while `claude-opus-5-5-high` third-party quota was exhausted (recorded transparently in each child spec and `CHANGELOG.md`).
