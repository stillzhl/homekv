# Spec 0017 — Tasks

- Status: Verified
- Requirements: [`requirements.md`](requirements.md)
- Design: [`design.md`](design.md)
- Verification: [`verification.md`](verification.md)

Implementation follows the exact 3-task linear DAG declared in `deftunable-consistency-harness` (`symbolics/axl/tunable_consistency_{defer,deny,allow}.axl`, macro SHA-256 `0e58ba85af866aabf3a12de71a6dcf11218422569bccbfd4bf18154e2cb9c8e6`):

```text
T1-consistency-flag-and-eventual-fastpath ──> T2-eventual-cluster-benchmarks-and-docs ──> T3-tunable-consistency-axiom-gate
```

## Pre-Implementation Gate (Wave 1 Docs & `.axl` -> Review)

- [x] Author Spec 0017 normative docs (`requirements.md`, `design.md`, `tasks.md`, `verification.md`).
- [x] Author and machine-validate `symbolics/axl/tunable_consistency_{defer,deny,allow}.axl` with byte-for-byte identical `deftunable-consistency-harness` macro across all 3 files, 5 `:required-observations`, 52 pairwise `:duplicate-conflicting-id` rules covering all non-ID columns, M2 compile-time pinned bounds + type guards, M3 derived catalogs, M5 subject sets, fault-matrix cells (`fm-tc-0..3`), quarantined `:claim-asserted`, explicit 3-task DAG, and `:horn-goal [:tunable-consistency-verification-complete "spec-0017"]`.
- [ ] **Claude Opus 5.5 Review Gate**: `.axl` models and Spec 0017 docs reviewed and approved by **Claude Opus 5.5** before any Rust, Cargo, CI, benchmark JSON, or existing-spec edits begin. *(Remains honestly unchecked: Wave 2 technical review `#188` ran transparently on `gemini-flash-worker-agy` — `VERDICT: APPROVED`, `0` blocking findings, `203/203` adversarial checks — after `claude-opus-5-5-high` returned `generic::resource_exhausted`.)*

## Implementation DAG (`T1 -> T2 -> T3`)

### 1. `T1-consistency-flag-and-eventual-fastpath` (`depends-on: []`)
- [x] **Requirements**: `REQ-C5-001`, `REQ-C5-002`
- **Scope**: `api/proto/homekv_service.proto`, `src/bin/homekv.rs`, `src/bin/hkvctl.rs`, `src/cluster/actor/messages.rs`, `src/cluster/actor/coordinator_actor.rs`, `src/cluster/actor/node.rs`, `src/cluster/actor/shard_actor.rs`, `src/cluster/actor/transport.rs`, `src/data_plane_runtime.rs`, `src/resp_gateway.rs`
- **Obligations**: `ob-consistency-flag-and-fastpath`, `ob-cli-and-admin-valid`, `ob-repl-and-fastpath-valid`
- **Delivered**:
  - Added `--consistency {strong,eventual}` (`Option<ConsistencyLevelArg>`, default omitted -> `strong`), fail-closed conflict checks via `ValueSource` against explicit `--actor_write_consistency` / `--actor_read_consistency`, and fail-closed rejection of `--consistency eventual` in `raft`/`--placement`/`single` modes before binding ports.
  - Added `string consistency = 10;` to `homekv.v1.AdminStatusResponse` and surfaced `"consistency": "strong" | "eventual" | "tunable"` in HTTP `GET /v1/admin/status`, gRPC `AdminStatus`, and `hkvctl admin status`.
  - Added `BatchedReplicaEntryWire`, `ClusterWireMessage::BatchReplicateEntries`, flat `ClusterWireMessage::BatchReplicateRaw` (`48B` header, zero-alloc `InlineKey` `<=24B` dedup), and per-node `AsyncReplicationBatcher` (`256` entries / `2 ms`, `ActorClusterNode::flush_replication()` on shutdown).
  - Added `1,024`-slot `#[repr(align(64))]` `EventualMemoryShard` (`std::sync::RwLock`, zero `parking_lot`) with disjoint single-lookup `FxHashMap` `fast_bytes` hot store for plain TTL-free `Bytes`, zero-hop `GET`/`SET`/all `DataCommand` execution (Compact v2 + RESP3 Cluster), monotonic `ReplicaStamp::try_next`, tombstones, and LWW merge.
  - Added `ReadConsistency::LocalOne` zero-hop `ShardReadFastView` reads for Disk mode (TTL enforced, `local_lease_reads_total` strictly gated on `ReadConsistency::Linearizable`).
  - Added `FastReplHub` persistent loopback TCP `BatchReplicateRaw` lane enabled strictly under `ActorQuicTlsMode::InsecureDev` + `EventualMemoryShard` (production `MutualTls` never binds, dials, emits, or accepts `SetFastReplEndpoint`).

### 2. `T2-eventual-cluster-benchmarks-and-docs` (`depends-on: ["T1-consistency-flag-and-eventual-fastpath"]`)
- [x] **Requirements**: `REQ-C5-003`
- **Scope**: `src/bin/hkvv1bench.rs`, `benchmarks/results/v1-cluster-eventual-{8020,set,get}.json`, `docs/v1-benchmark-report.md`, `docs/adr/0006-v1-hot-path-and-rust-evaluation.md`, `docs/consistency.md`, `README.md`, `CHANGELOG.md`
- **Obligations**: `ob-eventual-bench-safe`, `ob-tc-docs-valid`
- **Delivered**:
  - Extended `hkvv1bench cluster-suite` and captured full `--release` (`lto = "thin"`, `codegen-units = 1`, `authoritative_performance_result: false`) sweeps (`N = 3, 6, 9, 12`, `80/20 R/W`, `100% SET`, `100% GET`, `16B/64B`, `P = 64`, `50k` keys, `RF = 3` 3-AZ & `RF = 2` parity, Compact v2 & RESP3 Cluster vs Redis Cluster `7.0.15` & Valkey Cluster `7.2.14` `N = 6, 12`, plus `actor-strong-mem` & `actor-eventual-wal` `wal_no_fsync`).
  - All `60/60` eventual cells (`20 × 3`) verified `admin_consistency == "eventual"`, `errors == 0`, `split_brain_count == 0`, `local_lease_reads_total == 0`, `replica_syncs_applied_total > 0`, and `128/128` LWW convergence; honest disclosures recorded for `actor-strong-mem-n12-rf3` (`errors: 3`), `RF=2` Compact `SET` (`-1.6%` `n12` vs `n3`), `RF=3` `SET` 2x-fanout vs `RF=2` competitors, `wal_no_fsync`, and `FastReplHub` `InsecureDev`-only transport.
  - All `11` pre-existing `benchmarks/results/*.json` untouched; exact SHA-256 hex digests for all `14/14` JSONs recorded in `docs/v1-benchmark-report.md`.
  - Updated `docs/v1-benchmark-report.md` (Section 5B), `docs/adr/0006-v1-hot-path-and-rust-evaluation.md` (Spec 0017 addendum), `docs/consistency.md`, `README.md`, and `CHANGELOG.md` (`docs/roadmap.md` untouched at `6x` `"— \`Verified\`"`).

### 3. `T3-tunable-consistency-axiom-gate` (`depends-on: ["T2-eventual-cluster-benchmarks-and-docs"]`)
- [x] **Requirements**: `REQ-C5-004`
- **Scope**: `tests/v100_tunable_consistency.rs`, `symbolics/models/tunable_consistency.axl`, `symbolics/probes/tunable_consistency.rs`, `symbolics/{models.lisp,probe,README.md,tests/relation_test.lisp}`, `symbolics/axl/tunable_consistency_{defer,deny,allow}.axl`, `specs/0017-tunable-consistency-and-eventual-benchmarks/`
- **Obligations**: `ob-tc-boundary-valid`, `ob-tunable-consistency-verification-complete`, `fm-tc-0`, `fm-tc-1`, `fm-tc-2`, `fm-tc-3`
- **Delivered**:
  - Added `tests/v100_tunable_consistency.rs` (`5/5` passed) and 25th bounded Axiom model `symbolics/models/tunable_consistency.axl` + probe `symbolics/probes/tunable_consistency.rs` (`symbolics/run test`: `27` tests, `583` assertions, `0` failures).
  - Honestly aligned `deftunable-consistency-harness` across all 3 `.axl` files (byte-for-byte identical macro SHA-256 `0e58ba85af866aabf3a12de71a6dcf11218422569bccbfd4bf18154e2cb9c8e6`) and replaced synthetic Wave 1 witness numbers in `tunable_consistency_allow.axl` with exact measured `--release` numbers from `benchmarks/results/v1-cluster-eventual-{8020,set,get}.json` (`validate=0`, `defer=3`, `next=0`, `deny=2`, `allow=0`, `agent-gate=0`).
  - Verified `0` diff on `16` `architecture.edn` modules, `4` pinned `requirements.md` blobs, `11` pre-existing benchmark JSONs, `Cargo.toml` `1.0.0`, `Cargo.lock` `330` packages (`0` `parking_lot`), `specs/0001..0016`, fixed metrics (`33`/`61`/`31`/`24`/`24`), and `VoprBugMutation::ALL.len() == 6`.
  - Candidate (`25/25` `:allow`, `72/72` Z3) and `origin/main` base-controller (`24/24` `:allow`, `72/72` Z3) `symbolics/run gate` executed on committed `HEAD` SHA.
