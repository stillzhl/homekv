# Spec 0008 — Rich Data Structures, Deterministic TTL, CAS, and Replicated Deduplication Tasks

- Status: Accepted
- Requirements: `requirements.md`
- Design: `design.md`
- Tracking issue: #115
- Dependency: Spec 0007 Verified (`docs/m5-verification-evidence.md`, `b754a66b291464a3c820b5a7dc62369bf9c5711e`)

Every semantic slice requires its own focused PR, requirement/task traceability, complete required CI (`build` + `HomeKV Axiom safety`), and review of exact tested head/base/merge identity. A later task may begin only after its prerequisite is merged. No task may weaken a Verified M0–M5 assertion (`REQ-DM-BASE-004`), modify `HomeKvStateMachine::install_snapshot`'s safety guards silently, or leak unbounded cardinality metrics.

## M8-S0 — Accept Spec 0008

- Author/review `requirements.md`, `design.md`, `tasks.md`, and `verification.md` together against issue #115 and parent `REQ-RETRY-003`.
- Record acceptance decisions on deterministic leader-stamped TTL (`command_ts_ms`), bounded replicated deduplication (enabled by default in Spec 0009 `HomeKvClient`), downstream Spec 0010 RESP3 routing modes (`--resp-mode=proxy` default + `--resp-mode=cluster` `-MOVED`), and TigerBeetle-style DST readiness (`REQ-DM-BASE-006`).
- No semantic implementation changes.

Completion: all four documents are internally consistent, falsifiable, `Accepted`, and merged on `main` with green CI.

## M8-T1 — Core `data_model` crate module and boundary rules

Depends on: `M8-S0` (spec Accepted)

Requirements: `REQ-DM-BASE-002/003/005/006`, `REQ-DM-TYPE-001..009`, `REQ-DM-CAS-001..004`, `REQ-DM-DEDUP-002/003/005`, `REQ-DM-SNAP-002`, `REQ-DM-OPS-001/002`

Deliver:
- pure leaf module `src/data_model.rs` (zero Raft, WAL, networking, bare wall-clock, or ambient RNG calls):
  - `TotalF64` (finite/normalizes `-0.0`, rejects `NaN`/`±inf`), dual-indexed `SortedSet`, `DataValue`, `EntryRecord`, `DataModelLimits`, `ShardData`;
  - DST primitives (`REQ-DM-BASE-006`): `Clock` trait (`SystemClock`, `SimClock`), deterministic `SeededRng(u64)`, `ShardData::state_digest() -> u64`, and pure `ExpirySweeper::collect_expired`;
  - full command/response implementation for `Bytes`, `Int64` (checked arithmetic), `Hash`, `List`, `Set`, and `ZSet` (`NX`/`XX`/`GT`/`LT`/`CH`), automatic empty-container removal, `WrongType` fail-closed isolation, and exact incremental `logical_bytes`;
  - conditional CAS (`SetCondition`, `DeleteCondition`) and `MutationResult`;
  - deterministic `TTL` expiration check at explicit `logical_clock_ms` (`RelativeMs`/`AbsoluteMs`/`Keep`/`Clear`);
  - bounded `DedupTable` (`4,096` entries / `2 MiB` response cap / `8,192` client watermarks) with canonical `command_hash`, replay hit, `IdempotencyConflict`, `IdempotencyWindowExpired`, and deterministic eviction;
  - `ShardData::validate_structural()` and fixed-cardinality `DataModelMetricsSnapshot`;
- update `symbolics/models/architecture.edn` + `symbolics/probes/structure/` cleanly (either in a companion/follow-up commit matching Axiom workflow) allowing `raft` and `storage` to import `data_model` while pinning `data_model` imports to `#{}`;
- comprehensive unit and randomized property tests (≥ 25 tests in `src/data_model.rs`) checking canonical ordering, `logical_bytes` invariance vs full scan, CAS pre/post expiry, `TotalF64`, empty deletion, dedup eviction watermarks, structural validation, and same-seed `SimClock` DST trace reproducibility (`state_digest()` equality).

No Raft, WAL, or wire-protocol changes in `M8-T1`.

Completion: `cargo test --locked --no-fail-fast` green; `cargo clippy --locked --all-targets` clean on `src/data_model.rs`; `rustfmt --check`; `symbolics/run gate` green; new tests ≥ 25.

## M8-T2 — Local `ShardEngine` Data Model v2 integration

Depends on: `M8-T1`

Requirements: `REQ-DM-BASE-002/003/004/005`, `REQ-DM-TYPE-001..009`, `REQ-DM-CAS-001..004`, `REQ-DM-OPS-001/002`

Deliver:
- wire `ShardData` inline into `src/storage/shard_engine.rs` (`OwnerState`) without per-mutation whole-shard copying;
- keep existing `get`, `put`, `delete`, `apply_batch`, `metrics` APIs backwards-compatible and all M1–M5 unit/benchmark smoke tests green;
- expose `execute(&self, DataCommand)` / `metrics_v2()` on `ShardEngine` enforcing shard ownership (`shard_for_key`) and accurate live `logical_bytes` / per-type key gauges;
- integration/unit tests (≥ 12 tests) verifying inline mutation performance semantics, `WrongType` preservation, empty-container cleanup, limit enforcement, and `ShardMetrics` + `DataModelMetricsSnapshot` consistency.

Completion: full `cargo test` green; clippy/fmt clean; M0/M1 storage gates green; new tests ≥ 12.

## M8-T3 — Replicated `HomeKvStateMachine` Data Model v2 and Snapshot v2

Depends on: `M8-T1`, `M8-T2`

Requirements: `REQ-DM-BASE-001..005`, `REQ-DM-TYPE-001..009`, `REQ-DM-CAS-001..004`, `REQ-DM-SNAP-001..003`, `REQ-DM-OPS-001/002`

Deliver:
- replace `StateMachineData::data` with `ShardData` and add `RaftCommand::Data`, `RaftCommand::ExpireBatch`, `RaftResponse::Data` in `src/raft.rs`;
- upgrade `HomeKvStateMachine` snapshot codec to `SNAPSHOT_VERSION = 2` (`SnapshotImageV2`) with deterministic v1 read-upgrade and fail-closed structural checks in `decode_snapshot` + `cross_check_snapshot`;
- keep `HomeKvStateMachine::install_snapshot`'s 4 extracted comparison guards and Axiom AST structure (`symbolics/probes/structure/examples/admission.rs`) 100% preserved, and update `StateMachineView::data` projection so all existing M3/M4/M5 tests stay unweakened and green;
- expose `execute_replicated_data(...)` / `view_v2()` / `data_metrics()` on `HomeKvStateMachine` and replicated shard handler helpers;
- coordinate `symbolics/` companion contract update (including `corruption.rs` v2 wire struct if needed) and add `tests/m8_data_model_replicated.rs` (≥ 14 tests covering RF=3 replication of all 6 types, `CAS`, Snapshot v2 round-trip, v1 snapshot read-upgrade, fail-closed Snapshot v2 structural corruption, and WAL replay equivalence).

Completion: full `cargo test` green; clippy/fmt clean; Axiom 40 theorems + `admission.rs` proof + all Nomos models green; new tests ≥ 14.

## M8-T4 — Deterministic consensus TTL, read barrier, and active expiry

Depends on: `M8-T3`

Requirements: `REQ-DM-BASE-006`, `REQ-DM-TTL-001..006`, `REQ-DM-CAS-003`, `REQ-DM-OPS-001`

Deliver:
- implement monotonic `ProposalClock` backed by injectable `&dyn Clock` (`SystemClock` in production, `SimClock` in DST) and stamped by shard leaders from `max(last_stamped_ts_ms, clock.now_ms(), state_machine.logical_clock_ms)`;
- implement synchronous linearizable read-time expiration barrier (`RaftCommand::ExpireBatch` committed through quorum Raft whenever `leader_clock_ms >= expires_at_ms > logical_clock_ms`);
- wire bounded periodic leader active expiry sweep driven by pure `ExpirySweeper::collect_expired(..., &mut SeededRng)` that re-validates `entry.is_expired(logical_clock_ms)` inside `apply()`;
- add `tests/m8_deterministic_ttl.rs` (≥ 10 tests) + a new Axiom/Nomos bounded model covering: leader clock monotonicity under leader wall-clock skew backward step, zero zombie resurrection after read barrier + immediate leader crash, `SET` `EX`/`PX`/`EXAT`/`PXAT`/`KEEPTTL`, `PERSIST`/`TTL`/`PTTL`, CAS post-expiry evaluation, active sweep vs concurrent refresh race safety, same-seed `SimClock` DST determinism, and WAL replay + snapshot bit-for-bit equality (`state_digest()`).

Completion: full `cargo test` green; clippy/fmt clean; new Nomos TTL/CAS model passing; new tests ≥ 10.

## M8-T5 — Replicated idempotency deduplication and bounded observability

Depends on: `M8-T3`, `M8-T4`

Requirements: `REQ-DM-DEDUP-001..005`, `REQ-DM-OPS-001/002`

Deliver:
- end-to-end `IdempotencyToken` propagation and `DedupTable` execution in `HomeKvStateMachine::apply()` across all mutating `DataCommand` operations;
- add `tests/m8_idempotency_and_metrics.rs` (≥ 10 tests) + companion Nomos deduplication contract model verifying:
  - exact retry after leader crash/failover returns cached result without double-applying (`CAS`, `INCR`, `HINCRBY`, `ZINCRBY`, `LPOP`, `RPOP`, `GETSET`);
  - token reuse with different command payload fails deterministically with `IdempotencyConflict`;
  - evicted sequence number fails closed with `IdempotencyWindowExpired` rather than double-executing;
  - `DedupTable` state & watermarks survive WAL replay and Snapshot v2 install identically on all voters;
  - bounded memory (`<= max_dedup_entries`, `<= max_dedup_response_bytes`, `<= max_dedup_clients`) and fixed-cardinality `DataModelMetricsSnapshot` across varying client/key churn.

Completion: full `cargo test` green; clippy/fmt clean; Axiom/Nomos gate passing; new tests ≥ 10.

## M8-T6 — Spec 0008 verification handoff

Depends on: `M8-S0` and `M8-T1..M8-T5` all merged on `main`

Reconcile every `REQ-DM-*` requirement (including `REQ-DM-BASE-006` DST readiness), task, test, formal obligation, and residual risk on one exact implementation commit on `main`. Run the complete Rust suite (`cargo test --locked --no-fail-fast`), Clippy, M0/M3/M4 preserved gates, M8 tests, and the full Axiom/Nomos formal gate. Write `docs/m8-verification-evidence.md` with exact identity, PR ledger, test counts, digests, and honest requirement-by-requirement verdicts.

Promote `specs/0008-rich-data-structures-ttl-cas/verification.md` to `Verified` only when every mandatory row passes on that identity, unblocking **Spec 0009** (Compact Protocol v2 & Rust SDK) and **Spec 0010** (RESP3, gRPC/HTTP & `hkvctl` UX).
