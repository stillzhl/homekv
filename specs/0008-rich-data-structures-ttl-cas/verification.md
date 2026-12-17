# Spec 0008 — Rich Data Structures, Deterministic TTL, CAS, and Replicated Deduplication Verification

- Status: Verified (2026-12-17, identity `25042d34f71e2ec0f85c8682eb8eb1fb814b3b09`)
- Requirements: `requirements.md`
- Design: `design.md`
- Tasks: `tasks.md`
- Tracking issue: #115

## 1. Verification rule

Spec 0008 moves to `Verified` only when every mandatory row in §3 is **PASS** on one exact implementation identity on `main`. All M0–M5 consistency, durability, WAL, group-commit, snapshot-hardening, corruption-detection, and recovery gates remain mandatory and unweakened (`REQ-DM-BASE-004`).

Tests must inspect committed state across replicas, WAL replay results, Snapshot v2 bytes, failure isolation (`WrongType`, `IntegerOverflow`, `IdempotencyConflict`, `IdempotencyWindowExpired`), and strict metric cardinality — passing only on happy-path single-node mocks is insufficient.

## 2. Required environment record

Retained evidence in `docs/m8-verification-evidence.md` records:
- exact HomeKV commit, tree SHA, and PR/merge ledger;
- exact Rust toolchain, `openraft` version, and `Cargo.lock` SHA-256 digest;
- OS/kernel, CPU, RAM, filesystem type and mount options;
- configured `DataModelLimits` (`max_key_bytes`, `max_value_bytes`, `max_command_elements`, `max_collection_elements`, `max_dedup_entries`, `max_dedup_response_bytes`, `max_dedup_clients`);
- exact test/gate commands, output counts, and raw artifact SHA-256 digests.

## 3. Requirement-to-evidence matrix

| Requirement | Required evidence | State |
|---|---|---|
| `REQ-DM-BASE-001..006` | M3/M5 linearizability & ack boundaries preserved, pure deterministic `apply()`, DST readiness (`Clock`/`SeededRng`/`state_digest`), `ShardEngine` + Raft inline accounting, full M0–M5 gates pass | pass (`515/515` cargo tests, M0 3/3 smoke, M3 RF=3 3/3 runs, M4 64-group `overlayfs` & 1,024-group `tmpfs`, M5 100k recovery `626 ms` debug / `80 ms` release, DST purity audit, Axiom `40` theorems / `9` controls / `homekv/component-boundaries`; `docs/m8-verification-evidence.md`) |
| `REQ-DM-TYPE-001..009` | Rich types (`Bytes`, `Int64`, `Hash`, `List`, `Set`, `ZSet`), `TotalF64`, `WrongType` preservation, empty-container deletion, bounds, `logical_bytes` (§4) | pass (`33` `data_model::tests::*`, `m8_shard_engine_v2.rs` 16 tests, `m8_data_model_replicated.rs` 16 tests, Nomos `data-model-contracts` 36/36, `local-shard-contracts` 12/12, `replicated-data-contracts` 12/12; `docs/m8-verification-evidence.md`) |
| `REQ-DM-TTL-001..006` | Leader-stamped `command_ts_ms`, skewed-clock failover continuity, read-time expiry barrier, active sweep race safety, replay/snapshot equivalence (§5) | pass (`m8_deterministic_ttl.rs` 13 tests, `m8_data_model_replicated.rs` TTL/replay tests, `m8_shard_engine_v2.rs` `SimClock`/sweep tests, Nomos `deterministic-ttl-contracts` 12/12; `docs/m8-verification-evidence.md`) |
| `REQ-DM-CAS-001..004` | `SetCondition` & `DeleteCondition` predicates, post-expiry evaluation, monotonic `version`, failed-CAS non-mutation (§6) | pass (`m8_data_model_replicated.rs`, `m8_deterministic_ttl.rs`, `m8_shard_engine_v2.rs`, `data_model::tests::*`, Nomos `data-model-contracts` & `deterministic-ttl-contracts`; `docs/m8-verification-evidence.md`) |
| `REQ-DM-DEDUP-001..005` | Replicated `DedupTable`, leader-failover retry idempotency, conflict/window-expired errors, snapshot/WAL survival, bounded eviction (§7) | pass (`m8_idempotency_and_metrics.rs` 13 tests, `m8_data_model_replicated.rs`, `m8_shard_engine_v2.rs`, `data_model::tests::*`, Nomos `replicated-dedup-and-metrics` 12/12; `docs/m8-verification-evidence.md`) |
| `REQ-DM-SNAP-001..003` | Snapshot v2 round-trip, v1 read-upgrade, fail-closed structural corruption, Axiom `install_snapshot` AST proof preserved (§8) | pass (`m8_data_model_replicated.rs` Snapshot v2/v1/corruption/same-position tests, `m5_snapshot_*` & `m5_corruption` suites, `admission.rs` 0-diff vs `b754a66`, Axiom 40 theorems & Nomos `install-and-reopen` 72/72; `docs/m8-verification-evidence.md`) |
| `REQ-DM-OPS-001..002` | `DataModelMetricsSnapshot` coverage & fixed cardinality invariant under key/client churn (§9) | pass (`m8_idempotency_and_metrics.rs` 22-series & churn test, `m8_data_model_replicated.rs`, `m8_shard_engine_v2.rs`, `data_model::tests::test_metrics_fixed_cardinality_under_key_and_client_churn`, Nomos `local-shard-contracts` & `replicated-dedup-and-metrics`; `docs/m8-verification-evidence.md`) |

## 4. Rich data types, `WrongType`, `TotalF64`, and memory accounting verification

Mandatory tests:
1. `EntryRecord` versioning: initial creation sets `version == 1`; every mutating write (`SET`, `INCR`, `HSET`, `LPUSH`, `SADD`, `ZADD`, `EXPIRE`, `PERSIST`) advances `version` by `+1`; failed conditions, `WrongType`, and reads never alter `version`.
2. `WrongType` fail-closed isolation across all type pairs; cross-type `SET` and `DEL` succeed.
3. `Int64` checked arithmetic boundaries (`i64::MAX + 1`, `i64::MIN - 1`, `HINCRBY` overflow) return `IntegerOverflow` without mutation.
4. `Hash` (`HSET`/`HGET`/`HMGET`/`HDEL`/`HGETALL`/`HLEN`/`HEXISTS`/`HINCRBY`), `List` (`LPUSH`/`RPUSH`/`LPOP`/`RPOP`/`LRANGE`/`LLEN`/`LINDEX` with negative indices), and `Set` (`SADD`/`SREM`/`SISMEMBER`/`SMEMBERS`/`SCARD`) deterministic ordering and semantics.
5. `ZSet` (`TotalF64`): rejects `NaN`, `+inf`, `-inf` cleanly; normalizes `-0.0` to `+0.0`; enforces `NX`/`XX`/`GT`/`LT`/`CH` flags and invalid flag rejection; agrees on `ZSCORE`/`ZRANK`/`ZREVRANK`/`ZRANGE`/`ZRANGEBYSCORE`.
6. Auto empty-container deletion: removing the last field/element/member removes the parent key (`EXISTS == false`) and reclaims its `logical_bytes`.
7. Limits: exceeding `max_key_bytes`, `max_value_bytes`, `max_command_elements`, or `max_collection_elements` returns `LimitExceeded` without partial state mutation.
8. Inline `ShardEngine` (`M8-T2`) and RF=3 replicated `HomeKvStateMachine` (`M8-T3`) produce identical post-command state and `logical_bytes`.
9. **DST seed reproducibility & purity (`REQ-DM-BASE-006`)**: Running a randomized sequence of multi-type, TTL (`SimClock`), CAS, active sweep (`ExpirySweeper::collect_expired`), and dedup transitions twice from the same `u64` `SeededRng` produces bit-for-bit identical `ShardData::state_digest()` at every step and byte-identical Snapshot v2 bytes; `src/data_model.rs` and `apply()` contain zero bare `SystemTime::now()`, `Instant::now()`, or ambient `thread_rng()` calls.

## 5. Deterministic TTL and read-time expiration barrier verification

Mandatory tests:
1. Monotonic logical clock: follower applies commands using `command_ts_ms` only; follower local wall clock skew forward or backward has zero observable effect (`REQ-DM-BASE-003`).
2. Linearizable read-time expiry barrier (`REQ-DM-TTL-002`): leader with `wall_ms >= expires_at_ms > logical_clock_ms` commits synchronous `ExpireBatch` before returning `None`; crashing that leader immediately afterward and electing a follower whose wall clock lags by 60 seconds still observes the key as expired/absent (zero zombie resurrection).
3. Failover stamper monotonicity (`REQ-DM-TTL-004`): new leader with lagging wall clock stamps `command_ts_ms >= prior_logical_clock_ms`.
4. TTL matrix: `SET` `EX`/`PX`/`EXAT`/`PXAT`/`KEEPTTL`, `EXPIRE`/`PEXPIRE`/`EXPIREAT`/`PEXPIREAT`/`PERSIST`/`TTL`/`PTTL`, immediate expiry for non-positive relative TTL or past `AT` timestamps.
5. Active sweep race safety (`REQ-DM-TTL-005`): stale `ExpireBatch` candidate arriving in `apply()` after an interleaved `SET`/`PERSIST` refreshed the key does **not** delete the refreshed entry.
6. Replay equivalence (`REQ-DM-TTL-006`): clean WAL replay and Snapshot v2 + WAL tail produce bit-for-bit identical `logical_clock_ms`, entries, `version`, and `expires_at_ms`.

## 6. Conditional mutations (CAS) verification

Mandatory tests:
1. All `SetCondition` (`Always`, `IfAbsent`, `IfPresent`, `IfVersion`, `IfValueEq`) and `DeleteCondition` (`Always`, `IfVersion`, `IfValueEq`) cases with `applied` and `version` assertions.
2. Precondition evaluation post-expiry: expired key behaves as absent (`IfAbsent` succeeds with `version = 1`; `IfPresent` and `IfVersion` fail).
3. Failed condition preserves exact prior `value`, `version`, and `expires_at_ms`.
4. `prev_value` opt-in returns prior value only when requested.

## 7. Replicated bounded idempotency deduplication verification

Mandatory tests:
1. Non-idempotent retry after failover: client submits `CAS`/`INCR`/`LPOP`/`RPOP`/`HSET`/`ZINCRBY` with `(client_id, seq_no)`, leader commits to quorum and crashes before replying; client retries against new leader and receives the exact committed `DataResponse` (`applied == true` / incremented value once), while cluster state reflects single execution.
2. Conflicting payload reuse: reusing `(client_id, seq_no)` with a different `command_hash` fails with `IdempotencyConflict` and leaves state intact.
3. Bounded window eviction (`REQ-DM-DEDUP-002/005`): pushing > `max_dedup_entries` (or > `max_dedup_response_bytes`) evicts oldest entries cleanly and advances `client_evicted_watermark`; retrying an evicted `seq_no` returns `IdempotencyWindowExpired` rather than double-executing; churn of > `max_dedup_clients` unique `client_id`s keeps watermark memory strictly capped.
4. Persistence parity: restarting/recovering WAL or installing Snapshot v2 on a catching-up follower preserves `DedupTable` hits, conflicts, and watermarks identically.

## 8. Snapshot v2 and Axiom formal gate verification

Mandatory tests:
1. Snapshot v2 (`SNAPSHOT_VERSION = 2`) round-trip preserves `ShardData` (entries, versions, TTLs, `logical_clock_ms`, and `DedupTable`) across open and replicated snapshot transfer (`REQ-DM-SNAP-001`).
2. Legacy v1 snapshot read-upgrade: valid `SNAPSHOT_VERSION = 1` file upgrades cleanly on open/install to `Bytes` (`version = 1`, `expires_at_ms = None`, `logical_clock_ms = 0`, empty `DedupTable`).
3. Fail-closed structural corruption (`REQ-DM-SNAP-002`): corrupt CRC, unknown version, `version == 0` entry, empty nested collection, non-finite `ZSet` score, mismatched `SortedSet` dual index, or oversized `DedupTable` all fail closed on open/install without corrupting live state.
4. Axiom extraction integrity (`REQ-DM-SNAP-003`): `symbolics/probes/structure/examples/admission.rs` extracts unchanged 4 guards and method AST digest on `HomeKvStateMachine::install_snapshot`; `symbolics/run gate HEAD` passes with 40 Z3 theorems + 9 controls + all Nomos models allowed.

## 9. Observability verification

Mandatory tests:
1. `DataModelMetricsSnapshot` accurately reflects per-type counts, `logical_bytes`, `logical_clock_ms`, lazy/active expirations, CAS hit/miss, `WrongType`/`Overflow`/`LimitExceeded`, and dedup hits/conflicts/evictions (`REQ-DM-OPS-001`).
2. Schema key-set and metric cardinality stay strictly constant between a 10-key/1-client workload and a 10,000-key/9,000-client workload (`REQ-DM-OPS-002`).

## 10. Formal Axiom / Nomos obligations

During implementation slices `M8-T1`–`M8-T5`, `symbolics/` is expanded cleanly (with separate or coordinated contract verification) to check:
- module boundary isolation for `src/data_model.rs` (`symbolics/models/architecture.edn`);
- unchanged `HomeKvStateMachine::install_snapshot` AST & 40 Z3 induction/admission theorems;
- bounded Nomos relation models covering `WrongType` + CAS safety, deterministic TTL read-barrier / non-resurrection across failover, and bounded replicated `IdempotencyToken` single-execution / conflict rejection.

## 11. Honesty rule and known limitations

- Spec 0008 inherits `specs/0007-persistence-hardening/verification.md` §10: any benchmark or latency numbers recorded during M8 are engineering regression characterizations on the exact documented identity, not release performance claims (those belong to Spec `0011`/`0012` / `M9`).
- Known limitations carried explicitly: cross-shard atomic transactions remain unsupported (`REQ-DM-BASE-002`); expired-client watermarks evicted beyond `max_dedup_clients` under extreme `client_id` churn trade strict `IdempotencyWindowExpired` memory bounding for eviction of oldest inactive client watermarks (`REQ-DM-DEDUP-005`).
