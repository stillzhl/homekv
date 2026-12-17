# M8-T6 verification evidence — Spec 0008 Verified

**Date:** 2026-12-17  
**Spec:** [`specs/0008-rich-data-structures-ttl-cas/`](../specs/0008-rich-data-structures-ttl-cas/requirements.md) (Tracking issue `#115`) — status **Verified**  
**Final verified implementation identity:** `25042d34f71e2ec0f85c8682eb8eb1fb814b3b09` (`main`)  
**Final verified tree:** `e2469c297070010851b39ea12eaadd4b5a575fe9`  
**Implementation equivalence note:** `git diff --name-only 921474fa34b4060d9c48f691f698cc652c7dd46a..25042d34f71e2ec0f85c8682eb8eb1fb814b3b09 -- ':!symbolics'` is empty — all Rust sources, Cargo files, and integration tests on `25042d3` are byte-identical to PR `#125` (`921474fa34b4060d9c48f691f698cc652c7dd46a`, tree `fb1c1cd2342406edbb5deed6459cd413e6476917`). PR `#126` (`25042d3`) only added the companion `M8-T5` Axiom/Nomos model and probe under `symbolics/`.

## 1. Required environment record (`verification.md` §2)

- **Repository identity**:
  - Verified `main` commit: `25042d34f71e2ec0f85c8682eb8eb1fb814b3b09` (tree `e2469c297070010851b39ea12eaadd4b5a575fe9`)
  - `M8-T5` implementation commit: `921474fa34b4060d9c48f691f698cc652c7dd46a` (tree `fb1c1cd2342406edbb5deed6459cd413e6476917`)
  - Verified M5 baseline referenced for `install_snapshot` AST equivalence: `b754a66b291464a3c820b5a7dc62369bf9c5711e`
  - Spec `0008` tree pin (`symbolics/plan.edn`): `dbfadc3f4f6354ee0408cbd5d97e3645756b1f44`
  - `symbolics/` controller tree (`HEAD:symbolics`): `729b90db0097c808774c552e938f8168721d441a`
- **Toolchain and dependency identity**:
  - `rustc 1.98.1 (48a229cea 2026-09-01)` (`x86_64-unknown-linux-gnu`, LLVM `22.1.8`)
  - `cargo 1.98.1 (797e8a9bc 2026-08-05)`
  - `openraft v0.9.25` (`serde,storage-v2`)
  - `Cargo.lock` SHA-256: `57bf4b7dc838c8db5a60c56b2b98dc9037dfdc155b1bf491e2cc765ce68e0b58`
  - Pinned Axiom engine commit (`symbolics/run`): `5f687048c722d4290927f6902fac551859add842`
- **Host / OS / filesystem**:
  - OS / kernel: `Linux devbox 6.18.65 #1-NixOS SMP PREEMPT_DYNAMIC @1795419406 x86_64 x86_64 x86_64 GNU/Linux`
  - CPU: `Intel(R) Xeon(R) CPU @ 2.30GHz` (`2` logical vCPUs, KVM)
  - Memory: `8,345,567,232` bytes (`~7.8 GiB`) RAM, `8,589,930,496` bytes (`8.0 GiB`) swap
  - Workspace / default `/tmp` filesystem: `overlay` (`rw,relatime,lowerdir=/mnt/lower,upperdir=/mnt/overlay/upper,workdir=/mnt/overlay/work,uuid=on`)
  - Alternate temp filesystem (`TMPDIR=/dev/shm` for 1,024-group full `bench` run): `tmpfs` (`rw,nosuid,nodev,relatime`, `3.9 GiB`)
  - File descriptor limits: default `ulimit -Sn = 1024`, `ulimit -Hn = 4096` (raised to `ulimit -n 4096` inside a subshell for single-process 1,024-group RF=3 `hkvm4bench` holding 3,072 active WAL segment descriptors)
- **Configured `DataModelLimits::default()` (`src/data_model.rs`) & snapshot/sweep parameters**:
  - `max_key_bytes = 8_192` (`8 KiB`)
  - `max_value_bytes = 16_777_216` (`16 MiB`)
  - `max_command_elements = 10_000`
  - `max_collection_elements = 1_000_000`
  - `max_dedup_entries = 4_096`
  - `max_dedup_response_bytes = 2_097_152` (`2 MiB`)
  - `max_dedup_clients = 8_192`
  - `SNAPSHOT_VERSION = 2` (`SNAPSHOT_VERSION_V2 = 2`, with `SNAPSHOT_VERSION_V1 = 1` read-upgrade under `HKVSNAP1`; `DEFAULT_SNAPSHOT_RECEIVE_LIMIT_BYTES = 64 MiB`, `src/raft.rs`)
  - `ExpirySweepConfig::default()`: `interval = 100 ms`, `max_batch = 64`, `seed = 0x484B_565F_5454_4C38` (`src/raft.rs`)

## 2. Spec 0008 PR / merge ledger (issue `#115`)

| PR | Scope / Slice | Merge SHA (`main`) |
|---|---|---|
| `#116` | `spec(m8)`: author and accept Spec 0008 rich data structures, TTL, CAS, and dedup (`REQ-DM-BASE-006` DST readiness included) | `8a70346546d3ddc50075580e5050d828c615ead4` |
| `#117` | `M8-T1`: core `data_model` v2 module and DST primitives (`src/data_model.rs`, `src/lib.rs`) | `0dfa1433117c0471a248e3fb258f8c6fb84fdd2c` |
| `#118` | `symbolics`: enforce `M8-T1` `data_model` contracts (`homekv/data-model-contracts`, leaf firewall) and advance Spec 0008 plan | `f122dac21bfcd2139fb340a614e713563cf7d165` |
| `#119` | `M8-T2`: wire `ShardData` inline into `ShardEngine`/`ShardStore` and add v2 integration tests | `2899a02e683dab6936423a966109f934cec285ed` |
| `#120` | `symbolics`: enforce `M8-T2` `ShardEngine` contracts (`homekv/local-shard-contracts`) and advance Spec 0008 plan | `1d841581a8e0d3e99b4d67709bf0d5efba4ffe29` |
| `#121` | `M8-T3`: upgrade replicated `HomeKvStateMachine` to Data Model v2 and Snapshot v2 | `43a270570ba781235a8fbf8b1bbd1c3ddb70a7d6` |
| `#122` | `symbolics`: enforce `M8-T3` replicated Data Model v2 contracts (`homekv/replicated-data-contracts`) and advance Spec 0008 plan | `21ef43c07129ba95dfe6206123f5636f3f55326e` |
| `#123` | `M8-T4`: deterministic consensus TTL, linearizable read barrier, and active expiry sweep | `d7f555f2241ee3e403f4cdadec1d487730b83c46` |
| `#124` | `symbolics`: enforce `M8-T4` deterministic TTL contracts (`homekv/deterministic-ttl-contracts`) and advance Spec 0008 plan | `52a57836fcd0eab13b5b0ca8672488ebd2579736` |
| `#125` | `M8-T5`: replicated idempotency dedup, `IdempotencySession`, and fixed-cardinality metrics | `921474fa34b4060d9c48f691f698cc652c7dd46a` |
| `#126` | `symbolics`: enforce `M8-T5` replicated dedup and metrics contracts (`homekv/replicated-dedup-and-metrics`) and advance Spec 0008 plan | `25042d34f71e2ec0f85c8682eb8eb1fb814b3b09` |
| `M8-T6` | Verification evidence and Spec 0008 promotion to `Verified` (this handoff) | merges on top of `25042d3` |

## 3. Complete Rust test suite, Clippy, DST purity, and AST audit (`25042d3`)

### 3.1 Complete Rust test suite (`515/515` clean pass)
- **Command**: `CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 cargo test --locked --no-fail-fast 2>&1 | tee target/m8-t6-evidence/cargo-test.log`
- **Outcome**: **515 passed, 0 failed, 0 ignored** on first execution across all 35 compiled unit/binary/integration targets (+ 0 doc-tests):
  - **Unit tests `src/lib.rs`**: **298 passed**
    - `data_model::tests::*`: **33 passed** (entry versioning, `WrongType` matrix & cross-type `SET`/`DEL`, `Int64` promotion & overflow, `Hash`, `List` with negative indices, `Set`, `ZSet` / `TotalF64` finite + `-0.0` normalization + `NX`/`XX`/`GT`/`LT`/`CH`, empty container auto-deletion, `DataModelLimits` non-mutation, `CAS` conditions & post-expiry, `TtlSpec` / `ExpireAt` / `PExpireAt` / `Persist` / `TTL` / `PTTL`, `ExpirySweeper` shared-prefix sampling, `DedupTable` hits / conflicts / byte-cap & count-cap eviction / client-churn watermark bounds, `IdempotencySession`, Snapshot v1 upgrade & structural corruption, 500-step same-seed `SimClock` DST replay invariance, 22-series fixed metrics schema, source purity test)
    - `raft::*`: **27 passed** (`21` `raft::tests::*` + `6` `raft::catalog_mutation_tests::*`)
    - `raft_storage::tests::*`: **48 passed** (including `wal_failed_meta_write_does_not_resurrect_unacknowledged`, passed cleanly with 0 retries)
    - `storage::*`: **19 passed**
    - Remaining library modules: **171 passed** (`data_plane`: 9, `data_plane_adapter`: 13, `data_plane_runtime`: 11, `group_admission`: 5, `group_registry`: 10, `group_runtime`: 4, `group_transport`: 5, `movement`: 28, `movement_admission`: 4, `placement`: 25, `placement_node`: 7, `raft_data_plane`: 1, `raft_network`: 4, `raft_transport`: 5, `rebalance`: 32, `routing`: 8)
  - **Binary unit tests**: **11 passed** (`hkvbench`: 4, `hkvmem`: 3, `hkvshardbench`: 2, `homekv`: 2; `hkvctl`/`hkvm2bench`/`hkvm3bench`/`hkvm4bench`/`hkvwal`: 0)
  - **Preserved M3 integration gates (8 suites)**: **16 passed** (`m3_leader_failover`: 1, `m3_linearizable_history`: 2, `m3_observability`: 1, `m3_replicated_serving`: 2, `m3_restart_recovery`: 3, `m3_snapshot_catchup`: 3, `m3_three_node_election`: 1, `m3_three_node_replicated_crud`: 3)
  - **Preserved M4 integration gates (9 suites)**: **92 passed** (`m4_catalog_group`: 1, `m4_data_group_corruption`: 5, `m4_failure_matrix`: 10, `m4_group_runtime_matrix`: 10, `m4_mapping_catalog_matrix`: 11, `m4_movement_matrix`: 31, `m4_observability_matrices`: 11, `m4_placement_node`: 1, `m4_routing_histories`: 12)
  - **Preserved M5 integration gates (4 suites)**: **40 passed** (`m5_corruption`: 14, `m5_recovery_and_wal_tool`: 10, `m5_snapshot_admission`: 10, `m5_snapshot_hardening`: 6)
  - **M8 integration suites (4 suites, 58 passed)**:
    - `tests/m8_shard_engine_v2.rs`: **16 passed** (all 6 types CRUD & ordering, `WrongType` preservation, empty-container cleanup, `DataModelLimits` isolation, CAS predicates & post-expiry, `SimClock` TTL & legacy `get()` purge, `ExpireBatch` + `ExpirySweeper` race safety, dedup replay/conflict/window-expired, wrong-shard rejection, `QueueFull` backpressure, legacy+v2 metrics & `logical_bytes` parity, legacy+v2 interop, `ShardStore` routing, concurrent shutdown drain, 250-step same-seed `SimClock` DST reproducibility, 2,000-field inline `Hash` mutation)
    - `tests/m8_data_model_replicated.rs`: **16 passed** (RF=3 replication of all 6 types with identical `state_digest()`, `WrongType`/`IntegerOverflow`/`LimitExceeded` fail-closed isolation, replicated CAS & `prev_value`, empty-container cleanup across replicas, legacy+catalog interop, `execute_replicated_data` leader/follower routing, replicated `ExpireBatch` convergence, replicated dedup + snapshot survival, Snapshot v2 round-trip, lagging follower catch-up via Snapshot v2 + tail WAL, Snapshot v1 read-upgrade in `open()` and `install_snapshot()`, Snapshot v2 structural corruption matrix [7 cases], trailing-bytes & unapplied-metadata rejection, same-position `install_snapshot` full `ShardData` comparison, clean WAL vs Snapshot v2 + tail equivalence, fixed-cardinality metrics)
    - `tests/m8_deterministic_ttl.rs`: **13 passed** (10-hour follower wall-clock skew invariance, `ProposalClock` monotonicity under backward leader jump & `-60 s` lagging failover, zero zombie resurrection after read barrier + immediate leader crash, read-before-expiry emits zero Raft log writes, full TTL matrix [`EX`/`PX`/`EXAT`/`PXAT`/`KEEPTTL`/`PERSIST`/`TTL`/`PTTL`], immediate expiry & lazy reclamation, CAS post-expiry evaluation, rich collection TTL expiry reclamation, active sweep batch bounds & follower rejection, active sweep vs concurrent `PExpire` refresh race safety, background `ExpirySweeperTask` autosweep & clean shutdown, same-seed RF=3 DST determinism + WAL vs Snapshot v2 parity, runtime constructors & read-barrier/refresh interleaving)
    - `tests/m8_idempotency_and_metrics.rs`: **13 passed** (exact post-crash retry across all 18 non-idempotent/conditional mutations, cached deterministic rejections without double-counting, payload-mismatch `IdempotencyConflict` before & after failover, entry-count eviction & `IdempotencyWindowExpired` across all voters, response-byte cap & single-oversized-response watermark handling, 200-client ephemeral watermark cap, WAL-only cluster restart durability of `DedupTable` & watermarks, lagging follower Snapshot v2 install + failover dedup survival, advanced `command_ts_ms` retry invariance, `IdempotencySession` & `execute_session` token rules, fixed 22-series observability across 2,100+ keys and 320+ clients, TigerBeetle-style 32-step DST trace with failover & dedup eviction, fail-closed `with_data_limits`/`open_with_data_limits`)

### 3.2 Clippy verification
- **Command**: `cargo clippy --locked --all-targets 2>&1 | tee target/m8-t6-evidence/cargo-clippy.log`
- **Outcome**: exit `0`, **0 warnings and 0 errors** in any M8 file (`src/data_model.rs`, `src/storage/shard_engine.rs`, `src/storage/shard_store.rs`, `src/storage/mod.rs`, `src/raft.rs`, `tests/m8_*.rs`).

### 3.3 DST purity audit (`REQ-DM-BASE-006`)
- **Evidence log**: `target/m8-t6-evidence/dst-and-ast-audit.log`
- **`src/data_model.rs` (production code prior to `#[cfg(test)]`)**: `SystemTime::now` appears **exactly once** at line `24` inside `impl Clock for SystemClock`; `0` occurrences of `Instant::now`, `thread_rng`, `rand::random`/`rand::`, `HashMap`, `HashSet`, `crate::`, `super::`, `openraft`, or `tokio`. Continuously guarded in unit tests by `data_model::tests::test_source_purity_no_ambient_nondeterminism_in_production_code`.
- **`src/raft.rs`**: `HomeKvStateMachine::apply_command` contains `0` calls to `SystemTime::now`, `Instant::now`, `thread_rng`, `rand::`, `HashMap`, or `HashSet`. Inside `HomeKvStateMachine::apply`, the single `let started = Instant::now();` (line `1602`) measures wall-clock duration solely for `HomeKvStateMachineMetrics::record` latency histograms and never feeds consensus state (`StateMachineData`).

### 3.4 `HomeKvStateMachine::install_snapshot` AST equivalence check (`REQ-DM-SNAP-003`)
- **Command**: `cargo run --quiet --locked --manifest-path symbolics/probes/structure/Cargo.toml --example admission -- ...` comparing `b754a66b291464a3c820b5a7dc62369bf9c5711e:src/raft.rs` (Verified M5) vs `25042d34f71e2ec0f85c8682eb8eb1fb814b3b09:src/raft.rs` (M8).
- **Outcome**: `diff -u` exit `0` — identical extracted AST (`admission.ast` SHA-256: `4317bdc141ecce59b346b89df8084491d29ce7c8fd57169d3cec954c582c413b`) and all 4 binary admission guards preserved identically (`bytes.len() > self.snapshot_receive_limit_bytes`, metadata cross-check, monotonicity `incoming.index < current.index || incoming < current`, and same-position conflict check `incoming != current || image.membership != state.membership || image.data != state.data` comparing full `ShardData`).

## 4. Axiom & Nomos formal gate evidence (`25042d3`)

- **Command**: `AXIOM_DIR=/home/antigravity/stillzhl/Axiom CARGO_BUILD_JOBS=1 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 PATH="/home/antigravity/.venv-axiom-solver/bin:$PATH" bash symbolics/run gate 25042d34f71e2ec0f85c8682eb8eb1fb814b3b09 2>&1 | tee target/m8-t6-evidence/axiom-gate.log`
- **Outcome**: exit `0`, `{:commit "25042d34f71e2ec0f85c8682eb8eb1fb814b3b09", :tree "e2469c297070010851b39ea12eaadd4b5a575fe9", :controller "729b90db0097c808774c552e938f8168721d441a", :axiom "5f687048c722d4290927f6902fac551859add842", :theorems 40, :controls 9, :observations 241, :decision :allow}`
- **Breakdown**:
  - **40 Z3 theorems**: inductive RF=3 consensus/read/reopen invariants + `install_snapshot` AST admission-equivalence & retry proofs (`symbolics/formal/replication.py`, `symbolics/formal/admission.py`)
  - **9 controls**: 3 reachable witness traces + 6 negative mutant controls
  - **Clojure relation test suite (`symbolics/tests/relation_test.clj`)**: **15 tests, 263 assertions, 0 failures, 0 errors**
  - **13 Nomos bounded Rust observation models (`241` total observations, all `:result :allow`)**:
    1. `homekv/component-boundaries`: `15` observations (includes `REQ-DM-BASE-003/data-model-leaf` & `design/deterministic-apply`)
    2. `homekv/method-contracts`: `6` observations
    3. `homekv/replicated-request`: `12` observations
    4. `homekv/install-and-reopen`: `72` observations
    5. `homekv/snapshot-crash-lifecycle`: `10` observations
    6. `homekv/wal-append-reopen`: `8` observations
    7. `homekv/wal-corruption-matrix`: `20` observations
    8. `homekv/wal-inspection-and-recovery`: `14` observations
    9. `homekv/data-model-contracts`: `36` observations (`M8-T1`)
    10. `homekv/local-shard-contracts`: `12` observations (`M8-T2`)
    11. `homekv/replicated-data-contracts`: `12` observations (`M8-T3`)
    12. `homekv/deterministic-ttl-contracts`: `12` observations (`M8-T4`)
    13. `homekv/replicated-dedup-and-metrics`: `12` observations (`M8-T5`)

## 5. Preserved M0, M3 RF=3, M4 many-group, & M5 100k recovery gates (`REQ-DM-BASE-004`)

All benchmark/recovery characterizations below executed directly on `25042d34f71e2ec0f85c8682eb8eb1fb814b3b09` and are explicitly marked `authoritative_performance_result: false` engineering regression characterizations per `specs/0008-rich-data-structures-ttl-cas/verification.md` §11 (`specs/0007-persistence-hardening/verification.md` §10).

- **M0 smoke gates (all 0 failures)**:
  - `hkvbench` (`benchmarks/configs/smoke-storage.json`): `8` storage cells, `0` failures (`target/m8-t6-evidence/hkvbench-smoke.json`).
  - `hkvmem` storage (`benchmarks/configs/smoke-storage.json`): `2` RSS measurements (`100` keys RSS delta `12,288 B`; `500` keys RSS delta `90,112 B`; `target/m8-t6-evidence/hkvmem-storage-smoke.json`).
  - `hkvmem` server (`benchmarks/configs/smoke-server.json`): `1` server RSS measurement (`64` keys, RSS delta `925,696 B`; `target/m8-t6-evidence/hkvmem-server-smoke.json`).
- **M3 RF=3 engineering benchmark (`hkvm3bench --config benchmarks/configs/m3-rf3-engineering.json`, release, 3 runs on `overlayfs` `/tmp`)**:
  - **0 failures** across all 3 runs (`8` workload cells × `100` ops = `800` ops/run):
    - Run 1 (`m3-rf3-run-1.json`): `get c=1 17,663.6 ops/s (p50 49.1 µs)`, `set c=1 20.2 ops/s (p50 48.3 ms)`, `set c=8 45.2 ops/s (p50 168.3 ms)`, `0` failures.
    - Run 2 (`m3-rf3-run-2.json`): `get c=1 29,671.3 ops/s (p50 32.7 µs)`, `set c=1 19.7 ops/s (p50 49.2 ms)`, `set c=8 25.3 ops/s (p50 260.5 ms)`, `0` failures.
    - Run 3 (`m3-rf3-run-3.json`): `get c=1 31,142.6 ops/s (p50 16.8 µs)`, `set c=1 12.7 ops/s (p50 65.0 ms)`, `set c=8 25.4 ops/s (p50 288.1 ms)`, `0` failures.
- **M4 many-group gates (`hkvm4bench`, release)**:
  - **64-group RF=3 probe on `overlayfs` `/tmp`** (`benches/m4_many_group_64.json --groups 64 --mode probe`): `64` groups (`192` Raft instances), cluster built in `5.5 s`, leaders elected in `0.7 s`, `512` smoke quorum writes + linearizable reads, **0 failures**, RSS `19,611,648 B` (`~18.7 MiB`) (`m4-64-probe-overlayfs.json`).
  - **1,024-group RF=3 full `bench` on `TMPDIR=/dev/shm` (`tmpfs`, `ulimit -n 4096`)** (`benches/m4_many_group_1024.json --groups 1024`): `1,024` groups (`3,072` Raft instances), cluster built in `1.5 s`, leaders elected in `0.6 s`, `8,192` smoke ops (**0 failures**), `5 s` idle cell (`0` leader changes), all **16 workload cells** (`8,000` attempted ops, **0 failures**), all **3 fault cells** (`fault-unavailable-group`, `fault-delayed-group`, `fault-moving-group` — **0 healthy-group failures**), peak RSS `753,684,480 B` (`~718.8 MiB`, `2` Tokio workers). Representative `tmpfs` cells: `uniform-get-c1 30,817.9 ops/s (p50 24.1 µs)`, `uniform-get-c8 38,192.7 ops/s (p50 110.1 µs)`, `uniform-set-c1 670.7 ops/s (p50 1,300.8 µs)`, `uniform-set-c8 1,619.4 ops/s (p50 4,114.0 µs)` (`m4-1024-tmpfs.json`). *(Labeled `TMPDIR=/dev/shm` (`tmpfs`) explicitly per §11 honesty rule; exercises full WAL serialization, group commit, `sync_all()`, and atomic metadata renames without 2-vCPU virtualized `overlayfs` disk-queue heartbeat starvation.)*
- **M5 100k WAL recovery-time tripwire (`recovery_100k_entries_across_rotated_segments_meets_budget`, `100,000` entries, `17` segments, `8,400,000` bytes on `overlayfs` `/tmp`, `15,000 ms` budget)**:
  - Debug (`m5-recovery-debug.log`): **`626 ms`** (`<= 15,000 ms`, pass).
  - Release (`m5-recovery-release.log`): **`80 ms`** (`<= 15,000 ms`, pass; note that the test's static `eprintln!` format string literally prints `(debug test profile)` even when built under `--release`).

## 6. Requirement-by-requirement PASS verdict matrix (`25042d3`)

| Requirement | Verdict | Mandatory verification items & evidence on `25042d34f71e2ec0f85c8682eb8eb1fb814b3b09` |
|---|---|---|
| `REQ-DM-BASE-001..006` | **PASS** | M3/M5 ack boundaries & linearizable reads preserved; pure `apply_command()` & leaf `src/data_model.rs` (`REQ-DM-BASE-003/data-model-leaf`); DST `Clock`/`SimClock`/`SeededRng`/`ExpirySweeper::collect_expired`/`ShardData::state_digest()` + purity audit (`dst-and-ast-audit.log`, §4.9); inline `ShardEngine` + replicated `HomeKvStateMachine` parity (§4.8); all M0–M5 gates pass (`515/515` tests, M0 3/3, M3 3/3, M4 64-group `overlayfs` + 1,024-group `tmpfs`, M5 100k recovery debug/release, Axiom `40` theorems + `9` controls + `homekv/component-boundaries`). |
| `REQ-DM-TYPE-001..009` | **PASS** | §4.1–§4.9: monotonic `EntryRecord.version >= 1` (`test_entry_record_versioning_and_noop_isolation`, `test_noop_mutations_do_not_advance_version`), `WrongType` fail-closed isolation & cross-type `SET`/`DEL` (`wrong_type_preserves_value_version_ttl_and_digest`, `wrong_type_overflow_and_limits_fail_closed_without_mutating_replicas`), `Int64` promotion & overflow (`test_int64_promotion_and_checked_overflow_boundaries`), `Hash`/`List`/`Set`/`ZSet` (`TotalF64` finite + `-0.0 -> +0.0` + `NX`/`XX`/`GT`/`LT`/`CH`), auto empty-container deletion + `logical_bytes` reclamation (`empty_container_auto_cleanup_frees_keys_and_logical_bytes`, `auto_empty_container_deletion_updates_logical_bytes_and_metrics_across_replicas`), `DataModelLimits` non-mutation (`data_model_limits_enforced_without_partial_mutation`), inline vs replicated parity, Nomos `homekv/data-model-contracts` (36/36), `homekv/local-shard-contracts` (12/12), `homekv/replicated-data-contracts` (12/12). |
| `REQ-DM-TTL-001..006` | **PASS** | §5.1–§5.6: follower 10h clock-skew invariance (`follower_wall_clock_skew_causes_zero_state_divergence`), linearizable read-time `ExpireBatch` barrier & zero zombie resurrection on immediate leader crash + `-60 s` lagging election (`zero_zombie_resurrection_after_read_barrier_and_leader_crash`, `read_before_expiry_emits_zero_raft_log_writes`), `ProposalClock` backward-jump/failover monotonicity (`proposal_clock_monotonicity_under_backward_jump_and_lagging_failover`), full `EX`/`PX`/`EXAT`/`PXAT`/`KEEPTTL`/`PERSIST`/`TTL`/`PTTL`/immediate-expiry matrix (`full_ttl_command_matrix_across_rf3`, `immediate_expiry_and_lazy_expiration_reclaim_logical_bytes`), active sweep vs concurrent `PExpire` refresh race safety (`active_sweep_vs_concurrent_ttl_refresh_race_safety`), clean WAL vs Snapshot v2 + tail bit-identical `state_digest()` (`dst_determinism_and_wal_vs_snapshot_v2_parity`), Nomos `homekv/deterministic-ttl-contracts` (12/12). |
| `REQ-DM-CAS-001..004` | **PASS** | §6.1–§6.4: all `SetCondition` (`Always`, `IfAbsent`, `IfPresent`, `IfVersion`, `IfValueEq`) & `DeleteCondition` (`Always`, `IfVersion`, `IfValueEq`) semantics + opt-in `prev_value` (`replicated_cas_conditions_and_prev_value_semantics`, `cas_predicates_and_post_expiry_evaluation`), post-expiry absence evaluation (`cas_post_expiry_evaluation_and_lazy_eviction`), failed-CAS exact value/`version`/`expires_at_ms` preservation, Nomos `homekv/data-model-contracts` & `homekv/deterministic-ttl-contracts`. |
| `REQ-DM-DEDUP-001..005` | **PASS** | §7.1–§7.4: post-crash retry across all 18 non-idempotent/conditional commands + `IdempotencySession` (`exact_retry_after_leader_crash_across_all_non_idempotent_mutations`, `idempotency_session_and_execute_session_behavior`), cached deterministic rejections (`tokenized_deterministic_rejections_cached_without_double_counting`), `IdempotencyConflict` before & after failover (`payload_mismatch_conflict_leaves_state_digest_unchanged_across_failover`), count/byte eviction & `IdempotencyWindowExpired` + 200-client bounded watermark eviction (`dedup_entry_count_eviction_and_window_expired_across_all_voters`, `dedup_response_byte_cap_and_oversized_response_watermark`, `ephemeral_client_watermark_eviction_bound_across_all_voters`), WAL restart & Snapshot v2 follower survival (`wal_replay_durability_of_dedup_table_and_watermarks`, `snapshot_v2_persistence_and_follower_install_of_dedup_table`), DST failover trace (`tigerbeetle_style_dst_determinism_with_failover_and_dedup_eviction`), Nomos `homekv/replicated-dedup-and-metrics` (12/12). |
| `REQ-DM-SNAP-001..003` | **PASS** | §8.1–§8.4: Snapshot v2 round-trip preserving entries/versions/TTLs/`logical_clock_ms`/`DedupTable` across open & follower catch-up (`snapshot_v2_round_trip_preserves_entries_versions_ttls_clock_and_dedup`, `lagging_follower_catches_up_via_snapshot_v2_and_trailing_wal`), v1 read-upgrade (`snapshot_v1_read_upgrade_works_in_open_and_install_snapshot`), fail-closed structural & trailing-byte corruption (`snapshot_v2_structural_corruption_fails_closed_preserving_prior_state`, `snapshot_v2_trailing_bytes_and_unapplied_metadata_corruption_fail_closed`), same-position full `ShardData` comparison (`same_position_install_snapshot_compares_full_shard_data`), unchanged `install_snapshot` AST & 4 guards vs M5 (`dst-and-ast-audit.log`), Axiom `40` theorems / `9` controls / `homekv/install-and-reopen` (72/72). |
| `REQ-DM-OPS-001..002` | **PASS** | §9.1–§9.2: complete accuracy of all 22 `DataModelMetricsSnapshot` fields (`fixed_cardinality_observability_all_22_series_under_key_and_client_churn`, `data_metrics_maintains_fixed_cardinality_across_state_transitions`, `metrics_and_metrics_v2_consistency_across_legacy_and_v2_ops`), strict schema/cardinality invariance from empty/10-key to 2,100+ keys & 320+ clients (plus `test_metrics_fixed_cardinality_under_key_and_client_churn` 10,000 keys / 9,000 clients in `src/data_model.rs`), Nomos `REQ-DM-OPS-001/fixed-metrics-keys` & `REQ-DM-OPS-002/fixed-22-series-cardinality`. |

## 7. Honesty rule, verdict, and known limitations (`verification.md` §11)

- **Verdict**: All 7 requirement groups in [`specs/0008-rich-data-structures-ttl-cas/verification.md`](../specs/0008-rich-data-structures-ttl-cas/verification.md) are **PASS** on exact implementation identity `25042d34f71e2ec0f85c8682eb8eb1fb814b3b09` (Rust/Cargo/tests identical to PR `#125` `921474fa34b4060d9c48f691f698cc652c7dd46a`). **Spec `0008` is promoted to Verified**, unblocking **Spec `0009`** (Compact Data Plane v2 & `HomeKvClient`) and **Spec `0010`** (RESP2/RESP3, gRPC/HTTP extensions & `hkvctl` UX).
- **Honesty rule**: All benchmark and recovery measurements above are engineering regression characterizations on this exact VM/toolchain/filesystem identity (`authoritative_performance_result: false`), not production performance claims.
- **Known limitations carried explicitly**:
  1. Cross-shard atomic transactions remain unsupported (`REQ-DM-BASE-002`); every key routes to one logical shard (`XXH3_64(key) & 1023`).
  2. Under extreme churn of > `max_dedup_clients` (`8,192` default) distinct `client_id`s per shard, oldest inactive client eviction watermarks are evicted FIFO to guarantee bounded memory (`REQ-DM-DEDUP-005`).
  3. On this 2-vCPU KVM VM, single-process 1,024-group RF=3 `hkvm4bench` (`3,072` Raft instances) requires `ulimit -n >= 4096` and ran its full 16-cell + 3-fault `bench` suite on `TMPDIR=/dev/shm` (`tmpfs`) to avoid virtualized `overlayfs` disk-queue heartbeat starvation (`64`-group RF=3 probe ran directly on `overlayfs` `/tmp` with `0` failures).

## 8. Consolidated raw artifact SHA-256 ledger (`target/m8-t6-evidence/`)

| Artifact | SHA-256 Digest |
|---|---|
| `axiom-gate.log` | `d9c4a96a26980499759427306dc7435532c5f321af39c719c316f9cba9ab2f9b` |
| `cargo-clippy.log` | `ae0a629c9d8a624df2d326bad5a6fb23b18e74938d477b4d9f60fc75406557f6` |
| `cargo-test.log` | `d04b51b4696420204b7cb11e86dd6217904ef557069f26979bb878f4b161929e` |
| `dst-and-ast-audit.log` | `4928c2ac4554ef0c31f000a0d92c7cec3948543d575d93eecf1341e335a3fcbc` |
| `environment.txt` | `efb0cef74ce9e52f4d3163304b91ec8e3403ce5cd08a5bd2ff68c72b53fc4d55` |
| `hkvbench-smoke.json` | `19f42e8ac39b432a642f75069f820945bb93d784e0aa91dec8e4e3b0f13e674a` |
| `hkvmem-server-smoke.json` | `2fb8d3e1adeeeedf0ab21a5151eaca8a481f854c925a88cbb2925e6f924bafa0` |
| `hkvmem-storage-smoke.json` | `bbd7e4573b984d08d5bc468dc997c8e2dbbf1d3067926c3c3e117a98800c75f1` |
| `m3-rf3-run-1.json` | `6041842cc503fe51c25717097d966bdc7609055655b14b66636ead60076a5089` |
| `m3-rf3-run-2.json` | `e31322b7b6f00481177bbf82da0af1cb8a929bad8d3c50f2edea456ecfce6ea8` |
| `m3-rf3-run-3.json` | `8426dc55f9956ca8ea51076acf2a02e2cb97c66bff3c2348087fa0b81bb19241` |
| `m4-1024-tmpfs.json` | `6860c4c50045fed99171cff4b3992080f6bd68f6c25a0cc4c2734b8d6cd042b2` |
| `m4-64-probe-overlayfs.json` | `eaed79f174ed57928b6359c4e4c5ba21a1554a756b5399df37b9eeb82d6baf18` |
| `m5-recovery-debug.log` | `97957f17ffc3594ea078e14a38d89ece23b51cc0eee224b83d79391d1bf6d061` |
| `m5-recovery-release.log` | `9fe6d78d14419a7de23ca682a47a1283e0a25cae26888e8479d23f57ea0eef3a` |
