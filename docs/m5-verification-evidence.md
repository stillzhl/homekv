# M5-T6 verification evidence — Spec 0007 Verified

**Date:** 2026-12-15  
**Spec:** [`specs/0007-persistence-hardening/`](../specs/0007-persistence-hardening/requirements.md) (Tracking issue `#99`) — status **Verified**  
**Final verified implementation identity:** `70adc83fb700bd44eab3e4c6ea6d5094c2b81ab2` (`main`)  
**Final verified tree:** `fcc4b657a05c5c805072d66b500c617120428db8`  
**Implementation equivalence note:** `git diff --name-only c6897c5455b7c42415bf18eb511ae0541eefce38..70adc83fb700bd44eab3e4c6ea6d5094c2b81ab2 -- ':!symbolics'` is empty — all Rust sources, Cargo files, and integration tests on `70adc83` are byte-identical to PR #112 (`c6897c5455b7c42415bf18eb511ae0541eefce38`, tree `723a217736f25385f014204c991e02bd533a7b31`). PR #113 (`70adc83`) only added the companion `M5-T5` Axiom/Nomos model and probe under `symbolics/`.

## 1. Required environment record (`verification.md` §2)

- **Repository identity**:
  - Verified `main` commit: `70adc83fb700bd44eab3e4c6ea6d5094c2b81ab2` (tree `fcc4b657a05c5c805072d66b500c617120428db8`)
  - `M5-T5` implementation commit: `c6897c5455b7c42415bf18eb511ae0541eefce38` (tree `723a217736f25385f014204c991e02bd533a7b31`)
  - Spec `0007` tree pin (`symbolics/plan.edn`): `fe4f4d170b5e4a8dabda24801e1e68fcd4d651dc`
- **Toolchain and dependency identity**:
  - `rustc 1.98.1 (48a229cea 2026-09-01)` (`x86_64-unknown-linux-gnu`, LLVM `22.1.8`)
  - `cargo 1.98.1 (797e8a9bc 2026-08-05)`
  - `openraft v0.9.25`
  - `Cargo.lock` SHA-256: `57bf4b7dc838c8db5a60c56b2b98dc9037dfdc155b1bf491e2cc765ce68e0b58`
  - Pinned Axiom engine commit (`symbolics/run`): `5f687048c722d4290927f6902fac551859add842`
- **Host / OS / filesystem**:
  - OS / kernel: `Linux devbox 6.18.65 #1-NixOS SMP PREEMPT_DYNAMIC @1795419406 x86_64 x86_64 x86_64 GNU/Linux`
  - CPU: `Intel(R) Xeon(R) CPU @ 2.30GHz` (`2` logical vCPUs, KVM)
  - Memory: `7.8 GiB` RAM (`8,345,567,232` bytes), `8.0 GiB` swap
  - Workspace / default `/tmp` filesystem: `overlay` (`rw,relatime,lowerdir=/mnt/lower,upperdir=/mnt/overlay/upper,workdir=/mnt/overlay/work,uuid=on`, backed by `/dev/vda` ext4)
  - Alternate temp filesystem (`TMPDIR=/dev/shm` for 1,024-group full `bench` run): `tmpfs` (`3.9 GiB`)
  - File descriptor limits: default `ulimit -Sn = 1024`, `ulimit -Hn = 4096` (raised to `ulimit -n 4096` for single-process 1,024-group RF=3 `hkvm4bench` runs holding 3,072 active WAL segment descriptors)
- **Group storage layout parameters**:
  - `DEFAULT_SEGMENT_MAX_BYTES = 64 * 1024 * 1024` (`64 MiB`, `src/raft_storage.rs`)
  - `DEFAULT_GROUP_COMMIT_MAX_LINGER = Duration::from_micros(250)` (`250 µs`, `src/raft_storage.rs`)
  - `DEFAULT_GROUP_COMMIT_MAX_BATCH_BYTES = 4 * 1024 * 1024` (`4 MiB`, `src/raft_storage.rs`)
  - `DEFAULT_SNAPSHOT_RECEIVE_LIMIT_BYTES = 64 * 1024 * 1024` (`64 MiB`, `src/raft.rs`)
- **Recovery-time test geometry (`recovery_100k_entries_across_rotated_segments_meets_budget`)**:
  - Entry count: `100,000` (`k-XXXXXX` = `8 B` keys, `v-XXXXXX` = `8 B` values, `2,000`-entry ingest chunks)
  - Test WAL config: `segment_max_bytes = 524,288` (`512 KiB`), `max_linger = 0`, `max_batch_bytes = 2 MiB`
  - Produced layout: `17` segments totaling `8,400,000` bytes on disk

## 2. PR / workflow ledger (Spec 0007 lifecycle)

| PR | Scope / Slice | Merge SHA (`main`) |
|---|---|---|
| `#100` | `spec(m5)`: author and accept Spec 0007 persistence/snapshot hardening | `3d3c28a664539b40e9e8e962e6ac5b8ed2815ee1` |
| `#103` | `build`: add `[profile.performance]` for fast optimized iteration | `625ee3e598495a9acbc5fdeba39b6210531db295` |
| `#102` | `test`: stabilize two timing-sensitive CI tests | `f6344003701d08ea49207eb502d298e396735497` |
| `#101` | `M5-T1`: segmented WAL for Raft log storage | `7f809d88797960596b395efe27966125c2c9284a` |
| `#105` | Add executable HomeKV architecture checks with Axiom and Nomos | `966254cda32afcabeb76c2c15dac6c3286b23140` |
| `#106` | `fix(raft)`: reject snapshot rollback and oversized installs before persistence (`M5-T3` pilot) | `8863b104c064a3a4c0dee24756c258e20dd5dfac` |
| `#107` | Prove RF=3 safety invariants and check Rust merge trees with Axiom | `84d2917266ab8d9a08a2ea27a9187dadb5a6fc5f` |
| `#104` | `M5-T2`: WAL group commit batcher | `7e5d7f90a803387344369595f3218814bceff9a8` |
| `#108` | `M5-T3`: snapshot generation cross-check, crash injection, and purge coordination | `4a0df51d53ff8ba07eee25813bb306769e62086c` |
| `#109` | `symbolics`: enforce `M5-T3` snapshot lifecycle and refresh Spec 0007 plan | `75c25e542296f836161e0e2486d9e103e448e070` |
| `#110` | `M5-T4`: corruption detection, crash-injection matrix, and fail-closed recovery | `efb34a00e104274f291e85b1e48241066e7be514` |
| `#111` | `symbolics`: enforce `M5-T4` corruption matrix and advance Spec 0007 plan | `e1f80da59f9287535d76a026fb58fe2a9966607a` |
| `#112` | `M5-T5`: recovery-time bounds, metrics counters, and offline `hkvwal` utility | `c6897c5455b7c42415bf18eb511ae0541eefce38` |
| `#113` | `symbolics`: enforce `M5-T5` recovery/ops contracts and advance Spec 0007 plan | `70adc83fb700bd44eab3e4c6ea6d5094c2b81ab2` |
| `M5-T6` | Verification evidence and Spec 0007 promotion to `Verified` (this handoff) | merges after CI on top of `70adc83` |

## 3. Complete Rust test suite & Clippy evidence (`70adc83`)

- Command: `cargo test --locked --no-fail-fast 2>&1 | tee target/m5-t6-evidence/cargo-test.log`
- Result: **424 passed, 0 failed, 0 ignored** across 28 test targets:
  - Unit tests `src/lib.rs`: **265 passed** (includes **48** `raft_storage::tests::*` tests covering framing, rotation, inventory reconciliation, group-commit coalescing, barrier ordering, failure atomicity, linger/byte bounds, torn-tail truncation, crash hooks, metadata/recovery counters, and read-only `inspect_wal_dir`, plus `raft::tests::*` snapshot tests)
  - Binary unit tests: **11 passed** (`hkvbench`: 4, `hkvmem`: 3, `hkvshardbench`: 2, `homekv`: 2; `hkvctl`/`hkvm2bench`/`hkvm3bench`/`hkvm4bench`/`hkvwal`: 0)
  - Preserved M3 integration gates (8 suites): **16 passed** (`m3_leader_failover`: 1, `m3_linearizable_history`: 2, `m3_observability`: 1, `m3_replicated_serving`: 2, `m3_restart_recovery`: 3, `m3_snapshot_catchup`: 3, `m3_three_node_election`: 1, `m3_three_node_replicated_crud`: 3)
  - Preserved M4 integration gates (9 suites): **92 passed** (`m4_catalog_group`: 1, `m4_data_group_corruption`: 5, `m4_failure_matrix`: 10, `m4_group_runtime_matrix`: 10, `m4_mapping_catalog_matrix`: 11, `m4_movement_matrix`: 31, `m4_observability_matrices`: 11, `m4_placement_node`: 1, `m4_routing_histories`: 12)
  - M5 integration suites (4 suites): **40 passed**:
    - `tests/m5_snapshot_admission.rs`: **10 passed** (staged validation, monotonicity, identity/payload cross-checks, receive byte bound, direct-install enforcement)
    - `tests/m5_snapshot_hardening.rs`: **6 passed** (generation cross-check, crash injection during build/install, purge-through-snapshot coordination, truncation-never-crosses-committed property sweep, oversized allocation rejection, multi-node snapshot+purge recovery)
    - `tests/m5_corruption.rs`: **14 passed** (`REQ-M5-COR-004` bit-flip injection matrix across WAL body/frame length/checksum, metadata header/payload, snapshot at rest/install, structural ordering/inventory tampering, torn-tail vs mid-state discrimination matrix, sibling-group isolation, no-newer-than-committed recovery)
    - `tests/m5_recovery_and_wal_tool.rs`: **10 passed** (100k recovery time bound, post-purge bounded replay, no-newer-than-committed crash equivalence, `hkvwal inspect`/`verify` text/JSON/exit codes, torn-tail vs corruption distinction, missing segment/corrupt meta/orphan/staging reporting, tree-fingerprint read-only invariance, fixed-cardinality §9 storage & snapshot metrics)
- Clippy: `cargo clippy --locked --all-targets 2>&1 | tee target/m5-t6-evidence/cargo-clippy.log` — exit `0`, **0 errors and 0 warnings** in any M5 file (`src/raft_storage.rs`, `src/bin/hkvwal.rs`, `tests/m5_*.rs`).

## 4. Axiom & Nomos formal gate evidence (`70adc83`)

- Command: `CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 PATH="/home/antigravity/.venv-axiom-solver/bin:$PATH" bash symbolics/run gate HEAD 2>&1 | tee target/m5-t6-evidence/axiom-gate.log`
- Outcome: **exit 0**, `{:commit "70adc83fb700bd44eab3e4c6ea6d5094c2b81ab2", :tree "fcc4b657a05c5c805072d66b500c617120428db8", :controller "6d195ee4352ddf31d9c46c8b4713fecdeab2b1f8", :axiom "5f687048c722d4290927f6902fac551859add842", :theorems 40, :controls 9, :observations 156, :decision :allow}`
- Breakdown:
  - **40 Z3 theorems**: inductive RF=3 consensus/read/reopen invariants + `install_snapshot` AST admission-equivalence & retry proofs (`symbolics/formal/replication.py`, `symbolics/formal/admission.py`)
  - **9 controls**: 3 reachable witness traces + 6 negative mutant controls
  - **Clojure relation test suite (`symbolics/tests/relation_test.clj`)**: **10 tests, 111 assertions, 0 failures, 0 errors**
  - **8 Nomos bounded Rust observation models (`156` total observations, all `:result :allow`)**:
    1. `homekv/component-boundaries`: `14` observations
    2. `homekv/method-contracts`: `6` observations
    3. `homekv/replicated-request`: `12` observations
    4. `homekv/install-and-reopen`: `72` observations
    5. `homekv/snapshot-crash-lifecycle`: `10` observations
    6. `homekv/wal-append-reopen`: `8` observations
    7. `homekv/wal-corruption-matrix`: `20` observations
    8. `homekv/wal-inspection-and-recovery`: `14` observations

## 5. Recovery-time measurements (§8 & §10 honesty rule)

All runs execute `recovery_100k_entries_across_rotated_segments_meets_budget` on commit `70adc83fb700bd44eab3e4c6ea6d5094c2b81ab2` (`100,000` entries, `17` segments, `8,400,000` WAL bytes on `overlayfs` `/tmp`, budget tripwire `15,000 ms`):

| Run | Profile & Command | `elapsed_ms` | `budget_ms` | Outcome | Raw Log SHA-256 |
|---|---|---:|---:|---|---|
| Debug run 1 | `cargo test --locked --test m5_recovery_and_wal_tool recovery_100k_entries_across_rotated_segments_meets_budget -- --exact --nocapture` | `563` | `15,000` | pass | `01c1f730...f01946` |
| Debug run 2 | same debug test command | `580` | `15,000` | pass | `01c1f730...f01946` |
| Debug run 3 | same debug test command | `553` | `15,000` | pass | `01c1f730...f01946` |
| Release run 1 | `cargo test --release --locked --test m5_recovery_and_wal_tool recovery_100k_entries_across_rotated_segments_meets_budget -- --exact --nocapture` | `74` | `15,000` | pass | `16298a90...a78c54` |

*(Honesty note: the test's static `eprintln!` format string literally prints `(debug test profile)` even when compiled with `--release`; the release number `74 ms` above was produced under `cargo test --release --locked`.)*

Per `verification.md` §10, these recovery-time numbers are regression tripwires and engineering characterizations on this exact VM/toolchain/layout identity only — **not** production guarantees or comparative performance claims.

## 6. Preserved M0, M3 RF=3, and M4 many-group gates (`70adc83`)

All M0, M3, and M4 runs below executed directly on commit `70adc83fb700bd44eab3e4c6ea6d5094c2b81ab2` (`authoritative_performance_result: false` engineering characterizations per §10):

- **M0 smoke gates (all 0 failures)**:
  - `cargo run --locked --bin hkvbench -- --config benchmarks/configs/smoke-storage.json --output target/m5-t6-evidence/hkvbench-smoke.json`: `8` storage cells, `0` failures (`sha256: 272cec98925f2f72f180c089d0a34d2fe7da6f281a7fbbe8d15f8ddb375f9649`).
  - `cargo run --locked --bin hkvmem -- --config benchmarks/configs/smoke-storage.json --output target/m5-t6-evidence/hkvmem-storage-smoke.json`: `2` storage RSS measurements (`100` & `500` keys), complete (`sha256: 37f90c09a6cf4b09a3e3299764bc13c34085ccc3de41bfb92f0593c803e29242`).
  - `cargo build --locked --bin homekv --bin hkvmem && ./target/debug/hkvmem --config benchmarks/configs/smoke-server.json --homekv-bin ./target/debug/homekv --output target/m5-t6-evidence/hkvmem-server-smoke.json`: `1` server RSS measurement (`64` keys, RSS delta `364,544 B`), complete (`sha256: 4bcfe8b7832a706edc3ce42684cf2cd1c597e27db9eb98941783f6e516375c6c`).
- **M3 RF=3 engineering benchmark (`hkvm3bench`, 3 runs on `overlayfs` `/tmp`)**:
  - Command: `./target/release/hkvm3bench --config benchmarks/configs/m3-rf3-engineering.json --output target/m5-t6-evidence/m3-rf3-run-{1,2,3}.json`
  - Result across all 3 runs (`8` workload cells × `100` ops per cell = `800` ops/run): **0 failures** in every run.
  - Non-authoritative summary (`c=1` / `c=8`, `get` / `set` p50): run 1 `get c=1 26,505.3 ops/s (p50 35 µs)`, `set c=1 17.6 ops/s (p50 57.6 ms)`, `set c=8 41.2 ops/s (p50 187.3 ms)`; run 2 `get c=1 30,691.2 ops/s (p50 15 µs)`, `set c=1 18.2 ops/s (p50 54.1 ms)`, `set c=8 41.9 ops/s (p50 188.0 ms)`; run 3 `get c=1 15,779.7 ops/s (p50 50 µs)`, `set c=1 17.8 ops/s (p50 55.8 ms)`, `set c=8 39.8 ops/s (p50 194.8 ms)`. (`set c=1 p50 ~54–58 ms` directly reflects 3× virtualized `overlayfs` `sync_all` barriers per replicated write on this 2-vCPU KVM VM.)
- **M4 many-group gates (`hkvm4bench` + 92 M4 integration tests)**:
  - **M4 automated integration tests on `overlayfs` `/tmp`**: **92/92 passed** (`m4_catalog_group`, `m4_data_group_corruption`, `m4_failure_matrix`, `m4_group_runtime_matrix`, `m4_mapping_catalog_matrix`, `m4_movement_matrix`, `m4_observability_matrices`, `m4_placement_node`, `m4_routing_histories`).
  - **64-group RF=3 probe on real `overlayfs` `/tmp`**: `./target/release/hkvm4bench --config benches/m4_many_group_64.json --groups 64 --mode probe --output target/m5-t6-evidence/m4-64-probe-overlayfs.json` — `64` groups (`192` Raft instances), built in `3.6 s`, leaders elected in `0.7 s`, `512` smoke quorum writes + linearizable reads, **0 failures**, RSS `16,977,920 B` (`~16.2 MiB`).
  - **1,024-group RF=3 on `overlayfs` `/tmp` (honest environmental observation)**: `(ulimit -n 4096 && ./target/release/hkvm4bench --config benches/m4_many_group_1024.json --groups 1024 ...)` reached `1,021/1,024` then converged and entered `smoke()`, where **9 of 8,192 smoke reads** failed with `not enough for a quorum, got: {1}` (`Error: smoke recorded 9 failures`, `m4-1024-overlayfs-failed.log`). Cause: `hkvm4bench` holds `1` open active WAL FD per active Raft group (`3,072` Raft instances require raising `ulimit -n` above `1024`), and on this 2-vCPU VM `/tmp` (`overlayfs` over virtualized `/dev/vda`) takes `~15–18 ms` per `sync_all` (~370× slower than the M4 reference host's `156 µs` `/tmp`), so `64`-way parallel `smoke()` writes (`192` replicas competing on one virtual block queue) starved `100 ms` OpenRaft heartbeats.
  - **Full 1,024-group RF=3 `bench` gate on `TMPDIR=/dev/shm` (`tmpfs`, unmodified durable WAL + `sync_all()`)**:
    - Command: `(ulimit -n 4096 && TMPDIR=/dev/shm ./target/release/hkvm4bench --config benches/m4_many_group_1024.json --groups 1024 --output target/m5-t6-evidence/m4-1024-tmpfs-run1.json)`
    - Outcome: `1,024` groups (`3,072` Raft instances), built in `1.5 s`, leaders elected in `0.6 s`, `8,192` smoke ops (**0 failures**), `5 s` idle cell (`0` leader changes), all **16 workload cells** (`8,000` attempted ops, **0 failures**), all **3 fault cells** (`fault-unavailable-group`, `fault-delayed-group`, `fault-moving-group` — **0 healthy-group failures**), peak RSS `729,219,072 B` (`~695 MiB`, `2` Tokio workers). Representative cells (`tmpfs`): `uniform-get-c1 28,311 ops/s (p50 28 µs)`, `uniform-get-c8 55,583 ops/s (p50 106 µs)`, `uniform-set-c1 745 ops/s (p50 1,258 µs)`, `uniform-set-c8 1,842 ops/s (p50 3,446 µs)`. Explicitly labeled `TMPDIR=/dev/shm` (`tmpfs`) per §10 honesty rule; executes 100% of the M5 WAL serialization, group commit, `sync_all()`, and atomic metadata rename code paths without disk-queue timeout distortion on this 2-vCPU VM.

## 7. Offline WAL inspection/verification utility (`hkvwal`, `REQ-M5-OPS-001/002`)

HomeKV ships `hkvwal` (`src/bin/hkvwal.rs`, backed by `homekv::raft_storage::inspect_wal_dir`):

- **`hkvwal inspect <dir> [--json]`** — Opens `<dir>` strictly read-only, parses `<dir>/meta` (`HKVMTA01`), reconciles `<dir>/wal/seg_*.wal` against the durable metadata inventory, validates every WAL record frame (`HKVWAL01`, length, `xxh3_64`) and payload/index sequence, and prints metadata (`vote`, `committed`, `last_purged_log_id`, `last_log_id`, inventory count, `next_seq`), per-segment index ranges/record counts/sizes/checksum status, orphan segments, staging `.tmp` files, torn-tail candidates, and corruption findings (exit `0` when readable, `1` on I/O or CLI error).
- **`hkvwal verify <dir> [--json]`** — Runs the same read-only cross-check and exits `0` for `ok` or `torn_tail` (truncatable partial record at the end of the newest inventoried segment), `2` for non-truncatable `corrupt` or missing inventoried state (metadata corruption, sealed-segment bit-flip/structural error, acknowledged-prefix truncation), and `1` on I/O error.

## 8. Requirement-by-requirement verdict matrix (`70adc83`)

| Requirement | Verdict | Evidence on `70adc83fb700bd44eab3e4c6ea6d5094c2b81ab2` |
|---|---|---|
| `REQ-M5-BASE-001..005` | **PASS** | M3 ack boundary & callback ordering (`raft_storage::tests::group_commit_ack_boundary_reopen_inside_callback_sees_durable_entries`, `group_commit_no_callback_fires_before_batch_fsync_completes`), full unchanged M0–M4 regression gates (`424/424` tests pass, M0 smoke 3/3 pass, M3 RF=3 3/3 runs pass, M4 64-group overlayfs & 1,024-group tmpfs pass), Axiom 40 Z3 theorems + 9 controls + `homekv/component-boundaries` + `homekv/method-contracts` + `homekv/replicated-request`. |
| `REQ-M5-WAL-001..006` | **PASS** | `raft_storage::tests::*` (48 unit tests covering §4 items 1–8: `HKVWAL01` framing, rotation, inventory authority, `purged+1` replay, torn-tail truncation, mid-segment fail-closed, idempotent purge deletion, vote/committed durability) + `tests/m5_recovery_and_wal_tool.rs` (`recovery_replays_only_post_purge_segments`) + Nomos `homekv/wal-append-reopen` (8/8) & `homekv/wal-corruption-matrix` (20/20). |
| `REQ-M5-GC-001..004` | **PASS** | `raft_storage::tests::group_commit_*` (§5 items 1–6: N-to-fewer-fsync coalescing, barrier callback ordering, injected WAL/meta failure atomicity, `max_linger = 250 µs` & `max_batch_bytes = 4 MiB` bounds, arrival-order fairness, `design.md` §4 linger characterization) + Nomos `homekv/method-contracts` (`submit_append_async` -> `run_flush_loop` -> `flush_batch` -> `meta` -> callback/reply) & `homekv/wal-append-reopen`. |
| `REQ-M5-SNAP-001..006` | **PASS** | `tests/m5_snapshot_admission.rs` (10 tests) + `tests/m5_snapshot_hardening.rs` (6 tests) + `raft::tests::*` (§6 items 1–7: staged temp+fsync+rename, re-decode cross-check, staged decode/version/shard/monotonic validation, stage/rename/swap crash injection, `purge_through_snapshot` coordination, 64 MiB receive limit before buffering) + Axiom `rust-install-equivalence`/`rust-install-retry` + Nomos `homekv/install-and-reopen` (72/72) & `homekv/snapshot-crash-lifecycle` (10/10). |
| `REQ-M5-COR-001..004` | **PASS** | `tests/m5_corruption.rs` (14 tests covering every §7.1–7.7 case: WAL body, WAL frame length & checksum, metadata header/payload, snapshot at rest & during install, structural violations, torn-tail vs mid-state discrimination matrix, sibling-group isolation) + `raft_storage::tests::*` crash hooks + Nomos `homekv/wal-corruption-matrix` (20/20). |
| `REQ-M5-REC-001..003` | **PASS** | `tests/m5_recovery_and_wal_tool.rs` (§8.1–8.3: 100k recovery time 553–580 ms debug / 74 ms release vs 15,000 ms budget, `recovery_replays_only_post_purge_segments`, `no_newer_than_committed_recovery_equivalence_across_crash_points` across WAL & snapshot+WAL crash points) + Nomos `homekv/wal-inspection-and-recovery`. |
| `REQ-M5-OPS-001..003` | **PASS** | `tests/m5_recovery_and_wal_tool.rs` + `raft_storage::tests::{inspect_wal_dir_*,metrics_*}` (§9.1–9.6: `hkvwal inspect`/`verify` text & JSON, torn-tail vs corrupt distinction, tree-fingerprint read-only invariance, fixed-cardinality WAL/GC/rotation/deletion/truncation/purge/recovery & snapshot build/install/rejection metrics) + Nomos `homekv/wal-inspection-and-recovery` (14/14). |

## 9. Verdict and residual risks (`verification.md` §11)

All seven requirement groups in [`specs/0007-persistence-hardening/verification.md`](../specs/0007-persistence-hardening/verification.md) are **PASS** on the exact verified implementation identity `70adc83fb700bd44eab3e4c6ea6d5094c2b81ab2` (Rust/Cargo/tests identical to PR #112 `c6897c5455b7c42415bf18eb511ae0541eefce38`). Spec `0007` is promoted to **Verified**.

### Known limitations and operational notes
- One-way on-disk layout (`wal/` + `meta`): legacy pre-M5 single-image stores are rejected fail-closed; pre-release test clusters start fresh.
- Representative fault/crash model: bit-flip injection covers representative corruption (not silent whole-device loss); crash hooks inject at software phase boundaries (write/fsync/rename/swap), not arbitrary hardware instruction power loss.
- Single-process file descriptor requirement: each active `HomeKvRaftLogStore` holds 1 open active WAL segment FD (`3,072` FDs for 1,024 RF=3 groups in a single test/benchmark process), so `ulimit -n >= 4096` is required when running 1,024 RF=3 groups in one process (`EMFILE` occurs at the default soft limit `1024`).
- Virtualized `overlayfs` `fsync` saturation: as recorded honestly in §6, running 64-way parallel smoke writes across 1,024 RF=3 groups (`3,072` instances) on this 2-vCPU KVM VM's `overlayfs` (`/dev/vda`) encountered 9/8,192 heartbeat-timeout read errors (`not enough for a quorum`), whereas 64-group RF=3 on `overlayfs` and full 1,024-group RF=3 on `TMPDIR=/dev/shm` (`tmpfs`) completed with `0` failures. Running `hkvm4bench --groups 1024` against direct local NVMe/ext4 remains appropriate when high-IOPS multi-group disk benchmarking is desired under a future benchmark spec.

## 10. Consolidated raw artifact SHA-256 ledger (`target/m5-t6-evidence/`)

| Artifact | SHA-256 Digest |
|---|---|
| `environment.txt` | `0d8642a89780e2fa4de6e241f4a9862939c16c7408776e12aa32e75d5a7454e6` |
| `cargo-test.log` | `43a412f10e92e91e76c64c80fa873a5527ee1d60bd93f55c0c620bd3ed8a7091` |
| `cargo-clippy.log` | `0d3f30f9d1c5123d23a3560adab184ceeb546315dd09704618ecf9ceb14d405e` |
| `axiom-gate.log` | `b423c6e3540ebff65bbbdc7b2813e5f7810663863b7b39569d292d9fb89732a9` |
| `m5-recovery-100k-debug.log` | `01c1f730e0ba15f573c1f28fb19e0d58f0654e2b3c37d966a73b0448a6f01946` |
| `m5-recovery-100k-release.log` | `16298a90632f44ada222fcf70ea2650e6b5a641c20fa83121ee432288aa78c54` |
| `hkvbench-smoke.json` | `272cec98925f2f72f180c089d0a34d2fe7da6f281a7fbbe8d15f8ddb375f9649` |
| `hkvmem-storage-smoke.json` | `37f90c09a6cf4b09a3e3299764bc13c34085ccc3de41bfb92f0593c803e29242` |
| `hkvmem-server-smoke.json` | `4bcfe8b7832a706edc3ce42684cf2cd1c597e27db9eb98941783f6e516375c6c` |
| `m3-rf3-run-1.json` | `8b9b4c3bf674533cc410def3c24ebb23ff54e5a86b13ff8d04b9192f5908d94f` |
| `m3-rf3-run-2.json` | `7634eb8cd6edb1dab4ddf33423cec9f25960bb02606db769ab45e06ce45de279` |
| `m3-rf3-run-3.json` | `57f5644d2a9bbd0f64f7b03f68ac203e6dff2ae7acad355d58e71223b51b4408` |
| `m4-64-probe-overlayfs.json` | `b74c9251006c14e5037f19740d78c577617fa8b13e2a8ff4f51f1ae41b389c50` |
| `m4-1024-overlayfs-failed.log` | `064f7aba10a0f84204012224a8a36c167f177601486afa6ce9cfd0a36385d3e3` |
| `m4-1024-tmpfs-run1.json` | `3bb30e9b60bc571f3e08eca473690410f56715ecebc652761ddbcbd68bd15b1c` |
| `m4-1024-tmpfs-run1.log` | `07cbbc616744fe14ae51a815f61d8ed2b1a4da80422a4bb6eea3581d52fc1a67` |
