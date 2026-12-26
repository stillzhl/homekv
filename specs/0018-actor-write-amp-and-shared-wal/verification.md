# Spec 0018 — Verification

- Status: Verified
- Requirements: [`requirements.md`](requirements.md)
- Design: [`design.md`](design.md)
- Tasks: [`tasks.md`](tasks.md)

## Review-Gate Status

- **Wave 1 (Spec + Axiom `.axl` Modeling First)**: Complete and machine-validated. Zero `src/` or `tests/` edits made.
- **Wave 2 (Claude Opus 5.5 Review Gate)**: **PENDING / NOT SATISFIED** (`[ ]` unchecked in [`tasks.md`](tasks.md)). Wave 2 review `#200` returned `REQUEST_CHANGES` from fallback model `gemini-flash-worker-agy` (after `claude-opus-5-5-high` hit `generic::resource_exhausted`). All `#200` technical blockers and `.axl` soundness gaps were resolved in Wave 3 Step 0 prior to editing `src/`.
- **Wave 3 (Implementation)**: Complete on `feat/spec-0018-write-amp-and-shared-wal` across `10` `src/` files following the exact `T1 -> {T2 -> T3, T4}` DAG.
- **Wave 4 (Integration Tests, 26th Axiom Model/Probe, & Dual Gates)**: Complete on commit `2391f9315155c9fcf8121569195818f2bf39ce1d` (`tree 825ae7b68ccb025d27236197d255afe122fc4110`).

## Requirement-to-Verification Matrix

| Requirement | Verification Mechanism | Status |
| --- | --- | --- |
| `REQ-WA-001` | `EphemeralMemoryStore` unit tests (`tellus::persistence_tests::{event_store_contract, snapshot_store_contract, snapshot_with_event_tail}`, edge hygiene) + integration test `ephemeral_memory_store_100k_overwrites_stay_bounded` (`100,000` overwrites, `snapshot_every_n_events = 128`, `retained_event_count <= 128`, bounded capacity, `u64::MAX` read) + 26th probe `actor_write_amp.rs` | PASS |
| `REQ-WA-002` | `linearizable_slot_ref_commit_omits_dup_payload_and_preserves_fallback` (`>= 6` zero-byte `LinearizableSlotCommitted` events across 3 replicas, lagging 3rd replica restart convergence with full payload, empty-hint promote/noop/unknown no-tombstone safety, coordinator empty-branch before `decode_bincode`) + 26th probe | PASS |
| `REQ-WA-003` | Slim `LinearizableKeyState` (`pending_accepted: Option<Box<(SlotId, CommittedKeyState)>>`, `recent_tokens: Option<Box<Vec<CommittedTokenRecord>>>`) + `FxHashMap<Box<[u8]>, ..., FxBuildHasher>` sorted in `state_digest()` and `build_snapshot()`, snapshot round-trip bit-for-bit `state_digest()` parity across replicas | PASS |
| `REQ-WA-004` | `unified_fast_view_zero_rtt_dirty_hold_clone_isolation_and_detach` (single `Arc<RwLock<ShardData>>`, `AcqRel`+RAII seqlock guard, 0-RTT Bodega lease reads, dirty-key hold monotonicity under concurrent writes, `ShardDurableState::clone()` isolation, passivation `reset_and_clear()` detach returning `None`) + `0` `parking_lot` | PASS |
| `REQ-WA-005` | `shared_log_group_commit_gc_r3_and_hkvwal_zero_mutation` (`shared_fsyncs < wal_appends`, `0` `meta.bin`, cross-stream GC + `gc_floor.bin` `HKVAGF01`, per-segment `RegisterStream`, auto-detect restart, R3 matrix: newest torn-tail `torn_tail`/exit `0` vs sealed torn-tail, checksum flip, segment gap, mixed-root, symlink, uppercase, unexpected file, duplicate ID, conflicting registration all `corrupt`/exit `2` on `verify`, exit `0` on `inspect`, zero disk mutations) + `homekv_cli_actor_wal_mode_live_shared_and_per_stream` | PASS |
| `REQ-WA-006` | Candidate gate (`26/26 :allow`, `72/72` Z3, `333` observations) + Base-controller gate (`25/25 :allow`, `72/72` Z3, `331` observations) + `0` diff across `16` `architecture.edn` modules, `4` pinned `requirements.md` blobs, `14` benchmark JSONs, `Cargo.toml`/`Cargo.lock` (`330` packages, `0` `parking_lot`), `src/data_model.rs`, `docs/roadmap.md` (`6`× `— \`Verified\``), metrics `24`/`24`/`33`/`61`/`31` | PASS |

## Local Test Results (All `--offline --locked`)

| Command | Result |
| --- | --- |
| `cargo test --offline --locked --test v100_write_amp_and_shared_wal -- --test-threads=1` | `5 passed; 0 failed` (`11.34s`) |
| `cargo test --offline --locked --test v100_gateways_wal_and_admin -- --test-threads=1` | `5 passed; 0 failed` (`1.21s`) |
| `cargo test --offline --locked --test v100_tunable_consistency -- --test-threads=1` | `5 passed; 0 failed` (`2.31s`) |
| `cargo test --offline --locked --lib` | `365 passed; 0 failed` (`4.70s`) |
| `cargo test --offline --locked --no-default-features --features single-node --lib` | `112 passed; 0 failed` (`0.27s`) |
| `bash symbolics/run test` | `28 tests, 595 assertions, 0 failures, 0 errors` |
| Candidate gate (`bash symbolics/run gate HEAD` on `2391f9315155c9fcf8121569195818f2bf39ce1d`, controller `17d75ad0fdad4de377716ea0e2ab90f312771db7`, Z3 `4.13.3`) | **`26/26 :allow`**, `72/72` Z3 (`55` theorems, `17` controls), `333` observations, `decision: :allow` |
| Base-controller gate (`origin/main:symbolics` `c5ae3d81ff7e0545ad40e0cf8b2c2b5cc40f4490` -> `2391f9315155c9fcf8121569195818f2bf39ce1d`, Z3 `4.13.3`) | **`25/25 :allow`**, `72/72` Z3 (`55` theorems, `17` controls), `331` observations, `27 tests / 583 assertions`, `decision: :allow` |

## Axiom `.axl` Meta-Harness Validation

- Files:
  - `symbolics/axl/actor_write_amp_defer.axl` (`44,028` bytes)
  - `symbolics/axl/actor_write_amp_deny.axl` (`52,247` bytes)
  - `symbolics/axl/actor_write_amp_allow.axl` (`51,132` bytes)
- Shared macro `(defmacro defactor-write-amp-harness [pid events] ...)` (up to `(defactor-write-amp-harness `):
  - **Byte-for-byte identical** across all 3 files: `43,384` bytes
  - **SHA-256**: `4a224ffe8e66e52153d6c73311143bc9964854476b89deac4624df5ac3de5711`
  - Verified dynamically inside the 26th Axiom probe (`symbolics/probes/actor_write_amp.rs`).
- Tool: `/home/antigravity/stillzhl/Axiom/.cache/cl-out/bin/axiom`

| Command | Input | Exit Code | Key Output |
| --- | --- | --- | --- |
| `axiom validate --format json` | `actor_write_amp_defer.axl` | `0` | `valid?: true` |
| `axiom validate --format json` | `actor_write_amp_deny.axl` | `0` | `valid?: true` |
| `axiom validate --format json` | `actor_write_amp_allow.axl` | `0` | `valid?: true` |
| `axiom evaluate --format json` | `actor_write_amp_defer.axl` | `3` | `verdict: "defer"`, `decision/id: "sha256:4447e9372b3fe8c507804f76116c860964b80012452660c29f29c8f571ba05e2"`, `ev-claim-untrusted` quarantined |
| `axiom agent-gate --format json` | `actor_write_amp_defer.axl` | `3` | `verdict: "defer"`, `11` blocking obligations (`blocking-obligations`) |
| `axiom next --format json` | `actor_write_amp_defer.axl` | `0` | `eligible: ["T1-ephemeral-memory-store"]`, `waiting: ["T2-...", "T3-...", "T4-...", "T5-..."]` |
| `axiom evaluate --format json` | `actor_write_amp_deny.axl` | `2` | `verdict: "deny"`, `decision/id: "sha256:cfe4cadcbd0c98a10e5493d8c8d3dc61d8eb26e85178ce5df64fd2121c7d6adb"` |
| `axiom agent-gate --format json` | `actor_write_amp_deny.axl` | `2` | `verdict: "deny"`, `10` blocking obligations (`5` invariant obligations + test/FM obligations) |
| `axiom evaluate --format json` | `actor_write_amp_allow.axl` | `0` | `verdict: "allow"`, `decision/id: "sha256:5c0b9b3a6af9b8e4591e24f62966fb3121884e85addfa55ade6ecc5bf22f71cd"` |
| `axiom agent-gate --format json` | `actor_write_amp_allow.axl` | `0` | `verdict: "allow"`, `0` blocking obligations |
| `axiom query` (`[:actor-write-amp-verification-complete "spec-0018"]`) | `actor_write_amp_allow.axl` | `0` | `query/truth: "satisfied"`, `1` match |

### `axiom query` Proof-Tree Summary on `actor_write_amp_deny.axl` (All 5 Predicates, `46` Matches Total)

| Predicate | Matches | Verified `proof/rule` Derivations (`id`) |
| --- | --- | --- |
| `:ephemeral-store-unbounded-event-retention` | `5` | `es-v-drain` (`es-bad-retain-and-cap`), `es-v-snap-ahead` (`es-bad-snap-ahead`), `es-v-reject-valid` (`es-bad-reject-valid`), `es-v-cap` (`es-bad-retain-and-cap`), `es-v-shrink-flag` (`es-bad-retain-and-cap`) |
| `:duplicate-commit-value-serialization` | `7` | `sr-v-dup-local` (`sr-bad-local-dup`), `sr-v-dup-acked` (`sr-bad-acked-dup`), `sr-v-tombstone` (`sr-bad-tombstone`), `sr-v-unknown-hint` (`sr-bad-tombstone`), `sr-v-noop-lease` (`sr-bad-tombstone`), `sr-v-coord-branch` (`sr-bad-tombstone`), `sr-v-noop-precond` (`sr-bad-precond`) |
| `:redundant-replica-memory-clones` | `10` | `ml-v-pending`, `ml-v-dup-state`, `ml-v-key-map`, `ml-v-lin-map`, `ml-v-digest` (`ml-bad-resting-and-maps`); `ml-v-second-clone`, `ml-v-clone-alias`, `ml-v-clear-leak`, `ml-v-data-model`, `ml-v-seqlock` (`ml-bad-second-clone`) |
| `:shared-wal-corruption-or-torn-tail-violation` | `11` | `sw-v-zero-body`, `sw-v-batch-nosync` (`sw-bad-zero-body-and-sync`); `sw-v-hygiene-accepted` (`sw-bad-hygiene-accept`); `sw-v-sealed-torn` (`sw-bad-sealed-torn`); `sw-v-meta-storm`, `sw-v-multi-sync`, `sw-v-gc` (`sw-bad-storm-and-sync`); `sw-v-cksum-accepted`, `sw-v-seq-accepted`, `sw-v-snap-accepted`, `sw-v-inspect-mut` (`sw-bad-corrupt-accept`) |
| `:broken-per-stream-backward-compat` | `13` | `cb-v-default`, `cb-v-autodetect`, `cb-v-cli`, `cb-v-schema`, `cb-v-lock`, `cb-v-pl`, `cb-v-arch`, `cb-v-pinned`, `cb-v-roadmap`, `cb-v-probes`, `cb-v-z3`, `cb-v-metrics`, `cb-v-vopr` (`cb-bad-compat-drift`) |

## Honest Disclosures

- **Wave 2 Claude Opus 5.5 Review Gate**: Remains honestly unchecked (`[ ]`) in [`tasks.md`](tasks.md). Wave 2 review `#200` was executed by fallback model `gemini-flash-worker-agy` after `claude-opus-5-5-high` hit `generic::resource_exhausted`. All technical blockers raised in `#200` were resolved before implementation.
- **Target Witness vs. Live Bounded Model**: `symbolics/axl/actor_write_amp_allow.axl` retains target architecture witness facts for offline harness validation; real runtime, recovery, `hkvwal`, and invariant observations are captured and verified in the 26th bounded Axiom model (`symbolics/models/actor_write_amp.axl` + `symbolics/probes/actor_write_amp.rs`), following the exact Spec 0017 convention.
- **SharedLog `meta.bin` Removal (R3)**: Removing per-batch `meta.bin` in `ActorWalLayout::SharedLog` eliminates per-append fsync/rename storms; consequently, whole-frame acked-tail loss beyond `snapshot.next_seq_no` is undetectable without external checksums/metadata.
- **Dual-Gate Evidence Commit Scope**: Both Axiom gates (`26/26 :allow` candidate, `25/25 :allow` base-controller) ran on commit `2391f9315155c9fcf8121569195818f2bf39ce1d`. The subsequent commit strictly updates `specs/0018-actor-write-amp-and-shared-wal/{tasks.md,verification.md}` with those verified outputs (`0` code/model/probe changes).
- **Bounded Verification**: Passing `.axl` evaluations and Z3 `72/72` checks verify declared obligations over finite trace facts and bounded protocol models; they do not establish universal formal proof of arbitrary executions.
