# Spec 0022 — Design

- Status: Reconciled on `main` (`1ccacd2`, PR #155 `specs/0021-reviewable-symbolics/`); pre-rebase T1 independently approved by `gemini-4-carbon-high` (`#71`) and pre-rebase T2–T4 audited `PASS` by `gemini-4-carbon-high` (`#79`); post-`1ccacd2` end-to-end dual-controller verification & PR CI pending
- Requirements: [`requirements.md`](requirements.md)
- Tasks: [`tasks.md`](tasks.md)
- Verification: [`verification.md`](verification.md)

## Architecture Overview

Spec `0022` builds directly on PR #155 (`1ccacd2`, Spec `0021` — Reviewable HomeKV Symbolics) and establishes a strict **compile-once, evaluate-as-data** trust boundary across HomeKV's entire `symbolics/` verification harness while integrating Axiom Specs `0018`–`0021`:

```text
Authoring Time (reviewed contracts only, NEVER on untrusted PR candidate trees)
  symbolics/models/dsl/*.lisp (27 + contracts.lisp) ──┐
  symbolics/systems/conditional-key.lisp (1)          │
  symbolics/formal/{replication,                      ├─► symbolics/emit (Axiom scripts/axiom-dsl-emit)
    actor_leases}.lisp (2)                            │        │
  symbolics/contracts/                                │        ▼
    actor_authority_visual_fault.lisp (1)             │   34 Static Canonical v1 .edn files (checked into git)
  symbolics/dsl/                                      │
    axiom_migration_{defer,deny,allow}.lisp (3)     ──┘

Gate Execution Time (`symbolics/run gate <REF>`, controller = HEAD:symbolics)
  ┌────────────────────────────────────────────────────────────────────────────┐
  │ 1. Trusted Controller Formal SMT (`prove.lisp` + Z3 4.13.3)                │
  │    - `replication.edn` & `actor_leases.edn` loaded via `axr:read-strict-data`
  │    - `admission.lisp` (controller-owned) + `syn` `admission.ast` -> `axsmt`│
  │    - 72 obligations: 55 `defproof-law` (with premise witnesses), 6w, 11m   │
  │    - Renders `{replication,admission,actor_leases}.md` + `actor_witness.py`│
  ├────────────────────────────────────────────────────────────────────────────┤
  │ 2. Relation Models & Conditional-Key System (zero `.axl` VM eval)          │
  │    - All 28 models loaded strictly from static `symbolics/models/*.edn`    │
  │    - `systems/conditional-key.edn` evaluated strictly as static EDN        │
  │    - `design_scenarios.py`, `conditional_key.py`, `check.lisp test`        │
  ├────────────────────────────────────────────────────────────────────────────┤
  │ 3. C4 Visual Architecture Review & Failure-Injection Gate (Specs 0018–0021)│
  │    - Controller hashes candidate tree + Cargo.lock + contract + probe ->   │
  │      `visual-subject.json`                                                 │
  │    - `actor_authority_visual.rs` exercises real HomeKV actor code ->       │
  │      `visual-model.json` & `visual-faults.json` bound to contract/subject  │
  │    - Pin-isolated cached offline `axiom` binary (`ensure_axiom_bin`):      │
  │        `axiom evaluate ... --z3 z3 --require-z3-version 4.13.3` -> exit rc │
  │        `axiom review   ... --format html`     -> `$out/visual-review.html` │
  │        `axiom review   ... --format markdown` -> `$out/visual-review.md`   │
  │    - `formal/gate.lisp` + `review.py` (`review.{md,json}`)                 │
  │    - HTML/Markdown generated even on :deny (2) / :defer (3), fail-closed!  │
  └────────────────────────────────────────────────────────────────────────────┘
```

---

## 1. Axiom Pin Upgrade, 40-Module Engine Loader & `symbolics/emit` (`REQ-AX22-001`)

### 1.1 Axiom Pin & Two-Stage CI History Ancestry
- `symbolics/run`, `.github/workflows/safety.yml`, `CONTRIBUTING.md`, and `symbolics/README.md` are updated from `e6f2a30c0785468534bdf13122a38567902f50f2` (PR #155) to the merged post-PR #66 commit SHA `46333045fa7366c12453a072dcbe54558d204d9c` on `stillzhl/Axiom/main`.
- Because `.github/workflows/safety.yml` checks out `stillzhl/Axiom` with `fetch-depth: 0`, ancestor commit `e6f2a30c0785468534bdf13122a38567902f50f2` remains reachable in `engine`'s Git object database. Therefore:
  - Step 1 (`controller`, checked out at `BASE_SHA=1ccacd2`) runs `git -C "$engine" archive e6f2a30c0785468534bdf13122a38567902f50f2` cleanly.
  - Step 2 (`candidate`, checked out at PR `HEAD`) runs `git -C "$engine" archive 46333045fa7366c12453a072dcbe54558d204d9c` cleanly.

### 1.2 `symbolics/engine.lisp` — 40-Module Loader & Embedded Resources
`symbolics/engine.lisp` mirrors `Axiom/build.lisp:46-95` so every Axiom package (`axsys`, `axhist`, `axref`, `axarch`, `axfault`, `axreview`, `axdsl`, `axcli`) compiles into `$AXIOM_FASL_CACHE` in strict dependency order (`40` modules from `src/packages.lisp` through `src/cli.lisp`), initializing:
- `AXIOM.AXL::*EMBEDDED-PRELUDE-AXL*` <- `stdlib/prelude.axl`
- `AXIOM.HARNESS::*SYSTEM-TEMPLATE*` <- `examples/system-completeness/service.axl`
- `AXIOM.ADAPTERS.RUNNER::*EMBEDDED-RUN-REGISTRY-EDN*` <- `resources/axiom/run-registry.edn`

### 1.3 `symbolics/emit` Authoring-Time Wrapper & `symbolics/drive.lisp`
- `symbolics/emit` extracts the exact pinned Axiom commit from `${AXIOM_DIR:-$root/../Axiom}` into a temporary directory via `git archive "$pin"`, exports `HOMEKV_ROOT="$root"`, and delegates to `"$tmp/engine/scripts/axiom-dsl-emit" "$@"`.
- **Trust boundary**: `symbolics/emit` is authoring-time and test-freshness only. It is **never** invoked on untrusted candidate files during `symbolics/run gate`.
- `symbolics/drive.lisp` (`recipe-files`) tracks all **85** active `symbolics/` files (zero `.axl` entries): top-level drivers (`plan.edn`, `engine.lisp`, `drive.lisp`, `run`, `propose`, `verify`, `check.lisp`, `models.lisp`, `probe`, `emit`, `inventory.lisp`, `review.py`, `architecture.json`), shared model DSL (`models/dsl/contracts.lisp`), all `7` formal files (`check`, `gate.lisp`, `obligations.edn`, `prove.lisp`, `replication.edn`, `actor_leases.edn`, `admission.lisp`), all `3` system files (`conditional-key.edn`, `evaluate.lisp`, `check.lisp`), `contracts/actor_authority_visual_fault.edn`, all `28` static `models/*.edn`, `probes/structure/*` (including `examples/admission.rs`), `probes/{observations,conditional_key,actor_authority_visual}.rs`, and all `24` relation `probes/*.rs`.

---

## 2. Pure Static Canonical v1 `.edn` Relation Models & `conditional-key` (`REQ-AX22-002`)

### 2.1 Shared CL Vocabulary & 27-Model Parity Migration
- `symbolics/models/dsl/contracts.lisp` mirrors PR #155's shared `contracts.axl` vocabulary (`requirement`, `together`, `given`, `in-scenario`, `outside-scenario`, `nonempty`, `fixed-metrics`, `status-matrix`, `replica-digests`, `followers-agree`, `on-surface`, `formal-counts`, `v1-boundaries`, `v1-release-checks`, `repository-checks`, `repository-observations`).
- All **27** active `.axl` relation models (`structure`, `requests`, `snapshot`, `snapshot_lifecycle`, `wal`, `corruption`, `recovery_ops`, `data_model`, `shard_engine`, `replicated_data`, `deterministic_ttl`, `idempotency_and_metrics`, `protocol_v2_wire`, `protocol_v2_ingress`, `client_sdk`, `client_e2e`, `actor_cluster`, `vopr_simulation`, `release_readiness`, `cluster_v1_consensus`, `transport_security`, `gateway_and_admin_ops`, `v1_release_certification`, `tunable_consistency`, `actor_write_amp`, `range_scan_index`, `tiered_sst_kvs`) are authored under `symbolics/models/dsl/<name>.lisp` and emitted via `symbolics/emit` to static Canonical v1 `symbolics/models/<name>.edn`.
- **Parity verification rule**: Every one of the 27 emitted `.edn` files is checked for exact `(axv:ax-equal old new)` and `(string= (axc:digest old) (axc:digest new))` against `1ccacd2`'s `contracts.axl + <name>.axl`, preserving the exact canonical model-vector digest `sha256:9117096de4a6b0677dbd0f7f90d750631002c538b081f5349196cf82068a30bc` (`28` relations, `198` invariants, `341` required rows) before deleting `contracts.axl` and the 27 `.axl` files.
- `symbolics/models.lisp` loads all **28/28** models strictly as static EDN via `axr:read-strict-data` (zero `axl:eval-module-to-data` calls).

### 2.2 Static `systems/conditional-key.edn`
- `symbolics/systems/conditional-key.lisp` authors the Spec 0008 CAS finite-system contract (`3` states × `4` inputs = `12` transitions, required and forbidden paths) using Spec 0019 `defsystem` + `:blob-bindings` and emits static Canonical v1 `symbolics/systems/conditional-key.edn`.
- `symbolics/systems/evaluate.lisp` loads `conditional-key.edn` strictly via `axr:read-strict-data` and resolves `:blob-bindings` with the exact same canonical path as `axiom evaluate --input symbolics/systems/conditional-key.edn --blob model=FILE`, guaranteeing identical `decision/id` across `symbolics/run design`, `symbolics/tests/conditional_key.py`, `systems/check.lisp`, and `formal/gate.lisp`.

---

## 3. Formal SMT Suites & `defproof-law` Premise Witnesses (`REQ-AX22-003`)

### 3.1 Migration of `replication`, `actor_leases`, and `admission`
- **`symbolics/formal/replication.lisp` -> `symbolics/formal/replication.edn`**:
  - Preserves all **46** declarations (`38` proofs, `3` witnesses, `5` mutants) and PR #155's `:description` metadata.
  - Upgrades all `38` `(defproof ...)` to `(defproof-law ... :assumptions #(...) :premise-witness? +ax-true+)`.
- **`symbolics/formal/actor_leases.lisp` -> `symbolics/formal/actor_leases.edn`**:
  - Preserves all **23** declarations (`15` proofs, `3` witnesses, `5` mutants), PR #155's `:description` strings, and PR #155's connected 4-step `failover-trace` in `actor-crash-reboot-failover-reachable`.
  - Uses Spec 0019's native literal `:/` real division (zero `rdiv` workaround) and upgrades all `15` proofs to `(defproof-law ... :assumptions #(...) :premise-witness? +ax-true+)`.
- **`symbolics/formal/admission.lisp` (trusted controller dynamic AST translation)**:
  - Preserves all **3** declarations (`2` proofs: `rust-install-equivalence`, `rust-install-retry`; `1` mutant: `bad-term-only`), PR #155's `:description` strings, and `log-id`/`rust-accepts`/`contract-admits`.
  - Upgrades both proofs to `(defproof-law ... :assumptions #(...) :premise-witness? +ax-true+)`, verifies the pinned `install_snapshot` control-flow frame SHA-256 fail-closed (`axc:sha256-bytes` over `axc:utf8-encode`), and emits a validated Canonical v1 suite.
- **Total obligations preserved**: `38 + 15 + 2 = 55` proofs, `3 + 3 + 0 = 6` witnesses, `5 + 5 + 1 = 11` mutants -> **`formal-total == 72`** (zero change to `symbolics/formal/obligations.edn`).

### 3.2 `symbolics/formal/prove.lisp` & `symbolics/tests/actor_witness.py`
- `prove.lisp` loads `replication.edn` and `actor_leases.edn` strictly via `axr:read-strict-data`, evaluates controller-owned `admission.lisp` under `*read-eval* nil` and a clean readtable, validates every suite with `axsmt:validate-suite!`, executes pinned Z3 `4.13.3`, and renders `replication.md`, `admission.md`, and `actor_leases.md` via `axreview:proof-markdown` (zero `axl:eval-module-to-data`).
- `symbolics/tests/actor_witness.py` tests `actor-crash-reboot-failover-reachable` and all 8 restricted unreachable controls without reading any `.axl` file.

---

## 4. Flagship Actor Authority Completeness, C4 Architecture & Failure-Injection Contract (`REQ-AX22-004`)

### 4.1 Contract Structure (`symbolics/contracts/actor_authority_visual_fault.lisp` -> `.edn`)
Authored in `AXIOM.DSL.USER` using `visual-fault-gate`, combining:
1. **`*actor-authority-system*` (`defcompleteness`, `:strict? +ax-true+`)**:
   - **Initial state**: `"serving-primary"`
   - **States (`5`)**: `"serving-primary"`, `"dirty-holding"`, `"fenced-reboot-guard"`, `"joint-reconfig"`, `"quarantined"`
   - **Inputs (`7`)**: `"lease-read"`, `"propose-write"`, `"commit-slot"`, `"fence-failover"`, `"begin-joint"`, `"finalize-joint"`, `"corrupt-wal"`
   - **Outputs (`8`)**: `"read-ok"`, `"write-committed"`, `"slot-clean"`, `"fenced-ok"`, `"joint-started"`, `"joint-finalized"`, `"rejected"`, `"quarantined"`
   - **Rejections (`2`)**: `"rejected"`, `"quarantined"`
   - **Effects (`5`)**: `"wal-append"`, `"fsync-durable"`, `"clear-dirty"`, `"fence-persist"`, `"reply"`

   **Complete 5 × 7 = 35-Transition Deterministic Table**:

   | State | `lease-read` | `propose-write` | `commit-slot` | `fence-failover` | `begin-joint` | `finalize-joint` | `corrupt-wal` |
   | --- | --- | --- | --- | --- | --- | --- | --- |
   | `serving-primary` | `read-ok` -> `serving-primary` `["reply"]` | `write-committed` -> `dirty-holding` `["wal-append" "fsync-durable" "reply"]` | `rejected` -> `serving-primary` `[]` | `fenced-ok` -> `fenced-reboot-guard` `["fence-persist" "reply"]` | `joint-started` -> `joint-reconfig` `["fence-persist" "reply"]` | `rejected` -> `serving-primary` `[]` | `quarantined` -> `quarantined` `[]` |
   | `dirty-holding` | `rejected` -> `dirty-holding` `[]` | `rejected` -> `dirty-holding` `[]` | `slot-clean` -> `serving-primary` `["clear-dirty" "reply"]` | `fenced-ok` -> `fenced-reboot-guard` `["fence-persist" "reply"]` | `rejected` -> `dirty-holding` `[]` | `rejected` -> `dirty-holding` `[]` | `quarantined` -> `quarantined` `[]` |
   | `fenced-reboot-guard` | `rejected` -> `fenced-reboot-guard` `[]` | `rejected` -> `fenced-reboot-guard` `[]` | `slot-clean` -> `serving-primary` `["clear-dirty" "reply"]` | `fenced-ok` -> `fenced-reboot-guard` `["fence-persist" "reply"]` | `rejected` -> `fenced-reboot-guard` `[]` | `rejected` -> `fenced-reboot-guard` `[]` | `quarantined` -> `quarantined` `[]` |
   | `joint-reconfig` | `rejected` -> `joint-reconfig` `[]` | `rejected` -> `joint-reconfig` `[]` | `rejected` -> `joint-reconfig` `[]` | `fenced-ok` -> `fenced-reboot-guard` `["fence-persist" "reply"]` | `rejected` -> `joint-reconfig` `[]` | `joint-finalized` -> `serving-primary` `["fence-persist" "reply"]` | `quarantined` -> `quarantined` `[]` |
   | `quarantined` | `rejected` -> `quarantined` `[]` | `rejected` -> `quarantined` `[]` | `rejected` -> `quarantined` `[]` | `rejected` -> `quarantined` `[]` | `rejected` -> `quarantined` `[]` | `rejected` -> `quarantined` `[]` | `quarantined` -> `quarantined` `[]` |

   - **Model invariants (6)**: `rejected-preserves-state`, `quarantined-sinks-state`, `rejections-have-no-effects`, `write-persists-before-reply`, `fence-persists-before-grant`, `joint-reconfig-persists-before-reply`.
   - **Required & forbidden traces (6)**: 3 `must-run` lifecycles + 3 `must-not-run` safety forbids.
   - **Declared `:exclusions` (3)**: `actor-clock-skew` (`:timing`), `actor-multi-replica-interleavings` (`:concurrency`), `actor-bounded-fault-depth` (`:bounded-depth`).

2. **`*actor-authority-architecture*` (`defarchitecture`, `:model "behavior"`)**:

   | Component ID | Inputs | Verified Relative File | Symbol | Verified Lines | Obligations |
   | --- | --- | --- | --- | --- | --- |
   | `fast-read-view` | `#("lease-read")` | `src/cluster/actor/shard_actor.rs` | `ShardReadFastView::try_read` | `L614-L672` | `#("behavior" "faults")` |
   | `shard-consensus` | `#("propose-write" "commit-slot")` | `src/cluster/actor/consensus.rs` | `eval_command_on_key_state` | `L659-L710` | `#("behavior" "faults")` |
   | `lease-fencing` | `#("fence-failover")` | `src/cluster/actor/consensus.rs` | `compute_grantor_guard_until` | `L255-L257` | `#("behavior" "faults" "proofs")` |
   | `joint-reconfig` | `#("begin-joint" "finalize-joint")` | `src/cluster/actor/consensus.rs` | `ShardReconfigState::begin_joint` | `L418-L441` | `#("behavior" "faults" "proofs")` |
   | `actor-wal-store` | `#("corrupt-wal")` | `src/cluster/actor/persistence.rs` | `ActorWalStore::open` | `L685-L822` | `#("behavior" "faults")` |

3. **`*actor-authority-faults*` (`deffault-campaign`)**:
   `:require-component-coverage? +ax-true+`, `:required-fault-kinds #(:stale-state :wrong-reply :effect-leak :state-corruption :crash-recovery :partition)`, 6 scenarios (`4` `:detect-fault` + `2` `:tolerate-fault`) achieving `5/5` component coverage and `6/6` required fault-kind coverage:
   - `detect-dirty-read-skip-hold` (`:stale-state`, `fast-read-view`, `VoprBugMutation::SkipDirtySlotReadHold`)
   - `detect-unpersisted-fence-reply` (`:effect-leak`, `lease-fencing`, `VoprBugMutation::SkipRebootQuietGuard` / unpersisted fence promise)
   - `detect-direct-reconfig-no-joint` (`:wrong-reply`, `joint-reconfig`, `VoprBugMutation::SkipJointQuorumOnReconfig`)
   - `detect-wal-checksum-ignored` (`:state-corruption`, `actor-wal-store`, `VoprBugMutation::IgnoreWalChecksumCorruption`)
   - `tolerate-partition-fence-recovery` (`:partition`, `lease-fencing`)
   - `tolerate-crash-recovery-slot-commit` (`:crash-recovery`, `shard-consensus`)

4. **`*actor-authority-proofs*` (`defformal-suite`)**:
   - `defproof-law "actor-failover-and-joint-epoch-monotonic"` (`:assumptions` + `:premise-witness? +ax-true+`) + `defwitness "actor-epoch-handover-reachable"`.

### 4.2 Deterministic Real-Code Rust Probe (`symbolics/probes/actor_authority_visual.rs`)
- Registered in `symbolics/probe` alongside the existing 24 probe files + `conditional_key.rs` + `systems/check.lisp` (as `tests/nomos_actor_authority_visual.rs`, cleaned up on exit trap, zero production `src/` edits).
- Exercises real HomeKV actor code (`ShardReadFastView`, `eval_command_on_key_state`, `ActorWalStore`, `compute_grantor_guard_until`, `ShardReconfigState`, `VoprBugMutation`) and writes Spec 0018 digest-bound `$NOMOS_OUTPUT/visual-model.json` and `$NOMOS_OUTPUT/visual-faults.json`.

---

## 5. Offline C4 Visual Architecture Review, Gate Integration & Freshness Tests (`REQ-AX22-005`)

### 5.1 Pin-Isolated Cached `axiom` Binary in `symbolics/run`
- `symbolics/run` replaces `1ccacd2`'s per-invocation `$tmp/engine/.cache/cl-out/bin/axiom` (`prepare_cli`) with a persistent pin-isolated `ensure_axiom_bin` (`AXIOM_BIN_CACHE=${AXIOM_BIN_CACHE:-"$engine/.cache/cl-out/$pin"}`), atomically building once from `$tmp/engine/build.lisp` and reusing `$axiom` across `design_checks`, `actor_witness.py`, `symbolics/run design`, `symbolics/run test`, and `symbolics/run gate`.
- During `symbolics/run gate REF`:
  1. Run `formal/check`, `actor_witness.py`, `design_checks`, and `check.lisp test`.
  2. Extract `contract_digest` from `$checker/contracts/actor_authority_visual_fault.edn` (explicit `exit 3` capture under `set -euo pipefail`), compute `subject_digest` (`sha256:...`) over `$head_tree`, `$tmp/base/Cargo.lock`, `$visual_contract`, and `$checker/probes/actor_authority_visual.rs`, write `$out/visual-subject.json`, and export `AXIOM_VISUAL_CONTRACT_DIGEST` / `AXIOM_VISUAL_SUBJECT_DIGEST`.
  3. Run `bash "$checker/probe" "$out" "$sbcl"` (all 28 relation probes + `conditional_key.rs` + `actor_authority_visual.rs` + `systems/check.lisp capture` + `check.lisp`).
  4. Resolve `z3_bin=$(command -v z3)` and run:
     - `"$axiom" evaluate` on `$visual_contract` with `--blob subject/model/faults --z3 "$z3_bin" --require-z3-version 4.13.3 --format json > "$out/visual-decision.json"` (capturing `visual_rc`).
     - Unconditionally generate `$out/visual-review.html` and `$out/visual-review.md` via `"$axiom" review --format html|markdown --require-z3-version 4.13.3 || true`.
  5. Run `formal/gate.lisp` and `review "$checker" "$out"` (`review.{md,json}`).
  6. Fail closed (`exit "$visual_rc"`) if `visual_rc != 0`.

### 5.2 `.github/workflows/safety.yml` Summary & Artifacts
- Adds `Publish C4 architecture & failure-injection review summary` (`if: always()`) appending candidate/controller `visual-review.md` to `$GITHUB_STEP_SUMMARY` while preserving `fetch-depth: 0` (so `BASE_SHA=1ccacd2` can archive `e6f2a30c`) and `actions/upload-artifact` for `controller/target/axiom-*/` and `candidate/target/axiom-*/`.

### 5.3 34-Pair Freshness & Negative Controls in `symbolics/run test`
`symbolics/run test` runs `check.lisp test`, `design_checks`, and `symbolics/tests/verify_dsl_and_visual.sh`, which verifies:
1. Byte-for-byte re-emission freshness via `symbolics/emit` across all **34** `.lisp -> .edn` pairs (`27` `symbolics/models/dsl/*.lisp` excluding `contracts.lisp`, `1` `symbolics/systems/conditional-key.lisp`, `2` `symbolics/formal/{replication,actor_leases}.lisp`, `1` `symbolics/contracts/actor_authority_visual_fault.lisp`, and `3` `symbolics/dsl/axiom_migration_{defer,deny,allow}.lisp`).
2. All 3 negative controls against `actor_authority_visual_fault.edn`:
   - Surviving fault in `detect-dirty-read-skip-hold` -> `axiom evaluate` exits `2` (`:deny`, `:fault-survived`) and `axiom review --format html` exits `0` pinning C4 component `"fast-read-view"` and `src/cluster/actor/shard_actor.rs`.
   - Stale contract digest in `visual-model.json` -> `axiom evaluate` exits `3` (`:defer`, `:stale-contract`).
   - Passing `.lisp` source directly to `axiom evaluate` or `axiom review` -> exits `4` (`:invalid`, zero host Lisp execution).

---

## 6. Two-Stage `safety.yml` Cutover & Protected Boundaries (`REQ-AX22-006`)

Four unmodified probes on `main` (`1ccacd2`: `tunable_consistency.rs`, `actor_write_amp.rs`, `range_scan_index.rs`, `tiered_sst_kvs.rs`) and `design_scenarios.py` read archival `symbolics/axl/*.axl` directly from the candidate tree:
- **PR 1 (Spec 0022)**: Keep all 36 archival `symbolics/axl/*.axl` files untouched on disk so unmodified `BASE_SHA=1ccacd2` controller checks pass `100%`, while decoupling those 4 probes in PR 1 so they verify archival `.axl` triplets when present (failing closed on partial deletion or drift) and verify replacement native CL `.lisp`/`.edn` artifacts once archival `.axl` files are removed. All active runtime execution paths (`symbolics/models.lisp`, `symbolics/systems/`, `symbolics/formal/prove.lisp`, `symbolics/contracts/`, `symbolics/dsl/`) run 100% on native Common Lisp -> static Canonical v1 `.edn` with zero `.axl` VM evaluation.
- **PR 2 (Post-Merge Cleanup)**: After PR 1 merges to `main`, retire archival `symbolics/axl/*.axl` cleanly and strip the legacy `.axl` fallback branches from the 4 probes.

Protected invariants preserved with `0` diff bytes vs `1ccacd2` in PR 1:
- All `src/` files (including all **17** protected Rust modules).
- All **4** SHA-1-pinned `requirements.md` files (`specs/0001`, `0005`, `0006`, `0007`) and `specs/0021-reviewable-symbolics/`.
- `Cargo.toml` (`version = "1.0.0"`), `Cargo.lock` (`330` packages, `0` `parking_lot`).
- `benchmarks/results/*.json` (`14` top-level + `3` `spec-0020`), `docs/roadmap.md` (`6`× `— \`Verified\``).
- `SERIES_COUNT == 24`, `VoprBugMutation::ALL.len() == 6`, and `symbolics/formal/obligations.edn` (`formal-total == 72`: `55/6/11`).
