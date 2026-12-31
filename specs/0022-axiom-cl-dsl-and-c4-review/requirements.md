# Spec 0022 — Requirements

- Status: Reconciled on `main` (`1ccacd2`, PR #155 `specs/0021-reviewable-symbolics/`); pre-rebase T1 independently approved by `gemini-4-carbon-high` (`#71`) and pre-rebase T2–T4 audited `PASS` by `gemini-4-carbon-high` (`#79`); post-`1ccacd2` end-to-end dual-controller verification & PR CI pending
- Scope: Migrate HomeKV (`stillzhl/homekv`) from deprecated `.axl` runtime harnesses to native Common Lisp (`axiom.dsl` -> static Canonical v1 `.edn`) on top of PR #155 (`1ccacd2`, Spec `0021`) and adopt Axiom Specs `0018`–`0021` (digest-bound evidence receipts, Common Lisp DSL + `:blob-bindings`, `defcompleteness` + `defproof-law` premise witnesses + `:exclusions` + bounded-observation labeling, C4 Visual Architecture Review & Failure Injection + offline `axiom review --format html|markdown`), while preserving 100% of HomeKV's protected boundaries, Spec `0021` reviewability (`review.py`, `inventory.lisp`, `conditional-key`, `actor_witness.py`, `design_scenarios.py`, `axreview:proof-markdown`), and two-stage `safety.yml` base-controller compatibility.
- Companion Docs: [`design.md`](design.md), [`tasks.md`](tasks.md), [`verification.md`](verification.md)
- Axiom Pre-Implementation Meta-Harness (Native CL -> Static EDN):
  - `symbolics/dsl/axiom_migration_{defer,deny,allow}.lisp`
  - `symbolics/dsl/axiom_migration_{defer,deny,allow}.edn`
  - *(Historical provenance note: T1 pre-implementation models were authored and independently approved by `gemini-4-carbon-high` `#71` prior to PR #155 merging `specs/0021-reviewable-symbolics/` on `main`; the checked-in T1 harness retains its approved `defhomekv-spec0021-harness` symbol names verbatim for digest integrity while this specification is numbered `0022` upon rebasing onto `1ccacd2`.)*

## Overview

HomeKV's executable architecture under `symbolics/` on `main` (`1ccacd2`, PR #155 / Spec `0021`) pins Axiom commit `e6f2a30c0785468534bdf13122a38567902f50f2` and evaluates **31** active `.axl` modules at gate time inside Axiom's bounded AXL VM (`axl:eval-module-to-data`):
- **27** relation models under `symbolics/models/*.axl` (sharing `symbolics/models/contracts.axl`, alongside static `symbolics/models/architecture.edn` = `28` total relations, `198` invariants, `341` required rows);
- **1** finite-system contract (`symbolics/systems/conditional-key.axl`);
- **3** formal SMT suites under `symbolics/formal/{replication,actor_leases,admission}.axl` (`72` obligations: `55` proofs, `6` witnesses, `11` mutants);
- alongside `36` archival design-first `.axl` triplets under `symbolics/axl/`.

Upstream `stillzhl/Axiom` has shipped four major capabilities (Specs `0018`–`0021`, merged through PR #66 at commit `46333045fa7366c12453a072dcbe54558d204d9c`):
1. **Spec 0018 (Evidence Binding)**: Digest-bound `[contractDigest, subjectDigest, ...]` receipts for `:finite-system :binding :bound` and `:fault-injection`, closing receipt replay and stale-contract holes.
2. **Spec 0019 (Native Common Lisp Project DSL & `.axl` Deprecation)**: Authoring-time `axiom.dsl` (`scripts/axiom-dsl-emit`) compiling reviewed Common Lisp directly into static Canonical v1 `.edn` with `:blob-bindings` (`:subject-json`, `:json-row`, `:json-tuple-rows`), literal `:/` EDN keyword support, and zero runtime host Lisp or `.axl` VM evaluation during offline verification.
3. **Spec 0020 (Define Completeness, Premise Witnesses & Bounded Observation Labeling)**: `defcompleteness` total deterministic state tables with declared `:rejections`, 5-tuple `:effects`, model invariants, and explicit `:exclusions`; `defproof-law` with `:assumptions` and `:premise-witness? true` proving non-vacuous SMT premises; and clear Markdown separation between formal proofs and bounded observations.
4. **Spec 0021 (C4 Visual Architecture Review & Declarative Failure Injection)**: First-class C4 `defarchitecture` + `defcomponent` with verified relative `:code` pointers, declarative `deffault-campaign` + `deffault-scenario` (`:detect-fault` with post-fault trailing-step checks and `:tolerate-fault` recovery checks, `:require-component-coverage? true`, `:required-fault-kinds`), `visual-fault-gate`, and offline `axiom review --format html|markdown` generating self-contained C4 visual architecture diagrams and failure-injection diagnostics even on `:deny` or `:defer`.

Spec `0022` migrates HomeKV's entire active runtime verification harness (all 27 relation models, `conditional-key`, and all 3 formal suites) to native Common Lisp -> static Canonical v1 `.edn` while preserving 100% of PR #155's reviewable-symbolics features (`review.py`, `inventory.lisp`, `architecture.json`, `design_scenarios.py`, `actor_witness.py`, `conditional_key.py`, and `axreview:proof-markdown`), upgrades all 55 Z3 formal proofs to non-vacuous `defproof-law`, introduces HomeKV's flagship `visual-fault-gate` C4 Visual Architecture Review & Failure Injection contract grounded in real `cluster-actor` Rust code, integrates offline HTML/Markdown C4 architecture review and failure-injection reporting into `symbolics/run gate` and `.github/workflows/safety.yml`, and enforces a zero-regression two-PR cutover for archival `symbolics/axl/` files so `BASE_SHA=1ccacd2` controller gates stay 100% green.

## Normative Requirements

### `REQ-AX22-001` — Axiom Pin Upgrade, 40-Module Engine Loader & Authoring Wrapper (`symbolics/emit`)
- Bump the pinned Axiom commit from `e6f2a30c0785468534bdf13122a38567902f50f2` to the merged post-PR #66 `stillzhl/Axiom` `main` commit SHA `46333045fa7366c12453a072dcbe54558d204d9c` consistently across:
  - `symbolics/run` (`pin=...`)
  - `.github/workflows/safety.yml` (`ref: ...`, preserving `fetch-depth: 0` so `BASE_SHA=1ccacd2` controller can still `git archive` ancestor commit `e6f2a30c0785468534bdf13122a38567902f50f2`)
  - `CONTRIBUTING.md`
  - `symbolics/README.md`
- Update `symbolics/engine.lisp` to compile and load all **40** Axiom Common Lisp modules in the exact dependency order of `Axiom/build.lisp` (`src/packages.lisp` through `src/cli.lisp`), including `src/system.lisp`, `src/histories.lisp`, `src/refinement.lisp`, `src/architecture.lisp`, `src/faults.lisp`, `src/review.lisp`, and `src/dsl.lisp`, and initializing `AXIOM.HARNESS::*SYSTEM-TEMPLATE*` alongside `AXIOM.AXL::*EMBEDDED-PRELUDE-AXL*` and `AXIOM.ADAPTERS.RUNNER::*EMBEDDED-RUN-REGISTRY-EDN*`.
- Update `symbolics/drive.lisp` (`recipe-files`) so its tracked inventory matches the exact Spec `0022` `symbolics/` layout (zero `.axl` references; all 28 static `models/*.edn`, `models/dsl/contracts.lisp`, `systems/conditional-key.edn`, `systems/{evaluate,check}.lisp`, `formal/{replication,actor_leases}.edn`, `formal/admission.lisp`, `contracts/actor_authority_visual_fault.edn`, `probes/{conditional_key,actor_authority_visual}.rs`, `inventory.lisp`, `review.py`, `architecture.json`, `emit`).
- Add `symbolics/emit`, a thin authoring-time Bash wrapper around `"$AXIOM_DIR/scripts/axiom-dsl-emit"` using the pinned Axiom commit archive, exporting `HOMEKV_ROOT` strictly for reviewed contract authoring (never invoked on untrusted PR edits).

### `REQ-AX22-002` — Pure Static Canonical v1 `.edn` Relation Models & `conditional-key` System Contract (Spec 0019)
- Migrate all **27** runtime `.axl` relation models under `symbolics/models/` (plus shared `symbolics/models/contracts.axl`) to native Common Lisp sources under `symbolics/models/dsl/` (`contracts.lisp` + 27 `<name>.lisp`) emitted via `symbolics/emit` to static Canonical v1 `symbolics/models/*.edn`:
  - `structure`, `requests`, `snapshot`, `snapshot_lifecycle`, `wal`, `corruption`, `recovery_ops`, `data_model`, `shard_engine`, `replicated_data`, `deterministic_ttl`, `idempotency_and_metrics`, `protocol_v2_wire`, `protocol_v2_ingress`, `client_sdk`, `client_e2e`, `actor_cluster`, `vopr_simulation`, `release_readiness`, `cluster_v1_consensus`, `transport_security`, `gateway_and_admin_ops`, `v1_release_certification`, `tunable_consistency`, `actor_write_amp`, `range_scan_index`, `tiered_sst_kvs` (alongside untouched static `architecture.edn` = **28/28** static `.edn` models).
- Verify **exact canonical data & digest parity** (`axv:ax-equal` and `axc:digest` equality) between all 27 newly emitted `symbolics/models/<name>.edn` files and `1ccacd2`'s `contracts.axl + symbolics/models/<name>.axl` output (preserving the exact model-vector digest `sha256:9117096de4a6b0677dbd0f7f90d750631002c538b081f5349196cf82068a30bc`, `198` invariants, `341` required rows) before deleting `symbolics/models/contracts.axl` and the 27 `symbolics/models/*.axl` files.
- Remove the `.axl` evaluation branch (`axl:eval-module-to-data`) from `symbolics/models.lisp` so all **28** active relation models load exclusively as static bounded EDN via `axr:read-strict-data`.
- Migrate `symbolics/systems/conditional-key.axl` -> `symbolics/systems/conditional-key.lisp` -> static Canonical v1 `symbolics/systems/conditional-key.edn`, updating `symbolics/systems/evaluate.lisp`, `symbolics/tests/conditional_key.py`, and `symbolics/run design` to evaluate `conditional-key.edn` strictly as static data with identical `decision/id` across CLI and Lisp runners before deleting `conditional-key.axl`.

### `REQ-AX22-003` — Native CL Formal SMT Suites & `defproof-law` Premise Witnesses (Spec 0019 & Spec 0020)
- Migrate all **3** formal SMT suites from `.axl` to native Common Lisp (`AXIOM.DSL.USER`), preserving 100% of PR #155's `:description` strings, connected `failover-trace` in `actor-crash-reboot-failover-reachable`, `log-id`/`rust-accepts`/`contract-admits` in `admission`, and `axreview:proof-markdown` output (`{replication,admission,actor_leases}.md`):
  - `symbolics/formal/replication.axl` -> `symbolics/formal/replication.lisp` -> static Canonical v1 `symbolics/formal/replication.edn`
  - `symbolics/formal/actor_leases.axl` -> `symbolics/formal/actor_leases.lisp` -> static Canonical v1 `symbolics/formal/actor_leases.edn`
  - `symbolics/formal/admission.axl` -> trusted-controller `symbolics/formal/admission.lisp`
- Upgrade all **55** `(defproof ...)` declarations across the three suites to `(defproof-law ... :assumptions #(...) :premise-witness? +ax-true+)` so pinned Z3 `4.13.3` proves both theorem validity (`unsat` on negated conclusion) and non-vacuous premise satisfiability (`sat` premise witness) for every proof law.
- Preserve `symbolics/formal/obligations.edn` **exact counts and obligation IDs**: `formal-total == 72` (`55` proofs, `6` witnesses, `11` mutants) and the 4 pinned `requirements.md` Git blob SHA-1 hashes.
- Use Spec 0019's native literal `:/` keyword support in `actor_leases.lisp` (no `rdiv` workaround).
- Update `symbolics/formal/prove.lisp` to load `replication.edn` and `actor_leases.edn` strictly via `axr:read-strict-data`, translate per-candidate `syn`-extracted `admission.ast` JSON strictly via trusted-controller `admission.lisp` under `$checker = HEAD:symbolics` (`*read-eval* nil`, never executing candidate Lisp, validating frame SHA-256 fail-closed and running `axsmt:validate-suite!`), and render `{replication,admission,actor_leases}.md` via `axreview:proof-markdown`.
- Update `symbolics/tests/actor_witness.py` so it no longer reads `actor_leases.axl` (testing the connected failover witness and all 8 unreachable restrictions cleanly against native CL / `.edn`) and delete `symbolics/formal/{replication,actor_leases,admission}.axl`.

### `REQ-AX22-004` — Flagship Actor Authority Completeness, C4 Architecture & Declarative Failure-Injection Contract (Specs 0018, 0020, 0021)
- Author HomeKV's flagship Spec `0018`–`0021` contract at `symbolics/contracts/actor_authority_visual_fault.lisp` and emit static Canonical v1 `symbolics/contracts/actor_authority_visual_fault.edn` via `visual-fault-gate`:
  - **`defcompleteness` (`:strict? +ax-true+`)**: `5` states × `7` inputs = `35` deterministic transitions, `8` outputs, `2` rejections (`"rejected"`, `"quarantined"`), `5` effects (`"wal-append"`, `"fsync-durable"`, `"clear-dirty"`, `"fence-persist"`, `"reply"`), `6` model invariants, `6` `must-run`/`must-not-run` requirements, and `3` explicit `:exclusions` (`:timing`, `:concurrency`, `:bounded-depth`).
  - **C4 `defarchitecture` (`:model "behavior"`)** with **5 `defcomponent`** declarations partitioning all 7 inputs unambiguously and pointing to verified relative Rust `:code` locations:
    1. `"fast-read-view"` -> `#("lease-read")` -> `src/cluster/actor/shard_actor.rs` :: `ShardReadFastView::try_read` (`L614-L672`)
    2. `"shard-consensus"` -> `#("propose-write" "commit-slot")` -> `src/cluster/actor/consensus.rs` :: `eval_command_on_key_state` (`L659-L710`)
    3. `"lease-fencing"` -> `#("fence-failover")` -> `src/cluster/actor/consensus.rs` :: `compute_grantor_guard_until` (`L255-L257`)
    4. `"joint-reconfig"` -> `#("begin-joint" "finalize-joint")` -> `src/cluster/actor/consensus.rs` :: `ShardReconfigState::begin_joint` (`L418-L441`)
    5. `"actor-wal-store"` -> `#("corrupt-wal")` -> `src/cluster/actor/persistence.rs` :: `ActorWalStore::open` (`L685-L822`)
  - **`deffault-campaign`** (`:require-component-coverage? +ax-true+`, `:required-fault-kinds #(:stale-state :wrong-reply :effect-leak :state-corruption :crash-recovery :partition)`) with **6 scenarios** achieving 100% component coverage (`5/5`) and 100% required fault-kind coverage (`6/6`).
  - **Embedded `defproof-law` SMT suite** (`:assumptions` + `:premise-witness? +ax-true+`) proving epoch monotonicity across failover fencing and joint reconfiguration, evaluated live on pinned Z3 `4.13.3`.
- Implement deterministic Rust probe `symbolics/probes/actor_authority_visual.rs` (wired into `symbolics/probe` alongside `conditional_key.rs` and `systems/check.lisp`) executing real HomeKV actor code (`ShardReplicaActor`, `ShardReconfigState`, `ShardReadFastView`, `ActorWalStore`, `VoprBugMutation`) and emitting Spec 0018 digest-bound JSON receipts (`visual-model.json` and `visual-faults.json`) bound to controller `visual-subject.json`.

### `REQ-AX22-005` — Offline C4 Visual Architecture Review, CI Integration & 34-Pair Freshness/Negative Tests
- Wire pin-isolated persistent cached standalone `axiom` binary (`ensure_axiom_bin`, `AXIOM_BIN_CACHE=${AXIOM_BIN_CACHE:-"$engine/.cache/cl-out/$pin"}`) into `symbolics/run`, shared across `design_checks`, `actor_witness.py`, `symbolics/run design`, `symbolics/run test`, and `symbolics/run gate`.
- In `symbolics/run gate`:
  - Run formal check + `actor_witness.py`, `design_checks`, and `check.lisp test`.
  - Extract `contract/digest` from `$checker/contracts/actor_authority_visual_fault.edn` (explicit `exit 3` capture under `set -euo pipefail`), compute `visual-subject.json`, and export `AXIOM_VISUAL_CONTRACT_DIGEST` / `AXIOM_VISUAL_SUBJECT_DIGEST` before invoking `symbolics/probe`.
  - Evaluate `actor_authority_visual_fault.edn` with `--blob subject=... --blob model=... --blob faults=... --z3 "$z3_bin" --require-z3-version 4.13.3 --format json` -> `$out/visual-decision.json`.
  - Unconditionally emit `$out/visual-review.html` and `$out/visual-review.md` via `axiom review --format html|markdown --require-z3-version 4.13.3 || true` **even on `:deny` (exit `2`) or `:defer` (exit `3`)**, run `formal/gate.lisp` and `review "$checker" "$out"`, and fail closed if `visual_rc != 0`.
- Update `.github/workflows/safety.yml` to append candidate/controller `$out/visual-review.md` (when present) to `$GITHUB_STEP_SUMMARY` in an `if: always()` step (`Publish C4 architecture & failure-injection review summary`) while retaining `fetch-depth: 0` and `actions/upload-artifact` of `target/axiom-*/`.
- Extend `symbolics/run test` (`symbolics/tests/verify_dsl_and_visual.sh`) to verify:
  - `.lisp -> .edn` byte-for-byte re-emission freshness via `symbolics/emit` across all **34** emitted artifacts (`27` `symbolics/models/dsl/*.lisp`, `1` `symbolics/systems/conditional-key.lisp`, `2` `symbolics/formal/{replication,actor_leases}.lisp`, `1` `symbolics/contracts/actor_authority_visual_fault.lisp`, `3` `symbolics/dsl/axiom_migration_{defer,deny,allow}.lisp`).
  - All 3 negative controls on `actor_authority_visual_fault.edn`: surviving fault (`:deny :fault-survived`, exit `2` + HTML pinning `fast-read-view` & `src/cluster/actor/shard_actor.rs`), stale contract receipt (`:defer :stale-contract`, exit `3`), and non-execution of `.lisp` sources in offline `axiom evaluate`/`axiom review` (exit `4`).

### `REQ-AX22-006` — Two-Stage `safety.yml` Base-Controller Compatibility & Protected Boundaries
- **Zero edits (`0` diff bytes vs `1ccacd2`)** to:
  - All **17 protected Rust modules** (`16` in `symbolics/models/architecture.edn` + `src/movement_admission.rs`) and all of `src/`.
  - All **4 SHA-1-pinned `requirements.md` files** (`specs/0001-homekv-v1`, `specs/0005-three-node-openraft`, `specs/0006-multi-raft-placement`, `specs/0007-persistence-hardening`).
  - `specs/0021-reviewable-symbolics/`.
  - `Cargo.toml` and `Cargo.lock` (`version = "1.0.0"`, `330` packages, `0` `parking_lot`).
  - All `14` top-level `benchmarks/results/*.json` and `3` `benchmarks/results/spec-0020/*.json` files.
  - `docs/roadmap.md` (`6`× `— \`Verified\``).
  - `symbolics/axl/` (all `36` archival `.axl` files) and `symbolics/formal/obligations.edn` (`formal-total == 72`: `55` proofs, `6` witnesses, `11` mutants).
- Preserve `DataPlaneV2MetricsSnapshot::SERIES_COUNT == 24`, `ActorClusterMetricsSnapshot::SERIES_COUNT == 24`, and `VoprBugMutation::ALL.len() == 6`.
- **Two-PR archival `.axl` retirement**:
  - **PR 1 (Spec 0022)**: Keep archival `symbolics/axl/` intact so unmodified `BASE_SHA=1ccacd2` controller probes (`tunable_consistency`, `actor_write_amp`, `range_scan_index`, `tiered_sst_kvs`) and `design_scenarios.py` pass `100%`, while decoupling those 4 probes in PR 1 so they verify archival `.axl` triplets when present (fail-closed on partial deletion) and verify replacement `.lisp`/`.edn` artifacts once archival `.axl` files are removed.
  - **PR 2 (Follow-up after PR 1 merges to `main`)**: Retire archival `symbolics/axl/*.axl` cleanly once `main`'s controller is decoupled.

### `REQ-AX22-007` — Contributor Documentation & Independent Cross-Family Frontier Model Review Gate
- Update `README.md`, `CONTRIBUTING.md`, `symbolics/README.md`, `symbolics/formal/README.md`, and `symbolics/models/README.md` to document:
  - Spec `0021` (Reviewable HomeKV Symbolics, PR #155) and Spec `0022` (Native Common Lisp Axiom DSL, C4 Visual Architecture Review & Failure Injection).
  - Native Common Lisp (`axiom.dsl` -> static Canonical v1 `.edn`) modeling via `symbolics/emit` and deprecation of `.axl`.
  - The independent cross-family frontier model review gate (`gemini-4-carbon-high` `:carbon` reviewing `gemini-4-neon-high` `:neon` work, replacing legacy Claude Opus 5.5 references) with honest reviewer-model disclosure.
  - Offline C4 Visual Architecture Review & Failure Injection (`visual-review.{html,md}`) alongside `review.{md,json}`, and explicit separation of formal proofs vs bounded observations.
- Preserve every `README.md` substring asserted by unmodified `BASE_SHA` controller probes and `v100_release_certification` (`"1.0.0"`, `"docs/v1-benchmark-report.md"`, `"/v1/"`, `"Spec 0017"`, `"60/60"`, `"homekv.v1"`, `"fast-release"`).

## Non-Goals & Honest Disclosures

- Modifying any production Rust code under `src/` or adding external Cargo crates is out of scope (`Cargo.lock == 330`).
- Deleting archival `symbolics/axl/` triplets in PR 1 is explicitly out of scope due to `safety.yml`'s `BASE_SHA=1ccacd2` controller compatibility; archival retirement is sequenced cleanly into PR 2.
- Expanding `symbolics/formal/obligations.edn` beyond `formal-total == 72` is out of scope because existing base-controller probes assert exact `formal_total == 72`; Spec `0022`'s new `defproof-law` suite lives inside `symbolics/contracts/actor_authority_visual_fault.{lisp,edn}` and is evaluated via `axiom evaluate` / `axiom review`.
- Passing `defcompleteness`, `:fault-injection`, and bounded Rust probes establishes conformance over declared finite transition tables and bounded scenarios; it does not constitute universal formal proof over arbitrary interleavings, network timing distributions, or hardware faults (which are explicitly recorded in `:exclusions`).
