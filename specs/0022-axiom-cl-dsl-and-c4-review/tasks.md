# Spec 0022 — Tasks

- Status: Reconciled onto `main` (`1ccacd2`, PR #155 `specs/0021-reviewable-symbolics/`); pre-rebase T1 independently `APPROVED_WITH_MINOR_NOTES` by `homekv-carbon-reviewer` (`gemini-4-carbon-high`, `#71`) and pre-rebase T2–T4 audited `PASS` by `homekv-carbon-verifier` (`gemini-4-carbon-high`, `#79`); post-`1ccacd2` full dual-controller verification & PR CI pending
- Requirements: [`requirements.md`](requirements.md)
- Design: [`design.md`](design.md)
- Verification: [`verification.md`](verification.md)

Implementation follows the `T1 -> T2 -> T3 -> T4` task DAG declared in `symbolics/dsl/axiom_migration_{defer,deny,allow}.{lisp,edn}` (extended upon rebasing onto `1ccacd2` to cover all 27 relation models + `conditional-key` + PR #155 formal/review integration):

```text
T1 (Spec Docs + Native CL Pre-Impl Models + Independent Cross-Family Review Gate)
  └──> T2-pin-loader-models-and-formal (27 models + conditional-key + 3 formal suites)
         └──> T3-actor-visual-fault-contract-and-probe (C4 visual architecture & failure injection)
                └──> T4-gate-wiring-tests-and-docs (symbolics/run, safety.yml, 34-pair freshness, docs)
```

## T1 — Spec Docs, Native CL Pre-Implementation Models & Independent Review Gate

- [x] Author Spec requirements, design, tasks, and verification docs covering protected boundaries, verified Rust `:code` pointers, two-stage `safety.yml` base-controller compatibility, and `T1 -> T2 -> T3 -> T4` DAG (renumbered to `specs/0022-axiom-cl-dsl-and-c4-review/` upon rebasing onto PR #155 `specs/0021-reviewable-symbolics/`).
- [x] Author and machine-validate native Common Lisp pre-implementation verification models (`symbolics/dsl/axiom_migration_{defer,deny,allow}.{lisp,edn}`) emitted via `Axiom/scripts/axiom-dsl-emit`:
  - Verbatim byte-for-byte shared `defhomekv-spec0021-harness` helper across all 3 `.lisp` files (`sha256:c165244cc8e96721ac2f8272630c4745a2dff04a16b429d990c7619d3b92a97d`).
  - 5 `:required-observations` domains, allow-listed `#(:known-frontier-model ?model ?family)` cross-family provenance (`:neon` author vs `:carbon` reviewer), zero wildcards on reason keywords, quarantined `:claim-asserted`, task DAG `T2 -> T3 -> T4`.
  - 100% Stage-2 defect + missing-coverage Horn rules (`111/111`) verified firing via `axiom query`.
  - 100% Stage-3 exhaustive single-fact-drop + per-argument mutation resistance + targeted red-team attacks blocked.
- [x] **Independent Cross-Family Frontier Model Review Gate (`gemini-4-carbon-high`, `:carbon`)**: Cleared (`APPROVED_WITH_MINOR_NOTES`, `0 P0`, `0 P1`, `4 P2` implementation guardrails, `386/386` red-team probes blocked, `72/72` live `defproof-law` + flagship prototype verified by `homekv-carbon-reviewer`, board post `#71`).

## Implementation DAG (`T2 -> T3 -> T4`, Reconciled onto `main` `1ccacd2`)

### 1. `T2-pin-loader-models-and-formal` (`depends-on: []` in implementation DAG; gated on T1 review approval)
- [x] **Requirements**: `REQ-AX22-001`, `REQ-AX22-002`, `REQ-AX22-003`, `REQ-AX22-006`
- **Scope**: `symbolics/engine.lisp`, `symbolics/emit`, `symbolics/models.lisp`, `symbolics/models/`, `symbolics/systems/`, `symbolics/formal/`, `symbolics/tests/{actor_witness.py,conditional_key.py}`
- **Checklist**:
  - [x] Bump Axiom pin to merged post-PR #66 `stillzhl/Axiom/main` SHA `46333045fa7366c12453a072dcbe54558d204d9c` in `symbolics/run`, `.github/workflows/safety.yml` (keeping `fetch-depth: 0`), `CONTRIBUTING.md`, and `symbolics/README.md`.
  - [x] Update `symbolics/engine.lisp` to load all 40 Axiom modules matching `Axiom/build.lisp:46-85` and initialize `AXIOM.HARNESS::*SYSTEM-TEMPLATE*`; add `symbolics/emit` authoring wrapper exporting `HOMEKV_ROOT` (never executed on untrusted PR edits).
  - [x] Migrate all **27** `symbolics/models/*.axl` + `models/contracts.axl` -> `symbolics/models/dsl/contracts.lisp` + 27 `symbolics/models/dsl/*.lisp` -> 27 static Canonical v1 `symbolics/models/*.edn` (preserving exact `axv:ax-equal` + `axc:digest` parity and model-vector digest `sha256:9117096de4a6b0677dbd0f7f90d750631002c538b081f5349196cf82068a30bc`); remove `.axl` VM evaluation from `symbolics/models.lisp` (28/28 pure static `.edn`).
  - [x] Migrate `symbolics/systems/conditional-key.axl` -> `conditional-key.lisp` -> static Canonical v1 `conditional-key.edn`, updating `systems/evaluate.lisp` and `tests/conditional_key.py` to evaluate static `.edn` with identical `decision/id`.
  - [x] Migrate all **3** `symbolics/formal/*.axl` -> `symbolics/formal/{replication,actor_leases,admission}.lisp`, preserving PR #155's `:description` strings, connected `failover-trace`, `log-id`/`rust-accepts`/`contract-admits`, and `axreview:proof-markdown` output (`{replication,admission,actor_leases}.md`), upgrading all 55 proofs to `defproof-law` (`:assumptions` + `:premise-witness? +ax-true+`), using native `:/` in `actor_leases`, preserving exact `formal-total == 72` (`55/6/11`) in `obligations.edn`, emitting static `{replication,actor_leases}.edn`, wiring trusted-controller `admission.lisp` into `prove.lisp` (zero `.axl` VM eval), and decoupling `tests/actor_witness.py` from `.axl`.

### 2. `T3-actor-visual-fault-contract-and-probe` (`depends-on: ["T2-pin-loader-models-and-formal"]`)
- [x] **Requirements**: `REQ-AX22-004`, `REQ-AX22-006`
- **Scope**: `symbolics/contracts/`, `symbolics/probes/actor_authority_visual.rs`, `symbolics/probe`
- **Checklist**:
  - [x] Author `symbolics/contracts/actor_authority_visual_fault.lisp` -> emit static Canonical v1 `symbolics/contracts/actor_authority_visual_fault.edn` via `symbolics/emit`, using `visual-fault-gate`:
    - `defcompleteness` (`5` states × `7` inputs = `35` transitions, `8` outputs, `2` rejections, `5` effects, `6` model invariants, `6` `must-run`/`must-not-run` requirements, `3` `:exclusions`).
    - `defarchitecture` + `5` `defcomponent` with verified relative `:code` pointers (`shard_actor.rs:L614-L672`, `consensus.rs:L659-L710`, `consensus.rs:L255-L257`, `consensus.rs:L418-L441`, `persistence.rs:L685-L822`).
    - `deffault-campaign` (`6` scenarios: `4` `:detect-fault` + `2` `:tolerate-fault`, `5/5` component coverage, `6/6` required fault kinds).
    - `defproof-law` SMT suite (`:assumptions` + `:premise-witness? +ax-true+`) evaluated on pinned Z3 `4.13.3`.
  - [x] Author deterministic Rust probe `symbolics/probes/actor_authority_visual.rs` (wired into `symbolics/probe` alongside `conditional_key.rs` and `systems/check.lisp`) executing real HomeKV actor code and emitting Spec 0018 digest-bound `visual-model.json` and `visual-faults.json`.

### 3. `T4-gate-wiring-tests-and-docs` (`depends-on: ["T3-actor-visual-fault-contract-and-probe"]`)
- [x] **Requirements**: `REQ-AX22-005`, `REQ-AX22-006`, `REQ-AX22-007`
- **Scope**: `symbolics/run`, `.github/workflows/safety.yml`, `symbolics/probe`, `symbolics/drive.lisp`, `symbolics/tests/verify_dsl_and_visual.sh`, `README.md`, `CONTRIBUTING.md`, `symbolics/README.md`, `symbolics/formal/README.md`, `symbolics/models/README.md`, `specs/0022-axiom-cl-dsl-and-c4-review/`
- **Checklist**:
  - [x] Reconcile `symbolics/run` (`design` evaluating `conditional-key.edn`, pin-isolated cached `ensure_axiom_bin`, `test` running `verify_dsl_and_visual.sh`, `prove` running `formal/check` + `actor_witness.py`, `gate` running formal + design + probes + `actor_authority_visual_fault.edn` evaluation + unconditional `axiom review --format html|markdown --require-z3-version 4.13.3 || true` + `formal/gate.lisp` + `review.py` + fail-closed `visual_rc`).
  - [x] Update `.github/workflows/safety.yml` (`ref: 46333045...`, keeping `fetch-depth: 0` for `BASE_SHA=1ccacd2` -> `e6f2a30c`, adding `Publish C4 architecture & failure-injection review summary` step).
  - [x] Sync `symbolics/drive.lisp` (`85` `recipe-files`, zero `.axl` entries) and `symbolics/probe` (`actor_authority_visual.rs` alongside `conditional_key.rs` + `systems/check.lisp`).
  - [x] Expand `symbolics/tests/verify_dsl_and_visual.sh` to verify byte-for-byte freshness via `symbolics/emit` across all **34** `.lisp -> .edn` pairs plus the 3 fail-closed negative controls.
  - [x] Reconcile `README.md` (adding Spec `0021` & Spec `0022`, preserving all 7 probe-checked substrings), `CONTRIBUTING.md`, `symbolics/README.md`, `symbolics/formal/README.md`, `symbolics/models/README.md`, and `specs/0022-axiom-cl-dsl-and-c4-review/` with C4 Visual Architecture Review & Failure Injection framing; keep archival `symbolics/axl/` intact for PR 1 `BASE_SHA=1ccacd2` compatibility with the 4 legacy probes decoupled.
  - [x] Run post-`1ccacd2` end-to-end dual-controller verification (`symbolics/run design`, `symbolics/run test`, `symbolics/run prove`, candidate controller `gate`, unmodified `BASE_SHA=1ccacd2` controller `gate`, and GitHub Actions PR #156 6/6 CI) and record results in `verification.md`.

## Follow-Up PR 2 (Post-Merge Archival `.axl` Retirement)
- [x] Delete all 36 archival `symbolics/axl/*.axl` files, migrate `symbolics/tests/design_scenarios.py` to native CL / static Canonical v1 `.edn` scenarios under `symbolics/dsl/` (enforcing zero legacy `.axl` files), strip the legacy `.axl` fallback branches and unused helpers from the 4 probes, and finalize docs/spec notes.
