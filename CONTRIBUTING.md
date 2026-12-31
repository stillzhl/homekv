# Contributing to HomeKV

Thank you for contributing to HomeKV. Because HomeKV is a strongly consistent distributed database, changes follow a spec-first, Axiom-verified workflow designed to prevent silent semantic drift and keep the consensus boundary auditable.

## Prerequisites

- **Rust toolchain**: pinned in [`rust-toolchain.toml`](rust-toolchain.toml) (`1.100.0`, `minimal` profile; add `rustfmt` and `clippy` components for local checks).
- **Protobuf compiler**: `protoc` and headers (`sudo apt-get install protobuf-compiler libprotobuf-dev` on Ubuntu/Debian).
- **Formal & Axiom gate tools** (for `symbolics/run`): Bash, Git, `tar`, Python 3.10+, SBCL, `libsqlite3-0`, Z3 `4.13.3` on `PATH`, and a local clone of [`stillzhl/Axiom`](https://github.com/stillzhl/Axiom) (defaults to `../Axiom`; override with `AXIOM_DIR`). `symbolics/run` pins Axiom commit `46333045fa7366c12453a072dcbe54558d204d9c` regardless of your local checkout.

Keep `Cargo.lock` synchronized without adding unreviewed external crates; CI and verification checks run with `--locked`.

## Spec-First & Native Common Lisp Axiom Modeling Workflow

1. **Start in `specs/`** (see [`specs/README.md`](specs/README.md)):
   - Any new feature, protocol, consensus/lease change, state-machine change, or storage/persistence change starts with a numbered directory under `specs/` containing `requirements.md`, `design.md`, `tasks.md`, and `verification.md` with stable `REQ-*` IDs.
   - Typos, comments, and behavior-preserving refactors do not require a new numbered spec.
2. **Model in native Common Lisp (`axiom.dsl`) -> static Canonical v1 `.edn` before writing implementation code**:
   - Author declarative Common Lisp verification models under `symbolics/dsl/` (and emit static Canonical v1 `.edn` artifacts via `bash symbolics/emit`, never executing `.lisp` on untrusted PR edits; `.axl` is deprecated and legacy `symbolics/axl/` files are archival only) covering:
     - `:defer` bootstrap contract (open-world `:required-observations` non-vacuity, quarantined `:claim-asserted` events, and explicit task DAG);
     - `:deny` adversarial counterexample model (concrete bug traces falsifying safety invariants with recursive `axiom query` proof trees);
     - `:allow` target architecture contract (complete compliant trace facts and obligation/fault-matrix evidence).
   - Validate offline against the static `.edn` artifacts with `axiom validate`, `axiom evaluate`, `axiom query`, `axiom next`, and (for C4 architecture & failure-injection contracts) `axiom review --format html|markdown`.
3. **Independent cross-family frontier model review gate**:
   - Before transitioning from modeling to implementation code, the specification and native Common Lisp / static `.edn` models must be independently reviewed by a **distinct frontier model family from the author** (for example, `gemini-4-carbon-high` (`:carbon`) reviewing work authored by `gemini-4-neon-high` (`:neon`), or vice versa).
   - If working in a multi-agent `/swarm` session, spawn the reviewer pinned explicitly to a distinct-family frontier model; otherwise pause before writing implementation code and request a review turn on a distinct frontier model.
   - **Transparent reviewer disclosure**: Always record the exact authoring model and reviewer model honestly in the spec's `verification.md` and PR notes; never spoof or misrepresent which model performed the review.
4. **Implement & verify**:
   - Implement strictly along the approved task DAG, then verify with `axiom evaluate` / `axiom agent-gate`, `bash symbolics/run design`, `bash symbolics/run test`, `bash symbolics/run prove HEAD`, and `bash symbolics/run gate HEAD`.

## Protected Paths & Pinned Specifications

### 17 Protected Rust Modules

Changes to consensus, replication, routing, placement, data-model, or client-SDK boundaries require explicit design review and matching updates to `symbolics/models/` only when authorized by an accepted spec. Do **not** modify these 17 modules incidentally:

The **16 modules** tracked by [`symbolics/models/architecture.edn`](symbolics/models/architecture.edn):

1. `src/raft_data_plane.rs`
2. `src/raft_network.rs`
3. `src/raft_transport.rs`
4. `src/raft_storage.rs`
5. `src/raft.rs`
6. `src/placement.rs`
7. `src/placement_raft.rs`
8. `src/routing.rs`
9. `src/movement.rs`
10. `src/rebalance.rs`
11. `src/placement_node.rs`
12. `src/group_registry.rs`
13. `src/group_runtime.rs`
14. `src/group_transport.rs`
15. `src/data_model.rs` (strict leaf: `imports = #{}`)
16. `src/client.rs` (DST-pure outside `TcpClientTransport`)

Plus the **17th** protected admission module:

17. `src/movement_admission.rs`

### 4 Blob-Hash-Pinned `requirements.md` Files

[`symbolics/formal/obligations.edn`](symbolics/formal/obligations.edn) pins the exact Git blob hashes of these four files. Never edit them unless deliberately amending the spec and updating the formal obligations together:

| File | Pinned Git Blob SHA-1 |
| --- | --- |
| `specs/0001-homekv-v1/requirements.md` | `22f8d4163e3e022e68b1dbb36c376d842e5f7ab8` |
| `specs/0005-three-node-openraft/requirements.md` | `22839371d9f513a568609b70e82575c1a2a7211b` |
| `specs/0006-multi-raft-placement/requirements.md` | `a96df8cd3a1859ed4a8143982dc3b8c3cdad2492` |
| `specs/0007-persistence-hardening/requirements.md` | `89c83db0d74861bbd8ebbaf928b6c2a673297c56` |

## Cargo Feature Matrix & Local Verification

Match `.github/workflows/cluster-builds.yml` before opening a PR:

```bash
# Formatting and lint
cargo fmt --all -- --check
cargo clippy --locked --all-targets

# 1. Standalone single-node (zero openraft, zero tellus, zero gossip)
cargo test --locked --no-default-features --no-fail-fast

# 2. Actor-model distributed mode (tellus, zero openraft)
cargo test --locked --no-default-features --features cluster-actor --no-fail-fast

# 3. OpenRaft Multi-Raft + Placement mode (zero tellus)
cargo check --locked --no-default-features --features cluster-raft --all-targets

# 4. Combined default/all-features build
cargo check --locked --all-features --all-targets
```

To run the full Rust test suite in default configuration:

```bash
cargo test --locked --no-fail-fast
```

## Formal & Bounded Axiom Gate (`symbolics/`)

`symbolics/run` operates on committed Git objects and ignores uncommitted edits. Commit your changes on a feature branch before running `prove` or `gate`:

```bash
export AXIOM_DIR="$(cd ../Axiom && pwd)"

# Inspect contract coverage & C4 review index before collecting Rust observations
bash symbolics/run design

# Unit tests + design controls + 34/34 .lisp -> .edn freshness + C4 failure-injection negative controls
bash symbolics/run test

# Formal SMT suites (static .edn + trusted-controller admission.lisp, 55 defproof-law with premise witnesses on Z3 4.13.3) + actor_witness.py
bash symbolics/run prove HEAD

# Full merge gate (checker tests + formal proofs + Rust probes + conditional-key + C4 architecture & failure-injection gate + visual-review.{html,md} + review.{md,json})
bash symbolics/run gate HEAD
```

To re-emit a reviewed native Common Lisp model or contract into static Canonical v1 `.edn` during authoring (never run on untrusted PR candidate trees):

```bash
bash symbolics/emit --input symbolics/contracts/actor_authority_visual_fault.lisp \
  --format edn --output symbolics/contracts/actor_authority_visual_fault.edn
```

See [`symbolics/README.md`](symbolics/README.md) and [`symbolics/formal/README.md`](symbolics/formal/README.md) for prerequisites, replay commands, C4 visual architecture review & failure-injection outputs, and formal assumptions.

## Pull Request Checklist

- [ ] Linked to an Accepted spec (or noted as a small/non-semantic change per [`specs/README.md`](specs/README.md)) and lists satisfied `REQ-*` / task IDs.
- [ ] Pre-implementation native Common Lisp / static `.edn` models (`:defer`, `:deny`, `:allow`) validated offline with Axiom and reviewed under the independent cross-family frontier model review gate (exact author and reviewer models honestly disclosed).
- [ ] No unintended diffs in the 17 protected Rust modules or the 4 blob-hash-pinned `requirements.md` files.
- [ ] `Cargo.lock` stays clean and locked (`--locked`); no unapproved external crates added.
- [ ] `cargo fmt --all -- --check` and `cargo clippy --locked --all-targets` pass cleanly.
- [ ] Feature matrix checks (`--no-default-features`, `cluster-actor`, `cluster-raft`, `--all-features`) pass.
- [ ] `bash symbolics/run design`, `bash symbolics/run test`, `bash symbolics/run prove HEAD`, and `bash symbolics/run gate HEAD` pass when touching governed areas or specs (inspecting `review.md` and `visual-review.{html,md}` for C4 architecture diagrams and failure-injection diagnostics).
- [ ] Benchmark claims explicitly state consistency, durability, replication factor, hardware, and whether `authoritative_performance_result` is `true` or `false`.
