# Contributing to HomeKV

Thank you for contributing to HomeKV. Because HomeKV is a strongly consistent distributed database, changes follow a spec-first, Axiom-verified workflow designed to prevent silent semantic drift and keep the consensus boundary auditable.

## Prerequisites

- **Rust toolchain**: pinned in [`rust-toolchain.toml`](rust-toolchain.toml) (`1.100.0`, `minimal` profile; add `rustfmt` and `clippy` components for local checks).
- **Protobuf compiler**: `protoc` and headers (`sudo apt-get install protobuf-compiler libprotobuf-dev` on Ubuntu/Debian).
- **Formal & Axiom gate tools** (for `symbolics/run`): Bash, Git, `tar`, Python 3.10+, SBCL, `libsqlite3-0`, Z3 `4.13.3` on `PATH`, and a local clone of [`stillzhl/Axiom`](https://github.com/stillzhl/Axiom) (defaults to `../Axiom`; override with `AXIOM_DIR`). `symbolics/run` pins Axiom commit `e6f2a30c0785468534bdf13122a38567902f50f2` regardless of your local checkout.

Keep `Cargo.lock` synchronized without adding unreviewed external crates; CI and verification checks run with `--locked`.

## Spec-First & Axiom `.axl`-First Workflow

1. **Start in `specs/`** (see [`specs/README.md`](specs/README.md)):
   - Any new feature, protocol, consensus/lease change, state-machine change, or storage/persistence change starts with a numbered directory under `specs/` containing `requirements.md`, `design.md`, `tasks.md`, and `verification.md` with stable `REQ-*` IDs.
   - Typos, comments, and behavior-preserving refactors do not require a new numbered spec.
2. **Model in Axiom `.axl` before writing implementation code**:
   - Author and machine-validate declarative `.axl` meta-harness models under `symbolics/axl/` covering:
     - `:defer` bootstrap contract (open-world `:required-observations` non-vacuity, quarantined `:claim-asserted` events, and explicit task DAG);
     - `:deny` adversarial counterexample model (concrete bug traces falsifying safety invariants with recursive `axiom query` proof trees);
     - `:allow` target architecture contract (complete compliant trace facts and obligation/fault-matrix evidence).
   - Validate locally with `axiom lang-spec`, `axiom validate`, `axiom evaluate`, `axiom query`, and `axiom next`.
3. **Claude Opus 5.5 review gate**:
   - Before transitioning from `.axl` modeling to implementation code, `.axl` models must be reviewed by **Claude Opus 5.5**.
   - If working in a multi-agent `/swarm` session, spawn the reviewer pinned explicitly to Claude Opus 5.5; otherwise pause before writing implementation code and request a Claude Opus 5.5 review turn.
   - **Transparent fallback disclosure**: If Claude Opus 5.5 is unavailable or throttled (e.g., quota exhaustion) and a fallback model is used under explicit user instruction, **disclose the exact reviewer model name transparently** in the review report and spec headers, never spoof or claim a fallback model is Claude Opus 5.5, and leave the Claude Opus 5.5 review checkbox unchecked until/unless Claude Opus 5.5 signs off.
4. **Implement & verify**:
   - Implement strictly along the approved `.axl` task DAG, then verify with `axiom evaluate` / `axiom agent-gate` and `symbolics/run gate HEAD`.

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

# Unit tests for the Axiom checker and models
bash symbolics/run design  # Inspect contract coverage before collecting Rust observations
bash symbolics/run test

# Formal SMT suites (.axl via Z3 4.13.3) + syn snapshot-admission equivalence
bash symbolics/run prove HEAD

# Full merge gate (checker tests + formal proofs + Rust probes + Axiom decision)
bash symbolics/run gate HEAD
```

See [`symbolics/README.md`](symbolics/README.md) and [`symbolics/formal/README.md`](symbolics/formal/README.md) for prerequisites, replay commands, and formal assumptions.

## Pull Request Checklist

- [ ] Linked to an Accepted spec (or noted as a small/non-semantic change per [`specs/README.md`](specs/README.md)) and lists satisfied `REQ-*` / task IDs.
- [ ] Pre-implementation `.axl` models (`:defer`, `:deny`, `:allow`) validated with Axiom and reviewed under the Claude Opus 5.5 review gate (with exact reviewer model transparently disclosed if a fallback was used).
- [ ] No unintended diffs in the 17 protected Rust modules or the 4 blob-hash-pinned `requirements.md` files.
- [ ] `Cargo.lock` stays clean and locked (`--locked`); no unapproved external crates added.
- [ ] `cargo fmt --all -- --check` and `cargo clippy --locked --all-targets` pass cleanly.
- [ ] Feature matrix checks (`--no-default-features`, `cluster-actor`, `cluster-raft`, `--all-features`) pass.
- [ ] `bash symbolics/run test`, `bash symbolics/run prove HEAD`, and `bash symbolics/run gate HEAD` pass when touching governed areas or specs.
- [ ] Benchmark claims explicitly state consistency, durability, replication factor, hardware, and whether `authoritative_performance_result` is `true` or `false`.
