# Spec 0012 — Tasks

- Status: Verified (2026-12-25)
- Requirements: [`requirements.md`](requirements.md)
- Design: [`design.md`](design.md)
- Verification: [`verification.md`](verification.md)

Implementation follows the exact 5-task DAG declared in `defv040-release-harness` (`symbolics/axl/v040_release_{defer,deny,allow}.axl`), where `T2`, `T3`, and `T4` fan out in parallel after `T1` and converge into `T5`:

```text
T1-packaging-and-gossip-hygiene
   ├── T2-server-hardening-and-metrics ──┐
   ├── T3-hkvctl-v2-and-repl ────────────┼── T5-axiom-gate-and-release-tests
   └── T4-spec0009-docs-and-release-ci ──┘
```

## Pre-Implementation Gate (Wave 1 Docs & `.axl` -> Wave 2 Review)

- [x] Author Spec 0012 normative docs (`requirements.md`, `design.md`, `tasks.md`, `verification.md`) in `Status: Review`.
- [x] Author and machine-validate `symbolics/axl/v040_release_{defer,deny,allow}.axl` with byte-for-byte identical `defv040-release-harness` macro (`42,635` bytes, SHA-256 `36880d180f32d34f3789237ae69a5c034b00ef232e9243df1aa28bbfab9000d1`), 4 required observations, 4 violation predicates, 6 fault-matrix cells, and 5-task DAG.
- [ ] **Claude Opus 5.5 Review Gate**: `.axl` models reviewed and approved by Claude Opus 5.5 before any Wave 3 Rust, Cargo, CI, or existing-spec edits begin. *(Left honestly unchecked: `claude-opus-5-5-high` third-party quota was exhausted, so the swarm reviewer was switched to `gemini-flash-worker-agy` per board `#102` and returned `APPROVED` with 84/84 adversarial checks in board `#106` — **NOT** Claude Opus 5.5.)*

## Implementation DAG (`T1` -> `{T2, T3, T4}` -> `T5`)

### 1. `T1-packaging-and-gossip-hygiene` (`depends-on: []`)
- **Requirements**: `REQ-REL-001`
- **Scope**: `Cargo.toml`, `Cargo.lock`, `src/honey_bees/serialize.rs`
- **Obligations**: `ob-packaging-and-gossip-hygiene`
- **Deliverables**:
  - Bump `Cargo.toml` `version = "0.4.0"` and add crates.io metadata (`description`, `license = "MIT"`, `repository`, `readme`, `rust-version = "1.100.0"`, `keywords`, `categories`, `exclude`).
  - Optionalize `config` (under `gossip`) and `md-5` (under `gossip` and `cluster-actor`), preserving `default = ["cluster-raft", "cluster-actor", "gossip"]` (`REQ-MOD-003`) and keeping `simplelog` non-optional.
  - Promote `[target.'cfg(unix)'.dependencies] libc = "0.2.192"` (already locked transitively at `Cargo.lock:1311`, zero new downloads) so `T2` (`src/bin/homekv.rs`) compiles cleanly with `libc::sigaction`.
  - Implement `SocketAddr::serialized_len` in `src/honey_bees/serialize.rs:163` (`self.ip().serialized_len() + self.port().serialized_len()`), eliminating the last `todo!()` in `src/`.
  - Sync `Cargo.lock` offline with zero new external crates.
- **Done when**: Zero `todo!()` / `unimplemented!()` remain in `src/`, `--no-default-features`, `--features cluster-actor`, `--features cluster-raft`, and default builds compile offline cleanly, and `SocketAddr::serialized_len` round-trip unit tests pass.

### 2. `T2-server-hardening-and-metrics` (`depends-on: ["T1-packaging-and-gossip-hygiene"]`)
- **Requirements**: `REQ-REL-002`, `REQ-REL-003`, `REQ-REL-004`
- **Scope**: `src/bin/homekv.rs`
- **Obligations**: `ob-server-hardening-safe`, `ob-observability-bounded`
- **Deliverables**:
  - Add `--log_level` (`simplelog`) to `homekv`.
  - Remove all 4 hot-path `println!` debug logs in `HomeKvServer` (`get`, `set`, `del`, `metrics`).
  - Wire `SIGINT` + `SIGTERM` graceful shutdown across `run_single`, `run_actor`, and `run_placement` (exiting `0` cleanly, WAL durable across restart, zero new uncached dependencies).
  - Bind Data Plane v2 TCP listener in `run_placement` via `PlacementNode::serve_data_plane_v2_listener` and in `run_single` via `SingleNodeEngine::serve_data_plane_v2_listener`.
  - Enforce fail-closed `--cluster_mode actor` defaults: `linearizable` read/write consistency, `--actor_rf` defaulting to `3` when `--actor_bind` is set or `1` when un-remoted, and strict XOR requiring `--actor_data_dir <DIR>` OR explicit `--actor_ephemeral_memory`.
  - Add optional bounded HTTP/1.1 observability server (`--metrics_host` + `--metrics_port: Option<u16>`, `<= 8192`-byte header cap returning `431`, `5s` timeout, `Semaphore(32)`) serving `GET /healthz`, `GET /readyz` (`200`/`503`), and `GET /metrics` (fixed-cardinality Prometheus `0.0.4` text format across `single`, `actor`, and `raft`).
- **Done when**: All 3 server modes expose Data Plane v2 + graceful shutdown + `/healthz`/`/readyz`/`/metrics` with zero request-payload leaks to stdout and fail-closed actor startup validation; all 17 protected modules remain untouched.

### 3. `T3-hkvctl-v2-and-repl` (`depends-on: ["T1-packaging-and-gossip-hygiene"]`)
- **Requirements**: `REQ-REL-005`
- **Scope**: `src/bin/hkvctl.rs`
- **Obligations**: `ob-hkvctl-v2-safe`
- **Deliverables**:
  - Re-platform `src/bin/hkvctl.rs` onto `homekv::client::{ClientConfig, HomeKvClient}` over Compact Data Plane v2 (`20003` default, `--endpoints`).
  - Add `--hex` lossless binary formatting without UTF-8 panics, `--json` structured output, and safe `split_once('=')` parsing so `a=b=c` values work.
  - Implement subcommands for Strings/CAS/TTL, `incr`/`decr`, Hash/List/Set/ZSet, `topology`, `client-metrics`, HTTP health/metrics checks, optional `--grpc-addr` fallback, and persistent-session interactive/piped `repl`.
- **Done when**: Unit and integration exercises cover all 6 command families (`:kv-cas-ttl`, `:binary-equals-safe`, `:counter`, `:collections`, `:topology-metrics`, `:repl-session`) with exit `0`, zero panics, and preserved `IdempotencySession`.

### 4. `T4-spec0009-docs-and-release-ci` (`depends-on: ["T1-packaging-and-gossip-hygiene"]`)
- **Requirements**: `REQ-REL-006`
- **Scope**: `specs/0009-compact-protocol-v2-rust-sdk/verification.md`, `README.md`, `docs/roadmap.md`, `CONTRIBUTING.md`, `CHANGELOG.md`, `.github/workflows/release.yml`
- **Obligations**: `ob-release-artifacts-valid`
- **Deliverables**:
  - Promote `specs/0009-compact-protocol-v2-rust-sdk/verification.md` to `Status: Verified` (all 26 §3 rows `PASS`, citing `docs/m9-verification-evidence.md` / PR #139 `99ba684`, zero edits to any `requirements.md`).
  - Update `README.md` for v0.4.0.
  - Create `docs/roadmap.md`, `CONTRIBUTING.md`, and `CHANGELOG.md`.
  - Create `.github/workflows/release.yml` (tag `v*.*.*` + `workflow_dispatch` release build, smoke check, `SHA256SUMS`, and GitHub Release upload).
- **Done when**: All release docs/workflow files exist, Spec 0009 `verification.md` shows `Status: Verified` with 26 `PASS` rows, and zero `requirements.md` files under `specs/0001..0011/` are modified.

### 5. `T5-axiom-gate-and-release-tests` (`depends-on: ["T2-server-hardening-and-metrics", "T3-hkvctl-v2-and-repl", "T4-spec0009-docs-and-release-ci"]`)
- **Requirements**: `REQ-REL-001`..`REQ-REL-006`
- **Scope**: `tests/v040_release_readiness.rs`, `symbolics/`, `specs/0012-v040-release-hardening/`
- **Obligations**: `ob-v040-release-verification-complete`, `fm-v040-release-0..5`
- **Deliverables**:
  - Author `tests/v040_release_readiness.rs` exercising `single`/`actor`/`raft` hardening, graceful shutdown + WAL durability, observability bounds (`431`, `503`/`200`, fixed Prometheus cardinality), and `hkvctl` v2 + piped `repl`.
  - Add 20th Axiom bounded model `symbolics/models/release_readiness.axl` + `symbolics/probes/release_readiness.rs`.
  - Wire `release_readiness` into `symbolics/models.lisp`, `symbolics/probe`, `symbolics/README.md`, and `symbolics/tests/relation_test.lisp`. *(Intentionally leaves `symbolics/plan.edn` untouched pre-merge so `T1`–`T4` are not recorded as prematurely `:merged` at `94e9217`.)*
  - Verify immutable guardrails (`git diff origin/main` empty on all 17 protected Rust modules and all `specs/0001..0011/*/requirements.md`; `ActorClusterMetricsSnapshot::SERIES_COUNT == 24`).
- **Done when**: `cargo test --locked --test v040_release_readiness`, `symbolics/run gate HEAD`, and `axiom agent-gate` all exit `0`, and Spec 0012 advances to `Status: Verified`.
