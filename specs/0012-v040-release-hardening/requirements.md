# Spec 0012 — v0.4.0 Release Hardening, Observability, `hkvctl` v2 & Release CI Requirements

- Status: Verified (2026-12-25; note: pre-implementation `.axl` review was completed by `gemini-flash-worker-agy` due to `claude-opus-5-5-high` quota exhaustion per board `#102`/`#106` — Claude Opus 5.5 review checkbox in `tasks.md` remains unchecked)
- Parent: [`specs/0001-homekv-v1/requirements.md`](../0001-homekv-v1/requirements.md), [`specs/0009-compact-protocol-v2-rust-sdk/requirements.md`](../0009-compact-protocol-v2-rust-sdk/requirements.md), [`specs/0010-modular-cluster-and-tellus-actor-mode/requirements.md`](../0010-modular-cluster-and-tellus-actor-mode/requirements.md), [`specs/0011-vopr-failure-simulation/requirements.md`](../0011-vopr-failure-simulation/requirements.md)
- Target version: `0.4.0`
- Pre-implementation `.axl` contracts: `symbolics/axl/v040_release_{defer,deny,allow}.axl`

## 1. Purpose

Following completion of Compact Data Plane v2 and the `HomeKvClient` Rust SDK (Spec 0009, evidence in [`docs/m9-verification-evidence.md`](../../docs/m9-verification-evidence.md)), modular cluster isolation and `tellus` Actor mode (Spec 0010), and the dual-mode deterministic VOPR simulator (Spec 0011), HomeKV requires release-level operational hardening, packaging hygiene, CLI modernization, documentation promotion, and automated release engineering to ship **v0.4.0**.

This specification is normative for externally observable v0.4.0 release behavior across packaging, server operations, HTTP observability endpoints, `hkvctl` v2, Spec 0009 verification promotion, release CI, and the 20th bounded Axiom model (`release_readiness.axl`). All prior consensus, persistence, routing, data-model, and client-SDK invariants remain unweakened.

## 2. Immutable Guardrails

Spec 0012 MUST produce **zero bytes of diff** against `origin/main` (`94e92176cf7301cfbbd8ed5615ed10e82a4a346b`) for:

1. **17 protected Rust modules**: `src/raft.rs`, `src/raft_storage.rs`, `src/raft_data_plane.rs`, `src/placement.rs`, `src/routing.rs`, `src/data_model.rs`, `src/client.rs`, `src/raft_network.rs`, `src/raft_transport.rs`, `src/placement_raft.rs`, `src/placement_node.rs`, `src/movement.rs`, `src/movement_admission.rs`, `src/rebalance.rs`, `src/group_registry.rs`, `src/group_runtime.rs`, and `src/group_transport.rs`.
2. **Actor metrics cardinality constant**: `ActorClusterMetricsSnapshot::SERIES_COUNT == 24` in `src/cluster/actor/messages.rs`.
3. **All existing `specs/0001..0011/*/requirements.md`**, specifically including the four blob-hash-pinned files checked by `symbolics/run`: `specs/0001-homekv-v1/requirements.md`, `specs/0005-three-node-openraft/requirements.md`, `specs/0006-multi-raft-placement/requirements.md`, and `specs/0007-persistence-hardening/requirements.md`.
4. **Offline/locked dependency graph**: `rustc 1.100.0` / `cargo 1.100.0`; no new external crate dependencies outside the existing `Cargo.lock`.

## 3. Release Requirements (`REQ-REL-*`)

- **REQ-REL-001 (Packaging metadata, feature hygiene, and zero `todo!()` in `src/`)** —
  - `Cargo.toml` sets `package.version = "0.4.0"` and defines complete crates.io metadata: `description`, `license = "MIT"`, `repository`, `readme = "README.md"`, `rust-version = "1.100.0"`, `keywords`, `categories`, and `exclude`.
  - Feature isolation is tightened by optionalizing `config` (enabled only under feature `gossip`) and `md-5` (enabled under features `gossip` and `cluster-actor`), while preserving `default = ["cluster-raft", "cluster-actor", "gossip"]` (`REQ-MOD-003`) and keeping `simplelog` non-optional for the `homekv` binary across all feature profiles (including `--no-default-features`).
  - `SocketAddr::serialized_len` in `src/honey_bees/serialize.rs:163` is implemented as `self.ip().serialized_len() + self.port().serialized_len()`, eliminating the last `todo!()` / `unimplemented!()` in `src/`.
  - `Cargo.lock` is synchronized offline with zero newly introduced external crates.

- **REQ-REL-002 (Server logging, hot-path hygiene, Data Plane v2 binding, and graceful shutdown)** —
  - `src/bin/homekv.rs` adds `--log_level` backed by `simplelog` (default `info`, configurable to `trace`, `debug`, `info`, `warn`, `error`, `off`).
  - All 4 hot-path `println!` debug logs in `HomeKvServer` (`get`, `set`, `del`, `metrics`) are removed so zero request payloads leak to `stdout`.
  - Graceful `SIGINT` and `SIGTERM` shutdown is wired across `run_single`, `run_actor`, and `run_placement`, draining listeners/tasks cleanly, exiting with status `0`, and preserving WAL durability across restart (using already-locked dependencies with zero new uncached crates).
  - `run_single` binds its Compact Data Plane v2 TCP listener via `SingleNodeEngine::serve_data_plane_v2_listener`, and `run_placement` binds its Compact Data Plane v2 TCP listener via `PlacementNode::serve_data_plane_v2_listener` (matching `run_actor`'s existing `ActorClusterNode::serve_data_plane_v2_listener`), so all three server modes expose real Data Plane v2 endpoints and `DataPlaneV2Metrics` handles.

- **REQ-REL-003 (Fail-closed `--cluster_mode actor` defaults)** —
  - In `--cluster_mode actor`, `--actor_write_consistency` and `--actor_read_consistency` default to `linearizable`.
  - `--actor_rf` defaults to `3` when `--actor_bind` is supplied (remoted multi-node cluster) and `1` when un-remoted (`--actor_bind` omitted).
  - Persistence mode enforces strict XOR validation: the operator MUST pass either `--actor_data_dir <DIR>` OR explicit `--actor_ephemeral_memory`. Passing neither or both fails closed with a non-zero exit code before binding listeners or starting the actor system.

- **REQ-REL-004 (Bounded HTTP/1.1 observability server & fixed-cardinality Prometheus metrics)** —
  - `homekv` exposes an optional bounded HTTP/1.1 observability server controlled by `--metrics_host` (default `127.0.0.1`) and `--metrics_port: Option<u16>` (disabled when omitted).
  - Request parsing and concurrency are strictly bounded: header sections exceeding `8192` bytes are rejected with HTTP `431 Request Header Fields Too Large`, per-connection I/O uses a `5s` timeout, and concurrent connections are capped via `Semaphore(32)`.
  - Supported endpoints:
    - `GET /healthz`: returns `200 OK` while the process is alive.
    - `GET /readyz`: returns `200 OK` when initialized and accepting traffic, and `503 Service Unavailable` while uninitialized or draining during shutdown.
    - `GET /metrics`: returns `200 OK` with `Content-Type: text/plain; version=0.0.4; charset=utf-8` Prometheus exposition text across `single`, `actor`, and `raft` modes, strictly fixed-cardinality (constant series count before and after key/client/shard churn, reusing `DataPlaneV2MetricsSnapshot::SERIES_COUNT == 24` in all modes and `ActorClusterMetricsSnapshot::SERIES_COUNT == 24` in `actor` mode without dynamic key/client/shard labels).
  - Unsupported paths return `404 Not Found`; unsupported methods return `405 Method Not Allowed`.

- **REQ-REL-005 (`hkvctl` v2 SDK re-platforming, safe binary/value parsing, and `repl`)** —
  - `src/bin/hkvctl.rs` is re-platformed onto `homekv::client::{ClientConfig, HomeKvClient}` over Compact Data Plane v2 with default port `20003` and `--endpoints` support.
  - Output formatting supports `--hex` for lossless non-UTF-8 binary rendering (zero UTF-8 decode panics) and `--json` for machine-readable output.
  - Key-value parsing uses `split_once('=')` so values containing `=` (such as `a=b=c`) are preserved losslessly without truncation or panicking on missing `=`.
  - Command families cover:
    - Strings, CAS, and TTL (`get`, `set`, `del`, conditional/TTL options);
    - Atomic counters (`incr`, `decr`);
    - Rich collections (`Hash`, `List`, `Set`, `ZSet`);
    - Cluster inspection and telemetry (`topology`, `client-metrics`, HTTP `/healthz`/`/readyz`/`/metrics` checks);
    - Optional `--grpc-addr` fallback for legacy gRPC queries;
    - Persistent-session interactive and piped `repl` preserving `HomeKvClient` and `IdempotencySession` state across commands.

- **REQ-REL-006 (Spec 0009 promotion, documentation, release CI, and Axiom v0.4.0 gate)** —
  - Promote `specs/0009-compact-protocol-v2-rust-sdk/verification.md` to `Status: Verified` with all 26 §3 rows marked `PASS`, citing [`docs/m9-verification-evidence.md`](../../docs/m9-verification-evidence.md) and PR #139 (`99ba684`), without modifying any `requirements.md`.
  - Update `README.md` for v0.4.0 (features, modes, fail-closed actor flags, observability endpoints, `hkvctl` v2 usage, verification links).
  - Create `docs/roadmap.md`, `CONTRIBUTING.md`, and `CHANGELOG.md` (recording v0.4.0 release highlights).
  - Create `.github/workflows/release.yml` triggered on tag pushes matching `v*.*.*` and `workflow_dispatch`, executing release build, smoke check, `SHA256SUMS` generation, and GitHub Release asset upload.
  - Add `tests/v040_release_readiness.rs` and the 20th Axiom bounded model `symbolics/models/release_readiness.axl` with `symbolics/probes/release_readiness.rs`, wired into `symbolics/{models.lisp,probe,plan.edn,README.md}` and `symbolics/tests/relation_test.lisp`, passing `symbolics/run gate` and `axiom agent-gate`.

## 4. Non-Goals

- Adding new external crate dependencies not already present in `Cargo.lock`.
- Modifying any of the 17 protected Rust modules, `ActorClusterMetricsSnapshot::SERIES_COUNT`, or any `specs/0001..0011/*/requirements.md`.
- Adding TLS termination or authentication inside the optional local HTTP/1.1 observability listener (operators bind `--metrics_host 127.0.0.1` or place it behind an internal scrape network/proxy).
- Introducing cross-shard transactions, RESP2/RESP3 wire adapters, or new consensus protocols in v0.4.0.
- Claiming universal formal proof beyond bounded tests, Axiom models, and observed traces.

## 5. Resolved Design Decisions

1. **Signal handling without new crates**: `Cargo.lock` contains `libc 0.2.192` and does not contain `signal-hook-registry`, so graceful `SIGINT` + `SIGTERM` handling uses a lightweight `libc::sigaction` handler setting atomic flags bridged into async shutdown (no new dependency, no `tokio/signal` feature pull).
2. **Actor default RF**: `--actor_rf` resolves dynamically from `Option<usize>`: `Some(n)` uses `n`, `None` resolves to `3` when `--actor_bind.is_some()` and `1` when un-remoted.
3. **Actor persistence XOR**: `--actor_ephemeral_memory` is an explicit opt-in boolean flag; `(--actor_data_dir.is_some(), --actor_ephemeral_memory)` must be `(true, false)` or `(false, true)`.
4. **Metrics cardinality**: Reuse `DataPlaneV2MetricsSnapshot::SERIES_COUNT == 24` across all three modes (`single`, `actor`, `raft`) and `ActorClusterMetricsSnapshot::SERIES_COUNT == 24` in `actor` mode alongside a small fixed set of process/readiness gauges (`homekv_up`, `homekv_ready`, `homekv_draining`, `homekv_grpc_cmds_total`, `homekv_storage_keys`, `homekv_storage_logical_bytes`), producing constant series count independent of key/client/shard churn.
5. **Pre-implementation gate**: All `.axl` models (`symbolics/axl/v040_release_{defer,deny,allow}.axl`) must be machine-validated and approved by Claude Opus 5.5 review before any Wave 3 Rust, Cargo, CI, or existing-spec edits begin.
