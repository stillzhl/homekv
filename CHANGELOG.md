# Changelog

All notable changes to HomeKV are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

> Note: Releases prior to `0.4.0` were developed on `main` without Git release tags; historical entries below summarize the corresponding `Cargo.toml` versions and verified specs.

## [0.4.0] - 2026-12-25

### Added

- **Spec 0012 — v0.4.0 Release Hardening, Observability, `hkvctl` v2 & Release CI**:
  - Crates.io packaging metadata in `Cargo.toml` (`version = "0.4.0"`, `rust-version = "1.100.0"`, `license = "MIT"`, `description`, `repository`, `readme`, `keywords`, `categories`, `exclude`).
  - `homekv` `--log_level` structured logging (`simplelog`), graceful `SIGINT`/`SIGTERM` shutdown via `libc::sigaction` across `single`, `actor`, and `raft` modes with WAL durability across restart, and Compact Data Plane v2 listener binding in `single` and `raft` modes (matching `actor`).
  - Optional bounded HTTP/1.1 observability listener (`--metrics_host`, `--metrics_port`; `8192`-byte header cap returning `431`, `5s` I/O timeout, `Semaphore(32)`) exposing `GET /healthz`, `GET /readyz` (`200`/`503`), and fixed-cardinality Prometheus `0.0.4` `GET /metrics`.
  - `hkvctl` re-platformed onto `homekv::client::{ClientConfig, HomeKvClient}` over Compact Data Plane v2 (default port `20003`), supporting `--endpoints`, `--hex` lossless binary output, `--json`, safe `split_once('=')` parsing, strings/CAS/TTL, `incr`/`decr`, Hash/List/Set/ZSet, `topology`, `client-metrics`, HTTP health/metrics checks, optional `--grpc-addr` fallback, and persistent-session interactive/piped `repl`.
  - Release documentation (`README.md` overhaul, [`docs/roadmap.md`](docs/roadmap.md), [`CONTRIBUTING.md`](CONTRIBUTING.md), `CHANGELOG.md`) and `.github/workflows/release.yml` (tag `v*.*.*` and `workflow_dispatch` release build matrix, smoke checks, `SHA256SUMS`, and GitHub Release publishing).
- **Spec 0011 — Dual-Mode VOPR Deterministic Failure Simulator (`#144`, `94e9217`)**:
  - Added `hkvsim` and cluster-neutral `src/cluster/sim/` supporting both `cluster-actor` and `cluster-raft` across `city-breeze`, `red-desert`, and `radioactive` fault profiles and `rf3-multi-az` / `rf5-multi-region` topologies (12 cells, 216 campaign runs).
  - Virtual monotonic clocks with `±5%` rate skew, discrete-event packet-switched `SimNetwork` (drops, jitter, reordering, duplicates, asymmetric gray partitions), dual-mode on-disk storage fault injectors (`9` Actor + `8` Raft fault classes), two-phase safety-chaos to majority core-quorum liveness healing, WGL real-time linearizability oracle, and `12` negative-control bug mutations (`6` Actor + `6` Raft).
- **Pure Axiom Migration (`#143`, `16e16ed`)**:
  - Migrated formal SMT proofs (`replication.axl`, `admission.axl`, `actor_leases.axl`) and relation checking to pure Axiom (`axsmt`/`axadz3` + `axrel`) on Common Lisp, retiring the legacy Python/Clojure harness scripts.
- **Spec 0010 — Modular Feature Isolation & `tellus` Actor Cluster Mode (`#142`, `ecc2375`)**:
  - Isolated `single-node`, `cluster-actor`, `cluster-raft`, and `gossip` Cargo feature flags behind the cluster-neutral `src/cluster/` SPI (`default = ["cluster-raft", "cluster-actor", "gossip"]`).
  - Added `cluster-actor` backend on `tellus 0.6.0` with topology-aware rendezvous sharding (`RegionAndZoneSpread`), epoch-fenced single-writer primary actors (1-RTT writes), **Bodega monotonic Roster Leases** (0-RTT local linearizable reads with dirty-slot read holding and zero wall-clock sync), tunable HLC LWW modes, Death Watch failover, QUIC remoting, durable `ActorWalStore` segmented WAL/snapshots (`HKVAID01`/`HKVAWL01`/`HKVAMT01`/`HKVASN01`), and fixed 24-series `ActorClusterMetricsSnapshot`.
- **Spec 0009 — Compact Data Plane v2 & `HomeKvClient` Rust SDK (`#129`–`#139`, `99ba684`)**:
  - Implemented Compact Data Plane v2 codec (`MAGIC = 0x484b`, `VERSION_V2 = 2`) with dual-version v1/v2 stream multiplexing, pre-allocation bounds, `TotalF64` safety, `DomainError`, `RouteRedirect`, and `TopologyQuery`/`TopologySnapshot`.
  - Added shard-aware `HomeKvClient` Rust SDK with default `IdempotencySession`, monotonic `ShardRouteCache`, pipelined `TCP_NODELAY` multiplexing with cancellation safety, bounded `RetryPolicy`, `SimClientTransport` deterministic simulation replay, typed `KvEncode`/`KvDecode`, fluent CAS/TTL builders, collection handles, and fixed-cardinality metrics (`24` server runtime / `17` client series).
  - Promoted [`specs/0009-compact-protocol-v2-rust-sdk/verification.md`](specs/0009-compact-protocol-v2-rust-sdk/verification.md) to `Verified` citing [`docs/m9-verification-evidence.md`](docs/m9-verification-evidence.md) and PR #139 (`99ba684`).

### Changed

- Tightened Cargo feature dependencies: optionalized `config` (enabled only under `gossip`) and `md-5` (enabled under `gossip` and `cluster-actor`), keeping `simplelog` non-optional for `homekv` logging and promoting `[target.'cfg(unix)'.dependencies] libc = "0.2.192"` (already locked transitively) for signal handling.
- Removed hot-path `println!` debug logs from `HomeKvServer` (`get`, `set`, `del`, `metrics`) so request payloads never leak to `stdout`.
- Enforced fail-closed `--cluster_mode actor` CLI defaults: `linearizable` read/write consistency, `--actor_rf` defaulting to `3` when `--actor_bind` is set (`1` when local), and strict XOR requiring either `--actor_data_dir <DIR>` or explicit `--actor_ephemeral_memory`.
- Fixed `hkvctl` `set` parsing via `split_once('=')` (preserving `=` in values) and safe non-UTF-8 display without panics.

### Fixed

- Implemented `SocketAddr::serialized_len` in `src/honey_bees/serialize.rs`, eliminating the last `todo!()` in `src/`.
- Fixed independent default client ID collision, cold-route request deadline enforcement, and WAL pipelined append failure tail rollback (Spec 0009 M9-T5, `#139`, `99ba684`).
- Fixed `shard_actor.rs` `send_now` / sublease-renewal timing capture under `disk-fsync` to record `t_p_send` at or before wire send (Spec 0011, `#144`, `94e9217`).

## [0.3.0] - 2026-12-17

### Added

- **Spec 0008 — Rich Data Structures, Deterministic TTL, CAS & Replicated Deduplication (`#116`–`#127`, `840c714`)**: `Bytes`, `Int64`, `Hash`, `List`, `Set`, `ZSet`, conditional CAS (`IfAbsent`/`IfPresent`/`IfVersion`/`IfValueEq`), deterministic consensus TTL with synchronous read barriers, Snapshot v2, and replicated `IdempotencyToken` deduplication (`DedupTable`).
- **Spec 0007 — Persistence & Snapshot Hardening (`#100`–`#114`, `b754a66`)**: Segmented Raft WAL (`HKVWAL01`/`HKVMTA01`), WAL group-commit batcher, snapshot generation cross-checks, newest-only torn-tail recovery vs fail-closed corruption detection, and offline read-only `hkvwal` inspection/verification CLI.
- **Spec 0006 — Multi-Raft Placement & Rebalancing (`#84`–`#98`, `4209daa`)**: Raft-replicated placement catalog, `PlacementNode`, safe membership movement reconciler, deterministic rebalance planner, routing histories, and fixed-cardinality observability matrices.
- Initial Axiom executable architecture checks and Z3 formal proofs (`#105`, `#107`).

## [0.2.0]

*Pre-tag milestones `M1`–`M3` on `main`.*

### Added

- **Spec 0003 — Shard-Owned In-Memory Engine**: Replaced whole-store copy-on-write MVCC with shared-nothing per-shard execution and deterministic shard routing (`XXH3_64(key) & 1023`).
- **Spec 0004 — Compact Pipelined Data Plane v1**: Binary TCP pipelined wire protocol (`VERSION = 1`) with pre-allocation codec limits.
- **Spec 0005 — Three-Node OpenRaft Replication**: Per-shard RF=3 OpenRaft consensus group with quorum writes, linearizable reads, leader failover, and snapshot catch-up.

## [0.1.0]

*Pre-tag baseline milestone `M0` on `main`.*

### Added

- Initial Rust prototype: in-memory `BTreeMap` store with copy-on-write MVCC snapshots, Tonic/gRPC service and `hkvctl` CLI, advisory UDP gossip discovery, phi-accrual failure detector, and consistent hashing.
- **Spec 0002 — Baseline Benchmark Harness**: Reproducible single-node and distributed M0 baseline harness (`hkvbench`, `hkvmem`) and benchmark methodology ([`docs/benchmarking.md`](docs/benchmarking.md)).
