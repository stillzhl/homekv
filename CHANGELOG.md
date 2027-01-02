# Changelog

All notable changes to HomeKV are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

> Note: Releases prior to `0.4.0` were developed on `main` without Git release tags; historical entries below summarize the corresponding `Cargo.toml` versions and verified specs.

## [Unreleased]

### Added

- **Spec 0020 — Pluggable Tiered KV-Separated SST Checkpoint Engine & Phase 1–3 Comparative Benchmarks**:
  - Added `src/storage/sst_kvs.rs` implementing WiscKey-style `BlobLog` (`HKVBLB01`, positional `pread` with inode-pinning `Arc<File>` handles), `SstTable` (`HKVSST01`, `4 KiB`-target sorted blocks, sparse block index, `10 bits/key` XXH3 double-hashed Bloom filter, fixed `53 B` checksummed footer), `MANIFEST` (`HKVMNF01`, atomic rename before unlink), `L0 -> L1` merge compaction (`0` blob bytes rewritten for unchanged `BlobPtr`s, bottommost-only tombstone drop), sealed-segment `< 50%` Blob GC (draining `L0 -> L1` first with single-source-of-truth `live_bytes`), and `TieredKvEngine` (clean-only cold eviction preserving `version`/`expires_at_ms`/`stamp`, TTL expiry skipping `pread`, fail-closed corrupt `pread`).
  - Added `ActorCheckpointEngine::{AtomicSnapshot, TieredSstKvs}` to `ActorWalConfig` (default `AtomicSnapshot` preserving Spec 0001–0019 compatibility), auto-detection of existing `sst_kvs/`, fail-closed rejection of `TieredSstKvs` on existing `snapshot.dat` or mixed `snapshot.dat` + `sst_kvs/`, lossless `ShardDurableSnapshot`/`ShardReplicaSnapshot`/`RECONFIG_TAG_ONLY`/`RECONFIG_TAG_WITH_SNAPSHOT`/raw-fallback round-trip, and WAL compaction wired to `sst_kvs/MANIFEST.next_seq_no` across both `PerStream` and `SharedLog`.
  - Added fail-closed CLI flags `--actor_checkpoint_engine {snapshot,tiered-sst-kvs}`, `--actor_kv_sep_threshold_bytes`, and `--actor_hot_memory_budget_bytes` (validated in `main()` before startup) and extended `hkvwal --engine actor inspect|verify` for zero-mutation R3 inspection of standalone `sst_kvs/`, `PerStream`, and `SharedLog` directories (`exit 2` on `verify` corrupt, `exit 0` on ok/`torn_tail`/`staging_files`).
  - Added additive `hkvv1bench` `--suite` hooks (`phase123-write-amp`, `phase123-cluster-scaling`, `phase123-range-scan`) writing 3 non-authoritative JSON bundles under `benchmarks/results/spec-0020/` (keeping top-level `benchmarks/results/*.json == 14`).

- **Spec 0017 — Tunable Consistency (`--consistency {strong,eventual}`) & Eventual Cluster Benchmarks**:
  - Added `--consistency {strong,eventual}` CLI flag (default `strong`; fail-closed rejection for `eventual` in `raft`/`--placement`/`single` and for conflicting explicit `--actor_write_consistency`/`--actor_read_consistency` flags before binding ports).
  - Added `string consistency = 10;` to `homekv.v1.AdminStatusResponse` and surfaced `"consistency": "strong" | "eventual" | "tunable"` in `GET /v1/admin/status`, gRPC `AdminStatus`, and `hkvctl admin status`.
  - Added `ReadConsistency::LocalOne` zero-hop read fast path (TTL enforced, `local_lease_reads_total == 0`), `BatchedReplicaEntryWire`, `ClusterWireMessage::BatchReplicateEntries`, flat `ClusterWireMessage::BatchReplicateRaw` (with `FxHash` and `InlineKey` hot-key dedup), and per-node `AsyncReplicationBatcher` (`256` entries / `2 ms`, `ActorClusterNode::flush_replication()` on shutdown).
  - Added `#[repr(align(64))]` `EventualMemoryShard` with disjoint `FxHashMap` `fast_bytes` single-lookup storage for plain TTL-free `Bytes`, zero-decode `try_handle_v2_set_fast` in Compact Data Plane v2 and RESP3 gateway (plus O(1) static cluster shard lookup in `resp_gateway.rs`), and fail-closed `FastReplHub` persistent loopback TCP replication lane active strictly under `--actor_insecure_dev_tls` + eventual memory mode (production mTLS stays strictly on `tellus` QUIC mTLS).
  - Extended `hkvv1bench cluster-suite` with `actor-strong-mem`, `actor-eventual-mem`, `actor-eventual-mem-rf2`, `actor-eventual-mem-resp3`, `actor-eventual-mem-rf2-resp3`, `actor-eventual-wal`, and automated `actor_verification` (`GET /v1/admin/status`, `GET /metrics` sums, and `128`-key cross-replica LWW convergence checks).
  - Published full `--release` comparative results in [`docs/v1-benchmark-report.md`](docs/v1-benchmark-report.md) Section 5B (`v1-cluster-eventual-{8020,set,get}.json`, `authoritative_performance_result: false`).

## [1.0.0] - 2026-12-26

> **Alpha — Not Production-Ready:** Release `v1.0.0` is marked as an **alpha** pre-release and is not yet recommended for critical production workloads.

> **Review-Gate Disclosure:** Wave 2 `.axl` technical reviews ran on `gemini-flash-worker-agy` while `claude-opus-5-5-high` third-party quota was exhausted; the Claude Opus 5.5 review checkboxes in those specs remain honestly unchecked.

### Added

- **Spec 0016 — Comparative Benchmarks, Hot-Path Optimizations, ADR 0006 & `v1.0.0` Release Cut**:
  - Added multi-protocol comparative benchmark harness [`hkvv1bench`](src/bin/hkvv1bench.rs) (zero new `Cargo.lock` packages; in-tree HDR nanosecond histogram, `VmRSS` bytes/key, CPU%, explicit semantic disclosures, fail-closed `authoritative_performance_result`) and configs under `benchmarks/configs/v1-*.json`.
  - Published [`docs/v1-benchmark-report.md`](docs/v1-benchmark-report.md) with exact SHA-256 digests for all raw JSON artifacts under `benchmarks/results/` (shared 4-vCPU KVM VM, **`authoritative_performance_result: false`** disclosed prominently; `actor-wal` 100% GET ran with `--actor_no_fsync` / `wal_no_fsync` disclosed; `compact-p1-get` `-1.6%` vs Redis `7.0.15` disclosed with lower `p99`/`p99.9`).
  - Added [`docs/adr/0006-v1-hot-path-and-rust-evaluation.md`](docs/adr/0006-v1-hot-path-and-rust-evaluation.md) recording `v1.0.0` hot-path profiling wins (`4.58x` single-node `compact-p64-get` -> `2,056,175 ops/s`; `585x–624x` `cluster-actor` `N=12` -> `2.79M–2.98M ops/s`) and retaining 100% Rust over Zig / kernel-bypass pending dedicated bare-metal `perf` data.
  - Added `ClusterWireMessage::BatchLeaseRenew` (`55 ms` coalesced heartbeat per `(primary, peer)`), Dekker-fenced (`Ordering::SeqCst`) lock-free `try_grant_same_fence_lease` / `try_extend_primary_lease_fast`, `BatchV2Metrics`, O(1) `LocalActiveIds`, inline zero-alloc `try_handle_v2_get_into_batched`, and zero-copy RESP `GET` fast path.
  - Promoted [`specs/0001-homekv-v1/verification.md`](specs/0001-homekv-v1/verification.md) from `Accepted` to `Verified` (leaving pinned `requirements.md` untouched), marked all 6 `v1.0.0` tracks `Verified` in [`docs/roadmap.md`](docs/roadmap.md), updated [`README.md`](README.md), and expanded `.github/workflows/release.yml` to build, smoke-check, and package all 5 binaries (`homekv`, `hkvctl`, `hkvwal`, `hkvsim`, `hkvv1bench`).
- **Spec 0015 — Pure `/v1/*` HTTP-JSON, `homekv.v1` gRPC, RESP2/RESP3 Gateway & `hkvwal` Parity (`#148`, `1544b90`)**:
  - Shipped `--resp_port` / `--resp_host` / `--resp_mode {direct,proxy,cluster}` RESP2/RESP3 gateway, pure `/v1/*` HTTP-JSON routes (`/v1/kv`, `/v1/batch`, `/v1/int/*`, `/v1/hash/*`, `/v1/list/*`, `/v1/set/*`, `/v1/zset/*`, `/v1/topology`, `/v1/admin/*`), and `homekv.v1` gRPC service.
  - Made `hkvwal` feature-portable across all 4 Cargo feature modes with parity for both Raft (`HKVWAL01`/`HKVMTA01`) and `ActorWalStore` (`HKVAWL01`/`HKVAMT01`/`HKVASN01`/`HKVAID01`) directories.
  - Added `[profile.fast-release]` (`opt-level = 2`, `codegen-units = 256`, `lto = false`, `incremental = true`) for fast local iteration while retaining `[profile.release]` (`lto = "thin"`, `codegen-units = 1`) for releases and benchmarks.
  - Added 23rd bounded Axiom model `gateway_and_admin_ops`.
- **Spec 0014 — `rustls` TLS/mTLS, RBAC Auth & Raft Peer mTLS (`#147`, `13c37f6`)**:
  - Added `rustls 0.23.49` TLS 1.3/1.2 + mTLS (`--tls_cert`, `--tls_key`, `--tls_ca_cert`, `--tls_client_auth`, `--tls_handshake_timeout_ms`), `subtle::ConstantTimeEq` token & CN/SAN RBAC (`ReadOnly`/`ReadWrite`/`Admin`, `--auth_tokens_file`, `--require_auth`), `"HSAU"` preamble authentication (`0` hot-path crypto ops), Raft peer mTLS (`--raft_peer_tls`), `SIGHUP` + `/v1/admin/reload-tls` zero-drop rotation, and `TlsClientTransport` for `HomeKvClient` / `hkvctl`.
  - Added 22nd bounded Axiom model `transport_security`.
- **Spec 0013 — Multi-Process Raft TCP Wire & Actor Joint-Quorum Reconfig (`#146`, `06f9e81`)**:
  - Added framed `"HKRW"` v1 TCP peer transport (`src/cluster/raft_wire.rs`) with pre-alloc caps (`4 MiB` / `16 MiB`), peer ID validation, drop-cancellation accounting, and 3-OS-process failover/catch-up tests.
  - Added consensus-safe joint-quorum (`C_old,new`, `N > RF`) `ShardReconfigState` for `cluster-actor`, extended `symbolics/formal/actor_leases.axl` to `23` obligations (`72/72` Z3 `4.13.3` total), extended `hkvsim` with `N=5, RF=3` campaigns, and added 21st bounded Axiom model `cluster_v1_consensus`.

### Changed

- Bumped package version from `0.4.0` to `1.0.0` in `Cargo.toml` and `Cargo.lock` (`0` new `[[package]]` entries).
- Live data-plane listener (`--data_port`, alias `--compact_port`, default `20003`) serves Compact Data Plane v2 only (`serve_listener_v2_only_with_metrics`).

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
