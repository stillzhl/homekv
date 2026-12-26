# Spec 0015 — Requirements

- Status: Review
- Scope: Checkpoint 3 (`v1.0.0` readiness): pure `/v1/*` public HTTP-JSON & `homekv.v1` gRPC APIs, strict rich-binary live data-plane port, hyper-speed cache-line-aligned single-node engine & pipelined wire I/O, `cluster-actor` lock-free fast-path + `transfer_shard_primary` race fix + `ActorWalStore` fd cache/group-commit, feature-portable `hkvwal` Actor parity, SIMD multi-core RESP2/RESP3 server, online admin operations, and base-controller `1.0.0` staging.
- Companion Docs: [`design.md`](design.md), [`tasks.md`](tasks.md), [`verification.md`](verification.md)
- Axiom Meta-Harness: `symbolics/axl/gateway_admin_{defer,deny,allow}.axl`

## Overview

HomeKV's core storage, replication, consensus, and TLS/mTLS/RBAC layers are implemented across Specs 0001–0014. Checkpoint 3 finalizes the public surface, closes remaining single-node and actor-mode latency bottlenecks, resolves the pre-existing `transfer_shard_primary` spectator-view race, extends offline `hkvwal` inspection to `ActorWalStore`, adds a SIMD-framed RESP2/RESP3 gateway, and stages `release_readiness.rs` for Checkpoint 4's `1.0.0` version bump — all without mutating the 16 protected `symbolics/models/architecture.edn` modules or the 4 pinned `requirements.md` blobs.

## Normative Requirements

### `REQ-C3-001` — Pure `/v1/*` HTTP-JSON Public API & Fixed Observability Cardinality
- The HTTP listener in `src/bin/homekv.rs` MUST serve versioned data, topology, and online admin JSON endpoints **strictly under `/v1/*`**:
  - Data: `/v1/kv/*`, `/v1/int/*`, `/v1/hash/*`, `/v1/list/*`, `/v1/set/*`, `/v1/zset/*`, `/v1/batch`
  - Topology: `/v1/topology`
  - Online Admin: `/v1/admin/status`, `/v1/admin/shard`, `/v1/admin/drain`, `/v1/admin/transfer-leader`, `/v1/admin/reload-tls`
- Every `/v1/*` endpoint MUST enforce a bounded request body cap, pre-allocation guards against attacker-controlled lengths, explicit HTTP method validation (`405`), and RBAC authorization via `crate::security` (`ReadOnly` for reads/topology, `ReadWrite` for mutations/batch, `Admin` for `/v1/admin/*`).
- Unversioned operational routes `/healthz`, `/readyz`, and `/metrics` MUST remain intact with unchanged fixed Prometheus sample-line counts (`single=33`, `actor=61`, `raft=31`) and zero dynamic labels.
- **No `/v2/*` routes and no legacy unversioned data/admin routes** may exist. Any `/v2/*` path and any unknown route MUST return `404 Not Found`.
- `src/bin/homekv.rs` MUST contain `0` `println!` / `eprintln!` calls.

### `REQ-C3-002` — Pure `homekv.v1` gRPC Service (Zero Legacy M0 Shims)
- `api/proto/homekv_service.proto` MUST be rewritten completely as `package homekv.v1;` declaring `service HomeKvService` (wire path `/homekv.v1.HomeKvService/*`, included via `tonic::include_proto!("homekv.v1")`).
- All legacy `package homekv_service;` identifiers, string-typed `Record.key` M0 wrappers, and `v2` gRPC service/message names MUST be removed.
- The `homekv.v1` schema MUST support binary `bytes` keys and values, `IdempotencyToken`, CAS `SetCondition`/`DeleteCondition`, `TtlSpec`, `Int64`/`Hash`/`List`/`Set`/`ZSet` commands, `ExecuteCommand`, `ExecuteBatch`, `GetTopology`, structured `GetMetrics`, and admin RPCs `AdminStatus`, `AdminShard`, `AdminDrain`, `AdminTransferLeader`, and `AdminReloadTls`.
- Every RPC MUST enforce `crate::security` RBAC (`ReadOnly`, `ReadWrite`, or `Admin`) when `--require_auth` is enabled.
- All in-tree consumers MUST be updated to `homekv.v1`:
  - `src/bin/homekv.rs`
  - `src/bin/hkvctl.rs` (adding `hkvctl admin {status,shard,drain,transfer-leader,reload-tls}` subcommands)
  - `src/bin/hkvbench.rs`
  - `src/bin/hkvm2bench.rs` (also upgrading its compact client call from legacy V1 `encode_request` to V2 `encode_request_v2`)
  - `src/bin/hkvmem.rs`
  - `tests/v040_release_readiness.rs`
  - `tests/v100_tls_mtls_and_auth.rs` (9 hardcoded `/homekv_service.HomeKvService/*` call sites)
- The `.github/workflows/rust.yml` `hkvbench` and `hkvmem` smoke commands MUST remain green.

### `REQ-C3-003` — Strict Single-Protocol Rich Binary Live Data Plane
- `src/data_plane_runtime.rs` MUST add `serve_stream_v2_only_with_metrics` and `serve_listener_v2_only_with_metrics` serving **exclusively** rich binary `VERSION_V2` frames on live connections.
- Any legacy `VERSION_V1` frame received on the live data-plane port MUST fail closed with `CodecError::UnsupportedVersion(1)` (never dispatched to a legacy handler).
- `src/bin/homekv.rs` MUST bind the live binary data-plane listener via `serve_listener_v2_only_with_metrics` (exposing `--data_port` while keeping `--compact_port` so existing `origin/main` probes and tests remain compatible).
- The internal crate functions `serve_stream`, `serve_stream_v2`, and `serve_stream_v2_with_metrics`, and `DataPlaneV2MetricsSnapshot::SERIES_COUNT == 24`, MUST be preserved intact so `origin/main`'s `symbolics/probes/protocol_v2_ingress.rs` base-controller probe compiles and passes untouched.

### `REQ-C3-004` — Hyper-Speed Single-Node Engine, Pipelined Wire I/O & Release Profile
- `src/storage/shard_engine.rs` and `src/storage/shard_store.rs` MUST provide `#[repr(align(64))]` cache-line-aligned synchronous per-shard execution exposing zero-channel fast methods:
  - `try_execute_fast_at`
  - `get_fast_into`
  - pipeline batch execution over same-shard commands
- 100% of the existing async `ShardEngine` / `ShardStore` API, `ShardEngineError::QueueFull`, `ShardEngineError::Closed`, and `#[cfg(test)] Request::Pause` hooks MUST be preserved so `symbolics/probes/shard_engine.rs` remains green without weakening.
- `serve_stream_v2_only_with_metrics` MUST implement `64 KiB` pipelined batch read / inline-execute / batch-flush with `TCP_NODELAY = true`, `0` `tokio::spawn` calls per command, and `0` `Arc<Mutex<HashSet>>` acquisitions per command on the fast path.
- `Cargo.toml` MUST configure `[profile.release]` with `lto = "thin"` and `codegen-units = 1` (leaving `[profile.performance]` overrides intact) and MUST remove `required-features = ["cluster-raft"]` from `[[bin]] name = "hkvwal"`.

### `REQ-C3-005` — `cluster-actor` Direct Fast-Path, Race Fix & `ActorWalStore` Throughput
- **Spectator-view race fix (`split-brain == 0`)**: `ActorClusterNode::transfer_shard_primary` (`src/cluster/actor/node.rs`) MUST await (`ask`) `ShardPrimaryHandoff` placement-override acknowledgment from **all live peers** (not fire-and-forget `tell`) before returning, closing the `:split-brain-count 1` race observed in `symbolics/probes/cluster_v1_consensus.rs:976-980` (for both remote-target and self-target handoffs).
- **Lock-free `NodeShardDirectory`**: `ClusterNodeActor` MUST publish a lock-free `NodeShardDirectory` snapshot via `tokio::sync::watch` on every epoch/membership change so `ActorDataPlaneHandler` bypasses the single `ClusterNodeActor` mailbox and eliminates double-`bincode` serialization for local shard dispatch.
- **0-RTT Bodega Leased Read Fast-View**: Each shard MUST expose an atomic-fenced read fast-view usable only when `lease_valid && dirty_keys == 0`, falling back immediately to the shard actor mailbox whenever any target/shard key is dirty, the lease has expired, or the fence epoch changes. Stale reads MUST remain `0`.
- **`ActorWalStore` fd cache & group-commit**: `src/cluster/actor/persistence.rs` MUST cache open active-segment `File` handles and coalesce concurrent `fsync`s via group commit while preserving 100% of `symbolics/models/actor_cluster.edn` durability, torn-tail truncation, corruption fail-closed contracts, and `ActorClusterMetricsSnapshot::SERIES_COUNT == 24`.

### `REQ-C3-006` — Feature-Portable `hkvwal` Actor WAL Parity
- `src/cluster/actor/wal_inspect.rs` MUST implement a zero-mutation, read-only inspector for `ActorWalStore` stream directories (`HKVAID01`, `HKVAMT01`, `HKVASN01`, `HKVAWL01`).
- It MUST strictly distinguish R3 newest-segment EOF `TornTail` from `Corrupt` in any sealed non-newest segment, `meta.bin`, `snapshot.dat`, `id.bin`, bad magic/length/XXH3-64 checksum, sequence gaps, truncated acknowledged prefix (`< meta.acked_next_seq_no`), snapshot ahead of durable WAL head, invalid UTF-8, or unexpected filenames, and report orphan `*.tmp` staging files without mutating or deleting anything on disk.
- `src/bin/hkvwal.rs` MUST support `--engine {auto,raft,actor}` and `--json` while compiling cleanly under all 4 Cargo feature modes: `single-node`, `cluster-actor`, `cluster-raft`, and `--all-features`. Under `single-node` (neither engine compiled), `hkvwal` MUST compile cleanly and fail closed with a clear diagnostic and non-zero exit code when invoked.

### `REQ-C3-007` — SIMD Multi-Core RESP2/RESP3 Server
- `src/resp_gateway.rs` MUST implement a RESP2/RESP3 TCP server using `memchr` SIMD `\r\n` framing, `itoa` zero-allocation integer formatting, `TCP_NODELAY = true`, and `64 KiB` pipelined batch read/execute/flush (with `0` `println!`/`eprintln!` calls and `0` new `Cargo.lock` `[[package]]` entries).
- It MUST support both direct in-process binding (`ShardStore`, `ActorDataPlaneHandler`, `PlacementNodeDataPlaneHandler`) and remote `HomeKvClient` proxy mode via `--resp_port` and `--resp_mode {direct,proxy,cluster}` (emitting `-MOVED <slot> <host:port>` redirects in `cluster` mode when a key's owner is remote).
- Supported command surface MUST include:
  - Protocol/Session: `HELLO 2|3`, `AUTH`, `PING`
  - Strings/Keys/TTL: `GET`, `SET` (`NX`, `XX`, `EX`, `PX`, `GET`), `MGET`, `MSET`, `DEL`, `EXISTS`, `TYPE`, `EXPIRE`, `PEXPIRE`, `TTL`, `PTTL`, `PERSIST`
  - Counters: `INCR`, `DECR`, `INCRBY`, `DECRBY`
  - Collections: `H*`, `L*`/`R*`, `S*`, `Z*`
  - Cluster/Role: `CLUSTER SLOTS`, `CLUSTER SHARDS`, `CLUSTER INFO`, `ROLE`
- When `--require_auth` is enabled, RESP connections MUST enforce RBAC via `crate::security` (`AUTH` required before non-`AUTH`/`HELLO`/`PING` commands; role checked per command category).

### `REQ-C3-008` — Base-Controller `1.0.0` Version Staging
- `symbolics/probes/release_readiness.rs:242` MUST accept both `"0.4.0"` and `"1.0.0"`:
  ```rust
  let cargo_version_ok = pkg.contains("version = \"0.4.0\"") || pkg.contains("version = \"1.0.0\"");
  ```
  so Checkpoint 4 can bump `Cargo.toml` to `1.0.0` cleanly against `origin/main`'s base-controller gate.

### `REQ-C3-009` — Protected Boundaries, Axiom Gate & Verification Coverage
- **Zero diff bytes** are allowed on all 16 `symbolics/models/architecture.edn` modules (`raft_data_plane`, `raft_network`, `raft_transport`, `raft_storage`, `raft`, `placement`, `placement_raft`, `routing`, `movement`, `rebalance`, `placement_node`, `group_registry`, `group_runtime`, `group_transport`, `data_model`, `client`) and all 4 pinned `requirements.md` blobs (`specs/0001-homekv-v1/requirements.md`, `specs/0005-three-node-openraft/requirements.md`, `specs/0006-multi-raft-placement/requirements.md`, `specs/0007-persistence-hardening/requirements.md`).
- Wave 4 MUST deliver `tests/v100_gateways_wal_and_admin.rs` and the 23rd bounded Axiom model `symbolics/models/gateway_and_admin_ops.axl` + `symbolics/probes/gateway_and_admin_ops.rs` targeting `23/23` `:allow` and `72/72` Z3 obligations passing.
- `Cargo.lock` MUST add `0` new `[[package]]` entries (`memchr` and `itoa` are already direct dependencies in `Cargo.toml`).

## Non-Goals
- Bumping `Cargo.toml` version to `1.0.0` (deferred to Checkpoint 4; this spec only stages `release_readiness.rs`).
- Adding TLS support inside legacy `--grpc-addr` metrics fallback or changing `src/data_plane.rs` frame wire format.
- Modifying any consensus/storage safety proof in `symbolics/formal/obligations.edn`.
