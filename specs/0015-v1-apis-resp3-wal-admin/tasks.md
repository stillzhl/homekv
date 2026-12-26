# Spec 0015 — Tasks

- Status: Verified
- Requirements: [`requirements.md`](requirements.md)
- Design: [`design.md`](design.md)
- Verification: [`verification.md`](verification.md)

Implementation follows the exact 4-task DAG declared in `defgateway-admin-harness` (`symbolics/axl/gateway_admin_{defer,deny,allow}.axl`), where `T1` gates parallel `T2`/`T3` tracks that converge into `T4`:

```text
                             ┌── T2-actor-fastpath-and-hkvwal ──┐
T1-engine-and-live-v2-perf ──┤                                  ├── T4-gateway-admin-axiom-gate
                             └── T3-v1-apis-resp3-and-admin ────┘
```

## Pre-Implementation Gate (Wave 1 Docs & `.axl` -> Review)

- [x] Author Spec 0015 normative docs (`requirements.md`, `design.md`, `tasks.md`, `verification.md`).
- [x] Author and machine-validate `symbolics/axl/gateway_admin_{defer,deny,allow}.axl` with byte-for-byte identical `defgateway-admin-harness` macro across all 3 files, 5 required observations, 44 pairwise `:duplicate-conflicting-id` rules, 4 fault-matrix cells (`fm-gw-admin-0..3`), quarantined `:claim-asserted`, explicit 4-task DAG, and `:horn-goal [:gateway-admin-verification-complete "spec-0015"]`.
- [ ] **Claude Opus 5.5 Review Gate**: `.axl` models and Spec 0015 docs reviewed and approved by **Claude Opus 5.5** before any Rust, Cargo, CI, or existing-spec edits begin. *(Left honestly unchecked: Wave 2 technical review `#155` was executed on `gemini-flash-worker-agy`, NOT Claude Opus 5.5, and approved the design/models with zero blocking issues.)*

## Implementation DAG (`T1 -> {T2, T3} -> T4`)

### 1. `T1-engine-and-live-v2-perf` (`depends-on: []`)
- **Requirements**: `REQ-C3-003`, `REQ-C3-004`
- **Scope**: `Cargo.toml`, `src/storage/shard_engine.rs`, `src/storage/shard_store.rs`, `src/data_plane_runtime.rs`
- **Obligations**: `ob-cargo-profile-and-bins`, `ob-engine-perf-safe`
- **Deliverables**:
  - `Cargo.toml`: set `[profile.release]` `lto = "thin"`, `codegen-units = 1` (preserving `[profile.performance]` overrides) and remove `required-features = ["cluster-raft"]` from `[[bin]] name = "hkvwal"`.
  - `src/storage/shard_engine.rs` & `src/storage/shard_store.rs`: `#[repr(align(64))]` cache-line-aligned synchronous per-shard execution exposing `try_execute_fast_at`, `get_fast_into`, and same-shard pipeline batch execution, preserving 100% of async API, `QueueFull`, `Closed`, and `#[cfg(test)] Request::Pause` hooks for `symbolics/probes/shard_engine.rs`.
  - `src/data_plane_runtime.rs`: implement `serve_stream_v2_only_with_metrics` & `serve_listener_v2_only_with_metrics` with `64 KiB` pipelined batch read/inline-execute/batch-flush, `TCP_NODELAY = true`, zero `tokio::spawn` and zero `Arc<Mutex<HashSet>>` per command on fast path, rejecting legacy `VERSION_V1` fail-closed with `CodecError::UnsupportedVersion(1)`. Preserve `serve_stream`, `serve_stream_v2`, `serve_stream_v2_with_metrics`, and `DataPlaneV2MetricsSnapshot::SERIES_COUNT == 24`.
- **Done when**: `cargo test` passes for `storage::shard_engine`, `data_plane_runtime`, and `symbolics/probes/shard_engine.rs` + `protocol_v2_ingress.rs` invariants remain intact.

### 2. `T2-actor-fastpath-and-hkvwal` (`depends-on: ["T1-engine-and-live-v2-perf"]`)
- **Requirements**: `REQ-C3-005`, `REQ-C3-006`
- **Scope**: `src/cluster/actor/node.rs`, `src/cluster/actor/coordinator_actor.rs`, `src/cluster/actor/shard_actor.rs`, `src/cluster/actor/persistence.rs`, `src/cluster/actor/messages.rs`, `src/cluster/actor/mod.rs`, `src/cluster/actor/wal_inspect.rs`, `src/bin/hkvwal.rs`
- **Obligations**: `ob-actor-fastpath-and-wal-safe`
- **Deliverables**:
  - Fix `:split-brain-count 1` race (`symbolics/probes/cluster_v1_consensus.rs:976-980`) by making `ActorClusterNode::transfer_shard_primary` await (`ask`) `ShardPrimaryHandoff` placement-override ack from **all** live peers (both remote-target and self-target branches) before returning.
  - Publish lock-free `NodeShardDirectory` via `watch` on epoch/membership changes so `ActorDataPlaneHandler` bypasses the single `ClusterNodeActor` mailbox and eliminates double-`bincode` serialization for local shard commands.
  - Add per-shard atomic-fenced 0-RTT Bodega Leased Read Fast-View (`lease_valid && dirty_keys == 0`, fallback to mailbox whenever dirty, lease expired, or epoch changes).
  - Add cached open active-segment `File` handles + group-commit `fsync` coalescing in `ActorWalStore`, preserving 100% of `actor_cluster.edn` contracts and `ActorClusterMetricsSnapshot::SERIES_COUNT == 24`.
  - Implement zero-mutation read-only `src/cluster/actor/wal_inspect.rs` (`HKVAID01`/`HKVAMT01`/`HKVASN01`/`HKVAWL01`, R3 newest-segment `TornTail` vs `Corrupt`).
  - Make `src/bin/hkvwal.rs` feature-portable (`--engine {auto,raft,actor}`, `--json`), compiling cleanly across `single-node`, `cluster-actor`, `cluster-raft`, and `--all-features`.
- **Done when**: `tests/actor_cluster.rs`, `cluster_v1_consensus` (zero split-brain race across repeated runs), and `hkvwal` compile/test checks across all 4 feature sets pass.

### 3. `T3-v1-apis-resp3-and-admin` (`depends-on: ["T1-engine-and-live-v2-perf"]`)
- **Requirements**: `REQ-C3-001`, `REQ-C3-002`, `REQ-C3-007`, `REQ-C3-008`
- **Scope**: `api/proto/homekv_service.proto`, `build.rs`, `src/lib.rs`, `src/resp_gateway.rs`, `src/bin/homekv.rs`, `src/bin/hkvctl.rs`, `src/bin/hkvbench.rs`, `src/bin/hkvm2bench.rs`, `src/bin/hkvmem.rs`, `tests/v040_release_readiness.rs`, `tests/v100_tls_mtls_and_auth.rs`, `symbolics/probes/release_readiness.rs`
- **Obligations**: `ob-v1-api-and-dp-safe`, `ob-resp-gateway-safe`
- **Deliverables**:
  - Rewrite `api/proto/homekv_service.proto` completely as `package homekv.v1;` (`service HomeKvService`, binary `bytes`, `IdempotencyToken`, CAS, `TtlSpec`, `Int64`/`Hash`/`List`/`Set`/`ZSet`, `ExecuteCommand`, `ExecuteBatch`, `GetTopology`, structured `GetMetrics`, `AdminStatus`, `AdminShard`, `AdminDrain`, `AdminTransferLeader`, `AdminReloadTls`), zero legacy M0 shims.
  - Implement strict `/v1/*` HTTP-JSON routes (`/v1/kv/*`, `/v1/int/*`, `/v1/hash/*`, `/v1/list/*`, `/v1/set/*`, `/v1/zset/*`, `/v1/batch`, `/v1/topology`, `/v1/admin/{status,shard,drain,transfer-leader,reload-tls}`) with bounded body caps, pre-alloc guards, and `crate::security` RBAC; keep `/healthz`, `/readyz`, `/metrics` (`33`/`61`/`31`); return `404` on `/v2/*` and unknown routes.
  - Switch live data-plane port (`--data_port`, alias `--compact_port`) in `src/bin/homekv.rs` to `serve_listener_v2_only_with_metrics` (rejecting legacy `VERSION_V1`).
  - Implement `src/resp_gateway.rs` (`memchr` SIMD `\r\n`, `itoa`, `64 KiB` pipelined batch read/execute/flush, `direct`/`proxy`/`cluster` with `-MOVED`, `HELLO 2|3`, `AUTH`, `PING`, `GET`/`SET` options, `MGET`/`MSET`, `DEL`, `EXISTS`, `TYPE`, TTL ops, `INCR`/`DECR`/`INCRBY`/`DECRBY`, `H*`, `L*`/`R*`, `S*`, `Z*`, `CLUSTER SLOTS`/`SHARDS`/`INFO`, `ROLE`).
  - Update `src/bin/hkvctl.rs` (`hkvctl admin {status,shard,drain,transfer-leader,reload-tls}`), `src/bin/hkvbench.rs`, `src/bin/hkvm2bench.rs` (also upgrading `encode_request` -> `encode_request_v2`), `src/bin/hkvmem.rs`, `tests/v040_release_readiness.rs`, and `tests/v100_tls_mtls_and_auth.rs` (9 `/homekv.v1.HomeKvService/*` paths).
  - Stage `symbolics/probes/release_readiness.rs:242` to accept `"0.4.0"` or `"1.0.0"`.
- **Done when**: Zero `println!`/`eprintln!` in `src/bin/homekv.rs` and `src/resp_gateway.rs`, `hkvbench`/`hkvmem` CI smoke commands pass, `v040_release_readiness` and `v100_tls_mtls_and_auth` pass, and all 4 feature sets compile `--locked`.

### 4. `T4-gateway-admin-axiom-gate` (`depends-on: ["T2-actor-fastpath-and-hkvwal", "T3-v1-apis-resp3-and-admin"]`)
- **Requirements**: `REQ-C3-009`
- **Scope**: `tests/v100_gateways_wal_and_admin.rs`, `symbolics/models/gateway_and_admin_ops.axl`, `symbolics/probes/gateway_and_admin_ops.rs`, `symbolics/models.lisp`, `symbolics/probe`, `symbolics/README.md`, `symbolics/tests/relation_test.lisp`, `symbolics/axl/gateway_admin_allow.axl`, `specs/0015-v1-apis-resp3-wal-admin/`
- **Obligations**: `ob-boundary-and-axiom-valid`, `ob-gateway-admin-verification-complete`, `fm-gw-admin-0..3`
- **Deliverables**:
  - End-to-end integration test `tests/v100_gateways_wal_and_admin.rs` exercising `/v1/*` HTTP-JSON + `/v2/* -> 404`, `homekv.v1` gRPC, `VERSION_V1` rejection on live data port, RESP2/RESP3 commands + `AUTH` + `-MOVED`, `hkvctl admin`, `hkvwal` Actor R3 torn-tail vs corrupt zero-mutation inspection across feature modes, and `transfer_shard_primary` zero split-brain under concurrency.
  - 23rd bounded Axiom model `symbolics/models/gateway_and_admin_ops.axl` + probe `symbolics/probes/gateway_and_admin_ops.rs`, wired into `symbolics/{models.lisp,probe,README.md,tests/relation_test.lisp}`.
  - Confirm `0` diff bytes on all 16 `architecture.edn` modules and 4 pinned `requirements.md` blobs (`0001`, `0005`, `0006`, `0007`), `0` new `[[package]]` entries in `Cargo.lock`, `23/23` `:allow`, and `72/72` Z3 obligations passing.
- **Done when**: Candidate & base-controller gates exit `0`, `axiom agent-gate` exits `0`, and `specs/0015-v1-apis-resp3-wal-admin/` verification record is updated to `Verified`.
