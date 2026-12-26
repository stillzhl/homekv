# Spec 0015 — Design

- Status: Review
- Requirements: [`requirements.md`](requirements.md)
- Tasks: [`tasks.md`](tasks.md)
- Verification: [`verification.md`](verification.md)

## 1. Architecture Summary

Checkpoint 3 layers four orthogonal tracks on top of the `origin/main` baseline (`13c37f6069c22cccab9986fbf5f67d949c2c2de0`) while keeping all 16 `symbolics/models/architecture.edn` modules (including `src/client.rs` and `src/data_model.rs`) and `src/data_plane.rs` completely untouched (`0` diff bytes):

1. **Engine & Live V2-Only Wire I/O (`T1`)**: Cache-line-aligned (`#[repr(align(64))]`) synchronous per-shard execution inside `ShardEngine`/`ShardStore`, `64 KiB` pipelined batch read/inline-execute/batch-flush in `serve_stream_v2_only_with_metrics` (rejecting legacy `VERSION_V1` fail-closed), `[profile.release]` `lto = "thin"` + `codegen-units = 1`, and un-gating `[[bin]] name = "hkvwal"`.
2. **`cluster-actor` Fast-Path, Race Fix & `hkvwal` Parity (`T2`)**: Synchronous all-live-peer acknowledgment in `ActorClusterNode::transfer_shard_primary`, lock-free `NodeShardDirectory` published over `watch`, atomic-fenced 0-RTT Bodega leased read fast-view with dirty/expired mailbox fallback, `ActorWalStore` active-segment fd cache + group-commit `fsync`, and read-only `wal_inspect.rs` + feature-portable `hkvwal`.
3. **Pure `/v1/*` APIs, `homekv.v1` gRPC, RESP2/RESP3 Gateway & Online Admin (`T3`)**: Complete `package homekv.v1` proto rewrite (zero legacy shims), strict `/v1/*` HTTP-JSON routes (`/v2/*` -> `404`), `src/resp_gateway.rs` SIMD RESP2/RESP3 server (`memchr` + `itoa`), `hkvctl admin` CLI, and `release_readiness.rs` `1.0.0` staging.
4. **End-to-End & Bounded Axiom Gate (`T4`)**: `tests/v100_gateways_wal_and_admin.rs` plus the 23rd bounded Axiom model `symbolics/models/gateway_and_admin_ops.axl` + `symbolics/probes/gateway_and_admin_ops.rs` (`23/23` `:allow`, `72/72` Z3).

## 2. Subtle Codebase Findings (Verified Against `13c37f6069c22cccab9986fbf5f67d949c2c2de0`)

| Area | Finding | Planned Resolution |
| --- | --- | --- |
| `tests/v100_tls_mtls_and_auth.rs` | Hardcodes 9 gRPC unary paths under `/homekv_service.HomeKvService/{Metrics,Get,Set}` (`lines 856-867, 1020-1024`). | Update all 9 paths to `/homekv.v1.HomeKvService/*` in `T3` so TLS/RBAC integration tests stay green. |
| `src/bin/hkvm2bench.rs` | Auto-discovered binary target under `src/bin/` (not listed in `Cargo.toml` `[[bin]]`). Uses `homekv_service` gRPC **and** calls legacy V1 `encode_request()` (`line 465`). | Migrate gRPC imports to `homekv.v1` and upgrade compact client requests to `encode_request_v2()` in `T3`. |
| `--compact_port` vs `--data_port` | `symbolics/probes/release_readiness.rs:463,688,763`, `tests/v040_release_readiness.rs`, and `tests/v100_tls_mtls_and_auth.rs` pass `--compact_port`. | Add `--data_port` as the canonical CLI flag while retaining `alias = "compact_port"` (and keeping `serve_listener_v2_only_with_metrics` bound to it) so `origin/main` base-controller probes keep passing untouched. |
| `run_placement` / `run_multiprocess_raft` | `src/bin/homekv.rs` currently starts a gRPC `HomeKvService` server only in `run_single` and `run_actor`, not in Raft modes. | Serve `/v1/*` HTTP-JSON on the HTTP listener across all 3 modes (`single`, `actor`, `raft`). Wire `homekv.v1` gRPC on `single` and `actor` (with Raft admin handled via `/v1/admin/*`, and optional gRPC binding left explicit if Raft exposes gRPC later). |
| `transfer_shard_primary` race | `src/cluster/actor/node.rs:937-947` uses fire-and-forget `pref.tell(... reply_to: None)` for non-target live peers; `967-980` (self-transfer) only asks `self.node_ref`. | Await `ask(... reply_to: Some(reply_to))` from **every** live peer (including non-target spectators and self-transfer peers) before returning from `transfer_shard_primary`. |
| `Cargo.toml` `[profile.performance]` | Inherits from `[profile.release]` (`lines 272-276`), explicitly overriding `lto = false` and `codegen-units = 256`. | Setting `lto = "thin"` and `codegen-units = 1` on `[profile.release]` leaves fast local `[profile.performance]` iteration unaffected. |
| `Cargo.lock` dependencies | `memchr = "2.5.0"` and `itoa = "1.0.11"` are already promoted in `Cargo.toml:68-69`. | Zero new `[[package]]` entries needed in `Cargo.lock` for `src/resp_gateway.rs`. |

## 3. Pure `/v1/*` HTTP-JSON API (`src/bin/homekv.rs`)

All routes share `MAX_HTTP_HEADER_BYTES = 8192`, a bounded body cap (e.g., `4 MiB`, returning `413 Payload Too Large` before allocating oversized buffers), UTF-8 / JSON validation (`400`), method checks (`405`), and RBAC enforcement via `crate::security::AuthConfig::authorize_http_request` when `--require_auth` is enabled (`401` / `403`).

| Route Prefix | Methods | Required Role | Behavior |
| --- | --- | --- | --- |
| `/healthz`, `/readyz` | `GET` | `ReadOnly` (when auth on) | Unchanged liveness/readiness JSON. |
| `/metrics` | `GET` | `ReadOnly` (when auth on) | Unchanged Prometheus exposition: `single=33`, `actor=61`, `raft=31` fixed series. |
| `/v1/kv/*` | `GET`, `PUT`/`POST`, `DELETE` | `ReadOnly` / `ReadWrite` | Binary/base64 or UTF-8 KV get/set (CAS `if_absent`, `if_present`, `if_version`, `ttl_ms`, `return_prev`), delete. |
| `/v1/int/*` | `POST` | `ReadWrite` | `incr`, `decr`, `incrby`, `decrby`. |
| `/v1/hash/*` | `GET`, `POST`, `DELETE` | `ReadOnly` / `ReadWrite` | Hash operations (`hget`, `hset`, `hdel`, `hlen`, `hgetall`, `hincrby`). |
| `/v1/list/*` | `GET`, `POST` | `ReadOnly` / `ReadWrite` | List operations (`lpush`, `rpush`, `lpop`, `rpop`, `llen`, `lrange`). |
| `/v1/set/*` | `GET`, `POST`, `DELETE` | `ReadOnly` / `ReadWrite` | Set operations (`sadd`, `srem`, `sismember`, `scard`, `smembers`). |
| `/v1/zset/*` | `GET`, `POST`, `DELETE` | `ReadOnly` / `ReadWrite` | Sorted-set operations (`zadd`, `zrem`, `zscore`, `zcard`, `zrange`, `zrangebyscore`). |
| `/v1/batch` | `POST` | `ReadWrite` | Bounded-size multi-command batch (with optional `idempotency_token` per op). |
| `/v1/topology` | `GET` | `ReadOnly` | Current placement epoch, shard ownership, and node endpoints. |
| `/v1/admin/status` | `GET` | `Admin` | Mode, version, readiness, draining flag, uptime, TLS/auth posture, structured counters. |
| `/v1/admin/shard` | `GET` | `Admin` | Query `?shard_id=<0..1023>` ownership, epoch, primary/leader, replica/voter set, key/metrics summary. |
| `/v1/admin/drain` | `POST` | `Admin` | Marks `draining = true` (flips `/readyz` to `503`); in `actor` mode invokes `drain_and_handoff()`. |
| `/v1/admin/transfer-leader` | `POST` | `Admin` | Transfers primary/leader for `{shard_id, target_node_id}` (`actor`: `transfer_shard_primary`; `raft`: placement transfer/handoff; `single`: `409 Conflict`/`501`). |
| `/v1/admin/reload-tls` | `POST` | `Admin` | Calls `reload_from_files()` via `spawn_blocking` across all `TlsServerAcceptor`s, preserving last known-good config on corrupt reload. |
| `/v2/*`, `*` | Any | — | Fail-closed **`404 Not Found`**. |

HTTP JSON endpoints dispatch to a backend-neutral internal `AdminAndDataDispatcher` wrapping `ShardStore`, `ActorDataPlaneHandler` / `ActorClusterNode`, or `PlacementNodeDataPlaneHandler` / `RaftMetricsTarget`. `src/bin/homekv.rs` keeps `0` `println!`/`eprintln!`.

## 4. Pure `homekv.v1` gRPC Service (`api/proto/homekv_service.proto`)

`api/proto/homekv_service.proto` is rewritten completely under `package homekv.v1;` with `service HomeKvService`:

- Keys and values are `bytes` (zero UTF-8 coercion).
- Shared types: `IdempotencyToken { uint64 client_id; uint64 seq_no; }`, `SetCondition` (`ALWAYS`, `IF_ABSENT`, `IF_PRESENT`, `IF_VERSION`, `IF_VALUE_EQ`), `DeleteCondition` (`ALWAYS`, `IF_VERSION`, `IF_VALUE_EQ`), `TtlSpec` (`KEEP`, `CLEAR`, `RELATIVE_MS`, `AT_MS`), `Command`, `CommandResponse`, `DataError`, `RouteRedirect`.
- Data RPCs: `ExecuteCommand` (covering KV, `Int64`, `Hash`, `List`, `Set`, `ZSet`, TTL, CAS, and idempotency), `ExecuteBatch`.
- Discovery & Telemetry RPCs: `GetTopology`, `GetMetrics` (structured counts matching backend snapshots without altering `/metrics` Prometheus lines).
- Admin RPCs (`PrincipalRole::Admin`): `AdminStatus`, `AdminShard`, `AdminDrain`, `AdminTransferLeader`, `AdminReloadTls`.
- `build.rs` continues compiling `api/proto/homekv_service.proto`; Rust modules use `tonic::include_proto!("homekv.v1")`.
- `hkvctl` gains `hkvctl admin {status,shard,drain,transfer-leader,reload-tls}` targeting `/v1/admin/*` (via `--metrics-addr` / HTTP(S) with bearer/mTLS) or `homekv.v1` gRPC (via `--grpc-addr`).
- `hkvbench`, `hkvm2bench`, and `hkvmem` migrate to `homekv.v1::ExecuteCommand`/`ExecuteBatch`/`GetMetrics`, preserving `.github/workflows/rust.yml` smoke CLI flags and output JSON schema.

## 5. Hyper-Speed Single-Node Engine & Strict V2-Only Data Plane

### 5.1 `ShardEngine` / `ShardStore` (`src/storage/{shard_engine,shard_store}.rs`)
- Each logical shard owns a `#[repr(align(64))]` cache-line-aligned slot (`SyncShardSlot`) holding a `parking_lot`-free `std::sync::Mutex<OwnerState>` (no extra crate dependency!) alongside atomic lifecycle and overload counters (`AtomicU8`, `AtomicU64`), eliminating false sharing between neighboring shards across CPU cores.
- Exposed zero-channel synchronous APIs on `ShardEngine` and `ShardStore`:
  - `try_execute_fast_at(&self, now_ms: u64, token: Option<IdempotencyToken>, op: DataCommand) -> ShardEngineResult<Result<DataResponse, DataError>>`
  - `get_fast_into(&self, key: &[u8], out: &mut Vec<u8>) -> ShardEngineResult<bool>` (reuses caller buffer, zero per-read value allocation)
  - `execute_batch_fast_at(&self, now_ms: u64, ops: &mut [(Option<IdempotencyToken>, DataCommand)], out: &mut Vec<Result<DataResponse, DataError>>)` (groups/runs under a single lock acquisition per shard)
- **Preservation contract**: Existing async `ShardEngine` actor task (`mpsc::Sender<Request>`), `QueueFull`, `Closed`, and `#[cfg(test)] Request::Pause` hooks remain functional and wired to the same `OwnerState` (`Arc<AlignedShardState>`). While `Pause` holds the shard state lock (or test pause gate), fast-path calls respect `Closed` and `WrongShard` invariants identically. (Specifically, keeping `Pause` holding a gate flag / lock ensures `symbolics/probes/shard_engine.rs` behaves identically with zero regressions.)

### 5.2 `serve_stream_v2_only_with_metrics` (`src/data_plane_runtime.rs`)
- Adds `serve_stream_v2_only_with_metrics` and `serve_listener_v2_only_with_metrics` (with `TCP_NODELAY = true` set on accepted sockets).
- Connection loop uses reusable `64 KiB` read and write buffers (`Vec<u8>` / `BytesMut`):
  1. Read available bytes into the `64 KiB` read buffer (bounded by `CodecLimitsV2::base.max_frame`).
  2. Parse every complete frame in the buffer:
     - If `prefix.version == VERSION_V1`: increment `v1_frames_rejected` & `unsupported_version_errors`, emit correlated `Status::UnsupportedVersion` if possible, and fail closed returning `Err(RuntimeError::Codec(CodecError::UnsupportedVersion(1)))`.
     - If `prefix.version != VERSION_V2`: increment `unknown_version_frames_rejected` & `unsupported_version_errors`, fail closed with `CodecError::UnsupportedVersion(other)`.
  3. Execute ready frames inline (zero `tokio::spawn` and zero `Arc<Mutex<HashSet<u64>>>` per command on the fast path; duplicate in-flight tracking uses a lightweight stack/inline single-task check only when frames overlap asynchronously, or a small linear array when pipelined inline — wait: for inline sequential batch execution within one task, there are never two concurrently in-flight frames with the same `request_id` unless the handler yields, and if batching returns immediately in order, every frame finishes before the next starts or duplicate IDs within the same batch are checked with a tiny inline scan without `Arc<Mutex<HashSet>>`!).
  4. Encode responses sequentially into the reusable `64 KiB` write buffer and perform one batched `write_all` + `flush` per read batch.
- Preserves internal `serve_stream`, `serve_stream_v2`, `serve_stream_v2_with_metrics`, and `DataPlaneV2MetricsSnapshot::SERIES_COUNT == 24` untouched for `symbolics/probes/protocol_v2_ingress.rs`.

## 6. `cluster-actor` Fast-Path, Race Fix & `ActorWalStore` Throughput

### 6.1 `transfer_shard_primary` Synchronous Peer-Ack Fix
```mermaid
sequenceDiagram
    participant Caller
    participant Source as Source Node (self)
    participant Target as Target Node
    participant Peers as All Other Live Peers

    Caller->>Source: transfer_shard_primary(shard, target)
    Source->>Target: Fetch/InstallShardSnapshot (if remote) + Joint reconfig if non-voter
    Note over Source: Sleep ceil(L + DELTA) lease guard
    Source->>Source: ask ShardPrimaryHandoff(epoch, target, voters)
    Source->>Target: ask ShardPrimaryHandoff(epoch, target, voters) [fence takeover]
    par All remaining live peers
        Source->>Peers: ask ShardPrimaryHandoff(epoch, target, voters)
        Peers-->>Peers: publish_placement(epoch, override=target) + StepDownPrimary
        Peers-->>Source: ReplicaAckWire(ok=true)
    end
    Source-->>Caller: Ok(()) — every live peer now sees primary == target
```
- Wait: both the remote-target branch (`src/cluster/actor/node.rs:937-947`) AND the self-target branch (`967-980`) MUST await `ask` acknowledgments from all live peers (fail-closed error if any live peer rejects or times out) so spectator nodes cannot observe the stale pre-transfer primary after `transfer_shard_primary` returns.

### 6.2 Lock-Free `NodeShardDirectory`
- `ClusterNodeActor` publishes `Arc<NodeShardDirectory>` via `tokio::sync::watch` whenever `publish_placement` updates membership, peers, or `primary_overrides`.
- `NodeShardDirectory` holds:
  - `placement: Arc<ShardPlacementTable>`
  - `host: ActorRef<HostEnvelope<u16, ShardReplicaCommand>>`
  - `peers: BTreeMap<ClusterNodeId, ActorRef<ClusterWireMessage>>`
  - `lease_views: Arc<[Arc<ShardLeaseFastView>; LOGICAL_SHARD_COUNT]>` (allocated lazily or flat array)
- `ActorDataPlaneHandler` resolves local ownership directly from `directory_rx.borrow()` and dispatches typed `ShardReplicaCommand` messages directly to `directory.host`, bypassing `ClusterNodeActor`'s single mailbox and eliminating `bincode::serialize(&op)` / `deserialize` on local shard commands (serializing only when forwarding across remote peers!).

### 6.3 0-RTT Bodega Leased Read Fast-View
- Each `ShardLeaseFastView` uses atomic metadata (`epoch: AtomicU64`, `lease_until_ms: AtomicU64`, `dirty_count: AtomicU64`, `valid: AtomicBool`) paired with a read-mostly snapshot/table (`std::sync::RwLock<BTreeMap<Vec<u8>, EntryRecord>>` or immutable `Arc` updated on commit/apply when dirty drains).
- Fast-path read eligibility check (for read-only `Get`/collection reads under `ReadConsistency::Linearizable` or `LocalOne`):
  1. `valid.load(Acquire)` is `true`
  2. `epoch.load(Acquire) == expected_epoch`
  3. `now_ms < lease_until_ms.load(Acquire)` (strict inequality, zero drift slack)
  4. `dirty_count.load(Acquire) == 0`
  5. Re-verify `epoch` and `dirty_count == 0` after reading (seqlock-style check) to eliminate TOCTOU races with concurrent writes.
- If ANY condition fails (dirty key in flight, lease expired, epoch changed, passivation), fall back immediately to the `ShardReplicaActor` mailbox path (preserving Bodega dirty-slot holding and `0` stale reads).

### 6.4 `ActorWalStore` Cached Active-Segment fd & Group-Commit Coalescing
- `StreamEntry` caches `active_file: Option<(u64, File)>` for the current open active segment (re-opened on segment rollover or recovery, dropped on close/compaction).
- Concurrent appends targeting the WAL coalesce via a lightweight group-commit queue/coordinator so multiple batches written concurrently share a single `sync_data()` (and `meta.bin` atomic rename + dir sync when `fsync = true`) without returning `Ok(())` to any caller until its batch frame AND updated `meta.bin` are durably persisted.
- Preserves 100% of `actor_cluster.edn` invariants (torn-tail recovery, sealed-segment fail-closed corruption, dedup replay, `ActorClusterMetricsSnapshot::SERIES_COUNT == 24`, `ActorWalStatsSnapshot` 8 series).

## 7. Feature-Portable `hkvwal` Actor Parity (`src/cluster/actor/wal_inspect.rs`, `src/bin/hkvwal.rs`)

- `src/cluster/actor/wal_inspect.rs` (zero-mutation, read-only, never calls `remove_file`, `set_len`, `write`, or `create`):
  - Walks either a single stream directory (`id.bin` present) or an `ActorWalStore` root (`streams/<bucket>/<slot>/`).
  - Validates 20-byte header (`MAGIC (8B) | BODY_LEN (u32 LE) | XXH3_64 (u64 LE)`) for:
    - `id.bin` (`HKVAID01`)
    - `meta.bin` (`HKVAMT01`)
    - `snapshot.dat` (`HKVASN01`)
    - `wal_<seg:016x>.log` (`HKVAWL01`)
  - Exact R3 classification:
    - `TornTail`: truncated header/body strictly at EOF of the **newest** active WAL segment (with no prior corruption, no sealed-segment truncation, no sequence gap, and valid prefix covering `compacted_up_to..`).
    - `Corrupt`: torn tail in any **sealed** non-newest segment, truncated acknowledged prefix (`< meta.acked_next_seq_no`), bad magic, oversize body (`> 256 MiB`), XXH3-64 mismatch on any complete frame, sequence gap, snapshot ahead of durable WAL head, invalid UTF-8 in `id.bin`, corrupt `meta.bin`/`snapshot.dat`/`id.bin`, or malformed WAL filename.
    - Reports orphan `*.tmp` staging files and `orphan_segments` without deleting them.
- `src/bin/hkvwal.rs`:
  - Removes `required-features = ["cluster-raft"]` from `Cargo.toml`.
  - Adds `--engine {auto,raft,actor}` (default `auto`: detects `HKVAID01`/`streams` vs Raft `HKVMTA01`/`HKVWAL01` markers; fails closed on ambiguous or unsupported engine).
  - Supports `--json` and plain text output with exit codes `0` (`ok` / `torn_tail`), `2` (`corrupt`), `1` (usage / I/O / engine not compiled in).
  - Compiles cleanly under `single-node`, `cluster-actor`, `cluster-raft`, and `--all-features`.

## 8. SIMD Multi-Core RESP2/RESP3 Gateway (`src/resp_gateway.rs`)

- **Framing**: `memchr::memchr(b'\r', buf)` SIMD scan for `\r\n` boundaries + `itoa::Buffer` zero-alloc integer replies (`:N\r\n`, `$N\r\n`, `*N\r\n`), reusable `64 KiB` read/write buffers per connection, `TCP_NODELAY = true`, inline batch execution & single flush per read batch, bounded frame/arg/bulk caps (preventing OOM DoS).
- **Modes** (`--resp_port`, `--resp_mode {direct,proxy,cluster}`):
  - `direct`: binds directly in-process to `ShardStore`, `ActorDataPlaneHandler`, or `PlacementNodeDataPlaneHandler` (zero loopback hop).
  - `proxy`: forwards commands through `HomeKvClient` (supporting TLS/auth configuration).
  - `cluster`: checks local shard ownership via topology/route judge and emits `-MOVED <hash_slot> <host:port>\r\n` when owned remotely (mapping HomeKV shard/key hash consistently for `CLUSTER SLOTS`/`CLUSTER SHARDS`).
- **Protocol & Commands**:
  - `HELLO 2|3` (negotiating RESP2 array/null vs RESP3 map/nil/bool/double/push framing, optional inline `AUTH`), `AUTH`, `PING`.
  - Strings/Keys/TTL: `GET`, `SET` (`NX`, `XX`, `EX`, `PX`, `GET`), `MGET`, `MSET`, `DEL`, `EXISTS`, `TYPE`, `EXPIRE`, `PEXPIRE`, `TTL`, `PTTL`, `PERSIST`.
  - Counters: `INCR`, `DECR`, `INCRBY`, `DECRBY`.
  - Hashes (`H*`), Lists (`L*`/`R*`), Sets (`S*`), Sorted Sets (`Z*`).
  - Discovery: `CLUSTER SLOTS`, `CLUSTER SHARDS`, `CLUSTER INFO`, `ROLE`.
- **Security**: When `--require_auth` is enabled, unauthenticated connections may only execute `HELLO` (without skipping auth check), `AUTH`, and `PING`; all data/cluster commands fail closed with `-NOAUTH Authentication required.\r\n` or `-NOPERM ...` based on `PrincipalRole`. Zero `println!`/`eprintln!`.

## 9. Release Readiness Staging (`symbolics/probes/release_readiness.rs`)

- Update line 242 from:
  ```rust
  let cargo_version_ok = pkg.contains("version = \"0.4.0\"");
  ```
  to:
  ```rust
  let cargo_version_ok = pkg.contains("version = \"0.4.0\"") || pkg.contains("version = \"1.0.0\"");
  ```
- Leaves `Cargo.toml` version at `"0.4.0"` during Checkpoint 3 so Checkpoint 4 can bump cleanly to `"1.0.0"`.
