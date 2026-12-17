# Spec 0009 — Compact Data Plane v2 & Ergonomic Shard-Aware `HomeKvClient` Rust SDK Design

- Status: Accepted
- Requirements: [`requirements.md`](requirements.md)
- Dependency: Spec 0008 Verified ([`docs/m8-verification-evidence.md`](../../docs/m8-verification-evidence.md), `#115`, `840c714d1105056b584149751cadb17a02032a0b`)
- Tracking issue: #128

## 1. Architecture and Component Boundaries (`REQ-P2-BASE-001`, `REQ-P2-BASE-002`, `REQ-P2-BASE-003`)

Spec 0009 builds a zero-duplication layered architecture atop Verified Spec 0004 (`data_plane`, `data_plane_runtime`, `data_plane_adapter`), Verified Spec 0006 (`placement`, `routing`, `placement_node`), and Verified Spec 0008 (`data_model`, `ReplicatedDataRuntime` in `raft.rs`), preserving the 1,024-shard `XXH3_64(key) & 1023` single-shard atomicity contract:

```text
Caller Application (Rust async)
  │  client.set("k", "v").nx().ttl(...).send()  |  client.counter("c").incr()
  ▼
HomeKvClient (`src/client.rs`)
  ├── KvEncode / KvDecode + Fluent Builders & Typed Handles (Bytes, Int64, Hash, List, Set, ZSet)
  ├── IdempotencySession (default client_id + monotonic seq_no per non-idempotent op)
  ├── RetryEngine + Monotonic ShardRouteCache (Clock + SeededRng backoff jitter)
  ├── ConnectionMultiplexer (persistent TCP_NODELAY / pooled streams, request_id correlation)
  └── Arc<dyn ClientTransport>
        ├── TcpClientTransport (production async Tokio TCP streams)
        └── SimClientTransport (TigerBeetle-style DST fault/delay/disconnect simulator)
  │
  │  Compact Frame Wire (MAGIC=0x484b, VERSION_V1=1 | VERSION_V2=2, big-endian)
  ▼
Server Data Plane Runtime (`src/data_plane_runtime.rs` + `src/data_plane.rs`)
  ├── Dual-version frame reader/writer (`serve_listener_v2`, `serve_stream_v2`)
  │     ├── VERSION_V1 -> legacy `RequestHandler` (unchanged M2 behavior)
  │     └── VERSION_V2 -> `RequestHandlerV2`
  │
  ├── Local Ingress (`ShardRequestHandler` in `src/data_plane_adapter.rs`)
  │     └── key->shard validation -> `CommittedRouteResolver` -> `ShardStore::try_execute_at`
  │
  ├── Single-Group Replicated Ingress (`ReplicatedShardRequestHandler` in `src/raft_data_plane.rs`)
  │     ├── v1 `execute_get` / `execute_write` (M3 ASTs 100% preserved)
  │     └── v2 `execute_v2` / `execute_data_v2` -> `ReplicatedDataRuntime::execute`
  │
  └── Multi-Group Ingress (`PlacementNodeIngress` in `src/raft_data_plane.rs` / `src/placement_node.rs`)
        ├── `TopologyQuery` -> committed `PlacementCatalog` + advisory `group_leader` hints
        └── `Data(DataCommand)` -> key->shard check -> `CommittedRouteResolver`
                                 -> shard `ReplicatedDataRuntime::execute(token, op)`
                                 -> leader / voter `RouteRedirect` on `NotLeader`
```

### 1.1 Axiom / Nomos Dependency Firewall (`REQ-P2-BASE-004`, `REQ-P2-INGRESS-005`)

Per HomeKV's Axiom/Nomos architectural contract (`symbolics/models/architecture.edn`, `symbolics/models/structure.edn`):
1. `src/data_model.rs` MUST remain a strict leaf module (`:imports #{}`). None of `data_plane`, `data_plane_runtime`, `raft_data_plane`, `placement_node`, or `client` may be imported by `data_model.rs`.
2. `ReplicatedShardRequestHandler::{execute_get, execute_write}` in `src/raft_data_plane.rs` MUST remain **AST-identical** (`symbolics/models/structure.edn` ordinals unchanged). All v2 single-group and multi-group ingress methods live in sibling `execute_v2`, `execute_data_v2`, `PlacementNodeDataPlaneHandler`, or `RequestHandlerV2` implementations.
3. `HomeKvStateMachine::install_snapshot` in `src/raft.rs` remains untouched (`REQ-DM-SNAP-003`).
4. In `M9-T2`, `symbolics/models/architecture.edn` is updated cleanly in sync to authorize:
   - `raft_data_plane`: `#{"data_model" "data_plane" "data_plane_runtime" "placement" "placement_raft" "raft" "routing" "storage" "openraft"}` (or narrower subset needed, with zero `honey_bees` and zero `raft_storage`);
   - `placement_node`: add `"data_model"`, `"data_plane"`, `"data_plane_runtime"`, `"raft_data_plane"` when exposing integrated Data Plane v2 ingress and `TopologyProvider` while keeping `raft_storage` restricted strictly to `placement_node`.
   - `src/client.rs` (checked if added to `architecture.edn` or kept cleanly layered above `data_model`, `data_plane`, `routing`, `storage` — zero `raft`, zero `raft_storage`, zero `honey_bees`, zero `openraft`).

## 2. Compact Data Plane v2 Wire Format (`REQ-P2-WIRE-001`..`006`)

All fixed-width integers are **network byte order (big-endian)** (`REQ-M2-PROTO-003`). Strings are UTF-8 validated (`RouteRedirect::endpoint_hint`, `TopologyNodeInfo`, `DataError` messages); all keys, values, hash fields/values, list elements, set members, and zset members are length-delimited arbitrary byte slices (`u32` length prefix, `REQ-P2-WIRE-005`).

### 2.1 Shared 12-byte Frame Prefix (`REQ-P2-WIRE-001`)

```text
Offset  Size  Field        Value / Constraint
0       2     magic        0x484b ("HK")
2       1     version      1 = VERSION_V1 (existing M2), 2 = VERSION_V2 (this spec)
3       1     kind         1 = FrameKind::Request, 2 = FrameKind::Response
4       2     flags        0 (non-zero rejected with CodecError::ReservedBits)
6       4     payload_len  byte length following the 12-byte prefix
10      2     reserved     0 (non-zero rejected with CodecError::ReservedBits)
```

**Version Coexistence Rule (`REQ-P2-BASE-003`, `REQ-P2-WIRE-001`)**:
- Legacy `data_plane::{decode_prefix, decode_request, decode_response}` and `data_plane_runtime::{serve_listener, serve_stream}` keep `version == 1` strict enforcement unchanged so all Verified M2 tests (including tests verifying that `version = 2` fails on v1-only endpoints) continue passing unmodified.
- New v2/dual-version entry points (`decode_prefix_versioned`, `encode_request_v2`, `decode_request_v2`, `encode_response_v2`, `decode_response_v2`, `serve_listener_v2`, `serve_stream_v2`) accept `VERSION_V1 = 1` and `VERSION_V2 = 2` on the same TCP stream, dispatching each frame according to its `version` byte and encoding the response using that same frame version. Any `version` outside `{1, 2}` returns `CodecError::UnsupportedVersion(version)`.

### 2.2 v2 Request Envelope (`REQ-P2-WIRE-002`)

```text
[12B Prefix: version = 2, kind = Request(1)]
[8B  request_id: u64]            // MUST be != 0 (ZeroRequestId)
[2B  shard_id: u16]              // MUST be <= 1023 (InvalidShardId); MUST be 0 for TopologyQuery
[2B  req_flags: u16]             // bit 0 (0x0001): HAS_IDEMPOTENCY_TOKEN; bits 1..15 MUST be 0
[if HAS_IDEMPOTENCY_TOKEN:]
  [8B client_id: u64]
  [8B seq_no: u64]
[1B  payload_kind: u8]           // 1 = DataCommand, 2 = TopologyQuery
[Payload bytes...]
```

- **`payload_kind = 1` (`DataCommand`)**:
  - `[1B opcode: u8]` followed by explicit opcode-specific fields (see §2.4).
- **`payload_kind = 2` (`TopologyQuery`)**:
  - `[1B has_min_epoch: u8]` (`0` or `1`; others rejected as malformed)
  - `[if has_min_epoch == 1: 8B min_epoch: u64]`
  - Frame `shard_id` MUST be `0` and `HAS_IDEMPOTENCY_TOKEN` MUST be `0` (else `CodecError::InvalidOperationFlags` / `MalformedRequest`).

### 2.3 v2 Response Envelope & `Status` Table (`REQ-P2-WIRE-003`)

```text
[12B Prefix: version = 2, kind = Response(2)]
[8B  request_id: u64]            // MUST be != 0
[2B  status: u16]                // 0..=10
[2B  resp_flags: u16]            // 0 (non-zero rejected with InvalidResponseFlags)
[1B  payload_kind: u8]           // 0 = Empty, 1 = DataResponse, 2 = DomainError, 3 = RouteRedirect, 4 = TopologySnapshot
[Payload bytes...]
```

| `Status` code | Name | Valid `payload_kind` in v2 | Semantics |
|---|---|---|---|
| `0` | `Ok` | `1` (`DataResponse`) or `4` (`TopologySnapshot`) | Operation or topology query succeeded |
| `1` | `NotFound` | `0` (`Empty`) or `1` (`DataResponse`) | Preserved v1 status (v2 `Get` normally returns `Ok + OptBytes(None)`) |
| `2` | `WrongShard` | `0` (`Empty`) | Key hash `shard_for_key(key) != shard_id` |
| `3` | `StaleRouteOrNotOwner` | `3` (`RouteRedirect`) or `0` (`Empty`) | Non-voter or non-leader; includes `RouteRedirect` hint |
| `4` | `Overloaded` | `0` (`Empty`) | Connection/shard/Raft admission saturated |
| `5` | `ClosedOrUnavailable` | `0` (`Empty`) | Uninitialized catalog, closed shard, or quorum/consensus unavailable |
| `6` | `MalformedRequest` | `0` (`Empty`) | Syntactically invalid or disallowed request shape |
| `7` | `UnsupportedVersion` | `0` (`Empty`) | Frame protocol version unsupported |
| `8` | `InternalError` | `0` (`Empty`) | Unexpected internal error |
| `9` | `DuplicateInflightRequestId` | `0` (`Empty`) | Active `request_id` collided on same connection |
| `10` | `DomainError` | `2` (`DomainError(DataError)`) | Deterministic Data Model v2 domain rejection |

`Status::try_from_v1(u16)` (used by v1 `decode_response`) rejects `10` (`CodecError::InvalidStatus(10)`), preserving v1 compatibility (`REQ-P2-BASE-003`). `Status::try_from(u16)` / `Status::try_from_v2(u16)` supports `0..=10`.

### 2.4 Compact Opcode & Type Wire Mapping (`REQ-P2-WIRE-002`, `REQ-P2-WIRE-004`, `REQ-P2-WIRE-005`, `REQ-P2-WIRE-006`)

To avoid `bincode` schema fragility and untrusted `Vec::with_capacity` allocations, every `DataCommand`, `DataResponse`, `DataError`, `RouteRedirect`, and `TopologySnapshot` encodes with explicit tag bytes and big-endian lengths:

1. **`DataCommand` opcodes (`u8`)**:
   - `0x01` `Get`, `0x02` `GetWithMeta`, `0x03` `Inspect`, `0x04` `Set(condition, ttl, return_prev, key, value)`, `0x05` `GetSet(key, value)`, `0x06` `Append(key, suffix)`, `0x07` `StrLen(key)`, `0x08` `Del(condition, return_prev, key)`, `0x09` `Exists(key)`, `0x0A` `Type(key)`.
   - `0x10` `GetInt`, `0x11` `Incr`, `0x12` `Decr`, `0x13` `IncrBy(delta: i64)`, `0x14` `DecrBy(delta: i64)`.
   - `0x20` `HSet(entries)`, `0x21` `HGet(field)`, `0x22` `HmGet(fields)`, `0x23` `HDel(fields)`, `0x24` `HGetAll`, `0x25` `HLen`, `0x26` `HExists(field)`, `0x27` `HIncrBy(field, delta: i64)`.
   - `0x30` `LPush(values)`, `0x31` `RPush(values)`, `0x32` `LPop(count: u32)`, `0x33` `RPop(count: u32)`, `0x34` `LIndex(index: i64)`, `0x35` `LRange(start: i64, stop: i64)`, `0x36` `LLen`.
   - `0x40` `SAdd(members)`, `0x41` `SRem(members)`, `0x42` `SIsMember(member)`, `0x43` `SMembers`, `0x44` `SCard`.
   - `0x50` `ZAdd(ZAddOptions bitmask, items: Vec<(TotalF64, member)>)`, `0x51` `ZIncrBy(delta: f64, member)`, `0x52` `ZRem(members)`, `0x53` `ZScore(member)`, `0x54` `ZRank(member)`, `0x55` `ZRevRank(member)`, `0x56` `ZRange(start: i64, stop: i64)`, `0x57` `ZRevRange(start: i64, stop: i64)`, `0x58` `ZRangeByScore(min, max, offset: u64, count: Option<u64>)`, `0x59` `ZRevRangeByScore(max, min, offset: u64, count: Option<u64>)`, `0x5A` `ZCard`.
   - `0x60` `Expire(seconds: i64)`, `0x61` `PExpire(ms: i64)`, `0x62` `ExpireAt(unix_secs: i64)`, `0x63` `PExpireAt(unix_ms: i64)`, `0x64` `Persist`, `0x65` `Ttl`, `0x66` `PTtl`.
2. **Helper encodings**:
   - `SetCondition`: `0=Always`, `1=IfAbsent`, `2=IfPresent`, `3=IfVersion(u64)`, `4=IfValueEq(u32 len + bytes)`.
   - `DeleteCondition`: `0=Always`, `1=IfVersion(u64)`, `2=IfValueEq(u32 len + bytes)`.
   - `TtlSpec`: `0=Keep`, `1=Clear`, `2=RelativeMs(u64)`, `3=AbsoluteMs(u64)`.
   - `ZAddOptions`: `u8` bitmask (`NX=1, XX=2, GT=4, LT=8, CH=16`, bits 5..7 MUST be `0`). Note: wire decode validates `ZAddOptions::validate()` or defers logical option rejection cleanly? Wait: if `ZAddOptions` has valid bitmask bits (`0..=31`), `ZAddOptions::validate()` can run either in domain execution (`DataError::InvalidArgument`) or codec — keeping bitmask check in codec (`InvalidOperationFlags`) and semantic combinations (`NX && XX`) cleanly returning `DataError::InvalidArgument` preserves exact Spec 0008 error behavior (`InvalidArgument`)!
   - `TotalF64`: 8-byte IEEE-754 big-endian `f64::to_bits()`. On decode, `TotalF64::new(f64::from_bits(bits))` rejects `NaN` / `±inf` (returning `CodecError::NonFiniteScore`) and canonicalizes `-0.0` -> `+0.0`. For `ZIncrBy { delta: f64, .. }`, finite validation or pass-through to `DataError::InvalidArgument` on non-finite `delta` preserves Spec 0008 `DataError::InvalidArgument` parity while rejecting malformed wire floats safely.
   - `ScoreBound`: `0=Unbounded`, `1=Inclusive(TotalF64)`, `2=Exclusive(TotalF64)`.
3. **`DataResponse` tags (`u8`)**:
   `0x01 OptBytes`, `0x02 BytesWithMeta`, `0x03 Entry`, `0x04 Mutation(MutationResult)`, `0x05 PrevValue`, `0x06 Uint`, `0x07 OptUint`, `0x08 Int`, `0x09 OptInt`, `0x0A Bool`, `0x0B OptType`, `0x0C OptBytesList`, `0x0D BytesList`, `0x0E FieldValues`, `0x0F Score`, `0x10 OptScore`, `0x11 ScoredMembers`.
   And `DataValue` tags (`0..=5`) for `MutationResult.prev_value` / `EntryRecord` (`Bytes`, `Int64`, `Hash`, `List`, `Set`, `ZSet`).
4. **`DataError` tags (`u8`)**:
   `0x01 WrongType`, `0x02 IntegerOverflow`, `0x03 LimitExceeded(msg)`, `0x04 InvalidArgument(msg)`, `0x05 IdempotencyConflict`, `0x06 IdempotencyWindowExpired`, `0x07 StructuralCorruption(msg)`.
5. **`RouteRedirect` v2 payload (`payload_kind = 3`)**:
   `[2B format_version=1][8B route_epoch][1B has_leader][opt 8B leader_hint][1B has_endpoint][opt u32 len + UTF-8 endpoint_hint]`.
6. **`TopologySnapshot` v2 payload (`payload_kind = 4`)**:
   `[16B cluster_id][8B placement_epoch][u32 node_count]{node_id:u64, data_endpoint:str, failure_domain:str}*[u32 shard_count]{shard_id:u16, voters:[u64;3], desired_leader:u64, has_leader:u8, opt leader_hint:u64, epoch:u64}*`.

### 2.5 Pre-allocation Safety & `CodecLimits` (`REQ-P2-WIRE-004`, `REQ-P2-BASE-006`)

Existing `CodecLimits` struct fields (`max_frame`, `max_key`, `max_value`, `max_batch_mutations`, `max_batch_payload`) remain untouched so existing v1 struct literals compile unchanged. A companion `CodecLimitsV2` wraps `CodecLimits` plus `max_command_elements: usize` (default `10_000`), `max_response_elements: usize` (default `1_000_000`), `max_topology_nodes: usize` (default `1_024`), `max_topology_shards: usize` (default `1_024`), and `From<CodecLimits>`.
Every decoder rule:
- `decode_prefix*` checks `total <= limits.max_frame` before reading/allocating frame storage.
- Every slice read (`bytes(len)`) checks `len <= cursor.remaining().len()` and `len <= max_key / max_value` **before** `.to_vec()`.
- Every repeated vector (`entries`, `fields`, `members`, `items`, `nodes`, `shards`) checks `count <= limits.max_command_elements` (or topology/response cap) AND `Vec::with_capacity(count.min(cursor.remaining().len()))` so a malicious 4-byte count (`0xFFFF_FFFF`) in a 100-byte frame can NEVER allocate gigabytes.
- `cursor.finish()` enforces zero trailing bytes (`CodecError::TrailingBytes`).

## 3. Data Plane v2 Ingress & Multi-Group `PlacementNode` Serving (`REQ-P2-INGRESS-*`)

### 3.1 Dual-Version Runtime (`src/data_plane_runtime.rs`)

```rust
#[async_trait]
pub trait RequestHandlerV2: Send + Sync + 'static {
    async fn handle_v2(&self, request: RequestV2) -> HandlerResponseV2;
}
```
`serve_stream_v2` / `serve_listener_v2`:
- Acquires bounded in-flight `Semaphore` permit BEFORE reading next frame (`REQ-M2-BP-001`).
- Reads 12-byte prefix via `decode_prefix_any(&prefix, limits_v2)`:
  - `version == 1` -> decodes `Request`, dispatches to v1 handler, encodes `Response` (v1).
  - `version == 2` -> decodes `RequestV2`, dispatches to `RequestHandlerV2`, encodes `ResponseV2` (v2).
- Tracks `active_request_ids` to reject simultaneous duplicate `request_id`s on the connection with `Status::DuplicateInflightRequestId` (`REQ-M2-PIPE-004`), and bounds outgoing response queue via `mpsc::channel(response_queue_capacity)` (`REQ-M2-BP-003`).
- Increments `DataPlaneV2Metrics` (`v1_frames_total`, `v2_frames_total`, `requests_total`, `topology_queries_total`, `redirects_sent_total`, `not_leader_redirects_total`, `domain_errors_total`, `active_connections`, `in_flight_requests`).

### 3.2 Local & Single-Group Replicated Ingress (`REQ-P2-INGRESS-001`, `REQ-P2-INGRESS-002`, `REQ-P2-INGRESS-003`, `REQ-P2-INGRESS-005`)

1. **`ShardRequestHandler`** (`src/data_plane_adapter.rs`):
   - Validates `shard_for_key(op.key()).as_u16() == request.shard_id` FIRST (`Status::WrongShard`).
   - Rejects `TopologyQuery` on single-store local handler with `Status::ClosedOrUnavailable` (or returns configured local single-node snapshot if a `TopologyProvider` is attached).
   - Consults `CommittedRouteResolver` (`Redirect -> StaleRouteOrNotOwner + RouteRedirect`, `Unavailable -> ClosedOrUnavailable`) or `RouteHintProvider`.
   - Calls `self.store.try_execute_at(request.shard_id, clock.now_ms(), request.token, op).await` (or `try_execute_on_shard` with explicit `shard_id` + `clock` + `token`), returning `Ok(resp) -> Ok + Data(resp)`, `Err(data_err) -> DomainError(data_err)`, `Err(engine_err) -> status_for_engine_error(engine_err)`.
2. **`ReplicatedShardRequestHandler`** (`src/raft_data_plane.rs`):
   - Leaves `execute_get` and `execute_write` completely untouched (`REQ-P2-BASE-004`).
   - Adds optional `ReplicatedDataRuntime` (or builds it from `raft`, `state_machine`, `clock`) and sibling `execute_v2(&self, request: RequestV2) -> HandlerResponseV2`:
     - Validates `shard_for_key(op.key()).as_u16() == self.shard_id && request.shard_id == self.shard_id` (`Status::WrongShard`).
     - Acquires bounded admission semaphore (`self.try_admit()`, returning `Status::Overloaded` when full).
     - For mutating commands (`!op.is_read_only()`), detaches the `ReplicatedDataRuntime::execute(token, op)` task onto `tokio::spawn` holding the admission permit (`REQ-M2-PIPE-005`) so client socket closure cannot drop an admitted consensus proposal.
     - For read-only commands (`op.is_read_only()`), calls `ReplicatedDataRuntime::execute(None, op)` directly (which runs `ensure_linearizable()`, checks `needs_expiry_barrier`, commits `ExpireBatch` if expired in leader clock, and returns linearizable read data, `REQ-DM-TTL-002`).
     - Maps `ReplicatedDataError`:
       - `Ok(resp)` -> `Status::Ok` + `ResponsePayloadV2::Data(resp)`
       - `Err(ReplicatedDataError::Data(err))` -> `Status::DomainError` + `ResponsePayloadV2::DomainError(err)`
       - `Err(ReplicatedDataError::NotLeader { leader_hint })` -> `Status::StaleRouteOrNotOwner` + `ResponsePayloadV2::Redirect(RouteRedirect { format_version: 1, route_epoch: committed_epoch, leader_hint, endpoint_hint })`
       - `Err(ReplicatedDataError::Consensus(_))` -> `Status::ClosedOrUnavailable` (or `StaleRouteOrNotOwner` if leadership was lost).

### 3.3 Multi-Group `PlacementNode` Data Plane v2 Ingress & `TopologyProvider` (`REQ-P2-INGRESS-003`, `REQ-P2-INGRESS-004`)

In `PlacementNode` (`src/placement_node.rs` / `src/raft_data_plane.rs`):
- Each hosted `(shard_id, node_id)` replica exposes a `ReplicatedDataRuntime` (sharing one `Arc<dyn Clock>` and per-replica `ProposalClock`) and a per-shard `ReplicatedShardRequestHandler` / bounded admission handle.
- A node serving Data Plane v2 maintains an explicit **endpoint map** `BTreeMap<RaftNodeId, String>` mapping each eligible `node_id` to its client-reachable Data Plane v2 TCP (or simulated) endpoint (`data_endpoint`), decoupled from internal Raft RPC ports (`31_000 + node_id`).
- For a given hosted `node_id` (or multi-identity host routing to the hosted leader replica):
  1. **`Data(DataCommand)` dispatch**:
     - Validate `shard_for_key(op.key()).as_u16() == request.shard_id` (`Status::WrongShard` before any catalog lookup).
     - Read committed `CatalogState` (via `CommittedRouteResolver` backed by `catalog.committed_state()` / shared `RwLock<PlacementCatalog>`).
     - If no committed state or shard missing -> `Status::ClosedOrUnavailable`.
     - If serving `node_id` is NOT in `placement.voters` -> `Status::StaleRouteOrNotOwner` + `RouteRedirect` with `route_epoch = state.placement_epoch`, `leader_hint = Some(placement.desired_leader)`, and `endpoint_hint = data_endpoints.get(&placement.desired_leader).cloned()`.
     - Look up the shard's local `ReplicatedShardRequestHandler` (or `ReplicatedDataRuntime`). If absent/unloaded -> `Status::ClosedOrUnavailable`.
     - Execute via v2 replicated path; if `NotLeader { leader_hint }`, build `RouteRedirect` using committed `state.placement_epoch`, `leader_hint`, and `leader_hint.and_then(|id| data_endpoints.get(&id).cloned())`! Notice: when `leader_hint` is `Some(l)`, `endpoint_hint` points directly to the actual Raft leader's data-plane endpoint even before `desired_leader` catches up!
  2. **`TopologyQuery { min_epoch }` dispatch**:
     - Check `request.shard_id == 0` (else `Status::MalformedRequest`).
     - Read committed `CatalogState` from `PlacementCatalogGroup`. If unavailable -> `Status::ClosedOrUnavailable`.
     - Build `TopologySnapshot`:
       - `nodes`: from `state.eligible_nodes` paired with `data_endpoints` (`failure_domain` preserved).
       - `shards`: for every committed `ShardPlacement` in `state.placements`, emit `(shard_id, voters: placement.voters, desired_leader: placement.desired_leader, leader_hint: observed_leader_or_desired(shard_id), epoch: placement.epoch)`. Uncommitted `pending_movement` fields are NEVER exposed as active voters (`REQ-M4-ROUTE-004`).

## 4. `HomeKvClient` Rust SDK Architecture (`REQ-P2-SDK-001`..`007`, `REQ-P2-BASE-005`)

### 4.1 `ClientTransport` Abstraction & DST `SimClientTransport` (`REQ-P2-BASE-005`, `REQ-P2-SDK-005`)

```rust
#[async_trait]
pub trait ClientTransport: Send + Sync + 'static {
    type Connection: TransportConnection;

    async fn connect(&self, endpoint: &str) -> Result<Self::Connection, TransportError>;
}

#[async_trait]
pub trait TransportConnection: Send + Sync + 'static {
    async fn send_request(&self, frame: Vec<u8>) -> Result<Vec<u8>, TransportError>;
    // Or split/multiplexed reader/writer stream abstraction (`AsyncRead + AsyncWrite`)
    // allowing one shared multiplexer engine to run identically over TcpStream and SimStream!
}
```
**Key architectural choice (zero code divergence between prod and DST)**:
Instead of duplicating pipelined correlation logic inside `SimClientTransport`, `ClientTransport` opens a full-duplex byte stream (`Box<dyn AsyncStream>` implementing `AsyncRead + AsyncWrite + Unpin + Send`, or `tokio::io::DuplexStream` / channel-backed framed stream):
- **`TcpClientTransport`**: calls `TcpStream::connect(endpoint)` + `stream.set_nodelay(true)`.
- **`SimClientTransport`**: registers in-memory `RequestHandlerV2` servers by `endpoint: String` and connects via deterministic simulated byte/frame channels driven by `Arc<SimClock>` and `Mutex<SeededRng>`. Fault knobs per link/endpoint/seed:
  - deterministic frame/packet drop before server delivery or after server execution (simulating ambiguous post-commit disconnect!),
  - mid-flight connection reset (`UnexpectedEof`),
  - injected deterministic latency (`SimClock`-backed virtual deadlines/sleep),
  - endpoint isolation / partition toggle.
Because **both** `TcpClientTransport` and `SimClientTransport` run through the exact same `ConnectionMultiplexer`, `ShardRouteCache`, `IdempotencySession`, and `RetryEngine`, DST tests exercise the real v2 codec, real pipelined `request_id` correlation, real cancellation cleanup, and real retry/redirect state machine!

### 4.2 Pipelined Connection Multiplexer & Cancellation Safety (`REQ-P2-SDK-003`)

```text
Caller Task 1 ──(RequestV2)──┐
Caller Task 2 ──(RequestV2)──┼─▶ Bounded Semaphore(max_in_flight_per_conn)
                             │     │
                             │     ▼ allocate unique non-zero request_id + oneshot::Sender
                             │   PendingMap<u64, oneshot::Sender<Result<ResponseV2, ClientError>>>
                             │     │
                             │     ▼ outbound mpsc::Sender<Vec<u8>>
                             ├─▶ Writer Task ──▶ AsyncWrite (TCP_NODELAY stream)
                             └─▶ Reader Task ◀── AsyncRead  (decodes prefix -> ResponseV2 -> removes & resolves waiter)
```
- **Drop / Cancellation cleanup**: A RAII guard (`InflightWaiterGuard`) wraps the caller's `oneshot::Receiver`. If the caller future is dropped/timed out before receiving the response, `Drop` removes `request_id` from `PendingMap` (or marks it cancelled) and releases the in-flight permit **without** interrupting either the Writer Task (which writes complete atomic frames only after encoding) or the Reader Task (which silently discards responses whose `request_id` is no longer in `PendingMap`). Stream framing never desynchronizes.
- **Connection failure**: On EOF or read/write error, the connection marks itself dead, removes itself from the endpoint pool, and drains every pending waiter in `PendingMap` with `Err(ClientError::Transport(...))` so waiting callers immediately enter the `RetryEngine`.

### 4.3 Monotonic Shard Route Cache & Redirect Convergence (`REQ-P2-SDK-002`)

```rust
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ShardRouteEntry {
    pub epoch: PlacementEpoch,
    pub voters: [RaftNodeId; 3],
    pub leader_hint: Option<RaftNodeId>,
    pub target_endpoint: String,
    pub voter_endpoints: Vec<String>,
}
```
State transitions in `ShardRouteCache`:
1. **`resolve_target(shard_id)`**:
   - Returns `cached.target_endpoint` if cached;
   - Else triggers coalesced `TopologyQuery` against known endpoints (from topology nodes or initial `seed_endpoints`, ordered/rotated deterministically via `SeededRng` on cold start or failure).
2. **`apply_topology(snapshot: TopologySnapshot)`**:
   - Builds `node_id -> data_endpoint` map.
   - For each `shard` in `snapshot.shards`: if `cached.is_none_or(|c| snapshot.placement_epoch >= c.epoch)`, updates `voters`, `voter_endpoints`, `leader_hint = shard.leader_hint.or(Some(shard.desired_leader))`, and `target_endpoint` (resolved from `leader_hint`, falling back to first voter endpoint).
3. **`apply_redirect(shard_id, failed_endpoint, redirect: RouteRedirect)`**:
   - **Strict monotonicity**: ignore `redirect` if `cached_epoch > redirect.route_epoch`.
   - If `redirect.route_epoch > cached_epoch`: accept `redirect.route_epoch`, update `leader_hint` and `target_endpoint` (from `redirect.endpoint_hint` if present, else node endpoint lookup).
   - If `redirect.route_epoch == cached_epoch`: update `target_endpoint` ONLY if `redirect.endpoint_hint` points to a different endpoint than `failed_endpoint` (avoiding infinite redirect loops to the same failing node; if hinted endpoint equals `failed_endpoint` or is `None`, advance deterministically to the next voter endpoint or schedule a `TopologyQuery` refresh).

### 4.4 Retry, Idempotency Token, and Error State Machine (`REQ-P2-SDK-001`, `REQ-P2-SDK-004`)

```text
execute_command(op: DataCommand, explicit_token: Option<IdempotencyToken>)
  1. Compute `shard_id = shard_for_key(op.key()).as_u16()` locally.
  2. Resolve effective token ONCE before attempt 1:
     - If `explicit_token.is_some()` -> use `explicit_token`
     - Else match `config.idempotency_mode`:
       - `DefaultNonIdempotent` -> `session.token_for_command(&op)`
       - `AllWrites` -> `(!op.is_read_only()).then(|| session.next_token())`
       - `Disabled` -> `None`
     (Increment `metrics.idempotency_tokens_minted` if `Some`.)
  3. Record `deadline_ms = clock.now_ms().saturating_add(policy.request_timeout_ms)`.
  4. Loop `attempt = 1..=policy.max_attempts`:
     a. Pick target endpoint for `shard_id` (or trigger `TopologyQuery` if uncached).
     b. Allocate fresh non-zero transport `request_id`.
     c. Send `RequestV2 { request_id, shard_id, token, payload: Data(op.clone()) }` over `ConnectionMultiplexer` bounded by `per_attempt_timeout_ms`.
     d. Handle outcome:
        - `Ok(Status::Ok, Data(resp))` -> record success, return `Ok(resp)`.
        - `Ok(Status::DomainError, DomainError(err))` -> FAIL FAST (never retry), return `Err(ClientError::Data(err))`.
        - `Ok(Status::WrongShard | MalformedRequest | UnsupportedVersion, _)` -> FAIL FAST (never retry), return `Err(ClientError::Protocol(...))`.
        - `Ok(Status::StaleRouteOrNotOwner, Redirect(r))` -> `apply_redirect(shard_id, target, r)` (or `TopologyQuery` if unhinted), retry with SAME `token`.
        - `Ok(Status::Overloaded | ClosedOrUnavailable | DuplicateInflightRequestId, _)` -> backoff + rotate/refresh if unavailable, retry with SAME `token`.
        - `Err(Transport / Timeout)` ->
          - If `op.is_read_only() || !op.requires_default_idempotency() || token.is_some()`:
            mark endpoint degraded / refresh topology on consecutive failures, backoff via `Clock + SeededRng`, retry with SAME `token`.
          - Else (`!op.is_read_only() && op.requires_default_idempotency() && token.is_none()`):
            FAIL CLOSED immediately with `Err(ClientError::AmbiguousOutcome)` (cannot safely retry untokenized non-idempotent write after post-dispatch transport failure).
     e. Before sleeping for backoff: compute `jittered_backoff_ms` from `policy.base_backoff_ms`, `policy.max_backoff_ms`, `attempt`, and `rng.gen_range(...)`; verify `clock.now_ms() < deadline_ms`, else return `Err(ClientError::Timeout)`.
```
Notice how clean and airtight this is:
- Zero `SystemTime::now()` / `Instant::now()` / `thread_rng()` in the core retry/routing engine (`REQ-P2-BASE-005`). Wait: how does backoff waiting work under `SimClock` vs `SystemClock`? Behind a tiny `SleepDriver` / `Clock` method or transport-provided sleeper (`async fn sleep_ms(&self, duration_ms: u64)` on `ClientTransport` or `ClockExt`), so `TcpClientTransport` uses `tokio::time::sleep` while `SimClientTransport` advances/yields against `SimClock` without touching wall-clock Tokio timers in pure DST mode! Let's specify `ClientTransport::sleep(ms)` / `Clock` integration explicitly so there are zero hidden wall-clock waits in DST!

### 4.5 Ergonomic Typed Codecs & Fluent Handles (`REQ-P2-SDK-006`, `REQ-P2-SDK-007`)

```rust
pub trait KvEncode {
    fn encode_kv(&self) -> Vec<u8>;
}

pub trait KvDecode: Sized {
    fn decode_kv(bytes: &[u8]) -> Result<Self, ClientError>;
}
```
- Built-in `KvEncode` impls: `Vec<u8>`, `&[u8]`, `&Vec<u8>`, `String`, `&str`, `[u8; N]`, `i64`, `u64`, `i32`, `u32`, `Json<T: Serialize>`.
  - Integer encoding choice: canonical decimal ASCII (`val.to_string().into_bytes()`) so `client.set("cnt", 41i64).send().await?` interoperates seamlessly with `DataCommand::Incr` (`DataValue::Bytes(b"41")` -> promotes deterministically to `DataValue::Int64(42)` per `REQ-DM-TYPE-004`) AND `KvDecode` for `i64`/`u64`/`i32`/`u32` parses strict canonical decimal ASCII (`str::from_utf8` + `.parse()`)! Raw binary bytes use `Vec<u8>` / `&[u8]` / `[u8; N]`, and structured JSON uses explicit `Json<T>` wrapper.
- Built-in `KvDecode` impls: `Vec<u8>`, `String` (strict UTF-8 -> `ClientError::Decode`), `i64`, `u64`, `i32`, `u32`, `[u8; N]`, `Json<T: DeserializeOwned>`.
- Fluent builders & handles:
  - `client.set(key, val)` -> `SetBuilder` (`.nx()`, `.xx()`, `.if_version(v)`, `.if_value_eq(prev)`, `.ttl(Duration)`, `.ttl_ms(u64)`, `.expire_at_ms(u64)`, `.keep_ttl()`, `.clear_ttl()`, `.return_prev()`, `.with_token(tok)`, `.send() -> Result<MutationResult, ClientError>`)
  - `client.delete_if(key)` -> `DelBuilder` (`.if_version(v)`, `.if_value_eq(prev)`, `.return_prev()`, `.with_token(tok)`, `.send()`)
  - `client.del(key)` -> `Result<bool, ClientError>` (convenience over `MutationResult.applied`)
  - `client.get::<V>(key)` -> `Result<Option<V>, ClientError>`
  - `client.get_with_meta(key)`, `client.inspect(key)`, `client.get_set(key, val)`, `client.append(key, suffix)`, `client.strlen(key)`, `client.exists(key)`, `client.key_type(key)`
  - TTL helpers: `expire`, `pexpire`, `expire_at`, `pexpire_at`, `persist`, `ttl`, `pttl`, `topology`
  - Typed handles (`Clone`, lightweight `Arc<ClientInner>` + `key: Vec<u8>`):
    - `client.counter(key)` -> `CounterHandle` (`get`, `incr`, `decr`, `incr_by`, `decr_by`)
    - `client.hash(key)` -> `HashHandle` (`set`, `set_many`, `get`, `mget`, `del`, `get_all`, `len`, `exists`, `incr_by`)
    - `client.list(key)` -> `ListHandle` (`lpush`, `rpush`, `lpop`, `rpop`, `index`, `range`, `len`)
    - `client.set_of(key)` -> `SetHandle` (`add`, `remove`, `is_member`, `members`, `len`)
    - `client.zset(key)` -> `ZSetHandle` (`add`, `add_with_options`, `incr_by`, `remove`, `score`, `rank`, `rev_rank`, `range`, `rev_range`, `range_by_score`, `rev_range_by_score`, `len`)

## 5. Observability Design (`REQ-P2-OPS-001`, `REQ-P2-OPS-002`)

Fixed-cardinality snapshots with zero dynamic key/shard/client/endpoint maps:
1. **`DataPlaneV2MetricsSnapshot`** (server-side, extending `RuntimeMetricsSnapshot` / `ReplicatedHandlerMetricsSnapshot`):
   - `requests_total: u64`
   - `v1_frames_total: u64`
   - `v2_frames_total: u64`
   - `topology_queries_total: u64`
   - `redirects_sent_total: u64`
   - `not_leader_redirects_total: u64`
   - `domain_errors_total: u64`
   - `active_connections: usize`
   - `in_flight_requests: usize`
2. **`HomeKvClientMetricsSnapshot`** (`client.metrics()`):
   - `requests_total: u64`
   - `requests_succeeded: u64`
   - `requests_failed: u64`
   - `v2_frames_sent: u64`
   - `v2_frames_received: u64`
   - `redirects_received: u64`
   - `topology_refreshes: u64`
   - `retries_total: u64`
   - `retries_stale_route: u64`
   - `retries_overloaded: u64`
   - `retries_unavailable: u64`
   - `retries_transport: u64`
   - `retries_duplicate_request_id: u64`
   - `idempotency_tokens_minted: u64`
   - `domain_errors_received: u64`
   - `active_connections: usize`
   - `in_flight_requests: usize`

Both expose fixed `.series()` / scalar fields with constant cardinality regardless of key count, shard count, or client count.

## 6. Alternatives Considered

1. **Using `bincode` directly for Data Plane v2 frames**: Rejected. `bincode` deserialization allocates `Vec::with_capacity(declared_len)` before verifying payload bounds on untrusted sockets and ties wire compatibility tightly to Rust enum layouts. Explicit big-endian binary encoding validates `CodecLimits` and remaining frame bounds before every allocation (`REQ-P2-WIRE-004`).
2. **Changing `data_plane::decode_prefix` to accept `VERSION = 2`**: Rejected. Existing Verified M2 unit and runtime tests explicitly assert that v1-strict `decode_prefix` and `serve_stream` reject `version = 2` with `UnsupportedVersion(2)`. Keeping v1-strict APIs untouched while introducing `decode_prefix_versioned` + `serve_listener_v2` preserves 100% backward compatibility (`REQ-P2-BASE-003`).
3. **Separate client state machine for `SimClientTransport` vs `TcpClientTransport`**: Rejected. Running a separate mock client would violate TigerBeetle-style DST (`REQ-P2-BASE-005`). Sharing `ConnectionMultiplexer`, `ShardRouteCache`, `IdempotencySession`, and `RetryEngine` over an abstract `ClientTransport` stream guarantees simulation exercises the real production client state machine.
4. **Silently retrying untokenized non-idempotent writes on post-send disconnect**: Rejected. Violates linearizability (`REQ-RETRY-003`). Defaulting `IdempotencySession` ON prevents double execution on retries while failing closed (`ClientError::AmbiguousOutcome`) if an explicit opt-out caller suffers an ambiguous post-send disconnect (`REQ-P2-SDK-001`, `REQ-P2-SDK-004`).

## 7. Requirement Traceability

| Requirement IDs | Design Section | Mechanism |
|---|---|---|
| `REQ-P2-BASE-001..006` | §1, §1.1, §2.5, §4.1, §4.4 | Preserved M0–M8 Raft/WAL/shard semantics, untouched `execute_get`/`execute_write` & `install_snapshot` ASTs, leaf `data_model`, `ClientTransport` + `SimClientTransport` + `Clock` + `SeededRng`, bounded pre-alloc & queues |
| `REQ-P2-WIRE-001..006` | §2.1–§2.5 | `MAGIC=0x484b`, `VERSION_V2=2` + `VERSION_V1=1` coexistence, v2 Request/Response envelopes, `Status::DomainError=10`, big-endian opcodes, `TotalF64` finiteness, `TopologyQuery`/`TopologySnapshot`, pre-alloc `CodecLimits` |
| `REQ-P2-INGRESS-001..005` | §3.1–§3.3 | Key->shard check prior to routing, local `ShardRequestHandler` v2, `ReplicatedShardRequestHandler` v2 + `PlacementNode` multi-group `ReplicatedDataRuntime` + `TopologyProvider` + `RouteRedirect` leader hints, `architecture.edn` boundary sync |
| `REQ-P2-SDK-001..007` | §4.1–§4.5 | Default `IdempotencySession` token reuse across retries, monotonic `ShardRouteCache`, `TCP_NODELAY` pipelined `ConnectionMultiplexer` + drop-safe waiters, bounded `RetryPolicy` + `AmbiguousOutcome`, `SimClientTransport`, `KvEncode`/`KvDecode`, fluent builders & typed handles |
| `REQ-P2-OPS-001..002` | §5 | Fixed-cardinality `DataPlaneV2MetricsSnapshot` & `HomeKvClientMetricsSnapshot` |
