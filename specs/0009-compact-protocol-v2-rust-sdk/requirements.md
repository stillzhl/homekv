# Spec 0009 — Compact Data Plane v2 & Ergonomic Shard-Aware `HomeKvClient` Rust SDK Requirements

- Status: Accepted
- Parent: [`specs/0001-homekv-v1/requirements.md`](../0001-homekv-v1/requirements.md)
- Dependency: Spec 0008 Verified ([`docs/m8-verification-evidence.md`](../../docs/m8-verification-evidence.md), `#115`, `840c714d1105056b584149751cadb17a02032a0b`)
- Tracking issue: #128

## 1. Purpose

Verified Spec 0004 delivered Compact Data Plane v1 (`VERSION = 1`) for raw `Bytes` operations (`Get`, `Set`, `Delete`, `Batch`), Verified Spec 0006 delivered 1,024-shard Multi-Raft placement and committed routing (`PlacementNode`, `CommittedRouteResolver`, `RouteRedirect`), and Verified Spec 0008 delivered **Data Model v2** (`DataCommand`, `DataResponse`, `DataError`, deterministic consensus TTL, optimistic CAS, and bounded replicated `IdempotencyToken` / `IdempotencySession` deduplication for `REQ-RETRY-003`).

However, external Rust callers still lack:
1. A compact, bounded binary wire protocol (**Compact Data Plane v2**, `VERSION_V2 = 2`) carrying the full Spec 0008 typed command/response surface, optional `IdempotencyToken` envelopes, typed `DataError` payloads, and read-only cluster `TopologyQuery` discovery while preserving `VERSION_V1 = 1` wire compatibility.
2. Multi-group (`PlacementNode`) and single-group replicated Data Plane v2 ingress handlers that execute Data Model v2 commands through `ReplicatedDataRuntime::execute(token, op)` and emit leader/placement `RouteRedirect` responses safely.
3. An ergonomic, shard-aware async Rust SDK (**`HomeKvClient`**) featuring pipelined connection multiplexing, monotonic shard route caching, default `IdempotencySession` retry safety (`REQ-RETRY-003`), typed codecs (`KvEncode` / `KvDecode`), fluent KV/TTL/CAS/collection handles, and TigerBeetle-style deterministic simulation testability (`ClientTransport` / `SimClientTransport`, injectable `Clock`, and `SeededRng`).

This document is normative for externally observable wire, ingress, SDK, and observability behavior. Implementation architecture and wire byte layouts live in [`design.md`](design.md).

## 2. Inherited Contract, Compatibility, and DST Readiness

**REQ-P2-BASE-001** — All Data Plane v2 ingress paths MUST preserve Verified M0–M8 linearizability (`REQ-CONS-001`..`REQ-CONS-006`), quorum-flushed Raft WAL persistence plus local leader apply acknowledgement (`REQ-DUR-005`), pure deterministic `apply()` (`REQ-DM-BASE-003`), synchronous linearizable read-time expiration barriers (`REQ-DM-TTL-002`), and Snapshot v2 / WAL recovery guarantees (`REQ-DM-SNAP-001`..`REQ-DM-SNAP-003`).

**REQ-P2-BASE-002** — Logical shard ownership MUST remain identical to Verified M1–M8: `1,024` logical shards `0..1024` with `shard_for_key(key) = XXH3_64(key) & 1023` (`REQ-SHARD-004`, `REQ-SHARD-005`, `REQ-M4-MAP-001`). Every Data Plane v2 key operation MUST remain atomic within its single shard; cross-shard atomic transactions remain out of scope (`REQ-DATA-005`).

**REQ-P2-BASE-003** — All Verified Data Plane v1 (`MAGIC = 0x484b`, `VERSION = 1`, `CodecLimits`, `Status`, `Request`, `Response`, `decode_prefix`, `decode_request`, `decode_response`, `serve_listener`, `serve_stream`, `ShardRequestHandler`, `ReplicatedShardRequestHandler`) wire semantics and all Verified M0–M8 regression suites MUST remain green and unweakened (`REQ-M2-COMPAT-002`, `REQ-DM-BASE-004`).

**REQ-P2-BASE-004** — Preserved Axiom/Nomos boundary and AST invariants (`symbolics/`):
- M3 `ReplicatedShardRequestHandler::{execute_get, execute_write}` ASTs and call-site orderings (`symbolics/models/structure.edn`) MUST remain completely unmodified (`REQ-M3-RAFT-003`, `REQ-M3-READ-001`, `REQ-M3-WRITE-001`);
- `HomeKvStateMachine::install_snapshot` ASTs and four admission guards (`symbolics/probes/structure/examples/admission.rs`) MUST remain completely unmodified (`REQ-DM-SNAP-003`);
- `src/data_model.rs` MUST remain a strict leaf module (`imports = #{}`, `REQ-DM-BASE-003/data-model-leaf`);
- any new crate-module dependency edges required for v2 ingress (`src/raft_data_plane.rs`, `src/placement_node.rs`, `src/client.rs`) MUST be explicitly reflected and approved in `symbolics/models/architecture.edn`, preserving zero `honey_bees` imports and keeping `raft_storage` restricted to `placement_node`.

**REQ-P2-BASE-005** — **TigerBeetle-style deterministic simulation readiness (`REQ-DM-BASE-006`)**: Core client routing, pipelining correlation, retry/backoff state machines, and simulated transport paths MUST support single-threaded discrete-event simulation and exact seed replay:
- all network I/O in `HomeKvClient` MUST pass through an explicit `ClientTransport` abstraction supporting production `TcpClientTransport` and deterministic in-memory `SimClientTransport`;
- all time reads, deadlines, and backoff intervals inside core client state machines MUST use an injectable `Arc<dyn Clock>` (`SystemClock` in production, `SimClock` in DST) with **zero** bare `SystemTime::now()` or `Instant::now()` calls inside core client retry, route-cache, correlation, or backoff logic;
- all retry jitter and randomized endpoint selection MUST use explicit `SeededRng` (`src/data_model.rs`) with **zero** ambient `thread_rng()` or `rand::random()` calls;
- given identical `u64` seed, `SimClock` schedule, and `SimClientTransport` fault profile, repeated executions MUST reproduce identical retry schedules, route transitions, metrics, and final outcomes.

**REQ-P2-BASE-006** — **Bounded memory and explicit backpressure (`REQ-OPS-003`, `REQ-M2-BOUND-001`..`004`, `REQ-M2-BP-001`..`003`)**: Neither the Data Plane v2 codec/server runtime nor `HomeKvClient` may allocate buffers proportional to unvalidated wire lengths, retain unbounded per-connection response/request queues, or allow unbounded retry storms or connection proliferation.

## 3. Compact Data Plane v2 Wire Protocol (`REQ-P2-WIRE-*`)

**REQ-P2-WIRE-001** — **Magic, version dispatch, and frame prefix**:
- Compact Data Plane v2 MUST share the `MAGIC = 0x484b` (`"HK"`) 12-byte big-endian frame prefix (`magic: u16 | version: u8 | kind: u8 | flags: u16 | payload_len: u32 | reserved: u16`) and define `VERSION_V2 = 2` alongside preserved `VERSION_V1 = 1` (`REQ-M2-PROTO-001`, `REQ-M2-PROTO-003`).
- A v2-capable connection/listener MUST accept both `VERSION_V1 = 1` and `VERSION_V2 = 2` frames cleanly and correlate responses using the matching request version; any other version MUST fail closed with `CodecError::UnsupportedVersion` (`Status::UnsupportedVersion` when `request_id` is safely extractable, or connection close per `REQ-M2-PROTO-002`).
- Existing v1-only functions (`data_plane::decode_prefix`, `decode_request`, `decode_response`, `data_plane_runtime::serve_stream`) MUST continue rejecting `version != 1` so v1-strict APIs and tests remain unchanged (`REQ-P2-BASE-003`).
- Any non-zero prefix `flags` or `reserved` bits MUST be rejected with `CodecError::ReservedBits`.

**REQ-P2-WIRE-002** — **v2 Request frame contents**:
- Every v2 request frame MUST carry:
  - `request_id: u64` (strictly non-zero; `0` rejected with `CodecError::ZeroRequestId`);
  - `shard_id: u16` (validated `<= MAX_SHARD_ID` `1023`, `> 1023` rejected with `CodecError::InvalidShardId`);
  - `flags: u16` (explicitly validated; unknown/reserved request flags rejected with `CodecError::InvalidOperationFlags` / `ReservedBits`);
  - `token: Option<IdempotencyToken { client_id: u64, seq_no: u64 }>` (explicitly encoded via header flag bit or presence tag);
  - `payload: RequestPayloadV2` supporting:
    1. `Data(DataCommand)` — complete Spec 0008 `DataCommand` surface covering `Bytes`/`Get`/`GetWithMeta`/`Inspect`/`Set` (with `SetCondition` & `TtlSpec` & `return_prev`)/`GetSet`/`Append`/`StrLen`/`Del` (with `DeleteCondition` & `return_prev`)/`Exists`/`Type`, `Int64` (`GetInt`/`Incr`/`Decr`/`IncrBy`/`DecrBy`), `Hash` (`HSet`/`HGet`/`HmGet`/`HDel`/`HGetAll`/`HLen`/`HExists`/`HIncrBy`), `List` (`LPush`/`RPush`/`LPop`/`RPop`/`LIndex`/`LRange`/`LLen`), `Set` (`SAdd`/`SRem`/`SIsMember`/`SMembers`/`SCard`), `ZSet` (`ZAdd` with `ZAddOptions`/`TotalF64` + `ZIncrBy`/`ZRem`/`ZScore`/`ZRank`/`ZRevRank`/`ZRange`/`ZRevRange`/`ZRangeByScore`/`ZRevRangeByScore`/`ZCard`), and `TTL` (`Expire`/`PExpire`/`ExpireAt`/`PExpireAt`/`Persist`/`Ttl`/`PTtl`);
    2. `TopologyQuery { min_epoch: Option<PlacementEpoch> }` — read-only cluster/shard topology discovery (`shard_id` in frame header MUST be `0`; non-zero `shard_id` on `TopologyQuery` fails closed with `MalformedRequest` / `CodecError`).

**REQ-P2-WIRE-003** — **v2 Response frame contents and status mapping**:
- Every v2 response frame MUST echo `request_id: u64` (non-zero), `status: Status`, `flags: u16` (unknown flags rejected), and `payload: ResponsePayloadV2`.
- `Status` MUST preserve all v1 codes `0..=9` (`Ok`, `NotFound`, `WrongShard`, `StaleRouteOrNotOwner`, `Overloaded`, `ClosedOrUnavailable`, `MalformedRequest`, `UnsupportedVersion`, `InternalError`, `DuplicateInflightRequestId`) and add `Status::DomainError = 10` for v2 domain errors (rejected by v1 `decode_response` as `InvalidStatus(10)`).
- `ResponsePayloadV2` MUST strictly match the response `status`:
  - `Status::Ok` -> `ResponsePayloadV2::Data(DataResponse)` for `DataCommand`, or `ResponsePayloadV2::Topology(TopologySnapshot)` for `TopologyQuery`;
  - `Status::DomainError` -> `ResponsePayloadV2::DomainError(DataError)` covering all `DataError` variants (`WrongType`, `IntegerOverflow`, `LimitExceeded`, `InvalidArgument`, `IdempotencyConflict`, `IdempotencyWindowExpired`, `StructuralCorruption`);
  - `Status::StaleRouteOrNotOwner` -> `ResponsePayloadV2::Redirect(RouteRedirect)` (or `Empty` if no hint exists);
  - `Status::WrongShard`, `Overloaded`, `ClosedOrUnavailable`, `MalformedRequest`, `UnsupportedVersion`, `InternalError`, `DuplicateInflightRequestId`, `NotFound` -> `ResponsePayloadV2::Empty` (with optional empty/diagnostic-free body).

**REQ-P2-WIRE-004** — **Strict pre-allocation `CodecLimits` enforcement (`REQ-M2-BOUND-001`..`003`)**:
- Frame prefix decoding MUST validate `magic`, `version`, `kind`, reserved bits, integer overflow, and `total <= limits.max_frame` **before** allocating any payload buffer.
- Payload decoding MUST enforce `CodecLimits` (`max_frame`, `max_key`, `max_value`, and bounded `max_command_elements` / `max_batch_mutations` / `max_batch_payload`) on every key, value, field, member, and element count **before** allocating vectors or reading payloads (never pre-allocating `Vec::with_capacity(declared_count)` directly from an unvalidated wire count exceeding remaining frame bytes or configured limits).
- Arbitrary truncated frames (`0..frame.len()`), trailing bytes (`TrailingBytes`), zero `request_id` (`ZeroRequestId`), `shard_id > 1023` (`InvalidShardId`), non-finite `TotalF64` (`NaN` / `±inf` -> `CodecError`), invalid enum tags, and malformed UTF-8 in `RouteRedirect` / `TopologySnapshot` strings / `DataError` messages MUST return `Err(CodecError)` without panicking.

**REQ-P2-WIRE-005** — **Arbitrary binary data & canonical `TotalF64` encoding**:
- All keys, raw values, hash fields/values, list elements, set members, and zset members MUST be explicit length-delimited byte arrays in big-endian wire order (`REQ-M2-PROTO-006`) without UTF-8 assumptions.
- ZSet scores (`TotalF64`) MUST validate finiteness on decode and normalize `-0.0` to `+0.0` (`TotalF64::new`) before constructing `DataCommand` / `DataResponse`, preventing corrupted non-canonical IEEE-754 bit patterns from entering state-machine commands via the network.

**REQ-P2-WIRE-006** — **`TopologyQuery` & `TopologySnapshot` semantics**:
- `TopologySnapshot` MUST contain `(cluster_id: [u8; 16], placement_epoch: PlacementEpoch, nodes: Vec<TopologyNodeInfo>, shards: Vec<TopologyShardInfo>)` where:
  - each `TopologyNodeInfo` carries `(node_id: RaftNodeId, data_endpoint: String, failure_domain: String)`;
  - each `TopologyShardInfo` carries `(shard_id: u16, voters: [RaftNodeId; 3], desired_leader: RaftNodeId, leader_hint: Option<RaftNodeId>, epoch: PlacementEpoch)`;
  - `shards` and `nodes` MUST only reflect committed catalog placements (`CatalogState`) plus advisory runtime leadership hints (`leader_hint`), NEVER uncommitted `pending_movement` target voters (`REQ-M4-ROUTE-003`, `REQ-M4-ROUTE-004`).

## 4. Local, Single-Group, and Multi-Group Data Plane v2 Ingress (`REQ-P2-INGRESS-*`)

**REQ-P2-INGRESS-001** — **Key-to-shard validation before routing (`REQ-M4-ROUTE-001`)**:
- Every Data Plane v2 ingress handler (local `ShardRequestHandler`, single-group `ReplicatedShardRequestHandler`, and multi-group `PlacementNode` ingress) MUST recompute `shard_for_key(op.key()).as_u16()` and compare it against `request.shard_id` **before** consulting `CommittedRouteResolver`, catalog state, or Raft leadership/storage. Any mismatch MUST immediately return `Status::WrongShard` without applying or routing the command.
- `TopologyQuery` requests MUST validate `request.shard_id == 0`, returning `Status::MalformedRequest` otherwise.

**REQ-P2-INGRESS-002** — **Local `ShardRequestHandler` v2 execution**:
- `ShardRequestHandler` MUST support Data Plane v2 `DataCommand` execution against `ShardStore` (honoring `CommittedRouteResolver` redirects and `RouteHintProvider` exactly as in v1), executing commands through `ShardStore::try_execute_at` with injectable `Clock` + optional `IdempotencyToken`, mapping `DataError` to `Status::DomainError + ResponsePayloadV2::DomainError`, and mapping `ShardEngineError` (`QueueFull -> Overloaded`, `Closed -> ClosedOrUnavailable`, `WrongShard -> WrongShard`).

**REQ-P2-INGRESS-003** — **Replicated single-group & multi-group (`PlacementNode`) Data Plane v2 execution**:
- Multi-group ingress backed by `PlacementNode` MUST consult `CommittedRouteResolver` for `request.shard_id`:
  - if the node is not a committed voter for `shard_id`, return `Status::StaleRouteOrNotOwner` with `ResponsePayloadV2::Redirect(RouteRedirect)` containing committed `route_epoch`, `leader_hint` (`desired_leader`), and the client-reachable Data Plane v2 `endpoint_hint` without touching consensus or applying state (`REQ-M4-ROUTE-002`);
  - if the catalog is uninitialized or the local shard runtime is absent/unloaded, return `Status::ClosedOrUnavailable`.
- When locally hosted as a committed voter (and in single-group `ReplicatedShardRequestHandler` v2 path), ingress MUST bound concurrent replicated execution via a finite admission `Semaphore` (`Status::Overloaded` on saturation), execute `op` via `ReplicatedDataRuntime::execute(token, op)` (preserving `ProposalClock`, synchronous linearizable read-time `ExpireBatch` barrier, and replicated `DedupTable`), and detach admitted write futures so transport disconnects after admission do not abort committed Raft writes (`REQ-M2-PIPE-005`).
- `ReplicatedDataError::NotLeader { leader_hint }` MUST map cleanly to `Status::StaleRouteOrNotOwner` with `ResponsePayloadV2::Redirect(RouteRedirect)` populated with current committed `placement_epoch`, `leader_hint`, and resolved client-reachable Data Plane v2 `endpoint_hint` (when known).
- `ReplicatedDataError::Data(err)` MUST map cleanly to `Status::DomainError` + `ResponsePayloadV2::DomainError(err)`; `ReplicatedDataError::Consensus(_)` MUST map cleanly to `Status::ClosedOrUnavailable`.

**REQ-P2-INGRESS-004** — **Multi-group `TopologyQuery` serving and endpoint mapping**:
- `PlacementNode` / multi-group v2 ingress MUST expose a Data Plane v2 listener and `TopologyProvider` binding explicit client-reachable Data Plane v2 endpoints per `RaftNodeId`.
- Answering `TopologyQuery` MUST construct `TopologySnapshot` strictly from committed `PlacementCatalog` state (`CatalogState`) plus current observed `group_leader(shard_id)` advisory hints, failing closed with `Status::ClosedOrUnavailable` when no committed catalog state exists.

**REQ-P2-INGRESS-005** — **Preserved M3/M8 AST and Axiom boundary invariants**:
- v2 ingress additions in `src/raft_data_plane.rs` MUST live in sibling v2 methods/adapters so `ReplicatedShardRequestHandler::{execute_get, execute_write}` ASTs remain byte-identical to Verified M3/M8 (`REQ-P2-BASE-004`), and `symbolics/models/architecture.edn` MUST be updated strictly in sync with `M9-T2` to authorize only the reviewed v2 dependency edges.

## 5. Ergonomic Shard-Aware `HomeKvClient` Rust SDK (`REQ-P2-SDK-*`)

**REQ-P2-SDK-001** — **Default `IdempotencySession` retry safety (`REQ-RETRY-003`, `REQ-DM-DEDUP-001`)**:
- `HomeKvClient` (`src/client.rs`, exported as `homekv::client`) MUST maintain a per-client `IdempotencySession` enabled by default (`IdempotencyMode::DefaultNonIdempotent`), attaching `IdempotencySession::token_for_command(&op)` before the first transmission of any non-idempotent or conditional write (`CAS`, `return_prev`, `GetSet`, `Append`, `Incr*`, `Decr*`, `HIncrBy`, `LPush`, `RPush`, `LPop`, `RPop`, `ZIncrBy`).
- Across all retry attempts of one logical operation (redirect, overload, unavailable, duplicate inflight request ID, or transport disconnect), `HomeKvClient` MUST reuse the **exact same** `IdempotencyToken { client_id, seq_no }`, ensuring at-most-once execution across leader crashes, failovers, and shard movements.
- Clients MAY also be configured with `IdempotencyMode::AllWrites` (attaching tokens to every mutation), `IdempotencyMode::Disabled` (explicit opt-out), or per-request `.with_token(IdempotencyToken)` override.

**REQ-P2-SDK-002** — **Shard-aware monotonic route cache & topology convergence**:
- `HomeKvClient` MUST compute `shard_id = shard_for_key(key).as_u16()` locally and resolve target nodes through an internal shard route cache `(ShardId -> ShardRouteEntry { endpoint, leader_hint, voters, epoch })`.
- Cache updates MUST be strictly monotonic:
  - applying a `TopologySnapshot` replaces entries only if `snapshot.placement_epoch >= cached.epoch`;
  - applying a `RouteRedirect` updates the shard's target endpoint if `redirect.route_epoch > cached.epoch`, or if `redirect.route_epoch == cached.epoch` and `redirect` names a different `leader_hint` / `endpoint_hint` than the failed target (preventing stale downgrade);
  - if no cached route exists for `shard_id` (or the cached target fails/returns an unhinted error), the client refreshes via `TopologyQuery` against seed/known healthy endpoints with bounded coalescing so concurrent callers on the same cold cluster do not stampede.

**REQ-P2-SDK-003** — **Pipelined multiplexing & stream-safe cancellation**:
- Each target node endpoint MUST be served by persistent multiplexed connection(s) configured with `TCP_NODELAY = true` (`REQ-M2-PERF-004`, `REQ-M2-PERF-005`) and bounded `max_in_flight_per_conn` (acquiring an in-flight slot before writing frames).
- Multiple concurrent tasks sharing one `HomeKvClient` MUST pipeline concurrently over the shared connection(s), correlating out-of-order responses strictly by unique non-zero `request_id: u64`.
- Dropping or cancelling a caller future mid-request MUST remove its correlation waiter cleanly without corrupting TCP frame framing or disrupting sibling requests on the same connection (`REQ-M2-PIPE-001`, `REQ-M2-PIPE-002`).
- Transport EOF or I/O failure on a connection MUST fail every pending waiter on that connection cleanly with a retryable transport error and trigger lazy reconnect/reroute.

**REQ-P2-SDK-004** — **Bounded retry policy & fail-closed domain error classification**:
- `HomeKvClient` MUST enforce explicit bounded `RetryPolicy` (`max_attempts`, `base_backoff`, `max_backoff`, `per_attempt_timeout`, `request_timeout`) driven by injectable `Arc<dyn Clock>` and `SeededRng` jitter (`REQ-P2-BASE-005`).
- Retry classification MUST obey:
  - **Retryable**: `Status::StaleRouteOrNotOwner` (applying `RouteRedirect` or refreshing `TopologyQuery`), `Status::Overloaded`, `Status::ClosedOrUnavailable`, `Status::DuplicateInflightRequestId` (allocating a fresh transport `request_id` while retaining the **same** `IdempotencyToken`), and transport disconnect/timeout for reads, unconditionally idempotent writes, or tokenized writes;
  - **Ambiguous untokenized disconnect safety**: if a caller explicitly disabled idempotency (`IdempotencyMode::Disabled`) and a non-idempotent write suffers a transport disconnect or timeout after dispatch (unknown server commit status), `HomeKvClient` MUST fail closed with `ClientError::AmbiguousOutcome` rather than silently double-executing;
  - **Fail-fast (never retried)**: `Status::DomainError(DataError)` (`WrongType`, `IntegerOverflow`, `LimitExceeded`, `InvalidArgument`, `IdempotencyConflict`, `IdempotencyWindowExpired`, `StructuralCorruption`), `Status::WrongShard`, `Status::MalformedRequest`, `Status::UnsupportedVersion`, and local codec/limit violations.

**REQ-P2-SDK-005** — **Abstract `ClientTransport` & deterministic `SimClientTransport` (`REQ-P2-BASE-005`)**:
- `HomeKvClient` MUST execute all network operations through `Arc<dyn ClientTransport>`, with `TcpClientTransport` for production TCP and `SimClientTransport` for deterministic single-process discrete-event simulation.
- `SimClientTransport` MUST support simulating multiple endpoints/servers, deterministic frame/packet drops, connection resets before or after server execution, injected one-way/round-trip latencies driven via `SimClock`, and fault-injection hooks reproducible from a single `u64` seed.

**REQ-P2-SDK-006** — **Ergonomic typed codecs (`KvEncode` / `KvDecode`)**:
- `HomeKvClient` MUST define `KvEncode` (converting keys, values, fields, and members into bytes) and `KvDecode` (decoding raw bytes into typed Rust values) with standard implementations for `Vec<u8>`, `&[u8]`, `String`, `&str`, signed/unsigned integers (`i64`, `u64`, `i32`, `u32`), fixed byte arrays, and explicit `Json<T>` wrapper helpers (`serde_json`) failing cleanly with `ClientError::Decode` on invalid UTF-8, integer syntax, or JSON errors.

**REQ-P2-SDK-007** — **Fluent KV, TTL, CAS, and typed Collection handles**:
- `HomeKvClient` MUST expose ergonomic async methods and builders for the complete Spec 0008 surface:
  - **KV / TTL / CAS**: `get`, `get_with_meta`, `inspect`, `set(key, value)` fluent builder (`.nx()`, `.xx()`, `.if_version(u64)`, `.if_value_eq(...)`, `.ttl(Duration)`, `.expire_at_ms(u64)`, `.keep_ttl()`, `.clear_ttl()`, `.return_prev()`, `.with_token(IdempotencyToken)`, `.send()`), `get_set`, `append`, `strlen`, `del`, `delete_if` fluent builder (`.if_version(u64)`, `.if_value_eq(...)`, `.return_prev()`, `.with_token(...)`, `.send()`), `exists`, `key_type`, `expire`, `pexpire`, `expire_at`, `pexpire_at`, `persist`, `ttl`, `pttl`, and `topology()`;
  - **Typed handles**: `client.counter(key)` (`get`, `incr`, `decr`, `incr_by`, `decr_by`), `client.hash(key)` (`set`, `set_many`, `get`, `mget`, `del`, `get_all`, `len`, `exists`, `incr_by`), `client.list(key)` (`lpush`, `rpush`, `lpop`, `rpop`, `index`, `range`, `len`), `client.set_of(key)` (`add`, `remove`, `is_member`, `members`, `len`), and `client.zset(key)` (`add`, `add_with_options`, `incr_by`, `remove`, `score`, `rank`, `rev_rank`, `range`, `rev_range`, `range_by_score`, `rev_range_by_score`, `len`).

## 6. Observability (`REQ-P2-OPS-*`)

**REQ-P2-OPS-001** — Fixed-cardinality observability surfaces MUST expose:
- **Server v2 runtime & ingress metrics** (`DataPlaneV2MetricsSnapshot`): `requests_total`, `v1_frames_total`, `v2_frames_total`, `topology_queries_total`, `redirects_sent_total`, `not_leader_redirects_total`, `domain_errors_total`, `active_connections`, `in_flight_requests` (alongside existing `RuntimeMetricsSnapshot` / `ReplicatedHandlerMetricsSnapshot` counters).
- **Client SDK metrics** (`HomeKvClientMetricsSnapshot` via `client.metrics()`): `requests_total`, `requests_succeeded`, `requests_failed`, `v2_frames_sent`, `v2_frames_received`, `redirects_received`, `topology_refreshes`, `retries_total`, `retries_stale_route`, `retries_overloaded`, `retries_unavailable`, `retries_transport`, `retries_duplicate_request_id`, `idempotency_tokens_minted`, `domain_errors_received`, `active_connections`, `in_flight_requests`.

**REQ-P2-OPS-002** — Both server v2 and client SDK metrics MUST maintain strictly fixed scalar cardinality (`REQ-M4-OPS-003`, `REQ-DM-OPS-002`): zero per-key, per-shard, per-client-id, or unbounded dynamic label/map series.

## 7. Explicit Non-Goals, Downstream Alignment, and Acceptance Decisions

### Acceptance decisions recorded for Spec 0009
1. **Protocol coexistence**: Compact Data Plane v2 uses `MAGIC = 0x484b`, `VERSION_V2 = 2` on the existing 12-byte big-endian prefix (`VERSION_V1 = 1` remains untouched and supported on dual-version listeners). Legacy v1-strict codec/runtime entry points continue rejecting `version != 1` to preserve Verified M2 behavior (`REQ-P2-BASE-003`).
2. **Default non-idempotent retry safety (`REQ-RETRY-003`)**: `HomeKvClient` owns a per-client `IdempotencySession` enabled by default (`IdempotencyMode::DefaultNonIdempotent`) and reuses the same `(client_id, seq_no)` token across retries of one logical command (`REQ-P2-SDK-001`). Untokenized non-idempotent writes (`IdempotencyMode::Disabled`) fail closed with `ClientError::AmbiguousOutcome` on post-send transport failures (`REQ-P2-SDK-004`).
3. **TigerBeetle-style DST parity (`REQ-DM-BASE-006`)**: `HomeKvClient` separates network transport behind `ClientTransport` (`TcpClientTransport` + `SimClientTransport`) and drives time and randomness solely via `Arc<dyn Clock>` and `SeededRng` (`REQ-P2-BASE-005`).
4. **M3/M8 Axiom/Nomos continuity**: `ReplicatedShardRequestHandler::{execute_get, execute_write}` and `HomeKvStateMachine::install_snapshot` ASTs stay untouched; `data_model` stays leaf `#{}` (`REQ-P2-BASE-004`).

### Explicit non-goals
Spec 0009 explicitly does **not** include:
1. RESP2 / RESP3 server (`--resp-mode=proxy` / `--resp-mode=cluster`), expanded Tonic gRPC / Axum HTTP-JSON endpoints, or `hkvctl` collection/REPL UX — deferred to **Spec 0010**.
2. Multi-cluster TigerBeetle-style M6 distributed cluster simulator harness, Jepsen-style linearizability history checker, or comparative release benchmark claims (`Redis` / `Dragonfly` / `TiKV` / `etcd`) — deferred to **Spec 0011**+.
3. Cross-shard multi-key atomic transactions, TLS/mTLS authentication policy, or changing the `1,024`-shard `XXH3_64(key) & 1023` hash space.
