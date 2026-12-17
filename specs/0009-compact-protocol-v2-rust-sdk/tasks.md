# Spec 0009 — Compact Data Plane v2 & Ergonomic Shard-Aware `HomeKvClient` Rust SDK Tasks

- Status: Accepted
- Requirements: [`requirements.md`](requirements.md)
- Design: [`design.md`](design.md)
- Dependency: Spec 0008 Verified ([`docs/m8-verification-evidence.md`](../../docs/m8-verification-evidence.md), `#115`, `840c714d1105056b584149751cadb17a02032a0b`)
- Tracking issue: #128

Every semantic slice requires its own focused PR, requirement/task traceability, complete required CI (`cargo test --locked --no-fail-fast`, `cargo clippy --locked --all-targets`, `rustfmt --check`, and `symbolics/run gate`), and exact commit/tree identity review. A later task may begin only after its prerequisite is merged on `main`. No task may weaken a Verified M0–M8 assertion (`REQ-P2-BASE-001`..`004`), alter `ReplicatedShardRequestHandler::{execute_get, execute_write}` or `HomeKvStateMachine::install_snapshot` ASTs, introduce bare wall-clock/ambient-RNG calls in core client retry/routing state machines (`REQ-P2-BASE-005`), or leak unbounded metric cardinality (`REQ-P2-OPS-002`).

## M9-S0 — Author and Accept Spec 0009

- Create GitHub tracking issue `#128` referencing Verified Spec 0008 (`#115`, `docs/m8-verification-evidence.md`, `840c714d1105056b584149751cadb17a02032a0b`), parent `specs/0001-homekv-v1/requirements.md` (`REQ-RETRY-003`, `REQ-CONS-*`, `REQ-PERF-*`), and TigerBeetle-style DST readiness (`ClientTransport` / `SimClientTransport`, `Clock`, `SeededRng`).
- Author and accept `requirements.md`, `design.md`, `tasks.md`, and `verification.md` under `specs/0009-compact-protocol-v2-rust-sdk/`.
- No source, test, or `symbolics/` changes.

Completion: all four documents are internally consistent, falsifiable, `Accepted`, `symbolics/run gate` passes cleanly, and the spec PR is merged on `main`.

## M9-T1 — Compact Data Plane v2 Wire Codec + Companion Nomos Wire Model

Depends on: `M9-S0` (spec Accepted)

Requirements: `REQ-P2-BASE-002`, `REQ-P2-BASE-003`, `REQ-P2-BASE-006`, `REQ-P2-WIRE-001`, `REQ-P2-WIRE-002`, `REQ-P2-WIRE-003`, `REQ-P2-WIRE-004`, `REQ-P2-WIRE-005`, `REQ-P2-WIRE-006`

Deliver:
- Extend `src/data_plane.rs` (keeping `VERSION = 1` / `decode_prefix` / `decode_request` / `decode_response` v1-strict APIs and `CodecLimits` struct literal compatibility 100% preserved):
  - `VERSION_V1 = 1`, `VERSION_V2 = 2`, `CodecLimitsV2`, `Status::DomainError = 10` (`Status::try_from_v1` rejecting `10`, `Status::try_from_v2` / `TryFrom<u16>` supporting `0..=10`);
  - `RequestV2`, `RequestPayloadV2::{Data(DataCommand), TopologyQuery { min_epoch }}`, `ResponseV2`, `ResponsePayloadV2::{Empty, Data(DataResponse), DomainError(DataError), Redirect(RouteRedirect), Topology(TopologySnapshot)}`, `TopologyNodeInfo`, `TopologyShardInfo`;
  - version-dispatching `decode_prefix_versioned` / `encode_request_v2` / `decode_request_v2` / `encode_response_v2` / `decode_response_v2` covering all `DataCommand`, `DataResponse`, `DataError`, `RouteRedirect`, and `TopologySnapshot` variants in deterministic big-endian binary format;
  - strict pre-allocation `CodecLimits` validation (`ZeroRequestId`, `InvalidShardId`, `FrameTooLarge`, `KeyTooLarge`, `ValueTooLarge`, `BatchTooLarge`, `TrailingBytes`, `Truncated`, `BadMagic`, `UnsupportedVersion`, `ReservedBits`, `NonFiniteScore` / `TotalF64` normalization, non-zero `shard_id` / token rejection on `TopologyQuery`);
- Companion `symbolics/` contract update:
  - generalize `symbolics/drive.clj` `:scope` from hardcoded `#{"src/" "tests/"}` to allow `(:files pilot)` as well (so doc/verification handoffs like `M9-T5` are admitted cleanly);
  - update `symbolics/plan.edn` for Spec 0009 and add Nomos wire contract model (`symbolics/models/protocol_v2_wire.edn` + probe, `>= 12` observations) verifying v1 coexistence, pre-allocation frame/key/value/shard rejections, non-finite float rejection, and `DataCommand`/`DataResponse`/`DataError` lossless round-trip;
- Comprehensive unit & fuzz-like negative matrix tests (`>= 25` tests in `src/data_plane.rs`) verifying golden vectors, all 50+ `DataCommand` & 17 `DataResponse` & 7 `DataError` round-trips, binary keys/values, `TotalF64` `NaN`/`±inf` rejection & `-0.0` normalization, `RouteRedirect` & `TopologySnapshot` round-trips, truncation at every byte offset, trailing bytes, bogus large element counts without OOM allocation, and v1-strict rejection continuity.

Completion: `cargo test --locked --no-fail-fast` green; `cargo clippy --locked --all-targets` clean; `rustfmt --check` clean; new wire tests `>= 25`; companion Nomos wire model (`>= 12` observations) + `symbolics/run gate` green.

## M9-T2 — Local & Replicated Multi-Group Data Plane v2 Ingress + `TopologyQuery` + `symbolics/` Architecture & Ingress Model

Depends on: `M9-T1`

Requirements: `REQ-P2-BASE-001`, `REQ-P2-BASE-002`, `REQ-P2-BASE-003`, `REQ-P2-BASE-004`, `REQ-P2-BASE-006`, `REQ-P2-INGRESS-001`, `REQ-P2-INGRESS-002`, `REQ-P2-INGRESS-003`, `REQ-P2-INGRESS-004`, `REQ-P2-INGRESS-005`, `REQ-P2-OPS-001`, `REQ-P2-OPS-002`

Deliver:
- Dual-version runtime support in `src/data_plane_runtime.rs`:
  - `RequestHandlerV2`, `HandlerResponseV2`, `serve_stream_v2`, `serve_listener_v2` handling both `VERSION_V1` and `VERSION_V2` on the same TCP socket (keeping `serve_stream` / `serve_listener` v1-strict behavior intact) and recording fixed-cardinality `DataPlaneV2MetricsSnapshot`;
- Local Data Plane v2 ingress in `src/data_plane_adapter.rs`:
  - `ShardRequestHandler` implementing `RequestHandlerV2` using `shard_for_key(op.key()) == request.shard_id` before `CommittedRouteResolver`, `ShardStore::try_execute_at` with injectable `Clock` + `IdempotencyToken`, `DataError` -> `Status::DomainError`, and `ShardEngineError` status translation;
- Replicated single-group & multi-group (`PlacementNode`) ingress in `src/raft_data_plane.rs` & `src/placement_node.rs`:
  - preserve `ReplicatedShardRequestHandler::{execute_get, execute_write}` ASTs **100% untouched** (`symbolics/models/structure.edn`);
  - add sibling `execute_v2` / `execute_data_v2` backed by `ReplicatedDataRuntime::execute(token, op)` (honoring `ProposalClock`, linearizable read-time `ExpireBatch` barrier, replicated `DedupTable`, bounded admission `Semaphore`, and detached write future);
  - add multi-group `PlacementNodeDataPlaneHandler` / `PlacementNode::start_data_plane_v2` with explicit `node_id -> data_endpoint` mapping, `CommittedRouteResolver` enforcement, `TopologyQuery` serving from committed `CatalogState` + advisory `group_leader(shard_id)` hints (never exposing `pending_movement` as voters), and `ReplicatedDataError::NotLeader { leader_hint }` -> `Status::StaleRouteOrNotOwner` + `RouteRedirect` with leader endpoint hint;
- Companion `symbolics/` updates:
  - update `symbolics/models/architecture.edn` + `symbolics/probes/structure/src/imports.rs` cleanly to allow reviewed v2 edges in `raft_data_plane` and `placement_node` while keeping `data_model` strict leaf `#{}` (`REQ-DM-BASE-003/data-model-leaf`), keeping `honey_bees` banned, and keeping `raft_storage` restricted to `placement_node`;
  - add Nomos ingress contract model (`symbolics/models/protocol_v2_ingress.edn` + probe) verifying pre-routing `WrongShard` rejection, non-voter `RouteRedirect`, `NotLeader` leader-hint redirect, read-time TTL barrier & replicated dedup through v2 wire ingress, `TopologyQuery` non-exposure of uncommitted movement targets, and preserved `execute_get`/`execute_write` + `install_snapshot` ASTs;
- Integration & RF=3/placement tests (`>= 15` tests across `tests/m9_protocol_v2_ingress.rs` and module tests) covering v1+v2 dual-version connection multiplexing, local & RF=3 v2 CRUD/CAS/TTL/collections, read-time expiry barrier over wire v2, pre-routing `WrongShard`, non-voter & `NotLeader` `RouteRedirect` hints, admission saturation (`Overloaded`), `TopologyQuery` committed vs uninitialized vs pending-movement isolation, and fixed-cardinality server v2 metrics.

Completion: `cargo test --locked --no-fail-fast` green; `cargo clippy --locked --all-targets` clean; `rustfmt --check` clean; `>= 15` RF=3 & placement ingress tests; `symbolics/run gate` green with unchanged `execute_get`/`execute_write`/`install_snapshot` ASTs and green Nomos ingress model.

## M9-T3 — Core `HomeKvClient` Engine (`ClientTransport`, `SimClientTransport`, Multiplexer, Route Cache, `IdempotencySession` Retries, Metrics) + Nomos Client Model

Depends on: `M9-T2`

Requirements: `REQ-P2-BASE-005`, `REQ-P2-BASE-006`, `REQ-P2-SDK-001`, `REQ-P2-SDK-002`, `REQ-P2-SDK-003`, `REQ-P2-SDK-004`, `REQ-P2-SDK-005`, `REQ-P2-OPS-001`, `REQ-P2-OPS-002`

Deliver:
- Core SDK module `src/client.rs` (exported in `src/lib.rs` as `pub mod client;`):
  - `ClientConfig`, `RetryPolicy`, `IdempotencyMode` (`DefaultNonIdempotent`, `AllWrites`, `Disabled`), `ClientError` (including `Data(DataError)`, `Protocol(Status)`, `AmbiguousOutcome`, `Timeout`, `Transport`, `Decode`, `RetriesExhausted`);
  - `ClientTransport` abstraction + `TcpClientTransport` (`TCP_NODELAY = true`) + deterministic `SimClientTransport` (`SimClock`, `SeededRng`, packet/frame drop before/after server execution, mid-flight disconnect, deterministic latency, endpoint partition);
  - Pipelined `ConnectionMultiplexer` with bounded `max_in_flight_per_conn`, unique non-zero `request_id` correlation, drop/cancellation cleanup without TCP stream corruption, and clean failure propagation on broken streams;
  - Monotonic `ShardRouteCache` (`epoch` & `leader_hint` redirect convergence, coalesced `TopologyQuery` refresh);
  - Default `IdempotencySession` token attachment and exact `(client_id, seq_no)` reuse across retries, fail-closed `AmbiguousOutcome` on untokenized non-idempotent post-send disconnects, fast-fail on `DomainError` / `WrongShard` / `MalformedRequest`, and DST-pure retry backoff using injectable `Arc<dyn Clock>` + `SeededRng` (zero `SystemTime::now()`, `Instant::now()`, or `thread_rng()` in core retry/routing state machines);
  - Fixed-cardinality `HomeKvClientMetricsSnapshot` (`client.metrics()`);
- Companion Nomos client model (`symbolics/models/client_sdk.edn` + probe) verifying monotonic route cache convergence, `IdempotencyToken` reuse invariance across retries, fast-fail domain errors, `AmbiguousOutcome` isolation when untokenized, and fixed-cardinality client metrics;
- Comprehensive unit & DST tests (`>= 16` tests in `src/client.rs` / `tests/m9_client_core.rs`) including concurrent pipelining, out-of-order responses, mid-request future cancellation without stream corruption, monotonic redirect convergence, `SimClientTransport` packet-drop before/after commit + leader failover replay, same-seed DST determinism, purity check (zero bare wall-clock/ambient-RNG calls in core client engine), and `HomeKvClientMetricsSnapshot` fixed cardinality.

Completion: `cargo test --locked --no-fail-fast` green; `cargo clippy --locked --all-targets` clean; `rustfmt --check` clean; `>= 16` tests incl. DST replay; companion Nomos client model + `symbolics/run gate` green.

## M9-T4 — Typed Codecs, Fluent KV/TTL/CAS/Collection Handles, and End-to-End Failover & Live Movement Verification + Nomos E2E Model

Depends on: `M9-T3`

Requirements: `REQ-P2-BASE-001`..`006`, `REQ-P2-SDK-001`, `REQ-P2-SDK-002`, `REQ-P2-SDK-004`, `REQ-P2-SDK-006`, `REQ-P2-SDK-007`, `REQ-P2-OPS-001`, `REQ-P2-OPS-002`

Deliver:
- Ergonomic typed API surface in `src/client.rs`:
  - `KvEncode` / `KvDecode` implementations for `Vec<u8>`, `&[u8]`, `String`, `&str`, `[u8; N]`, `i64`, `u64`, `i32`, `u32`, and `Json<T>` wrapper;
  - Fluent builders (`SetBuilder`, `DelBuilder`) supporting `.nx()`, `.xx()`, `.if_version(...)`, `.if_value_eq(...)`, `.ttl(...)`, `.ttl_ms(...)`, `.expire_at_ms(...)`, `.keep_ttl()`, `.clear_ttl()`, `.return_prev()`, `.with_token(...)`;
  - Ergonomic `HomeKvClient` methods (`get`, `get_with_meta`, `inspect`, `get_set`, `append`, `strlen`, `del`, `exists`, `key_type`, `expire`, `pexpire`, `expire_at`, `pexpire_at`, `persist`, `ttl`, `pttl`, `topology`) and typed collection handles (`counter`, `hash`, `list`, `set_of`, `zset`);
- Companion Nomos end-to-end model (`symbolics/models/client_e2e.edn` + probe) verifying end-to-end RF=3 failover and live shard movement (`MovementDriver`) linearizability with default `IdempotencySession` deduplication across non-idempotent operations;
- End-to-end RF=3 & `PlacementNode` integration test suite `tests/m9_client_e2e.rs` (`>= 16` tests) exercising real TCP Data Plane v2 listeners across RF=3 clusters and multi-group `PlacementNode`s:
  - all typed codecs (`Bytes`, UTF-8 `String`, decimal `i64`/`u64` interoperating with `counter().incr()`, `Json<T>`) and all 6 data structures + TTL + CAS fluent builders;
  - concurrent pipelined workloads over `TCP_NODELAY` connections (`depth >= 32`);
  - leader crash/step-down failover mid-flight with non-idempotent mutations (`INCR`, `CAS`, `LPOP`, `RPOP`, `HIncrBy`, `ZIncrBy`, `GetSet`, `Append`) verifying single execution (`linearizability` + `DedupTable` hit);
  - live shard movement (`MovementDriver` moving a shard `[1,2,3] -> [1,2,4]` under concurrent client reads/writes) verifying seamless client redirect convergence (`RouteRedirect` + `TopologyQuery`), zero lost acknowledged writes, and zero stale reads;
  - fast-fail domain errors (`WrongType`, `IntegerOverflow`, `IdempotencyConflict`, `IdempotencyWindowExpired`, `LimitExceeded`) with zero retries recorded in `HomeKvClientMetricsSnapshot`;
  - fixed-cardinality server v2 and client SDK metrics invariance under key/shard/client churn.

Completion: `cargo test --locked --no-fail-fast` green; `cargo clippy --locked --all-targets` clean; `rustfmt --check` clean; `>= 16` end-to-end tests; companion Nomos e2e model + `symbolics/run gate` green.

## M9-T5 — Spec 0009 Verification Handoff

Depends on: `M9-S0` and `M9-T1`..`M9-T4` all merged on `main`

Requirements: All `REQ-P2-*` (`REQ-P2-BASE-001`..`006`, `REQ-P2-WIRE-001`..`006`, `REQ-P2-INGRESS-001`..`005`, `REQ-P2-SDK-001`..`007`, `REQ-P2-OPS-001`..`002`)

Deliver:
- Reconcile every `REQ-P2-*` requirement, task, unit/DST/RF=3/movement test, formal Axiom/Nomos model, DST purity check, and preserved M0–M8 gate on one exact implementation commit on `main`.
- Run the complete Rust test suite (`cargo test --locked --no-fail-fast`), Clippy (`cargo clippy --locked --all-targets`), `rustfmt --check`, preserved M0/M3/M4/M5/M8 gates, AST equivalence checks (`execute_get`/`execute_write` & `install_snapshot`), DST purity audit, and full `symbolics/run gate`.
- Author `docs/m9-verification-evidence.md` recording exact commit/tree identity, PR ledger, environment/toolchain metadata, raw artifact SHA-256 digests, and honest per-requirement verdicts.
- Update `specs/0009-compact-protocol-v2-rust-sdk/verification.md` matrix rows and status to `Verified` once every mandatory item passes on that exact identity, unblocking **Spec 0010** (RESP3, expanded gRPC/HTTP-JSON & `hkvctl`) and **Spec 0011** (M6 DST cluster simulator & Jepsen-style history checker).
