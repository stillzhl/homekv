# Spec 0009 — Compact Data Plane v2 & Ergonomic Shard-Aware `HomeKvClient` Rust SDK Verification

- Status: Verified (2026-12-25, PR #139 merge 99ba684, evidence docs/m9-verification-evidence.md)
- Requirements: [`requirements.md`](requirements.md)
- Design: [`design.md`](design.md)
- Tasks: [`tasks.md`](tasks.md)
- Dependency: Spec 0008 Verified ([`docs/m8-verification-evidence.md`](../../docs/m8-verification-evidence.md), `#115`, `840c714d1105056b584149751cadb17a02032a0b`)
- Tracking issue: #128

## 1. Verification Rule

Spec 0009 advances from `Accepted` to `Verified` only when every mandatory row in §3 transitions to **PASS** on one exact implementation commit identity on `main` during `M9-T5`. All Verified M0–M8 consistency, durability, WAL, group-commit, snapshot-hardening, corruption-detection, Data Model v2, deterministic TTL, replicated deduplication, and Axiom/Nomos gates remain mandatory and unweakened (`REQ-P2-BASE-001`..`004`).

Passing only against happy-path single-node or mock transports is insufficient: verification MUST inspect real wire bytes, pre-allocation fault inputs, real RF=3 OpenRaft consensus replicas, multi-group `PlacementNode` redirects and live `MovementDriver` transitions, `SimClientTransport` deterministic fault injection, real TCP `TCP_NODELAY` multiplexing/cancellation, and fixed-cardinality metrics.

## 2. Required Environment Record

Retained evidence in `docs/m9-verification-evidence.md` MUST record:
- exact HomeKV `main` commit SHA, tree SHA, and Spec 0009 PR/merge ledger (`M9-S0`, `M9-T1`..`M9-T5`);
- exact Rust toolchain (`rustc --version`, `cargo --version`), `openraft` version, and `Cargo.lock` SHA-256 digest;
- host OS/kernel, CPU, RAM, filesystem type/mount options, and file descriptor limits;
- configured `CodecLimits` / `CodecLimitsV2`, `RuntimeLimits`, `RetryPolicy`, `IdempotencyMode`, and `DataModelLimits` defaults;
- exact test/Clippy/fmt/DST-purity/AST-equivalence/Axiom-gate commands, pass counts, and raw evidence artifact SHA-256 digests.

## 3. Requirement-to-Evidence Matrix

| Requirement | Required evidence | State |
|---|---|---|
| `REQ-P2-BASE-001` | Preserved M0–M8 linearizability, quorum-flushed WAL + local apply boundary, pure `apply()`, synchronous TTL read barrier, and Snapshot v2 / WAL recovery across full `cargo test` + preserved M0/M3/M4/M5/M8 gates (§5, §8) | PASS (on rerun; PR #139 `99ba684`, [`docs/m9-verification-evidence.md`](../../docs/m9-verification-evidence.md#requirement-verdicts), §Results, §How the formal gate caught the failures) |
| `REQ-P2-BASE-002` | Preserved 1,024-shard `XXH3_64(key) & 1023` mapping across client routing and server `WrongShard` validation; single-shard atomicity preserved (§4, §5, §6) | PASS (PR #139 `99ba684`, [`docs/m9-verification-evidence.md`](../../docs/m9-verification-evidence.md#requirement-verdicts), §Results) |
| `REQ-P2-BASE-003` | Preserved `VERSION = 1` wire codec (`decode_prefix`, `decode_request`, `decode_response`), v1-strict `serve_stream`, `ShardRequestHandler`, `ReplicatedShardRequestHandler`, and all M2–M8 tests green alongside v2 dual-version endpoints (§4, §5) | PASS (PR #139 `99ba684`, [`docs/m9-verification-evidence.md`](../../docs/m9-verification-evidence.md#requirement-verdicts), §Results) |
| `REQ-P2-BASE-004` | Zero AST diff on `ReplicatedShardRequestHandler::{execute_get, execute_write}` and `HomeKvStateMachine::install_snapshot`; `data_model` leaf `imports = #{}`; clean `symbolics/models/architecture.edn` & Axiom `40` theorems + `9` controls + all Nomos models (§10) | PASS (PR #139 `99ba684`, [`docs/m9-verification-evidence.md`](../../docs/m9-verification-evidence.md#requirement-verdicts), §Results, §Reproduction) |
| `REQ-P2-BASE-005` | `ClientTransport` + `SimClientTransport` + injectable `Arc<dyn Clock>` (`SimClock`) + `SeededRng`; DST purity audit proving zero bare `SystemTime::now()` / `Instant::now()` / `thread_rng()` in core client retry/routing/correlation state machines; bit-identical same-seed DST replay (§7) | PASS (PR #139 `99ba684`, [`docs/m9-verification-evidence.md`](../../docs/m9-verification-evidence.md#requirement-verdicts), §Additional coverage, §Reproduction) |
| `REQ-P2-BASE-006` | Bounded pre-allocation `CodecLimits` / `CodecLimitsV2` checks, bounded `max_in_flight_per_conn` and response queues, bounded `RetryPolicy` attempts/deadlines, no unbounded queues or retry storms (§4, §5, §6) | PASS (PR #139 `99ba684`, [`docs/m9-verification-evidence.md`](../../docs/m9-verification-evidence.md#requirement-verdicts), §How the formal gate caught the failures, §Additional coverage) |
| `REQ-P2-WIRE-001` | Shared `MAGIC = 0x484b`, `VERSION_V2 = 2` alongside `VERSION_V1 = 1` on dual-version listeners, strict `UnsupportedVersion` & `ReservedBits` rejection, v1-strict `decode_prefix` continuity (§4) | PASS (PR #139 `99ba684`, [`docs/m9-verification-evidence.md`](../../docs/m9-verification-evidence.md#requirement-verdicts), §Results — 26 wire tests) |
| `REQ-P2-WIRE-002` | v2 request envelope `(request_id, shard_id, flags, Option<IdempotencyToken>, DataCommand | TopologyQuery)` covering all 50+ `DataCommand` variants and `shard_id == 0` check on `TopologyQuery` (§4) | PASS (PR #139 `99ba684`, [`docs/m9-verification-evidence.md`](../../docs/m9-verification-evidence.md#requirement-verdicts), §Results — 26 wire tests) |
| `REQ-P2-WIRE-003` | v2 response envelope `(request_id, status, flags, DataResponse | DomainError(DataError) | RouteRedirect | TopologySnapshot)`, `Status::DomainError = 10` (rejected on v1, valid on v2) (§4) | PASS (PR #139 `99ba684`, [`docs/m9-verification-evidence.md`](../../docs/m9-verification-evidence.md#requirement-verdicts), §Results — 26 wire tests) |
| `REQ-P2-WIRE-004` | Strict pre-allocation enforcement (`ZeroRequestId`, `InvalidShardId`, `FrameTooLarge`, `KeyTooLarge`, `ValueTooLarge`, `BatchTooLarge`, `TrailingBytes`, `Truncated`), anti-OOM bounded element capacity, zero panics across arbitrary/truncated inputs (§4) | PASS (PR #139 `99ba684`, [`docs/m9-verification-evidence.md`](../../docs/m9-verification-evidence.md#requirement-verdicts), §Results — 26 wire tests) |
| `REQ-P2-WIRE-005` | Arbitrary binary length-delimited keys/values/fields/members without UTF-8 assumptions; `TotalF64` rejects `NaN`/`±inf` and normalizes `-0.0 -> +0.0` on wire decode (§4) | PASS (PR #139 `99ba684`, [`docs/m9-verification-evidence.md`](../../docs/m9-verification-evidence.md#requirement-verdicts), §Results — 26 wire tests) |
| `REQ-P2-WIRE-006` | `TopologyQuery` & `TopologySnapshot` round-trip and semantics returning committed `(cluster_id, placement_epoch, nodes, shards)` without exposing uncommitted `pending_movement` voters (§4, §5) | PASS (PR #139 `99ba684`, [`docs/m9-verification-evidence.md`](../../docs/m9-verification-evidence.md#requirement-verdicts), §Results — wire & ingress tests) |
| `REQ-P2-INGRESS-001` | Recomputing `shard_for_key(op.key()) == request.shard_id` prior to `CommittedRouteResolver` / catalog / Raft lookup across local, single-group, and multi-group v2 handlers; `TopologyQuery` non-zero shard rejection (§5) | PASS (PR #139 `99ba684`, [`docs/m9-verification-evidence.md`](../../docs/m9-verification-evidence.md#requirement-verdicts), §Results — 19 ingress tests) |
| `REQ-P2-INGRESS-002` | Local `ShardRequestHandler` v2 execution through `ShardStore::try_execute_at`, honoring `CommittedRouteResolver`, `RouteHintProvider`, `DomainError` mapping, and `ShardEngineError` status translation (§5) | PASS (PR #139 `99ba684`, [`docs/m9-verification-evidence.md`](../../docs/m9-verification-evidence.md#requirement-verdicts), §Additional coverage — backpressure) |
| `REQ-P2-INGRESS-003` | Replicated single-group (`ReplicatedShardRequestHandler` v2) & multi-group (`PlacementNode`) Data v2 execution via `ReplicatedDataRuntime::execute`, bounded semaphore (`Overloaded`), detached write future, `NotLeader` -> `StaleRouteOrNotOwner` + `RouteRedirect` with leader endpoint hint, `DomainError` mapping (§5, §8) | PASS (PR #139 `99ba684`, [`docs/m9-verification-evidence.md`](../../docs/m9-verification-evidence.md#requirement-verdicts), §Results — 19 ingress tests & Follow-up) |
| `REQ-P2-INGRESS-004` | `PlacementNode` Data Plane v2 listener + `TopologyProvider` serving `TopologySnapshot` strictly from committed `CatalogState` + advisory `group_leader` hints, failing closed (`ClosedOrUnavailable`) when uninitialized (§5, §8) | PASS (PR #139 `99ba684`, [`docs/m9-verification-evidence.md`](../../docs/m9-verification-evidence.md#requirement-verdicts), §Results — 19 ingress tests) |
| `REQ-P2-INGRESS-005` | `execute_get`/`execute_write` ASTs untouched in `src/raft_data_plane.rs` and `symbolics/models/architecture.edn` updated strictly in sync for v2 ingress edges (§5, §10) | PASS (PR #139 `99ba684`, [`docs/m9-verification-evidence.md`](../../docs/m9-verification-evidence.md#requirement-verdicts), §Reproduction AST audit) |
| `REQ-P2-SDK-001` | `HomeKvClient` default `IdempotencySession` attaching `(client_id, seq_no)` on non-idempotent/conditional writes (`REQ-RETRY-003`), exact token reuse across all retries, explicit-token and opt-out modes (§6, §8) | PASS (PR #139 `99ba684`, [`docs/m9-verification-evidence.md`](../../docs/m9-verification-evidence.md#requirement-verdicts), §How the formal gate caught the failures, §Additional coverage) |
| `REQ-P2-SDK-002` | Shard-aware `ShardRouteCache` computing `shard_for_key`, monotonic updates from `TopologySnapshot` and `RouteRedirect`, coalesced cold/stale topology refresh without oscillation (§6, §8) | PASS (PR #139 `99ba684`, [`docs/m9-verification-evidence.md`](../../docs/m9-verification-evidence.md#requirement-verdicts), §Additional coverage — live movement) |
| `REQ-P2-SDK-003` | Persistent `TCP_NODELAY` multiplexed connections (`max_in_flight_per_conn`), out-of-order `request_id` correlation, clean caller drop/cancellation without TCP framing corruption, clean failure propagation on EOF (§6) | PASS (PR #139 `99ba684`, [`docs/m9-verification-evidence.md`](../../docs/m9-verification-evidence.md#requirement-verdicts), §Results — 20 core tests) |
| `REQ-P2-SDK-004` | Bounded `RetryPolicy` (`Clock` + `SeededRng` jitter), retrying `StaleRouteOrNotOwner`, `Overloaded`, `ClosedOrUnavailable`, `DuplicateInflightRequestId`, and safe transport errors; fail-closed `AmbiguousOutcome` on untokenized post-send disconnects; fast-fail on `DomainError` / `WrongShard` / `MalformedRequest` (§6, §8) | PASS (PR #139 `99ba684`, [`docs/m9-verification-evidence.md`](../../docs/m9-verification-evidence.md#requirement-verdicts), §How the formal gate caught the failures) |
| `REQ-P2-SDK-005` | `ClientTransport` + `TcpClientTransport` + `SimClientTransport` exercising real codec/multiplexer/retry state machine under injected drops, disconnects, latency, and partitions (§7) | PASS (PR #139 `99ba684`, [`docs/m9-verification-evidence.md`](../../docs/m9-verification-evidence.md#requirement-verdicts), §Additional coverage — election after commit & deterministic replay) |
| `REQ-P2-SDK-006` | `KvEncode` / `KvDecode` for `Vec<u8>`, `&[u8]`, `String`, `&str`, `[u8; N]`, `i64`/`u64`/`i32`/`u32` (interoperable with `Int64`/`Incr`), and `Json<T>`, failing cleanly on decode errors (§6) | PASS (PR #139 `99ba684`, [`docs/m9-verification-evidence.md`](../../docs/m9-verification-evidence.md#requirement-verdicts), §Results — 16 end-to-end tests) |
| `REQ-P2-SDK-007` | Ergonomic fluent KV (`SetBuilder`, `DelBuilder`, TTL, CAS), `topology()`, and typed handles (`counter`, `hash`, `list`, `set_of`, `zset`) executing end-to-end against RF=3 & `PlacementNode` clusters (§6, §8) | PASS (PR #139 `99ba684`, [`docs/m9-verification-evidence.md`](../../docs/m9-verification-evidence.md#requirement-verdicts), §Additional coverage — live movement & independent progress) |
| `REQ-P2-OPS-001` | Server `DataPlaneV2MetricsSnapshot` & `HomeKvClientMetricsSnapshot` accurately tracking requests, v1/v2 frames, topology queries/refreshes, redirects, retries by cause, tokens minted, domain errors, connections, and in-flight counts (§9) | PASS (PR #139 `99ba684`, [`docs/m9-verification-evidence.md`](../../docs/m9-verification-evidence.md#requirement-verdicts), §Results) |
| `REQ-P2-OPS-002` | Fixed scalar cardinality invariant on both server v2 and client metrics under key, shard, client, and endpoint churn (§9) | PASS (PR #139 `99ba684`, [`docs/m9-verification-evidence.md`](../../docs/m9-verification-evidence.md#requirement-verdicts), §Additional coverage — cardinality: 24 runtime & 17 client) |

## 4. Wire v2 Codec, Bounds, and v1 Coexistence Verification

Mandatory tests (`M9-T1` >= 25 tests):
1. Golden byte-vector checks for v2 request/response envelopes (`MAGIC = 0x484b`, `VERSION_V2 = 2`, big-endian header, optional `IdempotencyToken`).
2. Lossless round-trip across every `DataCommand` variant (`Bytes`, `Int64`, `Hash`, `List`, `Set`, `ZSet`, `CAS`, `TTL`), every `DataResponse` variant, every `DataError` variant, `RouteRedirect`, and `TopologySnapshot`.
3. Arbitrary non-UTF-8 binary keys, values, hash fields/values, list elements, set members, and zset members (`0x00`, `0xff` bytes preserved identically).
4. `TotalF64` wire safety: `NaN`, `+inf`, `-inf` rejected cleanly; `-0.0` normalized to `+0.0`.
5. Pre-allocation `CodecLimits` / `CodecLimitsV2` enforcement:
   - `FrameTooLarge` rejected in `decode_prefix_versioned` before payload read/allocation;
   - `ZeroRequestId`, `InvalidShardId` (`1024`), `KeyTooLarge`, `ValueTooLarge`, `BatchTooLarge`, `ReservedBits`, `InvalidOperation`, `InvalidStatus`, `TrailingBytes`, `Truncated` at every offset `0..wire.len()`;
   - forged huge element count (`0xFFFF_FFFF`) in a small frame fails immediately with `CodecError` without attempting gigabyte allocation.
6. `TopologyQuery` header validation: `shard_id != 0` or `HAS_IDEMPOTENCY_TOKEN` set fails closed.
7. Backward compatibility (`REQ-P2-BASE-003`): v1 `decode_prefix` / `decode_request` / `decode_response` continue rejecting `version = 2` and `Status::DomainError = 10`, while v2 dual-version prefix parser accepts both `1` and `2`.

## 5. Local, Replicated RF=3, and Multi-Group Ingress + `TopologyQuery` Verification

Mandatory tests (`M9-T2` >= 15 tests):
1. Dual-version connection multiplexing: one TCP listener (`serve_listener_v2`) serving interleaved `VERSION_V1` and `VERSION_V2` pipelined requests on the same socket without interference.
2. Pre-routing shard check (`REQ-P2-INGRESS-001`): mismatched `shard_id` rejected with `Status::WrongShard` without consulting `CommittedRouteResolver` or mutating state, including when the node is not a voter for either shard.
3. Local `ShardRequestHandler` v2 execution: all 6 types, CAS, TTL, `IdempotencyToken`, `DataError` -> `Status::DomainError`, `QueueFull -> Overloaded`, `RouteRedirect` -> `StaleRouteOrNotOwner`.
4. Replicated RF=3 `ReplicatedShardRequestHandler` v2 execution:
   - writes commit through `ReplicatedDataRuntime::execute` (quorum WAL + local leader apply);
   - linearizable read-time `ExpireBatch` barrier over Data Plane v2 eliminates zombie reads on expired keys even after immediate leader crash (`REQ-DM-TTL-002`);
   - follower or stepped-down leader returns `Status::StaleRouteOrNotOwner` + `RouteRedirect` carrying committed `route_epoch`, `leader_hint`, and leader data endpoint hint;
   - `DataError` (`WrongType`, `IntegerOverflow`, `IdempotencyConflict`, `IdempotencyWindowExpired`) returns `Status::DomainError` cleanly without panics or consensus corruption;
   - bounded admission returns `Status::Overloaded` on saturation, and client disconnect after admission does not abort a committed Raft mutation.
5. Multi-group `PlacementNode` Data Plane v2 + `TopologyQuery`:
   - `TopologyQuery` returns committed `CatalogState` nodes/shards + advisory `leader_hint` and fails closed (`ClosedOrUnavailable`) when uninitialized;
   - pending movement (`MovementPhase::CatchUp` / `Promote`) never appears as active voter membership in `TopologySnapshot` or grants write authority (`REQ-M4-ROUTE-004`).

## 6. `HomeKvClient` Pipelining, Cancellation, Route Cache, and Typed Codec/Handle Verification

Mandatory tests (`M9-T3` >= 16 tests, `M9-T4` >= 16 tests):
1. Concurrent pipelined execution (`depth >= 32`) over persistent `TCP_NODELAY` connections with out-of-order server completion correlated by `request_id`.
2. Mid-flight caller future drop/cancellation under active pipelined load: cancelled call cleans up its pending entry cleanly while subsequent and concurrent requests on the exact same TCP connection complete without framing errors.
3. `ShardRouteCache` monotonic convergence: older epoch `TopologySnapshot` / `RouteRedirect` ignored; newer epoch or updated `leader_hint` within same epoch updates route without infinite redirect loops.
4. `RetryPolicy` classification:
   - `StaleRouteOrNotOwner`, `Overloaded`, `ClosedOrUnavailable`, `DuplicateInflightRequestId` retried cleanly within bounds;
   - `DomainError` (`WrongType`, `IntegerOverflow`, `IdempotencyConflict`, `IdempotencyWindowExpired`, `LimitExceeded`), `WrongShard`, `MalformedRequest` fail immediately on attempt 1 (`retries_total == 0`).
   - `IdempotencyMode::Disabled` + post-send transport disconnect on non-idempotent command (`INCR`/`CAS`) fails closed with `ClientError::AmbiguousOutcome` without silent double execution.
5. `KvEncode` / `KvDecode` matrix (`Bytes`, `&[u8]`, `String`, `&str`, `[u8; N]`, `i64`/`u64`/`i32`/`u32` interoperating with `counter().incr()`, `Json<T>`) + invalid decode fail-closed tests.
6. Fluent KV/TTL/CAS (`SetBuilder`, `DelBuilder`) and typed handle (`counter`, `hash`, `list`, `set_of`, `zset`) end-to-end tests against real RF=3 clusters.

## 7. TigerBeetle-Style Deterministic Simulation Testing (DST) & Purity Verification

Mandatory tests (`M9-T3`, `M9-T5`):
1. `SimClientTransport` fault-injection tests:
   - packet/frame drop **before** server execution + retry succeeds once;
   - packet/frame drop **after** server commit (`INCR`, `CAS`, `LPOP`) + leader failover + retry with same `IdempotencyToken` succeeds via `DedupTable` hit with **exact single execution** (`REQ-P2-SDK-001`);
   - simulated connection reset mid-pipeline + endpoint partition + `SimClock`-driven exponential backoff convergence.
2. **Same-seed replay invariance (`REQ-P2-BASE-005`)**: Running a randomized multi-client, multi-shard workload with packet drops, connection resets, and route redirects twice from the same `u64` `SeededRng` seed and `SimClock` schedule produces bit-for-bit identical operation outcomes, client metrics snapshots, and server shard `state_digest()`s.
3. **DST purity audit**: Static/unit test check verifying **zero** bare `SystemTime::now()`, `Instant::now()`, `thread_rng()`, or `rand::random()` calls inside core client retry, route-cache, correlation, and backoff state machines (`src/client.rs` production paths outside `TcpClientTransport` OS socket/sleep boundaries).

## 8. End-to-End RF=3 Failover, Live Shard Movement, and Linearizability Verification

Mandatory tests (`M9-T4`):
1. **RF=3 leader failover under active client traffic**: Client executes pipelined non-idempotent mutations (`INCR`, `CAS`, `LPOP`, `RPOP`, `HIncrBy`, `ZIncrBy`, `GetSet`, `Append`) while the shard leader is killed/stepped down; client converges via `RouteRedirect` / `TopologyQuery`, retries with the identical `IdempotencyToken`, and final state + `DedupTable` invariants confirm exact single execution and read-your-write linearizability.
2. **Live shard movement (`MovementDriver`) under concurrent client load**: Moving a shard from `[1, 2, 3]` to `[1, 2, 4]` via real `PlacementNode` + `MovementDriver` while `HomeKvClient` runs continuous concurrent reads and tokenized writes; zero acknowledged writes lost, zero stale reads observed, and client converges seamlessly to `[1, 2, 4]` at the bumped `PlacementEpoch`.
3. **Multi-shard parallel load**: Concurrent client tasks driving shards owned by distinct leaders verify independent shard progress when one shard experiences a leader election or fault (`REQ-M4-GROUP-006`).

## 9. Observability & Fixed-Cardinality Verification

Mandatory tests (`M9-T2`, `M9-T3`, `M9-T4`):
1. Server `DataPlaneV2MetricsSnapshot` accurately reflects `requests_total`, `v1_frames_total`, `v2_frames_total`, `topology_queries_total`, `redirects_sent_total`, `not_leader_redirects_total`, `domain_errors_total`, `active_connections`, and `in_flight_requests`.
2. `HomeKvClientMetricsSnapshot` accurately reflects `requests_total`, `requests_succeeded`, `requests_failed`, `v2_frames_sent`, `v2_frames_received`, `redirects_received`, `topology_refreshes`, `retries_total` (and per-cause breakdown), `idempotency_tokens_minted`, `domain_errors_received`, `active_connections`, and `in_flight_requests`.
3. Fixed-cardinality invariance (`REQ-P2-OPS-002`): Metric field/key schema stays strictly constant between a 10-key/1-shard workload and a 5,000-key/256-shard/100-task churn workload.

## 10. Formal Axiom / Nomos Obligations

During implementation slices `M9-T1`–`M9-T4`, `symbolics/` is extended cleanly (with `symbolics/run gate` passing on every PR):
- `symbolics/drive.clj` `:scope` generalized cleanly to accept `(:files pilot)` alongside `#{"src/" "tests/"}` (`M9-T1`);
- `symbolics/models/architecture.edn` updated in `M9-T2` to authorize reviewed v2 edges for `raft_data_plane` and `placement_node` while keeping `data_model` strict leaf `#{}` (`REQ-DM-BASE-003/data-model-leaf`), keeping `honey_bees` banned, and keeping `raft_storage` restricted to `placement_node`;
- Unchanged AST digests on `ReplicatedShardRequestHandler::{execute_get, execute_write}` (`symbolics/models/structure.edn`) and `HomeKvStateMachine::install_snapshot` (`symbolics/probes/structure/examples/admission.rs`), plus all `40` Z3 theorems and `9` controls;
- Four new bounded Nomos models:
  1. `homekv/protocol-v2-wire` (`M9-T1`, `>= 12` observations): v1 coexistence, pre-allocation bounds, `TotalF64`, lossless `DataCommand`/`DataResponse`/`DataError`/`TopologySnapshot` round-trips;
  2. `homekv/protocol-v2-ingress` (`M9-T2`): pre-routing `WrongShard`, non-voter & `NotLeader` `RouteRedirect`, linearizable TTL read barrier + replicated dedup over v2 wire, `TopologyQuery` committed isolation;
  3. `homekv/client-sdk-contracts` (`M9-T3`): monotonic `ShardRouteCache`, `IdempotencyToken` reuse across retries, fast-fail domain errors, `AmbiguousOutcome` on untokenized disconnect, fixed-cardinality client metrics;
  4. `homekv/client-e2e-contracts` (`M9-T4`): RF=3 failover and live `MovementDriver` shard movement linearizability + single execution through `HomeKvClient`.

## 11. Honesty Rule and Known Limitations

- Spec 0009 inherits [`specs/0008-rich-data-structures-ttl-cas/verification.md`](../0008-rich-data-structures-ttl-cas/verification.md) §11: any latency or throughput numbers observed during M9 development or integration testing are engineering sanity characterizations on the recorded VM/filesystem identity (`authoritative_performance_result: false`), not public comparative release claims (those belong to Spec `0011`+ after M6 simulation & dedicated benchmark hardware profiling).
- Known limitations carried explicitly:
  - Cross-shard multi-key atomic transactions remain unsupported (`REQ-P2-BASE-002`);
  - RESP2/RESP3, expanded Tonic gRPC / Axum HTTP-JSON, and `hkvctl` UX belong to downstream **Spec 0010**;
  - TLS/mTLS transport encryption and multi-cluster Jepsen/DST cluster simulation belong to later specs (`Specs 0010–0011`).
