# Spec 0017 — Design

- Status: Review
- Requirements: [`requirements.md`](requirements.md)
- Tasks: [`tasks.md`](tasks.md)
- Verification: [`verification.md`](verification.md)

## 1. Repository Grounding (`origin/main` @ `5d8487de7359e5f931fb21b9877902939956d1be`, `v1.0.0`)

Verified exact source locations before Wave 2 implementation:
- **CLI & Admin**:
  - `src/bin/homekv.rs`: `ClusterModeArg` (`:1741`), `ActorWriteConsistencyArg` (`:1748`), `ActorReadConsistencyArg` (`:1757`), `--actor_write_consistency` / `--actor_read_consistency` (`:1946-1951`), `validate_actor_cli_options` (`:2294`), `MetricsState` (`:2444`, constructed at lines `:292`, `:4932`, `:5065`, `:5308`, `:5460`, `:5586`, `:5946`), gRPC `admin_status` (`:1623-1640`), HTTP `AdminStatus` (`:4552-4571`), `run_actor` (`:5129-5310`), `main` dispatch (`:5546-5555`, note `opt.placement` also enters `run_placement`).
  - Existing unit test `actor_cli_defaults_are_fail_closed_and_hkvmem_compatible` (`src/bin/homekv.rs:5650-5660`) asserts `actor_opt.actor_write_consistency == ActorWriteConsistencyArg::Linearizable` and `actor_opt.actor_read_consistency == ActorReadConsistencyArg::Linearizable`.
  - `api/proto/homekv_service.proto:715-725`: `AdminStatusResponse` currently uses tags `1..=9` (`metrics = 9`). Next free proto tag is **`10`** (`string consistency = 10;`).
  - `src/bin/hkvctl.rs:1174,1228-1246`: HTTP `AdminCmd::Status` passes through the server JSON body; gRPC `AdminCmd::Status` constructs a JSON object explicitly and must include `"consistency": resp.consistency`.
- **Cluster Actor & Data Plane**:
  - `src/cluster/actor/replication.rs`: `ReplicaStamp::next` (`:63`), `WriteConsistency` (`:86`), `ReadConsistency` (`:121`), `ReplicationConfig` (`:157`, default is `One`/`LocalOne`, `RF = 1`).
  - `src/cluster/actor/messages.rs`: `ClusterWireMessage` (`:364`, variants include `ReplicateEntry` at `:391`, `InstallShardSnapshot` at `:469`), `ActorClusterMetricsSnapshot::SERIES_COUNT = 24` (`:614`).
  - `src/cluster/actor/coordinator_actor.rs`: `NodeShardDirectory` (`:117`), `TouchedShardBitmap` (`:60`), `ClusterNodeActor::build_directory` (`:178`), `ReplicateEntry` handler (`:690`), `InstallShardSnapshot` handler (`:1044`), `FetchShardSnapshot` handler (`:1075`).
  - `src/cluster/actor/node.rs`: `ActorDataPlaneHandler::try_handle_v2_fast` (`:574`), `try_handle_v2_get_into_batched` (`:617`), `ActorClusterNode::start` (`:738`), `ActorClusterNode::shutdown` (`:1498`), `spawn_node_lease_heartbeat` (`:1529`).
  - `src/cluster/actor/shard_actor.rs`: `ShardReadFastView` (`:188`, `try_read` at `:521`, `try_read_bytes_into` at `:583`), `WriteConsistency::One` persist+tell path (`:3915-3948`), `ApplyReplicaSync` (`:4007-4074`), `ExportSnapshot` (`:5155`), `ExportAndPushSnapshot` (`:5166`), `InstallSnapshot` (`:5190`).
  - `src/data_plane_runtime.rs`: `RequestHandlerV2` trait (`:254-283`), `try_handle_v2_get_into_batched` call site (`:1818`), `try_handle_v2_fast` call site (`:1977`), `DataPlaneV2MetricsSnapshot::SERIES_COUNT = 24` (`:315`).
  - `src/resp_gateway.rs`: `RespBackend::Handler` calls `try_handle_v2_fast` (`:954`) before falling back to `handle_v2`.
- **Protected & Base-Controller Constraints**:
  - `16` `symbolics/models/architecture.edn` modules (`0` diff bytes).
  - `4` pinned `requirements.md` blobs (`0001`, `0005`, `0006`, `0007`, `0` diff bytes).
  - `11` existing `benchmarks/results/*.json` files untouched; any new JSON has `"authoritative_performance_result": false`, non-empty `"host.non_authoritative_reasons"`, and exact SHA-256 hex digest in `docs/v1-benchmark-report.md` (`symbolics/probes/v1_release_certification.rs:301-318`).
  - `Cargo.toml` `version = "1.0.0"`, `Cargo.lock` `330` `[[package]]` entries (`0` new).
  - `docs/roadmap.md` keeps exact `roadmap.matches("— \`Verified\`").count() == 6` (`v1_release_certification.rs:471`).
  - `specs/0001..0016/*/verification.md` stay `- Status: Verified`.
  - Fixed metrics counts: `SINGLE_METRICS_SERIES_COUNT = 33`, `ACTOR_METRICS_SERIES_COUNT = 61`, `RAFT_METRICS_SERIES_COUNT = 31`, `DataPlaneV2MetricsSnapshot::SERIES_COUNT = 24`, `ActorClusterMetricsSnapshot::SERIES_COUNT = 24`.
  - `VoprBugMutation::ALL.len() == 6`.

## 2. CLI Flag, Conflict Resolution & Admin Surfacing

Traces to `REQ-C5-001`.

### 2.1 `ConsistencyLevelArg` & Conflict Detection
```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum ConsistencyLevelArg {
    Strong,
    Eventual,
}
```
- Add to `Opt`:
  ```rust
  #[arg(long = "consistency", value_enum)]
  consistency: Option<ConsistencyLevelArg>,
  ```
- Keep `--actor_write_consistency` / `--actor_read_consistency` fields defaulting to `Linearizable` so existing `actor_cli_defaults_are_fail_closed_and_hkvmem_compatible` stays valid, OR detect explicit user presence via `clap::CommandFactory` / `ArgMatches::value_source("actor_write_consistency") == Some(ValueSource::CommandLine)` in a pure helper `resolve_consistency_options(...)`:
  - **When `opt.placement || opt.cluster_mode == ClusterModeArg::Raft`**:
    - `Some(ConsistencyLevelArg::Eventual)` -> `Err("--consistency eventual is not supported in raft/placement mode")` (fail closed before binding ports).
    - `None | Some(ConsistencyLevelArg::Strong)` -> `active_consistency = "strong"`.
  - **When `opt.cluster_mode == ClusterModeArg::Single`**:
    - `Some(ConsistencyLevelArg::Eventual)` -> `Err("--consistency eventual is not supported in single mode")` (fail closed before binding ports).
    - `None | Some(ConsistencyLevelArg::Strong)` -> `active_consistency = "strong"`.
  - **When `opt.cluster_mode == ClusterModeArg::Actor`**:
    - `Some(ConsistencyLevelArg::Eventual)`:
      - If `--actor_write_consistency` was explicitly set to anything other than `One` -> `Err` (fail closed).
      - If `--actor_read_consistency` was explicitly set to anything other than `LocalOne` -> `Err` (fail closed).
      - Maps to `(WriteConsistency::One, ReadConsistency::LocalOne)`, `active_consistency = "eventual"`.
    - `Some(ConsistencyLevelArg::Strong)`:
      - If `--actor_write_consistency` was explicitly set to anything other than `Linearizable` -> `Err` (fail closed).
      - If `--actor_read_consistency` was explicitly set to anything other than `Linearizable` -> `Err` (fail closed).
      - Maps to `(WriteConsistency::Linearizable { .. }, ReadConsistency::Linearizable { .. })`, `active_consistency = "strong"`.
    - `None`:
      - Use resolved `(actor_write_consistency, actor_read_consistency)`.
      - Derive `active_consistency`:
        - `(Linearizable, Linearizable)` -> `"strong"`
        - `(One, LocalOne)` -> `"eventual"`
        - otherwise -> `"tunable"`
- Call `resolve_consistency_options(...)` right alongside `validate_server_security(&opt)?` in `main()` (`src/bin/homekv.rs:5534`), **strictly before** any `TcpListener::bind` or actor startup.
- Store `consistency: &'static str` on `MetricsState` (`src/bin/homekv.rs:2444`) and expose it in:
  - `GET /v1/admin/status` JSON (`"consistency": state.consistency`).
  - `homekv.v1.AdminStatusResponse` proto field **`string consistency = 10;`**.
  - gRPC `admin_status` (`consistency: self.state.consistency.to_string()`).
  - `hkvctl admin status` gRPC JSON builder (`"consistency": resp.consistency`). HTTP mode automatically prints/parses the server JSON body containing `"consistency"`.

## 3. Zero-Hop Eventual Fast Path & Batched Async Replication

Traces to `REQ-C5-002`.

```text
Client (Compact v2 / RESP3 Cluster)
   |
   +--> try_handle_v2_get_into_batched / try_handle_v2_fast
           |
           +--[Memory + One + LocalOne]---> EventualMemoryShard[shard_id] (#[repr(align(64))], 1,024 slots)
           |                                  - GET/SET/DEL/all DataCommand synchronously (0 mailbox hop, 0 spawn)
           |                                  - SET/DEL mints ReplicaStamp::next(...), marks touched_bitmap
           |                                  - enqueues BatchedReplicaEntryWire -> AsyncReplicationBatcher
           |
           +--[Disk + LocalOne reads]-----> ShardReadFastView::try_read_local_one* (0-RTT, no lease check, TTL ok)
           |
           +--[Disk + One writes]---------> ShardReplicaActor (EventSourced -> ActorWalStore)
                                              - outbound fire-and-forget delta -> AsyncReplicationBatcher
                                              |
                                              v
                                   AsyncReplicationBatcher (per peer)
                                     - flush at 256 entries OR 2 ms tick
                                     - hot-key dedup keeping highest ReplicaStamp
                                     - sends ClusterWireMessage::BatchReplicateEntries
                                     - explicit flush on shutdown() & test barrier
                                              |
                                              v
                                   Sibling peer ClusterNodeActor
                                     - if EventualMemoryShard active: direct LWW merge (stamp > cur_stamp)
                                     - else: ShardReplicaCommand::ApplyReplicaSync (WAL path)
                                     - increments replica_syncs_applied_total / replica_stale_syncs_ignored_total
```

### 3.1 Wire Protocol Additions (`src/cluster/actor/messages.rs`)
```rust
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchedReplicaEntryWire {
    pub shard_id: u16,
    pub epoch: u64,
    pub stamp: ReplicaStamp,
    pub key: Vec<u8>,
    /// `bincode`-serialized `Option<EntryRecord>` (`None` = tombstone).
    pub record_bincode: Vec<u8>,
}
impl Schema for BatchedReplicaEntryWire {}

// Added to ClusterWireMessage:
BatchReplicateEntries {
    entries: Vec<BatchedReplicaEntryWire>,
},
```
- Existing `ClusterWireMessage::ReplicateEntry` remains untouched for `LocalQuorum`, `Quorum`, `All`, and read-repair paths.

### 3.2 `AsyncReplicationBatcher` (`src/cluster/actor/node.rs` / shared helper)
- Owned per `ActorClusterNode` (shared via `Arc` inside `NodeShardDirectory` and `ShardReplicaActor` runtime for `Disk` mode).
- Parameters: `MAX_BATCH_ENTRIES = 256`, `FLUSH_INTERVAL = Duration::from_millis(2)`.
- State per target peer `ClusterNodeId`:
  - `pending: BTreeMap<(u16, Vec<u8>), BatchedReplicaEntryWire>` (or `HashMap` + order queue / `Vec` indexed by `(shard_id, key)` for O(1) overwrite deduplication).
  - On enqueue: if an entry for `(shard_id, key)` already exists for that peer, overwrite strictly when `incoming.stamp > existing.stamp` (deduplicating hot-key overwrites before serialization/network send!).
  - When `peer_map.len() >= 256`, drain and `peer_ref.tell(ClusterWireMessage::BatchReplicateEntries { entries })` immediately without blocking the request path.
  - Background Tokio task flushes every `2 ms` (using `MissedTickBehavior::Skip`) whenever any peer queue is non-empty.
  - **Bounded memory & graceful backpressure**: cap per-peer buffered bytes/entries if a peer is unreachable (Wait: drop oldest or evict/flush on `tell`? `tellus::ActorRef::tell` is async-queued; if peer is absent from `dir.peers`, do not retain unbounded entries for dead peers — snapshot push on reconnect/join recovers them via `touched_bitmap`).
  - **Deterministic flush barrier**: `flush_async_replication(&self)` drains all pending per-peer buffers synchronously into `peer_ref.tell(...)` and is called automatically in `ActorClusterNode::shutdown()` before stopping the `ActorSystem`.
  - Keep `ActorClusterMetricsSnapshot::SERIES_COUNT == 24` unchanged (do NOT add new fields to `ActorClusterMetricsSnapshot`!).

### 3.3 `#[repr(align(64))]` `EventualMemoryShard`
- Stored as `Option<Arc<[EventualMemoryShard]>>` (`1,024` cache-line-aligned slots) on `NodeShardDirectory`, allocated **only** when `ActorPersistenceConfig::Memory` AND `write_consistency == WriteConsistency::One` AND `read_consistency == ReadConsistency::LocalOne`.
- Slot layout (64-byte aligned to eliminate false sharing across worker threads):
  ```rust
  #[repr(align(64))]
  pub struct EventualMemoryShard {
      inner: std::sync::RwLock<EventualShardState>, // zero new Cargo deps (Cargo.lock == 330)
  }
  ```
  *(Uses `std::sync::RwLock` exclusively so `Cargo.lock` stays strictly at `330` `[[package]]` entries with `0` `parking_lot`.)*
- `EventualShardState`:
  - `data: ShardData` (reusing `crate::data_model::ShardData` directly with zero edits to `src/data_model.rs`!)
  - `fast_bytes: FxHashMap<Vec<u8>, (ReplicaStamp, u64, Vec<u8>)>` (disjoint single-lookup hot store for plain TTL-free `DataValue::Bytes`; demotes cleanly on rich/TTL/token/DEL writes and merges transparently in snapshots/reads)
  - `key_stamps: FxHashMap<Vec<u8>, ReplicaStamp>`
  - `epoch: u64`, `origin_seq: u64`, `max_stamp: ReplicaStamp`
- **Replication transport (`BatchReplicateRaw` & `FastReplHub`)**: `AsyncReplicationBatcher` coalesces deltas into flat `ClusterWireMessage::BatchReplicateRaw` (`48B` header, zero-alloc `InlineKey` `<=24B` dedup) alongside `BatchReplicateEntries`. Persistent loopback TCP `FastReplHub` (`128 KiB` sliding `read_buf` + recycled buffer pool) is enabled **strictly under `ActorQuicTlsMode::InsecureDev` + `EventualMemoryShard`**; production `ActorQuicTlsMode::MutualTls` never binds, dials, emits, or accepts `SetFastReplEndpoint` and replicates strictly over `tellus` QUIC mTLS.
- Wait — **read-lock concurrency**: `GET` on `try_handle_v2_get_into_batched` takes `inner.read()` (or `try_read()` falling back if contended), checks `record.is_expired(ts_ms)` only when `expires_at_ms.is_some()`, appends raw bytes directly into `out: &mut Vec<u8>` with zero heap allocation, and returns `Some(Ok(found))`. No lease deadline check!
- **Mutation execution** (`SET`, `DEL`, and all `DataCommand` variants including hashes, lists, sets, sorted sets, counters, TTL, CAS):
  - Takes `inner.write()`, computes `ts_ms = clock.now_ms().max(state.data.logical_clock_ms)`, mints `next_seq = state.origin_seq.saturating_add(1)` and `stamp = ReplicaStamp::next(state.max_stamp, ts_ms, self_node_id, next_seq)`.
  - Applies command using existing `eval_command_on_key_state` (matching `shard_actor.rs:3871` semantics identically, including `IdempotencyToken` dedup table handling and TTL/CAS conditions).
  - If `next_state.record != prev_entry`: updates `data`, `key_stamps[key] = stamp`, `max_stamp`, `origin_seq`, releases the shard lock **before** encoding/enqueuing into `AsyncReplicationBatcher` for all `RF - 1` sibling peers, marks `touched_bitmap`, and increments `coordinated_writes_total` + `quorum_writes_completed`.
  - If unchanged (e.g., failed NX/XX CAS), replies immediately without replicating.
  - Note: in `EventualMemoryShard`, `try_handle_v2_fast` can execute synchronous reads AND writes with zero `tokio::spawn` and zero actor mailbox hop! Note `src/data_plane_runtime.rs:1977` and `src/resp_gateway.rs:954` already invoke `try_handle_v2_fast` first, automatically accelerating both Compact v2 and RESP3 Cluster traffic!
  - Let's also check `DataPlaneV2Metrics` / `ActorClusterMetrics`: increment `coordinated_reads_total` + `quorum_reads_completed` (via `flush_fast_get_metrics` for batched GETs, **without** incrementing `local_lease_reads_total` for `LocalOne`!). Note: `flush_fast_get_metrics` currently increments all three (`coordinated_reads_total`, `local_lease_reads_total`, `quorum_reads_completed` at `src/cluster/actor/node.rs:654-670`). Gate `local_lease_reads_total` increment on `matches!(dir.replication.read_consistency, ReadConsistency::Linearizable { .. })`!
- **Inbound merge & snapshot parity**:
  - `ClusterWireMessage::BatchReplicateEntries` and `ClusterWireMessage::ReplicateEntry`: when `eventual_shards` is active on `ClusterNodeActor`, merge directly under lock:
    - Validate `shard_for_key(&key).as_u16() == shard_id`.
    - If `key_stamps.get(&key).is_some_and(|cur| stamp <= *cur)` -> increment `replica_stale_syncs_ignored_total`, skip (and ack `ok: true` if `ack_to` is `Some`).
    - Otherwise -> advance `hlc_ts_ms` floor, insert `stamp`, call `state.data.sync_entry_record(stamp.hlc_ts_ms, key, record)` (preserving tombstones via `key_stamps[key] = stamp` with entry removed when `record.is_none()`!), mark `touched_bitmap`, increment `replica_syncs_applied_total` (and ack `ok: true` if `ack_to` is `Some`).
  - `ExportSnapshot` / `ExportAndPushSnapshot` / `InstallSnapshot`: when `eventual_shards` is active, export/merge directly against `EventualMemoryShard` (preserving `key_stamps`, `max_stamp`, `logical_clock_ms`, tombstones, and `dedup` table) so node joins, deaths, and live reconfigurations converge cleanly.
  - Note on `ReplicateEntry` / `ExportAndPushSnapshot` in `ClusterNodeActor`: because `EventualMemoryShard` replaces the lazy `ShardReplicaActor` on the memory `One`/`LocalOne` path, make sure **every** `ClusterNodeActor` handler (`FetchShardSnapshot`, `InstallShardSnapshot`, `ExportAndPushSnapshot`, `ReplicateEntry`, `BatchReplicateEntries`, `ReadReplicaEntry`, `CoordinateCommand`) respects `eventual_shards` cleanly!

### 3.4 `LocalOne` Fast-View Reads for Disk Mode (`ActorWalStore`)
- Add `try_read_local_one` and `try_read_local_one_bytes_into` on `ShardReadFastView` (`src/cluster/actor/shard_actor.rs`):
  - Same seqlock (`seq` even/post-check), `has_snapshot`, and `epoch == expected_epoch` safety as `try_read` / `try_read_bytes_into`.
  - **Omits** the Bodega `valid_until_ms` lease deadline check and `dirty_count` / `inflight_persist_ops` lease hold (Wait: keep seqlock so concurrent `publish_from_actor` never tears memory reads, and keep `has_snapshot` check so uninitialized shards fall back cleanly to the actor to hydrate from WAL!).
  - Enforces TTL via `record.is_expired(ts_ms)` whenever `expires_at_ms.is_some()`.
- In `ShardReplicaActor` when `WriteConsistency::One` + `ActorPersistenceConfig::Disk`:
  - Keep durable `Effect::persist(event)` before replying or replicating.
  - Inside `Effect::then(...)`, push delta to `AsyncReplicationBatcher` (when attached) instead of sending individual unbatched `ClusterWireMessage::ReplicateEntry` messages.
  - Call `rt.sync_fast_view(...)` with `eligible = false` (no Bodega lease) while still setting `has_snapshot = true` and updating `data` so `try_read_local_one*` serves subsequent reads in 0 RTT!

### 3.5 Note on `src/data_plane_adapter.rs`
- Verify no trait signature changes are needed on `RequestHandlerV2` (`try_handle_v2_fast`, `try_handle_v2_get_into`, `try_handle_v2_get_into_batched`, `flush_fast_get_metrics`), leaving `src/data_plane_adapter.rs` untouched unless a small adapter test helper is needed.

## 4. Apples-to-Apples Cluster Benchmark Plan (`src/bin/hkvv1bench.rs`)

Traces to `REQ-C5-003`.

- Extend `spawn_actor_cluster` (`src/bin/hkvv1bench.rs:3298`) with:
  - `consistency: &str` (`"strong"` or `"eventual"` -> passed as `--consistency`).
  - Optional `--resp_port` + `--resp_mode cluster` wiring for RESP3 Cluster sweeps.
  - Configurable `rf` (`3` across `3` AZs, `2` exact Redis replica-count parity).
- Add cluster sweep modes:
  - `actor-mem-eventual-rf3` (Compact v2, `RF = 3`, 3 AZs, `N = 3, 6, 9, 12`)
  - `actor-mem-eventual-rf2` (Compact v2, `RF = 2`, `N = 3, 6, 9, 12`)
  - `actor-mem-eventual-resp3-rf2` (RESP3 Cluster `--resp_mode cluster`, `RF = 2`, `N = 3, 6, 9, 12`)
  - Side-by-side `actor-mem-strong-rf3` (`--consistency strong`, `RF = 3`, 3 AZs)
  - Competitor baselines: `redis-cluster` (`7.0.15`, `N = 6, 12`), `valkey-cluster` (`7.2.14`, `N = 6, 12`).
- Workloads (all `16B/64B`, `P = 64`, `50,000` keys, identical seed-deterministic corpus):
  - `80/20 R/W`
  - `100% SET`
  - `100% GET`
- Convergence check after write/mixed cells: call flush barrier (or wait briefly within bounded timeout), scrape `/metrics` on every node to assert aggregate `replica_syncs_applied_total > 0`, and spot-check replicated keys across sibling replicas.
- Build profile:
  - Iterative tuning: `--profile fast-release`.
  - Final published gate bundles: full **`--release`** (`lto = "thin"`, `codegen-units = 1`).
- Result artifacts:
  - **Untouched**: all `11` existing `benchmarks/results/*.json` files.
  - **New**: `benchmarks/results/v1-cluster-eventual-*.json` with `"authoritative_performance_result": false`, non-empty `"host.non_authoritative_reasons"`, and exact SHA-256 hex digest recorded verbatim in `docs/v1-benchmark-report.md`.
- Doc updates (Wave 3): `docs/v1-benchmark-report.md`, `docs/adr/0006-v1-hot-path-and-rust-evaluation.md`, `README.md`, `CHANGELOG.md` (keeping `docs/roadmap.md` at exactly `6` `"— \`Verified\`"` occurrences!).

## 5. Wave 4 Certification & 25th Bounded Axiom Model

Traces to `REQ-C5-004`.

- `tests/v100_tunable_consistency.rs`: comprehensive end-to-end integration test suite covering CLI validation, admin status JSON + gRPC + `hkvctl`, `EventualMemoryShard` + `AsyncReplicationBatcher` replication/dedup/flush/LWW/tombstones/TTL, Disk WAL eventual mode, `LocalOne` fast-view reads, and `strong` mode non-regression.
- `symbolics/models/tunable_consistency.axl` + `symbolics/probes/tunable_consistency.rs`: 25th bounded Axiom model wired into `symbolics/{models.lisp,probe,README.md,tests/relation_test.lisp}` (`25/25` candidate / `24/24` base controller / `72/72` Z3).
- `symbolics/axl/tunable_consistency_{defer,deny,allow}.axl`: Wave 1 meta-harness updated in Wave 4 with real measured `--release` numbers from `benchmarks/results/v1-cluster-eventual-*.json`.

## 6. Axiom Meta-Harness (`symbolics/axl/tunable_consistency_{defer,deny,allow}.axl`)

Shared macro `deftunable-consistency-harness` (byte-for-byte identical across `defer`, `deny`, `allow`):
- **M2 compile-time pinned bounds + type guards** (`expected-version "1.0.0"`, `expected-shard-count 1024`, `expected-batch-max-entries 256`, `expected-batch-flush-ms 2`, `expected-admin-proto-tag 10`, `expected-existing-bench-jsons 11`, `expected-protected-module-count 16`, `expected-pinned-specs-matched 4`, `expected-protected-diff-bytes 0`, `expected-lock-packages 330`, `expected-bounded-model-count 25`, `expected-z3-obligation-count 72`, `expected-single-series 33`, `expected-actor-series 61`, `expected-raft-series 31`, `expected-dp-v2-series 24`, `expected-actor-metrics-series 24`, `expected-roadmap-verified-tracks 6`, `expected-vopr-base-mutations 6`, etc.).
- **M3 derived catalogs** gated on observation headers & **M5 derived subject sets**.
- **5 `:required-observations`**: `:tc/cli-and-admin`, `:tc/replication-and-fastpath`, `:tc/eventual-cluster-bench`, `:tc/docs-and-artifacts`, `:tc/boundary-and-axiom`.
- **52 exhaustive pairwise `:duplicate-conflicting-id` rules** across **all** non-ID columns (`9 + 11 + 14 + 8 + 10`).
- **4 fault-matrix cells** (`fm-tc-0..3`).
- **Quarantined `:claim-asserted`**.
- **Task DAG**: `T1-consistency-flag-and-eventual-fastpath` -> `T2-eventual-cluster-benchmarks-and-docs` -> `T3-tunable-consistency-axiom-gate`.
- **Horn goal**: `[:tunable-consistency-verification-complete "spec-0017"]`.
