# Spec 0019 — Tasks

- Status: Verified
- Requirements: [`requirements.md`](requirements.md)
- Design: [`design.md`](design.md)
- Verification: [`verification.md`](verification.md)

Implementation follows the exact 5-task DAG declared in `defrange-scan-index-harness` (`symbolics/axl/range_scan_index_{defer,deny,allow}.axl`, macro SHA-256 recorded in [`verification.md`](verification.md)):

```text
T1-ordered-index-candidates
  ├──> T2-compact-v2-shard-scan-and-engines ──> T3-cluster-actor-and-raft-scan ──> T4-public-gateways-and-hkvctl-scan ──┐
  └──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┴──> T5-bench-tests-and-axiom-gate
```

## Pre-Implementation Gate (Wave 1 Specs & `.axl` -> Wave 2 Review)

- [x] Author Spec 0019 normative docs (`requirements.md`, `design.md`, `tasks.md`, `verification.md`).
- [x] Author and machine-validate `symbolics/axl/range_scan_index_{defer,deny,allow}.axl` with byte-identical `defrange-scan-index-harness` macro, 6 `:required-observations`, 6 violation/invariant predicates, pairwise duplicate-conflict rules, fault matrix (`fm-rs-0..3`), quarantined `:claim-asserted`, explicit 5-task DAG, and `:horn-goal [:range-scan-index-verification-complete "spec-0019"]`.
- [ ] **Claude Opus 5.5 Review Gate (Wave 2)**: Remains honestly unchecked (`[ ]`). `claude-opus-5-5-high` returned `generic::resource_exhausted` during Wave 2; fallback review was performed by `gemini-flash-worker-agy` (board `#208`, **NOT** Claude Opus 5.5). All `#208` findings were resolved in Spec 0019 docs and `.axl` models prior to Wave 3 implementation.

## Implementation DAG (`T1 -> T2 -> T3 -> T4 -> T5`)

### 1. `T1-ordered-index-candidates` (`depends-on: []`)
- [x] **Requirements**: `REQ-RS-001`, `REQ-RS-006`
- **Scope**: `src/storage/ordered_index.rs`, `src/storage/mod.rs`
- **Obligations**: `ob-ordered-index-batch-atomic`, `ob-memory-accounting-exact`
- **Checklist**:
  - [x] Implement `OrderedShardIndex` trait, `OrderedValueEntry`, `OrderedWriteOp`, `OrderedScanItem`, `OrderedIndexMetrics`, and `#[repr(align(64))]` `ShardVersion` seqlock (`AcqRel` odd bump + `poisoned: AtomicBool` fail-closed on panic unwind + `Release` even restore).
  - [x] Implement Candidate A `CompactBTreeSeqlockIndex` (`std::sync::RwLock<BTreeMap<Box<[u8]>, OrderedValueEntry>>`, exact insert/replace/delete byte accounting).
  - [x] Implement Candidate B `ConcurrentSkipListSeqlockIndex` (SWMR `Mutex<WriterState>` writer, lock-free multi-reader traversal, `MAX_HEIGHT = 20`, `AtomicPtr<SkipNode>` `Acquire`/`Release` bottom-up insert / top-down unlink preserving `node.next[l]`, unique per-thread registered `ReaderSlot`s with re-entrancy `depth` + exit recycling, Dekker-fenced `loop` in `enter_reader()`, `global_epoch >= 1`, `VecDeque<(u64, RetiredItem)>` with post-unlink `retire_epoch`, value-only replace retiring `old_value.len()` only, leak-free `Drop` walking `head.next[0]`).
  - [x] Export from `src/storage/mod.rs` with zero new crates (`Cargo.lock == 330`, `0` `parking_lot`).

### 2. `T2-compact-v2-shard-scan-and-engines` (`depends-on: ["T1-ordered-index-candidates"]`)
- [x] **Requirements**: `REQ-RS-002`, `REQ-RS-003`
- **Scope**: `src/data_plane.rs`, `src/security.rs`, `src/data_plane_runtime.rs`, `src/data_plane_adapter.rs`, `src/storage/shard_engine.rs`, `src/storage/shard_store.rs`
- **Obligations**: `ob-scan-wire-and-rbac-bounded`, `ob-scan-entries-live-and-ordered`
- **Checklist**:
  - [x] Add `ShardScanQuery`, `ShardScanEntry`, `ShardScanPage`, `REQ_PAYLOAD_SHARD_SCAN = 3`, and `RESP_PAYLOAD_SHARD_SCAN = 5` (valid exclusively with `Status::Ok`) using actual helpers (`put_key`/`read_key`/`put_value_bytes`/`read_value_bytes`/`put_len_u32`/`put_bool`/`read_bool`/`encode_value_type`/`decode_value_type`/`validate_element_count`).
  - [x] Add `RequestPayloadV2::ShardScan(_) => PrincipalRole::ReadOnly` in `src/security.rs:778-782`.
  - [x] Enforce pre-allocation encode/decode validation (`token.is_none()`, `shard_id <= 1023`, `1 <= limit <= max_command_elements`, key/prefix `<= max_key`, `include_values in {0,1}`, response `entry_count <= max_response_elements`, strictly ascending keys, `next_start_key > last_key`, `max_frame - 256` page-budget truncation).
  - [x] Implement `compute_effective_scan_range`, `prefix_exclusive_upper_bound`, and shared `scan_shard_data_at` (`as_of_ts_ms >= exp`, empty/inverted range, all-`0xFF` prefix carry, inclusive `next_start_key`).
  - [x] Add `scan_shard_at` / `try_scan_shard_at` on `ShardEngine` and `ShardStore`, wire `RequestPayloadV2::ShardScan` in `ShardRequestHandler::execute_v2`, and guard `try_execute_v2_fast` to return `Err(request)` (never `unreachable!()`), keeping `DataPlaneV2MetricsSnapshot::SERIES_COUNT == 24`.

### 3. `T3-cluster-actor-and-raft-scan` (`depends-on: ["T2-compact-v2-shard-scan-and-engines"]`)
- [x] **Requirements**: `REQ-RS-003`, `REQ-RS-006`
- **Scope**: `src/cluster/actor/messages.rs`, `src/cluster/actor/shard_actor.rs`, `src/cluster/actor/coordinator_actor.rs`, `src/cluster/actor/node.rs`, `src/raft_data_plane.rs`, `src/client.rs`
- **Obligations**: `ob-actor-and-raft-scan-linearizable`
- **Checklist**:
  - [x] Add `ShardReadFastView::try_scan` (checking `ReadLeaseScope::SameRegion` gate + `eligible && seq even && epoch == expected_epoch && dirty_count == 0 && inflight_persist_ops == 0 && now_ms < valid_until_ms` + post-check, incrementing `local_lease_reads_total` strictly on `ReadConsistency::Linearizable` 0-RTT hits) and `try_scan_local_one` (requiring `has_snapshot`, even seqlock, TTL).
  - [x] Route `ReadConsistency::Quorum` / `LocalQuorum` shard scans to fenced primary linearizable fallback (never incrementing `local_lease_reads_total`).
  - [x] Add `ClusterWireMessage::PrimaryShardScanAndLease`, `ShardReplicaCommand::HandlePrimaryShardScan`, and `rt.held_range_scans` hooked into `step_down_primary`, `is_idle_for_passivation`, `earliest_deadline`, slot commit, inflight abort/timeout, and `sweep_expired`.
  - [x] Add `EventualMemoryShard::scan_range` merging `fast_bytes` and `data.entries` with TTL filtering while preserving all `symbolics/probes/tunable_consistency.rs:311-371` anchors.
  - [x] Wire `RequestPayloadV2::ShardScan` in `src/raft_data_plane.rs` calling `self.raft.ensure_linearizable().await` + `self.state_machine.view_v2().await.data` (**zero** edits to `src/raft.rs` and **zero** added/removed `crate::*` or `openraft` imports).
  - [x] Add `pub async fn scan_shard` and globally ordered `k`-way min-heap `pub async fn scan` in `src/client.rs` (**zero** added/removed `crate::*` imports).

### 4. `T4-public-gateways-and-hkvctl-scan` (`depends-on: ["T3-cluster-actor-and-raft-scan"]`)
- [x] **Requirements**: `REQ-RS-004`, `REQ-RS-005`
- **Scope**: `api/proto/homekv_service.proto`, `src/bin/homekv.rs`, `src/resp_gateway.rs`, `src/bin/hkvctl.rs`
- **Obligations**: `ob-scan-wire-and-rbac-bounded`, `fm-rs-0`, `fm-rs-1`, `fm-rs-2`, `fm-rs-3`
- **Checklist**:
  - [x] Add `HttpRoute::KvScan` matched on `"/v1/kv/scan"` **before** `path.strip_prefix("/v1/kv/")` supporting `GET` and `POST`, `405` on wrong method, binary-safe `*_b64`, conflicting `start`/`cursor` -> `400`, `PrincipalRole::ReadOnly` RBAC (`401`/`403` fail-closed), and keeping `/v2/*` returning `404`.
  - [x] Add `rpc Scan(ScanRequest) returns (ScanResponse);` to `api/proto/homekv_service.proto` (`package homekv.v1;`, no `rpc Put(`) and `HomeKvServer::scan` with `authorize_grpc(..., PrincipalRole::ReadOnly)`.
  - [x] Add RESP2/RESP3 `SCAN` (bounded `(shard_id, resume_key)` cursor, iterative non-recursive `MATCH`, `COUNT`, `TYPE`) and `HKV.SCAN` (strict global lexicographical order, `WITHVALUES`, `SHARD`), both gated by `require_role(..., PrincipalRole::ReadOnly)`.
  - [x] Add `hkvctl scan` (`--start`, `--end`, `--prefix`, `--cursor`, `--limit`, `--with-values`, `--shard-id`, `--hex`, `--json`).
  - [x] Maintain `0` non-comment `println!`/`eprintln!` in `src/bin/homekv.rs` and `src/resp_gateway.rs` and HTTP `/metrics` series `33`/`61`/`31`.

### 5. `T5-bench-tests-and-axiom-gate` (`depends-on: ["T1-ordered-index-candidates", "T4-public-gateways-and-hkvctl-scan"]`)
- [x] **Requirements**: `REQ-RS-001`, `REQ-RS-002`, `REQ-RS-003`, `REQ-RS-004`, `REQ-RS-005`, `REQ-RS-006`
- **Scope**: `src/bin/hkvv1bench.rs`, `docs/adr/0004-crossbeam-storage-concurrency.md`, `tests/`, `symbolics/models/`, `symbolics/probes/`, `symbolics/axl/`, `specs/0019-range-scan-and-ordered-index/`
- **Obligations**: `ob-range-scan-suite`, `ob-repo-compat-boundary`, `ob-range-scan-index-verification-complete`
- **Checklist**:
  - [x] Add `hkvv1bench --suite ordered-index` hook (Wave 3 `T4`) and run `--release` matrix / update `docs/adr/0004-crossbeam-storage-concurrency.md` to `Accepted` (Wave 4) without touching existing `14` `benchmarks/results/*.json` files.
  - [x] Add integration tests (`tests/v100_range_scan_and_ordered_index.rs`) covering seqlock batch atomicity, exact byte accounting, `single`/`actor`/`raft` scan consistency, `HomeKvClient` `k`-way merge, HTTP/gRPC/RESP RBAC & `/v2` `404`, and `hkvctl scan`.
  - [x] Register 27th bounded Axiom model & probe (`range_scan_index`).
  - [x] Run candidate (`27/27 :allow`) and base-controller (`26/26 :allow`) `symbolics/run gate` confirming all invariants (`Cargo.lock == 330`, `0` `parking_lot`, `src/data_model.rs` & `src/raft.rs` `0` diff, metrics `24/24/33/61/31`, `docs/roadmap.md == 6`, `14` benchmark JSONs, `4` pinned SHA-1s, `VoprBugMutation::ALL.len() == 6`, `72/72` Z3).
