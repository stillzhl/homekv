# Spec 0019 — Requirements

- Status: Draft
- Scope: Ordered range scanning across Compact Protocol v2 (`ShardScan`), all runtime modes (`single`, `cluster-actor`, `cluster-raft`), Rust SDK (`HomeKvClient`), public `/v1/*` gateways (HTTP-JSON, gRPC `homekv.v1/Scan`, RESP2/RESP3 `SCAN` & `HKV.SCAN`), `hkvctl scan`, and unified in-tree `ADR 0004` ordered shard index candidates + benchmark harness.
- Companion Docs: [`design.md`](design.md), [`tasks.md`](tasks.md), [`verification.md`](verification.md)
- Axiom Meta-Harness: `symbolics/axl/range_scan_index_{defer,deny,allow}.axl`

## Overview

HomeKV v1.0.0 (`origin/main` at `97e740e370c666042167637680a039d74ae1ae2f`, including Spec 0018 PR #151) supports point KV, TTL, CAS, rich data structures, tunable consistency, and shared group-commit WAL, but lacks:
1. A unified ordered shard index abstraction and benchmark harness to evaluate `ADR 0004` ([`docs/adr/0004-crossbeam-storage-concurrency.md`](../../docs/adr/0004-crossbeam-storage-concurrency.md)) single-writer + concurrent-reader candidates with exact byte accounting and atomic batch visibility — without adding external crates.
2. A bounded, binary-safe, wire-level `ShardScan` operation in Compact Protocol v2 (`src/data_plane.rs`) with cross-mode range consistency across `single`, `cluster-actor` (0-RTT Bodega lease + dirty-key range hold, `Quorum`/`LocalQuorum` primary fallback, and `LocalOne`), and `cluster-raft` (linearizable `ensure_linearizable()` barrier).
3. Globally ordered cross-shard range scanning in `HomeKvClient`, public `/v1/*` gateways (HTTP-JSON `/v1/kv/scan`, gRPC `homekv.v1/Scan`, RESP2/RESP3 `SCAN` and `HKV.SCAN`), and `hkvctl scan`.

Spec 0019 delivers these capabilities while preserving all existing Spec 0001–0018 guarantees, exact `symbolics/models/architecture.edn` import sets in `src/client.rs`, `src/raft_data_plane.rs`, and `src/raft.rs`, untouched `src/data_model.rs` and `src/raft.rs`, `Cargo.lock == 330` packages, zero `parking_lot`, fixed metrics cardinality (`24/24/33/61/31`), `docs/roadmap.md` (`6`× `— \`Verified\``), `14` existing `benchmarks/results/*.json` files, `4` pinned `requirements.md` SHA-1 blobs, `VoprBugMutation::ALL.len() == 6`, `26` existing models/probes, and `72/72` Z3 checks.

## Normative Requirements

### `REQ-RS-001` — `ADR 0004` Ordered Shard Index Candidates & Benchmark Harness
- Implement `src/storage/ordered_index.rs` (exported via `src/storage/mod.rs`) using strictly in-tree safe/audited Rust (`std` only; **zero** new crates, `Cargo.lock == 330`).
- Define a common `OrderedShardIndex` trait providing `get_into`, `put`, `delete`, `apply_batch`, `scan_range`, `len`, `is_empty`, `live_logical_bytes`, and `retired_bytes`.
- Provide two comparable single-writer / multi-reader candidates under identical semantics:
  - **Candidate A (`CompactBTreeSeqlockIndex`)**: `#[repr(align(64))]`, `AtomicU64` odd/even `ShardVersion` seqlock (`Ordering::AcqRel` odd bump + `poisoned: AtomicBool` fail-closed on panic unwind + `Ordering::Release` even restore), `std::sync::RwLock<BTreeMap<Box<[u8]>, OrderedValueEntry>>`, exact insert/replace/delete byte accounting.
  - **Candidate B (`ConcurrentSkipListSeqlockIndex`)**: `#[repr(align(64))]`, SWMR (`std::sync::Mutex<()>` writer serialization, lock-free multi-reader traversal), `MAX_HEIGHT = 20`, `AtomicPtr<SkipNode>` `Acquire`/`Release` tower links (bottom-up insert, top-down unlink keeping `node.next[l]` intact for concurrent readers), **unique per-thread registered `ReaderSlot`s** (`thread_local!` + re-entrancy `depth` + exit recycling — zero hash-stripe collisions), Dekker-fenced `loop` in `enter()` (`global_epoch >= 1`), `VecDeque<(u64, RetiredItem)>` deferred reclamation with `retire_epoch` captured **after** full top-down unlink (`Release`), infallible unlink-to-retire push (pre-reserved), exact value-only replace retirement (`old_value.len()`, not `key.len()`), and `AtomicU64` odd/even `ShardVersion` seqlock with `poisoned: AtomicBool` fail-closed on panic unwind. All `unsafe` blocks and minimal `unsafe impl Send for RetiredItem` must carry explicit `// SAFETY:` proofs, and `Drop` must walk `head.next[0]` and drain `retired` without leaks or use-after-free.
- Provide a repeatable benchmark harness in `src/bin/hkvv1bench.rs` (`--suite ordered-index`) exercising point GETs (`1`/`8`/`32` threads), `80/20` mixed, atomic batches, range scans (`limit = 100`), p50/p95/p99/p99.9, resident `live_logical_bytes`/`retired_bytes`, and `seqlock_retries` against an `FxHashMap` baseline.

### `REQ-RS-002` — Compact Protocol v2 `ShardScan` Wire Format & Bounds Validation
- Add `ShardScanQuery`, `ShardScanEntry`, and `ShardScanPage` in `src/data_plane.rs`, with `RequestPayloadV2::ShardScan(ShardScanQuery)` (`REQ_PAYLOAD_SHARD_SCAN = 3`) and `ResponsePayloadV2::ShardScan(ShardScanPage)` (`RESP_PAYLOAD_SHARD_SCAN = 5`).
- Pair `RESP_PAYLOAD_SHARD_SCAN = 5` **exclusively** with `Status::Ok` in `validate_status_payload_kind`; reject all other `(Status, payload_kind)` combinations fail-closed.
- Map `RequestPayloadV2::ShardScan(_) => PrincipalRole::ReadOnly` in `src/security.rs` (`role_for_v2_payload`).
- Enforce strict pre-allocation validation on **both** encode and decode:
  - Reject `token.is_some()` (read-only scan must not carry an idempotency token).
  - Reject `shard_id > MAX_SHARD_ID` (`1023`).
  - Reject `limit == 0` and `limit as usize > limits.max_command_elements` (default `10_000`).
  - Reject `start_key.len() > limits.base.max_key`, `end_key.len() > limits.base.max_key`, and `prefix.len() > limits.base.max_key` (default `65_536`).
  - Reject `include_values` tags outside `{0, 1}`.
  - On response encode/decode, reject `entries.len() > limits.max_response_elements` before allocation, `key.len() > max_key`, `value.len() > max_value`, non-strictly-ascending entry keys, and any `next_start_key` not strictly greater than the last returned entry key or exceeding `max_key`.
- Respect `max_frame` payload budget (`limits.base.max_frame.saturating_sub(256)`): stop appending entries before the serialized frame exceeds the budget and emit `next_start_key = Some(entry.key)` (ensuring forward progress for the first entry or failing cleanly if a single entry cannot fit).
- Define exact range semantics:
  - `effective_start = max(start_key, prefix.unwrap_or(&[]))` (raw lexicographical byte order; zero UTF-8 coercion).
  - `effective_end = min_opt(end_key, prefix_exclusive_upper_bound(prefix))` (increment rightmost byte `< 0xFF` and truncate trailing `0xFF`; `None` if empty or all `0xFF`).
  - If `effective_start >= effective_end`, return `(entries = [], next_start_key = None)`.
  - Return strictly ascending **live** (non-expired: `!(as_of_ts_ms >= exp)`, matching `src/data_model.rs:727`) entries in `[effective_start .. effective_end)` up to `limit`, omitting values when `include_values == false`.
  - When at least one additional matching live key exists after the last returned entry, set `next_start_key = Some(next_matching_live_key)` (**inclusive** resume cursor: `next_start_key > last_key`, `< effective_end`, `<= max_key`, preventing duplicates and skips even at `0xFF` key boundaries). Otherwise `next_start_key = None`.

### `REQ-RS-003` — Cross-Mode Scan Semantics & Global `k`-Way Merge Client
- **`single` mode** (`ShardEngine`, `ShardStore`, `ShardRequestHandler`): execute `scan_shard_at(shard_id, now_ms, &query)` over live `ShardData::entries.range(...)`, enforcing TTL expiration at `now_ms`. Guard `try_execute_v2_fast` in `src/data_plane_adapter.rs` to return `Err(request)` for `ShardScan` (never `unreachable!()`).
- **`cluster-actor` mode**:
  - `ReadConsistency::Linearizable`: serve via 0-RTT `ShardReadFastView::try_scan` strictly when `eligible && seq even && epoch == expected_epoch && dirty_count == 0 && inflight_persist_ops == 0 && now_ms < valid_until_ms` **and** `ReadLeaseScope::SameRegion` region/primary gate passes (verified before and after reading; incrementing `local_lease_reads_total += 1` strictly on `ReadConsistency::Linearizable` 0-RTT fast-view hits). Otherwise dispatch a 1-RTT fenced primary scan (`ClusterWireMessage::PrimaryShardScanAndLease`); if **any** key in `rt.primary_dirty_keys` falls inside `[effective_start .. effective_end)`, **hold** the scan in `rt.held_range_scans` until overlapping dirty keys commit/abort or the deadline expires (hooked into `step_down_primary`, `is_idle_for_passivation`, `earliest_deadline`, commit, inflight abort, and `sweep_expired`).
  - `ReadConsistency::Quorum` / `ReadConsistency::LocalQuorum`: bypass 0-RTT fast-view and route shard scans to the fenced primary linearizable scan (failing closed with `ClosedOrUnavailable` if no primary is reachable; never incrementing `local_lease_reads_total`).
  - `ReadConsistency::LocalOne`: serve via 0-RTT local scan on `EventualMemoryShard` (preserving `pub(crate) fast_bytes: FxHashMap` and all `symbolics/probes/tunable_consistency.rs:311-371` anchors) or `ShardReadFastView::try_scan_local_one` (skipping lease deadline checks while retaining `has_snapshot`, seqlock consistency, and TTL filtering; never incrementing `local_lease_reads_total`).
- **`cluster-raft` mode**: call `self.raft.ensure_linearizable().await` (`src/raft.rs:330,384`, `src/raft_data_plane.rs:346`) before scanning `self.state_machine.view_v2().await.data` (`src/raft.rs:1086`). Do **not** modify `src/raft.rs` or add/remove any `crate::*` or `openraft` import in `src/raft_data_plane.rs`.
- **Rust SDK (`src/client.rs`)**: expose `pub async fn scan_shard` (single shard) and globally ordered `k`-way min-heap merge `pub async fn scan` (all matching shards with bounded concurrency and strict lexicographical output ordering). Do **not** add or remove any `crate::*` import in `src/client.rs`.

### `REQ-RS-004` — Public `/v1/*` Gateways & `hkvctl scan`
- **HTTP-JSON** (`src/bin/homekv.rs`): add `POST /v1/kv/scan` and `GET /v1/kv/scan?...` (plus binary-safe `*_b64` fields/params matching existing `/v1/kv` `base64_encode`/`base64_decode` conventions). If both `cursor` and `start` are supplied and differ, reject with `400 Bad Request`; otherwise `effective_start = cursor.unwrap_or(start)`. Match `"/v1/kv/scan"` **before** `path.strip_prefix("/v1/kv/")`. Reject wrong HTTP methods with `405 Method Not Allowed`. Keep `/v2/*` returning `404 Not Found`.
- **gRPC** (`api/proto/homekv_service.proto`, `src/bin/homekv.rs`): add `rpc Scan(ScanRequest) returns (ScanResponse);` under `package homekv.v1;`. Keep all keys/values opaque `bytes` (zero UTF-8 coercion).
- **RESP2/RESP3** (`src/resp_gateway.rs`):
  - `SCAN <cursor> [MATCH <pattern>] [COUNT <n>] [TYPE <type>]` using a bounded `(shard_id, resume_key)` cursor that visits only as many shards as needed per call and returns `"0"` when iteration completes.
  - `HKV.SCAN <start_key> <end_key_or_empty> [PREFIX <p>] [LIMIT <n>] [WITHVALUES] [SHARD <id>]` returning entries in strict global lexicographical order (or single shard when `SHARD <id>` is specified) plus `next_start_key`.
- **`hkvctl`** (`src/bin/hkvctl.rs`): add `hkvctl scan` supporting `--start`, `--end`, `--prefix`, `--limit`, `--cursor`, `--with-values`, `--shard-id`, `--hex`, and `--json`.

### `REQ-RS-005` — RBAC & Input Validation Guards
- Require `PrincipalRole::ReadOnly` (allowing `readonly`, `readwrite`, and `admin` principals) across Compact v2 `ShardScan`, HTTP `/v1/kv/scan`, gRPC `homekv.v1/Scan` (`self.authorize_grpc`), and RESP `SCAN` / `HKV.SCAN` (`require_role`).
- Fail closed on unauthorized requests (`401`/`403` on HTTP, `Unauthenticated`/`PermissionDenied` on gRPC, `-NOAUTH`/`-NOPERM` on RESP).
- Reject malformed base64, conflicting plain/`*_b64` fields, conflicting `start`/`cursor`, invalid/oversized cursors, `limit == 0`, `limit > max_command_elements`, `shard_id > 1023`, keys/prefixes exceeding `max_key`, and malformed `MATCH`/`TYPE`/option arguments fail-closed prior to large allocations.

### `REQ-RS-006` — Backward Compatibility & Base-Controller Non-Regression
- Preserve exact `symbolics/models/architecture.edn` import sets in `src/client.rs`, `src/raft_data_plane.rs`, and `src/raft.rs` (zero added/removed `crate::*` or `openraft` imports).
- Keep `src/data_model.rs` and `src/raft.rs` completely untouched (`0` diff bytes).
- Keep `Cargo.toml` at `version = "1.0.0"`, `Cargo.lock` at exactly **`330`** `[[package]]` entries (`0` new crates), and **`0`** `parking_lot` references.
- Preserve fixed metrics cardinality verbatim:
  - `DataPlaneV2MetricsSnapshot::SERIES_COUNT == 24`
  - `ActorClusterMetricsSnapshot::SERIES_COUNT == 24`
  - HTTP `/metrics` series: `single = 33`, `actor = 61`, `raft = 31`.
- Preserve `docs/roadmap.md` at exactly **`6`×** `— \`Verified\``, `specs/0001..0018`, `14` existing `benchmarks/results/*.json` files, `4` pinned `requirements.md` SHA-1 blobs, `VoprBugMutation::ALL.len() == 6`, and all `tunable_consistency.rs:311-371`, `gateway_and_admin_ops.rs:453-458`, and `protocol_v2_wire.rs:642` anchors.
- Maintain `0` non-comment `println!`/`eprintln!` invocations in `src/bin/homekv.rs` and `src/resp_gateway.rs`.
- Pass all **`26`** existing models/probes (`26/26 :allow`) and **`72/72`** Z3 checks with zero regressions under both candidate and base-controller gates.

## Non-Goals & Honest Disclosures
- Replacing `ShardData.entries: BTreeMap<Vec<u8>, EntryRecord>` inside protected `src/data_model.rs` is out of scope for Spec 0019.
- Multi-key transactional snapshots across multiple shards are out of scope; cross-shard `HomeKvClient::scan` guarantees strict ascending key order and duplicate-free inclusive keyset continuation per page, not cross-shard MVCC snapshot isolation.
- **Wave 2 Review Gate Disclosure**: `claude-opus-5-5-high` returned `generic::resource_exhausted`; `#208` was reviewed by `gemini-flash-worker-agy` (NOT Claude Opus 5.5). The Claude Opus 5.5 checkbox in [`tasks.md`](tasks.md) remains honestly unchecked (`[ ]`).
- Passing Axiom `.axl` evaluations, bounded models, and tests verify declared contracts over observed traces and finite domains; they do not establish universal formal proof of arbitrary executions or hardware faults.
