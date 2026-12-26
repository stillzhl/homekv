# Spec 0019 — Design

- Status: Draft
- Requirements: [`requirements.md`](requirements.md)
- Tasks: [`tasks.md`](tasks.md)
- Verification: [`verification.md`](verification.md)

## Area 1 — `src/storage/ordered_index.rs` (`ADR 0004` Candidates)

Exported from [`src/storage/mod.rs`](../../src/storage/mod.rs) with **zero external crate additions** (`std` only; `Cargo.lock == 330`).

### 1.1 Common API (`OrderedShardIndex`)

```rust
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OrderedValueEntry {
    pub value_type: ValueType,
    pub version: u64,
    pub expires_at_ms: Option<u64>,
    pub value: Vec<u8>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum OrderedWriteOp {
    Put { key: Vec<u8>, entry: OrderedValueEntry },
    Delete { key: Vec<u8> },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OrderedScanItem {
    pub key: Vec<u8>,
    pub value_type: ValueType,
    pub version: u64,
    pub value: Option<Vec<u8>>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct OrderedIndexMetrics {
    pub live_keys: usize,
    pub live_logical_bytes: usize,
    pub retired_bytes: usize,
    pub seqlock_retries: u64,
    pub reclaimed_nodes: u64,
}

pub trait OrderedShardIndex: Send + Sync {
    fn get_into(&self, key: &[u8], as_of_ts_ms: u64, out: &mut Vec<u8>) -> bool;
    fn put(&self, key: Vec<u8>, entry: OrderedValueEntry);
    fn delete(&self, key: &[u8]) -> bool;
    fn apply_batch(&self, ops: &[OrderedWriteOp]);
    fn scan_range(
        &self,
        start_key: &[u8],
        end_key: Option<&[u8]>,
        as_of_ts_ms: u64,
        limit: usize,
        include_values: bool,
    ) -> (Vec<OrderedScanItem>, Option<Vec<u8>>);
    fn len(&self) -> usize;
    fn is_empty(&self) -> bool { self.len() == 0 }
    fn live_logical_bytes(&self) -> usize;
    fn retired_bytes(&self) -> usize;
}
```

Edge-case semantics shared by both candidates:
- **TTL expiration**: matches [`src/data_model.rs:727`](../../src/data_model.rs#L727) — an entry is expired iff `expires_at_ms.is_some_and(|exp| as_of_ts_ms >= exp)`.
- **`limit == 0` or `start_key >= end_key`**: `scan_range` immediately returns `(Vec::new(), None)`.
- **Inclusive resume cursor**: if at least one live matching entry exists after the `limit`-th returned item, `next_start_key` is `Some(next_live_key)` (`next_live_key > last_returned_key`, strictly inside `[start_key .. end_key)`). Otherwise `None`.

### 1.2 Shared `ShardVersion` Seqlock (`ADR 0004`)

```rust
#[repr(align(64))]
struct ShardVersion {
    seq: AtomicU64,
    poisoned: AtomicBool,
}

struct VersionWriteGuard<'a> {
    version: &'a ShardVersion,
    completed: bool,
}

impl<'a> VersionWriteGuard<'a> {
    #[inline]
    fn enter(version: &'a ShardVersion) -> Self {
        assert!(
            !version.poisoned.load(Ordering::Acquire),
            "ordered index poisoned after prior writer panic"
        );
        // AcqRel prevents subsequent writes from hoisting above the odd bump.
        version.seq.fetch_add(1, Ordering::AcqRel);
        Self {
            version,
            completed: false,
        }
    }

    #[inline]
    fn commit(mut self) {
        self.completed = true;
    }
}

impl Drop for VersionWriteGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        if !self.completed {
            // Fail closed on unwind so readers never accept a half-applied batch.
            self.version.poisoned.store(true, Ordering::Release);
        }
        // Release publishes all preceding writes before returning seq to even.
        self.version.seq.fetch_add(1, Ordering::Release);
    }
}
```

- Single writes and multi-key `apply_batch` hold `VersionWriteGuard` across the entire mutation sequence and call `guard.commit()` only after every mutation succeeds. If a panic unwinds mid-batch, `poisoned` is set to `true` before returning `seq` to even so readers fail closed (never spinning forever and never publishing half-applied state).
- Reader protocol: verify `!version.poisoned.load(Acquire)`; load `s1 = seq.load(Acquire)`; if `s1 & 1 != 0`, increment `seqlock_retries` and spin/yield; perform lookup or range scan; re-check `!poisoned.load(Acquire)` and `s2 = seq.load(Acquire)`; accept strictly when `s1 == s2`.

### 1.3 Candidate A — `CompactBTreeSeqlockIndex`

- Layout: `#[repr(align(64))]` struct owning `version: ShardVersion`, `inner: std::sync::RwLock<BTreeMap<Box<[u8]>, OrderedValueEntry>>`, `live_keys: AtomicUsize`, `live_logical_bytes: AtomicUsize`, `seqlock_retries: AtomicU64`.
- Keys stored as `Box<[u8]>` (8 B smaller than `Vec<u8>` per entry; lookups borrow `&[u8]`).
- Exact byte accounting per entry: `entry_bytes(key, entry) = key.len() + entry.value.len()`.
  - Insert (absent): `live_logical_bytes += key.len() + new.value.len()`.
  - Replace (present): `live_logical_bytes = live_logical_bytes - old.value.len() + new.value.len()` (never double-counting `key.len()`).
  - Delete (present): `live_logical_bytes -= key.len() + old.value.len()`.
- `retired_bytes()` always returns `0`.
- `get_into` and `scan_range` acquire `inner.read()` under the seqlock retry loop (zero `parking_lot`).

### 1.4 Candidate B — `ConcurrentSkipListSeqlockIndex`

- Layout: `#[repr(align(64))]` struct implementing SWMR (single-writer `std::sync::Mutex<WriterState>`, lock-free multi-reader traversal):
  - `version: ShardVersion`: odd/even seqlock with `poisoned: AtomicBool` preventing partial visibility of multi-key `apply_batch`.
  - `head: Box<SkipNode>`: sentinel head with tower height `MAX_HEIGHT = 20`.
  - `readers: Arc<ReaderRegistry>`: registry of unique per-thread `Arc<ReaderSlot>` entries (`#[repr(align(64))] struct ReaderSlot { epoch: AtomicU64, in_use: AtomicBool }`) plus `free: Mutex<Vec<usize>>`.
  - `global_epoch: AtomicU64`: starts at **`1`** (strictly `!= 0`; `0` is reserved for unpinned slots).
  - `writer: Mutex<WriterState>`: owns `rng_state: u64` (xorshift64* geometric level generator in `1..=MAX_HEIGHT`), `retired: VecDeque<(u64, RetiredItem)>`.
  - `live_keys: AtomicUsize`, `live_logical_bytes: AtomicUsize`, `retired_bytes: AtomicUsize`, `seqlock_retries: AtomicU64`, `reclaimed_nodes: AtomicU64`.
- Node layout:
  - `SkipNode { key: Box<[u8]>, value: AtomicPtr<OrderedValueEntry>, height: usize, next: Box<[AtomicPtr<SkipNode>]> }`.
  - **Value-only replace**: allocate `Box::into_raw(Box::new(entry))`, pre-reserve `writer.retired.reserve(1)`, swap `node.value.swap(new_ptr, Ordering::AcqRel)` (readers load with `Acquire`), capture `retire_epoch = global_epoch.load(Ordering::Relaxed)` after swap, and push `(retire_epoch, RetiredItem::Value { ptr: old_ptr, bytes: old_value_len })`. **`retired_bytes += old_value_len` (NOT `key.len()`)**.
  - **Delete**: pre-reserve `writer.retired.reserve(2)`, store `null_mut()` into `node.value` (`Release` logical tombstone), unlink the node top-down (`level = height - 1 ..= 0`) via `prev[level].next[level].store(next_at_level, Ordering::Release)` **keeping `node.next[level]` intact** so concurrent readers still traversing through `node` continue cleanly, capture `retire_epoch = global_epoch.load(Ordering::Relaxed)` **after** full top-down unlink, and push `(retire_epoch, RetiredItem::Value { ptr: old_val, bytes: old_val_len })` + `(retire_epoch, RetiredItem::Node { ptr: node_ptr, bytes: key_len })`. Total `retired_bytes += key_len + old_val_len`.
  - **Insert**: allocate node with `next[0..height]` populated, then link **bottom-up** (`level = 0 .. height`) using `Release` stores.
- **Collision-Free Per-Thread Epoch Reclamation (`VecDeque<(u64, RetiredItem)>`)**:
  - Each `ConcurrentSkipListSeqlockIndex` carries a monotonic `index_id: u64`.
  - `thread_local!` maps `index_id -> ThreadSlotHandle { registry: Weak<ReaderRegistry>, slot: Arc<ReaderSlot>, depth: usize }`.
  - On acquiring a new slot, prune dead entries (`registry.strong_count() == 0`) so dropped indexes do not accumulate TLS entries. On thread exit, `Drop for ThreadSlotHandle` clears `epoch = 0`, marks `in_use = false`, and returns the slot to the registry's free list.
  - **Re-entrancy safe**: if `depth > 0`, simply increment `depth`, keeping the outer (older) pinned epoch intact until `depth` returns to `0`, when `slot.epoch.store(0, Ordering::Release)` unpins.
  - **Dekker-fenced `enter()` loop** (handles arbitrarily many concurrent epoch bumps, never retry-once):
    ```rust
    loop {
        let e = self.global_epoch.load(Ordering::Acquire);
        slot.epoch.store(e, Ordering::Release);
        std::sync::atomic::fence(Ordering::SeqCst);
        if self.global_epoch.load(Ordering::Acquire) == e {
            return e;
        }
    }
    ```
  - **Quiescent reclaim** (invoked automatically when `retired.len() >= 64` or `retired_bytes >= 64 * 1024`, and explicitly via `try_reclaim()`):
    1. `self.global_epoch.fetch_add(1, Ordering::AcqRel);`
    2. `std::sync::atomic::fence(Ordering::SeqCst);`
    3. Scan every registered `ReaderSlot`: `min_active = min of non-zero slot.epoch.load(Ordering::Acquire)` (or `u64::MAX` if no reader is pinned).
    4. Drain front of `writer.retired` **strictly while `front.retire_epoch < min_active`**, calling `Box::from_raw(ptr)`, subtracting exact `bytes` from `retired_bytes`, and incrementing `reclaimed_nodes` (for `Node` items).
    5. If any reader remains pinned at `<= front.retire_epoch`, stop immediately — zero use-after-free.
- Exact byte accounting example (`key = 32 B`, `v1 = 96 B`, `v2 = 224 B`, `v3 = 64 B`):
  - Insert `(k, v1)`: `live = 128`, `retired = 0`.
  - Replace `(k, v2)`: `live = 256`, `retired = 96` (`v1` only — not `key.len()`).
  - Replace `(k, v3)` (before reclaim): `live = 96`, `retired = 96 + 224 = 320`.
  - Delete `k` (after prior reclaim cleared `320`): `live = 0`, `retired = 32 + 64 = 96`.
  - Quiescent reclaim: `live = 0`, `retired = 0`.
  - `Drop`: `live = 0`, `retired = 0`.
- `// SAFETY:` Invariants & `Drop`:
  - `RetiredItem` holds raw `*mut SkipNode` / `*mut OrderedValueEntry` (never `Box::from_raw` while readers may hold `&SkipNode` / `&OrderedValueEntry`, preserving Stacked/Tree Borrows). Minimal `unsafe impl Send for RetiredItem {}` is documented with exclusive `writer_mu`/`Drop` ownership proof; the outer `ConcurrentSkipListSeqlockIndex` needs no `unsafe impl Send/Sync`.
  - Every `unsafe` dereference of `SkipNode` or `OrderedValueEntry` during reads requires an active `ReaderGuard`.
  - `Drop::drop(&mut self)` holds exclusive ownership: walks `head.next[0]` freeing all live `SkipNode`s and non-null `OrderedValueEntry`s (never double-freeing `self.head`), drains `writer.retired`, and zeroes `live_keys`, `live_logical_bytes`, and `retired_bytes`.

### 1.5 Benchmark Harness (`src/bin/hkvv1bench.rs`)

- Add `--suite ordered-index` support (keeping `--help` and all existing flags intact):
  - Compares `CompactBTreeSeqlockIndex`, `ConcurrentSkipListSeqlockIndex`, and an `FxHashMap` baseline under identical keys/values across point GET (`1`/`8`/`32` threads), `80/20` mixed, atomic batches, and range scan (`limit = 100`).
  - Reports throughput, p50/p95/p99/p99.9, bytes/entry (`live_logical_bytes`/`retired_bytes`), and `seqlock_retries`.
  - Wave 4 writes a new JSON artifact under `benchmarks/results/` without touching any of the `14` existing `benchmarks/results/*.json` files.

---

## Area 2 — Compact Protocol v2 `ShardScan`

### 2.1 Wire Types & Tags (`src/data_plane.rs`)

New constants alongside existing tags (`src/data_plane.rs:19-26`):
- `const REQ_PAYLOAD_SHARD_SCAN: u8 = 3;`
- `const RESP_PAYLOAD_SHARD_SCAN: u8 = 5;`

New public structs:
```rust
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardScanQuery {
    pub start_key: Vec<u8>,
    pub end_key: Option<Vec<u8>>,
    pub prefix: Option<Vec<u8>>,
    pub limit: u32,
    pub include_values: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardScanEntry {
    pub key: Vec<u8>,
    pub value_type: ValueType,
    pub version: u64,
    pub value: Option<Vec<u8>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardScanPage {
    pub entries: Vec<ShardScanEntry>,
    pub next_start_key: Option<Vec<u8>>,
}
```

Enum additions & RBAC:
- `RequestPayloadV2::ShardScan(ShardScanQuery)`
- `ResponsePayloadV2::ShardScan(ShardScanPage)`
- `validate_status_payload_kind`: `Status::Ok => matches!(payload_kind, RESP_PAYLOAD_DATA | RESP_PAYLOAD_TOPOLOGY | RESP_PAYLOAD_SHARD_SCAN)` (rejected for every other `Status`).
- `src/security.rs:778-782` (`role_for_v2_payload`): add `RequestPayloadV2::ShardScan(_) => PrincipalRole::ReadOnly`.

Binary payload layout (big-endian, reusing **actual** `src/data_plane.rs:922-1027,1839-1861` helpers: `put_key`, `read_key`, `put_value_bytes`, `read_value_bytes`, `put_len_u32`, `put_bool`, `read_bool`, `put_opt_u64`, `read_opt_u64`, `encode_value_type`, `decode_value_type`, `validate_element_count`):
- Request payload (`REQ_PAYLOAD_SHARD_SCAN = 3`):
  - `start_key`: `put_key` / `read_key`
  - `end_key`: `put_bool` + optional `put_key` / `read_bool` + optional `read_key`
  - `prefix`: `put_bool` + optional `put_key` / `read_bool` + optional `read_key`
  - `limit`: `u32` BE
  - `include_values`: `put_bool` / `read_bool` (`0` or `1` strictly)
- Response payload (`RESP_PAYLOAD_SHARD_SCAN = 5`):
  - `entry_count`: `put_len_u32` / `cursor.u32()?` validated via `validate_element_count` before allocation
  - repeated `entry_count` times:
    - `key`: `put_key` / `read_key`
    - `value_type`: `encode_value_type` / `decode_value_type`
    - `version`: `u64` BE
    - `value`: `put_bool` + optional `put_value_bytes` / `read_bool` + optional `read_value_bytes`
  - `next_start_key`: `put_bool` + optional `put_key` / `read_bool` + optional `read_key`

### 2.2 Pre-Allocation Validation & `max_frame` Page Budget

Both `encode_request_v2` and `decode_request_v2` enforce before allocating from wire input:
1. `shard_id <= MAX_SHARD_ID` (`1023`).
2. `request.token.is_none()`.
3. `query.limit > 0 && (query.limit as usize) <= limits.max_command_elements`.
4. `start_key`, `end_key`, and `prefix` lengths `<= limits.base.max_key`.
5. `include_values` byte strictly in `{0, 1}`.

Both `encode_response_v2` and `decode_response_v2` enforce:
1. `entry_count <= limits.max_response_elements` **before** calling `Vec::with_capacity`.
2. `entry.key.len() <= limits.base.max_key` and `entry.value.len() <= limits.base.max_value`.
3. Strictly ascending keys (`prev_key < entry.key`).
4. If `next_start_key` is `Some(next)`: `next.len() <= limits.base.max_key`, and if `entries` is non-empty, `next > entries.last().unwrap().key`.

Page-budget truncation (`max_frame = 8 MiB` vs `max_command_elements = 10_000` × `max_value = 4 MiB`):
- Define `max_scan_payload_bytes(limits) = limits.base.max_frame.saturating_sub(256)`.
- During `scan_shard_data_at`, track serialized entry bytes plus worst-case `1 + 4 + key.len()` reserved for `next_start_key`.
- Before pushing entry `i > 0`, if `used + entry_wire_bytes > budget`, stop and return `next_start_key = Some(entry_i.key)` (strict forward progress, no skipped keys, never exceeds `max_frame`).
- If entry `0` alone exceeds `budget`, return `Err(CodecError::ValueTooLarge { ... })` (never loops forever returning empty page with a cursor).

### 2.3 Exact Effective Range & Inclusive Cursor Semantics

Shared helper `pub fn compute_effective_scan_range(start_key: &[u8], end_key: Option<&[u8]>, prefix: Option<&[u8]>) -> Option<(Vec<u8>, Option<Vec<u8>>)>`:
1. `prefix_exclusive_upper_bound(p)`: scan `p` right-to-left for the last byte `b < 0xFF`. If found at `i`, return `Some(p[..i] || [b + 1])`; if empty or all `0xFF`, return `None` (`+∞`).
2. `effective_start = max(start_key, prefix.unwrap_or(&[]))`.
3. `effective_end = min_opt(end_key, prefix_upper)`.
4. If `effective_end.is_some_and(|e| effective_start >= e)`, return `None` (empty range -> `entries = [], next_start_key = None`).
5. Scan live entries (`!record.is_expired(as_of_ts_ms)`, i.e. `!(as_of_ts_ms >= exp)`) in `[Bound::Included(effective_start), Bound::Excluded(effective_end) | Unbounded]`.
6. Emit up to `limit` entries within `max_scan_payload_bytes`. When another live matching key `k_next` exists after the last emitted entry, set `next_start_key = Some(k_next)` (`k_next > last_key`, `k_next < effective_end`, `k_next.len() <= max_key`). Otherwise `None`.
7. Shared helper `pub fn scan_shard_data_at(data: &ShardData, as_of_ts_ms: u64, query: &ShardScanQuery, limits: CodecLimitsV2) -> Result<ShardScanPage, CodecError>` serves `single`, `cluster-actor`, and `cluster-raft` identically.

### 2.4 Runtime & Engine Execution Paths

Keep `DataPlaneV2MetricsSnapshot::SERIES_COUNT == 24` (`src/data_plane_runtime.rs:328`): do not add series.

- **`src/data_plane_runtime.rs`**: verify any exhaustive match on `RequestPayloadV2` / `ResponsePayloadV2` and pass `CodecLimitsV2` for `ShardScan` frame sizing.
- **`src/storage/shard_engine.rs` & `src/storage/shard_store.rs`**: add `scan_shard_at(now_ms, &query)` / `try_scan_shard_at(shard_id, now_ms, &query)` reading `OwnerState::data` via `scan_shard_data_at`.
- **`src/data_plane_adapter.rs`**: handle `RequestPayloadV2::ShardScan(query)` in `execute_v2` (reject `token.is_some()`, `shard_id > 1023`, validate query + route judge/hints), AND guard `try_execute_v2_fast` (`lines 207-213`) so `ShardScan` returns `Err(request)` (never hits `unreachable!()`).
- **`src/cluster/actor/` (`messages.rs`, `shard_actor.rs`, `coordinator_actor.rs`, `node.rs`)**:
  - **Strong (`ReadConsistency::Linearizable`) 0-RTT fast path**: check `ReadLeaseScope::SameRegion` region/primary gate (mirroring `node.rs:771-784`) BEFORE calling `ShardReadFastView::try_scan(expected_epoch, clock, &query, limits)`. Verify `eligible && s1 & 1 == 0 && epoch == expected_epoch && dirty_count == 0 && inflight_persist_ops == 0 && now_ms < valid_until_ms` before and after `data.try_read()`. Increment `local_lease_reads_total += 1` **strictly** on this `ReadConsistency::Linearizable` 0-RTT hit (preserving `tunable_consistency.rs:365-370` anchor).
  - **Strong 1-RTT primary fallback + dirty-key range hold**: add `ClusterWireMessage::PrimaryShardScanAndLease`, `ShardReplicaCommand::HandlePrimaryShardScan`, and `rt.held_range_scans: Vec<HeldRangeScan>`. When any key in `rt.primary_dirty_keys` (covering `inflight_slots`) overlaps `[effective_start .. effective_end)`, hold the scan until overlapping keys clear or deadline expires. Hook `rt.held_range_scans` into:
    - `step_down_primary()` (`shard_actor.rs:2053-2081`) — reply timeout & clear
    - `is_idle_for_passivation()` (`shard_actor.rs:2086-2102`) — include `self.held_range_scans.is_empty()`
    - `earliest_deadline()` (`shard_actor.rs:2104-2140`) — include held scan deadlines
    - Slot commit (`shard_actor.rs:3242-3257`) — re-check held range scans whose overlapping range is now clean
    - Inflight abort / timeout (`shard_actor.rs:3391-3395`) — re-check held range scans whose overlapping range is now clean
    - Deadline sweep (`shard_actor.rs:3406-3481`) — time out expired held range scans fail-closed
    - Do **not** increment `local_lease_reads_total` on held/primary `ShardScan` replies (strictly reserved for 0-RTT fast-view lease hits!).
  - **`ReadConsistency::Quorum` / `ReadConsistency::LocalQuorum`**: bypass 0-RTT fast-view and route `ShardScan` to the fenced primary linearizable scan (fail closed with `ClosedOrUnavailable` if no primary is reachable; never increment `local_lease_reads_total`).
  - **`ReadConsistency::LocalOne`**:
    - `EventualMemoryShard` (`coordinator_actor.rs:1209`): merge `fast_bytes` and `data.entries` with TTL filtering; preserve exact `#[repr(align(64))]`, `use std::sync::{Arc, Mutex, RwLock};`, `RwLock<EventualShardState>`, and `pub(crate) fast_bytes: FxHashMap` anchors (`tunable_consistency.rs:333-346`).
    - `ShardReadFastView::try_scan_local_one`: skip lease deadline check while strictly checking `has_snapshot`, even/matching seqlock `seq`, and TTL filtering; never increment `local_lease_reads_total`.
- **`src/raft_data_plane.rs` (zero diff in `src/raft.rs`!)**:
  - Handle `RequestPayloadV2::ShardScan(query)` in both `ReplicatedShardRequestHandler::execute_v2` / `handle_v2` (`read = true`) and `PlacementNodeDataPlaneHandler::handle_v2` (`lines 931-959`).
  - Validate `token.is_none()`, `shard_id <= 1023`, bounds; verify leadership; call `self.raft.ensure_linearizable().await` (`src/raft.rs:330,384`, `src/raft_data_plane.rs:346`); read `self.state_machine.view_v2().await.data` (`src/raft.rs:1086`); run `scan_shard_data_at`.
  - **Zero** added/removed `crate::*` or `openraft` imports in `src/raft_data_plane.rs`, and `src/raft.rs` untouched (`0` diff bytes).
- **`src/client.rs`**:
  - `pub async fn scan_shard(&self, shard_id: u16, query: ShardScanQuery) -> Result<ShardScanPage, ClientError>`
  - `pub async fn scan(&self, query: ShardScanQuery) -> Result<ShardScanPage, ClientError>` (`k`-way min-heap merge across shards `0..LOGICAL_SHARD_COUNT` with bounded concurrency, strict lexicographical order, and inclusive `next_start_key`).
  - **Zero** added/removed `crate::*` imports in `src/client.rs`.

---

## Area 3 — Public `/v1/*` Gateways & `hkvctl scan`

### 3.1 HTTP-JSON (`src/bin/homekv.rs`)

- Add `HttpRoute::KvScan`, matched on `"/v1/kv/scan"` **before** `path.strip_prefix("/v1/kv/")`.
- `/v2` and `/v2/*` stay `404 Not Found`.
- Methods: `"GET" | "POST"` with `PrincipalRole::ReadOnly`; other methods return `405 Method Not Allowed` (`Allow: GET, POST\r\n`).
- Parameters: `start`/`start_b64`, `end`/`end_b64`, `prefix`/`prefix_b64`, `cursor`/`cursor_b64`, `limit` (default `100`, `1..=max_command_elements`), `include_values` (default `false`), `shard_id` (`0..=1023`).
- Reject both plain and `*_b64` variants for the same field, invalid base64, invalid `limit`, invalid `shard_id`, or **conflicting `start` and `cursor`** (`cursor` present and `start` present with `cursor != start`) with `400 Bad Request`. If only `cursor` is given (or matches `start`), `effective_start = cursor`.
- Response JSON (`200 OK`): `{ "entries": [{ "key_b64": "...", "value_type": "...", "version": 1, "value_b64": "..." }], "next_start_key_b64": "..." | null }`.
- Enforce `PrincipalRole::ReadOnly` (`401`/`403`). Zero non-comment `println!`/`eprintln!`.

### 3.2 gRPC (`api/proto/homekv_service.proto`, `src/bin/homekv.rs`)

- Under `package homekv.v1;` (no `rpc Put(`): add `rpc Scan(ScanRequest) returns (ScanResponse);`, `ScanRequest`, `ScanEntry`, `ScanResponse`.
- `HomeKvServer::scan` calls `self.authorize_grpc(&request, PrincipalRole::ReadOnly)?;`, validates bounds, dispatches across `Single`/`Actor`/`Raft`, and keeps opaque `bytes`.

### 3.3 RESP2/RESP3 (`src/resp_gateway.rs`)

- Both commands call `require_role(config, session, PrincipalRole::ReadOnly)`. Zero non-comment `println!`/`eprintln!`.
- `SCAN <cursor> [MATCH <pattern>] [COUNT <n>] [TYPE <type>]`: cursor `"0"` or `"<shard_id>:<hex_resume_key>"` (`shard_id < 1024`, bounded hex len); bounded iterative glob matcher; `COUNT` in `1..=max_command_elements`; valid `TYPE` filter; returns `[next_cursor, [k1, ...]]`.
- `HKV.SCAN <start_key> <end_key_or_empty> [PREFIX <p>] [LIMIT <n>] [WITHVALUES] [SHARD <id>]`: strict lexicographical order across all shards (or single shard when `SHARD <id>` given).

### 3.4 `hkvctl scan` (`src/bin/hkvctl.rs`)

- Flags: `--start`, `--end`, `--prefix`, `--cursor`, `--limit` (default `100`), `--with-values`, `--shard-id`, `--hex` (global), `--json` (global).

---

## Protected Boundaries & Import Invariants

- **`src/client.rs`**: exact `architecture.edn` import set `{"data_model", "data_plane", "data_plane_runtime", "placement", "raft", "routing", "storage"}`.
- **`src/raft_data_plane.rs`**: exact `architecture.edn` import set `{"data_model", "data_plane", "data_plane_runtime", "placement", "placement_raft", "raft", "routing", "storage", "openraft"}`.
- **`src/raft.rs`** & **`src/data_model.rs`**: **`0` diff bytes**.
- **`Cargo.toml` / `Cargo.lock`**: `version = "1.0.0"`, `lto = "thin"`, `codegen-units = 1`, **`330`** `[[package]]` entries, **`0`** `parking_lot`.
- **Metrics**: `DataPlaneV2MetricsSnapshot::SERIES_COUNT == 24`, `ActorClusterMetricsSnapshot::SERIES_COUNT == 24`, HTTP `/metrics` = `33` / `61` / `31`.
- **Docs/Probes**: `docs/roadmap.md` = `6`× `— \`Verified\``, `14` existing `benchmarks/results/*.json` untouched, `4` pinned `requirements.md` SHA-1 blobs untouched, `VoprBugMutation::ALL.len() == 6`, `26` existing models/probes + `72` Z3 intact, `0` non-comment `println!`/`eprintln!` in `src/bin/homekv.rs` and `src/resp_gateway.rs`.
