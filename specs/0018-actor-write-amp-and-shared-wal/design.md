# Spec 0018 — Design

- Status: Draft
- Requirements: [`requirements.md`](requirements.md)
- Tasks: [`tasks.md`](tasks.md)
- Verification: [`verification.md`](verification.md)

## 1. Repository Grounding (`origin/main` @ `28de1cd383442f666f937f0aa9c4f3fb47828341`)

Verified exact source locations prior to Wave 2 review and implementation:
- **Persistence & WAL**:
  - `src/cluster/actor/persistence.rs`: `ID_MAGIC = b"HKVAID01"` (`:51`), `WAL_MAGIC = b"HKVAWL01"` (`:52`), `META_MAGIC = b"HKVAMT01"` (`:53`), `SNAP_MAGIC = b"HKVASN01"` (`:54`), `HEADER_LEN = 20` (`:55`), `MAX_FRAME_BODY_BYTES = 256 MiB` (`:56`), `STREAMS_DIR_NAME = "streams"` (`:60`), `ActorWalConfig` (`:106`), `ActorPersistenceConfig` (`:148`), `flush_group_commit_batch` (`:380-455`, currently per-ticket `sync_data()` + `meta.bin.tmp -> meta.bin` rename + directory syncs), `ActorWalStore` (`:477`), `MeteredStore<S>` (`:1007`), `ShardWalEvent` (`:1077`, `LinearizableSlotCommitted` at `:1093`, `VERSION = SchemaVersion::new(1)` at `:1128`), `ShardDurableSnapshot` (`:1133`, `VERSION = SchemaVersion::new(1)` at `:1145`), `tellus::persistence_tests` contract test (`:1880-1887`).
  - `src/cluster/actor/wal_inspect.rs`: `ActorWalVerifyStatus` (`:38`), `ActorWalInspectionReport` (`:125`), `looks_like_actor_wal_dir` (`:137`), `inspect_actor_wal_dir` (`:952`).
  - `src/bin/hkvwal.rs`: `resolve_engine` (`:125`), `actor_cmd::run` (`:412`), `dispatch` (`:436`).
- **Consensus & Wire Messages**:
  - `src/cluster/actor/consensus.rs`: `SlotId` (`:99`), `CommittedTokenRecord` (`:119`), `CommittedKeyState` (`:131`, `decode_bincode` at `:142-147` currently returns `Ok(Self::default())` on empty slice `b""`), `LinearizableKeyState` (`:185`), `LinearizableKeySnapshot` (`:207`).
  - `src/cluster/actor/messages.rs`: `ClusterWireMessage` (`:378`, `LinearizableSlotCommit` at `:479`), `ActorClusterMetricsSnapshot::SERIES_COUNT = 24` (`:647`).
  - `src/cluster/actor/coordinator_actor.rs`: `pub(crate) struct FxBuildHasher;` (`:56`), `type FxHashMap<K, V> = HashMap<K, V, FxBuildHasher>;` (`:101`).
- **Shard Actor & Fast Read View**:
  - `src/cluster/actor/shard_actor.rs`: `ShardReadFastView` (`:189`, `data: RwLock<Option<ShardData>>` at `:210`, `reset_and_clear` at `:428`, `publish_data_snapshot` at `:453`, `try_read` at `:578`), `ShardDurableState` (`:1234`, `data: ShardData` at `:1235`, `key_stamps: BTreeMap<Vec<u8>, ReplicaStamp>` at `:1240`, `lin_keys: BTreeMap<Vec<u8>, LinearizableKeyState>` at `:1247`, `state_digest` at `:1327`, `build_snapshot` at `:1353`, `commit_linearizable_key` at `:1446`, `base_key_state` at `:1523`, `apply_event` at `:1543`, `LinearizableSlotCommitted` arm at `:1589`).
  - `LinearizableSlotCommitted` construction sites in `shard_actor.rs`:
    1. `:2710` — single-voter fast path (`needed_majority == 1 && !is_joint`), **no** prior `LinearizableSlotAccepted`.
    2. `:3004` — primary quorum commit path (prior `LinearizableSlotAccepted` persisted at `:2764-2775`).
    3. `:4555` — backup `HandleLinearizableSlotCommit` (`:4538`), may have prior `LinearizableSlotAccepted` (`:4489`).
  - Outbound `ClusterWireMessage::LinearizableSlotCommit` site: `shard_actor.rs:3072`.
- **Node Wiring & CLI**:
  - `src/cluster/actor/node.rs`: `ActorPersistenceConfig::Memory` uses `tellus::InMemoryStore::default()` (`:1036-1037`); `ActorPersistenceConfig::Disk(wal_cfg)` opens `ActorWalStore::open(wal_cfg)` (`:1072-1075`).
  - `src/bin/homekv.rs`: fixed series constants (`SINGLE_METRICS_SERIES_COUNT = 33` at `:80`, `ACTOR_METRICS_SERIES_COUNT = 61` at `:83`, `RAFT_METRICS_SERIES_COUNT = 31` at `:86`), `--actor_data_dir` (`:2003`), `--actor_ephemeral_memory` (`:2007`), `validate_actor_cli_options` (`:2434-2479`).
- **Protected & Unchanged Boundaries**:
  - `src/data_model.rs:1605` (`pub struct ShardData`) — **MUST NOT be edited** (`0` diff bytes; one of 16 protected `architecture.edn` modules).
  - `Cargo.lock` (`330` `[[package]]` entries), `docs/roadmap.md` (`6x` `— \`Verified\``), `14` `benchmarks/results/*.json`, `4` pinned `requirements.md` blobs, `25` `symbolics/models/*`, `VoprBugMutation::ALL.len() == 6`.

## 2. Area 1 — `EphemeralMemoryStore` (`REQ-WA-001`)

Files: `src/cluster/actor/persistence.rs`, `src/cluster/actor/node.rs`.

```rust
struct EphemeralStreamState {
    events: VecDeque<StoredEvent>,
    base_seq_no: SeqNo,
    next_seq_no: SeqNo,
    has_events: bool,
    latest_snapshot: Option<StoredSnapshot>,
}

#[derive(Clone, Default)]
pub struct EphemeralMemoryStore {
    streams: Arc<Mutex<HashMap<PersistenceId, EphemeralStreamState>>>,
}
```

### Semantics
- **`append(id, next_seq_no, events)`**:
  - If `id` is unknown and `events` is empty: return `Ok(())` without inserting a map entry when `next_seq_no == SeqNo::ZERO`, else return `Err(AppendError::Conflict)`.
  - Match `stream.next_seq_no == next_seq_no`, otherwise return `Err(AppendError::Conflict)`.
  - Compute new `next_seq_no` via `next_seq_no.advanced_by(events.len())` (checked arithmetic; overflow -> `AppendError::Store(ActorPersistenceError::Overflow(...))`).
  - If `events` is empty, return `Ok(())` without mutating `has_events`.
  - Set `stream.base_seq_no = next_seq_no` if `!stream.has_events` and `stream.events.is_empty()`.
  - Push each `StoredEvent { seq_no, event }` to `stream.events`, update `stream.next_seq_no`, set `stream.has_events = true`.
- **`read(id, from_seq_no, limit)`**:
  - If stream absent, `stream.events.is_empty()`, or `from_seq_no >= stream.next_seq_no`, return `Ok(Vec::new())` (handles `u64::MAX` / `NonZeroUsize::MAX` without overflow).
  - Compute front offset: if `from_seq_no <= stream.base_seq_no`, start at index `0`; else `idx = (from_seq_no.as_u64() - stream.base_seq_no.as_u64()) as usize`. Return up to `limit.get()` cloned `StoredEvent`s.
- **`save(id, next_seq_no, snapshot)`**:
  - If `stream.has_events`: reject `next_seq_no < stream.base_seq_no` **or** `next_seq_no > stream.next_seq_no` (`Err(ActorPersistenceError::CorruptFrame(...))` mapping cleanly to `tellus::SnapshotStore::Error`).
  - If `stream.has_events` and `next_seq_no > stream.base_seq_no`:
    - Drain `drain_count = (next_seq_no.as_u64() - stream.base_seq_no.as_u64()).min(stream.events.len() as u64) as usize` elements from the front of `stream.events`.
    - Advance `stream.base_seq_no = stream.base_seq_no.advanced_by(drain_count)`.
  - If `!stream.has_events`, update only `latest_snapshot`; do **not** advance `base_seq_no` or `next_seq_no` (preserves `tellus::persistence_tests::snapshot_store_contract` when an empty stream saves a snapshot at `next_seq_no = 5` and later appends from `SeqNo::ZERO`).
  - Capacity shrink rule:
    ```rust
    let target = stream.events.len().max(16);
    if stream.events.capacity() > target * 2 {
        stream.events.shrink_to(target);
    }
    ```
- **`load(id)`**: return `Ok(stream.latest_snapshot.clone())`.
- **Node wiring** (`src/cluster/actor/node.rs:1037`): replace `InMemoryStore::default()` with `EphemeralMemoryStore::default()`, wrapped identically in `MeteredStore::new(..., metrics.clone())`.
- **Tests**: run `tellus::persistence_tests::{event_store_contract, snapshot_store_contract, snapshot_with_event_tail}` directly against `EphemeralMemoryStore`, plus targeted tests for prefix draining, snapshot-ahead/behind rejection, empty-stream appends, `u64::MAX` reads, and deque capacity shrinking.

## 3. Area 2 — Slot-Reference Two-Phase Commit (`REQ-WA-002`)

Files: `src/cluster/actor/shard_actor.rs`, `src/cluster/actor/coordinator_actor.rs`, `src/cluster/actor/consensus.rs`, `src/cluster/actor/messages.rs`, `src/cluster/sim/actor_cluster.rs`.

- **No schema bump**: `ShardWalEvent::VERSION` stays `SchemaVersion::new(1)`, and `ClusterWireMessage::LinearizableSlotCommit` keeps its existing `state_bincode: Vec<u8>` field.
- **Coordinator boundary (`src/cluster/actor/coordinator_actor.rs`)**:
  - Change `ShardReplicaCommand::HandleLinearizableSlotCommit.state_value` (`shard_actor.rs:906-913`) to `Option<CommittedKeyState>`.
  - At `coordinator_actor.rs:2811` (`LinearizableSlotCommit`): branch on `state_bincode.is_empty()` **before** decoding; pass `None` when empty, decode on non-empty (dropping on decode error).
  - At `coordinator_actor.rs:2770` (`LinearizableSlotAccept`): reject empty `state_bincode` before forwarding.
- **Sender rules**:
  1. **Single-voter fast path** (`shard_actor.rs:2710`, `needed_majority == 1 && !is_joint`): no prior `LinearizableSlotAccepted` exists -> MUST emit full `state_bincode`.
  2. **Primary quorum commit** (`shard_actor.rs:3004`): emit local `ShardWalEvent::LinearizableSlotCommitted` with `state_bincode: Vec::new()` whenever local `accepted_slot == slot` (already persisted locally at `shard_actor.rs:2764-2775`).
  3. **Outbound `LinearizableSlotCommit`** (`shard_actor.rs:3072`):
     - Track `acked_nodes` into the `sib_msgs` loop (before dropping `slot`).
     - If `slot.acked_nodes.contains(&sib.node_id)` -> pass `state_bincode: Vec::new()`.
     - Otherwise (lagging sibling that did not ack phase 1) -> pass full `state_bincode.clone()`.
  4. **Backup receipt** (`HandleLinearizableSlotCommit`, `shard_actor.rs:4538`):
     - Case A: `state_value` is `Some(decoded)` -> encode/persist `LinearizableSlotCommitted` (using `Vec::new()` if matching `pending_accepted` already persisted on disk for the exact same `SlotId`, else full `state_bincode`).
     - Case B: `state_value` is `None` (empty slot-reference hint):
       - Look up `state.lin_keys.get(key.as_slice())`:
         - If `lk.pending_accepted` matches `SlotId { fence, seq }`: read `stamp` / `origin_seq` / `hlc_ts_ms` from `pending_accepted`, persist `ShardWalEvent::LinearizableSlotCommitted` with `state_bincode: Vec::new()`, promote to committed, and extend backup lease if `granted_lease_ms > 0`.
         - Else if `lk.committed_slot >= SlotId { fence, seq }`: treat as idempotent no-op — do **not** overwrite state or insert tombstone; still clear `backup_dirty_slots` entry, advance `rt.contiguous_committed_seq`, drain `rt.out_of_order_committed`, remove `rt.ack_sent_instants.remove(&seq)`, call `answer_held_reads_for_key_in` if `became_clean`, extend backup lease if `granted_lease_ms > 0` (respecting existing `rt.backup_lease_fence` / epoch checks), and call `rt.sync_fast_view` so leases never stall.
         - Else (unknown or out-of-order empty hint): safely ignore without mutating key state or emitting WAL events.
- **`ShardDurableState::apply_event`** (`shard_actor.rs:1543`):
  - `LinearizableSlotAccepted` (`:1580`): skip empty `state_bincode`; only set `pending_accepted` when `slot_id > lk.committed_slot && slot_id >= existing_pending_slot`.
  - `LinearizableSlotCommitted` (`:1589`): branch on `state_bincode.is_empty()` before calling `CommittedKeyState::decode_bincode`:
    - If empty and `lin_keys.get(key.as_slice())` has `pending_accepted` matching `SlotId { fence, seq }`, take `pending_accepted` and call `commit_linearizable_key`.
    - If empty and `committed_slot >= SlotId { fence, seq }`, update `epoch`/`logical_clock_ms`/`promised_fence`/`origin_seq`/`max_stamp`/`next_slot_seq`/`committed_seq` monotonically and leave key value untouched.
    - If empty and unknown/out-of-order, do **not** advance `committed_seq` and leave key state untouched (never construct `CommittedKeyState::default()`).
- **`install_snapshot_data`** (`shard_actor.rs:1510-1520`): only restore `pending_accepted` when `lk.accepted_slot > lk.committed_slot` (prevents resurrecting `pending_accepted` on resting keys).
- **Double-check `CommittedKeyState::decode_bincode`**: keep existing signature; linearizable commit/accept paths NEVER invoke it on empty bytes.

## 4. Area 3 — Slim `LinearizableKeyState` & Compact `FxHashMap` (`REQ-WA-003`)

Files: `src/cluster/actor/consensus.rs`, `src/cluster/actor/shard_actor.rs`, `src/cluster/sim/actor_cluster.rs`.

```rust
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LinearizableKeyState {
    pub committed_slot: SlotId,
    pub committed_stamp: ReplicaStamp,
    pub recent_tokens: Option<Box<Vec<CommittedTokenRecord>>>,
    pub pending_accepted: Option<Box<(SlotId, CommittedKeyState)>>,
}
```

- When a slot commits (`commit_linearizable_key`):
  - Store `committed_slot = slot`, `committed_stamp = committed.stamp`.
  - Store `recent_tokens = if committed.recent_tokens.is_empty() { None } else { Some(Box::new(committed.recent_tokens)) }`.
  - Clear `pending_accepted = None` whenever `pending_accepted.as_ref().is_some_and(|(s, _)| *s <= slot)`.
  - Write `committed.record` directly into `ShardData.entries` (single source of truth for the live value/TTL/tombstone!).
- On-demand reconstruction:
  - `LinearizableKeyState::reconstruct_committed(&self, data: &ShardData, key: &[u8]) -> CommittedKeyState`: return `CommittedKeyState::default()` when `self.committed_slot.is_zero()` (e.g., LWW key received uncommitted `LinearizableSlotAccepted`); otherwise build `CommittedKeyState { stamp: self.committed_stamp, record: data.entries.get(key).cloned(), recent_tokens: self.recent_tokens.as_deref().cloned().unwrap_or_default() }`.
  - `to_snapshot(&self, data: &ShardData, key: Vec<u8>) -> LinearizableKeySnapshot`: reconstruct `committed_state` via `reconstruct_committed`; when `pending_accepted` is `None`, emit `accepted_slot: self.committed_slot` (not `SlotId::ZERO`) and `accepted_state: committed_state.clone()`, matching pre-Spec-0018 `shard_actor.rs:1459-1461` and `state_digest()` bit-for-bit.
  - Update `src/cluster/sim/actor_cluster.rs:1584` to call `reconstruct_committed`.
  - Mixed LWW+linearizable assumption: `apply_lww_entry` updates `data.entries` without updating `lin_keys.committed_stamp` (keys are either LWW or linearizable, matching existing actor semantics).
- Map representation in `ShardDurableState`:
  ```rust
  key_stamps: HashMap<Box<[u8]>, ReplicaStamp, FxBuildHasher>,
  lin_keys: HashMap<Box<[u8]>, LinearizableKeyState, FxBuildHasher>,
  ```
  - Import `FxBuildHasher` from `crate::cluster::actor::coordinator_actor::FxBuildHasher` (zero new dependencies; note unkeyed `FxBuildHasher` is non-DoS-resistant, matching existing `fast_bytes` / internal actor maps).
  - Lookup with `get_mut(key.as_slice())` before `entry(key)` to avoid `Box<[u8]>` allocation on hits!
  - In `state_digest()` (`shard_actor.rs:1327`) and `build_snapshot()` (`shard_actor.rs:1353`): collect sorted `Vec<(&[u8], ReplicaStamp)>` and `Vec<LinearizableKeySnapshot>` in exact lexicographical byte order so bincode 1.x wire parity matches `BTreeMap` bit-for-bit!

## 5. Area 4 — Unified Single-Copy `ShardDurableState` & `ShardReadFastView` (`REQ-WA-004`)

Files: `src/cluster/actor/shard_actor.rs`, `src/cluster/actor/node.rs`, `src/cluster/sim/actor_cluster.rs` (`src/data_model.rs` untouched: `0` diff bytes).

- Wrap `ShardDurableState::data` in a small helper struct private to `shard_actor.rs`:
  ```rust
  #[derive(Debug)]
  struct SharedShardData {
      inner: Arc<RwLock<ShardData>>,
      /// Attached `ShardReadFastView::seq` odd/even seqlock while mounted in an active actor.
      /// `None` for detached clones and unmounted/passivated state.
      seqlock: Option<Arc<AtomicU64>>,
  }
  ```
  - `ShardDurableState::data(&self)` returns `std::sync::RwLockReadGuard<'_, ShardData>` (update all 12 `.data()` call sites in `src/cluster/sim/actor_cluster.rs` cleanly with zero lock held across `.await`).
  - `Clone` for `SharedShardData` acquires `self.inner.read()`, deep-clones `ShardData`, and returns a fresh detached `SharedShardData { inner: Arc::new(RwLock::new(cloned)), seqlock: None }`. Value isolation is 100% preserved!
  - `with_read<R>(&self, f: impl FnOnce(&ShardData) -> R) -> R` takes `self.inner.read()`.
  - `with_write<R>(&self, f: impl FnOnce(&mut ShardData) -> R) -> R`:
    - If `let Some(seq) = &self.seqlock`: increment `seq` to odd using `Ordering::AcqRel` (or `SeqCst` fence) **before** locking `self.inner.write()`, hold an RAII `Drop` guard that always increments `seq` back to even with `Ordering::Release` even on panic, drop the write guard before releasing the RAII seqlock guard.
    - Otherwise: lock `self.inner.write()` directly.
    - Guarantees lock ordering is always `seqlock-odd(AcqRel) -> data.write() -> drop -> seqlock-even(Release)` (preventing writes hoisting above odd increment).
- Change `ShardReadFastView` (`shard_actor.rs:189`):
  - `seq: Arc<AtomicU64>` (shared with mounted `SharedShardData`).
  - `data: RwLock<Option<Arc<RwLock<ShardData>>>>` (holds only the `Arc` pointer — **zero** deep clone of `ShardData`!).
  - `attach_data(&self, data: &mut SharedShardData)`: holds `self.data.write()` around the `seq` odd/even pointer swap, sets `data.seqlock = Some(self.seq.clone())`, stores `Some(data.inner.clone())`. Do **not** unconditionally set `has_snapshot = true` in `recovered()` before `publish_from_actor` runs.
  - `reset_and_clear(&self)`: bumps `seq` odd, resets epoch/lease/dirty/hlc/has_snapshot, sets `*guard = None` (detaching the `Arc` cleanly), bumps `seq` even, `fence(SeqCst)`.
  - On `ShardReplicaActor::recovered` (and after `init`/`init_from_snapshot` state installation): attach `state.data` to `self.fast_view`.
  - On `publish_from_actor`: update `hlc_floor_ms`, `epoch`, `dirty_count`, `valid_until_ms`, `has_snapshot`, and `eligible` atomically — **no** `state.data.clone()` and **no** delta sync loop!
  - On `try_read` / `try_read_bytes_into` / `try_read_local_one` / `try_read_local_one_bytes_into`: preserve exact seqlock pre-check (`s1 & 1 == 0`), `eligible`, `epoch == expected_epoch`, `dirty_count == 0`, `inflight_persist_ops == 0`, `now_ms < valid_until_ms` (skipping only lease deadline for `LocalOne`), `outer_guard = self.data.try_read().ok()?`, `data_guard = arc.try_read().ok()?`, execute read, post-check `self.seq.load(Acquire) == s1` and all flags before returning!
  - On `passivation` / actor drop: `reset_and_clear()` detaches `self.data` so passivated shard memory is released promptly.

## 6. Area 5 — Shared Node-Level Group-Commit WAL (`REQ-WA-005`)

Files: `src/cluster/actor/persistence.rs`, `src/cluster/actor/wal_inspect.rs`, `src/bin/hkvwal.rs`, `src/bin/homekv.rs`.

### 6.1 `ActorWalLayout` & Auto-Detection
```rust
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ActorWalLayout {
    #[default]
    PerStream,
    SharedLog,
}
```
- `ActorWalConfig::new(dir)` keeps `layout: ActorWalLayout::PerStream` by default (preserving 100% compatibility with existing `actor_cluster.rs` and `gateway_and_admin_ops.rs:1002` probes).
- Add `.with_layout(layout: ActorWalLayout) -> Self` and `.with_shared_log(enabled: bool) -> Self`.
- `ActorWalStore::open(config)`:
  - Inspect `<dir>/shared_wal` via `fs::symlink_metadata`: reject symlinks or non-directory files immediately!
  - Reject mixed roots containing **both** `shared_wal/` and `streams/*/*/wal_*.log`.
  - If `<dir>/shared_wal` exists cleanly -> select `SharedLog` automatically (even if caller passed `PerStream` default).
  - If caller explicitly requested `SharedLog` and `<dir>/streams` has pre-existing per-stream `wal_*.log` files without `shared_wal` -> fail closed rather than silently splitting logs.
  - Otherwise open `PerStream` when `layout == PerStream` and `shared_wal` is absent, or initialize `shared_wal/` when `layout == SharedLog`.

### 6.2 Shared-Log On-Disk Format (`shared_wal/wal_<seg:016x>.log`)
- **Frame header (`20` bytes)**:
  - `[0..8]`: `SHARED_WAL_MAGIC = b"HKVASW01"`
  - `[8..12]`: `body_len: u32` LE (must satisfy `0 < body_len <= 256 * 1024 * 1024`, checked **before** allocating buffer!)
  - `[12..20]`: `xxh3_64(body): u64` LE
- **Frame body**: batch payload encoding:
  - `version: u8` (`1`)
  - `record_count: u32` LE
  - Sequence of typed records:
    - Tag `1` (`RegisterStream`): `slot_id: u32 LE`, `entity_type_len: u32 LE`, `entity_type_bytes`, `entity_id_len: u32 LE`, `entity_id_bytes` (canonical UTF-8 `PersistenceId`; re-emitted once per segment via `registered_in_active_seg: HashSet<u32>` cleared on rotation so GC of older segments never drops slot mappings! Identical re-registration is idempotent on replay; conflicting mapping or duplicate `PersistenceId` fails closed!).
    - Tag `2` (`AppendEvents`): `slot_id: u32 LE`, `first_seq_no: u64 LE`, `event_count: u32 LE`, followed by `event_count` length-prefixed CBOR `EncodedEvent` payloads (matching `PerStream` encoding).
  - Note: a single frame atomically carries any newly needed `RegisterStream` records followed by all `AppendEvents` records collected in the group-commit batch.
- **GC watermark (`shared_wal/gc_floor.bin`)**:
  - Header/payload with `GC_FLOOR_MAGIC = b"HKVAGF01"` recording the lowest retained `segment_seq` (plus per-stream GC floor seq map if needed to distinguish a GC'd stream with snapshot at `N` and `0` tail frames from a 0-event snapshot stream or deleted `seg 0`). Updated atomically (`tmp -> sync_all -> rename -> dir sync`) only during GC **before** unlinking obsolete sealed segments.

### 6.3 Single-Write, Single-Fsync Group Commit
- Batch tickets from concurrent `EventStore::append` calls into the active `GroupCommitter` queue.
- **Single leader atomicity**: per-stream `next_seq_no` conflict checks, overflow checks, slot allocation, segment rotation (`registered_in_active_seg.clear()`), contiguous buffer encoding, single `write_all(&buf)`, single `sync_data()` (when `fsync: true`), and in-memory state updates ALL execute inside the single group-commit leader!
- On partial `write_all` or `sync_data` failure: do **not** advance in-memory state, and truncate back to `pre_write_offset` + `sync_data()` (or poison the committer fail-closed if truncate/sync fails).
- **Zero** per-shard `meta.bin.tmp -> meta.bin` staging, renames, or directory syncs on appends!

### 6.4 Snapshots & Sealed Segment GC
- Snapshots stay at `streams/<bucket>/<hash>_<slot>/{id.bin, snapshot.dat}` (reusing `HKVAID01` and `HKVASN01` atomic temp-write + `sync_all` + rename + dir sync).
- Track `max_seq_in_seg: HashMap<PersistenceId, SeqNo>` per sealed segment `< active_segment`.
- During `compact_before_snapshot` / GC sweep: delete sealed prefix segments `seg < active_segment` **iff** every `PersistenceId` that appears in `seg` has a durable `snapshot.dat` with `snapshot.next_seq_no > max_seq_in_seg[id]`. Never delete a segment still needed by another stream.
- Atomically write and sync `shared_wal/gc_floor.bin` **before** unlinking obsolete sealed segment(s), then sync `shared_wal/` directory.

### 6.5 R3 Recovery Classification & Disclosure
- Scan `shared_wal/` with `fs::symlink_metadata` (reject symlinks, unexpected files/dirs, uppercase/malformed segment filenames, invalid UTF-8).
- Reject mixed roots containing both `shared_wal/` and `streams/*/*/wal_*.log`.
- Reject non-contiguous segment gaps (e.g., `seg 0` and `seg 2` without `seg 1`, or missing segment above `gc_floor`).
- Replay segments in ascending `segment_seq` order:
  - Maintain `slot_to_id` and `id_to_slot` (identical re-registration idempotent; duplicate/conflicting registration fails closed) and per-stream `expected_next_seq`.
  - Check `RegisterStream` + `AppendEvents`: reject any per-stream sequence gap (`first_seq_no > expected`) or regression (`first_seq_no < expected`).
  - If an incomplete header prefix (`HKVASW01[..n]`) or truncated body occurs strictly at EOF of the **newest** segment with zero prior corruption: classify as `TornTail`. On `ActorWalStore::open`, truncate to last valid frame offset and call `sync_data()` (when `fsync: true`).
  - If a torn tail occurs in any **sealed** non-newest segment, OR bad magic, OR `body_len == 0` / `body_len > 256 MiB`, OR XXH3-64 mismatch, OR corrupt `id.bin`/`snapshot.dat`/`gc_floor.bin`, OR `snapshot.next_seq_no > recovered_head_seq_no` (when not covered by `gc_floor`): classify as `Corrupt` and fail closed immediately!
- **Explicit R3 disclosure**: removing per-batch `meta.bin` eliminates per-append fsync/rename amplification, which means whole-frame acked-tail loss beyond `snapshot.next_seq_no` (if the filesystem drops entire trailing frames silently after ack without corruption) is undetectable by `shared_wal` replay alone.

### 6.6 `hkvwal` & `--actor_wal_mode` CLI
- `src/cluster/actor/wal_inspect.rs` & `src/bin/hkvwal.rs`:
  - Update **both** `wal_inspect::looks_like_actor_wal_dir` and `src/bin/hkvwal.rs:92-123` (`looks_like_actor_dir`) to recognize `<path>/shared_wal` (or `wal_*.log` starting with `HKVASW01`).
  - Extend `ActorWalInspectionReport` (preserving backward-compatible JSON fields; adding layout/segment reporting).
  - Strictly `File::open` read-only + `fs::symlink_metadata` — **zero** disk mutations, temp deletions, or truncations.
- `src/bin/homekv.rs`:
  - Add `ActorWalModeArg { Shared, PerStream }` and `--actor_wal_mode <MODE>` (`Option<ActorWalModeArg>`):
    - In `--cluster_mode actor` with `--actor_data_dir`: default to `Shared` when omitted; map to `ActorWalLayout::SharedLog` / `ActorWalLayout::PerStream`.
    - With `--actor_ephemeral_memory`: if `--actor_wal_mode` was explicitly supplied, return `Err` before binding ports.
    - In `--cluster_mode single`, `--cluster_mode raft`, or `--placement`: if `--actor_wal_mode` was explicitly supplied, return `Err` before binding ports.
  - Keep existing `validate_actor_cli_options` signature compatible with its 6 unit tests at `homekv.rs:5841-5865` by adding a companion validator for `--actor_wal_mode`.

## 7. Write & Memory Amplification Summary (Target)

| Dimension | Pre-Spec 0018 | Post-Spec 0018 Target |
| --- | --- | --- |
| Memory-mode retained events | Unbounded until manual drop (`tellus::InMemoryStore`) | Bounded tail after snapshot `next_seq_no`; excess cap shrunk (`<= max(len, 16) * 2`) |
| Quorum `LinearizableSlotCommitted` value payload | Re-serialized locally + to all siblings | `0` bytes locally & to `acked_nodes`; full bytes only for lagging/single-voter |
| Resting `LinearizableKeyState` | Dual `CommittedKeyState` + `BTreeMap<Vec<u8>, ...>` | Slim slot+stamp+optional boxed tokens + `FxHashMap<Box<[u8]>, ...>` |
| Live `ShardData` copies per replica | `2` (`ShardDurableState` + `ShardReadFastView` clone) | `1` shared `Arc<RwLock<ShardData>>` guarded by seqlock |
| Disk WAL fsyncs & `meta.bin` renames per batch | Up to `N` fsyncs + `N` `meta.bin` renames + dir syncs | `1` contiguous `write_all` + `1` `sync_data()`, `0` `meta.bin` renames |
