# Spec 0018 — Requirements

- Status: Draft
- Scope: Eliminate `cluster-actor` consensus/WAL write & space amplification and add a shared node-level group-commit WAL (`ActorWalLayout::SharedLog`) with `hkvwal` parity and `--actor_wal_mode` CLI support.
- Companion Docs: [`design.md`](design.md), [`tasks.md`](tasks.md), [`verification.md`](verification.md)
- Axiom Meta-Harness: `symbolics/axl/actor_write_amp_{defer,deny,allow}.axl`

## Overview

HomeKV's `cluster-actor` engine (Specs 0010–0017) currently incurs avoidable memory, serialization, cloning, and filesystem metadata amplification on every durable or replicated write:
1. `ActorPersistenceConfig::Memory` (`src/cluster/actor/node.rs:1037`) uses `tellus::InMemoryStore`, retaining historical events in memory without draining compacted prefixes below the latest snapshot `next_seq_no` or shrinking excess buffer capacity.
2. In the two-phase linearizable commit protocol (`src/cluster/actor/shard_actor.rs:2764-2825, 3004, 3072, 4555`), `ShardWalEvent::LinearizableSlotCommitted` and `ClusterWireMessage::LinearizableSlotCommit` re-serialize and persist the full `state_bincode` payload even when the local WAL and `acked_nodes` siblings already persisted or accepted `(fence, seq)` during phase 1.
3. `LinearizableKeyState` (`src/cluster/actor/consensus.rs:185-190`) retains full copies of both `committed_state` and `accepted_state` on every resting key, and `ShardDurableState` (`src/cluster/actor/shard_actor.rs:1240,1247`) stores `key_stamps` and `lin_keys` in `BTreeMap<Vec<u8>, ...>`, adding per-key heap and pointer overhead.
4. `ShardReadFastView` (`src/cluster/actor/shard_actor.rs:189-211`) maintains an independent deep clone of `ShardData` alongside `ShardDurableState::data` (`src/cluster/actor/shard_actor.rs:1235`), doubling live KV data memory per replica.
5. `ActorWalStore` (`src/cluster/actor/persistence.rs:477`) writes per-stream WAL segments and stages/renames/fsyncs per-shard `meta.bin.tmp -> meta.bin` (`src/cluster/actor/persistence.rs:380-453`) on every group-commit batch, creating multi-fsync and directory-rename storms across active shards.

Spec 0018 eliminates all five amplification sources while maintaining `SchemaVersion::new(1)`, per-stream backward compatibility, R3 recovery guarantees, zero changes to the 16 protected `architecture.edn` modules (including `src/data_model.rs`), and zero regressions across all 25 existing base-controller Axiom probes.

## Normative Requirements

### `REQ-WA-001` — Bounded `EphemeralMemoryStore` Retention
- Add `EphemeralMemoryStore` in `src/cluster/actor/persistence.rs` implementing `tellus::EventStore` and `tellus::SnapshotStore`, and wire it under `ActorPersistenceConfig::Memory` in `src/cluster/actor/node.rs` (replacing `tellus::InMemoryStore`).
- Maintain per-`PersistenceId` compact state using `VecDeque<StoredEvent>` tracking:
  - `base_seq_no: SeqNo` (sequence number of the front element when non-empty, or post-drain floor),
  - `next_seq_no: SeqNo` (exclusive next expected event sequence number),
  - `has_events: bool`,
  - `latest_snapshot: Option<StoredSnapshot>`.
- On `SnapshotStore::save(id, next_seq_no, snapshot)`:
  - When `has_events` is `true` and `next_seq_no > stream.next_seq_no`, reject the snapshot (fail closed) rather than accepting a snapshot ahead of the stream head.
  - Drain all events strictly before `next_seq_no` from the front of the `VecDeque<StoredEvent>`, advancing `base_seq_no` to `next_seq_no` (or keeping `stream.next_seq_no` invariant when draining everything).
  - Shrink excess deque capacity whenever `cap > len.max(16) * 2` (using `shrink_to(len.max(16))` or `shrink_to_fit()` bounded cleanly so steady-state small streams avoid thrashing).
- Must pass `tellus::persistence_tests::{event_store_contract, snapshot_store_contract, snapshot_with_event_tail}`.

### `REQ-WA-002` — Slot-Reference Two-Phase Commit (`LinearizableSlotCommitted`)
- Keep `ShardWalEvent::VERSION == SchemaVersion::new(1)` (`src/cluster/actor/persistence.rs:1128`) and existing `ClusterWireMessage::LinearizableSlotCommit` wire enum shape (`src/cluster/actor/messages.rs:479`).
- When committing a `(fence, seq)` slot that already has a durable/accepted phase-1 `LinearizableSlotAccepted` record:
  - Persist `ShardWalEvent::LinearizableSlotCommitted` locally with `state_bincode: Vec::new()` (empty slot-reference hint) on the primary quorum commit path (`shard_actor.rs:3004`) and on backups whose `accepted_slot == SlotId { fence, seq }` (`shard_actor.rs:4555`).
  - Send `ClusterWireMessage::LinearizableSlotCommit` with `state_bincode: Vec::new()` to every sibling in `slot.acked_nodes`.
  - Send full `state_bincode` **only** to lagging siblings **not** in `slot.acked_nodes` and on the single-voter `needed_majority == 1 && !is_joint` fast path (`shard_actor.rs:2710`) where no prior `LinearizableSlotAccepted` exists.
- On `apply_event` (`shard_actor.rs:1589`) and backup `HandleLinearizableSlotCommit` (`shard_actor.rs:4538`) receipt with `state_bincode.is_empty()`:
  - **NEVER** pass empty `state_bincode` to `CommittedKeyState::decode_bincode(b"")` (which currently returns `CommittedKeyState::default()` tombstone at `src/cluster/actor/consensus.rs:143-145`).
  - If `accepted_slot == SlotId { fence, seq }`, promote the matching accepted state into committed state (using the accepted state's `stamp` / `origin_seq` / `hlc_ts_ms` when emitting the local `LinearizableSlotCommitted` WAL event).
  - If `committed_slot >= SlotId { fence, seq }`, treat as an idempotent no-op **while still extending the backup lease** if `granted_lease_ms > 0` and fence/epoch guards hold.
  - If neither holds (unknown or out-of-order empty hint), safely ignore without mutating key state or inserting a tombstone.

### `REQ-WA-003` — Slim `LinearizableKeyState` & Compact `FxHashMap` Metadata
- Slim `LinearizableKeyState` (`src/cluster/actor/consensus.rs:185`) so resting committed keys store only:
  - `committed_slot: SlotId`,
  - `committed_stamp: ReplicaStamp`,
  - `recent_tokens: Option<Box<Vec<CommittedTokenRecord>>>` (`None` when empty),
  - `pending_accepted: Option<Box<(SlotId, CommittedKeyState)>>` (`None` once committed).
- Reconstruct full `CommittedKeyState` and `LinearizableKeySnapshot` on demand from `ShardData.entries` + `LinearizableKeyState` (`base_key_state`, `state_digest`, `build_snapshot`).
- Replace `BTreeMap<Vec<u8>, ...>` in `ShardDurableState::{key_stamps, lin_keys}` (`src/cluster/actor/shard_actor.rs:1240,1247`) with `HashMap<Box<[u8]>, ..., FxBuildHasher>`, reusing the existing `crate::cluster::actor::coordinator_actor::FxBuildHasher` (`src/cluster/actor/coordinator_actor.rs:56`, zero new crates).
- Sort keys deterministically inside `ShardDurableState::state_digest()` and `ShardDurableState::build_snapshot()` so XXH3-64 digests and serialized snapshots remain **bit-for-bit identical** to pre-Spec-0018 output.

### `REQ-WA-004` — Unified Single-Copy `ShardDurableState` & `ShardReadFastView` Backing
- Replace the duplicate `ShardData` copy between `ShardDurableState::data` and `ShardReadFastView::data` with a single shared `Arc<RwLock<ShardData>>` guarded by `ShardReadFastView`'s odd/even `seq` seqlock (zero second deep clone of `ShardData` per replica).
- Do **not** modify `src/data_model.rs` (one of the 16 protected `architecture.edn` modules; `0` diff bytes required).
- Preserve value isolation on `ShardDurableState::clone()` by deep-cloning `ShardData` into a fresh detached `Arc<RwLock<ShardData>>` (with no attached seqlock).
- Detach the fast-view handle cleanly on actor passivation and `ShardReadFastView::reset_and_clear()`.
- Preserve every Bodega lease linearizability and `LocalOne` fast-read invariant:
  - `eligible` (linearizable path): `s1 & 1 == 0`, `epoch == expected_epoch`, `dirty_count == 0`, `inflight_persist_ops == 0`, `now_ms < valid_until_ms`, `try_read()` succeeds, and seqlock + all checks match post-read.
  - `LocalOne` path: skips only lease deadline checks while retaining seqlock consistency, `has_snapshot`, and key TTL enforcement.
  - Zero `parking_lot` usage (`std::sync::RwLock` only).

### `REQ-WA-005` — Shared Node-Level Group-Commit WAL (`ActorWalLayout::SharedLog`), `hkvwal`, & CLI
- Add `ActorWalLayout::{PerStream, SharedLog}` to `ActorWalConfig` (`src/cluster/actor/persistence.rs:106`).
  - `ActorWalConfig::new(dir)` MUST keep `PerStream` as its default so existing `actor_cluster.rs` and `persistence.rs` probes/tests remain 100% intact.
  - `ActorWalStore::open(cfg)` auto-detects `<dir>/shared_wal` (selecting `SharedLog` when present, refusing ambiguous/mixed corrupt roots fail-closed).
- Under `ActorWalLayout::SharedLog`:
  - Multiplex all shard event appends into `shared_wal/wal_<seg:016x>.log` using frame magic `b"HKVASW01"` and a 20-byte header `(MAGIC: 8 B | BODY_LEN: u32 LE | XXH3_64: u64 LE)`.
  - Maintain a stream slot table mapping compact numeric slot IDs to canonical `(entity_type, entity_id)` registered inline inside the shared log before/upon first use.
  - Flush each group-commit batch with a **single contiguous `write_all`** and a **single `sync_data()`** (when `fsync: true`); perform **zero** per-shard `meta.bin.tmp -> meta.bin` rename storms during event appends.
  - Keep per-stream snapshots at `streams/<bucket>/<hash>_<slot>/{id.bin, snapshot.dat}` (reusing existing `HKVAID01` / `HKVASN01` atomic staging and `id.bin` identity binding).
  - Garbage-collect sealed shared segments strictly `< active_segment` only once **every** stream present in that segment has a durable snapshot with `next_seq_no > max_seq_in_seg`.
- Enforce R3 recovery classification identically in `ActorWalStore::open` and `wal_inspect.rs`:
  - **Truncatable `TornTail`**: incomplete header prefix (`HKVASW01[..n]`) or incomplete frame body strictly at EOF of the **newest** active shared segment with no prior corruption, no sealed truncation, and no seq gaps; `open()` truncates to last valid frame boundary + calls `sync_data()` once (when `fsync: true`); `hkvwal` reports `torn_tail` with **zero mutations**.
  - **Fail-closed `Corrupt`**: torn tail in any sealed non-newest segment, bad magic, oversize `BODY_LEN > 256 MiB` (rejected prior to allocation), XXH3-64 checksum mismatch, per-stream seq gap or regression, snapshot `next_seq_no` ahead of durable WAL head, duplicate `PersistenceId` across snapshot dirs or conflicting inline registration, invalid UTF-8, uppercase/malformed segment filename, unexpected files/dirs, or symlinks inside the tree.
- Update `src/cluster/actor/wal_inspect.rs` (and `src/bin/hkvwal.rs` if needed) so `hkvwal --engine actor inspect|verify` auto-detects and verifies both `PerStream` and `SharedLog` directories with strictly **zero filesystem mutations**.
- Add `--actor_wal_mode {shared,per-stream}` to `src/bin/homekv.rs`:
  - Default `shared` when `--actor_data_dir` is provided in `--cluster_mode actor`.
  - Fail closed before binding ports if `--actor_wal_mode` is explicitly supplied with `--actor_ephemeral_memory` or in non-`actor` modes (`single`, `raft`, `--placement`).

### `REQ-WA-006` — Backward Compatibility & Base-Controller Non-Regression
- `0` diff bytes across all **16** `symbolics/models/architecture.edn` modules (including `src/data_model.rs` and `src/client.rs`).
- `0` diff bytes across all **4** pinned `requirements.md` blobs:
  - `specs/0001-homekv-v1/requirements.md` (`22f8d4163e3e022e68b1dbb36c376d842e5f7ab8`)
  - `specs/0005-three-node-openraft/requirements.md` (`22839371d9f513a568609b70e82575c1a2a7211b`)
  - `specs/0006-multi-raft-placement/requirements.md` (`a96df8cd3a1859ed4a8143982dc3b8c3cdad2492`)
  - `specs/0007-persistence-hardening/requirements.md` (`89c83db0d74861bbd8ebbaf928b6c2a673297c56`)
- All **14** existing `benchmarks/results/*.json` files remain untouched.
- All **25** existing base-controller Axiom models/probes pass (`25/25` `:allow`, `72/72` Z3) with zero regressions.
- Fixed metrics cardinality preserved verbatim:
  - `DataPlaneV2MetricsSnapshot::SERIES_COUNT == 24`
  - `ActorClusterMetricsSnapshot::SERIES_COUNT == 24`
  - HTTP `/metrics` series: `single = 33`, `actor = 61`, `raft = 31`.
- `Cargo.toml` stays `version = "1.0.0"`, `Cargo.lock` stays **`330`** `[[package]]` entries (`0` new crates), **`0` `parking_lot`** usage.
- `docs/roadmap.md` keeps exact `6x` `— \`Verified\``, `specs/0001..0017` remain preserved, `VoprBugMutation::ALL.len() == 6`.

## Non-Goals & Honest Disclosures
- Changing `SchemaVersion` beyond `1`, altering Bodega lease durations/drift guards, modifying Raft consensus or the 16 protected `architecture.edn` modules, or adding new `Cargo.lock` dependencies are out of scope.
- Existing `PerStream` directories remain supported without forced offline migration; `ActorWalConfig::new(dir)` stays `PerStream` for API stability.
- Passing Axiom `.axl` evaluations, bounded models, and unit/integration tests verify declared contracts over observed traces and bounded domains; they do not establish universal formal proof of arbitrary executions or hardware faults.
- Implementation must **not** begin until the Wave 2 **Claude Opus 5.5 Review Gate** approves Spec 0018 docs and `symbolics/axl/actor_write_amp_{defer,deny,allow}.axl`.
