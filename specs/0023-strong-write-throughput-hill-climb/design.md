# Spec 0023 — Design: Strong-Consistency Write Throughput Hill-Climbing

## 1. Architectural Overview & C4 Component Mapping

Spec 0023 optimizes the linearizable write path strictly inside `src/cluster/actor/` (zero changes to the 16 protected modules in `symbolics/models/architecture.edn` or `Cargo.toml`/`Cargo.lock`). Using Axiom Spec 0022's C4 `:architecture` + `:depends-on` model, the optimized strong-write pipeline comprises 5 cooperating components inside `ShardReplicaActor & Cluster Transport`:

1. **`direct-shard-router`** (`src/cluster/actor/node.rs`): Lock-light `[RwLock<Option<ActorRef<Hosted<ShardReplicaCommand>>>>; 1024]` table bypassing `EntityHost` on hot-path client writes and incoming replication batches, falling back to `EntityHost` on cold/passivated shards.
   - `:depends-on`: `primary-write-batcher` ("Dispatches linearizable client writes directly to active shard actors"), `peer-repl-batcher` ("Registers shard actors for batched inbound accept/commit dispatch").
2. **`primary-write-batcher`** (`src/cluster/actor/shard_actor.rs`): Evaluates distinct-key linearizable writes in coalesced `Effect::persist_all` batches, launches parallel sibling accepts before local WAL persist completes (counting `self_node_id` strictly after local durability), suppresses idle `DrainReadyPrimaryWork` wakeups, and lazily encodes commit payloads.
   - `:depends-on`: `peer-repl-batcher` ("Enqueues outbound slot accepts and commits into per-peer cross-shard batches"), `shared-wal-committer` ("Persists batched LinearizableSlotAccepted and LinearizableSlotCommitted events durably"), `fast-read-view` ("Holds dirty keys and persist fences during in-flight slots").
3. **`peer-repl-batcher`** (`src/cluster/actor/coordinator_actor.rs`, `src/cluster/actor/messages.rs`): Cross-shard per-peer `LinearizableReplBatcher` coalescing `BatchLinearizableSlotAccept` (+ single `BatchSlotAcceptReplyWire`) and `BatchLinearizableSlotCommit` frames, grouping inbound entries by `shard_id` in strict `seq` order, and routing replies directly back to originating shards without per-write temporary reply actors.
   - `:depends-on`: `direct-shard-router` ("Delivers grouped per-shard accept and commit batches directly to active backup shards"), `shared-wal-committer` ("Triggers batched backup Effect::persist_all durability before acknowledging").
4. **`shared-wal-committer`** (`src/cluster/actor/persistence.rs`): `ActorWalStore::SharedLog` group-commit engine with zero-clone stream-registration tracking (`newly_registered` delta instead of cloning the full 1,024-shard `HashSet` per flush) and exact R3 torn-tail / corruption / `hkvwal` parity.
5. **`fast-read-view`** (`src/cluster/actor/shard_actor.rs`): Unified `ShardReadFastView` preserving 0-RTT Bodega lease reads with strict dirty-slot holding (`primary_dirty_keys`, `backup_dirty_slots`), `inflight_persist_ops` fencing, and seqlock post-checks.

---

## 2. Wave-by-Wave Technical Design

### Wave 1 (`T2-hot-path-hygiene-and-parallel-accept`)

1. **Conditional `DrainReadyPrimaryWork` (`src/cluster/actor/shard_actor.rs`)**:
   - Add helper `fn maybe_schedule_drain(self_ref: &ActorRef<Hosted<ShardReplicaCommand>>, rt: &ShardEphemeralRuntime)` that emits `DrainReadyPrimaryWork` **only** when `!rt.pending_primary_actions.is_empty() || !rt.per_key_write_queue.is_empty()`.
   - Remove unconditional `DrainReadyPrimaryWork` emissions from backup accept (`HandleLinearizableSlotAccept`) and backup commit (`HandleLinearizableSlotCommit`) unless local pending primary actions exist.
2. **Zero-Redundant-`bincode` Encoding (`src/cluster/actor/shard_actor.rs`, `src/cluster/actor/coordinator_actor.rs`)**:
   - In `try_commit_inflight_slot`: compute `need_full_bytes = !has_local_accept || slot.siblings.iter().any(|s| !slot.acked_nodes.contains(&s.node_id))`. Only call `slot.proposed_state.encode_bincode()` when `need_full_bytes` is true.
   - In `ShardReplicaCommand::HandleLinearizableSlotAccept`: include the already-received `state_bincode: Vec<u8>` alongside the validated `state_value: CommittedKeyState`, avoiding immediate re-serialization on the backup shard actor.
3. **Parallel Primary Local Persist + Outbound Sibling Accept (`src/cluster/actor/shard_actor.rs`)**:
   - Before returning `Effect::persist(LinearizableSlotAccepted)`:
     - Capture `send_now = Instant::now()` (guaranteeing `t_p_send <= t_a_recv` for Bodega lease validity).
     - Acquire `persist_guard = self.fast_view.begin_persist()`.
     - Under `rt`: update `fence_guard_until`, insert `seq` into `primary_dirty_keys[key]`, and insert `InflightSlotWrite` with `acked_nodes = BTreeSet::new()` (**not** containing `self_node_id` yet!).
     - Dispatch outbound `LinearizableSlotAccept` to all siblings immediately so network RTT + backup WAL persist execute concurrently with primary's local WAL persist.
   - Inside `Effect::persist(event).then(move |new_state| ...)`:
     - Under `rt`: insert `self_node_id` into `inflight_slots[seq].acked_nodes`, call `sync_fast_view`, release `persist_guard`, and call `maybe_schedule_drain`.
     - **Stashing guarantee:** Because `tellus::EventSourcedActor` stashes inbound `SlotAcceptResponded` messages while `Effect::persist` is running, any sibling reply that finishes *before* local persist is processed immediately after `.then(...)` completes — seeing `self_node_id` already inserted in `acked_nodes` and committing with zero extra wait!
     - **Crash/error safety:** If primary local persist fails or crashes, `self_node_id` is never inserted into `acked_nodes` and the client never receives an ack. If `>= maj` backups durably accepted, any subsequent fence majority recovers `(fence, seq)`.
4. **`SharedLog` Zero-Clone Registration (`src/cluster/actor/persistence.rs`)**:
   - In `flush_shared_batch`: when `!rotated`, check `shared.registered_in_active_seg.contains(&slot_id)` + a tiny `newly_registered: HashSet<u32>` instead of cloning the entire `registered_in_active_seg` set on every flush.

### Wave 2 (`T3-batched-linearizable-replication`)

1. **Additive Wire Messages (`src/cluster/actor/messages.rs`)**:
   - `LinearizableSlotAcceptEntryWire { shard_id, epoch, fence, seq, key, as_of_ts_ms, state_bincode }`
   - `BatchSlotAcceptReplyWire { replies: Vec<SlotAcceptReplyWire> }`
   - `LinearizableSlotCommitEntryWire { shard_id, epoch, fence, seq, key, state_bincode, granted_lease_ms }`
   - Add `ClusterWireMessage::BatchLinearizableSlotAccept { entries, reply_to }` and `ClusterWireMessage::BatchLinearizableSlotCommit { entries }` alongside legacy variants.
2. **`LinearizableReplBatcher` (`src/cluster/actor/coordinator_actor.rs`)**:
   - Per-peer queues (`FxHashMap<ClusterNodeId, PeerLinearizableBatch>`) with bounded batch size (`max_entries = 64`) and adaptive micro-flush (`150 µs` timer or immediate dispatch on hitting `max_entries`, plus wake notification).
   - Accept entries carry `(origin_shard_ref, rpc_seq, entry)`. When a batch flushes to `peer_ref`, a lightweight Tokio task issues **one** `peer_ref.ask(timeout, |reply_to| ClusterWireMessage::BatchLinearizableSlotAccept { entries, reply_to })`, and upon receiving `BatchSlotAcceptReplyWire`, groups replies by `origin_shard_ref` and sends **one** `ShardReplicaCommand::BatchSlotAcceptResponded { replies }` per originating shard!
   - Commit entries flush via **one** `peer_ref.tell(ClusterWireMessage::BatchLinearizableSlotCommit { entries })` (fire-and-forget).
   - If a peer `ask` fails or times out, the primary's existing per-slot `deadline` sweeper handles timeouts cleanly without leaking state.
3. **Batched Backup Execution (`src/cluster/actor/coordinator_actor.rs` & `src/cluster/actor/shard_actor.rs`)**:
   - `ClusterNodeActor` validates/decodes entries in `BatchLinearizableSlotAccept`, immediately produces `ok: false` replies for malformed/out-of-range entries without failing valid entries, groups valid entries by `shard_id` preserving original arrival order, and dispatches `ShardReplicaCommand::BatchHandleLinearizableSlotAccept` to each shard (using `direct_shards` cache with `EntityHost` fallback).
   - `ShardReplicaActor::BatchHandleLinearizableSlotAccept` checks fence/reconfig per entry, rejects stale entries individually (`ok: false, promised_fence`), and persists **all accepted events in the batch via a single `Effect::persist_all(events)`**, replying to the batch collector once durable!
   - `ShardReplicaActor::BatchHandleLinearizableSlotCommit` similarly persists all non-noop commit events for the shard in **one `Effect::persist_all(events)`** and updates `backup_dirty_slots`, `contiguous_committed_seq`, `roster_lease_until`, and `fast_view` once!

### Wave 3 (`T4-direct-shard-and-primary-batching`)

1. **Direct Shard `ActorRef` Cache (`src/cluster/actor/node.rs`, `src/cluster/actor/shard_actor.rs`, `src/cluster/actor/coordinator_actor.rs`)**:
   - `DirectShardTable = Arc<[RwLock<Option<ActorRef<Hosted<ShardReplicaCommand>>>>; LOGICAL_SHARD_COUNT as usize]>` (boxed slice of 1,024 slots).
   - Registered on `ShardReplicaActor` first command/activation and cleared in `post_stop` / passivation.
   - `ActorDataPlaneHandler::dispatch_command` and `ClusterNodeActor` try `direct_shards[shard_id]` first (`tell` / `ask`), transparently falling back to `host.tell` / `host.ask` on `None` or `AskError::ActorStopped` / dead actor!
2. **Per-Shard Primary Write & Commit Coalescing (`src/cluster/actor/node.rs`, `src/cluster/actor/shard_actor.rs`)**:
   - Add `ShardReplicaCommand::BatchSlotAcceptResponded { replies }`: processes all arriving acks for the shard under one runtime lock and commits **all newly quorum-ready slots in a single `Effect::persist_all(commit_events)`** (updating leases, clearing `primary_dirty_keys`, answering held reads, enqueueing commits into `LinearizableReplBatcher`, and replying to clients!).
   - Add per-shard primary write ingress coalescer (`PrimaryWriteCoalescer` in `node.rs` for `WriteConsistency::Linearizable`): when a shard already has an active batch in flight, concurrent incoming linearizable writes to the same shard accumulate in a tiny per-shard `Mutex<Vec<...>>` and are drained together into **one `ShardReplicaCommand::CoordinateLinearizableBatch`**!
   - Inside `ShardReplicaActor::CoordinateLinearizableBatch`:
     - Distinct-key writes are evaluated in arrival order with strictly increasing `seq` and `origin_seq`, persisted together in **one `Effect::persist_all(accept_events)`**, and dispatched in parallel to `LinearizableReplBatcher`.
     - If a second write in the same batch targets a key already in `primary_dirty_keys` (or an earlier key in the same batch), it is pushed cleanly into `rt.per_key_write_queue[key]` preserving strict FIFO per-key serialization!
3. **Wave 3.5 — `StrongReplHub` Persistent Binary TCP Transport (`src/cluster/actor/coordinator_actor.rs`, `src/cluster/actor/node.rs`)**:
   - Strictly gated on `InsecureDev` + `WriteConsistency::Linearizable` + `!passivation_enabled` (`MutualTls` stays 100% on authenticated QUIC; enforced by unit test `spec_0023_passivation_disk_and_tls_guardrails_enforced`).
   - Binary length-prefixed framing for `STRONG_TAG_ACCEPT_BATCH`, `STRONG_TAG_COMMIT_BATCH`, and `STRONG_TAG_ACCEPT_REPLY_BATCH` over persistent TCP connections per peer, with `BatchAcceptReply::DirectTcp` avoiding per-batch `oneshot` / Tokio spawn overhead on disk shards.
   - `ShardReadFastView::contiguous_committed_seq` + `is_slot_already_committed` skips waking primary shard actors for redundant post-quorum 2nd-backup accept replies (`ok && !want_roster_lease`), while always delivering rejections and lease-grant requests.
4. **Wave 4–5 — Persistence & Codec Hygiene (`src/cluster/actor/persistence.rs`, `src/cluster/actor/shard_actor.rs`)**:
   - Dedicated OS writer thread `"homekv-shared-wal"` for `ActorWalStore::SharedLog` (eliminating `tokio::task::spawn_blocking` handoff latency and pool contention).
   - `serde_byte_vec` compact CBOR byte strings (`serde_bytes`) on `ShardWalEvent` and `ShardDurableSnapshot` payloads with backward-compatible deserialization of legacy CBOR integer-array encodings (preserving `hkvwal` zero-mutation inspect/verify and R3 crash recovery).
   - `BincodePersistenceCodec` strictly for `Memory` mode (`Disk` WAL remains CBOR), plus 64-stripe `FxBuildHasher` sharding in `EphemeralMemoryStore`.
   - `ShardEphemeralRuntime` 1ms timer/prune throttle (`armed_deadline`, `last_pruned_at`) and primary held-read cleanup (`hold_until` in `sweep_expired`, active-lease check in `answer_held_reads_for_key_in`, cleanup in `step_down_primary`).
5. **Wave 6 — `fdatasync` Commit Coalescing & Stack-Inline Hot-Path Structures (`src/cluster/actor/persistence.rs`, `src/cluster/actor/shard_actor.rs`, `src/cluster/actor/consensus.rs`)**:
   - Strict fail-closed CBOR matcher `is_already_accepted_commit_cbor` identifies empty-`state_bincode` `LinearizableSlotCommitted` events whose full payload was already durably `fdatasync`'d by `LinearizableSlotAccepted`; `SharedLog` separates ready `needs_fsync == false` Commit tickets ahead of Accept `fdatasync` coalescing (`SHARED_WAL_FSYNC_COALESCE_TARGET = 512`) while preserving per-stream FIFO durability order.
   - `SmallU64Set` stack-inline `[u64; 4]` set for `acked_nodes`, `lease_requesters`, `primary_dirty_keys`, and `backup_dirty_slots` (with `quorum_and_roster_satisfied_small`), eliminating per-write heap `BTreeSet` allocations.
   - Lazy `op.command_hash()` in `consensus.rs` (only computed when `token.is_some()`), cached `ShardDurableState::last_clock_ms`, and zero-sandbox `eval_primary_command` fast path for plain `SET` (when `condition == Always`, `ttl == Clear`, `!return_prev`).
   - Strict FIFO commit-before-accept flush ordering in `LinearizableReplBatcher` (draining any queued commits for a peer ahead of its next outbound accept batch, plus single-yield commit flushing) and `already_committed` deduplication in `BatchHandleLinearizableSlotAccept` / `BatchHandleLinearizableSlotCommit` / `try_inline_backup_accept_batch` so out-of-order or delayed messages never write duplicate WAL payloads or leak `backup_dirty_slots`.
6. **Wave 7 — Resident `Memory` Inline `StrongMemoryShardCell` & Zero-Spawn Ingress (`src/cluster/actor/shard_actor.rs`, `src/cluster/actor/node.rs`, `src/data_plane_runtime.rs`)**:
   - `StrongMemoryShardTable` (`Arc<[OnceLock<Arc<StrongMemoryShardCell>>; 1024]>`, strictly `None` on `Disk` WAL or when `passivation_enabled`) + `MemoryShardReplicaActor` (`tellus::Actor` sharing `Arc<Mutex<ShardDurableState>>` directly with `StrongMemoryShardCell`, eliminating `EventSourcedActor` stashing/codec/event-store copies in resident `Memory` mode).
   - Four zero-mailbox inline fast paths (`try_inline_primary_set`, `try_inline_backup_accept_batch`, `try_inline_accept_replies`, `try_inline_backup_commit_batch`) with fail-closed fallback to the actor mailbox on cold/unfenced shards, joint reconfiguration, or step-down.
   - `FastSetReplyToken` (RAII `Drop` guarantees client response on drop) + `PrimaryWriteReply::FastSet` + zero-spawn `try_submit_v2_set_async` in `src/data_plane_runtime.rs`, reducing resident memory RSS by `4.9×` (`527 MB -> 107.7 MB`) while pushing `actor-strong-mem` `100% SET` to `138.6k ops/s` (`5.91×`).

---

## 3. Formal Safety Invariants Modeled in Axiom Spec 0023

1. **Parallel-Accept Quorum Durability (`defproof-law` on Z3 `4.13.3`)**:
   - `self_node_id` cannot join `acked_nodes` until `local_accept_persisted == true`.
   - `commit_allowed => quorum_durable_accepts >= majority(RF)` and `t_p_send <= t_a_recv`.
2. **Batch Fence Isolation**:
   - In a `BatchLinearizableSlotAccept`, an entry with `fence < promised_fence` is rejected (`ok = false`) and never mutates WAL or `pending_accepted`, while valid higher/equal-fence entries on other shards/slots proceed independently.
3. **Same-Key FIFO & Dirty-Read Hold**:
   - Two writes to the same key in the same `CoordinateLinearizableBatch` never execute concurrently; the second waits in `per_key_write_queue` until the first commits and clears `primary_dirty_keys`.
   - `ShardReadFastView::try_read` returns `None` whenever `dirty_count != 0 || inflight_persist_ops != 0`.
4. **Direct-Cache Passivation Safety**:
   - Passivating or stopping a shard clears `direct_shards[shard_id]`, and any stale ref error transparently falls back to `EntityHost` without dropping writes or returning false errors.
5. **Protected Boundaries & Repository Invariants**:
   - Zero diff on the 16 `architecture.edn` modules, 4 pinned `requirements.md` files, `Cargo.toml`/`Cargo.lock` (`330` packages, `0` `parking_lot`), `24`/`24` metrics series, `6` `VoprBugMutation::BASE`, `72` formal obligations, and `14` top-level `benchmarks/results/*.json`.
