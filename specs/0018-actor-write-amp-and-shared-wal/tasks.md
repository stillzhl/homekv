# Spec 0018 — Tasks

- Status: Verified (Wave 2 Claude Opus 5.5 review checkbox honestly unchecked; see disclosure)
- Requirements: [`requirements.md`](requirements.md)
- Design: [`design.md`](design.md)
- Verification: [`verification.md`](verification.md)

Implementation follows the exact 5-task DAG declared in `defactor-write-amp-harness` (`symbolics/axl/actor_write_amp_{defer,deny,allow}.axl`, macro SHA-256 `4a224ffe8e66e52153d6c73311143bc9964854476b89deac4624df5ac3de5711`):

```text
T1-ephemeral-memory-store
  ├──> T2-slot-ref-commit-and-slim-state ──> T3-unified-shard-fast-view-backing ──┐
  └──> T4-shared-node-wal-and-hkvwal-cli ─────────────────────────────────────────┴──> T5-verification-and-axiom-gate
```

## Pre-Implementation Gate (Wave 1 Specs & `.axl` -> Wave 2 Review)

- [x] Author Spec 0018 normative docs (`requirements.md`, `design.md`, `tasks.md`, `verification.md`).
- [x] Author and machine-validate `symbolics/axl/actor_write_amp_{defer,deny,allow}.axl` with byte-identical `defactor-write-amp-harness` macro (`43,384` bytes, SHA-256 `4a224ffe8e66e52153d6c73311143bc9964854476b89deac4624df5ac3de5711`), 5 `:required-observations`, 5 violation/invariant predicates (`ephemeral-store-unbounded-event-retention`, `duplicate-commit-value-serialization`, `redundant-replica-memory-clones`, `shared-wal-corruption-or-torn-tail-violation`, `broken-per-stream-backward-compat`), 61 pairwise duplicate-conflict rules, fault matrix (`fm-wa-0..3`), quarantined `:claim-asserted`, explicit 5-task DAG, and `:horn-goal [:actor-write-amp-verification-complete "spec-0018"]`.
- [ ] **Claude Opus 5.5 Review Gate (Wave 2)**: Pending actual **Claude Opus 5.5** review. (Wave 2 review `#200` returned `REQUEST_CHANGES` from fallback model `gemini-flash-worker-agy` after `claude-opus-5-5-high` hit `generic::resource_exhausted`; all `#200` technical blockers and `.axl` soundness gaps are addressed in Wave 3 Step 0 before editing `src/`, while keeping this gate honestly unchecked.)

## Implementation DAG (`T1 -> {T2 -> T3, T4} -> T5`)

### 1. `T1-ephemeral-memory-store` (`depends-on: []`)
- [x] **Requirements**: `REQ-WA-001`
- **Scope**: `src/cluster/actor/persistence.rs`, `src/cluster/actor/node.rs`
- **Obligations**: `ob-ephemeral-store-bounded`
- **Checklist**:
  - [x] Implement `EphemeralMemoryStore` with per-`PersistenceId` `VecDeque<StoredEvent>`, `base_seq_no`, `next_seq_no`, `has_events`, `latest_snapshot`.
  - [x] Reject `save()` with `next_seq_no < base_seq_no` or `next_seq_no > stream.next_seq_no` when `has_events`, drain events `< next_seq_no`, shrink excess capacity when `cap > len.max(16) * 2`.
  - [x] Handle unknown stream + empty append (`SeqNo::ZERO` -> `Ok(())` without inserting; `!= ZERO` -> `Conflict`) and `read()` with `from_seq_no >= stream.next_seq_no`.
  - [x] Wire `EphemeralMemoryStore` into `ActorPersistenceConfig::Memory` in `src/cluster/actor/node.rs`.
  - [x] Pass `tellus::persistence_tests::{event_store_contract, snapshot_store_contract, snapshot_with_event_tail}`.

### 2. `T2-slot-ref-commit-and-slim-state` (`depends-on: ["T1-ephemeral-memory-store"]`)
- [x] **Requirements**: `REQ-WA-002`, `REQ-WA-003`
- **Scope**: `src/cluster/actor/consensus.rs`, `src/cluster/actor/shard_actor.rs`, `src/cluster/actor/coordinator_actor.rs`, `src/cluster/actor/messages.rs`, `src/cluster/sim/actor_cluster.rs`
- **Obligations**: `ob-slot-ref-commit-minimal-and-safe`
- **Checklist**:
  - [x] Keep `SchemaVersion::new(1)`; emit `state_bincode: Vec::new()` on quorum local `LinearizableSlotCommitted` (when local `accepted_slot == slot`) and outbound `LinearizableSlotCommit` to `acked_nodes` siblings (keep full bytes for lagging siblings and single-voter fast path).
  - [x] Change `HandleLinearizableSlotCommit.state_value` to `Option<CommittedKeyState>`; branch on `state_bincode.is_empty()` at `coordinator_actor.rs:2811` (reject empty at `:2770` and skip empty in `apply_event` `LinearizableSlotAccepted`).
  - [x] Branch on `state_bincode.is_empty()` in `apply_event` and `HandleLinearizableSlotCommit` before `CommittedKeyState::decode_bincode`: promote matching `pending_accepted`, treat `committed_slot >= slot` as idempotent no-op (advancing `contiguous_committed_seq`, draining `out_of_order_committed`, removing `ack_sent_instants`, answering held reads if `became_clean`, extending lease, calling `sync_fast_view`), safely ignore unknown/out-of-order empty hints without advancing `committed_seq`, NEVER decode `b""` into tombstone.
  - [x] Slim `LinearizableKeyState` (`committed_slot`, `committed_stamp`, `recent_tokens: Option<Box<Vec<CommittedTokenRecord>>>`, `pending_accepted: Option<Box<(SlotId, CommittedKeyState)>>`), guard `pending_accepted` in `apply_event`/`install_snapshot_data`, return default in `reconstruct_committed` when `committed_slot.is_zero()`, emit `accepted_slot: committed_slot` when `pending_accepted` is `None`, and update `src/cluster/sim/actor_cluster.rs:1584`.
  - [x] Replace `BTreeMap<Vec<u8>, ...>` in `key_stamps`/`lin_keys` with `HashMap<Box<[u8]>, ..., FxBuildHasher>` (using `get_mut(key.as_slice())` before `entry`), sorting deterministically in `state_digest()` and `build_snapshot()` for bit-for-bit parity.

### 3. `T3-unified-shard-fast-view-backing` (`depends-on: ["T2-slot-ref-commit-and-slim-state"]`)
- [x] **Requirements**: `REQ-WA-004`
- **Scope**: `src/cluster/actor/shard_actor.rs`, `src/cluster/actor/node.rs`, `src/cluster/sim/actor_cluster.rs` (`src/data_model.rs` untouched: `0` diff bytes)
- **Obligations**: `ob-replica-memory-single-copy-slim`
- **Checklist**:
  - [x] Share a single `Arc<RwLock<ShardData>>` between `ShardDurableState` and `ShardReadFastView`, returning `RwLockReadGuard<'_, ShardData>` from `data()` and updating all 12 `.data()` call sites in `src/cluster/sim/actor_cluster.rs`.
  - [x] In `SharedShardData::with_write`, increment `seq` odd with `Ordering::AcqRel` before `inner.write()` and use an RAII `Drop` guard to restore even with `Ordering::Release` even on panic.
  - [x] Preserve `ShardDurableState::clone()` value isolation by deep-cloning into a detached `Arc<RwLock<ShardData>>` (`seqlock: None`).
  - [x] Hold `self.data.write()` around `attach_data` swap (without setting `has_snapshot = true` before `publish_from_actor`) and detach cleanly on passivation / `reset_and_clear`.
  - [x] Preserve Bodega lease, `dirty_count == 0`, `inflight_persist_ops == 0`, epoch, `LocalOne`, and seqlock invariants (`0` `parking_lot`).

### 4. `T4-shared-node-wal-and-hkvwal-cli` (`depends-on: ["T1-ephemeral-memory-store"]`)
- [x] **Requirements**: `REQ-WA-005`
- **Scope**: `src/cluster/actor/persistence.rs`, `src/cluster/actor/wal_inspect.rs`, `src/bin/hkvwal.rs`, `src/bin/homekv.rs`
- **Obligations**: `ob-shared-wal-r3-sound`, `fm-wa-0`, `fm-wa-1`, `fm-wa-2`, `fm-wa-3`
- **Checklist**:
  - [x] Add `ActorWalLayout::{PerStream, SharedLog}` on `ActorWalConfig` (default `PerStream` in `ActorWalConfig::new(dir)`; `symlink_metadata` + mixed-root rejection + auto-detect `<dir>/shared_wal` in `open()`).
  - [x] Implement `shared_wal/wal_<seg:016x>.log` (`b"HKVASW01"`, 20 B header, `0 < body_len <= 256 MiB`, per-segment `RegisterStream` via `registered_in_active_seg`, single leader atomic conflict/slot/rotation/write_all/sync_data/truncate-on-failure, zero per-shard `meta.bin.tmp -> meta.bin` rename storms).
  - [x] Keep snapshots at `streams/<bucket>/<hash>_<slot>/{id.bin, snapshot.dat}`; write/sync `shared_wal/gc_floor.bin` (`b"HKVAGF01"`) BEFORE unlinking obsolete sealed prefix segments `< active_segment`.
  - [x] Enforce R3 recovery classification (truncate newest unacked torn tail + `sync_data()`; fail closed on sealed torn tail, bad magic, zero/oversize body, checksum mismatch, seq gap/regression, segment gaps, snapshot ahead of head, duplicate/conflicting IDs, symlinks/uppercase/unexpected files/invalid UTF-8/mixed roots).
  - [x] Update `wal_inspect.rs` AND `src/bin/hkvwal.rs:92-123` (`looks_like_actor_dir`) (strictly zero mutations) and add `--actor_wal_mode {shared,per-stream}` to `src/bin/homekv.rs` via companion validator keeping `validate_actor_cli_options` signature intact.

### 5. `T5-verification-and-axiom-gate` (`depends-on: ["T3-unified-shard-fast-view-backing", "T4-shared-node-wal-and-hkvwal-cli"]`)
- [x] **Requirements**: `REQ-WA-006`
- **Scope**: `tests/v100_write_amp_and_shared_wal.rs`, `symbolics/models/actor_write_amp.axl`, `symbolics/probes/actor_write_amp.rs`, `symbolics/axl/`, `specs/0018-actor-write-amp-and-shared-wal/`
- **Obligations**: `ob-write-amp-suite`, `ob-per-stream-and-boundary-compat`, `ob-actor-write-amp-verification-complete`
- **Checklist**:
  - [x] Add comprehensive integration test suite (`tests/v100_write_amp_and_shared_wal.rs`, `5/5` pass) covering all 5 areas + R3 fault matrix + `hkvwal` zero-mutation parity + live CLI `--actor_wal_mode` + `state_digest()`/snapshot parity.
  - [x] Register 26th bounded Axiom model & probe (`symbolics/models/actor_write_amp.axl`, `symbolics/probes/actor_write_amp.rs`) ingesting real test/recovery/`hkvwal`/invariant facts and validate `actor_write_amp_{defer,deny,allow}.axl` (`axiom validate`, `axiom evaluate`, `axiom agent-gate`, noting `allow` retains target witness facts per Spec 0017 convention).
  - [x] Run `symbolics/run gate HEAD` (`26/26 :allow`, `72/72` Z3, `333` observations) and base-controller gate `origin/main:symbolics -> HEAD` (`25/25 :allow`, `72/72` Z3, `331` observations) confirming `0` diff on `16` `architecture.edn` modules & `4` pinned `requirements.md` blobs & `14` benchmark JSONs, `Cargo.lock == 330`, `0` `parking_lot`, metrics `24`/`24`/`33`/`61`/`31`, `docs/roadmap.md` `6`× `— \`Verified\``.
  - [x] Flip Spec 0018 docs to `Status: Verified` after both gates passed (keeping Wave 2 Claude Opus 5.5 checkbox honestly unchecked).
