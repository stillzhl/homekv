# Spec 0023 — Strong-Consistency Write Throughput Hill-Climbing (Axiom-Driven)

- Status: **Draft (T1 Pre-Implementation Modeling — pending independent distinct-family frontier model review)**
- Owner: HomeKV
- Baseline Commit: `b1dde1fd17def3ea4d6c1a13cfcca3f37ecaf28b` (`stillzhl/homekv` `main`, pinned to `stillzhl/Axiom` `1a62ee6e68fe49427240abfa88f7d7176b9d345a` Spec 0022)

## Problem & Baseline

HomeKV's `cluster-actor` engine delivers `1.68M–2.54M ops/s` for eventual writes (`WriteConsistency::One`) and `1.68M–2.98M ops/s` for 0-RTT Bodega-leased linearizable reads, yet strong-consistency linearizable writes (`WriteConsistency::Linearizable`, `RF=3`) suffer a **~70×–100× throughput gap** on the same 4-vCPU host (`N=3, RF=3, P=64, 2 conn/node, 10k keys, 16B/64B`, `b1dde1f`):

| Workload | Mode | Baseline (`b1dde1f`) | `p50` | `p99` | Errors |
|---|---|---:|---:|---:|---:|
| `100% SET` | `actor-strong-mem` (`ephemeral_memory`) | `23,462 ops/s` | `15,860 µs` | `27,787 µs` | `0` |
| `100% SET` | `actor-wal` (`wal_no_fsync`, `SharedLog`) | `8,147 ops/s` | `45,089 µs` | `93,323 µs` | `0` |
| `100% SET` | `actor-wal` (`wal_group_commit_fsync`, `SharedLog`) | `2,495 ops/s` | `100,663 µs` | `146,801 µs` | `0` |
| `80/20 R/W` | `actor-strong-mem` (`ephemeral_memory`) | `95,801 ops/s` | `3,801 µs` | `8,651 µs` | `0` |
| `80/20 R/W` | `actor-wal` (`wal_no_fsync`, `SharedLog`) | `39,601 ops/s` | `9,175 µs` | `21,496 µs` | `1` |

Code X-ray of `src/cluster/actor/{shard_actor,coordinator_actor,node,persistence}.rs` identifies four compounding bottlenecks on every strong-consistency write:
1. **Unconditional `DrainReadyPrimaryWork` wakeups & redundant `bincode` re-encoding**: 4–6 wasted actor wakeups per write plus unconditional `CommittedKeyState::encode_bincode()` on primary commits (even when `state_bincode` is empty) and backup accepts (after `ClusterNodeActor` just decoded the bytes).
2. **Serialized Phase-1 persistence**: primary awaits local `Effect::persist(LinearizableSlotAccepted)` *before* dispatching `LinearizableSlotAccept` to siblings, serializing local WAL persistence ahead of remote network RTT + backup persistence.
3. **Unbatched per-key inter-node RPCs & single-actor routing**: every single strong write allocates 2 temporary `context.reply_to` handles and sends 6 individual QUIC/actor messages (`2 × LinearizableSlotAccept`, `2 × SlotAcceptReplyWire`, `2 × LinearizableSlotCommit`), all funneled one-by-one through `ClusterNodeActor` and `tellus::Host` (`EntityHost`).
4. **Per-event `Effect::persist` mailbox stalls & `SharedLog` per-batch `HashSet` cloning**: each `ShardReplicaActor` persists 1 write at a time (stashing its mailbox for each accept and commit), and `SharedLog::flush_shared_batch` clones `registered_in_active_seg` (up to 1,024 entries) on every flush.

## Requirements

### `REQ-SWP-001` — Measured Hill-Climbing Throughput & Latency Gains
Iteratively optimize strong-consistency (`WriteConsistency::Linearizable`, `RF=3`) write throughput across three orthogonal waves (`T2` -> `T3` -> `T4`), measuring every wave apples-to-apples on the locked `N=3, RF=3, P=64, 2 conn/node, 10k keys, 16B/64B` suite and keeping only monotonic, zero-error improvements:
- `actor-strong-mem` `100% SET`: >= **3.0×** baseline (`>= 70,000 ops/s`, target `>= 100,000 ops/s`), `errors == 0`, `128/128` convergence.
- `actor-wal` (`wal_no_fsync`) `100% SET`: >= **3.0×** baseline (`>= 25,000 ops/s`, target `>= 50,000 ops/s`), `errors == 0`, `128/128` convergence.
- `actor-wal` (`wal_group_commit_fsync`) `100% SET`: >= **2.5×** baseline (`>= 6,250 ops/s`, target `>= 10,000 ops/s`), `errors == 0`, `128/128` convergence.
- `actor-strong-mem` & `actor-wal` `80/20 R/W`: strict throughput gain + `p99` reduction + `errors == 0` (eliminating the `err=1` tail timeout on `actor-wal` `80/20`).
- Zero regression on 0-RTT Bodega read throughput (`100% GET`).

### `REQ-SWP-002` — Zero-Waste Hot Path, Parallel Phase-1 Accept & `SharedLog` Optimization (`T2`)
- Suppress `DrainReadyPrimaryWork` self-messages whenever both `pending_primary_actions` and `per_key_write_queue` are empty.
- Eliminate redundant `CommittedKeyState::encode_bincode()` on `try_commit_inflight_slot` (lazy-encode only when `!has_local_accept` or an unacked sibling needs payload) and on `HandleLinearizableSlotAccept` (pass validated wire `state_bincode` through to `ShardReplicaActor`).
- Overlap primary local `Effect::persist(LinearizableSlotAccepted)` with sibling `LinearizableSlotAccept` RPC dispatch while strictly preserving:
  1. `t_send` captured *before* outbound sibling dispatch (`t_p_send <= t_a_recv`);
  2. `primary_dirty_keys` and `fast_view.begin_persist()` activated *before* dispatch;
  3. `self_node_id` inserted into `slot.acked_nodes` **strictly after** local `Effect::persist(LinearizableSlotAccepted)` completes (never counting unpersisted local accepts toward quorum);
  4. fail-closed step-down/cleanup if local persist fails or fence advances.
- Eliminate per-flush `shared.registered_in_active_seg.clone()` in `ActorWalStore::flush_shared_batch` without altering on-disk `SharedLog` binary format, R3 corruption checks, or `hkvwal` verification.

### `REQ-SWP-003` — Cross-Shard Per-Peer Batched Linearizable Replication (`T3`)
- Add additive wire messages `BatchLinearizableSlotAccept`, `BatchSlotAcceptReplyWire`, and `BatchLinearizableSlotCommit` (retaining legacy single-op `LinearizableSlotAccept` and `LinearizableSlotCommit` for full backward compatibility).
- Implement `LinearizableReplBatcher` coalescing cross-shard outbound accepts and commits per target peer `ClusterNodeId`, flushing on batch capacity or micro-batch yield/timeout, and routing each batched `SlotAcceptReplyWire` back to the originating shard without allocating per-write temporary `context.reply_to` actors.
- Enforce strict per-entry `(shard_id, epoch, fence, seq)` validation on the receiving peer: a rejected or stale-fence entry in a batch returns `ok: false` with its shard's `promised_fence` without poisoning valid sibling entries in the same batch, and same-shard entries execute in strict monotonic `seq` order via batched `Effect::persist_all`.
- Preserve full `ActorQuicTlsMode::MutualTls` security: batched messages travel over the authenticated `tellus` QUIC transport in `MutualTls` mode (and never downgrade TLS/mTLS).

### `REQ-SWP-004` — Direct Shard Dispatch Cache & Per-Shard Batched Persistence (`T4`)
- Maintain a lock-light per-shard direct `ActorRef<Hosted<ShardReplicaCommand>>` cache (`[RwLock<Option<...>>; 1024]`) populated on shard activation and cleared on stop/passivation, with transparent fallback to `EntityHost` (`HostEnvelope`) on miss or closed ref, bypassing `EntityHost` on hot-path client writes, batched accepts, and batched commits.
- Coalesce concurrent distinct-key primary writes targeting the same active primary shard into batched `Effect::persist_all` accepts, and commit all quorum-ready in-flight slots on a shard together in one `Effect::persist_all` commit, while strictly preserving:
  1. FIFO ordering for writes to the **same key** (`per_key_write_queue` / `primary_dirty_keys`);
  2. Dirty-slot read holding (`ShardReadFastView` never exposes dirty or persisting keys);
  3. Joint-quorum (`C_old && C_new`) and active Bodega roster-guard intersection before commit;
  4. Exact idempotency-token deduplication semantics (`DedupLookup`).

### `REQ-SWP-005` — Zero Safety, Durability, or Protected-Boundary Regression
- All `72/72` pinned Z3 `4.13.3` formal obligations (`replication`, `actor_leases`, `admission`) pass unchanged.
- All `28/28` relation models (`341` rows), `conditional-key`, and `actor_authority_visual_fault.edn` (plus new Spec 0023 C4 architecture/fault-injection contract `strong_write_c4_review.edn`) pass with `verdict: :allow`.
- VOPR deterministic failure simulation (`hkvsim`) passes across all 6 `VoprBugMutation::BASE` fault-detection tests and `N=5, RF=3` joint-quorum reconfiguration without regressions.
- `0` diff across the 16 protected modules in `symbolics/models/architecture.edn`, `4` SHA-1-pinned `requirements.md` files, `Cargo.toml`/`Cargo.lock` (`330` packages, `0` `parking_lot`), `24`/`24` Prometheus metric series, `6` `VoprBugMutation::BASE` entries, and `14` top-level `benchmarks/results/*.json` files.

### `REQ-SWP-006` — Axiom-First Modeling, Independent Distinct-Model Review & Reproducible Evidence
- Before editing any Rust code (`src/` or `tests/`), author and machine-validate native Common Lisp -> static Canonical v1 `.edn` models (`strong_write_perf_{defer,deny,allow}.{lisp,edn}` and `strong_write_c4_review.{lisp,edn}`) using pinned Axiom `1a62ee6e` (Spec 0022).
- Obtain independent cross-family frontier-model approval (`gemini-4-carbon-high` `:carbon` reviewing `gemini-4-neon-high` `:neon`) before `T2`–`T5`, and an independent post-implementation read-only audit before opening the PR.
- Record every hill-climbing wave's benchmark JSONs under `benchmarks/results/spec-0023/` (preserving the `14` top-level JSON invariant) and document exact before/after metrics, C4 SVG review output, and honest provenance in `verification.md`.
