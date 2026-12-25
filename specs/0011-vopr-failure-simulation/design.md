# Spec 0011 — Deterministic Failure Simulation (VOPR-Style) Design

- Status: Verified
- Requirements: [`requirements.md`](requirements.md)

## 1. Architecture Overview

The simulator lives behind the `cluster-actor` feature as a pure, single-threaded discrete-event simulation engine (`src/cluster/actor/sim/`) driven by a dedicated CLI binary (`src/bin/hkvsim.rs`). It reuses HomeKV's real `data_model`, `consensus.rs`, `replication.rs`, and on-disk `ActorWalStore` (`persistence.rs`) framing code while replacing wall-clock time, OS threads, and sockets with deterministic virtual clocks and a packet-switched event queue.

```text
                        ┌──────────────────────────────────┐
                        │     hkvsim CLI (src/bin/)        │
                        │  --seed / --profile / --seeds    │
                        │  --verify-replay                 │
                        │  --verify-mutations              │
                        │  --emit-facts                    │
                        └───────────────┬──────────────────┘
                                        │
                                        ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                    SimRunner (src/cluster/actor/sim/)                   │
│  Deterministic PRNG (u64 seed) + BTreeMap/BTreeSet event loop (1 thread)│
│                                                                         │
│  ┌────────────────┐  ┌─────────────────────┐  ┌──────────────────────┐  │
│  │ VirtualClock   │  │ FaultNetwork        │  │ FaultStorage         │  │
│  │ - rate skew    │  │ - drop/delay/jitter │  │ - wraps real         │  │
│  │   [0.95, 1.05] │  │ - reorder/duplicate │  │   ActorWalStore      │  │
│  │ - base offset  │  │ - sym & asym one-   │  │ - 20B XXH3 framing   │  │
│  │ - HLC + quiet  │  │   way gray parts    │  │ - seg=256B, snap=4   │  │
│  │   guard ceil   │  │ - heal_between /    │  │ - transient IO err   │  │
│  │   (L + DELTA)  │  │   heal_core         │  │ - torn tail / bitrot │  │
│  └───────┬────────┘  └──────────┬──────────┘  └──────────┬───────────┘  │
│          └──────────────────────┼────────────────────────┘              │
│                                 ▼                                       │
│   SimReplica Nodes (RF=3 rf3-multi-az | RF=5 rf5-multi-region)          │
│   Epoch-fenced Primary + Bodega Roster Leases + DedupTable              │
│                                 │                                       │
│          ┌──────────────────────┴──────────────────────┐                │
│          ▼                                             ▼                │
│  White-Box Tick Invariants              WGL Linearizability Oracle      │
│  + 6 VoprBugMutation controls           [invoke_ns, complete_ns]        │
└─────────────────────────────────────────────────────────────────────────┘
```

## 2. Module Breakdown (`REQ-SIM-001`..`REQ-SIM-008`)

### 2.1 `T1-sim-core-prng-clock` (`REQ-SIM-001`, `REQ-SIM-002`)
- **Deterministic PRNG**: Explicit seedable 64-bit PRNG (SplitMix64 / Xoshiro256**) producing reproducible event delays, fault decisions, operation choices, and key/token streams. Seeds are non-negative `u64` values; canonical digests are non-empty `"xxh3:<hex>"` strings.
- **Determinism hygiene**: Zero `HashMap`, `HashSet`, `Instant::now()`, `SystemTime::now()`, or multi-threaded executors inside `src/cluster/actor/sim/`.
- **Virtual monotonic & HLC clock**:
  - Per-node `rate_ppm` sampled inside `950_000..=1_050_000` (`[0.95, 1.05]`).
  - Per-node non-zero `base_offset_ns` ensuring cross-node monotonic values are never accidentally equal.
  - Real-time causality and naming match `symbolics/formal/actor_leases.axl`:
    - `t_p_send` (`t-p-send-us`): primary lease send instant (`:before-wire-send`), ordered `t_p_send <= t_p_grant` and `t_p_send <= t_a_recv`.
    - `t_b_send` (`t-b-send-us`): backup request send instant, ordered `t_b_send <= t_p_grant` (intentionally unordered with respect to `t_p_send`, supporting `max(cur, new)` lease renewals per `shard_actor.rs:1931`).
    - `t_p_reply_send` (`t-p-reply-send-us`): primary sublease reply send instant, ordered `t_p_grant <= t_p_reply_send <= t_b_recv`.
    - Trace emits observed `roster_guard_ms`, `majority_guard_ms`, and `voter_rate_ppm` so dropped `DELTA` guards are directly falsified rather than substituted from config.
  - **Worst-case opposing skew math** (`L = 120ms`, `DELTA = 15ms`, `min_rate = 0.95`, `max_rate = 1.05`):
    - Backup sublease expiry (latest when backup clock is slowest `0.95x`, rounded **UP**): `100 / 0.95 = 105.264ms`.
    - Primary roster guard expiry for backup comparison (earliest when primary clock is fastest `1.05x`, rounded **DOWN**): `(100 + 15) / 1.05 = 109.523ms` (`105.264 < 109.523`).
    - Primary roster guard expiry for primary comparison (latest = `ceil`, same clock `r_p`) vs primary lease expiry (earliest = `floor`, same clock `r_p`): `(100 + 15) / 1.05 = 109.524ms <= 120 / 1.05 = 114.285ms`.
    - Primary lease expiry for majority-guard comparison (latest when primary clock is **slowest** `0.95x`, rounded **UP**): `120 / 0.95 = 126.316ms`.
    - Majority fence guard expiry (earliest when voter clock is **fastest** `1.05x`, rounded **DOWN**): `(120 + 15) / 1.05 = 128.571ms` (`126.316 < 128.571`).
    - Same-`node_id` reboot quiet guard (`ceil(L + DELTA) = 135ms` at fastest `1.05x`): `135 / 1.05 = 128.571ms >= 120 / 0.95 = 126.316ms`.

### 2.2 `T2-fault-network-storage` (`REQ-SIM-003`, `REQ-SIM-004`)
- **Discrete-event packet-switched network**:
  - Priority queue ordered by `(deliver_at_ns, sequence_id)` for total deterministic tie-breaking.
  - Link matrix keyed by `(from_node, to_node)` supporting symmetric partitions, **asymmetric one-way gray partitions** (`A -> B` allowed, `B -> A` dropped/stalled), packet `drop`, `delay`, `jitter`, `reorder`, `duplicate`, and `heal_between(a, b)`.
- **Storage fault injector over real `ActorWalStore`**:
  - Configures real temp-dir `ActorWalStore` instances with `segment_max_bytes = 256` and `snapshot_every_n_events = 4` so segments roll and snapshots compact aggressively during short simulations.
  - Uses the exact 20-byte header (`MAGIC (8B) | BODY_LEN (u32 LE) | XXH3_64 (u64 LE)`): `HKVAID01`, `HKVAWL01`, `HKVAMT01`, `HKVASN01`.
  - Covers all **9** fault classes from `persistence.rs:16-22`:
    - `:transient-io-error` -> `:rejected-no-mutation` (`lost_acked_writes == 0`, `corrupt_votes_cast == 0`).
    - `:active-wal-torn-tail` -> `:truncated-and-recovered` (`torn_truncated >= 1`, `lost_acked_writes == 0`, `corrupt_votes_cast == 0`).
    - `:wal-bitrot`, `:sealed-wal-truncation`, `:acked-prefix-truncated`, `:snapshot-ahead-of-wal`, `:corrupt-snapshot`, `:corrupt-meta`, `:corrupt-id` -> `:failed-closed-quarantined` (`corrupt_replicas <= (RF - 1) / 2`, `lost_acked_writes == 0`, `corrupt_votes_cast == 0`).

### 2.3 `T3-replica-protocol-and-oracle` (`REQ-SIM-007`, `REQ-SIM-008`)
- **Simulated replica state machine**: Models the full `ShardReplicaActor` protocol (`ShardFenceReq`, `FencePhase::Sealing`, `LinearizableSlotAccept`, `LinearizableSlotCommit`, `PrimaryReadAndLease`, `PrimaryLeaseRenew`, dirty-slot read holds, same-fence delayed-reply pruning, `out_of_order_committed` gating, and shard-wide `DedupTable` replay).
- **`shard_actor.rs` `send_now` / sublease-renewal fix (`REQ-SIM-008`)**:
  - In `src/cluster/actor/shard_actor.rs`, `PrimaryReadAndLease` and `LinearizableSlotCommitted` interact across `Effect::persist(...).then(...)` fsync boundaries (`slot.t_send + DEFAULT_LEASE_DURATION` vs post-fsync `Instant::now()`). Under `disk-fsync`, persistence latency can push `primary_lease_until - now` below `2 * DEFAULT_CLOCK_DRIFT_GUARD`, suppressing sublease grants (`zero-rtt-backup-reads == 0`).
  - **Safety invariant for the fix**: `send_now` (`t_p_send`) MUST be captured **at or before** dispatching the quorum RPC on the wire (`t_p_send <= t_a_recv`, `:before-wire-send`), **never** re-captured after persistence/fsync or reply receipt. To prevent `disk-fsync` starvation of 0-RTT backup reads, trigger proactive `PrimaryLeaseRenew` (capturing a fresh `send_now` prior to sending the renewal RPCs) when `rem <= 2 * DELTA` or during high fsync latency, keeping `max(cur, new)` safely monotonic.
- **Per-tick white-box invariants**: Executed after every discrete event dispatch.
- **WGL linearizability oracle**: Bounded-backtracking Wing-Gong-Lowe solver over completed/in-flight client invocations `[invoke_ns, complete_ns]` covering all 6 `(profile, topology)` cells for `Set`, `Set IfAbsent/IfVersion`, `Incr`, `Del`, `Get`, `GetInt`, `GetWithMeta`, and `IdempotencyToken` deduplication.

### 2.4 `T4-liveness-and-bug-mutations` (`REQ-SIM-005`, `REQ-SIM-006`, `REQ-SIM-007`)
- **Fault profiles**: `CityBreeze`, `RedDesert`, `Radioactive`, each parameterized across `rf3-multi-az` (`RF=3`) and `rf5-multi-region` (`RF=5`). Default campaign covers `>= 72` seeds and `>= 25_000` explored states.
- **Two-phase Safety Chaos -> Healing**:
  - After chaos ticks complete, `heal_core` selects `majority_quorum(RF)` non-corrupt replicas (`2` of `3`, `3` of `5`), clears links among core replicas while leaving non-core replicas partitioned/faulted/quarantined, triggers convergence checks (`core_divergent_replicas == 0`), executes at least one fresh write (`post_heal_writes >= 1`), and serves at least one fresh 0-RTT Bodega backup read (`post_heal_0rtt_reads >= 1`) within the **contract-pinned** budget `:max-heal-ms 1000` (`liveness_budget_ns = 1_000_000_000`).
- **Negative-control `VoprBugMutation` enum**: All 6 mutations (`SkipRebootQuietGuard`, `SkipDirtySlotReadHold`, `ZeroClockDriftMargin`, `IgnoreWalChecksumCorruption`, `DropIdempotencyDedupOnFailover`, `ClearDirtySlotsOnDelayedLeaseReply`) must be caught deterministically within `1..=32` seeds.

### 2.5 `T5-axiom-gate-and-cli` (`REQ-SIM-008`)
- **`hkvsim` CLI**: `src/bin/hkvsim.rs` (`required-features = ["cluster-actor"]`) implementing `--seed`, `--profile`, `--seeds`, `--verify-replay`, `--verify-mutations`, and `--emit-facts`.
- **Axiom integration**:
  - First sync `symbolics/run`'s `pin=` from `7ed8dcb6741b4d2d131e9a37cee5467e81fc21ae` to `b02cdeed6ab976862dba1df75456d29762a40030` (required for Spec 0012 `:is` arithmetic!).
  - Then add `symbolics/models/vopr_simulation.axl`, `symbolics/probes/vopr_simulation.rs`, and wire `vopr_simulation` into `symbolics/run gate`.
- **Visualizer**: Standalone interactive HTML artifact allowing inspection of timeline ticks, packet drops/reorders/asymmetric partitions, clock skew margins, WAL segments/torn tails, and mutation catches.

## 3. Axiom `.axl` Meta-Harness Invariants & Trust Boundaries

Pre-implementation models reside at `symbolics/axl/vopr_simulation_{defer,deny,allow}.axl`, sharing the byte-for-byte identical macro `(defmacro defvopr-simulation-harness [project-id cfg events] ...)`.

| Obligation ID | Kind | Domain / Property |
| --- | --- | --- |
| `ob-vopr-campaign` | `:simulation` | `suite: "homekv-vopr"`, `min-seeds: 72`, `min-states: 25000` |
| `fm-vopr-nemesis-0..11` | `:fault-matrix` | 6 faults × 2 topologies (`:rf3-multi-az`, `:rf5-multi-region`) × `duration: 1000` |
| `ob-seed-replay-deterministic` | `:trace-invariant` | `seed >= 0`, `"xxh3:"` non-empty string digests matching, `ticks1 == ticks2 > 0`, all 6 `(profile, topology)` cells, per-ID `:replay-record-ok` |
| `ob-per-tick-linearizable-and-dedup-safe` | `:trace-invariant` | status `= :linearizable`, `ops > 0`, `read_ver >= prior_committed_ver` (via `:is`), all 6 `(profile, topology)` cells, non-empty string token, `applied == 1`, `:deduplicated-exact-once`, per-ID `*-record-ok` |
| `ob-bodega-skew-and-guard-safe` | `:trace-invariant` | `t_send_capture == :before-wire-send`, `rem > 2*DELTA`, `0 < g <= rem - DELTA`, trace-observed `roster_guard_ms >= g + DELTA` & `majority_guard_ms >= L + DELTA`, `voter_rate_ppm` in `[950000, 1050000]`, exact real-time Bodega chain (`ceil`/`floor` conservative worst cases), `ceil(L + DELTA)` reboot guard, per-ID `*-record-ok` |
| `ob-storage-corruption-quarantined` | `:trace-invariant` | Minority cap `(RF-1)/2` via `:is`, exact allowlist across all **9** fault classes (incl. `:acked-prefix-truncated`, `:snapshot-ahead-of-wal`), `lost_acked_writes == 0`, `corrupt_votes_cast == 0`, `torn_truncated >= 1` for active torn tail, per-ID `:storage-record-ok` |
| `ob-core-quorum-liveness-converged` | `:trace-invariant` | `quorum = quot(RF, 2) + 1` via `:is`, `non_core == RF - core`, `0 <= heal_elapsed_ms <= ~max-heal-ms` (**pinned in `cfg`**), `divergent == 0`, post-heal write & 0-RTT read `>= 1`, per-ID `:heal-record-ok` |
| `ob-non-vacuous-faults-and-mutations` | `:trace-invariant` | Strictly positive fault counts in `RedDesert` & `Radioactive`, all 6 `VoprBugMutation`s `:caught-by-oracle` in `1..=32` seeds, per-ID `*-record-ok` |
| `ob-vopr-verification-complete` | `:horn-goal` | `[:vopr-verification-complete "spec-0011"]` requiring all 6 observation anchors, full cell/class/mutation coverage, and zero violations |

All rules enforce:
- **M1 positive per-ID record-ok allowlists** (every one of the 9 subject sets derives `[:X-record-ok ?id]` requiring valid types/ranges/allowlists; malformed string/keyword values can never slip past blocklists);
- **M2 positive completeness guards & pinned bounds** (empty domains fail closed, `:max-heal-ms` pinned in macro `cfg`);
- **M3 rule-derived trusted constants** (engine rejects spoofed derived rule heads with exit `4`);
- **M5 derived subject sets** from every evidence relation (no orphan fact bypasses `:forall`);
- **Spec 0012 grounded `:is` arithmetic** (all bounds and conservative `ceil`/`floor` real-time skew inequalities computed over `int64` microseconds/ppm).

## 4. Alternatives Considered

1. **Multi-threaded Tokio pause-time tests instead of a single-threaded simulator**: Rejected because Tokio scheduler interleavings and `HashMap` randomization prevent exact single-`u64`-seed bit-for-bit replay determinism.
2. **Purely mocked in-memory storage**: Rejected because mocking away `ActorWalStore`'s 20-byte XXH3 framing, segment rolling, and `fsync` boundaries misses real torn-tail truncation and corruption recovery bugs.
3. **Floating-point clock skew checks inside `.axl` rules**: Rejected in favor of exact `int64` scaled `ppm` and microsecond `:is` integer arithmetic with conservative `ceil`/`floor` rounding.
4. **Trace-supplied liveness budgets**: Rejected because an untrusted trace could inflate its own budget to mask liveness hangs; pinned `:max-heal-ms` in macro `cfg` prevents self-weakening.
