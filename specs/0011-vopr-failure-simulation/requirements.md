# Spec 0011 — Deterministic Failure Simulation (VOPR-Style) Requirements

- Status: Verified (implemented in `src/cluster/actor/sim/`, `src/bin/hkvsim.rs`, and `symbolics/models/vopr_simulation.axl`; verified by `vopr_simulation`, `actor_cluster`, and Axiom gate)
- Parent: [`specs/0001-homekv-v1/requirements.md`](../0001-homekv-v1/requirements.md), [`specs/0010-modular-cluster-and-tellus-actor-mode/requirements.md`](../0010-modular-cluster-and-tellus-actor-mode/requirements.md)
- Related ADRs: [`docs/adr/0005-tellus-actor-cluster-model.md`](../../docs/adr/0005-tellus-actor-cluster-model.md)
- Inspired by: TigerBeetle VOPR (`sim.tigerbeetle.com`), FoundationDB deterministic simulation testing, and OSDI'26 *Bodega* monotonic Roster Leases

## 1. Purpose

Spec 0010 introduced the `cluster-actor` backend with per-shard epoch-fenced single-writer primary actors, Bodega monotonic Roster Leases for 0-RTT local linearizable reads, 1-RTT linearizable writes, and `ActorWalStore` segmented WAL/snapshot persistence. Real-time integration tests alone cannot deterministically explore adversarial combinations of asymmetric gray partitions, packet reordering/duplication, monotonic clock skew, torn active-segment WAL tails, minority storage bitrot, and same-`node_id` reboot races.

Spec 0011 specifies **HomeKV's deterministic, single-threaded, seed-driven failure simulator (`hkvsim`)** modeled on TigerBeetle's VOPR architecture, together with its pre-implementation Axiom `.axl` meta-harness contracts, real-time linearizability oracle, negative-control bug mutations, and `symbolics/run gate` integration.

## 2. Functional & Correctness Requirements (`REQ-SIM-*`)

- **REQ-SIM-001 (Single-seed bit-for-bit replay determinism)** — Every simulation run is parameterized by a single non-negative `u64` seed (plus profile and topology). Re-running the same `(seed, profile, topology)` configuration must produce byte-for-byte identical canonical state/trace digests (`digest_run1 == digest_run2`, formatted as non-empty `"xxh3:<hex>"` strings) and identical simulated tick counts (`ticks_run1 == ticks_run2`, with `ticks > 0`). Inside the simulator module, all iteration, scheduling, and timing must be strictly deterministic: zero `HashMap`, zero `HashSet`, zero `Instant::now()`, zero `SystemTime::now()`, and zero multi-thread nondeterministic scheduling. All maps/sets use deterministic ordered collections (`BTreeMap`/`BTreeSet`) or index-keyed arrays driven exclusively by the seeded PRNG.

- **REQ-SIM-002 (Virtual monotonic & HLC clocks with bounded rate skew)** — Each simulated node maintains a virtual monotonic clock with a per-node fixed rate skew drawn within `[0.95, 1.05]` (`950_000..=1_050_000` ppm relative to simulated real time) plus a distinct base monotonic offset, paired with an HLC logical clock. Consistent with `src/cluster/actor/consensus.rs` and `symbolics/formal/actor_leases.axl`, the Bodega lease safety chain must hold in simulated real time across all granted leases:
  - `t_b_send <= t_p_grant` and `t_p_send <= t_p_grant <= t_p_reply_send <= t_b_recv` and `t_p_send <= t_a_recv` (no spurious ordering between `t_b_send` and `t_p_send`, supporting `max(cur, new)` lease renewals),
  - `t_send_capture == :before-wire-send` (`t_p_send` is captured at or before the wire send and never re-captured after persistence/fsync),
  - `rem_local > 2 * DELTA`, `0 < g <= rem_local - DELTA`, trace-observed `roster_guard_ms >= g + DELTA`, and trace-observed `majority_guard_ms >= L + DELTA`,
  - `T_backup_lease < T_primary_roster_guard <= T_primary_lease < T_majority_fence_guard`
  using `DEFAULT_LEASE_DURATION` (`L = 120ms`) and `DEFAULT_CLOCK_DRIFT_GUARD` (`DELTA = 15ms`) with single-instant capture (`:single-instant`). On same-`node_id` crash/reboot, the node must wait the full quiet guard `ceil(L + DELTA)` (`135ms` monotonic, `:ceil-ms` rounding) before serving or fencing as primary.

- **REQ-SIM-003 (Discrete-event packet-switched network fault injector)** — The simulator routes all inter-node cluster RPCs through a deterministic discrete-event packet-switched network queue supporting:
  - packet `drop`,
  - deterministic `delay` and PRNG-bounded `jitter`,
  - out-of-order `reorder`,
  - packet `duplicate`,
  - symmetric network partitions,
  - **asymmetric one-way gray partitions** (packets flow `A -> B` while `B -> A` is dropped or delayed), and
  - targeted link healing (`heal_between`).

- **REQ-SIM-004 (Storage fault injector over real `ActorWalStore`)** — Storage faults wrap the real on-disk `ActorWalStore` with its 20-byte XXH3-64 frame header (`MAGIC (8B) | BODY_LEN (u32 LE) | XXH3_64 (u64 LE)`), configured under high-churn test settings (`segment_max_bytes = 256`, `snapshot_every_n_events = 4`). Nine fault classes across three recovery outcomes must be supported and verified (matching `src/cluster/actor/persistence.rs`):
  1. **Transient I/O errors** (`:transient-io-error` / `AppendError`): rejected with zero durable state mutation and zero outbound promise/acknowledgement (`lost_acked_writes == 0`, outcome `:rejected-no-mutation`).
  2. **Crash with newest active-segment torn WAL tail** (`:active-wal-torn-tail`): partial/truncated frame header or body at EOF of the newest active `wal_<seg:016x>.log` segment is truncated back to the last valid batch boundary and fsynced (`torn_tails_truncated >= 1`, `lost_acked_writes == 0`, outcome `:truncated-and-recovered`).
  3. **Permanent corruption (fail-closed minority quarantine)**: `:wal-bitrot`, `:sealed-wal-truncation`, `:acked-prefix-truncated`, `:snapshot-ahead-of-wal`, `:corrupt-snapshot`, `:corrupt-meta`, and `:corrupt-id`. Campaigns inject permanent corruption on at most `(RF - 1) / 2` minority replicas per run (`<= 1` for `RF=3`, `<= 2` for `RF=5`). Affected replicas must fail closed, be quarantined, and cast zero votes (`corrupt_votes_cast == 0`, `lost_acked_writes == 0`, outcome `:failed-closed-quarantined`).

- **REQ-SIM-005 (TigerBeetle-inspired fault profiles & topologies)** — The simulator ships three named fault profiles inspired by `sim.tigerbeetle.com`:
  - `CityBreeze` — light baseline latency, rare drops, occasional reboot;
  - `RedDesert` — aggressive jitter/reordering/duplication, symmetric and asymmetric one-way gray partitions, frequent crashes with active WAL torn tails, minority corruption, and full `±5%` monotonic clock skew;
  - `Radioactive` — maximal adversarial chaos combining sustained asymmetric gray partitions, packet duplication storms, repeated same-`node_id` crash/reboot loops, torn tails across rolling 256-byte WAL segments, minority permanent corruption across all artifact types, and adversarial opposing clock skews (`0.95x` vs `1.05x`).
  Every profile executes across both `RF=3` (`rf3-multi-az`) and `RF=5` (`rf5-multi-region`) topologies for replay determinism, linearizability histories, and liveness healing. In `RedDesert` and `Radioactive`, fault-injection counters (drops, asymmetric partitions, torn tails, storage corruptions, reboots) must be strictly positive (non-vacuity).

- **REQ-SIM-006 (Two-phase Safety Chaos -> Majority Core-Quorum Liveness Healing)** — Every campaign seed runs two sequential phases:
  1. **Phase 1 — Safety Chaos**: full profile fault injection verifying zero invariant violations throughout chaos.
  2. **Phase 2 — Core-Quorum Liveness Healing**: call `heal_core` on a `majority_quorum(RF)` subset of non-corrupt replicas (`2` of `3` for `RF=3`, `3` of `5` for `RF=5`) while leaving non-core replicas faulted/partitioned/quarantined. Within the **contract-pinned** uniform budget `liveness_budget_ms = 1000` (`liveness_budget_ns = 1_000_000_000`), configured in the harness `:max-heal-ms` (never trace-supplied), the healthy core must converge to identical committed state digests (`core_divergent_replicas == 0`), commit at least one fresh linearizable write (`post_heal_writes >= 1`), and serve at least one fresh 0-RTT Bodega backup read (`post_heal_0rtt_reads >= 1`).

- **REQ-SIM-007 (Per-tick invariants, WGL linearizability oracle, and 6 bug-mutation negative controls)** —
  - At every simulated tick, white-box invariants check single-writer fence monotonicity, Bodega lease safety ordering, durable-before-promise ordering, dirty-slot read holds, minority corruption quarantine, and exact idempotency dedup.
  - A Wing-Gong-Lowe (WGL) real-time linearizability oracle validates client operation histories across all 6 `(profile, topology)` cells over `[invoke_ns, complete_ns]` covering `Set`, `Set IfAbsent/IfVersion`, `Incr`, `Del`, `Get`, `GetInt`, `GetWithMeta`, and `IdempotencyToken` deduplication across primary failover (`applied_executions == 1`, `read_ver >= prior_committed_ver`, verdict `:linearizable`).
  - Six built-in `VoprBugMutation` negative controls must each be deterministically **caught by the oracle** within `max_mutation_seeds` (`1..=32` seeds) when enabled:
    1. `SkipRebootQuietGuard` (`:skip-reboot-quiet-guard`)
    2. `SkipDirtySlotReadHold` (`:skip-dirty-slot-read-hold`)
    3. `ZeroClockDriftMargin` (`:zero-clock-drift-margin`)
    4. `IgnoreWalChecksumCorruption` (`:ignore-wal-checksum-corruption`)
    5. `DropIdempotencyDedupOnFailover` (`:drop-idempotency-dedup-on-failover`)
    6. `ClearDirtySlotsOnDelayedLeaseReply` (`:clear-dirty-slots-on-delayed-lease-reply`)

- **REQ-SIM-008 (`hkvsim` CLI, Axiom gate integration, `shard_actor.rs` timing fix, and interactive visualizer)** —
  - Provide the `hkvsim` binary supporting `--seed`, `--profile`, `--seeds`, `--verify-replay`, `--verify-mutations`, and `--emit-facts`.
  - Integrate `symbolics/models/vopr_simulation.axl`, `symbolics/probes/vopr_simulation.rs`, and `symbolics/run gate` verification.
  - Sync the pinned Axiom engine commit in `symbolics/run` from `7ed8dcb6741b4d2d131e9a37cee5467e81fc21ae` to `b02cdeed6ab976862dba1df75456d29762a40030` (Spec 0012 grounded `:is` arithmetic and SMT hardening) **before** wiring `vopr_simulation.axl` into the gate.
  - Fix the `shard_actor.rs` `send_now` / sublease-renewal timing race surfaced under `disk-fsync` `zero-rtt-backup-reads`, enforcing `t_send` captured **at or before** the wire send (never re-captured after persistence/fsync) so `t_p_send <= t_a_recv` holds unconditionally while renewing leases proactively before `rem <= 2 * DELTA`. Add a dedicated regression seed in `hkvsim` alongside `symbolics/probes/actor_cluster.rs` (`disk-fsync`).
  - Produce a standalone interactive HTML visualizer artifact for inspecting simulated seeds, timelines, partitions, WAL faults, and lease windows.

## 3. Consistency, Failure, and Determinism Semantics

- **Linearizability**: Under `WriteConsistency::Linearizable` and `ReadConsistency::Linearizable`, all completed operations admit a sequential linearization consistent with real-time `[invoke_ns, complete_ns]` order; in-flight ambiguous operations may either take effect once or not at all.
- **Fail-closed storage**: Any permanent checksum/magic/length/truncation/snapshot-head/identity defect fails closed without promoting corrupt state or casting a vote.
- **Non-vacuity & type soundness**: A run with `0` ticks, `0` operations, malformed non-integer/non-string fields, or `0` injected faults (under `RedDesert`/`Radioactive`) fails closed as `:deny` or `:invalid`, never `:allow`.
- **Strict Axiom-first governance**: Pre-implementation `.axl` contracts (`symbolics/axl/vopr_simulation_{defer,deny,allow}.axl`) must be validated and pass Claude Opus 5.5 review before any Rust/Lisp implementation edits begin.

## 4. Non-Goals

- Replacing multi-process QUIC E2E tests (`tests/actor_cluster.rs`) or Z3/Axiom unbounded symbolic proofs (`symbolics/formal/actor_leases.axl`).
- Simulating kernel page-cache corruption patterns beyond framed `ActorWalStore` artifact tampering and transient `AppendError` faults.
- Covering the legacy `cluster-raft` (OpenRaft) backend in `hkvsim` v1 (scoped strictly to `cluster-actor` and shared `data_model`/`ActorWalStore`).
- Claiming universal formal proof from finite simulation seeds (simulation verifies declared invariants over explored traces and seeds).

## 5. Resolved Design Questions

1. **Liveness budget scaling (formerly Open Q1)**: Resolved — use a single uniform **contract-pinned** budget `:max-heal-ms 1000` (`liveness_budget_ns = 1_000_000_000`) across all 6 `(profile, RF)` cells so traces can never self-inflate their budget.
2. **`hkvsim --emit-facts` format (open for T5)**: Emit JSONL trace tuples directly consumable by `axiom ingest --kind jsonl-facts` (with optional Canonical v1 EDN output) under `--emit-facts`.
3. **`send_now` regression seed (formerly Open Q3)**: Resolved — include a dedicated `disk-fsync` sublease-renewal regression seed in `hkvsim` in addition to `symbolics/probes/actor_cluster.rs`.
