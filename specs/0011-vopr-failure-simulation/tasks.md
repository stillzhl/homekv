# Spec 0011 — Tasks

- Status: Verified
- Requirements: [`requirements.md`](requirements.md)
- Design: [`design.md`](design.md)

Implementation is strictly gated on Claude Opus 5.5 approval of the pre-implementation Axiom `.axl` meta-harness contracts (`symbolics/axl/vopr_simulation_{defer,deny,allow}.axl`). Tasks follow the exact 5-step DAG declared in `defvopr-simulation-harness`:

## Pre-Implementation Gate (Wave 1A + 1B + Wave 2 Re-Review)

- [x] Author Spec 0011 normative docs (`requirements.md`, `design.md`, `tasks.md`, `verification.md`) in `Status: Review`.
- [x] Author and machine-validate `symbolics/axl/vopr_simulation_{defer,deny,allow}.axl` with byte-for-byte identical `defvopr-simulation-harness` macro.
- [x] Address all Claude Opus 5.5 review findings (`#58`: M1, M2, M6, S1–S4, N1–N4).
- [x] **Review Gate**: Claude Opus 5.5 re-review & approval of Spec 0011 and `vopr_simulation_{defer,deny,allow}.axl` before writing any Rust or Lisp implementation code.

## Implementation DAG (`T1` -> `T2` -> `T3` -> `T4` -> `T5`)

### 1. `T1-sim-core-prng-clock` (`depends-on: []`)
- **Requirements**: `REQ-SIM-001`, `REQ-SIM-002`
- **Scope**: `src/cluster/actor/sim/`, `Cargo.toml`
- **Obligations**: `ob-seed-replay-deterministic`, `ob-bodega-skew-and-guard-safe`
- **Deliverables**:
  - Single-threaded deterministic simulation event loop keyed by `(tick_ns, seq_id)` with zero `HashMap`, `HashSet`, `Instant::now()`, `SystemTime::now()`, or multi-thread scheduling.
  - Seedable 64-bit PRNG (`u64 >= 0`) and canonical `"xxh3:<hex>"` state/trace digest computation.
  - Virtual monotonic clock with per-node `rate_ppm` in `[950_000, 1_050_000]` + base offset, HLC clock, trace-observed `roster_guard_ms`, `majority_guard_ms`, and `voter_rate_ppm`, `t_send_capture == :before-wire-send`, `rem > 2 * DELTA`, and same-`node_id` `ceil(L + DELTA)` quiet guard tracking.
- **Done when**: Replay unit tests confirm `digest_run1 == digest_run2` and `ticks_run1 == ticks_run2 > 0`, and clock-skew tests verify exact conservative `ceil`/`floor` worst-case `0.95x`/`1.05x` ordering (including `t_b_send < t_p_send <= t_p_grant`).

### 2. `T2-fault-network-storage` (`depends-on: [T1-sim-core-prng-clock]`)
- **Requirements**: `REQ-SIM-003`, `REQ-SIM-004`
- **Scope**: `src/cluster/actor/sim/`, `src/cluster/actor/persistence.rs`
- **Obligations**: `ob-storage-corruption-quarantined`
- **Deliverables**:
  - Discrete-event packet-switched network fault injector supporting `drop`, `delay`, `jitter`, `reorder`, `duplicate`, symmetric partitions, asymmetric one-way gray partitions, and `heal_between`.
  - Storage fault injector wrapping real on-disk `ActorWalStore` (`segment_max_bytes = 256`, `snapshot_every_n_events = 4`) supporting all 9 fault classes: transient `AppendError`, newest active-segment torn WAL tail truncation, and minority fail-closed permanent corruption (`wal_*.log` bitrot, sealed-segment truncation, acked-prefix truncation, snapshot-ahead-of-WAL, corrupt `snapshot.dat`/`meta.bin`/`id.bin`) with quarantine (`corrupt_votes_cast == 0`, `lost_acked_writes == 0`).
- **Done when**: Network fault tests prove asymmetric gray partition isolation + healing, and storage fault tests exercise all 9 fault classes against real `ActorWalStore` files.

### 3. `T3-replica-protocol-and-oracle` (`depends-on: [T2-fault-network-storage]`)
- **Requirements**: `REQ-SIM-007`, `REQ-SIM-008`
- **Scope**: `src/cluster/actor/sim/`, `src/cluster/actor/shard_actor.rs`, `src/cluster/actor/consensus.rs`
- **Obligations**: `ob-per-tick-linearizable-and-dedup-safe`
- **Deliverables**:
  - Simulated replica actor protocol state machine (fencing, sealing, slot accept/commit, Bodega subleases, dirty-slot holds, delayed-reply pruning, `DedupTable` replay).
  - Per-tick white-box invariant checker.
  - WGL real-time linearizability oracle over `[invoke_ns, complete_ns]` covering all 6 `(profile, topology)` cells for `Set`, `Set IfAbsent/IfVersion`, `Incr`, `Del`, `Get`, `GetInt`, `GetWithMeta`, and `IdempotencyToken` dedup across failover.
  - Fix the `shard_actor.rs` `send_now` / sublease-renewal timing race under `disk-fsync` `zero-rtt-backup-reads`, ensuring `t_send` is always captured at or before wire send (`:before-wire-send`, preserving `t_p_send <= t_a_recv`) and renewals trigger proactively before `rem <= 2 * DELTA`.
- **Done when**: Linearizability oracle validates all 6 `(profile, topology)` cells, rejects synthetic stale reads/dup executions, and `disk-fsync` `zero-rtt-backup-reads` passes reliably (including a dedicated `hkvsim` regression seed).

### 4. `T4-liveness-and-bug-mutations` (`depends-on: [T3-replica-protocol-and-oracle]`)
- **Requirements**: `REQ-SIM-005`, `REQ-SIM-006`, `REQ-SIM-007`
- **Scope**: `src/cluster/actor/sim/`, `tests/`
- **Obligations**: `ob-core-quorum-liveness-converged`, `ob-non-vacuous-faults-and-mutations`, `ob-vopr-campaign`
- **Deliverables**:
  - Fault profiles `CityBreeze`, `RedDesert`, and `Radioactive` across `rf3-multi-az` (`RF=3`) and `rf5-multi-region` (`RF=5`).
  - Two-phase Safety Chaos -> `heal_core` majority core-quorum liveness healing (`core_divergent_replicas == 0`, `post_heal_writes >= 1`, `post_heal_0rtt_reads >= 1` within contract-pinned `:max-heal-ms 1000` / `liveness_budget_ns = 1_000_000_000`).
  - All 6 `VoprBugMutation` negative controls (`SkipRebootQuietGuard`, `SkipDirtySlotReadHold`, `ZeroClockDriftMargin`, `IgnoreWalChecksumCorruption`, `DropIdempotencyDedupOnFailover`, `ClearDirtySlotsOnDelayedLeaseReply`).
  - Multi-seed campaign (`>= 72` seeds, `>= 25_000` explored states) and integration tests under `tests/`.
- **Done when**: All 6 `(profile, topology)` cells pass with non-vacuous fault counts in `RedDesert`/`Radioactive` and all 6 mutations are deterministically caught within `<= 32` seeds.

### 5. `T5-axiom-gate-and-cli` (`depends-on: [T4-liveness-and-bug-mutations]`)
- **Requirements**: `REQ-SIM-008`
- **Scope**: `src/bin/hkvsim.rs`, `Cargo.toml`, `symbolics/`, `specs/0011-vopr-failure-simulation/`
- **Obligations**: `ob-vopr-verification-complete`, `fm-vopr-nemesis-0..11`
- **Deliverables**:
  - `hkvsim` CLI (`--seed`, `--profile`, `--seeds`, `--verify-replay`, `--verify-mutations`, `--emit-facts`) including a regression seed for the `disk-fsync` `send_now` / sublease-renewal fix.
  - **First** update `symbolics/run`'s Axiom `pin=` from `7ed8dcb6741b4d2d131e9a37cee5467e81fc21ae` to `b02cdeed6ab976862dba1df75456d29762a40030`, **then** wire `symbolics/models/vopr_simulation.axl` and `symbolics/probes/vopr_simulation.rs` into `symbolics/run gate`.
  - Real `hkvsim` trace ingestion discharging `vopr_simulation_allow.axl` and passing `symbolics/run gate`.
  - Standalone interactive HTML visualizer artifact for inspecting seeds, faults, leases, and WAL events.
- **Done when**: `axiom agent-gate` returns `"verdict": "allow"` (`"decision": "approve"` under `--protocol claude-stop-hook`, exit `0`), `symbolics/run gate` exits `0`, and spec status advances to `Verified`.
