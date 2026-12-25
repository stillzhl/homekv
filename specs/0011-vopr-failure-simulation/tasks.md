# Spec 0011 — Tasks

- Status: Verified (dual-mode `cluster-actor` + `cluster-raft`; all 5 DAG tasks implemented and verified)
- Requirements: [`requirements.md`](requirements.md)
- Design: [`design.md`](design.md)

The baseline `cluster-actor` simulator landed in commit `4ecfc96`. Upgrading Spec 0011 to dual-mode (`cluster-actor` + `cluster-raft`) followed the exact 5-step dual-mode DAG declared in `defvopr-simulation-harness`:

## Pre-Implementation Gate (Wave 1 Docs & `.axl` -> Wave 2 Review)

- [x] Author baseline `cluster-actor` Spec 0011 docs and `.axl` contracts (approved by Claude Opus 5.5 in `#62`, implemented in `4ecfc96`).
- [x] Update Spec 0011 normative docs (`requirements.md`, `design.md`, `tasks.md`, `verification.md`) to dual-mode `REQ-SIM-009` in `Status: Review`.
- [x] Update and machine-validate `symbolics/axl/vopr_simulation_{defer,deny,allow}.axl` with byte-for-byte identical `defvopr-simulation-harness` macro (`r3`, SHA-256 `ca615eeb0bfedcd5a8dcde42ea38d9202c6158874eef44edafaf5e31beb3a4e3`), incorporating Opus `#62` notes `N6` & `N8`, 7 observation anchors, 7 invariants, 24 nemesis cells, 17 storage pairs, and 12 dual-mode mutations.
- [x] **Review Gate**: Dual-mode `.axl` Round 2 review approved (`#86`, 25/25 adversarial probes passed; performed by `gemini-flash-worker-agy` after `claude-opus-5-5-high` hit third-party quota exhaustion, per user standing instruction to use another model if Claude is throttling).

## Dual-Mode Implementation DAG (`T1` -> `T2` -> `T3` -> `T4` -> `T5`)

### 1. `T1-shared-sim-core` (`depends-on: []`)
- **Requirements**: `REQ-SIM-001`, `REQ-SIM-002`, `REQ-SIM-003`, `REQ-SIM-009`
- **Scope**: `src/cluster/sim/`, `src/cluster/mod.rs`, `src/cluster/actor/sim/`, `Cargo.toml`
- **Obligations**: `ob-seed-replay-deterministic`, `ob-bodega-skew-and-guard-safe`
- **Deliverables**:
  - Extract shared cluster-neutral simulation core into `src/cluster/sim/` under `#[cfg(any(feature = "cluster-actor", feature = "cluster-raft"))]`, re-exported at `crate::cluster::actor::sim` when `cluster-actor` is enabled.
  - Expose `SimPrng`, `SimClockCluster` (`±5%` `[950_000, 1_050_000]` ppm), `SimNetwork`, `VoprOracle` (pure `ShardData` + `DedupTable` WGL real-time linearizability & exact-once `IdempotencyToken` verifier, cluster-neutral `SimTermBallot` / `SimLogSlot`), `VoprBackendMode::{Actor, Raft}`, `VoprProfile::{CityBreeze, RedDesert, Radioactive}`, and `VoprTopology::{Rf3MultiAz, Rf5MultiRegion}`.
  - Emit one lease record per fence voter (or earliest guard expiry across the quorum) per Opus `#62` note `N7`.
  - Keep zero `HashMap`, `HashSet`, `Instant::now()`, `SystemTime::now()`, or multi-thread scheduling.
- **Done when**: Feature-isolated builds (`--features cluster-actor`, `--features cluster-raft`, and both) compile cleanly, existing `cluster-actor` sim tests stay green via re-exports, and clock-skew tests verify `1e11` µs timestamps (`N6`) and `N8` macro bounds.

### 2. `T2-raft-storage-fault-injector` (`depends-on: [T1-shared-sim-core]`)
- **Requirements**: `REQ-SIM-004`, `REQ-SIM-009`
- **Scope**: `src/cluster/sim/`
- **Obligations**: `ob-storage-corruption-quarantined`
- **Deliverables**:
  - Real on-disk storage fault injector over `HomeKvRaftLogStore` (`HKVWAL01`/`HKVMTA01` segmented WAL + atomic `meta`) and `HomeKvStateMachine` snapshot files (`HKVSNAP1`) under `segment_max_bytes = 512`, `max_linger = 0ms`, `SNAPSHOT_PURGE_LAG_ENTRIES = 3` (while `ActorWalStore` uses `segment_max_bytes = 256`, `snapshot_every_n_events = 4`).
  - Cover all **8** Raft storage fault classes (`:active-wal-torn-tail`, `:transient-io-error`, `:wal-bitrot`, `:sealed-wal-truncation`, `:acked-prefix-truncated`, `:snapshot-ahead-of-wal`, `:corrupt-snapshot`, `:corrupt-meta` — no `:corrupt-id` on Raft) with minority quarantine (`corrupt_votes_cast == 0`, `lost_acked_writes == 0`, `corrupt_replicas <= (RF - 1) / 2`).
  - Leave all 16 `architecture.edn`/`structure.edn`/`admission.axl` protected modules **100% untouched**.
- **Done when**: Storage fault tests exercise all 8 Raft fault classes against real on-disk Raft WAL/meta/snapshot files alongside the 9 existing `ActorWalStore` classes (`17` total).

### 3. `T3-raft-consensus-and-read-index` (`depends-on: [T2-raft-storage-fault-injector]`)
- **Requirements**: `REQ-SIM-002`, `REQ-SIM-007`, `REQ-SIM-009`
- **Scope**: `src/cluster/sim/`
- **Obligations**: `ob-raft-quorum-and-read-index-safe`, `ob-per-tick-linearizable-and-dedup-safe`
- **Deliverables**:
  - Deterministic `cluster-raft` protocol driver over real `HomeKvStateMachine` (`HKVSNAP1` + `ShardData` + `PlacementCatalog` `Bootstrap`/`SetDesiredLeader` epoch CAS) and real `HomeKvRaftLogStore`.
  - Implement Raft `RequestVote` (`log-at-least` + durable `save_vote`), `AppendEntries` (conflict `truncate`, `blocking_append`, Raft §5.4.2 current-term `EntryPayload::Blank` barrier commit rule, `save_committed`, `apply`), linearizable `ReadIndex` majority-heartbeat reads (`t_min_hb_send_us >= t_read_invoke_us` and `applied_idx >= read_barrier_idx`), periodic `build_snapshot` + `purge_through_snapshot` + lagging-follower `InstallSnapshot` monotonic catch-up, and `±5%` clock-skew election/heartbeat timers.
  - Wire Raft histories and failover `IdempotencyToken` dedup checks into the shared `VoprOracle`.
- **Done when**: All 12 `(backend, profile, topology)` cells pass WGL linearizability and failover dedup checks, all 4 Raft consensus sub-domains emit verified records, and all 16 protected modules remain unchanged (`git diff` empty across protected files).

### 4. `T4-dual-mode-mutations-and-cli` (`depends-on: [T3-raft-consensus-and-read-index]`)
- **Requirements**: `REQ-SIM-005`, `REQ-SIM-006`, `REQ-SIM-007`, `REQ-SIM-008`, `REQ-SIM-009`
- **Scope**: `src/cluster/sim/`, `src/bin/hkvsim.rs`, `Cargo.toml`, `tests/`
- **Obligations**: `ob-core-quorum-liveness-converged`, `ob-non-vacuous-faults-and-mutations`, `ob-vopr-actor-campaign`, `ob-vopr-raft-campaign`
- **Deliverables**:
  - Implement all **6** Raft negative bug mutations (inspired by `replication.axl`/`admission.axl`):
    1. `:raft-skip-up-to-date-vote-check` (matches `replication.axl:575` `bad-election`)
    2. `:raft-commit-prior-term-without-current-entry` (Raft §5.4.2 Figure 8; distinct from `replication.axl:579` `bad-commit`, which drops majority)
    3. `:raft-stale-leader-read-without-quorum` (drops heartbeat quorum; distinct from `replication.axl:584` `bad-read`, which drops `applied >= barrier`)
    4. `:raft-ack-before-wal-persist` (acks before durable WAL; distinct from `replication.axl:588` `bad-ack`, which drops `applied` before write reply)
    5. `:raft-ignore-wal-or-snapshot-corruption` (matches `replication.axl:592` `bad-restart`)
    6. `:raft-drop-idempotency-dedup-on-failover`
  - Two-phase Safety Chaos -> `heal_core` liveness convergence across all 12 `(backend, profile, rf)` cells within contract-pinned `:max-heal-ms 1000`.
  - Dual-mode campaigns (`>= 72` seeds & `>= 12_500` states per backend) with non-vacuous fault counters in `RedDesert` and `Radioactive` for both backends.
  - Extend `src/bin/hkvsim.rs` with `--backend {actor,raft,all,both}` (where `both` is an alias for `all`; supporting `--seed`, `--profile`, `--seeds`, `--verify-replay`, `--verify-mutations`, `--emit-facts`).
- **Done when**: All 12 `(backend, mutation)` pairs are deterministically caught within `1..=32` seeds, all 12 liveness cells converge within `1000ms`, and `hkvsim --backend both --verify-replay --verify-mutations` exits `0`.

### 5. `T5-dual-mode-axiom-gate-and-ui` (`depends-on: [T4-dual-mode-mutations-and-cli]`)
- **Requirements**: `REQ-SIM-008`, `REQ-SIM-009`
- **Scope**: `symbolics/`, `specs/0011-vopr-failure-simulation/`
- **Obligations**: `ob-vopr-verification-complete`, `fm-vopr-nemesis-0..23`
- **Deliverables**:
  - Update `symbolics/models/vopr_simulation.axl`, `symbolics/probes/vopr_simulation.rs`, and `symbolics/run gate` for dual-mode verification (`cluster-actor` + `cluster-raft`).
  - Discharge `vopr_simulation_allow.axl` with real dual-mode `hkvsim --emit-facts` slices (bounded under Axiom's `max-nodes=20000` single-event limit).
  - Verify `symbolics/run gate` exits `0` (confirming all 16 protected modules pass `architecture.edn`/`structure.edn`/`admission.axl` untouched).
  - Update the standalone interactive HTML visualizer artifact to inspect both Actor leases and Raft election/commit/ReadIndex/snapshot traces.
- **Done when**: `axiom agent-gate` returns `"verdict": "allow"` (`"decision": "approve"` under `--protocol claude-stop-hook`, exit `0`), `symbolics/run gate` exits `0`, and spec status advances to `Verified`.
