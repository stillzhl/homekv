# Spec 0011 — Deterministic Failure Simulation (VOPR-Style) Design

- Status: Verified (dual-mode `cluster-actor` + `cluster-raft`; Round 2 `.axl` review approved by `gemini-flash-worker-agy` after `claude-opus-5-5-high` hit quota exhaustion, per user standing instruction)
- Requirements: [`requirements.md`](requirements.md)

## 1. Architecture Overview

The simulator is organized around a **shared, cluster-neutral discrete-event simulation core** in `src/cluster/sim/` (`#[cfg(any(feature = "cluster-actor", feature = "cluster-raft"))]`, re-exported at `crate::cluster::actor::sim` when `cluster-actor` is enabled) driven by a dual-mode CLI binary (`src/bin/hkvsim.rs`). Both backends share `SimPrng`, `SimClockCluster`, `SimNetwork`, and `VoprOracle`, while plugging in their real replication protocols and real on-disk persistence engines without modifying any of the 16 modules protected by `architecture.edn`, `structure.edn`, and `admission.axl`.

```text
                       ┌────────────────────────────────────────┐
                       │         hkvsim CLI (src/bin/)          │
                       │  --backend {actor,raft,all,both}       │
                       │  --seed / --profile / --seeds          │
                       │  --verify-replay / --verify-mutations  │
                       │  --emit-facts                          │
                       └──────────────────┬─────────────────────┘
                                          │
                                          ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│                 Shared Sim Core (src/cluster/sim/)                           │
│  VoprBackendMode::{Actor, Raft} | VoprProfile | VoprTopology (RF=3 | RF=5)   │
│  SimPrng (u64 seed) + BTreeMap/BTreeSet event loop (1 thread)                │
│                                                                              │
│  ┌────────────────┐  ┌─────────────────────┐  ┌───────────────────────────┐  │
│  │ SimClockCluster│  │     SimNetwork      │  │        VoprOracle         │  │
│  │ - ±5% ppm skew │  │ - drop/delay/jitter │  │ - pure ShardData + Dedup  │  │
│  │ - base offset  │  │ - reorder/duplicate │  │ - WGL [invoke, complete]  │  │
│  │ - HLC + quiet  │  │ - sym & asym one-   │  │ - SimTermBallot/SimLogSlot│  │
│  │   guard ceil   │  │   way gray parts    │  │ - per-tick invariants     │  │
│  └───────┬────────┘  └──────────┬──────────┘  └─────────────┬─────────────┘  │
└──────────┼──────────────────────┼───────────────────────────┼────────────────┘
           │                      │                           │
     ┌─────┴──────────────────────┴───────┐         ┌─────────┴──────────────────────────┐
     ▼                                    ▼         ▼                                    ▼
┌──────────────────────────────────┐  ┌───────────────────────────────────────────────────┐
│   cluster-actor Backend Driver   │  │          cluster-raft Backend Driver              │
│   (src/cluster/actor/sim/)       │  │          (src/cluster/sim/raft_*.rs)              │
│ - ShardDurableState +            │  │ - 16 protected modules 100% UNTOUCHED             │
│   ActorWalStore (HKVAID01,       │  │ - HomeKvStateMachine (HKVSNAP1 + ShardData +      │
│   HKVAWL01, HKVAMT01, HKVASN01)  │  │   PlacementCatalog Bootstrap/SetDesiredLeader CAS)│
│ - epoch-fenced 1-RTT writes      │  │ - HomeKvRaftLogStore (HKVWAL01/HKVMTA01 + meta)   │
│ - Bodega 0-RTT Roster Leases     │  │ - RequestVote (log-at-least + save_vote)          │
│ - dirty-slot read holds          │  │ - AppendEntries (truncate, blocking_append,       │
│ - 9 storage faults (incl. id)    │  │   §5.4.2 Blank barrier commit, save_committed)    │
│ - 6 Actor bug mutations          │  │ - ReadIndex majority-heartbeat + InstallSnapshot  │
│                                  │  │ - 8 storage faults (no :corrupt-id)               │
│                                  │  │ - 6 Raft bug mutations                            │
└──────────────────────────────────┘  └───────────────────────────────────────────────────┘
```

### 1.1 Protected-Module Boundary (`cluster-raft`)

The 16 modules declared in `symbolics/models/architecture.edn` (and constrained by `structure.edn` and `admission.axl`) remain **100% untouched**:
`raft_data_plane`, `raft_network`, `raft_transport`, `raft_storage`, `raft`, `placement`, `placement_raft`, `routing`, `movement`, `rebalance`, `placement_node`, `group_registry`, `group_runtime`, `group_transport`, `data_model`, and `client`.

The `cluster-raft` simulation driver lives exclusively inside `src/cluster/sim/` and drives `HomeKvStateMachine` and `HomeKvRaftLogStore` through their existing public/crate interfaces.

## 2. Module Breakdown (`REQ-SIM-001`..`REQ-SIM-009`)

### 2.1 `T1-shared-sim-core` (`REQ-SIM-001`, `REQ-SIM-002`, `REQ-SIM-003`, `REQ-SIM-009`)
- **Feature gating & re-exports**:
  - `src/cluster/sim/` is compiled under `#[cfg(any(feature = "cluster-actor", feature = "cluster-raft"))]`.
  - When `cluster-actor` is enabled, `crate::cluster::actor::sim` re-exports the shared types (`SimPrng`, `SimClockCluster`, `SimNetwork`, `VoprOracle`, `VoprBackendMode`, `VoprProfile`, `VoprTopology`, etc.) to preserve existing callers and tests.
- **Shared types**:
  - `VoprBackendMode::{Actor, Raft}` (`:cluster-actor`, `:cluster-raft`).
  - `VoprProfile::{CityBreeze, RedDesert, Radioactive}`.
  - `VoprTopology::{Rf3MultiAz, Rf5MultiRegion}`.
  - Cluster-neutral `SimTermBallot` and `SimLogSlot` abstractions inside `VoprOracle` so the pure `ShardData` + `DedupTable` WGL verifier works identically for `cluster-actor` ballots/slots and `cluster-raft` terms/log-indices.
- **Deterministic PRNG & hygiene**: Explicit seedable 64-bit `SimPrng` (`u64 >= 0`), canonical `"xxh3:<hex>"` digests, zero `HashMap`/`HashSet`/`Instant::now()`/`SystemTime::now()`/multi-thread scheduling across `src/cluster/sim/` and `src/cluster/actor/sim/`.
- **Virtual monotonic & HLC clock (`SimClockCluster`)**:
  - Per-node `rate_ppm` in `[950_000, 1_050_000]` plus distinct non-zero base offset.
  - **Opus `#62` note `N6`**: Raise the `.axl` `lease-rt-bounds` / `lease-rec-ok` / `lease-inflated-rem-ms` microsecond ceiling from `1_000_000_000` (`1,000s`) to `1_000_000_000_000` (`1,000,000s` ≈ 11.5 days). Overflow safety check for `int64`: max `elapsed_us * r_p + 999_999_999 = 1e12 * 1_050_000 + 999_999_999 = 1.050000000999999999e18 << 9.223372036854775807e18` (`i64::MAX`), and `tbs + ceil(g * 1e9 / r_b) <= 1e12 + 1.053e9 << i64::MAX`.
  - **Opus `#62` note `N8`**: Macro rejects configs where `(< (* (+ lease-ms drift-ms) min-rate-ppm) (* lease-ms max-rate-ppm))` or `(> max-rate-ppm 2000000)` (`1e12 * 2e6 + 999_999_999 ≈ 2.0e18 << i64::MAX`; default `135 * 950_000 = 128_250_000 >= 120 * 1_050_000 = 126_000_000`).
  - **Opus `#62` note `N7`**: Emit one `:lease-skew-check` record per voter in the fence quorum (or earliest guard expiry across the quorum) so the majority leg reflects a true majority.
  - **Opus `#62` note `N9`**: `:before-wire-send` is corroborated by `t_p_send <= t_a_recv` plus the `disk-fsync` regression seed.
  - **Bodega worst-case opposing skew math** (`L = 120ms`, `DELTA = 15ms`, `min_rate = 0.95`, `max_rate = 1.05`):
    - Backup sublease expiry (slowest `0.95x`, `ceil`): `100 / 0.95 = 105.264ms`.
    - Primary roster guard expiry vs backup (fastest `1.05x`, `floor`): `(100 + 15) / 1.05 = 109.523ms` (`105.264 < 109.523`).
    - Primary roster guard expiry vs primary (`ceil`, same `r_p`) vs primary lease expiry (`floor`, same `r_p`): `109.524ms <= 114.285ms`.
    - Primary lease expiry vs majority guard (slowest `0.95x`, `ceil`): `120 / 0.95 = 126.316ms`.
    - Majority fence guard expiry (fastest `1.05x`, `floor`): `(120 + 15) / 1.05 = 128.571ms` (`126.316 < 128.571`).
    - Same-`node_id` reboot quiet guard (`ceil(L + DELTA) = 135ms` at `1.05x`): `135 / 1.05 = 128.571ms >= 126.316ms`.
- **Discrete-event network (`SimNetwork`)**: Priority queue ordered by `(deliver_at_ns, sequence_id)` supporting `drop`, `delay`, `jitter`, `reorder`, `duplicate`, symmetric partitions, asymmetric one-way gray partitions, and `heal_between` / `heal_core`.

### 2.2 `T2-raft-storage-fault-injector` (`REQ-SIM-004`, `REQ-SIM-009`)
- **Dual-mode real disk storage wrappers** (`ActorWalStore`: `segment_max_bytes = 256`, `snapshot_every_n_events = 4`; `HomeKvRaftLogStore`: `segment_max_bytes = 512`, `max_linger = 0ms`, `SNAPSHOT_PURGE_LAG_ENTRIES = 3`):
  - **`cluster-actor` (`ActorWalStore`, 9 fault classes)**: `HKVAID01`, `HKVAWL01`, `HKVAMT01`, `HKVASN01` (20B XXH3 header):
    - `:transient-io-error` -> `:rejected-no-mutation` (`corrupt_replicas >= 0`)
    - `:active-wal-torn-tail` -> `:truncated-and-recovered` (`torn >= 1`, `corrupt_replicas >= 0`)
    - `:wal-bitrot`, `:sealed-wal-truncation`, `:acked-prefix-truncated`, `:snapshot-ahead-of-wal`, `:corrupt-snapshot`, `:corrupt-meta`, `:corrupt-id` -> `:failed-closed-quarantined` (`corrupt_replicas >= 1`)
  - **`cluster-raft` (`HomeKvRaftLogStore` + `HomeKvStateMachine`, 8 fault classes)**: `HKVWAL01`/`HKVMTA01` segmented WAL + atomic `meta`, `HKVSNAP1` snapshots:
    - `:transient-io-error` -> `:rejected-no-mutation` (`corrupt_replicas >= 0`)
    - `:active-wal-torn-tail` -> `:truncated-and-recovered` (`torn >= 1`, `corrupt_replicas >= 0`)
    - `:wal-bitrot`, `:sealed-wal-truncation`, `:acked-prefix-truncated`, `:snapshot-ahead-of-wal`, `:corrupt-snapshot`, `:corrupt-meta` -> `:failed-closed-quarantined` (`corrupt_replicas >= 1`)
    - **No `:corrupt-id` on `:cluster-raft`** (Raft has no `id.bin`; `.axl` rejects it via the per-backend allowlist).
  - Minority cap on both backends: `corrupt_replicas <= (RF - 1) / 2`, `lost_acked_writes == 0`, `corrupt_votes_cast == 0`.

### 2.3 `T3-raft-consensus-and-read-index` (`REQ-SIM-002`, `REQ-SIM-007`, `REQ-SIM-009`)
- **Real `HomeKvStateMachine` & `HomeKvRaftLogStore` protocol driver**:
  - `PlacementCatalog` `Bootstrap` / `SetDesiredLeader` epoch CAS alongside `ShardData` command execution.
  - **`RequestVote`**: unique `leader_id > 0` per `term` (`:dual-leader-same-term` rejected across election records), exact durable vote term at vote-grant time (`min_voter_durable_term == term`), direct `.axl` `log-at-least` check (`cand_last_term > max_voter_last_term` or equal term with `cand_last_idx >= max_voter_last_idx`) plus `:log-at-least-verified`, `quorum <= votes_granted <= rf`, and leader clock rate in `[950_000, 1_050_000]` ppm.
  - **`AppendEntries`**: conflict `truncate`, `blocking_append` (WAL persist before ack), **Raft §5.4.2** current-term `EntryPayload::Blank` leader barrier commit rule (`entry_term == leader_term` and `quorum <= acks <= rf`), `save_committed`, and deterministic `apply`.
  - **Linearizable `ReadIndex` majority-heartbeat reads** (Raft §6.4 / `replication.axl:255`): verifies `committed_term == term`, `barrier_idx >= commit_at_invoke`, `applied_at_serve >= barrier_idx`, `quorum <= hb_acks <= rf`, `max_hb_voter_term == term`, causal timestamps `0 <= t_invoke_us <= t_min_hb_send_us <= t_hb_ack_us <= t_serve_us <= 1e12`, and leader clock rate in `[950_000, 1_050_000]` ppm. Heartbeat `ReadIndex` intentionally omits clock-skew lease expiry checks because safety relies on post-invoke majority RTT.
  - **Snapshots & catch-up** (`src/raft.rs:1707-1720`): periodic `build_snapshot` + `purge_through_snapshot` + lagging-follower `InstallSnapshot` verifying `prev_term >= 0`, `snap_term >= prev_term`, `0 <= prev_applied_idx <= snap_idx <= commit_idx`, `post_applied_idx == snap_idx`, `0 < snap_bytes <= max_bytes`, `:meta-matched-and-retry-safe`, `:installed-monotonic`, and at least one forward catch-up witness (`snap_idx > prev_applied_idx`).
  - **`±5%` clock-skew timers**: election timeouts and heartbeat intervals run through `SimClockCluster`.
- **Shared `VoprOracle`**: validates both backends' `[invoke_ns, complete_ns]` histories across all 12 `(backend, profile, topology)` cells and exact-once `IdempotencyToken` deduplication across failover for both `:cluster-actor` and `:cluster-raft`.
- **Preserved `cluster-actor` `send_now` fix**: `t_p_send` captured `:before-wire-send` (`t_p_send <= t_a_recv`) with proactive `PrimaryLeaseRenew` before `rem <= 2 * DELTA`.

### 2.4 `T4-dual-mode-mutations-and-cli` (`REQ-SIM-005`, `REQ-SIM-006`, `REQ-SIM-007`, `REQ-SIM-008`)
- **Dual-mode campaigns**: `CityBreeze`, `RedDesert`, `Radioactive` × `rf3-multi-az` (`RF=3`) / `rf5-multi-region` (`RF=5`) × `{Actor, Raft}` (`>= 72` seeds & `>= 12_500` states per backend; `>= 144` seeds & `>= 25_000` states combined).
- **Two-phase Safety Chaos -> `heal_core`**: uniform contract-pinned `:max-heal-ms 1000` (`liveness_budget_ns = 1_000_000_000`) across all 12 `(backend, profile, rf)` cells; `core_divergent_replicas == 0`, `post_heal_writes >= 1`, `post_heal_reads >= 1`.
- **12 negative-control bug mutations** (each caught deterministically within `1..=32` seeds):
  - **Actor (6)**: `:skip-reboot-quiet-guard`, `:skip-dirty-slot-read-hold`, `:zero-clock-drift-margin`, `:ignore-wal-checksum-corruption`, `:drop-idempotency-dedup-on-failover`, `:clear-dirty-slots-on-delayed-lease-reply`.
  - **Raft (6, inspired by `replication.axl` / `admission.axl`)**:
    1. `:raft-skip-up-to-date-vote-check` (matches `replication.axl:575` `bad-election`)
    2. `:raft-commit-prior-term-without-current-entry` (Figure 8 §5.4.2; distinct from `replication.axl:579` `bad-commit`, which drops majority)
    3. `:raft-stale-leader-read-without-quorum` (drops heartbeat quorum; distinct from `replication.axl:584` `bad-read`, which drops `applied >= barrier`)
    4. `:raft-ack-before-wal-persist` (acks before durable WAL; distinct from `replication.axl:588` `bad-ack`, which drops `applied` before write reply)
    5. `:raft-ignore-wal-or-snapshot-corruption` (matches `replication.axl:592` `bad-restart`)
    6. `:raft-drop-idempotency-dedup-on-failover` (duplicate `IdempotencyToken` apply across leader failover)
- **`hkvsim` CLI**: `src/bin/hkvsim.rs` extended with `--backend {actor,raft,all,both}` (where `both` is an alias for `all`) alongside `--seed`, `--profile`, `--seeds`, `--verify-replay`, `--verify-mutations`, and `--emit-facts`.

### 2.5 `T5-dual-mode-axiom-gate-and-ui` (`REQ-SIM-008`, `REQ-SIM-009`)
- Wire dual-mode probes into `symbolics/models/vopr_simulation.axl`, `symbolics/probes/vopr_simulation.rs`, and `symbolics/run gate` (with Axiom pinned at `b02cdeed6ab976862dba1df75456d29762a40030`).
- Discharge `vopr_simulation_allow.axl` with real dual-mode `hkvsim --emit-facts` slices and verify `symbolics/run gate` exits `0`.
- Deliver the standalone interactive HTML visualizer covering both Actor leases and Raft quorum/ReadIndex/snapshot traces.

## 3. Axiom `.axl` Meta-Harness Invariants & Trust Boundaries

Pre-implementation models reside at `symbolics/axl/vopr_simulation_{defer,deny,allow}.axl`, sharing the byte-for-byte identical macro `(defmacro defvopr-simulation-harness [project-id cfg events] ...)` (`:specs [(defspec "spec-0011-vopr-failure-simulation" "r3" :accepted)]`). Rules and invariants are emitted directly as canonical Schema v2 `{:id :head :body}` / `{:id :severity :expr}` maps inside `(quote ...)` so all 216+ rules stay well under AXL's default `max-steps=100000` limit while keeping M3 rule-head spoofing protection intact.

| Obligation ID | Kind | Domain / Property |
| --- | --- | --- |
| `ob-vopr-actor-campaign` | `:simulation` | `suite: "homekv-vopr-actor"`, `min-seeds: 72`, `min-states: 12500` |
| `ob-vopr-raft-campaign` | `:simulation` | `suite: "homekv-vopr-raft"`, `min-seeds: 72`, `min-states: 12500` |
| `fm-vopr-nemesis-0..23` | `:fault-matrix` | 6 faults × 4 topologies (`:actor-rf3-multi-az`, `:actor-rf5-multi-region`, `:raft-rf3-multi-az`, `:raft-rf5-multi-region`) × `duration: 1000` |
| `ob-seed-replay-deterministic` | `:trace-invariant` | `[:seed-replay-check ?rid ?backend ?profile ?topo ?seed ?d1 ?d2 ?t1 ?t2]`; all **12** `(backend, profile, topo)` cells, `"xxh3:"` digests, `seed >= 0`, `t1 == t2 > 0`, per-ID `:replay-record-ok` |
| `ob-per-tick-linearizable-and-dedup-safe` | `:trace-invariant` | `[:lin-history-check ?hid ?backend ?profile ?topo :linearizable ?ops ?read-ver ?prior-ver 0]` (all **12** cells) + `[:dedup-failover-check ?did ?backend ?tok 1 :deduplicated-exact-once]` (both `:cluster-actor` & `:cluster-raft`) |
| `ob-bodega-skew-and-guard-safe` | `:trace-invariant` | 16-arg `:lease-skew-check` (`N6` `1e12` µs ceiling, `N8` macro guard + `max-rate-ppm <= 2e6`, conservative `ceil`/`floor` real-time Bodega chain, `:before-wire-send`) + 6-arg `:reboot-guard-check` |
| `ob-raft-quorum-and-read-index-safe` | `:trace-invariant` | Grounded `:is` `quorum = quot(rf, 2) + 1`: 12-arg `:raft-election-check` (unique `leader_id > 0` per term, `votes >= quorum`, `min_voter_durable_term == term`, direct `(cand_term, cand_idx) >= (voter_term, voter_idx)` log check + `:log-at-least-verified`, rate in bounds), 5-arg `:raft-commit-check` (§5.4.2 `entry_term == leader_term`, `acks >= quorum`), 14-arg `:raft-read-index-check` (`committed_term == term`, `barrier >= commit`, `applied >= barrier`, `hb_acks >= quorum`, `max_hb_voter_term == term`, `t_inv <= t_hb <= t_hb_ack <= t_serve <= 1e12`, rate in bounds), 11-arg `:raft-snapshot-install-check` (`snap_term >= prev_term`, `0 <= prev_applied <= snap_idx <= commit`, `post_applied == snap_idx`, `0 < snap_bytes <= max_bytes`, `:meta-matched-and-retry-safe`, `:installed-monotonic`, catch-up witness `snap_idx > prev_applied`) |
| `ob-storage-corruption-quarantined` | `:trace-invariant` | `[:storage-fault-check ?sid ?backend ?rf ?fk ?out ?torn ?lost ?votes ?corrupt]`; per-backend allowlist: **9** `:cluster-actor` + **8** `:cluster-raft` (**17** pairs; `:corrupt-id` rejected on `:cluster-raft`), `corrupt >= 1` for all 7 quarantined classes, minority cap `(rf-1)/2`, `lost == 0`, `votes == 0` |
| `ob-core-quorum-liveness-converged` | `:trace-invariant` | `[:liveness-heal-check ?hid ?backend ?profile ?rf ?core ?non-core ?elapsed ?div ?writes ?reads]`; all **12** `(backend, profile, rf)` cells within contract-pinned `:max-heal-ms 1000` |
| `ob-non-vacuous-faults-and-mutations` | `:trace-invariant` | `[:profile-fault-summary ?pid ?backend ?profile ?drops ?asym ?torn ?corr ?reb]` (**6** `(backend, profile)` pairs) + `[:mutation-control-check ?mid ?backend ?mut :caught-by-oracle ?seeds]` (**12** `(backend, mutation)` pairs: 6 Actor + 6 Raft) |
| `ob-vopr-verification-complete` | `:horn-goal` | `[:vopr-verification-complete "spec-0011"]` requiring all 7 anchors, full dual-mode cell/class/mutation coverage, and zero violations |

All rules enforce **M1** positive per-ID `*-record-ok` allowlists + `record-not-ok` negation on every subject set, **M2** positive completeness guards & pinned bounds, **M3** rule-derived trusted catalogs, **M5** derived subject sets, and Spec 0012 grounded `:is` integer arithmetic.

## 4. Alternatives Considered

1. **Separate standalone Raft simulator duplicating PRNG/clock/network/oracle**: Rejected because duplicating `SimPrng`, `SimClockCluster`, `SimNetwork`, and WGL linearizability risks semantic drift between Actor and Raft measurements; extracting `src/cluster/sim/` guarantees identical fault physics and oracle checks.
2. **Adding simulation hook traits directly inside `src/raft.rs` or `src/raft_storage.rs`**: Rejected because those files are among the 16 modules protected by `architecture.edn`/`structure.edn`/`admission.axl`; driving their existing public/crate interfaces keeps all formal/structural contracts intact.
3. **Multi-threaded Tokio pause-time tests**: Rejected because Tokio scheduling and `HashMap` randomization prevent exact single-seed bit-for-bit replay determinism.
4. **Floating-point clock skew checks inside `.axl` rules**: Rejected in favor of exact `int64` `ppm`/microsecond `:is` integer arithmetic capped at `1e12` µs (`1.05e18 << i64::MAX`).
