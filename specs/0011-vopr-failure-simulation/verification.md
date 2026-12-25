# Spec 0011 — Verification Matrix

- Status: Verified (dual-mode `cluster-actor` + `cluster-raft`; Round 2 `.axl` review approved by `gemini-flash-worker-agy` after `claude-opus-5-5-high` hit quota exhaustion, per user standing instruction)
- Requirements: [`requirements.md`](requirements.md)
- Design: [`design.md`](design.md)
- Tasks: [`tasks.md`](tasks.md)

## 1. Pre-Implementation `.axl` Meta-Harness Verification (Gate 0)

Before dual-mode implementation begins, validate all three models under `symbolics/axl/` with Axiom pinned at `b02cdeed6ab976862dba1df75456d29762a40030`:

```sh
AXIOM_BIN=/home/antigravity/stillzhl/Axiom/.cache/cl-out/bin/axiom

# 1. Macro byte-for-byte identity across defer / deny / allow (SHA-256)
#    Computed over the (defmacro defvopr-simulation-harness ...) block.

# 2. Structural & stratification validation (all exit 0)
$AXIOM_BIN validate --input symbolics/axl/vopr_simulation_defer.axl --format json
$AXIOM_BIN validate --input symbolics/axl/vopr_simulation_deny.axl --format json
$AXIOM_BIN validate --input symbolics/axl/vopr_simulation_allow.axl --format json

# 3. Bootstrap :defer (exit 3) and task DAG ready work (["T1-shared-sim-core"])
$AXIOM_BIN evaluate --input symbolics/axl/vopr_simulation_defer.axl --format json
$AXIOM_BIN next --input symbolics/axl/vopr_simulation_defer.axl --format json

# 4. Adversarial :deny (exit 2) + proof trees for ALL 7 violation predicates
$AXIOM_BIN evaluate --input symbolics/axl/vopr_simulation_deny.axl --format json
$AXIOM_BIN query --input symbolics/axl/vopr_simulation_deny.axl --goal '[:seed-replay-violation ?reason ?id]' --format json
$AXIOM_BIN query --input symbolics/axl/vopr_simulation_deny.axl --goal '[:linearizability-violation ?reason ?id]' --format json
$AXIOM_BIN query --input symbolics/axl/vopr_simulation_deny.axl --goal '[:lease-skew-violation ?reason ?id]' --format json
$AXIOM_BIN query --input symbolics/axl/vopr_simulation_deny.axl --goal '[:raft-consensus-violation ?reason ?id]' --format json
$AXIOM_BIN query --input symbolics/axl/vopr_simulation_deny.axl --goal '[:storage-violation ?reason ?id]' --format json
$AXIOM_BIN query --input symbolics/axl/vopr_simulation_deny.axl --goal '[:liveness-violation ?reason ?id]' --format json
$AXIOM_BIN query --input symbolics/axl/vopr_simulation_deny.axl --goal '[:non-vacuity-violation ?reason ?id]' --format json

# 5. Compliant target :allow (exit 0) and stop gate approve
$AXIOM_BIN evaluate --input symbolics/axl/vopr_simulation_allow.axl --format json
$AXIOM_BIN agent-gate --input symbolics/axl/vopr_simulation_allow.axl --format json
$AXIOM_BIN agent-gate --input symbolics/axl/vopr_simulation_allow.axl --protocol claude-stop-hook --format json
```

### Adversarial Temp-File Checks (Gate 0)

In addition to `defer`/`deny`/`allow`, verify fail-closed rejection on mutated copies of `allow.axl`:
- Removing a required `:cluster-raft` cell (e.g., replay/lin/liveness/profile) -> exit `2` (`:deny`).
- Supplying `:corrupt-id` on `:cluster-raft` -> exit `2` (`:disallowed-storage-fault-class` / `:record-not-ok`).
- Removing a required `:cluster-raft` mutation control -> exit `2` (`:missing-mutation-control`).
- `N8` bad macro config (`(< (* (+ lease-ms drift-ms) min-rate-ppm) (* lease-ms max-rate-ppm))`, e.g., `:clock-drift-guard-ms 10`, or `:max-rate-ppm 2000001`) -> macro error (non-zero exit).
- `N6` high-timestamp valid lease (`1e11` µs) -> exit `0` (`:allow`).
- `ReadIndex` missing current-term commit (`committed_term < term`), `max_hb_voter_term > term`, or `t_serve < t_hb_ack` -> exit `2` (`:deny`).
- `InstallSnapshot` retry-only (`8 -> 8` without any `snap_idx > prev_applied_idx` catch-up witness) -> exit `2` (`:missing-raft-domain`).
- Dual leaders in same term (`leader_id=1` vs `leader_id=2`) or stale candidate log `(term=1, idx=10)` vs `(term=2, idx=3)` -> exit `2` (`:dual-leader-same-term` / `:election-stale-candidate-log`).
- `:wal-bitrot` with `corrupt_replicas=0` -> exit `2` (`:quarantine-zero-corrupt-replicas`).

## 2. Requirement-to-Verification Matrix

| Requirement | Task DAG Node | Planned Verification Evidence |
| --- | --- | --- |
| `REQ-SIM-001` | `T1-shared-sim-core` | `hkvsim --backend both --verify-replay --seeds 72`, `ob-seed-replay-deterministic` (all **12** `(backend, profile, topology)` cells, `seed >= 0`, `"xxh3:"` digests, per-ID `:replay-record-ok`), determinism lint (`rg` confirming zero `HashMap`/`HashSet`/`Instant::now()` in `src/cluster/sim/` and `src/cluster/actor/sim/`) |
| `REQ-SIM-002` | `T1-shared-sim-core`, `T3-raft-consensus-and-read-index` | Unit tests for `[950_000, 1_050_000]` ppm skew, unordered `t_b_send` vs `t_p_send` (both `<= t_p_grant`, with `allow.axl` including a `t_b_send < t_p_send` renewal witness), `rem > 2*DELTA`, per-voter majority lease records (`N7`), `1e11` µs timestamp headroom (`N6`), `N8` macro guard + `max-rate-ppm <= 2e6`, `ceil(L + DELTA)` reboot guard, `ob-bodega-skew-and-guard-safe`, Raft skewed election/heartbeat timers & `ReadIndex` `t_inv <= t_hb <= t_hb_ack <= t_serve <= 1e12` |
| `REQ-SIM-003` | `T1-shared-sim-core` | Shared `SimNetwork` tests covering `drop`, `delay`, `jitter`, `reorder`, `duplicate`, symmetric partition, asymmetric one-way gray partition, and `heal_between` for both backends |
| `REQ-SIM-004` | `T2-raft-storage-fault-injector` | Real on-disk `ActorWalStore` (**9** fault classes; `segment_max_bytes = 256`, `snapshot_every_n_events = 4`) and `HomeKvRaftLogStore` + `HomeKvStateMachine` (**8** fault classes, no `:corrupt-id`; `segment_max_bytes = 512`, `max_linger = 0ms`, `SNAPSHOT_PURGE_LAG_ENTRIES = 3`), `ob-storage-corruption-quarantined` (**17** required `(backend, fault_class)` pairs, `corrupt >= 1` for quarantined classes) |
| `REQ-SIM-005` | `T4-dual-mode-mutations-and-cli` | `hkvsim --backend both --profile {city-breeze,red-desert,radioactive}` across `RF=3` & `RF=5`, `ob-vopr-actor-campaign` + `ob-vopr-raft-campaign` (`min-seeds >= 72`, `min-states >= 12500` each), `fm-vopr-nemesis-0..23`, non-vacuous fault counters for all **6** `(backend, profile)` pairs |
| `REQ-SIM-006` | `T4-dual-mode-mutations-and-cli` | Two-phase chaos -> `heal_core` tests across all **12** `(backend, profile, rf)` cells verifying `core_divergent_replicas == 0`, `post_heal_writes >= 1`, `post_heal_reads >= 1` within contract-pinned `:max-heal-ms 1000` (`liveness_budget_ns = 1_000_000_000`), `ob-core-quorum-liveness-converged` |
| `REQ-SIM-007` | `T3-raft-consensus-and-read-index`, `T4-dual-mode-mutations-and-cli` | Shared WGL oracle across all **12** `(backend, profile, topology)` cells (`Set`, `Set IfAbsent/IfVersion`, `Incr`, `Del`, `Get`, `GetInt`, `GetWithMeta`, failover `IdempotencyToken` dedup for both backends), `hkvsim --backend both --verify-mutations` catching all **12** mutations (`6` Actor + `6` Raft) within `1..=32` seeds, `ob-per-tick-linearizable-and-dedup-safe`, `ob-non-vacuous-faults-and-mutations` |
| `REQ-SIM-008` | `T4-dual-mode-mutations-and-cli`, `T5-dual-mode-axiom-gate-and-ui` | `hkvsim --backend {actor,raft,all,both} --emit-facts`, `disk-fsync` `send_now` regression seed, `symbolics/models/vopr_simulation.axl`, `symbolics/probes/vopr_simulation.rs`, `symbolics/run gate` (Axiom pin `b02cdeed6ab976862dba1df75456d29762a40030`), standalone dual-mode interactive HTML visualizer artifact |
| `REQ-SIM-009` | `T1-shared-sim-core` .. `T5-dual-mode-axiom-gate-and-ui` | Feature-isolated builds (`cluster-actor`, `cluster-raft`), `git diff` confirming all 16 `architecture.edn`/`structure.edn`/`admission.axl` protected modules untouched, `ob-raft-quorum-and-read-index-safe` (unique-leader `RequestVote` + direct log-at-least, Raft §5.4.2 commit, §6.4 `ReadIndex`, catch-up `InstallSnapshot`), `symbolics/run gate` exit `0` |

## 3. Known Limitations & Residual Risk

- Bounded seed campaigns (`>= 72` seeds per backend, `>= 144` combined) discover concrete counterexamples deterministically and exercise declared invariants, but do not constitute an unbounded formal proof over all possible interleavings; unbounded safety remains covered by `symbolics/formal/{actor_leases,replication,admission}.axl`.
- In-process simulation runs on a single thread and does not exercise OS TCP/QUIC socket buffers or kernel page-cache tear behavior; multi-process E2E coverage remains in `tests/actor_cluster.rs` and Raft integration tests.
- The standalone `.axl` files under `symbolics/axl/vopr_simulation_{defer,deny,allow}.axl` carry Gate-0 fixtures for pre-implementation schema validation (`defer`, `deny`, `allow`), complemented by live dual-mode simulation runs collected by `symbolics/probes/vopr_simulation.rs` (for `symbolics/run gate`) and `hkvsim --emit-facts` (for `axiom ingest --kind jsonl-facts`, where `seed-replay-check` tuples are emitted only after an independent second-run replay witness is recorded).
- Baseline commit `4ecfc96` verified the `cluster-actor` single-mode simulator (19th model, `24` seeds/cell = `144` Actor runs); dual-mode `T5` extends `symbolics/models/vopr_simulation.axl`, `symbolics/probes/vopr_simulation.rs`, and `symbolics/tests/relation_test.lisp` to `12` `(backend, profile, topology)` cells (`24` Actor + `12` Raft seeds/cell = **`216` runs**, **`52,420` total states**, every cell `>= 2,130 >= 2,000`, `17/17` storage fault pairs, `12/12` bug mutations caught, Actor `S4` `send_now` regression passing), verified with `axiom ingest --kind jsonl-facts` on a bounded `851`-tuple slice (`exit 0`).
