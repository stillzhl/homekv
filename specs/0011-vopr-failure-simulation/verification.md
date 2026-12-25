# Spec 0011 — Verification Matrix

- Status: Verified
- Requirements: [`requirements.md`](requirements.md)
- Design: [`design.md`](design.md)
- Tasks: [`tasks.md`](tasks.md)

## 1. Pre-Implementation `.axl` Meta-Harness Verification (Gate 0)

Before implementation begins, validate all three models under `symbolics/axl/` with Axiom pinned at `b02cdeed6ab976862dba1df75456d29762a40030`:

```sh
AXIOM_BIN=/home/antigravity/stillzhl/Axiom/.cache/cl-out/bin/axiom

# 1. Macro byte-for-byte identity across defer / deny / allow
#    (Verified programmatically over the defmacro defvopr-simulation-harness block.)

# 2. Structural & stratification validation (all exit 0)
$AXIOM_BIN validate --input symbolics/axl/vopr_simulation_defer.axl --format json
$AXIOM_BIN validate --input symbolics/axl/vopr_simulation_deny.axl --format json
$AXIOM_BIN validate --input symbolics/axl/vopr_simulation_allow.axl --format json

# 3. Bootstrap :defer (exit 3) and task DAG ready work (T1-sim-core-prng-clock)
$AXIOM_BIN evaluate --input symbolics/axl/vopr_simulation_defer.axl --format json
$AXIOM_BIN next --input symbolics/axl/vopr_simulation_defer.axl --format json

# 4. Adversarial :deny (exit 2) + proof trees for ALL 6 violation predicates
$AXIOM_BIN evaluate --input symbolics/axl/vopr_simulation_deny.axl --format json
$AXIOM_BIN query --input symbolics/axl/vopr_simulation_deny.axl --goal '[:seed-replay-violation ?reason ?id]' --format json
$AXIOM_BIN query --input symbolics/axl/vopr_simulation_deny.axl --goal '[:linearizability-violation ?reason ?id]' --format json
$AXIOM_BIN query --input symbolics/axl/vopr_simulation_deny.axl --goal '[:lease-skew-violation ?reason ?id]' --format json
$AXIOM_BIN query --input symbolics/axl/vopr_simulation_deny.axl --goal '[:storage-violation ?reason ?id]' --format json
$AXIOM_BIN query --input symbolics/axl/vopr_simulation_deny.axl --goal '[:liveness-violation ?reason ?id]' --format json
$AXIOM_BIN query --input symbolics/axl/vopr_simulation_deny.axl --goal '[:non-vacuity-violation ?reason ?id]' --format json

# 5. Compliant target :allow (exit 0) and stop gate approve
$AXIOM_BIN evaluate --input symbolics/axl/vopr_simulation_allow.axl --format json
$AXIOM_BIN agent-gate --input symbolics/axl/vopr_simulation_allow.axl --format json
$AXIOM_BIN agent-gate --input symbolics/axl/vopr_simulation_allow.axl --protocol claude-stop-hook --format json
```

## 2. Requirement-to-Verification Matrix

| Requirement | Task DAG Node | Planned Verification Evidence |
| --- | --- | --- |
| `REQ-SIM-001` | `T1-sim-core-prng-clock` | `hkvsim --verify-replay --seeds 72`, `ob-seed-replay-deterministic` (`seed >= 0`, `"xxh3:"` digests, all 6 cells, per-ID `:replay-record-ok`), determinism lint (`rg` confirming zero `HashMap`/`HashSet`/`Instant::now()` in `src/cluster/actor/sim/`) |
| `REQ-SIM-002` | `T1-sim-core-prng-clock` | Unit tests for `[950_000, 1_050_000]` ppm skew, `t_b_send < t_p_send <= t_p_grant`, `rem > 2*DELTA`, trace-observed `roster_guard_ms`/`majority_guard_ms`/`voter_rate_ppm`, `ceil(L + DELTA)` reboot guard, `ob-bodega-skew-and-guard-safe` (Spec 0012 `:is` conservative `ceil`/`floor` real-time expiry chain) |
| `REQ-SIM-003` | `T2-fault-network-storage` | Simulator network tests covering `drop`, `delay`, `jitter`, `reorder`, `duplicate`, symmetric partition, asymmetric one-way gray partition, and `heal_between` |
| `REQ-SIM-004` | `T2-fault-network-storage` | Real on-disk `ActorWalStore` tests (`segment_max_bytes = 256`, `snapshot_every_n_events = 4`) across all **9** fault classes (`:active-wal-torn-tail`, `:wal-bitrot`, `:sealed-wal-truncation`, `:acked-prefix-truncated`, `:snapshot-ahead-of-wal`, `:corrupt-snapshot`, `:corrupt-meta`, `:corrupt-id`, `:transient-io-error`), `ob-storage-corruption-quarantined` |
| `REQ-SIM-005` | `T4-liveness-and-bug-mutations` | `hkvsim --profile {city-breeze,red-desert,radioactive}` across `RF=3` & `RF=5`, `ob-vopr-campaign` (`min-seeds >= 72`, `min-states >= 25000`), `fm-vopr-nemesis-0..11`, non-vacuous fault counters |
| `REQ-SIM-006` | `T4-liveness-and-bug-mutations` | Two-phase chaos -> `heal_core` tests verifying `core_divergent_replicas == 0`, `post_heal_writes >= 1`, `post_heal_0rtt_reads >= 1` within contract-pinned `:max-heal-ms 1000` (`liveness_budget_ns = 1_000_000_000`), `ob-core-quorum-liveness-converged` |
| `REQ-SIM-007` | `T3-replica-protocol-and-oracle`, `T4-liveness-and-bug-mutations` | WGL oracle unit & sim tests across all 6 `(profile, topology)` cells (`Set`, `Set IfAbsent/IfVersion`, `Incr`, `Del`, `Get`, `GetInt`, `GetWithMeta`, `IdempotencyToken`), `hkvsim --verify-mutations` catching all 6 `VoprBugMutation`s within `1..=32` seeds, `ob-per-tick-linearizable-and-dedup-safe`, `ob-non-vacuous-faults-and-mutations` |
| `REQ-SIM-008` | `T3-replica-protocol-and-oracle`, `T5-axiom-gate-and-cli` | `hkvsim --emit-facts`, `hkvsim` regression seed for `shard_actor.rs` `send_now` / sublease-renewal (`:before-wire-send`, `t_p_send <= t_a_recv`), `symbolics/models/vopr_simulation.axl`, `symbolics/probes/vopr_simulation.rs`, `symbolics/run` Axiom pin bumped to `b02cdeed6ab976862dba1df75456d29762a40030` **prior** to wiring `vopr_simulation.axl` into `symbolics/run gate`, `actor_cluster` `disk-fsync` `zero-rtt-backup-reads` stability, interactive HTML visualizer artifact |

## 3. Known Limitations & Residual Risk

- Bounded seed campaigns (`>= 72` seeds) discover concrete counterexamples deterministically and exercise declared invariants, but do not constitute an unbounded formal proof over all possible interleavings; unbounded lease/fence safety remains covered by `symbolics/formal/actor_leases.axl`.
- In-process simulation runs on a single thread and does not exercise OS TCP/QUIC socket buffers or kernel page-cache tear behavior; multi-process QUIC E2E coverage remains in `tests/actor_cluster.rs`.
- Pre-implementation `.axl` models currently contain synthetic fixture events for gate validation (`defer`, `deny`, `allow`); production verification requires replacing/discharging those with real `hkvsim --emit-facts` outputs during `T5`.
- `symbolics/run` and `.github/workflows/safety.yml` Axiom pins are synced to `b02cdeed6ab976862dba1df75456d29762a40030` (Spec 0012 grounded `:is` arithmetic), and `symbolics/models/vopr_simulation.axl` + `symbolics/probes/vopr_simulation.rs` (19th model, `24` seeds/cell = `144` runs) are wired into `symbolics/probe`, `symbolics/models.lisp`, and `symbolics/drive.lisp`.
- `axiom ingest --kind jsonl-facts` passes on a bounded `12`-seed JSONL slice (`90K`, `705` tuples -> exit `0`); a single `144`-seed JSONL dump (`1.1M`, `8246` tuples) exceeds Axiom's single-event `max-nodes=20000` limit (`EDN node limit exceeded`).
