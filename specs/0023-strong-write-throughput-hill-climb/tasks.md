# Spec 0023 — Tasks & Dependency DAG

```
T1-spec-and-axiom-models
   │  (Independent Cross-Family Frontier Model Review Gate: gemini-4-carbon-high)
   ▼
T2-hot-path-hygiene-and-parallel-accept   [Wave 1 + Benchmark]
   │
   ▼
T3-batched-linearizable-replication       [Wave 2 + Benchmark]
   │
   ▼
T4-direct-shard-and-primary-batching      [Wave 3 + Benchmark]
   │
   ▼
T5-verification-benchmarks-and-gates      [Wave 4: Tests, VOPR, Axiom Dual Gates, Audit, PR]
```

## Tasks

- [x] **`T1-spec-and-axiom-models`** — Author Spec 0023 (`requirements.md`, `design.md`, `tasks.md`, `verification.md`), native Common Lisp -> static Canonical v1 `.edn` meta-harness models (`models/strong_write_perf_{defer,deny,allow}.{lisp,edn}`), and Spec 0023 C4 visual architecture & failure-injection contract (`models/strong_write_c4_review.{lisp,edn}` with `c4-dep` + `defproof-law`). Machine-validate with pinned Axiom `1a62ee6e` and run exhaustive red-team mutation probes.
- [x] **Independent Cross-Family Review Gate (`T1 -> T2`)** — `gemini-4-carbon-high` (`:carbon`) independently reviewed Spec 0023 docs and all 4 native CL/EDN models (including `59/59` red-team probes) and returned **`APPROVED_WITH_MINOR_NOTES`** (`#101`) prior to editing any Rust code.
- [x] **`T2-hot-path-hygiene-and-parallel-accept`** — Implemented Wave 1 (`REQ-SWP-002`): conditional `DrainReadyPrimaryWork`, lazy `bincode` encoding on commit & backup accept, parallel primary local persist + outbound sibling accept (`t_send` before dispatch, `self_node_id` added strictly after local persist), and `SharedLog` zero-clone stream registration.
- [x] **`T3-batched-linearizable-replication`** — Implemented Wave 2 (`REQ-SWP-003`): additive `BatchLinearizableSlotAccept`, `BatchSlotAcceptReplyWire`, `BatchLinearizableSlotCommit`, cross-shard per-peer `LinearizableReplBatcher` (with FIFO commit-before-accept flush ordering), and batched backup `ShardEffect::persist_all` with per-entry fence isolation and `already_committed` deduplication.
- [x] **`T4-direct-shard-and-primary-batching`** — Implemented Waves 3–7 (`REQ-SWP-004` + empirical hill-climbing): `DirectShardTable` (strictly `None` under passivation), `BatchSlotAcceptResponded`, `PrimaryWriteCoalescer` + `CoordinateLinearizableBatch`, `StrongReplHub` (strictly `InsecureDev` + `!passivation_enabled`), dedicated `"homekv-shared-wal"` OS writer thread + `serde_byte_vec` compact CBOR + `is_already_accepted_commit_cbor` fsync-skipping commit coalescing, `SmallU64Set` + zero-sandbox `eval_primary_command`, and resident `Memory` `StrongMemoryShardCell` / `MemoryShardReplicaActor` inline fast paths + zero-spawn `try_submit_v2_set_async`.
- [x] **`T5-verification-benchmarks-and-gates`** — Added targeted Spec 0023 unit & guardrail tests (`456/456` unit + integration + VOPR tests passing), archived clean reproducible hill-climbing benchmarks under `benchmarks/results/spec-0023/` (all 6 gates + stretch cleared), validated Spec 0023 & repository dual-controller Axiom gates, completed independent post-implementation `gemini-4-carbon-high` read-only audit, updated `verification.md`, and opened PR (left open for human review/merge).
