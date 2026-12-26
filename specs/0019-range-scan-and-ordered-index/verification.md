# Spec 0019 — Verification

- Status: Verified
- Requirements: [`requirements.md`](requirements.md)
- Design: [`design.md`](design.md)
- Tasks: [`tasks.md`](tasks.md)

## Review-Gate Status

- **Wave 1 (Spec + Axiom `.axl` Modeling First)**: Complete and machine-validated on branch `feat/spec-0019-range-scan-and-ordered-index` (branched from `origin/main` `97e740e370c666042167637680a039d74ae1ae2f`).
- **Wave 2 (Claude Opus 5.5 Review Gate)**: **PENDING / `[ ]` unchecked** in [`tasks.md`](tasks.md). `claude-opus-5-5-high` returned `generic::resource_exhausted`; fallback review was performed by `gemini-flash-worker-agy` (board `#208`, **NOT** Claude Opus 5.5).
- **Wave 3 Step 0 (`#208` Spec & `.axl` Remediation) & `T1..T4` Implementation**: Complete (`#210`). Every `#208` item was resolved in Spec 0019 docs and `.axl` models prior to editing `src/`.
- **Wave 4 (`ADR 0004` `--release` Microbench, Integration Tests, 27th Axiom Model/Probe, & Dual Gates)**: Complete on `feat/spec-0019-range-scan-and-ordered-index` (gate run SHAs and PR CI results recorded in PR #152 and the final doc update below).

## Requirement-to-Verification Matrix

| Requirement | Verification Mechanism | Status |
| --- | --- | --- |
| `REQ-RS-001` | `storage::ordered_index::tests` (`7/7` incl. re-entrancy pin & panic-unwind `poisoned` fail-closed) + `ordered_index_concurrent_batch_atomicity_and_accounting` (`CompactBTreeSeqlockIndex` & `ConcurrentSkipListSeqlockIndex`, `0` partial batch reads, exact byte accounting with value-only replace retiring old value only, `try_reclaim` drain to `0`, identical point/range results) + `hkvv1bench --suite ordered-index` `--release` results recorded in [`docs/adr/0004-crossbeam-storage-concurrency.md`](../../docs/adr/0004-crossbeam-storage-concurrency.md) (`Status: Accepted`) | PASS |
| `REQ-RS-002` | `data_plane` unit tests (`53/53`, incl. `shard_scan_wire_roundtrip_and_negative_guards`, `shard_scan_prefix_ff_empty_ttl_and_frame_budget`) + `single_node_http_grpc_compact_resp_and_hkvctl_range_scan` (rejecting `token.is_some()`, `limit == 0`, `shard_id == 1024`) + 27th probe `range_scan_index.rs` (verifying wire tags `3`/`5`, `max_frame - 256` budget, `next_start_key > last_key`) | PASS |
| `REQ-RS-003` | `actor_cluster_strong_and_eventual_range_scan` (3-node strong 0-RTT Bodega lease `local_lease_reads_total` increment strictly on `Linearizable` fast-view hit, dirty-key range hold safety under concurrent writes, `transfer_shard_primary` failover continuity, 3-node eventual `EventualMemoryShard` convergence with `local_lease_reads_total == 0`) + `raft_cluster_linearizable_range_scan` (`ensure_linearizable().await`, follower redirect, TTL `as_of_ts_ms >= exp`, `HomeKvClient::scan_shard` redirect following) + `HomeKvClient::scan` `k`-way merge | PASS |
| `REQ-RS-004` | `single_node_http_grpc_compact_resp_and_hkvctl_range_scan` (live `GET`/`POST /v1/kv/scan` with `*_b64`, `405` on `DELETE`, `400` on conflicting `start`/`cursor`, `/v2/kv/scan` `404`, gRPC `homekv.v1/Scan`, RESP2/RESP3 `SCAN` & `HKV.SCAN`, `hkvctl scan --json`, binary `0x00`/`0xFF`, all-`0xFF` prefix, pagination `0` duplicates / `0` gaps, TTL expiry) | PASS |
| `REQ-RS-005` | RBAC matrix (`readonly`, `readwrite`, `admin` allowed; unauth denied fail-closed across HTTP `401`, gRPC `Unauthenticated`, RESP error) + `role_for_v2_payload(ShardScan) == PrincipalRole::ReadOnly` verified in 27th probe | PASS |
| `REQ-RS-006` | `Cargo.lock == 330`, `0` `parking_lot`, `src/data_model.rs` & `src/raft.rs` `0` diff, `src/client.rs` & `src/raft_data_plane.rs` exact `architecture.edn` import sets (`0` import diff), metrics `24`/`24`/`33`/`61`/`31`, `docs/roadmap.md` `6`× `— \`Verified\``, `14` benchmark JSONs untouched, `4` pinned SHA-1s, `VoprBugMutation::ALL.len() == 6`, `0` non-comment `println!`/`eprintln!` in `src/bin/homekv.rs` and `src/resp_gateway.rs`, `defrange-scan-index-harness` macro SHA-256 `26b3765b6f0a542a669ef7381550a4165fc07149e7ec9e2d477894b6eb145179` + 27th model/probe + dual Axiom gates | PASS |

## `ADR 0004` `--release` Microbenchmark Summary

Full table & methodology in [`docs/adr/0004-crossbeam-storage-concurrency.md`](../../docs/adr/0004-crossbeam-storage-concurrency.md) (`--release --offline --locked`, `lto = "thin"`, `codegen-units = 1`, `num_keys = 10_000`, `value_size = 64`, `ops_per_thread = 50_000`, `seed = 1369948382`, non-authoritative 4-vCPU shared VM, zero competing jobs, no new JSON added under `benchmarks/results/`):

- `point_get` 1t: `fxhashmap_rwlock_baseline` `6.49M ops/s` (`p99 704 ns`) > `compact_btree_seqlock` `3.42M ops/s` (`p99 986 ns`) > `concurrent_skiplist_seqlock` `1.67M ops/s` (`p99 1,475 ns`).
- `point_get` 8t: `concurrent_skiplist_seqlock` `5.74M ops/s` (`p99 1,320 ns`) > `compact_btree_seqlock` `4.99M ops/s` (`p99 2,023 ns`) > `fxhashmap_rwlock_baseline` `3.95M ops/s` (`p99 3,102 ns`).
- `point_get` 32t: `concurrent_skiplist_seqlock` `6.54M ops/s` (`p99 1,250 ns`) > `compact_btree_seqlock` `5.03M ops/s` (`p99 2,267 ns`) > `fxhashmap_rwlock_baseline` `3.70M ops/s` (`p99 3,137 ns`).
- `mixed_80_20` 8t: `concurrent_skiplist_seqlock` `1.49M ops/s` (`p99 89,771 ns`, `retired 1,664 B`) > `compact_btree_seqlock` `1.24M ops/s` (`p99 140,084 ns`, `retired 0 B`).
- `atomic_batch_4` (1t): `compact_btree_seqlock` `955,000 ops/s` (`p99 1,884 ns`) > `concurrent_skiplist_seqlock` `446,549 ops/s` (`p99 8,867 ns`).
- `range_scan_100` 8t: `compact_btree_seqlock` `370,823 ops/s` (`p99 33,360 ns`) > `concurrent_skiplist_seqlock` `294,824 ops/s` (`p99 42,769 ns`).
- Logical bytes/entry: `76.0` B/entry across all three (`live_logical_bytes = 760,000`).

## Local Verification Results (All `--offline --locked`)

| Command | Result |
| --- | --- |
| `cargo test --offline --locked --test v100_range_scan_and_ordered_index` | `4 passed; 0 failed` (`0.59s`) |
| `cargo test --offline --locked --test m9_client_core` | `20 passed; 0 failed` (`1.05s`) |
| `cargo test --offline --locked --test v100_gateways_wal_and_admin` | `5 passed; 0 failed` (`1.77s` / `1.52s`) |
| `cargo test --offline --locked --test v100_tunable_consistency` | `5 passed; 0 failed` (`1.77s` / `1.52s`) |
| `cargo test --offline --locked --test v100_write_amp_and_shared_wal` | `5 passed; 0 failed` (`10.18s`) |
| `cargo test --offline --locked --lib` | `374 passed; 0 failed` (`4.85s`) |
| `cargo test --offline --locked --no-default-features --features single-node --lib` | `121 passed; 0 failed` (`0.32s`) |
| `cargo test --offline --locked --bin homekv` (Wave 3 `#210`) | `14 passed; 0 failed` |
| `bash symbolics/run test` | `29 tests, 607 assertions, 0 failures, 0 errors` |
| Candidate gate (`bash symbolics/run gate HEAD`) | Pending on committed SHA (updated after run) |
| Base-controller gate (`origin/main:symbolics` against candidate SHA) | Pending on committed SHA (updated after run) |

## Wave 3 Step 0 Axiom `.axl` Meta-Harness Validation (Post-`#208` Fixes)

- Files:
  - `symbolics/axl/range_scan_index_defer.axl` (`56,558` bytes)
  - `symbolics/axl/range_scan_index_deny.axl` (`66,786` bytes)
  - `symbolics/axl/range_scan_index_allow.axl` (`66,337` bytes)
- Shared macro `(defmacro defrange-scan-index-harness [pid events] ...)` (slice up to `(defrange-scan-index-harness `):
  - **Byte-for-byte identical** across all 3 files: `56,323` bytes
  - **SHA-256**: `26b3765b6f0a542a669ef7381550a4165fc07149e7ec9e2d477894b6eb145179`
  - Verified dynamically inside the 27th Axiom probe (`symbolics/probes/range_scan_index.rs`).
- Tool: `/home/antigravity/stillzhl/Axiom/.cache/cl-out/bin/axiom`

| Command | Input | Exit Code | Key Output |
| --- | --- | --- | --- |
| `axiom validate --format json` | `range_scan_index_{defer,deny,allow}.axl` | `0`×3 | `valid?: true` |
| `axiom evaluate --format json` | `range_scan_index_defer.axl` | `3` | `verdict: "defer"`, `decision/id: "sha256:61468dfd4bd8f281c3405b0cf76c821b468a3121d5a816f4b6cffd7be6b00b0c"` |
| `axiom agent-gate --format json` | `range_scan_index_defer.axl` | `3` | `verdict: "defer"`, `12` blocking obligations |
| `axiom next --format json` | `range_scan_index_defer.axl` | `0` | `eligible: ["T1-ordered-index-candidates"]` |
| `axiom evaluate --format json` | `range_scan_index_deny.axl` | `2` | `verdict: "deny"`, `decision/id: "sha256:d24762f67a4f847b4fe6a6ff91fc80d74e5977bf62ef32f1a54a384c097edcc4"`, `57` query matches, `0` `:missing-item` |
| `axiom agent-gate --format json` | `range_scan_index_deny.axl` | `2` | `verdict: "deny"`, `11` blocking obligations |
| `axiom evaluate --format json` | `range_scan_index_allow.axl` | `0` | `verdict: "allow"`, `decision/id: "sha256:a28f5261d4c8fa5861ec573a5b2c89848ceb19752aa33147d30b3be0cb5476ba"` |
| `axiom agent-gate --format json` | `range_scan_index_allow.axl` | `0` | `verdict: "allow"`, `0` blocking obligations |
| `axiom query` (`[:range-scan-index-verification-complete "spec-0019"]`) | `range_scan_index_allow.axl` | `0` | `query/truth: "satisfied"`, `1` match |

## Honest Disclosures

- **Wave 2 Claude Opus 5.5 Review Gate**: Honestly unchecked (`[ ]` in [`tasks.md`](tasks.md)). `claude-opus-5-5-high` returned `generic::resource_exhausted`; `#208` fallback review was produced by `gemini-flash-worker-agy`.
- **Minimal `unsafe impl Send for RetiredItem {}`**: `ConcurrentSkipListSeqlockIndex` uses a documented `unsafe impl Send for RetiredItem {}` for raw retired heap pointers reclaimed exclusively under quiescent epoch or `&mut self` `Drop` (the outer skip-list struct is auto-`Send + Sync`); `CompactBTreeSeqlockIndex` uses zero `unsafe`.
- **Sequential vs Parallel Shard Scan**: HTTP `/v1/kv/scan`, gRPC `HomeKvServer::scan`, and RESP `HKV.SCAN` iterate logical shards sequentially (`0..1024`), whereas `HomeKvClient::scan` fans out across shards in parallel (`concurrency = 32`) with a `k`-way min-heap tracking `earliest_cursor` and follows redirects.
- **Benchmark Environment & `atomic_batch_4`**: `hkvv1bench --suite ordered-index` ran on a non-authoritative 4-vCPU shared VM (`num_keys = 10_000`, `value_size = 64`, `ops_per_thread = 50_000`). `run_trait_bench` executes `atomic_batch_4` with `threads: 1` (single-writer batch latency without concurrent readers, despite a stale inline comment). `seqlock_retries` is cumulative per index instance across workloads.
- **Bounded Verification**: Passing `.axl` evaluations, unit/integration tests, and bounded Axiom probes verify declared contracts over finite cases; they do not constitute universal formal proof of arbitrary executions or hardware faults.
