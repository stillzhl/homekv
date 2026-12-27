# Spec 0020 — Verification

- Status: Draft
- Requirements: [`requirements.md`](requirements.md)
- Design: [`design.md`](design.md)
- Tasks: [`tasks.md`](tasks.md)

## Review-Gate Status

- **Wave 1 (Spec + Axiom `.axl` Modeling First)**: Complete and machine-validated on branch `feat/spec-0020-tiered-sst-kvs-and-benchmarks` (branched from `origin/main` `d6a9e8c6b51f5f2f3453f34067382a48c80c8788`).
- **Wave 2 (Claude Opus 5.5 Review Gate)**: **PENDING / `[ ]` unchecked** in [`tasks.md`](tasks.md) (`c8-opus-rev` `#218` ran under `gemini-flash-worker-agy` after `claude-opus-5-5-high` hit `generic::resource_exhausted`). All 7 findings in `#218` were resolved in Step 0 before Wave 3A `src/` edits.
- **Wave 3A (`T1..T3` Implementation & `hkvv1bench` Suite Hooks)**: Complete and verified (`storage::sst_kvs` `5/5`, `cluster::actor` `24/24`, `homekv` CLI `1/1`, `--bins` + `--no-default-features --features single-node --lib` clean with `0` new warnings).
- **Wave 3B (`T4` `--release` Re-Benchmarking)**: Complete (`benchmarks/results/spec-0020/` 3 JSONs, `authoritative_performance_result: false`, `4` non-authoritative reasons, top-level `14` untouched, documented with honest disclosures in `docs/v1-benchmark-report.md` Section 5C and `docs/adr/0006` Addendum).
- **Wave 4 (`T5` Tests, 28th Probe, Dual Axiom Gates)**: Complete on commit `9a30e0e6ec1ff1e2ed5619a29720e21e76c498a0` (`tree 5055202162fe8a1b002679a76b9e6689d4108e75`): `tests/tiered_sst_kvs.rs` `3/3`, `bash symbolics/run test` `30/615/0/0`, candidate gate **`28/28 :allow` + `72/72` Z3**, unmodified `origin/main:symbolics` base-controller gate **`27/27 :allow` + `72/72` Z3**.

## Requirement-to-Verification Matrix

| Requirement | Verification Mechanism & Evidence | Status |
| --- | --- | --- |
| `REQ-TS-001` | `storage::sst_kvs` (`5/5`) + `tiered_sst_kvs` Axiom probe (`kv-sep-and-compaction-ok`, `gc-drains-l0-no-resurrect-ok`, `footer-53b-and-overflow-guard-ok`) | PASS |
| `REQ-TS-002` | `tests/tiered_sst_kvs.rs` `hkvwal_zero_mutation_r3_corruption_matrix` (`14` cases, zero bytes mutated, `exit 0`/`2`) + `tiered_sst_kvs` probe (`r3-integrity-zero-mut-ok`) | PASS |
| `REQ-TS-003` | `storage::sst_kvs::tests::r3_integrity_and_tiered_kv_eviction_hydration` + `tests/tiered_sst_kvs.rs` (`pread` fail-closed) + `tiered_sst_kvs` probe (`cold-eviction-hydration-ok`) | PASS |
| `REQ-TS-004` | `cluster::actor` (`24/24`, incl. `tellus` `PerStream`/`SharedLog` contracts, `RECONFIG_TAG_ONLY`/`RECONFIG_TAG_WITH_SNAPSHOT`, compaction via `MANIFEST.next_seq_no`, auto-detect, mixed refusal) + `homekv` CLI unit & binary tests | PASS |
| `REQ-TS-005` | 3 `--release` JSONs under `benchmarks/results/spec-0020/`: `v1-phase123-actor-write-amp-and-rss.json` (`sha256:f3695b047079d25be9410a9ec240b6d77fc2f9cdd6412b1d5dc30cdc8869fe88`), `v1-phase123-cluster-scaling.json` (`sha256:9dabc31703b68d92acba7cdbad965f453f22aa1f533a82f6dc15714e9e17ec47`), `v1-phase123-range-scan-and-index.json` (`sha256:e6567f6ffeb17b301b8a322741b8215f5993a8ed8ad7818a37c3de5a0025f210`); honest disclosures in Section 5C & ADR 0006 Addendum | PASS |
| `REQ-TS-006` | `Cargo.lock == 330`, `0` `parking_lot`, `src/data_model.rs` & `src/raft.rs` `0` diff, metrics `24/24/33/61/31`, `docs/roadmap.md` `6`× `— \`Verified\``, `4` pinned SHA-1s, `VoprBugMutation::ALL.len() == 6`, `0` non-comment `println!`/`eprintln!` in `homekv.rs`/`resp_gateway.rs`, **`27/27 :allow` base gate** (`controller bdef2d9f...`, `observations 339`, `theorems 55`, `controls 17`) + **`28/28 :allow` candidate gate** (`controller 921d88e7...`, `observations 341`, `theorems 55`, `controls 17`) | PASS |

## Step 0 Axiom `.axl` Meta-Harness Validation (Post-`#218` Hardening)

- Files:
  - `symbolics/axl/tiered_sst_kvs_defer.axl` (`50,158` bytes)
  - `symbolics/axl/tiered_sst_kvs_deny.axl` (`60,925` bytes)
  - `symbolics/axl/tiered_sst_kvs_allow.axl` (`58,208` bytes)
- Shared macro `(defmacro deftiered-sst-kvs-harness [pid events] ...)` (exact byte parity up to `(deftiered-sst-kvs-harness `):
  - **Byte-for-byte identical** across all 3 files: `49,929` bytes
  - **SHA-256**: `221f2861a7fcab225994a9bfefc527d085ed9810af50299e019bb319b684eb26`
- Tool: `/home/antigravity/stillzhl/Axiom/.cache/cl-out/bin/axiom`

| Command | Input | Exit Code | Key Output |
| --- | --- | --- | --- |
| `axiom validate --format json` | `tiered_sst_kvs_{defer,deny,allow}.axl` | `0`×3 | `valid?: true` |
| `axiom evaluate --format json` | `tiered_sst_kvs_defer.axl` | `3` | `verdict: "defer"`, `decision/id: "sha256:d4cdea12761d34c4e174133e734747aaf7cb7bd0c892502a6a6c71d32e43c3d6"`, `quarantined: 1` |
| `axiom agent-gate --format json` | `tiered_sst_kvs_defer.axl` | `3` | `verdict: "defer"`, `11` blocking obligations (`ob-tiered-sst-kvs-suite`, 5 invariants, Horn goal, `fm-ts-0..3`) |
| `axiom status --format json` | `tiered_sst_kvs_defer.axl` | `0` | `5/5` tasks `defer`, `5` missing observations |
| `axiom next --format json` | `tiered_sst_kvs_defer.axl` | `0` | `eligible: ["T1-sst-kvs-storage-engine"]`, `waiting: [T2, T3, T4, T5]` |
| `axiom evaluate --format json` | `tiered_sst_kvs_deny.axl` | `2` | `verdict: "deny"`, `decision/id: "sha256:f6ab7b8f2be0a8d6cf3992ed8715bd2abeac9aae31b9a7ac2b3b35b6bb442b6e"`, `5` counterexamples |
| `axiom agent-gate --format json` | `tiered_sst_kvs_deny.axl` | `2` | `verdict: "deny"`, `10` blocking obligations |
| `axiom query` (all 5 violation predicates) | `tiered_sst_kvs_deny.axl` | `0`×5 | `61` total concrete proof-tree matches (`9 + 18 + 10 + 9 + 15`), `0` `:missing-item`, `0` `:duplicate-conflicting-id` |
| `axiom evaluate --format json` | `tiered_sst_kvs_allow.axl` | `0` | `verdict: "allow"`, `decision/id: "sha256:9050decde4d965bb1407f094687eb89d2362bf630aee1250c1280b9aa8a2998f"` |
| `axiom agent-gate --format json` | `tiered_sst_kvs_allow.axl` | `0` | `verdict: "allow"`, `0` blocking obligations |
| `axiom query` (`[:tiered-sst-kvs-verification-complete "spec-0020"]`) | `tiered_sst_kvs_allow.axl` | `0` | `query/truth: "satisfied"` |

## Honest Disclosures

- **Base-Controller JSON Count Compatibility**: `origin/main` `symbolics/models/{actor_write_amp,range_scan_index}.axl` assert exact equality `[:= :bench-jsons-count 14]` via non-recursive `fs::read_dir("benchmarks/results")`. Placing Spec 0020's 3 new JSON artifacts under `benchmarks/results/spec-0020/` preserves `benchmarks/results/*.json == 14` so the unmodified base-controller gate passes `27/27 :allow`.
- **`BlobPtr` Serialized Size**: `segment_id: u64` (`8 B`) + `offset: u64` (`8 B`) + `value_len: u32` (`4 B`) + `value_xxh3: u64` (`8 B`) = `28 B` serialized (`32 B` C-aligned in memory on 64-bit targets).
- **Bounded Verification**: Passing Axiom `.axl` evaluations, unit/integration tests, and bounded probes verify declared contracts over observed finite traces; they do not establish universal formal proof of arbitrary executions or hardware faults.
