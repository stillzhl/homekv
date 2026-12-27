# Spec 0020 — Verification

- Status: Draft
- Requirements: [`requirements.md`](requirements.md)
- Design: [`design.md`](design.md)
- Tasks: [`tasks.md`](tasks.md)

## Review-Gate Status

- **Wave 1 (Spec + Axiom `.axl` Modeling First)**: Complete and machine-validated on branch `feat/spec-0020-tiered-sst-kvs-and-benchmarks` (branched from `origin/main` `d6a9e8c6b51f5f2f3453f34067382a48c80c8788`).
- **Wave 2 (Claude Opus 5.5 Review Gate)**: **PENDING / `[ ]` unchecked** in [`tasks.md`](tasks.md) (`c8-opus-rev` `#218` ran under `gemini-flash-worker-agy` after `claude-opus-5-5-high` hit `generic::resource_exhausted`). All 7 findings in `#218` were resolved in Step 0 before Wave 3A `src/` edits.
- **Wave 3A (`T1..T3` Implementation & `hkvv1bench` Suite Hooks)**: In progress.
- **Wave 3B (`T4` `--release` Re-Benchmarking) & Wave 4 (`T5` Tests, 28th Probe, Dual Axiom Gates & PR)**: Not started.

## Requirement-to-Verification Matrix

| Requirement | Planned Verification Mechanism | Status |
| --- | --- | --- |
| `REQ-TS-001` | `storage::sst_kvs` unit/integration tests (`BlobLog` `HKVBLB01`, `SstTable` `HKVSST01` `53 B` footer, `10 bits/key` Bloom, `MANIFEST` `HKVMNF01`, `0` blob rewrite on `L0 -> L1` merge compaction, `< 50%` sealed-segment GC draining `L0 -> L1` first, single-source `live_bytes`, atomic commit before unlink) | PENDING |
| `REQ-TS-002` | R3 recovery & corruption tests (`MANIFEST`/SST-block/index/Bloom/footer/referenced-blob bitflips, missing SST/blob, duplicate/misordered SST keys, referenced-blob truncation, sealed-blob torn tail, oversize header pre-alloc reject, symlink/uppercase/non-UTF-8/unexpected, mixed `snapshot.dat` + `sst_kvs/`, `next_seq_no > recovered_head`, newest unreferenced blob EOF torn tail) | PENDING |
| `REQ-TS-003` | `TieredKvEngine` tests (clean-only eviction, `< threshold` & rich types kept hot, `version`/`expires_at_ms`/`stamp` preserved, TTL expiry without `pread`, post-evict `PUT`/`DEL` clears `committed_ptr`, point `GET` & ordered `SCAN` positional `pread` hydration with fd pinning, corrupt `pread` fail-closed) | PENDING |
| `REQ-TS-004` | `ActorWalStore` (`PerStream` & `SharedLog` + `TieredSstKvs` + compaction + auto-detect + `TieredSstKvs` fails closed on `snapshot.dat` + `AtomicSnapshot` default compat + raw fallback mode flag + `RECONFIG_TAG_ONLY`/`RECONFIG_TAG_WITH_SNAPSHOT`), CLI option unit tests + `main()` validation, zero-mutation `hkvwal --engine actor inspect|verify` (`exit 0` vs `exit 2`, byte-for-byte unchanged dir hash) | PENDING |
| `REQ-TS-005` | 3 fresh `--release` artifacts under `benchmarks/results/spec-0020/` (`authoritative_performance_result: false`, non-empty `host.non_authoritative_reasons`, exact SHA-256 digests in `docs/v1-benchmark-report.md`, `14` prior top-level JSONs untouched, Spec 0018–0020 Addendum in `ADR 0006` keeping Spec 0017 strings intact) | PENDING |
| `REQ-TS-006` | `Cargo.lock == 330`, `0` `parking_lot`, `src/data_model.rs` & `src/raft.rs` `0` diff, `src/client.rs` & `src/raft_data_plane.rs` exact `architecture.edn` import sets, metrics `24/24/33/61/31`, `docs/roadmap.md` `6`× `— \`Verified\``, `4` pinned SHA-1s, `VoprBugMutation::ALL.len() == 6`, `0` non-comment `println!`/`eprintln!` in `homekv.rs`/`resp_gateway.rs`, `27/27 :allow` base gate + `28/28 :allow` candidate gate + `72/72` Z3 | PENDING |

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
