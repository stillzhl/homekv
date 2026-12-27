# Spec 0020 — Tasks

- Status: Draft
- Requirements: [`requirements.md`](requirements.md)
- Design: [`design.md`](design.md)
- Verification: [`verification.md`](verification.md)

Implementation follows the exact 5-task DAG declared in `deftiered-sst-kvs-harness` (`symbolics/axl/tiered_sst_kvs_{defer,deny,allow}.axl`, macro SHA-256 recorded in [`verification.md`](verification.md)):

```text
T1-sst-kvs-storage-engine
  └──> T2-actor-checkpoint-engine-integration
         ├──> T3-hkvwal-sst-kvs-inspector ───────────────────────┐
         └──> T4-comparative-release-benchmarks-and-docs ────────┴──> T5-tests-and-axiom-gate
```

## Pre-Implementation Gate (Wave 1 Specs & `.axl` -> Wave 2 Review)

- [x] Author Spec 0020 normative docs (`requirements.md`, `design.md`, `tasks.md`, `verification.md`).
- [x] Author and machine-validate `symbolics/axl/tiered_sst_kvs_{defer,deny,allow}.axl` with byte-identical `deftiered-sst-kvs-harness` macro, 5 `:required-observations`, 5 violation predicates, pairwise duplicate-conflict rules, fault matrix (`fm-ts-0..3`), quarantined `:claim-asserted`, explicit 5-task DAG, and `:horn-goal [:tiered-sst-kvs-verification-complete "spec-0020"]`.
- [ ] **Claude Opus 5.5 Review Gate (Wave 2)**: Remains unchecked pending strict **Claude Opus 5.5** sign-off (`c8-opus-rev` `#218` ran under `gemini-flash-worker-agy` after `claude-opus-5-5-high` hit `generic::resource_exhausted`; all `#218` spec/AXL findings resolved in Step 0 before Wave 3A `src/` edits).

## Implementation DAG (`T1 -> T2 -> {T3, T4} -> T5`)

### 1. `T1-sst-kvs-storage-engine` (`depends-on: []`)
- [x] **Requirements**: `REQ-TS-001`, `REQ-TS-002`, `REQ-TS-003`, `REQ-TS-006`
- **Scope**: `src/storage/sst_kvs.rs`, `src/storage/mod.rs`
- **Obligations**: `ob-kv-sep-and-compaction-sound`, `ob-cold-eviction-hydration-exact`
- **Checklist**:
  - [x] Implement `BlobLog` (`blobs/blob_<seg:016x>.log`, `MAGIC b"HKVBLB01"`, `20 B` framed header, pre-allocation `MAX_BLOB_BODY_BYTES` guard, `28 B` serialized `BlobPtr`, lock-free Unix `FileExt::read_at` positional `pread` with `Mutex<File>` fallback, full magic/CRC/key/len/`value_xxh3` verification).
  - [x] Implement `SstTable` (`sst/sst_<id:016x>.sst`, `MAGIC b"HKVSST01"` prefix + fixed `53 B` checksummed footer, `4 KiB`-target sorted data blocks, `Inline`/`Separated`/`Tombstone` tags, `< threshold` & rich/scalar always inline, sparse block index, `10 bits/key` XXH3 double-hashed Bloom filter, per-block/index/Bloom `XXH3-64`).
  - [x] Implement `MANIFEST` (`MAGIC b"HKVMNF01"`, atomic `MANIFEST.tmp -> sync_all -> rename -> sync_dir`), `L0 -> L1` k-way merge compaction preserving unchanged `BlobPtr` references verbatim (`0` blob bytes rewritten), bottom-most tombstone drop, and sealed-segment-only `< 50%` live-ratio Blob GC draining `L0 -> L1` first (commit updated `MANIFEST` before unlinking).
  - [x] Implement R3 recovery distinguishing EOF torn tails on the newest unreferenced active blob segment from corruption in `MANIFEST`, SSTs, sealed blob segments, referenced blobs, symlinks, non-UTF-8, uppercase hex, and unexpected entries.
  - [x] Implement `TieredKvEngine` with `hot_memory_budget_bytes` evicting only clean/flushed `Bytes >= kv_sep_threshold_bytes` while preserving `version`/`expires_at_ms`/`stamp` (TTL expiry skips `pread`, post-evict `PUT`/`DEL` clears `committed_ptr`) and hydrating transparently via positional `pread` (fail-closed on corruption).
  - [x] Export from `src/storage/mod.rs` with zero new crates (`Cargo.lock == 330`, `0` `parking_lot`) and zero `tellus` feature coupling (`--no-default-features --features single-node`).

### 2. `T2-actor-checkpoint-engine-integration` (`depends-on: ["T1-sst-kvs-storage-engine"]`)
- [x] **Requirements**: `REQ-TS-004`, `REQ-TS-006`
- **Scope**: `src/cluster/actor/persistence.rs`, `src/cluster/actor/mod.rs`, `src/bin/homekv.rs`
- **Obligations**: `ob-kv-sep-and-compaction-sound`, `ob-cold-eviction-hydration-exact`
- **Checklist**:
  - [x] Add `ActorCheckpointEngine { AtomicSnapshot, TieredSstKvs { kv_sep_threshold_bytes, l0_compaction_trigger, hot_memory_budget_bytes } }` on `ActorWalConfig` (default `PerStream` + `AtomicSnapshot` in `ActorWalConfig::new`).
  - [x] Integrate per-stream `sst_kvs/` directory inside `ActorWalStore::save`/`load` with auto-detection on `open()`, mixed `snapshot.dat` + `sst_kvs/` refusal, `TieredSstKvs`-over-`snapshot.dat` refusal, `PerStream` & `SharedLog` coexistence, lossless `ShardDurableSnapshot` + `RECONFIG_TAG_ONLY`/`RECONFIG_TAG_WITH_SNAPSHOT` + raw fallback round-trip, WAL compaction via `sst_kvs/MANIFEST.next_seq_no`, and delta-based `0` blob rewrite for unchanged large `rep.entries` values (`linearizable_keys` stays in `MANIFEST.snapshot_meta_bytes`, disclosed for Spec 0021).
  - [x] Add CLI flags `--actor_checkpoint_engine`, `--actor_kv_sep_threshold_bytes`, and `--actor_hot_memory_budget_bytes` with `validate_actor_checkpoint_options` called in `main()` and `run_actor()` failing closed on invalid combinations without altering `validate_actor_cli_options`.
  - [x] Preserve fixed metrics cardinality (`24`/`24`/`33`/`61`/`31`) and `0` non-comment `println!`/`eprintln!` in `src/bin/homekv.rs`.

### 3. `T3-hkvwal-sst-kvs-inspector` (`depends-on: ["T2-actor-checkpoint-engine-integration"]`)
- [x] **Requirements**: `REQ-TS-002`, `REQ-TS-004`
- **Scope**: `src/cluster/actor/wal_inspect.rs`, `src/bin/hkvwal.rs`
- **Obligations**: `ob-sst-blob-integrity-fail-closed`, `fm-ts-0`, `fm-ts-1`, `fm-ts-2`, `fm-ts-3`
- **Checklist**:
  - [x] Extend `looks_like_actor_dir` (`src/bin/hkvwal.rs`) and `looks_like_actor_wal_dir` (`src/cluster/actor/wal_inspect.rs`) to detect `sst_kvs/`, `MANIFEST` (`HKVMNF01`), `sst_*.sst` (`HKVSST01`), and `blob_*.log` (`HKVBLB01`).
  - [x] Add `SstKvsInspectReport` verification to `inspect_actor_wal_dir` / `inspect_actor_stream_dir` / `inspect_shared_wal_root` strictly read-only (`0` writes/truncations/unlinks).
  - [x] Verify exit `0` for `ok` and newest unreferenced blob EOF `torn_tail`, and exit `2` on `verify` for `MANIFEST`/SST/index/Bloom/footer/missing/referenced-blob/sealed-blob corruption, oversize header, symlink, non-UTF-8, uppercase hex, unexpected entries, or mixed `snapshot.dat` + `sst_kvs/`.

### 4. `T4-comparative-release-benchmarks-and-docs` (`depends-on: ["T2-actor-checkpoint-engine-integration"]`)
- [x] **Requirements**: `REQ-TS-005`, `REQ-TS-006`
- **Scope**: `src/bin/hkvv1bench.rs`, `benchmarks/results/spec-0020/`, `docs/v1-benchmark-report.md`, `docs/adr/0006-v1-hot-path-and-rust-evaluation.md`, `README.md`, `CHANGELOG.md`
- **Obligations**: `ob-benchmarks-non-auth-and-rss-bounded`
- **Checklist**:
  - [x] Add `hkvv1bench` support for Spec 0020 `--release` comparative suites (`phase123-write-amp` with `500,000` overwrites, `phase123-cluster-scaling`, `phase123-range-scan`).
  - [x] Generate the 3 new JSON artifacts under `benchmarks/results/spec-0020/` (`authoritative_performance_result: false`, `4` `host.non_authoritative_reasons`), leaving all 14 existing top-level `benchmarks/results/*.json` untouched.
  - [x] Record exact SHA-256 digests and honest measured results in `docs/v1-benchmark-report.md` Section 5C (including honest disclosure of `strong`-mode `linearizable_keys` staying in `MANIFEST.snapshot_meta_bytes` -> `sst=0/blob=0`, `+1.62 GiB` RSS delta on `actor-wal-tiered-sst-kvs` `v1024`, `+1.34 GiB` (`+1,370.2 MiB`) on `actor-strong-mem` `v1024`, `http_kv_scan` `4.14 ops/s` cross-node scatter-gather on `strong`, and omitted Redis/Valkey `50k`-key write-amp preload failure).
  - [x] Append `Spec 0018–0020 Addendum` to `docs/adr/0006-v1-hot-path-and-rust-evaluation.md` preserving all Spec 0017 Addendum strings verbatim; update `README.md` and `CHANGELOG.md`; leave `docs/roadmap.md` untouched (`6`× `— \`Verified\``).

### 5. `T5-tests-and-axiom-gate` (`depends-on: ["T3-hkvwal-sst-kvs-inspector", "T4-comparative-release-benchmarks-and-docs"]`)
- [x] **Requirements**: `REQ-TS-001`, `REQ-TS-002`, `REQ-TS-003`, `REQ-TS-004`, `REQ-TS-005`, `REQ-TS-006`
- **Scope**: `tests/`, `symbolics/models/`, `symbolics/probes/`, `symbolics/axl/`, `symbolics/models.lisp`, `symbolics/probe`, `symbolics/tests/`, `symbolics/README.md`, `specs/0020-tiered-sst-kvs-and-benchmarks/`
- **Obligations**: `ob-tiered-sst-kvs-suite`, `ob-repo-compat-boundary`, `ob-tiered-sst-kvs-verification-complete`
- **Checklist**:
  - [x] Add integration test suite (`tests/tiered_sst_kvs.rs`) covering `hkvwal` zero-mutation R3 matrix (`exit 0`/`2`), `homekv` CLI fail-closed validation, snapshot-ahead refusal, and corrupt `pread` fail-closed alongside unit/contract suites in `sst_kvs.rs`, `persistence.rs`, and `homekv.rs`.
  - [x] Register 28th bounded Axiom model & probe (`tiered_sst_kvs`).
  - [x] Run `bash symbolics/run test` (`30` tests / `615` assertions / `0` failures), candidate gate (`28/28 :allow`, `72/72` Z3 on `9a30e0e6ec1ff1e2ed5619a29720e21e76c498a0`), and unmodified base-controller gate (`origin/main:symbolics`, `27/27 :allow`, `72/72` Z3 on `9a30e0e6ec1ff1e2ed5619a29720e21e76c498a0`).
  - [x] Update [`verification.md`](verification.md) with final gate outputs and task status (Wave 2 Claude Opus 5.5 review checkbox remains honestly unchecked).
