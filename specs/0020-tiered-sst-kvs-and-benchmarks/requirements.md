# Spec 0020 — Requirements

- Status: Draft
- Scope: Pluggable tiered KV-separated `BlobLog` + `SstTable` incremental checkpoint and cold-storage engine (`src/storage/sst_kvs.rs`), `ActorWalStore` integration (`ActorCheckpointEngine::{AtomicSnapshot, TieredSstKvs}`), zero-mutation `hkvwal --engine actor inspect|verify` support, `homekv` CLI flags, full `--release` comparative re-benchmarking (`benchmarks/results/spec-0020/`), and preservation of all Spec 0001–0019 guarantees and 27 base-controller probes.
- Companion Docs: [`design.md`](design.md), [`tasks.md`](tasks.md), [`verification.md`](verification.md)
- Axiom Meta-Harness: `symbolics/axl/tiered_sst_kvs_{defer,deny,allow}.axl`

## Overview

HomeKV `v1.0.0` (`origin/main` at `d6a9e8c6b51f5f2f3453f34067382a48c80c8788`, including Spec 0018 PR #151 `SharedLog` group-commit WAL and Spec 0019 PR #153 ordered range scan & `ADR 0004` index candidates) still has two storage-layer limitations on disk-backed `cluster-actor` nodes:

1. **Monolithic Snapshot Rewrite Amplification**: `ActorWalStore::save` rewrites the entire `snapshot.dat` (`MAGIC b"HKVASN01"`) on every periodic checkpoint, re-serializing and rewriting large unchanged `DataValue::Bytes` payloads alongside tiny hot keys and metadata.
2. **Unbounded Hot RAM for Large Values**: All persisted `DataValue::Bytes` payloads remain resident in heap RAM even when cold and cleanly flushed to durable storage, preventing operators from bounding hot value memory via positional `pread` cold-value hydration.

Additionally, after Specs 0018 (`SharedLog`) and 0019 (`ordered-index` & `ShardScan`), the repository needs a fresh full `--release` comparative benchmark suite under consistent non-authoritative disclosures.

Spec 0020 delivers a pluggable, zero-new-crate (`std` + existing `xxhash-rust`, `bincode`, `serde_derive`) WiscKey-style KV-separated `BlobLog` + `SstTable` engine (`src/storage/sst_kvs.rs`), integrates it opt-in behind `ActorCheckpointEngine::TieredSstKvs` while preserving `ActorWalConfig::new` defaults (`PerStream` + `AtomicSnapshot`), extends offline read-only `hkvwal` inspection, adds `--release` comparative re-benchmarking, and preserves every Spec 0001–0019 invariant.

## Normative Requirements

### `REQ-TS-001` — KV-Separated `BlobLog` + `SstTable` Incremental Checkpoints & Compaction
- Implement `src/storage/sst_kvs.rs` (exported via `src/storage/mod.rs`) with **zero** new external crates (`Cargo.lock == 330`, `0` `parking_lot`) and **zero** `tellus` / `cluster-actor` feature coupling so `--no-default-features --features single-node` continues to build cleanly.
- **`BlobLog` (`blobs/blob_<seg:016x>.log`, `MAGIC b"HKVBLB01"`)**:
  - Frame every blob record with a `20 B` header `MAGIC (8B) | BODY_LEN (u32 LE) | XXH3_64 (u64 LE)` followed by `(key_len, key_bytes, version_or_stamp, value_len, value_bytes)`, rejecting `body_len == 0 || body_len > MAX_BLOB_BODY_BYTES` before allocation.
  - Return `BlobPtr { segment_id: u64, offset: u64, value_len: u32, value_xxh3: u64 }` (`28 B` serialized logical pointer; `32 B` C-aligned in-memory).
  - Read blobs via lock-free positional `pread` (`std::os::unix::fs::FileExt::read_at` on Unix, `Mutex<File>` `Seek + Read` fallback otherwise), verifying magic, length bounds, frame `XXH3-64`, key match, `value_len` match, and `value_xxh3` fail-closed on every read.
- **`SstTable` (`sst/sst_<id:016x>.sst`, `MAGIC b"HKVSST01"`)**:
  - Write immutable sorted `4 KiB`-target data blocks containing `(key, entry_meta, Inline(bytes) | Separated(BlobPtr) | Tombstone)`.
  - Inline `DataValue::Bytes` with `len < kv_sep_threshold_bytes` (default `128 B`) and **all** non-`Bytes` variants (`Int64`, `Hash`, `List`, `Set`, `ZSet`); separate `DataValue::Bytes` with `len >= kv_sep_threshold_bytes` once into `BlobLog` referenced by `BlobPtr`.
  - Include a sparse block index (`first_key`, `block_offset`, `block_len`), a `10 bits/key` XXH3 double-hashed Bloom filter (`k = 7` probes, `1 <= bit_len <= MAX_BLOOM_BITS`) for `O(1)` negative lookups, per-block/index/Bloom `XXH3-64` checksums, an `8 B` leading `HKVSST01` file-prefix magic, and a fixed `53 B` checksummed footer.
- **`MANIFEST` (`MANIFEST`, `MAGIC b"HKVMNF01"`) & `L0 -> L1` Compaction + Blob GC**:
  - Track active `L0` and `L1` SST metadata (`sst_id`, `level`, `min_key`, `max_key`, `stream_slot`, `entry_count`, `file_size`, `file_xxh3`, `next_seq_no`), snapshot metadata bytes, and `blob_segments` (`total_bytes`, `live_bytes`, `acked_tail_offset`).
  - Commit every checkpoint, compaction, and GC strictly via `MANIFEST.tmp -> sync_all -> rename("MANIFEST.tmp", "MANIFEST") -> sync_dir` **before** unlinking any superseded SST or GC'd blob segment.
  - When `L0` reaches `l0_compaction_trigger` (default `4`), perform k-way merge compaction into `L1`, **preserving unchanged `BlobPtr` references verbatim (`0` blob bytes rewritten / `1x` blob write amplification for unchanged `>= kv_sep_threshold_bytes` values)** and dropping tombstones only when no older overlapping `L1` SST remains.
  - Derive `blob_segments[seg].live_bytes` from the single-source-of-truth winning live `BlobPtr` set across active `MANIFEST` SSTs (preventing double-decrementing).
  - GC **only sealed non-newest** blob segments (`seg < active_blob_seg`) once `live_bytes * 2 < total_bytes` (`< 50%` live ratio): drain `L0 -> L1` first (or rewrite only currently-winning entries into a new highest-`sst_id` SST and atomically retire superseded SSTs), rewrite only still-live verified blobs into a new segment, and commit updated SSTs + `MANIFEST` atomically before unlinking the old segment so deleted/overwritten keys can never resurrect.

### `REQ-TS-002` — R3 Recovery & Fail-Closed Corruption Detection
- Distinguish **torn tails** from **corruption** during recovery (`open()`) and read-only inspection:
  - **Torn tail (`TornTail`)**: truncated header prefix (`HKVBLB01[..len]`) or incomplete body strictly at EOF of the **newest** active blob segment beyond all offsets referenced by committed `MANIFEST` SST `BlobPtr`s. On `open()`, truncate back to the last valid frame boundary and `sync_all`.
  - **Corruption (`Corrupt`)**: fail closed on any bitflip/truncation/bad-magic/oversize-header in `MANIFEST`, any `SstTable` data block/index/Bloom/footer, any missing SST referenced by `MANIFEST`, **any** corrupt/truncated/missing blob referenced by a committed `MANIFEST` SST `BlobPtr` (even in the newest blob segment), any torn tail in a sealed non-newest blob segment, duplicate/misordered SST keys, symlinks inside the tree, non-UTF-8 entries, unexpected files/dirs, uppercase hex filenames (`SST_*.sst`, `BLOB_*.log`), `sst_kvs.manifest.next_seq_no > recovered_head`, or mixed `snapshot.dat` + `sst_kvs/` inside the same stream directory.
- Pre-allocation & bounds guards: reject oversize header lengths (`> MAX_BLOB_BODY_BYTES` / `> MAX_FRAME_BODY_BYTES`), footer offset invariant violations, `bit_len == 0 || bit_len > MAX_BLOOM_BITS`, and `u64` offset overflows (`checked_add`) **before** allocating buffers; sequentially validate blob-frame boundaries so every `BlobPtr.offset` starts a real frame.

### `REQ-TS-003` — Memory-Budget Cold-Value Eviction & Positional `pread` Hydration
- Provide `TieredKvEngine` supporting configurable `kv_sep_threshold_bytes: usize` (default `128`, `>= 1`) and `hot_memory_budget_bytes: Option<usize>` (default `None`, `!= Some(0)`).
- Track `hot_bytes_payload` across heap `DataValue::Bytes` payloads; when above budget, evict **only clean, durably flushed** `DataValue::Bytes` entries with `len >= kv_sep_threshold_bytes` that hold a committed `BlobPtr` in `MANIFEST`.
- **Never** evict dirty/unflushed entries, values `< kv_sep_threshold_bytes`, or non-`Bytes` variants (`Int64`, `Hash`, `List`, `Set`, `ZSet`).
- On `PUT`/`DEL`, clear `committed_ptr = None`, mark `dirty = true`, and adjust `hot_bytes_payload` only when replacing/removing `Hot(Bytes)` (never `ColdBlob`); pin open segment `Arc<File>` handles during `pread` so GC unlink cannot race hydration.
- Preserve `key`, `version`, `expires_at_ms`, and `stamp` verbatim in RAM when a payload is evicted to `ColdBlob`.
- Hydrate evicted values transparently via positional `pread` on point `GET` and ordered `SCAN`, respecting TTL expiry (`as_of_ts_ms >= exp` without issuing `pread`) and **failing closed** on any checksum/key/length mismatch (never returning `None` or corrupted bytes silently).

### `REQ-TS-004` — Pluggable `ActorCheckpointEngine`, CLI Flags & Zero-Mutation `hkvwal`
- Add `ActorCheckpointEngine { AtomicSnapshot, TieredSstKvs { kv_sep_threshold_bytes: usize, l0_compaction_trigger: usize, hot_memory_budget_bytes: Option<usize> } }` to `ActorWalConfig` (exported from `src/cluster/actor/mod.rs`).
- **`ActorWalConfig::new(dir)` MUST default to `ActorWalLayout::PerStream` and `ActorCheckpointEngine::AtomicSnapshot`** so all existing `snapshot.dat` probes (including `symbolics/probes/actor_cluster.rs:764` and `symbolics/probes/actor_write_amp.rs:653`) remain 100% green.
- Auto-detect existing `sst_kvs/` inside a stream directory on `ActorWalStore::open` even when opened with default `AtomicSnapshot` config (mirroring Spec 0018 `SharedLog` auto-detection); fail closed when opening an existing `snapshot.dat` stream with `TieredSstKvs` config; refuse mixed `snapshot.dat` + `sst_kvs/` fail-closed.
- Support both `PerStream` + `TieredSstKvs` and `SharedLog` + `TieredSstKvs` (including WAL segment compaction in `compact_before_snapshot` and `compact_shared_sealed_segments`, `recover_shared_wal_root`, `allocate_stream_dir`, and `recover_stream_dir`) while keeping `ActorWalStore` 100% compatible with `tellus::SnapshotStore::{save, load}` (lossless round-trip of `ShardDurableSnapshot`, `ShardReplicaSnapshot`, `RECONFIG_TAG_ONLY = 1`, `RECONFIG_TAG_WITH_SNAPSHOT = 2`, raw legacy `ShardReplicaSnapshot`, and arbitrary non-shard `tellus` contract payloads via explicit mode flag in `snapshot_meta_bytes`).
- Compute incremental deltas against the per-stream committed index inside `save()` so unchanged `>= kv_sep_threshold_bytes` values incur **`0` blob bytes rewritten**.
- Add CLI flags on `src/bin/homekv.rs` without altering `validate_actor_cli_options`'s signature, and call `validate_actor_checkpoint_options(&opt)?` inside `main()` before initializing logs or binding ports:
  - `--actor_checkpoint_engine {snapshot,tiered-sst-kvs}` (default `snapshot`; fail-closed without `--actor_data_dir`, with `--actor_ephemeral_memory`, with `--placement`, or in `single`/`raft` mode).
  - `--actor_kv_sep_threshold_bytes <BYTES>` (default `128`; fail-closed if `0`, without `tiered-sst-kvs`, or non-`actor`/ephemeral/`--placement`).
  - `--actor_hot_memory_budget_bytes <BYTES>` (optional; fail-closed if `0`, without `tiered-sst-kvs`, or non-`actor`/ephemeral/`--placement`).
- Extend `hkvwal --engine actor inspect|verify` (`src/cluster/actor/wal_inspect.rs` and `src/bin/hkvwal.rs` `looks_like_actor_dir`) to inspect direct `sst_kvs/` dirs as well as `PerStream`/`SharedLog` streams containing `sst_kvs/` (`MANIFEST`, `sst_*.sst`, and `blob_*.log`) strictly **read-only (`0` bytes mutated)**:
  - `*.tmp` inside `sst_kvs/`, `sst/`, `blobs/` are reported in `staging_files` (exit `0`).
  - Exit `0` for `status: "ok"` and newest unreferenced blob EOF `status: "torn_tail"` (and `inspect` always exits `0`).
  - Exit `2` on `verify` for `status: "corrupt"` (bitflip/truncation/missing in `MANIFEST`/SST/referenced-blob/sealed-blob, duplicate/misordered SST keys, `sst_kvs.manifest.next_seq_no > recovered_head`, symlink, non-UTF-8, uppercase hex, unexpected entry, oversize header, mixed `snapshot.dat` + `sst_kvs/`).

### `REQ-TS-005` — Full `--release` Comparative Re-Benchmarking & Honest Disclosures
- Produce **3 new** non-authoritative `--release` JSON benchmark artifacts via `src/bin/hkvv1bench.rs` under `benchmarks/results/spec-0020/` (subdirectory chosen specifically to preserve top-level `benchmarks/results/*.json == 14` required by unmodified `origin/main:symbolics` base-controller probes `actor_write_amp.axl:21,38` and `range_scan_index.axl:16,59`; see [`design.md`](design.md#base-controller-json-count-compatibility)):
  - `benchmarks/results/spec-0020/v1-phase123-actor-write-amp-and-rss.json`
  - `benchmarks/results/spec-0020/v1-phase123-cluster-scaling.json`
  - `benchmarks/results/spec-0020/v1-phase123-range-scan-and-index.json`
- Every new JSON MUST record `authoritative_performance_result: false`, non-empty `host.non_authoritative_reasons`, and its exact SHA-256 digest in [`docs/v1-benchmark-report.md`](../../docs/v1-benchmark-report.md).
- Leave **all 14** existing top-level `benchmarks/results/*.json` files completely untouched (`0` diff bytes).
- Disclose honestly: bounded `O(keys)` RSS delta across `500,000` overwrites (target `<= 15%` steady-state growth after warmup), blob rewrite amplification (`<= 1.20x` including GC headroom; exact `1.00x` / `0` rewritten blob bytes during `L0 -> L1` merge compaction of unchanged large values), and `actor-strong-mem` / `actor-wal` comparison vs Spec 0016/0017/0018 baselines including any regressions or shared-VM noise.
- Append a `Spec 0018–0020 Addendum` to [`docs/adr/0006-v1-hot-path-and-rust-evaluation.md`](../../docs/adr/0006-v1-hot-path-and-rust-evaluation.md) while preserving all existing Spec 0017 Addendum strings verbatim; update `README.md` and `CHANGELOG.md`.

### `REQ-TS-006` — Backward Compatibility & Base-Controller Non-Regression
- Keep `Cargo.toml` at `version = "1.0.0"`, `Cargo.lock` at exactly **`330`** `[[package]]` entries (`0` new crates), and **`0`** `parking_lot` references.
- Keep `src/data_model.rs` and `src/raft.rs` completely untouched (`0` diff bytes).
- Preserve exact `symbolics/models/architecture.edn` import sets in `src/client.rs` and `src/raft_data_plane.rs` (`0` added/removed `crate::*` or `openraft` imports).
- Preserve fixed metrics cardinality verbatim: `DataPlaneV2MetricsSnapshot::SERIES_COUNT == 24`, `ActorClusterMetricsSnapshot::SERIES_COUNT == 24`, HTTP `/metrics` series `single = 33`, `actor = 61`, `raft = 31`.
- Preserve `docs/roadmap.md` at exactly **`6`×** `— \`Verified\``, `specs/0001..0019`, all `14` existing `benchmarks/results/*.json` files, `4` pinned `requirements.md` SHA-1 blobs, `VoprBugMutation::ALL.len() == 6`, and `0` non-comment `println!`/`eprintln!` invocations in `src/bin/homekv.rs` and `src/resp_gateway.rs`.
- Pass all **`27`** existing base-controller models/probes (`27/27 :allow`) and **`72/72`** Z3 checks with zero regressions, plus register the 28th model/probe (`tiered_sst_kvs`) for candidate gate (`28/28 :allow`).

## Non-Goals & Honest Disclosures
- Replacing `ShardData.entries: BTreeMap<Vec<u8>, EntryRecord>` inside protected `src/data_model.rs` or modifying `src/raft.rs` is out of scope.
- Adding `rocksdb`, `redb`, `sled`, `zstd`, `crc32fast`, `parking_lot`, or any external crate is out of scope (`Cargo.lock == 330`).
- Changing default `ActorWalConfig::new` away from `PerStream` + `AtomicSnapshot` or changing default CLI `--actor_checkpoint_engine` away from `snapshot` is out of scope.
- Claiming `authoritative_performance_result: true` on a shared 4-vCPU KVM VM is prohibited.
- Passing `.axl` evaluations, unit/integration tests, and bounded Axiom probes verify declared contracts over finite observed executions; they do not constitute universal formal proof of arbitrary executions or hardware faults.
