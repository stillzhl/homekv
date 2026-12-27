# Spec 0020 — Design

- Status: Draft
- Requirements: [`requirements.md`](requirements.md)
- Tasks: [`tasks.md`](tasks.md)
- Verification: [`verification.md`](verification.md)

## Architecture Overview

Spec 0020 separates **large immutable byte values** (`BlobLog`) from **sorted compact metadata & small/rich values** (`SstTable`) with a single atomic commit point (`MANIFEST`), modeled on WiscKey / RocksDB BlobDB and implemented purely in-tree using `std` + existing crates (`xxhash-rust`, `bincode`, `serde_derive`):

```text
ActorWalStore::save(id, next_seq_no, EncodedSnapshot)
  ├── PerStream: streams/<bucket>/<md5>_<xxh>_<slot>/{id.bin, meta.bin, wal_*.log, sst_kvs/}
  └── SharedLog: shared_wal/{gc_floor.bin, wal_*.log} + streams/<bucket>/<md5>_<xxh>_<slot>/{id.bin, sst_kvs/}
                                                                        │
                                                                        ▼
                                                             sst_kvs/ (HKVMNF01)
                                                               ├── MANIFEST (atomic tmp -> rename -> sync_dir)
                                                               ├── sst/sst_<id:016x>.sst (HKVSST01, L0 & L1)
                                                               │     ├── 4 KiB sorted data blocks + XXH3-64
                                                               │     ├── sparse block index + XXH3-64
                                                               │     ├── 10 bits/key XXH3 Bloom filter + XXH3-64
                                                               │     └── fixed checksummed footer
                                                               └── blobs/blob_<seg:016x>.log (HKVBLB01)
                                                                     └── 20 B header + key + stamp + value
                                                                         (lock-free positional pread)
```

Key design invariants:
1. **`src/storage/sst_kvs.rs` has zero `tellus` / `cluster-actor` dependencies**, preserving `--no-default-features --features single-node` compilation.
2. **Existing `ActorWalConfig::new(dir)` keeps `PerStream` + `AtomicSnapshot`**, keeping `symbolics/probes/actor_cluster.rs:764` and `symbolics/probes/actor_write_amp.rs:653` 100% intact.
3. **Top-level `benchmarks/results/*.json` stays at `14` files** (see [Base-Controller JSON Count Compatibility](#base-controller-json-count-compatibility)).

---

## 1. `src/storage/sst_kvs.rs` — Core Storage Engine

Exported via `src/storage/mod.rs` (`pub mod sst_kvs;`).

### 1.1 Constants & Configuration

```rust
pub const MANIFEST_FILE_NAME: &str = "MANIFEST";
pub const MANIFEST_MAGIC: &[u8; 8] = b"HKVMNF01";
pub const BLOB_MAGIC: &[u8; 8] = b"HKVBLB01";
pub const SST_MAGIC: &[u8; 8] = b"HKVSST01";
pub const BLOB_DIR_NAME: &str = "blobs";
pub const SST_DIR_NAME: &str = "sst";
pub const FRAME_HEADER_LEN: usize = 8 + 4 + 8; // 20 B: MAGIC | BODY_LEN(u32 LE) | XXH3_64(u64 LE)
pub const MAX_BLOB_BODY_BYTES: usize = 256 * 1024 * 1024;
pub const MAX_SST_BLOCK_BYTES: usize = 64 * 1024 * 1024;
pub const DEFAULT_KV_SEP_THRESHOLD_BYTES: usize = 128;
pub const DEFAULT_L0_COMPACTION_TRIGGER: usize = 4;
pub const DATA_BLOCK_TARGET_BYTES: usize = 4096;
pub const BLOOM_BITS_PER_KEY: usize = 10;
pub const BLOOM_HASH_FNS: u8 = 7;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TieredSstKvsConfig {
    pub dir: PathBuf,
    pub fsync: bool,
    pub kv_sep_threshold_bytes: usize,       // default 128 (validated >= 1)
    pub l0_compaction_trigger: usize,        // default 4 (validated >= 2)
    pub blob_segment_max_bytes: u64,         // default 64 MiB (validated >= 1)
    pub hot_memory_budget_bytes: Option<usize>, // default None (validated != Some(0))
}
```
Validation on `open()` / `TieredKvEngine::new()`: reject `kv_sep_threshold_bytes == 0`, `l0_compaction_trigger < 2`, `blob_segment_max_bytes == 0`, or `hot_memory_budget_bytes == Some(0)` fail-closed before creating or touching disk state.

Filename constructors & strict lowercase-hex validators:
- `blob_segment_file_name(seg: u64) -> String` => `format!("blob_{seg:016x}.log")`
- `sst_table_file_name(id: u64) -> String` => `format!("sst_{id:016x}.sst")`
- `parse_blob_segment_file_name` / `parse_sst_table_file_name`: require exact 16 lowercase ASCII hex digits (`0..=9`, `a..=f`). Uppercase hex, wrong length, or extra suffixes return `None` and fail closed as `Corrupt`.

### 1.2 `BlobLog` (`blobs/blob_<seg:016x>.log`, `MAGIC b"HKVBLB01"`)

Binary frame layout at byte offset `offset`:
```text
[0..8]    MAGIC = b"HKVBLB01"
[8..12]   BODY_LEN (u32 LE)   // rejected before allocation if == 0 || > MAX_BLOB_BODY_BYTES
[12..20]  XXH3_64 (u64 LE)    // xxh3_64(&body[..])
[20..]    BODY:
            key_len (u32 LE)
            key_bytes ([u8; key_len])
            version_or_stamp (u64 LE)
            value_len (u32 LE)
            value_bytes ([u8; value_len])
```
Checked invariant: `body_len == 4 + key_len + 8 + 4 + value_len` (via `checked_add`, zero trailing bytes).

`BlobPtr`:
```rust
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct BlobPtr {
    pub segment_id: u64,
    pub offset: u64,
    pub value_len: u32,
    pub value_xxh3: u64,
}
```
> **Exact Pointer Size Note**: `segment_id (8 B) + offset (8 B) + value_len (4 B) + value_xxh3 (8 B) = 28 B` serialized logical pointer (`32 B` aligned in memory on 64-bit targets). Using `u64` for `offset` supports segments larger than `4 GiB`.

Lock-free positional `pread`:
- `#[cfg(unix)]`: keep read-only `Arc<File>` handles cached per `segment_id` (cloned out under the segment-map lock so an in-flight `pread` pins the open inode fd even if GC unlinks the path concurrently!) and call `std::os::unix::fs::FileExt::read_at(&file, buf, off)` in a short-read loop (zero cursor mutation).
- `#[cfg(not(unix))]`: fallback `Mutex<File>` performing `seek(SeekFrom::Start(off))` + `read_exact` (cloning `Arc<Mutex<File>>` pins the open handle).
- `read_blob(&self, ptr: &BlobPtr, expected_key: &[u8]) -> Result<Vec<u8>, SstKvsError>`:
  1. Look up `segment_id` and clone the `Arc<File>` handle (fail closed if missing or unsealed/removed).
  2. Positional-read `20 B` header at `ptr.offset` (using `checked_add` for `ptr.offset + 20`).
  3. Verify `MAGIC == b"HKVBLB01"` and `0 < body_len <= MAX_BLOB_BODY_BYTES` before allocating `body`.
  4. Compute `body_end = ptr.offset.checked_add(20)?.checked_add(body_len as u64)?` (fail closed on `u64` overflow, preventing `u64::MAX` wraparound) and ensure `body_end <= file_len`.
  5. Positional-read exact `body_len` bytes at `ptr.offset + 20`.
  6. Verify `xxh3_64(&body) == header_xxh3`.
  7. Decode `(key_bytes, _version_or_stamp, value_bytes)` with checked length math (zero trailing bytes).
  8. Verify `key_bytes == expected_key`, `value_bytes.len() == ptr.value_len as usize`, and `xxh3_64(value_bytes) == ptr.value_xxh3`.
  9. Return `Ok(value_bytes)` or `Err(SstKvsError::CorruptBlob(_))`.

### 1.3 `SstTable` (`sst/sst_<id:016x>.sst`, `MAGIC b"HKVSST01"`)

On-disk binary layout (immutable once written + `sync_all`ed):
```text
[0..8]                       FILE_PREFIX_MAGIC = b"HKVSST01"
[8..index_offset]            Data Blocks (each target ~4 KiB; single large entry allowed up to 64 MiB):
                               block_payload:
                                 entry_count (u32 LE)
                                 entries (sorted strictly ascending by raw key_bytes):
                                   key_len (u32 LE) | key_bytes
                                   meta_len (u32 LE) | meta_bytes
                                   tag (u8):
                                     0 = Tombstone  (0 payload bytes)
                                     1 = Inline     (val_len: u32 LE | val_bytes)
                                     2 = Separated  (BlobPtr: 28 B fixed LE)
                               block_xxh3 (u64 LE) over block_payload
[index_offset..bloom_offset] Sparse Block Index:
                               index_count (u32 LE)
                               for each block:
                                 first_key_len (u32 LE) | first_key
                                 block_offset (u64 LE)
                                 block_len (u32 LE)   // includes trailing 8B block_xxh3
                               index_xxh3 (u64 LE) over index_payload
[bloom_offset..footer_off]   Bloom Filter (10 bits/key, k = 7 double-hashed XXH3):
                               bit_len (u32 LE)       // validated: 1 <= bit_len <= MAX_BLOOM_BITS
                               bits ([u8; bit_len.div_ceil(8)])
                               bloom_xxh3 (u64 LE) over bloom_payload
[EOF - FOOTER_LEN .. EOF]    Fixed Checksummed Footer (53 B):
                               MAGIC = b"HKVSST01" (8 B)
                               format_version (u16 LE) = 1
                               flags (u16 LE) = 0
                               entry_count (u64 LE)
                               index_offset (u64 LE)
                               index_len (u32 LE)
                               bloom_offset (u64 LE)
                               bloom_len (u32 LE)
                               bloom_hash_fns (u8) = 7
                               footer_xxh3 (u64 LE) over preceding 45 B
```
Exact footer arithmetic: `8 + 2 + 2 + 8 + 8 + 4 + 8 + 4 + 1 = 45 B` preceding + `8 B` `footer_xxh3` = **`53 B`** (`FOOTER_LEN = 53`). `MAX_BLOOM_BITS = 256 * 1024 * 1024` (`32 MiB` bit array ceiling).

Value placement rule:
- `DataValue::Bytes(v)` with `v.len() >= kv_sep_threshold_bytes` (`128 B` default) => append once to `BlobLog` and store `Separated(BlobPtr)` in `SstTable`.
- `DataValue::Bytes(v)` with `v.len() < kv_sep_threshold_bytes` => store `Inline(encoded)`.
- `DataValue::{Int64, Hash, List, Set, ZSet}` => **always** store `Inline(encoded)` (never separated to `BlobLog`, regardless of byte size).
- Deletions / absent entries relative to previous checkpoint => `Tombstone` with deletion metadata.

Bloom filter hashing:
- `h1 = xxh3_64(key)`
- `h2 = (h1.rotate_right(17)) | 1` (odd step for full period)
- Guard: reject `bit_len == 0 || bit_len > MAX_BLOOM_BITS` during parse and before computing `% num_bits` (eliminating `% 0` panic).
- For `i in 0..7`: bit index `((h1.wrapping_add((i as u64).wrapping_mul(h2))) % num_bits) as usize`.
- `num_bits = (entry_count.max(1) * 10).max(64)` (capped at `MAX_BLOOM_BITS`).

Pre-allocation footer offset invariants (verified before allocating index/Bloom buffers):
- `file_len >= 8 + FOOTER_LEN as u64`
- `footer_off = file_len - FOOTER_LEN as u64`
- `index_offset >= 8`
- `index_offset.checked_add(index_len as u64) == Some(bloom_offset)`
- `bloom_offset.checked_add(bloom_len as u64) == Some(footer_off)`
- `index_len <= MAX_SST_BLOCK_BYTES` and `bloom_len <= MAX_SST_BLOCK_BYTES`

Point lookup `SstTable::get(key)`:
1. Empty-SST guard: if `entry_count == 0` => return `Ok(None)`.
2. Quick min/max key range check (`key < min_key || key > max_key` => `Ok(None)`).
3. Bloom filter check (`!bloom.may_contain(key)` => `Ok(None)`, `O(1)` negative lookup).
4. Binary search sparse block index for the last block with `first_key <= key`.
5. Read + verify `block_xxh3` (fail closed on mismatch!), binary search or scan sorted entries in the block.

Full sequential verification (used by `hkvwal` and `open` checks):
- Verify leading `HKVSST01` prefix magic, footer magic/version/offset invariants/checksum, `index_xxh3`, `bloom_xxh3`, every data block `block_xxh3`, block boundaries cover `[8..index_offset]` cleanly with zero trailing garbage, strictly ascending key order within and across blocks (no duplicates or misordered keys), `min_key`/`max_key`/`entry_count` match `MANIFEST`, and `file_xxh3` matches `MANIFEST`.

### 1.4 `MANIFEST` (`MANIFEST`, `MAGIC b"HKVMNF01"`)

Framed with `FRAME_HEADER_LEN (20 B)` (`HKVMNF01 | BODY_LEN | XXH3_64`) and bincode-encoded `SstManifest`:
```rust
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SstMeta {
    pub sst_id: u64,
    pub level: u8,          // 0 or 1
    pub min_key: Vec<u8>,
    pub max_key: Vec<u8>,
    pub stream_slot: Option<u64>,
    pub entry_count: u64,
    pub file_size: u64,
    pub file_xxh3: u64,
    pub next_seq_no: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobSegmentMeta {
    pub total_bytes: u64,
    pub live_bytes: u64,
    pub acked_tail_offset: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SstManifest {
    pub format_version: u16,
    pub kv_sep_threshold_bytes: u64,
    pub next_sst_id: u64,
    pub active_blob_seg: u64,
    pub next_seq_no: u64,
    pub snapshot_manifest: String,
    pub snapshot_schema_version: u16,
    pub snapshot_meta_bytes: Vec<u8>,
    pub l0_tables: Vec<SstMeta>,
    pub l1_tables: Vec<SstMeta>,
    pub blob_segments: BTreeMap<u64, BlobSegmentMeta>,
}
```

### 1.5 Write, `L0 -> L1` Compaction & Blob GC Protocols

- **Atomic commit order**:
  1. Append new large `Bytes` blobs to active `BlobLog` segment (rolling to `active_blob_seg + 1` when `size >= blob_segment_max_bytes`); `sync_all` modified blob segment(s).
  2. Write new `L0` SST table `sst_<id:016x>.sst.tmp` -> `sync_all` -> rename to `sst_<id:016x>.sst` -> `sync_dir(sst/)`.
  3. If `l0_tables.len() >= l0_compaction_trigger` (`4` default), run **k-way merge compaction**:
     - Select all `L0` tables plus any `L1` tables whose `[min_key, max_key]` overlaps the union of `L0` ranges.
     - Merge in strictly ascending raw key order (`BinaryHeap`); for identical keys, retain the highest `sst_id` (newest) and discard older versions.
     - **Verbatim `BlobPtr` copy**: when the winning entry is `Separated(ptr)`, emit `Separated(ptr)` directly into the output `L1` SST — **`0` blob bytes written**!
     - Drop `Tombstone` entries only when no unmerged older `L1` table covers that key.
     - Write output `L1` SST(s) via `.tmp -> sync_all -> rename -> sync_dir(sst/)`.
- **Single-source-of-truth `live_bytes` accounting**:
  - Maintain `live_bytes` strictly by **recomputing from the winning live `BlobPtr` set across all active `MANIFEST` SSTs** (merging `L1` then `L0` by highest `sst_id` and counting each unique live `(segment_id, offset)` frame size `20 + 4 + key_len + 8 + 4 + value_len` once!). This eliminates double-decrementing superseded `BlobPtr`s at both checkpoint and compaction time.
  - Because `ActorWalStore` / `TieredSstKvs` tracks `blob_ptr -> frame_bytes` directly from active committed SSTs, `live_bytes` is always exact across checkpoints, compactions, restarts, and GC.
- **Sealed-segment Blob GC** (`seg < active_blob_seg` and `total_bytes > 0 && live_bytes * 2 < total_bytes`):
  1. **Drain `L0 -> L1` first** (force a full compaction of all `L0` tables + overlapping `L1` tables into `L1`) so there are zero overlapping `L0` tombstones or overwrites that a higher-`sst_id` GC output SST could accidentally outrank and resurrect! (Equivalently, GC rewrites only currently-winning `(key -> BlobPtr)` entries into a new highest-`sst_id` SST and atomically retires superseded SSTs in `MANIFEST`.)
  2. Identify all winning live `BlobPtr`s referencing `seg` across the compacted `L1` SSTs.
  3. Verify + `pread` each still-live blob (fail closed if corrupt!).
  4. Append live blobs to a new blob segment (`active_blob_seg` rolled forward past `seg` first if needed), `sync_all`, write updated replacement `L1` SST(s) with updated `BlobPtr`s (retiring the superseded `L1` SSTs that referenced `seg`), `sync_all`.
  5. Recompute `blob_segments` `live_bytes` from the new active `MANIFEST` SSTs (removing `seg`).
  6. Atomically commit updated `MANIFEST` (`MANIFEST.tmp -> sync_all -> rename -> sync_dir`).
  7. **Only after step 6 succeeds**: unlink `blobs/blob_<seg:016x>.log` and superseded SSTs, then `sync_dir(blobs/)` and `sync_dir(sst/)`.
  - Never GC the active (newest) blob segment (`seg == active_blob_seg`).

### 1.6 Recovery & R3 Classification

On `TieredSstKvs::open(cfg)`:
1. Validate `cfg` (`kv_sep_threshold_bytes >= 1`, `l0_compaction_trigger >= 2`, `blob_segment_max_bytes >= 1`, `hot_memory_budget_bytes != Some(0)`).
2. Reject symlinks anywhere under `<sst_root>`, `<sst_root>/sst`, `<sst_root>/blobs`, non-UTF-8 entries, uppercase hex filenames, and unexpected files/dirs (clean orphan `*.tmp` files only on mutable `open()`, **never** inside `hkvwal`).
3. Read + verify `MANIFEST` (`HKVMNF01`). (If directory is brand new and empty, initialize empty state.)
4. Verify every `SstMeta` in `l0_tables` and `l1_tables` exists on disk with matching `file_size`, `file_xxh3`, prefix/footer magic (`53 B`), footer offset invariants before allocation, index/Bloom checksums (`1 <= bit_len <= MAX_BLOOM_BITS`), block checksums covering `[8..index_offset]`, and strictly ascending key order with no duplicates or misordered keys.
5. Scan every `blob_*.log` in ascending `segment_id` sequentially from offset `0`:
   - Collect the exact set of valid frame start offsets `valid_frame_offsets[seg]` and `referenced_max_end[seg]` from every `Separated(BlobPtr)` across all committed `L0`/`L1` SSTs.
   - Verify every `BlobPtr.offset` starts a real frame boundary in `valid_frame_offsets[seg]`, `ptr.offset.checked_add(20)?.checked_add(body_len) <= seg_len`, header/body `XXH3-64` matches, `key_bytes` matches the SST key, `value_len` matches, and `value_xxh3` matches. Any failure fails closed (`Corrupt`).
   - Sealed segment (`seg < active_blob_seg`): any truncated tail, bad magic, oversize header, or checksum mismatch fails closed (`Corrupt`).
   - Active newest segment (`seg == active_blob_seg`): truncated `HKVBLB01[..len]` header prefix or incomplete body strictly at EOF at offset `>= referenced_max_end[seg]` and `>= manifest.blob_segments[seg].acked_tail_offset` => truncate to last valid frame boundary and `sync_all` (`TornTail`). Anything corrupt before EOF or inside referenced offsets => fail closed (`Corrupt`).
6. Recompute `live_bytes` consistency across active SSTs and cache open read-only `Arc<File>` handles for active segments.
7. Unlink unreferenced SST/blob files left over by a crash immediately after `MANIFEST` rename.

### 1.7 `TieredKvEngine` — Memory-Budget Cold-Value Eviction & Hydration

```rust
pub enum TieredEntryPayload {
    Hot(DataValue),
    ColdBlob {
        ptr: BlobPtr,
        value_len: u32,
    },
}

pub struct TieredEntry {
    pub payload: TieredEntryPayload,
    pub version: u64,
    pub expires_at_ms: Option<u64>,
    pub stamp: u64,
    pub dirty: bool,
    pub committed_ptr: Option<BlobPtr>,
}
```
- `hot_bytes_payload`: exact sum of `bytes.len()` across `Hot(DataValue::Bytes(bytes))` entries (`cold_evictions`, `cold_hydrations`, `hydration_bytes` counters).
- **Mutation discipline (`PUT`/`DEL`)**:
  - `PUT` / overwrite: subtract old `bytes.len()` from `hot_bytes_payload` **only** if previous payload was `Hot(DataValue::Bytes(b))` (never if `ColdBlob`!), add new `bytes.len()` if new payload is `Hot(DataValue::Bytes(b))`, set `committed_ptr = None`, and set `dirty = true`.
  - `DEL`: subtract old `bytes.len()` from `hot_bytes_payload` **only** if previous payload was `Hot(DataValue::Bytes(b))` (never if `ColdBlob`!), record deletion tombstone (dirty), and clear `committed_ptr`.
- **Eviction rule** (invoked after `flush()` or `put()` when `hot_memory_budget_bytes == Some(budget)` and `hot_bytes_payload > budget`):
  - Walk candidates in oldest-access order (deterministic FIFO/LRU queue).
  - Evict an entry **if and only if**:
    1. `!entry.dirty` (already durably flushed to `BlobLog` + `SstTable` + committed `MANIFEST`),
    2. `entry.committed_ptr.is_some()`,
    3. `matches!(&entry.payload, TieredEntryPayload::Hot(DataValue::Bytes(b)) if b.len() >= kv_sep_threshold_bytes)`.
  - Replace `payload` with `ColdBlob { ptr, value_len }`, subtract `value_len` from `hot_bytes_payload`, and keep `key`, `version`, `expires_at_ms`, and `stamp` unchanged in RAM.
- **Hydration & concurrency discipline**:
  - Lock ordering: clone the target `BlobPtr` and segment `Arc<File>` handle under the store metadata mutex, then release the lock before executing positional `pread` (so GC unlinking the filesystem path cannot invalidate an in-flight `pread` inode handle, and slow disk reads do not block unrelated writes).
  - `get(key, now_ms)`: check `expires_at_ms.is_some_and(|exp| now_ms >= exp)` **first** (returning `Ok(None)` without issuing `pread`!); if `ColdBlob { ptr, .. }`, call `BlobLog::read_blob(&ptr, key)` via positional `pread` (fail closed on `Err(CorruptBlob(_))`!). Return `DataValue::Bytes(bytes)` without exceeding `hot_memory_budget_bytes` (only promote back to `Hot` if `hot_bytes_payload.checked_add(bytes.len()) <= Some(budget)`).
  - `scan(start, end, limit, now_ms)`: iterate `BTreeMap::range`, skip expired entries without `pread`, hydrate `ColdBlob` entries via `pread` up to `limit`, fail closed on any corruption.

---

## 2. Pluggable `ActorWalStore` Integration

### 2.1 `ActorCheckpointEngine` & Compatibility (`src/cluster/actor/persistence.rs`, `mod.rs`)

```rust
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum ActorCheckpointEngine {
    #[default]
    AtomicSnapshot,
    TieredSstKvs {
        kv_sep_threshold_bytes: usize,
        l0_compaction_trigger: usize,
        hot_memory_budget_bytes: Option<usize>,
    },
}
```
- Add `pub checkpoint_engine: ActorCheckpointEngine` on `ActorWalConfig` + builder `.with_checkpoint_engine(engine: ActorCheckpointEngine) -> Self`.
- `ActorWalConfig::new(dir)` keeps:
  - `layout: ActorWalLayout::PerStream`
  - `checkpoint_engine: ActorCheckpointEngine::AtomicSnapshot`
- Per-stream checkpoint directory when `TieredSstKvs` is active:
  - `streams/<bucket>/<md5>_<xxh>_<slot>/sst_kvs/` (inside the existing stream directory!).
  - Coexists cleanly with both `PerStream` (`meta.bin`, `wal_*.log`) and `SharedLog` (`shared_wal/`).
- **All `persistence.rs` integration points**:
  1. `compact_before_snapshot` (`PerStream`) and `compact_shared_sealed_segments` (`SharedLog`): dispatch to read checkpoint `next_seq_no` from `sst_kvs/MANIFEST` when `entry.uses_sst_kvs`, otherwise `snapshot.dat`, ensuring sealed WAL segments and `gc_floor.bin` compact normally!
  2. `recover_shared_wal_root`: allow `sst_kvs/` directory inside a stream dir (checking `!is_symlink() && is_dir()`), reject mixed `snapshot.dat` + `sst_kvs/` as `CorruptSnapshot`, reject `TieredSstKvs` config opening an existing `snapshot.dat` stream (fail closed, mirroring Spec 0018 `SharedLog` vs `PerStream`), and enforce `sst_kvs.manifest.next_seq_no <= recovered_head`.
  3. `allocate_stream_dir`: include `sst_kvs` when checking `has_state` for orphan stream dirs lacking `id.bin`.
  4. `recover_stream_dir`: detect `sst_kvs/` (rejecting symlinks/non-dirs), refuse mixed `snapshot.dat` + `sst_kvs/` as `CorruptSnapshot`, avoid `fs::remove_dir` on `sst_kvs/`-only dirs, auto-detect `sst_kvs/` even when opened with default `AtomicSnapshot` config, fail closed when `TieredSstKvs` config opens an existing `snapshot.dat` stream, and enforce `sst_kvs.manifest.next_seq_no <= recovered_head` when `has_meta || !wal_files.is_empty()`.
- `ActorWalStore::save(id, next_seq_no, snapshot)`:
  - Keeps existing `next_seq_no <= entry.next_seq_no` guard.
  - Serializes checkpoint metadata in `MANIFEST.snapshot_meta_bytes` with an **explicit mode byte** (`MODE_RAW = 0`, `MODE_SHARD_RAW_REPLICA = 1`, `MODE_SHARD_RECONFIG_ONLY = 2`, `MODE_SHARD_RECONFIG_WITH_SNAP = 3`):
    - **`MODE_RAW = 0`**: triggered whenever `snapshot.manifest != ShardDurableSnapshot::MANIFEST` **or** `snapshot.payload` fails to decode as `ShardDurableSnapshot` (handles `tellus::persistence_tests::snapshot_store_contract` and existing `vec![9, 9]` / `vec![7; 16]` tests that use `ShardDurableSnapshot::MANIFEST` with opaque bytes!). Stores exact payload bytes losslessly in `snapshot_meta_bytes` (or under an internal blob/inline key) so `load()` stays fail-closed on corruption.
    - **`MODE_SHARD_RECONFIG_ONLY = 2`**: preserves `RECONFIG_ENVELOPE_MAGIC` + `RECONFIG_TAG_ONLY (1)` + raw `rc_bytes` verbatim (no `ShardReplicaSnapshot`).
    - **`MODE_SHARD_RECONFIG_WITH_SNAP = 3`**: preserves `RECONFIG_ENVELOPE_MAGIC` + `RECONFIG_TAG_WITH_SNAPSHOT (2)` + `rc_bytes` verbatim, separating `ShardReplicaSnapshot.entries` into `SstTable`/`BlobLog` and preserving exact `Vec` ordering via sequence index or deterministic entry order metadata.
    - **`MODE_SHARD_RAW_REPLICA = 1`**: preserves raw legacy `ShardReplicaSnapshot` (no reconfig envelope) verbatim with entries separated into `SstTable`/`BlobLog`.
    - Honest disclosure: `ShardReplicaSnapshot.linearizable_keys` (`LinearizableKeySnapshot`) embeds `CommittedKeyState` (`Option<EntryRecord>`) and stays inside `MANIFEST.snapshot_meta_bytes` in Spec 0020 (only `ShardReplicaSnapshot.entries` large `DataValue::Bytes` are separated into `BlobLog`).
  - Maintains per-stream `last_committed` index:
    - Unchanged `(key, stamp, Option<EntryRecord>)` => **omitted from delta `L0` SST (`0` blob bytes written!)**.
    - Changed/new `Some(EntryRecord { value: DataValue::Bytes(v), .. })` with `v.len() >= threshold` => append `v` to `BlobLog` once, emit `Separated(BlobPtr)` with entry metadata.
    - Changed/new `< threshold` or rich/scalar (`Int64`, `Hash`, `List`, `Set`, `ZSet`) => emit `Inline(bincode(stamp, EntryRecord))`.
    - Removed or `None` => emit `Tombstone(bincode(stamp, None))`.
- `ActorWalStore::load(id)`:
  - Reads `MANIFEST`, merges `L1` + `L0` SSTs (newest `sst_id` wins, tombstones suppress older entries), hydrates every `Separated(BlobPtr)` via positional `pread` (verifying checksums/key/len fail-closed!), reconstructs the exact mode envelope (`MODE_RAW` / `MODE_SHARD_RAW_REPLICA` / `MODE_SHARD_RECONFIG_ONLY` / `MODE_SHARD_RECONFIG_WITH_SNAP`) + `ShardDurableSnapshot`, and returns `Some(StoredSnapshot { next_seq_no, snapshot })`.
  - Keep `ActorClusterMetricsSnapshot::SERIES_COUNT == 24`, `DataPlaneV2MetricsSnapshot::SERIES_COUNT == 24`, and HTTP `/metrics` series `33 / 61 / 31` unchanged; expose SST/KVS diagnostics via `ActorWalStore::sst_kvs_stats()` rather than mutating Prometheus cardinality.

### 2.2 CLI Flags (`src/bin/homekv.rs`)

Add three optional flags to `Opt`:
- `#[arg(long = "actor_checkpoint_engine", value_enum)] actor_checkpoint_engine: Option<ActorCheckpointEngineArg>` (`Snapshot`, `TieredSstKvs`; default `Snapshot`).
- `#[arg(long = "actor_kv_sep_threshold_bytes")] actor_kv_sep_threshold_bytes: Option<usize>` (default `128` when `tiered-sst-kvs`).
- `#[arg(long = "actor_hot_memory_budget_bytes")] actor_hot_memory_budget_bytes: Option<usize>` (default `None`).

Add standalone `validate_actor_checkpoint_options(opt: &Opt) -> Result<ActorCheckpointEngine, String>` (do **not** change `validate_actor_cli_options` signature!) and **explicitly call `let _ = validate_actor_checkpoint_options(&opt)?;` in `main()`** (matching `validate_actor_wal_mode_option(&opt)?`) so `single`/`raft`/`--placement` reject the new flags fail-closed before initializing logs or binding ports:
- Reject any of the 3 flags if `--cluster_mode != actor` or `--placement` is set.
- Reject any of the 3 flags if `--actor_ephemeral_memory` is set.
- Reject `--actor_kv_sep_threshold_bytes` or `--actor_hot_memory_budget_bytes` unless `--actor_checkpoint_engine tiered-sst-kvs` is explicitly selected.
- Reject `--actor_kv_sep_threshold_bytes 0` and `--actor_hot_memory_budget_bytes 0`.

### 2.3 Zero-Mutation `hkvwal --engine actor inspect|verify` (`src/cluster/actor/wal_inspect.rs`, `src/bin/hkvwal.rs`)

- Extend `looks_like_actor_dir` (`src/bin/hkvwal.rs`) and `looks_like_actor_wal_dir` (`src/cluster/actor/wal_inspect.rs`) to recognize:
  - `sst_kvs/` subdirectory,
  - `MANIFEST` starting with `HKVMNF01`,
  - `sst_<16hex>.sst` starting with `HKVSST01` or `blob_<16hex>.log` starting with `HKVBLB01`.
- Dispatch updates in `inspect_actor_wal_dir`:
  - Direct standalone `sst_kvs/` directory (contains `MANIFEST`, `sst/`, or `blobs/` without `streams/`/`shared_wal/`/`id.bin`) routes directly to `inspect_sst_kvs_dir_read_only` instead of `inspect_actor_stream_dir_inner`.
  - Both `PerStream` (`inspect_actor_stream_dir_inner`) and `SharedLog` (`inspect_shared_wal_root`) recognize `sst_kvs/` subdirectories, reject mixed `snapshot.dat` + `sst_kvs/`, and enforce `sst_kvs.manifest.next_seq_no <= recovered_head` when WAL/meta is present.
- Extend `ActorWalStreamReport` with `#[serde(default)] pub sst_kvs: Option<ActorSstKvsReport>` (`manifest_valid`, `manifest_next_seq_no`, `l0_count`, `l1_count`, `blob_segment_count`, `blob_live_bytes`, `blob_total_bytes`, `staging_files`, `torn_tail_candidates`, `corruption_findings`).
- Strictly read-only (`File::open`, `fs::symlink_metadata`, `0` writes/truncates/renames/unlinks):
  - `*.tmp` inside `sst_kvs/`, `sst/`, `blobs/` goes into `staging_files` (exit `0`), **not** `corruption_findings`.
  - Clean `sst_kvs/` => `status: "ok"`, exit `0`.
  - Truncated `HKVBLB01[..len]` header or incomplete body strictly at EOF of newest active blob segment beyond all `MANIFEST`-referenced offsets => `status: "torn_tail"`, exit `0`.
  - Any corruption in `MANIFEST`, `sst_*.sst` (header/blocks/index/Bloom/footer/key-order/file-hash), missing referenced SST, corrupt/truncated/missing blob referenced by a committed `MANIFEST` SST `BlobPtr`, sealed non-newest blob torn tail, oversize header (`> MAX_BLOB_BODY_BYTES`), `sst_kvs.manifest.next_seq_no > recovered_head`, symlink, non-UTF-8 name, uppercase hex filename, unexpected file/dir, or mixed `snapshot.dat` + `sst_kvs/` => `status: "corrupt"`, exit `2` on **`hkvwal verify`** (`hkvwal inspect` exits `0`).

---

## 3. Wave 3B Full `--release` Comparative Re-Benchmarking (`src/bin/hkvv1bench.rs`)

### Base-Controller JSON Count Compatibility

`symbolics/models/actor_write_amp.axl:21,38` and `symbolics/models/range_scan_index.axl:16,59` in `origin/main` assert exact equality:
```clojure
(def expected-bench-jsons 14)
[:= :bench-jsons-count expected-bench-jsons]
```
via non-recursive `fs::read_dir("benchmarks/results")` in `symbolics/probes/{actor_write_amp,range_scan_index}.rs`.

To preserve **100%** compatibility with the unmodified `origin/main:symbolics` base-controller gate (`27/27 :allow`) **while** saving all 3 new Spec 0020 JSON artifacts in-repo with exact SHA-256 digests in [`docs/v1-benchmark-report.md`](../../docs/v1-benchmark-report.md), Spec 0020 writes the 3 new artifacts under the subdirectory `benchmarks/results/spec-0020/` via additive `--suite` hooks in `src/bin/hkvv1bench.rs` (preserving `--help` and all existing flags/outputs):
1. `benchmarks/results/spec-0020/v1-phase123-actor-write-amp-and-rss.json` (`--suite phase123-write-amp`)
   - `N=3, RF=3`, `50k` keys, `64 B` & `1 KiB` values + sustained `500k` `SET` overwrites on `50k` keys across `actor-strong-mem`, `actor-wal` (`SharedLog`, `fsync=true`), `actor-wal-tiered-sst-kvs` (`SharedLog` + `TieredSstKvs`, `fsync=true`), `actor-eventual-mem` (`RF=3` & `RF=2`), `actor-eventual-wal` (`SharedLog`, `fsync=true`), and Redis/Valkey baselines where installed.
   - Records `post_preload_rss_bytes`, `post_run_rss_bytes`, `rss_bytes_per_key`, `overwrite_rss_delta_bytes`, `ops_per_sec`, `p50`/`p95`/`p99`/`p999`, CPU%, disk bytes written / WAF, checkpoint/compaction/GC stats, and `128/128` convergence.
2. `benchmarks/results/spec-0020/v1-phase123-cluster-scaling.json` (`--suite phase123-cluster-scaling`)
   - `N=3, 6, 9, 12` cluster scaling across `actor-strong-mem`, `actor-wal` (`SharedLog`), `actor-eventual-mem` (`RF=2`/`RF=3`), `actor-eventual-wal` (`SharedLog`), `redis-cluster`, and `valkey-cluster` on `80/20`, `100% SET`, and `100% GET`.
3. `benchmarks/results/spec-0020/v1-phase123-range-scan-and-index.json` (`--suite phase123-range-scan`)
   - Single-node + `cluster-actor` (`strong` 0-RTT Bodega lease & `eventual`) range scan (`/v1/kv/scan` HTTP, Compact v2 `ShardScan`, RESP3 `SCAN` & `HKV.SCAN` vs Redis `7.0.15` & Valkey `7.2.14` `SCAN` / `ZRANGEBYLEX`), plus embedding `ADR 0004` `run_ordered_index_bench` results and `TieredKvEngine` hot-RAM vs cold-`pread` hydration latency comparison.

*(If the coordinator explicitly prefers top-level `benchmarks/results/v1-phase123-*.json`, note before Wave 3B that doing so requires intentionally accepting base-controller `:deny` on `actor_write_amp` and `range_scan_index` `17 != 14`.)*

Every new artifact carries:
- `authoritative_performance_result: false`
- non-empty `host.non_authoritative_reasons`
- exact SHA-256 digest recorded in `docs/v1-benchmark-report.md` (verified by the 28th Axiom probe `tiered_sst_kvs`).

Documentation updates in Wave 3B:
- `docs/v1-benchmark-report.md`: add Section 5C with all 3 new JSON artifacts, exact SHA-256 digests, and honest before/after disclosures.
- `docs/adr/0006-v1-hot-path-and-rust-evaluation.md`: append `## Spec 0018–0020 Addendum` while keeping **all** existing Spec 0017 Addendum strings verbatim.
- `README.md`, `CHANGELOG.md`: document opt-in `--actor_checkpoint_engine tiered-sst-kvs`, `--actor_kv_sep_threshold_bytes`, `--actor_hot_memory_budget_bytes`, and `hkvwal` SST/KVS support.
- `docs/roadmap.md`: untouched (`6`× `— \`Verified\``).
