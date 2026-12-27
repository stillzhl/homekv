//! Pluggable WiscKey-style KV-separated `BlobLog` + `SstTable` + `MANIFEST`
//! checkpoint and cold-storage engine (`Spec 0020`).
//!
//! Uses only `std` plus existing crates (`xxhash-rust`, `bincode`, `serde_derive`)
//! with zero `tellus` or `cluster-actor` dependencies so
//! `--no-default-features --features single-node` continues to compile cleanly.
//!
//! On-disk layout under `<root>`:
//! - `MANIFEST`: `HKVMNF01` framed header + bincode [`SstManifest`], updated
//!   strictly via `MANIFEST.tmp -> sync_all -> rename -> sync_dir` before any
//!   superseded SST or GC'd blob segment is unlinked.
//! - `sst/sst_<id:016x>.sst`: immutable `HKVSST01` sorted `4 KiB`-target data
//!   blocks, sparse block index, `10 bits/key` XXH3 double-hashed Bloom filter
//!   (`k = 7`), per-section `XXH3-64` checksums, and a fixed `53 B` checksummed
//!   footer.
//! - `blobs/blob_<seg:016x>.log`: append-only `HKVBLB01` framed records read
//!   via lock-free positional `pread` (`FileExt::read_at` on Unix, pinned
//!   `Arc<Mutex<File>>` fallback otherwise).

use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, HashMap, HashSet, VecDeque};
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, ErrorKind, Read, Seek, SeekFrom, Write};
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use serde_derive::{Deserialize, Serialize};
use xxhash_rust::xxh3::{xxh3_64, Xxh3};

use crate::data_model::DataValue;

/// Committed manifest filename under an SST-KVS root directory.
pub const MANIFEST_FILE_NAME: &str = "MANIFEST";
/// Magic header for `MANIFEST` (`HKVMNF01`).
pub const MANIFEST_MAGIC: &[u8; 8] = b"HKVMNF01";
/// Magic header for `blobs/blob_<seg:016x>.log` records (`HKVBLB01`).
pub const BLOB_MAGIC: &[u8; 8] = b"HKVBLB01";
/// Magic prefix and footer tag for `sst/sst_<id:016x>.sst` files (`HKVSST01`).
pub const SST_MAGIC: &[u8; 8] = b"HKVSST01";
/// Subdirectory holding immutable blob log segments.
pub const BLOB_DIR_NAME: &str = "blobs";
/// Subdirectory holding immutable SST tables.
pub const SST_DIR_NAME: &str = "sst";
/// Fixed 20-byte frame header: `MAGIC (8B) | BODY_LEN (u32 LE) | XXH3_64 (u64 LE)`.
pub const FRAME_HEADER_LEN: usize = 8 + 4 + 8;
/// Fixed leading SST magic prefix length.
pub const SST_PREFIX_LEN: usize = 8;
/// Fixed SST footer length: `8+2+2+8+8+4+8+4+1 = 45 B` + `8 B` `footer_xxh3` = `53 B`.
pub const SST_FOOTER_LEN: usize = 53;
/// Fixed serialized length of [`BlobPtr`]: `8 + 8 + 4 + 8 = 28 B`.
pub const BLOB_PTR_LEN: usize = 28;
/// Format version for `MANIFEST` and `SstTable` files.
pub const FORMAT_VERSION: u16 = 1;
/// Upper bound on a single blob frame body before allocation.
pub const MAX_BLOB_BODY_BYTES: usize = 256 * 1024 * 1024;
/// Upper bound on a single SST block, index, or Bloom section before allocation.
pub const MAX_SST_BLOCK_BYTES: usize = 64 * 1024 * 1024;
/// Upper bound on a `MANIFEST` frame body before allocation.
pub const MAX_MANIFEST_BODY_BYTES: usize = 256 * 1024 * 1024;
/// Upper bound on Bloom filter bit length (`32 MiB` bitset ceiling).
pub const MAX_BLOOM_BITS: u32 = 256 * 1024 * 1024;
/// Default minimum `DataValue::Bytes` payload length separated into `BlobLog`.
pub const DEFAULT_KV_SEP_THRESHOLD_BYTES: usize = 128;
/// Default `L0` SST count triggering `L0 -> L1` k-way merge compaction.
pub const DEFAULT_L0_COMPACTION_TRIGGER: usize = 4;
/// Default maximum blob log segment size before rolling (`64 MiB`).
pub const DEFAULT_BLOB_SEGMENT_MAX_BYTES: u64 = 64 * 1024 * 1024;
/// Target uncompressed data block size in `SstTable` (`4 KiB`).
pub const DATA_BLOCK_TARGET_BYTES: usize = 4096;
/// Bloom filter bits per key (`10 bits/key`, ~1% FPR with `k = 7`).
pub const BLOOM_BITS_PER_KEY: usize = 10;
/// Number of double-hashed Bloom filter probes.
pub const BLOOM_HASH_FNS: u8 = 7;

const ENTRY_TAG_TOMBSTONE: u8 = 0;
const ENTRY_TAG_INLINE: u8 = 1;
const ENTRY_TAG_SEPARATED: u8 = 2;

/// Configuration for [`TieredSstKvs`] and [`TieredKvEngine`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TieredSstKvsConfig {
    pub dir: PathBuf,
    pub fsync: bool,
    pub kv_sep_threshold_bytes: usize,
    pub l0_compaction_trigger: usize,
    pub blob_segment_max_bytes: u64,
    pub hot_memory_budget_bytes: Option<usize>,
}

impl TieredSstKvsConfig {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self {
            dir: dir.into(),
            fsync: true,
            kv_sep_threshold_bytes: DEFAULT_KV_SEP_THRESHOLD_BYTES,
            l0_compaction_trigger: DEFAULT_L0_COMPACTION_TRIGGER,
            blob_segment_max_bytes: DEFAULT_BLOB_SEGMENT_MAX_BYTES,
            hot_memory_budget_bytes: None,
        }
    }

    pub fn with_fsync(mut self, fsync: bool) -> Self {
        self.fsync = fsync;
        self
    }

    pub fn with_kv_sep_threshold_bytes(mut self, threshold: usize) -> Self {
        self.kv_sep_threshold_bytes = threshold;
        self
    }

    pub fn with_l0_compaction_trigger(mut self, trigger: usize) -> Self {
        self.l0_compaction_trigger = trigger;
        self
    }

    pub fn with_blob_segment_max_bytes(mut self, max_bytes: u64) -> Self {
        self.blob_segment_max_bytes = max_bytes;
        self
    }

    pub fn with_hot_memory_budget_bytes(mut self, budget: Option<usize>) -> Self {
        self.hot_memory_budget_bytes = budget;
        self
    }

    /// Fail-closed configuration validation invoked before touching disk.
    pub fn validate(&self) -> Result<(), SstKvsError> {
        if self.kv_sep_threshold_bytes == 0 {
            return Err(SstKvsError::InvalidConfig(
                "kv_sep_threshold_bytes must be >= 1".into(),
            ));
        }
        if self.l0_compaction_trigger < 2 {
            return Err(SstKvsError::InvalidConfig(
                "l0_compaction_trigger must be >= 2".into(),
            ));
        }
        if self.blob_segment_max_bytes == 0 {
            return Err(SstKvsError::InvalidConfig(
                "blob_segment_max_bytes must be >= 1".into(),
            ));
        }
        if self.hot_memory_budget_bytes == Some(0) {
            return Err(SstKvsError::InvalidConfig(
                "hot_memory_budget_bytes must be positive when set".into(),
            ));
        }
        Ok(())
    }
}

/// Errors produced by [`TieredSstKvs`] and [`TieredKvEngine`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SstKvsError {
    Io(String),
    InvalidConfig(String),
    CorruptManifest(String),
    CorruptSst(String),
    CorruptBlob(String),
    CorruptTree(String),
    Overflow(String),
    Encoding(String),
}

impl fmt::Display for SstKvsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(m) => write!(f, "sst_kvs I/O error: {m}"),
            Self::InvalidConfig(m) => write!(f, "sst_kvs invalid config: {m}"),
            Self::CorruptManifest(m) => write!(f, "corrupt sst_kvs MANIFEST: {m}"),
            Self::CorruptSst(m) => write!(f, "corrupt sst_kvs SST: {m}"),
            Self::CorruptBlob(m) => write!(f, "corrupt sst_kvs BlobLog: {m}"),
            Self::CorruptTree(m) => write!(f, "corrupt sst_kvs directory tree: {m}"),
            Self::Overflow(m) => write!(f, "sst_kvs overflow: {m}"),
            Self::Encoding(m) => write!(f, "sst_kvs encoding error: {m}"),
        }
    }
}

impl std::error::Error for SstKvsError {}

impl From<io::Error> for SstKvsError {
    fn from(err: io::Error) -> Self {
        Self::Io(err.to_string())
    }
}

/// Construct the canonical lowercase-hex blob segment filename.
pub fn blob_segment_file_name(seg: u64) -> String {
    format!("blob_{seg:016x}.log")
}

/// Construct the canonical lowercase-hex SST table filename.
pub fn sst_table_file_name(id: u64) -> String {
    format!("sst_{id:016x}.sst")
}

fn parse_lower_hex_u64(hex: &str) -> Option<u64> {
    if hex.len() != 16
        || !hex
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return None;
    }
    u64::from_str_radix(hex, 16).ok()
}

/// Parse a canonical `blob_<16-lower-hex>.log` filename.
pub fn parse_blob_segment_file_name(name: &str) -> Option<u64> {
    let hex = name.strip_prefix("blob_")?.strip_suffix(".log")?;
    parse_lower_hex_u64(hex)
}

/// Parse a canonical `sst_<16-lower-hex>.sst` filename.
pub fn parse_sst_table_file_name(name: &str) -> Option<u64> {
    let hex = name.strip_prefix("sst_")?.strip_suffix(".sst")?;
    parse_lower_hex_u64(hex)
}

/// Logical pointer to a separated blob frame (`28 B` serialized LE).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct BlobPtr {
    pub segment_id: u64,
    pub offset: u64,
    pub value_len: u32,
    pub value_xxh3: u64,
}

impl BlobPtr {
    pub fn encode_le(&self) -> [u8; BLOB_PTR_LEN] {
        let mut out = [0u8; BLOB_PTR_LEN];
        out[0..8].copy_from_slice(&self.segment_id.to_le_bytes());
        out[8..16].copy_from_slice(&self.offset.to_le_bytes());
        out[16..20].copy_from_slice(&self.value_len.to_le_bytes());
        out[20..28].copy_from_slice(&self.value_xxh3.to_le_bytes());
        out
    }

    pub fn decode_le(bytes: &[u8]) -> Result<Self, SstKvsError> {
        if bytes.len() != BLOB_PTR_LEN {
            return Err(SstKvsError::CorruptSst(format!(
                "invalid BlobPtr length {}, expected {BLOB_PTR_LEN}",
                bytes.len()
            )));
        }
        Ok(Self {
            segment_id: u64::from_le_bytes(bytes[0..8].try_into().unwrap()),
            offset: u64::from_le_bytes(bytes[8..16].try_into().unwrap()),
            value_len: u32::from_le_bytes(bytes[16..20].try_into().unwrap()),
            value_xxh3: u64::from_le_bytes(bytes[20..28].try_into().unwrap()),
        })
    }
}

/// Compute total serialized blob frame byte length using checked arithmetic.
pub fn blob_frame_bytes_len(key_len: usize, value_len: usize) -> Result<u64, SstKvsError> {
    let body_len = 4u64
        .checked_add(key_len as u64)
        .and_then(|v| v.checked_add(8))
        .and_then(|v| v.checked_add(4))
        .and_then(|v| v.checked_add(value_len as u64))
        .ok_or_else(|| SstKvsError::Overflow("blob frame body size overflow".into()))?;
    if body_len == 0 || body_len > MAX_BLOB_BODY_BYTES as u64 {
        return Err(SstKvsError::Overflow(format!(
            "blob frame body size {body_len} exceeds MAX_BLOB_BODY_BYTES ({MAX_BLOB_BODY_BYTES})"
        )));
    }
    (FRAME_HEADER_LEN as u64)
        .checked_add(body_len)
        .ok_or_else(|| SstKvsError::Overflow("blob frame total size overflow".into()))
}

/// SST entry payload discriminant stored inside `SstTable` data blocks.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SstEntryValue {
    Tombstone,
    Inline(Vec<u8>),
    Separated(BlobPtr),
}

/// A single sorted entry inside an `SstTable`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SstEntry {
    pub key: Vec<u8>,
    pub meta: Vec<u8>,
    pub value: SstEntryValue,
}

/// Write operation accepted by [`TieredSstKvs::commit_delta`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KvWriteOp {
    Tombstone {
        key: Vec<u8>,
        meta: Vec<u8>,
    },
    Inline {
        key: Vec<u8>,
        meta: Vec<u8>,
        bytes: Vec<u8>,
    },
    Separate {
        key: Vec<u8>,
        meta: Vec<u8>,
        value: Vec<u8>,
        version_or_stamp: u64,
    },
    KeepPtr {
        key: Vec<u8>,
        meta: Vec<u8>,
        ptr: BlobPtr,
    },
}

/// Metadata tracked in `MANIFEST` for one immutable SST table.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SstMeta {
    pub sst_id: u64,
    pub level: u8,
    pub min_key: Vec<u8>,
    pub max_key: Vec<u8>,
    pub stream_slot: Option<u64>,
    pub entry_count: u64,
    pub file_size: u64,
    pub file_xxh3: u64,
    pub next_seq_no: u64,
}

/// Metadata tracked in `MANIFEST` for one blob log segment.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobSegmentMeta {
    pub total_bytes: u64,
    pub live_bytes: u64,
    pub acked_tail_offset: u64,
}

/// Atomic committed manifest persisted at `<root>/MANIFEST` (`HKVMNF01`).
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

impl SstManifest {
    pub fn empty(kv_sep_threshold_bytes: usize) -> Self {
        Self {
            format_version: FORMAT_VERSION,
            kv_sep_threshold_bytes: kv_sep_threshold_bytes as u64,
            next_sst_id: 1,
            active_blob_seg: 0,
            next_seq_no: 0,
            snapshot_manifest: String::new(),
            snapshot_schema_version: 1,
            snapshot_meta_bytes: Vec::new(),
            l0_tables: Vec::new(),
            l1_tables: Vec::new(),
            blob_segments: BTreeMap::new(),
        }
    }
}

/// Point-in-time diagnostic counters for [`TieredSstKvs`] and [`TieredKvEngine`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TieredSstStatsSnapshot {
    pub l0_count: usize,
    pub l1_count: usize,
    pub blob_segments: usize,
    pub blob_total_bytes: u64,
    pub blob_live_bytes: u64,
    pub blob_bytes_written: u64,
    pub blob_bytes_rewritten_compaction: u64,
    pub blob_bytes_rewritten_gc: u64,
    pub blob_bytes_gc_reclaimed: u64,
    pub sst_bytes_written: u64,
    pub cold_evictions: u64,
    pub cold_hydrations: u64,
    pub hydration_bytes: u64,
    pub hot_bytes_payload: u64,
    pub bloom_negatives: u64,
    pub compactions_run: u64,
    pub gc_runs: u64,
    pub torn_tails_truncated: u64,
    pub orphan_tmps_removed: u64,
}

#[derive(Default)]
struct SstStats {
    blob_bytes_written: AtomicU64,
    blob_bytes_rewritten_compaction: AtomicU64,
    blob_bytes_rewritten_gc: AtomicU64,
    blob_bytes_gc_reclaimed: AtomicU64,
    sst_bytes_written: AtomicU64,
    bloom_negatives: AtomicU64,
    compactions_run: AtomicU64,
    gc_runs: AtomicU64,
    torn_tails_truncated: AtomicU64,
    orphan_tmps_removed: AtomicU64,
}

/// Read-only verification status for an `sst_kvs/` directory.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SstKvsVerifyStatus {
    Ok,
    TornTail,
    Corrupt,
}

/// Read-only inspection report produced by [`inspect_sst_kvs_dir_read_only`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SstKvsInspectReport {
    pub status: SstKvsVerifyStatus,
    pub manifest_valid: bool,
    pub manifest_next_seq_no: Option<u64>,
    pub l0_count: usize,
    pub l1_count: usize,
    pub blob_segment_count: usize,
    pub blob_live_bytes: u64,
    pub blob_total_bytes: u64,
    pub staging_files: Vec<String>,
    pub torn_tail_candidates: Vec<String>,
    pub corruption_findings: Vec<String>,
}

// ---------------------------------------------------------------------------
// Low-level positional I/O, framing, and directory sync helpers
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct PositionalFile {
    #[cfg(unix)]
    file: Arc<File>,
    #[cfg(not(unix))]
    file: Arc<Mutex<File>>,
}

impl PositionalFile {
    fn open_read_only(path: &Path) -> Result<Self, SstKvsError> {
        let f = File::open(path)?;
        Ok(Self::from_file(f))
    }

    fn from_file(f: File) -> Self {
        #[cfg(unix)]
        {
            Self { file: Arc::new(f) }
        }
        #[cfg(not(unix))]
        {
            Self {
                file: Arc::new(Mutex::new(f)),
            }
        }
    }

    fn file_len(&self) -> Result<u64, SstKvsError> {
        #[cfg(unix)]
        {
            Ok(self.file.metadata()?.len())
        }
        #[cfg(not(unix))]
        {
            let guard = self.file.lock().unwrap_or_else(|e| e.into_inner());
            Ok(guard.metadata()?.len())
        }
    }

    fn read_exact_at(&self, offset: u64, buf: &mut [u8]) -> Result<(), SstKvsError> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::FileExt;
            let mut done = 0usize;
            while done < buf.len() {
                let pos = offset
                    .checked_add(done as u64)
                    .ok_or_else(|| SstKvsError::Overflow("read_at offset overflow".into()))?;
                match self.file.read_at(&mut buf[done..], pos) {
                    Ok(0) => {
                        return Err(SstKvsError::Io(format!(
                            "unexpected EOF at offset {pos} (read {done}/{})",
                            buf.len()
                        )));
                    }
                    Ok(n) => done += n,
                    Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                    Err(e) => return Err(e.into()),
                }
            }
            Ok(())
        }
        #[cfg(not(unix))]
        {
            let mut guard = self.file.lock().unwrap_or_else(|e| e.into_inner());
            guard.seek(SeekFrom::Start(offset))?;
            guard.read_exact(buf)?;
            Ok(())
        }
    }
}

#[cfg(unix)]
fn sync_dir_if(dir: &Path, fsync: bool) -> Result<(), SstKvsError> {
    if !fsync {
        return Ok(());
    }
    let f = File::open(dir)?;
    f.sync_all()?;
    Ok(())
}

#[cfg(not(unix))]
fn sync_dir_if(_dir: &Path, _fsync: bool) -> Result<(), SstKvsError> {
    Ok(())
}

fn write_atomic_file(
    tmp_path: &Path,
    final_path: &Path,
    bytes: &[u8],
    fsync: bool,
) -> Result<(), SstKvsError> {
    let mut f = File::create(tmp_path)?;
    f.write_all(bytes)?;
    if fsync {
        f.sync_all()?;
    }
    drop(f);
    fs::rename(tmp_path, final_path)?;
    if let Some(parent) = final_path.parent() {
        sync_dir_if(parent, fsync)?;
    }
    Ok(())
}

fn read_u32_le(buf: &[u8], cur: &mut usize) -> Option<u32> {
    let end = cur.checked_add(4)?;
    let s = buf.get(*cur..end)?;
    *cur = end;
    Some(u32::from_le_bytes(s.try_into().ok()?))
}

fn read_u64_le(buf: &[u8], cur: &mut usize) -> Option<u64> {
    let end = cur.checked_add(8)?;
    let s = buf.get(*cur..end)?;
    *cur = end;
    Some(u64::from_le_bytes(s.try_into().ok()?))
}

fn read_slice<'a>(buf: &'a [u8], cur: &mut usize, len: usize) -> Option<&'a [u8]> {
    let end = cur.checked_add(len)?;
    let s = buf.get(*cur..end)?;
    *cur = end;
    Some(s)
}

fn encode_frame(magic: &[u8; 8], body: &[u8], max_body: usize) -> Result<Vec<u8>, SstKvsError> {
    if body.is_empty() || body.len() > max_body {
        return Err(SstKvsError::Overflow(format!(
            "frame body length {} outside 1..={max_body}",
            body.len()
        )));
    }
    let crc = xxh3_64(body);
    let mut out = Vec::with_capacity(FRAME_HEADER_LEN + body.len());
    out.extend_from_slice(magic);
    out.extend_from_slice(&(body.len() as u32).to_le_bytes());
    out.extend_from_slice(&crc.to_le_bytes());
    out.extend_from_slice(body);
    Ok(out)
}

fn read_exact_framed_file(
    path: &Path,
    expected_magic: &[u8; 8],
    max_body: usize,
) -> Result<Vec<u8>, SstKvsError> {
    let meta = fs::symlink_metadata(path)?;
    if meta.file_type().is_symlink() || !meta.file_type().is_file() {
        return Err(SstKvsError::CorruptTree(format!(
            "expected regular non-symlink file at {}",
            path.display()
        )));
    }
    let file_len = meta.len();
    if file_len < FRAME_HEADER_LEN as u64 {
        return Err(SstKvsError::CorruptManifest(format!(
            "truncated frame header ({file_len} B) in {}",
            path.display()
        )));
    }
    let mut file = File::open(path)?;
    let mut header = [0u8; FRAME_HEADER_LEN];
    file.read_exact(&mut header)?;
    if &header[0..8] != expected_magic {
        return Err(SstKvsError::CorruptManifest(format!(
            "bad magic in {}",
            path.display()
        )));
    }
    let body_len = u32::from_le_bytes(header[8..12].try_into().unwrap()) as usize;
    if body_len == 0 || body_len > max_body {
        return Err(SstKvsError::CorruptManifest(format!(
            "invalid frame body_len {body_len} in {}",
            path.display()
        )));
    }
    let expected_total = (FRAME_HEADER_LEN as u64)
        .checked_add(body_len as u64)
        .ok_or_else(|| SstKvsError::Overflow("frame length overflow".into()))?;
    if file_len != expected_total {
        return Err(SstKvsError::CorruptManifest(format!(
            "frame size mismatch in {}: file_len={file_len}, expected={expected_total}",
            path.display()
        )));
    }
    let expected_crc = u64::from_le_bytes(header[12..20].try_into().unwrap());
    let mut body = vec![0u8; body_len];
    file.read_exact(&mut body)?;
    if xxh3_64(&body) != expected_crc {
        return Err(SstKvsError::CorruptManifest(format!(
            "frame XXH3-64 mismatch in {}",
            path.display()
        )));
    }
    Ok(body)
}

/// Read and verify `<dir>/MANIFEST` strictly read-only.
pub fn read_manifest_file(dir: &Path) -> Result<SstManifest, SstKvsError> {
    let body = read_exact_framed_file(
        &dir.join(MANIFEST_FILE_NAME),
        MANIFEST_MAGIC,
        MAX_MANIFEST_BODY_BYTES,
    )?;
    let manifest: SstManifest =
        bincode::deserialize(&body).map_err(|e| SstKvsError::CorruptManifest(e.to_string()))?;
    if manifest.format_version != FORMAT_VERSION {
        return Err(SstKvsError::CorruptManifest(format!(
            "unsupported MANIFEST format_version {}",
            manifest.format_version
        )));
    }
    if manifest.kv_sep_threshold_bytes == 0 {
        return Err(SstKvsError::CorruptManifest(
            "MANIFEST kv_sep_threshold_bytes is 0".into(),
        ));
    }
    Ok(manifest)
}

fn write_manifest_atomic(
    dir: &Path,
    manifest: &SstManifest,
    fsync: bool,
) -> Result<(), SstKvsError> {
    let body = bincode::serialize(manifest).map_err(|e| SstKvsError::Encoding(e.to_string()))?;
    let frame = encode_frame(MANIFEST_MAGIC, &body, MAX_MANIFEST_BODY_BYTES)?;
    let tmp = dir.join(format!("{MANIFEST_FILE_NAME}.tmp"));
    let dest = dir.join(MANIFEST_FILE_NAME);
    write_atomic_file(&tmp, &dest, &frame, fsync)
}

// ---------------------------------------------------------------------------
// BlobLog encoding, positional pread, and sequential verification
// ---------------------------------------------------------------------------

fn encode_blob_frame(
    key: &[u8],
    version_or_stamp: u64,
    value: &[u8],
) -> Result<(Vec<u8>, u64 /* value_xxh3 */), SstKvsError> {
    let key_len = u32::try_from(key.len())
        .map_err(|_| SstKvsError::Overflow("blob key exceeds u32::MAX".into()))?;
    let val_len = u32::try_from(value.len())
        .map_err(|_| SstKvsError::Overflow("blob value exceeds u32::MAX".into()))?;
    let total = blob_frame_bytes_len(key.len(), value.len())?;
    let body_len = (total - FRAME_HEADER_LEN as u64) as usize;
    let mut body = Vec::with_capacity(body_len);
    body.extend_from_slice(&key_len.to_le_bytes());
    body.extend_from_slice(key);
    body.extend_from_slice(&version_or_stamp.to_le_bytes());
    body.extend_from_slice(&val_len.to_le_bytes());
    body.extend_from_slice(value);
    let val_xxh3 = xxh3_64(value);
    let frame = encode_frame(BLOB_MAGIC, &body, MAX_BLOB_BODY_BYTES)?;
    Ok((frame, val_xxh3))
}

fn decode_blob_body(body: &[u8]) -> Result<(&[u8], u64, &[u8]), SstKvsError> {
    let mut cur = 0usize;
    let key_len = read_u32_le(body, &mut cur)
        .ok_or_else(|| SstKvsError::CorruptBlob("truncated blob key_len".into()))?
        as usize;
    let key = read_slice(body, &mut cur, key_len)
        .ok_or_else(|| SstKvsError::CorruptBlob("truncated blob key bytes".into()))?;
    let version_or_stamp = read_u64_le(body, &mut cur)
        .ok_or_else(|| SstKvsError::CorruptBlob("truncated blob version_or_stamp".into()))?;
    let val_len = read_u32_le(body, &mut cur)
        .ok_or_else(|| SstKvsError::CorruptBlob("truncated blob value_len".into()))?
        as usize;
    let value = read_slice(body, &mut cur, val_len)
        .ok_or_else(|| SstKvsError::CorruptBlob("truncated blob value bytes".into()))?;
    if cur != body.len() {
        return Err(SstKvsError::CorruptBlob(format!(
            "trailing bytes in blob body: parsed {cur} of {}",
            body.len()
        )));
    }
    Ok((key, version_or_stamp, value))
}

fn read_blob_from_handle(
    handle: &PositionalFile,
    ptr: &BlobPtr,
    expected_key: &[u8],
) -> Result<Vec<u8>, SstKvsError> {
    let file_len = handle.file_len()?;
    let hdr_end = ptr
        .offset
        .checked_add(FRAME_HEADER_LEN as u64)
        .ok_or_else(|| SstKvsError::CorruptBlob("blob header offset overflow".into()))?;
    if hdr_end > file_len {
        return Err(SstKvsError::CorruptBlob(format!(
            "blob seg {} offset {} header past EOF ({file_len})",
            ptr.segment_id, ptr.offset
        )));
    }
    let mut header = [0u8; FRAME_HEADER_LEN];
    handle.read_exact_at(ptr.offset, &mut header)?;
    if &header[0..8] != BLOB_MAGIC {
        return Err(SstKvsError::CorruptBlob(format!(
            "bad blob magic at seg {} offset {}",
            ptr.segment_id, ptr.offset
        )));
    }
    let body_len = u32::from_le_bytes(header[8..12].try_into().unwrap()) as usize;
    if body_len == 0 || body_len > MAX_BLOB_BODY_BYTES {
        return Err(SstKvsError::CorruptBlob(format!(
            "invalid blob body_len {body_len} at seg {} offset {}",
            ptr.segment_id, ptr.offset
        )));
    }
    let body_end = hdr_end
        .checked_add(body_len as u64)
        .ok_or_else(|| SstKvsError::CorruptBlob("blob frame end offset overflow".into()))?;
    if body_end > file_len {
        return Err(SstKvsError::CorruptBlob(format!(
            "truncated blob body at seg {} offset {} (end {body_end} > {file_len})",
            ptr.segment_id, ptr.offset
        )));
    }
    let expected_crc = u64::from_le_bytes(header[12..20].try_into().unwrap());
    let mut body = vec![0u8; body_len];
    handle.read_exact_at(hdr_end, &mut body)?;
    if xxh3_64(&body) != expected_crc {
        return Err(SstKvsError::CorruptBlob(format!(
            "blob frame XXH3-64 mismatch at seg {} offset {}",
            ptr.segment_id, ptr.offset
        )));
    }
    let (key, _stamp, value) = decode_blob_body(&body)?;
    if key != expected_key {
        return Err(SstKvsError::CorruptBlob(format!(
            "blob key mismatch at seg {} offset {}",
            ptr.segment_id, ptr.offset
        )));
    }
    if value.len() != ptr.value_len as usize {
        return Err(SstKvsError::CorruptBlob(format!(
            "blob value_len mismatch at seg {} offset {}: got {}, ptr {}",
            ptr.segment_id,
            ptr.offset,
            value.len(),
            ptr.value_len
        )));
    }
    if xxh3_64(value) != ptr.value_xxh3 {
        return Err(SstKvsError::CorruptBlob(format!(
            "blob value_xxh3 mismatch at seg {} offset {}",
            ptr.segment_id, ptr.offset
        )));
    }
    Ok(value.to_vec())
}

struct BlobScanResult {
    valid_len: u64,
    torn_tail: bool,
    corrupt_detail: Option<String>,
    /// Verified frame metadata for every referenced offset seen on disk.
    frame_map: HashMap<u64, u64>,
}

fn scan_blob_segment_read_only(
    seg_id: u64,
    path: &Path,
    is_newest_active: bool,
    acked_tail_offset: u64,
    referenced: &[(Vec<u8>, BlobPtr)],
) -> Result<BlobScanResult, SstKvsError> {
    let meta = fs::symlink_metadata(path)?;
    if meta.file_type().is_symlink() || !meta.file_type().is_file() {
        return Ok(BlobScanResult {
            valid_len: 0,
            torn_tail: false,
            corrupt_detail: Some(format!("blob segment {} is symlink or non-file", path.display())),
            frame_map: HashMap::new(),
        });
    }
    let total_len = meta.len();
    let mut file = File::open(path)?;

    let mut ref_by_offset: HashMap<u64, Vec<(&[u8], BlobPtr)>> = HashMap::new();
    let mut referenced_max_end = 0u64;
    for (key, ptr) in referenced {
        let f_end = ptr
            .offset
            .checked_add(blob_frame_bytes_len(key.len(), ptr.value_len as usize)?)
            .ok_or_else(|| SstKvsError::CorruptBlob("referenced BlobPtr offset overflow".into()))?;
        referenced_max_end = referenced_max_end.max(f_end);
        ref_by_offset
            .entry(ptr.offset)
            .or_default()
            .push((key.as_slice(), *ptr));
    }

    let mut offset = 0u64;
    let mut torn_tail = false;
    let mut corrupt_detail: Option<String> = None;
    let mut frame_map: HashMap<u64, u64> = HashMap::new();

    while offset < total_len {
        let remaining = total_len - offset;
        if remaining < FRAME_HEADER_LEN as u64 {
            let mut prefix = vec![0u8; remaining as usize];
            file.seek(SeekFrom::Start(offset))?;
            file.read_exact(&mut prefix)?;
            let mlen = prefix.len().min(BLOB_MAGIC.len());
            if is_newest_active
                && offset >= referenced_max_end
                && offset >= acked_tail_offset
                && prefix[..mlen] == BLOB_MAGIC[..mlen]
            {
                torn_tail = true;
            } else {
                corrupt_detail = Some(format!(
                    "corrupt trailing blob header in seg {seg_id} at offset {offset} (is_newest_active={is_newest_active}, ref_max_end={referenced_max_end}, acked={acked_tail_offset})"
                ));
            }
            break;
        }

        let mut header = [0u8; FRAME_HEADER_LEN];
        file.seek(SeekFrom::Start(offset))?;
        file.read_exact(&mut header)?;
        if &header[0..8] != BLOB_MAGIC {
            corrupt_detail = Some(format!("bad blob magic in seg {seg_id} at offset {offset}"));
            break;
        }
        let body_len = u32::from_le_bytes(header[8..12].try_into().unwrap()) as usize;
        if body_len == 0 || body_len > MAX_BLOB_BODY_BYTES {
            corrupt_detail = Some(format!(
                "invalid blob body_len {body_len} in seg {seg_id} at offset {offset}"
            ));
            break;
        }
        let frame_total = match (FRAME_HEADER_LEN as u64).checked_add(body_len as u64) {
            Some(v) => v,
            None => {
                corrupt_detail = Some(format!(
                    "blob frame offset overflow in seg {seg_id} at offset {offset}"
                ));
                break;
            }
        };
        if remaining < frame_total {
            if is_newest_active && offset >= referenced_max_end && offset >= acked_tail_offset {
                torn_tail = true;
            } else {
                corrupt_detail = Some(format!(
                    "truncated blob frame in seg {seg_id} at offset {offset} (remaining={remaining} < {frame_total}, is_newest_active={is_newest_active})"
                ));
            }
            break;
        }

        let expected_crc = u64::from_le_bytes(header[12..20].try_into().unwrap());
        let mut body = vec![0u8; body_len];
        file.read_exact(&mut body)?;
        if xxh3_64(&body) != expected_crc {
            corrupt_detail = Some(format!(
                "blob frame XXH3-64 mismatch in seg {seg_id} at offset {offset}"
            ));
            break;
        }
        let (key, _stamp, value) = match decode_blob_body(&body) {
            Ok(decoded) => decoded,
            Err(e) => {
                corrupt_detail = Some(format!(
                    "blob decode error in seg {seg_id} at offset {offset}: {e}"
                ));
                break;
            }
        };
        if let Some(expected_refs) = ref_by_offset.remove(&offset) {
            let val_crc = xxh3_64(value);
            for (exp_key, exp_ptr) in expected_refs {
                if key != exp_key
                    || value.len() != exp_ptr.value_len as usize
                    || val_crc != exp_ptr.value_xxh3
                {
                    corrupt_detail = Some(format!(
                        "referenced BlobPtr mismatch in seg {seg_id} at offset {offset}"
                    ));
                    break;
                }
            }
            if corrupt_detail.is_some() {
                break;
            }
        }
        frame_map.insert(offset, frame_total);
        offset = match offset.checked_add(frame_total) {
            Some(next) => next,
            None => {
                corrupt_detail = Some(format!("blob segment {seg_id} offset overflow"));
                break;
            }
        };
    }

    if corrupt_detail.is_none() && !ref_by_offset.is_empty() {
        let missing_off = ref_by_offset.keys().min().copied().unwrap_or(0);
        corrupt_detail = Some(format!(
            "referenced BlobPtr offset {missing_off} does not start a valid frame boundary in seg {seg_id}"
        ));
    }

    Ok(BlobScanResult {
        valid_len: offset,
        torn_tail,
        corrupt_detail,
        frame_map,
    })
}

struct BlobLogWriter {
    blobs_dir: PathBuf,
    max_segment_bytes: u64,
    active_seg: u64,
    active_len: u64,
    active_file: Option<(u64, File)>,
    handles: Mutex<HashMap<u64, PositionalFile>>,
    dirty_segs: HashSet<u64>,
}

impl BlobLogWriter {
    fn new(blobs_dir: PathBuf, max_segment_bytes: u64, active_seg: u64, active_len: u64) -> Self {
        Self {
            blobs_dir,
            max_segment_bytes,
            active_seg,
            active_len,
            active_file: None,
            handles: Mutex::new(HashMap::new()),
            dirty_segs: HashSet::new(),
        }
    }

    fn cache_read_handle(&self, seg_id: u64) -> Result<PositionalFile, SstKvsError> {
        {
            let guard = self.handles.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(h) = guard.get(&seg_id) {
                return Ok(h.clone());
            }
        }
        let path = self.blobs_dir.join(blob_segment_file_name(seg_id));
        if !path.exists() {
            return Err(SstKvsError::CorruptBlob(format!(
                "missing blob segment file {}",
                path.display()
            )));
        }
        let handle = PositionalFile::open_read_only(&path)?;
        let mut guard = self.handles.lock().unwrap_or_else(|e| e.into_inner());
        guard.insert(seg_id, handle.clone());
        Ok(handle)
    }

    fn drop_handle(&self, seg_id: u64) {
        let mut guard = self.handles.lock().unwrap_or_else(|e| e.into_inner());
        guard.remove(&seg_id);
    }

    fn ensure_active_file(&mut self, fsync: bool) -> Result<(u64, &mut File), SstKvsError> {
        let need_open = self
            .active_file
            .as_ref()
            .is_none_or(|(seg, _)| *seg != self.active_seg);
        if need_open {
            if let Some((old_seg, old_f)) = self.active_file.take() {
                if fsync && self.dirty_segs.remove(&old_seg) {
                    old_f.sync_all()?;
                }
            }
            let path = self.blobs_dir.join(blob_segment_file_name(self.active_seg));
            let created = !path.exists();
            let mut file = OpenOptions::new()
                .create(true)
                .read(true)
                .append(true)
                .open(&path)?;
            if created {
                sync_dir_if(&self.blobs_dir, fsync)?;
            }
            let len = file.seek(SeekFrom::End(0))?;
            self.active_len = len;
            let read_handle = PositionalFile::open_read_only(&path)?;
            self.handles
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(self.active_seg, read_handle);
            self.active_file = Some((self.active_seg, file));
        }
        let (seg, f) = self.active_file.as_mut().expect("active file opened");
        Ok((*seg, f))
    }

    fn roll_segment(&mut self, fsync: bool) -> Result<(), SstKvsError> {
        if let Some((old_seg, old_f)) = self.active_file.take() {
            if fsync && self.dirty_segs.remove(&old_seg) {
                old_f.sync_all()?;
            }
        }
        self.active_seg = self
            .active_seg
            .checked_add(1)
            .ok_or_else(|| SstKvsError::Overflow("blob segment id overflow".into()))?;
        self.active_len = 0;
        Ok(())
    }

    fn append_blob(
        &mut self,
        key: &[u8],
        version_or_stamp: u64,
        value: &[u8],
        fsync: bool,
    ) -> Result<(BlobPtr, u64 /* frame_bytes */), SstKvsError> {
        let (frame, value_xxh3) = encode_blob_frame(key, version_or_stamp, value)?;
        let frame_len = frame.len() as u64;
        if self.active_len > 0
            && self
                .active_len
                .saturating_add(frame_len)
                > self.max_segment_bytes
        {
            self.roll_segment(fsync)?;
        }
        let (seg_id, file) = self.ensure_active_file(fsync)?;
        file.write_all(&frame)?;
        let offset = self.active_len;
        self.active_len = offset
            .checked_add(frame_len)
            .ok_or_else(|| SstKvsError::Overflow("blob segment offset overflow".into()))?;
        self.dirty_segs.insert(seg_id);
        let ptr = BlobPtr {
            segment_id: seg_id,
            offset,
            value_len: value.len() as u32,
            value_xxh3,
        };
        Ok((ptr, frame_len))
    }

    fn sync_dirty(&mut self, fsync: bool) -> Result<(), SstKvsError> {
        if !fsync {
            self.dirty_segs.clear();
            return Ok(());
        }
        if let Some((seg, f)) = self.active_file.as_ref() {
            if self.dirty_segs.remove(seg) {
                f.sync_all()?;
            }
        }
        for seg in self.dirty_segs.drain() {
            let path = self.blobs_dir.join(blob_segment_file_name(seg));
            if path.exists() {
                let f = File::open(&path)?;
                f.sync_all()?;
            }
        }
        sync_dir_if(&self.blobs_dir, true)?;
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// SstTable (Bloom filter, sparse index, 4 KiB blocks, 53 B footer)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct SstIndexEntry {
    first_key: Vec<u8>,
    block_offset: u64,
    block_len: u32,
}

#[derive(Clone, Debug)]
struct SstBloom {
    bit_len: u32,
    hash_fns: u8,
    bits: Vec<u8>,
}

impl SstBloom {
    fn new(entry_count: usize) -> Result<Self, SstKvsError> {
        let desired = entry_count
            .max(1)
            .checked_mul(BLOOM_BITS_PER_KEY)
            .ok_or_else(|| SstKvsError::Overflow("bloom bit_len overflow".into()))?
            .max(64);
        let bit_len = desired.min(MAX_BLOOM_BITS as usize) as u32;
        let byte_len = (bit_len as usize).div_ceil(8);
        Ok(Self {
            bit_len,
            hash_fns: BLOOM_HASH_FNS,
            bits: vec![0u8; byte_len],
        })
    }

    fn insert(&mut self, key: &[u8]) {
        let num_bits = u64::from(self.bit_len);
        if num_bits == 0 {
            return;
        }
        let h1 = xxh3_64(key);
        let h2 = h1.rotate_right(17) | 1;
        for i in 0..self.hash_fns {
            let bit = (h1.wrapping_add(u64::from(i).wrapping_mul(h2)) % num_bits) as usize;
            self.bits[bit / 8] |= 1 << (bit % 8);
        }
    }

    fn may_contain(&self, key: &[u8]) -> bool {
        let num_bits = u64::from(self.bit_len);
        if num_bits == 0 {
            return false;
        }
        let h1 = xxh3_64(key);
        let h2 = h1.rotate_right(17) | 1;
        for i in 0..self.hash_fns {
            let bit = (h1.wrapping_add(u64::from(i).wrapping_mul(h2)) % num_bits) as usize;
            if (self.bits[bit / 8] & (1 << (bit % 8))) == 0 {
                return false;
            }
        }
        true
    }

    fn encode(&self) -> Vec<u8> {
        let mut payload = Vec::with_capacity(4 + self.bits.len());
        payload.extend_from_slice(&self.bit_len.to_le_bytes());
        payload.extend_from_slice(&self.bits);
        let crc = xxh3_64(&payload);
        payload.extend_from_slice(&crc.to_le_bytes());
        payload
    }

    fn decode(buf: &[u8], hash_fns: u8) -> Result<Self, SstKvsError> {
        if buf.len() < 4 + 8 {
            return Err(SstKvsError::CorruptSst("bloom section too short".into()));
        }
        let payload = &buf[..buf.len() - 8];
        let expected_crc = u64::from_le_bytes(buf[buf.len() - 8..].try_into().unwrap());
        if xxh3_64(payload) != expected_crc {
            return Err(SstKvsError::CorruptSst("bloom XXH3-64 mismatch".into()));
        }
        let mut cur = 0usize;
        let bit_len = read_u32_le(payload, &mut cur)
            .ok_or_else(|| SstKvsError::CorruptSst("truncated bloom bit_len".into()))?;
        if bit_len == 0 || bit_len > MAX_BLOOM_BITS {
            return Err(SstKvsError::CorruptSst(format!(
                "invalid bloom bit_len {bit_len} (must be 1..={MAX_BLOOM_BITS})"
            )));
        }
        let byte_len = (bit_len as usize).div_ceil(8);
        let bits = read_slice(payload, &mut cur, byte_len)
            .ok_or_else(|| SstKvsError::CorruptSst("truncated bloom bitset".into()))?;
        if cur != payload.len() {
            return Err(SstKvsError::CorruptSst("trailing bytes in bloom section".into()));
        }
        Ok(Self {
            bit_len,
            hash_fns,
            bits: bits.to_vec(),
        })
    }
}

#[derive(Clone, Copy, Debug)]
struct SstFooter {
    entry_count: u64,
    index_offset: u64,
    index_len: u32,
    bloom_offset: u64,
    bloom_len: u32,
    bloom_hash_fns: u8,
}

impl SstFooter {
    fn encode(&self) -> [u8; SST_FOOTER_LEN] {
        let mut out = [0u8; SST_FOOTER_LEN];
        out[0..8].copy_from_slice(SST_MAGIC);
        out[8..10].copy_from_slice(&FORMAT_VERSION.to_le_bytes());
        out[10..12].copy_from_slice(&0u16.to_le_bytes()); // flags
        out[12..20].copy_from_slice(&self.entry_count.to_le_bytes());
        out[20..28].copy_from_slice(&self.index_offset.to_le_bytes());
        out[28..32].copy_from_slice(&self.index_len.to_le_bytes());
        out[32..40].copy_from_slice(&self.bloom_offset.to_le_bytes());
        out[40..44].copy_from_slice(&self.bloom_len.to_le_bytes());
        out[44] = self.bloom_hash_fns;
        let crc = xxh3_64(&out[0..45]);
        out[45..53].copy_from_slice(&crc.to_le_bytes());
        out
    }

    fn decode(buf: &[u8; SST_FOOTER_LEN], file_len: u64) -> Result<Self, SstKvsError> {
        if &buf[0..8] != SST_MAGIC {
            return Err(SstKvsError::CorruptSst("bad SST footer magic".into()));
        }
        let expected_crc = u64::from_le_bytes(buf[45..53].try_into().unwrap());
        if xxh3_64(&buf[0..45]) != expected_crc {
            return Err(SstKvsError::CorruptSst("SST footer XXH3-64 mismatch".into()));
        }
        let version = u16::from_le_bytes(buf[8..10].try_into().unwrap());
        let flags = u16::from_le_bytes(buf[10..12].try_into().unwrap());
        if version != FORMAT_VERSION || flags != 0 {
            return Err(SstKvsError::CorruptSst(format!(
                "unsupported SST footer version={version} flags={flags}"
            )));
        }
        let entry_count = u64::from_le_bytes(buf[12..20].try_into().unwrap());
        let index_offset = u64::from_le_bytes(buf[20..28].try_into().unwrap());
        let index_len = u32::from_le_bytes(buf[28..32].try_into().unwrap());
        let bloom_offset = u64::from_le_bytes(buf[32..40].try_into().unwrap());
        let bloom_len = u32::from_le_bytes(buf[40..44].try_into().unwrap());
        let bloom_hash_fns = buf[44];
        if bloom_hash_fns == 0 || bloom_hash_fns > 32 {
            return Err(SstKvsError::CorruptSst(format!(
                "invalid bloom_hash_fns {bloom_hash_fns}"
            )));
        }
        let footer_off = file_len
            .checked_sub(SST_FOOTER_LEN as u64)
            .ok_or_else(|| SstKvsError::CorruptSst("SST file smaller than footer".into()))?;
        if index_offset < SST_PREFIX_LEN as u64 {
            return Err(SstKvsError::CorruptSst("SST index_offset before prefix".into()));
        }
        if (index_len as usize) > MAX_SST_BLOCK_BYTES || (bloom_len as usize) > MAX_SST_BLOCK_BYTES {
            return Err(SstKvsError::CorruptSst("SST index or bloom exceeds max size".into()));
        }
        if index_offset.checked_add(u64::from(index_len)) != Some(bloom_offset) {
            return Err(SstKvsError::CorruptSst(
                "SST footer invariant failed: index_offset + index_len != bloom_offset".into(),
            ));
        }
        if bloom_offset.checked_add(u64::from(bloom_len)) != Some(footer_off) {
            return Err(SstKvsError::CorruptSst(
                "SST footer invariant failed: bloom_offset + bloom_len != footer_off".into(),
            ));
        }
        Ok(Self {
            entry_count,
            index_offset,
            index_len,
            bloom_offset,
            bloom_len,
            bloom_hash_fns,
        })
    }
}

fn encode_data_block(entries: &[&SstEntry]) -> Result<Vec<u8>, SstKvsError> {
    let mut payload = Vec::with_capacity(DATA_BLOCK_TARGET_BYTES);
    let count = u32::try_from(entries.len())
        .map_err(|_| SstKvsError::Overflow("block entry_count overflow".into()))?;
    payload.extend_from_slice(&count.to_le_bytes());
    for entry in entries {
        let klen = u32::try_from(entry.key.len())
            .map_err(|_| SstKvsError::Overflow("SST key length overflow".into()))?;
        let mlen = u32::try_from(entry.meta.len())
            .map_err(|_| SstKvsError::Overflow("SST meta length overflow".into()))?;
        payload.extend_from_slice(&klen.to_le_bytes());
        payload.extend_from_slice(&entry.key);
        payload.extend_from_slice(&mlen.to_le_bytes());
        payload.extend_from_slice(&entry.meta);
        match &entry.value {
            SstEntryValue::Tombstone => payload.push(ENTRY_TAG_TOMBSTONE),
            SstEntryValue::Inline(bytes) => {
                payload.push(ENTRY_TAG_INLINE);
                let vlen = u32::try_from(bytes.len())
                    .map_err(|_| SstKvsError::Overflow("inline value length overflow".into()))?;
                payload.extend_from_slice(&vlen.to_le_bytes());
                payload.extend_from_slice(bytes);
            }
            SstEntryValue::Separated(ptr) => {
                payload.push(ENTRY_TAG_SEPARATED);
                payload.extend_from_slice(&ptr.encode_le());
            }
        }
    }
    if payload.len() > MAX_SST_BLOCK_BYTES {
        return Err(SstKvsError::Overflow(format!(
            "SST data block {} exceeds MAX_SST_BLOCK_BYTES ({MAX_SST_BLOCK_BYTES})",
            payload.len()
        )));
    }
    let crc = xxh3_64(&payload);
    payload.extend_from_slice(&crc.to_le_bytes());
    Ok(payload)
}

fn decode_data_block(raw: &[u8]) -> Result<Vec<SstEntry>, SstKvsError> {
    if raw.len() < 4 + 8 {
        return Err(SstKvsError::CorruptSst("SST data block too short".into()));
    }
    if raw.len() > MAX_SST_BLOCK_BYTES + 8 {
        return Err(SstKvsError::CorruptSst("SST data block exceeds max size".into()));
    }
    let payload = &raw[..raw.len() - 8];
    let expected_crc = u64::from_le_bytes(raw[raw.len() - 8..].try_into().unwrap());
    if xxh3_64(payload) != expected_crc {
        return Err(SstKvsError::CorruptSst("SST data block XXH3-64 mismatch".into()));
    }
    let mut cur = 0usize;
    let count = read_u32_le(payload, &mut cur)
        .ok_or_else(|| SstKvsError::CorruptSst("truncated block entry_count".into()))?
        as usize;
    let mut out = Vec::with_capacity(count.min(1024));
    for _ in 0..count {
        let klen = read_u32_le(payload, &mut cur)
            .ok_or_else(|| SstKvsError::CorruptSst("truncated SST key_len".into()))?
            as usize;
        let key = read_slice(payload, &mut cur, klen)
            .ok_or_else(|| SstKvsError::CorruptSst("truncated SST key".into()))?
            .to_vec();
        let mlen = read_u32_le(payload, &mut cur)
            .ok_or_else(|| SstKvsError::CorruptSst("truncated SST meta_len".into()))?
            as usize;
        let meta = read_slice(payload, &mut cur, mlen)
            .ok_or_else(|| SstKvsError::CorruptSst("truncated SST meta".into()))?
            .to_vec();
        let tag = *read_slice(payload, &mut cur, 1)
            .ok_or_else(|| SstKvsError::CorruptSst("truncated SST entry tag".into()))?
            .first()
            .unwrap();
        let value = match tag {
            ENTRY_TAG_TOMBSTONE => SstEntryValue::Tombstone,
            ENTRY_TAG_INLINE => {
                let vlen = read_u32_le(payload, &mut cur)
                    .ok_or_else(|| SstKvsError::CorruptSst("truncated inline val_len".into()))?
                    as usize;
                let bytes = read_slice(payload, &mut cur, vlen)
                    .ok_or_else(|| SstKvsError::CorruptSst("truncated inline val_bytes".into()))?
                    .to_vec();
                SstEntryValue::Inline(bytes)
            }
            ENTRY_TAG_SEPARATED => {
                let raw_ptr = read_slice(payload, &mut cur, BLOB_PTR_LEN)
                    .ok_or_else(|| SstKvsError::CorruptSst("truncated BlobPtr".into()))?;
                SstEntryValue::Separated(BlobPtr::decode_le(raw_ptr)?)
            }
            other => {
                return Err(SstKvsError::CorruptSst(format!(
                    "unknown SST entry tag {other}"
                )));
            }
        };
        out.push(SstEntry { key, meta, value });
    }
    if cur != payload.len() {
        return Err(SstKvsError::CorruptSst(
            "trailing bytes in SST data block".into(),
        ));
    }
    Ok(out)
}

fn encode_sparse_index(index: &[SstIndexEntry]) -> Result<Vec<u8>, SstKvsError> {
    let mut payload = Vec::with_capacity(4 + index.len() * 24);
    let count = u32::try_from(index.len())
        .map_err(|_| SstKvsError::Overflow("SST index_count overflow".into()))?;
    payload.extend_from_slice(&count.to_le_bytes());
    for e in index {
        let klen = u32::try_from(e.first_key.len())
            .map_err(|_| SstKvsError::Overflow("SST index first_key overflow".into()))?;
        payload.extend_from_slice(&klen.to_le_bytes());
        payload.extend_from_slice(&e.first_key);
        payload.extend_from_slice(&e.block_offset.to_le_bytes());
        payload.extend_from_slice(&e.block_len.to_le_bytes());
    }
    let crc = xxh3_64(&payload);
    payload.extend_from_slice(&crc.to_le_bytes());
    if payload.len() > MAX_SST_BLOCK_BYTES {
        return Err(SstKvsError::Overflow("SST index exceeds max size".into()));
    }
    Ok(payload)
}

fn decode_sparse_index(buf: &[u8]) -> Result<Vec<SstIndexEntry>, SstKvsError> {
    if buf.len() < 4 + 8 {
        return Err(SstKvsError::CorruptSst("SST index section too short".into()));
    }
    let payload = &buf[..buf.len() - 8];
    let expected_crc = u64::from_le_bytes(buf[buf.len() - 8..].try_into().unwrap());
    if xxh3_64(payload) != expected_crc {
        return Err(SstKvsError::CorruptSst("SST index XXH3-64 mismatch".into()));
    }
    let mut cur = 0usize;
    let count = read_u32_le(payload, &mut cur)
        .ok_or_else(|| SstKvsError::CorruptSst("truncated index_count".into()))?
        as usize;
    let mut out = Vec::with_capacity(count.min(1024));
    for _ in 0..count {
        let klen = read_u32_le(payload, &mut cur)
            .ok_or_else(|| SstKvsError::CorruptSst("truncated index first_key_len".into()))?
            as usize;
        let first_key = read_slice(payload, &mut cur, klen)
            .ok_or_else(|| SstKvsError::CorruptSst("truncated index first_key".into()))?
            .to_vec();
        let block_offset = read_u64_le(payload, &mut cur)
            .ok_or_else(|| SstKvsError::CorruptSst("truncated index block_offset".into()))?;
        let block_len = read_u32_le(payload, &mut cur)
            .ok_or_else(|| SstKvsError::CorruptSst("truncated index block_len".into()))?;
        out.push(SstIndexEntry {
            first_key,
            block_offset,
            block_len,
        });
    }
    if cur != payload.len() {
        return Err(SstKvsError::CorruptSst("trailing bytes in SST index".into()));
    }
    Ok(out)
}

fn entry_estimated_bytes(e: &SstEntry) -> usize {
    let val_sz = match &e.value {
        SstEntryValue::Tombstone => 0,
        SstEntryValue::Inline(b) => 4 + b.len(),
        SstEntryValue::Separated(_) => BLOB_PTR_LEN,
    };
    4 + e.key.len() + 4 + e.meta.len() + 1 + val_sz
}

#[allow(clippy::too_many_arguments)]
fn write_sst_table(
    sst_dir: &Path,
    sst_id: u64,
    entries: &[SstEntry],
    level: u8,
    stream_slot: Option<u64>,
    next_seq_no: u64,
    fsync: bool,
) -> Result<SstMeta, SstKvsError> {
    for w in entries.windows(2) {
        if w[0].key >= w[1].key {
            return Err(SstKvsError::CorruptSst(
                "SST entries must be strictly ascending by key".into(),
            ));
        }
    }

    let mut bloom = SstBloom::new(entries.len())?;
    let mut index = Vec::new();
    let mut out_hasher = Xxh3::new();

    let file_name = sst_table_file_name(sst_id);
    let tmp_path = sst_dir.join(format!("{file_name}.tmp"));
    let final_path = sst_dir.join(&file_name);
    let mut file = File::create(&tmp_path)?;

    let mut write_chunk = |bytes: &[u8]| -> Result<(), SstKvsError> {
        file.write_all(bytes)?;
        out_hasher.update(bytes);
        Ok(())
    };

    write_chunk(SST_MAGIC)?;
    let mut offset = SST_PREFIX_LEN as u64;

    let mut cur_block: Vec<&SstEntry> = Vec::new();
    let mut cur_size = 4 + 8usize;
    for entry in entries {
        bloom.insert(&entry.key);
        let esz = entry_estimated_bytes(entry);
        if !cur_block.is_empty() && cur_size.saturating_add(esz) > DATA_BLOCK_TARGET_BYTES {
            let block_bytes = encode_data_block(&cur_block)?;
            let block_len = u32::try_from(block_bytes.len())
                .map_err(|_| SstKvsError::Overflow("SST block_len overflow".into()))?;
            index.push(SstIndexEntry {
                first_key: cur_block[0].key.clone(),
                block_offset: offset,
                block_len,
            });
            write_chunk(&block_bytes)?;
            offset = offset
                .checked_add(block_bytes.len() as u64)
                .ok_or_else(|| SstKvsError::Overflow("SST file offset overflow".into()))?;
            cur_block.clear();
            cur_size = 4 + 8;
        }
        cur_block.push(entry);
        cur_size = cur_size.saturating_add(esz);
    }
    if !cur_block.is_empty() {
        let block_bytes = encode_data_block(&cur_block)?;
        let block_len = u32::try_from(block_bytes.len())
            .map_err(|_| SstKvsError::Overflow("SST block_len overflow".into()))?;
        index.push(SstIndexEntry {
            first_key: cur_block[0].key.clone(),
            block_offset: offset,
            block_len,
        });
        write_chunk(&block_bytes)?;
        offset = offset
            .checked_add(block_bytes.len() as u64)
            .ok_or_else(|| SstKvsError::Overflow("SST file offset overflow".into()))?;
    }

    let index_offset = offset;
    let index_bytes = encode_sparse_index(&index)?;
    let index_len = u32::try_from(index_bytes.len())
        .map_err(|_| SstKvsError::Overflow("SST index_len overflow".into()))?;
    write_chunk(&index_bytes)?;
    offset = offset
        .checked_add(index_bytes.len() as u64)
        .ok_or_else(|| SstKvsError::Overflow("SST file offset overflow".into()))?;

    let bloom_offset = offset;
    let bloom_bytes = bloom.encode();
    let bloom_len = u32::try_from(bloom_bytes.len())
        .map_err(|_| SstKvsError::Overflow("SST bloom_len overflow".into()))?;
    write_chunk(&bloom_bytes)?;
    offset = offset
        .checked_add(bloom_bytes.len() as u64)
        .ok_or_else(|| SstKvsError::Overflow("SST file offset overflow".into()))?;

    let footer = SstFooter {
        entry_count: entries.len() as u64,
        index_offset,
        index_len,
        bloom_offset,
        bloom_len,
        bloom_hash_fns: BLOOM_HASH_FNS,
    };
    let footer_bytes = footer.encode();
    write_chunk(&footer_bytes)?;
    offset = offset
        .checked_add(SST_FOOTER_LEN as u64)
        .ok_or_else(|| SstKvsError::Overflow("SST file offset overflow".into()))?;

    if fsync {
        file.sync_all()?;
    }
    drop(file);
    fs::rename(&tmp_path, &final_path)?;
    sync_dir_if(sst_dir, fsync)?;

    let (min_key, max_key) = match (entries.first(), entries.last()) {
        (Some(f), Some(l)) => (f.key.clone(), l.key.clone()),
        _ => (Vec::new(), Vec::new()),
    };

    Ok(SstMeta {
        sst_id,
        level,
        min_key,
        max_key,
        stream_slot,
        entry_count: entries.len() as u64,
        file_size: offset,
        file_xxh3: out_hasher.digest(),
        next_seq_no,
    })
}

struct SstTableReader {
    meta: SstMeta,
    file: PositionalFile,
    footer: SstFooter,
    index: Vec<SstIndexEntry>,
    bloom: SstBloom,
}

impl SstTableReader {
    fn open_and_verify(
        path: &Path,
        expected_meta: &SstMeta,
        full_verify: bool,
    ) -> Result<(Self, Vec<(Vec<u8>, BlobPtr)>), SstKvsError> {
        let fmeta = fs::symlink_metadata(path)?;
        if fmeta.file_type().is_symlink() || !fmeta.file_type().is_file() {
            return Err(SstKvsError::CorruptSst(format!(
                "SST {} is symlink or non-file",
                path.display()
            )));
        }
        let file_len = fmeta.len();
        if file_len != expected_meta.file_size {
            return Err(SstKvsError::CorruptSst(format!(
                "SST {} size mismatch: disk={file_len}, manifest={}",
                path.display(),
                expected_meta.file_size
            )));
        }
        if file_len < (SST_PREFIX_LEN + SST_FOOTER_LEN) as u64 {
            return Err(SstKvsError::CorruptSst(format!(
                "SST {} truncated ({file_len} B)",
                path.display()
            )));
        }

        let pos_file = PositionalFile::open_read_only(path)?;
        let mut prefix = [0u8; SST_PREFIX_LEN];
        pos_file.read_exact_at(0, &mut prefix)?;
        if &prefix != SST_MAGIC {
            return Err(SstKvsError::CorruptSst(format!(
                "bad SST prefix magic in {}",
                path.display()
            )));
        }

        let mut footer_raw = [0u8; SST_FOOTER_LEN];
        pos_file.read_exact_at(file_len - SST_FOOTER_LEN as u64, &mut footer_raw)?;
        let footer = SstFooter::decode(&footer_raw, file_len)?;
        if footer.entry_count != expected_meta.entry_count {
            return Err(SstKvsError::CorruptSst(format!(
                "SST {} entry_count mismatch: footer={}, manifest={}",
                path.display(),
                footer.entry_count,
                expected_meta.entry_count
            )));
        }

        let mut index_raw = vec![0u8; footer.index_len as usize];
        pos_file.read_exact_at(footer.index_offset, &mut index_raw)?;
        let index = decode_sparse_index(&index_raw)?;

        let mut bloom_raw = vec![0u8; footer.bloom_len as usize];
        pos_file.read_exact_at(footer.bloom_offset, &mut bloom_raw)?;
        let bloom = SstBloom::decode(&bloom_raw, footer.bloom_hash_fns)?;

        let mut blob_refs = Vec::new();
        if full_verify {
            // Stream full file XXH3-64 check first.
            let mut hasher = Xxh3::new();
            let mut f = File::open(path)?;
            let mut chunk = [0u8; 64 * 1024];
            loop {
                let n = f.read(&mut chunk)?;
                if n == 0 {
                    break;
                }
                hasher.update(&chunk[..n]);
            }
            let digest = hasher.digest();
            if digest != expected_meta.file_xxh3 {
                return Err(SstKvsError::CorruptSst(format!(
                    "SST {} file_xxh3 mismatch: disk={digest:#x}, manifest={:#x}",
                    path.display(),
                    expected_meta.file_xxh3
                )));
            }

            // Walk every data block strictly covering [8..index_offset] and verify key ordering.
            let mut expected_off = SST_PREFIX_LEN as u64;
            let mut prev_key: Option<Vec<u8>> = None;
            let mut first_key_seen: Option<Vec<u8>> = None;
            let mut total_entries = 0u64;
            for idx_entry in &index {
                if idx_entry.block_offset != expected_off {
                    return Err(SstKvsError::CorruptSst(format!(
                        "SST {} block gap/overlap: expected offset {expected_off}, got {}",
                        path.display(),
                        idx_entry.block_offset
                    )));
                }
                let block_end = idx_entry
                    .block_offset
                    .checked_add(u64::from(idx_entry.block_len))
                    .ok_or_else(|| SstKvsError::CorruptSst("SST block_end overflow".into()))?;
                if block_end > footer.index_offset {
                    return Err(SstKvsError::CorruptSst(format!(
                        "SST {} block past index_offset",
                        path.display()
                    )));
                }
                let mut raw = vec![0u8; idx_entry.block_len as usize];
                pos_file.read_exact_at(idx_entry.block_offset, &mut raw)?;
                let entries = decode_data_block(&raw)?;
                if entries.is_empty() {
                    return Err(SstKvsError::CorruptSst(format!(
                        "SST {} contains empty data block",
                        path.display()
                    )));
                }
                if entries[0].key != idx_entry.first_key {
                    return Err(SstKvsError::CorruptSst(format!(
                        "SST {} index first_key mismatch",
                        path.display()
                    )));
                }
                for e in entries {
                    if let Some(ref prev) = prev_key {
                        if e.key <= *prev {
                            return Err(SstKvsError::CorruptSst(format!(
                                "SST {} duplicate or misordered key",
                                path.display()
                            )));
                        }
                    } else {
                        first_key_seen = Some(e.key.clone());
                    }
                    if let SstEntryValue::Separated(ptr) = e.value {
                        blob_refs.push((e.key.clone(), ptr));
                    }
                    prev_key = Some(e.key);
                    total_entries = total_entries
                        .checked_add(1)
                        .ok_or_else(|| SstKvsError::Overflow("SST entry_count overflow".into()))?;
                }
                expected_off = block_end;
            }
            if expected_off != footer.index_offset {
                return Err(SstKvsError::CorruptSst(format!(
                    "SST {} data blocks end at {expected_off} != index_offset {}",
                    path.display(),
                    footer.index_offset
                )));
            }
            if total_entries != footer.entry_count {
                return Err(SstKvsError::CorruptSst(format!(
                    "SST {} decoded entry count {total_entries} != footer {}",
                    path.display(),
                    footer.entry_count
                )));
            }
            let min_ok = first_key_seen.as_deref().unwrap_or(&[]) == expected_meta.min_key.as_slice();
            let max_ok = prev_key.as_deref().unwrap_or(&[]) == expected_meta.max_key.as_slice();
            if !min_ok || !max_ok {
                return Err(SstKvsError::CorruptSst(format!(
                    "SST {} min/max key mismatch against MANIFEST",
                    path.display()
                )));
            }
        }

        Ok((
            Self {
                meta: expected_meta.clone(),
                file: pos_file,
                footer,
                index,
                bloom,
            },
            blob_refs,
        ))
    }

    fn get(
        &self,
        key: &[u8],
        bloom_negatives: Option<&AtomicU64>,
    ) -> Result<Option<SstEntry>, SstKvsError> {
        if self.footer.entry_count == 0 || self.index.is_empty() {
            return Ok(None);
        }
        if key < self.meta.min_key.as_slice() || key > self.meta.max_key.as_slice() {
            return Ok(None);
        }
        if !self.bloom.may_contain(key) {
            if let Some(c) = bloom_negatives {
                c.fetch_add(1, Ordering::Relaxed);
            }
            return Ok(None);
        }
        let pos = self
            .index
            .partition_point(|e| e.first_key.as_slice() <= key);
        if pos == 0 {
            return Ok(None);
        }
        let idx = &self.index[pos - 1];
        let mut raw = vec![0u8; idx.block_len as usize];
        self.file.read_exact_at(idx.block_offset, &mut raw)?;
        let entries = decode_data_block(&raw)?;
        match entries.binary_search_by(|e| e.key.as_slice().cmp(key)) {
            Ok(i) => Ok(Some(entries.into_iter().nth(i).unwrap())),
            Err(_) => Ok(None),
        }
    }

    fn scan_all(&self) -> Result<Vec<SstEntry>, SstKvsError> {
        let mut all = Vec::with_capacity(self.footer.entry_count as usize);
        for idx in &self.index {
            let mut raw = vec![0u8; idx.block_len as usize];
            self.file.read_exact_at(idx.block_offset, &mut raw)?;
            all.extend(decode_data_block(&raw)?);
        }
        Ok(all)
    }
}

// ---------------------------------------------------------------------------
// Directory hygiene & zero-mutation read-only inspection
// ---------------------------------------------------------------------------

fn validate_and_scan_subdir(
    dir: &Path,
    is_sst: bool,
    clean_tmps: bool,
    orphan_tmps: &AtomicU64,
) -> Result<(Vec<(u64, PathBuf)>, Vec<String>, Vec<String>), SstKvsError> {
    let meta = fs::symlink_metadata(dir)?;
    if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
        return Err(SstKvsError::CorruptTree(format!(
            "{} is a symlink or not a directory",
            dir.display()
        )));
    }
    let mut valid = Vec::new();
    let mut staging = Vec::new();
    let mut findings = Vec::new();
    for item in fs::read_dir(dir)? {
        let item = item?;
        let path = item.path();
        let emeta = fs::symlink_metadata(&path)?;
        let raw_name = item.file_name();
        let Some(name) = raw_name.to_str() else {
            findings.push(format!(
                "non-UTF-8 entry '{}' in {}",
                raw_name.to_string_lossy(),
                dir.display()
            ));
            continue;
        };
        if emeta.file_type().is_symlink() || !emeta.file_type().is_file() {
            findings.push(format!(
                "unexpected symlink or non-file '{name}' in {}",
                dir.display()
            ));
            continue;
        }
        if name.ends_with(".tmp") {
            if clean_tmps {
                let _ = fs::remove_file(&path);
                orphan_tmps.fetch_add(1, Ordering::Relaxed);
            } else {
                staging.push(name.to_string());
            }
            continue;
        }
        let parsed = if is_sst {
            parse_sst_table_file_name(name)
        } else {
            parse_blob_segment_file_name(name)
        };
        match parsed {
            Some(id) => valid.push((id, path)),
            None => {
                findings.push(format!(
                    "unexpected or malformed filename '{name}' in {}",
                    dir.display()
                ));
            }
        }
    }
    valid.sort_by_key(|(id, _)| *id);
    staging.sort();
    Ok((valid, staging, findings))
}

/// Strictly read-only inspector & R3 verifier for an `sst_kvs/` directory.
/// Performs zero writes, truncations, renames, or unlinks.
pub fn inspect_sst_kvs_dir_read_only(dir: &Path) -> io::Result<SstKvsInspectReport> {
    let mut staging_files = Vec::new();
    let mut torn_tail_candidates = Vec::new();
    let mut corruption_findings = Vec::new();

    if !dir.exists() {
        return Ok(SstKvsInspectReport {
            status: SstKvsVerifyStatus::Corrupt,
            manifest_valid: false,
            manifest_next_seq_no: None,
            l0_count: 0,
            l1_count: 0,
            blob_segment_count: 0,
            blob_live_bytes: 0,
            blob_total_bytes: 0,
            staging_files,
            torn_tail_candidates,
            corruption_findings: vec![format!("missing sst_kvs dir {}", dir.display())],
        });
    }

    let root_meta = fs::symlink_metadata(dir)?;
    if root_meta.file_type().is_symlink() || !root_meta.file_type().is_dir() {
        return Ok(SstKvsInspectReport {
            status: SstKvsVerifyStatus::Corrupt,
            manifest_valid: false,
            manifest_next_seq_no: None,
            l0_count: 0,
            l1_count: 0,
            blob_segment_count: 0,
            blob_live_bytes: 0,
            blob_total_bytes: 0,
            staging_files,
            torn_tail_candidates,
            corruption_findings: vec![format!("{} is a symlink or non-directory", dir.display())],
        });
    }

    let mut has_manifest = false;
    let mut has_sst_dir = false;
    let mut has_blobs_dir = false;
    for item in fs::read_dir(dir)? {
        let item = item?;
        let path = item.path();
        let emeta = fs::symlink_metadata(&path)?;
        let raw_name = item.file_name();
        let Some(name) = raw_name.to_str() else {
            corruption_findings.push(format!(
                "non-UTF-8 entry '{}' in {}",
                raw_name.to_string_lossy(),
                dir.display()
            ));
            continue;
        };
        if emeta.file_type().is_symlink() {
            corruption_findings.push(format!("unexpected symlink '{name}' in {}", dir.display()));
            continue;
        }
        if name == MANIFEST_FILE_NAME && emeta.file_type().is_file() {
            has_manifest = true;
        } else if name == SST_DIR_NAME && emeta.file_type().is_dir() {
            has_sst_dir = true;
        } else if name == BLOB_DIR_NAME && emeta.file_type().is_dir() {
            has_blobs_dir = true;
        } else if name.ends_with(".tmp") && emeta.file_type().is_file() {
            staging_files.push(name.to_string());
        } else {
            corruption_findings.push(format!("unexpected entry '{name}' in {}", dir.display()));
        }
    }

    let dummy = AtomicU64::new(0);
    let mut sst_files = BTreeMap::new();
    if has_sst_dir {
        match validate_and_scan_subdir(&dir.join(SST_DIR_NAME), true, false, &dummy) {
            Ok((files, stg, finds)) => {
                for (id, p) in files {
                    sst_files.insert(id, p);
                }
                for s in stg {
                    staging_files.push(format!("{SST_DIR_NAME}/{s}"));
                }
                corruption_findings.extend(finds);
            }
            Err(e) => corruption_findings.push(e.to_string()),
        }
    }

    let mut blob_files = BTreeMap::new();
    if has_blobs_dir {
        match validate_and_scan_subdir(&dir.join(BLOB_DIR_NAME), false, false, &dummy) {
            Ok((files, stg, finds)) => {
                for (id, p) in files {
                    blob_files.insert(id, p);
                }
                for s in stg {
                    staging_files.push(format!("{BLOB_DIR_NAME}/{s}"));
                }
                corruption_findings.extend(finds);
            }
            Err(e) => corruption_findings.push(e.to_string()),
        }
    }

    if !has_manifest {
        corruption_findings.push(format!("missing MANIFEST in {}", dir.display()));
        staging_files.sort();
        return Ok(SstKvsInspectReport {
            status: SstKvsVerifyStatus::Corrupt,
            manifest_valid: false,
            manifest_next_seq_no: None,
            l0_count: 0,
            l1_count: 0,
            blob_segment_count: blob_files.len(),
            blob_live_bytes: 0,
            blob_total_bytes: 0,
            staging_files,
            torn_tail_candidates,
            corruption_findings,
        });
    }

    let manifest = match read_manifest_file(dir) {
        Ok(m) => m,
        Err(e) => {
            corruption_findings.push(e.to_string());
            staging_files.sort();
            return Ok(SstKvsInspectReport {
                status: SstKvsVerifyStatus::Corrupt,
                manifest_valid: false,
                manifest_next_seq_no: None,
                l0_count: 0,
                l1_count: 0,
                blob_segment_count: blob_files.len(),
                blob_live_bytes: 0,
                blob_total_bytes: 0,
                staging_files,
                torn_tail_candidates,
                corruption_findings,
            });
        }
    };

    let mut ref_blobs: HashMap<u64, Vec<(Vec<u8>, BlobPtr)>> = HashMap::new();
    let mut seen_ssts: HashSet<u64> = HashSet::new();
    for meta in manifest.l1_tables.iter().chain(manifest.l0_tables.iter()) {
        if !seen_ssts.insert(meta.sst_id) {
            corruption_findings.push(format!("duplicate SST id {} in MANIFEST", meta.sst_id));
            continue;
        }
        let Some(path) = sst_files.get(&meta.sst_id) else {
            corruption_findings.push(format!(
                "missing referenced SST {} ({})",
                meta.sst_id,
                sst_table_file_name(meta.sst_id)
            ));
            continue;
        };
        match SstTableReader::open_and_verify(path, meta, true) {
            Ok((_reader, ptrs)) => {
                for (k, p) in ptrs {
                    ref_blobs.entry(p.segment_id).or_default().push((k, p));
                }
            }
            Err(e) => corruption_findings.push(e.to_string()),
        }
    }

    for &seg_id in manifest.blob_segments.keys() {
        if !blob_files.contains_key(&seg_id) {
            corruption_findings.push(format!(
                "missing blob segment {seg_id} listed in MANIFEST ({})",
                blob_segment_file_name(seg_id)
            ));
        }
    }
    for &seg_id in ref_blobs.keys() {
        if !blob_files.contains_key(&seg_id) {
            corruption_findings.push(format!(
                "missing referenced blob segment {seg_id} ({})",
                blob_segment_file_name(seg_id)
            ));
        }
    }

    let max_blob_seg_on_disk = blob_files.keys().next_back().copied();
    for (&seg_id, path) in &blob_files {
        let is_newest_active =
            seg_id == manifest.active_blob_seg && Some(seg_id) == max_blob_seg_on_disk;
        let acked = manifest
            .blob_segments
            .get(&seg_id)
            .map_or(0, |m| m.acked_tail_offset);
        let refs = ref_blobs.get(&seg_id).map_or(&[][..], Vec::as_slice);
        match scan_blob_segment_read_only(seg_id, path, is_newest_active, acked, refs) {
            Ok(scan) => {
                if let Some(detail) = scan.corrupt_detail {
                    corruption_findings.push(detail);
                } else if scan.torn_tail {
                    torn_tail_candidates.push(format!(
                        "{}: valid_bytes={}",
                        blob_segment_file_name(seg_id),
                        scan.valid_len
                    ));
                }
            }
            Err(e) => corruption_findings.push(e.to_string()),
        }
    }

    let blob_total_bytes: u64 = manifest.blob_segments.values().map(|s| s.total_bytes).sum();
    let blob_live_bytes: u64 = manifest.blob_segments.values().map(|s| s.live_bytes).sum();
    staging_files.sort();

    let status = if !corruption_findings.is_empty() {
        SstKvsVerifyStatus::Corrupt
    } else if !torn_tail_candidates.is_empty() {
        SstKvsVerifyStatus::TornTail
    } else {
        SstKvsVerifyStatus::Ok
    };

    Ok(SstKvsInspectReport {
        status,
        manifest_valid: true,
        manifest_next_seq_no: Some(manifest.next_seq_no),
        l0_count: manifest.l0_tables.len(),
        l1_count: manifest.l1_tables.len(),
        blob_segment_count: blob_files.len(),
        blob_live_bytes,
        blob_total_bytes,
        staging_files,
        torn_tail_candidates,
        corruption_findings,
    })
}

// ---------------------------------------------------------------------------
// TieredSstKvs core engine
// ---------------------------------------------------------------------------

struct SstKvsInner {
    manifest: SstManifest,
    blob_log: BlobLogWriter,
    readers: HashMap<u64, Arc<SstTableReader>>,
    /// Cached frame byte sizes for live blob pointers `(seg_id, offset) -> frame_bytes`.
    blob_frame_sizes: HashMap<(u64, u64), u64>,
}

/// Thread-safe WiscKey-style KV-separated `BlobLog` + `SstTable` + `MANIFEST` store.
#[derive(Clone)]
pub struct TieredSstKvs {
    cfg: TieredSstKvsConfig,
    sst_dir: PathBuf,
    blobs_dir: PathBuf,
    inner: Arc<Mutex<SstKvsInner>>,
    stats: Arc<SstStats>,
}

impl TieredSstKvs {
    /// Open or initialize a [`TieredSstKvs`] directory with full R3 verification.
    pub fn open(cfg: TieredSstKvsConfig) -> Result<Self, SstKvsError> {
        cfg.validate()?;
        let sst_dir = cfg.dir.join(SST_DIR_NAME);
        let blobs_dir = cfg.dir.join(BLOB_DIR_NAME);
        let stats = Arc::new(SstStats::default());

        let exists = match fs::symlink_metadata(&cfg.dir) {
            Ok(m) => {
                if m.file_type().is_symlink() || !m.file_type().is_dir() {
                    return Err(SstKvsError::CorruptTree(format!(
                        "{} is a symlink or non-directory",
                        cfg.dir.display()
                    )));
                }
                true
            }
            Err(e) if e.kind() == ErrorKind::NotFound => false,
            Err(e) => return Err(e.into()),
        };

        if !exists {
            fs::create_dir_all(&sst_dir)?;
            fs::create_dir_all(&blobs_dir)?;
            sync_dir_if(&cfg.dir, cfg.fsync)?;
            let manifest = SstManifest::empty(cfg.kv_sep_threshold_bytes);
            write_manifest_atomic(&cfg.dir, &manifest, cfg.fsync)?;
            let blob_log = BlobLogWriter::new(blobs_dir.clone(), cfg.blob_segment_max_bytes, 0, 0);
            return Ok(Self {
                cfg,
                sst_dir,
                blobs_dir,
                inner: Arc::new(Mutex::new(SstKvsInner {
                    manifest,
                    blob_log,
                    readers: HashMap::new(),
                    blob_frame_sizes: HashMap::new(),
                })),
                stats,
            });
        }

        // Validate root entries; clean orphan *.tmp only on mutable open().
        let mut has_manifest = false;
        let mut has_sst_dir = false;
        let mut has_blobs_dir = false;
        let mut any_entry = false;
        for item in fs::read_dir(&cfg.dir)? {
            let item = item?;
            let path = item.path();
            let emeta = fs::symlink_metadata(&path)?;
            let raw_name = item.file_name();
            let Some(name) = raw_name.to_str() else {
                return Err(SstKvsError::CorruptTree(format!(
                    "non-UTF-8 entry '{}' in {}",
                    raw_name.to_string_lossy(),
                    cfg.dir.display()
                )));
            };
            if emeta.file_type().is_symlink() {
                return Err(SstKvsError::CorruptTree(format!(
                    "unexpected symlink '{name}' in {}",
                    cfg.dir.display()
                )));
            }
            if name.ends_with(".tmp") && emeta.file_type().is_file() {
                let _ = fs::remove_file(&path);
                stats.orphan_tmps_removed.fetch_add(1, Ordering::Relaxed);
                continue;
            }
            any_entry = true;
            if name == MANIFEST_FILE_NAME && emeta.file_type().is_file() {
                has_manifest = true;
            } else if name == SST_DIR_NAME && emeta.file_type().is_dir() {
                has_sst_dir = true;
            } else if name == BLOB_DIR_NAME && emeta.file_type().is_dir() {
                has_blobs_dir = true;
            } else {
                return Err(SstKvsError::CorruptTree(format!(
                    "unexpected entry '{name}' in {}",
                    cfg.dir.display()
                )));
            }
        }

        if !any_entry {
            fs::create_dir_all(&sst_dir)?;
            fs::create_dir_all(&blobs_dir)?;
            let manifest = SstManifest::empty(cfg.kv_sep_threshold_bytes);
            write_manifest_atomic(&cfg.dir, &manifest, cfg.fsync)?;
            let blob_log = BlobLogWriter::new(blobs_dir.clone(), cfg.blob_segment_max_bytes, 0, 0);
            return Ok(Self {
                cfg,
                sst_dir,
                blobs_dir,
                inner: Arc::new(Mutex::new(SstKvsInner {
                    manifest,
                    blob_log,
                    readers: HashMap::new(),
                    blob_frame_sizes: HashMap::new(),
                })),
                stats,
            });
        }

        if !has_manifest {
            return Err(SstKvsError::CorruptManifest(format!(
                "missing MANIFEST in non-empty {}",
                cfg.dir.display()
            )));
        }

        if !has_sst_dir {
            fs::create_dir_all(&sst_dir)?;
        }
        if !has_blobs_dir {
            fs::create_dir_all(&blobs_dir)?;
        }

        let (sst_vec, _sst_stg, sst_findings) =
            validate_and_scan_subdir(&sst_dir, true, true, &stats.orphan_tmps_removed)?;
        if let Some(err) = sst_findings.into_iter().next() {
            return Err(SstKvsError::CorruptTree(err));
        }
        let (blob_vec, _blob_stg, blob_findings) =
            validate_and_scan_subdir(&blobs_dir, false, true, &stats.orphan_tmps_removed)?;
        if let Some(err) = blob_findings.into_iter().next() {
            return Err(SstKvsError::CorruptTree(err));
        }

        let mut manifest = read_manifest_file(&cfg.dir)?;
        let sst_map: BTreeMap<u64, PathBuf> = sst_vec.into_iter().collect();
        let blob_map: BTreeMap<u64, PathBuf> = blob_vec.into_iter().collect();

        let mut readers = HashMap::new();
        let mut active_sst_ids = HashSet::new();
        let mut ref_blobs: HashMap<u64, Vec<(Vec<u8>, BlobPtr)>> = HashMap::new();
        for smeta in manifest.l1_tables.iter().chain(manifest.l0_tables.iter()) {
            if !active_sst_ids.insert(smeta.sst_id) {
                return Err(SstKvsError::CorruptManifest(format!(
                    "duplicate SST id {} in MANIFEST",
                    smeta.sst_id
                )));
            }
            let path = sst_map.get(&smeta.sst_id).ok_or_else(|| {
                SstKvsError::CorruptSst(format!(
                    "missing referenced SST {}",
                    sst_table_file_name(smeta.sst_id)
                ))
            })?;
            let (reader, ptrs) = SstTableReader::open_and_verify(path, smeta, true)?;
            readers.insert(smeta.sst_id, Arc::new(reader));
            for (k, p) in ptrs {
                ref_blobs.entry(p.segment_id).or_default().push((k, p));
            }
        }

        for &seg_id in manifest.blob_segments.keys() {
            if !blob_map.contains_key(&seg_id) {
                return Err(SstKvsError::CorruptBlob(format!(
                    "missing blob segment {} listed in MANIFEST",
                    blob_segment_file_name(seg_id)
                )));
            }
        }
        for &seg_id in ref_blobs.keys() {
            if !blob_map.contains_key(&seg_id) {
                return Err(SstKvsError::CorruptBlob(format!(
                    "missing referenced blob segment {}",
                    blob_segment_file_name(seg_id)
                )));
            }
        }

        let max_blob_on_disk = blob_map.keys().next_back().copied();
        let mut blob_frame_sizes = HashMap::new();
        let mut active_len = 0u64;
        for (&seg_id, path) in &blob_map {
            let is_newest_active =
                seg_id == manifest.active_blob_seg && Some(seg_id) == max_blob_on_disk;
            let acked = manifest
                .blob_segments
                .get(&seg_id)
                .map_or(0, |m| m.acked_tail_offset);
            let refs = ref_blobs.get(&seg_id).map_or(&[][..], Vec::as_slice);
            let scan = scan_blob_segment_read_only(seg_id, path, is_newest_active, acked, refs)?;
            if let Some(err) = scan.corrupt_detail {
                return Err(SstKvsError::CorruptBlob(err));
            }
            if scan.torn_tail {
                let f = OpenOptions::new().write(true).open(path)?;
                f.set_len(scan.valid_len)?;
                if cfg.fsync {
                    f.sync_all()?;
                }
                stats.torn_tails_truncated.fetch_add(1, Ordering::Relaxed);
            }
            for (off, flen) in scan.frame_map {
                blob_frame_sizes.insert((seg_id, off), flen);
            }
            if seg_id == manifest.active_blob_seg {
                active_len = scan.valid_len;
            }
        }

        // Unlink orphan committed SSTs / unreferenced blobs left over after crash post-MANIFEST rename.
        let mut removed_sst = false;
        for (sst_id, path) in &sst_map {
            if !active_sst_ids.contains(sst_id) {
                let _ = fs::remove_file(path);
                removed_sst = true;
            }
        }
        if removed_sst {
            sync_dir_if(&sst_dir, cfg.fsync)?;
        }
        let mut removed_blob = false;
        for (seg_id, path) in &blob_map {
            if !manifest.blob_segments.contains_key(seg_id) && !ref_blobs.contains_key(seg_id) {
                if *seg_id != manifest.active_blob_seg || manifest.active_blob_seg > 0 {
                    let _ = fs::remove_file(path);
                    removed_blob = true;
                }
            }
        }
        if removed_blob {
            sync_dir_if(&blobs_dir, cfg.fsync)?;
        }

        let blob_log = BlobLogWriter::new(
            blobs_dir.clone(),
            cfg.blob_segment_max_bytes,
            manifest.active_blob_seg,
            active_len,
        );
        for &seg_id in manifest.blob_segments.keys() {
            let _ = blob_log.cache_read_handle(seg_id)?;
        }

        // Single-source-of-truth live_bytes recomputation on open.
        Self::recompute_live_bytes_locked(&mut manifest, &readers, &blob_frame_sizes)?;

        Ok(Self {
            cfg,
            sst_dir,
            blobs_dir,
            inner: Arc::new(Mutex::new(SstKvsInner {
                manifest,
                blob_log,
                readers,
                blob_frame_sizes,
            })),
            stats,
        })
    }

    pub fn dir(&self) -> &Path {
        &self.cfg.dir
    }

    pub fn manifest(&self) -> SstManifest {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .manifest
            .clone()
    }

    pub fn stats(&self) -> TieredSstStatsSnapshot {
        let g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let blob_total_bytes: u64 = g.manifest.blob_segments.values().map(|s| s.total_bytes).sum();
        let blob_live_bytes: u64 = g.manifest.blob_segments.values().map(|s| s.live_bytes).sum();
        TieredSstStatsSnapshot {
            l0_count: g.manifest.l0_tables.len(),
            l1_count: g.manifest.l1_tables.len(),
            blob_segments: g.manifest.blob_segments.len(),
            blob_total_bytes,
            blob_live_bytes,
            blob_bytes_written: self.stats.blob_bytes_written.load(Ordering::Relaxed),
            blob_bytes_rewritten_compaction: self
                .stats
                .blob_bytes_rewritten_compaction
                .load(Ordering::Relaxed),
            blob_bytes_rewritten_gc: self.stats.blob_bytes_rewritten_gc.load(Ordering::Relaxed),
            blob_bytes_gc_reclaimed: self.stats.blob_bytes_gc_reclaimed.load(Ordering::Relaxed),
            sst_bytes_written: self.stats.sst_bytes_written.load(Ordering::Relaxed),
            cold_evictions: 0,
            cold_hydrations: 0,
            hydration_bytes: 0,
            hot_bytes_payload: 0,
            bloom_negatives: self.stats.bloom_negatives.load(Ordering::Relaxed),
            compactions_run: self.stats.compactions_run.load(Ordering::Relaxed),
            gc_runs: self.stats.gc_runs.load(Ordering::Relaxed),
            torn_tails_truncated: self.stats.torn_tails_truncated.load(Ordering::Relaxed),
            orphan_tmps_removed: self.stats.orphan_tmps_removed.load(Ordering::Relaxed),
        }
    }

    /// Positional `pread` for a separated blob, pinning the segment `Arc<File>`
    /// handle out from under the metadata mutex before performing disk I/O.
    pub fn read_blob(&self, ptr: &BlobPtr, expected_key: &[u8]) -> Result<Vec<u8>, SstKvsError> {
        let handle = {
            let g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            g.blob_log.cache_read_handle(ptr.segment_id)?
        };
        read_blob_from_handle(&handle, ptr, expected_key)
    }

    /// Point lookup across `L0` (newest `sst_id` first) then `L1` using Bloom
    /// filters and sparse block indexes. Returns `None` for missing or tombstoned keys.
    pub fn get(&self, key: &[u8]) -> Result<Option<SstEntry>, SstKvsError> {
        let candidates: Vec<Arc<SstTableReader>> = {
            let g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let mut l0: Vec<_> = g.manifest.l0_tables.iter().collect();
            l0.sort_by(|a, b| b.sst_id.cmp(&a.sst_id));
            let mut out = Vec::with_capacity(l0.len() + 1);
            for m in l0 {
                if let Some(r) = g.readers.get(&m.sst_id) {
                    out.push(r.clone());
                }
            }
            for m in &g.manifest.l1_tables {
                if key >= m.min_key.as_slice() && key <= m.max_key.as_slice() {
                    if let Some(r) = g.readers.get(&m.sst_id) {
                        out.push(r.clone());
                    }
                }
            }
            out
        };
        for r in candidates {
            if let Some(entry) = r.get(key, Some(&self.stats.bloom_negatives))? {
                return match entry.value {
                    SstEntryValue::Tombstone => Ok(None),
                    _ => Ok(Some(entry)),
                };
            }
        }
        Ok(None)
    }

    /// Merge all active `L1` + `L0` SSTs into the winning live map (tombstones removed).
    pub fn load_all_live(&self) -> Result<BTreeMap<Vec<u8>, SstEntry>, SstKvsError> {
        let (l1_readers, l0_readers) = {
            let g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let mut l1_metas = g.manifest.l1_tables.clone();
            l1_metas.sort_by_key(|m| m.sst_id);
            let mut l0_metas = g.manifest.l0_tables.clone();
            l0_metas.sort_by_key(|m| m.sst_id);
            let l1 = l1_metas
                .iter()
                .filter_map(|m| g.readers.get(&m.sst_id).cloned())
                .collect::<Vec<_>>();
            let l0 = l0_metas
                .iter()
                .filter_map(|m| g.readers.get(&m.sst_id).cloned())
                .collect::<Vec<_>>();
            (l1, l0)
        };
        let mut merged = BTreeMap::new();
        for r in l1_readers.into_iter().chain(l0_readers.into_iter()) {
            for e in r.scan_all()? {
                match e.value {
                    SstEntryValue::Tombstone => {
                        merged.remove(&e.key);
                    }
                    _ => {
                        merged.insert(e.key.clone(), e);
                    }
                }
            }
        }
        Ok(merged)
    }

    /// Single-source-of-truth `live_bytes` recomputation across active `MANIFEST` SSTs.
    fn recompute_live_bytes_locked(
        manifest: &mut SstManifest,
        readers: &HashMap<u64, Arc<SstTableReader>>,
        frame_sizes: &HashMap<(u64, u64), u64>,
    ) -> Result<(), SstKvsError> {
        let mut winning: BTreeMap<Vec<u8>, Option<BlobPtr>> = BTreeMap::new();
        let mut ordered_metas: Vec<&SstMeta> = manifest
            .l1_tables
            .iter()
            .chain(manifest.l0_tables.iter())
            .collect();
        ordered_metas.sort_by_key(|m| m.sst_id);
        for m in ordered_metas {
            if let Some(reader) = readers.get(&m.sst_id) {
                for entry in reader.scan_all()? {
                    match entry.value {
                        SstEntryValue::Separated(ptr) => {
                            winning.insert(entry.key, Some(ptr));
                        }
                        SstEntryValue::Inline(_) | SstEntryValue::Tombstone => {
                            winning.insert(entry.key, None);
                        }
                    }
                }
            }
        }
        for seg_meta in manifest.blob_segments.values_mut() {
            seg_meta.live_bytes = 0;
        }
        let mut seen_ptrs: HashSet<(u64, u64)> = HashSet::new();
        for (key, ptr_opt) in winning {
            if let Some(ptr) = ptr_opt {
                if !seen_ptrs.insert((ptr.segment_id, ptr.offset)) {
                    continue;
                }
                let frame_len = frame_sizes
                    .get(&(ptr.segment_id, ptr.offset))
                    .copied()
                    .unwrap_or(blob_frame_bytes_len(key.len(), ptr.value_len as usize)?);
                let seg_meta = manifest
                    .blob_segments
                    .entry(ptr.segment_id)
                    .or_insert(BlobSegmentMeta {
                        total_bytes: 0,
                        live_bytes: 0,
                        acked_tail_offset: 0,
                    });
                seg_meta.live_bytes = seg_meta.live_bytes.saturating_add(frame_len);
            }
        }
        Ok(())
    }

    /// Force-advance to a fresh blob segment (primarily used by tests and GC rollover).
    pub fn seal_active_blob_segment(&self) -> Result<u64, SstKvsError> {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let old = g.manifest.active_blob_seg;
        g.blob_log.sync_dirty(self.cfg.fsync)?;
        g.blob_log.roll_segment(self.cfg.fsync)?;
        g.manifest.active_blob_seg = g.blob_log.active_seg;
        write_manifest_atomic(&self.cfg.dir, &g.manifest, self.cfg.fsync)?;
        Ok(old)
    }

    /// Commit an incremental delta batch as an `L0` SST, trigger `L0 -> L1`
    /// merge compaction when `l0_tables.len() >= l0_compaction_trigger`, and
    /// trigger sealed-segment Blob GC for any sealed segment below 50% live ratio.
    ///
    /// Returns `(blob_bytes_written, committed_ptrs)` for newly written blobs.
    pub fn commit_delta(
        &self,
        mut ops: Vec<KvWriteOp>,
        next_seq_no: u64,
        snapshot_manifest: String,
        snapshot_schema_version: u16,
        snapshot_meta_bytes: Vec<u8>,
        stream_slot: Option<u64>,
    ) -> Result<(u64, HashMap<Vec<u8>, BlobPtr>), SstKvsError> {
        ops.sort_by(|a, b| {
            let ka = match a {
                KvWriteOp::Tombstone { key, .. }
                | KvWriteOp::Inline { key, .. }
                | KvWriteOp::Separate { key, .. }
                | KvWriteOp::KeepPtr { key, .. } => key.as_slice(),
            };
            let kb = match b {
                KvWriteOp::Tombstone { key, .. }
                | KvWriteOp::Inline { key, .. }
                | KvWriteOp::Separate { key, .. }
                | KvWriteOp::KeepPtr { key, .. } => key.as_slice(),
            };
            ka.cmp(kb)
        });
        // Keep only the last op per key if caller provided duplicates.
        let mut dedup_ops: Vec<KvWriteOp> = Vec::with_capacity(ops.len());
        for op in ops {
            let k = match &op {
                KvWriteOp::Tombstone { key, .. }
                | KvWriteOp::Inline { key, .. }
                | KvWriteOp::Separate { key, .. }
                | KvWriteOp::KeepPtr { key, .. } => key.as_slice(),
            };
            if let Some(last) = dedup_ops.last() {
                let lk = match last {
                    KvWriteOp::Tombstone { key, .. }
                    | KvWriteOp::Inline { key, .. }
                    | KvWriteOp::Separate { key, .. }
                    | KvWriteOp::KeepPtr { key, .. } => key.as_slice(),
                };
                if lk == k {
                    dedup_ops.pop();
                }
            }
            dedup_ops.push(op);
        }

        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let mut sst_entries = Vec::with_capacity(dedup_ops.len());
        let mut committed_ptrs = HashMap::new();
        let mut blob_bytes_written = 0u64;

        for op in dedup_ops {
            match op {
                KvWriteOp::Tombstone { key, meta } => {
                    sst_entries.push(SstEntry {
                        key,
                        meta,
                        value: SstEntryValue::Tombstone,
                    });
                }
                KvWriteOp::Inline { key, meta, bytes } => {
                    sst_entries.push(SstEntry {
                        key,
                        meta,
                        value: SstEntryValue::Inline(bytes),
                    });
                }
                KvWriteOp::Separate {
                    key,
                    meta,
                    value,
                    version_or_stamp,
                } => {
                    let (ptr, frame_len) =
                        g.blob_log
                            .append_blob(&key, version_or_stamp, &value, self.cfg.fsync)?;
                    blob_bytes_written = blob_bytes_written.saturating_add(frame_len);
                    g.blob_frame_sizes
                        .insert((ptr.segment_id, ptr.offset), frame_len);
                    let seg_meta = g
                        .manifest
                        .blob_segments
                        .entry(ptr.segment_id)
                        .or_insert(BlobSegmentMeta {
                            total_bytes: 0,
                            live_bytes: 0,
                            acked_tail_offset: 0,
                        });
                    let new_end = ptr.offset.saturating_add(frame_len);
                    seg_meta.total_bytes = seg_meta.total_bytes.max(new_end);
                    seg_meta.acked_tail_offset = seg_meta.acked_tail_offset.max(new_end);
                    committed_ptrs.insert(key.clone(), ptr);
                    sst_entries.push(SstEntry {
                        key,
                        meta,
                        value: SstEntryValue::Separated(ptr),
                    });
                }
                KvWriteOp::KeepPtr { key, meta, ptr } => {
                    committed_ptrs.insert(key.clone(), ptr);
                    sst_entries.push(SstEntry {
                        key,
                        meta,
                        value: SstEntryValue::Separated(ptr),
                    });
                }
            }
        }
        g.blob_log.sync_dirty(self.cfg.fsync)?;
        g.manifest.active_blob_seg = g.blob_log.active_seg;
        if blob_bytes_written > 0 {
            self.stats
                .blob_bytes_written
                .fetch_add(blob_bytes_written, Ordering::Relaxed);
        }

        let mut superseded_ssts: Vec<u64> = Vec::new();
        if !sst_entries.is_empty() {
            let sst_id = g.manifest.next_sst_id;
            g.manifest.next_sst_id = sst_id
                .checked_add(1)
                .ok_or_else(|| SstKvsError::Overflow("next_sst_id overflow".into()))?;
            let meta = write_sst_table(
                &self.sst_dir,
                sst_id,
                &sst_entries,
                0,
                stream_slot,
                next_seq_no,
                self.cfg.fsync,
            )?;
            self.stats
                .sst_bytes_written
                .fetch_add(meta.file_size, Ordering::Relaxed);
            let reader = SstTableReader::open_and_verify(
                &self.sst_dir.join(sst_table_file_name(sst_id)),
                &meta,
                false,
            )?
            .0;
            g.readers.insert(sst_id, Arc::new(reader));
            g.manifest.l0_tables.push(meta);
        }

        g.manifest.next_seq_no = next_seq_no;
        g.manifest.snapshot_manifest = snapshot_manifest;
        g.manifest.snapshot_schema_version = snapshot_schema_version;
        g.manifest.snapshot_meta_bytes = snapshot_meta_bytes;

        if g.manifest.l0_tables.len() >= self.cfg.l0_compaction_trigger {
            superseded_ssts.extend(self.compact_l0_to_l1_locked(&mut g, next_seq_no, stream_slot)?);
        }

        {
            let inner = &mut *g;
            Self::recompute_live_bytes_locked(
                &mut inner.manifest,
                &inner.readers,
                &inner.blob_frame_sizes,
            )?;
        }
        write_manifest_atomic(&self.cfg.dir, &g.manifest, self.cfg.fsync)?;

        // Unlink superseded SSTs ONLY after MANIFEST commit succeeds.
        if !superseded_ssts.is_empty() {
            for old_id in superseded_ssts {
                g.readers.remove(&old_id);
                let _ = fs::remove_file(self.sst_dir.join(sst_table_file_name(old_id)));
            }
            sync_dir_if(&self.sst_dir, self.cfg.fsync)?;
        }

        // Check sealed blob segments (< active_blob_seg and live_bytes * 2 < total_bytes).
        self.gc_sealed_segments_locked(&mut g, next_seq_no, stream_slot)?;

        Ok((blob_bytes_written, committed_ptrs))
    }

    /// Force an `L0 -> L1` merge compaction (public helper for tests and GC).
    pub fn force_compact_l0(&self) -> Result<bool, SstKvsError> {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if g.manifest.l0_tables.is_empty() {
            return Ok(false);
        }
        let next_seq = g.manifest.next_seq_no;
        let slot = g.manifest.l0_tables.last().and_then(|m| m.stream_slot);
        let superseded = self.compact_l0_to_l1_locked(&mut g, next_seq, slot)?;
        {
            let inner = &mut *g;
            Self::recompute_live_bytes_locked(
                &mut inner.manifest,
                &inner.readers,
                &inner.blob_frame_sizes,
            )?;
        }
        write_manifest_atomic(&self.cfg.dir, &g.manifest, self.cfg.fsync)?;
        for old_id in superseded {
            g.readers.remove(&old_id);
            let _ = fs::remove_file(self.sst_dir.join(sst_table_file_name(old_id)));
        }
        sync_dir_if(&self.sst_dir, self.cfg.fsync)?;
        Ok(true)
    }

    /// Force sealed-segment Blob GC (draining `L0 -> L1` first).
    pub fn force_gc_sealed_blobs(&self) -> Result<bool, SstKvsError> {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let next_seq = g.manifest.next_seq_no;
        let slot = g
            .manifest
            .l0_tables
            .last()
            .or_else(|| g.manifest.l1_tables.last())
            .and_then(|m| m.stream_slot);
        self.gc_sealed_segments_locked(&mut g, next_seq, slot)
    }

    /// K-way merge all `L0` SSTs plus all transitively overlapping `L1` SSTs.
    /// Copies unchanged `BlobPtr` references verbatim (**`0` blob bytes rewritten**).
    /// Drops tombstones strictly when no unmerged older `L1` table overlaps the key.
    fn compact_l0_to_l1_locked(
        &self,
        g: &mut SstKvsInner,
        next_seq_no: u64,
        stream_slot: Option<u64>,
    ) -> Result<Vec<u64>, SstKvsError> {
        if g.manifest.l0_tables.is_empty() {
            return Ok(Vec::new());
        }
        let l0_metas = std::mem::take(&mut g.manifest.l0_tables);
        let mut min_k = l0_metas[0].min_key.clone();
        let mut max_k = l0_metas[0].max_key.clone();
        for m in &l0_metas[1..] {
            if m.min_key < min_k {
                min_k = m.min_key.clone();
            }
            if m.max_key > max_k {
                max_k = m.max_key.clone();
            }
        }

        // Fixed-point overlap selection so resulting L1 tables remain strictly disjoint.
        let mut selected_l1 = Vec::new();
        let mut remaining_l1 = std::mem::take(&mut g.manifest.l1_tables);
        loop {
            let mut grew = false;
            let mut next_remaining = Vec::new();
            for m in remaining_l1 {
                let overlaps = m.min_key <= max_k && m.max_key >= min_k;
                if overlaps {
                    if m.min_key < min_k {
                        min_k = m.min_key.clone();
                    }
                    if m.max_key > max_k {
                        max_k = m.max_key.clone();
                    }
                    selected_l1.push(m);
                    grew = true;
                } else {
                    next_remaining.push(m);
                }
            }
            remaining_l1 = next_remaining;
            if !grew {
                break;
            }
        }

        let mut superseded = Vec::with_capacity(l0_metas.len() + selected_l1.len());
        let mut inputs: Vec<(u64 /* sst_id */, Vec<SstEntry>)> = Vec::new();
        for m in l0_metas.iter().chain(selected_l1.iter()) {
            superseded.push(m.sst_id);
            let reader = g
                .readers
                .get(&m.sst_id)
                .ok_or_else(|| SstKvsError::CorruptSst(format!("missing reader for {}", m.sst_id)))?
                .clone();
            inputs.push((m.sst_id, reader.scan_all()?));
        }

        // Min-heap k-way merge ordered by (key ASC, sst_id DESC).
        #[derive(Eq, PartialEq)]
        struct HeapItem {
            key: Vec<u8>,
            sst_id: u64,
            input_idx: usize,
            entry_idx: usize,
        }
        impl Ord for HeapItem {
            fn cmp(&self, other: &Self) -> std::cmp::Ordering {
                self.key
                    .cmp(&other.key)
                    .then_with(|| other.sst_id.cmp(&self.sst_id))
            }
        }
        impl PartialOrd for HeapItem {
            fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
                Some(self.cmp(other))
            }
        }

        let mut heap: BinaryHeap<Reverse<HeapItem>> = BinaryHeap::new();
        for (i, (sst_id, vec)) in inputs.iter().enumerate() {
            if let Some(first) = vec.first() {
                heap.push(Reverse(HeapItem {
                    key: first.key.clone(),
                    sst_id: *sst_id,
                    input_idx: i,
                    entry_idx: 0,
                }));
            }
        }

        let mut merged_entries: Vec<SstEntry> = Vec::new();
        let mut last_key: Option<Vec<u8>> = None;
        while let Some(Reverse(item)) = heap.pop() {
            let next_idx = item.entry_idx + 1;
            if let Some(next_e) = inputs[item.input_idx].1.get(next_idx) {
                heap.push(Reverse(HeapItem {
                    key: next_e.key.clone(),
                    sst_id: item.sst_id,
                    input_idx: item.input_idx,
                    entry_idx: next_idx,
                }));
            }
            if last_key.as_deref() == Some(item.key.as_slice()) {
                // Superseded older version — discard; BlobPtr NOT rewritten!
                continue;
            }
            last_key = Some(item.key.clone());
            let entry = inputs[item.input_idx].1[item.entry_idx].clone();
            if matches!(entry.value, SstEntryValue::Tombstone) {
                let older_l1_overlaps = remaining_l1
                    .iter()
                    .any(|m| entry.key >= m.min_key && entry.key <= m.max_key);
                if !older_l1_overlaps {
                    continue;
                }
            }
            merged_entries.push(entry);
        }

        g.manifest.l1_tables = remaining_l1;
        if !merged_entries.is_empty() {
            let new_id = g.manifest.next_sst_id;
            g.manifest.next_sst_id = new_id
                .checked_add(1)
                .ok_or_else(|| SstKvsError::Overflow("next_sst_id overflow".into()))?;
            let meta = write_sst_table(
                &self.sst_dir,
                new_id,
                &merged_entries,
                1,
                stream_slot,
                next_seq_no,
                self.cfg.fsync,
            )?;
            self.stats
                .sst_bytes_written
                .fetch_add(meta.file_size, Ordering::Relaxed);
            let reader = SstTableReader::open_and_verify(
                &self.sst_dir.join(sst_table_file_name(new_id)),
                &meta,
                false,
            )?
            .0;
            g.readers.insert(new_id, Arc::new(reader));
            g.manifest.l1_tables.push(meta);
        }
        g.manifest.l1_tables.sort_by(|a, b| a.min_key.cmp(&b.min_key));
        self.stats.compactions_run.fetch_add(1, Ordering::Relaxed);
        Ok(superseded)
    }

    /// Garbage-collect sealed non-newest blob segments (`seg < active_blob_seg`)
    /// with `live_bytes * 2 < total_bytes` (`< 50%` live ratio).
    /// Drains `L0 -> L1` first so rewritten highest-`sst_id` `L1` SSTs can never
    /// outrank an overlapping `L0` tombstone or overwrite and resurrect stale data.
    fn gc_sealed_segments_locked(
        &self,
        g: &mut SstKvsInner,
        next_seq_no: u64,
        stream_slot: Option<u64>,
    ) -> Result<bool, SstKvsError> {
        let active_seg = g.manifest.active_blob_seg;
        let has_candidate = g.manifest.blob_segments.iter().any(|(&seg, meta)| {
            seg < active_seg && meta.total_bytes > 0 && meta.live_bytes.saturating_mul(2) < meta.total_bytes
        });
        if !has_candidate {
            return Ok(false);
        }

        // 1. Drain L0 -> L1 and commit before GC so L0 is strictly empty!
        if !g.manifest.l0_tables.is_empty() {
            let superseded = self.compact_l0_to_l1_locked(g, next_seq_no, stream_slot)?;
            Self::recompute_live_bytes_locked(&mut g.manifest, &g.readers, &g.blob_frame_sizes)?;
            write_manifest_atomic(&self.cfg.dir, &g.manifest, self.cfg.fsync)?;
            for old_id in superseded {
                g.readers.remove(&old_id);
                let _ = fs::remove_file(self.sst_dir.join(sst_table_file_name(old_id)));
            }
            sync_dir_if(&self.sst_dir, self.cfg.fsync)?;
        }

        // 2. Re-evaluate sealed GC candidates strictly against post-compaction live_bytes.
        let gc_segs: Vec<u64> = g
            .manifest
            .blob_segments
            .iter()
            .filter_map(|(&seg, meta)| {
                (seg < active_seg
                    && meta.total_bytes > 0
                    && meta.live_bytes.saturating_mul(2) < meta.total_bytes)
                    .then_some(seg)
            })
            .collect();
        if gc_segs.is_empty() {
            return Ok(false);
        }
        let gc_set: HashSet<u64> = gc_segs.iter().copied().collect();

        // 3. Rewrite live blobs referenced by affected L1 SSTs into new active segment(s).
        let mut new_l1_tables = Vec::with_capacity(g.manifest.l1_tables.len());
        let mut superseded_ssts = Vec::new();
        let mut rewritten_bytes = 0u64;
        let mut reclaimed_bytes = 0u64;
        let old_l1_tables = std::mem::take(&mut g.manifest.l1_tables);

        for l1_meta in old_l1_tables {
            let reader = g
                .readers
                .get(&l1_meta.sst_id)
                .ok_or_else(|| {
                    SstKvsError::CorruptSst(format!("missing L1 reader {}", l1_meta.sst_id))
                })?
                .clone();
            let entries = reader.scan_all()?;
            let touches_gc = entries.iter().any(|e| match e.value {
                SstEntryValue::Separated(ptr) => gc_set.contains(&ptr.segment_id),
                _ => false,
            });
            if !touches_gc {
                new_l1_tables.push(l1_meta);
                continue;
            }
            let mut updated_entries = Vec::with_capacity(entries.len());
            for mut e in entries {
                if let SstEntryValue::Separated(ptr) = e.value {
                    if gc_set.contains(&ptr.segment_id) {
                        // Verify + pread live blob fail-closed before copying.
                        let handle = g.blob_log.cache_read_handle(ptr.segment_id)?;
                        let value = read_blob_from_handle(&handle, &ptr, &e.key)?;
                        let (new_ptr, frame_len) =
                            g.blob_log.append_blob(&e.key, 0, &value, self.cfg.fsync)?;
                        rewritten_bytes = rewritten_bytes.saturating_add(frame_len);
                        g.blob_frame_sizes
                            .insert((new_ptr.segment_id, new_ptr.offset), frame_len);
                        let seg_meta = g
                            .manifest
                            .blob_segments
                            .entry(new_ptr.segment_id)
                            .or_insert(BlobSegmentMeta {
                                total_bytes: 0,
                                live_bytes: 0,
                                acked_tail_offset: 0,
                            });
                        let new_end = new_ptr.offset.saturating_add(frame_len);
                        seg_meta.total_bytes = seg_meta.total_bytes.max(new_end);
                        seg_meta.acked_tail_offset = seg_meta.acked_tail_offset.max(new_end);
                        e.value = SstEntryValue::Separated(new_ptr);
                    }
                }
                updated_entries.push(e);
            }
            let new_id = g.manifest.next_sst_id;
            g.manifest.next_sst_id = new_id
                .checked_add(1)
                .ok_or_else(|| SstKvsError::Overflow("next_sst_id overflow".into()))?;
            let new_meta = write_sst_table(
                &self.sst_dir,
                new_id,
                &updated_entries,
                1,
                l1_meta.stream_slot,
                next_seq_no,
                self.cfg.fsync,
            )?;
            self.stats
                .sst_bytes_written
                .fetch_add(new_meta.file_size, Ordering::Relaxed);
            let new_reader = SstTableReader::open_and_verify(
                &self.sst_dir.join(sst_table_file_name(new_id)),
                &new_meta,
                false,
            )?
            .0;
            g.readers.insert(new_id, Arc::new(new_reader));
            new_l1_tables.push(new_meta);
            superseded_ssts.push(l1_meta.sst_id);
        }

        g.blob_log.sync_dirty(self.cfg.fsync)?;
        g.manifest.active_blob_seg = g.blob_log.active_seg;
        g.manifest.l1_tables = new_l1_tables;
        g.manifest.l1_tables.sort_by(|a, b| a.min_key.cmp(&b.min_key));

        for seg in &gc_segs {
            if let Some(removed) = g.manifest.blob_segments.remove(seg) {
                reclaimed_bytes = reclaimed_bytes.saturating_add(removed.total_bytes);
            }
        }
        Self::recompute_live_bytes_locked(&mut g.manifest, &g.readers, &g.blob_frame_sizes)?;
        write_manifest_atomic(&self.cfg.dir, &g.manifest, self.cfg.fsync)?;

        // 4. Unlink superseded SSTs and GC'd blob segments ONLY after MANIFEST commit.
        if !superseded_ssts.is_empty() {
            for old_id in superseded_ssts {
                g.readers.remove(&old_id);
                let _ = fs::remove_file(self.sst_dir.join(sst_table_file_name(old_id)));
            }
            sync_dir_if(&self.sst_dir, self.cfg.fsync)?;
        }
        for seg in &gc_segs {
            // Note: existing in-flight pread callers hold a cloned Arc<File> pinning the inode.
            g.blob_log.drop_handle(*seg);
            g.blob_frame_sizes.retain(|&(s, _), _| s != *seg);
            let _ = fs::remove_file(self.blobs_dir.join(blob_segment_file_name(*seg)));
        }
        sync_dir_if(&self.blobs_dir, self.cfg.fsync)?;

        self.stats
            .blob_bytes_rewritten_gc
            .fetch_add(rewritten_bytes, Ordering::Relaxed);
        self.stats
            .blob_bytes_gc_reclaimed
            .fetch_add(reclaimed_bytes, Ordering::Relaxed);
        self.stats.gc_runs.fetch_add(1, Ordering::Relaxed);
        Ok(true)
    }
}

// ---------------------------------------------------------------------------
// TieredKvEngine — Memory-budget cold-value eviction & positional pread hydration
// ---------------------------------------------------------------------------

/// Payload state for an entry inside [`TieredKvEngine`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TieredEntryPayload {
    Hot(DataValue),
    ColdBlob { ptr: BlobPtr, value_len: u32 },
}

/// Entry metadata retained in RAM even when large `Bytes` payloads are evicted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TieredEntry {
    pub payload: TieredEntryPayload,
    pub version: u64,
    pub expires_at_ms: Option<u64>,
    pub stamp: u64,
    pub dirty: bool,
    pub committed_ptr: Option<BlobPtr>,
}

/// Memory-bounded KV engine backed by [`TieredSstKvs`] with cold-value eviction
/// and transparent positional `pread` hydration.
pub struct TieredKvEngine {
    store: TieredSstKvs,
    kv_sep_threshold_bytes: usize,
    hot_memory_budget_bytes: Option<usize>,
    entries: BTreeMap<Vec<u8>, TieredEntry>,
    pending_tombstones: HashMap<Vec<u8>, u64>,
    evict_order: VecDeque<Vec<u8>>,
    hot_bytes_payload: usize,
    cold_evictions: u64,
    cold_hydrations: u64,
    hydration_bytes: u64,
}

impl TieredKvEngine {
    pub fn open(cfg: TieredSstKvsConfig) -> Result<Self, SstKvsError> {
        cfg.validate()?;
        let threshold = cfg.kv_sep_threshold_bytes;
        let budget = cfg.hot_memory_budget_bytes;
        let store = TieredSstKvs::open(cfg)?;
        Ok(Self {
            store,
            kv_sep_threshold_bytes: threshold,
            hot_memory_budget_bytes: budget,
            entries: BTreeMap::new(),
            pending_tombstones: HashMap::new(),
            evict_order: VecDeque::new(),
            hot_bytes_payload: 0,
            cold_evictions: 0,
            cold_hydrations: 0,
            hydration_bytes: 0,
        })
    }

    pub fn store(&self) -> &TieredSstKvs {
        &self.store
    }

    pub fn hot_bytes_payload(&self) -> usize {
        self.hot_bytes_payload
    }

    pub fn stats(&self) -> TieredSstStatsSnapshot {
        let mut s = self.store.stats();
        s.cold_evictions = self.cold_evictions;
        s.cold_hydrations = self.cold_hydrations;
        s.hydration_bytes = self.hydration_bytes;
        s.hot_bytes_payload = self.hot_bytes_payload as u64;
        s
    }

    pub fn entry_is_cold(&self, key: &[u8]) -> bool {
        self.entries
            .get(key)
            .is_some_and(|e| matches!(e.payload, TieredEntryPayload::ColdBlob { .. }))
    }

    pub fn entry_meta(&self, key: &[u8]) -> Option<(u64, Option<u64>, u64, bool)> {
        self.entries
            .get(key)
            .map(|e| (e.version, e.expires_at_ms, e.stamp, e.dirty))
    }

    /// Insert or overwrite an entry, updating `hot_bytes_payload` only for
    /// `Hot(DataValue::Bytes(_))`, clearing `committed_ptr`, and marking `dirty`.
    pub fn put(
        &mut self,
        key: Vec<u8>,
        value: DataValue,
        version: u64,
        expires_at_ms: Option<u64>,
        stamp: u64,
    ) {
        self.pending_tombstones.remove(&key);
        let new_hot = match &value {
            DataValue::Bytes(b) => b.len(),
            _ => 0,
        };
        if let Some(prev) = self.entries.insert(
            key.clone(),
            TieredEntry {
                payload: TieredEntryPayload::Hot(value),
                version,
                expires_at_ms,
                stamp,
                dirty: true,
                committed_ptr: None,
            },
        ) {
            if let TieredEntryPayload::Hot(DataValue::Bytes(old_b)) = prev.payload {
                self.hot_bytes_payload = self.hot_bytes_payload.saturating_sub(old_b.len());
            }
        }
        self.hot_bytes_payload = self.hot_bytes_payload.saturating_add(new_hot);
        self.evict_order.push_back(key);
        self.evict_to_budget();
    }

    /// Delete a key, adjusting `hot_bytes_payload` only if it was `Hot(Bytes)`,
    /// clearing any `committed_ptr`, and recording a dirty pending tombstone.
    pub fn delete(&mut self, key: &[u8], stamp: u64) -> bool {
        if let Some(prev) = self.entries.remove(key) {
            if let TieredEntryPayload::Hot(DataValue::Bytes(old_b)) = prev.payload {
                self.hot_bytes_payload = self.hot_bytes_payload.saturating_sub(old_b.len());
            }
            self.pending_tombstones.insert(key.to_vec(), stamp);
            true
        } else {
            false
        }
    }

    /// Flush all dirty entries and pending tombstones durably into `TieredSstKvs`
    /// and evict clean large `Bytes` entries down to `hot_memory_budget_bytes`.
    pub fn flush(&mut self, next_seq_no: u64) -> Result<u64, SstKvsError> {
        let mut ops = Vec::new();
        let mut dirty_keys = Vec::new();
        for (key, entry) in &self.entries {
            if !entry.dirty {
                continue;
            }
            dirty_keys.push(key.clone());
            let meta = bincode::serialize(&(entry.version, entry.expires_at_ms, entry.stamp))
                .map_err(|e| SstKvsError::Encoding(e.to_string()))?;
            match &entry.payload {
                TieredEntryPayload::Hot(DataValue::Bytes(b))
                    if b.len() >= self.kv_sep_threshold_bytes =>
                {
                    ops.push(KvWriteOp::Separate {
                        key: key.clone(),
                        meta,
                        value: b.clone(),
                        version_or_stamp: entry.stamp,
                    });
                }
                TieredEntryPayload::Hot(val) => {
                    let bytes = bincode::serialize(val)
                        .map_err(|e| SstKvsError::Encoding(e.to_string()))?;
                    ops.push(KvWriteOp::Inline {
                        key: key.clone(),
                        meta,
                        bytes,
                    });
                }
                TieredEntryPayload::ColdBlob { ptr, .. } => {
                    ops.push(KvWriteOp::KeepPtr {
                        key: key.clone(),
                        meta,
                        ptr: *ptr,
                    });
                }
            }
        }
        for (key, stamp) in &self.pending_tombstones {
            let meta = bincode::serialize(&(0u64, Option::<u64>::None, *stamp))
                .map_err(|e| SstKvsError::Encoding(e.to_string()))?;
            ops.push(KvWriteOp::Tombstone {
                key: key.clone(),
                meta,
            });
        }

        let (written, ptrs) =
            self.store
                .commit_delta(ops, next_seq_no, "tiered-kv-engine".into(), 1, Vec::new(), None)?;
        for key in dirty_keys {
            if let Some(entry) = self.entries.get_mut(&key) {
                entry.dirty = false;
                if let Some(ptr) = ptrs.get(&key) {
                    entry.committed_ptr = Some(*ptr);
                }
            }
        }
        self.pending_tombstones.clear();
        self.evict_to_budget();
        Ok(written)
    }

    fn evict_to_budget(&mut self) {
        let Some(budget) = self.hot_memory_budget_bytes else {
            return;
        };
        let mut requeue = VecDeque::new();
        while self.hot_bytes_payload > budget {
            let Some(key) = self.evict_order.pop_front() else {
                break;
            };
            let Some(entry) = self.entries.get_mut(&key) else {
                continue;
            };
            if entry.dirty {
                requeue.push_back(key);
                continue;
            }
            let (Some(ptr), TieredEntryPayload::Hot(DataValue::Bytes(b))) =
                (entry.committed_ptr, &entry.payload)
            else {
                continue;
            };
            if b.len() < self.kv_sep_threshold_bytes {
                continue;
            }
            let len = b.len();
            entry.payload = TieredEntryPayload::ColdBlob {
                ptr,
                value_len: len as u32,
            };
            self.hot_bytes_payload = self.hot_bytes_payload.saturating_sub(len);
            self.cold_evictions = self.cold_evictions.saturating_add(1);
        }
        while let Some(k) = requeue.pop_back() {
            self.evict_order.push_front(k);
        }
    }

    /// Point GET respecting TTL expiry (never issuing `pread` for expired keys),
    /// hydrating `ColdBlob` entries transparently via positional `pread` and
    /// failing closed on any corruption.
    pub fn get(&mut self, key: &[u8], now_ms: u64) -> Result<Option<DataValue>, SstKvsError> {
        let (expired, hot_opt, ptr_opt) = match self.entries.get(key) {
            None => return Ok(None),
            Some(e) => {
                if e.expires_at_ms.is_some_and(|exp| now_ms >= exp) {
                    (true, None, None)
                } else {
                    match &e.payload {
                        TieredEntryPayload::Hot(v) => (false, Some(v.clone()), None),
                        TieredEntryPayload::ColdBlob { ptr, .. } => (false, None, Some(*ptr)),
                    }
                }
            }
        };
        if expired {
            return Ok(None);
        }
        if let Some(v) = hot_opt {
            return Ok(Some(v));
        }
        let ptr = ptr_opt.expect("cold entry has ptr");
        let bytes = self.store.read_blob(&ptr, key)?;
        self.cold_hydrations = self.cold_hydrations.saturating_add(1);
        self.hydration_bytes = self.hydration_bytes.saturating_add(bytes.len() as u64);
        let promote = self.hot_memory_budget_bytes.is_none_or(|budget| {
            self.hot_bytes_payload
                .checked_add(bytes.len())
                .is_some_and(|n| n <= budget)
        });
        if promote {
            if let Some(entry) = self.entries.get_mut(key) {
                if matches!(entry.payload, TieredEntryPayload::ColdBlob { .. }) {
                    self.hot_bytes_payload = self.hot_bytes_payload.saturating_add(bytes.len());
                    entry.payload = TieredEntryPayload::Hot(DataValue::Bytes(bytes.clone()));
                }
            }
        }
        Ok(Some(DataValue::Bytes(bytes)))
    }

    /// Ordered range scan hydrating cold entries via `pread` up to `limit`,
    /// skipping expired entries without issuing `pread`, and failing closed on corruption.
    pub fn scan(
        &mut self,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
        limit: usize,
        now_ms: u64,
    ) -> Result<Vec<(Vec<u8>, DataValue)>, SstKvsError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let keys: Vec<Vec<u8>> = self
            .entries
            .range::<[u8], _>((start, end))
            .filter_map(|(k, e)| {
                (!e.expires_at_ms.is_some_and(|exp| now_ms >= exp)).then_some(k.clone())
            })
            .take(limit)
            .collect();
        let mut out = Vec::with_capacity(keys.len());
        for k in keys {
            if let Some(v) = self.get(&k, now_ms)? {
                out.push((k, v));
            }
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn tmp_dir(tag: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "homekv-sst-kvs-{tag}-{}-{nanos}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        dir
    }

    #[test]
    fn config_validation_rejects_zero_or_invalid_bounds() {
        let dir = tmp_dir("cfg");
        assert!(TieredSstKvs::open(TieredSstKvsConfig::new(&dir).with_kv_sep_threshold_bytes(0))
            .is_err());
        assert!(TieredSstKvs::open(TieredSstKvsConfig::new(&dir).with_l0_compaction_trigger(1))
            .is_err());
        assert!(TieredSstKvs::open(TieredSstKvsConfig::new(&dir).with_blob_segment_max_bytes(0))
            .is_err());
        assert!(
            TieredSstKvs::open(TieredSstKvsConfig::new(&dir).with_hot_memory_budget_bytes(Some(0)))
                .is_err()
        );
        assert!(!dir.exists());
    }

    #[test]
    fn l0_l1_merge_zero_blob_rewrite_and_tombstone_drop_safety() {
        let dir = tmp_dir("merge");
        let cfg = TieredSstKvsConfig::new(&dir)
            .with_fsync(false)
            .with_kv_sep_threshold_bytes(128)
            .with_l0_compaction_trigger(3);
        let store = TieredSstKvs::open(cfg.clone()).unwrap();

        let big = vec![b'A'; 4096];
        let (written1, ptrs) = store
            .commit_delta(
                vec![
                    KvWriteOp::Separate {
                        key: b"k1".to_vec(),
                        meta: b"m1".to_vec(),
                        value: big.clone(),
                        version_or_stamp: 1,
                    },
                    KvWriteOp::Inline {
                        key: b"k2".to_vec(),
                        meta: b"m2".to_vec(),
                        bytes: b"small".to_vec(),
                    },
                ],
                1,
                "m".into(),
                1,
                Vec::new(),
                None,
            )
            .unwrap();
        assert!(written1 >= 4096);
        let k1_ptr = ptrs[&b"k1".to_vec()];

        // Second & third commits keep k1 pointing at same BlobPtr -> triggers L0->L1 merge!
        let (w2, _) = store
            .commit_delta(
                vec![
                    KvWriteOp::KeepPtr {
                        key: b"k1".to_vec(),
                        meta: b"m1".to_vec(),
                        ptr: k1_ptr,
                    },
                    KvWriteOp::Inline {
                        key: b"k3".to_vec(),
                        meta: b"m3".to_vec(),
                        bytes: b"v3".to_vec(),
                    },
                ],
                2,
                "m".into(),
                1,
                Vec::new(),
                None,
            )
            .unwrap();
        assert_eq!(w2, 0);
        let (w3, _) = store
            .commit_delta(
                vec![KvWriteOp::Tombstone {
                    key: b"k2".to_vec(),
                    meta: b"d2".to_vec(),
                }],
                3,
                "m".into(),
                1,
                Vec::new(),
                None,
            )
            .unwrap();
        assert_eq!(w3, 0);

        let st = store.stats();
        assert_eq!(st.l0_count, 0);
        assert_eq!(st.l1_count, 1);
        assert_eq!(st.compactions_run, 1);
        assert_eq!(st.blob_bytes_rewritten_compaction, 0);
        assert_eq!(st.blob_bytes_written, written1);
        assert!(store.get(b"k2").unwrap().is_none());
        match store.get(b"k1").unwrap().unwrap().value {
            SstEntryValue::Separated(p) => {
                assert_eq!(p, k1_ptr);
                assert_eq!(store.read_blob(&p, b"k1").unwrap(), big);
            }
            _ => panic!("expected separated ptr"),
        }
        assert!(store.get(b"nonexistent").unwrap().is_none());
        assert_eq!(
            inspect_sst_kvs_dir_read_only(&dir).unwrap().status,
            SstKvsVerifyStatus::Ok
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn blob_gc_drains_l0_and_never_resurrects_deleted_keys() {
        let dir = tmp_dir("gc-no-resurrect");
        let cfg = TieredSstKvsConfig::new(&dir)
            .with_fsync(false)
            .with_kv_sep_threshold_bytes(128)
            .with_l0_compaction_trigger(8);
        let store = TieredSstKvs::open(cfg.clone()).unwrap();

        let big_live = vec![b'L'; 2048];
        let big_dead1 = vec![b'D'; 2048];
        let big_dead2 = vec![b'X'; 2048];
        store
            .commit_delta(
                vec![
                    KvWriteOp::Separate {
                        key: b"live".to_vec(),
                        meta: b"m".to_vec(),
                        value: big_live.clone(),
                        version_or_stamp: 1,
                    },
                    KvWriteOp::Separate {
                        key: b"dead1".to_vec(),
                        meta: b"m".to_vec(),
                        value: big_dead1,
                        version_or_stamp: 1,
                    },
                    KvWriteOp::Separate {
                        key: b"dead2".to_vec(),
                        meta: b"m".to_vec(),
                        value: big_dead2,
                        version_or_stamp: 1,
                    },
                ],
                1,
                "m".into(),
                1,
                Vec::new(),
                None,
            )
            .unwrap();
        // Force L0 into L1, then seal seg 0.
        store.force_compact_l0().unwrap();
        store.seal_active_blob_segment().unwrap();

        // Delete dead1 & dead2 in L0 -> live ratio in sealed seg 0 drops to ~33% (< 50%)!
        // Because GC drains L0 -> L1 first, neither dead1 nor dead2 may resurrect.
        store
            .commit_delta(
                vec![
                    KvWriteOp::Tombstone {
                        key: b"dead1".to_vec(),
                        meta: b"t".to_vec(),
                    },
                    KvWriteOp::Tombstone {
                        key: b"dead2".to_vec(),
                        meta: b"t".to_vec(),
                    },
                ],
                2,
                "m".into(),
                1,
                Vec::new(),
                None,
            )
            .unwrap();

        assert!(store.stats().gc_runs >= 1);
        assert!(!dir.join(BLOB_DIR_NAME).join(blob_segment_file_name(0)).exists());
        assert!(store.get(b"dead1").unwrap().is_none());
        assert!(store.get(b"dead2").unwrap().is_none());
        match store.get(b"live").unwrap().unwrap().value {
            SstEntryValue::Separated(p) => {
                assert_ne!(p.segment_id, 0);
                assert_eq!(store.read_blob(&p, b"live").unwrap(), big_live);
            }
            _ => panic!("expected live separated blob"),
        }
        assert_eq!(
            inspect_sst_kvs_dir_read_only(&dir).unwrap().status,
            SstKvsVerifyStatus::Ok
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn r3_integrity_and_tiered_kv_eviction_hydration() {
        let dir = tmp_dir("evict-r3");
        let cfg = TieredSstKvsConfig::new(&dir)
            .with_fsync(false)
            .with_kv_sep_threshold_bytes(128)
            .with_hot_memory_budget_bytes(Some(512));
        let mut engine = TieredKvEngine::open(cfg.clone()).unwrap();

        let big = vec![b'V'; 2048];
        engine.put(b"a_cold".to_vec(), DataValue::Bytes(big.clone()), 7, Some(5000), 11);
        engine.put(b"b_small".to_vec(), DataValue::Bytes(b"hi".to_vec()), 2, None, 12);
        engine.put(b"c_int".to_vec(), DataValue::Int64(42), 3, None, 13);
        // Dirty entry must NOT be evicted even though hot_bytes_payload > 512!
        assert!(!engine.entry_is_cold(b"a_cold"));
        assert!(!engine.entry_is_cold(b"b_small"));
        assert!(!engine.entry_is_cold(b"c_int"));

        engine.flush(1).unwrap();
        assert!(engine.entry_is_cold(b"a_cold"));
        assert!(!engine.entry_is_cold(b"b_small"));
        assert!(!engine.entry_is_cold(b"c_int"));
        assert_eq!(engine.hot_bytes_payload(), 2);
        assert_eq!(engine.entry_meta(b"a_cold"), Some((7, Some(5000), 11, false)));

        // Hydrate via GET & SCAN; expired TTL returns None without pread.
        assert_eq!(
            engine.get(b"a_cold", 1000).unwrap(),
            Some(DataValue::Bytes(big.clone()))
        );
        assert_eq!(engine.get(b"a_cold", 5000).unwrap(), None);
        let scanned = engine.scan(Bound::Unbounded, Bound::Unbounded, 10, 1000).unwrap();
        assert_eq!(scanned.len(), 3);

        // Post-eviction PUT clears committed_ptr and marks dirty.
        let big2 = vec![b'Z'; 1024];
        engine.put(b"a_cold".to_vec(), DataValue::Bytes(big2), 8, None, 14);
        assert!(!engine.entry_is_cold(b"a_cold"));
        assert_eq!(engine.entry_meta(b"a_cold"), Some((8, None, 14, true)));

        // Flush, corrupt newest unreferenced tail -> torn_tail, corrupt blob -> corrupt!
        engine.flush(2).unwrap();
        drop(engine);

        let blob0 = dir.join(BLOB_DIR_NAME).join(blob_segment_file_name(0));
        let orig_blob = fs::read(&blob0).unwrap();
        let mut torn = orig_blob.clone();
        torn.extend_from_slice(&BLOB_MAGIC[..4]);
        fs::write(&blob0, &torn).unwrap();
        assert_eq!(
            inspect_sst_kvs_dir_read_only(&dir).unwrap().status,
            SstKvsVerifyStatus::TornTail
        );

        let reopened = TieredSstKvs::open(cfg.clone()).unwrap();
        assert_eq!(reopened.stats().torn_tails_truncated, 1);
        assert_eq!(fs::read(&blob0).unwrap().len(), orig_blob.len());
        drop(reopened);

        // Corrupt referenced blob byte -> fail closed!
        let mut flipped = orig_blob.clone();
        let idx = flipped.len() - 1;
        flipped[idx] ^= 0x01;
        fs::write(&blob0, &flipped).unwrap();
        assert_eq!(
            inspect_sst_kvs_dir_read_only(&dir).unwrap().status,
            SstKvsVerifyStatus::Corrupt
        );
        assert!(TieredSstKvs::open(cfg.clone()).is_err());
        fs::write(&blob0, &orig_blob).unwrap();

        // Corrupt staging *.tmp goes into staging_files (status Ok).
        fs::write(dir.join(SST_DIR_NAME).join("sst_0000000000000099.sst.tmp"), b"x").unwrap();
        let rep = inspect_sst_kvs_dir_read_only(&dir).unwrap();
        assert_eq!(rep.status, SstKvsVerifyStatus::Ok);
        assert_eq!(rep.staging_files.len(), 1);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn footer_is_exact_53_bytes_and_read_blob_rejects_u64_max_offset() {
        assert_eq!(SST_FOOTER_LEN, 53);
        let dir = tmp_dir("overflow");
        let store = TieredSstKvs::open(TieredSstKvsConfig::new(&dir).with_fsync(false)).unwrap();
        let _ = store.commit_delta(
            vec![KvWriteOp::Separate {
                key: b"k".to_vec(),
                meta: b"m".to_vec(),
                value: vec![1u8; 256],
                version_or_stamp: 1,
            }],
            1,
            "m".into(),
            1,
            Vec::new(),
            None,
        ).unwrap();
        let bad_ptr = BlobPtr {
            segment_id: 0,
            offset: u64::MAX - 5,
            value_len: 256,
            value_xxh3: 0,
        };
        assert!(matches!(
            store.read_blob(&bad_ptr, b"k"),
            Err(SstKvsError::CorruptBlob(_))
        ));
        let _ = fs::remove_dir_all(&dir);
    }
}
