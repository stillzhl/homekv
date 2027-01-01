//! Durable segmented WAL and atomic snapshot persistence for `cluster-actor`
//! built on `tellus::persistence` (`EventStore`, `SnapshotStore`, `Versioned`,
//! `Persistence`).
//!
//! Each shard actor on a node persists its stream under a collision-free,
//! `NAME_MAX`-safe directory keyed by MD5 + XXH3-64 of the canonical
//! `PersistenceId` and verified byte-for-byte via `id.bin`.
//!
//! Every file and WAL batch frame uses a 20-byte header:
//! `MAGIC (8B) | BODY_LEN (u32 LE) | XXH3_64 (u64 LE)`.
//! - `id.bin`: `MAGIC b"HKVAID01"` + canonical `(entity_type, entity_id)`.
//! - `wal_<seg:016x>.log`: `MAGIC b"HKVAWL01"` + atomic batch of `EncodedEvent`s.
//! - `meta.bin`: `MAGIC b"HKVAMT01"` + `(acked_next_seq_no, active_segment, compacted_up_to_seq_no)`.
//! - `snapshot.dat`: `MAGIC b"HKVASN01"` + atomic latest `StoredSnapshot`.
//!
//! Recovery distinguishes **torn tails** (truncated header or body at EOF of the
//! newest active WAL segment, truncated back to the last valid batch boundary
//! and fsynced) from **corruption** (torn tail in any sealed non-newest segment,
//! truncated acknowledged prefix `< meta.acked_next_seq_no`, bad magic, oversize
//! length, XXH3-64 mismatch on any complete frame, sequence gap, invalid UTF-8,
//! snapshot ahead of durable WAL head, or corrupt `meta.bin`/`snapshot.dat`/`id.bin`),
//! failing closed on corruption.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Read, Seek, SeekFrom, Write};
use std::num::{NonZeroU64, NonZeroUsize};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use md5::{Digest, Md5};
use serde_derive::{Deserialize, Serialize};
use tellus::{
    AppendError, Codec, EncodeError, EncodedEvent, EncodedSnapshot, EventStore, PayloadError,
    PersistenceId, SchemaVersion, SeqNo, SnapshotStore, StoredEvent, StoredSnapshot, Versioned,
};
use tokio::task;
use xxhash_rust::xxh3::xxh3_64;

use crate::cluster::actor::consensus::{Ballot, LinearizableKeySnapshot};
use crate::cluster::actor::messages::ActorClusterMetrics;
use crate::cluster::actor::replication::{ReplicaStamp, ShardReplicaSnapshot};
use crate::cluster::types::ClusterNodeId;
use crate::data_model::{DataValue, DedupTable, EntryRecord};
use crate::storage::sst_kvs::{
    read_manifest_file, BlobPtr, KvWriteOp, SstEntryValue, SstKvsError, TieredSstKvs,
    TieredSstKvsConfig, TieredSstStatsSnapshot, DEFAULT_KV_SEP_THRESHOLD_BYTES,
    DEFAULT_L0_COMPACTION_TRIGGER,
};

/// Entity type prefix for per-shard `tellus::PersistenceId` streams.
pub const SHARD_PERSISTENCE_ENTITY_TYPE: &str = "homekv.actor.shard";

pub(crate) const ID_MAGIC: &[u8; 8] = b"HKVAID01";
pub(crate) const WAL_MAGIC: &[u8; 8] = b"HKVAWL01";
pub(crate) const META_MAGIC: &[u8; 8] = b"HKVAMT01";
pub(crate) const SNAP_MAGIC: &[u8; 8] = b"HKVASN01";
pub(crate) const HEADER_LEN: usize = 8 + 4 + 8;
pub(crate) const MAX_FRAME_BODY_BYTES: usize = 256 * 1024 * 1024;
pub(crate) const ID_FILE_NAME: &str = "id.bin";
pub(crate) const META_FILE_NAME: &str = "meta.bin";
pub(crate) const SNAP_FILE_NAME: &str = "snapshot.dat";
pub(crate) const SST_KVS_DIR_NAME: &str = "sst_kvs";
pub(crate) const STREAMS_DIR_NAME: &str = "streams";
pub(crate) const SHARED_WAL_DIR_NAME: &str = "shared_wal";
pub(crate) const SHARED_WAL_MAGIC: &[u8; 8] = b"HKVASW01";
pub(crate) const GC_FLOOR_FILE_NAME: &str = "gc_floor.bin";
pub(crate) const GC_FLOOR_MAGIC: &[u8; 8] = b"HKVAGF01";
pub(crate) const SHARED_BATCH_BODY_VERSION: u8 = 1;
pub(crate) const SHARED_RECORD_REGISTER_STREAM: u8 = 1;
pub(crate) const SHARED_RECORD_APPEND_EVENTS: u8 = 2;
const DEFAULT_SNAPSHOT_INTERVAL: u64 = 128;
const DEFAULT_SEGMENT_MAX_BYTES: u64 = 4 * 1024 * 1024;

const RECONFIG_ENVELOPE_MAGIC: &[u8; 16] = b"\xff\xff\xff\xff\xff\xff\xff\xffHKVRCS01";
const RECONFIG_TAG_ONLY: u8 = 1;
const RECONFIG_TAG_WITH_SNAPSHOT: u8 = 2;
const CKPT_MODE_RAW: u8 = 0;
const CKPT_MODE_SHARD_RAW_REPLICA: u8 = 1;
const CKPT_MODE_SHARD_RECONFIG_ONLY: u8 = 2;
const CKPT_MODE_SHARD_RECONFIG_WITH_SNAP: u8 = 3;

pub(crate) fn wal_segment_file_name(seg_seq: u64) -> String {
    format!("wal_{seg_seq:016x}.log")
}

pub(crate) fn parse_wal_segment_file_name(name: &str) -> Option<u64> {
    let hex = name.strip_prefix("wal_")?.strip_suffix(".log")?;
    if hex.len() != 16
        || !hex
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return None;
    }
    u64::from_str_radix(hex, 16).ok()
}

/// Construct the stable `PersistenceId` for `shard_id` on `node_id`.
pub fn shard_persistence_id(node_id: ClusterNodeId, shard_id: u16) -> PersistenceId {
    PersistenceId::new(
        SHARD_PERSISTENCE_ENTITY_TYPE,
        format!("node-{node_id}-shard-{shard_id}"),
    )
    .expect("valid shard PersistenceId")
}

/// Extract the logical `shard_id` if `id` belongs to `node_id`.
pub fn parse_shard_for_node(id: &PersistenceId, node_id: ClusterNodeId) -> Option<u16> {
    if id.entity_type() != SHARD_PERSISTENCE_ENTITY_TYPE {
        return None;
    }
    let prefix = format!("node-{node_id}-shard-");
    let raw_shard = id.entity_id().strip_prefix(&prefix)?;
    let shard_id = raw_shard.parse::<u16>().ok()?;
    if shard_id < crate::storage::LOGICAL_SHARD_COUNT {
        Some(shard_id)
    } else {
        None
    }
}

/// On-disk layout for [`ActorWalStore`].
///
/// [`ActorWalConfig::new`] defaults to [`Self::PerStream`] to preserve full
/// backward compatibility with existing stores and probes; callers opt into
/// [`Self::SharedLog`] via [`ActorWalConfig::with_layout`] or
/// [`ActorWalConfig::with_shared_log`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ActorWalLayout {
    #[default]
    PerStream,
    SharedLog,
}

/// Pluggable checkpoint storage backend for [`ActorWalStore`].
///
/// [`ActorWalConfig::new`] defaults to [`Self::AtomicSnapshot`] (`snapshot.dat`)
/// so all Spec 0001–0019 stores and probes remain untouched; callers opt into
/// [`Self::TieredSstKvs`] via [`ActorWalConfig::with_checkpoint_engine`].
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

impl ActorCheckpointEngine {
    pub fn tiered_default() -> Self {
        Self::TieredSstKvs {
            kv_sep_threshold_bytes: DEFAULT_KV_SEP_THRESHOLD_BYTES,
            l0_compaction_trigger: DEFAULT_L0_COMPACTION_TRIGGER,
            hot_memory_budget_bytes: None,
        }
    }

    pub fn validate(&self) -> Result<(), ActorPersistenceError> {
        if let Self::TieredSstKvs {
            kv_sep_threshold_bytes,
            l0_compaction_trigger,
            hot_memory_budget_bytes,
        } = self
        {
            if *kv_sep_threshold_bytes == 0 {
                return Err(ActorPersistenceError::CorruptSnapshot(
                    "TieredSstKvs kv_sep_threshold_bytes must be >= 1".into(),
                ));
            }
            if *l0_compaction_trigger < 2 {
                return Err(ActorPersistenceError::CorruptSnapshot(
                    "TieredSstKvs l0_compaction_trigger must be >= 2".into(),
                ));
            }
            if *hot_memory_budget_bytes == Some(0) {
                return Err(ActorPersistenceError::CorruptSnapshot(
                    "TieredSstKvs hot_memory_budget_bytes must be positive when set".into(),
                ));
            }
        }
        Ok(())
    }

    pub fn is_tiered_sst_kvs(&self) -> bool {
        matches!(self, Self::TieredSstKvs { .. })
    }

    fn sst_config_for(&self, dir: PathBuf, fsync: bool) -> TieredSstKvsConfig {
        match self {
            Self::AtomicSnapshot => TieredSstKvsConfig::new(dir).with_fsync(fsync),
            Self::TieredSstKvs {
                kv_sep_threshold_bytes,
                l0_compaction_trigger,
                hot_memory_budget_bytes,
            } => TieredSstKvsConfig::new(dir)
                .with_fsync(fsync)
                .with_kv_sep_threshold_bytes(*kv_sep_threshold_bytes)
                .with_l0_compaction_trigger(*l0_compaction_trigger)
                .with_hot_memory_budget_bytes(*hot_memory_budget_bytes),
        }
    }
}

/// Disk WAL + snapshot configuration for [`ActorWalStore`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActorWalConfig {
    pub dir: PathBuf,
    pub fsync: bool,
    pub snapshot_every_n_events: Option<NonZeroU64>,
    pub store_timeout: Duration,
    pub segment_max_bytes: u64,
    pub layout: ActorWalLayout,
    pub checkpoint_engine: ActorCheckpointEngine,
}

impl ActorWalConfig {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self {
            dir: dir.into(),
            fsync: true,
            snapshot_every_n_events: NonZeroU64::new(DEFAULT_SNAPSHOT_INTERVAL),
            store_timeout: Duration::from_secs(10),
            segment_max_bytes: DEFAULT_SEGMENT_MAX_BYTES,
            layout: ActorWalLayout::PerStream,
            checkpoint_engine: ActorCheckpointEngine::AtomicSnapshot,
        }
    }

    pub fn with_layout(mut self, layout: ActorWalLayout) -> Self {
        self.layout = layout;
        self
    }

    pub fn with_checkpoint_engine(mut self, engine: ActorCheckpointEngine) -> Self {
        self.checkpoint_engine = engine;
        self
    }

    pub fn with_shared_log(mut self, enabled: bool) -> Self {
        self.layout = if enabled {
            ActorWalLayout::SharedLog
        } else {
            ActorWalLayout::PerStream
        };
        self
    }

    pub fn with_fsync(mut self, fsync: bool) -> Self {
        self.fsync = fsync;
        self
    }

    pub fn with_snapshot_every_n_events(mut self, interval: Option<NonZeroU64>) -> Self {
        self.snapshot_every_n_events = interval;
        self
    }

    pub fn with_store_timeout(mut self, timeout: Duration) -> Self {
        self.store_timeout = timeout;
        self
    }

    pub fn with_segment_max_bytes(mut self, max_bytes: u64) -> Self {
        self.segment_max_bytes = max_bytes.max(64);
        self
    }
}

/// Persistence backend configuration for an [`ActorClusterNode`](super::node::ActorClusterNode).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ActorPersistenceConfig {
    /// Ephemeral [`EphemeralMemoryStore`] (bounded prefix drain; survives passivation/restarts within a process).
    Memory {
        snapshot_every_n_events: Option<NonZeroU64>,
    },
    /// Checksummed per-stream segmented disk WAL + atomic snapshot store ([`ActorWalStore`]).
    Disk(ActorWalConfig),
}

impl Default for ActorPersistenceConfig {
    fn default() -> Self {
        Self::memory()
    }
}

impl ActorPersistenceConfig {
    pub fn memory() -> Self {
        Self::Memory {
            snapshot_every_n_events: NonZeroU64::new(DEFAULT_SNAPSHOT_INTERVAL),
        }
    }

    pub fn disk(dir: impl Into<PathBuf>) -> Self {
        Self::Disk(ActorWalConfig::new(dir))
    }

    pub fn disk_with_snapshot_interval(dir: impl Into<PathBuf>, every_n: u64) -> Self {
        Self::Disk(ActorWalConfig::new(dir).with_snapshot_every_n_events(NonZeroU64::new(every_n)))
    }

    pub fn snapshot_every_n_events(&self) -> Option<NonZeroU64> {
        match self {
            Self::Memory {
                snapshot_every_n_events,
            } => *snapshot_every_n_events,
            Self::Disk(cfg) => cfg.snapshot_every_n_events,
        }
    }

    pub fn store_timeout(&self) -> Duration {
        match self {
            Self::Memory { .. } => Duration::from_secs(10),
            Self::Disk(cfg) => cfg.store_timeout,
        }
    }
}

/// Errors produced by [`ActorWalStore`].
#[derive(Debug)]
pub enum ActorPersistenceError {
    Io(String),
    CorruptIdentity(String),
    CorruptWal(String),
    CorruptSnapshot(String),
    Overflow(String),
    Encoding(String),
}

impl fmt::Display for ActorPersistenceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(msg) => write!(f, "actor persistence I/O error: {msg}"),
            Self::CorruptIdentity(msg) => write!(f, "corrupt stream identity: {msg}"),
            Self::CorruptWal(msg) => write!(f, "corrupt actor WAL: {msg}"),
            Self::CorruptSnapshot(msg) => write!(f, "corrupt actor snapshot: {msg}"),
            Self::Overflow(msg) => write!(f, "actor persistence overflow: {msg}"),
            Self::Encoding(msg) => write!(f, "actor persistence encoding error: {msg}"),
        }
    }
}

impl std::error::Error for ActorPersistenceError {}

impl From<std::io::Error> for ActorPersistenceError {
    fn from(err: std::io::Error) -> Self {
        Self::Io(err.to_string())
    }
}

/// Point-in-time counters exposed by [`ActorWalStore::stats`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ActorWalStatsSnapshot {
    pub streams_count: usize,
    pub wal_appends: u64,
    pub wal_events_appended: u64,
    pub wal_conflicts: u64,
    pub snapshots_saved: u64,
    pub snapshots_loaded: u64,
    pub torn_tails_truncated: u64,
    pub orphan_tmps_removed: u64,
}

#[derive(Default)]
struct ActorWalStats {
    wal_appends: AtomicU64,
    wal_events_appended: AtomicU64,
    wal_conflicts: AtomicU64,
    snapshots_saved: AtomicU64,
    snapshots_loaded: AtomicU64,
    torn_tails_truncated: AtomicU64,
    orphan_tmps_removed: AtomicU64,
    shared_batches_written: AtomicU64,
    shared_fsyncs: AtomicU64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct WalStreamMeta {
    acked_next_seq_no: u64,
    active_segment: u64,
    compacted_up_to_seq_no: u64,
}

#[derive(Clone, Copy, Debug)]
struct WalBatchIndex {
    segment_seq: u64,
    start_seq: u64,
    count: u32,
    file_offset: u64,
}

struct StreamEntry {
    dir: PathBuf,
    next_seq_no: SeqNo,
    active_segment: u64,
    active_wal_len: u64,
    active_file: Option<(u64, File)>,
    compacted_up_to_seq_no: u64,
    has_meta: bool,
    has_events: bool,
    has_snapshot: bool,
    uses_sst_kvs: bool,
    sst_kvs: Option<Arc<TieredSstKvs>>,
    sst_last_committed: Option<HashMap<Vec<u8>, (u64, Option<BlobPtr>)>>,
    batches: Vec<WalBatchIndex>,
}

struct SharedGcFloor {
    min_retained_segment: u64,
    stream_floors: BTreeMap<(String, String), u64>,
}

struct SharedLogState {
    dir: PathBuf,
    active_segment: u64,
    active_wal_len: u64,
    active_file: Option<(u64, File)>,
    next_slot_id: u32,
    id_to_slot: HashMap<PersistenceId, u32>,
    slot_to_id: HashMap<u32, PersistenceId>,
    registered_in_active_seg: HashSet<u32>,
    /// Per-segment (including active) max exclusive `end_seq` for each stream written to that segment.
    seg_stream_ends: BTreeMap<u64, HashMap<PersistenceId, u64>>,
    min_retained_segment: u64,
    stream_gc_floors: HashMap<PersistenceId, u64>,
    poisoned: Option<String>,
}

/// Micro-coalesce window for `SharedLog` when `fsync=true`, allowing
/// an entire pipelined client wave to share one `sync_data()` instead of fragmenting
/// across dozens of tiny fsyncs.
const SHARED_WAL_FSYNC_COALESCE_WINDOW: Duration = Duration::from_millis(2);
const SHARED_WAL_FSYNC_COALESCE_TARGET: usize = 512;

/// Returns `true` strictly when `ev` is a CBOR-encoded
/// `ShardWalEvent::LinearizableSlotCommitted` with an EMPTY `state_bincode`
/// (`0x40` CBOR 0-byte string).
///
/// Safety invariant (Spec 0023): empty `state_bincode` is emitted ONLY when
/// this node ALREADY durably persisted (`sync_data()`'d) `LinearizableSlotAccepted`
/// for the exact same `(fence, seq)` AND the primary verified a durable majority
/// accept quorum before committing. `RF=1` commits (non-empty `state_bincode`),
/// all `LinearizableSlotAccepted`, `FencePromised`, `FenceRecovered`,
/// `SnapshotMerged`, `LwwEntryMutated`, and all non-homekv test events return
/// `false` and ALWAYS invoke `sync_data()` fail-closed.
#[inline]
fn skip_cbor_item(buf: &[u8], pos: &mut usize, depth: u8) -> bool {
    if depth > 4 {
        return false;
    }
    let Some(&head) = buf.get(*pos) else {
        return false;
    };
    *pos += 1;
    let major = head >> 5;
    let ai = head & 0x1f;
    let arg: u64 = match ai {
        0..=23 => ai as u64,
        24 => {
            let Some(&b) = buf.get(*pos) else {
                return false;
            };
            *pos += 1;
            b as u64
        }
        25 => {
            let Some(end) = pos.checked_add(2) else {
                return false;
            };
            let Some(slice) = buf.get(*pos..end) else {
                return false;
            };
            *pos = end;
            u16::from_be_bytes([slice[0], slice[1]]) as u64
        }
        26 => {
            let Some(end) = pos.checked_add(4) else {
                return false;
            };
            let Some(slice) = buf.get(*pos..end) else {
                return false;
            };
            *pos = end;
            u32::from_be_bytes([slice[0], slice[1], slice[2], slice[3]]) as u64
        }
        27 => {
            let Some(end) = pos.checked_add(8) else {
                return false;
            };
            let Some(slice) = buf.get(*pos..end) else {
                return false;
            };
            *pos = end;
            u64::from_be_bytes([
                slice[0], slice[1], slice[2], slice[3], slice[4], slice[5], slice[6], slice[7],
            ])
        }
        // Reject indefinite-length (31) and reserved (28..=30) fail-closed.
        _ => return false,
    };
    match major {
        0 | 1 | 7 => true,
        2 | 3 => {
            let Ok(len) = usize::try_from(arg) else {
                return false;
            };
            let Some(end) = pos.checked_add(len) else {
                return false;
            };
            if end > buf.len() {
                return false;
            }
            *pos = end;
            true
        }
        4 => {
            for _ in 0..arg {
                if !skip_cbor_item(buf, pos, depth + 1) {
                    return false;
                }
            }
            true
        }
        5 => {
            for _ in 0..arg {
                if !skip_cbor_item(buf, pos, depth + 1) || !skip_cbor_item(buf, pos, depth + 1) {
                    return false;
                }
            }
            true
        }
        6 => skip_cbor_item(buf, pos, depth + 1),
        _ => false,
    }
}

#[inline]
pub(crate) fn is_already_accepted_commit_cbor(ev: &EncodedEvent) -> bool {
    const PREFIX: &[u8] = b"\xa1\x78\x19LinearizableSlotCommitted\xa8";
    const EMPTY_STATE_ENTRY: &[u8] = b"\x6dstate_bincode\x40";
    if ev.manifest != ShardWalEvent::MANIFEST
        || ev.schema_version != ShardWalEvent::VERSION
        || !ev.payload.starts_with(PREFIX)
    {
        return false;
    }
    let mut pos = PREFIX.len();
    for _ in 0..7 {
        if !skip_cbor_item(&ev.payload, &mut pos, 0) || !skip_cbor_item(&ev.payload, &mut pos, 0) {
            return false;
        }
    }
    ev.payload.get(pos..) == Some(EMPTY_STATE_ENTRY)
}

struct SharedPendingTicket {
    id: PersistenceId,
    next_seq_no: SeqNo,
    events: Vec<EncodedEvent>,
    needs_fsync: bool,
    reply: tokio::sync::oneshot::Sender<Result<(), AppendError<ActorPersistenceError>>>,
}

#[derive(Default)]
struct SharedGroupCommitState {
    closed: bool,
    pending: Vec<SharedPendingTicket>,
}

#[derive(Default)]
struct SharedGroupCommitter {
    state: Mutex<SharedGroupCommitState>,
    cvar: Condvar,
}

struct SharedWalThreadGuard {
    committer: Arc<WalInner>,
    handle: Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl Drop for SharedWalThreadGuard {
    fn drop(&mut self) {
        {
            let mut st = self
                .committer
                .shared_group_commit
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            st.closed = true;
        }
        self.committer.shared_group_commit.cvar.notify_all();
        if let Some(h) = self
            .handle
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            let _ = h.join();
        }
    }
}

struct PendingGroupCommit {
    dir: PathBuf,
    wal_file: File,
    created_wal: bool,
    meta_frame: Vec<u8>,
    reply: mpsc::SyncSender<Result<(), ActorPersistenceError>>,
}

struct GroupCommitState {
    flushing: bool,
    pending: Vec<PendingGroupCommit>,
}

#[derive(Default)]
struct GroupCommitter {
    state: Mutex<GroupCommitState>,
}

impl Default for GroupCommitState {
    fn default() -> Self {
        Self {
            flushing: false,
            pending: Vec::new(),
        }
    }
}

struct FlushingResetGuard<'a> {
    committer: &'a GroupCommitter,
    active: bool,
}

impl Drop for FlushingResetGuard<'_> {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        let mut st = self
            .committer
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        st.flushing = false;
        // Fail-closed: if a leader panicked mid-batch, release any remaining
        // waiters instead of deadlocking them indefinitely.
        for ticket in st.pending.drain(..) {
            let _ = ticket.reply.send(Err(ActorPersistenceError::Io(
                "group-commit leader panicked".into(),
            )));
        }
    }
}

impl GroupCommitter {
    fn submit_and_wait(
        &self,
        dir: PathBuf,
        wal_file: File,
        created_wal: bool,
        meta_frame: Vec<u8>,
    ) -> Result<(), ActorPersistenceError> {
        let (tx, rx) = mpsc::sync_channel(1);
        let ticket = PendingGroupCommit {
            dir,
            wal_file,
            created_wal,
            meta_frame,
            reply: tx,
        };
        let become_leader = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            st.pending.push(ticket);
            if st.flushing {
                false
            } else {
                st.flushing = true;
                true
            }
        };
        if become_leader {
            let mut reset = FlushingResetGuard {
                committer: self,
                active: true,
            };
            loop {
                let batch = {
                    let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
                    if st.pending.is_empty() {
                        st.flushing = false;
                        reset.active = false;
                        break;
                    }
                    std::mem::take(&mut st.pending)
                };
                flush_group_commit_batch(batch);
            }
        }
        rx.recv()
            .unwrap_or_else(|_| Err(ActorPersistenceError::Io("group-commit channel closed".into())))
    }
}

fn flush_group_commit_batch(batch: Vec<PendingGroupCommit>) {
    let n = batch.len();
    let mut errors: Vec<Option<ActorPersistenceError>> = (0..n).map(|_| None).collect();

    // 1. Ensure every WAL frame in the batch is durable before advancing any meta.bin.
    let mut created_dirs: BTreeSet<PathBuf> = BTreeSet::new();
    for (i, ticket) in batch.iter().enumerate() {
        if let Err(err) = ticket.wal_file.sync_data() {
            errors[i] = Some(err.into());
            continue;
        }
        if ticket.created_wal {
            created_dirs.insert(ticket.dir.clone());
        }
    }

    // 2. Sync newly created segment parent directories once per directory.
    let mut failed_created_dirs: BTreeSet<PathBuf> = BTreeSet::new();
    for dir in created_dirs {
        if let Err(err) = sync_dir_if(&dir, true) {
            failed_created_dirs.insert(dir);
            for (i, ticket) in batch.iter().enumerate() {
                if errors[i].is_none()
                    && ticket.created_wal
                    && failed_created_dirs.contains(&ticket.dir)
                {
                    errors[i] = Some(ActorPersistenceError::Io(err.to_string()));
                }
            }
        }
    }

    // 3. Stage and fsync all meta.bin.tmp files before renaming any meta.bin.
    for (i, ticket) in batch.iter().enumerate() {
        if errors[i].is_some() {
            continue;
        }
        let tmp = ticket.dir.join(format!("{META_FILE_NAME}.tmp"));
        let res = (|| -> Result<(), ActorPersistenceError> {
            let mut f = File::create(&tmp)?;
            f.write_all(&ticket.meta_frame)?;
            f.sync_all()?;
            Ok(())
        })();
        if let Err(err) = res {
            errors[i] = Some(err);
        }
    }

    // 4. Atomically rename staged meta.bin.tmp -> meta.bin and collect unique dirs to sync.
    let mut meta_dirs: BTreeSet<PathBuf> = BTreeSet::new();
    for (i, ticket) in batch.iter().enumerate() {
        if errors[i].is_some() {
            continue;
        }
        let tmp = ticket.dir.join(format!("{META_FILE_NAME}.tmp"));
        let dest = ticket.dir.join(META_FILE_NAME);
        if let Err(err) = fs::rename(&tmp, &dest) {
            errors[i] = Some(err.into());
        } else {
            meta_dirs.insert(ticket.dir.clone());
        }
    }

    // 5. Sync each stream directory once per batch so renames survive power loss.
    for dir in meta_dirs {
        if let Err(err) = sync_dir_if(&dir, true) {
            for (i, ticket) in batch.iter().enumerate() {
                if errors[i].is_none() && ticket.dir == dir {
                    errors[i] = Some(ActorPersistenceError::Io(err.to_string()));
                }
            }
        }
    }

    // 6. Deliver per-ticket completion results.
    for (ticket, err_opt) in batch.into_iter().zip(errors.into_iter()) {
        let outcome = match err_opt {
            None => Ok(()),
            Some(err) => Err(err),
        };
        let _ = ticket.reply.send(outcome);
    }
}

struct WalInner {
    root: PathBuf,
    layout: ActorWalLayout,
    checkpoint_engine: ActorCheckpointEngine,
    fsync: bool,
    segment_max_bytes: u64,
    streams: Mutex<HashMap<PersistenceId, Arc<Mutex<StreamEntry>>>>,
    group_commit: GroupCommitter,
    shared: Option<Mutex<SharedLogState>>,
    shared_group_commit: SharedGroupCommitter,
    stats: ActorWalStats,
}

/// Checksummed per-stream segmented disk WAL + atomic metadata + atomic
/// snapshot store implementing `tellus::EventStore` and `tellus::SnapshotStore`.
#[derive(Clone)]
pub struct ActorWalStore {
    inner: Arc<WalInner>,
    _writer_guard: Option<Arc<SharedWalThreadGuard>>,
}

impl ActorWalStore {
    /// Open or recover an [`ActorWalStore`] rooted at `config.dir`.
    pub fn open(config: ActorWalConfig) -> Result<Self, ActorPersistenceError> {
        config.checkpoint_engine.validate()?;
        fs::create_dir_all(&config.dir)?;
        let shared_dir = config.dir.join(SHARED_WAL_DIR_NAME);
        let streams_root = config.dir.join(STREAMS_DIR_NAME);

        let streams_root_meta = match fs::symlink_metadata(&streams_root) {
            Ok(m) => Some(m),
            Err(e) if e.kind() == ErrorKind::NotFound => None,
            Err(e) => return Err(e.into()),
        };
        if let Some(ref m) = streams_root_meta {
            if m.file_type().is_symlink() || !m.file_type().is_dir() {
                return Err(ActorPersistenceError::CorruptWal(format!(
                    "{} is a symlink or non-directory",
                    streams_root.display()
                )));
            }
        }

        let shared_meta = match fs::symlink_metadata(&shared_dir) {
            Ok(m) => Some(m),
            Err(e) if e.kind() == ErrorKind::NotFound => None,
            Err(e) => return Err(e.into()),
        };
        let has_per_stream_wals = if streams_root_meta.is_some() {
            dir_has_per_stream_wal_files(&streams_root)?
        } else {
            false
        };

        let resolved_layout = match shared_meta {
            Some(m) => {
                if m.file_type().is_symlink() || !m.file_type().is_dir() {
                    return Err(ActorPersistenceError::CorruptWal(format!(
                        "{} is a symlink or non-directory",
                        shared_dir.display()
                    )));
                }
                if has_per_stream_wals {
                    return Err(ActorPersistenceError::CorruptWal(format!(
                        "mixed WAL root {}: contains both {SHARED_WAL_DIR_NAME}/ and per-stream wal_*.log files",
                        config.dir.display()
                    )));
                }
                ActorWalLayout::SharedLog
            }
            None => match config.layout {
                ActorWalLayout::SharedLog => {
                    if has_per_stream_wals {
                        return Err(ActorPersistenceError::CorruptWal(format!(
                            "refusing to open SharedLog on existing PerStream WAL root {}",
                            config.dir.display()
                        )));
                    }
                    ActorWalLayout::SharedLog
                }
                ActorWalLayout::PerStream => ActorWalLayout::PerStream,
            },
        };

        fs::create_dir_all(&streams_root)?;
        sync_dir_if(&config.dir, config.fsync)?;
        sync_dir_if(&streams_root, config.fsync)?;

        let stats = ActorWalStats::default();
        if resolved_layout == ActorWalLayout::SharedLog {
            fs::create_dir_all(&shared_dir)?;
            sync_dir_if(&config.dir, config.fsync)?;
            sync_dir_if(&shared_dir, config.fsync)?;
            let (streams, shared_state) = recover_shared_wal_root(
                &config.dir,
                &shared_dir,
                &streams_root,
                config.fsync,
                &config.checkpoint_engine,
                &stats,
            )?;
            let inner = Arc::new(WalInner {
                root: config.dir,
                layout: ActorWalLayout::SharedLog,
                checkpoint_engine: config.checkpoint_engine,
                fsync: config.fsync,
                segment_max_bytes: config.segment_max_bytes.max(64),
                streams: Mutex::new(streams),
                group_commit: GroupCommitter::default(),
                shared: Some(Mutex::new(shared_state)),
                shared_group_commit: SharedGroupCommitter::default(),
                stats,
            });
            let thread_inner = inner.clone();
            let handle = std::thread::Builder::new()
                .name("homekv-shared-wal".into())
                .spawn(move || {
                    let store = ActorWalStore {
                        inner: thread_inner,
                        _writer_guard: None,
                    };
                    store.run_shared_writer_loop();
                })
                .map_err(|e| {
                    ActorPersistenceError::Io(format!("spawn shared WAL writer thread: {e}"))
                })?;
            let guard = Arc::new(SharedWalThreadGuard {
                committer: inner.clone(),
                handle: Mutex::new(Some(handle)),
            });
            return Ok(Self {
                inner,
                _writer_guard: Some(guard),
            });
        }

        let mut streams = HashMap::new();
        for shard_entry in fs::read_dir(&streams_root)? {
            let shard_entry = shard_entry?;
            let shard_path = shard_entry.path();
            if !shard_path.is_dir() {
                continue;
            }
            for slot_entry in fs::read_dir(&shard_path)? {
                let slot_entry = slot_entry?;
                let slot_path = slot_entry.path();
                if !slot_path.is_dir() {
                    continue;
                }
                if let Some((id, entry)) = recover_stream_dir(
                    &slot_path,
                    config.fsync,
                    &config.checkpoint_engine,
                    &stats,
                )? {
                    if streams.contains_key(&id) {
                        return Err(ActorPersistenceError::CorruptIdentity(format!(
                            "duplicate stream directory for {id}"
                        )));
                    }
                    streams.insert(id, Arc::new(Mutex::new(entry)));
                }
            }
        }

        Ok(Self {
            inner: Arc::new(WalInner {
                root: config.dir,
                layout: ActorWalLayout::PerStream,
                checkpoint_engine: config.checkpoint_engine,
                fsync: config.fsync,
                segment_max_bytes: config.segment_max_bytes.max(64),
                streams: Mutex::new(streams),
                group_commit: GroupCommitter::default(),
                shared: None,
                shared_group_commit: SharedGroupCommitter::default(),
                stats,
            }),
            _writer_guard: None,
        })
    }

    /// Resolved on-disk WAL layout (`PerStream` or `SharedLog`).
    pub fn layout(&self) -> ActorWalLayout {
        self.inner.layout
    }

    /// Configured default checkpoint engine for newly created streams.
    pub fn checkpoint_engine(&self) -> &ActorCheckpointEngine {
        &self.inner.checkpoint_engine
    }

    /// Aggregated `TieredSstKvs` diagnostics across open streams (zero Prometheus cardinality change).
    pub fn sst_kvs_stats(&self) -> TieredSstStatsSnapshot {
        let arcs: Vec<Arc<TieredSstKvs>> = {
            let streams = self.inner.streams.lock().expect("streams lock poisoned");
            streams
                .values()
                .filter_map(|s| s.lock().expect("stream lock poisoned").sst_kvs.clone())
                .collect()
        };
        let mut agg = TieredSstStatsSnapshot::default();
        for kvs in arcs {
            let st = kvs.stats();
            agg.l0_count = agg.l0_count.saturating_add(st.l0_count);
            agg.l1_count = agg.l1_count.saturating_add(st.l1_count);
            agg.blob_segments = agg.blob_segments.saturating_add(st.blob_segments);
            agg.blob_total_bytes = agg.blob_total_bytes.saturating_add(st.blob_total_bytes);
            agg.blob_live_bytes = agg.blob_live_bytes.saturating_add(st.blob_live_bytes);
            agg.blob_bytes_written = agg.blob_bytes_written.saturating_add(st.blob_bytes_written);
            agg.blob_bytes_rewritten_compaction = agg
                .blob_bytes_rewritten_compaction
                .saturating_add(st.blob_bytes_rewritten_compaction);
            agg.blob_bytes_rewritten_gc = agg
                .blob_bytes_rewritten_gc
                .saturating_add(st.blob_bytes_rewritten_gc);
            agg.blob_bytes_gc_reclaimed = agg
                .blob_bytes_gc_reclaimed
                .saturating_add(st.blob_bytes_gc_reclaimed);
            agg.sst_bytes_written = agg.sst_bytes_written.saturating_add(st.sst_bytes_written);
            agg.bloom_negatives = agg.bloom_negatives.saturating_add(st.bloom_negatives);
            agg.compactions_run = agg.compactions_run.saturating_add(st.compactions_run);
            agg.gc_runs = agg.gc_runs.saturating_add(st.gc_runs);
            agg.torn_tails_truncated = agg
                .torn_tails_truncated
                .saturating_add(st.torn_tails_truncated);
            agg.orphan_tmps_removed = agg
                .orphan_tmps_removed
                .saturating_add(st.orphan_tmps_removed);
        }
        agg
    }

    fn checkpoint_next_seq_no(entry: &StreamEntry) -> Result<Option<u64>, ActorPersistenceError> {
        if !entry.has_snapshot {
            return Ok(None);
        }
        if entry.uses_sst_kvs {
            if let Some(ref kvs) = entry.sst_kvs {
                return Ok(Some(kvs.manifest().next_seq_no));
            }
            let manifest_dir = entry.dir.join(SST_KVS_DIR_NAME);
            if !manifest_dir.exists() {
                return Ok(None);
            }
            let m = read_manifest_file(&manifest_dir).map_err(map_sst_err)?;
            return Ok(Some(m.next_seq_no));
        }
        let snap_path = entry.dir.join(SNAP_FILE_NAME);
        Ok(read_snapshot_file(&snap_path)?.map(|s| s.next_seq_no.as_u64()))
    }

    /// Number of contiguous shared-WAL batch frames written (`0` in `PerStream`).
    pub fn shared_batches_written(&self) -> u64 {
        self.inner.stats.shared_batches_written.load(Ordering::Relaxed)
    }

    /// Number of `sync_data()` calls performed by the shared WAL (`0` in `PerStream`).
    pub fn shared_fsyncs(&self) -> u64 {
        self.inner.stats.shared_fsyncs.load(Ordering::Relaxed)
    }

    /// Return all shard IDs on `node_id` that already have persisted state.
    pub fn persisted_shards_for_node(&self, node_id: ClusterNodeId) -> BTreeSet<u16> {
        let streams = self.inner.streams.lock().expect("streams lock poisoned");
        streams
            .keys()
            .filter_map(|id| parse_shard_for_node(id, node_id))
            .collect()
    }

    /// Snapshot operational counters.
    pub fn stats(&self) -> ActorWalStatsSnapshot {
        let streams_count = self
            .inner
            .streams
            .lock()
            .expect("streams lock poisoned")
            .len();
        ActorWalStatsSnapshot {
            streams_count,
            wal_appends: self.inner.stats.wal_appends.load(Ordering::Relaxed),
            wal_events_appended: self.inner.stats.wal_events_appended.load(Ordering::Relaxed),
            wal_conflicts: self.inner.stats.wal_conflicts.load(Ordering::Relaxed),
            snapshots_saved: self.inner.stats.snapshots_saved.load(Ordering::Relaxed),
            snapshots_loaded: self.inner.stats.snapshots_loaded.load(Ordering::Relaxed),
            torn_tails_truncated: self
                .inner
                .stats
                .torn_tails_truncated
                .load(Ordering::Relaxed),
            orphan_tmps_removed: self.inner.stats.orphan_tmps_removed.load(Ordering::Relaxed),
        }
    }

    /// Return the resolved on-disk directory for `id` (if created).
    pub fn stream_dir(&self, id: &PersistenceId) -> Option<PathBuf> {
        let stream = {
            let map = self.inner.streams.lock().expect("streams lock poisoned");
            map.get(id).cloned()?
        };
        let guard = stream.lock().expect("stream lock poisoned");
        Some(guard.dir.clone())
    }

    /// Delete whole sealed WAL segments strictly covered by the saved snapshot
    /// while retaining the active newest segment and updating `meta.bin`
    /// atomically so `acked_next_seq_no` stays exact.
    pub fn compact_before_snapshot(
        &self,
        id: &PersistenceId,
    ) -> Result<bool, ActorPersistenceError> {
        if self.inner.layout == ActorWalLayout::SharedLog {
            return self.compact_shared_sealed_segments();
        }
        let Some(stream_arc) = self
            .inner
            .streams
            .lock()
            .expect("streams lock poisoned")
            .get(id)
            .cloned()
        else {
            return Ok(false);
        };
        let mut entry = stream_arc.lock().expect("stream lock poisoned");
        if !entry.has_snapshot || entry.batches.len() <= 1 {
            return Ok(false);
        }
        let Some(snap_seq) = Self::checkpoint_next_seq_no(&entry)? else {
            return Ok(false);
        };

        // Collect segment -> end_seq across all sealed segments (< active_segment).
        let mut seg_ends: Vec<(u64, u64)> = Vec::new();
        for batch in &entry.batches {
            if batch.segment_seq >= entry.active_segment {
                continue;
            }
            let end_seq = batch
                .start_seq
                .checked_add(u64::from(batch.count))
                .ok_or_else(|| ActorPersistenceError::Overflow("WAL sequence overflow".into()))?;
            if let Some(last) = seg_ends.last_mut().filter(|(s, _)| *s == batch.segment_seq) {
                last.1 = last.1.max(end_seq);
            } else {
                seg_ends.push((batch.segment_seq, end_seq));
            }
        }

        let drop_segs: BTreeSet<u64> = seg_ends
            .into_iter()
            .take_while(|(_, end_seq)| *end_seq <= snap_seq)
            .map(|(seg, _)| seg)
            .collect();
        if drop_segs.is_empty() {
            return Ok(false);
        }

        let Some(first_kept) = entry
            .batches
            .iter()
            .find(|b| !drop_segs.contains(&b.segment_seq))
        else {
            return Ok(false);
        };
        let new_compacted_up_to = first_kept.start_seq;

        let meta = WalStreamMeta {
            acked_next_seq_no: entry.next_seq_no.as_u64(),
            active_segment: entry.active_segment,
            compacted_up_to_seq_no: new_compacted_up_to,
        };
        write_meta_atomic(&entry.dir, &meta, self.inner.fsync)?;

        for seg in &drop_segs {
            if entry
                .active_file
                .as_ref()
                .is_some_and(|(active_seg, _)| *active_seg == *seg)
            {
                entry.active_file = None;
            }
            let seg_path = entry.dir.join(wal_segment_file_name(*seg));
            if seg_path.exists() {
                fs::remove_file(&seg_path)?;
            }
        }
        sync_dir_if(&entry.dir, self.inner.fsync)?;

        entry
            .batches
            .retain(|b| !drop_segs.contains(&b.segment_seq));
        entry.compacted_up_to_seq_no = new_compacted_up_to;
        entry.has_meta = true;
        Ok(true)
    }

    fn compact_shared_sealed_segments(&self) -> Result<bool, ActorPersistenceError> {
        let shared_mutex = self.inner.shared.as_ref().expect("shared state present");
        let mut shared = shared_mutex.lock().expect("shared lock poisoned");
        if let Some(err) = &shared.poisoned {
            return Err(ActorPersistenceError::Io(format!(
                "shared WAL poisoned: {err}"
            )));
        }
        let streams_map = self.inner.streams.lock().expect("streams lock poisoned");

        // Only collect a strict contiguous prefix of sealed segments `< active_segment`.
        let mut drop_segs: Vec<u64> = Vec::new();
        let mut candidate_floors: HashMap<PersistenceId, u64> = shared.stream_gc_floors.clone();
        let mut next_expected_seg = shared.min_retained_segment;

        for (&seg_seq, stream_ends) in &shared.seg_stream_ends {
            if seg_seq >= shared.active_segment {
                break;
            }
            if seg_seq != next_expected_seg {
                break;
            }
            let mut all_covered = true;
            for (sid, &end_seq) in stream_ends {
                let Some(s_arc) = streams_map.get(sid) else {
                    all_covered = false;
                    break;
                };
                let entry = s_arc.lock().expect("stream lock poisoned");
                if !entry.has_snapshot {
                    all_covered = false;
                    break;
                }
                let Some(snap_seq) = Self::checkpoint_next_seq_no(&entry)? else {
                    all_covered = false;
                    break;
                };
                if snap_seq < end_seq {
                    all_covered = false;
                    break;
                }
            }
            if !all_covered {
                break;
            }
            for (sid, &end_seq) in stream_ends {
                let slot = candidate_floors.entry(sid.clone()).or_insert(0);
                *slot = (*slot).max(end_seq);
            }
            drop_segs.push(seg_seq);
            next_expected_seg = match seg_seq.checked_add(1) {
                Some(n) => n,
                None => break,
            };
        }

        if drop_segs.is_empty() {
            return Ok(false);
        }

        // Atomically persist updated gc_floor.bin BEFORE unlinking obsolete sealed segments.
        let new_min_seg = next_expected_seg;
        let floor_disk = SharedGcFloor {
            min_retained_segment: new_min_seg,
            stream_floors: candidate_floors
                .iter()
                .map(|(id, &seq)| ((id.entity_type().to_owned(), id.entity_id().to_owned()), seq))
                .collect(),
        };
        write_gc_floor_atomic(&shared.dir, &floor_disk, self.inner.fsync)?;

        let drop_set: HashSet<u64> = drop_segs.iter().copied().collect();
        for seg in &drop_segs {
            let seg_path = shared.dir.join(wal_segment_file_name(*seg));
            match fs::remove_file(&seg_path) {
                Ok(()) => {}
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
        sync_dir_if(&shared.dir, self.inner.fsync)?;

        shared.min_retained_segment = new_min_seg;
        shared.stream_gc_floors = candidate_floors;
        for seg in &drop_segs {
            shared.seg_stream_ends.remove(seg);
        }
        for (sid, s_arc) in streams_map.iter() {
            let mut entry = s_arc.lock().expect("stream lock poisoned");
            entry.batches.retain(|b| !drop_set.contains(&b.segment_seq));
            if let Some(&floor_seq) = shared.stream_gc_floors.get(sid) {
                entry.compacted_up_to_seq_no = entry.compacted_up_to_seq_no.max(floor_seq);
            }
        }
        Ok(true)
    }

    fn run_shared_writer_loop(&self) {
        let committer = &self.inner.shared_group_commit;
        let mut fsync_deadline: Option<Instant> = None;
        loop {
            let batch = {
                let mut st = committer
                    .state
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                while st.pending.is_empty() && !st.closed {
                    fsync_deadline = None;
                    st = committer
                        .cvar
                        .wait(st)
                        .unwrap_or_else(|e| e.into_inner());
                }
                if st.pending.is_empty() && st.closed {
                    break;
                }
                if self.inner.fsync {
                    // Drain any ready commit-only (`needs_fsync == false`) tickets whose
                    // stream has no earlier `needs_fsync == true` ticket in FIFO order, so
                    // already-accepted commits flush to the OS WAL buffer immediately without
                    // waiting behind an Accept fsync coalesce or blocking sync_data().
                    let has_fast_commit = st.pending.iter().any(|t| !t.needs_fsync);
                    if has_fast_commit {
                        let mut blocked_ids: HashSet<PersistenceId> = HashSet::new();
                        let mut fast_commits: Vec<SharedPendingTicket> = Vec::new();
                        let mut remaining: Vec<SharedPendingTicket> =
                            Vec::with_capacity(st.pending.len());
                        for ticket in st.pending.drain(..) {
                            if !ticket.needs_fsync && !blocked_ids.contains(&ticket.id) {
                                fast_commits.push(ticket);
                            } else {
                                if ticket.needs_fsync {
                                    blocked_ids.insert(ticket.id.clone());
                                }
                                remaining.push(ticket);
                            }
                        }
                        st.pending = remaining;
                        if !fast_commits.is_empty() {
                            fast_commits
                        } else {
                            // All pending non-fsync tickets are behind an fsync ticket on the
                            // same stream; fall through to flush the batch with fsync.
                            fsync_deadline = None;
                            std::mem::take(&mut st.pending)
                        }
                    } else {
                        // Only fsync-requiring tickets remain; coalesce up to 2ms or 512 tickets
                        // so an entire pipelined accept wave shares one sync_data() syscall.
                        let deadline =
                            *fsync_deadline.get_or_insert_with(|| Instant::now() + SHARED_WAL_FSYNC_COALESCE_WINDOW);
                        while !st.closed
                            && st.pending.len() < SHARED_WAL_FSYNC_COALESCE_TARGET
                            && !st.pending.iter().any(|t| !t.needs_fsync)
                        {
                            let Some(rem) = deadline.checked_duration_since(Instant::now()) else {
                                break;
                            };
                            if rem.is_zero() {
                                break;
                            }
                            let (next_st, timeout_res) = committer
                                .cvar
                                .wait_timeout(st, rem)
                                .unwrap_or_else(|e| e.into_inner());
                            st = next_st;
                            if timeout_res.timed_out() {
                                break;
                            }
                        }
                        // If a fast commit arrived before the fsync deadline expired, loop back
                        // to flush it immediately without resetting fsync_deadline.
                        if st.pending.iter().any(|t| !t.needs_fsync)
                            && Instant::now() < deadline
                            && st.pending.len() < SHARED_WAL_FSYNC_COALESCE_TARGET
                        {
                            continue;
                        }
                        fsync_deadline = None;
                        std::mem::take(&mut st.pending)
                    }
                } else {
                    std::mem::take(&mut st.pending)
                }
            };
            if !batch.is_empty() {
                self.flush_shared_batch(batch);
            }
        }
    }

    async fn append_shared_async(
        &self,
        id: PersistenceId,
        next_seq_no: SeqNo,
        events: Vec<EncodedEvent>,
    ) -> Result<(), AppendError<ActorPersistenceError>> {
        if events.is_empty() {
            let shared_mutex = self.inner.shared.as_ref().expect("shared state present");
            let shared = shared_mutex.lock().expect("shared lock poisoned");
            if let Some(err) = &shared.poisoned {
                return Err(AppendError::Store(ActorPersistenceError::Io(format!(
                    "shared WAL poisoned: {err}"
                ))));
            }
            let map = self.inner.streams.lock().expect("streams lock poisoned");
            return match map.get(&id) {
                Some(existing) => {
                    let entry = existing.lock().expect("stream lock poisoned");
                    if entry.next_seq_no == next_seq_no {
                        Ok(())
                    } else {
                        self.inner
                            .stats
                            .wal_conflicts
                            .fetch_add(1, Ordering::Relaxed);
                        Err(AppendError::Conflict)
                    }
                }
                None if next_seq_no == SeqNo::ZERO => Ok(()),
                None => {
                    self.inner
                        .stats
                        .wal_conflicts
                        .fetch_add(1, Ordering::Relaxed);
                    Err(AppendError::Conflict)
                }
            };
        }

        let needs_fsync = self.inner.fsync && !events.iter().all(is_already_accepted_commit_cbor);
        let (tx, rx) = tokio::sync::oneshot::channel();
        let ticket = SharedPendingTicket {
            id,
            next_seq_no,
            events,
            needs_fsync,
            reply: tx,
        };
        let notify = {
            let mut st = self
                .inner
                .shared_group_commit
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if st.closed {
                return Err(AppendError::Store(ActorPersistenceError::Io(
                    "shared WAL writer closed".into(),
                )));
            }
            let prev_len = st.pending.len();
            st.pending.push(ticket);
            prev_len == 0
                || (self.inner.fsync && !needs_fsync)
                || (self.inner.fsync && prev_len + 1 == SHARED_WAL_FSYNC_COALESCE_TARGET)
        };
        if notify {
            self.inner.shared_group_commit.cvar.notify_one();
        }
        rx.await.unwrap_or_else(|_| {
            Err(AppendError::Store(ActorPersistenceError::Io(
                "shared group-commit channel closed".into(),
            )))
        })
    }

    fn flush_shared_batch(&self, batch: Vec<SharedPendingTicket>) {
        let shared_mutex = self.inner.shared.as_ref().expect("shared state present");
        let mut shared = shared_mutex.lock().expect("shared lock poisoned");
        if let Some(err) = shared.poisoned.clone() {
            for ticket in batch {
                let _ = ticket.reply.send(Err(AppendError::Store(
                    ActorPersistenceError::Io(format!("shared WAL poisoned: {err}")),
                )));
            }
            return;
        }

        // Track tentative per-stream next_seq_no and slot allocations inside the single leader.
        struct AcceptedTicket {
            ticket: SharedPendingTicket,
            slot_id: u32,
            new_head: SeqNo,
            count_u32: u32,
        }
        let mut accepted: Vec<AcceptedTicket> = Vec::with_capacity(batch.len());
        let mut tentative_heads: HashMap<PersistenceId, SeqNo> = HashMap::new();
        let mut tentative_slots: HashMap<PersistenceId, u32> = HashMap::new();
        let mut tentative_next_slot = shared.next_slot_id;
        let mut streams_map = self.inner.streams.lock().expect("streams lock poisoned");

        // Decide whether to rotate segment BEFORE collecting RegisterStream records
        // so every stream written into the new segment has an inline RegisterStream!
        let (target_seg, pre_write_offset, rotated) = if shared.active_wal_len > 0
            && shared.active_wal_len >= self.inner.segment_max_bytes
        {
            match shared.active_segment.checked_add(1) {
                Some(next_seg) => (next_seg, 0u64, true),
                None => {
                    for ticket in batch {
                        let _ = ticket.reply.send(Err(AppendError::Store(
                            ActorPersistenceError::Overflow("shared WAL segment overflow".into()),
                        )));
                    }
                    return;
                }
            }
        } else {
            (shared.active_segment, shared.active_wal_len, false)
        };

        let mut regs_to_emit: Vec<(u32, PersistenceId)> = Vec::new();
        let mut newly_registered: HashSet<u32> = HashSet::new();

        for ticket in batch {
            let current_head = if let Some(&h) = tentative_heads.get(&ticket.id) {
                h
            } else if let Some(s_arc) = streams_map.get(&ticket.id) {
                s_arc.lock().expect("stream lock poisoned").next_seq_no
            } else {
                SeqNo::ZERO
            };
            if current_head != ticket.next_seq_no {
                self.inner
                    .stats
                    .wal_conflicts
                    .fetch_add(1, Ordering::Relaxed);
                let _ = ticket.reply.send(Err(AppendError::Conflict));
                continue;
            }
            let count = ticket.events.len();
            let Ok(count_u32) = u32::try_from(count) else {
                let _ = ticket.reply.send(Err(AppendError::Store(
                    ActorPersistenceError::Overflow(format!(
                        "batch event count {count} exceeds u32::MAX"
                    )),
                )));
                continue;
            };
            let Some(new_head) = ticket.next_seq_no.advanced_by(count) else {
                let _ = ticket.reply.send(Err(AppendError::Store(
                    ActorPersistenceError::Overflow(format!(
                        "sequence {} cannot advance by {count}",
                        ticket.next_seq_no
                    )),
                )));
                continue;
            };
            let slot_id = if let Some(&sid) = shared.id_to_slot.get(&ticket.id) {
                sid
            } else if let Some(&sid) = tentative_slots.get(&ticket.id) {
                sid
            } else {
                let Some(next) = tentative_next_slot.checked_add(1) else {
                    let _ = ticket.reply.send(Err(AppendError::Store(
                        ActorPersistenceError::Overflow("shared WAL slot_id overflow".into()),
                    )));
                    continue;
                };
                let sid = tentative_next_slot;
                tentative_next_slot = next;
                tentative_slots.insert(ticket.id.clone(), sid);
                sid
            };
            let already_registered =
                (!rotated && shared.registered_in_active_seg.contains(&slot_id))
                    || !newly_registered.insert(slot_id);
            if !already_registered {
                regs_to_emit.push((slot_id, ticket.id.clone()));
            }
            tentative_heads.insert(ticket.id.clone(), new_head);
            accepted.push(AcceptedTicket {
                ticket,
                slot_id,
                new_head,
                count_u32,
            });
        }

        if accepted.is_empty() {
            return;
        }

        let append_refs: Vec<(u32, u64, &[EncodedEvent])> = accepted
            .iter()
            .map(|a| (a.slot_id, a.ticket.next_seq_no.as_u64(), a.ticket.events.as_slice()))
            .collect();
        let frame = match encode_shared_batch_frame(&regs_to_emit, &append_refs) {
            Ok(f) => f,
            Err(err) => {
                let msg = err.to_string();
                for a in accepted {
                    let _ = a
                        .ticket
                        .reply
                        .send(Err(AppendError::Store(ActorPersistenceError::Encoding(
                            msg.clone(),
                        ))));
                }
                return;
            }
        };

        let Some(new_wal_len) = pre_write_offset.checked_add(frame.len() as u64) else {
            for a in accepted {
                let _ = a.ticket.reply.send(Err(AppendError::Store(
                    ActorPersistenceError::Overflow("shared WAL segment length overflow".into()),
                )));
            }
            return;
        };

        let mut created_new_seg = false;
        let need_open = shared
            .active_file
            .as_ref()
            .is_none_or(|(seg, _)| *seg != target_seg);
        let mut active_file_opt = if need_open {
            let seg_path = shared.dir.join(wal_segment_file_name(target_seg));
            created_new_seg = !seg_path.exists();
            match OpenOptions::new()
                .create(true)
                .read(true)
                .write(true)
                .open(&seg_path)
            {
                Ok(mut f) => {
                    if let Err(err) = f.seek(SeekFrom::Start(pre_write_offset)) {
                        for a in accepted {
                            let _ = a.ticket.reply.send(Err(AppendError::Store(
                                ActorPersistenceError::Io(err.to_string()),
                            )));
                        }
                        return;
                    }
                    Some(f)
                }
                Err(err) => {
                    for a in accepted {
                        let _ = a.ticket.reply.send(Err(AppendError::Store(
                            ActorPersistenceError::Io(err.to_string()),
                        )));
                    }
                    return;
                }
            }
        } else {
            None
        };

        let batch_needs_fsync =
            created_new_seg || accepted.iter().any(|a| a.ticket.needs_fsync);
        let write_sync_res = (|| -> Result<(), ActorPersistenceError> {
            let file = if let Some(ref mut f) = active_file_opt {
                f
            } else {
                &mut shared.active_file.as_mut().expect("active file").1
            };
            file.write_all(&frame)?;
            self.inner
                .stats
                .shared_batches_written
                .fetch_add(1, Ordering::Relaxed);
            if self.inner.fsync && batch_needs_fsync {
                file.sync_data()?;
                self.inner
                    .stats
                    .shared_fsyncs
                    .fetch_add(1, Ordering::Relaxed);
            }
            Ok(())
        })();

        let final_res = match write_sync_res {
            Ok(()) if created_new_seg => sync_dir_if(&shared.dir, self.inner.fsync),
            other => other,
        };

        if let Err(err) = final_res {
            // Roll back partial write back to pre_write_offset + sync_data(); poison fail-closed if rollback fails.
            let rollback_res = (|| -> Result<(), std::io::Error> {
                let file = if let Some(ref mut f) = active_file_opt {
                    f
                } else {
                    &mut shared.active_file.as_mut().expect("active file").1
                };
                file.set_len(pre_write_offset)?;
                file.seek(SeekFrom::Start(pre_write_offset))?;
                if self.inner.fsync {
                    file.sync_data()?;
                }
                Ok(())
            })();
            if let Err(rb_err) = rollback_res {
                shared.poisoned = Some(format!(
                    "write failed ({err}) and truncate rollback failed ({rb_err})"
                ));
                shared.active_file = None;
            } else if active_file_opt.is_some() && !rotated {
                // Keep reopened handle on same segment if rollback succeeded.
                shared.active_file = active_file_opt.map(|f| (target_seg, f));
            }
            let msg = err.to_string();
            for a in accepted {
                let _ = a
                    .ticket
                    .reply
                    .send(Err(AppendError::Store(ActorPersistenceError::Io(
                        msg.clone(),
                    ))));
            }
            return;
        }

        // Durable! Now atomically advance in-memory state.
        if let Some(f) = active_file_opt {
            shared.active_file = Some((target_seg, f));
        }
        if rotated {
            shared.registered_in_active_seg.clear();
        }
        shared.active_segment = target_seg;
        shared.active_wal_len = new_wal_len;
        shared.next_slot_id = tentative_next_slot;
        for (slot_id, id) in regs_to_emit {
            shared.id_to_slot.entry(id.clone()).or_insert(slot_id);
            shared.slot_to_id.entry(slot_id).or_insert(id);
            shared.registered_in_active_seg.insert(slot_id);
        }

        let seg_ends = shared.seg_stream_ends.entry(target_seg).or_default();
        for a in accepted {
            let s_arc = if let Some(existing) = streams_map.get(&a.ticket.id) {
                existing.clone()
            } else {
                let dir = match allocate_stream_dir(&self.inner.root, &a.ticket.id, self.inner.fsync)
                {
                    Ok(d) => d,
                    Err(e) => {
                        let _ = a.ticket.reply.send(Err(AppendError::Store(e)));
                        continue;
                    }
                };
                let arc = Arc::new(Mutex::new(StreamEntry {
                    dir,
                    next_seq_no: SeqNo::ZERO,
                    active_segment: 0,
                    active_wal_len: 0,
                    active_file: None,
                    compacted_up_to_seq_no: 0,
                    has_meta: false,
                    has_events: false,
                    has_snapshot: false,
                    uses_sst_kvs: self.inner.checkpoint_engine.is_tiered_sst_kvs(),
                    sst_kvs: None,
                    sst_last_committed: None,
                    batches: Vec::new(),
                }));
                streams_map.insert(a.ticket.id.clone(), arc.clone());
                arc
            };
            let mut entry = s_arc.lock().expect("stream lock poisoned");
            entry.batches.push(WalBatchIndex {
                segment_seq: target_seg,
                start_seq: a.ticket.next_seq_no.as_u64(),
                count: a.count_u32,
                file_offset: pre_write_offset,
            });
            entry.active_segment = target_seg;
            entry.next_seq_no = a.new_head;
            entry.has_events = true;
            let end_entry = seg_ends.entry(a.ticket.id.clone()).or_insert(0);
            *end_entry = (*end_entry).max(a.new_head.as_u64());
            self.inner
                .stats
                .wal_appends
                .fetch_add(1, Ordering::Relaxed);
            self.inner
                .stats
                .wal_events_appended
                .fetch_add(u64::from(a.count_u32), Ordering::Relaxed);
            let _ = a.ticket.reply.send(Ok(()));
        }
    }

    fn get_or_create_stream(
        &self,
        id: &PersistenceId,
        fsync: bool,
    ) -> Result<Arc<Mutex<StreamEntry>>, ActorPersistenceError> {
        let mut map = self.inner.streams.lock().expect("streams lock poisoned");
        if let Some(existing) = map.get(id) {
            return Ok(existing.clone());
        }
        let dir = allocate_stream_dir(&self.inner.root, id, fsync)?;
        let arc = Arc::new(Mutex::new(StreamEntry {
            dir,
            next_seq_no: SeqNo::ZERO,
            active_segment: 0,
            active_wal_len: 0,
            active_file: None,
            compacted_up_to_seq_no: 0,
            has_meta: false,
            has_events: false,
            has_snapshot: false,
            uses_sst_kvs: self.inner.checkpoint_engine.is_tiered_sst_kvs(),
            sst_kvs: None,
            sst_last_committed: None,
            batches: Vec::new(),
        }));
        map.insert(id.clone(), arc.clone());
        Ok(arc)
    }
}

impl EventStore for ActorWalStore {
    type Error = ActorPersistenceError;

    async fn append(
        &self,
        id: &PersistenceId,
        next_seq_no: SeqNo,
        events: Vec<EncodedEvent>,
    ) -> Result<(), AppendError<Self::Error>> {
        if self.inner.layout == ActorWalLayout::SharedLog {
            return self
                .append_shared_async(id.clone(), next_seq_no, events)
                .await;
        }
        let store = self.clone();
        let id = id.clone();
        task::spawn_blocking(move || {
            let stream_arc = if events.is_empty() {
                let map = store.inner.streams.lock().expect("streams lock poisoned");
                match map.get(&id) {
                    Some(existing) => existing.clone(),
                    None => {
                        if next_seq_no != SeqNo::ZERO {
                            store
                                .inner
                                .stats
                                .wal_conflicts
                                .fetch_add(1, Ordering::Relaxed);
                            return Err(AppendError::Conflict);
                        }
                        return Ok(());
                    }
                }
            } else {
                store
                    .get_or_create_stream(&id, store.inner.fsync)
                    .map_err(AppendError::Store)?
            };

            let mut entry = stream_arc.lock().expect("stream lock poisoned");
            if entry.next_seq_no != next_seq_no {
                store
                    .inner
                    .stats
                    .wal_conflicts
                    .fetch_add(1, Ordering::Relaxed);
                return Err(AppendError::Conflict);
            }
            if events.is_empty() {
                return Ok(());
            }

            let count = events.len();
            let count_u32 = u32::try_from(count).map_err(|_| {
                AppendError::Store(ActorPersistenceError::Overflow(format!(
                    "batch event count {count} exceeds u32::MAX"
                )))
            })?;
            let new_head = next_seq_no.advanced_by(count).ok_or_else(|| {
                AppendError::Store(ActorPersistenceError::Overflow(format!(
                    "sequence {next_seq_no} cannot advance by {count}"
                )))
            })?;

            let frame = encode_wal_batch_frame(next_seq_no.as_u64(), &events)
                .map_err(AppendError::Store)?;

            let (target_segment, file_offset) = if entry.active_wal_len > 0
                && entry.active_wal_len >= store.inner.segment_max_bytes
            {
                let next_seg = entry.active_segment.checked_add(1).ok_or_else(|| {
                    AppendError::Store(ActorPersistenceError::Overflow(
                        "WAL segment sequence overflow".into(),
                    ))
                })?;
                (next_seg, 0u64)
            } else {
                (entry.active_segment, entry.active_wal_len)
            };

            let need_open = entry
                .active_file
                .as_ref()
                .is_none_or(|(seg, _)| *seg != target_segment);
            let mut created_wal = false;
            if need_open {
                let wal_path = entry.dir.join(wal_segment_file_name(target_segment));
                created_wal = !wal_path.exists();
                let file = OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&wal_path)
                    .map_err(|e| AppendError::Store(e.into()))?;
                entry.active_file = Some((target_segment, file));
            }
            let write_res = {
                let (_, file) = entry.active_file.as_mut().expect("active_file cached");
                file.write_all(&frame)
            };
            if let Err(err) = write_res {
                // Drop cached handle so the next attempt re-opens cleanly after error recovery.
                entry.active_file = None;
                return Err(AppendError::Store(err.into()));
            }

            let new_wal_len = file_offset.checked_add(frame.len() as u64).ok_or_else(|| {
                AppendError::Store(ActorPersistenceError::Overflow(
                    "WAL segment length overflow".into(),
                ))
            })?;

            let meta = WalStreamMeta {
                acked_next_seq_no: new_head.as_u64(),
                active_segment: target_segment,
                compacted_up_to_seq_no: entry.compacted_up_to_seq_no,
            };

            if store.inner.fsync {
                let wal_clone = entry
                    .active_file
                    .as_ref()
                    .expect("active_file cached")
                    .1
                    .try_clone()
                    .map_err(|e| {
                        entry.active_file = None;
                        AppendError::Store(e.into())
                    })?;
                let meta_frame = encode_meta_frame(&meta).map_err(AppendError::Store)?;
                let commit_res = store.inner.group_commit.submit_and_wait(
                    entry.dir.clone(),
                    wal_clone,
                    created_wal,
                    meta_frame,
                );
                if let Err(err) = commit_res {
                    entry.active_file = None;
                    return Err(AppendError::Store(err));
                }
            } else {
                write_meta_atomic(&entry.dir, &meta, false).map_err(AppendError::Store)?;
            }

            entry.batches.push(WalBatchIndex {
                segment_seq: target_segment,
                start_seq: next_seq_no.as_u64(),
                count: count_u32,
                file_offset,
            });
            entry.active_segment = target_segment;
            entry.active_wal_len = new_wal_len;
            entry.next_seq_no = new_head;
            entry.has_meta = true;
            entry.has_events = true;
            store
                .inner
                .stats
                .wal_appends
                .fetch_add(1, Ordering::Relaxed);
            store
                .inner
                .stats
                .wal_events_appended
                .fetch_add(count as u64, Ordering::Relaxed);
            Ok(())
        })
        .await
        .map_err(|e| AppendError::Store(ActorPersistenceError::Io(format!("wal join: {e}"))))?
    }

    async fn read(
        &self,
        id: &PersistenceId,
        from_seq_no: SeqNo,
        limit: NonZeroUsize,
    ) -> Result<Vec<StoredEvent>, Self::Error> {
        let store = self.clone();
        let id = id.clone();
        task::spawn_blocking(move || {
            let Some(stream_arc) = store
                .inner
                .streams
                .lock()
                .expect("streams lock poisoned")
                .get(&id)
                .cloned()
            else {
                return Ok(Vec::new());
            };
            let entry = stream_arc.lock().expect("stream lock poisoned");
            if from_seq_no >= entry.next_seq_no || entry.batches.is_empty() {
                return Ok(Vec::new());
            }

            let target = from_seq_no.as_u64();
            let remaining = entry.next_seq_no.as_u64().saturating_sub(target);
            let want = (remaining.min(limit.get() as u64) as usize).min(4096);
            let mut out = Vec::with_capacity(want);

            let first_batch_idx = entry
                .batches
                .partition_point(|b| b.start_seq.saturating_add(u64::from(b.count)) <= target);
            if first_batch_idx >= entry.batches.len() {
                return Ok(Vec::new());
            }

            let shared_slot_id = if store.inner.layout == ActorWalLayout::SharedLog {
                let shared = store
                    .inner
                    .shared
                    .as_ref()
                    .expect("shared state present")
                    .lock()
                    .expect("shared lock poisoned");
                shared.id_to_slot.get(&id).copied()
            } else {
                None
            };
            let shared_dir = store.inner.root.join(SHARED_WAL_DIR_NAME);
            let mut open_seg: Option<(u64, File)> = None;
            for batch_meta in &entry.batches[first_batch_idx..] {
                if out.len() >= limit.get() {
                    break;
                }
                let (start_seq, events) = if store.inner.layout == ActorWalLayout::SharedLog {
                    let Some(slot_id) = shared_slot_id else {
                        return Err(ActorPersistenceError::CorruptIdentity(format!(
                            "missing shared slot mapping for {id}"
                        )));
                    };
                    let need_open = open_seg
                        .as_ref()
                        .is_none_or(|(seg, _)| *seg != batch_meta.segment_seq);
                    if need_open {
                        let wal_path = shared_dir.join(wal_segment_file_name(batch_meta.segment_seq));
                        let file = File::open(&wal_path)?;
                        open_seg = Some((batch_meta.segment_seq, file));
                    }
                    let (_, file) = open_seg.as_mut().expect("segment file opened");
                    file.seek(SeekFrom::Start(batch_meta.file_offset))?;
                    let (_, appends) = read_shared_batch_frame(file)?;
                    let Some((_, s_seq, evs)) = appends
                        .into_iter()
                        .find(|(sid, s_seq, _)| *sid == slot_id && *s_seq == batch_meta.start_seq)
                    else {
                        return Err(ActorPersistenceError::CorruptWal(format!(
                            "shared WAL batch missing record for {id} (slot {slot_id}) at seq {} in seg {}",
                            batch_meta.start_seq, batch_meta.segment_seq
                        )));
                    };
                    (s_seq, evs)
                } else {
                    let need_open = open_seg
                        .as_ref()
                        .is_none_or(|(seg, _)| *seg != batch_meta.segment_seq);
                    if need_open {
                        let wal_path = entry
                            .dir
                            .join(wal_segment_file_name(batch_meta.segment_seq));
                        let mut file = File::open(&wal_path)?;
                        file.seek(SeekFrom::Start(batch_meta.file_offset))?;
                        open_seg = Some((batch_meta.segment_seq, file));
                    }
                    let (_, file) = open_seg.as_mut().expect("segment file opened");
                    read_wal_batch_frame(file)?
                };
                if start_seq != batch_meta.start_seq || events.len() != batch_meta.count as usize {
                    return Err(ActorPersistenceError::CorruptWal(format!(
                        "batch index mismatch for {id} in segment {} at seq {start_seq}",
                        batch_meta.segment_seq
                    )));
                }
                for (offset, ev) in events.into_iter().enumerate() {
                    let seq_val = start_seq + offset as u64;
                    if seq_val < target {
                        continue;
                    }
                    out.push(StoredEvent {
                        seq_no: SeqNo::new(seq_val),
                        event: ev,
                    });
                    if out.len() >= limit.get() {
                        break;
                    }
                }
            }
            Ok(out)
        })
        .await
        .map_err(|e| ActorPersistenceError::Io(format!("wal read join: {e}")))?
    }
}

fn map_sst_err(err: SstKvsError) -> ActorPersistenceError {
    match err {
        SstKvsError::Io(m) => ActorPersistenceError::Io(m),
        SstKvsError::Overflow(m) => ActorPersistenceError::Overflow(m),
        SstKvsError::Encoding(m) => ActorPersistenceError::Encoding(m),
        other => ActorPersistenceError::CorruptSnapshot(other.to_string()),
    }
}

#[derive(Serialize, Deserialize)]
struct SstKvsSnapshotMeta {
    mode: u8,
    raw_payload: Vec<u8>,
    epoch: u64,
    origin_seq: u64,
    next_slot_seq: u64,
    committed_seq: u64,
    promised_fence: Ballot,
    persisted_event_count: u64,
    reconfig_bytes: Vec<u8>,
    logical_clock_ms: u64,
    max_stamp: ReplicaStamp,
    fence_ballot: Ballot,
    replica_committed_seq: u64,
    linearizable_keys: Vec<LinearizableKeySnapshot>,
    dedup: DedupTable,
}

fn ensure_sst_kvs_open(
    entry: &mut StreamEntry,
    checkpoint_engine: &ActorCheckpointEngine,
    fsync: bool,
) -> Result<Arc<TieredSstKvs>, ActorPersistenceError> {
    if let Some(ref kvs) = entry.sst_kvs {
        return Ok(kvs.clone());
    }
    let dir = entry.dir.join(SST_KVS_DIR_NAME);
    let kvs = TieredSstKvs::open(checkpoint_engine.sst_config_for(dir, fsync))
        .map_err(map_sst_err)?;
    let arc = Arc::new(kvs);
    entry.sst_kvs = Some(arc.clone());
    Ok(arc)
}

fn populate_last_committed_from_sst(
    kvs: &TieredSstKvs,
) -> Result<HashMap<Vec<u8>, (u64, Option<BlobPtr>)>, ActorPersistenceError> {
    let live = kvs.load_all_live().map_err(map_sst_err)?;
    let mut map = HashMap::with_capacity(live.len());
    for (k, e) in live {
        match e.value {
            SstEntryValue::Separated(ptr) => {
                let (_stamp, _ver, _exp, hash): (ReplicaStamp, u64, Option<u64>, u64) =
                    bincode::deserialize(&e.meta)
                        .map_err(|err| ActorPersistenceError::CorruptSnapshot(err.to_string()))?;
                map.insert(k, (hash, Some(ptr)));
            }
            SstEntryValue::Inline(_) => {
                let (_stamp, hash): (ReplicaStamp, u64) = bincode::deserialize(&e.meta)
                    .map_err(|err| ActorPersistenceError::CorruptSnapshot(err.to_string()))?;
                map.insert(k, (hash, None));
            }
            SstEntryValue::Tombstone => {}
        }
    }
    Ok(map)
}

fn save_sst_kvs_snapshot(
    entry: &mut StreamEntry,
    checkpoint_engine: &ActorCheckpointEngine,
    fsync: bool,
    next_seq_no: SeqNo,
    snapshot: &EncodedSnapshot,
) -> Result<(), ActorPersistenceError> {
    let kvs = ensure_sst_kvs_open(entry, checkpoint_engine, fsync)?;
    if entry.sst_last_committed.is_none() {
        entry.sst_last_committed = Some(populate_last_committed_from_sst(&kvs)?);
    }
    let threshold = kvs.manifest().kv_sep_threshold_bytes as usize;
    let last_committed = entry.sst_last_committed.as_mut().unwrap();

    // Parse ShardDurableSnapshot and optional reconfig envelope; fall back to CKPT_MODE_RAW
    // for arbitrary opaque payloads (even when manifest == ShardDurableSnapshot::MANIFEST).
    let parsed_durable = if snapshot.manifest == ShardDurableSnapshot::MANIFEST {
        bincode::deserialize::<ShardDurableSnapshot>(&snapshot.payload).ok()
    } else {
        None
    };

    let (meta_struct, replica_opt): (SstKvsSnapshotMeta, Option<ShardReplicaSnapshot>) =
        match parsed_durable {
            Some(durable) => {
                let rbytes = durable.replica_snapshot_bincode.as_slice();
                if rbytes.len() > RECONFIG_ENVELOPE_MAGIC.len()
                    && &rbytes[..RECONFIG_ENVELOPE_MAGIC.len()] == RECONFIG_ENVELOPE_MAGIC
                {
                    let tag = rbytes[RECONFIG_ENVELOPE_MAGIC.len()];
                    let rest = &rbytes[RECONFIG_ENVELOPE_MAGIC.len() + 1..];
                    match tag {
                        RECONFIG_TAG_ONLY => (
                            SstKvsSnapshotMeta {
                                mode: CKPT_MODE_SHARD_RECONFIG_ONLY,
                                raw_payload: Vec::new(),
                                epoch: durable.epoch,
                                origin_seq: durable.origin_seq,
                                next_slot_seq: durable.next_slot_seq,
                                committed_seq: durable.committed_seq,
                                promised_fence: durable.promised_fence,
                                persisted_event_count: durable.persisted_event_count,
                                reconfig_bytes: rest.to_vec(),
                                logical_clock_ms: 0,
                                max_stamp: ReplicaStamp::default(),
                                fence_ballot: Ballot::default(),
                                replica_committed_seq: 0,
                                linearizable_keys: Vec::new(),
                                dedup: DedupTable::default(),
                            },
                            None,
                        ),
                        RECONFIG_TAG_WITH_SNAPSHOT => {
                            let decoded_pair =
                                bincode::deserialize::<(Vec<u8>, Vec<u8>)>(rest).ok();
                            if let Some((rc_bytes, snap_bytes)) = decoded_pair {
                                if let Ok(rep) =
                                    bincode::deserialize::<ShardReplicaSnapshot>(&snap_bytes)
                                {
                                    if rep.entries.windows(2).all(|w| w[0].0 < w[1].0) {
                                        let m = SstKvsSnapshotMeta {
                                            mode: CKPT_MODE_SHARD_RECONFIG_WITH_SNAP,
                                            raw_payload: Vec::new(),
                                            epoch: durable.epoch,
                                            origin_seq: durable.origin_seq,
                                            next_slot_seq: durable.next_slot_seq,
                                            committed_seq: durable.committed_seq,
                                            promised_fence: durable.promised_fence,
                                            persisted_event_count: durable.persisted_event_count,
                                            reconfig_bytes: rc_bytes,
                                            logical_clock_ms: rep.logical_clock_ms,
                                            max_stamp: rep.max_stamp,
                                            fence_ballot: rep.fence_ballot,
                                            replica_committed_seq: rep.committed_seq,
                                            linearizable_keys: rep.linearizable_keys.clone(),
                                            dedup: rep.dedup.clone(),
                                        };
                                        (m, Some(rep))
                                    } else {
                                        raw_meta(&snapshot.payload)
                                    }
                                } else {
                                    raw_meta(&snapshot.payload)
                                }
                            } else {
                                raw_meta(&snapshot.payload)
                            }
                        }
                        _ => raw_meta(&snapshot.payload),
                    }
                } else if let Ok(rep) = bincode::deserialize::<ShardReplicaSnapshot>(rbytes) {
                    if rep.entries.windows(2).all(|w| w[0].0 < w[1].0) {
                        let m = SstKvsSnapshotMeta {
                            mode: CKPT_MODE_SHARD_RAW_REPLICA,
                            raw_payload: Vec::new(),
                            epoch: durable.epoch,
                            origin_seq: durable.origin_seq,
                            next_slot_seq: durable.next_slot_seq,
                            committed_seq: durable.committed_seq,
                            promised_fence: durable.promised_fence,
                            persisted_event_count: durable.persisted_event_count,
                            reconfig_bytes: Vec::new(),
                            logical_clock_ms: rep.logical_clock_ms,
                            max_stamp: rep.max_stamp,
                            fence_ballot: rep.fence_ballot,
                            replica_committed_seq: rep.committed_seq,
                            linearizable_keys: rep.linearizable_keys.clone(),
                            dedup: rep.dedup.clone(),
                        };
                        (m, Some(rep))
                    } else {
                        raw_meta(&snapshot.payload)
                    }
                } else {
                    raw_meta(&snapshot.payload)
                }
            }
            None => raw_meta(&snapshot.payload),
        };

    let mut ops = Vec::new();
    let mut new_hashes: HashMap<Vec<u8>, u64> = HashMap::new();
    let mut current_keys: HashSet<Vec<u8>> = HashSet::new();

    if let Some(rep) = replica_opt {
        current_keys.reserve(rep.entries.len());
        for (key, stamp, entry_opt) in rep.entries {
            let encoded_pair = bincode::serialize(&(stamp, &entry_opt))
                .map_err(|e| ActorPersistenceError::Encoding(e.to_string()))?;
            let entry_hash = xxh3_64(&encoded_pair);
            current_keys.insert(key.clone());
            if last_committed
                .get(&key)
                .is_some_and(|(prev_h, _)| *prev_h == entry_hash)
            {
                // Unchanged key: omit from L0 delta (0 blob bytes written!).
                continue;
            }
            new_hashes.insert(key.clone(), entry_hash);
            match entry_opt {
                Some(EntryRecord {
                    value: DataValue::Bytes(bytes),
                    version,
                    expires_at_ms,
                }) if bytes.len() >= threshold => {
                    let meta = bincode::serialize(&(stamp, version, expires_at_ms, entry_hash))
                        .map_err(|e| ActorPersistenceError::Encoding(e.to_string()))?;
                    ops.push(KvWriteOp::Separate {
                        key,
                        meta,
                        value: bytes,
                        version_or_stamp: stamp.hlc_ts_ms,
                    });
                }
                other => {
                    let meta = bincode::serialize(&(stamp, entry_hash))
                        .map_err(|e| ActorPersistenceError::Encoding(e.to_string()))?;
                    let raw = bincode::serialize(&other)
                        .map_err(|e| ActorPersistenceError::Encoding(e.to_string()))?;
                    ops.push(KvWriteOp::Inline {
                        key,
                        meta,
                        bytes: raw,
                    });
                }
            }
        }
    }

    let mut deleted_keys = Vec::new();
    for prev_key in last_committed.keys() {
        if !current_keys.contains(prev_key) {
            deleted_keys.push(prev_key.clone());
            ops.push(KvWriteOp::Tombstone {
                key: prev_key.clone(),
                meta: Vec::new(),
            });
        }
    }

    let meta_bytes = bincode::serialize(&meta_struct)
        .map_err(|e| ActorPersistenceError::Encoding(e.to_string()))?;
    let (_written, new_ptrs) = kvs
        .commit_delta(
            ops,
            next_seq_no.as_u64(),
            snapshot.manifest.to_string(),
            snapshot.schema_version.as_u16(),
            meta_bytes,
            None,
        )
        .map_err(map_sst_err)?;

    for dk in deleted_keys {
        last_committed.remove(&dk);
    }
    for (k, h) in new_hashes {
        let ptr = new_ptrs.get(&k).copied();
        last_committed.insert(k, (h, ptr));
    }
    Ok(())
}

fn raw_meta(payload: &[u8]) -> (SstKvsSnapshotMeta, Option<ShardReplicaSnapshot>) {
    (
        SstKvsSnapshotMeta {
            mode: CKPT_MODE_RAW,
            raw_payload: payload.to_vec(),
            epoch: 0,
            origin_seq: 0,
            next_slot_seq: 0,
            committed_seq: 0,
            promised_fence: Ballot::default(),
            persisted_event_count: 0,
            reconfig_bytes: Vec::new(),
            logical_clock_ms: 0,
            max_stamp: ReplicaStamp::default(),
            fence_ballot: Ballot::default(),
            replica_committed_seq: 0,
            linearizable_keys: Vec::new(),
            dedup: DedupTable::default(),
        },
        None,
    )
}

fn load_sst_kvs_snapshot(
    entry: &StreamEntry,
    checkpoint_engine: &ActorCheckpointEngine,
    fsync: bool,
) -> Result<Option<StoredSnapshot>, ActorPersistenceError> {
    let kvs = if let Some(ref k) = entry.sst_kvs {
        k.clone()
    } else {
        let dir = entry.dir.join(SST_KVS_DIR_NAME);
        if !dir.exists() {
            return Ok(None);
        }
        Arc::new(
            TieredSstKvs::open(checkpoint_engine.sst_config_for(dir, fsync))
                .map_err(map_sst_err)?,
        )
    };
    let manifest = kvs.manifest();
    if manifest.snapshot_meta_bytes.is_empty() {
        return Ok(None);
    }
    let meta: SstKvsSnapshotMeta = bincode::deserialize(&manifest.snapshot_meta_bytes)
        .map_err(|e| ActorPersistenceError::CorruptSnapshot(format!("bad sst_kvs meta: {e}")))?;

    let payload = match meta.mode {
        CKPT_MODE_RAW => meta.raw_payload,
        CKPT_MODE_SHARD_RECONFIG_ONLY => {
            let mut env =
                Vec::with_capacity(RECONFIG_ENVELOPE_MAGIC.len() + 1 + meta.reconfig_bytes.len());
            env.extend_from_slice(RECONFIG_ENVELOPE_MAGIC);
            env.push(RECONFIG_TAG_ONLY);
            env.extend_from_slice(&meta.reconfig_bytes);
            let durable = ShardDurableSnapshot {
                epoch: meta.epoch,
                origin_seq: meta.origin_seq,
                next_slot_seq: meta.next_slot_seq,
                committed_seq: meta.committed_seq,
                promised_fence: meta.promised_fence,
                persisted_event_count: meta.persisted_event_count,
                replica_snapshot_bincode: env,
            };
            bincode::serialize(&durable)
                .map_err(|e| ActorPersistenceError::Encoding(e.to_string()))?
        }
        CKPT_MODE_SHARD_RAW_REPLICA | CKPT_MODE_SHARD_RECONFIG_WITH_SNAP => {
            let live = kvs.load_all_live().map_err(map_sst_err)?;
            let mut entries = Vec::with_capacity(live.len());
            for (key, sst_e) in live {
                match sst_e.value {
                    SstEntryValue::Separated(ptr) => {
                        let (stamp, version, expires_at_ms, _hash): (
                            ReplicaStamp,
                            u64,
                            Option<u64>,
                            u64,
                        ) = bincode::deserialize(&sst_e.meta).map_err(|e| {
                            ActorPersistenceError::CorruptSnapshot(format!(
                                "bad separated meta: {e}"
                            ))
                        })?;
                        let bytes = kvs.read_blob(&ptr, &key).map_err(map_sst_err)?;
                        entries.push((
                            key,
                            stamp,
                            Some(EntryRecord {
                                value: DataValue::Bytes(bytes),
                                version,
                                expires_at_ms,
                            }),
                        ));
                    }
                    SstEntryValue::Inline(raw) => {
                        let (stamp, _hash): (ReplicaStamp, u64) =
                            bincode::deserialize(&sst_e.meta).map_err(|e| {
                                ActorPersistenceError::CorruptSnapshot(format!(
                                    "bad inline meta: {e}"
                                ))
                            })?;
                        let rec: Option<EntryRecord> = bincode::deserialize(&raw).map_err(|e| {
                            ActorPersistenceError::CorruptSnapshot(format!(
                                "bad inline record: {e}"
                            ))
                        })?;
                        entries.push((key, stamp, rec));
                    }
                    SstEntryValue::Tombstone => {}
                }
            }
            let rep = ShardReplicaSnapshot {
                logical_clock_ms: meta.logical_clock_ms,
                max_stamp: meta.max_stamp,
                entries,
                fence_ballot: meta.fence_ballot,
                committed_seq: meta.replica_committed_seq,
                linearizable_keys: meta.linearizable_keys,
                dedup: meta.dedup,
            };
            let snap_bytes = bincode::serialize(&rep)
                .map_err(|e| ActorPersistenceError::Encoding(e.to_string()))?;
            let replica_snapshot_bincode = if meta.mode == CKPT_MODE_SHARD_RECONFIG_WITH_SNAP {
                let body = bincode::serialize(&(meta.reconfig_bytes, snap_bytes))
                    .map_err(|e| ActorPersistenceError::Encoding(e.to_string()))?;
                let mut env = Vec::with_capacity(RECONFIG_ENVELOPE_MAGIC.len() + 1 + body.len());
                env.extend_from_slice(RECONFIG_ENVELOPE_MAGIC);
                env.push(RECONFIG_TAG_WITH_SNAPSHOT);
                env.extend_from_slice(&body);
                env
            } else {
                snap_bytes
            };
            let durable = ShardDurableSnapshot {
                epoch: meta.epoch,
                origin_seq: meta.origin_seq,
                next_slot_seq: meta.next_slot_seq,
                committed_seq: meta.committed_seq,
                promised_fence: meta.promised_fence,
                persisted_event_count: meta.persisted_event_count,
                replica_snapshot_bincode,
            };
            bincode::serialize(&durable)
                .map_err(|e| ActorPersistenceError::Encoding(e.to_string()))?
        }
        other => {
            return Err(ActorPersistenceError::CorruptSnapshot(format!(
                "unknown sst_kvs checkpoint mode {other}"
            )));
        }
    };

    Ok(Some(StoredSnapshot {
        next_seq_no: SeqNo::new(manifest.next_seq_no),
        snapshot: EncodedSnapshot {
            manifest: manifest.snapshot_manifest.into(),
            schema_version: SchemaVersion::new(manifest.snapshot_schema_version),
            payload,
        },
    }))
}

impl SnapshotStore for ActorWalStore {
    type Error = ActorPersistenceError;

    async fn save(
        &self,
        id: &PersistenceId,
        next_seq_no: SeqNo,
        snapshot: EncodedSnapshot,
    ) -> Result<(), Self::Error> {
        let store = self.clone();
        let id = id.clone();
        task::spawn_blocking(move || {
            let stream_arc = store.get_or_create_stream(&id, store.inner.fsync)?;
            let mut entry = stream_arc.lock().expect("stream lock poisoned");
            if (entry.has_meta || entry.has_events || !entry.batches.is_empty())
                && next_seq_no > entry.next_seq_no
            {
                return Err(ActorPersistenceError::CorruptSnapshot(format!(
                    "refusing snapshot for {id} at seq {next_seq_no} ahead of durable WAL head {}",
                    entry.next_seq_no
                )));
            }
            if entry.uses_sst_kvs {
                save_sst_kvs_snapshot(
                    &mut entry,
                    &store.inner.checkpoint_engine,
                    store.inner.fsync,
                    next_seq_no,
                    &snapshot,
                )?;
            } else {
                let frame = encode_snapshot_frame(next_seq_no, &snapshot)?;
                let snap_path = entry.dir.join(SNAP_FILE_NAME);
                let tmp_path = entry.dir.join(format!("{SNAP_FILE_NAME}.tmp"));
                write_atomic_file(&tmp_path, &snap_path, &frame, store.inner.fsync)?;
            }
            entry.has_snapshot = true;
            store
                .inner
                .stats
                .snapshots_saved
                .fetch_add(1, Ordering::Relaxed);
            Ok(())
        })
        .await
        .map_err(|e| ActorPersistenceError::Io(format!("snapshot save join: {e}")))?
    }

    async fn load(&self, id: &PersistenceId) -> Result<Option<StoredSnapshot>, Self::Error> {
        let store = self.clone();
        let id = id.clone();
        task::spawn_blocking(move || {
            let Some(stream_arc) = store
                .inner
                .streams
                .lock()
                .expect("streams lock poisoned")
                .get(&id)
                .cloned()
            else {
                return Ok(None);
            };
            let entry = stream_arc.lock().expect("stream lock poisoned");
            if !entry.has_snapshot {
                return Ok(None);
            }
            let loaded = if entry.uses_sst_kvs {
                load_sst_kvs_snapshot(&entry, &store.inner.checkpoint_engine, store.inner.fsync)?
            } else {
                let snap_path = entry.dir.join(SNAP_FILE_NAME);
                read_snapshot_file(&snap_path)?
            };
            if loaded.is_some() {
                store
                    .inner
                    .stats
                    .snapshots_loaded
                    .fetch_add(1, Ordering::Relaxed);
            }
            Ok(loaded)
        })
        .await
        .map_err(|e| ActorPersistenceError::Io(format!("snapshot load join: {e}")))?
    }
}

const EPHEMERAL_STORE_STRIPES: usize = 64;

/// Per-stream in-memory event ring + latest snapshot backing
/// [`ActorPersistenceConfig::Memory`].
///
/// Unlike `tellus::InMemoryStore`, saving a snapshot drains covered events
/// `< next_seq_no` and shrinks excess `VecDeque` capacity so long-running
/// ephemeral nodes stay memory-bounded. Sharded across 64 lock stripes so
/// concurrent shard actors append without global mutex contention.
type EphemeralStripeMap = HashMap<
    PersistenceId,
    EphemeralStreamState,
    crate::cluster::actor::coordinator_actor::FxBuildHasher,
>;

#[derive(Clone)]
pub struct EphemeralMemoryStore {
    stripes: Arc<[Mutex<EphemeralStripeMap>]>,
}

impl Default for EphemeralMemoryStore {
    fn default() -> Self {
        let mut stripes = Vec::with_capacity(EPHEMERAL_STORE_STRIPES);
        for _ in 0..EPHEMERAL_STORE_STRIPES {
            stripes.push(Mutex::new(HashMap::with_hasher(
                crate::cluster::actor::coordinator_actor::FxBuildHasher,
            )));
        }
        Self {
            stripes: stripes.into(),
        }
    }
}

#[derive(Debug)]
struct EphemeralStreamState {
    events: VecDeque<StoredEvent>,
    base_seq_no: SeqNo,
    next_seq_no: SeqNo,
    has_events: bool,
    latest_snapshot: Option<StoredSnapshot>,
}

impl Default for EphemeralStreamState {
    fn default() -> Self {
        Self {
            events: VecDeque::new(),
            base_seq_no: SeqNo::ZERO,
            next_seq_no: SeqNo::ZERO,
            has_events: false,
            latest_snapshot: None,
        }
    }
}

impl EphemeralMemoryStore {
    #[inline]
    fn stripe(&self, id: &PersistenceId) -> &Mutex<EphemeralStripeMap> {
        let idx = (xxh3_64(id.entity_id().as_bytes()) as usize) & (EPHEMERAL_STORE_STRIPES - 1);
        &self.stripes[idx]
    }

    /// Number of retained events currently buffered for `id` (0 if absent).
    pub fn retained_event_count(&self, id: &PersistenceId) -> usize {
        self.stripe(id)
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(id)
            .map_or(0, |s| s.events.len())
    }

    /// Current `VecDeque` backing capacity for `id` (0 if absent).
    pub fn retained_event_capacity(&self, id: &PersistenceId) -> usize {
        self.stripe(id)
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(id)
            .map_or(0, |s| s.events.capacity())
    }
}

impl EventStore for EphemeralMemoryStore {
    type Error = ActorPersistenceError;

    async fn append(
        &self,
        id: &PersistenceId,
        next_seq_no: SeqNo,
        events: Vec<EncodedEvent>,
    ) -> Result<(), AppendError<Self::Error>> {
        let mut streams = self.stripe(id).lock().unwrap_or_else(|e| e.into_inner());
        if events.is_empty() {
            return match streams.get(id) {
                Some(stream) if stream.next_seq_no == next_seq_no => Ok(()),
                None if next_seq_no == SeqNo::ZERO => Ok(()),
                _ => Err(AppendError::Conflict),
            };
        }
        let new_next = next_seq_no.advanced_by(events.len()).ok_or_else(|| {
            AppendError::Store(ActorPersistenceError::Overflow(format!(
                "ephemeral stream {id:?} seq overflow at {}",
                next_seq_no.as_u64()
            )))
        })?;
        let stream = if let Some(existing) = streams.get_mut(id) {
            existing
        } else {
            streams.entry(id.clone()).or_default()
        };
        if stream.next_seq_no != next_seq_no {
            return Err(AppendError::Conflict);
        }
        if !stream.has_events && stream.events.is_empty() {
            stream.base_seq_no = next_seq_no;
        }
        for (offset, event) in events.into_iter().enumerate() {
            let seq_no = next_seq_no.advanced_by(offset).ok_or_else(|| {
                AppendError::Store(ActorPersistenceError::Overflow(format!(
                    "ephemeral stream {id:?} event seq overflow"
                )))
            })?;
            stream.events.push_back(StoredEvent { seq_no, event });
        }
        stream.next_seq_no = new_next;
        stream.has_events = true;
        Ok(())
    }

    async fn read(
        &self,
        id: &PersistenceId,
        from_seq_no: SeqNo,
        limit: NonZeroUsize,
    ) -> Result<Vec<StoredEvent>, Self::Error> {
        let streams = self.stripe(id).lock().unwrap_or_else(|e| e.into_inner());
        let Some(stream) = streams.get(id) else {
            return Ok(Vec::new());
        };
        if stream.events.is_empty() || from_seq_no >= stream.next_seq_no {
            return Ok(Vec::new());
        }
        let start_idx = if from_seq_no <= stream.base_seq_no {
            0
        } else {
            (from_seq_no.as_u64() - stream.base_seq_no.as_u64()) as usize
        };
        if start_idx >= stream.events.len() {
            return Ok(Vec::new());
        }
        Ok(stream
            .events
            .iter()
            .skip(start_idx)
            .take(limit.get())
            .cloned()
            .collect())
    }
}

impl SnapshotStore for EphemeralMemoryStore {
    type Error = ActorPersistenceError;

    async fn save(
        &self,
        id: &PersistenceId,
        next_seq_no: SeqNo,
        snapshot: EncodedSnapshot,
    ) -> Result<(), Self::Error> {
        let mut streams = self.stripe(id).lock().unwrap_or_else(|e| e.into_inner());
        let stream = streams.entry(id.clone()).or_default();
        if stream.has_events
            && (next_seq_no < stream.base_seq_no || next_seq_no > stream.next_seq_no)
        {
            return Err(ActorPersistenceError::CorruptSnapshot(format!(
                "ephemeral snapshot next_seq_no {} outside retained range [{}, {}]",
                next_seq_no.as_u64(),
                stream.base_seq_no.as_u64(),
                stream.next_seq_no.as_u64()
            )));
        }
        if stream.has_events && next_seq_no > stream.base_seq_no {
            let drain_count = (next_seq_no.as_u64() - stream.base_seq_no.as_u64())
                .min(stream.events.len() as u64) as usize;
            stream.events.drain(..drain_count);
            stream.base_seq_no = stream
                .base_seq_no
                .advanced_by(drain_count)
                .ok_or_else(|| {
                    ActorPersistenceError::Overflow("ephemeral base_seq_no overflow".into())
                })?;
            let target = stream.events.len().max(16);
            if stream.events.capacity() > target.saturating_mul(2) {
                stream.events.shrink_to(target);
            }
        }
        stream.latest_snapshot = Some(StoredSnapshot {
            next_seq_no,
            snapshot,
        });
        Ok(())
    }

    async fn load(&self, id: &PersistenceId) -> Result<Option<StoredSnapshot>, Self::Error> {
        let streams = self.stripe(id).lock().unwrap_or_else(|e| e.into_inner());
        Ok(streams.get(id).and_then(|s| s.latest_snapshot.clone()))
    }
}

/// Thin wrapper exporting fixed-cardinality persistence metrics into
/// [`ActorClusterMetrics`] uniformly across both [`EphemeralMemoryStore`] and
/// [`ActorWalStore`].
#[derive(Clone)]
pub struct MeteredStore<S> {
    inner: S,
    metrics: Arc<ActorClusterMetrics>,
}

impl<S> MeteredStore<S> {
    pub fn new(inner: S, metrics: Arc<ActorClusterMetrics>) -> Self {
        Self { inner, metrics }
    }
}

impl<S: EventStore> EventStore for MeteredStore<S> {
    type Error = S::Error;

    async fn append(
        &self,
        id: &PersistenceId,
        next_seq_no: SeqNo,
        events: Vec<EncodedEvent>,
    ) -> Result<(), AppendError<Self::Error>> {
        let count = events.len() as u64;
        self.inner.append(id, next_seq_no, events).await?;
        if count > 0 {
            self.metrics
                .wal_appends_total
                .fetch_add(1, Ordering::Relaxed);
            self.metrics
                .wal_events_persisted_total
                .fetch_add(count, Ordering::Relaxed);
        }
        Ok(())
    }

    async fn read(
        &self,
        id: &PersistenceId,
        from_seq_no: SeqNo,
        limit: NonZeroUsize,
    ) -> Result<Vec<StoredEvent>, Self::Error> {
        self.inner.read(id, from_seq_no, limit).await
    }
}

impl<S: SnapshotStore> SnapshotStore for MeteredStore<S> {
    type Error = S::Error;

    async fn save(
        &self,
        id: &PersistenceId,
        next_seq_no: SeqNo,
        snapshot: EncodedSnapshot,
    ) -> Result<(), Self::Error> {
        self.inner.save(id, next_seq_no, snapshot).await?;
        self.metrics
            .persistence_snapshots_saved_total
            .fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    async fn load(&self, id: &PersistenceId) -> Result<Option<StoredSnapshot>, Self::Error> {
        self.inner.load(id).await
    }
}

/// Fast binary [`Codec`] used exclusively by ephemeral in-memory
/// [`ActorPersistenceConfig::Memory`] shard hosts (`actor-strong-mem`), avoiding
/// CBOR key/string overhead on transient RAM-only event streams while durable
/// on-disk [`ActorWalStore`] streams remain strictly on `tellus::Cbor`.
#[derive(Debug, Default, Clone, Copy)]
pub struct BincodePersistenceCodec;

impl Codec for BincodePersistenceCodec {
    fn encode<T>(&self, value: &T) -> Result<Vec<u8>, EncodeError>
    where
        T: serde::Serialize,
    {
        bincode::serialize(value).map_err(EncodeError::new)
    }

    fn decode<T>(&self, payload: &[u8]) -> Result<T, PayloadError>
    where
        T: serde::de::DeserializeOwned,
    {
        bincode::deserialize(payload).map_err(PayloadError::new)
    }
}

/// Serializes `Vec<u8>` as a single CBOR byte string (`serialize_bytes`) instead
/// of a CBOR integer array, while accepting both byte strings and legacy integer
/// arrays on deserialization for full backward compatibility.
mod serde_byte_vec {
    use serde::de::{self, SeqAccess, Visitor};
    use serde::{Deserializer, Serializer};
    use std::fmt;

    pub fn serialize<S>(bytes: &Vec<u8>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_bytes(bytes.as_slice())
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Vec<u8>, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct ByteVecVisitor;

        impl<'de> Visitor<'de> for ByteVecVisitor {
            type Value = Vec<u8>;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a byte string or byte sequence")
            }

            fn visit_bytes<E>(self, v: &[u8]) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Ok(v.to_vec())
            }

            fn visit_byte_buf<E>(self, v: Vec<u8>) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Ok(v)
            }

            fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
            where
                A: SeqAccess<'de>,
            {
                let mut out = Vec::with_capacity(seq.size_hint().unwrap_or(0));
                while let Some(b) = seq.next_element::<u8>()? {
                    out.push(b);
                }
                Ok(out)
            }
        }

        deserializer.deserialize_byte_buf(ByteVecVisitor)
    }
}

/// Versioned durable event appended to a shard's `tellus::persistence` stream.
///
/// Complex HomeKV enums (`DataResponse`, `DataError`, `EntryRecord`,
/// `ShardReplicaSnapshot`, `CommittedKeyState`) travel as `bincode`-encoded
/// byte buffers so CBOR framing remains compact, schema-stable, and lossless.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ShardWalEvent {
    FencePromised {
        epoch: u64,
        fence: Ballot,
        as_of_ts_ms: u64,
    },
    LinearizableSlotAccepted {
        epoch: u64,
        fence: Ballot,
        seq: u64,
        origin_seq: u64,
        max_stamp: ReplicaStamp,
        #[serde(with = "serde_byte_vec")]
        key: Vec<u8>,
        as_of_ts_ms: u64,
        #[serde(with = "serde_byte_vec")]
        state_bincode: Vec<u8>,
    },
    LinearizableSlotCommitted {
        epoch: u64,
        fence: Ballot,
        seq: u64,
        origin_seq: u64,
        max_stamp: ReplicaStamp,
        #[serde(with = "serde_byte_vec")]
        key: Vec<u8>,
        as_of_ts_ms: u64,
        #[serde(with = "serde_byte_vec")]
        state_bincode: Vec<u8>,
    },
    FenceRecovered {
        epoch: u64,
        fence: Ballot,
        max_clock_ms: u64,
        #[serde(with = "serde_byte_vec")]
        snapshot_bincode: Vec<u8>,
    },
    LwwEntryMutated {
        epoch: u64,
        origin_seq: u64,
        stamp: ReplicaStamp,
        #[serde(with = "serde_byte_vec")]
        key: Vec<u8>,
        as_of_ts_ms: u64,
        /// `Some` holds `bincode`-serialized `Option<EntryRecord>`; `None` records
        /// a tokenized no-op / domain-error outcome without changing `key_stamps`.
        record_bincode: Option<Vec<u8>>,
        token_record_bincode: Option<Vec<u8>>,
    },
    SnapshotMerged {
        epoch: u64,
        #[serde(with = "serde_byte_vec")]
        snapshot_bincode: Vec<u8>,
    },
}

impl Versioned for ShardWalEvent {
    const MANIFEST: &'static str = "homekv.actor.shard.event";
    const VERSION: SchemaVersion = SchemaVersion::new(1);
}

/// Versioned durable shard snapshot stored in `tellus::SnapshotStore`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardDurableSnapshot {
    pub epoch: u64,
    pub origin_seq: u64,
    pub next_slot_seq: u64,
    pub committed_seq: u64,
    pub promised_fence: Ballot,
    pub persisted_event_count: u64,
    #[serde(with = "serde_byte_vec")]
    pub replica_snapshot_bincode: Vec<u8>,
}

impl Versioned for ShardDurableSnapshot {
    const MANIFEST: &'static str = "homekv.actor.shard.snapshot";
    const VERSION: SchemaVersion = SchemaVersion::new(1);
}

// ---------------------------------------------------------------------------
// Stream identity hashing, metadata & framing helpers
// ---------------------------------------------------------------------------

fn hash_persistence_id(id: &PersistenceId) -> (String, String, u8) {
    let type_bytes = id.entity_type().as_bytes();
    let id_bytes = id.entity_id().as_bytes();
    let mut canonical = Vec::with_capacity(8 + type_bytes.len() + id_bytes.len());
    canonical.extend_from_slice(&(type_bytes.len() as u32).to_le_bytes());
    canonical.extend_from_slice(type_bytes);
    canonical.extend_from_slice(&(id_bytes.len() as u32).to_le_bytes());
    canonical.extend_from_slice(id_bytes);

    let md5_digest = Md5::digest(&canonical);
    let mut md5_hex = String::with_capacity(32);
    for b in md5_digest {
        md5_hex.push_str(&format!("{b:02x}"));
    }
    let xxh = xxh3_64(&canonical);
    let top_byte = (xxh >> 56) as u8;
    (md5_hex, format!("{xxh:016x}"), top_byte)
}

fn allocate_stream_dir(
    root: &Path,
    id: &PersistenceId,
    fsync: bool,
) -> Result<PathBuf, ActorPersistenceError> {
    let (md5_hex, xxh_hex, top_byte) = hash_persistence_id(id);
    let bucket_dir = root.join(STREAMS_DIR_NAME).join(format!("{top_byte:02x}"));
    let created_bucket = !bucket_dir.exists();
    fs::create_dir_all(&bucket_dir)?;
    if created_bucket {
        sync_dir_if(&root.join(STREAMS_DIR_NAME), fsync)?;
    }

    for slot in 0u64.. {
        let candidate = bucket_dir.join(format!("{md5_hex}_{xxh_hex}_{slot}"));
        let id_path = candidate.join(ID_FILE_NAME);
        if candidate.exists() {
            if id_path.exists() {
                let existing = read_identity_file(&id_path)?;
                if existing == *id {
                    return Ok(candidate);
                }
                continue;
            }
            let has_state = fs::read_dir(&candidate)?.filter_map(Result::ok).any(|e| {
                let n = e.file_name();
                let s = n.to_string_lossy();
                s == META_FILE_NAME
                    || s == SNAP_FILE_NAME
                    || s == SST_KVS_DIR_NAME
                    || s.starts_with("wal_")
                    || s.ends_with(".log")
            });
            if has_state {
                return Err(ActorPersistenceError::CorruptIdentity(format!(
                    "stream directory {} lacks id.bin",
                    candidate.display()
                )));
            }
        } else {
            fs::create_dir_all(&candidate)?;
        }
        let frame = encode_identity_frame(id)?;
        let tmp_path = candidate.join(format!("{ID_FILE_NAME}.tmp"));
        write_atomic_file(&tmp_path, &id_path, &frame, fsync)?;
        sync_dir_if(&bucket_dir, fsync)?;
        return Ok(candidate);
    }
    Err(ActorPersistenceError::Overflow(
        "exhausted stream hash collision slots".into(),
    ))
}

fn recover_stream_dir(
    slot_dir: &Path,
    fsync: bool,
    checkpoint_engine: &ActorCheckpointEngine,
    stats: &ActorWalStats,
) -> Result<Option<(PersistenceId, StreamEntry)>, ActorPersistenceError> {
    // 1. Clean up orphan *.tmp artifacts before inspecting committed files.
    let mut wal_files: Vec<(u64, PathBuf)> = Vec::new();
    let mut has_sst_kvs = false;
    for item in fs::read_dir(slot_dir)? {
        let item = item?;
        let path = item.path();
        let imeta = fs::symlink_metadata(&path)?;
        if let Some(name) = path.file_name().and_then(|n| n.to_str()) {
            if name == SST_KVS_DIR_NAME {
                if imeta.file_type().is_symlink() || !imeta.file_type().is_dir() {
                    return Err(ActorPersistenceError::CorruptSnapshot(format!(
                        "{SST_KVS_DIR_NAME} is a symlink or non-directory in {}",
                        slot_dir.display()
                    )));
                }
                has_sst_kvs = true;
                continue;
            }
            if name.ends_with(".tmp") && imeta.file_type().is_file() {
                let _ = fs::remove_file(&path);
                stats.orphan_tmps_removed.fetch_add(1, Ordering::Relaxed);
                continue;
            }
            if name.starts_with("wal_") || name.ends_with(".log") {
                let seg_seq = parse_wal_segment_file_name(name).ok_or_else(|| {
                    ActorPersistenceError::CorruptWal(format!(
                        "malformed WAL segment filename {name} in {}",
                        slot_dir.display()
                    ))
                })?;
                wal_files.push((seg_seq, path));
            }
        }
    }
    wal_files.sort_by_key(|(seg_seq, _)| *seg_seq);

    let id_path = slot_dir.join(ID_FILE_NAME);
    let meta_path = slot_dir.join(META_FILE_NAME);
    let snap_path = slot_dir.join(SNAP_FILE_NAME);
    let has_id = id_path.exists();
    let has_meta = meta_path.exists();
    let has_snap = snap_path.exists();

    if has_snap && has_sst_kvs {
        return Err(ActorPersistenceError::CorruptSnapshot(format!(
            "mixed snapshot.dat and sst_kvs/ in {}",
            slot_dir.display()
        )));
    }

    // 2. Empty directory cleanup vs missing id.bin check (never remove sst_kvs-only dir).
    if !has_id && wal_files.is_empty() && !has_meta && !has_snap && !has_sst_kvs {
        let _ = fs::remove_dir(slot_dir);
        return Ok(None);
    }
    if !has_id {
        return Err(ActorPersistenceError::CorruptIdentity(format!(
            "stream directory {} has state without id.bin",
            slot_dir.display()
        )));
    }
    let id = read_identity_file(&id_path)?;

    if has_snap && checkpoint_engine.is_tiered_sst_kvs() {
        return Err(ActorPersistenceError::CorruptSnapshot(format!(
            "refusing to open TieredSstKvs on existing AtomicSnapshot stream {}",
            slot_dir.display()
        )));
    }

    // 3. Load and verify meta.bin when present.
    let mut meta = if has_meta {
        read_meta_file(&meta_path)?
    } else {
        WalStreamMeta::default()
    };
    if meta.compacted_up_to_seq_no > meta.acked_next_seq_no {
        return Err(ActorPersistenceError::CorruptWal(format!(
            "meta.bin compacted_up_to ({}) exceeds acked_next_seq_no ({}) in {}",
            meta.compacted_up_to_seq_no,
            meta.acked_next_seq_no,
            slot_dir.display()
        )));
    }

    // 4. Scan WAL segments in ascending order; torn tails allowed ONLY in newest active segment.
    let mut batches = Vec::new();
    let mut expected_next: Option<u64> = None;
    let mut active_segment = meta.active_segment;
    let mut active_wal_len = 0u64;
    let mut obsolete_segments = Vec::new();

    for (idx, (seg_seq, wal_path)) in wal_files.iter().enumerate() {
        let is_newest = idx + 1 == wal_files.len() && *seg_seq >= meta.active_segment;
        let (seg_batches, seg_start_opt, seg_next_opt, seg_len) =
            scan_and_recover_wal_segment(*seg_seq, wal_path, is_newest, fsync, stats)?;

        if seg_batches.is_empty() {
            if *seg_seq >= active_segment {
                active_segment = *seg_seq;
                active_wal_len = seg_len;
            }
            continue;
        }

        let seg_start = seg_start_opt.expect("non-empty segment has start_seq");
        let seg_next = seg_next_opt.expect("non-empty segment has next_seq");

        // Handle un-deleted segment strictly covered by a committed compaction.
        if expected_next.is_none() && seg_next <= meta.compacted_up_to_seq_no {
            obsolete_segments.push(wal_path.clone());
            continue;
        }

        if let Some(exp) = expected_next {
            if seg_start != exp {
                return Err(ActorPersistenceError::CorruptWal(format!(
                    "sequence gap across segments in {}: expected {exp}, got {seg_start}",
                    wal_path.display()
                )));
            }
        } else if seg_start != meta.compacted_up_to_seq_no {
            return Err(ActorPersistenceError::CorruptWal(format!(
                "missing WAL prefix in {}: expected start seq {}, got {seg_start}",
                wal_path.display(),
                meta.compacted_up_to_seq_no
            )));
        }

        batches.extend(seg_batches);
        expected_next = Some(seg_next);
        if *seg_seq >= active_segment {
            active_segment = *seg_seq;
            active_wal_len = seg_len;
        }
    }

    for obs in obsolete_segments {
        let _ = fs::remove_file(&obs);
    }

    // 5. Verify acknowledged WAL prefix is intact (:trunc-acked).
    let recovered_head = expected_next.unwrap_or(meta.compacted_up_to_seq_no);
    if recovered_head < meta.acked_next_seq_no {
        return Err(ActorPersistenceError::CorruptWal(format!(
            "acknowledged WAL prefix truncated in {}: recovered {recovered_head} < acked {}",
            slot_dir.display(),
            meta.acked_next_seq_no
        )));
    }
    if recovered_head > meta.acked_next_seq_no || (has_meta && active_segment > meta.active_segment)
    {
        meta.acked_next_seq_no = recovered_head;
        meta.active_segment = active_segment;
        write_meta_atomic(slot_dir, &meta, fsync)?;
    }

    // 6. Verify snapshot.dat OR sst_kvs/ integrity and check next_seq_no <= WAL head.
    let (has_snapshot, uses_sst_kvs, sst_kvs) = if has_sst_kvs {
        let kvs = TieredSstKvs::open(
            checkpoint_engine.sst_config_for(slot_dir.join(SST_KVS_DIR_NAME), fsync),
        )
        .map_err(map_sst_err)?;
        let st = kvs.stats();
        stats
            .torn_tails_truncated
            .fetch_add(st.torn_tails_truncated, Ordering::Relaxed);
        stats
            .orphan_tmps_removed
            .fetch_add(st.orphan_tmps_removed, Ordering::Relaxed);
        let m_seq = kvs.manifest().next_seq_no;
        if (has_meta || !wal_files.is_empty()) && m_seq > recovered_head {
            return Err(ActorPersistenceError::CorruptSnapshot(format!(
                "sst_kvs MANIFEST next_seq_no ({m_seq}) exceeds durable WAL head ({recovered_head}) in {}",
                slot_dir.display()
            )));
        }
        (true, true, Some(Arc::new(kvs)))
    } else if has_snap {
        if let Some(snap) = read_snapshot_file(&snap_path)? {
            if (has_meta || !wal_files.is_empty()) && snap.next_seq_no.as_u64() > recovered_head {
                return Err(ActorPersistenceError::CorruptSnapshot(format!(
                    "snapshot next_seq_no ({}) exceeds durable WAL head ({recovered_head}) in {}",
                    snap.next_seq_no,
                    slot_dir.display()
                )));
            }
            (true, false, None)
        } else {
            (false, false, None)
        }
    } else {
        (false, checkpoint_engine.is_tiered_sst_kvs(), None)
    };

    Ok(Some((
        id,
        StreamEntry {
            dir: slot_dir.to_path_buf(),
            next_seq_no: SeqNo::new(recovered_head),
            active_segment,
            active_wal_len,
            active_file: None,
            compacted_up_to_seq_no: meta.compacted_up_to_seq_no,
            has_meta: has_meta || recovered_head > 0,
            has_events: recovered_head > 0 || !batches.is_empty(),
            has_snapshot,
            uses_sst_kvs,
            sst_kvs,
            sst_last_committed: None,
            batches,
        },
    )))
}

fn frame_bytes(magic: &[u8; 8], body: &[u8]) -> Result<Vec<u8>, ActorPersistenceError> {
    if body.len() > MAX_FRAME_BODY_BYTES {
        return Err(ActorPersistenceError::Overflow(format!(
            "frame body {} exceeds max {}",
            body.len(),
            MAX_FRAME_BODY_BYTES
        )));
    }
    let crc = xxh3_64(body);
    let mut buf = Vec::with_capacity(HEADER_LEN + body.len());
    buf.extend_from_slice(magic);
    buf.extend_from_slice(&(body.len() as u32).to_le_bytes());
    buf.extend_from_slice(&crc.to_le_bytes());
    buf.extend_from_slice(body);
    Ok(buf)
}

fn encode_meta_frame(meta: &WalStreamMeta) -> Result<Vec<u8>, ActorPersistenceError> {
    let mut body = Vec::with_capacity(24);
    body.extend_from_slice(&meta.acked_next_seq_no.to_le_bytes());
    body.extend_from_slice(&meta.active_segment.to_le_bytes());
    body.extend_from_slice(&meta.compacted_up_to_seq_no.to_le_bytes());
    frame_bytes(META_MAGIC, &body)
}

fn read_meta_file(path: &Path) -> Result<WalStreamMeta, ActorPersistenceError> {
    let bytes = fs::read(path)?;
    let body = verify_exact_frame(META_MAGIC, &bytes)
        .map_err(|msg| ActorPersistenceError::CorruptWal(format!("{}: {msg}", path.display())))?;
    let mut cur = 0usize;
    let acked_next_seq_no = read_u64(body, &mut cur).ok_or_else(|| {
        ActorPersistenceError::CorruptWal("truncated meta acked_next_seq_no".into())
    })?;
    let active_segment = read_u64(body, &mut cur)
        .ok_or_else(|| ActorPersistenceError::CorruptWal("truncated meta active_segment".into()))?;
    let compacted_up_to_seq_no = read_u64(body, &mut cur).ok_or_else(|| {
        ActorPersistenceError::CorruptWal("truncated meta compacted_up_to_seq_no".into())
    })?;
    if cur != body.len() {
        return Err(ActorPersistenceError::CorruptWal(
            "trailing bytes in meta.bin".into(),
        ));
    }
    Ok(WalStreamMeta {
        acked_next_seq_no,
        active_segment,
        compacted_up_to_seq_no,
    })
}

fn write_meta_atomic(
    slot_dir: &Path,
    meta: &WalStreamMeta,
    fsync: bool,
) -> Result<(), ActorPersistenceError> {
    let frame = encode_meta_frame(meta)?;
    let dest = slot_dir.join(META_FILE_NAME);
    let tmp = slot_dir.join(format!("{META_FILE_NAME}.tmp"));
    write_atomic_file(&tmp, &dest, &frame, fsync)
}

fn encode_identity_frame(id: &PersistenceId) -> Result<Vec<u8>, ActorPersistenceError> {
    let t = id.entity_type().as_bytes();
    let e = id.entity_id().as_bytes();
    let t_len = u16::try_from(t.len())
        .map_err(|_| ActorPersistenceError::Overflow("entity_type too long".into()))?;
    let e_len = u16::try_from(e.len())
        .map_err(|_| ActorPersistenceError::Overflow("entity_id too long".into()))?;
    let mut body = Vec::with_capacity(4 + t.len() + e.len());
    body.extend_from_slice(&t_len.to_le_bytes());
    body.extend_from_slice(t);
    body.extend_from_slice(&e_len.to_le_bytes());
    body.extend_from_slice(e);
    frame_bytes(ID_MAGIC, &body)
}

fn read_identity_file(path: &Path) -> Result<PersistenceId, ActorPersistenceError> {
    let bytes = fs::read(path)?;
    let body = verify_exact_frame(ID_MAGIC, &bytes).map_err(|msg| {
        ActorPersistenceError::CorruptIdentity(format!("{}: {msg}", path.display()))
    })?;
    let mut cur = 0usize;
    let t_len = read_u16(body, &mut cur)
        .ok_or_else(|| ActorPersistenceError::CorruptIdentity("truncated type_len".into()))?
        as usize;
    let t_bytes = read_slice(body, &mut cur, t_len)
        .ok_or_else(|| ActorPersistenceError::CorruptIdentity("truncated entity_type".into()))?;
    let e_len = read_u16(body, &mut cur)
        .ok_or_else(|| ActorPersistenceError::CorruptIdentity("truncated id_len".into()))?
        as usize;
    let e_bytes = read_slice(body, &mut cur, e_len)
        .ok_or_else(|| ActorPersistenceError::CorruptIdentity("truncated entity_id".into()))?;
    if cur != body.len() {
        return Err(ActorPersistenceError::CorruptIdentity(
            "trailing bytes in id.bin".into(),
        ));
    }
    let entity_type = std::str::from_utf8(t_bytes)
        .map_err(|e| ActorPersistenceError::CorruptIdentity(format!("invalid utf8 type: {e}")))?;
    let entity_id = std::str::from_utf8(e_bytes)
        .map_err(|e| ActorPersistenceError::CorruptIdentity(format!("invalid utf8 id: {e}")))?;
    PersistenceId::new(entity_type, entity_id)
        .map_err(|e| ActorPersistenceError::CorruptIdentity(e.to_string()))
}

fn encode_wal_batch_frame(
    start_seq_no: u64,
    events: &[EncodedEvent],
) -> Result<Vec<u8>, ActorPersistenceError> {
    let count = u32::try_from(events.len())
        .map_err(|_| ActorPersistenceError::Overflow("event count exceeds u32".into()))?;
    let mut body = Vec::with_capacity(12 + events.len() * 32);
    body.extend_from_slice(&start_seq_no.to_le_bytes());
    body.extend_from_slice(&count.to_le_bytes());
    for ev in events {
        let m = ev.manifest.as_bytes();
        if m.contains(&0) {
            return Err(ActorPersistenceError::Encoding(
                "event manifest contains NUL byte".into(),
            ));
        }
        let m_len = u32::try_from(m.len())
            .map_err(|_| ActorPersistenceError::Overflow("manifest too long".into()))?;
        let p_len = u32::try_from(ev.payload.len())
            .map_err(|_| ActorPersistenceError::Overflow("payload too long".into()))?;
        body.extend_from_slice(&ev.schema_version.as_u16().to_le_bytes());
        body.extend_from_slice(&m_len.to_le_bytes());
        body.extend_from_slice(m);
        body.extend_from_slice(&p_len.to_le_bytes());
        body.extend_from_slice(&ev.payload);
    }
    frame_bytes(WAL_MAGIC, &body)
}

fn decode_wal_batch_body(body: &[u8]) -> Result<(u64, Vec<EncodedEvent>), ActorPersistenceError> {
    let mut cur = 0usize;
    let start_seq = read_u64(body, &mut cur)
        .ok_or_else(|| ActorPersistenceError::CorruptWal("truncated start_seq_no".into()))?;
    let count = read_u32(body, &mut cur)
        .ok_or_else(|| ActorPersistenceError::CorruptWal("truncated event_count".into()))?;
    if count == 0 {
        return Err(ActorPersistenceError::CorruptWal(
            "zero-event WAL batch frame".into(),
        ));
    }
    let mut events = Vec::with_capacity((count as usize).min(1024));
    for _ in 0..count {
        let ver = read_u16(body, &mut cur)
            .ok_or_else(|| ActorPersistenceError::CorruptWal("truncated schema_version".into()))?;
        let m_len = read_u32(body, &mut cur)
            .ok_or_else(|| ActorPersistenceError::CorruptWal("truncated manifest_len".into()))?
            as usize;
        let m_bytes = read_slice(body, &mut cur, m_len)
            .ok_or_else(|| ActorPersistenceError::CorruptWal("truncated manifest".into()))?;
        if m_bytes.contains(&0) {
            return Err(ActorPersistenceError::CorruptWal(
                "manifest contains NUL byte".into(),
            ));
        }
        let manifest = std::str::from_utf8(m_bytes)
            .map_err(|e| ActorPersistenceError::CorruptWal(format!("invalid utf8 manifest: {e}")))?
            .to_owned();
        let p_len = read_u32(body, &mut cur)
            .ok_or_else(|| ActorPersistenceError::CorruptWal("truncated payload_len".into()))?
            as usize;
        let payload = read_slice(body, &mut cur, p_len)
            .ok_or_else(|| ActorPersistenceError::CorruptWal("truncated payload".into()))?
            .to_vec();
        events.push(EncodedEvent {
            manifest: std::borrow::Cow::Owned(manifest),
            schema_version: SchemaVersion::new(ver),
            payload,
        });
    }
    if cur != body.len() {
        return Err(ActorPersistenceError::CorruptWal(
            "trailing bytes in WAL batch frame".into(),
        ));
    }
    Ok((start_seq, events))
}

fn read_wal_batch_frame(
    file: &mut File,
) -> Result<(u64, Vec<EncodedEvent>), ActorPersistenceError> {
    let mut header = [0u8; HEADER_LEN];
    file.read_exact(&mut header)
        .map_err(|e| ActorPersistenceError::CorruptWal(format!("read header: {e}")))?;
    if &header[0..8] != WAL_MAGIC {
        return Err(ActorPersistenceError::CorruptWal("bad WAL magic".into()));
    }
    let body_len = u32::from_le_bytes(header[8..12].try_into().unwrap()) as usize;
    if body_len > MAX_FRAME_BODY_BYTES {
        return Err(ActorPersistenceError::CorruptWal(
            "WAL frame body_len exceeds cap".into(),
        ));
    }
    let expected_crc = u64::from_le_bytes(header[12..20].try_into().unwrap());
    let mut body = vec![0u8; body_len];
    file.read_exact(&mut body)
        .map_err(|e| ActorPersistenceError::CorruptWal(format!("read body: {e}")))?;
    if xxh3_64(&body) != expected_crc {
        return Err(ActorPersistenceError::CorruptWal(
            "WAL frame checksum mismatch".into(),
        ));
    }
    decode_wal_batch_body(&body)
}

type RecoveredWalSegment = (Vec<WalBatchIndex>, Option<u64>, Option<u64>, u64);

fn scan_and_recover_wal_segment(
    seg_seq: u64,
    wal_path: &Path,
    is_newest: bool,
    fsync: bool,
    stats: &ActorWalStats,
) -> Result<RecoveredWalSegment, ActorPersistenceError> {
    let mut file = OpenOptions::new()
        .read(true)
        .write(is_newest)
        .open(wal_path)?;
    let total_len = file.metadata()?.len();
    let mut offset = 0u64;
    let mut first_start: Option<u64> = None;
    let mut expected_next: Option<u64> = None;
    let mut batches = Vec::new();
    let mut truncated_tail = false;

    while offset < total_len {
        let remaining = total_len - offset;
        if remaining < HEADER_LEN as u64 {
            let mut prefix = vec![0u8; remaining as usize];
            file.seek(SeekFrom::Start(offset))?;
            file.read_exact(&mut prefix)?;
            let magic_prefix_len = prefix.len().min(WAL_MAGIC.len());
            if is_newest && prefix[..magic_prefix_len] == WAL_MAGIC[..magic_prefix_len] {
                truncated_tail = true;
                break;
            }
            return Err(ActorPersistenceError::CorruptWal(format!(
                "corrupt trailing header (is_newest={is_newest}) at offset {offset} in {}",
                wal_path.display()
            )));
        }

        let mut header = [0u8; HEADER_LEN];
        file.seek(SeekFrom::Start(offset))?;
        file.read_exact(&mut header)?;
        if &header[0..8] != WAL_MAGIC {
            return Err(ActorPersistenceError::CorruptWal(format!(
                "bad WAL magic at offset {offset} in {}",
                wal_path.display()
            )));
        }
        let body_len = u32::from_le_bytes(header[8..12].try_into().unwrap()) as usize;
        if body_len > MAX_FRAME_BODY_BYTES {
            return Err(ActorPersistenceError::CorruptWal(format!(
                "oversized WAL frame ({body_len}) at offset {offset} in {}",
                wal_path.display()
            )));
        }
        let frame_total = HEADER_LEN as u64 + body_len as u64;
        if remaining < frame_total {
            if is_newest {
                truncated_tail = true;
                break;
            }
            return Err(ActorPersistenceError::CorruptWal(format!(
                "truncated frame in sealed WAL segment at offset {offset} in {}",
                wal_path.display()
            )));
        }

        let expected_crc = u64::from_le_bytes(header[12..20].try_into().unwrap());
        let mut body = vec![0u8; body_len];
        file.read_exact(&mut body)?;
        if xxh3_64(&body) != expected_crc {
            return Err(ActorPersistenceError::CorruptWal(format!(
                "WAL checksum mismatch at offset {offset} in {}",
                wal_path.display()
            )));
        }
        let (start_seq, events) = decode_wal_batch_body(&body)?;
        let count_u32 = events.len() as u32;
        if let Some(exp) = expected_next {
            if start_seq != exp {
                return Err(ActorPersistenceError::CorruptWal(format!(
                    "sequence gap in {}: expected {exp}, got {start_seq}",
                    wal_path.display()
                )));
            }
        } else {
            first_start = Some(start_seq);
        }
        let next = start_seq
            .checked_add(u64::from(count_u32))
            .ok_or_else(|| ActorPersistenceError::CorruptWal("sequence overflow in WAL".into()))?;
        batches.push(WalBatchIndex {
            segment_seq: seg_seq,
            start_seq,
            count: count_u32,
            file_offset: offset,
        });
        expected_next = Some(next);
        offset += frame_total;
    }

    if truncated_tail {
        file.set_len(offset)?;
        if fsync {
            file.sync_data()?;
        }
        stats.torn_tails_truncated.fetch_add(1, Ordering::Relaxed);
    }
    Ok((batches, first_start, expected_next, offset))
}

fn encode_snapshot_frame(
    next_seq_no: SeqNo,
    snapshot: &EncodedSnapshot,
) -> Result<Vec<u8>, ActorPersistenceError> {
    let m = snapshot.manifest.as_bytes();
    if m.contains(&0) {
        return Err(ActorPersistenceError::Encoding(
            "snapshot manifest contains NUL byte".into(),
        ));
    }
    let m_len = u32::try_from(m.len())
        .map_err(|_| ActorPersistenceError::Overflow("snapshot manifest too long".into()))?;
    let p_len = u32::try_from(snapshot.payload.len())
        .map_err(|_| ActorPersistenceError::Overflow("snapshot payload too long".into()))?;
    let mut body = Vec::with_capacity(18 + m.len() + snapshot.payload.len());
    body.extend_from_slice(&next_seq_no.as_u64().to_le_bytes());
    body.extend_from_slice(&snapshot.schema_version.as_u16().to_le_bytes());
    body.extend_from_slice(&m_len.to_le_bytes());
    body.extend_from_slice(m);
    body.extend_from_slice(&p_len.to_le_bytes());
    body.extend_from_slice(&snapshot.payload);
    frame_bytes(SNAP_MAGIC, &body)
}

fn read_snapshot_file(path: &Path) -> Result<Option<StoredSnapshot>, ActorPersistenceError> {
    if !path.exists() {
        return Ok(None);
    }
    let bytes = fs::read(path)?;
    let body = verify_exact_frame(SNAP_MAGIC, &bytes).map_err(|msg| {
        ActorPersistenceError::CorruptSnapshot(format!("{}: {msg}", path.display()))
    })?;
    let mut cur = 0usize;
    let next_seq = read_u64(body, &mut cur)
        .ok_or_else(|| ActorPersistenceError::CorruptSnapshot("truncated next_seq_no".into()))?;
    let ver = read_u16(body, &mut cur)
        .ok_or_else(|| ActorPersistenceError::CorruptSnapshot("truncated schema_version".into()))?;
    let m_len = read_u32(body, &mut cur)
        .ok_or_else(|| ActorPersistenceError::CorruptSnapshot("truncated manifest_len".into()))?
        as usize;
    let m_bytes = read_slice(body, &mut cur, m_len)
        .ok_or_else(|| ActorPersistenceError::CorruptSnapshot("truncated manifest".into()))?;
    if m_bytes.contains(&0) {
        return Err(ActorPersistenceError::CorruptSnapshot(
            "manifest contains NUL byte".into(),
        ));
    }
    let manifest = std::str::from_utf8(m_bytes)
        .map_err(|e| ActorPersistenceError::CorruptSnapshot(format!("invalid utf8 manifest: {e}")))?
        .to_owned();
    let p_len = read_u32(body, &mut cur)
        .ok_or_else(|| ActorPersistenceError::CorruptSnapshot("truncated payload_len".into()))?
        as usize;
    let payload = read_slice(body, &mut cur, p_len)
        .ok_or_else(|| ActorPersistenceError::CorruptSnapshot("truncated payload".into()))?
        .to_vec();
    if cur != body.len() {
        return Err(ActorPersistenceError::CorruptSnapshot(
            "trailing bytes in snapshot.dat".into(),
        ));
    }
    Ok(Some(StoredSnapshot {
        next_seq_no: SeqNo::new(next_seq),
        snapshot: EncodedSnapshot {
            manifest: std::borrow::Cow::Owned(manifest),
            schema_version: SchemaVersion::new(ver),
            payload,
        },
    }))
}

fn verify_exact_frame<'a>(magic: &[u8; 8], bytes: &'a [u8]) -> Result<&'a [u8], &'static str> {
    if bytes.len() < HEADER_LEN {
        return Err("truncated header");
    }
    if &bytes[0..8] != magic {
        return Err("magic mismatch");
    }
    let body_len = u32::from_le_bytes(bytes[8..12].try_into().unwrap()) as usize;
    if body_len > MAX_FRAME_BODY_BYTES {
        return Err("body_len exceeds cap");
    }
    if bytes.len() != HEADER_LEN + body_len {
        return Err("length mismatch");
    }
    let expected_crc = u64::from_le_bytes(bytes[12..20].try_into().unwrap());
    let body = &bytes[HEADER_LEN..];
    if xxh3_64(body) != expected_crc {
        return Err("checksum mismatch");
    }
    Ok(body)
}

fn write_atomic_file(
    tmp_path: &Path,
    dest_path: &Path,
    bytes: &[u8],
    fsync: bool,
) -> Result<(), ActorPersistenceError> {
    let mut tmp = File::create(tmp_path)?;
    tmp.write_all(bytes)?;
    if fsync {
        tmp.sync_all()?;
    }
    drop(tmp);
    fs::rename(tmp_path, dest_path)?;
    if let Some(parent) = dest_path.parent() {
        sync_dir_if(parent, fsync)?;
    }
    Ok(())
}

fn sync_dir_if(path: &Path, fsync: bool) -> Result<(), ActorPersistenceError> {
    if !fsync {
        return Ok(());
    }
    let dir = File::open(path)?;
    dir.sync_all()?;
    Ok(())
}

fn read_u16(buf: &[u8], cur: &mut usize) -> Option<u16> {
    let end = cur.checked_add(2)?;
    let slice = buf.get(*cur..end)?;
    *cur = end;
    Some(u16::from_le_bytes(slice.try_into().ok()?))
}

fn read_u32(buf: &[u8], cur: &mut usize) -> Option<u32> {
    let end = cur.checked_add(4)?;
    let slice = buf.get(*cur..end)?;
    *cur = end;
    Some(u32::from_le_bytes(slice.try_into().ok()?))
}

fn read_u64(buf: &[u8], cur: &mut usize) -> Option<u64> {
    let end = cur.checked_add(8)?;
    let slice = buf.get(*cur..end)?;
    *cur = end;
    Some(u64::from_le_bytes(slice.try_into().ok()?))
}

fn read_slice<'a>(buf: &'a [u8], cur: &mut usize, len: usize) -> Option<&'a [u8]> {
    let end = cur.checked_add(len)?;
    let slice = buf.get(*cur..end)?;
    *cur = end;
    Some(slice)
}


// ---------------------------------------------------------------------------
// Shared node-level WAL helpers (HKVASW01 + HKVAGF01 gc_floor.bin)
// ---------------------------------------------------------------------------

fn dir_has_per_stream_wal_files(streams_root: &Path) -> Result<bool, ActorPersistenceError> {
    let entries = match fs::read_dir(streams_root) {
        Ok(e) => e,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(e.into()),
    };
    for bucket in entries {
        let bucket = bucket?;
        let bpath = bucket.path();
        let bmeta = fs::symlink_metadata(&bpath)?;
        if !bmeta.file_type().is_dir() {
            continue;
        }
        for slot in fs::read_dir(&bpath)? {
            let slot = slot?;
            let spath = slot.path();
            let smeta = fs::symlink_metadata(&spath)?;
            if !smeta.file_type().is_dir() {
                continue;
            }
            for item in fs::read_dir(&spath)? {
                let item = item?;
                if let Some(name) = item.file_name().to_str() {
                    if name.starts_with("wal_") && name.ends_with(".log") {
                        return Ok(true);
                    }
                }
            }
        }
    }
    Ok(false)
}

fn write_gc_floor_atomic(
    shared_dir: &Path,
    floor: &SharedGcFloor,
    fsync: bool,
) -> Result<(), ActorPersistenceError> {
    let count = u32::try_from(floor.stream_floors.len())
        .map_err(|_| ActorPersistenceError::Overflow("gc_floor stream count overflow".into()))?;
    let mut body = Vec::with_capacity(12 + floor.stream_floors.len() * 32);
    body.extend_from_slice(&floor.min_retained_segment.to_le_bytes());
    body.extend_from_slice(&count.to_le_bytes());
    for ((etype, eid), &seq) in &floor.stream_floors {
        let tb = etype.as_bytes();
        let eb = eid.as_bytes();
        let tl = u32::try_from(tb.len())
            .map_err(|_| ActorPersistenceError::Overflow("gc_floor entity_type overflow".into()))?;
        let el = u32::try_from(eb.len())
            .map_err(|_| ActorPersistenceError::Overflow("gc_floor entity_id overflow".into()))?;
        body.extend_from_slice(&tl.to_le_bytes());
        body.extend_from_slice(tb);
        body.extend_from_slice(&el.to_le_bytes());
        body.extend_from_slice(eb);
        body.extend_from_slice(&seq.to_le_bytes());
    }
    let frame = frame_bytes(GC_FLOOR_MAGIC, &body)?;
    let tmp = shared_dir.join(format!("{GC_FLOOR_FILE_NAME}.tmp"));
    let dest = shared_dir.join(GC_FLOOR_FILE_NAME);
    write_atomic_file(&tmp, &dest, &frame, fsync)
}

pub(crate) fn decode_gc_floor_bytes(bytes: &[u8]) -> Result<(u64, BTreeMap<(String, String), u64>), ActorPersistenceError> {
    let body = verify_exact_frame(GC_FLOOR_MAGIC, bytes)
        .map_err(|msg| ActorPersistenceError::CorruptWal(format!("gc_floor.bin: {msg}")))?;
    let mut cur = 0usize;
    let min_retained_segment = read_u64(body, &mut cur)
        .ok_or_else(|| ActorPersistenceError::CorruptWal("truncated gc_floor min_seg".into()))?;
    let count = read_u32(body, &mut cur)
        .ok_or_else(|| ActorPersistenceError::CorruptWal("truncated gc_floor count".into()))?;
    let mut floors = BTreeMap::new();
    for _ in 0..count {
        let t_len = read_u32(body, &mut cur)
            .ok_or_else(|| ActorPersistenceError::CorruptWal("truncated gc_floor t_len".into()))?
            as usize;
        let t_bytes = read_slice(body, &mut cur, t_len)
            .ok_or_else(|| ActorPersistenceError::CorruptWal("truncated gc_floor type".into()))?;
        let e_len = read_u32(body, &mut cur)
            .ok_or_else(|| ActorPersistenceError::CorruptWal("truncated gc_floor e_len".into()))?
            as usize;
        let e_bytes = read_slice(body, &mut cur, e_len)
            .ok_or_else(|| ActorPersistenceError::CorruptWal("truncated gc_floor id".into()))?;
        let seq = read_u64(body, &mut cur)
            .ok_or_else(|| ActorPersistenceError::CorruptWal("truncated gc_floor seq".into()))?;
        let etype = std::str::from_utf8(t_bytes)
            .map_err(|e| ActorPersistenceError::CorruptWal(format!("gc_floor utf8 type: {e}")))?;
        let eid = std::str::from_utf8(e_bytes)
            .map_err(|e| ActorPersistenceError::CorruptWal(format!("gc_floor utf8 id: {e}")))?;
        PersistenceId::new(etype, eid)
            .map_err(|e| ActorPersistenceError::CorruptIdentity(format!("gc_floor id: {e}")))?;
        if floors.insert((etype.to_owned(), eid.to_owned()), seq).is_some() {
            return Err(ActorPersistenceError::CorruptIdentity(format!(
                "duplicate stream {etype}/{eid} in gc_floor.bin"
            )));
        }
    }
    if cur != body.len() {
        return Err(ActorPersistenceError::CorruptWal(
            "trailing bytes in gc_floor.bin".into(),
        ));
    }
    Ok((min_retained_segment, floors))
}

fn encode_shared_batch_frame(
    regs: &[(u32, PersistenceId)],
    appends: &[(u32, u64, &[EncodedEvent])],
) -> Result<Vec<u8>, ActorPersistenceError> {
    let total_records = regs
        .len()
        .checked_add(appends.len())
        .ok_or_else(|| ActorPersistenceError::Overflow("shared batch record count overflow".into()))?;
    let record_count = u32::try_from(total_records)
        .map_err(|_| ActorPersistenceError::Overflow("shared batch record count > u32".into()))?;
    if record_count == 0 {
        return Err(ActorPersistenceError::Encoding(
            "empty shared WAL batch frame".into(),
        ));
    }
    let mut body = Vec::with_capacity(64 + appends.len() * 64);
    body.push(SHARED_BATCH_BODY_VERSION);
    body.extend_from_slice(&record_count.to_le_bytes());
    for (slot_id, id) in regs {
        let tb = id.entity_type().as_bytes();
        let eb = id.entity_id().as_bytes();
        let tl = u32::try_from(tb.len())
            .map_err(|_| ActorPersistenceError::Overflow("entity_type too long".into()))?;
        let el = u32::try_from(eb.len())
            .map_err(|_| ActorPersistenceError::Overflow("entity_id too long".into()))?;
        body.push(SHARED_RECORD_REGISTER_STREAM);
        body.extend_from_slice(&slot_id.to_le_bytes());
        body.extend_from_slice(&tl.to_le_bytes());
        body.extend_from_slice(tb);
        body.extend_from_slice(&el.to_le_bytes());
        body.extend_from_slice(eb);
    }
    for (slot_id, start_seq, events) in appends {
        let ev_count = u32::try_from(events.len())
            .map_err(|_| ActorPersistenceError::Overflow("event count > u32".into()))?;
        if ev_count == 0 {
            return Err(ActorPersistenceError::Encoding(
                "zero-event shared AppendEvents record".into(),
            ));
        }
        body.push(SHARED_RECORD_APPEND_EVENTS);
        body.extend_from_slice(&slot_id.to_le_bytes());
        body.extend_from_slice(&start_seq.to_le_bytes());
        body.extend_from_slice(&ev_count.to_le_bytes());
        for ev in *events {
            let m = ev.manifest.as_bytes();
            if m.contains(&0) {
                return Err(ActorPersistenceError::Encoding(
                    "event manifest contains NUL byte".into(),
                ));
            }
            let ml = u32::try_from(m.len())
                .map_err(|_| ActorPersistenceError::Overflow("manifest too long".into()))?;
            let pl = u32::try_from(ev.payload.len())
                .map_err(|_| ActorPersistenceError::Overflow("payload too long".into()))?;
            body.extend_from_slice(&ev.schema_version.as_u16().to_le_bytes());
            body.extend_from_slice(&ml.to_le_bytes());
            body.extend_from_slice(m);
            body.extend_from_slice(&pl.to_le_bytes());
            body.extend_from_slice(&ev.payload);
        }
    }
    frame_bytes(SHARED_WAL_MAGIC, &body)
}

pub(crate) type DecodedSharedBatch = (
    Vec<(u32, PersistenceId)>,
    Vec<(u32, u64, Vec<EncodedEvent>)>,
);

pub(crate) fn decode_shared_batch_body(body: &[u8]) -> Result<DecodedSharedBatch, ActorPersistenceError> {
    if body.is_empty() {
        return Err(ActorPersistenceError::CorruptWal(
            "zero-length shared WAL batch body".into(),
        ));
    }
    let mut cur = 0usize;
    let ver = *body
        .get(cur)
        .ok_or_else(|| ActorPersistenceError::CorruptWal("truncated shared batch version".into()))?;
    cur += 1;
    if ver != SHARED_BATCH_BODY_VERSION {
        return Err(ActorPersistenceError::CorruptWal(format!(
            "unsupported shared WAL batch version {ver}"
        )));
    }
    let record_count = read_u32(body, &mut cur)
        .ok_or_else(|| ActorPersistenceError::CorruptWal("truncated record_count".into()))?;
    if record_count == 0 {
        return Err(ActorPersistenceError::CorruptWal(
            "zero-record shared WAL batch".into(),
        ));
    }
    let mut regs = Vec::new();
    let mut appends = Vec::new();
    for _ in 0..record_count {
        let tag = *body
            .get(cur)
            .ok_or_else(|| ActorPersistenceError::CorruptWal("truncated record tag".into()))?;
        cur += 1;
        match tag {
            SHARED_RECORD_REGISTER_STREAM => {
                let slot_id = read_u32(body, &mut cur)
                    .ok_or_else(|| ActorPersistenceError::CorruptWal("truncated reg slot_id".into()))?;
                let tl = read_u32(body, &mut cur)
                    .ok_or_else(|| ActorPersistenceError::CorruptWal("truncated reg type_len".into()))?
                    as usize;
                let tb = read_slice(body, &mut cur, tl)
                    .ok_or_else(|| ActorPersistenceError::CorruptWal("truncated reg entity_type".into()))?;
                let el = read_u32(body, &mut cur)
                    .ok_or_else(|| ActorPersistenceError::CorruptWal("truncated reg id_len".into()))?
                    as usize;
                let eb = read_slice(body, &mut cur, el)
                    .ok_or_else(|| ActorPersistenceError::CorruptWal("truncated reg entity_id".into()))?;
                let etype = std::str::from_utf8(tb).map_err(|e| {
                    ActorPersistenceError::CorruptIdentity(format!("invalid utf8 type: {e}"))
                })?;
                let eid = std::str::from_utf8(eb).map_err(|e| {
                    ActorPersistenceError::CorruptIdentity(format!("invalid utf8 id: {e}"))
                })?;
                let pid = PersistenceId::new(etype, eid)
                    .map_err(|e| ActorPersistenceError::CorruptIdentity(e.to_string()))?;
                regs.push((slot_id, pid));
            }
            SHARED_RECORD_APPEND_EVENTS => {
                let slot_id = read_u32(body, &mut cur)
                    .ok_or_else(|| ActorPersistenceError::CorruptWal("truncated append slot_id".into()))?;
                let start_seq = read_u64(body, &mut cur)
                    .ok_or_else(|| ActorPersistenceError::CorruptWal("truncated append start_seq".into()))?;
                let ev_count = read_u32(body, &mut cur)
                    .ok_or_else(|| ActorPersistenceError::CorruptWal("truncated append event_count".into()))?;
                if ev_count == 0 {
                    return Err(ActorPersistenceError::CorruptWal(
                        "zero-event shared AppendEvents record".into(),
                    ));
                }
                let mut events = Vec::with_capacity((ev_count as usize).min(1024));
                for _ in 0..ev_count {
                    let ev_ver = read_u16(body, &mut cur).ok_or_else(|| {
                        ActorPersistenceError::CorruptWal("truncated schema_version".into())
                    })?;
                    let ml = read_u32(body, &mut cur).ok_or_else(|| {
                        ActorPersistenceError::CorruptWal("truncated manifest_len".into())
                    })? as usize;
                    let mb = read_slice(body, &mut cur, ml).ok_or_else(|| {
                        ActorPersistenceError::CorruptWal("truncated manifest".into())
                    })?;
                    if mb.contains(&0) {
                        return Err(ActorPersistenceError::CorruptWal(
                            "manifest contains NUL byte".into(),
                        ));
                    }
                    let manifest = std::str::from_utf8(mb)
                        .map_err(|e| {
                            ActorPersistenceError::CorruptWal(format!("invalid utf8 manifest: {e}"))
                        })?
                        .to_owned();
                    let pl = read_u32(body, &mut cur).ok_or_else(|| {
                        ActorPersistenceError::CorruptWal("truncated payload_len".into())
                    })? as usize;
                    let payload = read_slice(body, &mut cur, pl)
                        .ok_or_else(|| ActorPersistenceError::CorruptWal("truncated payload".into()))?
                        .to_vec();
                    events.push(EncodedEvent {
                        manifest: std::borrow::Cow::Owned(manifest),
                        schema_version: SchemaVersion::new(ev_ver),
                        payload,
                    });
                }
                appends.push((slot_id, start_seq, events));
            }
            other => {
                return Err(ActorPersistenceError::CorruptWal(format!(
                    "unknown shared WAL record tag {other}"
                )));
            }
        }
    }
    if cur != body.len() {
        return Err(ActorPersistenceError::CorruptWal(
            "trailing bytes in shared WAL batch frame".into(),
        ));
    }
    Ok((regs, appends))
}

fn read_shared_batch_frame(file: &mut File) -> Result<DecodedSharedBatch, ActorPersistenceError> {
    let mut header = [0u8; HEADER_LEN];
    file.read_exact(&mut header)
        .map_err(|e| ActorPersistenceError::CorruptWal(format!("read shared header: {e}")))?;
    if &header[0..8] != SHARED_WAL_MAGIC {
        return Err(ActorPersistenceError::CorruptWal(
            "bad shared WAL magic".into(),
        ));
    }
    let body_len = u32::from_le_bytes(header[8..12].try_into().unwrap()) as usize;
    if body_len == 0 || body_len > MAX_FRAME_BODY_BYTES {
        return Err(ActorPersistenceError::CorruptWal(
            "shared WAL frame body_len out of range".into(),
        ));
    }
    let expected_crc = u64::from_le_bytes(header[12..20].try_into().unwrap());
    let mut body = vec![0u8; body_len];
    file.read_exact(&mut body)
        .map_err(|e| ActorPersistenceError::CorruptWal(format!("read shared body: {e}")))?;
    if xxh3_64(&body) != expected_crc {
        return Err(ActorPersistenceError::CorruptWal(
            "shared WAL frame checksum mismatch".into(),
        ));
    }
    decode_shared_batch_body(&body)
}

fn recover_shared_wal_root(
    root: &Path,
    shared_dir: &Path,
    streams_root: &Path,
    fsync: bool,
    checkpoint_engine: &ActorCheckpointEngine,
    stats: &ActorWalStats,
) -> Result<(HashMap<PersistenceId, Arc<Mutex<StreamEntry>>>, SharedLogState), ActorPersistenceError> {
    // 1. Scan shared_wal/ strictly with symlink_metadata.
    let mut wal_files: Vec<(u64, PathBuf)> = Vec::new();
    let mut gc_floor_path: Option<PathBuf> = None;
    for item in fs::read_dir(shared_dir)? {
        let item = item?;
        let path = item.path();
        let meta = fs::symlink_metadata(&path)?;
        let raw_name = item.file_name();
        let Some(name) = raw_name.to_str() else {
            return Err(ActorPersistenceError::CorruptWal(format!(
                "non-UTF-8 entry in {}",
                shared_dir.display()
            )));
        };
        if meta.file_type().is_symlink() {
            return Err(ActorPersistenceError::CorruptWal(format!(
                "symlink entry '{name}' in {}",
                shared_dir.display()
            )));
        }
        if !meta.file_type().is_file() {
            return Err(ActorPersistenceError::CorruptWal(format!(
                "unexpected non-file entry '{name}' in {}",
                shared_dir.display()
            )));
        }
        if name == GC_FLOOR_FILE_NAME {
            gc_floor_path = Some(path);
            continue;
        }
        if name == format!("{GC_FLOOR_FILE_NAME}.tmp") {
            let _ = fs::remove_file(&path);
            stats.orphan_tmps_removed.fetch_add(1, Ordering::Relaxed);
            continue;
        }
        if let Some(seg) = parse_wal_segment_file_name(name) {
            wal_files.push((seg, path));
        } else {
            return Err(ActorPersistenceError::CorruptWal(format!(
                "unexpected file '{name}' in {}",
                shared_dir.display()
            )));
        }
    }
    wal_files.sort_by_key(|(seg, _)| *seg);

    // 2. Read optional gc_floor.bin.
    let (min_retained_segment, raw_floors) = if let Some(fp) = gc_floor_path {
        let bytes = fs::read(&fp)?;
        decode_gc_floor_bytes(&bytes)?
    } else {
        (0u64, BTreeMap::new())
    };
    let mut stream_gc_floors: HashMap<PersistenceId, u64> = HashMap::new();
    for ((etype, eid), seq) in raw_floors {
        let pid = PersistenceId::new(&etype, &eid)
            .map_err(|e| ActorPersistenceError::CorruptIdentity(e.to_string()))?;
        stream_gc_floors.insert(pid, seq);
    }

    // 3. Enforce contiguous segment sequence starting at min_retained_segment.
    if let Some(&(first_seg, _)) = wal_files.first() {
        if first_seg != min_retained_segment {
            return Err(ActorPersistenceError::CorruptWal(format!(
                "shared WAL segment gap at start: expected {min_retained_segment}, found {first_seg}"
            )));
        }
        for window in wal_files.windows(2) {
            let exp = window[0].0.checked_add(1).ok_or_else(|| {
                ActorPersistenceError::CorruptWal("shared WAL segment seq overflow".into())
            })?;
            if window[1].0 != exp {
                return Err(ActorPersistenceError::CorruptWal(format!(
                    "shared WAL segment gap: expected {exp}, found {}",
                    window[1].0
                )));
            }
        }
    }

    // 4. Discover existing snapshot stream directories under streams/<bucket>/<slot>/.
    let mut stream_dirs: HashMap<
        PersistenceId,
        (PathBuf, bool, Option<StoredSnapshot>, Option<Arc<TieredSstKvs>>),
    > = HashMap::new();
    for bucket_entry in fs::read_dir(streams_root)? {
        let bucket_entry = bucket_entry?;
        let bucket_path = bucket_entry.path();
        let bmeta = fs::symlink_metadata(&bucket_path)?;
        let raw_b = bucket_entry.file_name();
        let Some(bname) = raw_b.to_str() else {
            return Err(ActorPersistenceError::CorruptIdentity(format!(
                "non-UTF-8 bucket in {}",
                streams_root.display()
            )));
        };
        if bmeta.file_type().is_symlink() || !bmeta.file_type().is_dir() {
            return Err(ActorPersistenceError::CorruptIdentity(format!(
                "unexpected bucket entry '{bname}' in {}",
                streams_root.display()
            )));
        }
        for slot_entry in fs::read_dir(&bucket_path)? {
            let slot_entry = slot_entry?;
            let slot_path = slot_entry.path();
            let smeta = fs::symlink_metadata(&slot_path)?;
            let raw_s = slot_entry.file_name();
            let Some(sname) = raw_s.to_str() else {
                return Err(ActorPersistenceError::CorruptIdentity(format!(
                    "non-UTF-8 slot in {}",
                    bucket_path.display()
                )));
            };
            if smeta.file_type().is_symlink() || !smeta.file_type().is_dir() {
                return Err(ActorPersistenceError::CorruptIdentity(format!(
                    "unexpected slot entry '{sname}' in {}",
                    bucket_path.display()
                )));
            }
            let mut has_id = false;
            let mut has_snap = false;
            let mut has_sst_kvs = false;
            for item in fs::read_dir(&slot_path)? {
                let item = item?;
                let ipath = item.path();
                let imeta = fs::symlink_metadata(&ipath)?;
                let raw_i = item.file_name();
                let Some(iname) = raw_i.to_str() else {
                    return Err(ActorPersistenceError::CorruptIdentity(format!(
                        "non-UTF-8 entry in {}",
                        slot_path.display()
                    )));
                };
                if imeta.file_type().is_symlink() {
                    return Err(ActorPersistenceError::CorruptIdentity(format!(
                        "unexpected symlink '{iname}' in {}",
                        slot_path.display()
                    )));
                }
                if iname == SST_KVS_DIR_NAME {
                    if !imeta.file_type().is_dir() {
                        return Err(ActorPersistenceError::CorruptSnapshot(format!(
                            "{SST_KVS_DIR_NAME} is not a directory in {}",
                            slot_path.display()
                        )));
                    }
                    has_sst_kvs = true;
                    continue;
                }
                if !imeta.file_type().is_file() {
                    return Err(ActorPersistenceError::CorruptIdentity(format!(
                        "unexpected non-file '{iname}' in {}",
                        slot_path.display()
                    )));
                }
                if iname == ID_FILE_NAME {
                    has_id = true;
                } else if iname == SNAP_FILE_NAME {
                    has_snap = true;
                } else if iname.ends_with(".tmp") {
                    let _ = fs::remove_file(&ipath);
                    stats.orphan_tmps_removed.fetch_add(1, Ordering::Relaxed);
                } else {
                    return Err(ActorPersistenceError::CorruptWal(format!(
                        "unexpected file '{iname}' in shared-WAL stream dir {}",
                        slot_path.display()
                    )));
                }
            }
            if has_snap && has_sst_kvs {
                return Err(ActorPersistenceError::CorruptSnapshot(format!(
                    "mixed snapshot.dat and sst_kvs/ in {}",
                    slot_path.display()
                )));
            }
            if !has_id {
                if has_snap || has_sst_kvs {
                    return Err(ActorPersistenceError::CorruptIdentity(format!(
                        "stream dir {} lacks id.bin",
                        slot_path.display()
                    )));
                }
                continue;
            }
            let id = read_identity_file(&slot_path.join(ID_FILE_NAME))?;
            if stream_dirs.contains_key(&id) {
                return Err(ActorPersistenceError::CorruptIdentity(format!(
                    "duplicate stream directory for {id}"
                )));
            }
            if has_snap && checkpoint_engine.is_tiered_sst_kvs() {
                return Err(ActorPersistenceError::CorruptSnapshot(format!(
                    "refusing to open TieredSstKvs on existing AtomicSnapshot stream {}",
                    slot_path.display()
                )));
            }
            let snap = if has_snap {
                read_snapshot_file(&slot_path.join(SNAP_FILE_NAME))?
            } else {
                None
            };
            let kvs_opt = if has_sst_kvs {
                let kvs = TieredSstKvs::open(
                    checkpoint_engine.sst_config_for(slot_path.join(SST_KVS_DIR_NAME), fsync),
                )
                .map_err(map_sst_err)?;
                let st = kvs.stats();
                stats
                    .torn_tails_truncated
                    .fetch_add(st.torn_tails_truncated, Ordering::Relaxed);
                stats
                    .orphan_tmps_removed
                    .fetch_add(st.orphan_tmps_removed, Ordering::Relaxed);
                Some(Arc::new(kvs))
            } else {
                None
            };
            stream_dirs.insert(id, (slot_path, has_snap || has_sst_kvs, snap, kvs_opt));
        }
    }

    // 5. Replay all shared WAL segments in ascending order.
    let mut id_to_slot: HashMap<PersistenceId, u32> = HashMap::new();
    let mut slot_to_id: HashMap<u32, PersistenceId> = HashMap::new();
    let mut next_slot_id = 0u32;
    let mut registered_in_active_seg: HashSet<u32> = HashSet::new();
    let mut seg_stream_ends: BTreeMap<u64, HashMap<PersistenceId, u64>> = BTreeMap::new();
    let mut stream_batches: HashMap<PersistenceId, Vec<WalBatchIndex>> = HashMap::new();
    let mut stream_heads: HashMap<PersistenceId, u64> = stream_gc_floors.clone();
    let mut active_segment = min_retained_segment;
    let mut active_wal_len = 0u64;

    for (idx, (seg_seq, seg_path)) in wal_files.iter().enumerate() {
        let is_newest = idx + 1 == wal_files.len();
        let mut file = OpenOptions::new()
            .read(true)
            .write(is_newest)
            .open(seg_path)?;
        let total_len = file.metadata()?.len();
        let mut offset = 0u64;
        let mut truncated_tail = false;
        let mut seg_regs: HashSet<u32> = HashSet::new();
        let seg_ends = seg_stream_ends.entry(*seg_seq).or_default();

        while offset < total_len {
            let remaining = total_len - offset;
            if remaining < HEADER_LEN as u64 {
                let mut prefix = vec![0u8; remaining as usize];
                file.seek(SeekFrom::Start(offset))?;
                file.read_exact(&mut prefix)?;
                let mlen = prefix.len().min(SHARED_WAL_MAGIC.len());
                if is_newest && prefix[..mlen] == SHARED_WAL_MAGIC[..mlen] {
                    truncated_tail = true;
                    break;
                }
                return Err(ActorPersistenceError::CorruptWal(format!(
                    "corrupt trailing header (is_newest={is_newest}) at offset {offset} in {}",
                    seg_path.display()
                )));
            }
            let mut header = [0u8; HEADER_LEN];
            file.seek(SeekFrom::Start(offset))?;
            file.read_exact(&mut header)?;
            if &header[0..8] != SHARED_WAL_MAGIC {
                return Err(ActorPersistenceError::CorruptWal(format!(
                    "bad shared WAL magic at offset {offset} in {}",
                    seg_path.display()
                )));
            }
            let body_len = u32::from_le_bytes(header[8..12].try_into().unwrap()) as usize;
            if body_len == 0 || body_len > MAX_FRAME_BODY_BYTES {
                return Err(ActorPersistenceError::CorruptWal(format!(
                    "invalid shared WAL frame body_len ({body_len}) at offset {offset} in {}",
                    seg_path.display()
                )));
            }
            let frame_total = HEADER_LEN as u64 + body_len as u64;
            if remaining < frame_total {
                if is_newest {
                    truncated_tail = true;
                    break;
                }
                return Err(ActorPersistenceError::CorruptWal(format!(
                    "truncated frame in sealed shared WAL segment at offset {offset} in {}",
                    seg_path.display()
                )));
            }
            let expected_crc = u64::from_le_bytes(header[12..20].try_into().unwrap());
            let mut body = vec![0u8; body_len];
            file.read_exact(&mut body)?;
            if xxh3_64(&body) != expected_crc {
                return Err(ActorPersistenceError::CorruptWal(format!(
                    "shared WAL checksum mismatch at offset {offset} in {}",
                    seg_path.display()
                )));
            }
            let (regs, appends) = decode_shared_batch_body(&body)?;
            for (slot_id, pid) in regs {
                if let Some(existing_id) = slot_to_id.get(&slot_id) {
                    if existing_id != &pid {
                        return Err(ActorPersistenceError::CorruptIdentity(format!(
                            "conflicting slot_id {slot_id} registration: {existing_id} vs {pid}"
                        )));
                    }
                } else if let Some(existing_slot) = id_to_slot.get(&pid) {
                    if *existing_slot != slot_id {
                        return Err(ActorPersistenceError::CorruptIdentity(format!(
                            "conflicting PersistenceId {pid} slot: {existing_slot} vs {slot_id}"
                        )));
                    }
                } else {
                    slot_to_id.insert(slot_id, pid.clone());
                    id_to_slot.insert(pid, slot_id);
                }
                next_slot_id = next_slot_id.max(slot_id.saturating_add(1));
                seg_regs.insert(slot_id);
            }
            for (slot_id, start_seq, events) in appends {
                let Some(pid) = slot_to_id.get(&slot_id).cloned() else {
                    return Err(ActorPersistenceError::CorruptIdentity(format!(
                        "unregistered slot_id {slot_id} referenced in {}",
                        seg_path.display()
                    )));
                };
                let expected = stream_heads.get(&pid).copied().unwrap_or(0);
                if start_seq != expected {
                    return Err(ActorPersistenceError::CorruptWal(format!(
                        "shared WAL seq mismatch for {pid}: expected {expected}, got {start_seq}"
                    )));
                }
                let count_u32 = events.len() as u32;
                let end_seq = start_seq.checked_add(u64::from(count_u32)).ok_or_else(|| {
                    ActorPersistenceError::CorruptWal("shared WAL seq overflow".into())
                })?;
                stream_heads.insert(pid.clone(), end_seq);
                let end_slot = seg_ends.entry(pid.clone()).or_insert(0);
                *end_slot = (*end_slot).max(end_seq);
                stream_batches
                    .entry(pid)
                    .or_default()
                    .push(WalBatchIndex {
                        segment_seq: *seg_seq,
                        start_seq,
                        count: count_u32,
                        file_offset: offset,
                    });
            }
            offset += frame_total;
        }

        if truncated_tail {
            file.set_len(offset)?;
            if fsync {
                file.sync_data()?;
            }
            stats.torn_tails_truncated.fetch_add(1, Ordering::Relaxed);
        }
        if is_newest {
            active_segment = *seg_seq;
            active_wal_len = offset;
            registered_in_active_seg = seg_regs;
        }
    }

    // 6. Reconcile snapshots against recovered WAL heads and build StreamEntry map.
    let mut all_ids: HashSet<PersistenceId> = HashSet::new();
    for id in stream_dirs.keys() {
        all_ids.insert(id.clone());
    }
    for id in stream_heads.keys() {
        all_ids.insert(id.clone());
    }
    let mut streams: HashMap<PersistenceId, Arc<Mutex<StreamEntry>>> = HashMap::new();
    for id in all_ids {
        let head = stream_heads.get(&id).copied().unwrap_or(0);
        let floor = stream_gc_floors.get(&id).copied().unwrap_or(0);
        let batches = stream_batches.remove(&id).unwrap_or_default();
        let has_events = head > 0 || !batches.is_empty();
        let (dir, has_snapshot, uses_sst_kvs, sst_kvs) =
            if let Some((dir, _, snap_opt, kvs_opt)) = stream_dirs.remove(&id) {
                if let Some(kvs) = kvs_opt {
                    let m_seq = kvs.manifest().next_seq_no;
                    if has_events && m_seq > head {
                        return Err(ActorPersistenceError::CorruptSnapshot(format!(
                            "sst_kvs MANIFEST next_seq_no ({m_seq}) exceeds shared WAL head ({head}) for {id}"
                        )));
                    }
                    (dir, true, true, Some(kvs))
                } else if let Some(snap) = snap_opt {
                    if has_events && snap.next_seq_no.as_u64() > head {
                        return Err(ActorPersistenceError::CorruptSnapshot(format!(
                            "snapshot next_seq_no ({}) exceeds shared WAL head ({head}) for {id}",
                            snap.next_seq_no
                        )));
                    }
                    (dir, true, false, None)
                } else {
                    (dir, false, checkpoint_engine.is_tiered_sst_kvs(), None)
                }
            } else {
                let dir = allocate_stream_dir(root, &id, fsync)?;
                (dir, false, checkpoint_engine.is_tiered_sst_kvs(), None)
            };
        streams.insert(
            id,
            Arc::new(Mutex::new(StreamEntry {
                dir,
                next_seq_no: SeqNo::new(head),
                active_segment,
                active_wal_len: 0,
                active_file: None,
                compacted_up_to_seq_no: floor,
                has_meta: false,
                has_events,
                has_snapshot,
                uses_sst_kvs,
                sst_kvs,
                sst_last_committed: None,
                batches,
            })),
        );
    }

    Ok((
        streams,
        SharedLogState {
            dir: shared_dir.to_path_buf(),
            active_segment,
            active_wal_len,
            active_file: None,
            next_slot_id,
            id_to_slot,
            slot_to_id,
            registered_in_active_seg,
            seg_stream_ends,
            min_retained_segment,
            stream_gc_floors,
            poisoned: None,
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicU64 as Seq;

    static TMP_SEQ: Seq = Seq::new(0);

    fn temp_wal_dir(label: &str) -> PathBuf {
        let id = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "homekv-actor-wal-test-{}-{}-{id}",
            std::process::id(),
            label
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[tokio::test]
    async fn actor_wal_store_passes_tellus_official_persistence_contract() {
        let dir = temp_wal_dir("contract");
        let store = ActorWalStore::open(ActorWalConfig::new(&dir).with_fsync(false)).unwrap();
        tellus::persistence_tests::event_store_contract(store.clone()).await;
        tellus::persistence_tests::snapshot_store_contract(store.clone()).await;
        tellus::persistence_tests::snapshot_with_event_tail(store.clone(), store).await;
        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn actor_wal_store_segmented_rollover_torn_tail_and_fail_closed_matrix() {
        let dir = temp_wal_dir("segmented-matrix");
        let id = shard_persistence_id(1, 7);
        let sibling_id = shard_persistence_id(1, 8);
        let cfg = ActorWalConfig::new(&dir)
            .with_fsync(true)
            .with_segment_max_bytes(64);
        let store = ActorWalStore::open(cfg.clone()).unwrap();

        let mk_ev = |b: u8| EncodedEvent {
            manifest: ShardWalEvent::MANIFEST.into(),
            schema_version: SchemaVersion::new(1),
            payload: vec![b; 48],
        };
        let ev0 = mk_ev(1);
        let ev1 = mk_ev(2);
        let ev2 = mk_ev(3);

        // 3 appends with segment_max_bytes=64 roll across 3 segments: 0, 1, 2.
        store
            .append(&id, SeqNo::ZERO, vec![ev0.clone()])
            .await
            .unwrap();
        store
            .append(&id, SeqNo::new(1), vec![ev1.clone()])
            .await
            .unwrap();
        store
            .append(&id, SeqNo::new(2), vec![ev2.clone()])
            .await
            .unwrap();
        store
            .save(
                &id,
                SeqNo::new(2),
                EncodedSnapshot {
                    manifest: ShardDurableSnapshot::MANIFEST.into(),
                    schema_version: SchemaVersion::new(1),
                    payload: vec![9, 9],
                },
            )
            .await
            .unwrap();

        // Snapshot ahead of WAL head refused immediately.
        assert!(matches!(
            store
                .save(
                    &id,
                    SeqNo::new(9),
                    EncodedSnapshot {
                        manifest: ShardDurableSnapshot::MANIFEST.into(),
                        schema_version: SchemaVersion::new(1),
                        payload: vec![1],
                    },
                )
                .await,
            Err(ActorPersistenceError::CorruptSnapshot(_))
        ));

        // Sibling stream remains isolated and intact.
        store
            .append(&sibling_id, SeqNo::ZERO, vec![mk_ev(99)])
            .await
            .unwrap();

        let stream_dir = store.stream_dir(&id).unwrap();
        let sibling_dir = store.stream_dir(&sibling_id).unwrap();
        let seg0 = stream_dir.join(wal_segment_file_name(0));
        let seg2 = stream_dir.join(wal_segment_file_name(2));
        assert!(seg0.exists());
        assert!(stream_dir.join(wal_segment_file_name(1)).exists());
        assert!(seg2.exists());
        drop(store);

        // 1. Orphan tmp + torn tail on NEWEST segment -> cleaned & truncated with fsync.
        fs::write(stream_dir.join("snapshot.dat.tmp"), b"partial-tmp").unwrap();
        let mut seg2_bytes = fs::read(&seg2).unwrap();
        let seg2_good_len = seg2_bytes.len();
        seg2_bytes.extend_from_slice(&WAL_MAGIC[..5]);
        fs::write(&seg2, &seg2_bytes).unwrap();
        let recovered = ActorWalStore::open(cfg.clone()).unwrap();
        assert_eq!(recovered.stats().orphan_tmps_removed, 1);
        assert_eq!(recovered.stats().torn_tails_truncated, 1);
        assert_eq!(fs::metadata(&seg2).unwrap().len(), seg2_good_len as u64);
        let events = recovered
            .read(&id, SeqNo::ZERO, NonZeroUsize::new(10).unwrap())
            .await
            .unwrap();
        assert_eq!(events.len(), 3);
        assert_eq!(events[0].event, ev0);
        assert_eq!(events[1].event, ev1);
        assert_eq!(events[2].event, ev2);
        drop(recovered);

        // 2. Partial body on NEWEST segment -> truncated to valid prefix.
        let mut torn_body = fs::read(&seg2).unwrap();
        let extra = encode_wal_batch_frame(3, std::slice::from_ref(&ev0)).unwrap();
        torn_body.extend_from_slice(&extra[..extra.len() - 2]);
        fs::write(&seg2, &torn_body).unwrap();
        let recovered2 = ActorWalStore::open(cfg.clone()).unwrap();
        assert_eq!(recovered2.stats().torn_tails_truncated, 1);
        assert_eq!(
            recovered2
                .read(&id, SeqNo::ZERO, NonZeroUsize::new(10).unwrap())
                .await
                .unwrap()
                .len(),
            3
        );
        drop(recovered2);

        // 3. Torn tail in SEALED segment 0 -> MUST fail closed (R3)!
        let orig_seg0 = fs::read(&seg0).unwrap();
        let mut sealed_torn = orig_seg0.clone();
        sealed_torn.extend_from_slice(&WAL_MAGIC[..4]);
        fs::write(&seg0, &sealed_torn).unwrap();
        assert!(matches!(
            ActorWalStore::open(cfg.clone()),
            Err(ActorPersistenceError::CorruptWal(_))
        ));
        fs::write(&seg0, &orig_seg0).unwrap();

        // 4. Truncated acknowledged prefix (seg2 emptied) -> MUST fail closed (:trunc-acked)!
        let orig_seg2 = fs::read(&seg2).unwrap();
        fs::write(&seg2, b"").unwrap();
        assert!(matches!(
            ActorWalStore::open(cfg.clone()),
            Err(ActorPersistenceError::CorruptWal(_))
        ));
        fs::write(&seg2, &orig_seg2).unwrap();

        // 5. Bitflip in newest complete WAL frame -> fail closed.
        let mut flipped = orig_seg2.clone();
        let last = flipped.len() - 1;
        flipped[last] ^= 0x01;
        fs::write(&seg2, &flipped).unwrap();
        assert!(matches!(
            ActorWalStore::open(cfg.clone()),
            Err(ActorPersistenceError::CorruptWal(_))
        ));
        fs::write(&seg2, &orig_seg2).unwrap();

        // 6. Corrupt meta.bin -> fail closed.
        let meta_path = stream_dir.join(META_FILE_NAME);
        let orig_meta = fs::read(&meta_path).unwrap();
        let mut bad_meta = orig_meta.clone();
        bad_meta[HEADER_LEN] ^= 0x01;
        fs::write(&meta_path, &bad_meta).unwrap();
        assert!(matches!(
            ActorWalStore::open(cfg.clone()),
            Err(ActorPersistenceError::CorruptWal(_))
        ));
        fs::write(&meta_path, &orig_meta).unwrap();

        // 7. Corrupt snapshot.dat -> fail closed.
        let snap_path = stream_dir.join(SNAP_FILE_NAME);
        let orig_snap = fs::read(&snap_path).unwrap();
        let mut bad_snap = orig_snap.clone();
        let sl = bad_snap.len() - 1;
        bad_snap[sl] ^= 0x80;
        fs::write(&snap_path, &bad_snap).unwrap();
        assert!(matches!(
            ActorWalStore::open(cfg.clone()),
            Err(ActorPersistenceError::CorruptSnapshot(_))
        ));
        fs::write(&snap_path, &orig_snap).unwrap();

        // 8. Corrupt id.bin -> fail closed.
        let id_path = stream_dir.join(ID_FILE_NAME);
        let orig_id = fs::read(&id_path).unwrap();
        let mut bad_id = orig_id.clone();
        bad_id[0] ^= 0xFF;
        fs::write(&id_path, &bad_id).unwrap();
        assert!(matches!(
            ActorWalStore::open(cfg.clone()),
            Err(ActorPersistenceError::CorruptIdentity(_))
        ));
        fs::write(&id_path, &orig_id).unwrap();

        // 9. Compaction deletes sealed segments <= snapshot (seg0, seg1) cleanly.
        let reopened = ActorWalStore::open(cfg.clone()).unwrap();
        assert!(reopened.compact_before_snapshot(&id).unwrap());
        assert!(!seg0.exists());
        assert!(!stream_dir.join(wal_segment_file_name(1)).exists());
        assert!(seg2.exists());
        assert!(sibling_dir.join(wal_segment_file_name(0)).exists());
        drop(reopened);

        let after_compact = ActorWalStore::open(cfg).unwrap();
        let tail = after_compact
            .read(&id, SeqNo::new(2), NonZeroUsize::new(10).unwrap())
            .await
            .unwrap();
        assert_eq!(tail.len(), 1);
        assert_eq!(tail[0].event, ev2);
        assert_eq!(
            after_compact
                .read(&sibling_id, SeqNo::ZERO, NonZeroUsize::new(10).unwrap())
                .await
                .unwrap()
                .len(),
            1
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn actor_wal_store_concurrent_group_commit_and_fd_cache_integrity() {
        let dir = temp_wal_dir("group-commit");
        let cfg = ActorWalConfig::new(&dir)
            .with_fsync(true)
            .with_segment_max_bytes(256);
        let store = ActorWalStore::open(cfg.clone()).unwrap();

        let mut handles = Vec::new();
        for shard in 0u16..8 {
            let s = store.clone();
            handles.push(tokio::spawn(async move {
                let id = shard_persistence_id(1, shard);
                for seq in 0u64..12 {
                    let ev = EncodedEvent {
                        manifest: ShardWalEvent::MANIFEST.into(),
                        schema_version: SchemaVersion::new(1),
                        payload: vec![shard as u8; 40],
                    };
                    s.append(&id, SeqNo::new(seq), vec![ev]).await.unwrap();
                }
            }));
        }
        for h in handles {
            h.await.unwrap();
        }
        assert_eq!(store.stats().wal_appends, 8 * 12);
        assert_eq!(store.stats().wal_events_appended, 8 * 12);
        drop(store);

        let reopened = ActorWalStore::open(cfg).unwrap();
        for shard in 0u16..8 {
            let id = shard_persistence_id(1, shard);
            let events = reopened
                .read(&id, SeqNo::ZERO, NonZeroUsize::new(32).unwrap())
                .await
                .unwrap();
            assert_eq!(events.len(), 12);
            assert!(events.iter().all(|e| e.event.payload == vec![shard as u8; 40]));
        }
        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn ephemeral_memory_store_passes_tellus_official_persistence_contract() {
        let store = EphemeralMemoryStore::default();
        tellus::persistence_tests::event_store_contract(store.clone()).await;
        tellus::persistence_tests::snapshot_store_contract(store.clone()).await;
        tellus::persistence_tests::snapshot_with_event_tail(store.clone(), store).await;
    }

    #[tokio::test]
    async fn ephemeral_memory_store_bounds_retention_and_validates_edges() {
        let store = EphemeralMemoryStore::default();
        let id = shard_persistence_id(1, 3);
        let mk_ev = |b: u8| EncodedEvent {
            manifest: ShardWalEvent::MANIFEST.into(),
            schema_version: SchemaVersion::new(1),
            payload: vec![b; 16],
        };
        let mk_snap = || EncodedSnapshot {
            manifest: ShardDurableSnapshot::MANIFEST.into(),
            schema_version: SchemaVersion::new(1),
            payload: vec![1, 2, 3],
        };

        // Unknown stream empty append at ZERO succeeds without inserting; != ZERO conflicts.
        store.append(&id, SeqNo::ZERO, Vec::new()).await.unwrap();
        assert_eq!(store.retained_event_count(&id), 0);
        assert!(matches!(
            store.append(&id, SeqNo::new(1), Vec::new()).await,
            Err(AppendError::Conflict)
        ));

        // Append 256 events, save snapshot at 240 -> drains prefix and shrinks cap.
        let batch: Vec<_> = (0u8..=255).map(mk_ev).collect();
        store.append(&id, SeqNo::ZERO, batch).await.unwrap();
        assert_eq!(store.retained_event_count(&id), 256);

        // Snapshot ahead of stream fails closed.
        assert!(store.save(&id, SeqNo::new(257), mk_snap()).await.is_err());

        store.save(&id, SeqNo::new(240), mk_snap()).await.unwrap();
        assert_eq!(store.retained_event_count(&id), 16);
        let cap = store.retained_event_capacity(&id);
        let target = 16usize;
        assert!(cap <= target * 2, "expected shrunk cap <= {}, got {cap}", target * 2);

        // Snapshot behind base_seq_no fails closed.
        assert!(store.save(&id, SeqNo::new(100), mk_snap()).await.is_err());

        // Read at u64::MAX with NonZeroUsize::MAX returns empty without overflow.
        let empty = store
            .read(&id, SeqNo::new(u64::MAX), NonZeroUsize::MAX)
            .await
            .unwrap();
        assert!(empty.is_empty());

        // Tail starting at 240 stays intact.
        let tail = store
            .read(&id, SeqNo::ZERO, NonZeroUsize::new(64).unwrap())
            .await
            .unwrap();
        assert_eq!(tail.len(), 16);
        assert_eq!(tail[0].seq_no, SeqNo::new(240));
    }

    #[tokio::test]
    async fn actor_wal_store_shared_log_passes_tellus_official_persistence_contract() {
        let dir = temp_wal_dir("shared-contract");
        let store = ActorWalStore::open(
            ActorWalConfig::new(&dir)
                .with_layout(ActorWalLayout::SharedLog)
                .with_fsync(false),
        )
        .unwrap();
        assert_eq!(store.layout(), ActorWalLayout::SharedLog);
        tellus::persistence_tests::event_store_contract(store.clone()).await;
        tellus::persistence_tests::snapshot_store_contract(store.clone()).await;
        tellus::persistence_tests::snapshot_with_event_tail(store.clone(), store).await;
        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn actor_wal_store_shared_log_autodetect_gc_rereg_and_hygiene() {
        let dir = temp_wal_dir("shared-gc-rereg");
        let id_a = shard_persistence_id(1, 0);
        let id_b = shard_persistence_id(1, 1);
        let cfg = ActorWalConfig::new(&dir)
            .with_layout(ActorWalLayout::SharedLog)
            .with_fsync(true)
            .with_segment_max_bytes(220);
        let store = ActorWalStore::open(cfg.clone()).unwrap();
        let mk_ev = |b: u8| EncodedEvent {
            manifest: ShardWalEvent::MANIFEST.into(),
            schema_version: SchemaVersion::new(1),
            payload: vec![b; 48],
        };
        let mk_snap = || EncodedSnapshot {
            manifest: ShardDurableSnapshot::MANIFEST.into(),
            schema_version: SchemaVersion::new(1),
            payload: vec![7; 16],
        };

        // First two appends (~153B each) share seg 0 (> 220B total), next rotates to seg 1.
        store.append(&id_a, SeqNo::ZERO, vec![mk_ev(1)]).await.unwrap();
        store.append(&id_b, SeqNo::ZERO, vec![mk_ev(2)]).await.unwrap();
        store.append(&id_a, SeqNo::new(1), vec![mk_ev(3)]).await.unwrap();
        store.append(&id_b, SeqNo::new(1), vec![mk_ev(4)]).await.unwrap();
        assert!(store.shared_fsyncs() <= store.shared_batches_written());
        assert_eq!(store.shared_fsyncs(), store.shared_batches_written());
        // Zero per-stream meta.bin files in SharedLog mode.
        let sdir_a = store.stream_dir(&id_a).unwrap();
        assert!(!sdir_a.join(META_FILE_NAME).exists());
        assert!(dir.join(SHARED_WAL_DIR_NAME).join(wal_segment_file_name(0)).exists());
        assert!(dir.join(SHARED_WAL_DIR_NAME).join(wal_segment_file_name(1)).exists());

        // Snapshotting only id_a must NOT GC seg 0 still needed by id_b.
        store.save(&id_a, SeqNo::new(1), mk_snap()).await.unwrap();
        assert!(!store.compact_before_snapshot(&id_a).unwrap());
        assert!(dir.join(SHARED_WAL_DIR_NAME).join(wal_segment_file_name(0)).exists());

        // Snapshotting id_b too allows GC of sealed seg 0 (writes gc_floor.bin).
        store.save(&id_b, SeqNo::new(1), mk_snap()).await.unwrap();
        assert!(store.compact_before_snapshot(&id_a).unwrap());
        assert!(!dir.join(SHARED_WAL_DIR_NAME).join(wal_segment_file_name(0)).exists());
        assert!(dir.join(SHARED_WAL_DIR_NAME).join(wal_segment_file_name(1)).exists());
        assert!(dir.join(SHARED_WAL_DIR_NAME).join(GC_FLOOR_FILE_NAME).exists());
        drop(store);

        // Reopen with DEFAULT PerStream config -> MUST auto-detect SharedLog!
        let reopened = ActorWalStore::open(ActorWalConfig::new(&dir).with_fsync(true)).unwrap();
        assert_eq!(reopened.layout(), ActorWalLayout::SharedLog);
        let tail_a = reopened
            .read(&id_a, SeqNo::ZERO, NonZeroUsize::new(10).unwrap())
            .await
            .unwrap();
        assert_eq!(tail_a.len(), 1);
        assert_eq!(tail_a[0].seq_no, SeqNo::new(1));
        let tail_b = reopened
            .read(&id_b, SeqNo::ZERO, NonZeroUsize::new(10).unwrap())
            .await
            .unwrap();
        assert_eq!(tail_b.len(), 1);
        assert_eq!(tail_b[0].seq_no, SeqNo::new(1));
        drop(reopened);

        // Mixed root (adding a per-stream wal_*.log alongside shared_wal/) fails closed.
        fs::write(sdir_a.join(wal_segment_file_name(0)), b"HKVAWL01").unwrap();
        assert!(ActorWalStore::open(ActorWalConfig::new(&dir)).is_err());

        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn actor_wal_store_tiered_sst_kvs_passes_tellus_contracts() {
        for (tag, layout) in [
            ("sst-perstream-contract", ActorWalLayout::PerStream),
            ("sst-shared-contract", ActorWalLayout::SharedLog),
        ] {
            let dir = temp_wal_dir(tag);
            let store = ActorWalStore::open(
                ActorWalConfig::new(&dir)
                    .with_layout(layout)
                    .with_checkpoint_engine(ActorCheckpointEngine::tiered_default())
                    .with_fsync(false),
            )
            .unwrap();
            tellus::persistence_tests::event_store_contract(store.clone()).await;
            tellus::persistence_tests::snapshot_store_contract(store.clone()).await;
            tellus::persistence_tests::snapshot_with_event_tail(store.clone(), store).await;
            let _ = fs::remove_dir_all(&dir);
        }
    }

    #[tokio::test]
    async fn actor_wal_store_tiered_sst_kvs_delta_reconfig_compaction_and_inspect() {
        use crate::cluster::actor::wal_inspect::{inspect_actor_wal_dir, ActorWalVerifyStatus};

        let dir = temp_wal_dir("sst-full");
        let id = shard_persistence_id(1, 5);
        let cfg = ActorWalConfig::new(&dir)
            .with_layout(ActorWalLayout::SharedLog)
            .with_checkpoint_engine(ActorCheckpointEngine::TieredSstKvs {
                kv_sep_threshold_bytes: 128,
                l0_compaction_trigger: 2,
                hot_memory_budget_bytes: None,
            })
            .with_segment_max_bytes(160)
            .with_fsync(true);
        let store = ActorWalStore::open(cfg.clone()).unwrap();
        let mk_ev = |b: u8| EncodedEvent {
            manifest: ShardWalEvent::MANIFEST.into(),
            schema_version: SchemaVersion::new(1),
            payload: vec![b; 48],
        };
        store.append(&id, SeqNo::ZERO, vec![mk_ev(1)]).await.unwrap();
        store.append(&id, SeqNo::new(1), vec![mk_ev(2)]).await.unwrap();
        store.append(&id, SeqNo::new(2), vec![mk_ev(3)]).await.unwrap();

        // 1. Raw legacy ShardReplicaSnapshot with large Bytes + small Bytes + Int64.
        let big = vec![b'B'; 4096];
        let stamp1 = ReplicaStamp {
            hlc_ts_ms: 100,
            origin_node_id: 1,
            origin_seq: 1,
        };
        let stamp2 = ReplicaStamp {
            hlc_ts_ms: 101,
            origin_node_id: 1,
            origin_seq: 2,
        };
        let rep = ShardReplicaSnapshot {
            logical_clock_ms: 101,
            max_stamp: stamp2,
            entries: vec![
                (
                    b"a_big".to_vec(),
                    stamp1,
                    Some(EntryRecord {
                        value: DataValue::Bytes(big.clone()),
                        version: 1,
                        expires_at_ms: None,
                    }),
                ),
                (
                    b"b_small".to_vec(),
                    stamp2,
                    Some(EntryRecord {
                        value: DataValue::Bytes(b"tiny".to_vec()),
                        version: 2,
                        expires_at_ms: Some(99999),
                    }),
                ),
                (
                    b"c_int".to_vec(),
                    stamp2,
                    Some(EntryRecord {
                        value: DataValue::Int64(7),
                        version: 3,
                        expires_at_ms: None,
                    }),
                ),
            ],
            fence_ballot: Ballot::default(),
            committed_seq: 2,
            linearizable_keys: Vec::new(),
            dedup: DedupTable::default(),
        };
        let durable1 = ShardDurableSnapshot {
            epoch: 1,
            origin_seq: 2,
            next_slot_seq: 2,
            committed_seq: 2,
            promised_fence: Ballot::default(),
            persisted_event_count: 2,
            replica_snapshot_bincode: bincode::serialize(&rep).unwrap(),
        };
        let payload1 = bincode::serialize(&durable1).unwrap();
        store
            .save(
                &id,
                SeqNo::new(2),
                EncodedSnapshot {
                    manifest: ShardDurableSnapshot::MANIFEST.into(),
                    schema_version: SchemaVersion::new(1),
                    payload: payload1.clone(),
                },
            )
            .await
            .unwrap();
        let written_after_first = store.sst_kvs_stats().blob_bytes_written;
        assert!(written_after_first >= 4096);
        assert_eq!(store.load(&id).await.unwrap().unwrap().snapshot.payload, payload1);

        // 2. Second save keeping a_big unchanged -> 0 additional blob bytes written & triggers compaction!
        let mut rep2 = rep.clone();
        rep2.entries[1].2 = Some(EntryRecord {
            value: DataValue::Bytes(b"tiny2".to_vec()),
            version: 4,
            expires_at_ms: None,
        });
        let durable2 = ShardDurableSnapshot {
            replica_snapshot_bincode: bincode::serialize(&rep2).unwrap(),
            ..durable1.clone()
        };
        let payload2 = bincode::serialize(&durable2).unwrap();
        store
            .save(
                &id,
                SeqNo::new(2),
                EncodedSnapshot {
                    manifest: ShardDurableSnapshot::MANIFEST.into(),
                    schema_version: SchemaVersion::new(1),
                    payload: payload2.clone(),
                },
            )
            .await
            .unwrap();
        let st2 = store.sst_kvs_stats();
        assert_eq!(st2.blob_bytes_written, written_after_first);
        assert_eq!(st2.blob_bytes_rewritten_compaction, 0);
        assert!(st2.compactions_run >= 1);
        assert_eq!(store.load(&id).await.unwrap().unwrap().snapshot.payload, payload2);

        // 3. SharedLog WAL compaction MUST advance from sst_kvs/MANIFEST.next_seq_no!
        assert!(store.compact_before_snapshot(&id).unwrap());
        assert!(!dir.join(SHARED_WAL_DIR_NAME).join(wal_segment_file_name(0)).exists());
        assert!(dir.join(SHARED_WAL_DIR_NAME).join(GC_FLOOR_FILE_NAME).exists());

        // 4. RECONFIG_TAG_WITH_SNAPSHOT (2) round-trip verbatim.
        let rc_bytes = vec![0xAA, 0xBB, 0xCC];
        let snap_bytes = bincode::serialize(&rep2).unwrap();
        let env_body = bincode::serialize(&(rc_bytes.clone(), snap_bytes)).unwrap();
        let mut env_with = Vec::with_capacity(RECONFIG_ENVELOPE_MAGIC.len() + 1 + env_body.len());
        env_with.extend_from_slice(RECONFIG_ENVELOPE_MAGIC);
        env_with.push(RECONFIG_TAG_WITH_SNAPSHOT);
        env_with.extend_from_slice(&env_body);
        let durable_rc2 = ShardDurableSnapshot {
            replica_snapshot_bincode: env_with,
            ..durable2.clone()
        };
        let payload_rc2 = bincode::serialize(&durable_rc2).unwrap();
        store
            .save(
                &id,
                SeqNo::new(2),
                EncodedSnapshot {
                    manifest: ShardDurableSnapshot::MANIFEST.into(),
                    schema_version: SchemaVersion::new(1),
                    payload: payload_rc2.clone(),
                },
            )
            .await
            .unwrap();
        assert_eq!(store.load(&id).await.unwrap().unwrap().snapshot.payload, payload_rc2);

        // 5. RECONFIG_TAG_ONLY (1) round-trip verbatim.
        let mut env_only = Vec::with_capacity(RECONFIG_ENVELOPE_MAGIC.len() + 1 + rc_bytes.len());
        env_only.extend_from_slice(RECONFIG_ENVELOPE_MAGIC);
        env_only.push(RECONFIG_TAG_ONLY);
        env_only.extend_from_slice(&rc_bytes);
        let durable_rc1 = ShardDurableSnapshot {
            replica_snapshot_bincode: env_only,
            ..durable2.clone()
        };
        let payload_rc1 = bincode::serialize(&durable_rc1).unwrap();
        store
            .save(
                &id,
                SeqNo::new(2),
                EncodedSnapshot {
                    manifest: ShardDurableSnapshot::MANIFEST.into(),
                    schema_version: SchemaVersion::new(1),
                    payload: payload_rc1.clone(),
                },
            )
            .await
            .unwrap();
        assert_eq!(store.load(&id).await.unwrap().unwrap().snapshot.payload, payload_rc1);

        // 6. Auto-detect with default AtomicSnapshot config + zero-mutation wal_inspect!
        let sdir = store.stream_dir(&id).unwrap();
        drop(store);
        let reopened = ActorWalStore::open(ActorWalConfig::new(&dir).with_fsync(true)).unwrap();
        assert_eq!(reopened.load(&id).await.unwrap().unwrap().snapshot.payload, payload_rc1);
        drop(reopened);

        let root_rep = inspect_actor_wal_dir(&dir).unwrap();
        assert_eq!(root_rep.status, ActorWalVerifyStatus::Ok);
        let direct_rep = inspect_actor_wal_dir(&sdir.join(SST_KVS_DIR_NAME)).unwrap();
        assert_eq!(direct_rep.layout, "sst_kvs");
        assert_eq!(direct_rep.status, ActorWalVerifyStatus::Ok);

        // 7. Mixed snapshot.dat + sst_kvs/ MUST fail closed in both open() and wal_inspect!
        fs::write(sdir.join(SNAP_FILE_NAME), b"HKVASN01").unwrap();
        assert!(ActorWalStore::open(ActorWalConfig::new(&dir)).is_err());
        assert_eq!(
            inspect_actor_wal_dir(&dir).unwrap().status,
            ActorWalVerifyStatus::Corrupt
        );

        let _ = fs::remove_dir_all(&dir);

        // 8. TieredSstKvs config opening existing AtomicSnapshot stream fails closed.
        let dir2 = temp_wal_dir("sst-mismatch");
        let snap_store = ActorWalStore::open(ActorWalConfig::new(&dir2).with_fsync(false)).unwrap();
        snap_store
            .save(
                &id,
                SeqNo::ZERO,
                EncodedSnapshot {
                    manifest: ShardDurableSnapshot::MANIFEST.into(),
                    schema_version: SchemaVersion::new(1),
                    payload: vec![9, 9],
                },
            )
            .await
            .unwrap();
        drop(snap_store);
        assert!(ActorWalStore::open(
            ActorWalConfig::new(&dir2)
                .with_checkpoint_engine(ActorCheckpointEngine::tiered_default())
        )
        .is_err());
        let _ = fs::remove_dir_all(&dir2);
    }

    #[test]
    fn already_accepted_commit_cbor_matcher_is_strict_and_fail_closed() {
        let cbor = tellus::Cbor;
        let stamp = ReplicaStamp {
            hlc_ts_ms: 1_700_000_000_000,
            origin_node_id: 1,
            origin_seq: 42,
        };
        let fence1 = Ballot::next_fence_above(Ballot::ZERO, 3, 1);
        let fence2 = Ballot::next_fence_above(fence1, 3, 1);
        let empty_commit = ShardWalEvent::LinearizableSlotCommitted {
            epoch: 3,
            fence: fence1,
            seq: 9,
            origin_seq: 42,
            max_stamp: stamp,
            key: b"k1".to_vec(),
            as_of_ts_ms: 1_700_000_000_000,
            state_bincode: Vec::new(),
        };
        let mk_cbor = |ev: &ShardWalEvent| EncodedEvent {
            manifest: ShardWalEvent::MANIFEST.into(),
            schema_version: ShardWalEvent::VERSION,
            payload: cbor.encode(ev).unwrap(),
        };
        let encoded_empty_commit = mk_cbor(&empty_commit);
        assert!(
            is_already_accepted_commit_cbor(&encoded_empty_commit),
            "empty-state LinearizableSlotCommitted CBOR must match; payload={:02x?}",
            encoded_empty_commit.payload
        );

        let non_empty_commit = ShardWalEvent::LinearizableSlotCommitted {
            epoch: 3,
            fence: fence1,
            seq: 9,
            origin_seq: 42,
            max_stamp: stamp,
            key: b"k1".to_vec(),
            as_of_ts_ms: 1_700_000_000_000,
            state_bincode: vec![1, 2, 3],
        };
        assert!(!is_already_accepted_commit_cbor(&mk_cbor(&non_empty_commit)));

        // P1-A regression: non-empty payload whose trailing bytes spoof
        // b"\x6dstate_bincode\x40" (e.g. tokenized LPOP/SET return_prev) MUST fail closed.
        let spoof_bytes = [b"prefix-payload".as_slice(), b"\x6dstate_bincode\x40".as_slice()].concat();
        let spoofed_commit = ShardWalEvent::LinearizableSlotCommitted {
            epoch: 3,
            fence: fence1,
            seq: 9,
            origin_seq: 42,
            max_stamp: stamp,
            key: b"k1".to_vec(),
            as_of_ts_ms: 1_700_000_000_000,
            state_bincode: spoof_bytes,
        };
        let encoded_spoof = mk_cbor(&spoofed_commit);
        assert!(encoded_spoof.payload.ends_with(b"\x6dstate_bincode\x40"));
        assert!(
            !is_already_accepted_commit_cbor(&encoded_spoof),
            "suffix-spoofed non-empty LinearizableSlotCommitted MUST NOT skip fdatasync"
        );

        // Wrong schema_version MUST fail closed.
        let mut wrong_ver = encoded_empty_commit.clone();
        wrong_ver.schema_version = SchemaVersion::new(999);
        assert!(!is_already_accepted_commit_cbor(&wrong_ver));

        let accept = ShardWalEvent::LinearizableSlotAccepted {
            epoch: 3,
            fence: fence1,
            seq: 9,
            origin_seq: 42,
            max_stamp: stamp,
            key: b"k1".to_vec(),
            as_of_ts_ms: 1_700_000_000_000,
            state_bincode: Vec::new(),
        };
        assert!(!is_already_accepted_commit_cbor(&mk_cbor(&accept)));

        let fence = ShardWalEvent::FencePromised {
            epoch: 3,
            fence: fence2,
            as_of_ts_ms: 1_700_000_000_000,
        };
        assert!(!is_already_accepted_commit_cbor(&mk_cbor(&fence)));

        let mut foreign = encoded_empty_commit.clone();
        foreign.manifest = "foreign.event".into();
        assert!(!is_already_accepted_commit_cbor(&foreign));

        // BincodePersistenceCodec round-trip on ShardWalEvent
        let bin = BincodePersistenceCodec;
        let enc_bin = EncodedEvent {
            manifest: ShardWalEvent::MANIFEST.into(),
            schema_version: ShardWalEvent::VERSION,
            payload: bin.encode(&non_empty_commit).unwrap(),
        };
        let dec_bin: ShardWalEvent = bin.decode(&enc_bin.payload).unwrap();
        assert_eq!(dec_bin, non_empty_commit);
        // Bincode-encoded commit must NOT match CBOR matcher (fail-closed)
        assert!(!is_already_accepted_commit_cbor(&enc_bin));

        // Backward compatibility: legacy CBOR integer-array Vec<u8> decodes cleanly via serde_byte_vec
        #[derive(Serialize, Deserialize)]
        enum LegacyEvent {
            LinearizableSlotCommitted {
                epoch: u64,
                fence: Ballot,
                seq: u64,
                origin_seq: u64,
                max_stamp: ReplicaStamp,
                key: Vec<u8>,
                as_of_ts_ms: u64,
                state_bincode: Vec<u8>,
            },
        }
        impl Versioned for LegacyEvent {
            const MANIFEST: &'static str = ShardWalEvent::MANIFEST;
            const VERSION: SchemaVersion = ShardWalEvent::VERSION;
        }
        let legacy = LegacyEvent::LinearizableSlotCommitted {
            epoch: 3,
            fence: fence1,
            seq: 9,
            origin_seq: 42,
            max_stamp: stamp,
            key: b"legacy-key".to_vec(),
            as_of_ts_ms: 1_700_000_000_000,
            state_bincode: vec![7, 8, 9],
        };
        let encoded_legacy = cbor.encode(&legacy).unwrap();
        let decoded: ShardWalEvent = cbor.decode(&encoded_legacy).unwrap();
        assert_eq!(
            decoded,
            ShardWalEvent::LinearizableSlotCommitted {
                epoch: 3,
                fence: fence1,
                seq: 9,
                origin_seq: 42,
                max_stamp: stamp,
                key: b"legacy-key".to_vec(),
                as_of_ts_ms: 1_700_000_000_000,
                state_bincode: vec![7, 8, 9],
            }
        );
    }
}
