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

use std::collections::{BTreeSet, HashMap};
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::num::{NonZeroU64, NonZeroUsize};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

use md5::{Digest, Md5};
use serde_derive::{Deserialize, Serialize};
use tellus::{
    AppendError, EncodedEvent, EncodedSnapshot, EventStore, PersistenceId, SchemaVersion, SeqNo,
    SnapshotStore, StoredEvent, StoredSnapshot, Versioned,
};
use tokio::task;
use xxhash_rust::xxh3::xxh3_64;

use crate::cluster::actor::consensus::Ballot;
use crate::cluster::actor::messages::ActorClusterMetrics;
use crate::cluster::actor::replication::ReplicaStamp;
use crate::cluster::types::ClusterNodeId;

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
pub(crate) const STREAMS_DIR_NAME: &str = "streams";
const DEFAULT_SNAPSHOT_INTERVAL: u64 = 128;
const DEFAULT_SEGMENT_MAX_BYTES: u64 = 4 * 1024 * 1024;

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

/// Disk WAL + snapshot configuration for [`ActorWalStore`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActorWalConfig {
    pub dir: PathBuf,
    pub fsync: bool,
    pub snapshot_every_n_events: Option<NonZeroU64>,
    pub store_timeout: Duration,
    pub segment_max_bytes: u64,
}

impl ActorWalConfig {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self {
            dir: dir.into(),
            fsync: true,
            snapshot_every_n_events: NonZeroU64::new(DEFAULT_SNAPSHOT_INTERVAL),
            store_timeout: Duration::from_secs(10),
            segment_max_bytes: DEFAULT_SEGMENT_MAX_BYTES,
        }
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
    /// Ephemeral `tellus::InMemoryStore` (survives actor passivation/restarts within a process).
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
    has_snapshot: bool,
    batches: Vec<WalBatchIndex>,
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
    fsync: bool,
    segment_max_bytes: u64,
    streams: Mutex<HashMap<PersistenceId, Arc<Mutex<StreamEntry>>>>,
    group_commit: GroupCommitter,
    stats: ActorWalStats,
}

/// Checksummed per-stream segmented disk WAL + atomic metadata + atomic
/// snapshot store implementing `tellus::EventStore` and `tellus::SnapshotStore`.
#[derive(Clone)]
pub struct ActorWalStore {
    inner: Arc<WalInner>,
}

impl ActorWalStore {
    /// Open or recover an [`ActorWalStore`] rooted at `config.dir`.
    pub fn open(config: ActorWalConfig) -> Result<Self, ActorPersistenceError> {
        let streams_root = config.dir.join(STREAMS_DIR_NAME);
        fs::create_dir_all(&streams_root)?;
        sync_dir_if(&config.dir, config.fsync)?;
        sync_dir_if(&streams_root, config.fsync)?;

        let stats = ActorWalStats::default();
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
                if let Some((id, entry)) = recover_stream_dir(&slot_path, config.fsync, &stats)? {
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
                fsync: config.fsync,
                segment_max_bytes: config.segment_max_bytes.max(64),
                streams: Mutex::new(streams),
                group_commit: GroupCommitter::default(),
                stats,
            }),
        })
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
        let snap_path = entry.dir.join(SNAP_FILE_NAME);
        let Some(snap) = read_snapshot_file(&snap_path)? else {
            return Ok(false);
        };
        let snap_seq = snap.next_seq_no.as_u64();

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
            has_snapshot: false,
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

            let mut open_seg: Option<(u64, File)> = None;
            for batch_meta in &entry.batches[first_batch_idx..] {
                if out.len() >= limit.get() {
                    break;
                }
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
                let (start_seq, events) = read_wal_batch_frame(file)?;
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
            if (entry.has_meta || !entry.batches.is_empty()) && next_seq_no > entry.next_seq_no {
                return Err(ActorPersistenceError::CorruptSnapshot(format!(
                    "refusing snapshot for {id} at seq {next_seq_no} ahead of durable WAL head {}",
                    entry.next_seq_no
                )));
            }
            let frame = encode_snapshot_frame(next_seq_no, &snapshot)?;
            let snap_path = entry.dir.join(SNAP_FILE_NAME);
            let tmp_path = entry.dir.join(format!("{SNAP_FILE_NAME}.tmp"));
            write_atomic_file(&tmp_path, &snap_path, &frame, store.inner.fsync)?;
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
            let snap_path = entry.dir.join(SNAP_FILE_NAME);
            let loaded = read_snapshot_file(&snap_path)?;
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

/// Thin wrapper exporting fixed-cardinality persistence metrics into
/// [`ActorClusterMetrics`] uniformly across both `InMemoryStore` and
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
        key: Vec<u8>,
        as_of_ts_ms: u64,
        state_bincode: Vec<u8>,
    },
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
    FenceRecovered {
        epoch: u64,
        fence: Ballot,
        max_clock_ms: u64,
        snapshot_bincode: Vec<u8>,
    },
    LwwEntryMutated {
        epoch: u64,
        origin_seq: u64,
        stamp: ReplicaStamp,
        key: Vec<u8>,
        as_of_ts_ms: u64,
        /// `Some` holds `bincode`-serialized `Option<EntryRecord>`; `None` records
        /// a tokenized no-op / domain-error outcome without changing `key_stamps`.
        record_bincode: Option<Vec<u8>>,
        token_record_bincode: Option<Vec<u8>>,
    },
    SnapshotMerged {
        epoch: u64,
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
    stats: &ActorWalStats,
) -> Result<Option<(PersistenceId, StreamEntry)>, ActorPersistenceError> {
    // 1. Clean up orphan *.tmp artifacts before inspecting committed files.
    let mut wal_files: Vec<(u64, PathBuf)> = Vec::new();
    for item in fs::read_dir(slot_dir)? {
        let item = item?;
        let path = item.path();
        if path.extension().and_then(|e| e.to_str()) == Some("tmp") {
            let _ = fs::remove_file(&path);
            stats.orphan_tmps_removed.fetch_add(1, Ordering::Relaxed);
            continue;
        }
        if let Some(name) = path.file_name().and_then(|n| n.to_str()) {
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

    // 2. Empty directory cleanup vs missing id.bin check.
    if !has_id && wal_files.is_empty() && !has_meta && !has_snap {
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

    // 6. Verify snapshot.dat integrity and check snapshot <= WAL head when stream has WAL/meta.
    let has_snapshot = if has_snap {
        if let Some(snap) = read_snapshot_file(&snap_path)? {
            if (has_meta || !wal_files.is_empty()) && snap.next_seq_no.as_u64() > recovered_head {
                return Err(ActorPersistenceError::CorruptSnapshot(format!(
                    "snapshot next_seq_no ({}) exceeds durable WAL head ({recovered_head}) in {}",
                    snap.next_seq_no,
                    slot_dir.display()
                )));
            }
            true
        } else {
            false
        }
    } else {
        false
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
            has_snapshot,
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
}
