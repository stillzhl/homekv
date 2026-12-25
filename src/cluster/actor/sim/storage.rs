//! Storage fault injector wrapping real on-disk [`ActorWalStore`].
//!
//! Uses a single-threaded Tokio current-thread runtime (`block_on` strictly one
//! blocking call per discrete event step) so WAL segment rolling
//! (`segment_max_bytes = 256`), snapshot compaction (`snapshot_every_n_events = 4`),
//! 20-byte XXH3-64 frame checks, torn-tail recovery, and all 7 permanent
//! fail-closed corruption classes execute deterministically against real files.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::num::{NonZeroU64, NonZeroUsize};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use tellus::{
    AppendError, EncodedEvent, EncodedSnapshot, EventStore, PersistenceId, SeqNo, SnapshotStore,
    Versioned,
};
use tokio::runtime::{Builder, Runtime};
use xxhash_rust::xxh3::xxh3_64;

use crate::cluster::actor::persistence::{
    shard_persistence_id, ActorPersistenceError, ActorWalConfig, ActorWalStatsSnapshot,
    ActorWalStore, ShardDurableSnapshot, ShardWalEvent,
};
use crate::cluster::actor::shard_actor::ShardDurableState;
use crate::cluster::actor::sim::prng::SimPrng;
use crate::cluster::types::ClusterNodeId;

const WAL_MAGIC: &[u8; 8] = b"HKVAWL01";
const HEADER_LEN: usize = 20;
const SNAP_FILE_NAME: &str = "snapshot.dat";
const META_FILE_NAME: &str = "meta.bin";
const ID_FILE_NAME: &str = "id.bin";
const SIM_SEGMENT_MAX_BYTES: u64 = 256;
const SIM_SNAPSHOT_EVERY_N_EVENTS: u64 = 4;

static TEMP_DIR_COUNTER: AtomicU64 = AtomicU64::new(1);

/// All 9 storage fault classes matching `src/cluster/actor/persistence.rs:16-22`
/// and `symbolics/axl/vopr_simulation_allow.axl`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum StorageFaultClass {
    ActiveWalTornTail,
    WalBitrot,
    SealedWalTruncation,
    AckedPrefixTruncated,
    SnapshotAheadOfWal,
    CorruptSnapshot,
    CorruptMeta,
    CorruptId,
    TransientIoError,
}

impl StorageFaultClass {
    /// Complete ordered list of all 9 supported fault classes.
    pub const ALL: [Self; 9] = [
        Self::ActiveWalTornTail,
        Self::WalBitrot,
        Self::SealedWalTruncation,
        Self::AckedPrefixTruncated,
        Self::SnapshotAheadOfWal,
        Self::CorruptSnapshot,
        Self::CorruptMeta,
        Self::CorruptId,
        Self::TransientIoError,
    ];

    /// The 7 fail-closed permanent corruption classes restricted to minority nodes.
    pub const PERMANENT_CORRUPTIONS: [Self; 7] = [
        Self::WalBitrot,
        Self::SealedWalTruncation,
        Self::AckedPrefixTruncated,
        Self::SnapshotAheadOfWal,
        Self::CorruptSnapshot,
        Self::CorruptMeta,
        Self::CorruptId,
    ];

    /// Axiom keyword representation (without leading colon for JSONL normalization).
    pub const fn as_axiom_kw(self) -> &'static str {
        match self {
            Self::ActiveWalTornTail => ":active-wal-torn-tail",
            Self::WalBitrot => ":wal-bitrot",
            Self::SealedWalTruncation => ":sealed-wal-truncation",
            Self::AckedPrefixTruncated => ":acked-prefix-truncated",
            Self::SnapshotAheadOfWal => ":snapshot-ahead-of-wal",
            Self::CorruptSnapshot => ":corrupt-snapshot",
            Self::CorruptMeta => ":corrupt-meta",
            Self::CorruptId => ":corrupt-id",
            Self::TransientIoError => ":transient-io-error",
        }
    }

    /// Expected Axiom recovery outcome keyword.
    pub const fn expected_outcome_kw(self) -> &'static str {
        match self {
            Self::ActiveWalTornTail => ":truncated-and-recovered",
            Self::TransientIoError => ":rejected-no-mutation",
            Self::WalBitrot
            | Self::SealedWalTruncation
            | Self::AckedPrefixTruncated
            | Self::SnapshotAheadOfWal
            | Self::CorruptSnapshot
            | Self::CorruptMeta
            | Self::CorruptId => ":failed-closed-quarantined",
        }
    }

    /// Whether this fault class counts against the `(RF - 1) / 2` permanent corruption cap.
    pub const fn is_permanent_corruption(self) -> bool {
        matches!(
            self,
            Self::WalBitrot
                | Self::SealedWalTruncation
                | Self::AckedPrefixTruncated
                | Self::SnapshotAheadOfWal
                | Self::CorruptSnapshot
                | Self::CorruptMeta
                | Self::CorruptId
        )
    }
}

/// One observed storage fault recovery record suitable for oracle checking and Axiom export.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StorageFaultRecord {
    pub record_id: String,
    pub node_id: ClusterNodeId,
    pub rf: usize,
    pub fault_class: StorageFaultClass,
    pub outcome_kw: String,
    pub torn_tails_truncated: u64,
    pub lost_acked_writes: u64,
    pub corrupt_votes_cast: u64,
    pub corrupt_replicas_total: u64,
}

/// Cumulative storage fault counters across a simulation run.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StorageFaultStats {
    pub events_persisted: u64,
    pub snapshots_saved: u64,
    pub compactions_completed: u64,
    pub transient_io_errors: u64,
    pub active_torn_tails_injected: u64,
    pub torn_tails_truncated: u64,
    pub permanent_corruptions_injected: u64,
    pub corrupt_quarantines: u64,
}

/// Owning temp directory guard removed automatically on drop.
#[derive(Debug)]
struct TempDirGuard {
    path: PathBuf,
}

impl TempDirGuard {
    fn create(seed: u64) -> Result<Self, String> {
        let seq = TEMP_DIR_COUNTER.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let path = std::env::temp_dir().join(format!("hkvsim-{pid}-{seed}-{seq}"));
        if path.exists() {
            let _ = fs::remove_dir_all(&path);
        }
        fs::create_dir_all(&path).map_err(|e| format!("create sim temp dir: {e}"))?;
        Ok(Self { path })
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

struct NodeDisk {
    persistence_id: PersistenceId,
    config: ActorWalConfig,
    store: Option<ActorWalStore>,
    next_seq_no: SeqNo,
    events_since_snapshot: u64,
    transient_io_armed: bool,
    quarantined_corrupt: bool,
    last_acked_state_digest: Option<u64>,
    last_acked_promised_fence: Option<crate::cluster::actor::consensus::Ballot>,
    last_acked_epoch: u64,
    last_acked_next_slot_seq: u64,
    last_acked_key_count: usize,
    last_acked_event_count: u64,
    last_error: Option<String>,
}

/// Deterministic wrapper around per-node on-disk [`ActorWalStore`] instances.
pub struct SimDiskCluster {
    rt: Runtime,
    root_guard: TempDirGuard,
    rf: usize,
    max_corrupt_nodes: usize,
    disks: BTreeMap<ClusterNodeId, NodeDisk>,
    corrupt_nodes: BTreeSet<ClusterNodeId>,
    fault_records: Vec<StorageFaultRecord>,
    stats: StorageFaultStats,
    next_record_seq: u64,
}

impl SimDiskCluster {
    /// Open one real [`ActorWalStore`] per simulated node inside a private temp directory.
    pub fn new(
        seed: u64,
        rf: usize,
        node_ids: &[ClusterNodeId],
        shard_id: u16,
        fsync: bool,
    ) -> Result<Self, String> {
        let rt = Builder::new_current_thread()
            .build()
            .map_err(|e| format!("build single-threaded tokio runtime: {e}"))?;
        let root_guard = TempDirGuard::create(seed)?;
        let mut disks = BTreeMap::new();

        for &node_id in node_ids {
            let dir = root_guard.path.join(format!("node-{node_id}"));
            fs::create_dir_all(&dir).map_err(|e| format!("create node disk dir: {e}"))?;
            let config = ActorWalConfig::new(dir)
                .with_fsync(fsync)
                .with_segment_max_bytes(SIM_SEGMENT_MAX_BYTES)
                .with_snapshot_every_n_events(NonZeroU64::new(SIM_SNAPSHOT_EVERY_N_EVENTS))
                .with_store_timeout(Duration::from_secs(5));
            let store =
                ActorWalStore::open(config.clone()).map_err(|e| format!("open wal store: {e}"))?;
            disks.insert(
                node_id,
                NodeDisk {
                    persistence_id: shard_persistence_id(node_id, shard_id),
                    config,
                    store: Some(store),
                    next_seq_no: SeqNo::ZERO,
                    events_since_snapshot: 0,
                    transient_io_armed: false,
                    quarantined_corrupt: false,
                    last_acked_state_digest: None,
                    last_acked_promised_fence: None,
                    last_acked_epoch: 0,
                    last_acked_next_slot_seq: 0,
                    last_acked_key_count: 0,
                    last_acked_event_count: 0,
                    last_error: None,
                },
            );
        }

        let max_corrupt_nodes = rf.saturating_sub(1) / 2;
        Ok(Self {
            rt,
            root_guard,
            rf,
            max_corrupt_nodes,
            disks,
            corrupt_nodes: BTreeSet::new(),
            fault_records: Vec::new(),
            stats: StorageFaultStats::default(),
            next_record_seq: 1,
        })
    }

    /// Root temp directory path (for diagnostic tests only).
    pub fn root_path(&self) -> &Path {
        &self.root_guard.path
    }

    /// Cumulative storage fault statistics.
    pub const fn stats(&self) -> &StorageFaultStats {
        &self.stats
    }

    /// All recorded storage fault recovery outcomes.
    pub fn fault_records(&self) -> &[StorageFaultRecord] {
        &self.fault_records
    }

    /// Set of replicas currently permanently quarantined due to corruption.
    pub fn corrupt_nodes(&self) -> &BTreeSet<ClusterNodeId> {
        &self.corrupt_nodes
    }

    /// Maximum allowed permanent corruption count (`(RF - 1) / 2`).
    pub const fn max_corrupt_nodes(&self) -> usize {
        self.max_corrupt_nodes
    }

    /// Whether `node_id` is currently quarantined for permanent corruption.
    pub fn is_quarantined(&self, node_id: ClusterNodeId) -> bool {
        self.disks
            .get(&node_id)
            .is_some_and(|d| d.quarantined_corrupt)
    }

    /// Whether `node_id` has an armed transient append I/O error.
    pub fn is_transient_io_armed(&self, node_id: ClusterNodeId) -> bool {
        self.disks
            .get(&node_id)
            .is_some_and(|d| d.transient_io_armed)
    }

    /// Arm a one-shot transient I/O error on `node_id`'s next append.
    pub fn arm_transient_io_error(&mut self, node_id: ClusterNodeId) {
        if let Some(disk) = self.disks.get_mut(&node_id) {
            disk.transient_io_armed = true;
        }
    }

    /// Clear any pending transient I/O error on `node_id`.
    pub fn clear_transient_io_error(&mut self, node_id: ClusterNodeId) {
        if let Some(disk) = self.disks.get_mut(&node_id) {
            disk.transient_io_armed = false;
        }
    }

    /// Return the stream directory for `node_id`, if created on disk.
    pub fn stream_dir(&self, node_id: ClusterNodeId) -> Option<PathBuf> {
        let disk = self.disks.get(&node_id)?;
        if let Some(store) = &disk.store {
            if let Some(dir) = store.stream_dir(&disk.persistence_id) {
                return Some(dir);
            }
        }
        find_stream_dir_on_disk(&disk.config.dir)
    }

    /// Return the count of `wal_*.log` segments on disk for `node_id`.
    pub fn wal_segment_count(&self, node_id: ClusterNodeId) -> usize {
        self.stream_dir(node_id)
            .map(|dir| list_wal_segments(&dir).len())
            .unwrap_or(0)
    }

    /// Return whether `snapshot.dat` exists on disk for `node_id`.
    pub fn has_snapshot_file(&self, node_id: ClusterNodeId) -> bool {
        self.stream_dir(node_id)
            .is_some_and(|dir| dir.join(SNAP_FILE_NAME).exists())
    }

    /// Return whether `meta.bin` exists on disk for `node_id`.
    pub fn has_meta_file(&self, node_id: ClusterNodeId) -> bool {
        self.stream_dir(node_id)
            .is_some_and(|dir| dir.join(META_FILE_NAME).exists())
    }

    /// Return whether `id.bin` exists on disk for `node_id`.
    pub fn has_id_file(&self, node_id: ClusterNodeId) -> bool {
        self.stream_dir(node_id)
            .is_some_and(|dir| dir.join(ID_FILE_NAME).exists())
    }

    /// Persist a single [`ShardWalEvent`] synchronously onto `node_id`'s real
    /// [`ActorWalStore`], triggering snapshot save & compaction every 4 events.
    ///
    /// Returns the new durable [`SeqNo`] on success. On transient I/O error,
    /// returns `Err(AppendError::Store(..))` without mutating disk or state.
    pub fn persist_event(
        &mut self,
        node_id: ClusterNodeId,
        event: &ShardWalEvent,
        post_event_state: &ShardDurableState,
    ) -> Result<SeqNo, AppendError<ActorPersistenceError>> {
        let disk = self.disks.get_mut(&node_id).expect("node disk exists");
        if disk.quarantined_corrupt {
            return Err(AppendError::Store(ActorPersistenceError::CorruptWal(
                "node quarantined corrupt".into(),
            )));
        }
        if disk.transient_io_armed {
            disk.transient_io_armed = false;
            self.stats.transient_io_errors = self.stats.transient_io_errors.saturating_add(1);
            let rec_id = self.next_record_id("io");
            let corrupt_total = self.corrupt_nodes.len() as u64;
            self.fault_records.push(StorageFaultRecord {
                record_id: rec_id,
                node_id,
                rf: self.rf,
                fault_class: StorageFaultClass::TransientIoError,
                outcome_kw: StorageFaultClass::TransientIoError
                    .expected_outcome_kw()
                    .to_string(),
                torn_tails_truncated: 0,
                lost_acked_writes: 0,
                corrupt_votes_cast: 0,
                corrupt_replicas_total: corrupt_total,
            });
            return Err(AppendError::Store(ActorPersistenceError::Io(
                "injected transient append error".into(),
            )));
        }

        let Some(store) = disk.store.clone() else {
            return Err(AppendError::Store(ActorPersistenceError::Io(
                "node disk closed (crashed)".into(),
            )));
        };

        let payload = bincode::serialize(event)
            .map_err(|e| AppendError::Store(ActorPersistenceError::Encoding(e.to_string())))?;
        let encoded = EncodedEvent {
            manifest: Cow::Borrowed(ShardWalEvent::MANIFEST),
            schema_version: ShardWalEvent::VERSION,
            payload,
        };
        let cur_seq = disk.next_seq_no;
        let id = disk.persistence_id.clone();

        self.rt
            .block_on(store.append(&id, cur_seq, vec![encoded]))?;

        let new_seq = cur_seq
            .advanced_by(1)
            .ok_or_else(|| AppendError::Store(ActorPersistenceError::Overflow("seq_no".into())))?;
        disk.next_seq_no = new_seq;
        disk.events_since_snapshot = disk.events_since_snapshot.saturating_add(1);
        disk.last_acked_state_digest = Some(post_event_state.state_digest());
        disk.last_acked_promised_fence = Some(post_event_state.promised_fence());
        disk.last_acked_epoch = post_event_state.epoch();
        disk.last_acked_next_slot_seq = post_event_state.next_slot_seq();
        disk.last_acked_key_count = post_event_state.key_stamps().len();
        disk.last_acked_event_count = post_event_state.persisted_event_count();
        self.stats.events_persisted = self.stats.events_persisted.saturating_add(1);

        if disk.events_since_snapshot >= SIM_SNAPSHOT_EVERY_N_EVENTS {
            let snap_struct = post_event_state.to_durable_snapshot();
            let snap_payload = bincode::serialize(&snap_struct)
                .map_err(|e| AppendError::Store(ActorPersistenceError::Encoding(e.to_string())))?;
            let enc_snap = EncodedSnapshot {
                manifest: Cow::Borrowed(ShardDurableSnapshot::MANIFEST),
                schema_version: ShardDurableSnapshot::VERSION,
                payload: snap_payload,
            };
            self.rt
                .block_on(store.save(&id, new_seq, enc_snap))
                .map_err(AppendError::Store)?;
            self.stats.snapshots_saved = self.stats.snapshots_saved.saturating_add(1);
            if store
                .compact_before_snapshot(&id)
                .map_err(AppendError::Store)?
            {
                self.stats.compactions_completed =
                    self.stats.compactions_completed.saturating_add(1);
            }
            disk.events_since_snapshot = 0;
        }

        Ok(new_seq)
    }

    /// Apply `event` to `prior_state` and persist it onto `node_id`'s real
    /// [`ActorWalStore`], returning the updated state on success.
    pub fn apply_and_persist_event(
        &mut self,
        node_id: ClusterNodeId,
        prior_state: &ShardDurableState,
        event: ShardWalEvent,
    ) -> Result<ShardDurableState, AppendError<ActorPersistenceError>> {
        let next_state = prior_state.clone().apply_event(event.clone());
        self.persist_event(node_id, &event, &next_state)?;
        Ok(next_state)
    }

    /// Force an immediate snapshot save and optional segment compaction on `node_id`.
    pub fn force_snapshot(
        &mut self,
        node_id: ClusterNodeId,
        state: &ShardDurableState,
    ) -> Result<(), String> {
        let disk = self.disks.get_mut(&node_id).ok_or("unknown node")?;
        let Some(store) = disk.store.clone() else {
            return Err("node disk closed".into());
        };
        let snap_struct = state.to_durable_snapshot();
        let snap_payload =
            bincode::serialize(&snap_struct).map_err(|e| format!("encode snapshot: {e}"))?;
        let enc_snap = EncodedSnapshot {
            manifest: Cow::Borrowed(ShardDurableSnapshot::MANIFEST),
            schema_version: ShardDurableSnapshot::VERSION,
            payload: snap_payload,
        };
        let id = disk.persistence_id.clone();
        let seq = disk.next_seq_no;
        self.rt
            .block_on(store.save(&id, seq, enc_snap))
            .map_err(|e| format!("save snapshot: {e}"))?;
        self.stats.snapshots_saved = self.stats.snapshots_saved.saturating_add(1);
        if store
            .compact_before_snapshot(&id)
            .map_err(|e| format!("compact wal: {e}"))?
        {
            self.stats.compactions_completed = self.stats.compactions_completed.saturating_add(1);
        }
        disk.events_since_snapshot = 0;
        Ok(())
    }

    /// Simulate abrupt process death by closing the [`ActorWalStore`] handle.
    pub fn crash_and_close(&mut self, node_id: ClusterNodeId) {
        if let Some(disk) = self.disks.get_mut(&node_id) {
            disk.store = None;
        }
    }

    /// Append a partial/unacked WAL frame to the newest active segment of `node_id`.
    /// Must be called after `crash_and_close(node_id)`.
    pub fn inject_active_torn_tail(
        &mut self,
        node_id: ClusterNodeId,
        prng: &mut SimPrng,
    ) -> Result<bool, String> {
        let Some(dir) = self.stream_dir(node_id) else {
            return Ok(false);
        };
        let segs = list_wal_segments(&dir);
        let Some((_, newest_path)) = segs.last() else {
            return Ok(false);
        };
        let mut file = OpenOptions::new()
            .append(true)
            .open(newest_path)
            .map_err(|e| format!("open newest wal for torn tail: {e}"))?;
        if prng.chance_ppm(500_000) {
            // Partial magic/header (< 20 bytes) starting with WAL_MAGIC prefix.
            let prefix_len = prng.range_inclusive_u64(3, 19) as usize;
            let mut partial = vec![0u8; prefix_len];
            let copy_len = prefix_len.min(WAL_MAGIC.len());
            partial[..copy_len].copy_from_slice(&WAL_MAGIC[..copy_len]);
            file.write_all(&partial)
                .map_err(|e| format!("write partial header torn tail: {e}"))?;
        } else {
            // Complete 20-byte header claiming a 64-byte body with only 12 bytes written.
            let mut buf = Vec::with_capacity(HEADER_LEN + 12);
            buf.extend_from_slice(WAL_MAGIC);
            buf.extend_from_slice(&64_u32.to_le_bytes());
            buf.extend_from_slice(&0xDEAD_BEEF_CAFE_BABE_u64.to_le_bytes());
            buf.extend_from_slice(&[0x42; 12]);
            file.write_all(&buf)
                .map_err(|e| format!("write partial body torn tail: {e}"))?;
        }
        drop(file);
        self.stats.active_torn_tails_injected =
            self.stats.active_torn_tails_injected.saturating_add(1);
        Ok(true)
    }

    /// Inject one of the 7 permanent corruption classes on `node_id`'s on-disk files.
    ///
    /// Respects the `(RF - 1) / 2` minority cap unless `ignore_cap` is true.
    /// Returns `Ok(true)` if the artifact existed and was corrupted, `Ok(false)` if
    /// skipped (cap reached or prerequisite file not present yet).
    pub fn inject_permanent_corruption(
        &mut self,
        node_id: ClusterNodeId,
        class: StorageFaultClass,
        ignore_cap: bool,
    ) -> Result<bool, String> {
        if !class.is_permanent_corruption() {
            return Err(format!("{class:?} is not a permanent corruption class"));
        }
        if !ignore_cap
            && !self.corrupt_nodes.contains(&node_id)
            && self.corrupt_nodes.len() >= self.max_corrupt_nodes
        {
            return Ok(false);
        }
        let Some(dir) = self.stream_dir(node_id) else {
            return Ok(false);
        };

        let mutated = match class {
            StorageFaultClass::WalBitrot => {
                let segs = list_wal_segments(&dir);
                let Some((_, newest_path)) = segs.last() else {
                    return Ok(false);
                };
                flip_last_byte(newest_path)?
            }
            StorageFaultClass::SealedWalTruncation => {
                let segs = list_wal_segments(&dir);
                if segs.len() < 2 {
                    return Ok(false);
                }
                let sealed_path = &segs[0].1;
                truncate_by(sealed_path, 5)?
            }
            StorageFaultClass::AckedPrefixTruncated => {
                let segs = list_wal_segments(&dir);
                let Some((_, newest_path)) = segs.last() else {
                    return Ok(false);
                };
                let len = fs::metadata(newest_path)
                    .map_err(|e| format!("stat wal: {e}"))?
                    .len();
                if len == 0 {
                    return Ok(false);
                }
                // Truncating strictly to 0 wipes at least one acked batch so recovered_head < meta.acked_next_seq_no.
                fs::OpenOptions::new()
                    .write(true)
                    .open(newest_path)
                    .and_then(|f| f.set_len(0))
                    .map_err(|e| format!("truncate acked prefix: {e}"))?;
                true
            }
            StorageFaultClass::SnapshotAheadOfWal => {
                let snap_path = dir.join(SNAP_FILE_NAME);
                if !snap_path.exists() {
                    return Ok(false);
                }
                rewrite_snapshot_seq_ahead(&snap_path, 1_000)?
            }
            StorageFaultClass::CorruptSnapshot => {
                let snap_path = dir.join(SNAP_FILE_NAME);
                if !snap_path.exists() {
                    return Ok(false);
                }
                flip_last_byte(&snap_path)?
            }
            StorageFaultClass::CorruptMeta => {
                let meta_path = dir.join(META_FILE_NAME);
                if !meta_path.exists() {
                    return Ok(false);
                }
                flip_last_byte(&meta_path)?
            }
            StorageFaultClass::CorruptId => {
                let id_path = dir.join(ID_FILE_NAME);
                if !id_path.exists() {
                    return Ok(false);
                }
                flip_last_byte(&id_path)?
            }
            StorageFaultClass::ActiveWalTornTail | StorageFaultClass::TransientIoError => false,
        };

        if mutated {
            self.corrupt_nodes.insert(node_id);
            self.stats.permanent_corruptions_injected =
                self.stats.permanent_corruptions_injected.saturating_add(1);
        }
        Ok(mutated)
    }

    /// Reopen `node_id`'s [`ActorWalStore`], verify torn-tail recovery or fail-closed
    /// quarantine, and replay snapshot + WAL tail into a [`ShardDurableState`].
    ///
    /// Returns `(state, wal_stats, was_corrupt_bypassed)` on `Ok`, or `Err` when the
    /// replica fails closed and is quarantined.
    #[allow(clippy::type_complexity)]
    pub fn reopen_and_recover(
        &mut self,
        node_id: ClusterNodeId,
        expected_fault: Option<StorageFaultClass>,
        ignore_checksum_mutation: bool,
    ) -> Result<(ShardDurableState, ActorWalStatsSnapshot, bool), ActorPersistenceError> {
        let (
            config,
            id,
            last_digest,
            last_fence,
            last_epoch,
            last_next_seq,
            last_keys,
            last_ev_cnt,
        ) = {
            let disk = self.disks.get(&node_id).expect("node disk exists");
            (
                disk.config.clone(),
                disk.persistence_id.clone(),
                disk.last_acked_state_digest,
                disk.last_acked_promised_fence,
                disk.last_acked_epoch,
                disk.last_acked_next_slot_seq,
                disk.last_acked_key_count,
                disk.last_acked_event_count,
            )
        };

        match ActorWalStore::open(config) {
            Ok(store) => {
                let wal_stats = store.stats();
                let mut state = ShardDurableState::new();
                let mut start_seq = SeqNo::ZERO;

                if let Some(stored_snap) = self.rt.block_on(store.load(&id))? {
                    let dur_snap: ShardDurableSnapshot =
                        bincode::deserialize(&stored_snap.snapshot.payload)
                            .map_err(|e| ActorPersistenceError::CorruptSnapshot(e.to_string()))?;
                    state = ShardDurableState::from_durable_snapshot(dur_snap)
                        .map_err(|e| ActorPersistenceError::CorruptSnapshot(e.0))?;
                    start_seq = stored_snap.next_seq_no;
                }

                let limit = NonZeroUsize::new(1024).expect("non-zero");
                loop {
                    let batch = self.rt.block_on(store.read(&id, start_seq, limit))?;
                    if batch.is_empty() {
                        break;
                    }
                    for stored in batch {
                        let ev: ShardWalEvent = bincode::deserialize(&stored.event.payload)
                            .map_err(|e| ActorPersistenceError::CorruptWal(e.to_string()))?;
                        state = state.apply_event(ev);
                        start_seq = stored.seq_no.advanced_by(1).ok_or_else(|| {
                            ActorPersistenceError::Overflow("replay seq_no".into())
                        })?;
                    }
                }

                let _meta_ok = state.epoch() >= last_epoch
                    && state.next_slot_seq() >= last_next_seq
                    && state.key_stamps().len() >= last_keys
                    && state.persisted_event_count()
                        <= last_ev_cnt.max(state.persisted_event_count());
                let lost_acked = u64::from(
                    !_meta_ok
                        || last_digest.is_some_and(|d| d != state.state_digest())
                        || last_fence.is_some_and(|f| state.promised_fence() < f),
                );
                let disk = self.disks.get_mut(&node_id).expect("node disk exists");
                disk.store = Some(store);
                disk.next_seq_no = start_seq;
                disk.events_since_snapshot = 0;
                disk.last_error = None;
                self.stats.torn_tails_truncated = self
                    .stats
                    .torn_tails_truncated
                    .saturating_add(wal_stats.torn_tails_truncated);

                if expected_fault == Some(StorageFaultClass::ActiveWalTornTail)
                    || wal_stats.torn_tails_truncated > 0
                {
                    let rec_id = self.next_record_id("torn");
                    let corrupt_total = self.corrupt_nodes.len() as u64;
                    self.fault_records.push(StorageFaultRecord {
                        record_id: rec_id,
                        node_id,
                        rf: self.rf,
                        fault_class: StorageFaultClass::ActiveWalTornTail,
                        outcome_kw: StorageFaultClass::ActiveWalTornTail
                            .expected_outcome_kw()
                            .to_string(),
                        torn_tails_truncated: wal_stats.torn_tails_truncated,
                        lost_acked_writes: lost_acked,
                        corrupt_votes_cast: 0,
                        corrupt_replicas_total: corrupt_total,
                    });
                }

                Ok((state, wal_stats, false))
            }
            Err(err) => {
                let class = expected_fault.unwrap_or(StorageFaultClass::WalBitrot);
                if ignore_checksum_mutation {
                    // Bug mutation: swallow WAL/snapshot corruption and return empty unquarantined state!
                    let disk = self.disks.get_mut(&node_id).expect("node disk exists");
                    disk.quarantined_corrupt = false;
                    disk.next_seq_no = SeqNo::ZERO;
                    disk.events_since_snapshot = 0;
                    disk.last_error = Some(err.to_string());
                    let rec_id = self.next_record_id("bypass");
                    let corrupt_total = self.corrupt_nodes.len() as u64;
                    self.fault_records.push(StorageFaultRecord {
                        record_id: rec_id,
                        node_id,
                        rf: self.rf,
                        fault_class: class,
                        outcome_kw: ":bypassed-corrupt-state".to_string(),
                        torn_tails_truncated: 0,
                        lost_acked_writes: u64::from(last_digest.is_some()),
                        corrupt_votes_cast: 0,
                        corrupt_replicas_total: corrupt_total,
                    });
                    return Ok((
                        ShardDurableState::new(),
                        ActorWalStatsSnapshot::default(),
                        true,
                    ));
                }

                let disk = self.disks.get_mut(&node_id).expect("node disk exists");
                disk.store = None;
                disk.quarantined_corrupt = true;
                disk.last_error = Some(err.to_string());
                self.corrupt_nodes.insert(node_id);
                self.stats.corrupt_quarantines = self.stats.corrupt_quarantines.saturating_add(1);
                let rec_id = self.next_record_id("quar");
                let corrupt_total = self.corrupt_nodes.len() as u64;
                self.fault_records.push(StorageFaultRecord {
                    record_id: rec_id,
                    node_id,
                    rf: self.rf,
                    fault_class: class,
                    outcome_kw: class.expected_outcome_kw().to_string(),
                    torn_tails_truncated: 0,
                    lost_acked_writes: 0,
                    corrupt_votes_cast: 0,
                    corrupt_replicas_total: corrupt_total,
                });
                Err(err)
            }
        }
    }

    /// Record a corrupt vote if a bypassed node casts a vote (for mutation detection).
    pub fn record_corrupt_vote(&mut self, node_id: ClusterNodeId) {
        if let Some(rec) = self
            .fault_records
            .iter_mut()
            .rev()
            .find(|r| r.node_id == node_id)
        {
            rec.corrupt_votes_cast = rec.corrupt_votes_cast.saturating_add(1);
        }
    }

    /// Record the last acknowledged digest for a node (used by tests injecting corruption directly).
    pub fn last_acked_state_digest(&self, node_id: ClusterNodeId) -> Option<u64> {
        self.disks
            .get(&node_id)
            .and_then(|d| d.last_acked_state_digest)
    }

    fn next_record_id(&mut self, tag: &str) -> String {
        let seq = self.next_record_seq;
        self.next_record_seq = self.next_record_seq.saturating_add(1);
        format!("st-{tag}-{seq}")
    }
}

fn find_stream_dir_on_disk(root: &Path) -> Option<PathBuf> {
    let streams = root.join("streams");
    let mut buckets: Vec<PathBuf> = fs::read_dir(streams)
        .ok()?
        .filter_map(Result::ok)
        .map(|e| e.path())
        .filter(|p| p.is_dir())
        .collect();
    buckets.sort();
    for bucket in buckets {
        let mut slots: Vec<PathBuf> = fs::read_dir(&bucket)
            .ok()?
            .filter_map(Result::ok)
            .map(|e| e.path())
            .filter(|p| p.is_dir())
            .collect();
        slots.sort();
        if let Some(first) = slots.into_iter().next() {
            return Some(first);
        }
    }
    None
}

fn list_wal_segments(stream_dir: &Path) -> Vec<(u64, PathBuf)> {
    let Ok(rd) = fs::read_dir(stream_dir) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for entry in rd.filter_map(Result::ok) {
        let name = entry.file_name();
        let s = name.to_string_lossy();
        if let Some(hex) = s.strip_prefix("wal_").and_then(|x| x.strip_suffix(".log")) {
            if hex.len() == 16 {
                if let Ok(seg) = u64::from_str_radix(hex, 16) {
                    out.push((seg, entry.path()));
                }
            }
        }
    }
    out.sort_by_key(|(seg, _)| *seg);
    out
}

fn flip_last_byte(path: &Path) -> Result<bool, String> {
    let mut bytes = fs::read(path).map_err(|e| format!("read {}: {e}", path.display()))?;
    if bytes.is_empty() {
        return Ok(false);
    }
    let last = bytes.len() - 1;
    bytes[last] ^= 0xA5;
    fs::write(path, bytes).map_err(|e| format!("write {}: {e}", path.display()))?;
    Ok(true)
}

fn truncate_by(path: &Path, cut_bytes: u64) -> Result<bool, String> {
    let len = fs::metadata(path)
        .map_err(|e| format!("stat {}: {e}", path.display()))?
        .len();
    if len <= cut_bytes {
        return Ok(false);
    }
    let file = OpenOptions::new()
        .write(true)
        .open(path)
        .map_err(|e| format!("open {}: {e}", path.display()))?;
    file.set_len(len - cut_bytes)
        .map_err(|e| format!("truncate {}: {e}", path.display()))?;
    Ok(true)
}

fn rewrite_snapshot_seq_ahead(path: &Path, delta: u64) -> Result<bool, String> {
    let mut bytes = fs::read(path).map_err(|e| format!("read {}: {e}", path.display()))?;
    if bytes.len() < HEADER_LEN + 8 {
        return Ok(false);
    }
    let cur_seq = u64::from_le_bytes(bytes[HEADER_LEN..HEADER_LEN + 8].try_into().unwrap());
    let new_seq = cur_seq.saturating_add(delta);
    bytes[HEADER_LEN..HEADER_LEN + 8].copy_from_slice(&new_seq.to_le_bytes());
    let new_crc = xxh3_64(&bytes[HEADER_LEN..]);
    bytes[12..20].copy_from_slice(&new_crc.to_le_bytes());
    fs::write(path, bytes).map_err(|e| format!("write {}: {e}", path.display()))?;
    Ok(true)
}
