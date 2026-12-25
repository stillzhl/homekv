//! Storage fault injector wrapping real on-disk [`HomeKvRaftLogStore`] and
//! [`HomeKvStateMachine`].
//!
//! Uses a single-threaded Tokio current-thread runtime (`block_on` strictly one
//! operation per discrete event step) so WAL segment rolling
//! (`segment_max_bytes = 512`), `meta` atomic persistence (`HKVMTA01`),
//! `HKVWAL01` per-record XXH3-64 checks, `HKVSNAP1` snapshot durability,
//! torn-tail recovery, and all 6 permanent fail-closed Raft corruption classes
//! execute deterministically against real files.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::ops::RangeBounds;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use openraft::storage::{RaftLogStorage, RaftLogStorageExt, RaftSnapshotBuilder, RaftStateMachine};
use openraft::{
    CommittedLeaderId, Entry, EntryPayload, LogId, LogState, RaftLogReader, Snapshot, SnapshotMeta,
    StorageError, StoredMembership, Vote,
};
use tokio::io::AsyncWriteExt;
use tokio::runtime::{Builder, Runtime};

use crate::cluster::sim::prng::SimPrng;
pub use crate::cluster::sim::{
    StorageFaultClass, StorageFaultRecord, StorageFaultStats, VoprBackendMode,
};
use crate::cluster::types::ClusterNodeId;
use crate::data_model::{DataCommand, DataError, DataResponse, SetCondition, TtlSpec};
use crate::raft::{
    HomeKvRaftConfig, HomeKvStateMachine, RaftCommand, RaftNode, RaftNodeId, RaftResponse,
    DEFAULT_SNAPSHOT_RECEIVE_LIMIT_BYTES,
};
use crate::raft_storage::{
    inspect_wal_dir, HomeKvRaftLogStore, RaftStorageMetricsSnapshot, RaftWalConfig,
    WalInspectionReport,
};

const WAL_MAGIC: &[u8; 8] = b"HKVWAL01";
const WAL_HEADER_LEN: usize = 20;
const WAL_DIR_NAME: &str = "wal";
const META_FILE_NAME: &str = "meta";
const SNAP_FILE_NAME: &str = "state.snap";

type AppliedStateTuple = (
    Option<LogId<RaftNodeId>>,
    StoredMembership<RaftNodeId, RaftNode>,
);
type SnapshotBundle = (SnapshotMeta<RaftNodeId, RaftNode>, Vec<u8>);
type InstallSnapshotOutcome = (Option<LogId<RaftNodeId>>, Option<LogId<RaftNodeId>>);
type ReopenOpenTuple = (
    HomeKvRaftLogStore,
    HomeKvStateMachine,
    LogState<HomeKvRaftConfig>,
    Option<LogId<RaftNodeId>>,
);

/// Small segment size forces rapid WAL rotation across simulated writes so
/// sealed-segment truncation and snapshot-purge catch-up trigger reliably.
pub const SIM_RAFT_WAL_CONFIG: RaftWalConfig = RaftWalConfig {
    segment_max_bytes: 512,
    max_linger: Duration::ZERO,
    max_batch_bytes: 16_384,
};

/// Maximum snapshot bytes accepted by simulated Raft state machines.
pub const SIM_SNAPSHOT_MAX_BYTES: usize = DEFAULT_SNAPSHOT_RECEIVE_LIMIT_BYTES;

static RAFT_TEMP_DIR_COUNTER: AtomicU64 = AtomicU64::new(1);

/// Owning temp directory guard removed automatically on drop.
#[derive(Debug)]
struct TempDirGuard {
    path: PathBuf,
}

impl TempDirGuard {
    fn create(seed: u64, force_block_fsync: bool) -> Result<Self, String> {
        let seq = RAFT_TEMP_DIR_COUNTER.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let name = format!("hkvsim-raft-{pid}-{seed}-{seq}");
        if !force_block_fsync
            && std::env::var_os("TMPDIR").is_none()
            && cfg!(target_os = "linux")
            && Path::new("/dev/shm").is_dir()
        {
            let shm_path = Path::new("/dev/shm").join(&name);
            if shm_path.exists() {
                let _ = fs::remove_dir_all(&shm_path);
            }
            if fs::create_dir_all(&shm_path).is_ok() {
                return Ok(Self { path: shm_path });
            }
        }
        let path = std::env::temp_dir().join(name);
        if path.exists() {
            let _ = fs::remove_dir_all(&path);
        }
        fs::create_dir_all(&path).map_err(|e| format!("create raft sim temp dir: {e}"))?;
        Ok(Self { path })
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

struct RaftNodeDisk {
    dir: PathBuf,
    snap_path: PathBuf,
    log_store: Option<HomeKvRaftLogStore>,
    state_machine: Option<HomeKvStateMachine>,
    transient_io_armed: bool,
    quarantined_corrupt: bool,
    last_acked_vote: Option<Vote<RaftNodeId>>,
    last_acked_committed: Option<LogId<RaftNodeId>>,
    last_acked_log_id: Option<LogId<RaftNodeId>>,
    last_acked_committed_entries: BTreeMap<u64, LogId<RaftNodeId>>,
    last_error: Option<String>,
}

/// Deterministic wrapper around per-node on-disk [`HomeKvRaftLogStore`] and
/// [`HomeKvStateMachine`] instances.
pub struct SimRaftDiskCluster {
    rt: Runtime,
    root_guard: TempDirGuard,
    rf: usize,
    max_corrupt_nodes: usize,
    disks: BTreeMap<ClusterNodeId, RaftNodeDisk>,
    corrupt_nodes: BTreeSet<ClusterNodeId>,
    fault_records: Vec<StorageFaultRecord>,
    stats: StorageFaultStats,
    next_record_seq: u64,
}

impl SimRaftDiskCluster {
    /// Open one real [`HomeKvRaftLogStore`] + [`HomeKvStateMachine`] per simulated
    /// replica inside an isolated per-run temp directory (using `/dev/shm` on
    /// Linux when `TMPDIR` is unset).
    pub fn new(seed: u64, rf: usize, node_ids: &[ClusterNodeId]) -> Result<Self, String> {
        Self::new_with_fsync(seed, rf, node_ids, false)
    }

    /// Open per-replica Raft storage; when `fsync == true`, forces the directory
    /// onto `std::env::temp_dir()` so block-backed `fsync` is exercised.
    pub fn new_with_fsync(
        seed: u64,
        rf: usize,
        node_ids: &[ClusterNodeId],
        fsync: bool,
    ) -> Result<Self, String> {
        let rt = Builder::new_current_thread()
            .enable_time()
            .build()
            .map_err(|e| format!("build single-threaded tokio runtime for raft sim: {e}"))?;
        let root_guard = TempDirGuard::create(seed, fsync)?;
        let mut disks = BTreeMap::new();

        for &node_id in node_ids {
            let dir = root_guard.path.join(format!("node-{node_id}"));
            let snap_path = dir.join(SNAP_FILE_NAME);
            let log_store = HomeKvRaftLogStore::open_with_config(&dir, SIM_RAFT_WAL_CONFIG)
                .map_err(|e| format!("open raft log store node {node_id}: {e}"))?;
            let state_machine = HomeKvStateMachine::open_with_snapshot_receive_limit(
                &snap_path,
                SIM_SNAPSHOT_MAX_BYTES,
            )
            .map_err(|e| format!("open raft state machine node {node_id}: {e}"))?;
            disks.insert(
                node_id,
                RaftNodeDisk {
                    dir,
                    snap_path,
                    log_store: Some(log_store),
                    state_machine: Some(state_machine),
                    transient_io_armed: false,
                    quarantined_corrupt: false,
                    last_acked_vote: None,
                    last_acked_committed: None,
                    last_acked_log_id: None,
                    last_acked_committed_entries: BTreeMap::new(),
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

    /// Root temp directory path (for diagnostics/tests).
    pub fn root_path(&self) -> &Path {
        &self.root_guard.path
    }

    /// Node storage directory path.
    pub fn node_dir(&self, node_id: ClusterNodeId) -> Option<&Path> {
        self.disks.get(&node_id).map(|d| d.dir.as_path())
    }

    /// Cumulative storage fault statistics.
    pub const fn stats(&self) -> &StorageFaultStats {
        &self.stats
    }

    /// All recorded storage fault recovery outcomes.
    pub fn fault_records(&self) -> &[StorageFaultRecord] {
        &self.fault_records
    }

    /// Set of replicas permanently quarantined due to corruption.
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

    /// Last storage error string recorded for `node_id`.
    pub fn last_error(&self, node_id: ClusterNodeId) -> Option<&str> {
        self.disks
            .get(&node_id)
            .and_then(|d| d.last_error.as_deref())
    }

    /// Arm a one-shot transient I/O error on `node_id`'s next append or vote write.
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

    /// Whether `node_id` has an armed transient I/O error.
    pub fn is_transient_io_armed(&self, node_id: ClusterNodeId) -> bool {
        self.disks
            .get(&node_id)
            .is_some_and(|d| d.transient_io_armed)
    }

    /// Count of `seg_*.wal` files under `<node>/wal/`.
    pub fn wal_segment_count(&self, node_id: ClusterNodeId) -> usize {
        self.disks
            .get(&node_id)
            .map(|d| list_raft_wal_segments(&d.dir.join(WAL_DIR_NAME)).len())
            .unwrap_or(0)
    }

    /// Whether `<node>/meta` exists on disk.
    pub fn has_meta_file(&self, node_id: ClusterNodeId) -> bool {
        self.disks
            .get(&node_id)
            .is_some_and(|d| d.dir.join(META_FILE_NAME).exists())
    }

    /// Whether `<node>/state.snap` exists on disk.
    pub fn has_snapshot_file(&self, node_id: ClusterNodeId) -> bool {
        self.disks
            .get(&node_id)
            .is_some_and(|d| d.snap_path.exists())
    }

    /// Read-only WAL inspection via [`inspect_wal_dir`].
    pub fn inspect_wal(&self, node_id: ClusterNodeId) -> io::Result<WalInspectionReport> {
        let disk = self
            .disks
            .get(&node_id)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "unknown node"))?;
        inspect_wal_dir(&disk.dir)
    }

    fn record_transient_io_rejection(&mut self, node_id: ClusterNodeId) {
        self.stats.transient_io_errors = self.stats.transient_io_errors.saturating_add(1);
        let rec_id = self.next_record_id("io");
        let corrupt_total = self.corrupt_nodes.len() as u64;
        self.fault_records.push(StorageFaultRecord {
            record_id: rec_id,
            backend: VoprBackendMode::Raft,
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
    }

    /// Persist a durable vote through [`HomeKvRaftLogStore::save_vote`].
    pub fn save_vote(
        &mut self,
        node_id: ClusterNodeId,
        vote: Vote<RaftNodeId>,
    ) -> Result<(), String> {
        let (store, armed) = {
            let disk = self.disks.get_mut(&node_id).ok_or("unknown node")?;
            if disk.quarantined_corrupt {
                return Err("node quarantined corrupt".into());
            }
            let armed = disk.transient_io_armed;
            if armed {
                disk.transient_io_armed = false;
                (None, true)
            } else {
                (disk.log_store.clone(), false)
            }
        };
        if armed {
            self.record_transient_io_rejection(node_id);
            return Err("injected transient vote I/O error".into());
        }
        let mut store = store.ok_or("node log store closed")?;
        self.rt
            .block_on(store.save_vote(&vote))
            .map_err(|e| format!("save_vote node {node_id}: {e}"))?;
        if let Some(disk) = self.disks.get_mut(&node_id) {
            disk.last_acked_vote = Some(vote);
        }
        Ok(())
    }

    /// Read durable vote directly from [`HomeKvRaftLogStore`].
    pub fn read_vote(&self, node_id: ClusterNodeId) -> Result<Option<Vote<RaftNodeId>>, String> {
        let mut store = self
            .disks
            .get(&node_id)
            .and_then(|d| d.log_store.clone())
            .ok_or("node log store closed")?;
        self.rt
            .block_on(store.read_vote())
            .map_err(|e| format!("read_vote node {node_id}: {e}"))
    }

    /// Persist durable committed position through [`HomeKvRaftLogStore::save_committed`].
    pub fn save_committed(
        &mut self,
        node_id: ClusterNodeId,
        committed: Option<LogId<RaftNodeId>>,
    ) -> Result<(), String> {
        let mut store = {
            let disk = self.disks.get(&node_id).ok_or("unknown node")?;
            if disk.quarantined_corrupt {
                return Err("node quarantined corrupt".into());
            }
            disk.log_store.clone().ok_or("node log store closed")?
        };
        self.rt
            .block_on(store.save_committed(committed))
            .map_err(|e| format!("save_committed node {node_id}: {e}"))?;
        let entries_to_track: Vec<(u64, LogId<RaftNodeId>)> = if let Some(c) = committed {
            let range_start = self
                .disks
                .get(&node_id)
                .and_then(|d| d.last_acked_committed.map(|prev| prev.index + 1))
                .unwrap_or(1);
            if range_start <= c.index {
                self.rt
                    .block_on(store.try_get_log_entries(range_start..=c.index))
                    .map_err(|e| format!("read newly committed entries: {e}"))?
                    .into_iter()
                    .map(|e| (e.log_id.index, e.log_id))
                    .collect()
            } else {
                Vec::new()
            }
        } else {
            Vec::new()
        };
        if let Some(disk) = self.disks.get_mut(&node_id) {
            disk.last_acked_committed = committed;
            for (idx, lid) in entries_to_track {
                disk.last_acked_committed_entries.insert(idx, lid);
            }
        }
        Ok(())
    }

    /// Read durable committed position from [`HomeKvRaftLogStore`].
    pub fn read_committed(
        &self,
        node_id: ClusterNodeId,
    ) -> Result<Option<LogId<RaftNodeId>>, String> {
        let mut store = self
            .disks
            .get(&node_id)
            .and_then(|d| d.log_store.clone())
            .ok_or("node log store closed")?;
        self.rt
            .block_on(store.read_committed())
            .map_err(|e| format!("read_committed node {node_id}: {e}"))
    }

    /// Synchronously append Raft log entries via `RaftLogStorageExt::blocking_append`
    /// on the single-threaded runtime (flushing and updating `meta` before return).
    pub fn append_entries(
        &mut self,
        node_id: ClusterNodeId,
        entries: Vec<Entry<HomeKvRaftConfig>>,
    ) -> Result<(), String> {
        let (store, armed) = {
            let disk = self.disks.get_mut(&node_id).ok_or("unknown node")?;
            if disk.quarantined_corrupt {
                return Err("node quarantined corrupt".into());
            }
            let armed = disk.transient_io_armed;
            if armed {
                disk.transient_io_armed = false;
                (None, true)
            } else {
                (disk.log_store.clone(), false)
            }
        };
        if armed {
            self.record_transient_io_rejection(node_id);
            return Err("injected transient append I/O error".into());
        }
        let mut store = store.ok_or("node log store closed")?;
        if entries.is_empty() {
            return Ok(());
        }
        let count = entries.len() as u64;
        let last_id = entries.last().map(|e| e.log_id);
        self.rt
            .block_on(store.blocking_append(entries))
            .map_err(|e| format!("blocking_append node {node_id}: {e}"))?;
        if let Some(disk) = self.disks.get_mut(&node_id) {
            if let Some(lid) = last_id {
                disk.last_acked_log_id = Some(lid);
            }
        }
        self.stats.events_persisted = self.stats.events_persisted.saturating_add(count);
        Ok(())
    }

    /// Truncate uncommitted conflicting suffix starting at `log_id` (inclusive).
    pub fn truncate(
        &mut self,
        node_id: ClusterNodeId,
        log_id: LogId<RaftNodeId>,
    ) -> Result<(), String> {
        let mut store = {
            let disk = self.disks.get(&node_id).ok_or("unknown node")?;
            if disk.quarantined_corrupt {
                return Err("node quarantined corrupt".into());
            }
            disk.log_store.clone().ok_or("node log store closed")?
        };
        self.rt
            .block_on(store.truncate(log_id))
            .map_err(|e| format!("truncate node {node_id} at {log_id:?}: {e}"))?;
        let state = self
            .rt
            .block_on(store.get_log_state())
            .map_err(|e| format!("get_log_state after truncate: {e}"))?;
        if let Some(disk) = self.disks.get_mut(&node_id) {
            disk.last_acked_log_id = state.last_log_id;
            disk.last_acked_committed_entries
                .retain(|&idx, _| idx < log_id.index);
        }
        Ok(())
    }

    /// Return current durable `LogState` from `HomeKvRaftLogStore`.
    pub fn get_log_state(
        &self,
        node_id: ClusterNodeId,
    ) -> Result<LogState<HomeKvRaftConfig>, String> {
        let mut store = self
            .disks
            .get(&node_id)
            .and_then(|d| d.log_store.clone())
            .ok_or("node log store closed")?;
        self.rt
            .block_on(store.get_log_state())
            .map_err(|e| format!("get_log_state node {node_id}: {e}"))
    }

    /// Read log entries from `HomeKvRaftLogStore` over `range`.
    pub fn get_log_entries<RB>(
        &self,
        node_id: ClusterNodeId,
        range: RB,
    ) -> Result<Vec<Entry<HomeKvRaftConfig>>, String>
    where
        RB: RangeBounds<u64> + Clone + std::fmt::Debug + Send,
    {
        let mut store = self
            .disks
            .get(&node_id)
            .and_then(|d| d.log_store.clone())
            .ok_or("node log store closed")?;
        self.rt
            .block_on(store.try_get_log_entries(range))
            .map_err(|e| format!("try_get_log_entries node {node_id}: {e}"))
    }

    /// Apply committed Raft entries to `node_id`'s real [`HomeKvStateMachine`].
    pub fn apply_to_sm(
        &mut self,
        node_id: ClusterNodeId,
        entries: Vec<Entry<HomeKvRaftConfig>>,
    ) -> Result<Vec<RaftResponse>, String> {
        let mut sm = {
            let disk = self.disks.get(&node_id).ok_or("unknown node")?;
            if disk.quarantined_corrupt {
                return Err("node quarantined corrupt".into());
            }
            disk.state_machine
                .clone()
                .ok_or("node state machine closed")?
        };
        if entries.is_empty() {
            return Ok(Vec::new());
        }
        self.rt
            .block_on(sm.apply(entries))
            .map_err(|e| format!("sm.apply node {node_id}: {e}"))
    }

    /// Return `(last_applied, membership)` from `node_id`'s [`HomeKvStateMachine`].
    pub fn applied_state(&self, node_id: ClusterNodeId) -> Result<AppliedStateTuple, String> {
        let mut sm = self
            .disks
            .get(&node_id)
            .and_then(|d| d.state_machine.clone())
            .ok_or("node state machine closed")?;
        self.rt
            .block_on(sm.applied_state())
            .map_err(|e| format!("sm.applied_state node {node_id}: {e}"))
    }

    /// Execute a linearizable read directly against `node_id`'s [`HomeKvStateMachine`].
    pub fn read_data(
        &self,
        node_id: ClusterNodeId,
        op: &DataCommand,
    ) -> Result<Result<DataResponse, DataError>, String> {
        let sm = self
            .disks
            .get(&node_id)
            .and_then(|d| d.state_machine.clone())
            .ok_or("node state machine closed")?;
        Ok(self.rt.block_on(sm.read_data(op)))
    }

    /// Compute deterministic state-machine digest on `node_id`.
    pub fn state_digest(&self, node_id: ClusterNodeId) -> Result<u64, String> {
        let sm = self
            .disks
            .get(&node_id)
            .and_then(|d| d.state_machine.clone())
            .ok_or("node state machine closed")?;
        Ok(self.rt.block_on(sm.state_digest()))
    }

    /// Read current logical clock floor on `node_id`'s [`HomeKvStateMachine`].
    pub fn logical_clock_ms(&self, node_id: ClusterNodeId) -> Result<u64, String> {
        let sm = self
            .disks
            .get(&node_id)
            .and_then(|d| d.state_machine.clone())
            .ok_or("node state machine closed")?;
        Ok(self.rt.block_on(sm.logical_clock_ms()))
    }

    /// Read cumulative idempotency dedup hit counter on `node_id`'s [`HomeKvStateMachine`].
    pub fn dedup_hits(&self, node_id: ClusterNodeId) -> Result<u64, String> {
        let sm = self
            .disks
            .get(&node_id)
            .and_then(|d| d.state_machine.clone())
            .ok_or("node state machine closed")?;
        Ok(self.rt.block_on(sm.data_metrics()).dedup_hits)
    }

    /// Read raw value bytes for `key` from `node_id`'s [`HomeKvStateMachine`].
    pub fn get_raw(&self, node_id: ClusterNodeId, key: &[u8]) -> Result<Option<Vec<u8>>, String> {
        let sm = self
            .disks
            .get(&node_id)
            .and_then(|d| d.state_machine.clone())
            .ok_or("node state machine closed")?;
        Ok(self.rt.block_on(sm.get(key)))
    }

    /// Read current durable snapshot from `node_id`'s [`HomeKvStateMachine`].
    pub fn current_snapshot(
        &self,
        node_id: ClusterNodeId,
    ) -> Result<Option<SnapshotBundle>, String> {
        let mut sm = self
            .disks
            .get(&node_id)
            .and_then(|d| d.state_machine.clone())
            .ok_or("node state machine closed")?;
        Ok(self
            .rt
            .block_on(sm.get_current_snapshot())
            .map_err(|e| format!("get_current_snapshot node {node_id}: {e}"))?
            .map(|snap| (snap.meta, snap.snapshot.into_inner())))
    }

    /// Build a real durable `HKVSNAP1` snapshot on `node_id` and optionally call
    /// [`HomeKvRaftLogStore::purge_through_snapshot`] through `purge_target`.
    pub fn build_snapshot_and_purge(
        &mut self,
        node_id: ClusterNodeId,
        purge_target: Option<LogId<RaftNodeId>>,
    ) -> Result<(SnapshotMeta<RaftNodeId, RaftNode>, Vec<u8>), String> {
        let (mut store, mut sm) = {
            let disk = self.disks.get(&node_id).ok_or("unknown node")?;
            if disk.quarantined_corrupt {
                return Err("node quarantined corrupt".into());
            }
            (
                disk.log_store.clone().ok_or("node log store closed")?,
                disk.state_machine
                    .clone()
                    .ok_or("node state machine closed")?,
            )
        };
        let mut builder = self.rt.block_on(sm.get_snapshot_builder());
        let snap: Snapshot<HomeKvRaftConfig> = self
            .rt
            .block_on(builder.build_snapshot())
            .map_err(|e| format!("build_snapshot node {node_id}: {e}"))?;
        self.stats.snapshots_saved = self.stats.snapshots_saved.saturating_add(1);

        if let Some(target) = purge_target {
            let prev_purges = store.metrics().purges;
            self.rt
                .block_on(store.purge_through_snapshot(&mut sm, target))
                .map_err(|e| format!("purge_through_snapshot node {node_id} {target:?}: {e}"))?;
            if store.metrics().purges > prev_purges {
                self.stats.compactions_completed =
                    self.stats.compactions_completed.saturating_add(1);
            }
            if let Some(disk) = self.disks.get_mut(&node_id) {
                disk.last_acked_committed_entries
                    .retain(|&idx, _| idx > target.index);
            }
        }
        Ok((snap.meta, snap.snapshot.into_inner()))
    }

    /// Receive and install a snapshot via `begin_receiving_snapshot` +
    /// `install_snapshot`, then optionally purge the follower's log store through
    /// the installed snapshot identity (matching OpenRaft's catch-up protocol).
    pub fn install_snapshot(
        &mut self,
        node_id: ClusterNodeId,
        meta: &SnapshotMeta<RaftNodeId, RaftNode>,
        bytes: &[u8],
    ) -> Result<InstallSnapshotOutcome, String> {
        let (mut store, mut sm) = {
            let disk = self.disks.get(&node_id).ok_or("unknown node")?;
            if disk.quarantined_corrupt {
                return Err("node quarantined corrupt".into());
            }
            (
                disk.log_store.clone().ok_or("node log store closed")?,
                disk.state_machine
                    .clone()
                    .ok_or("node state machine closed")?,
            )
        };
        let (prev_applied, _) = self
            .rt
            .block_on(sm.applied_state())
            .map_err(|e| format!("pre install applied_state node {node_id}: {e}"))?;

        let mut receiver = self
            .rt
            .block_on(sm.begin_receiving_snapshot())
            .map_err(|e| format!("begin_receiving_snapshot node {node_id}: {e}"))?;
        self.rt
            .block_on(receiver.write_all(bytes))
            .map_err(|e| format!("write snapshot bytes node {node_id}: {e}"))?;
        self.rt
            .block_on(sm.install_snapshot(meta, receiver))
            .map_err(|e| format!("install_snapshot node {node_id}: {e}"))?;

        if let Some(covered) = meta.last_log_id {
            let log_state = self
                .rt
                .block_on(store.get_log_state())
                .map_err(|e| format!("log_state after install_snapshot: {e}"))?;
            // If the follower holds a conflicting entry at `covered.index` with a
            // different leader/term, truncate uncommitted suffix before purging.
            if log_state
                .last_log_id
                .is_some_and(|last| last.index >= covered.index)
            {
                let purged_idx = log_state.last_purged_log_id.map(|p| p.index).unwrap_or(0);
                if covered.index > purged_idx {
                    let local = self
                        .rt
                        .block_on(store.try_get_log_entries(covered.index..=covered.index))
                        .map_err(|e| format!("check covered entry: {e}"))?;
                    if local.first().is_some_and(|e| e.log_id != covered) {
                        self.rt
                            .block_on(store.truncate(covered))
                            .map_err(|e| format!("truncate conflict before purge: {e}"))?;
                    }
                }
            }
            let prev_purges = store.metrics().purges;
            self.rt
                .block_on(store.purge_through_snapshot(&mut sm, covered))
                .map_err(|e| format!("follower purge_through_snapshot node {node_id}: {e}"))?;
            if store.metrics().purges > prev_purges {
                self.stats.compactions_completed =
                    self.stats.compactions_completed.saturating_add(1);
            }
            if let Some(disk) = self.disks.get_mut(&node_id) {
                if disk
                    .last_acked_committed
                    .map(|c| c.index < covered.index)
                    .unwrap_or(true)
                {
                    disk.last_acked_committed = Some(covered);
                }
                if disk
                    .last_acked_log_id
                    .map(|l| l.index < covered.index)
                    .unwrap_or(true)
                {
                    disk.last_acked_log_id = Some(covered);
                }
                disk.last_acked_committed_entries
                    .retain(|&idx, _| idx > covered.index);
            }
        }

        let (post_applied, _) = self
            .rt
            .block_on(sm.applied_state())
            .map_err(|e| format!("post install applied_state node {node_id}: {e}"))?;
        Ok((prev_applied, post_applied))
    }

    /// Simulate abrupt process death by closing both `HomeKvRaftLogStore` and
    /// `HomeKvStateMachine` handles.
    pub fn crash_and_close(&mut self, node_id: ClusterNodeId) {
        if let Some(disk) = self.disks.get_mut(&node_id) {
            disk.log_store = None;
            disk.state_machine = None;
        }
    }

    /// Append a partial/unacked WAL frame to the newest `wal/seg_*.wal` file of
    /// `node_id`. Must be called after `crash_and_close(node_id)`.
    pub fn inject_active_torn_tail(
        &mut self,
        node_id: ClusterNodeId,
        prng: &mut SimPrng,
    ) -> Result<bool, String> {
        let Some(disk) = self.disks.get(&node_id) else {
            return Ok(false);
        };
        let segs = list_raft_wal_segments(&disk.dir.join(WAL_DIR_NAME));
        let Some((_, _, newest_path)) = segs.last() else {
            return Ok(false);
        };
        let mut file = OpenOptions::new()
            .append(true)
            .open(newest_path)
            .map_err(|e| format!("open newest raft wal for torn tail: {e}"))?;
        if prng.chance_ppm(500_000) {
            let prefix_len = prng.range_inclusive_u64(3, 19) as usize;
            let mut partial = vec![0u8; prefix_len];
            let copy_len = prefix_len.min(WAL_MAGIC.len());
            partial[..copy_len].copy_from_slice(&WAL_MAGIC[..copy_len]);
            file.write_all(&partial)
                .map_err(|e| format!("write partial raft wal header: {e}"))?;
        } else {
            let mut buf = Vec::with_capacity(WAL_HEADER_LEN + 12);
            buf.extend_from_slice(WAL_MAGIC);
            buf.extend_from_slice(&64_u32.to_le_bytes());
            buf.extend_from_slice(&0xDEAD_BEEF_CAFE_BABE_u64.to_le_bytes());
            buf.extend_from_slice(&[0x5A; 12]);
            file.write_all(&buf)
                .map_err(|e| format!("write partial raft wal body: {e}"))?;
        }
        drop(file);
        self.stats.active_torn_tails_injected =
            self.stats.active_torn_tails_injected.saturating_add(1);
        Ok(true)
    }

    /// Inject one of the 6 Raft permanent corruption classes on `node_id`'s
    /// real on-disk files. Refuses `CorruptId` and respects the `(RF - 1) / 2`
    /// minority cap unless `ignore_cap` is true.
    pub fn inject_permanent_corruption(
        &mut self,
        node_id: ClusterNodeId,
        class: StorageFaultClass,
        ignore_cap: bool,
    ) -> Result<bool, String> {
        if !class.is_raft_supported() {
            return Err(format!(
                "{class:?} is not supported on cluster-raft storage"
            ));
        }
        if !class.is_permanent_corruption() {
            return Err(format!("{class:?} is not a permanent corruption class"));
        }
        if !ignore_cap
            && !self.corrupt_nodes.contains(&node_id)
            && self.corrupt_nodes.len() >= self.max_corrupt_nodes
        {
            return Ok(false);
        }
        let Some(disk) = self.disks.get(&node_id) else {
            return Ok(false);
        };
        let wal_dir = disk.dir.join(WAL_DIR_NAME);
        let meta_path = disk.dir.join(META_FILE_NAME);
        let snap_path = disk.snap_path.clone();
        let wal_tail_idx = disk.last_acked_log_id.map(|id| id.index).unwrap_or(0);
        let wal_term = disk
            .last_acked_log_id
            .map(|id| id.leader_id.term)
            .unwrap_or(1)
            .max(1);

        let mutated = match class {
            StorageFaultClass::WalBitrot => {
                let segs = list_raft_wal_segments(&wal_dir);
                let Some((_, _, newest_path)) = segs.last() else {
                    return Ok(false);
                };
                flip_last_byte(newest_path)?
            }
            StorageFaultClass::SealedWalTruncation => {
                let segs = list_raft_wal_segments(&wal_dir);
                if segs.len() < 2 {
                    return Ok(false);
                }
                truncate_by(&segs[0].2, 5)?
            }
            StorageFaultClass::AckedPrefixTruncated => {
                let segs = list_raft_wal_segments(&wal_dir);
                let Some((_, _, newest_path)) = segs.last() else {
                    return Ok(false);
                };
                let len = fs::metadata(newest_path)
                    .map_err(|e| format!("stat raft wal: {e}"))?
                    .len();
                if len == 0 {
                    return Ok(false);
                }
                OpenOptions::new()
                    .write(true)
                    .open(newest_path)
                    .and_then(|f| f.set_len(0))
                    .map_err(|e| format!("truncate raft acked prefix: {e}"))?;
                true
            }
            StorageFaultClass::SnapshotAheadOfWal => {
                if !snap_path.exists() {
                    return Ok(false);
                }
                // Build a genuinely checksummed HKVSNAP1 image via a scratch
                // HomeKvStateMachine whose last_applied index sits far past WAL tail.
                let ahead_idx = wal_tail_idx.saturating_add(1_000);
                let mut scratch = HomeKvStateMachine::default();
                let entry = Entry {
                    log_id: LogId::new(CommittedLeaderId::new(wal_term, node_id), ahead_idx),
                    payload: EntryPayload::Blank,
                };
                self.rt
                    .block_on(scratch.apply(vec![entry]))
                    .map_err(|e| format!("scratch apply for snapshot-ahead-of-wal: {e}"))?;
                let mut builder = self.rt.block_on(scratch.get_snapshot_builder());
                let snap = self
                    .rt
                    .block_on(builder.build_snapshot())
                    .map_err(|e| format!("scratch build_snapshot: {e}"))?;
                fs::write(&snap_path, snap.snapshot.into_inner())
                    .map_err(|e| format!("overwrite ahead state.snap: {e}"))?;
                true
            }
            StorageFaultClass::CorruptSnapshot => {
                if !snap_path.exists() {
                    return Ok(false);
                }
                flip_last_byte(&snap_path)?
            }
            StorageFaultClass::CorruptMeta => {
                if !meta_path.exists() {
                    return Ok(false);
                }
                flip_last_byte(&meta_path)?
            }
            StorageFaultClass::CorruptId
            | StorageFaultClass::ActiveWalTornTail
            | StorageFaultClass::TransientIoError => false,
        };

        if mutated {
            self.corrupt_nodes.insert(node_id);
            self.stats.permanent_corruptions_injected =
                self.stats.permanent_corruptions_injected.saturating_add(1);
        }
        Ok(mutated)
    }

    /// Reopen `node_id`'s [`HomeKvRaftLogStore`] and [`HomeKvStateMachine`],
    /// checking torn-tail recovery, cross-file `SnapshotAheadOfWal`, and durable
    /// `last_acked` retention across reboot.
    ///
    /// Returns `(log_metrics, was_corrupt_bypassed, lost_acked_writes)` on `Ok`,
    /// or `Err` when the replica fails closed and is quarantined.
    pub fn reopen_and_recover(
        &mut self,
        node_id: ClusterNodeId,
        expected_fault: Option<StorageFaultClass>,
        ignore_corruption_mutation: bool,
    ) -> Result<(RaftStorageMetricsSnapshot, bool, u64), String> {
        let (dir, snap_path, last_vote, last_committed, last_log_id, last_committed_entries) = {
            let disk = self.disks.get(&node_id).ok_or("unknown node")?;
            (
                disk.dir.clone(),
                disk.snap_path.clone(),
                disk.last_acked_vote,
                disk.last_acked_committed,
                disk.last_acked_log_id,
                disk.last_acked_committed_entries.clone(),
            )
        };

        let open_res: Result<ReopenOpenTuple, String> = (|| {
            let mut store = HomeKvRaftLogStore::open_with_config(&dir, SIM_RAFT_WAL_CONFIG)
                .map_err(|e| format!("open raft log store failed: {e}"))?;
            let mut sm = HomeKvStateMachine::open_with_snapshot_receive_limit(
                &snap_path,
                SIM_SNAPSHOT_MAX_BYTES,
            )
            .map_err(|e| format!("open raft state machine failed: {e}"))?;
            let log_state = self
                .rt
                .block_on(store.get_log_state())
                .map_err(|e| format!("get_log_state on reopen failed: {e}"))?;
            let (sm_last_applied, _) = self
                .rt
                .block_on(sm.applied_state())
                .map_err(|e| format!("sm.applied_state on reopen failed: {e}"))?;
            let wal_last_idx = log_state.last_log_id.map(|id| id.index).unwrap_or(0);
            let sm_last_idx = sm_last_applied.map(|id| id.index).unwrap_or(0);
            if sm_last_idx > wal_last_idx {
                return Err(format!(
                    "snapshot last_applied index {sm_last_idx} exceeds WAL last_log_id index {wal_last_idx}"
                ));
            }
            Ok((store, sm, log_state, sm_last_applied))
        })();

        match open_res {
            Ok((mut store, sm, log_state, _sm_last_applied)) => {
                let metrics = store.metrics();
                let rec_vote = self
                    .rt
                    .block_on(store.read_vote())
                    .map_err(|e| format!("read_vote on reopen: {e}"))?;
                let rec_committed = self
                    .rt
                    .block_on(store.read_committed())
                    .map_err(|e| format!("read_committed on reopen: {e}"))?;
                let purged_idx = log_state.last_purged_log_id.map(|p| p.index).unwrap_or(0);

                let mut lost_acked = 0u64;
                if let Some(prev_v) = last_vote {
                    if rec_vote.is_none_or(|rv| rv < prev_v) {
                        lost_acked += 1;
                    }
                }
                if let Some(prev_c) = last_committed {
                    if rec_committed.is_none_or(|rc| rc.index < prev_c.index) {
                        lost_acked += 1;
                    }
                }
                if let Some(prev_tail) = last_log_id {
                    if log_state
                        .last_log_id
                        .is_none_or(|rt| rt.index < prev_tail.index)
                    {
                        lost_acked += 1;
                    }
                }
                for (&idx, &expected_lid) in &last_committed_entries {
                    if idx <= purged_idx {
                        continue;
                    }
                    let got = self
                        .rt
                        .block_on(store.try_get_log_entries(idx..=idx))
                        .ok()
                        .and_then(|v| v.into_iter().next())
                        .map(|e| e.log_id);
                    if got != Some(expected_lid) {
                        lost_acked += 1;
                    }
                }

                let disk = self.disks.get_mut(&node_id).expect("node disk exists");
                disk.log_store = Some(store);
                disk.state_machine = Some(sm);
                disk.last_error = None;

                self.stats.torn_tails_truncated = self
                    .stats
                    .torn_tails_truncated
                    .saturating_add(metrics.torn_tail_truncations);

                if expected_fault == Some(StorageFaultClass::ActiveWalTornTail)
                    || metrics.torn_tail_truncations > 0
                {
                    let rec_id = self.next_record_id("torn");
                    let corrupt_total = self.corrupt_nodes.len() as u64;
                    self.fault_records.push(StorageFaultRecord {
                        record_id: rec_id,
                        backend: VoprBackendMode::Raft,
                        node_id,
                        rf: self.rf,
                        fault_class: StorageFaultClass::ActiveWalTornTail,
                        outcome_kw: StorageFaultClass::ActiveWalTornTail
                            .expected_outcome_kw()
                            .to_string(),
                        torn_tails_truncated: metrics.torn_tail_truncations,
                        lost_acked_writes: lost_acked,
                        corrupt_votes_cast: 0,
                        corrupt_replicas_total: corrupt_total,
                    });
                }

                Ok((metrics, false, lost_acked))
            }
            Err(err) => {
                let class = expected_fault.unwrap_or(StorageFaultClass::WalBitrot);
                if ignore_corruption_mutation {
                    // Negative-control bug mutation: swallow corruption, wipe to
                    // empty unquarantined state, and keep participating!
                    let _ = fs::remove_dir_all(&dir);
                    let fresh_store =
                        HomeKvRaftLogStore::open_with_config(&dir, SIM_RAFT_WAL_CONFIG)
                            .map_err(|e| format!("reopen fresh after bypass: {e}"))?;
                    let fresh_sm = HomeKvStateMachine::open_with_snapshot_receive_limit(
                        &snap_path,
                        SIM_SNAPSHOT_MAX_BYTES,
                    )
                    .map_err(|e| format!("reopen fresh sm after bypass: {e}"))?;
                    let metrics = fresh_store.metrics();
                    let lost_acked = u64::from(last_log_id.is_some() || last_vote.is_some());
                    let disk = self.disks.get_mut(&node_id).expect("node disk exists");
                    disk.log_store = Some(fresh_store);
                    disk.state_machine = Some(fresh_sm);
                    disk.quarantined_corrupt = false;
                    disk.last_acked_vote = None;
                    disk.last_acked_committed = None;
                    disk.last_acked_log_id = None;
                    disk.last_acked_committed_entries.clear();
                    disk.last_error = Some(err);
                    let rec_id = self.next_record_id("bypass");
                    let corrupt_total = self.corrupt_nodes.len() as u64;
                    self.fault_records.push(StorageFaultRecord {
                        record_id: rec_id,
                        backend: VoprBackendMode::Raft,
                        node_id,
                        rf: self.rf,
                        fault_class: class,
                        outcome_kw: ":bypassed-corrupt-state".to_string(),
                        torn_tails_truncated: 0,
                        lost_acked_writes: lost_acked,
                        corrupt_votes_cast: 0,
                        corrupt_replicas_total: corrupt_total,
                    });
                    return Ok((metrics, true, lost_acked));
                }

                let disk = self.disks.get_mut(&node_id).expect("node disk exists");
                disk.log_store = None;
                disk.state_machine = None;
                disk.quarantined_corrupt = true;
                disk.last_error = Some(err.clone());
                self.corrupt_nodes.insert(node_id);
                self.stats.corrupt_quarantines = self.stats.corrupt_quarantines.saturating_add(1);
                let rec_id = self.next_record_id("quar");
                let corrupt_total = self.corrupt_nodes.len() as u64;
                self.fault_records.push(StorageFaultRecord {
                    record_id: rec_id,
                    backend: VoprBackendMode::Raft,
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

    /// Record a corrupt vote cast by a bypassed Raft replica (for mutation detection).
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

    /// Force an explicit storage fault check outcome onto the fault record list
    /// if a permanent corruption was triggered outside reboot recovery.
    pub fn last_acked_log_id(&self, node_id: ClusterNodeId) -> Option<LogId<RaftNodeId>> {
        self.disks.get(&node_id).and_then(|d| d.last_acked_log_id)
    }

    /// Read current snapshot-receive limit used by each replica.
    pub const fn snapshot_max_bytes(&self) -> usize {
        SIM_SNAPSHOT_MAX_BYTES
    }

    fn next_record_id(&mut self, tag: &str) -> String {
        let seq = self.next_record_seq;
        self.next_record_seq = self.next_record_seq.saturating_add(1);
        format!("rst-{tag}-{seq}")
    }
}

/// Exercise all 8 [`StorageFaultClass::RAFT_ALL`] classes directly against real
/// on-disk [`HomeKvRaftLogStore`] and [`HomeKvStateMachine`] instances.
pub fn run_all_raft_storage_fault_checks(seed: u64) -> Result<Vec<StorageFaultRecord>, String> {
    let mut all_records = Vec::new();
    for (idx, class) in StorageFaultClass::RAFT_ALL.iter().copied().enumerate() {
        let mut prng = SimPrng::from_seed(seed.saturating_add(idx as u64 * 17));
        let mut disk = SimRaftDiskCluster::new(seed.saturating_add(idx as u64), 3, &[1, 2, 3])?;

        // Seed 6 initial entries, snapshot & purge through 4, then append 12 more
        // padded entries so `state.snap`, `meta`, and >= 2 WAL segments exist.
        disk.save_vote(1, Vote::new_committed(1, 1))?;
        let mut entries = Vec::with_capacity(6);
        for i in 1..=6u64 {
            entries.push(Entry {
                log_id: LogId::new(CommittedLeaderId::new(1, 1), i),
                payload: EntryPayload::Normal(RaftCommand::Data {
                    command_ts_ms: 1_000 + i,
                    token: None,
                    op: DataCommand::Set {
                        key: format!("rk-{i}").into_bytes(),
                        value: vec![b'x'; 128],
                        condition: SetCondition::Always,
                        ttl: TtlSpec::Clear,
                        return_prev: false,
                    },
                }),
            });
        }
        disk.append_entries(1, entries.clone())?;
        disk.save_committed(1, Some(LogId::new(CommittedLeaderId::new(1, 1), 6)))?;
        disk.apply_to_sm(1, entries)?;
        let _ =
            disk.build_snapshot_and_purge(1, Some(LogId::new(CommittedLeaderId::new(1, 1), 4)))?;

        let mut tail_entries = Vec::with_capacity(12);
        for i in 7..=18u64 {
            tail_entries.push(Entry {
                log_id: LogId::new(CommittedLeaderId::new(1, 1), i),
                payload: EntryPayload::Normal(RaftCommand::Data {
                    command_ts_ms: 1_000 + i,
                    token: None,
                    op: DataCommand::Set {
                        key: format!("rk-{i}").into_bytes(),
                        value: vec![b'y'; 160],
                        condition: SetCondition::Always,
                        ttl: TtlSpec::Clear,
                        return_prev: false,
                    },
                }),
            });
        }
        disk.append_entries(1, tail_entries)?;
        disk.save_committed(1, Some(LogId::new(CommittedLeaderId::new(1, 1), 18)))?;

        if disk.wal_segment_count(1) < 2 {
            return Err(format!(
                "expected >= 2 WAL segments for {class:?}, got {}",
                disk.wal_segment_count(1)
            ));
        }
        if !disk.has_meta_file(1) || !disk.has_snapshot_file(1) {
            return Err(format!("expected meta and state.snap for {class:?}"));
        }

        match class {
            StorageFaultClass::TransientIoError => {
                let before_last = disk.last_acked_log_id(1);
                disk.arm_transient_io_error(1);
                let bad_entry = Entry {
                    log_id: LogId::new(CommittedLeaderId::new(1, 1), 19),
                    payload: EntryPayload::Blank,
                };
                if disk.append_entries(1, vec![bad_entry]).is_ok() {
                    return Err("TransientIoError append must fail".into());
                }
                disk.crash_and_close(1);
                let (_m, bypassed, lost) = disk.reopen_and_recover(1, None, false)?;
                if bypassed || lost != 0 || disk.last_acked_log_id(1) != before_last {
                    return Err("TransientIoError mutated or lost durable state".into());
                }
            }
            StorageFaultClass::ActiveWalTornTail => {
                let before_last = disk.last_acked_log_id(1);
                disk.crash_and_close(1);
                if !disk.inject_active_torn_tail(1, &mut prng)? {
                    return Err("failed to inject ActiveWalTornTail".into());
                }
                let (metrics, bypassed, lost) = disk.reopen_and_recover(1, Some(class), false)?;
                if bypassed || lost != 0 || metrics.torn_tail_truncations < 1 {
                    return Err(format!(
                        "ActiveWalTornTail recovery invalid: bypassed={bypassed} lost={lost} torn={}",
                        metrics.torn_tail_truncations
                    ));
                }
                if disk.get_log_state(1)?.last_log_id != before_last {
                    return Err("ActiveWalTornTail changed last_log_id".into());
                }
            }
            perm => {
                disk.crash_and_close(1);
                if !disk.inject_permanent_corruption(1, perm, false)? {
                    return Err(format!("failed to inject permanent corruption {perm:?}"));
                }
                if disk.reopen_and_recover(1, Some(perm), false).is_ok() {
                    return Err(format!("{perm:?} must fail closed"));
                }
                if !disk.is_quarantined(1) || disk.corrupt_nodes().len() != 1 {
                    return Err(format!("{perm:?} failed to quarantine node 1"));
                }
                // RF=3 minority cap is 1: node 2 must be refused!
                disk.crash_and_close(2);
                if disk.inject_permanent_corruption(2, perm, false)? {
                    return Err(format!("{perm:?} violated RF=3 minority corruption cap"));
                }
            }
        }
        all_records.extend_from_slice(disk.fault_records());
    }
    Ok(all_records)
}

fn list_raft_wal_segments(wal_dir: &Path) -> Vec<(u64, u64, PathBuf)> {
    let Ok(rd) = fs::read_dir(wal_dir) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for entry in rd.filter_map(Result::ok) {
        let name = entry.file_name();
        let Some(s) = name.to_str() else { continue };
        if let Some(rest) = s.strip_prefix("seg_").and_then(|x| x.strip_suffix(".wal")) {
            if let Some((first_s, seq_s)) = rest.split_once('_') {
                if let (Ok(first), Ok(seq)) = (first_s.parse::<u64>(), seq_s.parse::<u64>()) {
                    out.push((first, seq, entry.path()));
                }
            }
        }
    }
    out.sort_by_key(|(first, seq, _)| (*first, *seq));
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

// Re-export StorageError check helper for convenience when tests inspect errors.
#[allow(dead_code)]
fn _assert_sm_error_type(_e: StorageError<RaftNodeId>) {}
