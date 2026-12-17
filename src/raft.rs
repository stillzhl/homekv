use std::collections::BTreeMap;
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Cursor, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::pin::Pin;
#[cfg(test)]
use std::sync::atomic::AtomicU8;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use openraft::error::{CheckIsLeaderError, ClientWriteError, RaftError};
use openraft::raft::Raft;
use openraft::storage::{RaftSnapshotBuilder, RaftStateMachine, Snapshot, SnapshotMeta};
use openraft::{
    BasicNode, Entry, EntryPayload, LogId, OptionalSend, ServerState, StorageError, StorageIOError,
    StoredMembership,
};
use serde_derive::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncSeek, AsyncWrite, ReadBuf};
use tokio::sync::{watch, RwLock};
use tokio::task::JoinHandle;
use xxhash_rust::xxh3::xxh3_64;

use crate::data_model::{
    Clock, DataCommand, DataError, DataModelLimits, DataModelMetricsSnapshot, DataResponse,
    DataValue, ExpirySweeper, IdempotencySession, IdempotencyToken, ProposalClock, SeededRng,
    ShardData, SystemClock,
};
use crate::placement::{
    CatalogCommand, CatalogResponse, PlacementCatalog, PlacementError, CATALOG_STATE_KEY,
};

pub type RaftNodeId = u64;
pub type RaftNode = BasicNode;

#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
pub enum RaftMutation {
    Set { key: Vec<u8>, value: Vec<u8> },
    Delete { key: Vec<u8> },
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub enum RaftCommand {
    Set {
        key: Vec<u8>,
        value: Vec<u8>,
    },
    Delete {
        key: Vec<u8>,
    },
    Batch {
        mutations: Vec<RaftMutation>,
    },
    Initialize {
        key: Vec<u8>,
        value: Vec<u8>,
    },
    /// Atomically apply a placement catalog command against the reserved
    /// catalog key. The command (including its expected epoch) is validated
    /// inside the state machine in replicated log order, so concurrent
    /// controllers get fail-closed rejections instead of lost updates.
    CatalogMutation {
        command: CatalogCommand,
    },
    Data {
        command_ts_ms: u64,
        token: Option<IdempotencyToken>,
        op: DataCommand,
    },
    ExpireBatch {
        as_of_ts_ms: u64,
        keys: Vec<Vec<u8>>,
    },
}

impl fmt::Display for RaftCommand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Set { key, value } => write!(f, "set({},{})", key.len(), value.len()),
            Self::Delete { key } => write!(f, "delete({})", key.len()),
            Self::Batch { mutations } => write!(f, "batch({})", mutations.len()),
            Self::Initialize { key, value } => {
                write!(f, "initialize({},{})", key.len(), value.len())
            }
            Self::CatalogMutation { command } => write!(f, "catalog-mutation({command:?})"),
            Self::Data {
                command_ts_ms,
                token,
                op,
            } => write!(
                f,
                "data(ts={command_ts_ms},tok={},key={})",
                token.is_some(),
                op.key().len()
            ),
            Self::ExpireBatch { as_of_ts_ms, keys } => {
                write!(f, "expire-batch(ts={as_of_ts_ms},keys={})", keys.len())
            }
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
pub enum RaftResponse {
    Applied {
        mutations: u32,
    },
    EmptyBatch,
    Noop,
    AlreadyPresent,
    Conflict,
    /// A catalog mutation was applied; carries the catalog-level response.
    CatalogApplied {
        response: CatalogResponse,
    },
    /// The catalog key is absent and the command was not a bootstrap.
    CatalogNotInitialized,
    /// The catalog snapshot under the reserved key is corrupt.
    CatalogCorrupt,
    /// The catalog command was deterministically rejected; the log and the
    /// snapshot are unchanged.
    CatalogRejected {
        error: PlacementError,
    },
    Data(Result<DataResponse, DataError>),
    Expired {
        count: u64,
    },
}

impl fmt::Display for RaftResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Applied { mutations } => write!(f, "applied({mutations})"),
            Self::EmptyBatch => write!(f, "empty-batch"),
            Self::Noop => write!(f, "noop"),
            Self::AlreadyPresent => write!(f, "already-present"),
            Self::Conflict => write!(f, "conflict"),
            Self::CatalogApplied { response } => write!(f, "catalog-applied({response:?})"),
            Self::CatalogNotInitialized => write!(f, "catalog-not-initialized"),
            Self::CatalogCorrupt => write!(f, "catalog-corrupt"),
            Self::CatalogRejected { error } => write!(f, "catalog-rejected({error})"),
            Self::Data(Ok(_)) => write!(f, "data-ok"),
            Self::Data(Err(err)) => write!(f, "data-err({err})"),
            Self::Expired { count } => write!(f, "expired({count})"),
        }
    }
}

pub const DEFAULT_SNAPSHOT_RECEIVE_LIMIT_BYTES: usize = 64 * 1024 * 1024;

pub struct HomeKvSnapshotData {
    inner: Cursor<Vec<u8>>,
    max_bytes: usize,
    receive_metrics: Option<HomeKvStateMachineMetrics>,
}

impl HomeKvSnapshotData {
    fn receiving(max_bytes: usize, metrics: HomeKvStateMachineMetrics) -> Self {
        Self {
            inner: Cursor::new(Vec::new()),
            max_bytes,
            receive_metrics: Some(metrics),
        }
    }

    // OpenRaft can split or retry the envelope at arbitrary offsets. Inspect
    // just the magic and length as they would look after this write, without
    // growing the receive buffer or trusting a wire length as a usize.
    fn declared_size_exceeds_limit(&self, position: usize, buf: &[u8]) -> bool {
        const PREFIX: usize = 16;
        let existing = self.inner.get_ref();
        if position >= PREFIX || existing.len().max(position + buf.len()) < PREFIX {
            return false;
        }
        let mut header = [0; PREFIX];
        let old = existing.len().min(PREFIX);
        header[..old].copy_from_slice(&existing[..old]);
        let n = buf.len().min(PREFIX - position);
        header[position..position + n].copy_from_slice(&buf[..n]);
        let payload = u64::from_le_bytes(header[8..].try_into().unwrap());
        &header[..8] == SNAPSHOT_MAGIC
            && (self.max_bytes < SNAPSHOT_HEADER_LEN
                || payload > (self.max_bytes - SNAPSHOT_HEADER_LEN) as u64)
    }

    pub fn into_inner(self) -> Vec<u8> {
        self.inner.into_inner()
    }
    pub fn len(&self) -> usize {
        self.inner.get_ref().len()
    }
    pub fn is_empty(&self) -> bool {
        self.inner.get_ref().is_empty()
    }
}

impl From<Vec<u8>> for HomeKvSnapshotData {
    fn from(bytes: Vec<u8>) -> Self {
        Self {
            max_bytes: bytes.len().max(1),
            inner: Cursor::new(bytes),
            receive_metrics: None,
        }
    }
}

impl io::Read for HomeKvSnapshotData {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        io::Read::read(&mut self.inner, buf)
    }
}

impl AsyncRead for HomeKvSnapshotData {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for HomeKvSnapshotData {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let position = usize::try_from(this.inner.position()).unwrap_or(usize::MAX);
        if position > this.max_bytes
            || buf.len() > this.max_bytes - position
            || (this.receive_metrics.is_some() && this.declared_size_exceeds_limit(position, buf))
        {
            if let Some(metrics) = &this.receive_metrics {
                metrics.record_snapshot_receive_rejection();
            }
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "snapshot receive capacity exceeded",
            )));
        }
        let result = Pin::new(&mut this.inner).poll_write(cx, buf);
        if let Poll::Ready(Ok(_)) = &result {
            if let Some(metrics) = &this.receive_metrics {
                metrics.record_snapshot_receive_progress(this.inner.get_ref().len());
            }
        }
        result
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

impl AsyncSeek for HomeKvSnapshotData {
    fn start_seek(self: Pin<&mut Self>, position: SeekFrom) -> io::Result<()> {
        Pin::new(&mut self.get_mut().inner).start_seek(position)
    }
    fn poll_complete(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<u64>> {
        Pin::new(&mut self.get_mut().inner).poll_complete(cx)
    }
}

openraft::declare_raft_types!(
    pub HomeKvRaftConfig:
        D = RaftCommand,
        R = RaftResponse,
        NodeId = RaftNodeId,
        Node = RaftNode,
        SnapshotData = HomeKvSnapshotData,
);

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct StateMachineView {
    pub last_applied: Option<LogId<RaftNodeId>>,
    pub membership: StoredMembership<RaftNodeId, RaftNode>,
    pub data: BTreeMap<Vec<u8>, Vec<u8>>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct StateMachineViewV2 {
    pub last_applied: Option<LogId<RaftNodeId>>,
    pub membership: StoredMembership<RaftNodeId, RaftNode>,
    pub data: ShardData,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ReplicatedDataError {
    NotLeader { leader_hint: Option<RaftNodeId> },
    Consensus(String),
    Data(DataError),
}

impl fmt::Display for ReplicatedDataError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotLeader { leader_hint } => {
                write!(f, "not raft leader (hint={leader_hint:?})")
            }
            Self::Consensus(msg) => write!(f, "raft consensus error: {msg}"),
            Self::Data(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for ReplicatedDataError {}

impl From<DataError> for ReplicatedDataError {
    fn from(err: DataError) -> Self {
        Self::Data(err)
    }
}

pub async fn execute_replicated_data(
    raft: &Raft<HomeKvRaftConfig>,
    state_machine: &HomeKvStateMachine,
    command_ts_ms: u64,
    token: Option<IdempotencyToken>,
    op: DataCommand,
) -> Result<DataResponse, ReplicatedDataError> {
    if op.is_read_only() {
        raft.ensure_linearizable().await.map_err(|err| match err {
            RaftError::APIError(CheckIsLeaderError::ForwardToLeader(forward)) => {
                ReplicatedDataError::NotLeader {
                    leader_hint: forward.leader_id,
                }
            }
            other => ReplicatedDataError::Consensus(other.to_string()),
        })?;
        return state_machine
            .read_data(&op)
            .await
            .map_err(ReplicatedDataError::Data);
    }
    let write = raft
        .client_write(RaftCommand::Data {
            command_ts_ms,
            token,
            op,
        })
        .await
        .map_err(|err| match err {
            RaftError::APIError(ClientWriteError::ForwardToLeader(forward)) => {
                ReplicatedDataError::NotLeader {
                    leader_hint: forward.leader_id,
                }
            }
            other => ReplicatedDataError::Consensus(other.to_string()),
        })?;
    match write.data {
        RaftResponse::Data(res) => res.map_err(ReplicatedDataError::Data),
        other => Err(ReplicatedDataError::Consensus(format!(
            "unexpected raft response for data command: {other}"
        ))),
    }
}

pub fn is_raft_leader(raft: &Raft<HomeKvRaftConfig>) -> Result<(), Option<RaftNodeId>> {
    let metrics = raft.metrics().borrow().clone();
    if metrics.state == ServerState::Leader && metrics.current_leader == Some(metrics.id) {
        Ok(())
    } else {
        Err(metrics.current_leader)
    }
}

pub async fn execute_replicated_data_with_clock(
    raft: &Raft<HomeKvRaftConfig>,
    state_machine: &HomeKvStateMachine,
    clock: &dyn Clock,
    proposal_clock: &ProposalClock,
    token: Option<IdempotencyToken>,
    op: DataCommand,
) -> Result<DataResponse, ReplicatedDataError> {
    if op.is_read_only() {
        raft.ensure_linearizable().await.map_err(|err| match err {
            RaftError::APIError(CheckIsLeaderError::ForwardToLeader(forward)) => {
                ReplicatedDataError::NotLeader {
                    leader_hint: forward.leader_id,
                }
            }
            other => ReplicatedDataError::Consensus(other.to_string()),
        })?;
        let sm_clock = state_machine.logical_clock_ms().await;
        let floor = proposal_clock.observe_floor(sm_clock);
        let leader_now_ms = clock.now_ms().max(floor);
        if state_machine
            .needs_expiry_barrier(op.key(), leader_now_ms)
            .await
        {
            let as_of_ts_ms = proposal_clock.stamp(clock, leader_now_ms);
            let write = raft
                .client_write(RaftCommand::ExpireBatch {
                    as_of_ts_ms,
                    keys: vec![op.key().to_vec()],
                })
                .await
                .map_err(|err| match err {
                    RaftError::APIError(ClientWriteError::ForwardToLeader(forward)) => {
                        ReplicatedDataError::NotLeader {
                            leader_hint: forward.leader_id,
                        }
                    }
                    other => ReplicatedDataError::Consensus(other.to_string()),
                })?;
            match write.data {
                RaftResponse::Expired { .. } => {}
                other => {
                    return Err(ReplicatedDataError::Consensus(format!(
                        "unexpected raft response for expiry barrier: {other}"
                    )));
                }
            }
        }
        return state_machine
            .read_data(&op)
            .await
            .map_err(ReplicatedDataError::Data);
    }

    if let Err(leader_hint) = is_raft_leader(raft) {
        return Err(ReplicatedDataError::NotLeader { leader_hint });
    }
    let sm_clock = state_machine.logical_clock_ms().await;
    let command_ts_ms = proposal_clock.stamp(clock, sm_clock);
    let write = raft
        .client_write(RaftCommand::Data {
            command_ts_ms,
            token,
            op,
        })
        .await
        .map_err(|err| match err {
            RaftError::APIError(ClientWriteError::ForwardToLeader(forward)) => {
                ReplicatedDataError::NotLeader {
                    leader_hint: forward.leader_id,
                }
            }
            other => ReplicatedDataError::Consensus(other.to_string()),
        })?;
    match write.data {
        RaftResponse::Data(res) => res.map_err(ReplicatedDataError::Data),
        other => Err(ReplicatedDataError::Consensus(format!(
            "unexpected raft response for data command: {other}"
        ))),
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ExpirySweepConfig {
    pub interval: Duration,
    pub max_batch: usize,
    pub seed: u64,
}

impl Default for ExpirySweepConfig {
    fn default() -> Self {
        Self {
            interval: Duration::from_millis(100),
            max_batch: 64,
            seed: 0x484B_565F_5454_4C38,
        }
    }
}

#[derive(Debug)]
pub struct ExpirySweeperTask {
    shutdown_tx: watch::Sender<bool>,
    handle: Option<JoinHandle<()>>,
}

impl ExpirySweeperTask {
    pub async fn shutdown(mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(handle) = self.handle.take() {
            let _ = handle.await;
        }
    }
}

impl Drop for ExpirySweeperTask {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(handle) = self.handle.take() {
            handle.abort();
        }
    }
}

#[derive(Clone)]
pub struct ReplicatedDataRuntime {
    raft: Raft<HomeKvRaftConfig>,
    state_machine: HomeKvStateMachine,
    clock: Arc<dyn Clock>,
    proposal_clock: Arc<ProposalClock>,
}

impl fmt::Debug for ReplicatedDataRuntime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReplicatedDataRuntime")
            .field("proposal_clock", &self.proposal_clock)
            .finish_non_exhaustive()
    }
}

impl ReplicatedDataRuntime {
    pub fn new(raft: Raft<HomeKvRaftConfig>, state_machine: HomeKvStateMachine) -> Self {
        Self::with_clock(raft, state_machine, Arc::new(SystemClock))
    }

    pub fn with_clock(
        raft: Raft<HomeKvRaftConfig>,
        state_machine: HomeKvStateMachine,
        clock: Arc<dyn Clock>,
    ) -> Self {
        Self::with_clocks(raft, state_machine, clock, Arc::new(ProposalClock::new(0)))
    }

    pub fn with_clocks(
        raft: Raft<HomeKvRaftConfig>,
        state_machine: HomeKvStateMachine,
        clock: Arc<dyn Clock>,
        proposal_clock: Arc<ProposalClock>,
    ) -> Self {
        Self {
            raft,
            state_machine,
            clock,
            proposal_clock,
        }
    }

    pub fn raft(&self) -> &Raft<HomeKvRaftConfig> {
        &self.raft
    }

    pub fn state_machine(&self) -> &HomeKvStateMachine {
        &self.state_machine
    }

    pub fn clock(&self) -> &Arc<dyn Clock> {
        &self.clock
    }

    pub fn proposal_clock(&self) -> &Arc<ProposalClock> {
        &self.proposal_clock
    }

    pub async fn sync_proposal_floor(&self) -> u64 {
        let sm_clock = self.state_machine.logical_clock_ms().await;
        self.proposal_clock.observe_floor(sm_clock)
    }

    pub async fn data_metrics(&self) -> DataModelMetricsSnapshot {
        self.state_machine.data_metrics().await
    }

    pub async fn execute(
        &self,
        token: Option<IdempotencyToken>,
        op: DataCommand,
    ) -> Result<DataResponse, ReplicatedDataError> {
        execute_replicated_data_with_clock(
            &self.raft,
            &self.state_machine,
            self.clock.as_ref(),
            &self.proposal_clock,
            token,
            op,
        )
        .await
    }

    pub async fn execute_session(
        &self,
        session: &IdempotencySession,
        op: DataCommand,
    ) -> Result<DataResponse, ReplicatedDataError> {
        let token = session.token_for_command(&op);
        self.execute(token, op).await
    }

    pub async fn sweep_expired_once(
        &self,
        max_batch: usize,
        rng: &mut SeededRng,
    ) -> Result<u64, ReplicatedDataError> {
        if let Err(leader_hint) = is_raft_leader(&self.raft) {
            return Err(ReplicatedDataError::NotLeader { leader_hint });
        }
        let sm_clock = self.state_machine.logical_clock_ms().await;
        let floor = self.proposal_clock.observe_floor(sm_clock);
        let probe_ts_ms = self.clock.now_ms().max(floor);
        let keys = self
            .state_machine
            .collect_expired_keys(probe_ts_ms, max_batch, rng)
            .await;
        if keys.is_empty() {
            return Ok(0);
        }
        let as_of_ts_ms = self.proposal_clock.stamp(self.clock.as_ref(), probe_ts_ms);
        let write = self
            .raft
            .client_write(RaftCommand::ExpireBatch { as_of_ts_ms, keys })
            .await
            .map_err(|err| match err {
                RaftError::APIError(ClientWriteError::ForwardToLeader(forward)) => {
                    ReplicatedDataError::NotLeader {
                        leader_hint: forward.leader_id,
                    }
                }
                other => ReplicatedDataError::Consensus(other.to_string()),
            })?;
        match write.data {
            RaftResponse::Expired { count } => Ok(count),
            other => Err(ReplicatedDataError::Consensus(format!(
                "unexpected raft response for expire batch: {other}"
            ))),
        }
    }

    pub fn spawn_expiry_sweeper(&self, config: ExpirySweepConfig) -> ExpirySweeperTask {
        let runtime = self.clone();
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let period = config.interval.max(Duration::from_nanos(1));
        let handle = tokio::spawn(async move {
            let mut rng = SeededRng::new(config.seed);
            let mut ticker = tokio::time::interval(period);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    biased;
                    changed = shutdown_rx.changed() => {
                        if changed.is_err() || *shutdown_rx.borrow() {
                            break;
                        }
                    }
                    _ = ticker.tick() => {
                        if *shutdown_rx.borrow() {
                            break;
                        }
                        if config.max_batch == 0 || is_raft_leader(&runtime.raft).is_err() {
                            continue;
                        }
                        tokio::select! {
                            biased;
                            changed = shutdown_rx.changed() => {
                                if changed.is_err() || *shutdown_rx.borrow() {
                                    break;
                                }
                            }
                            _ = runtime.sweep_expired_once(config.max_batch, &mut rng) => {}
                        }
                    }
                }
            }
        });
        ExpirySweeperTask {
            shutdown_tx,
            handle: Some(handle),
        }
    }
}

#[derive(Debug, Default)]
struct StateMachineData {
    last_applied: Option<LogId<RaftNodeId>>,
    membership: StoredMembership<RaftNodeId, RaftNode>,
    data: ShardData,
    current_snapshot: Option<(SnapshotMeta<RaftNodeId, RaftNode>, Vec<u8>)>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct SnapshotImage {
    format_version: u16,
    shard_id: u64,
    last_applied: Option<LogId<RaftNodeId>>,
    membership: StoredMembership<RaftNodeId, RaftNode>,
    data: ShardData,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct SnapshotImageV1 {
    format_version: u16,
    shard_id: u64,
    last_applied: Option<LogId<RaftNodeId>>,
    membership: StoredMembership<RaftNodeId, RaftNode>,
    data: BTreeMap<Vec<u8>, Vec<u8>>,
}

const SNAPSHOT_MAGIC: &[u8; 8] = b"HKVSNAP1";
const SNAPSHOT_VERSION_V1: u16 = 1;
const SNAPSHOT_VERSION_V2: u16 = 2;
const SNAPSHOT_VERSION: u16 = SNAPSHOT_VERSION_V2;
const M3_SHARD_ID: u64 = 0;
const SNAPSHOT_HEADER_LEN: usize = 8 + 8 + 8;
const APPLY_LATENCY_UPPER_BOUNDS_MICROS: [u64; 7] = [10, 50, 100, 500, 1_000, 5_000, 25_000];

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ApplyLatencyHistogramSnapshot {
    pub upper_bounds_micros: [u64; 7],
    /// Eight disjoint buckets: one for each upper bound and a final overflow bucket.
    pub bucket_counts: [u64; 8],
    pub observations: u64,
    pub total_micros: u64,
    pub max_micros: u64,
}

#[derive(Debug)]
struct ApplyLatencyHistogram {
    buckets: [AtomicU64; 8],
    observations: AtomicU64,
    total_micros: AtomicU64,
    max_micros: AtomicU64,
}

pub type SnapshotLatencyHistogramSnapshot = ApplyLatencyHistogramSnapshot;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct SnapshotMetricsSnapshot {
    pub build_attempts: u64,
    pub builds_succeeded: u64,
    pub build_failures: u64,
    pub build_bytes: u64,
    pub install_attempts: u64,
    pub installs_succeeded: u64,
    pub install_failures: u64,
    pub install_bytes: u64,
    pub receive_capacity_bytes: usize,
    pub receive_peak_bytes: u64,
    pub receive_rejections: u64,
    pub build_latency: SnapshotLatencyHistogramSnapshot,
    pub install_latency: SnapshotLatencyHistogramSnapshot,
}

impl Default for ApplyLatencyHistogram {
    fn default() -> Self {
        Self {
            buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            observations: AtomicU64::new(0),
            total_micros: AtomicU64::new(0),
            max_micros: AtomicU64::new(0),
        }
    }
}

impl ApplyLatencyHistogram {
    fn record(&self, duration: Duration) {
        let micros = duration.as_micros().min(u64::MAX as u128) as u64;
        let bucket = APPLY_LATENCY_UPPER_BOUNDS_MICROS
            .iter()
            .position(|upper| micros <= *upper)
            .unwrap_or(APPLY_LATENCY_UPPER_BOUNDS_MICROS.len());
        self.buckets[bucket].fetch_add(1, Ordering::Relaxed);
        self.observations.fetch_add(1, Ordering::Relaxed);
        self.total_micros.fetch_add(micros, Ordering::Relaxed);
        self.max_micros.fetch_max(micros, Ordering::Relaxed);
    }

    fn snapshot(&self) -> ApplyLatencyHistogramSnapshot {
        ApplyLatencyHistogramSnapshot {
            upper_bounds_micros: APPLY_LATENCY_UPPER_BOUNDS_MICROS,
            bucket_counts: std::array::from_fn(|index| self.buckets[index].load(Ordering::Relaxed)),
            observations: self.observations.load(Ordering::Relaxed),
            total_micros: self.total_micros.load(Ordering::Relaxed),
            max_micros: self.max_micros.load(Ordering::Relaxed),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct StateMachineApplyMetricsSnapshot {
    pub apply_calls: u64,
    pub entries_seen: u64,
    pub entries_applied: u64,
    pub normal_entries: u64,
    pub blank_entries: u64,
    pub membership_entries: u64,
    pub duplicate_entries: u64,
    pub mutations_applied: u64,
    pub apply_failures: u64,
    pub apply_latency: ApplyLatencyHistogramSnapshot,
}

#[derive(Debug, Default)]
struct StateMachineApplyMetricsInner {
    apply_calls: AtomicU64,
    entries_seen: AtomicU64,
    entries_applied: AtomicU64,
    normal_entries: AtomicU64,
    blank_entries: AtomicU64,
    membership_entries: AtomicU64,
    duplicate_entries: AtomicU64,
    mutations_applied: AtomicU64,
    apply_failures: AtomicU64,
    apply_latency: ApplyLatencyHistogram,
    snapshot_build_attempts: AtomicU64,
    snapshot_builds_succeeded: AtomicU64,
    snapshot_build_failures: AtomicU64,
    snapshot_build_bytes: AtomicU64,
    snapshot_install_attempts: AtomicU64,
    snapshot_installs_succeeded: AtomicU64,
    snapshot_install_failures: AtomicU64,
    snapshot_install_bytes: AtomicU64,
    snapshot_receive_peak_bytes: AtomicU64,
    snapshot_receive_rejections: AtomicU64,
    snapshot_build_latency: ApplyLatencyHistogram,
    snapshot_install_latency: ApplyLatencyHistogram,
}

#[derive(Clone, Debug, Default)]
pub struct HomeKvStateMachineMetrics {
    inner: Arc<StateMachineApplyMetricsInner>,
}

#[derive(Debug, Default)]
struct ApplyObservation {
    entries_seen: u64,
    entries_applied: u64,
    normal_entries: u64,
    blank_entries: u64,
    membership_entries: u64,
    duplicate_entries: u64,
    mutations_applied: u64,
}

impl HomeKvStateMachineMetrics {
    fn record(&self, observation: &ApplyObservation, duration: Duration, failed: bool) {
        self.inner.apply_calls.fetch_add(1, Ordering::Relaxed);
        self.inner
            .entries_seen
            .fetch_add(observation.entries_seen, Ordering::Relaxed);
        self.inner
            .entries_applied
            .fetch_add(observation.entries_applied, Ordering::Relaxed);
        self.inner
            .normal_entries
            .fetch_add(observation.normal_entries, Ordering::Relaxed);
        self.inner
            .blank_entries
            .fetch_add(observation.blank_entries, Ordering::Relaxed);
        self.inner
            .membership_entries
            .fetch_add(observation.membership_entries, Ordering::Relaxed);
        self.inner
            .duplicate_entries
            .fetch_add(observation.duplicate_entries, Ordering::Relaxed);
        self.inner
            .mutations_applied
            .fetch_add(observation.mutations_applied, Ordering::Relaxed);
        if failed {
            self.inner.apply_failures.fetch_add(1, Ordering::Relaxed);
        }
        self.inner.apply_latency.record(duration);
    }

    pub fn snapshot(&self) -> StateMachineApplyMetricsSnapshot {
        StateMachineApplyMetricsSnapshot {
            apply_calls: self.inner.apply_calls.load(Ordering::Relaxed),
            entries_seen: self.inner.entries_seen.load(Ordering::Relaxed),
            entries_applied: self.inner.entries_applied.load(Ordering::Relaxed),
            normal_entries: self.inner.normal_entries.load(Ordering::Relaxed),
            blank_entries: self.inner.blank_entries.load(Ordering::Relaxed),
            membership_entries: self.inner.membership_entries.load(Ordering::Relaxed),
            duplicate_entries: self.inner.duplicate_entries.load(Ordering::Relaxed),
            mutations_applied: self.inner.mutations_applied.load(Ordering::Relaxed),
            apply_failures: self.inner.apply_failures.load(Ordering::Relaxed),
            apply_latency: self.inner.apply_latency.snapshot(),
        }
    }

    fn record_snapshot_build(&self, duration: Duration, bytes: u64, failed: bool) {
        self.inner
            .snapshot_build_attempts
            .fetch_add(1, Ordering::Relaxed);
        if failed {
            self.inner
                .snapshot_build_failures
                .fetch_add(1, Ordering::Relaxed);
        } else {
            self.inner
                .snapshot_builds_succeeded
                .fetch_add(1, Ordering::Relaxed);
            self.inner
                .snapshot_build_bytes
                .fetch_add(bytes, Ordering::Relaxed);
        }
        self.inner.snapshot_build_latency.record(duration);
    }

    fn record_snapshot_install(&self, duration: Duration, bytes: u64, failed: bool) {
        self.inner
            .snapshot_install_attempts
            .fetch_add(1, Ordering::Relaxed);
        if failed {
            self.inner
                .snapshot_install_failures
                .fetch_add(1, Ordering::Relaxed);
        } else {
            self.inner
                .snapshot_installs_succeeded
                .fetch_add(1, Ordering::Relaxed);
            self.inner
                .snapshot_install_bytes
                .fetch_add(bytes, Ordering::Relaxed);
        }
        self.inner.snapshot_install_latency.record(duration);
    }

    fn record_snapshot_receive_progress(&self, bytes: usize) {
        self.inner
            .snapshot_receive_peak_bytes
            .fetch_max(bytes.min(u64::MAX as usize) as u64, Ordering::Relaxed);
    }

    fn record_snapshot_receive_rejection(&self) {
        self.inner
            .snapshot_receive_rejections
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn snapshot_operations(&self, receive_capacity_bytes: usize) -> SnapshotMetricsSnapshot {
        SnapshotMetricsSnapshot {
            build_attempts: self.inner.snapshot_build_attempts.load(Ordering::Relaxed),
            builds_succeeded: self.inner.snapshot_builds_succeeded.load(Ordering::Relaxed),
            build_failures: self.inner.snapshot_build_failures.load(Ordering::Relaxed),
            build_bytes: self.inner.snapshot_build_bytes.load(Ordering::Relaxed),
            install_attempts: self.inner.snapshot_install_attempts.load(Ordering::Relaxed),
            installs_succeeded: self
                .inner
                .snapshot_installs_succeeded
                .load(Ordering::Relaxed),
            install_failures: self.inner.snapshot_install_failures.load(Ordering::Relaxed),
            install_bytes: self.inner.snapshot_install_bytes.load(Ordering::Relaxed),
            receive_capacity_bytes,
            receive_peak_bytes: self
                .inner
                .snapshot_receive_peak_bytes
                .load(Ordering::Relaxed),
            receive_rejections: self
                .inner
                .snapshot_receive_rejections
                .load(Ordering::Relaxed),
            build_latency: self.inner.snapshot_build_latency.snapshot(),
            install_latency: self.inner.snapshot_install_latency.snapshot(),
        }
    }
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
enum SnapshotFault {
    None = 0,
    StageWritePartial = 1,
    FailBeforeRename = 2,
    CorruptStaged = 3,
    FailAfterRenameBeforeSwap = 4,
}

#[cfg(test)]
impl SnapshotFault {
    fn from_u8(value: u8) -> Self {
        match value {
            1 => Self::StageWritePartial,
            2 => Self::FailBeforeRename,
            3 => Self::CorruptStaged,
            4 => Self::FailAfterRenameBeforeSwap,
            _ => Self::None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct HomeKvStateMachine {
    inner: Arc<RwLock<StateMachineData>>,
    snapshot_path: Option<Arc<PathBuf>>,
    snapshot_receive_limit_bytes: usize,
    metrics: HomeKvStateMachineMetrics,
    #[cfg(test)]
    next_snapshot_fault: Arc<AtomicU8>,
}

impl Default for HomeKvStateMachine {
    fn default() -> Self {
        Self {
            inner: Arc::new(RwLock::new(StateMachineData::default())),
            snapshot_path: None,
            snapshot_receive_limit_bytes: DEFAULT_SNAPSHOT_RECEIVE_LIMIT_BYTES,
            metrics: HomeKvStateMachineMetrics::default(),
            #[cfg(test)]
            next_snapshot_fault: Arc::new(AtomicU8::new(SnapshotFault::None as u8)),
        }
    }
}

impl HomeKvStateMachine {
    pub fn with_data_limits(limits: DataModelLimits) -> Result<Self, DataError> {
        let data = ShardData::with_limits(limits);
        data.validate_structural()?;
        Ok(Self {
            inner: Arc::new(RwLock::new(StateMachineData {
                data,
                ..StateMachineData::default()
            })),
            ..Self::default()
        })
    }

    #[allow(clippy::result_large_err)]
    pub fn open(snapshot_path: impl AsRef<Path>) -> Result<Self, StorageError<RaftNodeId>> {
        Self::open_with_snapshot_receive_limit(snapshot_path, DEFAULT_SNAPSHOT_RECEIVE_LIMIT_BYTES)
    }

    #[allow(clippy::result_large_err)]
    pub fn open_with_snapshot_receive_limit(
        snapshot_path: impl AsRef<Path>,
        snapshot_receive_limit_bytes: usize,
    ) -> Result<Self, StorageError<RaftNodeId>> {
        Self::open_with_data_limits(
            snapshot_path,
            snapshot_receive_limit_bytes,
            DataModelLimits::default(),
        )
    }

    #[allow(clippy::result_large_err)]
    pub fn open_with_data_limits(
        snapshot_path: impl AsRef<Path>,
        snapshot_receive_limit_bytes: usize,
        limits: DataModelLimits,
    ) -> Result<Self, StorageError<RaftNodeId>> {
        if snapshot_receive_limit_bytes == 0 {
            return Err(Self::storage_error(
                "snapshot receive limit must be above zero",
            ));
        }
        ShardData::with_limits(limits)
            .validate_structural()
            .map_err(|_| Self::storage_error("invalid data model limits"))?;
        let path = snapshot_path.as_ref().to_path_buf();
        let state = match fs::read(&path) {
            Ok(bytes) => {
                let image = Self::decode_snapshot(&bytes)?;
                let meta = Self::snapshot_meta(&image);
                StateMachineData {
                    last_applied: image.last_applied,
                    membership: image.membership,
                    data: image.data,
                    current_snapshot: Some((meta, bytes)),
                }
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => StateMachineData {
                data: ShardData::with_limits(limits),
                ..StateMachineData::default()
            },
            Err(_) => return Err(Self::storage_error("snapshot read failed")),
        };
        Ok(Self {
            inner: Arc::new(RwLock::new(state)),
            snapshot_path: Some(Arc::new(path)),
            snapshot_receive_limit_bytes,
            metrics: HomeKvStateMachineMetrics::default(),
            #[cfg(test)]
            next_snapshot_fault: Arc::new(AtomicU8::new(SnapshotFault::None as u8)),
        })
    }

    pub async fn view(&self) -> StateMachineView {
        let state = self.inner.read().await;
        StateMachineView {
            last_applied: state.last_applied,
            membership: state.membership.clone(),
            data: state.data.project_live_bytes(),
        }
    }

    pub async fn view_v2(&self) -> StateMachineViewV2 {
        let state = self.inner.read().await;
        StateMachineViewV2 {
            last_applied: state.last_applied,
            membership: state.membership.clone(),
            data: state.data.clone(),
        }
    }

    pub async fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.inner
            .read()
            .await
            .data
            .get_bytes(key)
            .map(|v| v.to_vec())
    }

    pub async fn data_metrics(&self) -> DataModelMetricsSnapshot {
        self.inner.read().await.data.metrics()
    }

    pub async fn logical_clock_ms(&self) -> u64 {
        self.inner.read().await.data.logical_clock_ms
    }

    pub async fn state_digest(&self) -> u64 {
        self.inner.read().await.data.state_digest()
    }

    pub async fn needs_expiry_barrier(&self, key: &[u8], leader_clock_ms: u64) -> bool {
        self.inner
            .read()
            .await
            .data
            .needs_expiry_barrier(key, leader_clock_ms)
    }

    pub async fn collect_expired_keys(
        &self,
        as_of_ts_ms: u64,
        max_batch: usize,
        rng: &mut SeededRng,
    ) -> Vec<Vec<u8>> {
        let state = self.inner.read().await;
        ExpirySweeper::collect_expired(&state.data, as_of_ts_ms, max_batch, rng)
    }

    pub async fn read_data(&self, op: &DataCommand) -> Result<DataResponse, DataError> {
        self.inner.read().await.data.read(op)
    }

    pub fn metrics(&self) -> StateMachineApplyMetricsSnapshot {
        self.metrics.snapshot()
    }

    pub fn snapshot_metrics(&self) -> SnapshotMetricsSnapshot {
        self.metrics
            .snapshot_operations(self.snapshot_receive_limit_bytes)
    }

    fn storage_error(message: &'static str) -> StorageError<RaftNodeId> {
        let err = io::Error::new(io::ErrorKind::InvalidData, message);
        StorageIOError::read_state_machine(&err).into()
    }

    fn snapshot_meta(image: &SnapshotImage) -> SnapshotMeta<RaftNodeId, RaftNode> {
        let snapshot_id = match image.last_applied {
            Some(id) => format!("m3-{}-{}", id.leader_id.term, id.index),
            None => "m3-empty".to_string(),
        };
        SnapshotMeta {
            last_log_id: image.last_applied,
            last_membership: image.membership.clone(),
            snapshot_id,
        }
    }

    #[cfg(test)]
    fn take_snapshot_fault(&self) -> SnapshotFault {
        SnapshotFault::from_u8(
            self.next_snapshot_fault
                .swap(SnapshotFault::None as u8, Ordering::SeqCst),
        )
    }

    #[cfg(test)]
    fn inject_next_snapshot_stage_write_failure(&self) {
        self.next_snapshot_fault
            .store(SnapshotFault::StageWritePartial as u8, Ordering::SeqCst);
    }

    #[cfg(test)]
    fn inject_next_snapshot_before_rename_failure(&self) {
        self.next_snapshot_fault
            .store(SnapshotFault::FailBeforeRename as u8, Ordering::SeqCst);
    }

    #[cfg(test)]
    fn inject_next_snapshot_staged_corruption(&self) {
        self.next_snapshot_fault
            .store(SnapshotFault::CorruptStaged as u8, Ordering::SeqCst);
    }

    #[cfg(test)]
    fn inject_next_snapshot_after_rename_failure(&self) {
        self.next_snapshot_fault.store(
            SnapshotFault::FailAfterRenameBeforeSwap as u8,
            Ordering::SeqCst,
        );
    }

    #[cfg(test)]
    fn write_partial_staged(file: &mut File, bytes: &[u8]) -> io::Result<()> {
        let prefix = bytes.len().min(SNAPSHOT_HEADER_LEN / 2);
        let _ = file.write(&bytes[..prefix])?;
        Ok(())
    }

    #[cfg(test)]
    fn corrupt_staged_file(path: &Path) -> io::Result<()> {
        let mut staged = fs::read(path)?;
        if let Some(last) = staged.last_mut() {
            *last ^= 0xff;
        }
        fs::write(path, &staged)
    }

    #[allow(clippy::result_large_err)]
    fn cross_check_snapshot(
        bytes: &[u8],
        expected_meta: &SnapshotMeta<RaftNodeId, RaftNode>,
    ) -> Result<SnapshotImage, StorageError<RaftNodeId>> {
        let decoded = Self::decode_snapshot(bytes)?;
        if decoded.last_applied != expected_meta.last_log_id
            || decoded.membership != expected_meta.last_membership
            || Self::snapshot_meta(&decoded) != *expected_meta
        {
            return Err(Self::storage_error(
                "generated snapshot cross-check mismatch",
            ));
        }
        Ok(decoded)
    }

    #[allow(clippy::result_large_err)]
    pub fn verify_durable_snapshot(
        &self,
        expected_meta: &SnapshotMeta<RaftNodeId, RaftNode>,
    ) -> Result<(), StorageError<RaftNodeId>> {
        let Some(path) = self.snapshot_path.as_deref() else {
            return Ok(());
        };
        let bytes = fs::read(path)
            .map_err(|_| Self::storage_error("durable snapshot missing or unreadable"))?;
        Self::cross_check_snapshot(&bytes, expected_meta)?;
        Ok(())
    }

    #[allow(clippy::result_large_err)]
    fn persist_snapshot(&self, bytes: &[u8]) -> Result<(), StorageError<RaftNodeId>> {
        #[cfg(test)]
        let fault = self.take_snapshot_fault();

        let Some(path) = self.snapshot_path.as_deref() else {
            #[cfg(test)]
            match fault {
                SnapshotFault::None => {}
                SnapshotFault::StageWritePartial => {
                    return Err(Self::storage_error(
                        "injected snapshot staging write failure",
                    ));
                }
                SnapshotFault::FailBeforeRename => {
                    return Err(Self::storage_error(
                        "injected snapshot failure before rename",
                    ));
                }
                SnapshotFault::CorruptStaged => {
                    let mut staged = bytes.to_vec();
                    if let Some(last) = staged.last_mut() {
                        *last ^= 0xff;
                    }
                    let _ = Self::decode_snapshot(&staged)?;
                }
                SnapshotFault::FailAfterRenameBeforeSwap => {
                    return Err(Self::storage_error(
                        "injected snapshot failure after rename",
                    ));
                }
            }
            return Ok(());
        };
        if let Some(parent) = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            fs::create_dir_all(parent)
                .map_err(|_| Self::storage_error("snapshot directory creation failed"))?;
        }
        let temporary = path.with_extension("tmp");
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&temporary)
            .map_err(|_| Self::storage_error("snapshot temporary file open failed"))?;
        #[cfg(test)]
        if fault == SnapshotFault::StageWritePartial {
            let _ = Self::write_partial_staged(&mut file, bytes);
            drop(file);
            return Err(Self::storage_error(
                "injected snapshot staging write failure",
            ));
        }
        file.write_all(bytes)
            .map_err(|_| Self::storage_error("snapshot write failed"))?;
        file.sync_all()
            .map_err(|_| Self::storage_error("snapshot file sync failed"))?;
        drop(file);
        #[cfg(test)]
        if fault == SnapshotFault::FailBeforeRename {
            return Err(Self::storage_error(
                "injected snapshot failure before rename",
            ));
        }
        #[cfg(test)]
        if fault == SnapshotFault::CorruptStaged {
            Self::corrupt_staged_file(&temporary)
                .map_err(|_| Self::storage_error("snapshot staged corruption injection failed"))?;
        }
        let staged = fs::read(&temporary)
            .map_err(|_| Self::storage_error("snapshot staged read-back failed"))?;
        let _ = Self::decode_snapshot(&staged)?;
        if staged != bytes {
            return Err(Self::storage_error("snapshot staged cross-check mismatch"));
        }
        fs::rename(&temporary, path)
            .map_err(|_| Self::storage_error("snapshot atomic replacement failed"))?;
        if let Some(parent) = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            File::open(parent)
                .and_then(|directory| directory.sync_all())
                .map_err(|_| Self::storage_error("snapshot directory sync failed"))?;
        }
        #[cfg(test)]
        if fault == SnapshotFault::FailAfterRenameBeforeSwap {
            return Err(Self::storage_error(
                "injected snapshot failure after rename",
            ));
        }
        Ok(())
    }

    #[allow(clippy::result_large_err)]
    fn encode_snapshot(image: &SnapshotImage) -> Result<Vec<u8>, StorageError<RaftNodeId>> {
        let payload =
            bincode::serialize(image).map_err(|_| Self::storage_error("snapshot encode failed"))?;
        let mut bytes = Vec::with_capacity(SNAPSHOT_HEADER_LEN + payload.len());
        bytes.extend_from_slice(SNAPSHOT_MAGIC);
        bytes.extend_from_slice(&(payload.len() as u64).to_le_bytes());
        bytes.extend_from_slice(&xxh3_64(&payload).to_le_bytes());
        bytes.extend_from_slice(&payload);
        Ok(bytes)
    }

    #[allow(clippy::result_large_err)]
    fn decode_snapshot(bytes: &[u8]) -> Result<SnapshotImage, StorageError<RaftNodeId>> {
        if bytes.len() < SNAPSHOT_HEADER_LEN || &bytes[..8] != SNAPSHOT_MAGIC {
            return Err(Self::storage_error("invalid snapshot envelope"));
        }
        let len = u64::from_le_bytes(bytes[8..16].try_into().unwrap());
        let checksum = u64::from_le_bytes(bytes[16..24].try_into().unwrap());
        if len != (bytes.len() - SNAPSHOT_HEADER_LEN) as u64 {
            return Err(Self::storage_error("snapshot length mismatch"));
        }
        let payload = &bytes[SNAPSHOT_HEADER_LEN..];
        if xxh3_64(payload) != checksum {
            return Err(Self::storage_error("snapshot checksum mismatch"));
        }
        if payload.len() < 2 {
            return Err(Self::storage_error("snapshot decode failed"));
        }
        let format_version = u16::from_le_bytes(payload[..2].try_into().unwrap());
        match format_version {
            SNAPSHOT_VERSION_V1 => {
                let v1: SnapshotImageV1 = bincode::deserialize(payload)
                    .map_err(|_| Self::storage_error("snapshot decode failed"))?;
                if bincode::serialized_size(&v1).ok() != Some(payload.len() as u64) {
                    return Err(Self::storage_error("snapshot trailing bytes"));
                }
                if v1.format_version != SNAPSHOT_VERSION_V1 || v1.shard_id != M3_SHARD_ID {
                    return Err(Self::storage_error("snapshot version or shard mismatch"));
                }
                if let Some(membership_id) = v1.membership.log_id() {
                    match v1.last_applied {
                        Some(last_applied) if membership_id.index <= last_applied.index => {}
                        _ => {
                            return Err(Self::storage_error(
                                "snapshot membership exceeds last applied",
                            ));
                        }
                    }
                }
                if v1.last_applied.is_none() && !v1.data.is_empty() {
                    return Err(Self::storage_error("empty snapshot contains state data"));
                }
                let data = ShardData::from_v1_bytes_map(v1.data);
                data.validate_structural()
                    .map_err(|_| Self::storage_error("snapshot structural validation failed"))?;
                Ok(SnapshotImage {
                    format_version: SNAPSHOT_VERSION_V2,
                    shard_id: v1.shard_id,
                    last_applied: v1.last_applied,
                    membership: v1.membership,
                    data,
                })
            }
            SNAPSHOT_VERSION_V2 => {
                let image: SnapshotImage = bincode::deserialize(payload)
                    .map_err(|_| Self::storage_error("snapshot decode failed"))?;
                if bincode::serialized_size(&image).ok() != Some(payload.len() as u64) {
                    return Err(Self::storage_error("snapshot trailing bytes"));
                }
                if image.format_version != SNAPSHOT_VERSION_V2 || image.shard_id != M3_SHARD_ID {
                    return Err(Self::storage_error("snapshot version or shard mismatch"));
                }
                if let Some(membership_id) = image.membership.log_id() {
                    match image.last_applied {
                        Some(last_applied) if membership_id.index <= last_applied.index => {}
                        _ => {
                            return Err(Self::storage_error(
                                "snapshot membership exceeds last applied",
                            ));
                        }
                    }
                }
                if image.last_applied.is_none()
                    && (!image.data.entries.is_empty()
                        || !image.data.dedup.active.is_empty()
                        || !image.data.dedup.evicted_watermark.is_empty()
                        || image.data.logical_clock_ms != 0)
                {
                    return Err(Self::storage_error("empty snapshot contains state data"));
                }
                image
                    .data
                    .validate_structural()
                    .map_err(|_| Self::storage_error("snapshot structural validation failed"))?;
                Ok(image)
            }
            _ => Err(Self::storage_error("snapshot version or shard mismatch")),
        }
    }

    fn apply_command(state: &mut StateMachineData, command: RaftCommand) -> RaftResponse {
        match command {
            RaftCommand::Set { key, value } => {
                state.data.put_bytes_raw(key, value);
                RaftResponse::Applied { mutations: 1 }
            }
            RaftCommand::Delete { key } => {
                state.data.delete_raw(&key);
                RaftResponse::Applied { mutations: 1 }
            }
            RaftCommand::Batch { mutations } => {
                if mutations.is_empty() {
                    return RaftResponse::EmptyBatch;
                }
                let count = mutations.len() as u32;
                for mutation in mutations {
                    match mutation {
                        RaftMutation::Set { key, value } => {
                            state.data.put_bytes_raw(key, value);
                        }
                        RaftMutation::Delete { key } => {
                            state.data.delete_raw(&key);
                        }
                    }
                }
                RaftResponse::Applied { mutations: count }
            }
            RaftCommand::Initialize { key, value } => {
                match state.data.read(&DataCommand::Inspect { key: key.clone() }) {
                    Ok(DataResponse::Entry(None)) => {
                        state.data.put_bytes_raw(key, value);
                        RaftResponse::Applied { mutations: 1 }
                    }
                    Ok(DataResponse::Entry(Some(entry))) => match entry.value {
                        DataValue::Bytes(current) if current == value => {
                            RaftResponse::AlreadyPresent
                        }
                        _ => RaftResponse::Conflict,
                    },
                    _ => RaftResponse::Conflict,
                }
            }
            RaftCommand::CatalogMutation { command } => {
                Self::apply_catalog_mutation(state, command)
            }
            RaftCommand::Data {
                command_ts_ms,
                token,
                op,
            } => RaftResponse::Data(state.data.apply_command(command_ts_ms, token, op)),
            RaftCommand::ExpireBatch { as_of_ts_ms, keys } => {
                let count = state.data.apply_expire_batch(as_of_ts_ms, &keys);
                RaftResponse::Expired { count }
            }
        }
    }

    /// Apply a placement catalog command atomically inside the state machine.
    ///
    /// The catalog is loaded from the reserved key, the command is validated
    /// against the committed image (including its expected epoch), and the
    /// resulting snapshot is stored back — all as one deterministic state
    /// machine transition. Concurrent controllers racing on the same epoch
    /// get a `CatalogRejected(StaleCatalogView)` instead of silently
    /// overwriting each other (REQ-M4-MOVE-004). Bootstrap is the only
    /// command that may create the catalog; anything else fails closed when
    /// the key is absent or the snapshot is corrupt.
    fn apply_catalog_mutation(
        state: &mut StateMachineData,
        command: CatalogCommand,
    ) -> RaftResponse {
        let mut catalog = match state.data.get_bytes(CATALOG_STATE_KEY) {
            None => {
                if !matches!(command, CatalogCommand::Bootstrap { .. }) {
                    return RaftResponse::CatalogNotInitialized;
                }
                PlacementCatalog::default()
            }
            Some(bytes) => match PlacementCatalog::restore_snapshot(bytes) {
                Ok(catalog) => catalog,
                Err(_) => return RaftResponse::CatalogCorrupt,
            },
        };
        let response = match catalog.apply(command) {
            Ok(response) => response,
            Err(error) => return RaftResponse::CatalogRejected { error },
        };
        match catalog.encode_snapshot() {
            Ok(bytes) => {
                state.data.put_bytes_raw(CATALOG_STATE_KEY.to_vec(), bytes);
                RaftResponse::CatalogApplied { response }
            }
            Err(_) => RaftResponse::CatalogCorrupt,
        }
    }
}

#[derive(Clone, Debug)]
pub struct HomeKvSnapshotBuilder {
    state_machine: HomeKvStateMachine,
}

impl RaftSnapshotBuilder<HomeKvRaftConfig> for HomeKvSnapshotBuilder {
    async fn build_snapshot(
        &mut self,
    ) -> Result<Snapshot<HomeKvRaftConfig>, StorageError<RaftNodeId>> {
        let started = Instant::now();
        let result: Result<Snapshot<HomeKvRaftConfig>, StorageError<RaftNodeId>> = async {
            let mut state = self.state_machine.inner.write().await;
            let image = SnapshotImage {
                format_version: SNAPSHOT_VERSION,
                shard_id: M3_SHARD_ID,
                last_applied: state.last_applied,
                membership: state.membership.clone(),
                data: state.data.clone(),
            };
            let meta = HomeKvStateMachine::snapshot_meta(&image);
            let bytes = HomeKvStateMachine::encode_snapshot(&image)?;
            HomeKvStateMachine::cross_check_snapshot(&bytes, &meta)?;
            self.state_machine.persist_snapshot(&bytes)?;
            state.current_snapshot = Some((meta.clone(), bytes.clone()));
            Ok(Snapshot {
                meta,
                snapshot: Box::new(HomeKvSnapshotData::from(bytes)),
            })
        }
        .await;
        let bytes = result
            .as_ref()
            .map(|snapshot| snapshot.snapshot.len() as u64)
            .unwrap_or(0);
        self.state_machine
            .metrics
            .record_snapshot_build(started.elapsed(), bytes, result.is_err());
        result
    }
}

impl RaftStateMachine<HomeKvRaftConfig> for HomeKvStateMachine {
    type SnapshotBuilder = HomeKvSnapshotBuilder;

    async fn applied_state(
        &mut self,
    ) -> Result<
        (
            Option<LogId<RaftNodeId>>,
            StoredMembership<RaftNodeId, RaftNode>,
        ),
        StorageError<RaftNodeId>,
    > {
        let state = self.inner.read().await;
        Ok((state.last_applied, state.membership.clone()))
    }

    async fn apply<I>(&mut self, entries: I) -> Result<Vec<RaftResponse>, StorageError<RaftNodeId>>
    where
        I: IntoIterator<Item = Entry<HomeKvRaftConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let started = Instant::now();
        let mut observation = ApplyObservation::default();
        let result = async {
            let mut responses = Vec::new();
            let mut state = self.inner.write().await;
            for entry in entries {
                observation.entries_seen += 1;
                if let Some(last) = state.last_applied {
                    if entry.log_id == last {
                        observation.duplicate_entries += 1;
                        responses.push(RaftResponse::Noop);
                        continue;
                    }
                    if entry.log_id.index <= last.index {
                        return Err(Self::storage_error("state-machine apply order regressed"));
                    }
                }
                let response = match entry.payload {
                    EntryPayload::Blank => {
                        observation.blank_entries += 1;
                        RaftResponse::Noop
                    }
                    EntryPayload::Normal(command) => {
                        observation.normal_entries += 1;
                        let is_data_write = matches!(
                            &command,
                            RaftCommand::Data { op, .. } if !op.is_read_only()
                        );
                        let prior_dedup_hits =
                            if matches!(&command, RaftCommand::Data { token: Some(_), .. }) {
                                state.data.metrics().dedup_hits
                            } else {
                                0
                            };
                        let resp = Self::apply_command(&mut state, command);
                        if let RaftResponse::Applied { mutations } = &resp {
                            observation.mutations_applied += u64::from(*mutations);
                        } else if let RaftResponse::Expired { count } = &resp {
                            observation.mutations_applied += *count;
                        } else if matches!(&resp, RaftResponse::Data(Ok(_)))
                            && is_data_write
                            && state.data.metrics().dedup_hits == prior_dedup_hits
                        {
                            observation.mutations_applied += 1;
                        }
                        resp
                    }
                    EntryPayload::Membership(membership) => {
                        observation.membership_entries += 1;
                        state.membership = StoredMembership::new(Some(entry.log_id), membership);
                        RaftResponse::Noop
                    }
                };
                observation.entries_applied += 1;
                state.last_applied = Some(entry.log_id);
                responses.push(response);
            }
            Ok(responses)
        }
        .await;
        self.metrics
            .record(&observation, started.elapsed(), result.is_err());
        result
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        HomeKvSnapshotBuilder {
            state_machine: self.clone(),
        }
    }

    async fn begin_receiving_snapshot(
        &mut self,
    ) -> Result<
        Box<<HomeKvRaftConfig as openraft::RaftTypeConfig>::SnapshotData>,
        StorageError<RaftNodeId>,
    > {
        Ok(Box::new(HomeKvSnapshotData::receiving(
            self.snapshot_receive_limit_bytes,
            self.metrics.clone(),
        )))
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<RaftNodeId, RaftNode>,
        snapshot: Box<<HomeKvRaftConfig as openraft::RaftTypeConfig>::SnapshotData>,
    ) -> Result<(), StorageError<RaftNodeId>> {
        let started = Instant::now();
        let bytes = snapshot.into_inner();
        let byte_count = bytes.len() as u64;
        let result = async {
            // SnapshotData can also arrive directly, bypassing the chunk writer.
            if bytes.len() > self.snapshot_receive_limit_bytes {
                self.metrics.record_snapshot_receive_rejection();
                return Err(Self::storage_error("snapshot receive capacity exceeded"));
            }
            let image = Self::decode_snapshot(&bytes)?;
            if image.last_applied != meta.last_log_id || image.membership != meta.last_membership {
                return Err(Self::storage_error("snapshot metadata mismatch"));
            }
            let mut state = self.inner.write().await;
            // Compare with live apply progress under the same lock as the
            // durable replacement. The last snapshot can lag behind apply.
            // LogId orders by leader first, so check the index separately.
            if let Some(current) = state.last_applied {
                let incoming = image.last_applied.ok_or_else(|| {
                    Self::storage_error("empty snapshot would regress applied state")
                })?;
                if incoming.index < current.index || incoming < current {
                    return Err(Self::storage_error("snapshot would regress applied state"));
                }
                if incoming.index == current.index
                    && (incoming != current
                        || image.membership != state.membership
                        || image.data != state.data)
                {
                    return Err(Self::storage_error("snapshot conflicts with applied state"));
                }
            }
            self.persist_snapshot(&bytes)?;
            state.last_applied = image.last_applied;
            state.membership = image.membership;
            state.data = image.data;
            state.current_snapshot = Some((meta.clone(), bytes));
            Ok(())
        }
        .await;
        self.metrics.record_snapshot_install(
            started.elapsed(),
            if result.is_ok() { byte_count } else { 0 },
            result.is_err(),
        );
        result
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<HomeKvRaftConfig>>, StorageError<RaftNodeId>> {
        let state = self.inner.read().await;
        Ok(state
            .current_snapshot
            .as_ref()
            .map(|(meta, bytes)| Snapshot {
                meta: meta.clone(),
                snapshot: Box::new(HomeKvSnapshotData::from(bytes.clone())),
            }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use openraft::{CommittedLeaderId, Membership};
    use std::collections::{BTreeMap, BTreeSet};
    use std::io::Read;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn log_id(index: u64) -> LogId<RaftNodeId> {
        LogId::new(CommittedLeaderId::new(1, 1), index)
    }
    fn normal(index: u64, command: RaftCommand) -> Entry<HomeKvRaftConfig> {
        Entry {
            log_id: log_id(index),
            payload: EntryPayload::Normal(command),
        }
    }

    fn snapshot_path(name: &str) -> PathBuf {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!(
            "homekv-{name}-{}-{nonce}.snapshot",
            std::process::id()
        ))
    }

    #[tokio::test]
    async fn applies_commands_in_committed_order() {
        let mut sm = HomeKvStateMachine::default();
        let responses = sm
            .apply(vec![
                normal(
                    1,
                    RaftCommand::Set {
                        key: b"a".to_vec(),
                        value: b"one".to_vec(),
                    },
                ),
                normal(
                    2,
                    RaftCommand::Batch {
                        mutations: vec![
                            RaftMutation::Set {
                                key: b"b".to_vec(),
                                value: b"two".to_vec(),
                            },
                            RaftMutation::Delete { key: b"a".to_vec() },
                        ],
                    },
                ),
                normal(
                    3,
                    RaftCommand::Delete {
                        key: b"missing".to_vec(),
                    },
                ),
            ])
            .await
            .unwrap();
        assert_eq!(
            responses,
            vec![
                RaftResponse::Applied { mutations: 1 },
                RaftResponse::Applied { mutations: 2 },
                RaftResponse::Applied { mutations: 1 }
            ]
        );
        assert_eq!(sm.get(b"a").await, None);
        assert_eq!(sm.get(b"b").await, Some(b"two".to_vec()));
        assert_eq!(sm.view().await.last_applied, Some(log_id(3)));
    }

    #[tokio::test]
    async fn membership_entry_updates_metadata_only() {
        let mut sm = HomeKvStateMachine::default();
        sm.apply(vec![normal(
            1,
            RaftCommand::Set {
                key: b"k".to_vec(),
                value: b"v".to_vec(),
            },
        )])
        .await
        .unwrap();
        let before = sm.view().await.data;
        let voters = BTreeSet::from([1, 2, 3]);
        let membership = Membership::new(vec![voters], BTreeMap::<RaftNodeId, RaftNode>::new());
        sm.apply(vec![Entry {
            log_id: log_id(2),
            payload: EntryPayload::Membership(membership),
        }])
        .await
        .unwrap();
        let view = sm.view().await;
        assert_eq!(view.data, before);
        assert_eq!(view.last_applied, Some(log_id(2)));
        assert_eq!(view.membership.log_id(), &Some(log_id(2)));
    }

    #[tokio::test]
    async fn replay_is_deterministic_and_duplicate_identity_is_not_reapplied() {
        let history = || {
            vec![
                normal(
                    1,
                    RaftCommand::Set {
                        key: b"k".to_vec(),
                        value: b"v1".to_vec(),
                    },
                ),
                normal(
                    2,
                    RaftCommand::Set {
                        key: b"k".to_vec(),
                        value: b"v2".to_vec(),
                    },
                ),
            ]
        };
        let mut first = HomeKvStateMachine::default();
        let mut recovered = HomeKvStateMachine::default();
        first.apply(history()).await.unwrap();
        recovered.apply(history()).await.unwrap();
        assert_eq!(first.view().await, recovered.view().await);
        let duplicate = normal(2, RaftCommand::Delete { key: b"k".to_vec() });
        assert_eq!(
            first.apply(vec![duplicate]).await.unwrap(),
            vec![RaftResponse::Noop]
        );
        assert_eq!(first.get(b"k").await, Some(b"v2".to_vec()));
    }

    #[tokio::test]
    async fn lower_log_index_fails_closed() {
        let mut sm = HomeKvStateMachine::default();
        sm.apply(vec![normal(
            2,
            RaftCommand::Set {
                key: b"k".to_vec(),
                value: b"v".to_vec(),
            },
        )])
        .await
        .unwrap();
        let before = sm.view().await;
        assert!(sm
            .apply(vec![normal(1, RaftCommand::Delete { key: b"k".to_vec() })])
            .await
            .is_err());
        assert_eq!(sm.view().await, before);
    }

    #[tokio::test]
    async fn initialize_is_idempotent_and_rejects_conflicting_state() {
        let mut sm = HomeKvStateMachine::default();
        assert_eq!(
            sm.apply(vec![normal(
                1,
                RaftCommand::Initialize {
                    key: b"system".to_vec(),
                    value: b"first".to_vec(),
                },
            )])
            .await
            .unwrap(),
            vec![RaftResponse::Applied { mutations: 1 }]
        );
        assert_eq!(
            sm.apply(vec![normal(
                2,
                RaftCommand::Initialize {
                    key: b"system".to_vec(),
                    value: b"first".to_vec(),
                },
            )])
            .await
            .unwrap(),
            vec![RaftResponse::AlreadyPresent]
        );
        assert_eq!(
            sm.apply(vec![normal(
                3,
                RaftCommand::Initialize {
                    key: b"system".to_vec(),
                    value: b"conflict".to_vec(),
                },
            )])
            .await
            .unwrap(),
            vec![RaftResponse::Conflict]
        );
        assert_eq!(sm.get(b"system").await, Some(b"first".to_vec()));
    }

    #[tokio::test]
    async fn snapshot_round_trip_preserves_state_and_metadata() {
        let mut source = HomeKvStateMachine::default();
        source
            .apply(vec![
                normal(
                    1,
                    RaftCommand::Set {
                        key: b"a".to_vec(),
                        value: b"one".to_vec(),
                    },
                ),
                normal(
                    2,
                    RaftCommand::Set {
                        key: b"b".to_vec(),
                        value: b"two".to_vec(),
                    },
                ),
            ])
            .await
            .unwrap();
        let mut builder = source.get_snapshot_builder().await;
        let snapshot = builder.build_snapshot().await.unwrap();
        let mut restored = HomeKvStateMachine::default();
        restored
            .install_snapshot(&snapshot.meta, snapshot.snapshot)
            .await
            .unwrap();
        assert_eq!(restored.view().await, source.view().await);
        assert!(restored.get_current_snapshot().await.unwrap().is_some());
    }

    #[tokio::test]
    async fn durable_snapshot_reopens_and_accepts_subsequent_log_replay() {
        let path = snapshot_path("reopen");
        let mut source = HomeKvStateMachine::open(&path).unwrap();
        source
            .apply(vec![
                normal(
                    1,
                    RaftCommand::Set {
                        key: b"a".to_vec(),
                        value: b"one".to_vec(),
                    },
                ),
                normal(
                    2,
                    RaftCommand::Set {
                        key: b"b".to_vec(),
                        value: b"two".to_vec(),
                    },
                ),
            ])
            .await
            .unwrap();
        source
            .get_snapshot_builder()
            .await
            .build_snapshot()
            .await
            .unwrap();
        drop(source);

        let mut recovered = HomeKvStateMachine::open(&path).unwrap();
        assert_eq!(recovered.get(b"a").await, Some(b"one".to_vec()));
        assert_eq!(recovered.view().await.last_applied, Some(log_id(2)));
        recovered
            .apply(vec![
                normal(3, RaftCommand::Delete { key: b"a".to_vec() }),
                normal(
                    4,
                    RaftCommand::Set {
                        key: b"c".to_vec(),
                        value: b"three".to_vec(),
                    },
                ),
            ])
            .await
            .unwrap();
        let view = recovered.view().await;
        assert_eq!(view.last_applied, Some(log_id(4)));
        assert_eq!(
            view.data,
            BTreeMap::from([
                (b"b".to_vec(), b"two".to_vec()),
                (b"c".to_vec(), b"three".to_vec()),
            ])
        );
        assert!(recovered.get_current_snapshot().await.unwrap().is_some());
        fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn interrupted_temporary_snapshot_never_replaces_last_durable_image() {
        let path = snapshot_path("interrupted");
        let mut source = HomeKvStateMachine::open(&path).unwrap();
        source
            .apply(vec![normal(
                1,
                RaftCommand::Set {
                    key: b"k".to_vec(),
                    value: b"safe".to_vec(),
                },
            )])
            .await
            .unwrap();
        source
            .get_snapshot_builder()
            .await
            .build_snapshot()
            .await
            .unwrap();
        fs::write(path.with_extension("tmp"), b"incomplete").unwrap();
        drop(source);

        let recovered = HomeKvStateMachine::open(&path).unwrap();
        assert_eq!(recovered.get(b"k").await, Some(b"safe".to_vec()));
        assert_eq!(recovered.view().await.last_applied, Some(log_id(1)));
        fs::remove_file(path.with_extension("tmp")).unwrap();
        fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn corrupt_durable_snapshot_fails_closed_on_reopen() {
        let path = snapshot_path("corrupt");
        let mut source = HomeKvStateMachine::open(&path).unwrap();
        source
            .apply(vec![normal(
                1,
                RaftCommand::Set {
                    key: b"k".to_vec(),
                    value: b"safe".to_vec(),
                },
            )])
            .await
            .unwrap();
        source
            .get_snapshot_builder()
            .await
            .build_snapshot()
            .await
            .unwrap();
        drop(source);

        let mut bytes = fs::read(&path).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0xff;
        fs::write(&path, bytes).unwrap();
        assert!(HomeKvStateMachine::open(&path).is_err());
        fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn corrupted_snapshot_is_rejected_without_mutating_state() {
        let mut source = HomeKvStateMachine::default();
        source
            .apply(vec![normal(
                1,
                RaftCommand::Set {
                    key: b"a".to_vec(),
                    value: b"one".to_vec(),
                },
            )])
            .await
            .unwrap();
        let mut builder = source.get_snapshot_builder().await;
        let snapshot = builder.build_snapshot().await.unwrap();
        let meta = snapshot.meta;
        let mut cursor = snapshot.snapshot;
        let mut bytes = Vec::new();
        cursor.read_to_end(&mut bytes).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0xff;
        let mut target = HomeKvStateMachine::default();
        target
            .apply(vec![normal(
                1,
                RaftCommand::Set {
                    key: b"existing".to_vec(),
                    value: b"safe".to_vec(),
                },
            )])
            .await
            .unwrap();
        let before = target.view().await;
        assert!(target
            .install_snapshot(&meta, Box::new(HomeKvSnapshotData::from(bytes)))
            .await
            .is_err());
        assert_eq!(target.view().await, before);
    }

    #[tokio::test]
    async fn truncated_snapshot_is_rejected() {
        let mut source = HomeKvStateMachine::default();
        source
            .apply(vec![normal(
                1,
                RaftCommand::Set {
                    key: b"a".to_vec(),
                    value: b"one".to_vec(),
                },
            )])
            .await
            .unwrap();
        let mut builder = source.get_snapshot_builder().await;
        let snapshot = builder.build_snapshot().await.unwrap();
        let meta = snapshot.meta;
        let mut cursor = snapshot.snapshot;
        let mut bytes = Vec::new();
        cursor.read_to_end(&mut bytes).unwrap();
        bytes.truncate(bytes.len() - 3);
        let mut target = HomeKvStateMachine::default();
        assert!(target
            .install_snapshot(&meta, Box::new(HomeKvSnapshotData::from(bytes)))
            .await
            .is_err());
    }

    #[tokio::test]
    async fn apply_metrics_track_command_membership_duplicate_and_failure_transitions() {
        let mut sm = HomeKvStateMachine::default();
        let membership = Membership::new(
            vec![BTreeSet::from([1, 2, 3])],
            BTreeMap::<RaftNodeId, RaftNode>::new(),
        );
        sm.apply(vec![
            normal(
                1,
                RaftCommand::Set {
                    key: b"a".to_vec(),
                    value: b"one".to_vec(),
                },
            ),
            normal(
                2,
                RaftCommand::Batch {
                    mutations: vec![
                        RaftMutation::Set {
                            key: b"b".to_vec(),
                            value: b"two".to_vec(),
                        },
                        RaftMutation::Delete { key: b"a".to_vec() },
                    ],
                },
            ),
            Entry {
                log_id: log_id(3),
                payload: EntryPayload::Blank,
            },
            Entry {
                log_id: log_id(4),
                payload: EntryPayload::Membership(membership),
            },
        ])
        .await
        .unwrap();

        assert_eq!(
            sm.apply(vec![normal(4, RaftCommand::Delete { key: b"b".to_vec() },)])
                .await
                .unwrap(),
            vec![RaftResponse::Noop]
        );
        assert!(sm
            .apply(vec![normal(3, RaftCommand::Delete { key: b"b".to_vec() },)])
            .await
            .is_err());

        let view = sm.view().await;
        assert_eq!(view.last_applied, Some(log_id(4)));
        assert_eq!(view.membership.log_id(), &Some(log_id(4)));
        assert_eq!(view.data.get(b"b".as_slice()), Some(&b"two".to_vec()));

        let metrics = sm.metrics();
        assert_eq!(metrics.apply_calls, 3);
        assert_eq!(metrics.entries_seen, 6);
        assert_eq!(metrics.entries_applied, 4);
        assert_eq!(metrics.normal_entries, 2);
        assert_eq!(metrics.blank_entries, 1);
        assert_eq!(metrics.membership_entries, 1);
        assert_eq!(metrics.duplicate_entries, 1);
        assert_eq!(metrics.mutations_applied, 3);
        assert_eq!(metrics.apply_failures, 1);
        assert_eq!(metrics.apply_latency.observations, 3);
        assert_eq!(
            metrics.apply_latency.bucket_counts.iter().sum::<u64>(),
            metrics.apply_latency.observations
        );
        assert!(!serde_json::to_string(&metrics)
            .unwrap()
            .contains("openraft"));
    }

    #[tokio::test]
    async fn snapshot_metrics_track_success_corruption_and_persistence_failure() {
        let mut source = HomeKvStateMachine::default();
        source
            .apply(vec![normal(
                1,
                RaftCommand::Set {
                    key: b"k".to_vec(),
                    value: b"value".to_vec(),
                },
            )])
            .await
            .unwrap();
        let snapshot = source
            .get_snapshot_builder()
            .await
            .build_snapshot()
            .await
            .unwrap();
        let source_metrics = source.snapshot_metrics();
        assert_eq!(source_metrics.build_attempts, 1);
        assert_eq!(source_metrics.builds_succeeded, 1);
        assert_eq!(source_metrics.build_failures, 0);
        assert!(source_metrics.build_bytes > SNAPSHOT_HEADER_LEN as u64);
        assert_eq!(source_metrics.build_latency.observations, 1);

        let meta = snapshot.meta;
        let bytes = snapshot.snapshot.into_inner();
        let mut target = HomeKvStateMachine::default();
        target
            .install_snapshot(&meta, Box::new(HomeKvSnapshotData::from(bytes.clone())))
            .await
            .unwrap();
        let mut corrupted = bytes;
        let last = corrupted.len() - 1;
        corrupted[last] ^= 0xff;
        assert!(target
            .install_snapshot(&meta, Box::new(HomeKvSnapshotData::from(corrupted)))
            .await
            .is_err());

        let target_metrics = target.snapshot_metrics();
        assert_eq!(target_metrics.install_attempts, 2);
        assert_eq!(target_metrics.installs_succeeded, 1);
        assert_eq!(target_metrics.install_failures, 1);
        assert_eq!(target_metrics.install_bytes, source_metrics.build_bytes);
        assert_eq!(target_metrics.install_latency.observations, 2);
        assert_eq!(
            target_metrics
                .install_latency
                .bucket_counts
                .iter()
                .sum::<u64>(),
            target_metrics.install_latency.observations
        );
        assert!(!serde_json::to_string(&target_metrics)
            .unwrap()
            .contains("openraft"));

        let blocker = snapshot_path("metrics-blocker");
        fs::create_dir_all(&blocker).unwrap();
        let path = blocker.join("snapshot");
        let mut failing = HomeKvStateMachine::open(&path).unwrap();
        fs::remove_dir(&blocker).unwrap();
        fs::write(&blocker, b"not-a-directory").unwrap();
        assert!(failing
            .get_snapshot_builder()
            .await
            .build_snapshot()
            .await
            .is_err());
        let failure_metrics = failing.snapshot_metrics();
        assert_eq!(failure_metrics.build_attempts, 1);
        assert_eq!(failure_metrics.builds_succeeded, 0);
        assert_eq!(failure_metrics.build_failures, 1);
        assert_eq!(failure_metrics.build_bytes, 0);
        assert_eq!(failure_metrics.build_latency.observations, 1);
        fs::remove_file(blocker).unwrap();
    }

    #[tokio::test]
    async fn snapshot_generation_stage_write_crash_preserves_previous_snapshot() {
        let path = snapshot_path("gen-stage-crash");
        let mut sm = HomeKvStateMachine::open(&path).unwrap();
        sm.apply(vec![normal(
            1,
            RaftCommand::Set {
                key: b"k".to_vec(),
                value: b"v1".to_vec(),
            },
        )])
        .await
        .unwrap();
        let snap1 = sm
            .get_snapshot_builder()
            .await
            .build_snapshot()
            .await
            .unwrap();
        let snap1_disk = fs::read(&path).unwrap();
        let snap1_bytes = snap1.snapshot.into_inner();
        assert_eq!(snap1_disk, snap1_bytes);

        sm.apply(vec![normal(
            2,
            RaftCommand::Set {
                key: b"k".to_vec(),
                value: b"v2".to_vec(),
            },
        )])
        .await
        .unwrap();
        sm.inject_next_snapshot_stage_write_failure();
        assert!(sm
            .get_snapshot_builder()
            .await
            .build_snapshot()
            .await
            .is_err());

        let current = sm.get_current_snapshot().await.unwrap().unwrap();
        assert_eq!(current.meta, snap1.meta);
        assert_eq!(current.snapshot.into_inner(), snap1_bytes);
        assert_eq!(fs::read(&path).unwrap(), snap1_disk);
        let tmp_len = fs::metadata(path.with_extension("tmp")).unwrap().len();
        assert!(tmp_len < SNAPSHOT_HEADER_LEN as u64);

        let reopened = HomeKvStateMachine::open(&path).unwrap().view().await;
        assert_eq!(reopened.last_applied, Some(log_id(1)));
        assert_eq!(reopened.data.get(b"k".as_slice()), Some(&b"v1".to_vec()));

        let snap2 = sm
            .get_snapshot_builder()
            .await
            .build_snapshot()
            .await
            .unwrap();
        assert_eq!(snap2.meta.last_log_id, Some(log_id(2)));
        assert_eq!(
            HomeKvStateMachine::open(&path)
                .unwrap()
                .view()
                .await
                .data
                .get(b"k".as_slice()),
            Some(&b"v2".to_vec())
        );

        let _ = fs::remove_file(path.with_extension("tmp"));
        let _ = fs::remove_file(path);
    }

    #[tokio::test]
    async fn snapshot_generation_before_rename_crash_preserves_previous_snapshot() {
        let path = snapshot_path("gen-before-rename");
        let mut sm = HomeKvStateMachine::open(&path).unwrap();
        sm.apply(vec![normal(
            1,
            RaftCommand::Set {
                key: b"k".to_vec(),
                value: b"v1".to_vec(),
            },
        )])
        .await
        .unwrap();
        let snap1 = sm
            .get_snapshot_builder()
            .await
            .build_snapshot()
            .await
            .unwrap();
        let snap1_disk = fs::read(&path).unwrap();

        sm.apply(vec![normal(
            2,
            RaftCommand::Set {
                key: b"k".to_vec(),
                value: b"v2".to_vec(),
            },
        )])
        .await
        .unwrap();
        sm.inject_next_snapshot_before_rename_failure();
        assert!(sm
            .get_snapshot_builder()
            .await
            .build_snapshot()
            .await
            .is_err());

        let current = sm.get_current_snapshot().await.unwrap().unwrap();
        assert_eq!(current.meta, snap1.meta);
        assert_eq!(fs::read(&path).unwrap(), snap1_disk);
        let reopened = HomeKvStateMachine::open(&path).unwrap().view().await;
        assert_eq!(reopened.last_applied, Some(log_id(1)));
        assert_eq!(reopened.data.get(b"k".as_slice()), Some(&b"v1".to_vec()));

        let _ = fs::remove_file(path.with_extension("tmp"));
        let _ = fs::remove_file(path);
    }

    #[tokio::test]
    async fn snapshot_generation_corrupt_staged_cross_check_blocks_pointer_advance() {
        let path = snapshot_path("gen-corrupt-staged");
        let mut sm = HomeKvStateMachine::open(&path).unwrap();
        sm.apply(vec![normal(
            1,
            RaftCommand::Set {
                key: b"k".to_vec(),
                value: b"v1".to_vec(),
            },
        )])
        .await
        .unwrap();
        let snap1 = sm
            .get_snapshot_builder()
            .await
            .build_snapshot()
            .await
            .unwrap();
        let snap1_disk = fs::read(&path).unwrap();

        sm.apply(vec![normal(
            2,
            RaftCommand::Set {
                key: b"k".to_vec(),
                value: b"v2".to_vec(),
            },
        )])
        .await
        .unwrap();
        sm.inject_next_snapshot_staged_corruption();
        assert!(sm
            .get_snapshot_builder()
            .await
            .build_snapshot()
            .await
            .is_err());

        let current = sm.get_current_snapshot().await.unwrap().unwrap();
        assert_eq!(current.meta, snap1.meta);
        assert_eq!(fs::read(&path).unwrap(), snap1_disk);
        let reopened = HomeKvStateMachine::open(&path).unwrap().view().await;
        assert_eq!(reopened.last_applied, Some(log_id(1)));
        assert_eq!(reopened.data.get(b"k".as_slice()), Some(&b"v1".to_vec()));

        let _ = fs::remove_file(path.with_extension("tmp"));
        let _ = fs::remove_file(path);
    }

    #[tokio::test]
    async fn snapshot_generation_after_rename_crash_leaves_complete_new_snapshot_on_disk() {
        let path = snapshot_path("gen-after-rename");
        let mut sm = HomeKvStateMachine::open(&path).unwrap();
        sm.apply(vec![normal(
            1,
            RaftCommand::Set {
                key: b"k".to_vec(),
                value: b"v1".to_vec(),
            },
        )])
        .await
        .unwrap();
        let snap1 = sm
            .get_snapshot_builder()
            .await
            .build_snapshot()
            .await
            .unwrap();

        sm.apply(vec![normal(
            2,
            RaftCommand::Set {
                key: b"k".to_vec(),
                value: b"v2".to_vec(),
            },
        )])
        .await
        .unwrap();
        sm.inject_next_snapshot_after_rename_failure();
        assert!(sm
            .get_snapshot_builder()
            .await
            .build_snapshot()
            .await
            .is_err());

        let current = sm.get_current_snapshot().await.unwrap().unwrap();
        assert_eq!(current.meta, snap1.meta);
        let reopened = HomeKvStateMachine::open(&path).unwrap().view().await;
        assert_eq!(reopened.last_applied, Some(log_id(2)));
        assert_eq!(reopened.data.get(b"k".as_slice()), Some(&b"v2".to_vec()));

        let _ = fs::remove_file(path);
    }

    async fn build_incoming_snapshot(
        index: u64,
        key: &[u8],
        value: &[u8],
    ) -> Snapshot<HomeKvRaftConfig> {
        let mut source = HomeKvStateMachine::default();
        source
            .apply(vec![normal(
                index,
                RaftCommand::Set {
                    key: key.to_vec(),
                    value: value.to_vec(),
                },
            )])
            .await
            .unwrap();
        source
            .get_snapshot_builder()
            .await
            .build_snapshot()
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn snapshot_install_stage_write_crash_leaves_live_and_durable_untouched() {
        let path = snapshot_path("inst-stage-crash");
        let mut target = HomeKvStateMachine::open(&path).unwrap();
        target
            .apply(vec![normal(
                1,
                RaftCommand::Set {
                    key: b"k".to_vec(),
                    value: b"old".to_vec(),
                },
            )])
            .await
            .unwrap();
        let prior = target
            .get_snapshot_builder()
            .await
            .build_snapshot()
            .await
            .unwrap();
        let disk_before = fs::read(&path).unwrap();
        target
            .apply(vec![normal(
                2,
                RaftCommand::Set {
                    key: b"live".to_vec(),
                    value: b"stay".to_vec(),
                },
            )])
            .await
            .unwrap();
        let live_before = target.view().await;

        let incoming = build_incoming_snapshot(5, b"k", b"new").await;
        target.inject_next_snapshot_stage_write_failure();
        assert!(target
            .install_snapshot(&incoming.meta, incoming.snapshot)
            .await
            .is_err());

        assert_eq!(target.view().await, live_before);
        let current = target.get_current_snapshot().await.unwrap().unwrap();
        assert_eq!(current.meta, prior.meta);
        assert_eq!(fs::read(&path).unwrap(), disk_before);
        let reopened = HomeKvStateMachine::open(&path).unwrap().view().await;
        assert_eq!(reopened.last_applied, Some(log_id(1)));
        assert_eq!(reopened.data.get(b"k".as_slice()), Some(&b"old".to_vec()));

        let _ = fs::remove_file(path.with_extension("tmp"));
        let _ = fs::remove_file(path);
    }

    #[tokio::test]
    async fn snapshot_install_before_rename_crash_leaves_live_and_durable_untouched() {
        let path = snapshot_path("inst-before-rename");
        let mut target = HomeKvStateMachine::open(&path).unwrap();
        target
            .apply(vec![normal(
                1,
                RaftCommand::Set {
                    key: b"k".to_vec(),
                    value: b"old".to_vec(),
                },
            )])
            .await
            .unwrap();
        let prior = target
            .get_snapshot_builder()
            .await
            .build_snapshot()
            .await
            .unwrap();
        let disk_before = fs::read(&path).unwrap();
        target
            .apply(vec![normal(
                2,
                RaftCommand::Set {
                    key: b"live".to_vec(),
                    value: b"stay".to_vec(),
                },
            )])
            .await
            .unwrap();
        let live_before = target.view().await;

        let incoming = build_incoming_snapshot(5, b"k", b"new").await;
        target.inject_next_snapshot_before_rename_failure();
        assert!(target
            .install_snapshot(&incoming.meta, incoming.snapshot)
            .await
            .is_err());

        assert_eq!(target.view().await, live_before);
        let current = target.get_current_snapshot().await.unwrap().unwrap();
        assert_eq!(current.meta, prior.meta);
        assert_eq!(fs::read(&path).unwrap(), disk_before);
        let reopened = HomeKvStateMachine::open(&path).unwrap().view().await;
        assert_eq!(reopened.last_applied, Some(log_id(1)));
        assert_eq!(reopened.data.get(b"k".as_slice()), Some(&b"old".to_vec()));

        let _ = fs::remove_file(path.with_extension("tmp"));
        let _ = fs::remove_file(path);
    }

    #[tokio::test]
    async fn snapshot_install_corrupt_staged_cross_check_leaves_live_and_durable_untouched() {
        let path = snapshot_path("inst-corrupt-staged");
        let mut target = HomeKvStateMachine::open(&path).unwrap();
        target
            .apply(vec![normal(
                1,
                RaftCommand::Set {
                    key: b"k".to_vec(),
                    value: b"old".to_vec(),
                },
            )])
            .await
            .unwrap();
        let prior = target
            .get_snapshot_builder()
            .await
            .build_snapshot()
            .await
            .unwrap();
        let disk_before = fs::read(&path).unwrap();
        let live_before = target.view().await;

        let incoming = build_incoming_snapshot(5, b"k", b"new").await;
        target.inject_next_snapshot_staged_corruption();
        assert!(target
            .install_snapshot(&incoming.meta, incoming.snapshot)
            .await
            .is_err());

        assert_eq!(target.view().await, live_before);
        let current = target.get_current_snapshot().await.unwrap().unwrap();
        assert_eq!(current.meta, prior.meta);
        assert_eq!(fs::read(&path).unwrap(), disk_before);
        let reopened = HomeKvStateMachine::open(&path).unwrap().view().await;
        assert_eq!(reopened.last_applied, Some(log_id(1)));
        assert_eq!(reopened.data.get(b"k".as_slice()), Some(&b"old".to_vec()));

        let _ = fs::remove_file(path.with_extension("tmp"));
        let _ = fs::remove_file(path);
    }

    #[tokio::test]
    async fn snapshot_install_after_rename_before_swap_crash_recovers_complete_new_state_never_torn(
    ) {
        let path = snapshot_path("inst-after-rename");
        let mut target = HomeKvStateMachine::open(&path).unwrap();
        target
            .apply(vec![normal(
                1,
                RaftCommand::Set {
                    key: b"k".to_vec(),
                    value: b"old".to_vec(),
                },
            )])
            .await
            .unwrap();
        let prior = target
            .get_snapshot_builder()
            .await
            .build_snapshot()
            .await
            .unwrap();
        target
            .apply(vec![normal(
                2,
                RaftCommand::Set {
                    key: b"extra-live".to_vec(),
                    value: b"unseen-after-install".to_vec(),
                },
            )])
            .await
            .unwrap();
        let live_before = target.view().await;

        let incoming = build_incoming_snapshot(5, b"k", b"new").await;
        target.inject_next_snapshot_after_rename_failure();
        assert!(target
            .install_snapshot(&incoming.meta, incoming.snapshot)
            .await
            .is_err());

        // Live state was not partially swapped on error; disk has complete new state.
        assert_eq!(target.view().await, live_before);
        assert_eq!(
            target.get_current_snapshot().await.unwrap().unwrap().meta,
            prior.meta
        );

        let reopened = HomeKvStateMachine::open(&path).unwrap().view().await;
        assert_eq!(reopened.last_applied, Some(log_id(5)));
        assert_eq!(reopened.data.get(b"k".as_slice()), Some(&b"new".to_vec()));
        assert!(!reopened.data.contains_key(b"extra-live".as_slice()));

        let _ = fs::remove_file(path);
    }
}

#[cfg(test)]
mod catalog_mutation_tests {
    use super::*;
    use crate::placement::{EligibleNode, MovementPhase};
    use openraft::{CommittedLeaderId, Entry, EntryPayload, LogId};

    fn normal(index: u64, command: RaftCommand) -> Entry<HomeKvRaftConfig> {
        Entry {
            log_id: LogId::new(CommittedLeaderId::new(1, 1), index),
            payload: EntryPayload::Normal(command),
        }
    }

    fn catalog_nodes() -> Vec<EligibleNode> {
        ["a", "b", "c", "d"]
            .into_iter()
            .enumerate()
            .map(|(index, domain)| EligibleNode {
                node_id: (index + 1) as u64,
                raft_endpoint: format!("127.0.0.1:{}", 19_000 + index),
                failure_domain: domain.to_string(),
            })
            .collect()
    }

    fn bootstrap_command(cluster_id: [u8; 16]) -> RaftCommand {
        RaftCommand::CatalogMutation {
            command: CatalogCommand::Bootstrap {
                cluster_id,
                eligible_nodes: catalog_nodes(),
            },
        }
    }

    async fn committed_catalog(sm: &HomeKvStateMachine) -> PlacementCatalog {
        let bytes = sm
            .get(CATALOG_STATE_KEY)
            .await
            .expect("catalog key must be present");
        PlacementCatalog::restore_snapshot(&bytes).unwrap()
    }

    #[tokio::test]
    async fn catalog_mutation_fails_closed_without_bootstrap() {
        let mut sm = HomeKvStateMachine::default();
        let responses = sm
            .apply(vec![normal(
                1,
                RaftCommand::CatalogMutation {
                    command: CatalogCommand::AdvanceMovementPhase {
                        expected_epoch: 1,
                        operation_id: [1; 16],
                        shard_id: 0,
                        phase: MovementPhase::Learner,
                    },
                },
            )])
            .await
            .unwrap();
        assert_eq!(responses, vec![RaftResponse::CatalogNotInitialized]);
        // Nothing was written: the key is still absent.
        assert!(sm.get(CATALOG_STATE_KEY).await.is_none());
    }

    #[tokio::test]
    async fn catalog_mutation_bootstrap_is_atomic_and_idempotent() {
        let mut sm = HomeKvStateMachine::default();
        let cluster_id = *b"homekv-m4-test01";

        let responses = sm
            .apply(vec![normal(1, bootstrap_command(cluster_id))])
            .await
            .unwrap();
        assert_eq!(
            responses,
            vec![RaftResponse::CatalogApplied {
                response: CatalogResponse::Initialized { placement_epoch: 1 },
            }]
        );

        // Replaying the identical bootstrap is idempotent, not a conflict.
        let responses = sm
            .apply(vec![normal(2, bootstrap_command(cluster_id))])
            .await
            .unwrap();
        assert_eq!(
            responses,
            vec![RaftResponse::CatalogApplied {
                response: CatalogResponse::AlreadyInitialized { placement_epoch: 1 },
            }]
        );

        // A different cluster identity is a fail-closed conflict: the
        // committed catalog keeps the original cluster id.
        let responses = sm
            .apply(vec![normal(3, bootstrap_command(*b"homekv-m4-other!"))])
            .await
            .unwrap();
        assert_eq!(
            responses,
            vec![RaftResponse::CatalogRejected {
                error: PlacementError::AlreadyInitializedWithDifferentConfiguration,
            }]
        );
        let catalog = committed_catalog(&sm).await;
        assert_eq!(catalog.state().unwrap().cluster_id, cluster_id);
    }

    #[tokio::test]
    async fn catalog_mutation_serializes_concurrent_writers_in_log_order() {
        let mut sm = HomeKvStateMachine::default();
        sm.apply(vec![normal(1, bootstrap_command(*b"homekv-m4-test01"))])
            .await
            .unwrap();

        // Build a valid movement target from the committed stable placement.
        let catalog = committed_catalog(&sm).await;
        let state = catalog.state().unwrap();
        let stable = state.placements.get(&0).unwrap().voters;
        let replacement = *state
            .eligible_nodes
            .keys()
            .find(|id| !stable.contains(id))
            .expect("four eligible nodes and three voters leave a spare");
        let mut target = stable;
        target[2] = replacement;
        target.sort_unstable();

        let begin = |operation: u8| RaftCommand::CatalogMutation {
            command: CatalogCommand::BeginMovement {
                expected_epoch: 1,
                operation_id: [operation; 16],
                shard_id: 0,
                target_voters: target,
            },
        };

        // Two controllers race with the same expected epoch. Log order
        // decides: the first commits its intent, the second observes it and
        // is rejected instead of silently overwriting it (REQ-M4-MOVE-004).
        let responses = sm
            .apply(vec![normal(2, begin(1)), normal(3, begin(2))])
            .await
            .unwrap();
        assert_eq!(
            responses,
            vec![
                RaftResponse::CatalogApplied {
                    response: CatalogResponse::MovementAccepted {
                        phase: MovementPhase::Intent,
                    },
                },
                RaftResponse::CatalogRejected {
                    error: PlacementError::ConflictingMovement { shard_id: 0 },
                },
            ]
        );
        let catalog = committed_catalog(&sm).await;
        let pending = catalog
            .state()
            .unwrap()
            .placements
            .get(&0)
            .unwrap()
            .pending_movement
            .clone()
            .expect("first writer's intent must survive");
        assert_eq!(pending.operation_id, [1; 16]);
        assert_eq!(pending.target_voters, target);

        // A stale expected epoch is rejected atomically inside the state
        // machine, even though the phase transition itself is well-formed.
        let responses = sm
            .apply(vec![normal(
                4,
                RaftCommand::CatalogMutation {
                    command: CatalogCommand::AdvanceMovementPhase {
                        expected_epoch: 999,
                        operation_id: [1; 16],
                        shard_id: 0,
                        phase: MovementPhase::Learner,
                    },
                },
            )])
            .await
            .unwrap();
        assert_eq!(
            responses,
            vec![RaftResponse::CatalogRejected {
                error: PlacementError::StaleCatalogView {
                    expected: 999,
                    actual: 1,
                },
            }]
        );
    }

    #[tokio::test]
    async fn catalog_mutation_fails_closed_on_corrupt_snapshot() {
        let mut sm = HomeKvStateMachine::default();
        sm.apply(vec![normal(1, bootstrap_command(*b"homekv-m4-test01"))])
            .await
            .unwrap();
        // Corrupt the catalog key outside the catalog path.
        sm.apply(vec![normal(
            2,
            RaftCommand::Set {
                key: CATALOG_STATE_KEY.to_vec(),
                value: b"not-a-catalog".to_vec(),
            },
        )])
        .await
        .unwrap();

        let responses = sm
            .apply(vec![normal(
                3,
                RaftCommand::CatalogMutation {
                    command: CatalogCommand::AdvanceMovementPhase {
                        expected_epoch: 1,
                        operation_id: [1; 16],
                        shard_id: 0,
                        phase: MovementPhase::Learner,
                    },
                },
            )])
            .await
            .unwrap();
        assert_eq!(responses, vec![RaftResponse::CatalogCorrupt]);
    }

    #[test]
    fn catalog_mutation_commands_survive_a_serde_round_trip() {
        let command = RaftCommand::CatalogMutation {
            command: CatalogCommand::BeginMovement {
                expected_epoch: 7,
                operation_id: [9; 16],
                shard_id: 3,
                target_voters: [1, 2, 4],
            },
        };
        let bytes = bincode::serialize(&command).unwrap();
        assert_eq!(
            bincode::deserialize::<RaftCommand>(&bytes).unwrap(),
            command
        );

        let response = RaftResponse::CatalogRejected {
            error: PlacementError::StaleCatalogView {
                expected: 7,
                actual: 9,
            },
        };
        let bytes = bincode::serialize(&response).unwrap();
        assert_eq!(
            bincode::deserialize::<RaftResponse>(&bytes).unwrap(),
            response
        );
    }

    #[tokio::test]
    async fn decode_snapshot_rejects_ordering_violation_and_empty_with_data() {
        let log_id = |index| LogId::new(openraft::CommittedLeaderId::new(1, 1), index);
        let mut voters = std::collections::BTreeSet::new();
        voters.insert(1);
        voters.insert(2);
        voters.insert(3);
        let membership =
            openraft::Membership::new(vec![voters], BTreeMap::<RaftNodeId, RaftNode>::new());

        let dir = std::env::temp_dir().join(format!(
            "homekv-snap-decode-inv-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let snap_path = dir.join("replica.snapshot");

        // Build valid prior state at index 2 so failed install preserves both live and durable state.
        let mut sm = HomeKvStateMachine::open(&snap_path).unwrap();
        sm.apply(vec![
            normal(
                1,
                RaftCommand::Set {
                    key: b"k".to_vec(),
                    value: b"prior".to_vec(),
                },
            ),
            normal(
                2,
                RaftCommand::Set {
                    key: b"k2".to_vec(),
                    value: b"keep".to_vec(),
                },
            ),
        ])
        .await
        .unwrap();
        let prior_snap = sm
            .get_snapshot_builder()
            .await
            .build_snapshot()
            .await
            .unwrap();
        let prior_view = sm.view().await;
        let prior_disk = fs::read(&snap_path).unwrap();

        // Case 1: membership.log_id() exceeds last_applied.
        let ordering_image = SnapshotImage {
            format_version: SNAPSHOT_VERSION,
            shard_id: M3_SHARD_ID,
            last_applied: Some(log_id(3)),
            membership: StoredMembership::new(Some(log_id(5)), membership.clone()),
            data: ShardData::from_v1_bytes_map(BTreeMap::from([(b"k".to_vec(), b"bad".to_vec())])),
        };
        let ordering_bytes = HomeKvStateMachine::encode_snapshot(&ordering_image).unwrap();
        let ordering_meta = HomeKvStateMachine::snapshot_meta(&ordering_image);
        assert!(sm
            .install_snapshot(
                &ordering_meta,
                Box::new(HomeKvSnapshotData::from(ordering_bytes.clone())),
            )
            .await
            .is_err());
        assert_eq!(sm.view().await, prior_view);
        assert_eq!(fs::read(&snap_path).unwrap(), prior_disk);

        // Case 2: empty last_applied with non-empty data.
        let empty_with_data = SnapshotImage {
            format_version: SNAPSHOT_VERSION,
            shard_id: M3_SHARD_ID,
            last_applied: None,
            membership: StoredMembership::new(None, membership),
            data: ShardData::from_v1_bytes_map(BTreeMap::from([(
                b"k".to_vec(),
                b"ghost".to_vec(),
            )])),
        };
        let empty_bytes = HomeKvStateMachine::encode_snapshot(&empty_with_data).unwrap();
        let empty_meta = HomeKvStateMachine::snapshot_meta(&empty_with_data);
        assert!(sm
            .install_snapshot(
                &empty_meta,
                Box::new(HomeKvSnapshotData::from(empty_bytes.clone())),
            )
            .await
            .is_err());
        assert_eq!(sm.view().await, prior_view);
        let live_snap = sm.get_current_snapshot().await.unwrap().unwrap();
        assert_eq!(live_snap.meta, prior_snap.meta);
        assert_eq!(fs::read(&snap_path).unwrap(), prior_disk);

        // Both invalid images must also fail closed at rest via open().
        let bad_open_a = dir.join("bad-order.snapshot");
        fs::write(&bad_open_a, &ordering_bytes).unwrap();
        assert!(HomeKvStateMachine::open(&bad_open_a).is_err());

        let bad_open_b = dir.join("bad-empty.snapshot");
        fs::write(&bad_open_b, &empty_bytes).unwrap();
        assert!(HomeKvStateMachine::open(&bad_open_b).is_err());

        let _ = fs::remove_dir_all(&dir);
    }
}
