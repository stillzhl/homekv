use std::fmt;
#[cfg(test)]
use std::sync::atomic::AtomicBool;
use std::sync::atomic::{AtomicU64, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};

use tokio::sync::{mpsc, oneshot, Mutex, RwLock};
use tokio::task::JoinHandle;
use xxhash_rust::xxh3::xxh3_64;

use crate::data_model::{
    Clock, DataCommand, DataError, DataModelLimits, DataModelMetricsSnapshot, DataResponse,
    ExpirySweeper, IdempotencyToken, SeededRng, ShardData, SystemClock,
};

pub const LOGICAL_SHARD_COUNT: u16 = 1024;
const SHARD_MASK: u64 = (LOGICAL_SHARD_COUNT as u64) - 1;
const LIFE_OPEN: u8 = 0;
const LIFE_CLOSING: u8 = 1;
const LIFE_CLOSED: u8 = 2;

pub type ShardEngineResult<T> = std::result::Result<T, ShardEngineError>;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct ShardId(u16);

impl ShardId {
    pub fn new(value: u16) -> ShardEngineResult<Self> {
        if value < LOGICAL_SHARD_COUNT {
            Ok(Self(value))
        } else {
            Err(ShardEngineError::InvalidShard(value))
        }
    }

    pub const fn as_u16(self) -> u16 {
        self.0
    }
}

pub fn shard_for_key(key: &[u8]) -> ShardId {
    ShardId((xxh3_64(key) & SHARD_MASK) as u16)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Mutation {
    Put { key: Vec<u8>, value: Vec<u8> },
    Delete { key: Vec<u8> },
}

impl Mutation {
    pub fn key(&self) -> &[u8] {
        match self {
            Mutation::Put { key, .. } | Mutation::Delete { key } => key,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ShardBatch {
    shard_id: ShardId,
    mutations: Vec<Mutation>,
}

impl ShardBatch {
    pub fn new(shard_id: ShardId, mutations: Vec<Mutation>) -> ShardEngineResult<Self> {
        if mutations.is_empty() {
            return Err(ShardEngineError::EmptyBatch);
        }
        for mutation in &mutations {
            let actual = shard_for_key(mutation.key());
            if actual != shard_id {
                return Err(ShardEngineError::CrossShardBatch {
                    expected: shard_id,
                    actual,
                });
            }
        }
        Ok(Self {
            shard_id,
            mutations,
        })
    }

    pub const fn shard_id(&self) -> ShardId {
        self.shard_id
    }

    pub fn mutations(&self) -> &[Mutation] {
        &self.mutations
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ShardMetrics {
    pub shard_id: ShardId,
    pub key_count: usize,
    pub logical_bytes: usize,
    pub queue_capacity: usize,
    pub queue_depth: usize,
    pub overload_rejections: u64,
    pub applied_mutations: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ShardEngineError {
    InvalidShard(u16),
    WrongShard { expected: ShardId, actual: ShardId },
    CrossShardBatch { expected: ShardId, actual: ShardId },
    EmptyBatch,
    QueueFull,
    Closed,
    OwnerStopped,
}

impl fmt::Display for ShardEngineError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ShardEngineError::InvalidShard(id) => {
                write!(
                    f,
                    "logical shard id {id} is outside 0..{LOGICAL_SHARD_COUNT}"
                )
            }
            ShardEngineError::WrongShard { expected, actual } => write!(
                f,
                "operation belongs to shard {}, not engine shard {}",
                actual.as_u16(),
                expected.as_u16()
            ),
            ShardEngineError::CrossShardBatch { expected, actual } => write!(
                f,
                "batch contains shard {} while declared for shard {}",
                actual.as_u16(),
                expected.as_u16()
            ),
            ShardEngineError::EmptyBatch => write!(f, "atomic shard batch must not be empty"),
            ShardEngineError::QueueFull => write!(f, "shard admission queue is full"),
            ShardEngineError::Closed => write!(f, "shard engine is closed"),
            ShardEngineError::OwnerStopped => write!(f, "shard owner stopped before replying"),
        }
    }
}

impl std::error::Error for ShardEngineError {}

#[repr(align(64))]
struct AlignedShardState {
    state: StdMutex<OwnerState>,
    overload_rejections: AtomicU64,
    lifecycle: AtomicU8,
    inflight_fast: AtomicUsize,
    #[cfg(test)]
    paused: AtomicBool,
}

impl AlignedShardState {
    fn new(limits: DataModelLimits, clock: Arc<dyn Clock>) -> Self {
        Self {
            state: StdMutex::new(OwnerState::new(limits, clock)),
            overload_rejections: AtomicU64::new(0),
            lifecycle: AtomicU8::new(LIFE_OPEN),
            inflight_fast: AtomicUsize::new(0),
            #[cfg(test)]
            paused: AtomicBool::new(false),
        }
    }

    fn lock_state(&self) -> std::sync::MutexGuard<'_, OwnerState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
}

struct FastPermit<'a>(&'a AtomicUsize);

impl Drop for FastPermit<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

#[derive(Clone)]
pub struct ShardEngine {
    shard_id: ShardId,
    queue_capacity: usize,
    tx: mpsc::Sender<Request>,
    shared: Arc<AlignedShardState>,
    admission: Arc<RwLock<()>>,
    owner_task: Arc<Mutex<Option<JoinHandle<()>>>>,
}

enum Request {
    Get {
        key: Vec<u8>,
        reply: oneshot::Sender<ShardEngineResult<Option<Vec<u8>>>>,
    },
    Put {
        key: Vec<u8>,
        value: Vec<u8>,
        reply: oneshot::Sender<ShardEngineResult<()>>,
    },
    Delete {
        key: Vec<u8>,
        reply: oneshot::Sender<ShardEngineResult<()>>,
    },
    Batch {
        batch: ShardBatch,
        reply: oneshot::Sender<ShardEngineResult<()>>,
    },
    Execute {
        op: DataCommand,
        reply: oneshot::Sender<ShardEngineResult<Result<DataResponse, DataError>>>,
    },
    ExecuteAt {
        now_ms: u64,
        token: Option<IdempotencyToken>,
        op: DataCommand,
        reply: oneshot::Sender<ShardEngineResult<Result<DataResponse, DataError>>>,
    },
    ExpireBatch {
        as_of_ts_ms: u64,
        keys: Vec<Vec<u8>>,
        reply: oneshot::Sender<ShardEngineResult<u64>>,
    },
    CollectExpired {
        as_of_ts_ms: u64,
        max_batch: usize,
        rng: SeededRng,
        reply: oneshot::Sender<ShardEngineResult<(Vec<Vec<u8>>, SeededRng)>>,
    },
    ScanShardAt {
        as_of_ts_ms: u64,
        query: crate::data_plane::ShardScanQuery,
        limits: crate::data_plane::CodecLimitsV2,
        reply: oneshot::Sender<
            ShardEngineResult<Result<crate::data_plane::ShardScanPage, crate::data_plane::CodecError>>,
        >,
    },
    Metrics {
        reply: oneshot::Sender<ShardEngineResult<OwnerMetrics>>,
    },
    MetricsV2 {
        reply: oneshot::Sender<ShardEngineResult<DataModelMetricsSnapshot>>,
    },
    StateDigest {
        reply: oneshot::Sender<ShardEngineResult<u64>>,
    },
    Shutdown {
        reply: oneshot::Sender<ShardEngineResult<()>>,
    },
    #[cfg(test)]
    Snapshot {
        keys: Vec<Vec<u8>>,
        reply: oneshot::Sender<ShardEngineResult<Vec<Option<Vec<u8>>>>>,
    },
    #[cfg(test)]
    Pause {
        entered: oneshot::Sender<()>,
        release: oneshot::Receiver<()>,
    },
}

#[derive(Clone, Debug)]
struct OwnerMetrics {
    key_count: usize,
    logical_bytes: usize,
    applied_mutations: u64,
}

struct OwnerState {
    data: ShardData,
    applied_mutations: u64,
    clock: Arc<dyn Clock>,
}

impl OwnerState {
    fn new(limits: DataModelLimits, clock: Arc<dyn Clock>) -> Self {
        Self {
            data: ShardData::with_limits(limits),
            applied_mutations: 0,
            clock,
        }
    }

    fn purge_expired_at_clock(&mut self, key: &[u8]) {
        if let Some(record) = self.data.entries.get(key) {
            if record.expires_at_ms.is_some() {
                let now_ms = self.clock.now_ms().max(self.data.logical_clock_ms);
                if record.is_expired(now_ms) {
                    if key.len() <= self.data.limits.max_key_bytes {
                        let _ = self.data.apply_command(
                            now_ms,
                            None,
                            DataCommand::Exists { key: key.to_vec() },
                        );
                    } else {
                        self.data.apply_expire_batch(now_ms, &[key.to_vec()]);
                    }
                }
            }
        }
    }

    fn get(&mut self, key: &[u8]) -> Option<Vec<u8>> {
        self.purge_expired_at_clock(key);
        self.data.get_bytes(key).map(|bytes| bytes.to_vec())
    }

    fn get_into(&mut self, key: &[u8], out: &mut Vec<u8>) -> bool {
        out.clear();
        self.purge_expired_at_clock(key);
        match self.data.get_bytes(key) {
            Some(bytes) => {
                out.extend_from_slice(bytes);
                true
            }
            None => false,
        }
    }

    #[inline]
    fn get_v2_bytes_into(&self, key: &[u8], out: &mut Vec<u8>) -> Option<bool> {
        let Some(record) = self.data.entries.get(key) else {
            return Some(false);
        };
        if record.expires_at_ms.is_some() {
            let now_ms = self.clock.now_ms().max(self.data.logical_clock_ms);
            if record.is_expired(now_ms) {
                return None;
            }
        }
        match &record.value {
            crate::data_model::DataValue::Bytes(bytes) => {
                out.extend_from_slice(bytes);
                Some(true)
            }
            _ => None,
        }
    }

    fn put(&mut self, key: Vec<u8>, value: Vec<u8>) {
        self.purge_expired_at_clock(&key);
        self.data.put_bytes_raw(key, value);
        self.applied_mutations += 1;
    }

    fn delete(&mut self, key: Vec<u8>) {
        self.data.delete_raw(&key);
        self.applied_mutations += 1;
    }

    fn apply_mutation(&mut self, mutation: Mutation) {
        match mutation {
            Mutation::Put { key, value } => self.put(key, value),
            Mutation::Delete { key } => self.delete(key),
        }
    }

    fn apply_batch(&mut self, batch: ShardBatch) {
        for mutation in batch.mutations {
            self.apply_mutation(mutation);
        }
    }

    fn execute(&mut self, op: DataCommand) -> Result<DataResponse, DataError> {
        let now_ms = self.clock.now_ms().max(self.data.logical_clock_ms);
        self.execute_at(now_ms, None, op)
    }

    fn execute_at(
        &mut self,
        now_ms: u64,
        token: Option<IdempotencyToken>,
        op: DataCommand,
    ) -> Result<DataResponse, DataError> {
        let is_write = !op.is_read_only();
        let prior_dedup_hits = if token.is_some() {
            self.data.metrics().dedup_hits
        } else {
            0
        };
        let outcome = self.data.apply_command(now_ms, token, op);
        let is_dedup_hit = token.is_some() && self.data.metrics().dedup_hits > prior_dedup_hits;
        if is_write && outcome.is_ok() && !is_dedup_hit {
            self.applied_mutations += 1;
        }
        outcome
    }

    fn expire_batch(&mut self, as_of_ts_ms: u64, keys: &[Vec<u8>]) -> u64 {
        self.data.apply_expire_batch(as_of_ts_ms, keys)
    }

    fn collect_expired(
        &self,
        as_of_ts_ms: u64,
        max_batch: usize,
        rng: &mut SeededRng,
    ) -> Vec<Vec<u8>> {
        ExpirySweeper::collect_expired(&self.data, as_of_ts_ms, max_batch, rng)
    }

    fn metrics(&self) -> OwnerMetrics {
        OwnerMetrics {
            key_count: self.data.entries.len(),
            logical_bytes: usize::try_from(self.data.logical_bytes).unwrap_or(usize::MAX),
            applied_mutations: self.applied_mutations,
        }
    }

    fn metrics_v2(&self) -> DataModelMetricsSnapshot {
        self.data.metrics()
    }

    fn state_digest(&self) -> u64 {
        self.data.state_digest()
    }
}

impl ShardEngine {
    pub fn spawn(shard_id: ShardId, queue_capacity: usize) -> Self {
        Self::spawn_with_config(
            shard_id,
            queue_capacity,
            DataModelLimits::default(),
            Arc::new(SystemClock),
        )
    }

    pub fn spawn_with_clock(
        shard_id: ShardId,
        queue_capacity: usize,
        clock: Arc<dyn Clock>,
    ) -> Self {
        Self::spawn_with_config(shard_id, queue_capacity, DataModelLimits::default(), clock)
    }

    pub fn spawn_with_config(
        shard_id: ShardId,
        queue_capacity: usize,
        limits: DataModelLimits,
        clock: Arc<dyn Clock>,
    ) -> Self {
        assert!(queue_capacity > 0, "shard queue capacity must be positive");
        let shared = Arc::new(AlignedShardState::new(limits, clock));
        let (tx, rx) = mpsc::channel(queue_capacity);
        let owner_task = tokio::spawn(owner_loop(rx, Arc::clone(&shared)));
        Self {
            shard_id,
            queue_capacity,
            tx,
            shared,
            admission: Arc::new(RwLock::new(())),
            owner_task: Arc::new(Mutex::new(Some(owner_task))),
        }
    }

    pub const fn shard_id(&self) -> ShardId {
        self.shard_id
    }

    pub const fn queue_capacity(&self) -> usize {
        self.queue_capacity
    }

    fn validate_key(&self, key: &[u8]) -> ShardEngineResult<()> {
        let actual = shard_for_key(key);
        if actual == self.shard_id {
            Ok(())
        } else {
            Err(ShardEngineError::WrongShard {
                expected: self.shard_id,
                actual,
            })
        }
    }

    fn ensure_open(&self) -> ShardEngineResult<()> {
        if self.shared.lifecycle.load(Ordering::Acquire) == LIFE_OPEN {
            Ok(())
        } else {
            Err(ShardEngineError::Closed)
        }
    }

    #[cfg(test)]
    fn check_not_paused(&self) -> ShardEngineResult<()> {
        if self.shared.paused.load(Ordering::Acquire) {
            self.shared
                .overload_rejections
                .fetch_add(1, Ordering::Relaxed);
            return Err(ShardEngineError::QueueFull);
        }
        Ok(())
    }

    fn try_acquire_fast_permit(&self) -> ShardEngineResult<FastPermit<'_>> {
        let mut current = self.shared.inflight_fast.load(Ordering::Relaxed);
        loop {
            let queued_async = self.queue_capacity.saturating_sub(self.tx.capacity());
            if current.saturating_add(queued_async) >= self.queue_capacity {
                self.shared
                    .overload_rejections
                    .fetch_add(1, Ordering::Relaxed);
                return Err(ShardEngineError::QueueFull);
            }
            match self.shared.inflight_fast.compare_exchange_weak(
                current,
                current + 1,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Ok(FastPermit(&self.shared.inflight_fast)),
                Err(observed) => current = observed,
            }
        }
    }

    fn map_try_send_error(&self, error: mpsc::error::TrySendError<Request>) -> ShardEngineError {
        match error {
            mpsc::error::TrySendError::Full(_) => {
                self.shared
                    .overload_rejections
                    .fetch_add(1, Ordering::Relaxed);
                ShardEngineError::QueueFull
            }
            mpsc::error::TrySendError::Closed(_) => ShardEngineError::Closed,
        }
    }

    async fn join_owner(&self) -> ShardEngineResult<()> {
        let mut owner_task = self.owner_task.lock().await;
        if let Some(handle) = owner_task.take() {
            handle.await.map_err(|_| ShardEngineError::OwnerStopped)?;
        }
        Ok(())
    }

    pub async fn get(&self, key: &[u8]) -> ShardEngineResult<Option<Vec<u8>>> {
        self.validate_key(key)?;
        let (reply_tx, reply_rx) = oneshot::channel();
        {
            let _admission = self.admission.read().await;
            self.ensure_open()?;
            self.tx
                .send(Request::Get {
                    key: key.to_vec(),
                    reply: reply_tx,
                })
                .await
                .map_err(|_| ShardEngineError::Closed)?;
        }
        reply_rx.await.map_err(|_| ShardEngineError::OwnerStopped)?
    }

    pub async fn try_get(&self, key: &[u8]) -> ShardEngineResult<Option<Vec<u8>>> {
        self.validate_key(key)?;
        let (reply_tx, reply_rx) = oneshot::channel();
        {
            let _admission = self.admission.read().await;
            self.ensure_open()?;
            self.tx
                .try_send(Request::Get {
                    key: key.to_vec(),
                    reply: reply_tx,
                })
                .map_err(|error| self.map_try_send_error(error))?;
        }
        reply_rx.await.map_err(|_| ShardEngineError::OwnerStopped)?
    }

    pub async fn put(&self, key: Vec<u8>, value: Vec<u8>) -> ShardEngineResult<()> {
        self.validate_key(&key)?;
        let (reply_tx, reply_rx) = oneshot::channel();
        {
            let _admission = self.admission.read().await;
            self.ensure_open()?;
            self.tx
                .send(Request::Put {
                    key,
                    value,
                    reply: reply_tx,
                })
                .await
                .map_err(|_| ShardEngineError::Closed)?;
        }
        reply_rx.await.map_err(|_| ShardEngineError::OwnerStopped)?
    }

    pub async fn try_put(&self, key: Vec<u8>, value: Vec<u8>) -> ShardEngineResult<()> {
        self.validate_key(&key)?;
        let (reply_tx, reply_rx) = oneshot::channel();
        {
            let _admission = self.admission.read().await;
            self.ensure_open()?;
            self.tx
                .try_send(Request::Put {
                    key,
                    value,
                    reply: reply_tx,
                })
                .map_err(|error| self.map_try_send_error(error))?;
        }
        reply_rx.await.map_err(|_| ShardEngineError::OwnerStopped)?
    }

    pub async fn delete(&self, key: Vec<u8>) -> ShardEngineResult<()> {
        self.validate_key(&key)?;
        let (reply_tx, reply_rx) = oneshot::channel();
        {
            let _admission = self.admission.read().await;
            self.ensure_open()?;
            self.tx
                .send(Request::Delete {
                    key,
                    reply: reply_tx,
                })
                .await
                .map_err(|_| ShardEngineError::Closed)?;
        }
        reply_rx.await.map_err(|_| ShardEngineError::OwnerStopped)?
    }

    pub async fn try_delete(&self, key: Vec<u8>) -> ShardEngineResult<()> {
        self.validate_key(&key)?;
        let (reply_tx, reply_rx) = oneshot::channel();
        {
            let _admission = self.admission.read().await;
            self.ensure_open()?;
            self.tx
                .try_send(Request::Delete {
                    key,
                    reply: reply_tx,
                })
                .map_err(|error| self.map_try_send_error(error))?;
        }
        reply_rx.await.map_err(|_| ShardEngineError::OwnerStopped)?
    }

    pub async fn apply_batch(&self, batch: ShardBatch) -> ShardEngineResult<()> {
        if batch.shard_id != self.shard_id {
            return Err(ShardEngineError::WrongShard {
                expected: self.shard_id,
                actual: batch.shard_id,
            });
        }
        let (reply_tx, reply_rx) = oneshot::channel();
        {
            let _admission = self.admission.read().await;
            self.ensure_open()?;
            self.tx
                .send(Request::Batch {
                    batch,
                    reply: reply_tx,
                })
                .await
                .map_err(|_| ShardEngineError::Closed)?;
        }
        reply_rx.await.map_err(|_| ShardEngineError::OwnerStopped)?
    }

    pub async fn try_apply_batch(&self, batch: ShardBatch) -> ShardEngineResult<()> {
        if batch.shard_id != self.shard_id {
            return Err(ShardEngineError::WrongShard {
                expected: self.shard_id,
                actual: batch.shard_id,
            });
        }
        let (reply_tx, reply_rx) = oneshot::channel();
        {
            let _admission = self.admission.read().await;
            self.ensure_open()?;
            self.tx
                .try_send(Request::Batch {
                    batch,
                    reply: reply_tx,
                })
                .map_err(|error| self.map_try_send_error(error))?;
        }
        reply_rx.await.map_err(|_| ShardEngineError::OwnerStopped)?
    }

    pub async fn execute(
        &self,
        op: DataCommand,
    ) -> ShardEngineResult<Result<DataResponse, DataError>> {
        self.validate_key(op.key())?;
        let (reply_tx, reply_rx) = oneshot::channel();
        {
            let _admission = self.admission.read().await;
            self.ensure_open()?;
            self.tx
                .send(Request::Execute {
                    op,
                    reply: reply_tx,
                })
                .await
                .map_err(|_| ShardEngineError::Closed)?;
        }
        reply_rx.await.map_err(|_| ShardEngineError::OwnerStopped)?
    }

    pub async fn try_execute(
        &self,
        op: DataCommand,
    ) -> ShardEngineResult<Result<DataResponse, DataError>> {
        self.validate_key(op.key())?;
        let (reply_tx, reply_rx) = oneshot::channel();
        {
            let _admission = self.admission.read().await;
            self.ensure_open()?;
            self.tx
                .try_send(Request::Execute {
                    op,
                    reply: reply_tx,
                })
                .map_err(|error| self.map_try_send_error(error))?;
        }
        reply_rx.await.map_err(|_| ShardEngineError::OwnerStopped)?
    }

    pub async fn execute_at(
        &self,
        now_ms: u64,
        token: Option<IdempotencyToken>,
        op: DataCommand,
    ) -> ShardEngineResult<Result<DataResponse, DataError>> {
        self.validate_key(op.key())?;
        let (reply_tx, reply_rx) = oneshot::channel();
        {
            let _admission = self.admission.read().await;
            self.ensure_open()?;
            self.tx
                .send(Request::ExecuteAt {
                    now_ms,
                    token,
                    op,
                    reply: reply_tx,
                })
                .await
                .map_err(|_| ShardEngineError::Closed)?;
        }
        reply_rx.await.map_err(|_| ShardEngineError::OwnerStopped)?
    }

    pub async fn try_execute_at(
        &self,
        now_ms: u64,
        token: Option<IdempotencyToken>,
        op: DataCommand,
    ) -> ShardEngineResult<Result<DataResponse, DataError>> {
        self.validate_key(op.key())?;
        let (reply_tx, reply_rx) = oneshot::channel();
        {
            let _admission = self.admission.read().await;
            self.ensure_open()?;
            self.tx
                .try_send(Request::ExecuteAt {
                    now_ms,
                    token,
                    op,
                    reply: reply_tx,
                })
                .map_err(|error| self.map_try_send_error(error))?;
        }
        reply_rx.await.map_err(|_| ShardEngineError::OwnerStopped)?
    }

    pub fn try_execute_fast_at(
        &self,
        now_ms: u64,
        token: Option<IdempotencyToken>,
        op: DataCommand,
    ) -> ShardEngineResult<Result<DataResponse, DataError>> {
        self.validate_key(op.key())?;
        self.try_execute_fast_at_verified(now_ms, token, op)
    }

    #[inline]
    pub fn try_execute_fast_at_verified(
        &self,
        now_ms: u64,
        token: Option<IdempotencyToken>,
        op: DataCommand,
    ) -> ShardEngineResult<Result<DataResponse, DataError>> {
        self.ensure_open()?;
        #[cfg(test)]
        self.check_not_paused()?;
        let _permit = self.try_acquire_fast_permit()?;
        let mut state = self.shared.lock_state();
        self.ensure_open()?;
        Ok(state.execute_at(now_ms, token, op))
    }

    #[inline]
    pub fn get_fast_v2_bytes_into_verified(
        &self,
        key: &[u8],
        out: &mut Vec<u8>,
    ) -> Option<ShardEngineResult<bool>> {
        if let Err(err) = self.ensure_open() {
            return Some(Err(err));
        }
        #[cfg(test)]
        if let Err(err) = self.check_not_paused() {
            return Some(Err(err));
        }
        let _permit = match self.try_acquire_fast_permit() {
            Ok(p) => p,
            Err(err) => return Some(Err(err)),
        };
        let state = self.shared.lock_state();
        if let Err(err) = self.ensure_open() {
            return Some(Err(err));
        }
        state.get_v2_bytes_into(key, out).map(Ok)
    }

    pub fn get_fast_into(&self, key: &[u8], out: &mut Vec<u8>) -> ShardEngineResult<bool> {
        self.validate_key(key)?;
        self.ensure_open()?;
        #[cfg(test)]
        self.check_not_paused()?;
        let _permit = self.try_acquire_fast_permit()?;
        let mut state = self.shared.lock_state();
        self.ensure_open()?;
        Ok(state.get_into(key, out))
    }

    pub fn execute_batch_fast_at(
        &self,
        now_ms: u64,
        ops: Vec<(Option<IdempotencyToken>, DataCommand)>,
    ) -> Vec<ShardEngineResult<Result<DataResponse, DataError>>> {
        if ops.is_empty() {
            return Vec::new();
        }
        let mut results = Vec::with_capacity(ops.len());
        let mut valid_indices = Vec::with_capacity(ops.len());
        let mut valid_ops = Vec::with_capacity(ops.len());
        for (idx, (token, op)) in ops.into_iter().enumerate() {
            let actual = shard_for_key(op.key());
            if actual != self.shard_id {
                results.push(Some(Err(ShardEngineError::WrongShard {
                    expected: self.shard_id,
                    actual,
                })));
            } else {
                results.push(None);
                valid_indices.push(idx);
                valid_ops.push((token, op));
            }
        }
        if valid_ops.is_empty() {
            return results
                .into_iter()
                .map(|r| r.expect("wrong shard populated"))
                .collect();
        }

        let fill_err = |results: &mut Vec<Option<ShardEngineResult<Result<DataResponse, DataError>>>>,
                        valid_indices: &[usize],
                        err: ShardEngineError| {
            for &idx in valid_indices {
                results[idx] = Some(Err(err.clone()));
            }
        };

        if let Err(err) = self.ensure_open() {
            fill_err(&mut results, &valid_indices, err);
            return results
                .into_iter()
                .map(|r| r.expect("batch error populated"))
                .collect();
        }
        #[cfg(test)]
        if let Err(err) = self.check_not_paused() {
            fill_err(&mut results, &valid_indices, err);
            return results
                .into_iter()
                .map(|r| r.expect("batch error populated"))
                .collect();
        }
        let _permit = match self.try_acquire_fast_permit() {
            Ok(permit) => permit,
            Err(err) => {
                fill_err(&mut results, &valid_indices, err);
                return results
                    .into_iter()
                    .map(|r| r.expect("batch error populated"))
                    .collect();
            }
        };

        let mut state = self.shared.lock_state();
        if let Err(err) = self.ensure_open() {
            drop(state);
            fill_err(&mut results, &valid_indices, err);
            return results
                .into_iter()
                .map(|r| r.expect("batch error populated"))
                .collect();
        }
        for (idx, (token, op)) in valid_indices.into_iter().zip(valid_ops) {
            results[idx] = Some(Ok(state.execute_at(now_ms, token, op)));
        }
        drop(state);
        results
            .into_iter()
            .map(|r| r.expect("every batch slot populated"))
            .collect()
    }

    pub async fn expire_batch(
        &self,
        as_of_ts_ms: u64,
        keys: Vec<Vec<u8>>,
    ) -> ShardEngineResult<u64> {
        for key in &keys {
            self.validate_key(key)?;
        }
        let (reply_tx, reply_rx) = oneshot::channel();
        {
            let _admission = self.admission.read().await;
            self.ensure_open()?;
            self.tx
                .send(Request::ExpireBatch {
                    as_of_ts_ms,
                    keys,
                    reply: reply_tx,
                })
                .await
                .map_err(|_| ShardEngineError::Closed)?;
        }
        reply_rx.await.map_err(|_| ShardEngineError::OwnerStopped)?
    }

    pub async fn collect_expired(
        &self,
        as_of_ts_ms: u64,
        max_batch: usize,
        rng: &mut SeededRng,
    ) -> ShardEngineResult<Vec<Vec<u8>>> {
        let (reply_tx, reply_rx) = oneshot::channel();
        {
            let _admission = self.admission.read().await;
            self.ensure_open()?;
            self.tx
                .send(Request::CollectExpired {
                    as_of_ts_ms,
                    max_batch,
                    rng: *rng,
                    reply: reply_tx,
                })
                .await
                .map_err(|_| ShardEngineError::Closed)?;
        }
        let (keys, next_rng) = reply_rx
            .await
            .map_err(|_| ShardEngineError::OwnerStopped)??;
        *rng = next_rng;
        Ok(keys)
    }

    pub async fn scan_shard_at(
        &self,
        as_of_ts_ms: u64,
        query: crate::data_plane::ShardScanQuery,
        limits: crate::data_plane::CodecLimitsV2,
    ) -> ShardEngineResult<Result<crate::data_plane::ShardScanPage, crate::data_plane::CodecError>>
    {
        let (reply_tx, reply_rx) = oneshot::channel();
        {
            let _admission = self.admission.read().await;
            self.ensure_open()?;
            self.tx
                .send(Request::ScanShardAt {
                    as_of_ts_ms,
                    query,
                    limits,
                    reply: reply_tx,
                })
                .await
                .map_err(|_| ShardEngineError::Closed)?;
        }
        reply_rx
            .await
            .map_err(|_| ShardEngineError::OwnerStopped)?
    }

    pub async fn try_scan_shard_at(
        &self,
        as_of_ts_ms: u64,
        query: crate::data_plane::ShardScanQuery,
        limits: crate::data_plane::CodecLimitsV2,
    ) -> ShardEngineResult<Result<crate::data_plane::ShardScanPage, crate::data_plane::CodecError>>
    {
        let (reply_tx, reply_rx) = oneshot::channel();
        {
            let _admission = self.admission.read().await;
            self.ensure_open()?;
            match self.tx.try_send(Request::ScanShardAt {
                as_of_ts_ms,
                query,
                limits,
                reply: reply_tx,
            }) {
                Ok(()) => {}
                Err(mpsc::error::TrySendError::Full(_)) => return Err(ShardEngineError::QueueFull),
                Err(mpsc::error::TrySendError::Closed(_)) => return Err(ShardEngineError::Closed),
            }
        }
        reply_rx
            .await
            .map_err(|_| ShardEngineError::OwnerStopped)?
    }

    pub async fn metrics(&self) -> ShardEngineResult<ShardMetrics> {
        let (reply_tx, reply_rx) = oneshot::channel();
        {
            let _admission = self.admission.read().await;
            self.ensure_open()?;
            self.tx
                .send(Request::Metrics { reply: reply_tx })
                .await
                .map_err(|_| ShardEngineError::Closed)?;
        }
        let owner = reply_rx
            .await
            .map_err(|_| ShardEngineError::OwnerStopped)??;
        let async_depth = self.queue_capacity.saturating_sub(self.tx.capacity());
        let fast_depth = self.shared.inflight_fast.load(Ordering::Relaxed);
        Ok(ShardMetrics {
            shard_id: self.shard_id,
            key_count: owner.key_count,
            logical_bytes: owner.logical_bytes,
            queue_capacity: self.queue_capacity,
            queue_depth: async_depth.saturating_add(fast_depth),
            overload_rejections: self.shared.overload_rejections.load(Ordering::Relaxed),
            applied_mutations: owner.applied_mutations,
        })
    }

    pub async fn metrics_v2(&self) -> ShardEngineResult<DataModelMetricsSnapshot> {
        let (reply_tx, reply_rx) = oneshot::channel();
        {
            let _admission = self.admission.read().await;
            self.ensure_open()?;
            self.tx
                .send(Request::MetricsV2 { reply: reply_tx })
                .await
                .map_err(|_| ShardEngineError::Closed)?;
        }
        reply_rx.await.map_err(|_| ShardEngineError::OwnerStopped)?
    }

    pub async fn state_digest(&self) -> ShardEngineResult<u64> {
        let (reply_tx, reply_rx) = oneshot::channel();
        {
            let _admission = self.admission.read().await;
            self.ensure_open()?;
            self.tx
                .send(Request::StateDigest { reply: reply_tx })
                .await
                .map_err(|_| ShardEngineError::Closed)?;
        }
        reply_rx.await.map_err(|_| ShardEngineError::OwnerStopped)?
    }

    pub async fn shutdown(&self) -> ShardEngineResult<()> {
        let admission = self.admission.write().await;
        match self.shared.lifecycle.load(Ordering::Acquire) {
            LIFE_CLOSED => return Ok(()),
            LIFE_CLOSING => {
                drop(admission);
                let result = self.join_owner().await;
                self.shared.lifecycle.store(LIFE_CLOSED, Ordering::Release);
                return result;
            }
            LIFE_OPEN => {}
            _ => unreachable!("valid lifecycle state"),
        }

        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(Request::Shutdown { reply: reply_tx })
            .await
            .map_err(|_| ShardEngineError::Closed)?;
        self.shared.lifecycle.store(LIFE_CLOSING, Ordering::Release);
        drop(admission);

        let reply_result = reply_rx.await.map_err(|_| ShardEngineError::OwnerStopped)?;
        let join_result = self.join_owner().await;
        self.shared.lifecycle.store(LIFE_CLOSED, Ordering::Release);
        reply_result?;
        join_result
    }

    #[cfg(test)]
    async fn snapshot(&self, keys: &[Vec<u8>]) -> ShardEngineResult<Vec<Option<Vec<u8>>>> {
        for key in keys {
            self.validate_key(key)?;
        }
        let (reply_tx, reply_rx) = oneshot::channel();
        {
            let _admission = self.admission.read().await;
            self.ensure_open()?;
            self.tx
                .send(Request::Snapshot {
                    keys: keys.to_vec(),
                    reply: reply_tx,
                })
                .await
                .map_err(|_| ShardEngineError::Closed)?;
        }
        reply_rx.await.map_err(|_| ShardEngineError::OwnerStopped)?
    }

    #[cfg(test)]
    async fn pause_owner(&self) -> ShardEngineResult<oneshot::Sender<()>> {
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        {
            let _admission = self.admission.read().await;
            self.ensure_open()?;
            self.tx
                .send(Request::Pause {
                    entered: entered_tx,
                    release: release_rx,
                })
                .await
                .map_err(|_| ShardEngineError::Closed)?;
        }
        entered_rx
            .await
            .map_err(|_| ShardEngineError::OwnerStopped)?;
        Ok(release_tx)
    }
}

async fn owner_loop(mut rx: mpsc::Receiver<Request>, shared: Arc<AlignedShardState>) {
    while let Some(request) = rx.recv().await {
        match request {
            Request::Get { key, reply } => {
                let value = shared.lock_state().get(&key);
                let _ = reply.send(Ok(value));
            }
            Request::Put { key, value, reply } => {
                shared.lock_state().put(key, value);
                let _ = reply.send(Ok(()));
            }
            Request::Delete { key, reply } => {
                shared.lock_state().delete(key);
                let _ = reply.send(Ok(()));
            }
            Request::Batch { batch, reply } => {
                shared.lock_state().apply_batch(batch);
                let _ = reply.send(Ok(()));
            }
            Request::Execute { op, reply } => {
                let outcome = shared.lock_state().execute(op);
                let _ = reply.send(Ok(outcome));
            }
            Request::ExecuteAt {
                now_ms,
                token,
                op,
                reply,
            } => {
                let outcome = shared.lock_state().execute_at(now_ms, token, op);
                let _ = reply.send(Ok(outcome));
            }
            Request::ExpireBatch {
                as_of_ts_ms,
                keys,
                reply,
            } => {
                let expired = shared.lock_state().expire_batch(as_of_ts_ms, &keys);
                let _ = reply.send(Ok(expired));
            }
            Request::CollectExpired {
                as_of_ts_ms,
                max_batch,
                mut rng,
                reply,
            } => {
                let keys = shared
                    .lock_state()
                    .collect_expired(as_of_ts_ms, max_batch, &mut rng);
                let _ = reply.send(Ok((keys, rng)));
            }
            Request::ScanShardAt {
                as_of_ts_ms,
                query,
                limits,
                reply,
            } => {
                let page = crate::data_plane::scan_shard_data_at(
                    &shared.lock_state().data,
                    as_of_ts_ms,
                    &query,
                    limits,
                );
                let _ = reply.send(Ok(page));
            }
            Request::Metrics { reply } => {
                let metrics = shared.lock_state().metrics();
                let _ = reply.send(Ok(metrics));
            }
            Request::MetricsV2 { reply } => {
                let metrics = shared.lock_state().metrics_v2();
                let _ = reply.send(Ok(metrics));
            }
            Request::StateDigest { reply } => {
                let digest = shared.lock_state().state_digest();
                let _ = reply.send(Ok(digest));
            }
            Request::Shutdown { reply } => {
                shared.lifecycle.store(LIFE_CLOSING, Ordering::Release);
                // Synchronize with any in-flight fast-path op before acknowledging shutdown.
                drop(shared.lock_state());
                rx.close();
                let _ = reply.send(Ok(()));
                break;
            }
            #[cfg(test)]
            Request::Snapshot { keys, reply } => {
                let values = {
                    let mut state = shared.lock_state();
                    keys.iter().map(|key| state.get(key)).collect()
                };
                let _ = reply.send(Ok(values));
            }
            #[cfg(test)]
            Request::Pause { entered, release } => {
                shared.paused.store(true, Ordering::Release);
                // Barrier: wait for any fast-path op that passed check_not_paused()
                // without holding the mutex guard across release.await.
                drop(shared.lock_state());
                let _ = entered.send(());
                let _ = release.await;
                shared.paused.store(false, Ordering::Release);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn keys_for_shard(shard: ShardId, count: usize) -> Vec<Vec<u8>> {
        let mut keys = Vec::with_capacity(count);
        for i in 0_u64..1_000_000 {
            let key = format!("shard-key-{i}").into_bytes();
            if shard_for_key(&key) == shard {
                keys.push(key);
                if keys.len() == count {
                    return keys;
                }
            }
        }
        panic!("failed to find {count} keys for shard {}", shard.as_u16());
    }

    fn key_for_different_shard(shard: ShardId) -> Vec<u8> {
        for i in 0_u64..10_000 {
            let key = format!("other-shard-key-{i}").into_bytes();
            if shard_for_key(&key) != shard {
                return key;
            }
        }
        panic!("failed to find key outside shard {}", shard.as_u16());
    }

    async fn wait_until_queue_full(engine: &ShardEngine) {
        for _ in 0..1000 {
            if engine.tx.capacity() == 0 {
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("queue did not become full");
    }

    #[test]
    fn shard_id_bounds_are_fixed_to_1024() {
        assert_eq!(ShardId::new(0).unwrap().as_u16(), 0);
        assert_eq!(ShardId::new(1023).unwrap().as_u16(), 1023);
        assert_eq!(
            ShardId::new(1024),
            Err(ShardEngineError::InvalidShard(1024))
        );
    }

    #[test]
    fn xxh3_mapping_golden_vectors_are_stable() {
        assert_eq!(shard_for_key(b"").as_u16(), 194);
        assert_eq!(shard_for_key(b"abc").as_u16(), 336);
    }

    #[test]
    fn shard_mapping_is_deterministic_and_bounded() {
        for i in 0_u64..10_000 {
            let key = format!("homekv-key-{i}").into_bytes();
            assert_eq!(shard_for_key(&key), shard_for_key(&key));
            assert!(shard_for_key(&key).as_u16() < LOGICAL_SHARD_COUNT);
        }
    }

    #[tokio::test]
    async fn owner_engine_put_get_delete_round_trip() {
        let key = b"alpha".to_vec();
        let engine = ShardEngine::spawn(shard_for_key(&key), 16);
        assert_eq!(engine.get(&key).await.unwrap(), None);
        engine.put(key.clone(), b"one".to_vec()).await.unwrap();
        assert_eq!(engine.get(&key).await.unwrap(), Some(b"one".to_vec()));
        engine.put(key.clone(), b"two".to_vec()).await.unwrap();
        assert_eq!(engine.get(&key).await.unwrap(), Some(b"two".to_vec()));
        engine.delete(key.clone()).await.unwrap();
        assert_eq!(engine.get(&key).await.unwrap(), None);
        engine.delete(key.clone()).await.unwrap();
    }

    #[tokio::test]
    async fn engine_rejects_keys_owned_by_another_shard() {
        let key = b"owned-key".to_vec();
        let shard = shard_for_key(&key);
        let engine = ShardEngine::spawn(shard, 8);
        let other = key_for_different_shard(shard);
        assert!(matches!(
            engine.put(other, b"v".to_vec()).await,
            Err(ShardEngineError::WrongShard { .. })
        ));
    }

    #[test]
    fn batch_constructor_rejects_empty_and_cross_shard_commands() {
        let key = b"batch-key".to_vec();
        let shard = shard_for_key(&key);
        assert_eq!(
            ShardBatch::new(shard, Vec::new()),
            Err(ShardEngineError::EmptyBatch)
        );
        let other = key_for_different_shard(shard);
        assert!(matches!(
            ShardBatch::new(
                shard,
                vec![Mutation::Put {
                    key: other,
                    value: b"v".to_vec(),
                }],
            ),
            Err(ShardEngineError::CrossShardBatch { .. })
        ));
    }

    #[tokio::test]
    async fn concurrent_snapshots_never_see_partial_batch() {
        let seed = b"visibility-seed".to_vec();
        let shard = shard_for_key(&seed);
        let keys = keys_for_shard(shard, 4);
        let engine = ShardEngine::spawn(shard, 64);
        let start = ShardBatch::new(
            shard,
            keys.iter()
                .cloned()
                .map(|key| Mutation::Put {
                    key,
                    value: b"a".to_vec(),
                })
                .collect(),
        )
        .unwrap();
        engine.apply_batch(start).await.unwrap();

        let writer = {
            let engine = engine.clone();
            let keys = keys.clone();
            tokio::spawn(async move {
                for round in 0..200 {
                    let value = if round % 2 == 0 { b"b" } else { b"a" };
                    let batch = ShardBatch::new(
                        shard,
                        keys.iter()
                            .cloned()
                            .map(|key| Mutation::Put {
                                key,
                                value: value.to_vec(),
                            })
                            .collect(),
                    )
                    .unwrap();
                    engine.apply_batch(batch).await.unwrap();
                }
            })
        };
        let reader = {
            let engine = engine.clone();
            let keys = keys.clone();
            tokio::spawn(async move {
                for _ in 0..500 {
                    let snapshot = engine.snapshot(&keys).await.unwrap();
                    let first = snapshot[0].clone();
                    assert!(snapshot.iter().all(|value| *value == first));
                }
            })
        };
        writer.await.unwrap();
        reader.await.unwrap();
    }

    #[tokio::test]
    async fn logical_memory_accounting_tracks_replacements_deletes_and_batches() {
        let seed = b"metrics-seed".to_vec();
        let shard = shard_for_key(&seed);
        let keys = keys_for_shard(shard, 3);
        let engine = ShardEngine::spawn(shard, 16);
        let a = keys[0].clone();
        let b = keys[1].clone();
        let absent = keys[2].clone();
        engine.put(a.clone(), b"123".to_vec()).await.unwrap();
        assert_eq!(engine.metrics().await.unwrap().logical_bytes, a.len() + 3);
        engine.put(a.clone(), b"12345".to_vec()).await.unwrap();
        engine.delete(absent).await.unwrap();
        let batch = ShardBatch::new(
            shard,
            vec![
                Mutation::Put {
                    key: b.clone(),
                    value: b"x".to_vec(),
                },
                Mutation::Put {
                    key: b.clone(),
                    value: b"longer".to_vec(),
                },
                Mutation::Delete { key: a },
            ],
        )
        .unwrap();
        engine.apply_batch(batch).await.unwrap();
        let metrics = engine.metrics().await.unwrap();
        assert_eq!(metrics.key_count, 1);
        assert_eq!(metrics.logical_bytes, b.len() + b"longer".len());
        assert_eq!(metrics.applied_mutations, 6);
        assert_eq!(metrics.overload_rejections, 0);
    }

    #[tokio::test]
    async fn try_admission_reports_queue_full_and_counts_rejection() {
        let seed = b"overload-seed".to_vec();
        let shard = shard_for_key(&seed);
        let keys = keys_for_shard(shard, 2);
        let engine = ShardEngine::spawn(shard, 1);
        let release = engine.pause_owner().await.unwrap();

        let queued = {
            let engine = engine.clone();
            let key = keys[0].clone();
            tokio::spawn(async move { engine.try_put(key, b"accepted".to_vec()).await })
        };
        wait_until_queue_full(&engine).await;
        assert_eq!(
            engine.try_put(keys[1].clone(), b"rejected".to_vec()).await,
            Err(ShardEngineError::QueueFull)
        );
        release.send(()).unwrap();
        queued.await.unwrap().unwrap();
        assert_eq!(engine.metrics().await.unwrap().overload_rejections, 1);
    }

    #[tokio::test]
    async fn cancellation_before_admission_does_not_apply_mutation() {
        let seed = b"cancel-before".to_vec();
        let shard = shard_for_key(&seed);
        let keys = keys_for_shard(shard, 2);
        let engine = ShardEngine::spawn(shard, 1);
        let release = engine.pause_owner().await.unwrap();

        let accepted = {
            let engine = engine.clone();
            let key = keys[0].clone();
            tokio::spawn(async move { engine.try_put(key, b"first".to_vec()).await })
        };
        wait_until_queue_full(&engine).await;
        let waiting = {
            let engine = engine.clone();
            let key = keys[1].clone();
            tokio::spawn(async move { engine.put(key, b"must-not-apply".to_vec()).await })
        };
        tokio::task::yield_now().await;
        waiting.abort();
        let _ = waiting.await;
        release.send(()).unwrap();
        accepted.await.unwrap().unwrap();
        assert_eq!(engine.get(&keys[1]).await.unwrap(), None);
    }

    #[tokio::test]
    async fn cancellation_after_admission_still_applies_exactly_once() {
        let seed = b"cancel-after".to_vec();
        let shard = shard_for_key(&seed);
        let key = keys_for_shard(shard, 1).remove(0);
        let engine = ShardEngine::spawn(shard, 2);
        let release = engine.pause_owner().await.unwrap();

        let accepted = {
            let engine = engine.clone();
            let key = key.clone();
            tokio::spawn(async move { engine.try_put(key, b"committed".to_vec()).await })
        };
        for _ in 0..1000 {
            if engine.tx.capacity() == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
        accepted.abort();
        let _ = accepted.await;
        release.send(()).unwrap();
        assert_eq!(engine.get(&key).await.unwrap(), Some(b"committed".to_vec()));
        assert_eq!(engine.metrics().await.unwrap().applied_mutations, 1);
    }

    #[tokio::test]
    async fn shutdown_drains_accepted_work_and_rejects_new_admission() {
        let seed = b"shutdown-seed".to_vec();
        let shard = shard_for_key(&seed);
        let key = keys_for_shard(shard, 1).remove(0);
        let engine = ShardEngine::spawn(shard, 1);
        let release = engine.pause_owner().await.unwrap();

        let accepted = {
            let engine = engine.clone();
            let key = key.clone();
            tokio::spawn(async move { engine.try_put(key, b"drained".to_vec()).await })
        };
        wait_until_queue_full(&engine).await;
        let shutdown = {
            let engine = engine.clone();
            tokio::spawn(async move { engine.shutdown().await })
        };
        tokio::task::yield_now().await;
        release.send(()).unwrap();
        accepted.await.unwrap().unwrap();
        shutdown.await.unwrap().unwrap();
        assert_eq!(engine.get(&key).await, Err(ShardEngineError::Closed));
        assert_eq!(engine.try_get(&key).await, Err(ShardEngineError::Closed));
        engine.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn independent_shards_do_not_share_state() {
        let left_key = b"left-key".to_vec();
        let left_shard = shard_for_key(&left_key);
        let right_key = key_for_different_shard(left_shard);
        let right_shard = shard_for_key(&right_key);
        let left = ShardEngine::spawn(left_shard, 8);
        let right = ShardEngine::spawn(right_shard, 8);
        left.put(left_key.clone(), b"left".to_vec()).await.unwrap();
        right
            .put(right_key.clone(), b"right".to_vec())
            .await
            .unwrap();
        assert_eq!(left.get(&left_key).await.unwrap(), Some(b"left".to_vec()));
        assert_eq!(
            right.get(&right_key).await.unwrap(),
            Some(b"right".to_vec())
        );
    }

    #[test]
    fn mutation_representation_is_deterministic_data() {
        let a = Mutation::Put {
            key: b"k".to_vec(),
            value: b"v".to_vec(),
        };
        let b = Mutation::Put {
            key: b"k".to_vec(),
            value: b"v".to_vec(),
        };
        assert_eq!(a, b);
    }

    #[test]
    fn aligned_shard_state_is_cache_line_aligned() {
        assert!(std::mem::align_of::<AlignedShardState>() >= 64);
    }

    #[tokio::test]
    async fn fast_path_execute_get_into_batch_and_parity_with_async() {
        use crate::data_model::{SetCondition, TtlSpec};

        let seed = b"fast-parity-seed".to_vec();
        let shard = shard_for_key(&seed);
        let keys = keys_for_shard(shard, 2);
        let other = key_for_different_shard(shard);
        let engine = ShardEngine::spawn(shard, 8);

        let set_cmd = |k: Vec<u8>, v: Vec<u8>| DataCommand::Set {
            key: k,
            value: v,
            condition: SetCondition::Always,
            ttl: TtlSpec::Clear,
            return_prev: false,
        };
        let token = Some(IdempotencyToken {
            client_id: 7,
            seq_no: 1,
        });

        let first = engine
            .try_execute_fast_at(100, token, set_cmd(keys[0].clone(), b"fast".to_vec()))
            .unwrap()
            .unwrap();
        let replay = engine
            .try_execute_fast_at(101, token, set_cmd(keys[0].clone(), b"fast".to_vec()))
            .unwrap()
            .unwrap();
        assert_eq!(first, replay);
        assert_eq!(engine.metrics().await.unwrap().applied_mutations, 1);

        // Async read sees fast write.
        assert_eq!(engine.get(&keys[0]).await.unwrap(), Some(b"fast".to_vec()));

        // Fast read reuses caller scratch buffer and clears on miss.
        let mut scratch = Vec::with_capacity(64);
        scratch.extend_from_slice(b"junk");
        assert!(engine.get_fast_into(&keys[0], &mut scratch).unwrap());
        assert_eq!(scratch, b"fast");
        assert!(!engine.get_fast_into(&keys[1], &mut scratch).unwrap());
        assert!(scratch.is_empty());

        // Async write visible to fast read.
        engine.put(keys[1].clone(), b"async".to_vec()).await.unwrap();
        assert!(engine.get_fast_into(&keys[1], &mut scratch).unwrap());
        assert_eq!(scratch, b"async");

        // Batch executes valid ops under a single lock and flags wrong-shard slots.
        let batch_out = engine.execute_batch_fast_at(
            200,
            vec![
                (None, set_cmd(other, b"nope".to_vec())),
                (None, set_cmd(keys[0].clone(), b"updated".to_vec())),
                (None, DataCommand::Get { key: keys[0].clone() }),
            ],
        );
        assert!(matches!(batch_out[0], Err(ShardEngineError::WrongShard { .. })));
        assert!(matches!(batch_out[1], Ok(Ok(DataResponse::Mutation(_)))));
        assert_eq!(
            batch_out[2],
            Ok(Ok(DataResponse::OptBytes(Some(b"updated".to_vec()))))
        );
        engine.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn fast_path_respects_pause_queue_full_and_closed() {
        use crate::data_model::{SetCondition, TtlSpec};

        let seed = b"fast-gates-seed".to_vec();
        let shard = shard_for_key(&seed);
        let key = keys_for_shard(shard, 1).remove(0);
        let engine = ShardEngine::spawn(shard, 1);
        let mut scratch = Vec::new();
        let set_op = || DataCommand::Set {
            key: key.clone(),
            value: b"v".to_vec(),
            condition: SetCondition::Always,
            ttl: TtlSpec::Clear,
            return_prev: false,
        };

        // Pause gate blocks fast path without mutating state.
        let release = engine.pause_owner().await.unwrap();
        assert_eq!(
            engine.try_execute_fast_at(10, None, set_op()),
            Err(ShardEngineError::QueueFull)
        );
        assert_eq!(
            engine.get_fast_into(&key, &mut scratch),
            Err(ShardEngineError::QueueFull)
        );
        let paused_batch = engine.execute_batch_fast_at(10, vec![(None, set_op())]);
        assert_eq!(paused_batch, vec![Err(ShardEngineError::QueueFull)]);
        release.send(()).unwrap();
        for _ in 0..1000 {
            if !engine.shared.paused.load(Ordering::Acquire) {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(!engine.shared.paused.load(Ordering::Acquire));
        assert_eq!(engine.get(&key).await.unwrap(), None);
        assert_eq!(engine.metrics().await.unwrap().overload_rejections, 3);

        // Saturated fast-path inflight counter reports QueueFull atomically.
        let held = engine.try_acquire_fast_permit().unwrap();
        assert_eq!(
            engine.try_execute_fast_at(20, None, set_op()),
            Err(ShardEngineError::QueueFull)
        );
        drop(held);
        assert!(engine.try_execute_fast_at(20, None, set_op()).is_ok());

        // Shutdown closes fast-path methods cleanly.
        engine.shutdown().await.unwrap();
        assert_eq!(
            engine.try_execute_fast_at(30, None, set_op()),
            Err(ShardEngineError::Closed)
        );
        assert_eq!(
            engine.get_fast_into(&key, &mut scratch),
            Err(ShardEngineError::Closed)
        );
        assert_eq!(
            engine.execute_batch_fast_at(30, vec![(None, set_op())]),
            vec![Err(ShardEngineError::Closed)]
        );
    }
}
