use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::io;
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock, Weak};
use std::time::Duration;

use async_trait::async_trait;
use serde_derive::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot, Mutex as AsyncMutex, Notify, OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinHandle;

use crate::data_model::{
    BytesMetaView, Clock, DataCommand, DataError, DataResponse, DataValue, DeleteCondition,
    EntryRecord, IdempotencySession, IdempotencyToken, MutationResult, ScoreBound, SeededRng,
    SetCondition, SimClock, SystemClock, TotalF64, TtlSpec, ValueType, ZAddOptions,
};
use crate::data_plane::{
    decode_prefix_versioned, decode_response_v2, encode_request_v2, CodecError, CodecLimitsV2,
    FrameKind, Request, RequestPayloadV2, RequestV2, ResponsePayloadV2, ResponseV2, Status,
    TopologySnapshot, FRAME_PREFIX_LEN, VERSION_V1, VERSION_V2,
};
use crate::data_plane_runtime::{
    serve_stream_v2_with_metrics, DataPlaneV2Metrics, HandlerResponse, HandlerResponseV2,
    RequestHandlerV2, RuntimeLimits,
};
use crate::placement::PlacementEpoch;
use crate::raft::RaftNodeId;
use crate::routing::RouteRedirect;
use crate::storage::{shard_for_key, LOGICAL_SHARD_COUNT};

pub const DEFAULT_CLIENT_RNG_SEED: u64 = 0x484B_5632_5344_4B31;
const CLIENT_ID_DERIVE_MASK: u64 = 0x434C_4945_4E54_4944;
const SIM_DUPLEX_BUFFER_BYTES: usize = 256 * 1024;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
pub enum IdempotencyMode {
    #[default]
    DefaultNonIdempotent,
    AllWrites,
    Disabled,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub struct RetryPolicy {
    pub max_attempts: usize,
    pub base_backoff_ms: u64,
    pub max_backoff_ms: u64,
    pub per_attempt_timeout_ms: u64,
    pub request_timeout_ms: u64,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 6,
            base_backoff_ms: 10,
            max_backoff_ms: 250,
            per_attempt_timeout_ms: 2_000,
            request_timeout_ms: 5_000,
        }
    }
}

impl RetryPolicy {
    pub fn validate(self) -> Result<Self, ClientError> {
        if self.max_attempts == 0 {
            return Err(ClientError::InvalidConfig(
                "retry_policy.max_attempts must be >= 1".into(),
            ));
        }
        if self.base_backoff_ms > self.max_backoff_ms {
            return Err(ClientError::InvalidConfig(
                "retry_policy.base_backoff_ms must not exceed max_backoff_ms".into(),
            ));
        }
        if self.per_attempt_timeout_ms == 0 {
            return Err(ClientError::InvalidConfig(
                "retry_policy.per_attempt_timeout_ms must be > 0".into(),
            ));
        }
        if self.request_timeout_ms == 0 {
            return Err(ClientError::InvalidConfig(
                "retry_policy.request_timeout_ms must be > 0".into(),
            ));
        }
        Ok(self)
    }

    fn backoff_ms_for_retry(&self, attempt: usize, rng: &mut SeededRng) -> u64 {
        let shift = attempt.saturating_sub(1).min(20) as u32;
        let cap = self
            .base_backoff_ms
            .saturating_mul(1u64 << shift)
            .min(self.max_backoff_ms);
        if cap == 0 {
            return 0;
        }
        let half = cap / 2;
        let span = cap.saturating_sub(half).saturating_add(1);
        let bound = usize::try_from(span).unwrap_or(usize::MAX).max(1);
        half.saturating_add(rng.gen_range(bound) as u64).min(cap)
    }
}

#[derive(Clone)]
pub struct ClientConfig {
    pub seed_endpoints: Vec<String>,
    pub client_id: Option<u64>,
    pub initial_seq_no: u64,
    pub rng_seed: u64,
    pub clock: Arc<dyn Clock>,
    pub idempotency_mode: IdempotencyMode,
    pub retry_policy: RetryPolicy,
    pub codec_limits: CodecLimitsV2,
    pub max_in_flight_per_conn: usize,
    pub connect_timeout_ms: u64,
}

impl fmt::Debug for ClientConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientConfig")
            .field("seed_endpoints", &self.seed_endpoints)
            .field("client_id", &self.client_id)
            .field("initial_seq_no", &self.initial_seq_no)
            .field("rng_seed", &self.rng_seed)
            .field("clock_now_ms", &self.clock.now_ms())
            .field("idempotency_mode", &self.idempotency_mode)
            .field("retry_policy", &self.retry_policy)
            .field("codec_limits", &self.codec_limits)
            .field("max_in_flight_per_conn", &self.max_in_flight_per_conn)
            .field("connect_timeout_ms", &self.connect_timeout_ms)
            .finish()
    }
}

impl ClientConfig {
    pub fn new(seed_endpoints: Vec<String>) -> Self {
        Self {
            seed_endpoints,
            client_id: None,
            initial_seq_no: 1,
            rng_seed: DEFAULT_CLIENT_RNG_SEED,
            clock: Arc::new(SystemClock),
            idempotency_mode: IdempotencyMode::DefaultNonIdempotent,
            retry_policy: RetryPolicy::default(),
            codec_limits: CodecLimitsV2::default(),
            max_in_flight_per_conn: 256,
            connect_timeout_ms: 1_000,
        }
    }

    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }

    pub fn with_rng_seed(mut self, rng_seed: u64) -> Self {
        self.rng_seed = rng_seed;
        self
    }

    pub fn with_client_id(mut self, client_id: u64) -> Self {
        self.client_id = Some(client_id);
        self
    }

    pub fn with_initial_seq_no(mut self, initial_seq_no: u64) -> Self {
        self.initial_seq_no = initial_seq_no;
        self
    }

    pub fn with_idempotency_mode(mut self, idempotency_mode: IdempotencyMode) -> Self {
        self.idempotency_mode = idempotency_mode;
        self
    }

    pub fn with_retry_policy(mut self, retry_policy: RetryPolicy) -> Self {
        self.retry_policy = retry_policy;
        self
    }

    pub fn with_codec_limits(mut self, codec_limits: CodecLimitsV2) -> Self {
        self.codec_limits = codec_limits;
        self
    }

    pub fn with_max_in_flight_per_conn(mut self, max_in_flight_per_conn: usize) -> Self {
        self.max_in_flight_per_conn = max_in_flight_per_conn;
        self
    }

    pub fn with_connect_timeout_ms(mut self, connect_timeout_ms: u64) -> Self {
        self.connect_timeout_ms = connect_timeout_ms;
        self
    }

    pub fn validate(&self) -> Result<(), ClientError> {
        if self.seed_endpoints.is_empty() {
            return Err(ClientError::InvalidConfig(
                "seed_endpoints must not be empty".into(),
            ));
        }
        if self
            .seed_endpoints
            .iter()
            .any(|endpoint| endpoint.trim().is_empty())
        {
            return Err(ClientError::InvalidConfig(
                "seed_endpoints must not contain empty endpoints".into(),
            ));
        }
        if self.max_in_flight_per_conn == 0 {
            return Err(ClientError::InvalidConfig(
                "max_in_flight_per_conn must be > 0".into(),
            ));
        }
        if self.connect_timeout_ms == 0 {
            return Err(ClientError::InvalidConfig(
                "connect_timeout_ms must be > 0".into(),
            ));
        }
        self.retry_policy.validate()?;
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ClientError {
    Data(DataError),
    Protocol(Status),
    AmbiguousOutcome,
    Timeout,
    Transport(String),
    Codec(CodecError),
    Decode(String),
    InvalidConfig(String),
    RetriesExhausted {
        attempts: usize,
        last_error: Box<ClientError>,
    },
}

impl fmt::Display for ClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Data(err) => write!(f, "data error: {err}"),
            Self::Protocol(status) => write!(f, "protocol status error: {status:?}"),
            Self::AmbiguousOutcome => write!(
                f,
                "ambiguous write outcome after post-send transport failure without idempotency token"
            ),
            Self::Timeout => write!(f, "client request timed out"),
            Self::Transport(msg) => write!(f, "transport error: {msg}"),
            Self::Codec(err) => write!(f, "codec error: {err}"),
            Self::Decode(msg) => write!(f, "decode error: {msg}"),
            Self::InvalidConfig(msg) => write!(f, "invalid client config: {msg}"),
            Self::RetriesExhausted {
                attempts,
                last_error,
            } => write!(f, "retries exhausted after {attempts} attempts: {last_error}"),
        }
    }
}

impl std::error::Error for ClientError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Data(err) => Some(err),
            Self::Codec(err) => Some(err),
            Self::RetriesExhausted { last_error, .. } => Some(last_error.as_ref()),
            _ => None,
        }
    }
}

impl From<DataError> for ClientError {
    fn from(value: DataError) -> Self {
        Self::Data(value)
    }
}

impl From<CodecError> for ClientError {
    fn from(value: CodecError) -> Self {
        Self::Codec(value)
    }
}

pub trait AsyncTransportStream: AsyncRead + AsyncWrite + Unpin + Send + 'static {}

impl<T: AsyncRead + AsyncWrite + Unpin + Send + 'static> AsyncTransportStream for T {}

pub type BoxedTransportStream = Box<dyn AsyncTransportStream>;

#[async_trait]
pub trait ClientTransport: Send + Sync + 'static {
    /// Allocate an independent session when no nonzero ID was configured.
    /// Deterministic transports can override this at the simulation boundary.
    fn allocate_client_id(&self) -> Result<u64, ClientError> {
        TcpClientTransport::random_client_id()
    }

    async fn connect(&self, endpoint: &str) -> Result<BoxedTransportStream, io::Error>;
    async fn sleep_ms(&self, duration_ms: u64);
    async fn wait_timeout_ms(&self, duration_ms: u64);
}

#[derive(Clone, Copy, Debug, Default)]
pub struct TcpClientTransport;

impl TcpClientTransport {
    fn random_client_id() -> Result<u64, ClientError> {
        use rand::{rngs::OsRng, RngCore};
        loop {
            let mut bytes = [0; 8];
            OsRng.try_fill_bytes(&mut bytes).map_err(|err| {
                ClientError::Transport(format!("could not allocate client ID: {err}"))
            })?;
            let id = u64::from_ne_bytes(bytes);
            if id != 0 {
                return Ok(id);
            }
        }
    }
}

#[async_trait]
impl ClientTransport for TcpClientTransport {
    async fn connect(&self, endpoint: &str) -> Result<BoxedTransportStream, io::Error> {
        let stream = tokio::net::TcpStream::connect(endpoint).await?;
        stream.set_nodelay(true)?;
        Ok(Box::new(stream))
    }

    async fn sleep_ms(&self, duration_ms: u64) {
        if duration_ms > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(duration_ms)).await;
        }
    }

    async fn wait_timeout_ms(&self, duration_ms: u64) {
        tokio::time::sleep(std::time::Duration::from_millis(duration_ms)).await;
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SimFault {
    DropRequestAndReset,
    DropRequestAndTimeout { advance_ms: u64 },
    DropResponseAndReset,
    DropResponseAndTimeout { advance_ms: u64 },
    TruncateResponseAndReset { keep_bytes: usize },
}

impl SimFault {
    fn is_request_phase(self) -> bool {
        matches!(
            self,
            Self::DropRequestAndReset | Self::DropRequestAndTimeout { .. }
        )
    }

    fn is_response_phase(self) -> bool {
        !self.is_request_phase()
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct SimFaultProfile {
    pub drop_request_reset_bps: u16,
    pub drop_request_timeout_bps: u16,
    pub drop_response_reset_bps: u16,
    pub drop_response_timeout_bps: u16,
    pub truncate_response_reset_bps: u16,
    pub timeout_advance_ms: u64,
    pub truncate_keep_bytes: usize,
    pub data_only: bool,
}

#[derive(Clone, Copy, Debug)]
struct SimFaultRule {
    data_only: bool,
    fault: SimFault,
}

struct ErasedRequestHandlerV2(Arc<dyn RequestHandlerV2>);

#[async_trait]
impl RequestHandlerV2 for ErasedRequestHandlerV2 {
    async fn handle_v2(&self, request: RequestV2) -> HandlerResponseV2 {
        self.0.handle_v2(request).await
    }

    async fn handle_v1(&self, request: Request) -> HandlerResponse {
        self.0.handle_v1(request).await
    }
}

struct SimLinkControl {
    aborted: AtomicBool,
    notify: Notify,
}

impl SimLinkControl {
    fn new() -> Self {
        Self {
            aborted: AtomicBool::new(false),
            notify: Notify::new(),
        }
    }

    fn abort(&self) {
        if !self.aborted.swap(true, Ordering::SeqCst) {
            self.notify.notify_waiters();
        }
    }

    fn is_aborted(&self) -> bool {
        self.aborted.load(Ordering::Acquire)
    }

    async fn wait_aborted(&self) {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.is_aborted() {
                return;
            }
            notified.await;
        }
    }
}

struct SimEndpointEntry {
    handler: Arc<dyn RequestHandlerV2>,
    codec_limits: CodecLimitsV2,
    runtime_limits: RuntimeLimits,
    metrics: Arc<DataPlaneV2Metrics>,
    partitioned: bool,
    faults: VecDeque<SimFaultRule>,
    fault_profile: Option<SimFaultProfile>,
    active_links: Vec<Arc<SimLinkControl>>,
    connect_count: u64,
}

struct SimTransportInner {
    clock: Arc<SimClock>,
    clock_notify: Notify,
    session_rng: Mutex<SeededRng>,
    rng: Mutex<SeededRng>,
    latency_ms: AtomicU64,
    max_jitter_ms: AtomicU64,
    endpoints: Mutex<BTreeMap<String, SimEndpointEntry>>,
}

#[derive(Clone)]
pub struct SimClientTransport {
    inner: Arc<SimTransportInner>,
}

impl SimClientTransport {
    pub fn new(clock: Arc<SimClock>, rng_seed: u64) -> Self {
        Self {
            inner: Arc::new(SimTransportInner {
                clock,
                clock_notify: Notify::new(),
                session_rng: Mutex::new(SeededRng::new(rng_seed ^ CLIENT_ID_DERIVE_MASK)),
                rng: Mutex::new(SeededRng::new(rng_seed)),
                latency_ms: AtomicU64::new(0),
                max_jitter_ms: AtomicU64::new(0),
                endpoints: Mutex::new(BTreeMap::new()),
            }),
        }
    }

    pub fn with_latency(self, latency_ms: u64, max_jitter_ms: u64) -> Self {
        self.set_latency(latency_ms, max_jitter_ms);
        self
    }

    pub fn set_latency(&self, latency_ms: u64, max_jitter_ms: u64) {
        self.inner.latency_ms.store(latency_ms, Ordering::Relaxed);
        self.inner
            .max_jitter_ms
            .store(max_jitter_ms, Ordering::Relaxed);
    }

    pub fn clock(&self) -> &Arc<SimClock> {
        &self.inner.clock
    }

    pub fn register_endpoint(
        &self,
        endpoint: impl Into<String>,
        handler: Arc<dyn RequestHandlerV2>,
    ) {
        self.register_endpoint_with_limits(
            endpoint,
            handler,
            CodecLimitsV2::default(),
            RuntimeLimits::default(),
            Arc::new(DataPlaneV2Metrics::default()),
        );
    }

    pub fn register_endpoint_with_limits(
        &self,
        endpoint: impl Into<String>,
        handler: Arc<dyn RequestHandlerV2>,
        codec_limits: CodecLimitsV2,
        runtime_limits: RuntimeLimits,
        metrics: Arc<DataPlaneV2Metrics>,
    ) {
        let endpoint = endpoint.into();
        let mut endpoints = self
            .inner
            .endpoints
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        endpoints.insert(
            endpoint,
            SimEndpointEntry {
                handler,
                codec_limits,
                runtime_limits,
                metrics,
                partitioned: false,
                faults: VecDeque::new(),
                fault_profile: None,
                active_links: Vec::new(),
                connect_count: 0,
            },
        );
    }

    pub fn endpoint_metrics(&self, endpoint: &str) -> Option<Arc<DataPlaneV2Metrics>> {
        let endpoints = self
            .inner
            .endpoints
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        endpoints.get(endpoint).map(|entry| entry.metrics.clone())
    }

    pub fn connect_count(&self, endpoint: &str) -> u64 {
        let endpoints = self
            .inner
            .endpoints
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        endpoints
            .get(endpoint)
            .map(|entry| entry.connect_count)
            .unwrap_or(0)
    }

    pub fn partition_endpoint(&self, endpoint: &str, partitioned: bool) {
        let links_to_abort = {
            let mut endpoints = self
                .inner
                .endpoints
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = endpoints.get_mut(endpoint) {
                entry.partitioned = partitioned;
                if partitioned {
                    std::mem::take(&mut entry.active_links)
                } else {
                    Vec::new()
                }
            } else {
                Vec::new()
            }
        };
        for link in links_to_abort {
            link.abort();
        }
    }

    pub fn reset_endpoint_connections(&self, endpoint: &str) {
        let links_to_abort = {
            let mut endpoints = self
                .inner
                .endpoints
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            endpoints
                .get_mut(endpoint)
                .map(|entry| std::mem::take(&mut entry.active_links))
                .unwrap_or_default()
        };
        for link in links_to_abort {
            link.abort();
        }
    }

    pub fn queue_fault(&self, endpoint: impl Into<String>, fault: SimFault) {
        let endpoint = endpoint.into();
        let mut endpoints = self
            .inner
            .endpoints
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = endpoints.get_mut(&endpoint) {
            entry.faults.push_back(SimFaultRule {
                data_only: false,
                fault,
            });
        }
    }

    pub fn queue_data_fault(&self, endpoint: impl Into<String>, fault: SimFault) {
        let endpoint = endpoint.into();
        let mut endpoints = self
            .inner
            .endpoints
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = endpoints.get_mut(&endpoint) {
            entry.faults.push_back(SimFaultRule {
                data_only: true,
                fault,
            });
        }
    }

    pub fn queue_faults(
        &self,
        endpoint: impl Into<String>,
        faults: impl IntoIterator<Item = SimFault>,
    ) {
        let endpoint = endpoint.into();
        let mut endpoints = self
            .inner
            .endpoints
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = endpoints.get_mut(&endpoint) {
            for fault in faults {
                entry.faults.push_back(SimFaultRule {
                    data_only: false,
                    fault,
                });
            }
        }
    }

    pub fn clear_faults(&self, endpoint: &str) {
        let mut endpoints = self
            .inner
            .endpoints
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = endpoints.get_mut(endpoint) {
            entry.faults.clear();
            entry.fault_profile = None;
        }
    }

    pub fn set_fault_profile(&self, endpoint: impl Into<String>, profile: Option<SimFaultProfile>) {
        let endpoint = endpoint.into();
        let mut endpoints = self
            .inner
            .endpoints
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = endpoints.get_mut(&endpoint) {
            entry.fault_profile = profile;
        }
    }

    pub fn advance_clock_ms(&self, ms: u64) -> u64 {
        let next = self.inner.clock.advance_ms(ms);
        self.inner.clock_notify.notify_waiters();
        next
    }

    fn is_partitioned(&self, endpoint: &str) -> bool {
        let endpoints = self
            .inner
            .endpoints
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        endpoints
            .get(endpoint)
            .is_none_or(|entry| entry.partitioned)
    }

    fn sample_one_way_delay(&self) -> u64 {
        let base = self.inner.latency_ms.load(Ordering::Relaxed);
        let jitter_cap = self.inner.max_jitter_ms.load(Ordering::Relaxed);
        if jitter_cap == 0 {
            return base;
        }
        let mut rng = self.inner.rng.lock().unwrap_or_else(|e| e.into_inner());
        let bound = usize::try_from(jitter_cap.saturating_add(1))
            .unwrap_or(usize::MAX)
            .max(1);
        base.saturating_add(rng.gen_range(bound) as u64)
    }

    fn pop_request_fault(&self, endpoint: &str, is_data: bool) -> Option<SimFault> {
        let profile = {
            let mut endpoints = self
                .inner
                .endpoints
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let entry = endpoints.get_mut(endpoint)?;
            if let Some(front) = entry.faults.front().copied() {
                if front.fault.is_request_phase() && (!front.data_only || is_data) {
                    entry.faults.pop_front();
                    return Some(front.fault);
                }
            }
            entry.fault_profile
        };

        let profile = profile?;
        if profile.data_only && !is_data {
            return None;
        }
        let total =
            u32::from(profile.drop_request_reset_bps) + u32::from(profile.drop_request_timeout_bps);
        if total == 0 {
            return None;
        }
        let roll = {
            let mut rng = self.inner.rng.lock().unwrap_or_else(|e| e.into_inner());
            rng.gen_range(10_000) as u32
        };
        if roll < u32::from(profile.drop_request_reset_bps) {
            Some(SimFault::DropRequestAndReset)
        } else if roll < total {
            Some(SimFault::DropRequestAndTimeout {
                advance_ms: profile.timeout_advance_ms,
            })
        } else {
            None
        }
    }

    fn pop_response_fault(&self, endpoint: &str, is_data: bool) -> Option<SimFault> {
        let profile = {
            let mut endpoints = self
                .inner
                .endpoints
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let entry = endpoints.get_mut(endpoint)?;
            if let Some(front) = entry.faults.front().copied() {
                if front.fault.is_response_phase() && (!front.data_only || is_data) {
                    entry.faults.pop_front();
                    return Some(front.fault);
                }
            }
            entry.fault_profile
        };

        let profile = profile?;
        if profile.data_only && !is_data {
            return None;
        }
        let r1 = u32::from(profile.drop_response_reset_bps);
        let r2 = r1 + u32::from(profile.drop_response_timeout_bps);
        let r3 = r2 + u32::from(profile.truncate_response_reset_bps);
        if r3 == 0 {
            return None;
        }
        let roll = {
            let mut rng = self.inner.rng.lock().unwrap_or_else(|e| e.into_inner());
            rng.gen_range(10_000) as u32
        };
        if roll < r1 {
            Some(SimFault::DropResponseAndReset)
        } else if roll < r2 {
            Some(SimFault::DropResponseAndTimeout {
                advance_ms: profile.timeout_advance_ms,
            })
        } else if roll < r3 {
            Some(SimFault::TruncateResponseAndReset {
                keep_bytes: profile.truncate_keep_bytes,
            })
        } else {
            None
        }
    }
}

#[async_trait]
impl ClientTransport for SimClientTransport {
    fn allocate_client_id(&self) -> Result<u64, ClientError> {
        // Independent of retry jitter and of the simulated fault schedule.
        let mut rng = self
            .inner
            .session_rng
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        loop {
            let id = rng.next_u64();
            if id != 0 {
                return Ok(id);
            }
        }
    }

    async fn connect(&self, endpoint: &str) -> Result<BoxedTransportStream, io::Error> {
        let (handler, codec_limits, runtime_limits, metrics, link) = {
            let mut endpoints = self
                .inner
                .endpoints
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let Some(entry) = endpoints.get_mut(endpoint) else {
                return Err(io::Error::new(
                    io::ErrorKind::ConnectionRefused,
                    format!("unknown simulated endpoint: {endpoint}"),
                ));
            };
            if entry.partitioned {
                return Err(io::Error::new(
                    io::ErrorKind::ConnectionRefused,
                    format!("simulated endpoint {endpoint} is partitioned"),
                ));
            }
            entry.connect_count = entry.connect_count.saturating_add(1);
            entry.active_links.retain(|l| !l.is_aborted());
            let link = Arc::new(SimLinkControl::new());
            entry.active_links.push(link.clone());
            (
                entry.handler.clone(),
                entry.codec_limits,
                entry.runtime_limits,
                entry.metrics.clone(),
                link,
            )
        };

        let (client_stream, proxy_client_stream) = tokio::io::duplex(SIM_DUPLEX_BUFFER_BYTES);
        let (proxy_server_stream, server_stream) = tokio::io::duplex(SIM_DUPLEX_BUFFER_BYTES);

        tokio::spawn(async move {
            let _ = serve_stream_v2_with_metrics(
                server_stream,
                Arc::new(ErasedRequestHandlerV2(handler)),
                codec_limits,
                runtime_limits,
                metrics,
            )
            .await;
        });

        let (mut pc_read, mut pc_write) = tokio::io::split(proxy_client_stream);
        let (mut ps_read, mut ps_write) = tokio::io::split(proxy_server_stream);
        let in_flight_data = Arc::new(Mutex::new(BTreeMap::<u64, bool>::new()));

        let sim_req = self.clone();
        let ep_req = endpoint.to_string();
        let link_req = link.clone();
        let inflight_req = in_flight_data.clone();
        tokio::spawn(async move {
            loop {
                let mut prefix = [0u8; FRAME_PREFIX_LEN];
                let got = tokio::select! {
                    biased;
                    _ = link_req.wait_aborted() => break,
                    res = read_exact_or_eof(&mut pc_read, &mut prefix) => match res {
                        Ok(true) => true,
                        _ => break,
                    }
                };
                let _ = got;
                if sim_req.is_partitioned(&ep_req) {
                    break;
                }
                let decoded = match decode_prefix_versioned(&prefix, codec_limits.base) {
                    Ok(d) => d,
                    Err(_) => break,
                };
                let payload_len = decoded.payload_len as usize;
                let Some(total) = FRAME_PREFIX_LEN.checked_add(payload_len) else {
                    break;
                };
                let mut frame = Vec::with_capacity(total);
                frame.extend_from_slice(&prefix);
                frame.resize(total, 0);
                let body_ok = tokio::select! {
                    biased;
                    _ = link_req.wait_aborted() => break,
                    res = pc_read.read_exact(&mut frame[FRAME_PREFIX_LEN..]) => res.is_ok(),
                };
                if !body_ok {
                    break;
                }
                let (req_id, is_data) = inspect_request_frame_meta(&frame, decoded.version);
                if let Some(id) = req_id {
                    inflight_req
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .insert(id, is_data);
                }
                let delay = sim_req.sample_one_way_delay();
                if delay > 0 {
                    tokio::select! {
                        biased;
                        _ = link_req.wait_aborted() => break,
                        _ = sim_req.sleep_ms(delay) => {}
                    }
                }
                if sim_req.is_partitioned(&ep_req) {
                    break;
                }
                match sim_req.pop_request_fault(&ep_req, is_data) {
                    Some(SimFault::DropRequestAndReset) => break,
                    Some(SimFault::DropRequestAndTimeout { advance_ms }) => {
                        if let Some(id) = req_id {
                            inflight_req
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .remove(&id);
                        }
                        sim_req.advance_clock_ms(advance_ms);
                        continue;
                    }
                    _ => {}
                }
                if ps_write.write_all(&frame).await.is_err() {
                    break;
                }
                if ps_write.flush().await.is_err() {
                    break;
                }
            }
            link_req.abort();
        });

        let sim_resp = self.clone();
        let ep_resp = endpoint.to_string();
        let link_resp = link;
        let inflight_resp = in_flight_data;
        tokio::spawn(async move {
            loop {
                let mut prefix = [0u8; FRAME_PREFIX_LEN];
                let got = tokio::select! {
                    biased;
                    _ = link_resp.wait_aborted() => break,
                    res = read_exact_or_eof(&mut ps_read, &mut prefix) => match res {
                        Ok(true) => true,
                        _ => break,
                    }
                };
                let _ = got;
                let decoded = match decode_prefix_versioned(&prefix, codec_limits.base) {
                    Ok(d) => d,
                    Err(_) => break,
                };
                let payload_len = decoded.payload_len as usize;
                let Some(total) = FRAME_PREFIX_LEN.checked_add(payload_len) else {
                    break;
                };
                let mut frame = Vec::with_capacity(total);
                frame.extend_from_slice(&prefix);
                frame.resize(total, 0);
                let body_ok = tokio::select! {
                    biased;
                    _ = link_resp.wait_aborted() => break,
                    res = ps_read.read_exact(&mut frame[FRAME_PREFIX_LEN..]) => res.is_ok(),
                };
                if !body_ok {
                    break;
                }
                let is_data = inspect_response_frame_meta(&frame, &inflight_resp);
                let delay = sim_resp.sample_one_way_delay();
                if delay > 0 {
                    tokio::select! {
                        biased;
                        _ = link_resp.wait_aborted() => break,
                        _ = sim_resp.sleep_ms(delay) => {}
                    }
                }
                if sim_resp.is_partitioned(&ep_resp) {
                    break;
                }
                match sim_resp.pop_response_fault(&ep_resp, is_data) {
                    Some(SimFault::DropResponseAndReset) => break,
                    Some(SimFault::DropResponseAndTimeout { advance_ms }) => {
                        sim_resp.advance_clock_ms(advance_ms);
                        continue;
                    }
                    Some(SimFault::TruncateResponseAndReset { keep_bytes }) => {
                        let keep = keep_bytes.min(frame.len());
                        if keep > 0 {
                            let _ = pc_write.write_all(&frame[..keep]).await;
                            let _ = pc_write.flush().await;
                        }
                        break;
                    }
                    _ => {}
                }
                if pc_write.write_all(&frame).await.is_err() {
                    break;
                }
                if pc_write.flush().await.is_err() {
                    break;
                }
            }
            link_resp.abort();
        });

        Ok(Box::new(client_stream))
    }

    async fn sleep_ms(&self, duration_ms: u64) {
        if duration_ms > 0 {
            self.advance_clock_ms(duration_ms);
        }
        tokio::task::yield_now().await;
    }

    async fn wait_timeout_ms(&self, duration_ms: u64) {
        let deadline = self.inner.clock.now_ms().saturating_add(duration_ms);
        loop {
            let notified = self.inner.clock_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.inner.clock.now_ms() >= deadline {
                return;
            }
            notified.await;
        }
    }
}

fn inspect_request_frame_meta(frame: &[u8], version: u8) -> (Option<u64>, bool) {
    let Some(id_bytes) = frame.get(FRAME_PREFIX_LEN..FRAME_PREFIX_LEN + 8) else {
        return (None, true);
    };
    let Ok(id_arr) = <[u8; 8]>::try_from(id_bytes) else {
        return (None, true);
    };
    let request_id = u64::from_be_bytes(id_arr);
    if version == VERSION_V1 {
        return (Some(request_id), true);
    }
    let Some(flag_bytes) = frame.get(FRAME_PREFIX_LEN + 10..FRAME_PREFIX_LEN + 12) else {
        return (Some(request_id), true);
    };
    let Ok(flag_arr) = <[u8; 2]>::try_from(flag_bytes) else {
        return (Some(request_id), true);
    };
    let req_flags = u16::from_be_bytes(flag_arr);
    let kind_offset = if req_flags & 0x0001 != 0 {
        FRAME_PREFIX_LEN + 12 + 16
    } else {
        FRAME_PREFIX_LEN + 12
    };
    let is_data = frame.get(kind_offset).copied() == Some(1);
    (Some(request_id), is_data)
}

fn inspect_response_frame_meta(frame: &[u8], in_flight_data: &Mutex<BTreeMap<u64, bool>>) -> bool {
    if let Some(id_bytes) = frame.get(FRAME_PREFIX_LEN..FRAME_PREFIX_LEN + 8) {
        if let Ok(id_arr) = <[u8; 8]>::try_from(id_bytes) {
            let request_id = u64::from_be_bytes(id_arr);
            if let Some(is_data) = in_flight_data
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&request_id)
            {
                return is_data;
            }
        }
    }
    // Fallback: ResponsePayloadV2 payload_kind == 4 is TopologySnapshot.
    frame.get(FRAME_PREFIX_LEN + 12).copied() != Some(4)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ShardRouteEntry {
    pub epoch: PlacementEpoch,
    pub voters: [RaftNodeId; 3],
    pub leader_hint: Option<RaftNodeId>,
    pub target_endpoint: String,
    pub voter_endpoints: Vec<String>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RedirectApplyOutcome {
    Updated,
    RotatedVoter,
    IgnoredStale,
    NeedsTopologyRefresh,
}

#[derive(Clone, Debug)]
pub struct ShardRouteCache {
    seed_endpoints: Vec<String>,
    node_endpoints: BTreeMap<RaftNodeId, String>,
    routes: BTreeMap<u16, ShardRouteEntry>,
    topology: Option<TopologySnapshot>,
    topology_epoch: PlacementEpoch,
    generation: u64,
    fallback_endpoints: Vec<String>,
    fallback_cursor: usize,
    fallback_active: bool,
}

impl ShardRouteCache {
    pub fn new(seed_endpoints: Vec<String>) -> Self {
        Self {
            seed_endpoints: deduplicate_endpoints(seed_endpoints),
            node_endpoints: BTreeMap::new(),
            routes: BTreeMap::new(),
            topology: None,
            topology_epoch: 0,
            generation: 0,
            fallback_endpoints: Vec::new(),
            fallback_cursor: 0,
            fallback_active: false,
        }
    }

    pub fn get(&self, shard_id: u16) -> Option<ShardRouteEntry> {
        self.routes.get(&shard_id).cloned()
    }

    pub fn topology(&self) -> Option<&TopologySnapshot> {
        self.topology.as_ref()
    }

    pub fn topology_epoch(&self) -> PlacementEpoch {
        self.topology_epoch
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn is_fallback_active(&self) -> bool {
        self.fallback_active
    }

    pub fn apply_topology(&mut self, snapshot: TopologySnapshot) {
        if snapshot.placement_epoch < self.topology_epoch {
            return;
        }
        let mut node_map = BTreeMap::new();
        for node in &snapshot.nodes {
            if !node.data_endpoint.is_empty() {
                node_map.insert(node.node_id, node.data_endpoint.clone());
            }
        }
        self.node_endpoints = node_map;

        for shard in &snapshot.shards {
            if shard.shard_id >= LOGICAL_SHARD_COUNT {
                continue;
            }
            let effective_epoch = snapshot.placement_epoch.max(shard.epoch);
            let existing = self.routes.get(&shard.shard_id);
            if let Some(cached) = existing {
                if effective_epoch < cached.epoch {
                    continue;
                }
            }

            let mut voter_endpoints = Vec::with_capacity(3);
            for voter_id in shard.voters {
                if let Some(ep) = self.node_endpoints.get(&voter_id) {
                    if !voter_endpoints.contains(ep) {
                        voter_endpoints.push(ep.clone());
                    }
                }
            }

            let leader_hint = if existing.is_some_and(|c| effective_epoch == c.epoch) {
                shard
                    .leader_hint
                    .or_else(|| {
                        existing
                            .and_then(|c| c.leader_hint)
                            .filter(|id| shard.voters.contains(id))
                    })
                    .or(Some(shard.desired_leader))
            } else {
                shard.leader_hint.or(Some(shard.desired_leader))
            };

            let target_endpoint = leader_hint
                .and_then(|id| self.node_endpoints.get(&id).cloned())
                .or_else(|| voter_endpoints.first().cloned())
                .or_else(|| self.seed_endpoints.first().cloned())
                .unwrap_or_default();

            if target_endpoint.is_empty() {
                continue;
            }
            if voter_endpoints.is_empty() {
                voter_endpoints.push(target_endpoint.clone());
            }

            self.routes.insert(
                shard.shard_id,
                ShardRouteEntry {
                    epoch: effective_epoch,
                    voters: shard.voters,
                    leader_hint,
                    target_endpoint,
                    voter_endpoints,
                },
            );
        }

        self.topology_epoch = snapshot.placement_epoch;
        self.topology = Some(snapshot);
        self.fallback_active = false;
        self.generation = self.generation.saturating_add(1);
    }

    pub fn apply_redirect(
        &mut self,
        shard_id: u16,
        failed_endpoint: &str,
        redirect: &RouteRedirect,
    ) -> RedirectApplyOutcome {
        let hinted_endpoint = redirect
            .endpoint_hint
            .as_deref()
            .filter(|ep| !ep.is_empty())
            .map(ToOwned::to_owned)
            .or_else(|| {
                redirect
                    .leader_hint
                    .and_then(|id| self.node_endpoints.get(&id).cloned())
            });

        let Some(cached) = self.routes.get_mut(&shard_id) else {
            if let Some(ep) = hinted_endpoint {
                if ep == failed_endpoint {
                    return RedirectApplyOutcome::NeedsTopologyRefresh;
                }
                let mut voters = [0; 3];
                if let Some(leader_id) = redirect.leader_hint {
                    voters[0] = leader_id;
                }
                let mut voter_endpoints = vec![ep.clone()];
                if self.fallback_active {
                    for fallback in &self.fallback_endpoints {
                        if !voter_endpoints.contains(fallback) {
                            voter_endpoints.push(fallback.clone());
                        }
                    }
                }
                self.routes.insert(
                    shard_id,
                    ShardRouteEntry {
                        epoch: redirect.route_epoch,
                        voters,
                        leader_hint: redirect.leader_hint,
                        target_endpoint: ep,
                        voter_endpoints,
                    },
                );
                self.generation = self.generation.saturating_add(1);
                return RedirectApplyOutcome::Updated;
            }
            return RedirectApplyOutcome::NeedsTopologyRefresh;
        };

        if redirect.route_epoch < cached.epoch {
            return RedirectApplyOutcome::IgnoredStale;
        }

        if redirect.route_epoch > cached.epoch {
            cached.epoch = redirect.route_epoch;
            if redirect.leader_hint.is_some() {
                cached.leader_hint = redirect.leader_hint;
            }
            if let Some(ep) = hinted_endpoint {
                cached.target_endpoint = ep.clone();
                Self::remember_voter(cached, ep);
                self.generation = self.generation.saturating_add(1);
                return RedirectApplyOutcome::Updated;
            }
            return RedirectApplyOutcome::NeedsTopologyRefresh;
        }

        // Same epoch (`redirect.route_epoch == cached.epoch`).
        if let Some(ep) = hinted_endpoint {
            if ep != failed_endpoint {
                if redirect.leader_hint.is_some() {
                    cached.leader_hint = redirect.leader_hint;
                }
                cached.target_endpoint = ep.clone();
                Self::remember_voter(cached, ep);
                self.generation = self.generation.saturating_add(1);
                return RedirectApplyOutcome::Updated;
            }
        }

        // Self-redirect or unhinted redirect at the same epoch: rotate among voters.
        if Self::rotate_entry_endpoint(cached, failed_endpoint) {
            self.generation = self.generation.saturating_add(1);
            RedirectApplyOutcome::RotatedVoter
        } else {
            RedirectApplyOutcome::NeedsTopologyRefresh
        }
    }

    pub fn rotate_voter(&mut self, shard_id: u16, failed_endpoint: &str) -> bool {
        if let Some(entry) = self.routes.get_mut(&shard_id) {
            if Self::rotate_entry_endpoint(entry, failed_endpoint) {
                self.generation = self.generation.saturating_add(1);
                return true;
            }
        }
        if self.fallback_active && self.fallback_endpoints.len() > 1 {
            let next_idx = self
                .fallback_endpoints
                .iter()
                .position(|ep| ep == failed_endpoint)
                .map(|pos| (pos + 1) % self.fallback_endpoints.len())
                .unwrap_or_else(|| (self.fallback_cursor + 1) % self.fallback_endpoints.len());
            self.fallback_cursor = next_idx;
            let next_ep = self.fallback_endpoints[next_idx].clone();
            if let Some(entry) = self.routes.get_mut(&shard_id) {
                entry.target_endpoint = next_ep.clone();
                entry.leader_hint = None;
                if !entry.voter_endpoints.contains(&next_ep) {
                    entry.voter_endpoints.push(next_ep);
                }
            }
            self.generation = self.generation.saturating_add(1);
            return true;
        }
        false
    }

    fn remember_voter(entry: &mut ShardRouteEntry, endpoint: String) {
        if !entry.voter_endpoints.contains(&endpoint) {
            // A sequence of redirects may point at new addresses for one voter.
            if entry.voter_endpoints.len() >= entry.voters.len() {
                entry.voter_endpoints.remove(0);
            }
            entry.voter_endpoints.push(endpoint);
        }
    }

    fn rotate_entry_endpoint(entry: &mut ShardRouteEntry, failed_endpoint: &str) -> bool {
        if entry.voter_endpoints.len() <= 1 {
            return false;
        }
        let start = entry
            .voter_endpoints
            .iter()
            .position(|ep| ep == failed_endpoint)
            .map(|idx| (idx + 1) % entry.voter_endpoints.len())
            .unwrap_or(0);
        for offset in 0..entry.voter_endpoints.len() {
            let idx = (start + offset) % entry.voter_endpoints.len();
            let candidate = &entry.voter_endpoints[idx];
            if candidate != failed_endpoint {
                entry.target_endpoint = candidate.clone();
                entry.leader_hint = None;
                return true;
            }
        }
        false
    }

    fn activate_fallback(&mut self, reachable_endpoints: Vec<String>) {
        let candidates = if reachable_endpoints.is_empty() {
            self.seed_endpoints.clone()
        } else {
            deduplicate_endpoints(reachable_endpoints)
        };
        self.fallback_endpoints = candidates;
        self.fallback_cursor = 0;
        self.fallback_active = true;
        self.generation = self.generation.saturating_add(1);
    }

    fn resolve_target(&self, shard_id: u16) -> Option<String> {
        if let Some(entry) = self.routes.get(&shard_id) {
            return Some(entry.target_endpoint.clone());
        }
        if self.fallback_active && !self.fallback_endpoints.is_empty() {
            let idx = self.fallback_cursor % self.fallback_endpoints.len();
            return Some(self.fallback_endpoints[idx].clone());
        }
        if self.topology.is_some() {
            return self
                .node_endpoints
                .values()
                .next()
                .or_else(|| self.seed_endpoints.first())
                .cloned();
        }
        None
    }

    pub fn candidate_topology_endpoints(
        &self,
        rng: &mut SeededRng,
        avoid_endpoint: Option<&str>,
    ) -> Vec<String> {
        let mut candidates = Vec::new();
        for ep in &self.seed_endpoints {
            if !candidates.contains(ep) {
                candidates.push(ep.clone());
            }
        }
        for ep in self.node_endpoints.values() {
            if !candidates.contains(ep) {
                candidates.push(ep.clone());
            }
        }
        if candidates.len() > 1 {
            let start = rng.gen_range(candidates.len());
            candidates.rotate_left(start);
        }
        if let Some(avoid) = avoid_endpoint {
            if let Some(pos) = candidates.iter().position(|ep| ep == avoid) {
                if candidates.len() > 1 {
                    let ep = candidates.remove(pos);
                    candidates.push(ep);
                }
            }
        }
        candidates
    }
}

fn deduplicate_endpoints(input: Vec<String>) -> Vec<String> {
    let mut out = Vec::with_capacity(input.len());
    for ep in input {
        if !ep.is_empty() && !out.contains(&ep) {
            out.push(ep);
        }
    }
    out
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
pub struct HomeKvClientMetricsSnapshot {
    pub requests_total: u64,
    pub requests_succeeded: u64,
    pub requests_failed: u64,
    pub v2_frames_sent: u64,
    pub v2_frames_received: u64,
    pub redirects_received: u64,
    pub topology_refreshes: u64,
    pub retries_total: u64,
    pub retries_stale_route: u64,
    pub retries_overloaded: u64,
    pub retries_unavailable: u64,
    pub retries_transport: u64,
    pub retries_duplicate_request_id: u64,
    pub idempotency_tokens_minted: u64,
    pub domain_errors_received: u64,
    pub active_connections: usize,
    pub in_flight_requests: usize,
}

impl HomeKvClientMetricsSnapshot {
    pub const SERIES_COUNT: usize = 17;

    pub fn series(&self) -> [(&'static str, u64); Self::SERIES_COUNT] {
        [
            ("requests_total", self.requests_total),
            ("requests_succeeded", self.requests_succeeded),
            ("requests_failed", self.requests_failed),
            ("v2_frames_sent", self.v2_frames_sent),
            ("v2_frames_received", self.v2_frames_received),
            ("redirects_received", self.redirects_received),
            ("topology_refreshes", self.topology_refreshes),
            ("retries_total", self.retries_total),
            ("retries_stale_route", self.retries_stale_route),
            ("retries_overloaded", self.retries_overloaded),
            ("retries_unavailable", self.retries_unavailable),
            ("retries_transport", self.retries_transport),
            (
                "retries_duplicate_request_id",
                self.retries_duplicate_request_id,
            ),
            ("idempotency_tokens_minted", self.idempotency_tokens_minted),
            ("domain_errors_received", self.domain_errors_received),
            ("active_connections", self.active_connections as u64),
            ("in_flight_requests", self.in_flight_requests as u64),
        ]
    }
}

#[derive(Debug, Default)]
struct ClientMetricsInner {
    requests_total: AtomicU64,
    requests_succeeded: AtomicU64,
    requests_failed: AtomicU64,
    v2_frames_sent: AtomicU64,
    v2_frames_received: AtomicU64,
    redirects_received: AtomicU64,
    topology_refreshes: AtomicU64,
    retries_total: AtomicU64,
    retries_stale_route: AtomicU64,
    retries_overloaded: AtomicU64,
    retries_unavailable: AtomicU64,
    retries_transport: AtomicU64,
    retries_duplicate_request_id: AtomicU64,
    idempotency_tokens_minted: AtomicU64,
    domain_errors_received: AtomicU64,
    active_connections: AtomicUsize,
    in_flight_requests: AtomicUsize,
}

impl ClientMetricsInner {
    fn snapshot(&self) -> HomeKvClientMetricsSnapshot {
        HomeKvClientMetricsSnapshot {
            requests_total: self.requests_total.load(Ordering::Relaxed),
            requests_succeeded: self.requests_succeeded.load(Ordering::Relaxed),
            requests_failed: self.requests_failed.load(Ordering::Relaxed),
            v2_frames_sent: self.v2_frames_sent.load(Ordering::Relaxed),
            v2_frames_received: self.v2_frames_received.load(Ordering::Relaxed),
            redirects_received: self.redirects_received.load(Ordering::Relaxed),
            topology_refreshes: self.topology_refreshes.load(Ordering::Relaxed),
            retries_total: self.retries_total.load(Ordering::Relaxed),
            retries_stale_route: self.retries_stale_route.load(Ordering::Relaxed),
            retries_overloaded: self.retries_overloaded.load(Ordering::Relaxed),
            retries_unavailable: self.retries_unavailable.load(Ordering::Relaxed),
            retries_transport: self.retries_transport.load(Ordering::Relaxed),
            retries_duplicate_request_id: self.retries_duplicate_request_id.load(Ordering::Relaxed),
            idempotency_tokens_minted: self.idempotency_tokens_minted.load(Ordering::Relaxed),
            domain_errors_received: self.domain_errors_received.load(Ordering::Relaxed),
            active_connections: self.active_connections.load(Ordering::Relaxed),
            in_flight_requests: self.in_flight_requests.load(Ordering::Relaxed),
        }
    }

    fn record_retry(&self, kind: RetryKind) {
        self.retries_total.fetch_add(1, Ordering::Relaxed);
        match kind {
            RetryKind::StaleRoute => {
                self.retries_stale_route.fetch_add(1, Ordering::Relaxed);
            }
            RetryKind::Overloaded => {
                self.retries_overloaded.fetch_add(1, Ordering::Relaxed);
            }
            RetryKind::Unavailable => {
                self.retries_unavailable.fetch_add(1, Ordering::Relaxed);
            }
            RetryKind::Transport => {
                self.retries_transport.fetch_add(1, Ordering::Relaxed);
            }
            RetryKind::DuplicateRequestId => {
                self.retries_duplicate_request_id
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

#[derive(Clone, Copy)]
enum RetryKind {
    StaleRoute,
    Overloaded,
    Unavailable,
    Transport,
    DuplicateRequestId,
}

enum MuxError {
    PreSend(ClientError),
    PostSend(ClientError),
}

struct PendingEntry {
    tx: oneshot::Sender<Result<ResponseV2, ClientError>>,
}

struct OutboundFrame {
    request_id: u64,
    bytes: Vec<u8>,
    dispatched: Arc<AtomicBool>,
    deadline_ms: u64,
}

struct ConnectionInner {
    endpoint: String,
    semaphore: Arc<Semaphore>,
    pending: Mutex<BTreeMap<u64, PendingEntry>>,
    outbound_tx: mpsc::Sender<OutboundFrame>,
    closed: AtomicBool,
    shutdown_notify: Notify,
    metrics: Arc<ClientMetricsInner>,
}

impl ConnectionInner {
    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    async fn wait_closed(&self) {
        loop {
            let notified = self.shutdown_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.is_closed() {
                return;
            }
            notified.await;
        }
    }

    fn mark_closed(&self, reason: &str) {
        if !self.closed.swap(true, Ordering::SeqCst) {
            self.metrics
                .active_connections
                .fetch_sub(1, Ordering::Relaxed);
            self.semaphore.close();
            self.shutdown_notify.notify_waiters();
            let waiters = {
                let mut guard = self.pending.lock().unwrap_or_else(|e| e.into_inner());
                std::mem::take(&mut *guard)
            };
            for (_, entry) in waiters {
                let _ = entry
                    .tx
                    .send(Err(ClientError::Transport(reason.to_string())));
            }
        }
    }
}

struct ConnectionHandle {
    inner: Arc<ConnectionInner>,
    reader_task: JoinHandle<()>,
    writer_task: JoinHandle<()>,
}

impl Drop for ConnectionHandle {
    fn drop(&mut self) {
        self.inner.mark_closed("connection dropped");
        self.reader_task.abort();
        self.writer_task.abort();
    }
}

struct InflightWaiterGuard {
    inner: Arc<ConnectionInner>,
    request_id: u64,
    _permit: OwnedSemaphorePermit,
}

impl InflightWaiterGuard {
    fn new(inner: Arc<ConnectionInner>, request_id: u64, permit: OwnedSemaphorePermit) -> Self {
        inner
            .metrics
            .in_flight_requests
            .fetch_add(1, Ordering::Relaxed);
        Self {
            inner,
            request_id,
            _permit: permit,
        }
    }
}

impl Drop for InflightWaiterGuard {
    fn drop(&mut self) {
        {
            let mut pending = self.inner.pending.lock().unwrap_or_else(|e| e.into_inner());
            pending.remove(&self.request_id);
        }
        self.inner
            .metrics
            .in_flight_requests
            .fetch_sub(1, Ordering::Relaxed);
    }
}

struct ConnectionPool {
    conns: Mutex<BTreeMap<String, Arc<ConnectionHandle>>>,
    connect_locks: Mutex<BTreeMap<String, Weak<AsyncMutex<()>>>>,
    clock: Arc<dyn Clock>,
    max_cached_connections: usize,
    transport: Arc<dyn ClientTransport>,
    codec_limits: CodecLimitsV2,
    max_in_flight_per_conn: usize,
    connect_timeout_ms: u64,
    metrics: Arc<ClientMetricsInner>,
}

impl ConnectionPool {
    fn new(
        transport: Arc<dyn ClientTransport>,
        config: &ClientConfig,
        metrics: Arc<ClientMetricsInner>,
    ) -> Arc<Self> {
        Arc::new(Self {
            conns: Mutex::new(BTreeMap::new()),
            connect_locks: Mutex::new(BTreeMap::new()),
            transport,
            clock: config.clock.clone(),
            max_cached_connections: config
                .seed_endpoints
                .len()
                .saturating_add(config.codec_limits.max_topology_nodes),
            codec_limits: config.codec_limits,
            max_in_flight_per_conn: config.max_in_flight_per_conn,
            connect_timeout_ms: config.connect_timeout_ms,
            metrics,
        })
    }

    fn retire_stale(&self, cache: &ShardRouteCache) {
        // A pending exchange owns its handle and drains even after eviction.
        let current: std::collections::BTreeSet<_> = cache
            .seed_endpoints
            .iter()
            .chain(cache.node_endpoints.values())
            .collect();
        self.conns
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|endpoint, _| current.contains(endpoint));
    }

    fn evict_if_same(&self, endpoint: &str, inner: &Arc<ConnectionInner>) {
        let mut conns = self.conns.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = conns.get(endpoint) {
            if Arc::ptr_eq(&existing.inner, inner) {
                conns.remove(endpoint);
            }
        }
    }

    fn connect_lock_for(&self, endpoint: &str) -> Arc<AsyncMutex<()>> {
        let mut locks = self.connect_locks.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(lock) = locks.get(endpoint).and_then(Weak::upgrade) {
            return lock;
        }
        locks.retain(|_, lock| lock.strong_count() > 0);
        let lock = Arc::new(AsyncMutex::new(()));
        locks.insert(endpoint.to_owned(), Arc::downgrade(&lock));
        lock
    }

    async fn get_or_connect(
        self: &Arc<Self>,
        endpoint: &str,
    ) -> Result<Arc<ConnectionHandle>, ClientError> {
        if let Some(existing) = self.existing_open(endpoint) {
            return Ok(existing);
        }

        let lock = self.connect_lock_for(endpoint);
        let _guard = lock.lock().await;

        if let Some(existing) = self.existing_open(endpoint) {
            return Ok(existing);
        }

        let stream = tokio::select! {
            biased;
            res = self.transport.connect(endpoint) => match res {
                Ok(stream) => stream,
                Err(err) => {
                    return Err(ClientError::Transport(format!(
                        "connect to {endpoint} failed: {err}"
                    )));
                }
            },
            _ = self.transport.wait_timeout_ms(self.connect_timeout_ms) => {
                return Err(ClientError::Timeout);
            }
        };

        let mut conns = self.conns.lock().unwrap_or_else(|e| e.into_inner());
        if conns.len() >= self.max_cached_connections {
            let idle = conns
                .iter()
                .find(|(_, handle)| Arc::strong_count(handle) == 1)
                .map(|(key, _)| key.clone());
            match idle {
                Some(key) => {
                    conns.remove(&key);
                }
                None => return Err(ClientError::Transport("connection pool at capacity".into())),
            }
        }
        let handle = self.spawn_connection(endpoint.to_string(), stream);
        conns.insert(endpoint.to_string(), handle.clone());
        Ok(handle)
    }

    fn existing_open(&self, endpoint: &str) -> Option<Arc<ConnectionHandle>> {
        let mut conns = self.conns.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = conns.get(endpoint) {
            if !existing.inner.is_closed() {
                return Some(existing.clone());
            }
            conns.remove(endpoint);
        }
        None
    }

    fn spawn_connection(
        self: &Arc<Self>,
        endpoint: String,
        stream: BoxedTransportStream,
    ) -> Arc<ConnectionHandle> {
        let (reader, writer) = tokio::io::split(stream);
        let (outbound_tx, outbound_rx) = mpsc::channel(self.max_in_flight_per_conn.max(1));
        self.metrics
            .active_connections
            .fetch_add(1, Ordering::Relaxed);
        let inner = Arc::new(ConnectionInner {
            endpoint,
            semaphore: Arc::new(Semaphore::new(self.max_in_flight_per_conn)),
            pending: Mutex::new(BTreeMap::new()),
            outbound_tx,
            closed: AtomicBool::new(false),
            shutdown_notify: Notify::new(),
            metrics: self.metrics.clone(),
        });

        let writer_task = tokio::spawn(write_loop(
            writer,
            outbound_rx,
            inner.clone(),
            self.clock.clone(),
        ));
        let reader_task = tokio::spawn(read_loop(
            reader,
            inner.clone(),
            Arc::downgrade(self),
            self.codec_limits,
        ));

        Arc::new(ConnectionHandle {
            inner,
            reader_task,
            writer_task,
        })
    }

    async fn send_frame(
        self: &Arc<Self>,
        endpoint: &str,
        request_id: u64,
        frame_bytes: Vec<u8>,
        deadline_ms: u64,
    ) -> Result<ResponseV2, MuxError> {
        let remaining = deadline_ms.saturating_sub(self.clock.now_ms());
        if remaining == 0 {
            return Err(MuxError::PreSend(ClientError::Timeout));
        }
        // One budget covers connecting, waiting for capacity, queueing and
        // reading. Drop the waiter before inspecting the writer's claim.
        let dispatched = Arc::new(AtomicBool::new(false));
        let result = tokio::select! {
            biased;
            _ = self.transport.wait_timeout_ms(remaining) => Err(ClientError::Timeout),
            result = async {
                let conn = self.get_or_connect(endpoint).await?;
                let closed = || ClientError::Transport(format!("connection closed on {endpoint}"));
                let permit = conn.inner.semaphore.clone().acquire_owned().await.map_err(|_| closed())?;
                let (tx, rx) = oneshot::channel();
                {
                    let mut pending = conn.inner.pending.lock().unwrap_or_else(|e| e.into_inner());
                    if conn.inner.is_closed() {
                        return Err(closed());
                    }
                    pending.insert(request_id, PendingEntry { tx });
                }
                let _waiter = InflightWaiterGuard::new(conn.inner.clone(), request_id, permit);
                conn.inner.outbound_tx.send(OutboundFrame {
                    request_id,
                    bytes: frame_bytes,
                    dispatched: dispatched.clone(),
                    deadline_ms,
                }).await.map_err(|_| closed())?;
                rx.await.map_err(|_| closed())?
            } => result,
        };
        result.map_err(|err| {
            if dispatched.load(Ordering::Acquire) {
                MuxError::PostSend(err)
            } else {
                MuxError::PreSend(err)
            }
        })
    }
}

async fn read_exact_or_eof<R: AsyncRead + Unpin>(
    reader: &mut R,
    buf: &mut [u8],
) -> io::Result<bool> {
    if buf.is_empty() {
        return Ok(true);
    }
    let first = reader.read(&mut buf[..1]).await?;
    if first == 0 {
        return Ok(false);
    }
    reader.read_exact(&mut buf[1..]).await?;
    Ok(true)
}

async fn write_loop<W: AsyncWrite + Unpin>(
    mut writer: W,
    mut outbound_rx: mpsc::Receiver<OutboundFrame>,
    inner: Arc<ConnectionInner>,
    clock: Arc<dyn Clock>,
) {
    loop {
        let frame = tokio::select! {
            biased;
            _ = inner.wait_closed() => break,
            maybe = outbound_rx.recv() => match maybe {
                Some(frame) => frame,
                None => break,
            }
        };
        {
            let mut pending = inner.pending.lock().unwrap_or_else(|e| e.into_inner());
            if !pending.contains_key(&frame.request_id) {
                continue;
            }
            if clock.now_ms() >= frame.deadline_ms {
                if let Some(entry) = pending.remove(&frame.request_id) {
                    let _ = entry.tx.send(Err(ClientError::Timeout));
                }
                continue;
            }
            // Serialize with waiter cancellation. Once claimed, a partial
            // write is possible and an untokenized retry would be unsafe.
            frame.dispatched.store(true, Ordering::Release);
        }
        if let Err(err) = writer.write_all(&frame.bytes).await {
            inner.mark_closed(&format!("write failed on {}: {err}", inner.endpoint));
            break;
        }
        inner.metrics.v2_frames_sent.fetch_add(1, Ordering::Relaxed);
        if let Err(err) = writer.flush().await {
            inner.mark_closed(&format!("flush failed on {}: {err}", inner.endpoint));
            break;
        }
    }
}

async fn read_loop<R: AsyncRead + Unpin>(
    mut reader: R,
    inner: Arc<ConnectionInner>,
    pool: Weak<ConnectionPool>,
    codec_limits: CodecLimitsV2,
) {
    let close_reason = loop {
        let mut prefix = [0u8; FRAME_PREFIX_LEN];
        let prefix_res = tokio::select! {
            biased;
            _ = inner.wait_closed() => break format!("connection closed on {}", inner.endpoint),
            res = read_exact_or_eof(&mut reader, &mut prefix) => res,
        };
        match prefix_res {
            Ok(true) => {}
            Ok(false) => break format!("eof on {}", inner.endpoint),
            Err(err) => break format!("read prefix failed on {}: {err}", inner.endpoint),
        }
        let decoded = match decode_prefix_versioned(&prefix, codec_limits.base) {
            Ok(decoded) => decoded,
            Err(err) => break format!("invalid response prefix on {}: {err}", inner.endpoint),
        };
        if decoded.version != VERSION_V2 || decoded.kind != FrameKind::Response {
            break format!("unexpected response frame header on {}", inner.endpoint);
        }
        let payload_len = decoded.payload_len as usize;
        let Some(total) = FRAME_PREFIX_LEN.checked_add(payload_len) else {
            break "response frame length overflow".to_string();
        };
        let mut frame = Vec::with_capacity(total);
        frame.extend_from_slice(&prefix);
        frame.resize(total, 0);
        let body_res = tokio::select! {
            biased;
            _ = inner.wait_closed() => break format!("connection closed on {}", inner.endpoint),
            res = reader.read_exact(&mut frame[FRAME_PREFIX_LEN..]) => res,
        };
        if let Err(err) = body_res {
            break format!("truncated response body on {}: {err}", inner.endpoint);
        }
        let response = match decode_response_v2(&frame, codec_limits) {
            Ok(resp) => resp,
            Err(err) => break format!("response decode failed on {}: {err}", inner.endpoint),
        };
        inner
            .metrics
            .v2_frames_received
            .fetch_add(1, Ordering::Relaxed);
        let entry = {
            let mut pending = inner.pending.lock().unwrap_or_else(|e| e.into_inner());
            pending.remove(&response.request_id)
        };
        if let Some(entry) = entry {
            let _ = entry.tx.send(Ok(response));
        }
    };

    if let Some(pool) = pool.upgrade() {
        pool.evict_if_same(&inner.endpoint, &inner);
    }
    inner.mark_closed(&close_reason);
}

struct HomeKvClientInner {
    config: ClientConfig,
    transport: Arc<dyn ClientTransport>,
    session: IdempotencySession,
    rng: Mutex<SeededRng>,
    next_request_id: AtomicU64,
    route_cache: RwLock<ShardRouteCache>,
    refresh_gate: AsyncMutex<()>,
    pool: Arc<ConnectionPool>,
    metrics: Arc<ClientMetricsInner>,
}

#[derive(Clone)]
pub struct HomeKvClient {
    inner: Arc<HomeKvClientInner>,
}

impl HomeKvClient {
    pub async fn connect(config: ClientConfig) -> Result<Self, ClientError> {
        Self::with_transport(config, Arc::new(TcpClientTransport))
    }

    pub fn with_transport(
        config: ClientConfig,
        transport: Arc<dyn ClientTransport>,
    ) -> Result<Self, ClientError> {
        config.validate()?;
        let client_id = match config.client_id {
            Some(id) if id != 0 => id,
            _ => transport.allocate_client_id()?,
        };
        let session = IdempotencySession::new(client_id, config.initial_seq_no);
        let metrics = Arc::new(ClientMetricsInner::default());
        let pool = ConnectionPool::new(transport.clone(), &config, metrics.clone());
        let route_cache = RwLock::new(ShardRouteCache::new(config.seed_endpoints.clone()));
        let rng = Mutex::new(SeededRng::new(config.rng_seed));
        Ok(Self {
            inner: Arc::new(HomeKvClientInner {
                config,
                transport,
                session,
                rng,
                next_request_id: AtomicU64::new(1),
                route_cache,
                refresh_gate: AsyncMutex::new(()),
                pool,
                metrics,
            }),
        })
    }

    pub fn config(&self) -> &ClientConfig {
        &self.inner.config
    }

    pub fn client_id(&self) -> u64 {
        self.inner.session.client_id()
    }

    pub fn next_idempotency_token(&self) -> IdempotencyToken {
        let token = self.inner.session.next_token();
        self.inner
            .metrics
            .idempotency_tokens_minted
            .fetch_add(1, Ordering::Relaxed);
        token
    }

    pub fn cached_route(&self, shard_id: u16) -> Option<ShardRouteEntry> {
        self.inner
            .route_cache
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(shard_id)
    }

    pub fn cached_topology(&self) -> Option<TopologySnapshot> {
        self.inner
            .route_cache
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .topology()
            .cloned()
    }

    pub fn metrics(&self) -> HomeKvClientMetricsSnapshot {
        self.inner.metrics.snapshot()
    }

    async fn lock_refresh_until(
        &self,
        deadline_ms: u64,
    ) -> Result<tokio::sync::MutexGuard<'_, ()>, ClientError> {
        let remaining = deadline_ms.saturating_sub(self.inner.config.clock.now_ms());
        if remaining == 0 {
            return Err(ClientError::Timeout);
        }
        tokio::select! {
            biased;
            _ = self.inner.transport.wait_timeout_ms(remaining) => Err(ClientError::Timeout),
            guard = self.inner.refresh_gate.lock() => Ok(guard),
        }
    }

    pub async fn refresh_topology(
        &self,
        min_epoch: Option<PlacementEpoch>,
    ) -> Result<TopologySnapshot, ClientError> {
        let deadline_ms = self
            .inner
            .config
            .clock
            .now_ms()
            .saturating_add(self.inner.config.retry_policy.request_timeout_ms);
        let _gate = self.lock_refresh_until(deadline_ms).await?;
        match self
            .query_topology_once(min_epoch, None, false, deadline_ms)
            .await
        {
            Ok(Some(snapshot)) => Ok(snapshot),
            Ok(None) => Err(ClientError::Protocol(Status::ClosedOrUnavailable)),
            Err(MuxError::PreSend(err) | MuxError::PostSend(err)) => Err(err),
        }
    }

    pub async fn execute_command(&self, op: DataCommand) -> Result<DataResponse, ClientError> {
        self.execute_command_with_token(op, None).await
    }

    pub async fn execute_command_with_token(
        &self,
        op: DataCommand,
        explicit_token: Option<IdempotencyToken>,
    ) -> Result<DataResponse, ClientError> {
        self.inner
            .metrics
            .requests_total
            .fetch_add(1, Ordering::Relaxed);

        let policy = self.inner.config.retry_policy;
        let deadline_ms = self
            .inner
            .config
            .clock
            .now_ms()
            .saturating_add(policy.request_timeout_ms);

        let shard_id = shard_for_key(op.key()).as_u16();
        let will_mint_token = explicit_token.is_none() && self.should_mint_token(&op);
        let probe_token = explicit_token.or_else(|| {
            will_mint_token.then_some(IdempotencyToken {
                client_id: self.inner.session.client_id(),
                seq_no: 1,
            })
        });

        // Pre-validate request encoding against codec_limits with 0 retries.
        let probe_request = RequestV2 {
            request_id: 1,
            shard_id,
            token: probe_token,
            payload: RequestPayloadV2::Data(op.clone()),
        };
        if let Err(err) = encode_request_v2(&probe_request, self.inner.config.codec_limits) {
            self.inner
                .metrics
                .requests_failed
                .fetch_add(1, Ordering::Relaxed);
            return Err(ClientError::Codec(err));
        }

        // Mint idempotency token ONCE before attempt 1.
        let token = if let Some(tok) = explicit_token {
            Some(tok)
        } else if will_mint_token {
            Some(self.next_idempotency_token())
        } else {
            None
        };

        for attempt in 1..=policy.max_attempts {
            let now_ms = self.inner.config.clock.now_ms();
            if now_ms >= deadline_ms {
                self.inner
                    .metrics
                    .requests_failed
                    .fetch_add(1, Ordering::Relaxed);
                return Err(ClientError::Timeout);
            }
            // Route discovery, connection setup and data I/O share this deadline.
            let attempt_deadline =
                deadline_ms.min(now_ms.saturating_add(policy.per_attempt_timeout_ms));

            let target_endpoint = match self
                .ensure_target_endpoint(shard_id, attempt_deadline)
                .await
            {
                Ok(ep) => ep,
                Err(err) => {
                    if self.inner.config.clock.now_ms() >= deadline_ms {
                        self.inner
                            .metrics
                            .requests_failed
                            .fetch_add(1, Ordering::Relaxed);
                        return Err(ClientError::Timeout);
                    }
                    let retry_kind = RetryKind::Transport;
                    if attempt == policy.max_attempts {
                        self.inner
                            .metrics
                            .requests_failed
                            .fetch_add(1, Ordering::Relaxed);
                        return Err(ClientError::RetriesExhausted {
                            attempts: attempt,
                            last_error: Box::new(err),
                        });
                    }
                    self.inner.metrics.record_retry(retry_kind);
                    if let Err(timeout_err) = self.sleep_backoff(attempt, policy, deadline_ms).await
                    {
                        self.inner
                            .metrics
                            .requests_failed
                            .fetch_add(1, Ordering::Relaxed);
                        return Err(timeout_err);
                    }
                    continue;
                }
            };

            let gen_before = self
                .inner
                .route_cache
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .generation();
            let request_id = self.allocate_request_id();
            let request = RequestV2 {
                request_id,
                shard_id,
                token,
                payload: RequestPayloadV2::Data(op.clone()),
            };
            let wire_frame = match encode_request_v2(&request, self.inner.config.codec_limits) {
                Ok(bytes) => bytes,
                Err(err) => {
                    self.inner
                        .metrics
                        .requests_failed
                        .fetch_add(1, Ordering::Relaxed);
                    return Err(ClientError::Codec(err));
                }
            };

            let outcome = self
                .inner
                .pool
                .send_frame(&target_endpoint, request_id, wire_frame, attempt_deadline)
                .await;

            let (retry_kind, last_error, immediate_retry) = match outcome {
                Ok(resp) => match resp.status {
                    Status::Ok => match resp.payload {
                        ResponsePayloadV2::Data(data_resp) => {
                            self.inner
                                .metrics
                                .requests_succeeded
                                .fetch_add(1, Ordering::Relaxed);
                            return Ok(data_resp);
                        }
                        other => {
                            self.inner
                                .metrics
                                .requests_failed
                                .fetch_add(1, Ordering::Relaxed);
                            return Err(ClientError::Decode(format!(
                                "expected DataResponse payload for Status::Ok, got {other:?}"
                            )));
                        }
                    },
                    Status::DomainError => {
                        self.inner
                            .metrics
                            .domain_errors_received
                            .fetch_add(1, Ordering::Relaxed);
                        self.inner
                            .metrics
                            .requests_failed
                            .fetch_add(1, Ordering::Relaxed);
                        return match resp.payload {
                            ResponsePayloadV2::DomainError(err) => Err(ClientError::Data(err)),
                            other => Err(ClientError::Decode(format!(
                                "expected DomainError payload, got {other:?}"
                            ))),
                        };
                    }
                    Status::WrongShard
                    | Status::MalformedRequest
                    | Status::UnsupportedVersion
                    | Status::InternalError
                    | Status::NotFound => {
                        self.inner
                            .metrics
                            .requests_failed
                            .fetch_add(1, Ordering::Relaxed);
                        return Err(ClientError::Protocol(resp.status));
                    }
                    Status::StaleRouteOrNotOwner => {
                        self.inner
                            .metrics
                            .redirects_received
                            .fetch_add(1, Ordering::Relaxed);
                        let target_changed = self
                            .handle_redirect_response(
                                shard_id,
                                &target_endpoint,
                                resp.payload,
                                gen_before,
                                attempt_deadline,
                            )
                            .await;
                        (
                            RetryKind::StaleRoute,
                            ClientError::Protocol(Status::StaleRouteOrNotOwner),
                            target_changed && attempt == 1,
                        )
                    }
                    Status::Overloaded => (
                        RetryKind::Overloaded,
                        ClientError::Protocol(Status::Overloaded),
                        false,
                    ),
                    Status::ClosedOrUnavailable => {
                        self.handle_unavailable_or_transport(
                            shard_id,
                            &target_endpoint,
                            gen_before,
                            true,
                            attempt_deadline,
                        )
                        .await;
                        (
                            RetryKind::Unavailable,
                            ClientError::Protocol(Status::ClosedOrUnavailable),
                            false,
                        )
                    }
                    Status::DuplicateInflightRequestId => (
                        RetryKind::DuplicateRequestId,
                        ClientError::Protocol(Status::DuplicateInflightRequestId),
                        false,
                    ),
                },
                Err(MuxError::PreSend(err)) => {
                    self.handle_unavailable_or_transport(
                        shard_id,
                        &target_endpoint,
                        gen_before,
                        false,
                        attempt_deadline,
                    )
                    .await;
                    (RetryKind::Transport, err, false)
                }
                Err(MuxError::PostSend(err)) => {
                    let safe_to_retry =
                        op.is_read_only() || !op.requires_default_idempotency() || token.is_some();
                    if !safe_to_retry {
                        self.inner
                            .metrics
                            .requests_failed
                            .fetch_add(1, Ordering::Relaxed);
                        return Err(ClientError::AmbiguousOutcome);
                    }
                    self.handle_unavailable_or_transport(
                        shard_id,
                        &target_endpoint,
                        gen_before,
                        false,
                        attempt_deadline,
                    )
                    .await;
                    (RetryKind::Transport, err, false)
                }
            };

            if attempt == policy.max_attempts || self.inner.config.clock.now_ms() >= deadline_ms {
                self.inner
                    .metrics
                    .requests_failed
                    .fetch_add(1, Ordering::Relaxed);
                if self.inner.config.clock.now_ms() >= deadline_ms {
                    return Err(ClientError::Timeout);
                }
                return Err(ClientError::RetriesExhausted {
                    attempts: attempt,
                    last_error: Box::new(last_error),
                });
            }

            self.inner.metrics.record_retry(retry_kind);
            if !immediate_retry {
                if let Err(timeout_err) = self.sleep_backoff(attempt, policy, deadline_ms).await {
                    self.inner
                        .metrics
                        .requests_failed
                        .fetch_add(1, Ordering::Relaxed);
                    return Err(timeout_err);
                }
            } else if self.inner.config.clock.now_ms() >= deadline_ms {
                self.inner
                    .metrics
                    .requests_failed
                    .fetch_add(1, Ordering::Relaxed);
                return Err(ClientError::Timeout);
            }
        }

        self.inner
            .metrics
            .requests_failed
            .fetch_add(1, Ordering::Relaxed);
        Err(ClientError::Timeout)
    }

    fn should_mint_token(&self, op: &DataCommand) -> bool {
        if op.is_read_only() {
            return false;
        }
        match self.inner.config.idempotency_mode {
            IdempotencyMode::DefaultNonIdempotent => op.requires_default_idempotency(),
            IdempotencyMode::AllWrites => true,
            IdempotencyMode::Disabled => false,
        }
    }

    fn allocate_request_id(&self) -> u64 {
        loop {
            let id = self.inner.next_request_id.fetch_add(1, Ordering::Relaxed);
            if id != 0 {
                return id;
            }
        }
    }

    async fn sleep_backoff(
        &self,
        attempt: usize,
        policy: RetryPolicy,
        deadline_ms: u64,
    ) -> Result<(), ClientError> {
        let now_ms = self.inner.config.clock.now_ms();
        if now_ms >= deadline_ms {
            return Err(ClientError::Timeout);
        }
        let backoff_ms = {
            let mut rng = self.inner.rng.lock().unwrap_or_else(|e| e.into_inner());
            policy.backoff_ms_for_retry(attempt, &mut rng)
        };
        let remaining_ms = deadline_ms - now_ms;
        let sleep_ms = backoff_ms.min(remaining_ms);
        if sleep_ms > 0 {
            self.inner.transport.sleep_ms(sleep_ms).await;
        }
        if self.inner.config.clock.now_ms() >= deadline_ms {
            return Err(ClientError::Timeout);
        }
        Ok(())
    }

    async fn ensure_target_endpoint(
        &self,
        shard_id: u16,
        deadline_ms: u64,
    ) -> Result<String, ClientError> {
        if let Some(ep) = self
            .inner
            .route_cache
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .resolve_target(shard_id)
        {
            return Ok(ep);
        }

        let _gate = self.lock_refresh_until(deadline_ms).await?;
        if let Some(ep) = self
            .inner
            .route_cache
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .resolve_target(shard_id)
        {
            return Ok(ep);
        }

        match self
            .query_topology_once(None, None, true, deadline_ms)
            .await
        {
            Ok(_) => self
                .inner
                .route_cache
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .resolve_target(shard_id)
                .ok_or(ClientError::Protocol(Status::ClosedOrUnavailable)),
            Err(MuxError::PreSend(err) | MuxError::PostSend(err)) => Err(err),
        }
    }

    async fn handle_redirect_response(
        &self,
        shard_id: u16,
        failed_endpoint: &str,
        payload: ResponsePayloadV2,
        gen_before: u64,
        deadline_ms: u64,
    ) -> bool {
        let outcome = match payload {
            ResponsePayloadV2::Redirect(redirect) => self
                .inner
                .route_cache
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .apply_redirect(shard_id, failed_endpoint, &redirect),
            _ => {
                let rotated = self
                    .inner
                    .route_cache
                    .write()
                    .unwrap_or_else(|e| e.into_inner())
                    .rotate_voter(shard_id, failed_endpoint);
                if rotated {
                    RedirectApplyOutcome::RotatedVoter
                } else {
                    RedirectApplyOutcome::NeedsTopologyRefresh
                }
            }
        };

        match outcome {
            RedirectApplyOutcome::Updated | RedirectApplyOutcome::RotatedVoter => {
                let new_target = self
                    .inner
                    .route_cache
                    .read()
                    .unwrap_or_else(|e| e.into_inner())
                    .resolve_target(shard_id);
                new_target.is_some_and(|ep| ep != failed_endpoint)
            }
            RedirectApplyOutcome::IgnoredStale | RedirectApplyOutcome::NeedsTopologyRefresh => {
                self.coalesced_refresh_after_failure(
                    shard_id,
                    failed_endpoint,
                    gen_before,
                    deadline_ms,
                )
                .await;
                let new_target = self
                    .inner
                    .route_cache
                    .read()
                    .unwrap_or_else(|e| e.into_inner())
                    .resolve_target(shard_id);
                new_target.is_some_and(|ep| ep != failed_endpoint)
            }
        }
    }

    async fn handle_unavailable_or_transport(
        &self,
        shard_id: u16,
        failed_endpoint: &str,
        gen_before: u64,
        allow_fallback_refresh: bool,
        deadline_ms: u64,
    ) {
        let rotated = self
            .inner
            .route_cache
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .rotate_voter(shard_id, failed_endpoint);
        let fallback_active = self
            .inner
            .route_cache
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .is_fallback_active();
        if !rotated || (allow_fallback_refresh && !fallback_active) {
            self.coalesced_refresh_after_failure(
                shard_id,
                failed_endpoint,
                gen_before,
                deadline_ms,
            )
            .await;
        }
    }

    async fn coalesced_refresh_after_failure(
        &self,
        shard_id: u16,
        failed_endpoint: &str,
        gen_before: u64,
        deadline_ms: u64,
    ) {
        let Ok(_gate) = self.lock_refresh_until(deadline_ms).await else {
            return;
        };
        let current_gen = self
            .inner
            .route_cache
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .generation();
        if current_gen != gen_before {
            let still_same = self
                .inner
                .route_cache
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .resolve_target(shard_id)
                .is_some_and(|ep| ep == failed_endpoint);
            if !still_same {
                return;
            }
        }
        let _ = self
            .query_topology_once(None, Some(failed_endpoint), true, deadline_ms)
            .await;
    }

    async fn query_topology_once(
        &self,
        min_epoch: Option<PlacementEpoch>,
        avoid_endpoint: Option<&str>,
        allow_local_fallback: bool,
        deadline_ms: u64,
    ) -> Result<Option<TopologySnapshot>, MuxError> {
        let candidates = {
            let cache = self
                .inner
                .route_cache
                .read()
                .unwrap_or_else(|e| e.into_inner());
            let mut rng = self.inner.rng.lock().unwrap_or_else(|e| e.into_inner());
            cache.candidate_topology_endpoints(&mut rng, avoid_endpoint)
        };

        let mut saw_unavailable = false;
        let mut reachable_unavailable = Vec::new();
        let mut last_err: Option<MuxError> = None;

        for endpoint in candidates {
            let now_ms = self.inner.config.clock.now_ms();
            if now_ms >= deadline_ms {
                return Err(MuxError::PreSend(ClientError::Timeout));
            }
            let request_id = self.allocate_request_id();
            let req = RequestV2 {
                request_id,
                shard_id: 0,
                token: None,
                payload: RequestPayloadV2::TopologyQuery { min_epoch },
            };
            let wire_frame = match encode_request_v2(&req, self.inner.config.codec_limits) {
                Ok(frame) => frame,
                Err(err) => return Err(MuxError::PreSend(ClientError::Codec(err))),
            };

            let query_deadline = deadline_ms
                .min(now_ms.saturating_add(self.inner.config.retry_policy.per_attempt_timeout_ms));
            let res = self
                .inner
                .pool
                .send_frame(&endpoint, request_id, wire_frame, query_deadline)
                .await;

            if !matches!(res, Err(MuxError::PreSend(_))) {
                self.inner
                    .metrics
                    .topology_refreshes
                    .fetch_add(1, Ordering::Relaxed);
            }

            match res {
                Ok(resp) => match resp.status {
                    Status::Ok => match resp.payload {
                        ResponsePayloadV2::Topology(snapshot) => {
                            let mut cache = self
                                .inner
                                .route_cache
                                .write()
                                .unwrap_or_else(|e| e.into_inner());
                            cache.apply_topology(snapshot.clone());
                            self.inner.pool.retire_stale(&cache);
                            return Ok(Some(snapshot));
                        }
                        other => {
                            last_err = Some(MuxError::PostSend(ClientError::Decode(format!(
                                "expected TopologySnapshot payload, got {other:?}"
                            ))));
                        }
                    },
                    Status::ClosedOrUnavailable => {
                        saw_unavailable = true;
                        reachable_unavailable.push(endpoint);
                        last_err = Some(MuxError::PostSend(ClientError::Protocol(
                            Status::ClosedOrUnavailable,
                        )));
                    }
                    other => {
                        last_err = Some(MuxError::PostSend(ClientError::Protocol(other)));
                    }
                },
                Err(err) => {
                    last_err = Some(err);
                }
            }
        }

        if allow_local_fallback && saw_unavailable {
            let mut cache = self
                .inner
                .route_cache
                .write()
                .unwrap_or_else(|e| e.into_inner());
            if cache.topology().is_none() {
                cache.activate_fallback(reachable_unavailable);
                return Ok(None);
            }
        }

        Err(last_err.unwrap_or(MuxError::PreSend(ClientError::Protocol(
            Status::ClosedOrUnavailable,
        ))))
    }
}

/// Encodes Rust keys, values, hash fields, or collection members into raw bytes
/// for Compact Data Plane v2 requests (`REQ-P2-SDK-006`).
pub trait KvEncode {
    fn encode_kv(&self) -> Vec<u8>;
}

/// Decodes raw bytes returned by Compact Data Plane v2 responses into a typed
/// Rust value (`REQ-P2-SDK-006`).
pub trait KvDecode: Sized {
    fn decode_kv(bytes: &[u8]) -> Result<Self, ClientError>;
}

/// Explicit JSON value wrapper implementing [`KvEncode`] and [`KvDecode`] via `serde_json`.
#[derive(
    Clone, Copy, Debug, Default, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize,
)]
pub struct Json<T>(pub T);

impl<T> Json<T> {
    pub fn into_inner(self) -> T {
        self.0
    }
}

impl<T: serde::Serialize> Json<T> {
    pub fn try_encode(&self) -> Result<Vec<u8>, ClientError> {
        serde_json::to_vec(&self.0)
            .map_err(|e| ClientError::Decode(format!("invalid JSON encode: {e}")))
    }
}

impl<T> Deref for Json<T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<T> DerefMut for Json<T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl<T> From<T> for Json<T> {
    fn from(value: T) -> Self {
        Self(value)
    }
}

impl<T: KvEncode + ?Sized> KvEncode for &T {
    fn encode_kv(&self) -> Vec<u8> {
        (**self).encode_kv()
    }
}

impl KvEncode for [u8] {
    fn encode_kv(&self) -> Vec<u8> {
        self.to_vec()
    }
}

impl KvEncode for Vec<u8> {
    fn encode_kv(&self) -> Vec<u8> {
        self.clone()
    }
}

impl KvEncode for str {
    fn encode_kv(&self) -> Vec<u8> {
        self.as_bytes().to_vec()
    }
}

impl KvEncode for String {
    fn encode_kv(&self) -> Vec<u8> {
        self.as_bytes().to_vec()
    }
}

impl<const N: usize> KvEncode for [u8; N] {
    fn encode_kv(&self) -> Vec<u8> {
        self.to_vec()
    }
}

impl KvEncode for i64 {
    fn encode_kv(&self) -> Vec<u8> {
        self.to_string().into_bytes()
    }
}

impl KvEncode for u64 {
    fn encode_kv(&self) -> Vec<u8> {
        self.to_string().into_bytes()
    }
}

impl KvEncode for i32 {
    fn encode_kv(&self) -> Vec<u8> {
        self.to_string().into_bytes()
    }
}

impl KvEncode for u32 {
    fn encode_kv(&self) -> Vec<u8> {
        self.to_string().into_bytes()
    }
}

impl<T: serde::Serialize> KvEncode for Json<T> {
    fn encode_kv(&self) -> Vec<u8> {
        serde_json::to_vec(&self.0).expect("Json<T> value must serialize to JSON")
    }
}

fn decode_canonical_int<T>(bytes: &[u8], type_name: &'static str) -> Result<T, ClientError>
where
    T: std::str::FromStr,
    T::Err: fmt::Display,
{
    let s = std::str::from_utf8(bytes)
        .map_err(|e| ClientError::Decode(format!("invalid UTF-8 for {type_name}: {e}")))?;
    if s.is_empty() || s.trim() != s || s.starts_with('+') {
        return Err(ClientError::Decode(format!(
            "non-canonical decimal ASCII for {type_name}: {s:?}"
        )));
    }
    s.parse::<T>()
        .map_err(|e| ClientError::Decode(format!("invalid {type_name} value {s:?}: {e}")))
}

impl KvDecode for Vec<u8> {
    fn decode_kv(bytes: &[u8]) -> Result<Self, ClientError> {
        Ok(bytes.to_vec())
    }
}

impl KvDecode for String {
    fn decode_kv(bytes: &[u8]) -> Result<Self, ClientError> {
        String::from_utf8(bytes.to_vec())
            .map_err(|e| ClientError::Decode(format!("invalid UTF-8 string: {e}")))
    }
}

impl<const N: usize> KvDecode for [u8; N] {
    fn decode_kv(bytes: &[u8]) -> Result<Self, ClientError> {
        bytes.try_into().map_err(|_| {
            ClientError::Decode(format!(
                "expected fixed byte array of length {N}, got {} bytes",
                bytes.len()
            ))
        })
    }
}

impl KvDecode for i64 {
    fn decode_kv(bytes: &[u8]) -> Result<Self, ClientError> {
        decode_canonical_int(bytes, "i64")
    }
}

impl KvDecode for u64 {
    fn decode_kv(bytes: &[u8]) -> Result<Self, ClientError> {
        decode_canonical_int(bytes, "u64")
    }
}

impl KvDecode for i32 {
    fn decode_kv(bytes: &[u8]) -> Result<Self, ClientError> {
        decode_canonical_int(bytes, "i32")
    }
}

impl KvDecode for u32 {
    fn decode_kv(bytes: &[u8]) -> Result<Self, ClientError> {
        decode_canonical_int(bytes, "u32")
    }
}

impl<T: serde::de::DeserializeOwned> KvDecode for Json<T> {
    fn decode_kv(bytes: &[u8]) -> Result<Self, ClientError> {
        serde_json::from_slice(bytes)
            .map(Json)
            .map_err(|e| ClientError::Decode(format!("invalid JSON: {e}")))
    }
}

fn expect_mutation(resp: DataResponse) -> Result<MutationResult, ClientError> {
    match resp {
        DataResponse::Mutation(res) => Ok(res),
        other => Err(ClientError::Decode(format!(
            "expected DataResponse::Mutation, got {other:?}"
        ))),
    }
}

fn expect_uint(resp: DataResponse) -> Result<u64, ClientError> {
    match resp {
        DataResponse::Uint(v) => Ok(v),
        other => Err(ClientError::Decode(format!(
            "expected DataResponse::Uint, got {other:?}"
        ))),
    }
}

fn expect_opt_uint(resp: DataResponse) -> Result<Option<u64>, ClientError> {
    match resp {
        DataResponse::OptUint(v) => Ok(v),
        other => Err(ClientError::Decode(format!(
            "expected DataResponse::OptUint, got {other:?}"
        ))),
    }
}

fn expect_int(resp: DataResponse) -> Result<i64, ClientError> {
    match resp {
        DataResponse::Int(v) => Ok(v),
        other => Err(ClientError::Decode(format!(
            "expected DataResponse::Int, got {other:?}"
        ))),
    }
}

fn expect_opt_int(resp: DataResponse) -> Result<Option<i64>, ClientError> {
    match resp {
        DataResponse::OptInt(v) => Ok(v),
        other => Err(ClientError::Decode(format!(
            "expected DataResponse::OptInt, got {other:?}"
        ))),
    }
}

fn expect_bool(resp: DataResponse) -> Result<bool, ClientError> {
    match resp {
        DataResponse::Bool(v) => Ok(v),
        other => Err(ClientError::Decode(format!(
            "expected DataResponse::Bool, got {other:?}"
        ))),
    }
}

fn expect_opt_bytes(resp: DataResponse) -> Result<Option<Vec<u8>>, ClientError> {
    match resp {
        DataResponse::OptBytes(v) => Ok(v),
        other => Err(ClientError::Decode(format!(
            "expected DataResponse::OptBytes, got {other:?}"
        ))),
    }
}

fn expect_bytes_list(resp: DataResponse) -> Result<Vec<Vec<u8>>, ClientError> {
    match resp {
        DataResponse::BytesList(v) => Ok(v),
        other => Err(ClientError::Decode(format!(
            "expected DataResponse::BytesList, got {other:?}"
        ))),
    }
}

fn expect_scored_members(resp: DataResponse) -> Result<Vec<(Vec<u8>, TotalF64)>, ClientError> {
    match resp {
        DataResponse::ScoredMembers(v) => Ok(v),
        other => Err(ClientError::Decode(format!(
            "expected DataResponse::ScoredMembers, got {other:?}"
        ))),
    }
}

fn decode_bytes_vec<V: KvDecode>(items: Vec<Vec<u8>>) -> Result<Vec<V>, ClientError> {
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        out.push(V::decode_kv(&item)?);
    }
    Ok(out)
}

fn decode_scored_members<M: KvDecode>(
    items: Vec<(Vec<u8>, TotalF64)>,
) -> Result<Vec<(M, f64)>, ClientError> {
    let mut out = Vec::with_capacity(items.len());
    for (member, score) in items {
        out.push((M::decode_kv(&member)?, score.get()));
    }
    Ok(out)
}

/// Fluent builder for `DataCommand::Set` with CAS conditions, TTL specs,
/// previous-value return, and explicit idempotency token override (`REQ-P2-SDK-007`).
#[must_use = "call .send().await to execute the SET command"]
pub struct SetBuilder<'a> {
    client: &'a HomeKvClient,
    key: Vec<u8>,
    value: Vec<u8>,
    condition: SetCondition,
    ttl: TtlSpec,
    return_prev: bool,
    token: Option<IdempotencyToken>,
}

impl<'a> SetBuilder<'a> {
    pub fn nx(mut self) -> Self {
        self.condition = SetCondition::IfAbsent;
        self
    }

    pub fn xx(mut self) -> Self {
        self.condition = SetCondition::IfPresent;
        self
    }

    pub fn if_version(mut self, version: u64) -> Self {
        self.condition = SetCondition::IfVersion(version);
        self
    }

    pub fn if_value_eq(mut self, expected: impl KvEncode) -> Self {
        self.condition = SetCondition::IfValueEq(expected.encode_kv());
        self
    }

    pub fn condition(mut self, condition: SetCondition) -> Self {
        self.condition = condition;
        self
    }

    pub fn ttl(mut self, duration: Duration) -> Self {
        let ms = u64::try_from(duration.as_millis()).unwrap_or(u64::MAX);
        self.ttl = TtlSpec::RelativeMs(ms);
        self
    }

    pub fn ttl_ms(mut self, milliseconds: u64) -> Self {
        self.ttl = TtlSpec::RelativeMs(milliseconds);
        self
    }

    pub fn expire_at_ms(mut self, unix_ms: u64) -> Self {
        self.ttl = TtlSpec::AbsoluteMs(unix_ms);
        self
    }

    pub fn keep_ttl(mut self) -> Self {
        self.ttl = TtlSpec::Keep;
        self
    }

    pub fn clear_ttl(mut self) -> Self {
        self.ttl = TtlSpec::Clear;
        self
    }

    pub fn ttl_spec(mut self, ttl: TtlSpec) -> Self {
        self.ttl = ttl;
        self
    }

    pub fn return_prev(mut self) -> Self {
        self.return_prev = true;
        self
    }

    pub fn with_token(mut self, token: IdempotencyToken) -> Self {
        self.token = Some(token);
        self
    }

    pub async fn send(self) -> Result<MutationResult, ClientError> {
        let resp = self
            .client
            .execute_command_with_token(
                DataCommand::Set {
                    key: self.key,
                    value: self.value,
                    condition: self.condition,
                    ttl: self.ttl,
                    return_prev: self.return_prev,
                },
                self.token,
            )
            .await?;
        expect_mutation(resp)
    }
}

/// Fluent builder for conditional `DataCommand::Del` with CAS guards,
/// previous-value return, and explicit idempotency token override (`REQ-P2-SDK-007`).
#[must_use = "call .send().await to execute the DEL command"]
pub struct DelBuilder<'a> {
    client: &'a HomeKvClient,
    key: Vec<u8>,
    condition: DeleteCondition,
    return_prev: bool,
    token: Option<IdempotencyToken>,
}

impl<'a> DelBuilder<'a> {
    pub fn if_version(mut self, version: u64) -> Self {
        self.condition = DeleteCondition::IfVersion(version);
        self
    }

    pub fn if_value_eq(mut self, expected: impl KvEncode) -> Self {
        self.condition = DeleteCondition::IfValueEq(expected.encode_kv());
        self
    }

    pub fn condition(mut self, condition: DeleteCondition) -> Self {
        self.condition = condition;
        self
    }

    pub fn return_prev(mut self) -> Self {
        self.return_prev = true;
        self
    }

    pub fn with_token(mut self, token: IdempotencyToken) -> Self {
        self.token = Some(token);
        self
    }

    pub async fn send(self) -> Result<MutationResult, ClientError> {
        let resp = self
            .client
            .execute_command_with_token(
                DataCommand::Del {
                    key: self.key,
                    condition: self.condition,
                    return_prev: self.return_prev,
                },
                self.token,
            )
            .await?;
        expect_mutation(resp)
    }
}

impl HomeKvClient {
    pub async fn get<V: KvDecode>(&self, key: impl KvEncode) -> Result<Option<V>, ClientError> {
        let resp = self
            .execute_command(DataCommand::Get {
                key: key.encode_kv(),
            })
            .await?;
        match expect_opt_bytes(resp)? {
            Some(raw) => V::decode_kv(&raw).map(Some),
            None => Ok(None),
        }
    }

    pub async fn get_bytes(&self, key: impl KvEncode) -> Result<Option<Vec<u8>>, ClientError> {
        self.get::<Vec<u8>>(key).await
    }

    pub async fn get_with_meta(
        &self,
        key: impl KvEncode,
    ) -> Result<Option<BytesMetaView>, ClientError> {
        let resp = self
            .execute_command(DataCommand::GetWithMeta {
                key: key.encode_kv(),
            })
            .await?;
        match resp {
            DataResponse::BytesWithMeta(view) => Ok(view),
            other => Err(ClientError::Decode(format!(
                "expected DataResponse::BytesWithMeta, got {other:?}"
            ))),
        }
    }

    pub async fn inspect(&self, key: impl KvEncode) -> Result<Option<EntryRecord>, ClientError> {
        let resp = self
            .execute_command(DataCommand::Inspect {
                key: key.encode_kv(),
            })
            .await?;
        match resp {
            DataResponse::Entry(entry) => Ok(entry),
            other => Err(ClientError::Decode(format!(
                "expected DataResponse::Entry, got {other:?}"
            ))),
        }
    }

    pub fn set(&self, key: impl KvEncode, value: impl KvEncode) -> SetBuilder<'_> {
        SetBuilder {
            client: self,
            key: key.encode_kv(),
            value: value.encode_kv(),
            condition: SetCondition::Always,
            ttl: TtlSpec::Clear,
            return_prev: false,
            token: None,
        }
    }

    pub async fn get_set(
        &self,
        key: impl KvEncode,
        value: impl KvEncode,
    ) -> Result<Option<DataValue>, ClientError> {
        let resp = self
            .execute_command(DataCommand::GetSet {
                key: key.encode_kv(),
                value: value.encode_kv(),
            })
            .await?;
        match resp {
            DataResponse::PrevValue(prev) => Ok(prev),
            other => Err(ClientError::Decode(format!(
                "expected DataResponse::PrevValue, got {other:?}"
            ))),
        }
    }

    pub async fn append(
        &self,
        key: impl KvEncode,
        suffix: impl KvEncode,
    ) -> Result<u64, ClientError> {
        let resp = self
            .execute_command(DataCommand::Append {
                key: key.encode_kv(),
                suffix: suffix.encode_kv(),
            })
            .await?;
        expect_uint(resp)
    }

    pub async fn strlen(&self, key: impl KvEncode) -> Result<u64, ClientError> {
        let resp = self
            .execute_command(DataCommand::StrLen {
                key: key.encode_kv(),
            })
            .await?;
        expect_uint(resp)
    }

    pub async fn del(&self, key: impl KvEncode) -> Result<bool, ClientError> {
        self.delete_if(key).send().await.map(|res| res.applied)
    }

    pub fn delete_if(&self, key: impl KvEncode) -> DelBuilder<'_> {
        DelBuilder {
            client: self,
            key: key.encode_kv(),
            condition: DeleteCondition::Always,
            return_prev: false,
            token: None,
        }
    }

    pub async fn exists(&self, key: impl KvEncode) -> Result<bool, ClientError> {
        let resp = self
            .execute_command(DataCommand::Exists {
                key: key.encode_kv(),
            })
            .await?;
        expect_bool(resp)
    }

    pub async fn key_type(&self, key: impl KvEncode) -> Result<Option<ValueType>, ClientError> {
        let resp = self
            .execute_command(DataCommand::Type {
                key: key.encode_kv(),
            })
            .await?;
        match resp {
            DataResponse::OptType(ty) => Ok(ty),
            other => Err(ClientError::Decode(format!(
                "expected DataResponse::OptType, got {other:?}"
            ))),
        }
    }

    pub async fn expire(&self, key: impl KvEncode, seconds: i64) -> Result<bool, ClientError> {
        let resp = self
            .execute_command(DataCommand::Expire {
                key: key.encode_kv(),
                seconds,
            })
            .await?;
        expect_bool(resp)
    }

    pub async fn pexpire(
        &self,
        key: impl KvEncode,
        milliseconds: i64,
    ) -> Result<bool, ClientError> {
        let resp = self
            .execute_command(DataCommand::PExpire {
                key: key.encode_kv(),
                milliseconds,
            })
            .await?;
        expect_bool(resp)
    }

    pub async fn expire_at(
        &self,
        key: impl KvEncode,
        unix_seconds: i64,
    ) -> Result<bool, ClientError> {
        let resp = self
            .execute_command(DataCommand::ExpireAt {
                key: key.encode_kv(),
                unix_seconds,
            })
            .await?;
        expect_bool(resp)
    }

    pub async fn pexpire_at(&self, key: impl KvEncode, unix_ms: i64) -> Result<bool, ClientError> {
        let resp = self
            .execute_command(DataCommand::PExpireAt {
                key: key.encode_kv(),
                unix_ms,
            })
            .await?;
        expect_bool(resp)
    }

    pub async fn persist(&self, key: impl KvEncode) -> Result<bool, ClientError> {
        let resp = self
            .execute_command(DataCommand::Persist {
                key: key.encode_kv(),
            })
            .await?;
        expect_bool(resp)
    }

    pub async fn ttl(&self, key: impl KvEncode) -> Result<i64, ClientError> {
        let resp = self
            .execute_command(DataCommand::Ttl {
                key: key.encode_kv(),
            })
            .await?;
        expect_int(resp)
    }

    pub async fn pttl(&self, key: impl KvEncode) -> Result<i64, ClientError> {
        let resp = self
            .execute_command(DataCommand::PTtl {
                key: key.encode_kv(),
            })
            .await?;
        expect_int(resp)
    }

    pub async fn topology(&self) -> Result<TopologySnapshot, ClientError> {
        self.refresh_topology(None).await
    }

    /// Execute a bounded ordered range scan against a single logical shard
    /// (`0..=MAX_SHARD_ID`), following route redirects and retries.
    pub async fn scan_shard(
        &self,
        shard_id: u16,
        query: crate::data_plane::ShardScanQuery,
    ) -> Result<crate::data_plane::ShardScanPage, ClientError> {
        if shard_id > crate::data_plane::MAX_SHARD_ID {
            return Err(ClientError::Protocol(Status::WrongShard));
        }
        crate::data_plane::validate_shard_scan_query(None, &query, self.inner.config.codec_limits)
            .map_err(ClientError::Codec)?;

        let policy = &self.inner.config.retry_policy;
        let deadline_ms = self
            .inner
            .config
            .clock
            .now_ms()
            .saturating_add(policy.request_timeout_ms);

        for attempt in 1..=policy.max_attempts {
            let now_ms = self.inner.config.clock.now_ms();
            if now_ms >= deadline_ms {
                self.inner
                    .metrics
                    .requests_failed
                    .fetch_add(1, Ordering::Relaxed);
                return Err(ClientError::Timeout);
            }
            let attempt_deadline =
                deadline_ms.min(now_ms.saturating_add(policy.per_attempt_timeout_ms));
            let target_endpoint = match self
                .ensure_target_endpoint(shard_id, attempt_deadline)
                .await
            {
                Ok(ep) => ep,
                Err(err) => {
                    if attempt == policy.max_attempts {
                        self.inner
                            .metrics
                            .requests_failed
                            .fetch_add(1, Ordering::Relaxed);
                        return Err(err);
                    }
                    self.inner.metrics.record_retry(RetryKind::Transport);
                    self.sleep_backoff(attempt, *policy, deadline_ms).await?;
                    continue;
                }
            };
            let gen_before = self
                .inner
                .route_cache
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .generation();
            let request_id = self.allocate_request_id();
            let request = RequestV2 {
                request_id,
                shard_id,
                token: None,
                payload: RequestPayloadV2::ShardScan(query.clone()),
            };
            let wire_frame = encode_request_v2(&request, self.inner.config.codec_limits)
                .map_err(ClientError::Codec)?;
            let outcome = self
                .inner
                .pool
                .send_frame(&target_endpoint, request_id, wire_frame, attempt_deadline)
                .await;
            let (retry_kind, last_error, immediate_retry) = match outcome {
                Ok(resp) => match resp.status {
                    Status::Ok => match resp.payload {
                        ResponsePayloadV2::ShardScan(page) => {
                            self.inner
                                .metrics
                                .requests_succeeded
                                .fetch_add(1, Ordering::Relaxed);
                            return Ok(page);
                        }
                        other => {
                            self.inner
                                .metrics
                                .requests_failed
                                .fetch_add(1, Ordering::Relaxed);
                            return Err(ClientError::Decode(format!(
                                "expected ShardScan payload for Status::Ok, got {other:?}"
                            )));
                        }
                    },
                    Status::StaleRouteOrNotOwner => {
                        self.inner
                            .metrics
                            .redirects_received
                            .fetch_add(1, Ordering::Relaxed);
                        let target_changed = self
                            .handle_redirect_response(
                                shard_id,
                                &target_endpoint,
                                resp.payload,
                                gen_before,
                                attempt_deadline,
                            )
                            .await;
                        (
                            RetryKind::StaleRoute,
                            ClientError::Protocol(Status::StaleRouteOrNotOwner),
                            target_changed && attempt == 1,
                        )
                    }
                    Status::Overloaded => (
                        RetryKind::Overloaded,
                        ClientError::Protocol(Status::Overloaded),
                        false,
                    ),
                    Status::ClosedOrUnavailable => {
                        self.handle_unavailable_or_transport(
                            shard_id,
                            &target_endpoint,
                            gen_before,
                            true,
                            attempt_deadline,
                        )
                        .await;
                        (
                            RetryKind::Unavailable,
                            ClientError::Protocol(Status::ClosedOrUnavailable),
                            false,
                        )
                    }
                    status => {
                        self.inner
                            .metrics
                            .requests_failed
                            .fetch_add(1, Ordering::Relaxed);
                        return Err(ClientError::Protocol(status));
                    }
                },
                Err(_) => {
                    self.handle_unavailable_or_transport(
                        shard_id,
                        &target_endpoint,
                        gen_before,
                        false,
                        attempt_deadline,
                    )
                    .await;
                    (
                        RetryKind::Transport,
                        ClientError::Protocol(Status::ClosedOrUnavailable),
                        false,
                    )
                }
            };
            if attempt == policy.max_attempts {
                self.inner
                    .metrics
                    .requests_failed
                    .fetch_add(1, Ordering::Relaxed);
                return Err(ClientError::RetriesExhausted {
                    attempts: attempt,
                    last_error: Box::new(last_error),
                });
            }
            self.inner.metrics.record_retry(retry_kind);
            if !immediate_retry {
                self.sleep_backoff(attempt, *policy, deadline_ms).await?;
            }
        }
        Err(ClientError::Timeout)
    }

    /// Execute a globally ordered `k`-way min-heap merge scan across all
    /// `LOGICAL_SHARD_COUNT` shards with bounded concurrency.
    pub async fn scan(
        &self,
        query: crate::data_plane::ShardScanQuery,
    ) -> Result<crate::data_plane::ShardScanPage, ClientError> {
        crate::data_plane::validate_shard_scan_query(None, &query, self.inner.config.codec_limits)
            .map_err(ClientError::Codec)?;
        if crate::data_plane::compute_effective_scan_range(
            &query.start_key,
            query.end_key.as_deref(),
            query.prefix.as_deref(),
        )
        .is_none()
        {
            return Ok(crate::data_plane::ShardScanPage {
                entries: Vec::new(),
                next_start_key: None,
            });
        }

        const SCAN_CONCURRENCY: usize = 32;
        let shard_count = crate::storage::LOGICAL_SHARD_COUNT as usize;
        let sem = Arc::new(tokio::sync::Semaphore::new(SCAN_CONCURRENCY));
        let mut handles = Vec::with_capacity(shard_count);
        for shard_id in 0..crate::storage::LOGICAL_SHARD_COUNT {
            let client = self.clone();
            let q = query.clone();
            let s = Arc::clone(&sem);
            handles.push(tokio::spawn(async move {
                let _permit = s
                    .acquire_owned()
                    .await
                    .map_err(|_| ClientError::Protocol(Status::ClosedOrUnavailable))?;
                let page = client.scan_shard(shard_id, q).await?;
                Ok::<(u16, crate::data_plane::ShardScanPage), ClientError>((shard_id, page))
            }));
        }

        let mut pages: Vec<(u16, crate::data_plane::ShardScanPage)> =
            Vec::with_capacity(shard_count);
        for h in handles {
            let res = h
                .await
                .map_err(|_| ClientError::Protocol(Status::InternalError))??;
            if !res.1.entries.is_empty() || res.1.next_start_key.is_some() {
                pages.push(res);
            }
        }

        // k-way min-heap over (key, shard_idx, entry_idx) using Reverse.
        // Also track the minimum unfetched `next_start_key` among shards whose
        // returned page ended early (frame/limit truncation) so we never emit a
        // key past a missing earlier key from another shard.
        let mut heap: std::collections::BinaryHeap<std::cmp::Reverse<(Vec<u8>, usize, usize)>> =
            std::collections::BinaryHeap::new();
        let mut earliest_cursor: Option<Vec<u8>> = None;
        let update_cursor = |cur: &mut Option<Vec<u8>>, cand: &[u8]| {
            if cur.as_deref().is_none_or(|c| cand < c) {
                *cur = Some(cand.to_vec());
            }
        };

        for (p_idx, (_, page)) in pages.iter().enumerate() {
            if let Some(first) = page.entries.first() {
                heap.push(std::cmp::Reverse((first.key.clone(), p_idx, 0)));
            } else if let Some(ref next) = page.next_start_key {
                update_cursor(&mut earliest_cursor, next);
            }
        }

        let limit = query.limit as usize;
        let mut merged = Vec::with_capacity(limit.min(256));
        let mut next_start_key: Option<Vec<u8>> = None;

        while let Some(std::cmp::Reverse((key, p_idx, e_idx))) = heap.pop() {
            if earliest_cursor
                .as_deref()
                .is_some_and(|c| c <= key.as_slice())
            {
                next_start_key = earliest_cursor.take();
                break;
            }
            if merged.len() == limit {
                next_start_key = Some(key);
                break;
            }
            merged.push(pages[p_idx].1.entries[e_idx].clone());
            let next_idx = e_idx + 1;
            if let Some(next_entry) = pages[p_idx].1.entries.get(next_idx) {
                heap.push(std::cmp::Reverse((
                    next_entry.key.clone(),
                    p_idx,
                    next_idx,
                )));
            } else if let Some(ref next_cur) = pages[p_idx].1.next_start_key {
                update_cursor(&mut earliest_cursor, next_cur);
            }
        }

        if next_start_key.is_none() {
            next_start_key = earliest_cursor;
        }

        Ok(crate::data_plane::ShardScanPage {
            entries: merged,
            next_start_key,
        })
    }

    pub fn counter(&self, key: impl KvEncode) -> CounterHandle {
        CounterHandle {
            client: self.clone(),
            key: key.encode_kv(),
        }
    }

    pub fn hash(&self, key: impl KvEncode) -> HashHandle {
        HashHandle {
            client: self.clone(),
            key: key.encode_kv(),
        }
    }

    pub fn list(&self, key: impl KvEncode) -> ListHandle {
        ListHandle {
            client: self.clone(),
            key: key.encode_kv(),
        }
    }

    pub fn set_of(&self, key: impl KvEncode) -> SetHandle {
        SetHandle {
            client: self.clone(),
            key: key.encode_kv(),
        }
    }

    pub fn zset(&self, key: impl KvEncode) -> ZSetHandle {
        ZSetHandle {
            client: self.clone(),
            key: key.encode_kv(),
        }
    }
}

/// Typed handle for atomic `Int64` counter operations (`REQ-P2-SDK-007`).
#[derive(Clone)]
pub struct CounterHandle {
    client: HomeKvClient,
    key: Vec<u8>,
}

impl CounterHandle {
    pub fn key(&self) -> &[u8] {
        &self.key
    }

    pub async fn get(&self) -> Result<Option<i64>, ClientError> {
        let resp = self
            .client
            .execute_command(DataCommand::GetInt {
                key: self.key.clone(),
            })
            .await?;
        expect_opt_int(resp)
    }

    pub async fn incr(&self) -> Result<i64, ClientError> {
        let resp = self
            .client
            .execute_command(DataCommand::Incr {
                key: self.key.clone(),
            })
            .await?;
        expect_int(resp)
    }

    pub async fn decr(&self) -> Result<i64, ClientError> {
        let resp = self
            .client
            .execute_command(DataCommand::Decr {
                key: self.key.clone(),
            })
            .await?;
        expect_int(resp)
    }

    pub async fn incr_by(&self, delta: i64) -> Result<i64, ClientError> {
        let resp = self
            .client
            .execute_command(DataCommand::IncrBy {
                key: self.key.clone(),
                delta,
            })
            .await?;
        expect_int(resp)
    }

    pub async fn decr_by(&self, delta: i64) -> Result<i64, ClientError> {
        let resp = self
            .client
            .execute_command(DataCommand::DecrBy {
                key: self.key.clone(),
                delta,
            })
            .await?;
        expect_int(resp)
    }
}

/// Typed handle for `Hash` map operations (`REQ-P2-SDK-007`).
#[derive(Clone)]
pub struct HashHandle {
    client: HomeKvClient,
    key: Vec<u8>,
}

impl HashHandle {
    pub fn key(&self) -> &[u8] {
        &self.key
    }

    pub async fn set(
        &self,
        field: impl KvEncode,
        value: impl KvEncode,
    ) -> Result<u64, ClientError> {
        let resp = self
            .client
            .execute_command(DataCommand::HSet {
                key: self.key.clone(),
                entries: vec![(field.encode_kv(), value.encode_kv())],
            })
            .await?;
        expect_uint(resp)
    }

    pub async fn set_many<F: KvEncode, V: KvEncode>(
        &self,
        entries: impl IntoIterator<Item = (F, V)>,
    ) -> Result<u64, ClientError> {
        let encoded = entries
            .into_iter()
            .map(|(f, v)| (f.encode_kv(), v.encode_kv()))
            .collect();
        let resp = self
            .client
            .execute_command(DataCommand::HSet {
                key: self.key.clone(),
                entries: encoded,
            })
            .await?;
        expect_uint(resp)
    }

    pub async fn get<V: KvDecode>(&self, field: impl KvEncode) -> Result<Option<V>, ClientError> {
        let resp = self
            .client
            .execute_command(DataCommand::HGet {
                key: self.key.clone(),
                field: field.encode_kv(),
            })
            .await?;
        match expect_opt_bytes(resp)? {
            Some(raw) => V::decode_kv(&raw).map(Some),
            None => Ok(None),
        }
    }

    pub async fn mget<V: KvDecode, F: KvEncode>(
        &self,
        fields: impl IntoIterator<Item = F>,
    ) -> Result<Vec<Option<V>>, ClientError> {
        let encoded_fields = fields.into_iter().map(|f| f.encode_kv()).collect();
        let resp = self
            .client
            .execute_command(DataCommand::HmGet {
                key: self.key.clone(),
                fields: encoded_fields,
            })
            .await?;
        match resp {
            DataResponse::OptBytesList(items) => {
                let mut out = Vec::with_capacity(items.len());
                for item in items {
                    out.push(item.map(|raw| V::decode_kv(&raw)).transpose()?);
                }
                Ok(out)
            }
            other => Err(ClientError::Decode(format!(
                "expected DataResponse::OptBytesList, got {other:?}"
            ))),
        }
    }

    pub async fn del<F: KvEncode>(
        &self,
        fields: impl IntoIterator<Item = F>,
    ) -> Result<u64, ClientError> {
        let encoded_fields = fields.into_iter().map(|f| f.encode_kv()).collect();
        let resp = self
            .client
            .execute_command(DataCommand::HDel {
                key: self.key.clone(),
                fields: encoded_fields,
            })
            .await?;
        expect_uint(resp)
    }

    pub async fn get_all<F: KvDecode, V: KvDecode>(&self) -> Result<Vec<(F, V)>, ClientError> {
        let resp = self
            .client
            .execute_command(DataCommand::HGetAll {
                key: self.key.clone(),
            })
            .await?;
        match resp {
            DataResponse::FieldValues(pairs) => {
                let mut out = Vec::with_capacity(pairs.len());
                for (field, value) in pairs {
                    out.push((F::decode_kv(&field)?, V::decode_kv(&value)?));
                }
                Ok(out)
            }
            other => Err(ClientError::Decode(format!(
                "expected DataResponse::FieldValues, got {other:?}"
            ))),
        }
    }

    pub async fn len(&self) -> Result<u64, ClientError> {
        let resp = self
            .client
            .execute_command(DataCommand::HLen {
                key: self.key.clone(),
            })
            .await?;
        expect_uint(resp)
    }

    pub async fn is_empty(&self) -> Result<bool, ClientError> {
        Ok(self.len().await? == 0)
    }

    pub async fn exists(&self, field: impl KvEncode) -> Result<bool, ClientError> {
        let resp = self
            .client
            .execute_command(DataCommand::HExists {
                key: self.key.clone(),
                field: field.encode_kv(),
            })
            .await?;
        expect_bool(resp)
    }

    pub async fn incr_by(&self, field: impl KvEncode, delta: i64) -> Result<i64, ClientError> {
        let resp = self
            .client
            .execute_command(DataCommand::HIncrBy {
                key: self.key.clone(),
                field: field.encode_kv(),
                delta,
            })
            .await?;
        expect_int(resp)
    }
}

/// Typed handle for ordered `List` deque operations (`REQ-P2-SDK-007`).
#[derive(Clone)]
pub struct ListHandle {
    client: HomeKvClient,
    key: Vec<u8>,
}

impl ListHandle {
    pub fn key(&self) -> &[u8] {
        &self.key
    }

    pub async fn lpush<V: KvEncode>(
        &self,
        values: impl IntoIterator<Item = V>,
    ) -> Result<u64, ClientError> {
        let encoded = values.into_iter().map(|v| v.encode_kv()).collect();
        let resp = self
            .client
            .execute_command(DataCommand::LPush {
                key: self.key.clone(),
                values: encoded,
            })
            .await?;
        expect_uint(resp)
    }

    pub async fn rpush<V: KvEncode>(
        &self,
        values: impl IntoIterator<Item = V>,
    ) -> Result<u64, ClientError> {
        let encoded = values.into_iter().map(|v| v.encode_kv()).collect();
        let resp = self
            .client
            .execute_command(DataCommand::RPush {
                key: self.key.clone(),
                values: encoded,
            })
            .await?;
        expect_uint(resp)
    }

    pub async fn lpop<V: KvDecode>(&self, count: usize) -> Result<Vec<V>, ClientError> {
        let resp = self
            .client
            .execute_command(DataCommand::LPop {
                key: self.key.clone(),
                count,
            })
            .await?;
        decode_bytes_vec(expect_bytes_list(resp)?)
    }

    pub async fn rpop<V: KvDecode>(&self, count: usize) -> Result<Vec<V>, ClientError> {
        let resp = self
            .client
            .execute_command(DataCommand::RPop {
                key: self.key.clone(),
                count,
            })
            .await?;
        decode_bytes_vec(expect_bytes_list(resp)?)
    }

    pub async fn lpop_one<V: KvDecode>(&self) -> Result<Option<V>, ClientError> {
        Ok(self.lpop::<V>(1).await?.into_iter().next())
    }

    pub async fn rpop_one<V: KvDecode>(&self) -> Result<Option<V>, ClientError> {
        Ok(self.rpop::<V>(1).await?.into_iter().next())
    }

    pub async fn index<V: KvDecode>(&self, index: i64) -> Result<Option<V>, ClientError> {
        let resp = self
            .client
            .execute_command(DataCommand::LIndex {
                key: self.key.clone(),
                index,
            })
            .await?;
        match expect_opt_bytes(resp)? {
            Some(raw) => V::decode_kv(&raw).map(Some),
            None => Ok(None),
        }
    }

    pub async fn range<V: KvDecode>(&self, start: i64, stop: i64) -> Result<Vec<V>, ClientError> {
        let resp = self
            .client
            .execute_command(DataCommand::LRange {
                key: self.key.clone(),
                start,
                stop,
            })
            .await?;
        decode_bytes_vec(expect_bytes_list(resp)?)
    }

    pub async fn len(&self) -> Result<u64, ClientError> {
        let resp = self
            .client
            .execute_command(DataCommand::LLen {
                key: self.key.clone(),
            })
            .await?;
        expect_uint(resp)
    }

    pub async fn is_empty(&self) -> Result<bool, ClientError> {
        Ok(self.len().await? == 0)
    }
}

/// Typed handle for sorted unique `Set` operations (`REQ-P2-SDK-007`).
#[derive(Clone)]
pub struct SetHandle {
    client: HomeKvClient,
    key: Vec<u8>,
}

impl SetHandle {
    pub fn key(&self) -> &[u8] {
        &self.key
    }

    pub async fn add<M: KvEncode>(
        &self,
        members: impl IntoIterator<Item = M>,
    ) -> Result<u64, ClientError> {
        let encoded = members.into_iter().map(|m| m.encode_kv()).collect();
        let resp = self
            .client
            .execute_command(DataCommand::SAdd {
                key: self.key.clone(),
                members: encoded,
            })
            .await?;
        expect_uint(resp)
    }

    pub async fn remove<M: KvEncode>(
        &self,
        members: impl IntoIterator<Item = M>,
    ) -> Result<u64, ClientError> {
        let encoded = members.into_iter().map(|m| m.encode_kv()).collect();
        let resp = self
            .client
            .execute_command(DataCommand::SRem {
                key: self.key.clone(),
                members: encoded,
            })
            .await?;
        expect_uint(resp)
    }

    pub async fn is_member(&self, member: impl KvEncode) -> Result<bool, ClientError> {
        let resp = self
            .client
            .execute_command(DataCommand::SIsMember {
                key: self.key.clone(),
                member: member.encode_kv(),
            })
            .await?;
        expect_bool(resp)
    }

    pub async fn members<M: KvDecode>(&self) -> Result<Vec<M>, ClientError> {
        let resp = self
            .client
            .execute_command(DataCommand::SMembers {
                key: self.key.clone(),
            })
            .await?;
        decode_bytes_vec(expect_bytes_list(resp)?)
    }

    pub async fn len(&self) -> Result<u64, ClientError> {
        let resp = self
            .client
            .execute_command(DataCommand::SCard {
                key: self.key.clone(),
            })
            .await?;
        expect_uint(resp)
    }

    pub async fn is_empty(&self) -> Result<bool, ClientError> {
        Ok(self.len().await? == 0)
    }
}

/// Typed handle for `ZSet` sorted-set operations (`REQ-P2-SDK-007`).
#[derive(Clone)]
pub struct ZSetHandle {
    client: HomeKvClient,
    key: Vec<u8>,
}

impl ZSetHandle {
    pub fn key(&self) -> &[u8] {
        &self.key
    }

    pub async fn add<M: KvEncode>(
        &self,
        items: impl IntoIterator<Item = (f64, M)>,
    ) -> Result<u64, ClientError> {
        self.add_with_options(ZAddOptions::default(), items).await
    }

    pub async fn add_with_options<M: KvEncode>(
        &self,
        options: ZAddOptions,
        items: impl IntoIterator<Item = (f64, M)>,
    ) -> Result<u64, ClientError> {
        let mut encoded = Vec::new();
        for (score, member) in items {
            let canonical = TotalF64::new(score)?;
            encoded.push((canonical, member.encode_kv()));
        }
        let resp = self
            .client
            .execute_command(DataCommand::ZAdd {
                key: self.key.clone(),
                options,
                items: encoded,
            })
            .await?;
        expect_uint(resp)
    }

    pub async fn incr_by(&self, delta: f64, member: impl KvEncode) -> Result<f64, ClientError> {
        let canonical = TotalF64::new(delta)?;
        let resp = self
            .client
            .execute_command(DataCommand::ZIncrBy {
                key: self.key.clone(),
                delta: canonical.get(),
                member: member.encode_kv(),
            })
            .await?;
        match resp {
            DataResponse::Score(score) => Ok(score.get()),
            other => Err(ClientError::Decode(format!(
                "expected DataResponse::Score, got {other:?}"
            ))),
        }
    }

    pub async fn remove<M: KvEncode>(
        &self,
        members: impl IntoIterator<Item = M>,
    ) -> Result<u64, ClientError> {
        let encoded = members.into_iter().map(|m| m.encode_kv()).collect();
        let resp = self
            .client
            .execute_command(DataCommand::ZRem {
                key: self.key.clone(),
                members: encoded,
            })
            .await?;
        expect_uint(resp)
    }

    pub async fn score(&self, member: impl KvEncode) -> Result<Option<f64>, ClientError> {
        let resp = self
            .client
            .execute_command(DataCommand::ZScore {
                key: self.key.clone(),
                member: member.encode_kv(),
            })
            .await?;
        match resp {
            DataResponse::OptScore(score) => Ok(score.map(TotalF64::get)),
            other => Err(ClientError::Decode(format!(
                "expected DataResponse::OptScore, got {other:?}"
            ))),
        }
    }

    pub async fn rank(&self, member: impl KvEncode) -> Result<Option<u64>, ClientError> {
        let resp = self
            .client
            .execute_command(DataCommand::ZRank {
                key: self.key.clone(),
                member: member.encode_kv(),
            })
            .await?;
        expect_opt_uint(resp)
    }

    pub async fn rev_rank(&self, member: impl KvEncode) -> Result<Option<u64>, ClientError> {
        let resp = self
            .client
            .execute_command(DataCommand::ZRevRank {
                key: self.key.clone(),
                member: member.encode_kv(),
            })
            .await?;
        expect_opt_uint(resp)
    }

    pub async fn range<M: KvDecode>(
        &self,
        start: i64,
        stop: i64,
    ) -> Result<Vec<(M, f64)>, ClientError> {
        let resp = self
            .client
            .execute_command(DataCommand::ZRange {
                key: self.key.clone(),
                start,
                stop,
            })
            .await?;
        decode_scored_members(expect_scored_members(resp)?)
    }

    pub async fn rev_range<M: KvDecode>(
        &self,
        start: i64,
        stop: i64,
    ) -> Result<Vec<(M, f64)>, ClientError> {
        let resp = self
            .client
            .execute_command(DataCommand::ZRevRange {
                key: self.key.clone(),
                start,
                stop,
            })
            .await?;
        decode_scored_members(expect_scored_members(resp)?)
    }

    pub async fn range_by_score<M: KvDecode>(
        &self,
        min: ScoreBound,
        max: ScoreBound,
        offset: usize,
        count: Option<usize>,
    ) -> Result<Vec<(M, f64)>, ClientError> {
        let resp = self
            .client
            .execute_command(DataCommand::ZRangeByScore {
                key: self.key.clone(),
                min,
                max,
                offset,
                count,
            })
            .await?;
        decode_scored_members(expect_scored_members(resp)?)
    }

    pub async fn rev_range_by_score<M: KvDecode>(
        &self,
        max: ScoreBound,
        min: ScoreBound,
        offset: usize,
        count: Option<usize>,
    ) -> Result<Vec<(M, f64)>, ClientError> {
        let resp = self
            .client
            .execute_command(DataCommand::ZRevRangeByScore {
                key: self.key.clone(),
                max,
                min,
                offset,
                count,
            })
            .await?;
        decode_scored_members(expect_scored_members(resp)?)
    }

    pub async fn len(&self) -> Result<u64, ClientError> {
        let resp = self
            .client
            .execute_command(DataCommand::ZCard {
                key: self.key.clone(),
            })
            .await?;
        expect_uint(resp)
    }

    pub async fn is_empty(&self) -> Result<bool, ClientError> {
        Ok(self.len().await? == 0)
    }
}
