use crate::cluster::RouteRedirect;
use crate::data_model::{DataError, DataResponse};
use crate::data_plane::{
    decode_prefix, decode_prefix_versioned, decode_request, decode_request_v2, encode_response,
    encode_response_v2, CodecError, CodecLimits, CodecLimitsV2, FrameKind, Request,
    RequestPayloadV2, RequestV2, Response, ResponsePayloadV2, ResponseV2, Status, TopologySnapshot,
    FRAME_PREFIX_LEN, MAGIC, VERSION_V1, VERSION_V2,
};
use async_trait::async_trait;
use serde_derive::{Deserialize, Serialize};
use std::collections::HashSet;
use std::fmt;
use std::io;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Instant;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, Mutex, Semaphore};

pub const DEFAULT_MAX_IN_FLIGHT: usize = 256;
pub const DEFAULT_RESPONSE_QUEUE_CAPACITY: usize = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeLimits {
    pub max_in_flight: usize,
    pub response_queue_capacity: usize,
}

impl Default for RuntimeLimits {
    fn default() -> Self {
        Self {
            max_in_flight: DEFAULT_MAX_IN_FLIGHT,
            response_queue_capacity: DEFAULT_RESPONSE_QUEUE_CAPACITY,
        }
    }
}

impl RuntimeLimits {
    pub fn validate(self) -> Result<Self, RuntimeError> {
        if self.max_in_flight == 0
            || self.response_queue_capacity == 0
            || self.response_queue_capacity > self.max_in_flight
        {
            return Err(RuntimeError::InvalidLimits {
                max_in_flight: self.max_in_flight,
                response_queue_capacity: self.response_queue_capacity,
            });
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RuntimeMetricsSnapshot {
    pub frames_accepted: u64,
    pub frames_rejected: u64,
    pub requests_accepted: u64,
    pub requests_rejected: u64,
    pub protocol_errors: u64,
    pub malformed_errors: u64,
    pub unsupported_version_errors: u64,
    pub overload_responses: u64,
    pub closed_responses: u64,
    pub active_connections: usize,
    pub peak_connections: usize,
    pub in_flight_requests: usize,
    pub peak_in_flight_requests: usize,
    pub bytes_read: u64,
    pub bytes_written: u64,
    pub completed_requests: u64,
    pub handler_latency_ns_total: u64,
}

#[derive(Debug, Default)]
pub struct RuntimeMetrics {
    frames_accepted: AtomicU64,
    frames_rejected: AtomicU64,
    requests_accepted: AtomicU64,
    requests_rejected: AtomicU64,
    protocol_errors: AtomicU64,
    malformed_errors: AtomicU64,
    unsupported_version_errors: AtomicU64,
    overload_responses: AtomicU64,
    closed_responses: AtomicU64,
    active_connections: AtomicUsize,
    peak_connections: AtomicUsize,
    in_flight_requests: AtomicUsize,
    peak_in_flight_requests: AtomicUsize,
    bytes_read: AtomicU64,
    bytes_written: AtomicU64,
    completed_requests: AtomicU64,
    handler_latency_ns_total: AtomicU64,
}

impl RuntimeMetrics {
    pub fn snapshot(&self) -> RuntimeMetricsSnapshot {
        RuntimeMetricsSnapshot {
            frames_accepted: self.frames_accepted.load(Ordering::Relaxed),
            frames_rejected: self.frames_rejected.load(Ordering::Relaxed),
            requests_accepted: self.requests_accepted.load(Ordering::Relaxed),
            requests_rejected: self.requests_rejected.load(Ordering::Relaxed),
            protocol_errors: self.protocol_errors.load(Ordering::Relaxed),
            malformed_errors: self.malformed_errors.load(Ordering::Relaxed),
            unsupported_version_errors: self.unsupported_version_errors.load(Ordering::Relaxed),
            overload_responses: self.overload_responses.load(Ordering::Relaxed),
            closed_responses: self.closed_responses.load(Ordering::Relaxed),
            active_connections: self.active_connections.load(Ordering::Relaxed),
            peak_connections: self.peak_connections.load(Ordering::Relaxed),
            in_flight_requests: self.in_flight_requests.load(Ordering::Relaxed),
            peak_in_flight_requests: self.peak_in_flight_requests.load(Ordering::Relaxed),
            bytes_read: self.bytes_read.load(Ordering::Relaxed),
            bytes_written: self.bytes_written.load(Ordering::Relaxed),
            completed_requests: self.completed_requests.load(Ordering::Relaxed),
            handler_latency_ns_total: self.handler_latency_ns_total.load(Ordering::Relaxed),
        }
    }

    fn connection_opened(&self) {
        let current = self.active_connections.fetch_add(1, Ordering::Relaxed) + 1;
        self.peak_connections.fetch_max(current, Ordering::Relaxed);
    }

    fn connection_closed(&self) {
        self.active_connections.fetch_sub(1, Ordering::Relaxed);
    }

    fn request_started(&self) {
        self.requests_accepted.fetch_add(1, Ordering::Relaxed);
        let current = self.in_flight_requests.fetch_add(1, Ordering::Relaxed) + 1;
        self.peak_in_flight_requests
            .fetch_max(current, Ordering::Relaxed);
    }

    fn request_completed(&self, elapsed_ns: u64) {
        self.in_flight_requests.fetch_sub(1, Ordering::Relaxed);
        self.completed_requests.fetch_add(1, Ordering::Relaxed);
        self.handler_latency_ns_total
            .fetch_add(elapsed_ns, Ordering::Relaxed);
    }

    fn protocol_error(&self, error: &CodecError) {
        self.protocol_errors.fetch_add(1, Ordering::Relaxed);
        match error {
            CodecError::UnsupportedVersion(_) => {
                self.unsupported_version_errors
                    .fetch_add(1, Ordering::Relaxed);
            }
            _ => {
                self.malformed_errors.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    fn record_response_status(&self, status: Status) {
        match status {
            Status::Overloaded => {
                self.overload_responses.fetch_add(1, Ordering::Relaxed);
            }
            Status::ClosedOrUnavailable => {
                self.closed_responses.fetch_add(1, Ordering::Relaxed);
            }
            _ => {}
        }
    }
}

struct ConnectionGuard {
    metrics: Arc<RuntimeMetrics>,
}

impl ConnectionGuard {
    fn new(metrics: Arc<RuntimeMetrics>) -> Self {
        metrics.connection_opened();
        Self { metrics }
    }
}

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        self.metrics.connection_closed();
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandlerResponse {
    pub status: Status,
    pub body: Vec<u8>,
}

impl HandlerResponse {
    pub fn new(status: Status, body: Vec<u8>) -> Self {
        Self { status, body }
    }

    pub fn ok(body: Vec<u8>) -> Self {
        Self::new(Status::Ok, body)
    }
}

#[async_trait]
pub trait RequestHandler: Send + Sync + 'static {
    async fn handle(&self, request: crate::data_plane::Request) -> HandlerResponse;
}

#[async_trait]
pub trait TopologyProvider: Send + Sync + 'static {
    async fn topology_snapshot(&self, min_epoch: Option<u64>) -> Option<TopologySnapshot>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandlerResponseV2 {
    pub status: Status,
    pub payload: ResponsePayloadV2,
}

impl HandlerResponseV2 {
    pub fn new(status: Status, payload: ResponsePayloadV2) -> Self {
        Self { status, payload }
    }

    pub fn ok_data(response: DataResponse) -> Self {
        Self::new(Status::Ok, ResponsePayloadV2::Data(response))
    }

    pub fn ok_topology(snapshot: TopologySnapshot) -> Self {
        Self::new(Status::Ok, ResponsePayloadV2::Topology(snapshot))
    }

    pub fn ok_shard_scan(page: crate::data_plane::ShardScanPage) -> Self {
        Self::new(Status::Ok, ResponsePayloadV2::ShardScan(page))
    }

    pub fn domain_error(error: DataError) -> Self {
        Self::new(Status::DomainError, ResponsePayloadV2::DomainError(error))
    }

    pub fn redirect(redirect: RouteRedirect) -> Self {
        Self::new(
            Status::StaleRouteOrNotOwner,
            ResponsePayloadV2::Redirect(redirect),
        )
    }

    pub fn empty(status: Status) -> Self {
        Self::new(status, ResponsePayloadV2::Empty)
    }
}

#[async_trait]
pub trait RequestHandlerV2: Send + Sync + 'static {
    async fn handle_v2(&self, request: RequestV2) -> HandlerResponseV2;
    async fn handle_v1(&self, request: Request) -> HandlerResponse;

    /// Optional synchronous zero-spawn fast path for local handlers.
    /// Returning `Err(request)` hands ownership back without cloning so the
    /// caller can fall back to [`Self::handle_v2`].
    fn try_handle_v2_fast(&self, request: RequestV2) -> Result<HandlerResponseV2, RequestV2> {
        Err(request)
    }

    /// Optional zero-allocation synchronous GET fast path that copies live
    /// bytes directly into `out` (appending without clearing). Returns `None`
    /// to fall back cleanly to [`Self::try_handle_v2_fast`] / [`Self::handle_v2`].
    fn try_handle_v2_get_into(
        &self,
        _shard_id: u16,
        _key: &[u8],
        _out: &mut Vec<u8>,
    ) -> Option<Result<bool, Status>> {
        None
    }

    /// Optional variant of [`Self::try_handle_v2_get_into`] allowing the runtime
    /// to defer per-op handler metrics until end-of-batch via
    /// [`Self::flush_fast_get_metrics`]. Returns `(res, deferred_count)`.
    fn try_handle_v2_get_into_batched(
        &self,
        shard_id: u16,
        key: &[u8],
        out: &mut Vec<u8>,
    ) -> Option<Result<bool, Status>> {
        self.try_handle_v2_get_into(shard_id, key, out)
    }

    /// Flushes deferred counters accumulated by [`Self::try_handle_v2_get_into_batched`].
    fn flush_fast_get_metrics(&self, _completed_reads: u64) {}

    /// Optional zero-allocation synchronous unconditional `SET` fast path
    /// (`condition=Always`, `ttl=Clear`, `return_prev=false`, `token=None`).
    /// Returns `Some(Ok(version))` when handled, or `None` to fall back to
    /// [`Self::try_handle_v2_fast`] / [`Self::handle_v2`].
    fn try_handle_v2_set_fast(
        &self,
        _shard_id: u16,
        _key: &[u8],
        _value: &[u8],
    ) -> Option<Result<u64, Status>> {
        None
    }

    /// Optional zero-spawn asynchronous unconditional `SET` submission hook.
    ///
    /// Handlers that return `true` MUST guarantee that exactly one
    /// [`AsyncV2FastSetCompletion`] carrying `request_id` is sent on `reply_tx`
    /// (including on actor stop/drop) so the connection loop's in-flight counter
    /// and active-ID set always stay balanced.
    fn try_submit_v2_set_async(
        &self,
        _request_id: u64,
        _shard_id: u16,
        _key: &[u8],
        _value: &[u8],
        _reply_tx: &mpsc::UnboundedSender<AsyncV2FastSetCompletion>,
    ) -> bool {
        false
    }
}

#[derive(Debug)]
pub enum FastSetOutcome {
    OkVersion(u64),
    Response(HandlerResponseV2),
}

#[derive(Debug)]
pub struct AsyncV2FastSetCompletion {
    pub request_id: u64,
    pub outcome: FastSetOutcome,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
pub struct DataPlaneV2MetricsSnapshot {
    pub v1_frames_accepted: u64,
    pub v2_frames_accepted: u64,
    pub v1_frames_rejected: u64,
    pub v2_frames_rejected: u64,
    pub unknown_version_frames_rejected: u64,
    pub requests_accepted: u64,
    pub requests_rejected: u64,
    pub v1_completed: u64,
    pub v2_data_completed: u64,
    pub v2_topology_completed: u64,
    pub redirects_sent: u64,
    pub domain_errors: u64,
    pub overload_responses: u64,
    pub closed_responses: u64,
    pub malformed_errors: u64,
    pub unsupported_version_errors: u64,
    pub duplicate_inflight_rejections: u64,
    pub active_connections: usize,
    pub peak_connections: usize,
    pub in_flight_requests: usize,
    pub peak_in_flight_requests: usize,
    pub bytes_read: u64,
    pub bytes_written: u64,
    pub handler_latency_ns_total: u64,
}

impl DataPlaneV2MetricsSnapshot {
    pub const SERIES_COUNT: usize = 24;

    pub fn series(&self) -> [(&'static str, u64); Self::SERIES_COUNT] {
        [
            ("v1_frames_accepted", self.v1_frames_accepted),
            ("v2_frames_accepted", self.v2_frames_accepted),
            ("v1_frames_rejected", self.v1_frames_rejected),
            ("v2_frames_rejected", self.v2_frames_rejected),
            (
                "unknown_version_frames_rejected",
                self.unknown_version_frames_rejected,
            ),
            ("requests_accepted", self.requests_accepted),
            ("requests_rejected", self.requests_rejected),
            ("v1_completed", self.v1_completed),
            ("v2_data_completed", self.v2_data_completed),
            ("v2_topology_completed", self.v2_topology_completed),
            ("redirects_sent", self.redirects_sent),
            ("domain_errors", self.domain_errors),
            ("overload_responses", self.overload_responses),
            ("closed_responses", self.closed_responses),
            ("malformed_errors", self.malformed_errors),
            (
                "unsupported_version_errors",
                self.unsupported_version_errors,
            ),
            (
                "duplicate_inflight_rejections",
                self.duplicate_inflight_rejections,
            ),
            ("active_connections", self.active_connections as u64),
            ("peak_connections", self.peak_connections as u64),
            ("in_flight_requests", self.in_flight_requests as u64),
            (
                "peak_in_flight_requests",
                self.peak_in_flight_requests as u64,
            ),
            ("bytes_read", self.bytes_read),
            ("bytes_written", self.bytes_written),
            ("handler_latency_ns_total", self.handler_latency_ns_total),
        ]
    }

    pub fn frames_accepted(&self) -> u64 {
        self.v1_frames_accepted + self.v2_frames_accepted
    }

    pub fn frames_rejected(&self) -> u64 {
        self.v1_frames_rejected + self.v2_frames_rejected + self.unknown_version_frames_rejected
    }

    pub fn v1_frames_total(&self) -> u64 {
        self.v1_frames_accepted + self.v1_frames_rejected
    }

    pub fn v2_frames_total(&self) -> u64 {
        self.v2_frames_accepted + self.v2_frames_rejected
    }

    pub fn completed_requests(&self) -> u64 {
        self.v1_completed + self.v2_data_completed + self.v2_topology_completed
    }
}

#[derive(Debug, Default)]
pub struct DataPlaneV2Metrics {
    v1_frames_accepted: AtomicU64,
    v2_frames_accepted: AtomicU64,
    v1_frames_rejected: AtomicU64,
    v2_frames_rejected: AtomicU64,
    unknown_version_frames_rejected: AtomicU64,
    requests_accepted: AtomicU64,
    requests_rejected: AtomicU64,
    v1_completed: AtomicU64,
    v2_data_completed: AtomicU64,
    v2_topology_completed: AtomicU64,
    redirects_sent: AtomicU64,
    domain_errors: AtomicU64,
    overload_responses: AtomicU64,
    closed_responses: AtomicU64,
    malformed_errors: AtomicU64,
    unsupported_version_errors: AtomicU64,
    duplicate_inflight_rejections: AtomicU64,
    active_connections: AtomicUsize,
    peak_connections: AtomicUsize,
    in_flight_requests: AtomicUsize,
    peak_in_flight_requests: AtomicUsize,
    bytes_read: AtomicU64,
    bytes_written: AtomicU64,
    handler_latency_ns_total: AtomicU64,
}

impl DataPlaneV2Metrics {
    pub fn snapshot(&self) -> DataPlaneV2MetricsSnapshot {
        DataPlaneV2MetricsSnapshot {
            v1_frames_accepted: self.v1_frames_accepted.load(Ordering::Relaxed),
            v2_frames_accepted: self.v2_frames_accepted.load(Ordering::Relaxed),
            v1_frames_rejected: self.v1_frames_rejected.load(Ordering::Relaxed),
            v2_frames_rejected: self.v2_frames_rejected.load(Ordering::Relaxed),
            unknown_version_frames_rejected: self
                .unknown_version_frames_rejected
                .load(Ordering::Relaxed),
            requests_accepted: self.requests_accepted.load(Ordering::Relaxed),
            requests_rejected: self.requests_rejected.load(Ordering::Relaxed),
            v1_completed: self.v1_completed.load(Ordering::Relaxed),
            v2_data_completed: self.v2_data_completed.load(Ordering::Relaxed),
            v2_topology_completed: self.v2_topology_completed.load(Ordering::Relaxed),
            redirects_sent: self.redirects_sent.load(Ordering::Relaxed),
            domain_errors: self.domain_errors.load(Ordering::Relaxed),
            overload_responses: self.overload_responses.load(Ordering::Relaxed),
            closed_responses: self.closed_responses.load(Ordering::Relaxed),
            malformed_errors: self.malformed_errors.load(Ordering::Relaxed),
            unsupported_version_errors: self.unsupported_version_errors.load(Ordering::Relaxed),
            duplicate_inflight_rejections: self
                .duplicate_inflight_rejections
                .load(Ordering::Relaxed),
            active_connections: self.active_connections.load(Ordering::Relaxed),
            peak_connections: self.peak_connections.load(Ordering::Relaxed),
            in_flight_requests: self.in_flight_requests.load(Ordering::Relaxed),
            peak_in_flight_requests: self.peak_in_flight_requests.load(Ordering::Relaxed),
            bytes_read: self.bytes_read.load(Ordering::Relaxed),
            bytes_written: self.bytes_written.load(Ordering::Relaxed),
            handler_latency_ns_total: self.handler_latency_ns_total.load(Ordering::Relaxed),
        }
    }

    fn connection_opened(&self) {
        let current = self.active_connections.fetch_add(1, Ordering::Relaxed) + 1;
        self.peak_connections.fetch_max(current, Ordering::Relaxed);
    }

    fn connection_closed(&self) {
        self.active_connections.fetch_sub(1, Ordering::Relaxed);
    }

    fn request_started(&self) {
        self.requests_accepted.fetch_add(1, Ordering::Relaxed);
        let current = self.in_flight_requests.fetch_add(1, Ordering::Relaxed) + 1;
        self.peak_in_flight_requests
            .fetch_max(current, Ordering::Relaxed);
    }

    fn record_v1_completion(&self, status: Status, elapsed_ns: u64) {
        self.in_flight_requests.fetch_sub(1, Ordering::Relaxed);
        self.v1_completed.fetch_add(1, Ordering::Relaxed);
        self.handler_latency_ns_total
            .fetch_add(elapsed_ns, Ordering::Relaxed);
        self.record_handler_status(status);
    }

    fn record_v2_completion(&self, is_topology: bool, status: Status, elapsed_ns: u64) {
        self.in_flight_requests.fetch_sub(1, Ordering::Relaxed);
        if is_topology {
            self.v2_topology_completed.fetch_add(1, Ordering::Relaxed);
        } else {
            self.v2_data_completed.fetch_add(1, Ordering::Relaxed);
        }
        self.handler_latency_ns_total
            .fetch_add(elapsed_ns, Ordering::Relaxed);
        self.record_handler_status(status);
    }

    fn record_codec_error(&self, error: &CodecError) {
        match error {
            CodecError::UnsupportedVersion(_) => {
                self.unsupported_version_errors
                    .fetch_add(1, Ordering::Relaxed);
            }
            _ => {
                self.malformed_errors.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    fn record_frame_rejected_version(&self, version: Option<u8>) {
        match version {
            Some(VERSION_V1) => {
                self.v1_frames_rejected.fetch_add(1, Ordering::Relaxed);
            }
            Some(VERSION_V2) => {
                self.v2_frames_rejected.fetch_add(1, Ordering::Relaxed);
            }
            _ => {
                self.unknown_version_frames_rejected
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    fn record_handler_status(&self, status: Status) {
        match status {
            Status::Overloaded => {
                self.overload_responses.fetch_add(1, Ordering::Relaxed);
            }
            Status::ClosedOrUnavailable => {
                self.closed_responses.fetch_add(1, Ordering::Relaxed);
            }
            Status::StaleRouteOrNotOwner => {
                self.redirects_sent.fetch_add(1, Ordering::Relaxed);
            }
            Status::DomainError => {
                self.domain_errors.fetch_add(1, Ordering::Relaxed);
            }
            Status::MalformedRequest => {
                self.malformed_errors.fetch_add(1, Ordering::Relaxed);
            }
            Status::UnsupportedVersion => {
                self.unsupported_version_errors
                    .fetch_add(1, Ordering::Relaxed);
            }
            _ => {}
        }
    }
}

struct V2ConnectionGuard {
    metrics: Arc<DataPlaneV2Metrics>,
}

impl V2ConnectionGuard {
    fn new(metrics: Arc<DataPlaneV2Metrics>) -> Self {
        metrics.connection_opened();
        Self { metrics }
    }
}

impl Drop for V2ConnectionGuard {
    fn drop(&mut self) {
        self.metrics.connection_closed();
    }
}

#[derive(Debug)]
pub enum RuntimeError {
    Io(io::Error),
    Codec(CodecError),
    InvalidLimits {
        max_in_flight: usize,
        response_queue_capacity: usize,
    },
    UnexpectedFrameKind(FrameKind),
}

impl fmt::Display for RuntimeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(f, "I/O error: {error}"),
            Self::Codec(error) => write!(f, "codec error: {error}"),
            Self::InvalidLimits {
                max_in_flight,
                response_queue_capacity,
            } => write!(
                f,
                "invalid runtime limits: max_in_flight={max_in_flight}, response_queue_capacity={response_queue_capacity}"
            ),
            Self::UnexpectedFrameKind(kind) => {
                write!(f, "unexpected compact frame kind: {kind:?}")
            }
        }
    }
}

impl std::error::Error for RuntimeError {}

impl From<io::Error> for RuntimeError {
    fn from(value: io::Error) -> Self {
        Self::Io(value)
    }
}

impl From<CodecError> for RuntimeError {
    fn from(value: CodecError) -> Self {
        Self::Codec(value)
    }
}

pub async fn serve_listener<H: RequestHandler>(
    listener: TcpListener,
    handler: Arc<H>,
    codec_limits: CodecLimits,
    runtime_limits: RuntimeLimits,
) -> Result<(), RuntimeError> {
    serve_listener_with_metrics(
        listener,
        handler,
        codec_limits,
        runtime_limits,
        Arc::new(RuntimeMetrics::default()),
    )
    .await
}

pub async fn serve_listener_with_metrics<H: RequestHandler>(
    listener: TcpListener,
    handler: Arc<H>,
    codec_limits: CodecLimits,
    runtime_limits: RuntimeLimits,
    metrics: Arc<RuntimeMetrics>,
) -> Result<(), RuntimeError> {
    let runtime_limits = runtime_limits.validate()?;
    loop {
        let (stream, _) = listener.accept().await?;
        stream.set_nodelay(true)?;
        let handler = handler.clone();
        let metrics = metrics.clone();
        tokio::spawn(async move {
            let _ = serve_connection_with_metrics(
                stream,
                handler,
                codec_limits,
                runtime_limits,
                metrics,
            )
            .await;
        });
    }
}

pub async fn serve_connection<H: RequestHandler>(
    stream: TcpStream,
    handler: Arc<H>,
    codec_limits: CodecLimits,
    runtime_limits: RuntimeLimits,
) -> Result<(), RuntimeError> {
    serve_connection_with_metrics(
        stream,
        handler,
        codec_limits,
        runtime_limits,
        Arc::new(RuntimeMetrics::default()),
    )
    .await
}

pub async fn serve_connection_with_metrics<H: RequestHandler>(
    stream: TcpStream,
    handler: Arc<H>,
    codec_limits: CodecLimits,
    runtime_limits: RuntimeLimits,
    metrics: Arc<RuntimeMetrics>,
) -> Result<(), RuntimeError> {
    serve_stream_with_metrics(stream, handler, codec_limits, runtime_limits, metrics).await
}

pub async fn serve_stream<S, H>(
    stream: S,
    handler: Arc<H>,
    codec_limits: CodecLimits,
    runtime_limits: RuntimeLimits,
) -> Result<(), RuntimeError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    H: RequestHandler,
{
    serve_stream_with_metrics(
        stream,
        handler,
        codec_limits,
        runtime_limits,
        Arc::new(RuntimeMetrics::default()),
    )
    .await
}

pub async fn serve_stream_with_metrics<S, H>(
    stream: S,
    handler: Arc<H>,
    codec_limits: CodecLimits,
    runtime_limits: RuntimeLimits,
    metrics: Arc<RuntimeMetrics>,
) -> Result<(), RuntimeError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    H: RequestHandler,
{
    let runtime_limits = runtime_limits.validate()?;
    let _connection_guard = ConnectionGuard::new(metrics.clone());
    let semaphore = Arc::new(Semaphore::new(runtime_limits.max_in_flight));
    let active_request_ids = Arc::new(Mutex::new(HashSet::<u64>::with_capacity(
        runtime_limits.max_in_flight,
    )));
    let (response_tx, response_rx) =
        mpsc::channel::<Vec<u8>>(runtime_limits.response_queue_capacity);
    let (mut reader, writer) = tokio::io::split(stream);
    let writer_metrics = metrics.clone();
    let writer_task = tokio::spawn(write_responses(writer, response_rx, writer_metrics));

    let read_result = loop {
        let permit = match semaphore.clone().acquire_owned().await {
            Ok(permit) => permit,
            Err(_) => break Ok(()),
        };

        let frame = match read_request_frame(&mut reader, codec_limits, &metrics).await {
            Ok(Some(frame)) => frame,
            Ok(None) => {
                drop(permit);
                break Ok(());
            }
            Err(error) => {
                drop(permit);
                metrics.frames_rejected.fetch_add(1, Ordering::Relaxed);
                if let RuntimeError::Codec(codec_error) = &error {
                    metrics.protocol_error(codec_error);
                } else if matches!(error, RuntimeError::UnexpectedFrameKind(_)) {
                    metrics.protocol_errors.fetch_add(1, Ordering::Relaxed);
                    metrics.malformed_errors.fetch_add(1, Ordering::Relaxed);
                }
                break Err(error);
            }
        };

        let request = match decode_request(&frame, codec_limits) {
            Ok(request) => {
                metrics.frames_accepted.fetch_add(1, Ordering::Relaxed);
                request
            }
            Err(error) => {
                drop(permit);
                metrics.frames_rejected.fetch_add(1, Ordering::Relaxed);
                metrics.requests_rejected.fetch_add(1, Ordering::Relaxed);
                metrics.protocol_error(&error);
                if let Some(request_id) = correlated_request_id(&frame) {
                    let response = Response {
                        request_id,
                        status: match error {
                            CodecError::UnsupportedVersion(_) => Status::UnsupportedVersion,
                            _ => Status::MalformedRequest,
                        },
                        body: Vec::new(),
                    };
                    metrics.record_response_status(response.status);
                    match encode_response(&response, codec_limits) {
                        Ok(encoded) => {
                            if response_tx.send(encoded).await.is_err() {
                                break Ok(());
                            }
                            continue;
                        }
                        Err(encode_error) => break Err(RuntimeError::Codec(encode_error)),
                    }
                }
                break Err(RuntimeError::Codec(error));
            }
        };

        let request_id = request.request_id;
        {
            let mut active = active_request_ids.lock().await;
            if !active.insert(request_id) {
                drop(active);
                drop(permit);
                metrics.requests_rejected.fetch_add(1, Ordering::Relaxed);
                let duplicate = Response {
                    request_id,
                    status: Status::DuplicateInflightRequestId,
                    body: Vec::new(),
                };
                let encoded = encode_response(&duplicate, codec_limits)?;
                if response_tx.send(encoded).await.is_err() {
                    break Ok(());
                }
                continue;
            }
        }

        metrics.request_started();
        let handler = handler.clone();
        let response_tx = response_tx.clone();
        let active_request_ids = active_request_ids.clone();
        let request_metrics = metrics.clone();
        tokio::spawn(async move {
            let started = Instant::now();
            let handler_response = handler.handle(request).await;
            request_metrics.record_response_status(handler_response.status);
            let response = Response {
                request_id,
                status: handler_response.status,
                body: handler_response.body,
            };
            let encoded = encode_response(&response, codec_limits).or_else(|_| {
                encode_response(
                    &Response {
                        request_id,
                        status: Status::InternalError,
                        body: Vec::new(),
                    },
                    codec_limits,
                )
            });

            if let Ok(encoded) = encoded {
                let _ = response_tx.send(encoded).await;
            }

            active_request_ids.lock().await.remove(&request_id);
            let elapsed_ns = started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
            request_metrics.request_completed(elapsed_ns);
            drop(permit);
        });
    };

    drop(response_tx);
    let _ = writer_task.await;
    read_result
}

async fn read_request_frame<R: AsyncRead + Unpin>(
    reader: &mut R,
    limits: CodecLimits,
    metrics: &RuntimeMetrics,
) -> Result<Option<Vec<u8>>, RuntimeError> {
    let mut prefix = [0u8; FRAME_PREFIX_LEN];
    let first = reader.read(&mut prefix[..1]).await?;
    if first == 0 {
        return Ok(None);
    }
    metrics
        .bytes_read
        .fetch_add(first as u64, Ordering::Relaxed);
    read_exact_counted(reader, &mut prefix[1..], metrics).await?;
    let decoded = decode_prefix(&prefix, limits)?;
    if decoded.kind != FrameKind::Request {
        return Err(RuntimeError::UnexpectedFrameKind(decoded.kind));
    }

    let payload_len = decoded.payload_len as usize;
    let total = FRAME_PREFIX_LEN
        .checked_add(payload_len)
        .ok_or(RuntimeError::Codec(CodecError::LengthOverflow))?;
    let mut frame = Vec::with_capacity(total);
    frame.extend_from_slice(&prefix);
    frame.resize(total, 0);
    read_exact_counted(reader, &mut frame[FRAME_PREFIX_LEN..], metrics).await?;
    Ok(Some(frame))
}

async fn read_exact_counted<R: AsyncRead + Unpin>(
    reader: &mut R,
    mut buffer: &mut [u8],
    metrics: &RuntimeMetrics,
) -> io::Result<()> {
    while !buffer.is_empty() {
        let read = reader.read(buffer).await?;
        if read == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "compact frame ended before declared length",
            ));
        }
        metrics.bytes_read.fetch_add(read as u64, Ordering::Relaxed);
        let (_, remaining) = buffer.split_at_mut(read);
        buffer = remaining;
    }
    Ok(())
}

async fn write_responses<W: AsyncWrite + Unpin>(
    mut writer: W,
    mut responses: mpsc::Receiver<Vec<u8>>,
    metrics: Arc<RuntimeMetrics>,
) -> io::Result<()> {
    while let Some(frame) = responses.recv().await {
        write_all_counted(&mut writer, &frame, &metrics).await?;
    }
    writer.shutdown().await
}

async fn write_all_counted<W: AsyncWrite + Unpin>(
    writer: &mut W,
    mut buffer: &[u8],
    metrics: &RuntimeMetrics,
) -> io::Result<()> {
    while !buffer.is_empty() {
        let written = writer.write(buffer).await?;
        if written == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "failed to write compact response",
            ));
        }
        metrics
            .bytes_written
            .fetch_add(written as u64, Ordering::Relaxed);
        buffer = &buffer[written..];
    }
    Ok(())
}

fn correlated_request_id(frame: &[u8]) -> Option<u64> {
    let start = FRAME_PREFIX_LEN;
    let end = start.checked_add(8)?;
    let bytes: [u8; 8] = frame.get(start..end)?.try_into().ok()?;
    let request_id = u64::from_be_bytes(bytes);
    (request_id != 0).then_some(request_id)
}

pub async fn serve_listener_v2<H: RequestHandlerV2>(
    listener: TcpListener,
    handler: Arc<H>,
    codec_limits: CodecLimitsV2,
    runtime_limits: RuntimeLimits,
) -> Result<(), RuntimeError> {
    serve_listener_v2_with_metrics(
        listener,
        handler,
        codec_limits,
        runtime_limits,
        Arc::new(DataPlaneV2Metrics::default()),
    )
    .await
}

pub async fn serve_listener_v2_with_metrics<H: RequestHandlerV2>(
    listener: TcpListener,
    handler: Arc<H>,
    codec_limits: CodecLimitsV2,
    runtime_limits: RuntimeLimits,
    metrics: Arc<DataPlaneV2Metrics>,
) -> Result<(), RuntimeError> {
    let runtime_limits = runtime_limits.validate()?;
    loop {
        let (stream, _) = listener.accept().await?;
        stream.set_nodelay(true)?;
        let handler = handler.clone();
        let metrics = metrics.clone();
        tokio::spawn(async move {
            let _ = serve_connection_v2_with_metrics(
                stream,
                handler,
                codec_limits,
                runtime_limits,
                metrics,
            )
            .await;
        });
    }
}

pub async fn serve_connection_v2<H: RequestHandlerV2>(
    stream: TcpStream,
    handler: Arc<H>,
    codec_limits: CodecLimitsV2,
    runtime_limits: RuntimeLimits,
) -> Result<(), RuntimeError> {
    serve_connection_v2_with_metrics(
        stream,
        handler,
        codec_limits,
        runtime_limits,
        Arc::new(DataPlaneV2Metrics::default()),
    )
    .await
}

pub async fn serve_connection_v2_with_metrics<H: RequestHandlerV2>(
    stream: TcpStream,
    handler: Arc<H>,
    codec_limits: CodecLimitsV2,
    runtime_limits: RuntimeLimits,
    metrics: Arc<DataPlaneV2Metrics>,
) -> Result<(), RuntimeError> {
    serve_stream_v2_with_metrics(stream, handler, codec_limits, runtime_limits, metrics).await
}

pub async fn serve_stream_v2<S, H>(
    stream: S,
    handler: Arc<H>,
    codec_limits: CodecLimitsV2,
    runtime_limits: RuntimeLimits,
) -> Result<(), RuntimeError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    H: RequestHandlerV2,
{
    serve_stream_v2_with_metrics(
        stream,
        handler,
        codec_limits,
        runtime_limits,
        Arc::new(DataPlaneV2Metrics::default()),
    )
    .await
}

pub async fn serve_stream_v2_with_metrics<S, H>(
    stream: S,
    handler: Arc<H>,
    codec_limits: CodecLimitsV2,
    runtime_limits: RuntimeLimits,
    metrics: Arc<DataPlaneV2Metrics>,
) -> Result<(), RuntimeError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    H: RequestHandlerV2,
{
    let runtime_limits = runtime_limits.validate()?;
    let _connection_guard = V2ConnectionGuard::new(metrics.clone());
    let semaphore = Arc::new(Semaphore::new(runtime_limits.max_in_flight));
    let active_request_ids = Arc::new(Mutex::new(HashSet::<u64>::with_capacity(
        runtime_limits.max_in_flight,
    )));
    let (response_tx, response_rx) =
        mpsc::channel::<Vec<u8>>(runtime_limits.response_queue_capacity);
    let (mut reader, writer) = tokio::io::split(stream);
    let writer_metrics = metrics.clone();
    let writer_task = tokio::spawn(write_responses_v2(writer, response_rx, writer_metrics));

    let read_result = loop {
        let permit = match semaphore.clone().acquire_owned().await {
            Ok(permit) => permit,
            Err(_) => break Ok(()),
        };

        let (version, frame) =
            match read_request_frame_v2(&mut reader, codec_limits, &metrics).await {
                Ok(Some(frame)) => frame,
                Ok(None) => {
                    drop(permit);
                    break Ok(());
                }
                Err(error) => {
                    drop(permit);
                    break Err(error);
                }
            };

        match version {
            VERSION_V1 => {
                let request = match decode_request(&frame, codec_limits.base) {
                    Ok(request) => {
                        metrics.v1_frames_accepted.fetch_add(1, Ordering::Relaxed);
                        request
                    }
                    Err(error) => {
                        drop(permit);
                        metrics.record_frame_rejected_version(Some(VERSION_V1));
                        metrics.requests_rejected.fetch_add(1, Ordering::Relaxed);
                        metrics.record_codec_error(&error);
                        if let Some(request_id) = correlated_request_id(&frame) {
                            let response = Response {
                                request_id,
                                status: match error {
                                    CodecError::UnsupportedVersion(_) => Status::UnsupportedVersion,
                                    _ => Status::MalformedRequest,
                                },
                                body: Vec::new(),
                            };
                            match encode_response(&response, codec_limits.base) {
                                Ok(encoded) => {
                                    if response_tx.send(encoded).await.is_err() {
                                        break Ok(());
                                    }
                                    continue;
                                }
                                Err(encode_error) => break Err(RuntimeError::Codec(encode_error)),
                            }
                        }
                        break Err(RuntimeError::Codec(error));
                    }
                };

                let request_id = request.request_id;
                {
                    let mut active = active_request_ids.lock().await;
                    if !active.insert(request_id) {
                        drop(active);
                        drop(permit);
                        metrics.requests_rejected.fetch_add(1, Ordering::Relaxed);
                        metrics
                            .duplicate_inflight_rejections
                            .fetch_add(1, Ordering::Relaxed);
                        let duplicate = Response {
                            request_id,
                            status: Status::DuplicateInflightRequestId,
                            body: Vec::new(),
                        };
                        let encoded = encode_response(&duplicate, codec_limits.base)?;
                        if response_tx.send(encoded).await.is_err() {
                            break Ok(());
                        }
                        continue;
                    }
                }

                metrics.request_started();
                let handler = handler.clone();
                let response_tx = response_tx.clone();
                let active_request_ids = active_request_ids.clone();
                let request_metrics = metrics.clone();
                tokio::spawn(async move {
                    let started = Instant::now();
                    let handler_response = handler.handle_v1(request).await;
                    let status = handler_response.status;
                    let response = Response {
                        request_id,
                        status,
                        body: handler_response.body,
                    };
                    let encoded = encode_response(&response, codec_limits.base).or_else(|_| {
                        encode_response(
                            &Response {
                                request_id,
                                status: Status::InternalError,
                                body: Vec::new(),
                            },
                            codec_limits.base,
                        )
                    });

                    active_request_ids.lock().await.remove(&request_id);
                    if let Ok(encoded) = encoded {
                        let _ = response_tx.send(encoded).await;
                    }

                    let elapsed_ns = started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
                    request_metrics.record_v1_completion(status, elapsed_ns);
                    drop(permit);
                });
            }
            VERSION_V2 => {
                let request = match decode_request_v2(&frame, codec_limits) {
                    Ok(request) => {
                        metrics.v2_frames_accepted.fetch_add(1, Ordering::Relaxed);
                        request
                    }
                    Err(error) => {
                        drop(permit);
                        metrics.record_frame_rejected_version(Some(VERSION_V2));
                        metrics.requests_rejected.fetch_add(1, Ordering::Relaxed);
                        metrics.record_codec_error(&error);
                        if let Some(request_id) = correlated_request_id(&frame) {
                            let response = ResponseV2 {
                                request_id,
                                status: match error {
                                    CodecError::UnsupportedVersion(_) => Status::UnsupportedVersion,
                                    _ => Status::MalformedRequest,
                                },
                                payload: ResponsePayloadV2::Empty,
                            };
                            match encode_response_v2(&response, codec_limits) {
                                Ok(encoded) => {
                                    if response_tx.send(encoded).await.is_err() {
                                        break Ok(());
                                    }
                                    continue;
                                }
                                Err(encode_error) => break Err(RuntimeError::Codec(encode_error)),
                            }
                        }
                        break Err(RuntimeError::Codec(error));
                    }
                };

                let request_id = request.request_id;
                {
                    let mut active = active_request_ids.lock().await;
                    if !active.insert(request_id) {
                        drop(active);
                        drop(permit);
                        metrics.requests_rejected.fetch_add(1, Ordering::Relaxed);
                        metrics
                            .duplicate_inflight_rejections
                            .fetch_add(1, Ordering::Relaxed);
                        let duplicate = ResponseV2 {
                            request_id,
                            status: Status::DuplicateInflightRequestId,
                            payload: ResponsePayloadV2::Empty,
                        };
                        let encoded = encode_response_v2(&duplicate, codec_limits)?;
                        if response_tx.send(encoded).await.is_err() {
                            break Ok(());
                        }
                        continue;
                    }
                }

                let is_topology = matches!(request.payload, RequestPayloadV2::TopologyQuery { .. });
                metrics.request_started();
                let handler = handler.clone();
                let response_tx = response_tx.clone();
                let active_request_ids = active_request_ids.clone();
                let request_metrics = metrics.clone();
                tokio::spawn(async move {
                    let started = Instant::now();
                    let handler_response = handler.handle_v2(request).await;
                    let mut status = handler_response.status;
                    let response = ResponseV2 {
                        request_id,
                        status,
                        payload: handler_response.payload,
                    };
                    let encoded = encode_response_v2(&response, codec_limits).or_else(|_| {
                        status = Status::InternalError;
                        encode_response_v2(
                            &ResponseV2 {
                                request_id,
                                status: Status::InternalError,
                                payload: ResponsePayloadV2::Empty,
                            },
                            codec_limits,
                        )
                    });

                    active_request_ids.lock().await.remove(&request_id);
                    if let Ok(encoded) = encoded {
                        let _ = response_tx.send(encoded).await;
                    }

                    let elapsed_ns = started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
                    request_metrics.record_v2_completion(is_topology, status, elapsed_ns);
                    drop(permit);
                });
            }
            other => {
                drop(permit);
                metrics.record_frame_rejected_version(Some(other));
                metrics
                    .unsupported_version_errors
                    .fetch_add(1, Ordering::Relaxed);
                break Err(RuntimeError::Codec(CodecError::UnsupportedVersion(other)));
            }
        }
    };

    drop(response_tx);
    let _ = writer_task.await;
    read_result
}

const PIPELINE_IO_BUF_BYTES: usize = 64 * 1024;
const LOCAL_ACTIVE_IDS_INLINE_CAP: usize = 128;

#[derive(Default)]
struct BatchV2Metrics {
    v2_frames_accepted: u64,
    requests_accepted: u64,
    v2_data_completed: u64,
    v2_topology_completed: u64,
    redirects_sent: u64,
    domain_errors: u64,
    overload_responses: u64,
    closed_responses: u64,
    malformed_errors: u64,
    unsupported_version_errors: u64,
    bytes_read: u64,
    bytes_written: u64,
    handler_latency_ns_total: u64,
    batch_peak_in_flight: usize,
}

impl BatchV2Metrics {
    #[inline]
    fn record_status(&mut self, status: Status) {
        match status {
            Status::Ok | Status::NotFound | Status::WrongShard => {}
            Status::Overloaded => self.overload_responses += 1,
            Status::ClosedOrUnavailable => self.closed_responses += 1,
            Status::StaleRouteOrNotOwner => self.redirects_sent += 1,
            Status::DomainError => self.domain_errors += 1,
            Status::MalformedRequest => self.malformed_errors += 1,
            Status::UnsupportedVersion => self.unsupported_version_errors += 1,
            _ => {}
        }
    }

    #[inline]
    fn flush(&mut self, metrics: &DataPlaneV2Metrics) {
        if self.v2_frames_accepted != 0 {
            metrics
                .v2_frames_accepted
                .fetch_add(self.v2_frames_accepted, Ordering::Relaxed);
            self.v2_frames_accepted = 0;
        }
        if self.requests_accepted != 0 {
            metrics
                .requests_accepted
                .fetch_add(self.requests_accepted, Ordering::Relaxed);
            self.requests_accepted = 0;
        }
        if self.v2_data_completed != 0 {
            metrics
                .v2_data_completed
                .fetch_add(self.v2_data_completed, Ordering::Relaxed);
            self.v2_data_completed = 0;
        }
        if self.v2_topology_completed != 0 {
            metrics
                .v2_topology_completed
                .fetch_add(self.v2_topology_completed, Ordering::Relaxed);
            self.v2_topology_completed = 0;
        }
        if self.redirects_sent != 0 {
            metrics
                .redirects_sent
                .fetch_add(self.redirects_sent, Ordering::Relaxed);
            self.redirects_sent = 0;
        }
        if self.domain_errors != 0 {
            metrics
                .domain_errors
                .fetch_add(self.domain_errors, Ordering::Relaxed);
            self.domain_errors = 0;
        }
        if self.overload_responses != 0 {
            metrics
                .overload_responses
                .fetch_add(self.overload_responses, Ordering::Relaxed);
            self.overload_responses = 0;
        }
        if self.closed_responses != 0 {
            metrics
                .closed_responses
                .fetch_add(self.closed_responses, Ordering::Relaxed);
            self.closed_responses = 0;
        }
        if self.malformed_errors != 0 {
            metrics
                .malformed_errors
                .fetch_add(self.malformed_errors, Ordering::Relaxed);
            self.malformed_errors = 0;
        }
        if self.unsupported_version_errors != 0 {
            metrics
                .unsupported_version_errors
                .fetch_add(self.unsupported_version_errors, Ordering::Relaxed);
            self.unsupported_version_errors = 0;
        }
        if self.bytes_read != 0 {
            metrics
                .bytes_read
                .fetch_add(self.bytes_read, Ordering::Relaxed);
            self.bytes_read = 0;
        }
        if self.bytes_written != 0 {
            metrics
                .bytes_written
                .fetch_add(self.bytes_written, Ordering::Relaxed);
            self.bytes_written = 0;
        }
        if self.handler_latency_ns_total != 0 {
            metrics
                .handler_latency_ns_total
                .fetch_add(self.handler_latency_ns_total, Ordering::Relaxed);
            self.handler_latency_ns_total = 0;
        }
        if self.batch_peak_in_flight != 0 {
            metrics
                .peak_in_flight_requests
                .fetch_max(self.batch_peak_in_flight, Ordering::Relaxed);
            self.batch_peak_in_flight = 0;
        }
    }
}

struct LocalActiveIds {
    table: [u64; 256],
    count: usize,
    overflow: Option<HashSet<u64>>,
}

impl LocalActiveIds {
    fn new(_max_in_flight: usize) -> Self {
        Self {
            table: [0u64; 256],
            count: 0,
            overflow: None,
        }
    }

    #[inline]
    fn slot(request_id: u64) -> usize {
        (request_id.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 56) as usize
    }

    #[inline]
    fn len(&self) -> usize {
        match &self.overflow {
            Some(set) => set.len(),
            None => self.count,
        }
    }

    #[inline]
    fn insert(&mut self, request_id: u64) -> bool {
        if let Some(set) = &mut self.overflow {
            return set.insert(request_id);
        }
        if self.count < LOCAL_ACTIVE_IDS_INLINE_CAP && request_id != 0 {
            let mut idx = Self::slot(request_id);
            let mut first_empty = None;
            for _ in 0..256 {
                let entry = self.table[idx];
                if entry == request_id {
                    return false;
                }
                if entry == 0 {
                    if first_empty.is_none() {
                        first_empty = Some(idx);
                    }
                    break;
                }
                idx = (idx + 1) & 255;
            }
            if let Some(pos) = first_empty {
                self.table[pos] = request_id;
                self.count += 1;
                return true;
            }
        }
        let mut set = HashSet::with_capacity(self.count * 2 + 16);
        for &id in &self.table {
            if id != 0 {
                set.insert(id);
            }
        }
        let inserted = set.insert(request_id);
        self.overflow = Some(set);
        inserted
    }

    #[inline]
    fn remove(&mut self, request_id: u64) {
        if let Some(set) = &mut self.overflow {
            set.remove(&request_id);
            return;
        }
        let mut idx = Self::slot(request_id);
        for _ in 0..256 {
            let entry = self.table[idx];
            if entry == request_id {
                self.table[idx] = 0;
                self.count -= 1;
                // Backshift subsequent entries in the probe chain.
                let mut hole = idx;
                let mut scan = (idx + 1) & 255;
                loop {
                    let next = self.table[scan];
                    if next == 0 {
                        break;
                    }
                    let home = Self::slot(next);
                    let dist_next = scan.wrapping_sub(home) & 255;
                    let dist_hole = scan.wrapping_sub(hole) & 255;
                    if dist_next >= dist_hole {
                        self.table[hole] = next;
                        self.table[scan] = 0;
                        hole = scan;
                    }
                    scan = (scan + 1) & 255;
                }
                return;
            }
            if entry == 0 {
                return;
            }
            idx = (idx + 1) & 255;
        }
    }

    #[inline]
    fn clear_all_fast(&mut self) {
        if self.overflow.is_none() && self.count == 0 {
            return;
        }
        if let Some(set) = &mut self.overflow {
            set.clear();
            return;
        }
        self.table = [0u64; 256];
        self.count = 0;
    }
}

struct AsyncV2Completion {
    request_id: u64,
    is_topology: bool,
    status: Status,
    encoded: Option<Vec<u8>>,
    elapsed_ns: u64,
}

#[inline]
fn write_v2_prefix_and_header(
    out: &mut Vec<u8>,
    payload_len: u32,
    request_id: u64,
    status: Status,
    payload_kind: u8,
) {
    out.extend_from_slice(&MAGIC.to_be_bytes());
    out.push(VERSION_V2);
    out.push(FrameKind::Response as u8);
    out.extend_from_slice(&0u16.to_be_bytes());
    out.extend_from_slice(&payload_len.to_be_bytes());
    out.extend_from_slice(&0u16.to_be_bytes());
    out.extend_from_slice(&request_id.to_be_bytes());
    out.extend_from_slice(&(status as u16).to_be_bytes());
    out.extend_from_slice(&0u16.to_be_bytes());
    out.push(payload_kind);
}

/// Fast zero-alloc parser for plain `VERSION_V2` `DataCommand::Get` frames with
/// zero flags (no idempotency token). Returns `(request_id, shard_id, key)`.
#[inline]
fn try_parse_v2_plain_get<'a>(
    frame: &'a [u8],
    payload_len: usize,
    codec_limits: CodecLimitsV2,
) -> Option<(u64, u16, &'a [u8])> {
    if payload_len < 18 || frame.len() < 30 {
        return None;
    }
    if frame[22] != 0 || frame[23] != 0 || frame[24] != 1 || frame[25] != 0x01 {
        return None;
    }
    let klen = u32::from_be_bytes([frame[26], frame[27], frame[28], frame[29]]) as usize;
    if klen == 0 || klen > codec_limits.base.max_key || 18usize.checked_add(klen)? != payload_len {
        return None;
    }
    let request_id = u64::from_be_bytes([
        frame[12], frame[13], frame[14], frame[15], frame[16], frame[17], frame[18], frame[19],
    ]);
    let shard_id = u16::from_be_bytes([frame[20], frame[21]]);
    if request_id == 0 || shard_id >= 1024 {
        return None;
    }
    Some((request_id, shard_id, &frame[30..30 + klen]))
}

#[inline]
fn try_parse_v2_plain_set<'a>(
    frame: &'a [u8],
    payload_len: usize,
    codec_limits: CodecLimitsV2,
) -> Option<(u64, u16, &'a [u8], &'a [u8])> {
    if payload_len < 26 || frame.len() < 37 {
        return None;
    }
    // flags=0, token=None(0), payload=Data(1), op=Set(0x04), cond=Always(0), ttl=Clear(1), return_prev=false(0)
    if frame[22] != 0
        || frame[23] != 0
        || frame[24] != 1
        || frame[25] != 0x04
        || frame[26] != 0
        || frame[27] != 1
        || frame[28] != 0
    {
        return None;
    }
    let klen = u32::from_be_bytes([frame[29], frame[30], frame[31], frame[32]]) as usize;
    if klen == 0 || klen > codec_limits.base.max_key {
        return None;
    }
    let vlen_pos = 33usize.checked_add(klen)?;
    let val_start = vlen_pos.checked_add(4)?;
    if frame.len() < val_start {
        return None;
    }
    let vlen = u32::from_be_bytes([
        frame[vlen_pos],
        frame[vlen_pos + 1],
        frame[vlen_pos + 2],
        frame[vlen_pos + 3],
    ]) as usize;
    if vlen > codec_limits.base.max_value {
        return None;
    }
    if 25usize.checked_add(klen)?.checked_add(vlen)? != payload_len {
        return None;
    }
    let request_id = u64::from_be_bytes([
        frame[12], frame[13], frame[14], frame[15], frame[16], frame[17], frame[18], frame[19],
    ]);
    let shard_id = u16::from_be_bytes([frame[20], frame[21]]);
    if request_id == 0 || shard_id >= 1024 {
        return None;
    }
    Some((
        request_id,
        shard_id,
        &frame[33..33 + klen],
        &frame[val_start..val_start + vlen],
    ))
}

#[inline]
fn encode_v2_response_into(
    response: &ResponseV2,
    codec_limits: CodecLimitsV2,
    out: &mut Vec<u8>,
) -> Status {
    if response.request_id != 0 {
        match (response.status, &response.payload) {
            (Status::Ok, ResponsePayloadV2::Data(DataResponse::OptBytes(None))) => {
                write_v2_prefix_and_header(out, 15, response.request_id, Status::Ok, 1);
                out.extend_from_slice(&[0x01, 0x00]);
                return Status::Ok;
            }
            (Status::Ok, ResponsePayloadV2::Data(DataResponse::OptBytes(Some(bytes))))
                if bytes.len() <= codec_limits.base.max_value
                    && FRAME_PREFIX_LEN + 19 + bytes.len() <= codec_limits.base.max_frame =>
            {
                let payload_len = (19 + bytes.len()) as u32;
                out.reserve(FRAME_PREFIX_LEN + payload_len as usize);
                write_v2_prefix_and_header(out, payload_len, response.request_id, Status::Ok, 1);
                out.extend_from_slice(&[0x01, 0x01]);
                out.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
                out.extend_from_slice(bytes);
                return Status::Ok;
            }
            (
                Status::Ok,
                ResponsePayloadV2::Data(DataResponse::Mutation(m)),
            ) if m.prev_value.is_none() => {
                write_v2_prefix_and_header(out, 24, response.request_id, Status::Ok, 1);
                out.push(0x04);
                out.push(u8::from(m.applied));
                out.extend_from_slice(&m.version.to_be_bytes());
                out.push(0);
                return Status::Ok;
            }
            (status, ResponsePayloadV2::Empty)
                if status != Status::Ok
                    && status != Status::DomainError
                    && status != Status::StaleRouteOrNotOwner =>
            {
                write_v2_prefix_and_header(out, 13, response.request_id, status, 0);
                return status;
            }
            _ => {}
        }
    }
    match encode_response_v2(response, codec_limits) {
        Ok(encoded) => {
            out.extend_from_slice(&encoded);
            response.status
        }
        Err(_) => {
            if let Ok(encoded) = encode_response_v2(
                &ResponseV2 {
                    request_id: response.request_id,
                    status: Status::InternalError,
                    payload: ResponsePayloadV2::Empty,
                },
                codec_limits,
            ) {
                out.extend_from_slice(&encoded);
            }
            Status::InternalError
        }
    }
}

async fn flush_write_buf_v2<W: AsyncWrite + Unpin>(
    stream: &mut W,
    write_buf: &mut Vec<u8>,
    writer_open: &mut bool,
    metrics: &DataPlaneV2Metrics,
) {
    if write_buf.is_empty() {
        return;
    }
    if *writer_open {
        if write_all_counted_v2(stream, write_buf, metrics)
            .await
            .is_err()
            || stream.flush().await.is_err()
        {
            *writer_open = false;
        }
    }
    write_buf.clear();
}

fn apply_async_v2_completion(
    done: AsyncV2Completion,
    active_ids: &mut LocalActiveIds,
    write_buf: &mut Vec<u8>,
    writer_open: bool,
    metrics: &DataPlaneV2Metrics,
) {
    active_ids.remove(done.request_id);
    if writer_open {
        if let Some(encoded) = done.encoded {
            write_buf.extend_from_slice(&encoded);
        }
    }
    metrics.record_v2_completion(done.is_topology, done.status, done.elapsed_ns);
}

fn apply_fast_set_completion(
    done: AsyncV2FastSetCompletion,
    active_ids: &mut LocalActiveIds,
    write_buf: &mut Vec<u8>,
    writer_open: bool,
    codec_limits: CodecLimitsV2,
    metrics: &DataPlaneV2Metrics,
) {
    active_ids.remove(done.request_id);
    let status = match done.outcome {
        FastSetOutcome::OkVersion(version) => {
            if writer_open {
                write_v2_prefix_and_header(write_buf, 24, done.request_id, Status::Ok, 1);
                let mut tail = [0u8; 11];
                tail[0] = 0x04; // DataResponse::Mutation
                tail[1] = 0x01; // applied = true
                tail[2..10].copy_from_slice(&version.to_be_bytes());
                tail[10] = 0x00; // prev_value = None
                write_buf.extend_from_slice(&tail);
            }
            Status::Ok
        }
        FastSetOutcome::Response(resp) => {
            let response = ResponseV2 {
                request_id: done.request_id,
                status: resp.status,
                payload: resp.payload,
            };
            if writer_open {
                encode_v2_response_into(&response, codec_limits, write_buf)
            } else {
                resp.status
            }
        }
    };
    metrics.record_v2_completion(false, status, 0);
}

pub async fn serve_listener_v2_only_with_metrics<H: RequestHandlerV2>(
    listener: TcpListener,
    handler: Arc<H>,
    codec_limits: CodecLimitsV2,
    runtime_limits: RuntimeLimits,
    metrics: Arc<DataPlaneV2Metrics>,
) -> Result<(), RuntimeError> {
    let runtime_limits = runtime_limits.validate()?;
    loop {
        let (stream, _) = listener.accept().await?;
        stream.set_nodelay(true)?;
        let handler = handler.clone();
        let metrics = metrics.clone();
        tokio::spawn(async move {
            let _ = serve_connection_v2_only_with_metrics(
                stream,
                handler,
                codec_limits,
                runtime_limits,
                metrics,
            )
            .await;
        });
    }
}

pub async fn serve_connection_v2_only_with_metrics<H: RequestHandlerV2>(
    stream: TcpStream,
    handler: Arc<H>,
    codec_limits: CodecLimitsV2,
    runtime_limits: RuntimeLimits,
    metrics: Arc<DataPlaneV2Metrics>,
) -> Result<(), RuntimeError> {
    stream.set_nodelay(true)?;
    serve_stream_v2_only_with_metrics(stream, handler, codec_limits, runtime_limits, metrics).await
}

pub async fn serve_stream_v2_only_with_metrics<S, H>(
    mut stream: S,
    handler: Arc<H>,
    codec_limits: CodecLimitsV2,
    runtime_limits: RuntimeLimits,
    metrics: Arc<DataPlaneV2Metrics>,
) -> Result<(), RuntimeError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    H: RequestHandlerV2,
{
    let runtime_limits = runtime_limits.validate()?;
    let _connection_guard = V2ConnectionGuard::new(metrics.clone());
    let mut read_buf = vec![0u8; PIPELINE_IO_BUF_BYTES];
    let mut read_pos: usize = 0;
    let mut read_end: usize = 0;
    let mut write_buf = Vec::with_capacity(PIPELINE_IO_BUF_BYTES);
    let mut writer_open = true;
    let mut active_ids = LocalActiveIds::new(runtime_limits.max_in_flight);
    let mut batch_fast_ids = Vec::with_capacity(runtime_limits.max_in_flight.min(64));
    let mut async_inflight: tokio::task::JoinSet<AsyncV2Completion> = tokio::task::JoinSet::new();
    let (fast_async_tx, mut fast_async_rx) =
        mpsc::unbounded_channel::<AsyncV2FastSetCompletion>();
    let mut fast_async_inflight: usize = 0;
    let mut batch_metrics = BatchV2Metrics::default();
    let mut eof = false;
    let mut single_batch_counter: u64 = 0;
    let mut exit_result: Result<(), RuntimeError> = Ok(());

    'conn: loop {
        let mut hit_inflight_limit = false;
        let mut need_more_bytes = false;
        let mut batch_started: Option<Instant> = None;
        let mut batch_fast_completed: u64 = 0;
        let mut batch_fast_get_reads: u64 = 0;

        while !eof {
            if active_ids.len() >= runtime_limits.max_in_flight {
                hit_inflight_limit = true;
                break;
            }
            let available = read_end - read_pos;
            if available < FRAME_PREFIX_LEN {
                need_more_bytes = true;
                break;
            }
            let mut prefix = [0u8; FRAME_PREFIX_LEN];
            prefix.copy_from_slice(&read_buf[read_pos..read_pos + FRAME_PREFIX_LEN]);
            let decoded = match decode_prefix_versioned(&prefix, codec_limits.base) {
                Ok(decoded) => decoded,
                Err(error) => {
                    batch_metrics.flush(&metrics);
                    metrics.record_frame_rejected_version(prefix_version_hint(&prefix));
                    metrics.record_codec_error(&error);
                    exit_result = Err(RuntimeError::Codec(error));
                    break 'conn;
                }
            };
            if decoded.version != VERSION_V2 {
                batch_metrics.flush(&metrics);
                metrics.record_frame_rejected_version(Some(decoded.version));
                metrics.requests_rejected.fetch_add(1, Ordering::Relaxed);
                metrics
                    .unsupported_version_errors
                    .fetch_add(1, Ordering::Relaxed);
                exit_result = Err(RuntimeError::Codec(CodecError::UnsupportedVersion(
                    decoded.version,
                )));
                break 'conn;
            }
            if decoded.kind != FrameKind::Request {
                batch_metrics.flush(&metrics);
                metrics.record_frame_rejected_version(Some(VERSION_V2));
                metrics.malformed_errors.fetch_add(1, Ordering::Relaxed);
                exit_result = Err(RuntimeError::UnexpectedFrameKind(decoded.kind));
                break 'conn;
            }
            let payload_len = decoded.payload_len as usize;
            let total = match FRAME_PREFIX_LEN.checked_add(payload_len) {
                Some(total) => total,
                None => {
                    batch_metrics.flush(&metrics);
                    metrics.record_frame_rejected_version(Some(VERSION_V2));
                    metrics.malformed_errors.fetch_add(1, Ordering::Relaxed);
                    exit_result = Err(RuntimeError::Codec(CodecError::LengthOverflow));
                    break 'conn;
                }
            };
            if available < total {
                if total > read_buf.len() {
                    if read_pos > 0 {
                        read_buf.copy_within(read_pos..read_end, 0);
                        read_end -= read_pos;
                        read_pos = 0;
                    }
                    read_buf.resize(total, 0);
                }
                need_more_bytes = true;
                break;
            }

            let frame_slice = &read_buf[read_pos..read_pos + total];
            read_pos += total;

            // Zero-alloc inline fast path for plain VERSION_V2 GET frames.
            if let Some((request_id, shard_id, key)) =
                try_parse_v2_plain_get(frame_slice, payload_len, codec_limits)
            {
                let solo_fast = async_inflight.is_empty()
                    && fast_async_inflight == 0
                    && batch_fast_ids.is_empty()
                    && read_pos == read_end;
                if !solo_fast && !active_ids.insert(request_id) {
                    metrics.requests_rejected.fetch_add(1, Ordering::Relaxed);
                    metrics
                        .duplicate_inflight_rejections
                        .fetch_add(1, Ordering::Relaxed);
                    let duplicate = ResponseV2 {
                        request_id,
                        status: Status::DuplicateInflightRequestId,
                        payload: ResponsePayloadV2::Empty,
                    };
                    batch_metrics.v2_frames_accepted += 1;
                    encode_v2_response_into(&duplicate, codec_limits, &mut write_buf);
                    if write_buf.len() >= PIPELINE_IO_BUF_BYTES {
                        batch_metrics.flush(&metrics);
                        flush_write_buf_v2(&mut stream, &mut write_buf, &mut writer_open, &metrics)
                            .await;
                    }
                    continue;
                }
                let hdr_start = write_buf.len();
                // Reserve 31 bytes: 12 prefix + 8 req_id + 2 status + 2 flags + 1 kind + 1 optbytes + 1 some + 4 vlen
                write_buf.reserve(31 + 128);
                write_buf.resize(hdr_start + 31, 0);
                if let Some(get_res) =
                    handler.try_handle_v2_get_into_batched(shard_id, key, &mut write_buf)
                {
                    if !solo_fast || (single_batch_counter & 15) == 0 {
                        let _ = batch_started.get_or_insert_with(Instant::now);
                    }
                    if solo_fast {
                        single_batch_counter = single_batch_counter.wrapping_add(1);
                    }
                    batch_metrics.v2_frames_accepted += 1;
                    batch_metrics.requests_accepted += 1;
                    let inflight_now = if solo_fast { 1 } else { active_ids.len() };
                    if inflight_now > batch_metrics.batch_peak_in_flight {
                        batch_metrics.batch_peak_in_flight = inflight_now;
                    }
                    if !solo_fast {
                        batch_fast_ids.push(request_id);
                    }
                    batch_fast_completed += 1;
                    batch_metrics.v2_data_completed += 1;
                    match get_res {
                        Ok(true) => {
                            batch_fast_get_reads += 1;
                            let vlen = write_buf.len() - (hdr_start + 31);
                            if vlen <= codec_limits.base.max_value
                                && FRAME_PREFIX_LEN + 19 + vlen <= codec_limits.base.max_frame
                            {
                                let resp_payload_len = (19 + vlen) as u32;
                                let hdr = &mut write_buf[hdr_start..hdr_start + 31];
                                hdr[0..2].copy_from_slice(&MAGIC.to_be_bytes());
                                hdr[2] = VERSION_V2;
                                hdr[3] = FrameKind::Response as u8;
                                hdr[4..6].copy_from_slice(&0u16.to_be_bytes());
                                hdr[6..10].copy_from_slice(&resp_payload_len.to_be_bytes());
                                hdr[10..12].copy_from_slice(&0u16.to_be_bytes());
                                hdr[12..20].copy_from_slice(&request_id.to_be_bytes());
                                hdr[20..22].copy_from_slice(&(Status::Ok as u16).to_be_bytes());
                                hdr[22..24].copy_from_slice(&0u16.to_be_bytes());
                                hdr[24] = 1; // RESP_PAYLOAD_DATA
                                hdr[25] = 0x01; // OptBytes
                                hdr[26] = 0x01; // Some
                                hdr[27..31].copy_from_slice(&(vlen as u32).to_be_bytes());
                            } else {
                                write_buf.truncate(hdr_start);
                                write_v2_prefix_and_header(
                                    &mut write_buf,
                                    13,
                                    request_id,
                                    Status::InternalError,
                                    0,
                                );
                                batch_metrics.record_status(Status::InternalError);
                            }
                        }
                        Ok(false) => {
                            batch_fast_get_reads += 1;
                            write_buf.truncate(hdr_start);
                            write_v2_prefix_and_header(
                                &mut write_buf,
                                15,
                                request_id,
                                Status::Ok,
                                1,
                            );
                            write_buf.extend_from_slice(&[0x01, 0x00]);
                        }
                        Err(status) => {
                            write_buf.truncate(hdr_start);
                            write_v2_prefix_and_header(
                                &mut write_buf,
                                13,
                                request_id,
                                status,
                                0,
                            );
                            batch_metrics.record_status(status);
                        }
                    }
                    if write_buf.len() >= PIPELINE_IO_BUF_BYTES {
                        if let Some(t0) = batch_started.take() {
                            if batch_fast_completed > 0 {
                                batch_metrics.handler_latency_ns_total +=
                                    t0.elapsed().as_nanos().min(u64::MAX as u128) as u64;
                                batch_fast_completed = 0;
                            }
                        }
                        if batch_fast_get_reads > 0 {
                            handler.flush_fast_get_metrics(batch_fast_get_reads);
                            batch_fast_get_reads = 0;
                        }
                        batch_metrics.flush(&metrics);
                        flush_write_buf_v2(&mut stream, &mut write_buf, &mut writer_open, &metrics)
                            .await;
                    }
                    continue;
                }
                // Handler declined zero-alloc fast path; undo reservation and active_id.
                write_buf.truncate(hdr_start);
                if !solo_fast {
                    active_ids.remove(request_id);
                }
            }

            // Zero-alloc inline fast path for plain unconditional VERSION_V2 SET frames.
            if let Some((request_id, shard_id, key, value)) =
                try_parse_v2_plain_set(frame_slice, payload_len, codec_limits)
            {
                let solo_fast = async_inflight.is_empty()
                    && fast_async_inflight == 0
                    && batch_fast_ids.is_empty()
                    && read_pos == read_end;
                if !solo_fast && !active_ids.insert(request_id) {
                    metrics.requests_rejected.fetch_add(1, Ordering::Relaxed);
                    metrics
                        .duplicate_inflight_rejections
                        .fetch_add(1, Ordering::Relaxed);
                    let duplicate = ResponseV2 {
                        request_id,
                        status: Status::DuplicateInflightRequestId,
                        payload: ResponsePayloadV2::Empty,
                    };
                    batch_metrics.v2_frames_accepted += 1;
                    encode_v2_response_into(&duplicate, codec_limits, &mut write_buf);
                    if write_buf.len() >= PIPELINE_IO_BUF_BYTES {
                        batch_metrics.flush(&metrics);
                        flush_write_buf_v2(&mut stream, &mut write_buf, &mut writer_open, &metrics)
                            .await;
                    }
                    continue;
                }
                if let Some(set_res) = handler.try_handle_v2_set_fast(shard_id, key, value) {
                    if !solo_fast || (single_batch_counter & 15) == 0 {
                        let _ = batch_started.get_or_insert_with(Instant::now);
                    }
                    if solo_fast {
                        single_batch_counter = single_batch_counter.wrapping_add(1);
                    }
                    batch_metrics.v2_frames_accepted += 1;
                    batch_metrics.requests_accepted += 1;
                    let inflight_now = if solo_fast { 1 } else { active_ids.len() };
                    if inflight_now > batch_metrics.batch_peak_in_flight {
                        batch_metrics.batch_peak_in_flight = inflight_now;
                    }
                    if !solo_fast {
                        batch_fast_ids.push(request_id);
                    }
                    batch_fast_completed += 1;
                    batch_metrics.v2_data_completed += 1;
                    match set_res {
                        Ok(version) => {
                            write_v2_prefix_and_header(
                                &mut write_buf,
                                24,
                                request_id,
                                Status::Ok,
                                1,
                            );
                            let mut tail = [0u8; 11];
                            tail[0] = 0x04; // DataResponse::Mutation
                            tail[1] = 0x01; // applied = true
                            tail[2..10].copy_from_slice(&version.to_be_bytes());
                            tail[10] = 0x00; // prev_value = None
                            write_buf.extend_from_slice(&tail);
                        }
                        Err(status) => {
                            write_v2_prefix_and_header(
                                &mut write_buf,
                                13,
                                request_id,
                                status,
                                0,
                            );
                            batch_metrics.record_status(status);
                        }
                    }
                    if write_buf.len() >= PIPELINE_IO_BUF_BYTES {
                        if let Some(t0) = batch_started.take() {
                            if batch_fast_completed > 0 {
                                batch_metrics.handler_latency_ns_total +=
                                    t0.elapsed().as_nanos().min(u64::MAX as u128) as u64;
                                batch_fast_completed = 0;
                            }
                        }
                        if batch_fast_get_reads > 0 {
                            handler.flush_fast_get_metrics(batch_fast_get_reads);
                            batch_fast_get_reads = 0;
                        }
                        batch_metrics.flush(&metrics);
                        flush_write_buf_v2(&mut stream, &mut write_buf, &mut writer_open, &metrics)
                            .await;
                    }
                    continue;
                }
                if handler.try_submit_v2_set_async(
                    request_id,
                    shard_id,
                    key,
                    value,
                    &fast_async_tx,
                ) {
                    if solo_fast {
                        let _ = active_ids.insert(request_id);
                    }
                    batch_metrics.v2_frames_accepted += 1;
                    metrics.request_started();
                    fast_async_inflight += 1;
                    continue;
                }
                if !solo_fast {
                    active_ids.remove(request_id);
                }
            }

            let request = match decode_request_v2(frame_slice, codec_limits) {
                Ok(request) => {
                    batch_metrics.v2_frames_accepted += 1;
                    request
                }
                Err(error) => {
                    batch_metrics.flush(&metrics);
                    metrics.record_frame_rejected_version(Some(VERSION_V2));
                    metrics.requests_rejected.fetch_add(1, Ordering::Relaxed);
                    metrics.record_codec_error(&error);
                    if let Some(request_id) = correlated_request_id(frame_slice) {
                        let response = ResponseV2 {
                            request_id,
                            status: match error {
                                CodecError::UnsupportedVersion(_) => Status::UnsupportedVersion,
                                _ => Status::MalformedRequest,
                            },
                            payload: ResponsePayloadV2::Empty,
                        };
                        encode_v2_response_into(&response, codec_limits, &mut write_buf);
                        if write_buf.len() >= PIPELINE_IO_BUF_BYTES {
                            flush_write_buf_v2(
                                &mut stream,
                                &mut write_buf,
                                &mut writer_open,
                                &metrics,
                            )
                            .await;
                        }
                        continue;
                    }
                    exit_result = Err(RuntimeError::Codec(error));
                    break 'conn;
                }
            };

            let request_id = request.request_id;
            if !active_ids.insert(request_id) {
                batch_metrics.flush(&metrics);
                metrics.requests_rejected.fetch_add(1, Ordering::Relaxed);
                metrics
                    .duplicate_inflight_rejections
                    .fetch_add(1, Ordering::Relaxed);
                let duplicate = ResponseV2 {
                    request_id,
                    status: Status::DuplicateInflightRequestId,
                    payload: ResponsePayloadV2::Empty,
                };
                encode_v2_response_into(&duplicate, codec_limits, &mut write_buf);
                if write_buf.len() >= PIPELINE_IO_BUF_BYTES {
                    flush_write_buf_v2(&mut stream, &mut write_buf, &mut writer_open, &metrics)
                        .await;
                }
                continue;
            }

            let is_topology = matches!(request.payload, RequestPayloadV2::TopologyQuery { .. });
            match handler.try_handle_v2_fast(request) {
                Ok(handler_response) => {
                    let started_batch = batch_started.get_or_insert_with(Instant::now);
                    let _ = started_batch;
                    batch_metrics.requests_accepted += 1;
                    let inflight_now = active_ids.len();
                    if inflight_now > batch_metrics.batch_peak_in_flight {
                        batch_metrics.batch_peak_in_flight = inflight_now;
                    }
                    batch_fast_ids.push(request_id);
                    batch_fast_completed += 1;
                    let response = ResponseV2 {
                        request_id,
                        status: handler_response.status,
                        payload: handler_response.payload,
                    };
                    let status = encode_v2_response_into(&response, codec_limits, &mut write_buf);
                    if is_topology {
                        batch_metrics.v2_topology_completed += 1;
                    } else {
                        batch_metrics.v2_data_completed += 1;
                    }
                    batch_metrics.record_status(status);
                    if write_buf.len() >= PIPELINE_IO_BUF_BYTES {
                        if let Some(t0) = batch_started.take() {
                            if batch_fast_completed > 0 {
                                batch_metrics.handler_latency_ns_total +=
                                    t0.elapsed().as_nanos().min(u64::MAX as u128) as u64;
                                batch_fast_completed = 0;
                            }
                        }
                        if batch_fast_get_reads > 0 {
                            handler.flush_fast_get_metrics(batch_fast_get_reads);
                            batch_fast_get_reads = 0;
                        }
                        batch_metrics.flush(&metrics);
                        flush_write_buf_v2(&mut stream, &mut write_buf, &mut writer_open, &metrics)
                            .await;
                    }
                }
                Err(request) => {
                    batch_metrics.flush(&metrics);
                    metrics.request_started();
                    let started = Instant::now();
                    let handler = handler.clone();
                    async_inflight.spawn(async move {
                        let handler_response = handler.handle_v2(request).await;
                        let mut status = handler_response.status;
                        let response = ResponseV2 {
                            request_id,
                            status,
                            payload: handler_response.payload,
                        };
                        let encoded = encode_response_v2(&response, codec_limits).or_else(|_| {
                            status = Status::InternalError;
                            encode_response_v2(
                                &ResponseV2 {
                                    request_id,
                                    status: Status::InternalError,
                                    payload: ResponsePayloadV2::Empty,
                                },
                                codec_limits,
                            )
                        });
                        let elapsed_ns = started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
                        AsyncV2Completion {
                            request_id,
                            is_topology,
                            status,
                            encoded: encoded.ok(),
                            elapsed_ns,
                        }
                    });
                }
            }
        }

        if let Some(t0) = batch_started.take() {
            if batch_fast_completed > 0 {
                batch_metrics.handler_latency_ns_total +=
                    t0.elapsed().as_nanos().min(u64::MAX as u128) as u64;
            }
        }
        if batch_fast_get_reads > 0 {
            handler.flush_fast_get_metrics(batch_fast_get_reads);
        }
        batch_metrics.flush(&metrics);

        // Release completed inline fast-path request IDs only after the batch
        // parse window finishes so duplicate IDs within the same batch are
        // rejected fail-closed.
        let released_fast = !batch_fast_ids.is_empty();
        if async_inflight.is_empty() && fast_async_inflight == 0 && batch_fast_ids.len() > 16 {
            batch_fast_ids.clear();
            active_ids.clear_all_fast();
        } else {
            for id in batch_fast_ids.drain(..) {
                active_ids.remove(id);
            }
        }
        while fast_async_inflight > 0 {
            match fast_async_rx.try_recv() {
                Ok(done) => {
                    fast_async_inflight -= 1;
                    apply_fast_set_completion(
                        done,
                        &mut active_ids,
                        &mut write_buf,
                        writer_open,
                        codec_limits,
                        &metrics,
                    );
                }
                Err(_) => break,
            }
        }
        flush_write_buf_v2(&mut stream, &mut write_buf, &mut writer_open, &metrics).await;

        if eof {
            break 'conn;
        }
        if hit_inflight_limit && released_fast {
            continue 'conn;
        }
        if hit_inflight_limit && (!async_inflight.is_empty() || fast_async_inflight > 0) {
            if !async_inflight.is_empty() && fast_async_inflight > 0 {
                tokio::select! {
                    joined = async_inflight.join_next() => {
                        if let Some(Ok(done)) = joined {
                            apply_async_v2_completion(done, &mut active_ids, &mut write_buf, writer_open, &metrics);
                        }
                    }
                    fast_done = fast_async_rx.recv() => {
                        if let Some(done) = fast_done {
                            fast_async_inflight -= 1;
                            apply_fast_set_completion(done, &mut active_ids, &mut write_buf, writer_open, codec_limits, &metrics);
                        }
                    }
                }
            } else if fast_async_inflight > 0 {
                if let Some(done) = fast_async_rx.recv().await {
                    fast_async_inflight -= 1;
                    apply_fast_set_completion(
                        done,
                        &mut active_ids,
                        &mut write_buf,
                        writer_open,
                        codec_limits,
                        &metrics,
                    );
                }
            } else if let Some(Ok(done)) = async_inflight.join_next().await {
                apply_async_v2_completion(done, &mut active_ids, &mut write_buf, writer_open, &metrics);
            }
            while let Some(Ok(done)) = async_inflight.try_join_next() {
                apply_async_v2_completion(done, &mut active_ids, &mut write_buf, writer_open, &metrics);
            }
            while fast_async_inflight > 0 {
                match fast_async_rx.try_recv() {
                    Ok(done) => {
                        fast_async_inflight -= 1;
                        apply_fast_set_completion(
                            done,
                            &mut active_ids,
                            &mut write_buf,
                            writer_open,
                            codec_limits,
                            &metrics,
                        );
                    }
                    Err(_) => break,
                }
            }
            flush_write_buf_v2(&mut stream, &mut write_buf, &mut writer_open, &metrics).await;
            continue 'conn;
        }

        if !need_more_bytes {
            continue 'conn;
        }

        if read_pos == read_end {
            read_pos = 0;
            read_end = 0;
        } else if read_pos >= read_buf.len() / 2 || read_end == read_buf.len() {
            read_buf.copy_within(read_pos..read_end, 0);
            read_end -= read_pos;
            read_pos = 0;
        }

        let read_outcome = if !async_inflight.is_empty() && fast_async_inflight > 0 {
            tokio::select! {
                fast_done = fast_async_rx.recv() => {
                    if let Some(done) = fast_done {
                        fast_async_inflight -= 1;
                        apply_fast_set_completion(done, &mut active_ids, &mut write_buf, writer_open, codec_limits, &metrics);
                    }
                    while fast_async_inflight > 0 {
                        match fast_async_rx.try_recv() {
                            Ok(done) => {
                                fast_async_inflight -= 1;
                                apply_fast_set_completion(done, &mut active_ids, &mut write_buf, writer_open, codec_limits, &metrics);
                            }
                            Err(_) => break,
                        }
                    }
                    while let Some(Ok(done)) = async_inflight.try_join_next() {
                        apply_async_v2_completion(done, &mut active_ids, &mut write_buf, writer_open, &metrics);
                    }
                    flush_write_buf_v2(&mut stream, &mut write_buf, &mut writer_open, &metrics).await;
                    continue 'conn;
                }
                joined = async_inflight.join_next() => {
                    if let Some(Ok(done)) = joined {
                        apply_async_v2_completion(done, &mut active_ids, &mut write_buf, writer_open, &metrics);
                    }
                    while let Some(Ok(done)) = async_inflight.try_join_next() {
                        apply_async_v2_completion(done, &mut active_ids, &mut write_buf, writer_open, &metrics);
                    }
                    while fast_async_inflight > 0 {
                        match fast_async_rx.try_recv() {
                            Ok(done) => {
                                fast_async_inflight -= 1;
                                apply_fast_set_completion(done, &mut active_ids, &mut write_buf, writer_open, codec_limits, &metrics);
                            }
                            Err(_) => break,
                        }
                    }
                    flush_write_buf_v2(&mut stream, &mut write_buf, &mut writer_open, &metrics).await;
                    continue 'conn;
                }
                read_res = stream.read(&mut read_buf[read_end..]) => read_res,
            }
        } else if fast_async_inflight > 0 {
            tokio::select! {
                fast_done = fast_async_rx.recv() => {
                    if let Some(done) = fast_done {
                        fast_async_inflight -= 1;
                        apply_fast_set_completion(done, &mut active_ids, &mut write_buf, writer_open, codec_limits, &metrics);
                    }
                    while fast_async_inflight > 0 {
                        match fast_async_rx.try_recv() {
                            Ok(done) => {
                                fast_async_inflight -= 1;
                                apply_fast_set_completion(done, &mut active_ids, &mut write_buf, writer_open, codec_limits, &metrics);
                            }
                            Err(_) => break,
                        }
                    }
                    flush_write_buf_v2(&mut stream, &mut write_buf, &mut writer_open, &metrics).await;
                    continue 'conn;
                }
                read_res = stream.read(&mut read_buf[read_end..]) => read_res,
            }
        } else if !async_inflight.is_empty() {
            tokio::select! {
                joined = async_inflight.join_next() => {
                    if let Some(Ok(done)) = joined {
                        apply_async_v2_completion(done, &mut active_ids, &mut write_buf, writer_open, &metrics);
                    }
                    while let Some(Ok(done)) = async_inflight.try_join_next() {
                        apply_async_v2_completion(done, &mut active_ids, &mut write_buf, writer_open, &metrics);
                    }
                    flush_write_buf_v2(&mut stream, &mut write_buf, &mut writer_open, &metrics).await;
                    continue 'conn;
                }
                read_res = stream.read(&mut read_buf[read_end..]) => read_res,
            }
        } else {
            stream.read(&mut read_buf[read_end..]).await
        };

        match read_outcome {
            Ok(0) => {
                if read_end > read_pos {
                    let available = read_end - read_pos;
                    let version_hint = if available >= FRAME_PREFIX_LEN {
                        let mut prefix = [0u8; FRAME_PREFIX_LEN];
                        prefix.copy_from_slice(&read_buf[read_pos..read_pos + FRAME_PREFIX_LEN]);
                        prefix_version_hint(&prefix)
                    } else {
                        None
                    };
                    metrics.record_frame_rejected_version(version_hint);
                    exit_result = Err(RuntimeError::Io(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "compact frame ended before declared length",
                    )));
                }
                eof = true;
            }
            Ok(n) => {
                batch_metrics.bytes_read += n as u64;
                read_end += n;
            }
            Err(error) => {
                exit_result = Err(RuntimeError::Io(error));
                break 'conn;
            }
        }
    }

    batch_metrics.flush(&metrics);

    for id in batch_fast_ids.drain(..) {
        active_ids.remove(id);
    }
    flush_write_buf_v2(&mut stream, &mut write_buf, &mut writer_open, &metrics).await;
    while fast_async_inflight > 0 {
        let Some(done) = fast_async_rx.recv().await else {
            break;
        };
        fast_async_inflight -= 1;
        apply_fast_set_completion(
            done,
            &mut active_ids,
            &mut write_buf,
            writer_open,
            codec_limits,
            &metrics,
        );
        while fast_async_inflight > 0 {
            match fast_async_rx.try_recv() {
                Ok(done) => {
                    fast_async_inflight -= 1;
                    apply_fast_set_completion(
                        done,
                        &mut active_ids,
                        &mut write_buf,
                        writer_open,
                        codec_limits,
                        &metrics,
                    );
                }
                Err(_) => break,
            }
        }
        flush_write_buf_v2(&mut stream, &mut write_buf, &mut writer_open, &metrics).await;
    }
    while let Some(joined) = async_inflight.join_next().await {
        if let Ok(done) = joined {
            apply_async_v2_completion(done, &mut active_ids, &mut write_buf, writer_open, &metrics);
            flush_write_buf_v2(&mut stream, &mut write_buf, &mut writer_open, &metrics).await;
        }
    }
    if writer_open {
        let _ = stream.shutdown().await;
    }
    exit_result
}

fn prefix_version_hint(prefix: &[u8; FRAME_PREFIX_LEN]) -> Option<u8> {
    if u16::from_be_bytes([prefix[0], prefix[1]]) == MAGIC {
        Some(prefix[2])
    } else {
        None
    }
}

async fn read_request_frame_v2<R: AsyncRead + Unpin>(
    reader: &mut R,
    limits: CodecLimitsV2,
    metrics: &DataPlaneV2Metrics,
) -> Result<Option<(u8, Vec<u8>)>, RuntimeError> {
    let mut prefix = [0u8; FRAME_PREFIX_LEN];
    let first = reader.read(&mut prefix[..1]).await?;
    if first == 0 {
        return Ok(None);
    }
    metrics
        .bytes_read
        .fetch_add(first as u64, Ordering::Relaxed);
    if let Err(error) = read_exact_counted_v2(reader, &mut prefix[1..], metrics).await {
        metrics.record_frame_rejected_version(None);
        return Err(RuntimeError::Io(error));
    }
    let decoded = match decode_prefix_versioned(&prefix, limits.base) {
        Ok(decoded) => decoded,
        Err(error) => {
            metrics.record_frame_rejected_version(prefix_version_hint(&prefix));
            metrics.record_codec_error(&error);
            return Err(RuntimeError::Codec(error));
        }
    };
    if decoded.kind != FrameKind::Request {
        metrics.record_frame_rejected_version(Some(decoded.version));
        metrics.malformed_errors.fetch_add(1, Ordering::Relaxed);
        return Err(RuntimeError::UnexpectedFrameKind(decoded.kind));
    }

    let payload_len = decoded.payload_len as usize;
    let total = FRAME_PREFIX_LEN.checked_add(payload_len).ok_or_else(|| {
        metrics.record_frame_rejected_version(Some(decoded.version));
        metrics.malformed_errors.fetch_add(1, Ordering::Relaxed);
        RuntimeError::Codec(CodecError::LengthOverflow)
    })?;
    let mut frame = Vec::with_capacity(total);
    frame.extend_from_slice(&prefix);
    frame.resize(total, 0);
    if let Err(error) = read_exact_counted_v2(reader, &mut frame[FRAME_PREFIX_LEN..], metrics).await
    {
        metrics.record_frame_rejected_version(Some(decoded.version));
        return Err(RuntimeError::Io(error));
    }
    Ok(Some((decoded.version, frame)))
}

async fn read_exact_counted_v2<R: AsyncRead + Unpin>(
    reader: &mut R,
    mut buffer: &mut [u8],
    metrics: &DataPlaneV2Metrics,
) -> io::Result<()> {
    while !buffer.is_empty() {
        let read = reader.read(buffer).await?;
        if read == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "compact frame ended before declared length",
            ));
        }
        metrics.bytes_read.fetch_add(read as u64, Ordering::Relaxed);
        let (_, remaining) = buffer.split_at_mut(read);
        buffer = remaining;
    }
    Ok(())
}

async fn write_responses_v2<W: AsyncWrite + Unpin>(
    mut writer: W,
    mut responses: mpsc::Receiver<Vec<u8>>,
    metrics: Arc<DataPlaneV2Metrics>,
) -> io::Result<()> {
    while let Some(frame) = responses.recv().await {
        write_all_counted_v2(&mut writer, &frame, &metrics).await?;
    }
    writer.shutdown().await
}

async fn write_all_counted_v2<W: AsyncWrite + Unpin>(
    writer: &mut W,
    mut buffer: &[u8],
    metrics: &DataPlaneV2Metrics,
) -> io::Result<()> {
    while !buffer.is_empty() {
        let written = writer.write(buffer).await?;
        if written == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "failed to write compact response",
            ));
        }
        metrics
            .bytes_written
            .fetch_add(written as u64, Ordering::Relaxed);
        buffer = &buffer[written..];
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data_plane::{
        decode_response, encode_request, Request, RequestBody, Status, FRAME_PREFIX_LEN, VERSION,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{duplex, AsyncReadExt, AsyncWriteExt};
    use tokio::sync::{mpsc, Semaphore};
    use tokio::time::{timeout, Duration};

    fn test_codec_limits() -> CodecLimits {
        CodecLimits {
            max_frame: 4096,
            max_key: 128,
            max_value: 2048,
            max_batch_mutations: 16,
            max_batch_payload: 3072,
        }
    }

    fn runtime_limits() -> RuntimeLimits {
        RuntimeLimits {
            max_in_flight: 2,
            response_queue_capacity: 2,
        }
    }

    fn request(id: u64) -> Request {
        Request {
            request_id: id,
            shard_id: 0,
            body: RequestBody::Get {
                key: format!("key-{id}").into_bytes(),
            },
        }
    }

    async fn write_request<W: AsyncWrite + Unpin>(writer: &mut W, id: u64) {
        let frame = encode_request(&request(id), test_codec_limits()).unwrap();
        writer.write_all(&frame).await.unwrap();
    }

    async fn read_response<R: AsyncRead + Unpin>(reader: &mut R) -> Response {
        let mut prefix = [0u8; FRAME_PREFIX_LEN];
        reader.read_exact(&mut prefix).await.unwrap();
        let decoded = decode_prefix(&prefix, test_codec_limits()).unwrap();
        assert_eq!(decoded.kind, FrameKind::Response);
        let mut frame = prefix.to_vec();
        frame.resize(FRAME_PREFIX_LEN + decoded.payload_len as usize, 0);
        reader
            .read_exact(&mut frame[FRAME_PREFIX_LEN..])
            .await
            .unwrap();
        decode_response(&frame, test_codec_limits()).unwrap()
    }

    struct EchoHandler;

    #[async_trait]
    impl RequestHandler for EchoHandler {
        async fn handle(&self, request: Request) -> HandlerResponse {
            HandlerResponse::ok(request.request_id.to_be_bytes().to_vec())
        }
    }

    #[tokio::test]
    async fn rejects_invalid_runtime_limits() {
        let (server, _) = duplex(64);
        let error = serve_stream(
            server,
            Arc::new(EchoHandler),
            test_codec_limits(),
            RuntimeLimits {
                max_in_flight: 1,
                response_queue_capacity: 2,
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(error, RuntimeError::InvalidLimits { .. }));
    }

    #[tokio::test]
    async fn tcp_listener_accepts_compact_request_and_correlates_response() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(serve_listener(
            listener,
            Arc::new(EchoHandler),
            test_codec_limits(),
            runtime_limits(),
        ));

        let mut client = TcpStream::connect(address).await.unwrap();
        write_request(&mut client, 7).await;
        let response = read_response(&mut client).await;
        assert_eq!(response.request_id, 7);
        assert_eq!(response.status, Status::Ok);
        assert_eq!(response.body, 7u64.to_be_bytes());
        server.abort();
    }

    struct BlockingHandler {
        started: mpsc::Sender<u64>,
        release: Arc<Semaphore>,
    }

    #[async_trait]
    impl RequestHandler for BlockingHandler {
        async fn handle(&self, request: Request) -> HandlerResponse {
            self.started.send(request.request_id).await.unwrap();
            let permit = self.release.acquire().await.unwrap();
            permit.forget();
            HandlerResponse::ok(Vec::new())
        }
    }

    #[tokio::test]
    async fn saturation_stops_admission_at_configured_inflight_bound() {
        let (server, mut client) = duplex(16 * 1024);
        let (started_tx, mut started_rx) = mpsc::channel(8);
        let release = Arc::new(Semaphore::new(0));
        let handler = Arc::new(BlockingHandler {
            started: started_tx,
            release: release.clone(),
        });
        let server_task = tokio::spawn(serve_stream(
            server,
            handler,
            test_codec_limits(),
            runtime_limits(),
        ));

        write_request(&mut client, 1).await;
        write_request(&mut client, 2).await;
        write_request(&mut client, 3).await;

        assert_eq!(started_rx.recv().await, Some(1));
        assert_eq!(started_rx.recv().await, Some(2));
        assert!(timeout(Duration::from_millis(30), started_rx.recv())
            .await
            .is_err());

        release.add_permits(2);
        assert_eq!(started_rx.recv().await, Some(3));
        release.add_permits(1);
        drop(client);
        let _ = timeout(Duration::from_secs(1), server_task).await;
    }

    #[tokio::test]
    async fn duplicate_active_request_id_is_rejected_without_second_execution() {
        let (server, mut client) = duplex(16 * 1024);
        let (started_tx, mut started_rx) = mpsc::channel(8);
        let release = Arc::new(Semaphore::new(0));
        let handler = Arc::new(BlockingHandler {
            started: started_tx,
            release: release.clone(),
        });
        let server_task = tokio::spawn(serve_stream(
            server,
            handler,
            test_codec_limits(),
            runtime_limits(),
        ));

        write_request(&mut client, 11).await;
        assert_eq!(started_rx.recv().await, Some(11));
        write_request(&mut client, 11).await;

        let duplicate = read_response(&mut client).await;
        assert_eq!(duplicate.request_id, 11);
        assert_eq!(duplicate.status, Status::DuplicateInflightRequestId);
        assert!(timeout(Duration::from_millis(30), started_rx.recv())
            .await
            .is_err());

        release.add_permits(1);
        let completed = read_response(&mut client).await;
        assert_eq!(completed.request_id, 11);
        assert_eq!(completed.status, Status::Ok);
        drop(client);
        let _ = timeout(Duration::from_secs(1), server_task).await;
    }

    struct SideEffectHandler {
        started: mpsc::Sender<u64>,
        release: Arc<Semaphore>,
        completed: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl RequestHandler for SideEffectHandler {
        async fn handle(&self, request: Request) -> HandlerResponse {
            self.started.send(request.request_id).await.unwrap();
            let permit = self.release.acquire().await.unwrap();
            permit.forget();
            self.completed.fetch_add(1, Ordering::SeqCst);
            HandlerResponse::ok(Vec::new())
        }
    }

    #[tokio::test]
    async fn admitted_work_continues_after_disconnect() {
        let (server, mut client) = duplex(16 * 1024);
        let (started_tx, mut started_rx) = mpsc::channel(4);
        let release = Arc::new(Semaphore::new(0));
        let completed = Arc::new(AtomicUsize::new(0));
        let handler = Arc::new(SideEffectHandler {
            started: started_tx,
            release: release.clone(),
            completed: completed.clone(),
        });
        let _server_task = tokio::spawn(serve_stream(
            server,
            handler,
            test_codec_limits(),
            RuntimeLimits {
                max_in_flight: 1,
                response_queue_capacity: 1,
            },
        ));

        write_request(&mut client, 21).await;
        assert_eq!(started_rx.recv().await, Some(21));
        drop(client);
        release.add_permits(1);

        timeout(Duration::from_secs(1), async {
            while completed.load(Ordering::SeqCst) != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(completed.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn disconnect_before_admission_does_not_execute_partial_next_frame() {
        let (server, mut client) = duplex(16 * 1024);
        let (started_tx, mut started_rx) = mpsc::channel(4);
        let release = Arc::new(Semaphore::new(0));
        let handler = Arc::new(BlockingHandler {
            started: started_tx,
            release: release.clone(),
        });
        let server_task = tokio::spawn(serve_stream(
            server,
            handler,
            test_codec_limits(),
            RuntimeLimits {
                max_in_flight: 1,
                response_queue_capacity: 1,
            },
        ));

        write_request(&mut client, 31).await;
        assert_eq!(started_rx.recv().await, Some(31));
        let second = encode_request(&request(32), test_codec_limits()).unwrap();
        client.write_all(&second[..5]).await.unwrap();
        drop(client);
        release.add_permits(1);

        let result = timeout(Duration::from_secs(1), server_task)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(result, Err(RuntimeError::Io(_))));
        assert!(started_rx.try_recv().is_err());
    }

    struct LargeResponseHandler {
        started: mpsc::Sender<u64>,
    }

    #[async_trait]
    impl RequestHandler for LargeResponseHandler {
        async fn handle(&self, request: Request) -> HandlerResponse {
            self.started.send(request.request_id).await.unwrap();
            HandlerResponse::ok(vec![0x5a; 512])
        }
    }

    #[tokio::test]
    async fn slow_client_applies_bounded_response_backpressure() {
        let (server, mut client) = duplex(64);
        let (started_tx, mut started_rx) = mpsc::channel(16);
        let server_task = tokio::spawn(serve_stream(
            server,
            Arc::new(LargeResponseHandler {
                started: started_tx,
            }),
            test_codec_limits(),
            RuntimeLimits {
                max_in_flight: 2,
                response_queue_capacity: 1,
            },
        ));

        for id in 41..=45 {
            write_request(&mut client, id).await;
        }
        for expected in 41..=44 {
            assert_eq!(started_rx.recv().await, Some(expected));
        }
        assert!(timeout(Duration::from_millis(30), started_rx.recv())
            .await
            .is_err());

        for _ in 0..3 {
            let _ = read_response(&mut client).await;
        }
        assert_eq!(started_rx.recv().await, Some(45));
        drop(client);
        let _ = timeout(Duration::from_secs(1), server_task).await;
    }

    struct StatusHandler;

    #[async_trait]
    impl RequestHandler for StatusHandler {
        async fn handle(&self, request: Request) -> HandlerResponse {
            match request.request_id {
                71 => HandlerResponse::new(Status::Overloaded, Vec::new()),
                72 => HandlerResponse::new(Status::ClosedOrUnavailable, Vec::new()),
                _ => HandlerResponse::ok(Vec::new()),
            }
        }
    }

    #[tokio::test]
    async fn metrics_cover_success_status_bytes_and_connection_lifecycle() {
        let metrics = Arc::new(RuntimeMetrics::default());
        let (server, mut client) = duplex(16 * 1024);
        let server_task = tokio::spawn(serve_stream_with_metrics(
            server,
            Arc::new(StatusHandler),
            test_codec_limits(),
            runtime_limits(),
            metrics.clone(),
        ));

        for id in [70, 71, 72] {
            write_request(&mut client, id).await;
            let response = read_response(&mut client).await;
            assert_eq!(response.request_id, id);
        }
        drop(client);
        timeout(Duration::from_secs(1), server_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();

        let snapshot = metrics.snapshot();
        assert_eq!(snapshot.frames_accepted, 3);
        assert_eq!(snapshot.frames_rejected, 0);
        assert_eq!(snapshot.requests_accepted, 3);
        assert_eq!(snapshot.requests_rejected, 0);
        assert_eq!(snapshot.overload_responses, 1);
        assert_eq!(snapshot.closed_responses, 1);
        assert_eq!(snapshot.active_connections, 0);
        assert_eq!(snapshot.peak_connections, 1);
        assert_eq!(snapshot.in_flight_requests, 0);
        assert!(snapshot.peak_in_flight_requests >= 1);
        assert_eq!(snapshot.completed_requests, 3);
        assert!(snapshot.bytes_read > 0);
        assert!(snapshot.bytes_written > 0);
    }

    #[tokio::test]
    async fn metrics_track_duplicate_request_rejection_and_peak_inflight() {
        let metrics = Arc::new(RuntimeMetrics::default());
        let (server, mut client) = duplex(16 * 1024);
        let (started_tx, mut started_rx) = mpsc::channel(8);
        let release = Arc::new(Semaphore::new(0));
        let handler = Arc::new(BlockingHandler {
            started: started_tx,
            release: release.clone(),
        });
        let server_task = tokio::spawn(serve_stream_with_metrics(
            server,
            handler,
            test_codec_limits(),
            RuntimeLimits {
                max_in_flight: 3,
                response_queue_capacity: 3,
            },
            metrics.clone(),
        ));

        write_request(&mut client, 80).await;
        write_request(&mut client, 81).await;
        assert_eq!(started_rx.recv().await, Some(80));
        assert_eq!(started_rx.recv().await, Some(81));
        write_request(&mut client, 80).await;
        let duplicate = read_response(&mut client).await;
        assert_eq!(duplicate.request_id, 80);
        assert_eq!(duplicate.status, Status::DuplicateInflightRequestId);

        release.add_permits(2);
        for _ in 0..2 {
            let _ = read_response(&mut client).await;
        }
        drop(client);
        let _ = timeout(Duration::from_secs(1), server_task).await;

        let snapshot = metrics.snapshot();
        assert_eq!(snapshot.frames_accepted, 3);
        assert_eq!(snapshot.requests_accepted, 2);
        assert_eq!(snapshot.requests_rejected, 1);
        assert_eq!(snapshot.peak_in_flight_requests, 2);
        assert_eq!(snapshot.in_flight_requests, 0);
    }

    #[tokio::test]
    async fn metrics_track_correlated_malformed_request() {
        let metrics = Arc::new(RuntimeMetrics::default());
        let (server, mut client) = duplex(4096);
        let server_task = tokio::spawn(serve_stream_with_metrics(
            server,
            Arc::new(EchoHandler),
            test_codec_limits(),
            runtime_limits(),
            metrics.clone(),
        ));

        let mut frame = encode_request(&request(90), test_codec_limits()).unwrap();
        frame[FRAME_PREFIX_LEN + 10] = 0xff;
        client.write_all(&frame).await.unwrap();
        let response = read_response(&mut client).await;
        assert_eq!(response.request_id, 90);
        assert_eq!(response.status, Status::MalformedRequest);
        drop(client);
        let _ = timeout(Duration::from_secs(1), server_task).await;

        let snapshot = metrics.snapshot();
        assert_eq!(snapshot.frames_accepted, 0);
        assert_eq!(snapshot.frames_rejected, 1);
        assert_eq!(snapshot.requests_rejected, 1);
        assert_eq!(snapshot.protocol_errors, 1);
        assert_eq!(snapshot.malformed_errors, 1);
        assert_eq!(snapshot.unsupported_version_errors, 0);
    }

    #[tokio::test]
    async fn metrics_track_unsupported_version_and_partial_disconnect_bytes() {
        let metrics = Arc::new(RuntimeMetrics::default());
        let (server, mut client) = duplex(4096);
        let server_task = tokio::spawn(serve_stream_with_metrics(
            server,
            Arc::new(EchoHandler),
            test_codec_limits(),
            runtime_limits(),
            metrics.clone(),
        ));

        let mut frame = encode_request(&request(91), test_codec_limits()).unwrap();
        frame[2] = VERSION.wrapping_add(1);
        client.write_all(&frame[..FRAME_PREFIX_LEN]).await.unwrap();
        drop(client);
        let result = timeout(Duration::from_secs(1), server_task)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            result,
            Err(RuntimeError::Codec(CodecError::UnsupportedVersion(_)))
        ));

        let snapshot = metrics.snapshot();
        assert_eq!(snapshot.frames_rejected, 1);
        assert_eq!(snapshot.protocol_errors, 1);
        assert_eq!(snapshot.unsupported_version_errors, 1);
        assert_eq!(snapshot.malformed_errors, 0);
        assert_eq!(snapshot.active_connections, 0);
        assert_eq!(snapshot.bytes_read, FRAME_PREFIX_LEN as u64);
    }

    struct DualEchoHandler;

    #[async_trait]
    impl RequestHandlerV2 for DualEchoHandler {
        async fn handle_v2(&self, request: RequestV2) -> HandlerResponseV2 {
            match request.payload {
                RequestPayloadV2::Data(cmd) => {
                    HandlerResponseV2::ok_data(DataResponse::OptBytes(Some(cmd.key().to_vec())))
                }
                RequestPayloadV2::TopologyQuery { .. } => {
                    HandlerResponseV2::ok_topology(TopologySnapshot {
                        cluster_id: [0x11; 16],
                        placement_epoch: 7,
                        nodes: Vec::new(),
                        shards: Vec::new(),
                    })
                }
                RequestPayloadV2::ShardScan(_) => {
                    HandlerResponseV2::ok_shard_scan(crate::data_plane::ShardScanPage {
                        entries: Vec::new(),
                        next_start_key: None,
                    })
                }
            }
        }

        async fn handle_v1(&self, request: Request) -> HandlerResponse {
            HandlerResponse::ok(request.request_id.to_be_bytes().to_vec())
        }
    }

    #[tokio::test]
    async fn v2_runtime_multiplexes_v1_and_v2_and_tracks_fixed_cardinality_metrics() {
        use crate::data_model::{DataCommand, DataResponse};
        use crate::data_plane::{decode_response_v2, encode_request_v2};
        use std::collections::BTreeSet;

        let metrics = Arc::new(DataPlaneV2Metrics::default());
        let (server, mut client) = duplex(16 * 1024);
        let limits = CodecLimitsV2::from(test_codec_limits());
        let server_task = tokio::spawn(serve_stream_v2_with_metrics(
            server,
            Arc::new(DualEchoHandler),
            limits,
            RuntimeLimits {
                max_in_flight: 4,
                response_queue_capacity: 4,
            },
            metrics.clone(),
        ));

        let v1_frame = encode_request(&request(101), limits.base).unwrap();
        let v2_data_frame = encode_request_v2(
            &RequestV2 {
                request_id: 102,
                shard_id: 1,
                token: None,
                payload: RequestPayloadV2::Data(DataCommand::Get {
                    key: b"k-v2".to_vec(),
                }),
            },
            limits,
        )
        .unwrap();
        let v2_topo_frame = encode_request_v2(
            &RequestV2 {
                request_id: 103,
                shard_id: 0,
                token: None,
                payload: RequestPayloadV2::TopologyQuery { min_epoch: None },
            },
            limits,
        )
        .unwrap();

        client.write_all(&v1_frame).await.unwrap();
        client.write_all(&v2_data_frame).await.unwrap();
        client.write_all(&v2_topo_frame).await.unwrap();

        let mut saw_v1 = false;
        let mut saw_v2_data = false;
        let mut saw_v2_topo = false;
        for _ in 0..3 {
            let mut prefix = [0u8; FRAME_PREFIX_LEN];
            client.read_exact(&mut prefix).await.unwrap();
            let decoded = decode_prefix_versioned(&prefix, limits.base).unwrap();
            let mut frame = prefix.to_vec();
            frame.resize(FRAME_PREFIX_LEN + decoded.payload_len as usize, 0);
            client
                .read_exact(&mut frame[FRAME_PREFIX_LEN..])
                .await
                .unwrap();
            match decoded.version {
                VERSION_V1 => {
                    let resp = decode_response(&frame, limits.base).unwrap();
                    assert_eq!(resp.request_id, 101);
                    assert_eq!(resp.status, Status::Ok);
                    assert_eq!(resp.body, 101u64.to_be_bytes());
                    saw_v1 = true;
                }
                VERSION_V2 => {
                    let resp = decode_response_v2(&frame, limits).unwrap();
                    match resp.request_id {
                        102 => {
                            assert_eq!(
                                resp.payload,
                                ResponsePayloadV2::Data(DataResponse::OptBytes(Some(
                                    b"k-v2".to_vec()
                                )))
                            );
                            saw_v2_data = true;
                        }
                        103 => {
                            assert!(matches!(resp.payload, ResponsePayloadV2::Topology(_)));
                            saw_v2_topo = true;
                        }
                        other => panic!("unexpected v2 response id {other}"),
                    }
                }
                other => panic!("unexpected version {other}"),
            }
        }
        assert!(saw_v1 && saw_v2_data && saw_v2_topo);

        let mut malformed_v2 = v2_data_frame.clone();
        let req_id_offset = FRAME_PREFIX_LEN;
        malformed_v2[req_id_offset..req_id_offset + 8].copy_from_slice(&104u64.to_be_bytes());
        malformed_v2[FRAME_PREFIX_LEN + 12] = 0xff;
        client.write_all(&malformed_v2).await.unwrap();

        let mut prefix = [0u8; FRAME_PREFIX_LEN];
        client.read_exact(&mut prefix).await.unwrap();
        let decoded = decode_prefix_versioned(&prefix, limits.base).unwrap();
        assert_eq!(decoded.version, VERSION_V2);
        let mut frame = prefix.to_vec();
        frame.resize(FRAME_PREFIX_LEN + decoded.payload_len as usize, 0);
        client
            .read_exact(&mut frame[FRAME_PREFIX_LEN..])
            .await
            .unwrap();
        let bad_resp = decode_response_v2(&frame, limits).unwrap();
        assert_eq!(bad_resp.request_id, 104);
        assert_eq!(bad_resp.status, Status::MalformedRequest);

        drop(client);
        timeout(Duration::from_secs(1), server_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();

        let snap = metrics.snapshot();
        assert_eq!(snap.v1_frames_accepted, 1);
        assert_eq!(snap.v2_frames_accepted, 2);
        assert_eq!(snap.v2_frames_rejected, 1);
        assert_eq!(snap.v1_completed, 1);
        assert_eq!(snap.v2_data_completed, 1);
        assert_eq!(snap.v2_topology_completed, 1);
        assert_eq!(snap.malformed_errors, 1);
        assert_eq!(snap.requests_accepted, 3);
        assert_eq!(snap.requests_rejected, 1);
        assert_eq!(snap.active_connections, 0);
        assert_eq!(snap.peak_connections, 1);
        assert_eq!(snap.in_flight_requests, 0);
        assert!(snap.bytes_read > 0);
        assert!(snap.bytes_written > 0);

        let series = snap.series();
        assert_eq!(series.len(), DataPlaneV2MetricsSnapshot::SERIES_COUNT);
        let names: BTreeSet<&str> = series.iter().map(|(k, _)| *k).collect();
        assert_eq!(names.len(), DataPlaneV2MetricsSnapshot::SERIES_COUNT);
    }

    #[tokio::test]
    async fn v1_strict_stream_continues_rejecting_v2_frames() {
        use crate::data_model::DataCommand;
        use crate::data_plane::encode_request_v2;

        let (server, mut client) = duplex(4096);
        let server_task = tokio::spawn(serve_stream(
            server,
            Arc::new(EchoHandler),
            test_codec_limits(),
            runtime_limits(),
        ));
        let v2_frame = encode_request_v2(
            &RequestV2 {
                request_id: 201,
                shard_id: 0,
                token: None,
                payload: RequestPayloadV2::Data(DataCommand::Get { key: b"k".to_vec() }),
            },
            CodecLimitsV2::from(test_codec_limits()),
        )
        .unwrap();
        client.write_all(&v2_frame).await.unwrap();
        drop(client);
        let result = timeout(Duration::from_secs(1), server_task)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            result,
            Err(RuntimeError::Codec(CodecError::UnsupportedVersion(
                VERSION_V2
            )))
        ));
    }

    struct HybridV2Handler {
        fast_hits: AtomicUsize,
        async_hits: AtomicUsize,
        slow_id: u64,
        started: Option<mpsc::Sender<u64>>,
        release: Option<Arc<Semaphore>>,
    }

    #[async_trait]
    impl RequestHandlerV2 for HybridV2Handler {
        async fn handle_v2(&self, request: RequestV2) -> HandlerResponseV2 {
            self.async_hits.fetch_add(1, Ordering::Relaxed);
            if request.request_id == self.slow_id {
                if let Some(tx) = &self.started {
                    let _ = tx.send(request.request_id).await;
                }
                if let Some(sem) = &self.release {
                    let permit = sem.acquire().await.unwrap();
                    permit.forget();
                }
            }
            match request.payload {
                RequestPayloadV2::Data(cmd) => {
                    HandlerResponseV2::ok_data(DataResponse::OptBytes(Some(cmd.key().to_vec())))
                }
                RequestPayloadV2::TopologyQuery { .. } => {
                    HandlerResponseV2::ok_topology(TopologySnapshot {
                        cluster_id: [0x22; 16],
                        placement_epoch: 1,
                        nodes: Vec::new(),
                        shards: Vec::new(),
                    })
                }
                RequestPayloadV2::ShardScan(_) => {
                    HandlerResponseV2::ok_shard_scan(crate::data_plane::ShardScanPage {
                        entries: Vec::new(),
                        next_start_key: None,
                    })
                }
            }
        }

        async fn handle_v1(&self, _request: Request) -> HandlerResponse {
            panic!("v1 must never be invoked on v2-only stream");
        }

        fn try_handle_v2_fast(&self, request: RequestV2) -> Result<HandlerResponseV2, RequestV2> {
            if request.request_id == self.slow_id {
                return Err(request);
            }
            match request.payload {
                RequestPayloadV2::Data(cmd) => {
                    self.fast_hits.fetch_add(1, Ordering::Relaxed);
                    Ok(HandlerResponseV2::ok_data(DataResponse::OptBytes(Some(
                        cmd.key().to_vec(),
                    ))))
                }
                RequestPayloadV2::TopologyQuery { .. } | RequestPayloadV2::ShardScan(_) => {
                    Err(request)
                }
            }
        }
    }

    async fn read_v2_response<R: AsyncRead + Unpin>(
        reader: &mut R,
        limits: CodecLimitsV2,
    ) -> ResponseV2 {
        use crate::data_plane::decode_response_v2;
        let mut prefix = [0u8; FRAME_PREFIX_LEN];
        reader.read_exact(&mut prefix).await.unwrap();
        let decoded = decode_prefix_versioned(&prefix, limits.base).unwrap();
        assert_eq!(decoded.version, VERSION_V2);
        let mut frame = prefix.to_vec();
        frame.resize(FRAME_PREFIX_LEN + decoded.payload_len as usize, 0);
        reader
            .read_exact(&mut frame[FRAME_PREFIX_LEN..])
            .await
            .unwrap();
        decode_response_v2(&frame, limits).unwrap()
    }

    #[tokio::test]
    async fn v2_only_rejects_v1_frames_fail_closed_and_tracks_metrics() {
        use crate::data_model::DataCommand;
        use crate::data_plane::encode_request_v2;
        use std::collections::BTreeSet;

        let metrics = Arc::new(DataPlaneV2Metrics::default());
        let handler = Arc::new(HybridV2Handler {
            fast_hits: AtomicUsize::new(0),
            async_hits: AtomicUsize::new(0),
            slow_id: u64::MAX,
            started: None,
            release: None,
        });
        let (server, mut client) = duplex(16 * 1024);
        let limits = CodecLimitsV2::from(test_codec_limits());
        let server_task = tokio::spawn(serve_stream_v2_only_with_metrics(
            server,
            handler.clone(),
            limits,
            RuntimeLimits {
                max_in_flight: 8,
                response_queue_capacity: 8,
            },
            metrics.clone(),
        ));

        let v2_frame = encode_request_v2(
            &RequestV2 {
                request_id: 300,
                shard_id: 0,
                token: None,
                payload: RequestPayloadV2::Data(DataCommand::Get { key: b"ok".to_vec() }),
            },
            limits,
        )
        .unwrap();
        let v1_frame = encode_request(&request(301), limits.base).unwrap();
        let mut combined = Vec::with_capacity(v2_frame.len() + v1_frame.len());
        combined.extend_from_slice(&v2_frame);
        combined.extend_from_slice(&v1_frame);
        client.write_all(&combined).await.unwrap();

        let resp = read_v2_response(&mut client, limits).await;
        assert_eq!(resp.request_id, 300);
        assert_eq!(resp.status, Status::Ok);

        let result = timeout(Duration::from_secs(1), server_task)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            result,
            Err(RuntimeError::Codec(CodecError::UnsupportedVersion(
                VERSION_V1
            )))
        ));

        let snap = metrics.snapshot();
        assert_eq!(snap.v1_frames_accepted, 0);
        assert_eq!(snap.v1_frames_rejected, 1);
        assert_eq!(snap.unsupported_version_errors, 1);
        assert_eq!(snap.v1_completed, 0);
        assert_eq!(snap.v2_frames_accepted, 1);
        assert_eq!(snap.v2_data_completed, 1);
        assert_eq!(snap.active_connections, 0);
        assert_eq!(snap.in_flight_requests, 0);
        assert_eq!(handler.fast_hits.load(Ordering::Relaxed), 1);
        assert_eq!(handler.async_hits.load(Ordering::Relaxed), 0);

        let series = snap.series();
        assert_eq!(series.len(), DataPlaneV2MetricsSnapshot::SERIES_COUNT);
        let names: BTreeSet<&str> = series.iter().map(|(k, _)| *k).collect();
        assert_eq!(names.len(), DataPlaneV2MetricsSnapshot::SERIES_COUNT);
    }

    #[tokio::test]
    async fn v2_only_pipelined_batch_and_duplicate_inflight_rejection() {
        use crate::data_model::DataCommand;
        use crate::data_plane::encode_request_v2;

        let metrics = Arc::new(DataPlaneV2Metrics::default());
        let (started_tx, mut started_rx) = mpsc::channel(4);
        let release = Arc::new(Semaphore::new(0));
        let handler = Arc::new(HybridV2Handler {
            fast_hits: AtomicUsize::new(0),
            async_hits: AtomicUsize::new(0),
            slow_id: 900,
            started: Some(started_tx),
            release: Some(release.clone()),
        });
        let (server, mut client) = duplex(64 * 1024);
        let limits = CodecLimitsV2::from(test_codec_limits());
        let server_task = tokio::spawn(serve_stream_v2_only_with_metrics(
            server,
            handler.clone(),
            limits,
            RuntimeLimits {
                max_in_flight: 64,
                response_queue_capacity: 64,
            },
            metrics.clone(),
        ));

        // Burst 40 pipelined fast-path frames (exceeds inline cap 32) plus one
        // duplicate request_id in the same read batch.
        let mut burst = Vec::new();
        for id in 1..=40u64 {
            let frame = encode_request_v2(
                &RequestV2 {
                    request_id: id,
                    shard_id: 0,
                    token: None,
                    payload: RequestPayloadV2::Data(DataCommand::Get {
                        key: format!("k-{id}").into_bytes(),
                    }),
                },
                limits,
            )
            .unwrap();
            burst.extend_from_slice(&frame);
        }
        let dup_batch = encode_request_v2(
            &RequestV2 {
                request_id: 17,
                shard_id: 0,
                token: None,
                payload: RequestPayloadV2::Data(DataCommand::Get {
                    key: b"dup".to_vec(),
                }),
            },
            limits,
        )
        .unwrap();
        burst.extend_from_slice(&dup_batch);
        client.write_all(&burst).await.unwrap();

        let mut ok_count = 0usize;
        let mut dup_count = 0usize;
        for _ in 0..41 {
            let resp = read_v2_response(&mut client, limits).await;
            match resp.status {
                Status::Ok => ok_count += 1,
                Status::DuplicateInflightRequestId => {
                    assert_eq!(resp.request_id, 17);
                    dup_count += 1;
                }
                other => panic!("unexpected status {other:?}"),
            }
        }
        assert_eq!(ok_count, 40);
        assert_eq!(dup_count, 1);
        assert_eq!(handler.fast_hits.load(Ordering::Relaxed), 40);
        assert_eq!(handler.async_hits.load(Ordering::Relaxed), 0);

        // Slow-path fallback + concurrent duplicate rejection must not deadlock.
        let slow_frame = encode_request_v2(
            &RequestV2 {
                request_id: 900,
                shard_id: 0,
                token: None,
                payload: RequestPayloadV2::Data(DataCommand::Get {
                    key: b"slow".to_vec(),
                }),
            },
            limits,
        )
        .unwrap();
        client.write_all(&slow_frame).await.unwrap();
        assert_eq!(started_rx.recv().await, Some(900));
        client.write_all(&slow_frame).await.unwrap();

        let dup_slow = read_v2_response(&mut client, limits).await;
        assert_eq!(dup_slow.request_id, 900);
        assert_eq!(dup_slow.status, Status::DuplicateInflightRequestId);

        release.add_permits(1);
        let slow_ok = read_v2_response(&mut client, limits).await;
        assert_eq!(slow_ok.request_id, 900);
        assert_eq!(slow_ok.status, Status::Ok);

        drop(client);
        timeout(Duration::from_secs(1), server_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();

        let snap = metrics.snapshot();
        assert_eq!(snap.v2_data_completed, 41);
        assert_eq!(snap.duplicate_inflight_rejections, 2);
        assert_eq!(snap.requests_rejected, 2);
        assert_eq!(snap.active_connections, 0);
        assert_eq!(snap.in_flight_requests, 0);
        assert_eq!(snap.series().len(), DataPlaneV2MetricsSnapshot::SERIES_COUNT);
    }

    #[tokio::test]
    async fn v2_only_tcp_listener_serves_pipelined_shard_store_requests() {
        use crate::data_model::{DataCommand, DataResponse, SetCondition, TtlSpec};
        use crate::data_plane::encode_request_v2;
        use crate::data_plane_adapter::ShardRequestHandler;
        use crate::storage::{shard_for_key, ShardStore};

        let store = ShardStore::spawn(8);
        let handler = Arc::new(ShardRequestHandler::local(store.clone()));
        let metrics = Arc::new(DataPlaneV2Metrics::default());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let limits = CodecLimitsV2::from(test_codec_limits());

        let server = tokio::spawn(serve_listener_v2_only_with_metrics(
            listener,
            handler,
            limits,
            RuntimeLimits {
                max_in_flight: 16,
                response_queue_capacity: 16,
            },
            metrics.clone(),
        ));

        let mut client = TcpStream::connect(addr).await.unwrap();
        let key = b"pipe-tcp-key".to_vec();
        let shard = shard_for_key(&key).as_u16();
        let set_frame = encode_request_v2(
            &RequestV2 {
                request_id: 1,
                shard_id: shard,
                token: None,
                payload: RequestPayloadV2::Data(DataCommand::Set {
                    key: key.clone(),
                    value: b"fast-val".to_vec(),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                }),
            },
            limits,
        )
        .unwrap();
        let get_frame = encode_request_v2(
            &RequestV2 {
                request_id: 2,
                shard_id: shard,
                token: None,
                payload: RequestPayloadV2::Data(DataCommand::Get { key }),
            },
            limits,
        )
        .unwrap();
        let mut payload = Vec::with_capacity(set_frame.len() + get_frame.len());
        payload.extend_from_slice(&set_frame);
        payload.extend_from_slice(&get_frame);
        client.write_all(&payload).await.unwrap();

        let r1 = read_v2_response(&mut client, limits).await;
        let r2 = read_v2_response(&mut client, limits).await;
        assert_eq!(r1.request_id, 1);
        assert_eq!(r1.status, Status::Ok);
        assert_eq!(r2.request_id, 2);
        assert_eq!(
            r2.payload,
            ResponsePayloadV2::Data(DataResponse::OptBytes(Some(b"fast-val".to_vec())))
        );

        drop(client);
        server.abort();
        let _ = server.await;
        store.shutdown().await.unwrap();

        let snap = metrics.snapshot();
        assert_eq!(snap.v2_data_completed, 2);
        assert!(snap.bytes_read > 0);
        assert!(snap.bytes_written > 0);
    }
}
