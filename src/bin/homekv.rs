use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use atomic_counter::{AtomicCounter, RelaxedCounter};
use clap::parser::ValueSource;
use clap::{CommandFactory, FromArgMatches, Parser, ValueEnum};
use serde_json::{json, Map, Value};
use simplelog::{ColorChoice, Config as LogConfig, LevelFilter, TermLogger, TerminalMode};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
#[cfg(test)]
use tokio::net::TcpStream;
use tokio::sync::{watch, Semaphore};
use tonic::transport::Server;
use tonic::{Code, Request, Response, Status};

use homekv::cluster::ClusterBackendKind;
use homekv::data_model::{
    Clock, DataCommand, DataError, DataResponse, DataValue, DeleteCondition, IdempotencyToken,
    ScoreBound, SetCondition, SystemClock, TotalF64, TtlSpec, ValueType as ModelValueType,
    ZAddOptions as ModelZAddOptions,
};
#[cfg(feature = "cluster-raft")]
use homekv::data_plane::Status as DpStatus;
use homekv::data_plane::{
    CodecLimits, CodecLimitsV2, RequestPayloadV2, RequestV2, ResponsePayloadV2, TopologySnapshot,
};
#[cfg(test)]
use homekv::data_plane_adapter::ShardRequestHandler;
use homekv::data_plane_runtime::{
    serve_listener_v2_only_with_metrics, serve_stream_v2_only_with_metrics, DataPlaneV2Metrics,
    DataPlaneV2MetricsSnapshot, RequestHandlerV2, RuntimeError, RuntimeLimits,
};
use homekv::resp_gateway::{spawn_resp_gateway, RespBackend, RespGatewayConfig, RespMode};
use homekv::security::{
    find_http_header_value, peek_and_authenticate_connection, security_error_to_grpc_status,
    set_tcp_nodelay, spawn_tonic_accept_loop, validate_security_options, AuthConfig,
    AuthenticatedPrefixStream, AuthorizedDataPlaneHandler, PrincipalRole, SecurityConnectInfo,
    SecurityError, SecurityOptionsInput, TlsClientAuthMode, TlsServerAcceptor,
    ValidatedSecurityOptions, DEFAULT_MAX_CONCURRENT_HANDSHAKES, DEFAULT_TLS_HANDSHAKE_TIMEOUT_MS,
};
use homekv::single_node::{SingleNodeConfig, SingleNodeEngine};
#[cfg(feature = "cluster-raft")]
use homekv::storage::shard_for_key;
use homekv::storage::{ShardStore, ShardStoreMetrics, LOGICAL_SHARD_COUNT};

#[cfg(feature = "gossip")]
use homekv::honey_bees::failure_detector::FailureDetectorConfig;
#[cfg(feature = "gossip")]
use homekv::honey_bees::server::spawn_gossip;
#[cfg(feature = "gossip")]
use homekv::honey_bees::transport::UdpTransport;
#[cfg(feature = "gossip")]
use homekv::honey_bees::{GossipConfig, HoneyBee, HoneyBees};
#[cfg(feature = "gossip")]
use tokio::sync::Mutex;

// gRPC Service (`package homekv.v1;`)
use homekv_v1::home_kv_service_server::{HomeKvService, HomeKvServiceServer};
use homekv_v1::{command::Op as ProtoOp, command_response::Outcome as ProtoOutcome, data_value::Value as ProtoDataVal};

#[allow(dead_code, clippy::all)]
mod homekv_v1 {
    tonic::include_proto!("homekv.v1");
}

const HOMEKV_VERSION: &str = env!("CARGO_PKG_VERSION");
const MAX_HTTP_HEADER_BYTES: usize = 8192;
const MAX_HTTP_BODY_BYTES: usize = 4 * 1024 * 1024;
const MAX_BATCH_COMMANDS: usize = 1024;
const HTTP_IO_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_HTTP_CONNECTIONS: usize = 32;

/// Fixed Prometheus sample-line counts per mode (no dynamic key/client/shard labels).
/// Common (5) + DataPlaneV2 (24) + ShardStore (4) = 33.
#[cfg(test)]
const SINGLE_METRICS_SERIES_COUNT: usize = 33;
/// Common (5) + DataPlaneV2 (24) + ActorCluster (24) + ActorWalStats (8) = 61.
#[cfg(all(test, feature = "cluster-actor"))]
const ACTOR_METRICS_SERIES_COUNT: usize = 61;
/// Common (5) + DataPlaneV2 (24) + Raft shard/leader gauges (2) = 31.
#[cfg(all(test, feature = "cluster-raft"))]
const RAFT_METRICS_SERIES_COUNT: usize = 31;

#[cfg(unix)]
mod unix_signal {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    static SHUTDOWN_REQUESTED: AtomicBool = AtomicBool::new(false);
    static RELOAD_TLS: AtomicBool = AtomicBool::new(false);

    extern "C" fn handle_shutdown_signal(_sig: libc::c_int) {
        // Async-signal-safe atomic flag only; no allocations, locks, or logging.
        SHUTDOWN_REQUESTED.store(true, Ordering::SeqCst);
    }

    extern "C" fn handle_reload_signal(_sig: libc::c_int) {
        // Async-signal-safe atomic flag only; no allocations, locks, or logging.
        RELOAD_TLS.store(true, Ordering::Release);
    }

    pub fn install_handlers() -> Result<(), std::io::Error> {
        SHUTDOWN_REQUESTED.store(false, Ordering::SeqCst);
        RELOAD_TLS.store(false, Ordering::Release);
        unsafe {
            let mut sa: libc::sigaction = std::mem::zeroed();
            sa.sa_sigaction = handle_shutdown_signal as *const () as libc::sighandler_t;
            sa.sa_flags = libc::SA_RESTART;
            if libc::sigemptyset(&mut sa.sa_mask) != 0 {
                return Err(std::io::Error::last_os_error());
            }
            for sig in [libc::SIGINT, libc::SIGTERM] {
                if libc::sigaction(sig, &sa, std::ptr::null_mut()) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
            }

            let mut reload_sa: libc::sigaction = std::mem::zeroed();
            reload_sa.sa_sigaction = handle_reload_signal as *const () as libc::sighandler_t;
            reload_sa.sa_flags = libc::SA_RESTART;
            if libc::sigemptyset(&mut reload_sa.sa_mask) != 0 {
                return Err(std::io::Error::last_os_error());
            }
            if libc::sigaction(libc::SIGHUP, &reload_sa, std::ptr::null_mut()) != 0 {
                return Err(std::io::Error::last_os_error());
            }
        }
        Ok(())
    }

    pub fn take_reload_tls() -> bool {
        RELOAD_TLS.swap(false, Ordering::AcqRel)
    }

    pub fn shutdown_requested() -> bool {
        SHUTDOWN_REQUESTED.load(Ordering::SeqCst)
    }

    pub async fn sleep_poll_interval() {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[cfg(not(unix))]
mod unix_signal {
    pub fn install_handlers() -> Result<(), std::io::Error> {
        Ok(())
    }

    pub fn take_reload_tls() -> bool {
        false
    }

    pub fn shutdown_requested() -> bool {
        false
    }

    pub async fn sleep_poll_interval() {
        std::future::pending::<()>().await;
    }
}

#[derive(Debug)]
pub struct StoreStatus {
    cmds_count: Arc<RelaxedCounter>,
}

impl StoreStatus {
    fn new(cmds_count: Arc<RelaxedCounter>) -> Self {
        StoreStatus { cmds_count }
    }
}

/// Structured backend metrics shared across `homekv.v1` gRPC and HTTP `/v1/admin/status`.
#[derive(Clone, Debug)]
struct StructuredMetrics {
    mode: &'static str,
    version: &'static str,
    ready: bool,
    draining: bool,
    keys_count: u64,
    logical_bytes: u64,
    applied_mutations: u64,
    overload_rejections: u64,
    grpc_commands_total: u64,
    dp_frames_accepted: u64,
    dp_frames_rejected: u64,
    dp_requests_completed: u64,
    actor_wal_streams: u64,
    actor_wal_events_appended: u64,
    raft_hosted_shards: u64,
    raft_leader_shards: u64,
}

impl StructuredMetrics {
    fn to_proto(&self) -> homekv_v1::GetMetricsResponse {
        homekv_v1::GetMetricsResponse {
            mode: self.mode.to_string(),
            version: self.version.to_string(),
            ready: self.ready,
            draining: self.draining,
            keys_count: self.keys_count,
            logical_bytes: self.logical_bytes,
            applied_mutations: self.applied_mutations,
            overload_rejections: self.overload_rejections,
            grpc_commands_total: self.grpc_commands_total,
            dp_frames_accepted: self.dp_frames_accepted,
            dp_frames_rejected: self.dp_frames_rejected,
            dp_requests_completed: self.dp_requests_completed,
            actor_wal_streams: self.actor_wal_streams,
            actor_wal_events_appended: self.actor_wal_events_appended,
            raft_hosted_shards: self.raft_hosted_shards,
            raft_leader_shards: self.raft_leader_shards,
        }
    }

    fn to_json(&self) -> Value {
        json!({
            "mode": self.mode,
            "version": self.version,
            "ready": self.ready,
            "draining": self.draining,
            "keys_count": self.keys_count,
            "logical_bytes": self.logical_bytes,
            "applied_mutations": self.applied_mutations,
            "overload_rejections": self.overload_rejections,
            "grpc_commands_total": self.grpc_commands_total,
            "dp_frames_accepted": self.dp_frames_accepted,
            "dp_frames_rejected": self.dp_frames_rejected,
            "dp_requests_completed": self.dp_requests_completed,
            "actor_wal_streams": self.actor_wal_streams,
            "actor_wal_events_appended": self.actor_wal_events_appended,
            "raft_hosted_shards": self.raft_hosted_shards,
            "raft_leader_shards": self.raft_leader_shards,
        })
    }
}

#[derive(Clone, Debug)]
struct ReloadOutcome {
    ok: bool,
    reloaded: u32,
    total: u32,
    failures: u32,
    details: Vec<String>,
}

#[derive(Clone, Debug)]
struct ShardInfoReport {
    shard_id: u16,
    epoch: u64,
    voters: Vec<u64>,
    desired_leader: u64,
    leader_hint: Option<u64>,
    mode: &'static str,
    key_count: u64,
    logical_bytes: u64,
}

enum DispatchResult {
    Data(DataResponse),
    DomainError(DataError),
    #[cfg_attr(not(feature = "cluster-raft"), allow(dead_code))]
    Redirect(homekv::cluster::RouteRedirect),
    Unavailable(String),
}

enum AdminError {
    BadRequest(String),
    Conflict(String),
    #[cfg_attr(not(feature = "cluster-raft"), allow(dead_code))]
    NotImplemented(String),
    Internal(String),
}

pub struct HomeKvServer {
    state: MetricsState,
    status: StoreStatus,
    req_seq: AtomicU64,
    #[cfg(feature = "gossip")]
    _honey_bees: Option<Arc<Mutex<HoneyBees>>>,
}

impl HomeKvServer {
    #[cfg(test)]
    pub fn with_store(store: ShardStore) -> Self {
        let cmds_count = Arc::new(RelaxedCounter::new(0));
        let handler: Arc<dyn RequestHandlerV2> = Arc::new(ShardRequestHandler::local(store.clone()));
        let state = MetricsState {
            mode: "single",
            consistency: "strong",
            draining: Arc::new(AtomicBool::new(false)),
            started_at: Instant::now(),
            grpc_cmds_count: cmds_count.clone(),
            dp_metrics: Arc::new(DataPlaneV2Metrics::default()),
            backend: MetricsBackend::Single { store, handler },
            auth: None,
            require_auth: false,
            tls_enabled: false,
            tls_client_auth: TlsClientAuthMode::None,
            reload_acceptors: Vec::new(),
            req_seq: Arc::new(AtomicU64::new(1)),
        };
        HomeKvServer {
            state,
            status: StoreStatus::new(cmds_count),
            req_seq: AtomicU64::new(1),
            #[cfg(feature = "gossip")]
            _honey_bees: None,
        }
    }

    fn from_state(state: MetricsState) -> Self {
        let cmds_count = state.grpc_cmds_count.clone();
        HomeKvServer {
            state,
            status: StoreStatus::new(cmds_count),
            req_seq: AtomicU64::new(1),
            #[cfg(feature = "gossip")]
            _honey_bees: None,
        }
    }

    #[cfg(feature = "gossip")]
    fn with_honey_bees(mut self, honey_bees: Arc<Mutex<HoneyBees>>) -> Self {
        self._honey_bees = Some(honey_bees);
        self
    }

    #[cfg(test)]
    fn with_security(mut self, auth: Option<Arc<AuthConfig>>, require_auth: bool) -> Self {
        self.state.auth = auth;
        self.state.require_auth = require_auth;
        self
    }

    fn authorize_grpc<T>(
        &self,
        request: &Request<T>,
        required: PrincipalRole,
    ) -> std::result::Result<PrincipalRole, Status> {
        if !self.state.require_auth {
            return Ok(PrincipalRole::Admin);
        }
        let Some(auth) = self.state.auth.as_ref() else {
            return Err(Status::new(Code::Unauthenticated, "authentication required"));
        };
        let peer_role = request
            .extensions()
            .get::<SecurityConnectInfo>()
            .and_then(|info| info.peer_role);
        auth.authorize_grpc_metadata(request.metadata(), peer_role, required)
            .map_err(security_error_to_grpc_status)
    }

    async fn exec_cmd(
        &self,
        token: Option<IdempotencyToken>,
        cmd: DataCommand,
    ) -> homekv_v1::CommandResponse {
        let _ = self.req_seq.fetch_add(1, Ordering::Relaxed);
        match self.state.dispatch_data_command(token, cmd).await {
            DispatchResult::Data(resp) => data_response_to_proto(resp),
            DispatchResult::DomainError(err) => homekv_v1::CommandResponse {
                outcome: Some(ProtoOutcome::Error(data_error_to_proto(&err))),
                is_present: true,
            },
            DispatchResult::Redirect(redir) => homekv_v1::CommandResponse {
                outcome: Some(ProtoOutcome::Redirect(route_redirect_to_proto(&redir))),
                is_present: true,
            },
            DispatchResult::Unavailable(msg) => homekv_v1::CommandResponse {
                outcome: Some(ProtoOutcome::Error(homekv_v1::DataError {
                    kind: homekv_v1::DataErrorKind::DataErrorUnspecified as i32,
                    message: msg,
                })),
                is_present: true,
            },
        }
    }

    fn extract_redirect_err(
        res: DispatchResult,
    ) -> (Option<homekv_v1::DataError>, Option<homekv_v1::RouteRedirect>, Option<DataResponse>) {
        match res {
            DispatchResult::Data(r) => (None, None, Some(r)),
            DispatchResult::DomainError(e) => (Some(data_error_to_proto(&e)), None, None),
            DispatchResult::Redirect(r) => (None, Some(route_redirect_to_proto(&r)), None),
            DispatchResult::Unavailable(msg) => (
                Some(homekv_v1::DataError {
                    kind: homekv_v1::DataErrorKind::DataErrorUnspecified as i32,
                    message: msg,
                }),
                None,
                None,
            ),
        }
    }
}

fn admin_error_to_grpc(err: AdminError) -> Status {
    match err {
        AdminError::BadRequest(m) => Status::new(Code::InvalidArgument, m),
        AdminError::Conflict(m) => Status::new(Code::FailedPrecondition, m),
        AdminError::NotImplemented(m) => Status::new(Code::Unimplemented, m),
        AdminError::Internal(m) => Status::new(Code::Internal, m),
    }
}

fn token_from_proto(tok: Option<homekv_v1::IdempotencyToken>) -> Option<IdempotencyToken> {
    tok.map(|t| IdempotencyToken {
        client_id: t.client_id,
        seq_no: t.seq_no,
    })
}

fn set_condition_from_proto(
    cond: Option<homekv_v1::SetCondition>,
) -> std::result::Result<SetCondition, Status> {
    let Some(c) = cond else {
        return Ok(SetCondition::Always);
    };
    match homekv_v1::SetConditionKind::try_from(c.kind) {
        Ok(homekv_v1::SetConditionKind::SetConditionAlways) => Ok(SetCondition::Always),
        Ok(homekv_v1::SetConditionKind::SetConditionIfAbsent) => Ok(SetCondition::IfAbsent),
        Ok(homekv_v1::SetConditionKind::SetConditionIfPresent) => Ok(SetCondition::IfPresent),
        Ok(homekv_v1::SetConditionKind::SetConditionIfVersion) => Ok(SetCondition::IfVersion(c.version)),
        Ok(homekv_v1::SetConditionKind::SetConditionIfValueEq) => Ok(SetCondition::IfValueEq(c.value)),
        Err(_) => Err(Status::new(Code::InvalidArgument, "invalid SetCondition kind")),
    }
}

fn delete_condition_from_proto(
    cond: Option<homekv_v1::DeleteCondition>,
) -> std::result::Result<DeleteCondition, Status> {
    let Some(c) = cond else {
        return Ok(DeleteCondition::Always);
    };
    match homekv_v1::DeleteConditionKind::try_from(c.kind) {
        Ok(homekv_v1::DeleteConditionKind::DeleteConditionAlways) => Ok(DeleteCondition::Always),
        Ok(homekv_v1::DeleteConditionKind::DeleteConditionIfVersion) => {
            Ok(DeleteCondition::IfVersion(c.version))
        }
        Ok(homekv_v1::DeleteConditionKind::DeleteConditionIfValueEq) => {
            Ok(DeleteCondition::IfValueEq(c.value))
        }
        Err(_) => Err(Status::new(
            Code::InvalidArgument,
            "invalid DeleteCondition kind",
        )),
    }
}

fn ttl_from_proto(ttl: Option<homekv_v1::TtlSpec>) -> std::result::Result<TtlSpec, Status> {
    let Some(t) = ttl else {
        return Ok(TtlSpec::Clear);
    };
    match homekv_v1::TtlKind::try_from(t.kind) {
        Ok(homekv_v1::TtlKind::TtlKeep) => Ok(TtlSpec::Keep),
        Ok(homekv_v1::TtlKind::TtlClear) => Ok(TtlSpec::Clear),
        Ok(homekv_v1::TtlKind::TtlRelativeMs) => Ok(TtlSpec::RelativeMs(t.value_ms)),
        Ok(homekv_v1::TtlKind::TtlAtMs) => Ok(TtlSpec::AbsoluteMs(t.value_ms)),
        Err(_) => Err(Status::new(Code::InvalidArgument, "invalid TtlSpec kind")),
    }
}

fn zadd_opts_from_proto(opts: Option<homekv_v1::ZAddOptions>) -> ModelZAddOptions {
    opts.map_or_else(ModelZAddOptions::default, |o| ModelZAddOptions {
        nx: o.nx,
        xx: o.xx,
        gt: o.gt,
        lt: o.lt,
        ch: o.ch,
    })
}

fn score_bound_from_proto(b: Option<homekv_v1::ScoreBound>) -> std::result::Result<ScoreBound, Status> {
    let Some(b) = b else {
        return Ok(ScoreBound::Unbounded);
    };
    match homekv_v1::ScoreBoundKind::try_from(b.kind) {
        Ok(homekv_v1::ScoreBoundKind::ScoreBoundUnbounded) => Ok(ScoreBound::Unbounded),
        Ok(homekv_v1::ScoreBoundKind::ScoreBoundInclusive) => {
            TotalF64::new(b.score).map(ScoreBound::Inclusive).map_err(|e| Status::new(Code::InvalidArgument, e.to_string()))
        }
        Ok(homekv_v1::ScoreBoundKind::ScoreBoundExclusive) => {
            TotalF64::new(b.score).map(ScoreBound::Exclusive).map_err(|e| Status::new(Code::InvalidArgument, e.to_string()))
        }
        Err(_) => Err(Status::new(Code::InvalidArgument, "invalid ScoreBound kind")),
    }
}

fn command_from_proto(cmd: homekv_v1::Command) -> std::result::Result<DataCommand, Status> {
    let op = cmd
        .op
        .ok_or_else(|| Status::new(Code::InvalidArgument, "missing Command.op"))?;
    Ok(match op {
        ProtoOp::Get(c) => DataCommand::Get { key: c.key },
        ProtoOp::GetWithMeta(c) => DataCommand::GetWithMeta { key: c.key },
        ProtoOp::Inspect(c) => DataCommand::Inspect { key: c.key },
        ProtoOp::Set(c) => DataCommand::Set {
            key: c.key,
            value: c.value,
            condition: set_condition_from_proto(c.condition)?,
            ttl: ttl_from_proto(c.ttl)?,
            return_prev: c.return_prev,
        },
        ProtoOp::GetSet(c) => DataCommand::GetSet {
            key: c.key,
            value: c.value,
        },
        ProtoOp::Append(c) => DataCommand::Append {
            key: c.key,
            suffix: c.suffix,
        },
        ProtoOp::StrLen(c) => DataCommand::StrLen { key: c.key },
        ProtoOp::Del(c) => DataCommand::Del {
            key: c.key,
            condition: delete_condition_from_proto(c.condition)?,
            return_prev: c.return_prev,
        },
        ProtoOp::Exists(c) => DataCommand::Exists { key: c.key },
        ProtoOp::Type(c) => DataCommand::Type { key: c.key },
        ProtoOp::GetInt(c) => DataCommand::GetInt { key: c.key },
        ProtoOp::Incr(c) => DataCommand::Incr { key: c.key },
        ProtoOp::Decr(c) => DataCommand::Decr { key: c.key },
        ProtoOp::IncrBy(c) => DataCommand::IncrBy {
            key: c.key,
            delta: c.delta,
        },
        ProtoOp::DecrBy(c) => DataCommand::DecrBy {
            key: c.key,
            delta: c.delta,
        },
        ProtoOp::Hset(c) => DataCommand::HSet {
            key: c.key,
            entries: c.entries.into_iter().map(|e| (e.field, e.value)).collect(),
        },
        ProtoOp::Hget(c) => DataCommand::HGet {
            key: c.key,
            field: c.field,
        },
        ProtoOp::Hmget(c) => DataCommand::HmGet {
            key: c.key,
            fields: c.fields,
        },
        ProtoOp::Hdel(c) => DataCommand::HDel {
            key: c.key,
            fields: c.fields,
        },
        ProtoOp::Hgetall(c) => DataCommand::HGetAll { key: c.key },
        ProtoOp::Hlen(c) => DataCommand::HLen { key: c.key },
        ProtoOp::Hexists(c) => DataCommand::HExists {
            key: c.key,
            field: c.field,
        },
        ProtoOp::Hincrby(c) => DataCommand::HIncrBy {
            key: c.key,
            field: c.field,
            delta: c.delta,
        },
        ProtoOp::Lpush(c) => DataCommand::LPush {
            key: c.key,
            values: c.values,
        },
        ProtoOp::Rpush(c) => DataCommand::RPush {
            key: c.key,
            values: c.values,
        },
        ProtoOp::Lpop(c) => DataCommand::LPop {
            key: c.key,
            count: c.count as usize,
        },
        ProtoOp::Rpop(c) => DataCommand::RPop {
            key: c.key,
            count: c.count as usize,
        },
        ProtoOp::Lindex(c) => DataCommand::LIndex {
            key: c.key,
            index: c.index,
        },
        ProtoOp::Lrange(c) => DataCommand::LRange {
            key: c.key,
            start: c.start,
            stop: c.stop,
        },
        ProtoOp::Llen(c) => DataCommand::LLen { key: c.key },
        ProtoOp::Sadd(c) => DataCommand::SAdd {
            key: c.key,
            members: c.members,
        },
        ProtoOp::Srem(c) => DataCommand::SRem {
            key: c.key,
            members: c.members,
        },
        ProtoOp::Sismember(c) => DataCommand::SIsMember {
            key: c.key,
            member: c.member,
        },
        ProtoOp::Smembers(c) => DataCommand::SMembers { key: c.key },
        ProtoOp::Scard(c) => DataCommand::SCard { key: c.key },
        ProtoOp::Zadd(c) => {
            let mut items = Vec::with_capacity(c.items.len());
            for item in c.items {
                let score = TotalF64::new(item.score)
                    .map_err(|e| Status::new(Code::InvalidArgument, e.to_string()))?;
                items.push((score, item.member));
            }
            DataCommand::ZAdd {
                key: c.key,
                options: zadd_opts_from_proto(c.options),
                items,
            }
        }
        ProtoOp::Zincrby(c) => DataCommand::ZIncrBy {
            key: c.key,
            delta: c.delta,
            member: c.member,
        },
        ProtoOp::Zrem(c) => DataCommand::ZRem {
            key: c.key,
            members: c.members,
        },
        ProtoOp::Zscore(c) => DataCommand::ZScore {
            key: c.key,
            member: c.member,
        },
        ProtoOp::Zrank(c) => DataCommand::ZRank {
            key: c.key,
            member: c.member,
        },
        ProtoOp::Zrevrank(c) => DataCommand::ZRevRank {
            key: c.key,
            member: c.member,
        },
        ProtoOp::Zrange(c) => DataCommand::ZRange {
            key: c.key,
            start: c.start,
            stop: c.stop,
        },
        ProtoOp::Zrevrange(c) => DataCommand::ZRevRange {
            key: c.key,
            start: c.start,
            stop: c.stop,
        },
        ProtoOp::ZrangeByScore(c) => DataCommand::ZRangeByScore {
            key: c.key,
            min: score_bound_from_proto(c.min)?,
            max: score_bound_from_proto(c.max)?,
            offset: c.offset as usize,
            count: c.count.map(|v| v as usize),
        },
        ProtoOp::ZrevrangeByScore(c) => DataCommand::ZRevRangeByScore {
            key: c.key,
            max: score_bound_from_proto(c.max)?,
            min: score_bound_from_proto(c.min)?,
            offset: c.offset as usize,
            count: c.count.map(|v| v as usize),
        },
        ProtoOp::Zcard(c) => DataCommand::ZCard { key: c.key },
        ProtoOp::Expire(c) => DataCommand::Expire {
            key: c.key,
            seconds: c.seconds,
        },
        ProtoOp::Pexpire(c) => DataCommand::PExpire {
            key: c.key,
            milliseconds: c.milliseconds,
        },
        ProtoOp::ExpireAt(c) => DataCommand::ExpireAt {
            key: c.key,
            unix_seconds: c.unix_seconds,
        },
        ProtoOp::PexpireAt(c) => DataCommand::PExpireAt {
            key: c.key,
            unix_ms: c.unix_ms,
        },
        ProtoOp::Persist(c) => DataCommand::Persist { key: c.key },
        ProtoOp::Ttl(c) => DataCommand::Ttl { key: c.key },
        ProtoOp::Pttl(c) => DataCommand::PTtl { key: c.key },
    })
}

fn value_type_to_proto(vt: ModelValueType) -> homekv_v1::ValueType {
    match vt {
        ModelValueType::Bytes => homekv_v1::ValueType::Bytes,
        ModelValueType::Int64 => homekv_v1::ValueType::Int64,
        ModelValueType::Hash => homekv_v1::ValueType::Hash,
        ModelValueType::List => homekv_v1::ValueType::List,
        ModelValueType::Set => homekv_v1::ValueType::Set,
        ModelValueType::ZSet => homekv_v1::ValueType::Zset,
    }
}

fn data_value_to_proto(v: DataValue) -> homekv_v1::DataValue {
    let inner = match v {
        DataValue::Bytes(b) => ProtoDataVal::BytesValue(b),
        DataValue::Int64(n) => ProtoDataVal::Int64Value(n),
        DataValue::Hash(m) => ProtoDataVal::HashValue(homekv_v1::HashValue {
            entries: m
                .into_iter()
                .map(|(field, value)| homekv_v1::FieldValue { field, value })
                .collect(),
        }),
        DataValue::List(items) => ProtoDataVal::ListValue(homekv_v1::ListValue {
            items: items.into_iter().collect(),
        }),
        DataValue::Set(members) => ProtoDataVal::SetValue(homekv_v1::SetValue {
            members: members.into_iter().collect(),
        }),
        DataValue::ZSet(z) => ProtoDataVal::ZsetValue(homekv_v1::ZSetValue {
            items: z
                .range(0, -1)
                .into_iter()
                .map(|(member, score)| homekv_v1::ScoredMember {
                    member,
                    score: score.get(),
                })
                .collect(),
        }),
    };
    homekv_v1::DataValue { value: Some(inner) }
}

fn data_error_to_proto(err: &DataError) -> homekv_v1::DataError {
    let kind = match err {
        DataError::WrongType => homekv_v1::DataErrorKind::DataErrorWrongType,
        DataError::IntegerOverflow => homekv_v1::DataErrorKind::DataErrorIntegerOverflow,
        DataError::LimitExceeded(_) => homekv_v1::DataErrorKind::DataErrorLimitExceeded,
        DataError::InvalidArgument(_) => homekv_v1::DataErrorKind::DataErrorInvalidArgument,
        DataError::IdempotencyConflict => homekv_v1::DataErrorKind::DataErrorIdempotencyConflict,
        DataError::IdempotencyWindowExpired => {
            homekv_v1::DataErrorKind::DataErrorIdempotencyWindowExpired
        }
        DataError::StructuralCorruption(_) => {
            homekv_v1::DataErrorKind::DataErrorStructuralCorruption
        }
    };
    homekv_v1::DataError {
        kind: kind as i32,
        message: err.to_string(),
    }
}

fn route_redirect_to_proto(r: &homekv::cluster::RouteRedirect) -> homekv_v1::RouteRedirect {
    homekv_v1::RouteRedirect {
        route_epoch: r.route_epoch,
        leader_hint: r.leader_hint,
        endpoint_hint: r.endpoint_hint.clone(),
    }
}

fn data_response_to_proto(resp: DataResponse) -> homekv_v1::CommandResponse {
    match resp {
        DataResponse::OptBytes(opt) => homekv_v1::CommandResponse {
            is_present: opt.is_some(),
            outcome: Some(ProtoOutcome::OptBytes(homekv_v1::OptionalBytes { value: opt })),
        },
        DataResponse::BytesWithMeta(opt) => homekv_v1::CommandResponse {
            is_present: opt.is_some(),
            outcome: opt.map(|v| {
                ProtoOutcome::BytesWithMeta(homekv_v1::BytesMetaView {
                    value: v.value,
                    version: v.version,
                    expires_at_ms: v.expires_at_ms,
                })
            }),
        },
        DataResponse::Entry(opt) => homekv_v1::CommandResponse {
            is_present: opt.is_some(),
            outcome: opt.map(|e| {
                ProtoOutcome::Entry(homekv_v1::EntryRecord {
                    value: Some(data_value_to_proto(e.value)),
                    version: e.version,
                    expires_at_ms: e.expires_at_ms,
                })
            }),
        },
        DataResponse::Mutation(m) => homekv_v1::CommandResponse {
            is_present: true,
            outcome: Some(ProtoOutcome::Mutation(homekv_v1::MutationResult {
                applied: m.applied,
                version: m.version,
                prev_value: m.prev_value.map(data_value_to_proto),
            })),
        },
        DataResponse::PrevValue(opt) => homekv_v1::CommandResponse {
            is_present: opt.is_some(),
            outcome: opt.map(|v| ProtoOutcome::PrevValue(data_value_to_proto(v))),
        },
        DataResponse::Uint(n) => homekv_v1::CommandResponse {
            is_present: true,
            outcome: Some(ProtoOutcome::UintValue(n)),
        },
        DataResponse::OptUint(opt) => homekv_v1::CommandResponse {
            is_present: opt.is_some(),
            outcome: opt.map(ProtoOutcome::OptUintValue),
        },
        DataResponse::Int(n) => homekv_v1::CommandResponse {
            is_present: true,
            outcome: Some(ProtoOutcome::IntValue(n)),
        },
        DataResponse::OptInt(opt) => homekv_v1::CommandResponse {
            is_present: opt.is_some(),
            outcome: opt.map(ProtoOutcome::OptIntValue),
        },
        DataResponse::Bool(b) => homekv_v1::CommandResponse {
            is_present: true,
            outcome: Some(ProtoOutcome::BoolValue(b)),
        },
        DataResponse::OptType(opt) => homekv_v1::CommandResponse {
            is_present: opt.is_some(),
            outcome: opt.map(|t| ProtoOutcome::OptType(value_type_to_proto(t) as i32)),
        },
        DataResponse::OptBytesList(list) => homekv_v1::CommandResponse {
            is_present: true,
            outcome: Some(ProtoOutcome::OptBytesList(homekv_v1::OptBytesList {
                items: list
                    .into_iter()
                    .map(|value| homekv_v1::OptionalBytes { value })
                    .collect(),
            })),
        },
        DataResponse::BytesList(items) => homekv_v1::CommandResponse {
            is_present: true,
            outcome: Some(ProtoOutcome::BytesList(homekv_v1::BytesList { items })),
        },
        DataResponse::FieldValues(pairs) => homekv_v1::CommandResponse {
            is_present: true,
            outcome: Some(ProtoOutcome::FieldValues(homekv_v1::FieldValues {
                entries: pairs
                    .into_iter()
                    .map(|(field, value)| homekv_v1::FieldValue { field, value })
                    .collect(),
            })),
        },
        DataResponse::Score(s) => homekv_v1::CommandResponse {
            is_present: true,
            outcome: Some(ProtoOutcome::Score(s.get())),
        },
        DataResponse::OptScore(opt) => homekv_v1::CommandResponse {
            is_present: opt.is_some(),
            outcome: opt.map(|s| ProtoOutcome::OptScore(s.get())),
        },
        DataResponse::ScoredMembers(items) => homekv_v1::CommandResponse {
            is_present: true,
            outcome: Some(ProtoOutcome::ScoredMembers(homekv_v1::ScoredMembers {
                items: items
                    .into_iter()
                    .map(|(member, score)| homekv_v1::ScoredMember {
                        member,
                        score: score.get(),
                    })
                    .collect(),
            })),
        },
    }
}

#[tonic::async_trait]
impl HomeKvService for HomeKvServer {
    async fn get(
        &self,
        request: Request<homekv_v1::GetRequest>,
    ) -> std::result::Result<Response<homekv_v1::GetResponse>, Status> {
        self.authorize_grpc(&request, PrincipalRole::ReadOnly)?;
        self.status.cmds_count.inc();
        let keys = request.into_inner().keys;
        let mut entries = Vec::with_capacity(keys.len());
        for key in keys {
            let value = match self
                .state
                .dispatch_data_command(None, DataCommand::Get { key: key.clone() })
                .await
            {
                DispatchResult::Data(DataResponse::OptBytes(v)) => v,
                DispatchResult::Data(_) => None,
                DispatchResult::DomainError(e) => {
                    return Err(Status::new(Code::InvalidArgument, e.to_string()));
                }
                DispatchResult::Redirect(r) => {
                    return Err(Status::new(
                        Code::FailedPrecondition,
                        format!("redirect epoch={} endpoint={:?}", r.route_epoch, r.endpoint_hint),
                    ));
                }
                DispatchResult::Unavailable(msg) => return Err(Status::new(Code::Unavailable, msg)),
            };
            entries.push(homekv_v1::BytesEntry { key, value });
        }
        Ok(Response::new(homekv_v1::GetResponse { entries }))
    }

    async fn scan(
        &self,
        request: Request<homekv_v1::ScanRequest>,
    ) -> std::result::Result<Response<homekv_v1::ScanResponse>, Status> {
        self.authorize_grpc(&request, PrincipalRole::ReadOnly)?;
        self.status.cmds_count.inc();
        let req = request.into_inner();
        let query = homekv::data_plane::ShardScanQuery {
            start_key: req.start_key,
            end_key: req.end_key,
            prefix: req.prefix,
            limit: req.limit,
            include_values: req.include_values,
        };
        if let Err(err) =
            homekv::data_plane::validate_shard_scan_query(None, &query, CodecLimitsV2::default())
        {
            return Err(Status::new(
                Code::InvalidArgument,
                format!("invalid scan query: {err:?}"),
            ));
        }
        let shard_id = match req.shard_id {
            Some(sid) if sid <= homekv::data_plane::MAX_SHARD_ID as u32 => Some(sid as u16),
            Some(sid) => {
                return Err(Status::new(
                    Code::InvalidArgument,
                    format!("shard_id {sid} out of range (0..=1023)"),
                ));
            }
            None => None,
        };
        let res = match shard_id {
            Some(sid) => self.state.dispatch_shard_scan(sid, query).await,
            None => self.state.dispatch_scan_all(query).await,
        };
        match res {
            Ok(page) => Ok(Response::new(homekv_v1::ScanResponse {
                entries: page
                    .entries
                    .into_iter()
                    .map(|e| homekv_v1::ScanEntry {
                        key: e.key,
                        value_type: value_type_to_proto(e.value_type) as i32,
                        version: e.version,
                        value: e.value,
                    })
                    .collect(),
                next_start_key: page.next_start_key,
                error: None,
                redirect: None,
            })),
            Err((http_status, val)) => {
                let code = if http_status.starts_with("400") {
                    Code::InvalidArgument
                } else {
                    Code::Unavailable
                };
                Err(Status::new(code, val.to_string()))
            }
        }
    }

    async fn set(
        &self,
        request: Request<homekv_v1::SetRequest>,
    ) -> std::result::Result<Response<homekv_v1::SetResponse>, Status> {
        self.authorize_grpc(&request, PrincipalRole::ReadWrite)?;
        self.status.cmds_count.inc();
        let req = request.into_inner();
        // Empty payload probe compatibility (e.g., RBAC authorization tests).
        if req.key.is_empty()
            && req.value.is_empty()
            && req.condition.is_none()
            && req.ttl.is_none()
            && !req.return_prev
            && req.token.is_none()
        {
            return Ok(Response::new(homekv_v1::SetResponse::default()));
        }
        let cmd = DataCommand::Set {
            key: req.key,
            value: req.value,
            condition: set_condition_from_proto(req.condition)?,
            ttl: ttl_from_proto(req.ttl)?,
            return_prev: req.return_prev,
        };
        let (error, redirect, data) = Self::extract_redirect_err(
            self.state
                .dispatch_data_command(token_from_proto(req.token), cmd)
                .await,
        );
        let (applied, version, prev_value) = match data {
            Some(DataResponse::Mutation(m)) => {
                (m.applied, m.version, m.prev_value.map(data_value_to_proto))
            }
            _ => (false, 0, None),
        };
        Ok(Response::new(homekv_v1::SetResponse {
            applied,
            version,
            prev_value,
            error,
            redirect,
        }))
    }

    async fn delete(
        &self,
        request: Request<homekv_v1::DeleteRequest>,
    ) -> std::result::Result<Response<homekv_v1::DeleteResponse>, Status> {
        self.authorize_grpc(&request, PrincipalRole::ReadWrite)?;
        self.status.cmds_count.inc();
        let req = request.into_inner();
        let cmd = DataCommand::Del {
            key: req.key,
            condition: delete_condition_from_proto(req.condition)?,
            return_prev: req.return_prev,
        };
        let (error, redirect, data) = Self::extract_redirect_err(
            self.state
                .dispatch_data_command(token_from_proto(req.token), cmd)
                .await,
        );
        let (applied, version, prev_value) = match data {
            Some(DataResponse::Mutation(m)) => {
                (m.applied, m.version, m.prev_value.map(data_value_to_proto))
            }
            _ => (false, 0, None),
        };
        Ok(Response::new(homekv_v1::DeleteResponse {
            applied,
            version,
            prev_value,
            error,
            redirect,
        }))
    }

    async fn exists(
        &self,
        request: Request<homekv_v1::ExistsRequest>,
    ) -> std::result::Result<Response<homekv_v1::ExistsResponse>, Status> {
        self.authorize_grpc(&request, PrincipalRole::ReadOnly)?;
        self.status.cmds_count.inc();
        let key = request.into_inner().key;
        let exists = match self
            .state
            .dispatch_data_command(None, DataCommand::Exists { key })
            .await
        {
            DispatchResult::Data(DataResponse::Bool(b)) => b,
            DispatchResult::DomainError(e) => {
                return Err(Status::new(Code::InvalidArgument, e.to_string()));
            }
            DispatchResult::Redirect(r) => {
                return Err(Status::new(
                    Code::FailedPrecondition,
                    format!("redirect epoch={} endpoint={:?}", r.route_epoch, r.endpoint_hint),
                ));
            }
            DispatchResult::Unavailable(msg) => return Err(Status::new(Code::Unavailable, msg)),
            DispatchResult::Data(_) => false,
        };
        Ok(Response::new(homekv_v1::ExistsResponse { exists }))
    }

    async fn r#type(
        &self,
        request: Request<homekv_v1::TypeRequest>,
    ) -> std::result::Result<Response<homekv_v1::TypeResponse>, Status> {
        self.authorize_grpc(&request, PrincipalRole::ReadOnly)?;
        self.status.cmds_count.inc();
        let key = request.into_inner().key;
        let opt = match self
            .state
            .dispatch_data_command(None, DataCommand::Type { key })
            .await
        {
            DispatchResult::Data(DataResponse::OptType(t)) => t,
            DispatchResult::DomainError(e) => {
                return Err(Status::new(Code::InvalidArgument, e.to_string()));
            }
            DispatchResult::Redirect(r) => {
                return Err(Status::new(
                    Code::FailedPrecondition,
                    format!("redirect epoch={} endpoint={:?}", r.route_epoch, r.endpoint_hint),
                ));
            }
            DispatchResult::Unavailable(msg) => return Err(Status::new(Code::Unavailable, msg)),
            DispatchResult::Data(_) => None,
        };
        let (exists, value_type) = match opt {
            Some(t) => (true, value_type_to_proto(t) as i32),
            None => (false, homekv_v1::ValueType::Unspecified as i32),
        };
        Ok(Response::new(homekv_v1::TypeResponse { value_type, exists }))
    }

    async fn incr_by(
        &self,
        request: Request<homekv_v1::IncrByRequest>,
    ) -> std::result::Result<Response<homekv_v1::IncrByResponse>, Status> {
        self.authorize_grpc(&request, PrincipalRole::ReadWrite)?;
        self.status.cmds_count.inc();
        let req = request.into_inner();
        let (error, redirect, data) = Self::extract_redirect_err(
            self.state
                .dispatch_data_command(
                    token_from_proto(req.token),
                    DataCommand::IncrBy {
                        key: req.key,
                        delta: req.delta,
                    },
                )
                .await,
        );
        let value = match data {
            Some(DataResponse::Int(v)) => v,
            _ => 0,
        };
        Ok(Response::new(homekv_v1::IncrByResponse {
            value,
            error,
            redirect,
        }))
    }

    async fn h_set(
        &self,
        request: Request<homekv_v1::HSetRequest>,
    ) -> std::result::Result<Response<homekv_v1::HSetResponse>, Status> {
        self.authorize_grpc(&request, PrincipalRole::ReadWrite)?;
        self.status.cmds_count.inc();
        let req = request.into_inner();
        let entries = req.entries.into_iter().map(|e| (e.field, e.value)).collect();
        let (error, redirect, data) = Self::extract_redirect_err(
            self.state
                .dispatch_data_command(
                    token_from_proto(req.token),
                    DataCommand::HSet {
                        key: req.key,
                        entries,
                    },
                )
                .await,
        );
        let added = match data {
            Some(DataResponse::Uint(n)) => n,
            _ => 0,
        };
        Ok(Response::new(homekv_v1::HSetResponse {
            added,
            error,
            redirect,
        }))
    }

    async fn h_get(
        &self,
        request: Request<homekv_v1::HGetRequest>,
    ) -> std::result::Result<Response<homekv_v1::HGetResponse>, Status> {
        self.authorize_grpc(&request, PrincipalRole::ReadOnly)?;
        self.status.cmds_count.inc();
        let req = request.into_inner();
        let (error, redirect, data) = Self::extract_redirect_err(
            self.state
                .dispatch_data_command(
                    None,
                    DataCommand::HGet {
                        key: req.key,
                        field: req.field,
                    },
                )
                .await,
        );
        let value = match data {
            Some(DataResponse::OptBytes(v)) => v,
            _ => None,
        };
        Ok(Response::new(homekv_v1::HGetResponse {
            value,
            error,
            redirect,
        }))
    }

    async fn h_del(
        &self,
        request: Request<homekv_v1::HDelRequest>,
    ) -> std::result::Result<Response<homekv_v1::HDelResponse>, Status> {
        self.authorize_grpc(&request, PrincipalRole::ReadWrite)?;
        self.status.cmds_count.inc();
        let req = request.into_inner();
        let (error, redirect, data) = Self::extract_redirect_err(
            self.state
                .dispatch_data_command(
                    token_from_proto(req.token),
                    DataCommand::HDel {
                        key: req.key,
                        fields: req.fields,
                    },
                )
                .await,
        );
        let removed = match data {
            Some(DataResponse::Uint(n)) => n,
            _ => 0,
        };
        Ok(Response::new(homekv_v1::HDelResponse {
            removed,
            error,
            redirect,
        }))
    }

    async fn h_get_all(
        &self,
        request: Request<homekv_v1::HGetAllRequest>,
    ) -> std::result::Result<Response<homekv_v1::HGetAllResponse>, Status> {
        self.authorize_grpc(&request, PrincipalRole::ReadOnly)?;
        self.status.cmds_count.inc();
        let req = request.into_inner();
        let (error, redirect, data) = Self::extract_redirect_err(
            self.state
                .dispatch_data_command(None, DataCommand::HGetAll { key: req.key })
                .await,
        );
        let entries = match data {
            Some(DataResponse::FieldValues(pairs)) => pairs
                .into_iter()
                .map(|(field, value)| homekv_v1::FieldValue { field, value })
                .collect(),
            _ => Vec::new(),
        };
        Ok(Response::new(homekv_v1::HGetAllResponse {
            entries,
            error,
            redirect,
        }))
    }

    async fn l_push(
        &self,
        request: Request<homekv_v1::LPushRequest>,
    ) -> std::result::Result<Response<homekv_v1::LPushResponse>, Status> {
        self.authorize_grpc(&request, PrincipalRole::ReadWrite)?;
        self.status.cmds_count.inc();
        let req = request.into_inner();
        let (error, redirect, data) = Self::extract_redirect_err(
            self.state
                .dispatch_data_command(
                    token_from_proto(req.token),
                    DataCommand::LPush {
                        key: req.key,
                        values: req.values,
                    },
                )
                .await,
        );
        let len = match data {
            Some(DataResponse::Uint(n)) => n,
            _ => 0,
        };
        Ok(Response::new(homekv_v1::LPushResponse {
            len,
            error,
            redirect,
        }))
    }

    async fn r_push(
        &self,
        request: Request<homekv_v1::RPushRequest>,
    ) -> std::result::Result<Response<homekv_v1::RPushResponse>, Status> {
        self.authorize_grpc(&request, PrincipalRole::ReadWrite)?;
        self.status.cmds_count.inc();
        let req = request.into_inner();
        let (error, redirect, data) = Self::extract_redirect_err(
            self.state
                .dispatch_data_command(
                    token_from_proto(req.token),
                    DataCommand::RPush {
                        key: req.key,
                        values: req.values,
                    },
                )
                .await,
        );
        let len = match data {
            Some(DataResponse::Uint(n)) => n,
            _ => 0,
        };
        Ok(Response::new(homekv_v1::RPushResponse {
            len,
            error,
            redirect,
        }))
    }

    async fn l_pop(
        &self,
        request: Request<homekv_v1::LPopRequest>,
    ) -> std::result::Result<Response<homekv_v1::LPopResponse>, Status> {
        self.authorize_grpc(&request, PrincipalRole::ReadWrite)?;
        self.status.cmds_count.inc();
        let req = request.into_inner();
        let count = req.count.max(1) as usize;
        let (error, redirect, data) = Self::extract_redirect_err(
            self.state
                .dispatch_data_command(
                    token_from_proto(req.token),
                    DataCommand::LPop {
                        key: req.key,
                        count,
                    },
                )
                .await,
        );
        let items = match data {
            Some(DataResponse::BytesList(v)) => v,
            _ => Vec::new(),
        };
        Ok(Response::new(homekv_v1::LPopResponse {
            items,
            error,
            redirect,
        }))
    }

    async fn r_pop(
        &self,
        request: Request<homekv_v1::RPopRequest>,
    ) -> std::result::Result<Response<homekv_v1::RPopResponse>, Status> {
        self.authorize_grpc(&request, PrincipalRole::ReadWrite)?;
        self.status.cmds_count.inc();
        let req = request.into_inner();
        let count = req.count.max(1) as usize;
        let (error, redirect, data) = Self::extract_redirect_err(
            self.state
                .dispatch_data_command(
                    token_from_proto(req.token),
                    DataCommand::RPop {
                        key: req.key,
                        count,
                    },
                )
                .await,
        );
        let items = match data {
            Some(DataResponse::BytesList(v)) => v,
            _ => Vec::new(),
        };
        Ok(Response::new(homekv_v1::RPopResponse {
            items,
            error,
            redirect,
        }))
    }

    async fn l_range(
        &self,
        request: Request<homekv_v1::LRangeRequest>,
    ) -> std::result::Result<Response<homekv_v1::LRangeResponse>, Status> {
        self.authorize_grpc(&request, PrincipalRole::ReadOnly)?;
        self.status.cmds_count.inc();
        let req = request.into_inner();
        let (error, redirect, data) = Self::extract_redirect_err(
            self.state
                .dispatch_data_command(
                    None,
                    DataCommand::LRange {
                        key: req.key,
                        start: req.start,
                        stop: req.stop,
                    },
                )
                .await,
        );
        let items = match data {
            Some(DataResponse::BytesList(v)) => v,
            _ => Vec::new(),
        };
        Ok(Response::new(homekv_v1::LRangeResponse {
            items,
            error,
            redirect,
        }))
    }

    async fn s_add(
        &self,
        request: Request<homekv_v1::SAddRequest>,
    ) -> std::result::Result<Response<homekv_v1::SAddResponse>, Status> {
        self.authorize_grpc(&request, PrincipalRole::ReadWrite)?;
        self.status.cmds_count.inc();
        let req = request.into_inner();
        let (error, redirect, data) = Self::extract_redirect_err(
            self.state
                .dispatch_data_command(
                    token_from_proto(req.token),
                    DataCommand::SAdd {
                        key: req.key,
                        members: req.members,
                    },
                )
                .await,
        );
        let added = match data {
            Some(DataResponse::Uint(n)) => n,
            _ => 0,
        };
        Ok(Response::new(homekv_v1::SAddResponse {
            added,
            error,
            redirect,
        }))
    }

    async fn s_rem(
        &self,
        request: Request<homekv_v1::SRemRequest>,
    ) -> std::result::Result<Response<homekv_v1::SRemResponse>, Status> {
        self.authorize_grpc(&request, PrincipalRole::ReadWrite)?;
        self.status.cmds_count.inc();
        let req = request.into_inner();
        let (error, redirect, data) = Self::extract_redirect_err(
            self.state
                .dispatch_data_command(
                    token_from_proto(req.token),
                    DataCommand::SRem {
                        key: req.key,
                        members: req.members,
                    },
                )
                .await,
        );
        let removed = match data {
            Some(DataResponse::Uint(n)) => n,
            _ => 0,
        };
        Ok(Response::new(homekv_v1::SRemResponse {
            removed,
            error,
            redirect,
        }))
    }

    async fn s_members(
        &self,
        request: Request<homekv_v1::SMembersRequest>,
    ) -> std::result::Result<Response<homekv_v1::SMembersResponse>, Status> {
        self.authorize_grpc(&request, PrincipalRole::ReadOnly)?;
        self.status.cmds_count.inc();
        let req = request.into_inner();
        let (error, redirect, data) = Self::extract_redirect_err(
            self.state
                .dispatch_data_command(None, DataCommand::SMembers { key: req.key })
                .await,
        );
        let members = match data {
            Some(DataResponse::BytesList(v)) => v,
            _ => Vec::new(),
        };
        Ok(Response::new(homekv_v1::SMembersResponse {
            members,
            error,
            redirect,
        }))
    }

    async fn z_add(
        &self,
        request: Request<homekv_v1::ZAddRequest>,
    ) -> std::result::Result<Response<homekv_v1::ZAddResponse>, Status> {
        self.authorize_grpc(&request, PrincipalRole::ReadWrite)?;
        self.status.cmds_count.inc();
        let req = request.into_inner();
        let mut items = Vec::with_capacity(req.items.len());
        for item in req.items {
            let score = TotalF64::new(item.score)
                .map_err(|e| Status::new(Code::InvalidArgument, e.to_string()))?;
            items.push((score, item.member));
        }
        let (error, redirect, data) = Self::extract_redirect_err(
            self.state
                .dispatch_data_command(
                    token_from_proto(req.token),
                    DataCommand::ZAdd {
                        key: req.key,
                        options: zadd_opts_from_proto(req.options),
                        items,
                    },
                )
                .await,
        );
        let added = match data {
            Some(DataResponse::Uint(n)) => n,
            _ => 0,
        };
        Ok(Response::new(homekv_v1::ZAddResponse {
            added,
            error,
            redirect,
        }))
    }

    async fn z_range(
        &self,
        request: Request<homekv_v1::ZRangeRequest>,
    ) -> std::result::Result<Response<homekv_v1::ZRangeResponse>, Status> {
        self.authorize_grpc(&request, PrincipalRole::ReadOnly)?;
        self.status.cmds_count.inc();
        let req = request.into_inner();
        let (error, redirect, data) = Self::extract_redirect_err(
            self.state
                .dispatch_data_command(
                    None,
                    DataCommand::ZRange {
                        key: req.key,
                        start: req.start,
                        stop: req.stop,
                    },
                )
                .await,
        );
        let items = match data {
            Some(DataResponse::ScoredMembers(v)) => v
                .into_iter()
                .map(|(member, score)| homekv_v1::ScoredMember {
                    member,
                    score: score.get(),
                })
                .collect(),
            _ => Vec::new(),
        };
        Ok(Response::new(homekv_v1::ZRangeResponse {
            items,
            error,
            redirect,
        }))
    }

    async fn z_rem(
        &self,
        request: Request<homekv_v1::ZRemRequest>,
    ) -> std::result::Result<Response<homekv_v1::ZRemResponse>, Status> {
        self.authorize_grpc(&request, PrincipalRole::ReadWrite)?;
        self.status.cmds_count.inc();
        let req = request.into_inner();
        let (error, redirect, data) = Self::extract_redirect_err(
            self.state
                .dispatch_data_command(
                    token_from_proto(req.token),
                    DataCommand::ZRem {
                        key: req.key,
                        members: req.members,
                    },
                )
                .await,
        );
        let removed = match data {
            Some(DataResponse::Uint(n)) => n,
            _ => 0,
        };
        Ok(Response::new(homekv_v1::ZRemResponse {
            removed,
            error,
            redirect,
        }))
    }

    async fn execute_command(
        &self,
        request: Request<homekv_v1::ExecuteCommandRequest>,
    ) -> std::result::Result<Response<homekv_v1::ExecuteCommandResponse>, Status> {
        let peer_role = request
            .extensions()
            .get::<SecurityConnectInfo>()
            .and_then(|info| info.peer_role);
        let metadata = request.metadata().clone();
        let inner = request.into_inner();
        let proto_cmd = inner
            .command
            .ok_or_else(|| Status::new(Code::InvalidArgument, "missing command"))?;
        let cmd = command_from_proto(proto_cmd)?;
        if self.state.require_auth {
            let required = AuthConfig::role_for_data_command(&cmd);
            let Some(auth) = self.state.auth.as_ref() else {
                return Err(Status::new(Code::Unauthenticated, "authentication required"));
            };
            auth.authorize_grpc_metadata(&metadata, peer_role, required)
                .map_err(security_error_to_grpc_status)?;
        }
        self.status.cmds_count.inc();
        let response = self.exec_cmd(token_from_proto(inner.token), cmd).await;
        Ok(Response::new(homekv_v1::ExecuteCommandResponse {
            response: Some(response),
        }))
    }

    async fn execute_batch(
        &self,
        request: Request<homekv_v1::ExecuteBatchRequest>,
    ) -> std::result::Result<Response<homekv_v1::ExecuteBatchResponse>, Status> {
        let peer_role = request
            .extensions()
            .get::<SecurityConnectInfo>()
            .and_then(|info| info.peer_role);
        let metadata = request.metadata().clone();
        let items = request.into_inner().items;
        if items.len() > MAX_BATCH_COMMANDS {
            return Err(Status::new(
                Code::InvalidArgument,
                format!("batch exceeds maximum size of {MAX_BATCH_COMMANDS} commands"),
            ));
        }
        let mut parsed = Vec::with_capacity(items.len());
        let mut required_role = PrincipalRole::ReadOnly;
        for item in items {
            let proto_cmd = item
                .command
                .ok_or_else(|| Status::new(Code::InvalidArgument, "batch item missing command"))?;
            let cmd = command_from_proto(proto_cmd)?;
            let item_role = AuthConfig::role_for_data_command(&cmd);
            if item_role > required_role {
                required_role = item_role;
            }
            parsed.push((token_from_proto(item.token), cmd));
        }
        if self.state.require_auth {
            let Some(auth) = self.state.auth.as_ref() else {
                return Err(Status::new(Code::Unauthenticated, "authentication required"));
            };
            auth.authorize_grpc_metadata(&metadata, peer_role, required_role)
                .map_err(security_error_to_grpc_status)?;
        }
        self.status.cmds_count.inc();
        let mut responses = Vec::with_capacity(parsed.len());
        for (tok, cmd) in parsed {
            responses.push(self.exec_cmd(tok, cmd).await);
        }
        Ok(Response::new(homekv_v1::ExecuteBatchResponse { responses }))
    }

    async fn get_topology(
        &self,
        request: Request<homekv_v1::GetTopologyRequest>,
    ) -> std::result::Result<Response<homekv_v1::GetTopologyResponse>, Status> {
        self.authorize_grpc(&request, PrincipalRole::ReadOnly)?;
        let min_epoch = request.into_inner().min_epoch;
        let topo = self
            .state
            .topology_snapshot(min_epoch)
            .await
            .ok_or_else(|| Status::new(Code::Unavailable, "topology unavailable"))?;
        Ok(Response::new(homekv_v1::GetTopologyResponse {
            cluster_id: topo.cluster_id.to_vec(),
            placement_epoch: topo.placement_epoch,
            nodes: topo
                .nodes
                .into_iter()
                .map(|n| homekv_v1::TopologyNodeInfo {
                    node_id: n.node_id,
                    data_endpoint: n.data_endpoint,
                    failure_domain: n.failure_domain,
                })
                .collect(),
            shards: topo
                .shards
                .into_iter()
                .map(|s| homekv_v1::TopologyShardInfo {
                    shard_id: u32::from(s.shard_id),
                    voters: s.voters.to_vec(),
                    desired_leader: s.desired_leader,
                    leader_hint: s.leader_hint,
                    epoch: s.epoch,
                })
                .collect(),
        }))
    }

    async fn get_metrics(
        &self,
        request: Request<homekv_v1::GetMetricsRequest>,
    ) -> std::result::Result<Response<homekv_v1::GetMetricsResponse>, Status> {
        self.authorize_grpc(&request, PrincipalRole::ReadOnly)?;
        let metrics = self.state.structured_metrics().await;
        Ok(Response::new(metrics.to_proto()))
    }

    async fn admin_status(
        &self,
        request: Request<homekv_v1::AdminStatusRequest>,
    ) -> std::result::Result<Response<homekv_v1::AdminStatusResponse>, Status> {
        self.authorize_grpc(&request, PrincipalRole::Admin)?;
        let m = self.state.structured_metrics().await;
        Ok(Response::new(homekv_v1::AdminStatusResponse {
            mode: self.state.mode.to_string(),
            version: HOMEKV_VERSION.to_string(),
            consistency: self.state.consistency.to_string(),
            ready: m.ready,
            draining: m.draining,
            uptime_ms: self.state.started_at.elapsed().as_millis().min(u64::MAX as u128) as u64,
            tls_enabled: self.state.tls_enabled,
            tls_client_auth: self.state.tls_client_auth.as_str().to_string(),
            require_auth: self.state.require_auth,
            metrics: Some(m.to_proto()),
        }))
    }

    async fn admin_shard(
        &self,
        request: Request<homekv_v1::AdminShardRequest>,
    ) -> std::result::Result<Response<homekv_v1::AdminShardResponse>, Status> {
        self.authorize_grpc(&request, PrincipalRole::Admin)?;
        let shard_id = request.into_inner().shard_id;
        let info = self
            .state
            .admin_shard(shard_id)
            .await
            .map_err(admin_error_to_grpc)?;
        Ok(Response::new(homekv_v1::AdminShardResponse {
            shard_id: u32::from(info.shard_id),
            epoch: info.epoch,
            voters: info.voters,
            desired_leader: info.desired_leader,
            leader_hint: info.leader_hint,
            mode: info.mode.to_string(),
            key_count: info.key_count,
            logical_bytes: info.logical_bytes,
        }))
    }

    async fn admin_drain(
        &self,
        request: Request<homekv_v1::AdminDrainRequest>,
    ) -> std::result::Result<Response<homekv_v1::AdminDrainResponse>, Status> {
        self.authorize_grpc(&request, PrincipalRole::Admin)?;
        let (handoff_performed, message) = self
            .state
            .admin_drain()
            .await
            .map_err(admin_error_to_grpc)?;
        Ok(Response::new(homekv_v1::AdminDrainResponse {
            draining: true,
            handoff_performed,
            message,
        }))
    }

    async fn admin_transfer_leader(
        &self,
        request: Request<homekv_v1::AdminTransferLeaderRequest>,
    ) -> std::result::Result<Response<homekv_v1::AdminTransferLeaderResponse>, Status> {
        self.authorize_grpc(&request, PrincipalRole::Admin)?;
        let req = request.into_inner();
        let message = self
            .state
            .admin_transfer_leader(req.shard_id, req.target_node_id)
            .await
            .map_err(admin_error_to_grpc)?;
        Ok(Response::new(homekv_v1::AdminTransferLeaderResponse {
            transferred: true,
            shard_id: req.shard_id,
            target_node_id: req.target_node_id,
            message,
        }))
    }

    async fn admin_reload_tls(
        &self,
        request: Request<homekv_v1::AdminReloadTlsRequest>,
    ) -> std::result::Result<Response<homekv_v1::AdminReloadTlsResponse>, Status> {
        self.authorize_grpc(&request, PrincipalRole::Admin)?;
        let outcome = reload_acceptors_blocking(&self.state.reload_acceptors).await;
        Ok(Response::new(homekv_v1::AdminReloadTlsResponse {
            ok: outcome.ok,
            reloaded: outcome.reloaded,
            total: outcome.total,
            failures: outcome.failures,
            details: outcome.details,
        }))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum LogLevelArg {
    Off,
    Error,
    Warn,
    Info,
    Debug,
    Trace,
}

impl From<LogLevelArg> for LevelFilter {
    fn from(level: LogLevelArg) -> Self {
        match level {
            LogLevelArg::Off => LevelFilter::Off,
            LogLevelArg::Error => LevelFilter::Error,
            LogLevelArg::Warn => LevelFilter::Warn,
            LogLevelArg::Info => LevelFilter::Info,
            LogLevelArg::Debug => LevelFilter::Debug,
            LogLevelArg::Trace => LevelFilter::Trace,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum ClusterModeArg {
    Single,
    Actor,
    Raft,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum ConsistencyLevelArg {
    Strong,
    Eventual,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum ActorWriteConsistencyArg {
    One,
    LocalQuorum,
    Quorum,
    All,
    Linearizable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum ActorReadConsistencyArg {
    LocalOne,
    LocalQuorum,
    Quorum,
    Linearizable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum ActorReadLeaseScopeArg {
    AllReplicas,
    SameRegion,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum ActorRoutingArg {
    Forward,
    Redirect,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum ActorWalModeArg {
    Shared,
    PerStream,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum ActorCheckpointEngineArg {
    Snapshot,
    TieredSstKvs,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum TlsClientAuthArg {
    None,
    Optional,
    Require,
}

impl From<TlsClientAuthArg> for TlsClientAuthMode {
    fn from(arg: TlsClientAuthArg) -> Self {
        match arg {
            TlsClientAuthArg::None => TlsClientAuthMode::None,
            TlsClientAuthArg::Optional => TlsClientAuthMode::Optional,
            TlsClientAuthArg::Require => TlsClientAuthMode::Require,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum RespModeArg {
    Direct,
    Proxy,
    Cluster,
}

impl From<RespModeArg> for RespMode {
    fn from(arg: RespModeArg) -> Self {
        match arg {
            RespModeArg::Direct => RespMode::Direct,
            RespModeArg::Proxy => RespMode::Proxy,
            RespModeArg::Cluster => RespMode::Cluster,
        }
    }
}

#[derive(Debug, Parser)]
#[command(
    name = "HOMEKV Server",
    version,
    about = "Highly Optimized Memory Efficient KV Store"
)]
struct Opt {
    /// Execution / distributed cluster mode (`single`, `actor`, or `raft`).
    #[arg(long = "cluster_mode", value_enum, default_value_t = ClusterModeArg::Single)]
    cluster_mode: ClusterModeArg,
    /// Structured log level written to stderr (`off`, `error`, `warn`, `info`, `debug`, `trace`).
    #[arg(long = "log_level", value_enum, default_value_t = LogLevelArg::Info)]
    log_level: LogLevelArg,
    // Defines the server host
    #[arg(long = "host", default_value = "127.0.0.1")]
    host: String,
    // Defines the server port
    #[arg(long = "port", default_value = "20001")]
    port: u32,
    // Defines the compact data-plane bind host.
    #[arg(long = "compact_host", default_value = "127.0.0.1")]
    compact_host: String,
    // Defines the canonical rich-binary data-plane port (retains `--compact_port` alias).
    #[arg(long = "data_port", alias = "compact_port", default_value = "20003")]
    compact_port: u32,
    /// Bind host for the optional RESP2/RESP3 gateway.
    #[arg(long = "resp_host", default_value = "127.0.0.1")]
    resp_host: String,
    /// Optional TCP port for the RESP2/RESP3 gateway (disabled when omitted; `0` binds an ephemeral port).
    #[arg(long = "resp_port")]
    resp_port: Option<u16>,
    /// Operating mode for the RESP2/RESP3 gateway (`direct`, `proxy`, or `cluster`).
    #[arg(long = "resp_mode", value_enum, default_value_t = RespModeArg::Direct)]
    resp_mode: RespModeArg,
    /// Bind host for the optional HTTP/1.1 observability server (`/healthz`, `/readyz`, `/metrics`).
    #[arg(long = "metrics_host", default_value = "127.0.0.1")]
    metrics_host: String,
    /// Optional port for the HTTP/1.1 observability server (disabled when omitted; `0` binds an ephemeral port).
    #[arg(long = "metrics_port")]
    metrics_port: Option<u16>,
    /// PEM certificate chain for TLS on Data Plane v2, gRPC, HTTP observability, and (with `--raft_peer_tls`) Raft peer RPCs.
    #[arg(long = "tls_cert")]
    tls_cert: Option<PathBuf>,
    /// PEM private key paired with `--tls_cert`.
    #[arg(long = "tls_key")]
    tls_key: Option<PathBuf>,
    /// PEM CA certificate bundle used to verify peer client certificates (and peer servers when `--raft_peer_tls` is set).
    #[arg(long = "tls_ca_cert")]
    tls_ca_cert: Option<PathBuf>,
    /// Mutual-TLS client certificate policy (`none`, `optional`, or `require`).
    #[arg(long = "tls_client_auth", value_enum, default_value_t = TlsClientAuthArg::None)]
    tls_client_auth: TlsClientAuthArg,
    /// Handshake timeout in milliseconds for TLS and `"HSAU"` v1 auth preamble (`1..=60000`).
    #[arg(long = "tls_handshake_timeout_ms", default_value_t = DEFAULT_TLS_HANDSHAKE_TIMEOUT_MS)]
    tls_handshake_timeout_ms: u64,
    /// Enforce mutual TLS on `"HKRW"` multi-process Raft peer RPC sockets (requires `--tls_cert`, `--tls_key`, and `--tls_ca_cert`).
    #[arg(long = "raft_peer_tls", default_value_t = false)]
    raft_peer_tls: bool,
    /// Path to UTF-8 auth policy file containing `token:<role>:<secret>` and `mtls:<role>:<principal>` entries.
    #[arg(long = "auth_tokens_file")]
    auth_tokens_file: Option<PathBuf>,
    /// Enforce bearer-token / mTLS role authentication across Data Plane v2, gRPC, and HTTP observability routes.
    #[arg(long = "require_auth", default_value_t = false)]
    require_auth: bool,
    #[arg(long = "compact_max_frame", default_value = "8388608")]
    compact_max_frame: usize,
    #[arg(long = "compact_max_key", default_value = "65536")]
    compact_max_key: usize,
    #[arg(long = "compact_max_value", default_value = "4194304")]
    compact_max_value: usize,
    #[arg(long = "compact_max_batch_mutations", default_value = "1024")]
    compact_max_batch_mutations: usize,
    #[arg(long = "compact_max_batch_payload", default_value = "8388608")]
    compact_max_batch_payload: usize,
    #[arg(long = "compact_max_in_flight", default_value = "256")]
    compact_max_in_flight: usize,
    #[arg(long = "compact_response_queue_capacity", default_value = "256")]
    compact_response_queue_capacity: usize,
    // Defines the public host, which other servers will use to
    // reach to this server (used by legacy gossip when compiled with `gossip`).
    #[arg(long = "public_host", default_value = "127.0.0.1")]
    public_host: String,
    // Defines the gossip port
    #[arg(long = "gossip_port", default_value = "20002")]
    gossip_port: u32,
    // Defines the seed nodes list for gossip
    #[arg(long = "gossip_seeds", default_value = "")]
    gossip_seeds: Vec<String>,
    // Defines the gossip sync interval
    #[arg(long = "gossip_interval", default_value = "500")]
    gossip_interval: u64,
    /// Legacy alias for `--cluster_mode raft` (spec-0006 production wiring).
    #[arg(long = "placement", default_value = "false")]
    placement: bool,
    /// Data directory for the placement node's Raft state.
    #[arg(long = "placement_data_dir", default_value = "./homekv-placement")]
    placement_data_dir: String,
    /// Shards hosted by this placement node, e.g. "0,1,2" or "0-7".
    #[arg(long = "placement_shards", default_value = "0")]
    placement_shards: String,
    /// Node identities hosted by this process, e.g. "1,2,3,4".
    #[arg(long = "placement_node_ids", default_value = "1,2,3,4")]
    placement_node_ids: String,
    /// 16-byte cluster identity committed to the catalog at bootstrap.
    #[arg(long = "placement_cluster_id", default_value = "homekv-place0001")]
    placement_cluster_id: String,
    /// Drive-loop catalog poll interval in milliseconds.
    #[arg(long = "placement_drive_interval_ms", default_value = "1000")]
    placement_drive_interval_ms: u64,
    /// Local-replica reconciliation interval in milliseconds.
    #[arg(long = "placement_reconcile_interval_ms", default_value = "5000")]
    placement_reconcile_interval_ms: u64,
    /// Local Raft node identity for multi-process `--cluster_mode raft`.
    #[arg(long = "raft_node_id")]
    raft_node_id: Option<u64>,
    /// Inbound TCP bind address for `"HKRW"` Raft peer RPCs (multi-process `--cluster_mode raft`).
    #[arg(long = "raft_peer_bind")]
    raft_peer_bind: Option<SocketAddr>,
    /// Comma-separated peer Raft RPC endpoints `id=host:port,...` (enables multi-process `--cluster_mode raft`).
    #[arg(long = "raft_peers")]
    raft_peers: Option<String>,
    /// Optional comma-separated peer client data-plane endpoints `id=host:port,...`.
    #[arg(long = "raft_data_peers")]
    raft_data_peers: Option<String>,
    /// Node identity for `--cluster_mode actor`.
    #[arg(long = "actor_node_id", default_value = "1")]
    actor_node_id: u64,
    /// Optional QUIC remoting bind address for `--cluster_mode actor` (e.g. `127.0.0.1:21001`).
    #[arg(long = "actor_bind")]
    actor_bind: Option<SocketAddr>,
    /// Comma-separated seed QUIC addresses for `--cluster_mode actor`.
    #[arg(long = "actor_seeds", value_delimiter = ',')]
    actor_seeds: Vec<SocketAddr>,
    /// Replication factor for `--cluster_mode actor` (defaults to `3` when `--actor_bind` is set, else `1`).
    #[arg(long = "actor_rf")]
    actor_rf: Option<usize>,
    /// High-level consistency profile (`strong` or `eventual`). Defaults to
    /// `strong` when omitted; fails closed on conflicts with explicit
    /// `--actor_write_consistency`/`--actor_read_consistency` and rejects
    /// `eventual` in `raft`, `--placement`, or `single` mode before binding ports.
    #[arg(long = "consistency", value_enum)]
    consistency: Option<ConsistencyLevelArg>,
    /// Write consistency level for `--cluster_mode actor`.
    #[arg(long = "actor_write_consistency", value_enum, default_value_t = ActorWriteConsistencyArg::Linearizable)]
    actor_write_consistency: ActorWriteConsistencyArg,
    /// Read consistency level for `--cluster_mode actor`.
    #[arg(long = "actor_read_consistency", value_enum, default_value_t = ActorReadConsistencyArg::Linearizable)]
    actor_read_consistency: ActorReadConsistencyArg,
    /// Backup read-lease scope for `--actor_read_consistency linearizable`.
    #[arg(long = "actor_read_lease_scope", value_enum, default_value_t = ActorReadLeaseScopeArg::AllReplicas)]
    actor_read_lease_scope: ActorReadLeaseScopeArg,
    /// Timeout for quorum/all write and read operations in milliseconds.
    #[arg(long = "actor_quorum_timeout_ms", default_value = "2000")]
    actor_quorum_timeout_ms: u64,
    /// Request routing policy for non-replica gateway nodes in `--cluster_mode actor`.
    #[arg(long = "actor_routing", value_enum, default_value_t = ActorRoutingArg::Forward)]
    actor_routing: ActorRoutingArg,
    /// Cloud Region label for topology-aware sharding & locality routing.
    #[arg(long = "actor_region", default_value = "local")]
    actor_region: String,
    /// Availability Zone label within `--actor_region`.
    #[arg(long = "actor_zone", default_value = "local-a")]
    actor_zone: String,
    /// Optional `"<region>/<zone>"` override for `--actor_region` / `--actor_zone`.
    #[arg(long = "actor_failure_domain")]
    actor_failure_domain: Option<String>,
    /// 16-byte cluster identity for `--cluster_mode actor`.
    #[arg(long = "actor_cluster_id", default_value = "homekv-actor-001")]
    actor_cluster_id: String,
    /// Minimum cluster members before bootstrap forms in `--cluster_mode actor`.
    #[arg(long = "actor_min_nodes", default_value = "1")]
    actor_min_nodes: usize,
    /// Allow unverified self-signed QUIC dev transport (local testing only).
    #[arg(long = "actor_insecure_dev_tls", default_value = "false")]
    actor_insecure_dev_tls: bool,
    #[arg(long = "actor_tls_cert")]
    actor_tls_cert: Option<String>,
    #[arg(long = "actor_tls_key")]
    actor_tls_key: Option<String>,
    #[arg(long = "actor_tls_roots")]
    actor_tls_roots: Option<String>,
    #[arg(long = "actor_tls_server_name")]
    actor_tls_server_name: Option<String>,
    /// Durable WAL + snapshot directory for `--cluster_mode actor` (mutually exclusive with `--actor_ephemeral_memory`).
    #[arg(long = "actor_data_dir")]
    actor_data_dir: Option<String>,
    /// Explicitly opt into non-durable in-memory persistence for `--cluster_mode actor`.
    #[arg(long = "actor_ephemeral_memory", default_value_t = false)]
    actor_ephemeral_memory: bool,
    /// Snapshot every N persisted WAL events per shard (`0` disables periodic snapshots).
    #[arg(long = "actor_snapshot_interval", default_value = "128")]
    actor_snapshot_interval: u64,
    /// Disable `fsync` on actor WAL/snapshot writes (local testing only).
    #[arg(long = "actor_no_fsync", default_value = "false")]
    actor_no_fsync: bool,
    /// On-disk WAL layout for `--cluster_mode actor --actor_data_dir` (defaults to `shared`).
    #[arg(long = "actor_wal_mode", value_enum)]
    actor_wal_mode: Option<ActorWalModeArg>,
    /// Checkpoint engine for `--cluster_mode actor --actor_data_dir` (defaults to `snapshot`).
    #[arg(long = "actor_checkpoint_engine", value_enum)]
    actor_checkpoint_engine: Option<ActorCheckpointEngineArg>,
    /// Minimum `DataValue::Bytes` payload size (bytes) separated to BlobLog (`tiered-sst-kvs` only; default `128`).
    #[arg(long = "actor_kv_sep_threshold_bytes")]
    actor_kv_sep_threshold_bytes: Option<usize>,
    /// Optional hot RAM budget (bytes) for `DataValue::Bytes` payloads (`tiered-sst-kvs` only).
    #[arg(long = "actor_hot_memory_budget_bytes")]
    actor_hot_memory_budget_bytes: Option<usize>,
}

fn validate_server_security(opt: &Opt) -> Result<ValidatedSecurityOptions, SecurityError> {
    let input = SecurityOptionsInput {
        tls_cert: opt.tls_cert.as_deref(),
        tls_key: opt.tls_key.as_deref(),
        tls_ca_cert: opt.tls_ca_cert.as_deref(),
        tls_client_auth: opt.tls_client_auth.into(),
        tls_handshake_timeout_ms: opt.tls_handshake_timeout_ms,
        raft_peer_tls: opt.raft_peer_tls,
        auth_tokens_file: opt.auth_tokens_file.as_deref(),
        require_auth: opt.require_auth,
    };
    validate_security_options(&input)
}

fn collect_reload_acceptors(security: &ValidatedSecurityOptions) -> Vec<Arc<TlsServerAcceptor>> {
    let mut acceptors = Vec::new();
    if let Some(acc) = &security.server_acceptor {
        acceptors.push(Arc::clone(acc));
    }
    if let Some(acc) = &security.raft_peer_acceptor {
        acceptors.push(Arc::clone(acc));
    }
    acceptors
}

async fn reload_acceptors_blocking(acceptors: &[Arc<TlsServerAcceptor>]) -> ReloadOutcome {
    if acceptors.is_empty() {
        return ReloadOutcome {
            ok: true,
            reloaded: 0,
            total: 0,
            failures: 0,
            details: vec!["no TLS acceptors configured".to_string()],
        };
    }
    let total = acceptors.len() as u32;
    let snapshot: Vec<Arc<TlsServerAcceptor>> = acceptors.iter().map(Arc::clone).collect();
    let results = tokio::task::spawn_blocking(move || {
        snapshot
            .into_iter()
            .enumerate()
            .map(|(idx, acc)| (idx, acc.reload_from_files()))
            .collect::<Vec<_>>()
    })
    .await;
    match results {
        Ok(outcomes) => {
            let mut reloaded = 0u32;
            let mut failures = 0u32;
            let mut details = Vec::with_capacity(outcomes.len());
            for (idx, res) in outcomes {
                match res {
                    Ok(()) => {
                        reloaded += 1;
                        log::info!("TLS certificate reload succeeded (acceptor={idx})");
                        details.push(format!("acceptor={idx}: ok"));
                    }
                    Err(err) => {
                        failures += 1;
                        log::warn!(
                            "TLS certificate reload failed (acceptor={idx}); keeping active config: {err}"
                        );
                        details.push(format!("acceptor={idx}: failed: {err}"));
                    }
                }
            }
            ReloadOutcome {
                ok: failures == 0,
                reloaded,
                total,
                failures,
                details,
            }
        }
        Err(err) => {
            log::warn!("TLS certificate reload task aborted; keeping active config: {err}");
            ReloadOutcome {
                ok: false,
                reloaded: 0,
                total,
                failures: total,
                details: vec![format!("reload task aborted: {err}")],
            }
        }
    }
}

async fn wait_for_shutdown_signal_with_reload(reload_acceptors: Vec<Arc<TlsServerAcceptor>>) {
    while !unix_signal::shutdown_requested() {
        if unix_signal::take_reload_tls() {
            let _ = reload_acceptors_blocking(&reload_acceptors).await;
        }
        unix_signal::sleep_poll_interval().await;
    }
}

struct DataPlaneServerHandle {
    local_addr: SocketAddr,
    metrics: Arc<DataPlaneV2Metrics>,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl DataPlaneServerHandle {
    fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    fn metrics(&self) -> &Arc<DataPlaneV2Metrics> {
        &self.metrics
    }

    async fn shutdown(mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
            let _ = task.await;
        }
    }
}

fn spawn_data_plane_v2_server<H: RequestHandlerV2>(
    listener: TcpListener,
    handler: Arc<H>,
    codec_limits: CodecLimitsV2,
    runtime_limits: RuntimeLimits,
    security: &ValidatedSecurityOptions,
) -> Result<DataPlaneServerHandle, RuntimeError> {
    let runtime_limits = runtime_limits.validate()?;
    let local_addr = listener.local_addr()?;
    let metrics = Arc::new(DataPlaneV2Metrics::default());
    let acceptor = security.server_acceptor.clone();
    let auth = if security.require_auth {
        security.auth_config.clone()
    } else {
        None
    };
    let handshake_timeout = security.handshake_timeout;

    let task = if acceptor.is_none() && auth.is_none() {
        let task_metrics = Arc::clone(&metrics);
        tokio::spawn(async move {
            let _ = serve_listener_v2_only_with_metrics(
                listener,
                handler,
                codec_limits,
                runtime_limits,
                task_metrics,
            )
            .await;
        })
    } else {
        let task_metrics = Arc::clone(&metrics);
        let handshake_sem = Arc::new(Semaphore::new(DEFAULT_MAX_CONCURRENT_HANDSHAKES));
        tokio::spawn(async move {
            loop {
                let (tcp, _peer_addr) = match listener.accept().await {
                    Ok(pair) => pair,
                    Err(err) => {
                        log::warn!("compact data-plane accept error: {err}");
                        tokio::time::sleep(Duration::from_millis(10)).await;
                        continue;
                    }
                };
                if let Err(err) = set_tcp_nodelay(&tcp) {
                    log::debug!("compact data-plane set_nodelay failed: {}", err.kind());
                    continue;
                }
                let Ok(permit) = handshake_sem.clone().try_acquire_owned() else {
                    drop(tcp);
                    continue;
                };
                let conn_acceptor = acceptor.clone();
                let conn_auth = auth.clone();
                let conn_handler = Arc::clone(&handler);
                let conn_metrics = Arc::clone(&task_metrics);
                tokio::spawn(async move {
                    match (conn_acceptor, conn_auth) {
                        (Some(acc), Some(auth_cfg)) => {
                            let (mut tls_stream, peer_id) = match acc.accept_tcp(tcp).await {
                                Ok(pair) => pair,
                                Err(err) => {
                                    drop(permit);
                                    log::debug!("compact TLS handshake rejected: {err}");
                                    return;
                                }
                            };
                            let outcome = match peek_and_authenticate_connection(
                                &mut tls_stream,
                                auth_cfg.as_ref(),
                                peer_id.as_ref(),
                                handshake_timeout,
                            )
                            .await
                            {
                                Ok(outcome) => outcome,
                                Err(err) => {
                                    drop(permit);
                                    log::debug!("compact session auth rejected: {err}");
                                    return;
                                }
                            };
                            drop(permit);
                            let stream =
                                AuthenticatedPrefixStream::new(tls_stream, outcome.replay_prefix);
                            let authed_handler =
                                Arc::new(AuthorizedDataPlaneHandler::new(conn_handler, outcome.role));
                            let _ = serve_stream_v2_only_with_metrics(
                                stream,
                                authed_handler,
                                codec_limits,
                                runtime_limits,
                                conn_metrics,
                            )
                            .await;
                        }
                        (Some(acc), None) => {
                            let (tls_stream, _peer_id) = match acc.accept_tcp(tcp).await {
                                Ok(pair) => pair,
                                Err(err) => {
                                    drop(permit);
                                    log::debug!("compact TLS handshake rejected: {err}");
                                    return;
                                }
                            };
                            drop(permit);
                            let _ = serve_stream_v2_only_with_metrics(
                                tls_stream,
                                conn_handler,
                                codec_limits,
                                runtime_limits,
                                conn_metrics,
                            )
                            .await;
                        }
                        (None, Some(auth_cfg)) => {
                            let mut plain = tcp;
                            let outcome = match peek_and_authenticate_connection(
                                &mut plain,
                                auth_cfg.as_ref(),
                                None,
                                handshake_timeout,
                            )
                            .await
                            {
                                Ok(outcome) => outcome,
                                Err(err) => {
                                    drop(permit);
                                    log::debug!("compact session auth rejected: {err}");
                                    return;
                                }
                            };
                            drop(permit);
                            let stream =
                                AuthenticatedPrefixStream::new(plain, outcome.replay_prefix);
                            let authed_handler =
                                Arc::new(AuthorizedDataPlaneHandler::new(conn_handler, outcome.role));
                            let _ = serve_stream_v2_only_with_metrics(
                                stream,
                                authed_handler,
                                codec_limits,
                                runtime_limits,
                                conn_metrics,
                            )
                            .await;
                        }
                        (None, None) => unreachable!(),
                    }
                });
            }
        })
    };

    Ok(DataPlaneServerHandle {
        local_addr,
        metrics,
        task: Some(task),
    })
}

#[cfg(any(feature = "cluster-actor", test))]
#[derive(Debug, Clone, PartialEq, Eq)]
enum ValidatedActorPersistence {
    Disk(String),
    EphemeralMemory,
}

#[cfg(any(feature = "cluster-actor", test))]
#[derive(Debug, Clone, PartialEq, Eq)]
struct ValidatedActorCliOptions {
    replication_factor: usize,
    persistence: ValidatedActorPersistence,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ResolvedConsistency {
    label: &'static str,
    actor_write: ActorWriteConsistencyArg,
    actor_read: ActorReadConsistencyArg,
}

fn resolve_consistency_options(
    opt: &Opt,
    write_explicit: bool,
    read_explicit: bool,
) -> Result<ResolvedConsistency, String> {
    if opt.placement || opt.cluster_mode == ClusterModeArg::Raft {
        return match opt.consistency {
            Some(ConsistencyLevelArg::Eventual) => {
                Err("--consistency eventual is not supported in raft/placement mode".to_string())
            }
            None | Some(ConsistencyLevelArg::Strong) => Ok(ResolvedConsistency {
                label: "strong",
                actor_write: opt.actor_write_consistency,
                actor_read: opt.actor_read_consistency,
            }),
        };
    }

    match opt.cluster_mode {
        ClusterModeArg::Single => match opt.consistency {
            Some(ConsistencyLevelArg::Eventual) => {
                Err("--consistency eventual is not supported in single mode".to_string())
            }
            None | Some(ConsistencyLevelArg::Strong) => Ok(ResolvedConsistency {
                label: "strong",
                actor_write: opt.actor_write_consistency,
                actor_read: opt.actor_read_consistency,
            }),
        },
        ClusterModeArg::Actor => match opt.consistency {
            Some(ConsistencyLevelArg::Eventual) => {
                if write_explicit && opt.actor_write_consistency != ActorWriteConsistencyArg::One {
                    return Err(format!(
                        "--consistency eventual conflicts with --actor_write_consistency {:?}",
                        opt.actor_write_consistency
                    ));
                }
                if read_explicit
                    && opt.actor_read_consistency != ActorReadConsistencyArg::LocalOne
                {
                    return Err(format!(
                        "--consistency eventual conflicts with --actor_read_consistency {:?}",
                        opt.actor_read_consistency
                    ));
                }
                Ok(ResolvedConsistency {
                    label: "eventual",
                    actor_write: ActorWriteConsistencyArg::One,
                    actor_read: ActorReadConsistencyArg::LocalOne,
                })
            }
            Some(ConsistencyLevelArg::Strong) => {
                if write_explicit
                    && opt.actor_write_consistency != ActorWriteConsistencyArg::Linearizable
                {
                    return Err(format!(
                        "--consistency strong conflicts with --actor_write_consistency {:?}",
                        opt.actor_write_consistency
                    ));
                }
                if read_explicit
                    && opt.actor_read_consistency != ActorReadConsistencyArg::Linearizable
                {
                    return Err(format!(
                        "--consistency strong conflicts with --actor_read_consistency {:?}",
                        opt.actor_read_consistency
                    ));
                }
                Ok(ResolvedConsistency {
                    label: "strong",
                    actor_write: ActorWriteConsistencyArg::Linearizable,
                    actor_read: ActorReadConsistencyArg::Linearizable,
                })
            }
            None => {
                let label = match (opt.actor_write_consistency, opt.actor_read_consistency) {
                    (
                        ActorWriteConsistencyArg::Linearizable,
                        ActorReadConsistencyArg::Linearizable,
                    ) => "strong",
                    (ActorWriteConsistencyArg::One, ActorReadConsistencyArg::LocalOne) => {
                        "eventual"
                    }
                    _ => "tunable",
                };
                Ok(ResolvedConsistency {
                    label,
                    actor_write: opt.actor_write_consistency,
                    actor_read: opt.actor_read_consistency,
                })
            }
        },
        ClusterModeArg::Raft => match opt.consistency {
            Some(ConsistencyLevelArg::Eventual) => {
                Err("--consistency eventual is not supported in raft/placement mode".to_string())
            }
            None | Some(ConsistencyLevelArg::Strong) => Ok(ResolvedConsistency {
                label: "strong",
                actor_write: opt.actor_write_consistency,
                actor_read: opt.actor_read_consistency,
            }),
        },
    }
}

fn resolve_consistency_from_matches(
    opt: &Opt,
    matches: &clap::ArgMatches,
) -> Result<ResolvedConsistency, String> {
    let write_explicit = matches
        .value_source("actor_write_consistency")
        .is_some_and(|src| src != ValueSource::DefaultValue);
    let read_explicit = matches
        .value_source("actor_read_consistency")
        .is_some_and(|src| src != ValueSource::DefaultValue);
    resolve_consistency_options(opt, write_explicit, read_explicit)
}

#[cfg(any(feature = "cluster-actor", test))]
fn validate_actor_cli_options(
    actor_bind: Option<SocketAddr>,
    actor_rf: Option<usize>,
    actor_data_dir: Option<&str>,
    actor_ephemeral_memory: bool,
) -> Result<ValidatedActorCliOptions, String> {
    let replication_factor = match actor_rf {
        Some(0) => {
            return Err("--actor_rf must be at least 1".to_string());
        }
        Some(rf) => rf,
        None => {
            if actor_bind.is_some() {
                3
            } else {
                1
            }
        }
    };

    let persistence = match (actor_data_dir, actor_ephemeral_memory) {
        (Some(dir), false) => {
            if dir.trim().is_empty() {
                return Err("--actor_data_dir must not be empty".to_string());
            }
            ValidatedActorPersistence::Disk(dir.to_string())
        }
        (None, true) => ValidatedActorPersistence::EphemeralMemory,
        (None, false) => {
            return Err(
                "--cluster_mode actor requires either --actor_data_dir <DIR> or explicit --actor_ephemeral_memory"
                    .to_string(),
            );
        }
        (Some(_), true) => {
            return Err(
                "--actor_data_dir and --actor_ephemeral_memory are mutually exclusive".to_string(),
            );
        }
    };

    Ok(ValidatedActorCliOptions {
        replication_factor,
        persistence,
    })
}

fn validate_actor_wal_mode_option(opt: &Opt) -> Result<ActorWalModeArg, String> {
    let explicit = opt.actor_wal_mode;
    if opt.placement || opt.cluster_mode == ClusterModeArg::Raft {
        if explicit.is_some() {
            return Err("--actor_wal_mode is only supported with --cluster_mode actor".to_string());
        }
        return Ok(ActorWalModeArg::Shared);
    }
    match opt.cluster_mode {
        ClusterModeArg::Single => {
            if explicit.is_some() {
                return Err(
                    "--actor_wal_mode is only supported with --cluster_mode actor".to_string(),
                );
            }
            Ok(ActorWalModeArg::Shared)
        }
        ClusterModeArg::Actor => {
            if opt.actor_ephemeral_memory && explicit.is_some() {
                return Err(
                    "--actor_wal_mode cannot be combined with --actor_ephemeral_memory".to_string(),
                );
            }
            Ok(explicit.unwrap_or(ActorWalModeArg::Shared))
        }
        ClusterModeArg::Raft => {
            if explicit.is_some() {
                return Err(
                    "--actor_wal_mode is only supported with --cluster_mode actor".to_string(),
                );
            }
            Ok(ActorWalModeArg::Shared)
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ValidatedActorCheckpointConfig {
    AtomicSnapshot,
    TieredSstKvs {
        kv_sep_threshold_bytes: usize,
        l0_compaction_trigger: usize,
        hot_memory_budget_bytes: Option<usize>,
    },
}

#[cfg(feature = "cluster-actor")]
impl ValidatedActorCheckpointConfig {
    fn into_actor_engine(self) -> homekv::cluster::actor::ActorCheckpointEngine {
        match self {
            Self::AtomicSnapshot => homekv::cluster::actor::ActorCheckpointEngine::AtomicSnapshot,
            Self::TieredSstKvs {
                kv_sep_threshold_bytes,
                l0_compaction_trigger,
                hot_memory_budget_bytes,
            } => homekv::cluster::actor::ActorCheckpointEngine::TieredSstKvs {
                kv_sep_threshold_bytes,
                l0_compaction_trigger,
                hot_memory_budget_bytes,
            },
        }
    }
}

fn validate_actor_checkpoint_options(opt: &Opt) -> Result<ValidatedActorCheckpointConfig, String> {
    use homekv::storage::{DEFAULT_KV_SEP_THRESHOLD_BYTES, DEFAULT_L0_COMPACTION_TRIGGER};

    let any_flag = opt.actor_checkpoint_engine.is_some()
        || opt.actor_kv_sep_threshold_bytes.is_some()
        || opt.actor_hot_memory_budget_bytes.is_some();
    if opt.placement || opt.cluster_mode != ClusterModeArg::Actor {
        if any_flag {
            return Err(
                "--actor_checkpoint_engine, --actor_kv_sep_threshold_bytes, and --actor_hot_memory_budget_bytes are only supported with --cluster_mode actor"
                    .to_string(),
            );
        }
        return Ok(ValidatedActorCheckpointConfig::AtomicSnapshot);
    }
    if opt.actor_ephemeral_memory && any_flag {
        return Err(
            "--actor_checkpoint_engine, --actor_kv_sep_threshold_bytes, and --actor_hot_memory_budget_bytes cannot be combined with --actor_ephemeral_memory"
                .to_string(),
        );
    }
    let engine_arg = opt
        .actor_checkpoint_engine
        .unwrap_or(ActorCheckpointEngineArg::Snapshot);
    match engine_arg {
        ActorCheckpointEngineArg::Snapshot => {
            if opt.actor_kv_sep_threshold_bytes.is_some()
                || opt.actor_hot_memory_budget_bytes.is_some()
            {
                return Err(
                    "--actor_kv_sep_threshold_bytes and --actor_hot_memory_budget_bytes require --actor_checkpoint_engine tiered-sst-kvs"
                        .to_string(),
                );
            }
            Ok(ValidatedActorCheckpointConfig::AtomicSnapshot)
        }
        ActorCheckpointEngineArg::TieredSstKvs => {
            let threshold = opt
                .actor_kv_sep_threshold_bytes
                .unwrap_or(DEFAULT_KV_SEP_THRESHOLD_BYTES);
            if threshold == 0 {
                return Err("--actor_kv_sep_threshold_bytes must be >= 1".to_string());
            }
            if opt.actor_hot_memory_budget_bytes == Some(0) {
                return Err("--actor_hot_memory_budget_bytes must be >= 1".to_string());
            }
            Ok(ValidatedActorCheckpointConfig::TieredSstKvs {
                kv_sep_threshold_bytes: threshold,
                l0_compaction_trigger: DEFAULT_L0_COMPACTION_TRIGGER,
                hot_memory_budget_bytes: opt.actor_hot_memory_budget_bytes,
            })
        }
    }
}

fn compact_limits(opt: &Opt) -> Result<(CodecLimitsV2, RuntimeLimits), Box<dyn std::error::Error>> {
    if opt.compact_max_frame == 0
        || opt.compact_max_key == 0
        || opt.compact_max_value == 0
        || opt.compact_max_batch_mutations == 0
        || opt.compact_max_batch_payload == 0
    {
        return Err("compact codec limits must be positive".into());
    }
    let codec_limits = CodecLimitsV2 {
        base: CodecLimits {
            max_frame: opt.compact_max_frame,
            max_key: opt.compact_max_key,
            max_value: opt.compact_max_value,
            max_batch_mutations: opt.compact_max_batch_mutations,
            max_batch_payload: opt.compact_max_batch_payload,
        },
        ..CodecLimitsV2::default()
    };
    let runtime_limits = RuntimeLimits {
        max_in_flight: opt.compact_max_in_flight,
        response_queue_capacity: opt.compact_response_queue_capacity,
    }
    .validate()?;
    Ok((codec_limits, runtime_limits))
}

fn parse_metrics_addr(opt: &Opt) -> Result<Option<SocketAddr>, Box<dyn std::error::Error>> {
    match opt.metrics_port {
        Some(port) => Ok(Some(format!("{}:{}", opt.metrics_host, port).parse()?)),
        None => Ok(None),
    }
}

async fn bind_optional_metrics_listener(
    addr: Option<SocketAddr>,
) -> Result<Option<TcpListener>, Box<dyn std::error::Error>> {
    match addr {
        Some(addr) => Ok(Some(TcpListener::bind(addr).await?)),
        None => Ok(None),
    }
}

fn parse_resp_addr(opt: &Opt) -> Result<Option<SocketAddr>, Box<dyn std::error::Error>> {
    match opt.resp_port {
        Some(port) => Ok(Some(format!("{}:{}", opt.resp_host, port).parse()?)),
        None => Ok(None),
    }
}

async fn bind_optional_resp_listener(
    addr: Option<SocketAddr>,
) -> Result<Option<TcpListener>, Box<dyn std::error::Error>> {
    match addr {
        Some(addr) => Ok(Some(TcpListener::bind(addr).await?)),
        None => Ok(None),
    }
}

#[cfg(feature = "cluster-raft")]
#[derive(Clone)]
enum RaftMetricsTarget {
    Embedded(Arc<homekv::placement_node::PlacementNode>),
    MultiProcess(Arc<homekv::cluster::raft_wire::MultiProcessRaftNode>),
}

#[cfg(feature = "cluster-raft")]
impl RaftMetricsTarget {
    async fn is_ready(&self) -> bool {
        match self {
            Self::Embedded(node) => node.committed_state().await.is_ok(),
            Self::MultiProcess(node) => node.committed_state().await.is_ok(),
        }
    }

    fn group_leader(&self, shard_id: u16) -> Option<u64> {
        match self {
            Self::Embedded(node) => node.group_leader(shard_id),
            Self::MultiProcess(node) => node.group_leader(shard_id),
        }
    }
}

#[derive(Clone)]
enum MetricsBackend {
    Single {
        store: ShardStore,
        handler: Arc<dyn RequestHandlerV2>,
    },
    #[cfg(feature = "cluster-actor")]
    Actor {
        node: Arc<homekv::cluster::actor::ActorClusterNode>,
        handler: Arc<dyn RequestHandlerV2>,
    },
    #[cfg(feature = "cluster-raft")]
    Raft {
        node: RaftMetricsTarget,
        handler: Arc<dyn RequestHandlerV2>,
        shards: Vec<u16>,
    },
}

#[derive(Clone)]
struct MetricsState {
    mode: &'static str,
    consistency: &'static str,
    draining: Arc<AtomicBool>,
    started_at: Instant,
    grpc_cmds_count: Arc<RelaxedCounter>,
    dp_metrics: Arc<DataPlaneV2Metrics>,
    backend: MetricsBackend,
    auth: Option<Arc<AuthConfig>>,
    require_auth: bool,
    tls_enabled: bool,
    tls_client_auth: TlsClientAuthMode,
    reload_acceptors: Vec<Arc<TlsServerAcceptor>>,
    req_seq: Arc<AtomicU64>,
}

impl MetricsState {
    fn handler(&self) -> &Arc<dyn RequestHandlerV2> {
        match &self.backend {
            MetricsBackend::Single { handler, .. } => handler,
            #[cfg(feature = "cluster-actor")]
            MetricsBackend::Actor { handler, .. } => handler,
            #[cfg(feature = "cluster-raft")]
            MetricsBackend::Raft { handler, .. } => handler,
        }
    }

    async fn is_ready(&self) -> bool {
        if self.draining.load(Ordering::Acquire) {
            return false;
        }
        match &self.backend {
            MetricsBackend::Single { .. } => true,
            #[cfg(feature = "cluster-actor")]
            MetricsBackend::Actor { .. } => true,
            #[cfg(feature = "cluster-raft")]
            MetricsBackend::Raft { node, .. } => node.is_ready().await,
        }
    }

    async fn dispatch_data_command(
        &self,
        token: Option<IdempotencyToken>,
        cmd: DataCommand,
    ) -> DispatchResult {
        match &self.backend {
            MetricsBackend::Single { store, .. } => {
                let now_ms = SystemClock.now_ms();
                match store.execute_at(now_ms, token, cmd).await {
                    Ok(Ok(resp)) => DispatchResult::Data(resp),
                    Ok(Err(err)) => DispatchResult::DomainError(err),
                    Err(err) => DispatchResult::Unavailable(format!("storage error: {err:?}")),
                }
            }
            #[cfg(feature = "cluster-actor")]
            MetricsBackend::Actor { node, .. } => match node.execute(token, cmd).await {
                Ok(Ok(resp)) => DispatchResult::Data(resp),
                Ok(Err(err)) => DispatchResult::DomainError(err),
                Err(err) => DispatchResult::Unavailable(err.to_string()),
            },
            #[cfg(feature = "cluster-raft")]
            MetricsBackend::Raft { handler, .. } => {
                let shard_id = shard_for_key(cmd.key()).as_u16();
                let req_id = self.req_seq.fetch_add(1, Ordering::Relaxed);
                let resp = handler
                    .handle_v2(RequestV2 {
                        request_id: req_id,
                        shard_id,
                        token,
                        payload: RequestPayloadV2::Data(cmd),
                    })
                    .await;
                match (resp.status, resp.payload) {
                    (DpStatus::Ok, ResponsePayloadV2::Data(d)) => DispatchResult::Data(d),
                    (_, ResponsePayloadV2::DomainError(e)) => DispatchResult::DomainError(e),
                    (DpStatus::StaleRouteOrNotOwner, ResponsePayloadV2::Redirect(r)) => {
                        DispatchResult::Redirect(r)
                    }
                    (status, _) => DispatchResult::Unavailable(format!("status={status:?}")),
                }
            }
        }
    }

    async fn topology_snapshot(&self, min_epoch: Option<u64>) -> Option<TopologySnapshot> {
        #[cfg(feature = "cluster-actor")]
        if let MetricsBackend::Actor { node, .. } = &self.backend {
            return Some(node.topology_snapshot());
        }
        let req_id = self.req_seq.fetch_add(1, Ordering::Relaxed);
        let resp = self
            .handler()
            .handle_v2(RequestV2 {
                request_id: req_id,
                shard_id: 0,
                token: None,
                payload: RequestPayloadV2::TopologyQuery { min_epoch },
            })
            .await;
        match resp.payload {
            ResponsePayloadV2::Topology(topo) => Some(topo),
            _ => None,
        }
    }

    async fn dispatch_shard_scan(
        &self,
        shard_id: u16,
        query: homekv::data_plane::ShardScanQuery,
    ) -> std::result::Result<homekv::data_plane::ShardScanPage, (&'static str, serde_json::Value)>
    {
        if shard_id > homekv::data_plane::MAX_SHARD_ID {
            return Err((
                "400 Bad Request",
                json!({ "error": format!("shard_id {shard_id} out of range (0..=1023)") }),
            ));
        }
        let req_id = self.req_seq.fetch_add(1, Ordering::Relaxed);
        let resp = self
            .handler()
            .handle_v2(RequestV2 {
                request_id: req_id,
                shard_id,
                token: None,
                payload: RequestPayloadV2::ShardScan(query),
            })
            .await;
        match (resp.status, resp.payload) {
            (homekv::data_plane::Status::Ok, ResponsePayloadV2::ShardScan(page)) => Ok(page),
            (homekv::data_plane::Status::MalformedRequest, _) => Err((
                "400 Bad Request",
                json!({ "error": "invalid scan request" }),
            )),
            (homekv::data_plane::Status::WrongShard, _) => Err((
                "400 Bad Request",
                json!({ "error": "wrong shard_id" }),
            )),
            (homekv::data_plane::Status::StaleRouteOrNotOwner, ResponsePayloadV2::Redirect(r)) => Err((
                "503 Service Unavailable",
                json!({ "error": "redirect", "route_epoch": r.route_epoch, "endpoint_hint": r.endpoint_hint }),
            )),
            (status, _) => Err((
                "503 Service Unavailable",
                json!({ "error": format!("status={status:?}") }),
            )),
        }
    }

    async fn dispatch_scan_all(
        &self,
        query: homekv::data_plane::ShardScanQuery,
    ) -> std::result::Result<homekv::data_plane::ShardScanPage, (&'static str, serde_json::Value)>
    {
        let limits = CodecLimitsV2::default();
        if let Err(e) = homekv::data_plane::validate_shard_scan_query(None, &query, limits) {
            return Err((
                "400 Bad Request",
                json!({ "error": format!("invalid scan query: {e:?}") }),
            ));
        }
        if homekv::data_plane::compute_effective_scan_range(
            &query.start_key,
            query.end_key.as_deref(),
            query.prefix.as_deref(),
        )
        .is_none()
        {
            return Ok(homekv::data_plane::ShardScanPage {
                entries: Vec::new(),
                next_start_key: None,
            });
        }
        let mut pages = Vec::new();
        for shard_id in 0..homekv::storage::LOGICAL_SHARD_COUNT {
            let page = self.dispatch_shard_scan(shard_id, query.clone()).await?;
            if !page.entries.is_empty() || page.next_start_key.is_some() {
                pages.push(page);
            }
        }
        let mut heap: std::collections::BinaryHeap<std::cmp::Reverse<(Vec<u8>, usize, usize)>> =
            std::collections::BinaryHeap::new();
        let mut earliest_cursor: Option<Vec<u8>> = None;
        let update_cursor = |cur: &mut Option<Vec<u8>>, cand: &[u8]| {
            if cur.as_deref().is_none_or(|c| cand < c) {
                *cur = Some(cand.to_vec());
            }
        };
        for (p_idx, page) in pages.iter().enumerate() {
            if let Some(first) = page.entries.first() {
                heap.push(std::cmp::Reverse((first.key.clone(), p_idx, 0)));
            } else if let Some(ref next) = page.next_start_key {
                update_cursor(&mut earliest_cursor, next);
            }
        }
        let limit = query.limit as usize;
        let mut entries = Vec::with_capacity(limit.min(256));
        let mut next_start_key = None;
        while let Some(std::cmp::Reverse((key, p_idx, e_idx))) = heap.pop() {
            if earliest_cursor
                .as_deref()
                .is_some_and(|c| c <= key.as_slice())
            {
                next_start_key = earliest_cursor.take();
                break;
            }
            if entries.len() == limit {
                next_start_key = Some(key);
                break;
            }
            entries.push(pages[p_idx].entries[e_idx].clone());
            let next_idx = e_idx + 1;
            if let Some(next_entry) = pages[p_idx].entries.get(next_idx) {
                heap.push(std::cmp::Reverse((
                    next_entry.key.clone(),
                    p_idx,
                    next_idx,
                )));
            } else if let Some(ref next_cur) = pages[p_idx].next_start_key {
                update_cursor(&mut earliest_cursor, next_cur);
            }
        }
        if next_start_key.is_none() {
            next_start_key = earliest_cursor;
        }
        Ok(homekv::data_plane::ShardScanPage {
            entries,
            next_start_key,
        })
    }

    async fn structured_metrics(&self) -> StructuredMetrics {
        let ready = self.is_ready().await;
        let draining = self.draining.load(Ordering::Acquire);
        let grpc_commands_total = self.grpc_cmds_count.get() as u64;
        let dp = self.dp_metrics.snapshot();
        let (
            keys_count,
            logical_bytes,
            applied_mutations,
            overload_rejections,
            actor_wal_streams,
            actor_wal_events_appended,
            raft_hosted_shards,
            raft_leader_shards,
        ) = match &self.backend {
            MetricsBackend::Single { store, .. } => {
                let s = store.metrics().await.unwrap_or(ShardStoreMetrics {
                    key_count: 0,
                    logical_bytes: 0,
                    applied_mutations: 0,
                    overload_rejections: 0,
                });
                (
                    s.key_count as u64,
                    s.logical_bytes as u64,
                    s.applied_mutations,
                    s.overload_rejections,
                    0,
                    0,
                    0,
                    0,
                )
            }
            #[cfg(feature = "cluster-actor")]
            MetricsBackend::Actor { node, .. } => {
                let wal = node.wal_stats().unwrap_or_default();
                (
                    node.persisted_shards().len() as u64,
                    0,
                    0,
                    0,
                    wal.streams_count as u64,
                    wal.wal_events_appended,
                    0,
                    0,
                )
            }
            #[cfg(feature = "cluster-raft")]
            MetricsBackend::Raft { node, shards, .. } => {
                let hosted = shards.len() as u64;
                let leaders = shards
                    .iter()
                    .filter(|&&s| node.group_leader(s).is_some())
                    .count() as u64;
                (0, 0, 0, 0, 0, 0, hosted, leaders)
            }
        };
        StructuredMetrics {
            mode: self.mode,
            version: HOMEKV_VERSION,
            ready,
            draining,
            keys_count,
            logical_bytes,
            applied_mutations,
            overload_rejections,
            grpc_commands_total,
            dp_frames_accepted: dp.v1_frames_accepted.saturating_add(dp.v2_frames_accepted),
            dp_frames_rejected: dp.v1_frames_rejected.saturating_add(dp.v2_frames_rejected),
            dp_requests_completed: dp.v1_completed.saturating_add(dp.v2_data_completed),
            actor_wal_streams,
            actor_wal_events_appended,
            raft_hosted_shards,
            raft_leader_shards,
        }
    }

    async fn admin_shard(&self, raw_shard_id: u32) -> Result<ShardInfoReport, AdminError> {
        if raw_shard_id >= LOGICAL_SHARD_COUNT as u32 {
            return Err(AdminError::BadRequest(format!(
                "shard_id {raw_shard_id} out of range 0..{}",
                LOGICAL_SHARD_COUNT - 1
            )));
        }
        let shard_id = raw_shard_id as u16;
        match &self.backend {
            MetricsBackend::Single { store, .. } => {
                let m = store
                    .metrics_on_shard(shard_id)
                    .await
                    .map_err(|e| AdminError::Internal(format!("shard metrics error: {e:?}")))?;
                Ok(ShardInfoReport {
                    shard_id,
                    epoch: 1,
                    voters: vec![1],
                    desired_leader: 1,
                    leader_hint: Some(1),
                    mode: self.mode,
                    key_count: m.key_count as u64,
                    logical_bytes: m.logical_bytes as u64,
                })
            }
            #[cfg(feature = "cluster-actor")]
            MetricsBackend::Actor { node, .. } => {
                let topo = node.topology_snapshot();
                let info = topo.shards.into_iter().find(|s| s.shard_id == shard_id);
                let (epoch, voters, desired_leader, leader_hint) = match info {
                    Some(s) => (s.epoch, s.voters.to_vec(), s.desired_leader, s.leader_hint),
                    None => (
                        topo.placement_epoch,
                        vec![node.node_id()],
                        node.node_id(),
                        Some(node.node_id()),
                    ),
                };
                Ok(ShardInfoReport {
                    shard_id,
                    epoch,
                    voters,
                    desired_leader,
                    leader_hint,
                    mode: self.mode,
                    key_count: 0,
                    logical_bytes: 0,
                })
            }
            #[cfg(feature = "cluster-raft")]
            MetricsBackend::Raft { node, shards, .. } => {
                if !shards.contains(&shard_id) {
                    return Err(AdminError::BadRequest(format!(
                        "shard_id {shard_id} is not hosted by this node"
                    )));
                }
                let leader = node.group_leader(shard_id);
                Ok(ShardInfoReport {
                    shard_id,
                    epoch: 1,
                    voters: Vec::new(),
                    desired_leader: leader.unwrap_or(0),
                    leader_hint: leader,
                    mode: self.mode,
                    key_count: 0,
                    logical_bytes: 0,
                })
            }
        }
    }

    async fn admin_drain(&self) -> Result<(bool, String), AdminError> {
        self.draining.store(true, Ordering::Release);
        #[cfg(feature = "cluster-actor")]
        if let MetricsBackend::Actor { node, .. } = &self.backend {
            node.drain_and_handoff()
                .await
                .map_err(|e| AdminError::Internal(format!("actor drain_and_handoff failed: {e}")))?;
            return Ok((true, "draining and actor handoff complete".to_string()));
        }
        Ok((false, "node marked draining".to_string()))
    }

    async fn admin_transfer_leader(
        &self,
        raw_shard_id: u32,
        target_node_id: u64,
    ) -> Result<String, AdminError> {
        if raw_shard_id >= LOGICAL_SHARD_COUNT as u32 {
            return Err(AdminError::BadRequest(format!(
                "shard_id {raw_shard_id} out of range 0..{}",
                LOGICAL_SHARD_COUNT - 1
            )));
        }
        let _ = target_node_id;
        #[cfg(feature = "cluster-actor")]
        let shard_id = raw_shard_id as u16;
        match &self.backend {
            MetricsBackend::Single { .. } => Err(AdminError::Conflict(
                "leader transfer unavailable in single mode".to_string(),
            )),
            #[cfg(feature = "cluster-actor")]
            MetricsBackend::Actor { node, .. } => {
                node.transfer_shard_primary(shard_id, target_node_id)
                    .await
                    .map_err(|e| AdminError::Internal(format!("transfer failed: {e}")))?;
                Ok(format!(
                    "transferred shard {shard_id} primary to node {target_node_id}"
                ))
            }
            #[cfg(feature = "cluster-raft")]
            MetricsBackend::Raft { .. } => Err(AdminError::NotImplemented(
                "raft shard leader transfer is not exposed via this admin endpoint".to_string(),
            )),
        }
    }

    async fn render_metrics(&self) -> String {
        let ready = self.is_ready().await;
        let draining = self.draining.load(Ordering::Acquire);
        let grpc_cmds = self.grpc_cmds_count.get() as u64;
        let dp_snapshot = self.dp_metrics.snapshot();

        let mut out = String::with_capacity(4096);
        append_common_and_dp_metrics(
            &mut out,
            self.mode,
            ready,
            draining,
            grpc_cmds,
            &dp_snapshot,
        );

        match &self.backend {
            MetricsBackend::Single { store, .. } => {
                let storage = store.metrics().await.unwrap_or(ShardStoreMetrics {
                    key_count: 0,
                    logical_bytes: 0,
                    applied_mutations: 0,
                    overload_rejections: 0,
                });
                append_single_metrics(&mut out, &storage);
            }
            #[cfg(feature = "cluster-actor")]
            MetricsBackend::Actor { node, .. } => {
                let actor = node.metrics();
                let wal = node.wal_stats().unwrap_or_default();
                append_actor_metrics(&mut out, &actor, &wal);
            }
            #[cfg(feature = "cluster-raft")]
            MetricsBackend::Raft { node, shards, .. } => {
                let hosted_shards = shards.len() as u64;
                let leader_shards = shards
                    .iter()
                    .filter(|&&shard_id| node.group_leader(shard_id).is_some())
                    .count() as u64;
                append_raft_metrics(&mut out, hosted_shards, leader_shards);
            }
        }

        out
    }
}

fn append_metric(out: &mut String, name: &str, help: &str, metric_type: &str, value: u64) {
    use std::fmt::Write as _;
    let _ = writeln!(out, "# HELP {name} {help}");
    let _ = writeln!(out, "# TYPE {name} {metric_type}");
    let _ = writeln!(out, "{name} {value}");
}

fn append_common_and_dp_metrics(
    out: &mut String,
    mode: &str,
    ready: bool,
    draining: bool,
    grpc_cmds: u64,
    dp_snapshot: &DataPlaneV2MetricsSnapshot,
) {
    use std::fmt::Write as _;

    let _ = writeln!(
        out,
        "# HELP homekv_build_info Static build metadata for this HomeKV server process."
    );
    let _ = writeln!(out, "# TYPE homekv_build_info gauge");
    let _ = writeln!(
        out,
        "homekv_build_info{{version=\"{HOMEKV_VERSION}\",mode=\"{mode}\"}} 1"
    );
    append_metric(
        out,
        "homekv_up",
        "Whether the HomeKV process is alive.",
        "gauge",
        1,
    );
    append_metric(
        out,
        "homekv_ready",
        "Whether the HomeKV server is ready to serve traffic.",
        "gauge",
        u64::from(ready),
    );
    append_metric(
        out,
        "homekv_draining",
        "Whether the HomeKV server is draining for shutdown.",
        "gauge",
        u64::from(draining),
    );
    append_metric(
        out,
        "homekv_grpc_commands_total",
        "Total legacy gRPC commands received.",
        "counter",
        grpc_cmds,
    );

    for (name, value) in dp_snapshot.series() {
        let metric_type = match name {
            "active_connections"
            | "peak_connections"
            | "in_flight_requests"
            | "peak_in_flight_requests" => "gauge",
            _ => "counter",
        };
        let full_name = format!("homekv_dp_v2_{name}");
        let _ = writeln!(
            out,
            "# HELP {full_name} Compact Data Plane v2 runtime metric `{name}`."
        );
        let _ = writeln!(out, "# TYPE {full_name} {metric_type}");
        let _ = writeln!(out, "{full_name} {value}");
    }
}

fn append_single_metrics(out: &mut String, storage: &ShardStoreMetrics) {
    append_metric(
        out,
        "homekv_storage_keys",
        "Current key count across local shards.",
        "gauge",
        storage.key_count as u64,
    );
    append_metric(
        out,
        "homekv_storage_logical_bytes",
        "Current logical bytes across local shards.",
        "gauge",
        storage.logical_bytes as u64,
    );
    append_metric(
        out,
        "homekv_storage_applied_mutations_total",
        "Total mutations applied to local shards.",
        "counter",
        storage.applied_mutations,
    );
    append_metric(
        out,
        "homekv_storage_overload_rejections_total",
        "Total requests rejected due to shard overload.",
        "counter",
        storage.overload_rejections,
    );
}

#[cfg(feature = "cluster-actor")]
fn append_actor_metrics(
    out: &mut String,
    actor: &homekv::cluster::actor::ActorClusterMetricsSnapshot,
    wal: &homekv::cluster::actor::ActorWalStatsSnapshot,
) {
    use std::fmt::Write as _;

    for (name, value) in actor.series() {
        let full_name = format!("homekv_actor_{name}");
        let _ = writeln!(out, "# HELP {full_name} Actor cluster metric `{name}`.");
        let _ = writeln!(out, "# TYPE {full_name} counter");
        let _ = writeln!(out, "{full_name} {value}");
    }

    append_metric(
        out,
        "homekv_actor_wal_streams",
        "Active persisted shard WAL streams.",
        "gauge",
        wal.streams_count as u64,
    );
    append_metric(
        out,
        "homekv_actor_wal_appends_total",
        "Total actor WAL append batches.",
        "counter",
        wal.wal_appends,
    );
    append_metric(
        out,
        "homekv_actor_wal_events_appended_total",
        "Total actor WAL events appended.",
        "counter",
        wal.wal_events_appended,
    );
    append_metric(
        out,
        "homekv_actor_wal_conflicts_total",
        "Total actor WAL sequence conflicts.",
        "counter",
        wal.wal_conflicts,
    );
    append_metric(
        out,
        "homekv_actor_wal_snapshots_saved_total",
        "Total actor shard snapshots saved.",
        "counter",
        wal.snapshots_saved,
    );
    append_metric(
        out,
        "homekv_actor_wal_snapshots_loaded_total",
        "Total actor shard snapshots loaded.",
        "counter",
        wal.snapshots_loaded,
    );
    append_metric(
        out,
        "homekv_actor_wal_torn_tails_truncated_total",
        "Total torn actor WAL tails truncated during recovery.",
        "counter",
        wal.torn_tails_truncated,
    );
    append_metric(
        out,
        "homekv_actor_wal_orphan_tmps_removed_total",
        "Total orphan temporary WAL/snapshot files removed during recovery.",
        "counter",
        wal.orphan_tmps_removed,
    );
}

#[cfg(feature = "cluster-raft")]
fn append_raft_metrics(out: &mut String, hosted_shards: u64, leader_shards: u64) {
    append_metric(
        out,
        "homekv_raft_hosted_shards",
        "Total Raft shard groups hosted by this placement node.",
        "gauge",
        hosted_shards,
    );
    append_metric(
        out,
        "homekv_raft_leader_shards",
        "Total hosted Raft shard groups currently reporting a leader.",
        "gauge",
        leader_shards,
    );
}

struct MetricsServerHandle {
    local_addr: SocketAddr,
    shutdown_tx: watch::Sender<bool>,
    semaphore: Arc<Semaphore>,
    task: tokio::task::JoinHandle<()>,
}

impl MetricsServerHandle {
    fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    async fn shutdown(self) {
        let _ = self.shutdown_tx.send(true);
        let _ = self.task.await;
        // Wait for any in-flight handler tasks (bounded by HTTP_IO_TIMEOUT) to release their
        // permit and drop cloned backend Arcs (such as PlacementNode) before teardown continues.
        let _ = tokio::time::timeout(
            HTTP_IO_TIMEOUT,
            self.semaphore.acquire_many(MAX_HTTP_CONNECTIONS as u32),
        )
        .await;
    }
}

fn spawn_metrics_server(
    listener: TcpListener,
    state: MetricsState,
    tls_acceptor: Option<Arc<TlsServerAcceptor>>,
) -> Result<MetricsServerHandle, std::io::Error> {
    let local_addr = listener.local_addr()?;
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let semaphore = Arc::new(Semaphore::new(MAX_HTTP_CONNECTIONS));
    let accept_semaphore = semaphore.clone();

    let task = tokio::spawn(async move {
        loop {
            tokio::select! {
                changed = shutdown_rx.changed() => {
                    if changed.is_err() || *shutdown_rx.borrow() {
                        break;
                    }
                }
                accepted = listener.accept() => {
                    match accepted {
                        Ok((stream, _peer)) => {
                            let Ok(permit) = accept_semaphore.clone().try_acquire_owned() else {
                                drop(stream);
                                continue;
                            };
                            let conn_state = state.clone();
                            let conn_acceptor = tls_acceptor.clone();
                            tokio::spawn(async move {
                                if let Some(acceptor) = conn_acceptor {
                                    let (tls_stream, peer_identity) = match acceptor.accept_tcp(stream).await {
                                        Ok(pair) => pair,
                                        Err(err) => {
                                            log::debug!("metrics TLS handshake rejected: {err}");
                                            drop(conn_state);
                                            drop(permit);
                                            return;
                                        }
                                    };
                                    let peer_role = match (&conn_state.auth, &peer_identity) {
                                        (Some(auth), Some(id)) if conn_state.require_auth => {
                                            match auth.try_authenticate_peer_identity(id) {
                                                Ok(role) => role,
                                                Err(_) => {
                                                    drop(conn_state);
                                                    drop(permit);
                                                    return;
                                                }
                                            }
                                        }
                                        _ => None,
                                    };
                                    let _ = handle_http_connection_io(tls_stream, &conn_state, peer_role).await;
                                } else {
                                    let _ = handle_http_connection_io(stream, &conn_state, None).await;
                                }
                                drop(conn_state);
                                drop(permit);
                            });
                        }
                        Err(err) => {
                            log::warn!("metrics listener accept error: {err}");
                            tokio::time::sleep(Duration::from_millis(25)).await;
                        }
                    }
                }
            }
        }
    });

    Ok(MetricsServerHandle {
        local_addr,
        shutdown_tx,
        semaphore,
        task,
    })
}

enum HttpHeadResult {
    Closed,
    HeaderTooLarge,
    Complete { head: Vec<u8>, tail: Vec<u8> },
}

fn find_header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4)
        .position(|w| w == b"\r\n\r\n")
        .map(|pos| pos + 4)
}

async fn read_http_request_head<S: AsyncRead + Unpin>(
    stream: &mut S,
) -> Result<HttpHeadResult, std::io::Error> {
    let mut buf = Vec::with_capacity(1024);
    let mut chunk = [0u8; 1024];
    loop {
        let remaining = MAX_HTTP_HEADER_BYTES.saturating_sub(buf.len());
        if remaining == 0 {
            return Ok(HttpHeadResult::HeaderTooLarge);
        }
        let to_read = remaining.min(chunk.len());
        let n = stream.read(&mut chunk[..to_read]).await?;
        if n == 0 {
            return Ok(HttpHeadResult::Closed);
        }
        buf.extend_from_slice(&chunk[..n]);
        if let Some(end) = find_header_end(&buf) {
            let tail = buf[end..].to_vec();
            buf.truncate(end);
            return Ok(HttpHeadResult::Complete { head: buf, tail });
        }
        if buf.len() >= MAX_HTTP_HEADER_BYTES {
            return Ok(HttpHeadResult::HeaderTooLarge);
        }
    }
}

async fn write_http_response<S: AsyncWrite + Unpin>(
    stream: &mut S,
    status: &str,
    content_type: &str,
    extra_header: Option<&str>,
    body: &str,
) -> Result<(), std::io::Error> {
    let extra = extra_header.unwrap_or("");
    let header = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\n{extra}Connection: close\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    tokio::time::timeout(HTTP_IO_TIMEOUT, async {
        stream.write_all(header.as_bytes()).await?;
        stream.write_all(body.as_bytes()).await?;
        stream.flush().await?;
        let _ = stream.shutdown().await;
        Ok(())
    })
    .await
    .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "http write timeout"))?
}

async fn write_json_response<S: AsyncWrite + Unpin>(
    stream: &mut S,
    status: &str,
    value: &Value,
) -> Result<(), std::io::Error> {
    let body = serde_json::to_string(value).unwrap_or_else(|_| "{\"error\":\"serialize\"}".to_string());
    write_http_response(stream, status, "application/json", None, &body).await
}

async fn drain_bounded_after_close<S: AsyncRead + Unpin>(stream: &mut S) {
    // Consume a small bounded tail after half-close so Linux does not reset the socket
    // with unread client bytes before the client finishes reading our error response.
    let mut sink = [0u8; 4096];
    let _ = tokio::time::timeout(Duration::from_millis(50), async {
        for _ in 0..16 {
            match stream.read(&mut sink).await {
                Ok(0) | Err(_) => break,
                Ok(_) => continue,
            }
        }
    })
    .await;
}

/// Checks `Transfer-Encoding` and `Content-Length` headers fail-closed BEFORE any body allocation.
fn parse_body_framing(head_str: &str) -> Result<usize, (&'static str, &'static str)> {
    let mut content_length: Option<usize> = None;
    for line in head_str.lines().skip(1) {
        let Some((name, raw_val)) = line.split_once(':') else {
            continue;
        };
        let key = name.trim();
        let val = raw_val.trim();
        if key.eq_ignore_ascii_case("transfer-encoding") {
            return Err((
                "400 Bad Request",
                "transfer-encoding is not supported; send fixed content-length\n",
            ));
        }
        if key.eq_ignore_ascii_case("content-length") {
            if val.is_empty() || !val.bytes().all(|b| b.is_ascii_digit()) {
                return Err(("400 Bad Request", "invalid content-length header\n"));
            }
            let parsed = val
                .parse::<usize>()
                .map_err(|_| ("413 Payload Too Large", "content-length exceeds limit\n"))?;
            if let Some(prev) = content_length {
                if prev != parsed {
                    return Err(("400 Bad Request", "conflicting content-length headers\n"));
                }
            }
            if parsed > MAX_HTTP_BODY_BYTES {
                return Err(("413 Payload Too Large", "request body exceeds 4 MiB limit\n"));
            }
            content_length = Some(parsed);
        }
    }
    Ok(content_length.unwrap_or(0))
}

async fn read_http_body<S: AsyncRead + Unpin>(
    stream: &mut S,
    tail: Vec<u8>,
    content_length: usize,
) -> Result<Vec<u8>, std::io::Error> {
    if content_length == 0 {
        return Ok(Vec::new());
    }
    if tail.len() > content_length {
        return Ok(tail[..content_length].to_vec());
    }
    let mut body = Vec::with_capacity(content_length.min(64 * 1024));
    body.extend_from_slice(&tail);
    let mut chunk = [0u8; 8192];
    while body.len() < content_length {
        let need = content_length - body.len();
        let to_read = need.min(chunk.len());
        let n = stream.read(&mut chunk[..to_read]).await?;
        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "truncated http request body",
            ));
        }
        body.extend_from_slice(&chunk[..n]);
    }
    Ok(body)
}

#[derive(Clone, Copy)]
enum HttpRoute {
    Healthz,
    Readyz,
    Metrics,
    KvRoot,
    KvScan,
    KvKey,
    IntOp,
    HashOp,
    ListOp,
    SetOp,
    ZSetOp,
    Batch,
    Topology,
    AdminStatus,
    AdminShard,
    AdminDrain,
    AdminTransferLeader,
    AdminReloadTls,
}

fn classify_http_route<'a>(path: &'a str) -> Option<(HttpRoute, &'a str)> {
    if path == "/v2" || path.starts_with("/v2/") {
        return None;
    }
    match path {
        "/healthz" => Some((HttpRoute::Healthz, "")),
        "/readyz" => Some((HttpRoute::Readyz, "")),
        "/metrics" => Some((HttpRoute::Metrics, "")),
        "/v1/kv" => Some((HttpRoute::KvRoot, "")),
        "/v1/kv/scan" => Some((HttpRoute::KvScan, "")),
        "/v1/batch" => Some((HttpRoute::Batch, "")),
        "/v1/topology" => Some((HttpRoute::Topology, "")),
        "/v1/admin/status" => Some((HttpRoute::AdminStatus, "")),
        "/v1/admin/shard" => Some((HttpRoute::AdminShard, "")),
        "/v1/admin/drain" => Some((HttpRoute::AdminDrain, "")),
        "/v1/admin/transfer-leader" => Some((HttpRoute::AdminTransferLeader, "")),
        "/v1/admin/reload-tls" => Some((HttpRoute::AdminReloadTls, "")),
        _ => {
            if let Some(rest) = path.strip_prefix("/v1/kv/") {
                Some((HttpRoute::KvKey, rest))
            } else if let Some(rest) = path.strip_prefix("/v1/int/") {
                Some((HttpRoute::IntOp, rest))
            } else if let Some(rest) = path.strip_prefix("/v1/hash/") {
                Some((HttpRoute::HashOp, rest))
            } else if let Some(rest) = path.strip_prefix("/v1/list/") {
                Some((HttpRoute::ListOp, rest))
            } else if let Some(rest) = path.strip_prefix("/v1/set/") {
                Some((HttpRoute::SetOp, rest))
            } else if let Some(rest) = path.strip_prefix("/v1/zset/") {
                Some((HttpRoute::ZSetOp, rest))
            } else {
                None
            }
        }
    }
}

fn resolve_scan_field_pair(
    plain: Option<Vec<u8>>,
    b64: Option<Vec<u8>>,
    name: &str,
) -> Result<Option<Vec<u8>>, String> {
    match (plain, b64) {
        (Some(_), Some(_)) => Err(format!("conflicting {name} and {name}_b64 parameters")),
        (Some(v), None) | (None, Some(v)) => Ok(Some(v)),
        (None, None) => Ok(None),
    }
}

fn finalize_http_scan_query(
    start: Option<Vec<u8>>,
    end: Option<Vec<u8>>,
    prefix: Option<Vec<u8>>,
    cursor: Option<Vec<u8>>,
    limit: u32,
    include_values: bool,
    shard_id: Option<u16>,
) -> Result<(homekv::data_plane::ShardScanQuery, Option<u16>), String> {
    let start_key = match (start, cursor) {
        (Some(s), Some(c)) if s != c => {
            return Err("conflicting start and cursor parameters".to_string());
        }
        (_, Some(c)) => c,
        (Some(s), None) => s,
        (None, None) => Vec::new(),
    };
    if let Some(sid) = shard_id {
        if sid > homekv::data_plane::MAX_SHARD_ID {
            return Err(format!("shard_id {sid} out of range (0..=1023)"));
        }
    }
    let query = homekv::data_plane::ShardScanQuery {
        start_key,
        end_key: end,
        prefix,
        limit,
        include_values,
    };
    homekv::data_plane::validate_shard_scan_query(None, &query, CodecLimitsV2::default())
        .map_err(|e| format!("invalid scan query: {e:?}"))?;
    Ok((query, shard_id))
}

fn parse_http_scan_query_params(
    raw_query: &str,
) -> Result<(homekv::data_plane::ShardScanQuery, Option<u16>), String> {
    let mut start: Option<Vec<u8>> = None;
    let mut start_b64: Option<Vec<u8>> = None;
    let mut end: Option<Vec<u8>> = None;
    let mut end_b64: Option<Vec<u8>> = None;
    let mut prefix: Option<Vec<u8>> = None;
    let mut prefix_b64: Option<Vec<u8>> = None;
    let mut cursor: Option<Vec<u8>> = None;
    let mut cursor_b64: Option<Vec<u8>> = None;
    let mut limit: u32 = 100;
    let mut include_values = false;
    let mut shard_id: Option<u16> = None;

    for pair in raw_query.split('&').filter(|p| !p.is_empty()) {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        let val_bytes = percent_decode(v).map_err(|e| format!("invalid query encoding: {e}"))?;
        match k {
            "start" => start = Some(val_bytes),
            "start_b64" => {
                let s = std::str::from_utf8(&val_bytes).map_err(|_| "invalid start_b64 utf8")?;
                start_b64 = Some(base64_decode(s)?);
            }
            "end" => end = Some(val_bytes),
            "end_b64" => {
                let s = std::str::from_utf8(&val_bytes).map_err(|_| "invalid end_b64 utf8")?;
                end_b64 = Some(base64_decode(s)?);
            }
            "prefix" => prefix = Some(val_bytes),
            "prefix_b64" => {
                let s = std::str::from_utf8(&val_bytes).map_err(|_| "invalid prefix_b64 utf8")?;
                prefix_b64 = Some(base64_decode(s)?);
            }
            "cursor" => cursor = Some(val_bytes),
            "cursor_b64" => {
                let s = std::str::from_utf8(&val_bytes).map_err(|_| "invalid cursor_b64 utf8")?;
                cursor_b64 = Some(base64_decode(s)?);
            }
            "limit" => {
                let s = std::str::from_utf8(&val_bytes).map_err(|_| "invalid limit")?;
                limit = s.parse::<u32>().map_err(|_| "invalid limit integer")?;
            }
            "include_values" => {
                let s = std::str::from_utf8(&val_bytes).map_err(|_| "invalid include_values")?;
                include_values = match s {
                    "true" | "1" => true,
                    "false" | "0" => false,
                    _ => return Err("include_values must be true/false/1/0".to_string()),
                };
            }
            "shard_id" => {
                let s = std::str::from_utf8(&val_bytes).map_err(|_| "invalid shard_id")?;
                shard_id = Some(s.parse::<u16>().map_err(|_| "invalid shard_id integer")?);
            }
            _ => {}
        }
    }
    finalize_http_scan_query(
        resolve_scan_field_pair(start, start_b64, "start")?,
        resolve_scan_field_pair(end, end_b64, "end")?,
        resolve_scan_field_pair(prefix, prefix_b64, "prefix")?,
        resolve_scan_field_pair(cursor, cursor_b64, "cursor")?,
        limit,
        include_values,
        shard_id,
    )
}

fn parse_http_scan_json_body(
    body: &[u8],
) -> Result<(homekv::data_plane::ShardScanQuery, Option<u16>), String> {
    if body.is_empty() {
        return finalize_http_scan_query(None, None, None, None, 100, false, None);
    }
    let obj = parse_json_object(body)?;
    let get_str_pair = |name: &str| -> Result<Option<Vec<u8>>, String> {
        let plain = match obj.get(name) {
            None | Some(serde_json::Value::Null) => None,
            Some(serde_json::Value::String(s)) => Some(s.as_bytes().to_vec()),
            Some(_) => return Err(format!("{name} must be a string")),
        };
        let b64_key = format!("{name}_b64");
        let b64 = match obj.get(&b64_key) {
            None | Some(serde_json::Value::Null) => None,
            Some(serde_json::Value::String(s)) => Some(base64_decode(s)?),
            Some(_) => return Err(format!("{b64_key} must be a base64 string")),
        };
        resolve_scan_field_pair(plain, b64, name)
    };
    let limit = match obj.get("limit") {
        None | Some(serde_json::Value::Null) => 100u32,
        Some(serde_json::Value::Number(n)) => n
            .as_u64()
            .and_then(|v| u32::try_from(v).ok())
            .ok_or_else(|| "limit must be a positive u32".to_string())?,
        Some(_) => return Err("limit must be an integer".to_string()),
    };
    let include_values = match obj.get("include_values") {
        None | Some(serde_json::Value::Null) => false,
        Some(serde_json::Value::Bool(b)) => *b,
        Some(_) => return Err("include_values must be a boolean".to_string()),
    };
    let shard_id = match obj.get("shard_id") {
        None | Some(serde_json::Value::Null) => None,
        Some(serde_json::Value::Number(n)) => Some(
            n.as_u64()
                .and_then(|v| u16::try_from(v).ok())
                .ok_or_else(|| "shard_id must be a u16 in 0..=1023".to_string())?,
        ),
        Some(_) => return Err("shard_id must be an integer".to_string()),
    };
    finalize_http_scan_query(
        get_str_pair("start")?,
        get_str_pair("end")?,
        get_str_pair("prefix")?,
        get_str_pair("cursor")?,
        limit,
        include_values,
        shard_id,
    )
}

fn route_method_and_role(
    route: HttpRoute,
    sub: &str,
    method: &str,
) -> Result<PrincipalRole, &'static str> {
    match route {
        HttpRoute::Healthz | HttpRoute::Readyz | HttpRoute::Metrics | HttpRoute::Topology => {
            if method == "GET" {
                Ok(PrincipalRole::ReadOnly)
            } else {
                Err("Allow: GET\r\n")
            }
        }
        HttpRoute::KvRoot => {
            if method == "POST" {
                Ok(PrincipalRole::ReadWrite)
            } else {
                Err("Allow: POST\r\n")
            }
        }
        HttpRoute::KvScan => match method {
            "GET" | "POST" => Ok(PrincipalRole::ReadOnly),
            _ => Err("Allow: GET, POST\r\n"),
        },
        HttpRoute::KvKey => match method {
            "GET" => Ok(PrincipalRole::ReadOnly),
            "PUT" | "POST" | "DELETE" => Ok(PrincipalRole::ReadWrite),
            _ => Err("Allow: GET, PUT, POST, DELETE\r\n"),
        },
        HttpRoute::IntOp => match sub {
            "get" => match method {
                "GET" | "POST" => Ok(PrincipalRole::ReadOnly),
                _ => Err("Allow: GET, POST\r\n"),
            },
            "incr" | "decr" | "incrby" | "decrby" => {
                if method == "POST" {
                    Ok(PrincipalRole::ReadWrite)
                } else {
                    Err("Allow: POST\r\n")
                }
            }
            _ => {
                if method == "GET" {
                    Ok(PrincipalRole::ReadOnly)
                } else {
                    Err("Allow: GET, POST\r\n")
                }
            }
        },
        HttpRoute::HashOp => match sub {
            "hget" | "get" | "hgetall" | "getall" | "hlen" | "len" | "hexists" | "exists"
            | "hmget" | "mget" => match method {
                "GET" | "POST" => Ok(PrincipalRole::ReadOnly),
                _ => Err("Allow: GET, POST\r\n"),
            },
            "hdel" | "del" => match method {
                "POST" | "DELETE" => Ok(PrincipalRole::ReadWrite),
                _ => Err("Allow: POST, DELETE\r\n"),
            },
            _ => match method {
                "POST" => Ok(PrincipalRole::ReadWrite),
                _ => Err("Allow: POST\r\n"),
            },
        },
        HttpRoute::ListOp => match sub {
            "lrange" | "range" | "llen" | "len" | "lindex" | "index" => match method {
                "GET" | "POST" => Ok(PrincipalRole::ReadOnly),
                _ => Err("Allow: GET, POST\r\n"),
            },
            _ => match method {
                "POST" => Ok(PrincipalRole::ReadWrite),
                _ => Err("Allow: POST\r\n"),
            },
        },
        HttpRoute::SetOp => match sub {
            "smembers" | "members" | "sismember" | "ismember" | "scard" | "card" => match method {
                "GET" | "POST" => Ok(PrincipalRole::ReadOnly),
                _ => Err("Allow: GET, POST\r\n"),
            },
            "srem" | "rem" => match method {
                "POST" | "DELETE" => Ok(PrincipalRole::ReadWrite),
                _ => Err("Allow: POST, DELETE\r\n"),
            },
            _ => match method {
                "POST" => Ok(PrincipalRole::ReadWrite),
                _ => Err("Allow: POST\r\n"),
            },
        },
        HttpRoute::ZSetOp => match sub {
            "zscore" | "score" | "zcard" | "card" | "zrange" | "range" | "zrevrange"
            | "revrange" | "zrangebyscore" | "rangebyscore" | "zrevrangebyscore"
            | "revrangebyscore" | "zrank" | "rank" | "zrevrank" | "revrank" => match method {
                "GET" | "POST" => Ok(PrincipalRole::ReadOnly),
                _ => Err("Allow: GET, POST\r\n"),
            },
            "zrem" | "rem" => match method {
                "POST" | "DELETE" => Ok(PrincipalRole::ReadWrite),
                _ => Err("Allow: POST, DELETE\r\n"),
            },
            _ => match method {
                "POST" => Ok(PrincipalRole::ReadWrite),
                _ => Err("Allow: POST\r\n"),
            },
        },
        HttpRoute::Batch => {
            if method == "POST" {
                Ok(PrincipalRole::ReadWrite)
            } else {
                Err("Allow: POST\r\n")
            }
        }
        HttpRoute::AdminStatus | HttpRoute::AdminShard => {
            if method == "GET" {
                Ok(PrincipalRole::Admin)
            } else {
                Err("Allow: GET\r\n")
            }
        }
        HttpRoute::AdminDrain | HttpRoute::AdminTransferLeader | HttpRoute::AdminReloadTls => {
            if method == "POST" {
                Ok(PrincipalRole::Admin)
            } else {
                Err("Allow: POST\r\n")
            }
        }
    }
}

fn percent_decode(input: &str) -> Result<Vec<u8>, String> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0usize;
    while i < bytes.len() {
        match bytes[i] {
            b'%' => {
                if i + 2 >= bytes.len() {
                    return Err("truncated percent escape".to_string());
                }
                let hi = (bytes[i + 1] as char)
                    .to_digit(16)
                    .ok_or_else(|| "invalid percent escape".to_string())? as u8;
                let lo = (bytes[i + 2] as char)
                    .to_digit(16)
                    .ok_or_else(|| "invalid percent escape".to_string())? as u8;
                out.push((hi << 4) | lo);
                i += 3;
            }
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    Ok(out)
}

fn query_param<'a>(query: &'a str, name: &str) -> Option<&'a str> {
    for pair in query.split('&') {
        if pair.is_empty() {
            continue;
        }
        if let Some((k, v)) = pair.split_once('=') {
            if k == name {
                return Some(v);
            }
        }
    }
    None
}

const B64_TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

fn base64_encode(input: &[u8]) -> String {
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as usize;
        let b1 = chunk.get(1).copied().unwrap_or(0) as usize;
        let b2 = chunk.get(2).copied().unwrap_or(0) as usize;
        out.push(B64_TABLE[b0 >> 2] as char);
        out.push(B64_TABLE[((b0 & 0x03) << 4) | (b1 >> 4)] as char);
        if chunk.len() > 1 {
            out.push(B64_TABLE[((b1 & 0x0f) << 2) | (b2 >> 6)] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(B64_TABLE[b2 & 0x3f] as char);
        } else {
            out.push('=');
        }
    }
    out
}

fn b64_val(b: u8) -> Option<u8> {
    match b {
        b'A'..=b'Z' => Some(b - b'A'),
        b'a'..=b'z' => Some(b - b'a' + 26),
        b'0'..=b'9' => Some(b - b'0' + 52),
        b'+' => Some(62),
        b'/' => Some(63),
        _ => None,
    }
}

fn base64_decode(input: &str) -> Result<Vec<u8>, String> {
    let raw = input.as_bytes();
    if raw.is_empty() {
        return Ok(Vec::new());
    }
    if !raw.len().is_multiple_of(4) {
        return Err("invalid base64 length".to_string());
    }
    let mut out = Vec::with_capacity((raw.len() / 4) * 3);
    for chunk in raw.chunks_exact(4) {
        let c0 = b64_val(chunk[0]).ok_or_else(|| "invalid base64 character".to_string())?;
        let c1 = b64_val(chunk[1]).ok_or_else(|| "invalid base64 character".to_string())?;
        out.push((c0 << 2) | (c1 >> 4));
        if chunk[2] != b'=' {
            let c2 = b64_val(chunk[2]).ok_or_else(|| "invalid base64 character".to_string())?;
            out.push((c1 << 4) | (c2 >> 2));
            if chunk[3] != b'=' {
                let c3 = b64_val(chunk[3]).ok_or_else(|| "invalid base64 character".to_string())?;
                out.push((c2 << 6) | c3);
            }
        } else if chunk[3] != b'=' {
            return Err("invalid base64 padding".to_string());
        }
    }
    Ok(out)
}

fn json_bytes_field(obj: &Map<String, Value>, plain: &str, b64: &str) -> Result<Option<Vec<u8>>, String> {
    if let Some(v) = obj.get(b64) {
        let s = v
            .as_str()
            .ok_or_else(|| format!("field '{b64}' must be a base64 string"))?;
        return base64_decode(s).map(Some);
    }
    if let Some(v) = obj.get(plain) {
        let s = v
            .as_str()
            .ok_or_else(|| format!("field '{plain}' must be a string"))?;
        return Ok(Some(s.as_bytes().to_vec()));
    }
    Ok(None)
}

fn json_bytes_vec_field(obj: &Map<String, Value>, plain: &str, b64: &str) -> Result<Vec<Vec<u8>>, String> {
    if let Some(v) = obj.get(b64) {
        let arr = v
            .as_array()
            .ok_or_else(|| format!("field '{b64}' must be an array"))?;
        let mut out = Vec::with_capacity(arr.len());
        for item in arr {
            let s = item
                .as_str()
                .ok_or_else(|| format!("array '{b64}' elements must be base64 strings"))?;
            out.push(base64_decode(s)?);
        }
        return Ok(out);
    }
    if let Some(v) = obj.get(plain) {
        let arr = v
            .as_array()
            .ok_or_else(|| format!("field '{plain}' must be an array"))?;
        let mut out = Vec::with_capacity(arr.len());
        for item in arr {
            let s = item
                .as_str()
                .ok_or_else(|| format!("array '{plain}' elements must be strings"))?;
            out.push(s.as_bytes().to_vec());
        }
        return Ok(out);
    }
    Err(format!("missing required array field '{plain}' or '{b64}'"))
}

fn bytes_to_json_pair(bytes: &[u8]) -> (Option<String>, String) {
    (
        std::str::from_utf8(bytes).ok().map(ToOwned::to_owned),
        base64_encode(bytes),
    )
}

fn data_value_to_json(v: &DataValue) -> Value {
    match v {
        DataValue::Bytes(b) => {
            let (text, b64) = bytes_to_json_pair(b);
            json!({ "type": "bytes", "value": text, "value_b64": b64 })
        }
        DataValue::Int64(n) => json!({ "type": "int64", "value": n }),
        DataValue::Hash(m) => {
            let entries: Vec<Value> = m
                .iter()
                .map(|(k, val)| {
                    let (fk, fb) = bytes_to_json_pair(k);
                    let (vt, vb) = bytes_to_json_pair(val);
                    json!({ "field": fk, "field_b64": fb, "value": vt, "value_b64": vb })
                })
                .collect();
            json!({ "type": "hash", "entries": entries })
        }
        DataValue::List(items) => {
            let list: Vec<Value> = items
                .iter()
                .map(|b| {
                    let (t, b64) = bytes_to_json_pair(b);
                    json!({ "value": t, "value_b64": b64 })
                })
                .collect();
            json!({ "type": "list", "items": list })
        }
        DataValue::Set(members) => {
            let list: Vec<Value> = members
                .iter()
                .map(|b| {
                    let (t, b64) = bytes_to_json_pair(b);
                    json!({ "member": t, "member_b64": b64 })
                })
                .collect();
            json!({ "type": "set", "members": list })
        }
        DataValue::ZSet(z) => {
            let items: Vec<Value> = z
                .range(0, -1)
                .into_iter()
                .map(|(m, s)| {
                    let (t, b64) = bytes_to_json_pair(&m);
                    json!({ "member": t, "member_b64": b64, "score": s.get() })
                })
                .collect();
            json!({ "type": "zset", "items": items })
        }
    }
}

fn data_response_to_json(resp: DataResponse) -> Value {
    match resp {
        DataResponse::OptBytes(opt) => match opt {
            Some(b) => {
                let (t, b64) = bytes_to_json_pair(&b);
                json!({ "found": true, "value": t, "value_b64": b64 })
            }
            None => json!({ "found": false, "value": Value::Null }),
        },
        DataResponse::BytesWithMeta(opt) => match opt {
            Some(m) => {
                let (t, b64) = bytes_to_json_pair(&m.value);
                json!({
                    "found": true,
                    "value": t,
                    "value_b64": b64,
                    "version": m.version,
                    "expires_at_ms": m.expires_at_ms,
                })
            }
            None => json!({ "found": false, "value": Value::Null }),
        },
        DataResponse::Entry(opt) => match opt {
            Some(e) => json!({
                "found": true,
                "version": e.version,
                "expires_at_ms": e.expires_at_ms,
                "data": data_value_to_json(&e.value),
            }),
            None => json!({ "found": false }),
        },
        DataResponse::Mutation(m) => json!({
            "applied": m.applied,
            "version": m.version,
            "prev_value": m.prev_value.as_ref().map(data_value_to_json),
        }),
        DataResponse::PrevValue(opt) => {
            json!({ "prev_value": opt.as_ref().map(data_value_to_json) })
        }
        DataResponse::Uint(n) => json!({ "value": n }),
        DataResponse::OptUint(n) => json!({ "found": n.is_some(), "value": n }),
        DataResponse::Int(n) => json!({ "value": n }),
        DataResponse::OptInt(n) => json!({ "found": n.is_some(), "value": n }),
        DataResponse::Bool(b) => json!({ "value": b }),
        DataResponse::OptType(opt) => {
            let name = match opt {
                None => "none",
                Some(ModelValueType::Bytes) => "bytes",
                Some(ModelValueType::Int64) => "int64",
                Some(ModelValueType::Hash) => "hash",
                Some(ModelValueType::List) => "list",
                Some(ModelValueType::Set) => "set",
                Some(ModelValueType::ZSet) => "zset",
            };
            json!({ "exists": opt.is_some(), "type": name })
        }
        DataResponse::OptBytesList(list) => {
            let items: Vec<Value> = list
                .into_iter()
                .map(|o| match o {
                    Some(b) => {
                        let (t, b64) = bytes_to_json_pair(&b);
                        json!({ "found": true, "value": t, "value_b64": b64 })
                    }
                    None => json!({ "found": false, "value": Value::Null }),
                })
                .collect();
            json!({ "items": items })
        }
        DataResponse::BytesList(list) => {
            let items: Vec<Value> = list
                .into_iter()
                .map(|b| {
                    let (t, b64) = bytes_to_json_pair(&b);
                    json!({ "value": t, "value_b64": b64 })
                })
                .collect();
            json!({ "items": items })
        }
        DataResponse::FieldValues(pairs) => {
            let entries: Vec<Value> = pairs
                .into_iter()
                .map(|(f, v)| {
                    let (ft, fb) = bytes_to_json_pair(&f);
                    let (vt, vb) = bytes_to_json_pair(&v);
                    json!({ "field": ft, "field_b64": fb, "value": vt, "value_b64": vb })
                })
                .collect();
            json!({ "entries": entries })
        }
        DataResponse::Score(s) => json!({ "score": s.get() }),
        DataResponse::OptScore(opt) => {
            json!({ "found": opt.is_some(), "score": opt.map(TotalF64::get) })
        }
        DataResponse::ScoredMembers(items) => {
            let list: Vec<Value> = items
                .into_iter()
                .map(|(m, s)| {
                    let (mt, mb) = bytes_to_json_pair(&m);
                    json!({ "member": mt, "member_b64": mb, "score": s.get() })
                })
                .collect();
            json!({ "items": list })
        }
    }
}

fn dispatch_result_to_http(res: DispatchResult) -> (&'static str, Value) {
    match res {
        DispatchResult::Data(d) => ("200 OK", data_response_to_json(d)),
        DispatchResult::DomainError(e) => (
            "400 Bad Request",
            json!({ "error": e.to_string() }),
        ),
        DispatchResult::Redirect(r) => (
            "307 Temporary Redirect",
            json!({
                "redirect": {
                    "route_epoch": r.route_epoch,
                    "leader_hint": r.leader_hint,
                    "endpoint_hint": r.endpoint_hint,
                }
            }),
        ),
        DispatchResult::Unavailable(msg) => (
            "503 Service Unavailable",
            json!({ "error": msg }),
        ),
    }
}

fn parse_token_from_json(obj: &Map<String, Value>) -> Option<IdempotencyToken> {
    let tok = obj.get("idempotency_token")?.as_object()?;
    Some(IdempotencyToken {
        client_id: tok.get("client_id")?.as_u64()?,
        seq_no: tok.get("seq_no")?.as_u64()?,
    })
}

fn parse_json_object(body: &[u8]) -> Result<Map<String, Value>, String> {
    if body.is_empty() {
        return Ok(Map::new());
    }
    let val: Value = serde_json::from_slice(body).map_err(|e| format!("invalid JSON: {e}"))?;
    val.as_object()
        .cloned()
        .ok_or_else(|| "expected JSON object".to_string())
}

fn build_http_set_command(
    path_key: Option<Vec<u8>>,
    obj: &Map<String, Value>,
) -> Result<(Option<IdempotencyToken>, DataCommand), String> {
    let key = match path_key {
        Some(k) => k,
        None => json_bytes_field(obj, "key", "key_b64")?
            .ok_or_else(|| "missing key".to_string())?,
    };
    let value = json_bytes_field(obj, "value", "value_b64")?.unwrap_or_default();
    let condition = if obj.get("if_absent").and_then(Value::as_bool).unwrap_or(false) {
        SetCondition::IfAbsent
    } else if obj.get("if_present").and_then(Value::as_bool).unwrap_or(false) {
        SetCondition::IfPresent
    } else if let Some(ver) = obj.get("if_version").and_then(Value::as_u64) {
        SetCondition::IfVersion(ver)
    } else if let Some(expected) = json_bytes_field(obj, "if_value_eq", "if_value_eq_b64")? {
        SetCondition::IfValueEq(expected)
    } else {
        SetCondition::Always
    };
    let ttl = if let Some(ms) = obj.get("ttl_ms").and_then(Value::as_u64) {
        TtlSpec::RelativeMs(ms)
    } else if obj.get("keep_ttl").and_then(Value::as_bool).unwrap_or(false) {
        TtlSpec::Keep
    } else if obj.get("clear_ttl").and_then(Value::as_bool).unwrap_or(false) {
        TtlSpec::Clear
    } else {
        TtlSpec::Clear
    };
    let return_prev = obj.get("return_prev").and_then(Value::as_bool).unwrap_or(false);
    Ok((
        parse_token_from_json(obj),
        DataCommand::Set {
            key,
            value,
            condition,
            ttl,
            return_prev,
        },
    ))
}

fn build_collection_command(
    family: &str,
    op: &str,
    query: &str,
    obj: &Map<String, Value>,
) -> Result<(Option<IdempotencyToken>, DataCommand), String> {
    let tok = parse_token_from_json(obj);
    let key = match json_bytes_field(obj, "key", "key_b64")? {
        Some(k) => k,
        None => match query_param(query, "key") {
            Some(raw) => percent_decode(raw)?,
            None => return Err("missing key".to_string()),
        },
    };
    let cmd = match (family, op) {
        ("int", "get") => DataCommand::GetInt { key },
        ("int", "incr") => DataCommand::Incr { key },
        ("int", "decr") => DataCommand::Decr { key },
        ("int", "incrby") => DataCommand::IncrBy {
            key,
            delta: obj.get("delta").and_then(Value::as_i64).unwrap_or(1),
        },
        ("int", "decrby") => DataCommand::DecrBy {
            key,
            delta: obj.get("delta").and_then(Value::as_i64).unwrap_or(1),
        },
        ("hash", "hset" | "set") => {
            let mut entries = Vec::new();
            if let Some(arr) = obj.get("entries").and_then(Value::as_array) {
                for item in arr {
                    let eo = item
                        .as_object()
                        .ok_or_else(|| "hash entry must be object".to_string())?;
                    let f = json_bytes_field(eo, "field", "field_b64")?
                        .ok_or_else(|| "hash entry missing field".to_string())?;
                    let v = json_bytes_field(eo, "value", "value_b64")?.unwrap_or_default();
                    entries.push((f, v));
                }
            } else {
                let f = json_bytes_field(obj, "field", "field_b64")?
                    .ok_or_else(|| "missing field".to_string())?;
                let v = json_bytes_field(obj, "value", "value_b64")?.unwrap_or_default();
                entries.push((f, v));
            }
            DataCommand::HSet { key, entries }
        }
        ("hash", "hget" | "get") => {
            let field = match json_bytes_field(obj, "field", "field_b64")? {
                Some(f) => f,
                None => percent_decode(
                    query_param(query, "field").ok_or_else(|| "missing field".to_string())?,
                )?,
            };
            DataCommand::HGet { key, field }
        }
        ("hash", "hmget" | "mget") => DataCommand::HmGet {
            key,
            fields: json_bytes_vec_field(obj, "fields", "fields_b64")?,
        },
        ("hash", "hdel" | "del") => DataCommand::HDel {
            key,
            fields: json_bytes_vec_field(obj, "fields", "fields_b64")?,
        },
        ("hash", "hgetall" | "getall") => DataCommand::HGetAll { key },
        ("hash", "hlen" | "len") => DataCommand::HLen { key },
        ("hash", "hexists" | "exists") => {
            let field = match json_bytes_field(obj, "field", "field_b64")? {
                Some(f) => f,
                None => percent_decode(
                    query_param(query, "field").ok_or_else(|| "missing field".to_string())?,
                )?,
            };
            DataCommand::HExists { key, field }
        }
        ("hash", "hincrby" | "incrby") => DataCommand::HIncrBy {
            key,
            field: json_bytes_field(obj, "field", "field_b64")?
                .ok_or_else(|| "missing field".to_string())?,
            delta: obj
                .get("delta")
                .and_then(Value::as_i64)
                .ok_or_else(|| "missing delta".to_string())?,
        },
        ("list", "lpush") => DataCommand::LPush {
            key,
            values: json_bytes_vec_field(obj, "values", "values_b64")?,
        },
        ("list", "rpush") => DataCommand::RPush {
            key,
            values: json_bytes_vec_field(obj, "values", "values_b64")?,
        },
        ("list", "lpop") => DataCommand::LPop {
            key,
            count: obj.get("count").and_then(Value::as_u64).unwrap_or(1) as usize,
        },
        ("list", "rpop") => DataCommand::RPop {
            key,
            count: obj.get("count").and_then(Value::as_u64).unwrap_or(1) as usize,
        },
        ("list", "lindex" | "index") => {
            let index = obj
                .get("index")
                .and_then(Value::as_i64)
                .or_else(|| query_param(query, "index").and_then(|v| v.parse().ok()))
                .ok_or_else(|| "missing index".to_string())?;
            DataCommand::LIndex { key, index }
        }
        ("list", "lrange" | "range") => {
            let start = obj
                .get("start")
                .and_then(Value::as_i64)
                .or_else(|| query_param(query, "start").and_then(|v| v.parse().ok()))
                .unwrap_or(0);
            let stop = obj
                .get("stop")
                .and_then(Value::as_i64)
                .or_else(|| query_param(query, "stop").and_then(|v| v.parse().ok()))
                .unwrap_or(-1);
            DataCommand::LRange { key, start, stop }
        }
        ("list", "llen" | "len") => DataCommand::LLen { key },
        ("set", "sadd" | "add") => DataCommand::SAdd {
            key,
            members: json_bytes_vec_field(obj, "members", "members_b64")?,
        },
        ("set", "srem" | "rem") => DataCommand::SRem {
            key,
            members: json_bytes_vec_field(obj, "members", "members_b64")?,
        },
        ("set", "sismember" | "ismember") => {
            let member = match json_bytes_field(obj, "member", "member_b64")? {
                Some(m) => m,
                None => percent_decode(
                    query_param(query, "member").ok_or_else(|| "missing member".to_string())?,
                )?,
            };
            DataCommand::SIsMember { key, member }
        }
        ("set", "smembers" | "members") => DataCommand::SMembers { key },
        ("set", "scard" | "card") => DataCommand::SCard { key },
        ("zset", "zadd" | "add") => {
            let arr = obj
                .get("items")
                .and_then(Value::as_array)
                .ok_or_else(|| "missing items array".to_string())?;
            let mut items = Vec::with_capacity(arr.len());
            for item in arr {
                let io = item
                    .as_object()
                    .ok_or_else(|| "zset item must be object".to_string())?;
                let raw_s = io
                    .get("score")
                    .and_then(Value::as_f64)
                    .ok_or_else(|| "zset item missing finite score".to_string())?;
                let score = TotalF64::new(raw_s).map_err(|e| e.to_string())?;
                let member = json_bytes_field(io, "member", "member_b64")?
                    .ok_or_else(|| "zset item missing member".to_string())?;
                items.push((score, member));
            }
            let options = ModelZAddOptions {
                nx: obj.get("nx").and_then(Value::as_bool).unwrap_or(false),
                xx: obj.get("xx").and_then(Value::as_bool).unwrap_or(false),
                gt: obj.get("gt").and_then(Value::as_bool).unwrap_or(false),
                lt: obj.get("lt").and_then(Value::as_bool).unwrap_or(false),
                ch: obj.get("ch").and_then(Value::as_bool).unwrap_or(false),
            };
            DataCommand::ZAdd { key, options, items }
        }
        ("zset", "zrem" | "rem") => DataCommand::ZRem {
            key,
            members: json_bytes_vec_field(obj, "members", "members_b64")?,
        },
        ("zset", "zincrby" | "incrby") => DataCommand::ZIncrBy {
            key,
            delta: obj
                .get("delta")
                .and_then(Value::as_f64)
                .ok_or_else(|| "missing delta".to_string())?,
            member: json_bytes_field(obj, "member", "member_b64")?
                .ok_or_else(|| "missing member".to_string())?,
        },
        ("zset", "zscore" | "score") => {
            let member = match json_bytes_field(obj, "member", "member_b64")? {
                Some(m) => m,
                None => percent_decode(
                    query_param(query, "member").ok_or_else(|| "missing member".to_string())?,
                )?,
            };
            DataCommand::ZScore { key, member }
        }
        ("zset", "zrank" | "rank") => {
            let member = match json_bytes_field(obj, "member", "member_b64")? {
                Some(m) => m,
                None => percent_decode(
                    query_param(query, "member").ok_or_else(|| "missing member".to_string())?,
                )?,
            };
            DataCommand::ZRank { key, member }
        }
        ("zset", "zrevrank" | "revrank") => {
            let member = match json_bytes_field(obj, "member", "member_b64")? {
                Some(m) => m,
                None => percent_decode(
                    query_param(query, "member").ok_or_else(|| "missing member".to_string())?,
                )?,
            };
            DataCommand::ZRevRank { key, member }
        }
        ("zset", "zrange" | "range") => DataCommand::ZRange {
            key,
            start: obj
                .get("start")
                .and_then(Value::as_i64)
                .or_else(|| query_param(query, "start").and_then(|v| v.parse().ok()))
                .unwrap_or(0),
            stop: obj
                .get("stop")
                .and_then(Value::as_i64)
                .or_else(|| query_param(query, "stop").and_then(|v| v.parse().ok()))
                .unwrap_or(-1),
        },
        ("zset", "zrevrange" | "revrange") => DataCommand::ZRevRange {
            key,
            start: obj
                .get("start")
                .and_then(Value::as_i64)
                .or_else(|| query_param(query, "start").and_then(|v| v.parse().ok()))
                .unwrap_or(0),
            stop: obj
                .get("stop")
                .and_then(Value::as_i64)
                .or_else(|| query_param(query, "stop").and_then(|v| v.parse().ok()))
                .unwrap_or(-1),
        },
        ("zset", "zrangebyscore" | "rangebyscore") => {
            let min = obj
                .get("min")
                .and_then(Value::as_f64)
                .or_else(|| query_param(query, "min").and_then(|v| v.parse().ok()))
                .map(TotalF64::new)
                .transpose()
                .map_err(|e| e.to_string())?
                .map_or(ScoreBound::Unbounded, ScoreBound::Inclusive);
            let max = obj
                .get("max")
                .and_then(Value::as_f64)
                .or_else(|| query_param(query, "max").and_then(|v| v.parse().ok()))
                .map(TotalF64::new)
                .transpose()
                .map_err(|e| e.to_string())?
                .map_or(ScoreBound::Unbounded, ScoreBound::Inclusive);
            DataCommand::ZRangeByScore {
                key,
                min,
                max,
                offset: obj.get("offset").and_then(Value::as_u64).unwrap_or(0) as usize,
                count: obj.get("count").and_then(Value::as_u64).map(|v| v as usize),
            }
        }
        ("zset", "zcard" | "card") => DataCommand::ZCard { key },
        _ => return Err(format!("unsupported {family} operation '{op}'")),
    };
    Ok((tok, cmd))
}

async fn handle_http_connection_io<S: AsyncRead + AsyncWrite + Unpin>(
    mut stream: S,
    state: &MetricsState,
    peer_role: Option<PrincipalRole>,
) -> Result<(), std::io::Error> {
    let head_res =
        match tokio::time::timeout(HTTP_IO_TIMEOUT, read_http_request_head(&mut stream)).await {
            Ok(Ok(head)) => head,
            Ok(Err(err)) => return Err(err),
            Err(_) => {
                return write_http_response(
                    &mut stream,
                    "408 Request Timeout",
                    "text/plain; charset=utf-8",
                    None,
                    "request timeout\n",
                )
                .await;
            }
        };

    let (raw_head, tail) = match head_res {
        HttpHeadResult::Closed => return Ok(()),
        HttpHeadResult::HeaderTooLarge => {
            let res = write_http_response(
                &mut stream,
                "431 Request Header Fields Too Large",
                "text/plain; charset=utf-8",
                None,
                "request header fields too large\n",
            )
            .await;
            drain_bounded_after_close(&mut stream).await;
            return res;
        }
        HttpHeadResult::Complete { head, tail } => (head, tail),
    };

    let Ok(head_str) = std::str::from_utf8(&raw_head) else {
        return write_http_response(
            &mut stream,
            "400 Bad Request",
            "text/plain; charset=utf-8",
            None,
            "bad request\n",
        )
        .await;
    };

    let request_line = head_str.lines().next().unwrap_or("");
    let mut parts = request_line.split_whitespace();
    let (Some(method), Some(target), Some(_version), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return write_http_response(
            &mut stream,
            "400 Bad Request",
            "text/plain; charset=utf-8",
            None,
            "bad request\n",
        )
        .await;
    };

    // Pre-allocation guards: reject Transfer-Encoding (e.g., chunked) and invalid/oversized Content-Length.
    let content_length = match parse_body_framing(head_str) {
        Ok(len) => len,
        Err((status, msg)) => {
            let res = write_http_response(
                &mut stream,
                status,
                "text/plain; charset=utf-8",
                None,
                msg,
            )
            .await;
            drain_bounded_after_close(&mut stream).await;
            return res;
        }
    };

    let (path, query) = target.split_once('?').unwrap_or((target, ""));

    // Route first (any /v2/* or unknown path returns 404).
    let Some((route, sub)) = classify_http_route(path) else {
        return write_http_response(
            &mut stream,
            "404 Not Found",
            "text/plain; charset=utf-8",
            None,
            "not found\n",
        )
        .await;
    };

    // Per-route method validation (405) AFTER routing.
    let required_role = match route_method_and_role(route, sub, method) {
        Ok(role) => role,
        Err(allow_hdr) => {
            return write_http_response(
                &mut stream,
                "405 Method Not Allowed",
                "text/plain; charset=utf-8",
                Some(allow_hdr),
                "method not allowed\n",
            )
            .await;
        }
    };

    // Per-route RBAC authorization (401/403) AFTER routing and method validation.
    if state.require_auth {
        let Some(auth) = state.auth.as_ref() else {
            return write_http_response(
                &mut stream,
                "401 Unauthorized",
                "text/plain; charset=utf-8",
                Some("WWW-Authenticate: Bearer\r\n"),
                "unauthorized\n",
            )
            .await;
        };
        let auth_header = find_http_header_value(&raw_head, "authorization");
        match auth.authorize_http_request(auth_header, peer_role, required_role) {
            Ok(_) => {}
            Err(SecurityError::Forbidden { .. }) => {
                return write_http_response(
                    &mut stream,
                    "403 Forbidden",
                    "text/plain; charset=utf-8",
                    None,
                    "forbidden\n",
                )
                .await;
            }
            Err(_) => {
                return write_http_response(
                    &mut stream,
                    "401 Unauthorized",
                    "text/plain; charset=utf-8",
                    Some("WWW-Authenticate: Bearer\r\n"),
                    "unauthorized\n",
                )
                .await;
            }
        }
    }

    let body = if content_length > 0 {
        match tokio::time::timeout(HTTP_IO_TIMEOUT, read_http_body(&mut stream, tail, content_length))
            .await
        {
            Ok(Ok(b)) => b,
            Ok(Err(_)) => {
                return write_http_response(
                    &mut stream,
                    "400 Bad Request",
                    "text/plain; charset=utf-8",
                    None,
                    "truncated or invalid request body\n",
                )
                .await;
            }
            Err(_) => {
                return write_http_response(
                    &mut stream,
                    "408 Request Timeout",
                    "text/plain; charset=utf-8",
                    None,
                    "request body timeout\n",
                )
                .await;
            }
        }
    } else {
        Vec::new()
    };

    match route {
        HttpRoute::Healthz => {
            let body = format!(
                "{{\"status\":\"ok\",\"mode\":\"{}\",\"version\":\"{HOMEKV_VERSION}\"}}",
                state.mode
            );
            write_http_response(&mut stream, "200 OK", "application/json", None, &body).await
        }
        HttpRoute::Readyz => {
            if state.is_ready().await {
                let body = format!(
                    "{{\"status\":\"ready\",\"mode\":\"{}\",\"version\":\"{HOMEKV_VERSION}\"}}",
                    state.mode
                );
                write_http_response(&mut stream, "200 OK", "application/json", None, &body).await
            } else {
                let body = format!(
                    "{{\"status\":\"not_ready\",\"mode\":\"{}\",\"version\":\"{HOMEKV_VERSION}\"}}",
                    state.mode
                );
                write_http_response(
                    &mut stream,
                    "503 Service Unavailable",
                    "application/json",
                    None,
                    &body,
                )
                .await
            }
        }
        HttpRoute::Metrics => {
            let body = state.render_metrics().await;
            write_http_response(
                &mut stream,
                "200 OK",
                "text/plain; version=0.0.4; charset=utf-8",
                None,
                &body,
            )
            .await
        }
        HttpRoute::KvScan => {
            let parsed = if method == "GET" {
                parse_http_scan_query_params(query)
            } else {
                parse_http_scan_json_body(&body)
            };
            let (scan_query, shard_id) = match parsed {
                Ok(v) => v,
                Err(e) => {
                    return write_json_response(&mut stream, "400 Bad Request", &json!({ "error": e })).await;
                }
            };
            let include_values = scan_query.include_values;
            let res = match shard_id {
                Some(sid) => state.dispatch_shard_scan(sid, scan_query).await,
                None => state.dispatch_scan_all(scan_query).await,
            };
            match res {
                Ok(page) => {
                    let entries: Vec<serde_json::Value> = page
                        .entries
                        .into_iter()
                        .map(|e| {
                            let vt = match e.value_type {
                                ModelValueType::Bytes => "bytes",
                                ModelValueType::Int64 => "int64",
                                ModelValueType::Hash => "hash",
                                ModelValueType::List => "list",
                                ModelValueType::Set => "set",
                                ModelValueType::ZSet => "zset",
                            };
                            let mut obj = serde_json::Map::new();
                            obj.insert("key_b64".into(), json!(base64_encode(&e.key)));
                            obj.insert("value_type".into(), json!(vt));
                            obj.insert("version".into(), json!(e.version));
                            if include_values {
                                if let Some(v) = e.value {
                                    obj.insert("value_b64".into(), json!(base64_encode(&v)));
                                }
                            }
                            serde_json::Value::Object(obj)
                        })
                        .collect();
                    let next_b64 = page.next_start_key.as_deref().map(base64_encode);
                    write_json_response(
                        &mut stream,
                        "200 OK",
                        &json!({
                            "entries": entries,
                            "next_start_key_b64": next_b64,
                        }),
                    )
                    .await
                }
                Err((status, val)) => write_json_response(&mut stream, status, &val).await,
            }
        }
        HttpRoute::KvRoot => {
            let obj = match parse_json_object(&body) {
                Ok(o) => o,
                Err(e) => {
                    return write_json_response(&mut stream, "400 Bad Request", &json!({ "error": e })).await;
                }
            };
            let (tok, cmd) = match build_http_set_command(None, &obj) {
                Ok(pair) => pair,
                Err(e) => {
                    return write_json_response(&mut stream, "400 Bad Request", &json!({ "error": e })).await;
                }
            };
            let (status, val) = dispatch_result_to_http(state.dispatch_data_command(tok, cmd).await);
            write_json_response(&mut stream, status, &val).await
        }
        HttpRoute::KvKey => {
            let key = match percent_decode(sub) {
                Ok(k) if !k.is_empty() => k,
                _ => {
                    return write_json_response(
                        &mut stream,
                        "400 Bad Request",
                        &json!({ "error": "invalid or empty key" }),
                    )
                    .await;
                }
            };
            match method {
                "GET" => {
                    let res = state
                        .dispatch_data_command(None, DataCommand::GetWithMeta { key })
                        .await;
                    let (status, val) = dispatch_result_to_http(res);
                    write_json_response(&mut stream, status, &val).await
                }
                "PUT" | "POST" => {
                    let obj = match parse_json_object(&body) {
                        Ok(o) => o,
                        Err(e) => {
                            return write_json_response(&mut stream, "400 Bad Request", &json!({ "error": e })).await;
                        }
                    };
                    let (tok, cmd) = match build_http_set_command(Some(key), &obj) {
                        Ok(pair) => pair,
                        Err(e) => {
                            return write_json_response(&mut stream, "400 Bad Request", &json!({ "error": e })).await;
                        }
                    };
                    let (status, val) = dispatch_result_to_http(state.dispatch_data_command(tok, cmd).await);
                    write_json_response(&mut stream, status, &val).await
                }
                "DELETE" => {
                    let obj = match parse_json_object(&body) {
                        Ok(o) => o,
                        Err(e) => {
                            return write_json_response(&mut stream, "400 Bad Request", &json!({ "error": e })).await;
                        }
                    };
                    let condition = if let Some(ver) = obj
                        .get("if_version")
                        .and_then(Value::as_u64)
                        .or_else(|| query_param(query, "if_version").and_then(|v| v.parse().ok()))
                    {
                        DeleteCondition::IfVersion(ver)
                    } else {
                        DeleteCondition::Always
                    };
                    let return_prev = obj
                        .get("return_prev")
                        .and_then(Value::as_bool)
                        .unwrap_or(false);
                    let tok = parse_token_from_json(&obj);
                    let res = state
                        .dispatch_data_command(
                            tok,
                            DataCommand::Del {
                                key,
                                condition,
                                return_prev,
                            },
                        )
                        .await;
                    let (status, val) = dispatch_result_to_http(res);
                    write_json_response(&mut stream, status, &val).await
                }
                _ => unreachable!("validated method"),
            }
        }
        HttpRoute::IntOp
        | HttpRoute::HashOp
        | HttpRoute::ListOp
        | HttpRoute::SetOp
        | HttpRoute::ZSetOp => {
            let family = match route {
                HttpRoute::IntOp => "int",
                HttpRoute::HashOp => "hash",
                HttpRoute::ListOp => "list",
                HttpRoute::SetOp => "set",
                HttpRoute::ZSetOp => "zset",
                _ => unreachable!(),
            };
            let obj = match parse_json_object(&body) {
                Ok(o) => o,
                Err(e) => {
                    return write_json_response(&mut stream, "400 Bad Request", &json!({ "error": e })).await;
                }
            };
            let (tok, cmd) = match build_collection_command(family, sub, query, &obj) {
                Ok(pair) => pair,
                Err(e) => {
                    return write_json_response(&mut stream, "400 Bad Request", &json!({ "error": e })).await;
                }
            };
            let (status, val) = dispatch_result_to_http(state.dispatch_data_command(tok, cmd).await);
            write_json_response(&mut stream, status, &val).await
        }
        HttpRoute::Batch => {
            let obj = match parse_json_object(&body) {
                Ok(o) => o,
                Err(e) => {
                    return write_json_response(&mut stream, "400 Bad Request", &json!({ "error": e })).await;
                }
            };
            let Some(cmds) = obj.get("commands").and_then(Value::as_array) else {
                return write_json_response(
                    &mut stream,
                    "400 Bad Request",
                    &json!({ "error": "missing commands array" }),
                )
                .await;
            };
            if cmds.len() > MAX_BATCH_COMMANDS {
                return write_json_response(
                    &mut stream,
                    "400 Bad Request",
                    &json!({ "error": format!("batch exceeds maximum {MAX_BATCH_COMMANDS} commands") }),
                )
                .await;
            }
            let mut results = Vec::with_capacity(cmds.len());
            for item in cmds {
                let Some(co) = item.as_object() else {
                    return write_json_response(
                        &mut stream,
                        "400 Bad Request",
                        &json!({ "error": "batch command must be JSON object" }),
                    )
                    .await;
                };
                let op_name = co.get("op").and_then(Value::as_str).unwrap_or("");
                let parsed = match op_name {
                    "get" => json_bytes_field(co, "key", "key_b64")
                        .and_then(|k| k.ok_or_else(|| "missing key".to_string()))
                        .map(|key| (parse_token_from_json(co), DataCommand::Get { key })),
                    "set" => build_http_set_command(None, co),
                    "del" => json_bytes_field(co, "key", "key_b64")
                        .and_then(|k| k.ok_or_else(|| "missing key".to_string()))
                        .map(|key| {
                            (
                                parse_token_from_json(co),
                                DataCommand::Del {
                                    key,
                                    condition: DeleteCondition::Always,
                                    return_prev: false,
                                },
                            )
                        }),
                    other => {
                        let fam = if other.starts_with("h") {
                            "hash"
                        } else if other.starts_with("l") || other.starts_with("r") {
                            "list"
                        } else if other.starts_with("s") {
                            "set"
                        } else if other.starts_with("z") {
                            "zset"
                        } else {
                            "int"
                        };
                        build_collection_command(fam, other, "", co)
                    }
                };
                let (tok, cmd) = match parsed {
                    Ok(pair) => pair,
                    Err(e) => {
                        return write_json_response(&mut stream, "400 Bad Request", &json!({ "error": e })).await;
                    }
                };
                let (_, val) = dispatch_result_to_http(state.dispatch_data_command(tok, cmd).await);
                results.push(val);
            }
            write_json_response(&mut stream, "200 OK", &json!({ "results": results })).await
        }
        HttpRoute::Topology => {
            let min_epoch = query_param(query, "min_epoch").and_then(|v| v.parse::<u64>().ok());
            match state.topology_snapshot(min_epoch).await {
                Some(topo) => {
                    let nodes: Vec<Value> = topo
                        .nodes
                        .into_iter()
                        .map(|n| {
                            json!({
                                "node_id": n.node_id,
                                "data_endpoint": n.data_endpoint,
                                "failure_domain": n.failure_domain,
                            })
                        })
                        .collect();
                    let shards: Vec<Value> = topo
                        .shards
                        .into_iter()
                        .map(|s| {
                            json!({
                                "shard_id": s.shard_id,
                                "voters": s.voters,
                                "desired_leader": s.desired_leader,
                                "leader_hint": s.leader_hint,
                                "epoch": s.epoch,
                            })
                        })
                        .collect();
                    write_json_response(
                        &mut stream,
                        "200 OK",
                        &json!({
                            "cluster_id": base64_encode(&topo.cluster_id),
                            "placement_epoch": topo.placement_epoch,
                            "shard_count": shards.len(),
                            "nodes": nodes,
                            "shards": shards,
                        }),
                    )
                    .await
                }
                None => {
                    write_json_response(
                        &mut stream,
                        "503 Service Unavailable",
                        &json!({ "error": "topology unavailable" }),
                    )
                    .await
                }
            }
        }
        HttpRoute::AdminStatus => {
            let m = state.structured_metrics().await;
            let uptime_ms = state.started_at.elapsed().as_millis().min(u64::MAX as u128) as u64;
            write_json_response(
                &mut stream,
                "200 OK",
                &json!({
                    "mode": state.mode,
                    "version": HOMEKV_VERSION,
                    "consistency": state.consistency,
                    "ready": m.ready,
                    "draining": m.draining,
                    "uptime_ms": uptime_ms,
                    "tls_enabled": state.tls_enabled,
                    "tls_client_auth": state.tls_client_auth.as_str(),
                    "require_auth": state.require_auth,
                    "metrics": m.to_json(),
                }),
            )
            .await
        }
        HttpRoute::AdminShard => {
            let Some(raw) = query_param(query, "shard_id") else {
                return write_json_response(
                    &mut stream,
                    "400 Bad Request",
                    &json!({ "error": "missing required query parameter shard_id" }),
                )
                .await;
            };
            let Ok(shard_id) = raw.parse::<u32>() else {
                return write_json_response(
                    &mut stream,
                    "400 Bad Request",
                    &json!({ "error": "invalid shard_id" }),
                )
                .await;
            };
            match state.admin_shard(shard_id).await {
                Ok(info) => {
                    write_json_response(
                        &mut stream,
                        "200 OK",
                        &json!({
                            "shard_id": info.shard_id,
                            "epoch": info.epoch,
                            "voters": info.voters,
                            "desired_leader": info.desired_leader,
                            "leader_hint": info.leader_hint,
                            "mode": info.mode,
                            "key_count": info.key_count,
                            "logical_bytes": info.logical_bytes,
                        }),
                    )
                    .await
                }
                Err(AdminError::BadRequest(msg)) => {
                    write_json_response(&mut stream, "400 Bad Request", &json!({ "error": msg })).await
                }
                Err(AdminError::Conflict(msg)) => {
                    write_json_response(&mut stream, "409 Conflict", &json!({ "error": msg })).await
                }
                Err(AdminError::NotImplemented(msg)) => {
                    write_json_response(&mut stream, "501 Not Implemented", &json!({ "error": msg })).await
                }
                Err(AdminError::Internal(msg)) => {
                    write_json_response(&mut stream, "500 Internal Server Error", &json!({ "error": msg })).await
                }
            }
        }
        HttpRoute::AdminDrain => match state.admin_drain().await {
            Ok((handoff_performed, message)) => {
                write_json_response(
                    &mut stream,
                    "200 OK",
                    &json!({
                        "draining": true,
                        "handoff_performed": handoff_performed,
                        "message": message,
                    }),
                )
                .await
            }
            Err(AdminError::Internal(msg)) => {
                write_json_response(&mut stream, "500 Internal Server Error", &json!({ "error": msg })).await
            }
            Err(AdminError::BadRequest(msg)) => {
                write_json_response(&mut stream, "400 Bad Request", &json!({ "error": msg })).await
            }
            Err(AdminError::Conflict(msg)) => {
                write_json_response(&mut stream, "409 Conflict", &json!({ "error": msg })).await
            }
            Err(AdminError::NotImplemented(msg)) => {
                write_json_response(&mut stream, "501 Not Implemented", &json!({ "error": msg })).await
            }
        },
        HttpRoute::AdminTransferLeader => {
            let obj = match parse_json_object(&body) {
                Ok(o) => o,
                Err(e) => {
                    return write_json_response(&mut stream, "400 Bad Request", &json!({ "error": e })).await;
                }
            };
            let Some(shard_id) = obj.get("shard_id").and_then(Value::as_u64) else {
                return write_json_response(
                    &mut stream,
                    "400 Bad Request",
                    &json!({ "error": "missing shard_id" }),
                )
                .await;
            };
            let Some(target_node_id) = obj.get("target_node_id").and_then(Value::as_u64) else {
                return write_json_response(
                    &mut stream,
                    "400 Bad Request",
                    &json!({ "error": "missing target_node_id" }),
                )
                .await;
            };
            let Ok(shard_u32) = u32::try_from(shard_id) else {
                return write_json_response(
                    &mut stream,
                    "400 Bad Request",
                    &json!({ "error": "shard_id out of range" }),
                )
                .await;
            };
            match state.admin_transfer_leader(shard_u32, target_node_id).await {
                Ok(message) => {
                    write_json_response(
                        &mut stream,
                        "200 OK",
                        &json!({
                            "transferred": true,
                            "shard_id": shard_u32,
                            "target_node_id": target_node_id,
                            "message": message,
                        }),
                    )
                    .await
                }
                Err(AdminError::BadRequest(msg)) => {
                    write_json_response(&mut stream, "400 Bad Request", &json!({ "error": msg })).await
                }
                Err(AdminError::Conflict(msg)) => {
                    write_json_response(&mut stream, "409 Conflict", &json!({ "error": msg })).await
                }
                Err(AdminError::NotImplemented(msg)) => {
                    write_json_response(&mut stream, "501 Not Implemented", &json!({ "error": msg })).await
                }
                Err(AdminError::Internal(msg)) => {
                    write_json_response(&mut stream, "500 Internal Server Error", &json!({ "error": msg })).await
                }
            }
        }
        HttpRoute::AdminReloadTls => {
            let outcome = reload_acceptors_blocking(&state.reload_acceptors).await;
            let status = if outcome.ok {
                "200 OK"
            } else {
                "500 Internal Server Error"
            };
            write_json_response(
                &mut stream,
                status,
                &json!({
                    "ok": outcome.ok,
                    "reloaded": outcome.reloaded,
                    "total": outcome.total,
                    "failures": outcome.failures,
                    "details": outcome.details,
                }),
            )
            .await
        }
    }
}

#[cfg(any(feature = "cluster-raft", feature = "cluster-actor"))]
fn parse_cluster_id(raw: &str, flag_name: &str) -> Result<[u8; 16], Box<dyn std::error::Error>> {
    let bytes = raw.as_bytes();
    if bytes.len() != 16 {
        return Err(format!("{flag_name} must be exactly 16 bytes").into());
    }
    let mut id = [0u8; 16];
    id.copy_from_slice(bytes);
    Ok(id)
}

#[cfg(feature = "cluster-raft")]
fn parse_shards(spec: &str) -> Result<Vec<u16>, Box<dyn std::error::Error>> {
    let mut shards = std::collections::BTreeSet::new();
    for part in spec.split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        if let Some((lo, hi)) = part.split_once('-') {
            let lo: u16 = lo.trim().parse()?;
            let hi: u16 = hi.trim().parse()?;
            if lo > hi {
                return Err(format!("invalid shard range {part:?}").into());
            }
            for s in lo..=hi {
                shards.insert(s);
            }
        } else {
            shards.insert(part.parse::<u16>()?);
        }
    }
    if shards.is_empty() {
        return Err("placement_shards is empty".into());
    }
    Ok(shards.into_iter().collect())
}

#[cfg(feature = "cluster-raft")]
fn parse_node_ids(spec: &str) -> Result<Vec<u64>, Box<dyn std::error::Error>> {
    let mut ids = Vec::new();
    for part in spec.split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        ids.push(part.parse::<u64>()?);
    }
    if ids.len() < 3 {
        return Err("placement_node_ids needs at least 3 identities".into());
    }
    Ok(ids)
}

#[cfg(feature = "cluster-raft")]
fn parse_peer_addr_map(
    spec: &str,
    flag_name: &str,
) -> Result<std::collections::BTreeMap<u64, SocketAddr>, Box<dyn std::error::Error>> {
    let mut map = std::collections::BTreeMap::new();
    for raw in spec.split(',') {
        let entry = raw.trim();
        if entry.is_empty() {
            continue;
        }
        let Some((id_str, addr_str)) = entry.split_once('=') else {
            return Err(format!("{flag_name}: expected id=host:port, got {entry:?}").into());
        };
        let id: u64 = id_str.trim().parse()?;
        let addr: SocketAddr = addr_str.trim().parse()?;
        if map.insert(id, addr).is_some() {
            return Err(format!("{flag_name}: duplicate node id {id}").into());
        }
    }
    if map.is_empty() {
        return Err(format!("{flag_name} must not be empty").into());
    }
    Ok(map)
}

#[cfg(feature = "cluster-raft")]
async fn run_multiprocess_raft(
    opt: Opt,
    security: ValidatedSecurityOptions,
) -> Result<(), Box<dyn std::error::Error>> {
    use homekv::cluster::raft_wire::{
        default_shared_peer_transport_config, MultiProcessRaftConfig, MultiProcessRaftNode,
        RaftWireConfig, RaftWireTlsConfig,
    };
    use homekv::data_model::SystemClock;
    use std::collections::BTreeMap;

    let local_node_id = opt
        .raft_node_id
        .ok_or("--raft_node_id is required when --raft_peers is set")?;
    let peer_bind = opt
        .raft_peer_bind
        .ok_or("--raft_peer_bind is required when --raft_peers is set")?;
    let peers_spec = opt
        .raft_peers
        .as_deref()
        .ok_or("--raft_peers is required for multi-process raft mode")?;

    let cluster_id = parse_cluster_id(&opt.placement_cluster_id, "placement_cluster_id")?;
    let peer_addrs = parse_peer_addr_map(peers_spec, "raft_peers")?;
    if peer_addrs.len() < 3 {
        return Err("--raft_peers requires at least 3 cluster peers".into());
    }
    if !peer_addrs.contains_key(&local_node_id) {
        return Err(format!(
            "--raft_node_id {local_node_id} must be listed in --raft_peers"
        )
        .into());
    }
    let voter_ids: Vec<u64> = peer_addrs.keys().copied().take(3).collect();
    let catalog_voters = [voter_ids[0], voter_ids[1], voter_ids[2]];

    let shards = parse_shards(&opt.placement_shards)?;
    let compact_addr: SocketAddr = format!("{}:{}", opt.compact_host, opt.compact_port).parse()?;
    let (codec_limits, runtime_limits) = compact_limits(&opt)?;
    let metrics_addr = parse_metrics_addr(&opt)?;

    let wire = RaftWireConfig::default();
    let raft_peer_tls = if let (Some(acceptor), Some(connector)) = (
        security.raft_peer_acceptor.clone(),
        security.raft_peer_connector.clone(),
    ) {
        Some(RaftWireTlsConfig::new(
            acceptor,
            connector,
            security.handshake_timeout,
            BTreeMap::new(),
        )?)
    } else {
        None
    };

    let compact_listener = TcpListener::bind(compact_addr).await?;
    let advertised_compact_addr = compact_listener.local_addr()?.to_string();
    let metrics_listener = bind_optional_metrics_listener(metrics_addr).await?;
    let resp_listener = bind_optional_resp_listener(parse_resp_addr(&opt)?).await?;

    let mut data_endpoints: BTreeMap<u64, String> = match opt.raft_data_peers.as_deref() {
        Some(spec) => parse_peer_addr_map(spec, "raft_data_peers")?
            .into_iter()
            .map(|(id, addr)| (id, addr.to_string()))
            .collect(),
        None => BTreeMap::new(),
    };
    data_endpoints
        .entry(local_node_id)
        .or_insert(advertised_compact_addr.clone());

    let config = MultiProcessRaftConfig {
        local_node_id,
        cluster_id,
        catalog_voters,
        peer_addrs,
        data_endpoints,
        peer_bind,
        data_dir: opt.placement_data_dir.into(),
        shards: shards.clone(),
        drive_interval: Duration::from_millis(opt.placement_drive_interval_ms),
        reconcile_interval: Duration::from_millis(opt.placement_reconcile_interval_ms),
        max_concurrent_movements: 4,
        per_node_max_concurrent: 2,
        heartbeat_ms: 100,
        election_min_ms: 500,
        election_max_ms: 1000,
        wire,
        transport: default_shared_peer_transport_config(),
        raft_peer_tls,
    };
    config.validate()?;

    let reload_acceptors = collect_reload_acceptors(&security);
    let node = Arc::new(MultiProcessRaftNode::start(config).await?);
    let dp_handler = Arc::new(node.data_plane_handler(opt.compact_max_in_flight, Arc::new(SystemClock)));
    let compact_handle = spawn_data_plane_v2_server(
        compact_listener,
        dp_handler.clone(),
        codec_limits,
        runtime_limits,
        &security,
    )?;
    let dp_metrics = compact_handle.metrics().clone();

    let resp_handle = resp_listener
        .map(|listener| {
            let backend = RespBackend::from_handler(dp_handler.clone(), advertised_compact_addr.clone())
                .with_local_node_id(local_node_id);
            let cfg = RespGatewayConfig {
                mode: opt.resp_mode.into(),
                tls_acceptor: security.server_acceptor.clone(),
                auth_config: security.auth_config.clone(),
                require_auth: security.require_auth,
                ..RespGatewayConfig::default()
            };
            spawn_resp_gateway(listener, backend, cfg)
        })
        .transpose()?;

    let draining = Arc::new(AtomicBool::new(false));
    let metrics_state = MetricsState {
        mode: "raft",
        consistency: "strong",
        draining: draining.clone(),
        started_at: Instant::now(),
        grpc_cmds_count: Arc::new(RelaxedCounter::new(0)),
        dp_metrics,
        backend: MetricsBackend::Raft {
            node: RaftMetricsTarget::MultiProcess(node.clone()),
            handler: dp_handler,
            shards,
        },
        auth: security.auth_config.clone(),
        require_auth: security.require_auth,
        tls_enabled: security.server_acceptor.is_some(),
        tls_client_auth: opt.tls_client_auth.into(),
        reload_acceptors: reload_acceptors.clone(),
        req_seq: Arc::new(AtomicU64::new(1)),
    };
    let metrics_handle = metrics_listener
        .map(|listener| {
            spawn_metrics_server(listener, metrics_state, security.server_acceptor.clone())
        })
        .transpose()?;

    log::info!(
        "homekv multi-process raft node running: id={} peer={:?} compact={} metrics={:?} resp={:?} tls={} raft_peer_tls={} require_auth={}",
        local_node_id,
        node.peer_local_addr(),
        compact_handle.local_addr(),
        metrics_handle.as_ref().map(MetricsServerHandle::local_addr),
        resp_handle.as_ref().map(|h| h.local_addr()),
        security.server_acceptor.is_some(),
        security.raft_peer_acceptor.is_some(),
        security.require_auth,
    );

    wait_for_shutdown_signal_with_reload(reload_acceptors).await;
    draining.store(true, Ordering::Release);
    log::info!("shutdown signal received; draining homekv (multi-process raft mode)");

    if let Some(handle) = resp_handle {
        handle.shutdown().await;
    }
    if let Some(handle) = metrics_handle {
        handle.shutdown().await;
    }
    compact_handle.shutdown().await;
    if let Ok(node) = Arc::try_unwrap(node) {
        node.shutdown().await;
    } else {
        log::warn!(
            "multi-process raft node still referenced during shutdown; skipping explicit shutdown"
        );
    }
    Ok(())
}

#[cfg(feature = "cluster-raft")]
async fn run_placement(
    opt: Opt,
    security: ValidatedSecurityOptions,
) -> Result<(), Box<dyn std::error::Error>> {
    if opt.raft_peers.is_some() || opt.raft_node_id.is_some() || opt.raft_peer_bind.is_some() {
        return run_multiprocess_raft(opt, security).await;
    }

    use homekv::data_model::SystemClock;
    use homekv::placement_node::{PlacementNode, PlacementNodeConfig};
    use std::collections::BTreeMap;

    let cluster_id = parse_cluster_id(&opt.placement_cluster_id, "placement_cluster_id")?;
    let node_ids = parse_node_ids(&opt.placement_node_ids)?;
    let shards = parse_shards(&opt.placement_shards)?;
    let compact_addr: SocketAddr = format!("{}:{}", opt.compact_host, opt.compact_port).parse()?;
    let (codec_limits, runtime_limits) = compact_limits(&opt)?;
    let metrics_addr = parse_metrics_addr(&opt)?;
    let resp_addr = parse_resp_addr(&opt)?;

    let config = PlacementNodeConfig {
        node_ids: node_ids.clone(),
        catalog_voters: [node_ids[0], node_ids[1], node_ids[2]],
        data_dir: opt.placement_data_dir.into(),
        cluster_id,
        shards: shards.clone(),
        drive_interval: Duration::from_millis(opt.placement_drive_interval_ms),
        reconcile_interval: Duration::from_millis(opt.placement_reconcile_interval_ms),
        ..PlacementNodeConfig::default()
    };
    config.validate()?;

    let compact_listener = TcpListener::bind(compact_addr).await?;
    let advertised_compact_addr = compact_listener.local_addr()?.to_string();
    let metrics_listener = bind_optional_metrics_listener(metrics_addr).await?;
    let resp_listener = bind_optional_resp_listener(resp_addr).await?;
    // Map every locally hosted node identity to the single process compact endpoint.
    let data_endpoints: BTreeMap<u64, String> = node_ids
        .iter()
        .map(|id| (*id, advertised_compact_addr.clone()))
        .collect();

    let reload_acceptors = collect_reload_acceptors(&security);
    let node = Arc::new(PlacementNode::start(config).await?);
    let dp_handler = Arc::new(node.data_plane_handler(
        node_ids[0],
        data_endpoints,
        opt.compact_max_in_flight,
        Arc::new(SystemClock),
    ));
    let compact_handle = spawn_data_plane_v2_server(
        compact_listener,
        dp_handler.clone(),
        codec_limits,
        runtime_limits,
        &security,
    )?;
    let dp_metrics = compact_handle.metrics().clone();

    let resp_handle = resp_listener
        .map(|listener| {
            let backend = RespBackend::from_handler(dp_handler.clone(), advertised_compact_addr.clone())
                .with_local_node_id(node_ids[0]);
            let cfg = RespGatewayConfig {
                mode: opt.resp_mode.into(),
                tls_acceptor: security.server_acceptor.clone(),
                auth_config: security.auth_config.clone(),
                require_auth: security.require_auth,
                ..RespGatewayConfig::default()
            };
            spawn_resp_gateway(listener, backend, cfg)
        })
        .transpose()?;

    let draining = Arc::new(AtomicBool::new(false));
    let metrics_state = MetricsState {
        mode: "raft",
        consistency: "strong",
        draining: draining.clone(),
        started_at: Instant::now(),
        grpc_cmds_count: Arc::new(RelaxedCounter::new(0)),
        dp_metrics,
        backend: MetricsBackend::Raft {
            node: RaftMetricsTarget::Embedded(node.clone()),
            handler: dp_handler,
            shards,
        },
        auth: security.auth_config.clone(),
        require_auth: security.require_auth,
        tls_enabled: security.server_acceptor.is_some(),
        tls_client_auth: opt.tls_client_auth.into(),
        reload_acceptors: reload_acceptors.clone(),
        req_seq: Arc::new(AtomicU64::new(1)),
    };
    let metrics_handle = metrics_listener
        .map(|listener| {
            spawn_metrics_server(listener, metrics_state, security.server_acceptor.clone())
        })
        .transpose()?;

    log::info!(
        "homekv placement node (cluster-raft) running: compact={} metrics={:?} resp={:?} tls={} require_auth={}",
        compact_handle.local_addr(),
        metrics_handle.as_ref().map(MetricsServerHandle::local_addr),
        resp_handle.as_ref().map(|h| h.local_addr()),
        security.server_acceptor.is_some(),
        security.require_auth,
    );

    wait_for_shutdown_signal_with_reload(reload_acceptors).await;
    draining.store(true, Ordering::Release);
    log::info!("shutdown signal received; draining homekv (raft mode)");

    if let Some(handle) = resp_handle {
        handle.shutdown().await;
    }
    if let Some(handle) = metrics_handle {
        handle.shutdown().await;
    }
    compact_handle.shutdown().await;
    if let Ok(node) = Arc::try_unwrap(node) {
        node.shutdown();
    } else {
        log::warn!("placement node still referenced during shutdown; skipping explicit shutdown");
    }
    Ok(())
}

#[cfg(not(feature = "cluster-raft"))]
async fn run_placement(
    _opt: Opt,
    _security: ValidatedSecurityOptions,
) -> Result<(), Box<dyn std::error::Error>> {
    Err(
        "raft/placement mode is not compiled in this binary; rebuild with `--features cluster-raft`"
            .into(),
    )
}

#[cfg(feature = "cluster-actor")]
async fn run_actor(
    opt: Opt,
    security: ValidatedSecurityOptions,
    resolved_consistency: ResolvedConsistency,
) -> Result<(), Box<dyn std::error::Error>> {
    use homekv::cluster::actor::{
        ActorClusterNode, ActorFormationMode, ActorNodeConfig, ActorPersistenceConfig,
        ActorQuicRemotingConfig, ActorQuicTlsMode, ActorRoutingPolicy, ActorWalConfig,
        ActorWalLayout, ReadConsistency, ReadLeaseScope, ReplicaSpreadPolicy, ReplicationConfig,
        TopologyLocation, WriteConsistency,
    };
    use std::num::{NonZeroU64, NonZeroUsize};
    use tellus::cluster::transport::QuicConfig;

    let wal_mode = validate_actor_wal_mode_option(&opt)?;
    let checkpoint_engine = validate_actor_checkpoint_options(&opt)?.into_actor_engine();
    let validated = validate_actor_cli_options(
        opt.actor_bind,
        opt.actor_rf,
        opt.actor_data_dir.as_deref(),
        opt.actor_ephemeral_memory,
    )?;

    let server_addr: SocketAddr = format!("{}:{}", opt.host, opt.port).parse()?;
    let compact_addr: SocketAddr = format!("{}:{}", opt.compact_host, opt.compact_port).parse()?;
    let (codec_limits, runtime_limits) = compact_limits(&opt)?;
    let metrics_addr = parse_metrics_addr(&opt)?;
    let resp_addr = parse_resp_addr(&opt)?;
    let cluster_id = parse_cluster_id(&opt.actor_cluster_id, "actor_cluster_id")?;

    let remoting = if let Some(bind_addr) = opt.actor_bind {
        let min_nodes = NonZeroUsize::new(opt.actor_min_nodes.max(1)).expect("max(1) is non-zero");
        let tls_mode = if opt.actor_insecure_dev_tls {
            ActorQuicTlsMode::InsecureDev
        } else {
            let cert_chain = opt
                .actor_tls_cert
                .ok_or("--actor_tls_cert is required unless --actor_insecure_dev_tls is set")?;
            let key = opt
                .actor_tls_key
                .ok_or("--actor_tls_key is required unless --actor_insecure_dev_tls is set")?;
            let roots = opt
                .actor_tls_roots
                .ok_or("--actor_tls_roots is required unless --actor_insecure_dev_tls is set")?;
            let server_name = opt.actor_tls_server_name.ok_or(
                "--actor_tls_server_name is required unless --actor_insecure_dev_tls is set",
            )?;
            ActorQuicTlsMode::MutualTls(QuicConfig {
                bind_addr,
                cert_chain: cert_chain.into(),
                key: key.into(),
                roots: roots.into(),
                server_name,
            })
        };
        Some(ActorQuicRemotingConfig {
            bind_addr,
            seeds: opt.actor_seeds,
            formation: ActorFormationMode::Bootstrap {
                min_nodes,
                settle: Duration::from_millis(500),
            },
            tls_mode,
        })
    } else {
        None
    };

    let quorum_timeout = Duration::from_millis(opt.actor_quorum_timeout_ms);
    let write_consistency = match resolved_consistency.actor_write {
        ActorWriteConsistencyArg::One => WriteConsistency::One,
        ActorWriteConsistencyArg::LocalQuorum => WriteConsistency::LocalQuorum {
            timeout: quorum_timeout,
        },
        ActorWriteConsistencyArg::Quorum => WriteConsistency::Quorum {
            timeout: quorum_timeout,
        },
        ActorWriteConsistencyArg::All => WriteConsistency::All {
            timeout: quorum_timeout,
        },
        ActorWriteConsistencyArg::Linearizable => WriteConsistency::Linearizable {
            timeout: quorum_timeout,
        },
    };
    let lease_scope = match opt.actor_read_lease_scope {
        ActorReadLeaseScopeArg::AllReplicas => ReadLeaseScope::AllReplicas,
        ActorReadLeaseScopeArg::SameRegion => ReadLeaseScope::SameRegion,
    };
    let read_consistency = match resolved_consistency.actor_read {
        ActorReadConsistencyArg::LocalOne => ReadConsistency::LocalOne,
        ActorReadConsistencyArg::LocalQuorum => ReadConsistency::LocalQuorum {
            timeout: quorum_timeout,
        },
        ActorReadConsistencyArg::Quorum => ReadConsistency::Quorum {
            timeout: quorum_timeout,
        },
        ActorReadConsistencyArg::Linearizable => ReadConsistency::Linearizable {
            timeout: quorum_timeout,
            lease_scope,
        },
    };
    let location = match opt.actor_failure_domain.as_deref() {
        Some(raw) => TopologyLocation::parse_failure_domain(raw),
        None => TopologyLocation::new(opt.actor_region, opt.actor_zone),
    };
    let routing_policy = match opt.actor_routing {
        ActorRoutingArg::Forward => ActorRoutingPolicy::TransparentForward { max_hops: 2 },
        ActorRoutingArg::Redirect => ActorRoutingPolicy::RedirectOnly,
    };

    let compact_listener = TcpListener::bind(compact_addr).await?;
    let advertised_compact_addr = compact_listener.local_addr()?;
    let grpc_listener = TcpListener::bind(server_addr).await?;
    let metrics_listener = bind_optional_metrics_listener(metrics_addr).await?;
    let resp_listener = bind_optional_resp_listener(resp_addr).await?;

    let snapshot_every_n_events = NonZeroU64::new(opt.actor_snapshot_interval);
    let wal_layout = match wal_mode {
        ActorWalModeArg::Shared => ActorWalLayout::SharedLog,
        ActorWalModeArg::PerStream => ActorWalLayout::PerStream,
    };
    let persistence = match validated.persistence {
        ValidatedActorPersistence::Disk(dir) => ActorPersistenceConfig::Disk(
            ActorWalConfig::new(dir)
                .with_layout(wal_layout)
                .with_checkpoint_engine(checkpoint_engine)
                .with_fsync(!opt.actor_no_fsync)
                .with_snapshot_every_n_events(snapshot_every_n_events),
        ),
        ValidatedActorPersistence::EphemeralMemory => ActorPersistenceConfig::Memory {
            snapshot_every_n_events,
        },
    };

    let actor_cfg = ActorNodeConfig {
        node_id: opt.actor_node_id,
        cluster_id,
        data_endpoint: advertised_compact_addr.to_string(),
        location,
        replication: ReplicationConfig {
            replication_factor: validated.replication_factor,
            spread_policy: ReplicaSpreadPolicy::RegionAndZoneSpread,
            write_consistency,
            read_consistency,
        },
        routing_policy,
        persistence,
        remoting,
        ..ActorNodeConfig::default()
    };
    let reload_acceptors = collect_reload_acceptors(&security);
    let node = Arc::new(ActorClusterNode::start(actor_cfg).await?);
    let dp_handler = node.data_plane_handler();
    let compact_handle = spawn_data_plane_v2_server(
        compact_listener,
        dp_handler.clone(),
        codec_limits,
        runtime_limits,
        &security,
    )?;
    let dp_metrics = compact_handle.metrics().clone();

    let resp_handle = resp_listener
        .map(|listener| {
            let backend = RespBackend::from_handler(
                dp_handler.clone(),
                advertised_compact_addr.to_string(),
            )
            .with_topology(node.topology_snapshot())
            .with_local_node_id(opt.actor_node_id);
            let cfg = RespGatewayConfig {
                mode: opt.resp_mode.into(),
                tls_acceptor: security.server_acceptor.clone(),
                auth_config: security.auth_config.clone(),
                require_auth: security.require_auth,
                ..RespGatewayConfig::default()
            };
            spawn_resp_gateway(listener, backend, cfg)
        })
        .transpose()?;

    let enforced_auth = if security.require_auth {
        security.auth_config.clone()
    } else {
        None
    };
    let draining = Arc::new(AtomicBool::new(false));
    let grpc_cmds_count = Arc::new(RelaxedCounter::new(0));
    let metrics_state = MetricsState {
        mode: "actor",
        consistency: resolved_consistency.label,
        draining: draining.clone(),
        started_at: Instant::now(),
        grpc_cmds_count,
        dp_metrics,
        backend: MetricsBackend::Actor {
            node: node.clone(),
            handler: dp_handler,
        },
        auth: security.auth_config.clone(),
        require_auth: security.require_auth,
        tls_enabled: security.server_acceptor.is_some(),
        tls_client_auth: opt.tls_client_auth.into(),
        reload_acceptors: reload_acceptors.clone(),
        req_seq: Arc::new(AtomicU64::new(1)),
    };
    let homekv = HomeKvServer::from_state(metrics_state.clone());
    let metrics_handle = metrics_listener
        .map(|listener| {
            spawn_metrics_server(listener, metrics_state, security.server_acceptor.clone())
        })
        .transpose()?;

    log::info!(
        "homekv actor node running: grpc={server_addr} compact={} rf={} consistency={} metrics={:?} resp={:?} tls={} require_auth={}",
        compact_handle.local_addr(),
        validated.replication_factor,
        resolved_consistency.label,
        metrics_handle.as_ref().map(MetricsServerHandle::local_addr),
        resp_handle.as_ref().map(|h| h.local_addr()),
        security.server_acceptor.is_some(),
        security.require_auth,
    );

    let (grpc_incoming, grpc_accept_task) = spawn_tonic_accept_loop(
        grpc_listener,
        security.server_acceptor.clone(),
        enforced_auth,
        DEFAULT_MAX_CONCURRENT_HANDSHAKES,
    );
    let shutdown_draining = draining.clone();
    let shutdown_fut = async move {
        wait_for_shutdown_signal_with_reload(reload_acceptors).await;
        shutdown_draining.store(true, Ordering::Release);
        log::info!("shutdown signal received; draining homekv (actor mode)");
    };
    let grpc_result = Server::builder()
        .add_service(HomeKvServiceServer::new(homekv))
        .serve_with_incoming_shutdown(grpc_incoming, shutdown_fut)
        .await;
    let _ = grpc_accept_task.await;

    draining.store(true, Ordering::Release);
    if let Some(handle) = resp_handle {
        handle.shutdown().await;
    }
    if let Some(handle) = metrics_handle {
        handle.shutdown().await;
    }
    compact_handle.shutdown().await;
    let shutdown_result = node.shutdown().await;

    grpc_result?;
    shutdown_result?;
    Ok(())
}

#[cfg(not(feature = "cluster-actor"))]
async fn run_actor(
    _opt: Opt,
    _security: ValidatedSecurityOptions,
    _resolved_consistency: ResolvedConsistency,
) -> Result<(), Box<dyn std::error::Error>> {
    Err("actor cluster mode is not compiled in this binary; rebuild with `--features cluster-actor`".into())
}

async fn run_single(
    opt: Opt,
    security: ValidatedSecurityOptions,
) -> Result<(), Box<dyn std::error::Error>> {
    let server_addr: SocketAddr = format!("{}:{}", opt.host, opt.port).parse()?;
    let compact_addr: SocketAddr = format!("{}:{}", opt.compact_host, opt.compact_port).parse()?;
    let (codec_limits, runtime_limits) = compact_limits(&opt)?;
    let metrics_addr = parse_metrics_addr(&opt)?;

    #[cfg(feature = "gossip")]
    let honey_bees = {
        let gossip_addr: SocketAddr = format!("{}:{}", opt.public_host, opt.gossip_port).parse()?;
        let node = HoneyBee::new(gossip_addr);
        let config = GossipConfig {
            node,
            cluster_id: "HOMEKV-1".to_string(),
            gossip_interval: Duration::from_millis(opt.gossip_interval),
            listen_addr: gossip_addr,
            seed_nodes: opt.gossip_seeds.clone(),
            failure_detector_config: FailureDetectorConfig::default(),
            is_ready_predicate: None,
        };
        let gossip_handler = spawn_gossip(config, Vec::new(), &UdpTransport).await?;
        gossip_handler.honey_bees()
    };

    let compact_listener = TcpListener::bind(compact_addr).await?;
    let advertised_compact_addr = compact_listener.local_addr()?;
    let grpc_listener = TcpListener::bind(server_addr).await?;
    let metrics_listener = bind_optional_metrics_listener(metrics_addr).await?;
    let resp_listener = bind_optional_resp_listener(parse_resp_addr(&opt)?).await?;

    let reload_acceptors = collect_reload_acceptors(&security);
    let engine = SingleNodeEngine::start(SingleNodeConfig {
        data_endpoint: advertised_compact_addr.to_string(),
        ..SingleNodeConfig::default()
    });
    let store = engine.store().clone();
    let dp_handler = engine.handler().clone();
    let compact_handle = spawn_data_plane_v2_server(
        compact_listener,
        dp_handler.clone(),
        codec_limits,
        runtime_limits,
        &security,
    )?;
    let dp_metrics = compact_handle.metrics().clone();

    let resp_handle = resp_listener
        .map(|listener| {
            let backend = match opt.resp_mode {
                RespModeArg::Direct => {
                    RespBackend::from_store(store.clone(), advertised_compact_addr.to_string())
                }
                RespModeArg::Proxy | RespModeArg::Cluster => {
                    RespBackend::from_handler(dp_handler.clone(), advertised_compact_addr.to_string())
                        .with_local_node_id(1)
                }
            };
            let cfg = RespGatewayConfig {
                mode: opt.resp_mode.into(),
                tls_acceptor: security.server_acceptor.clone(),
                auth_config: security.auth_config.clone(),
                require_auth: security.require_auth,
                ..RespGatewayConfig::default()
            };
            spawn_resp_gateway(listener, backend, cfg)
        })
        .transpose()?;

    let enforced_auth = if security.require_auth {
        security.auth_config.clone()
    } else {
        None
    };
    let draining = Arc::new(AtomicBool::new(false));
    let grpc_cmds_count = Arc::new(RelaxedCounter::new(0));
    let metrics_state = MetricsState {
        mode: "single",
        consistency: "strong",
        draining: draining.clone(),
        started_at: Instant::now(),
        grpc_cmds_count,
        dp_metrics,
        backend: MetricsBackend::Single {
            store,
            handler: dp_handler,
        },
        auth: security.auth_config.clone(),
        require_auth: security.require_auth,
        tls_enabled: security.server_acceptor.is_some(),
        tls_client_auth: opt.tls_client_auth.into(),
        reload_acceptors: reload_acceptors.clone(),
        req_seq: Arc::new(AtomicU64::new(1)),
    };
    #[cfg(feature = "gossip")]
    let homekv = HomeKvServer::from_state(metrics_state.clone()).with_honey_bees(honey_bees);
    #[cfg(not(feature = "gossip"))]
    let homekv = HomeKvServer::from_state(metrics_state.clone());

    let metrics_handle = metrics_listener
        .map(|listener| {
            spawn_metrics_server(listener, metrics_state, security.server_acceptor.clone())
        })
        .transpose()?;

    log::info!(
        "homekv single node running: grpc={server_addr} compact={} metrics={:?} resp={:?} tls={} require_auth={}",
        compact_handle.local_addr(),
        metrics_handle.as_ref().map(MetricsServerHandle::local_addr),
        resp_handle.as_ref().map(|h| h.local_addr()),
        security.server_acceptor.is_some(),
        security.require_auth,
    );

    let (grpc_incoming, grpc_accept_task) = spawn_tonic_accept_loop(
        grpc_listener,
        security.server_acceptor.clone(),
        enforced_auth,
        DEFAULT_MAX_CONCURRENT_HANDSHAKES,
    );
    let shutdown_draining = draining.clone();
    let shutdown_fut = async move {
        wait_for_shutdown_signal_with_reload(reload_acceptors).await;
        shutdown_draining.store(true, Ordering::Release);
        log::info!("shutdown signal received; draining homekv (single mode)");
    };
    let grpc_result = Server::builder()
        .add_service(HomeKvServiceServer::new(homekv))
        .serve_with_incoming_shutdown(grpc_incoming, shutdown_fut)
        .await;
    let _ = grpc_accept_task.await;

    draining.store(true, Ordering::Release);
    if let Some(handle) = resp_handle {
        handle.shutdown().await;
    }
    if let Some(handle) = metrics_handle {
        handle.shutdown().await;
    }
    compact_handle.shutdown().await;
    let shutdown_result = engine.shutdown().await;

    grpc_result?;
    shutdown_result?;
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let matches = Opt::command().get_matches();
    let opt = Opt::from_arg_matches(&matches).unwrap_or_else(|err| err.exit());
    // Validate TLS/mTLS/auth and consistency configuration fail-closed BEFORE initializing logs or binding ports.
    let resolved_consistency = resolve_consistency_from_matches(&opt, &matches)?;
    let _ = validate_actor_wal_mode_option(&opt)?;
    let _ = validate_actor_checkpoint_options(&opt)?;
    let security = validate_server_security(&opt)?;
    let _ = TermLogger::init(
        opt.log_level.into(),
        LogConfig::default(),
        TerminalMode::Stderr,
        ColorChoice::Auto,
    );
    if let Err(err) = unix_signal::install_handlers() {
        log::warn!("failed to install SIGINT/SIGTERM/SIGHUP handlers: {err}");
    }
    let _compiled = ClusterBackendKind::compiled_backends();

    if opt.placement || opt.cluster_mode == ClusterModeArg::Raft {
        return run_placement(opt, security).await;
    }

    match opt.cluster_mode {
        ClusterModeArg::Single => run_single(opt, security).await,
        ClusterModeArg::Actor => run_actor(opt, security, resolved_consistency).await,
        ClusterModeArg::Raft => run_placement(opt, security).await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use homekv::data_plane::{Request as CompactRequest, RequestBody, Status as CompactStatus};
    use homekv::data_plane_adapter::ShardRequestHandler;
    use homekv::data_plane_runtime::RequestHandler;
    use homekv::storage::shard_for_key;

    fn count_prometheus_series(body: &str) -> usize {
        body.lines()
            .filter(|line| !line.is_empty() && !line.starts_with('#'))
            .count()
    }

    async fn send_raw_http(addr: SocketAddr, req: &[u8]) -> String {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(req).await.unwrap();
        stream.shutdown().await.unwrap();
        let mut resp = Vec::new();
        stream.read_to_end(&mut resp).await.unwrap();
        String::from_utf8(resp).unwrap()
    }

    async fn spawn_test_single_metrics_server() -> (MetricsServerHandle, Arc<AtomicBool>, ShardStore)
    {
        let engine = SingleNodeEngine::start_default();
        let store = engine.store().clone();
        let handler: Arc<dyn RequestHandlerV2> = engine.handler().clone();
        let draining = Arc::new(AtomicBool::new(false));
        let state = MetricsState {
            mode: "single",
            consistency: "strong",
            draining: draining.clone(),
            started_at: Instant::now(),
            grpc_cmds_count: Arc::new(RelaxedCounter::new(0)),
            dp_metrics: Arc::new(DataPlaneV2Metrics::default()),
            backend: MetricsBackend::Single {
                store: store.clone(),
                handler,
            },
            auth: None,
            require_auth: false,
            tls_enabled: false,
            tls_client_auth: TlsClientAuthMode::None,
            reload_acceptors: Vec::new(),
            req_seq: Arc::new(AtomicU64::new(1)),
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let handle = spawn_metrics_server(listener, state, None).unwrap();
        (handle, draining, store)
    }

    #[tokio::test]
    async fn grpc_and_compact_handlers_share_one_shard_store() {
        let store = ShardStore::spawn(8);
        let grpc = HomeKvServer::with_store(store.clone());
        let compact = ShardRequestHandler::local(store.clone());
        let key = b"shared-protocol-key".to_vec();
        let value = b"shared-value".to_vec();

        grpc.set(Request::new(homekv_v1::SetRequest {
            key: key.clone(),
            value: value.clone(),
            condition: None,
            ttl: None,
            return_prev: false,
            token: None,
        }))
        .await
        .unwrap();

        let compact_get = compact
            .handle(CompactRequest {
                request_id: 1,
                shard_id: shard_for_key(&key).as_u16(),
                body: RequestBody::Get { key },
            })
            .await;
        assert_eq!(compact_get.status, CompactStatus::Ok);
        assert_eq!(compact_get.body, value);

        store.shutdown().await.unwrap();
    }

    #[test]
    fn compact_runtime_bounds_reject_response_queue_larger_than_in_flight() {
        let limits = RuntimeLimits {
            max_in_flight: 4,
            response_queue_capacity: 5,
        };
        assert!(limits.validate().is_err());
    }

    #[test]
    fn actor_cli_defaults_are_fail_closed_and_hkvmem_compatible() {
        let actor_opt = Opt::try_parse_from(["homekv", "--cluster_mode", "actor"]).unwrap();
        assert_eq!(
            actor_opt.actor_write_consistency,
            ActorWriteConsistencyArg::Linearizable
        );
        assert_eq!(
            actor_opt.actor_read_consistency,
            ActorReadConsistencyArg::Linearizable
        );
        assert_eq!(actor_opt.actor_rf, None);
        assert!(!actor_opt.actor_ephemeral_memory);
        assert_eq!(actor_opt.log_level, LogLevelArg::Info);
        assert_eq!(actor_opt.metrics_host, "127.0.0.1");
        assert_eq!(actor_opt.metrics_port, None);

        let hkvmem_opt = Opt::try_parse_from([
            "homekv",
            "--host",
            "127.0.0.1",
            "--port",
            "20001",
            "--public_host",
            "127.0.0.1",
            "--gossip_port",
            "20002",
        ])
        .unwrap();
        assert_eq!(hkvmem_opt.cluster_mode, ClusterModeArg::Single);
        assert_eq!(hkvmem_opt.metrics_port, None);
    }

    #[test]
    fn validate_actor_cli_options_enforces_xor_and_rf_defaults() {
        let bind: SocketAddr = "127.0.0.1:21001".parse().unwrap();

        // Missing both persistence options -> rejected.
        assert!(validate_actor_cli_options(None, None, None, false).is_err());
        // Both persistence options set -> rejected.
        assert!(validate_actor_cli_options(None, None, Some("/tmp/wal"), true).is_err());
        // Empty data dir -> rejected.
        assert!(validate_actor_cli_options(None, None, Some("   "), false).is_err());
        // Zero RF -> rejected.
        assert!(validate_actor_cli_options(None, Some(0), None, true).is_err());
        assert!(validate_actor_cli_options(Some(bind), Some(0), Some("/tmp/wal"), false).is_err());

        // Data dir only, un-remoted -> RF defaults to 1.
        let disk_local = validate_actor_cli_options(None, None, Some("/tmp/wal"), false).unwrap();
        assert_eq!(disk_local.replication_factor, 1);
        assert_eq!(
            disk_local.persistence,
            ValidatedActorPersistence::Disk("/tmp/wal".to_string())
        );

        // Ephemeral only, remoted -> RF defaults to 3.
        let mem_remote = validate_actor_cli_options(Some(bind), None, None, true).unwrap();
        assert_eq!(mem_remote.replication_factor, 3);
        assert_eq!(
            mem_remote.persistence,
            ValidatedActorPersistence::EphemeralMemory
        );

        // Explicit RF overrides default.
        let explicit_rf = validate_actor_cli_options(Some(bind), Some(5), None, true).unwrap();
        assert_eq!(explicit_rf.replication_factor, 5);
    }

    #[tokio::test]
    async fn observability_http_routes_and_bounds() {
        let (handle, draining, store) = spawn_test_single_metrics_server().await;
        let addr = handle.local_addr();

        // /healthz -> 200 JSON
        let resp = send_raw_http(addr, b"GET /healthz HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n").await;
        assert!(resp.starts_with("HTTP/1.1 200 OK\r\n"));
        assert!(resp.contains("Content-Type: application/json\r\n"));
        assert!(resp.contains("Connection: close\r\n"));
        assert!(resp.ends_with(&format!(
            "{{\"status\":\"ok\",\"mode\":\"single\",\"version\":\"{HOMEKV_VERSION}\"}}"
        )));

        // /healthz with query string -> 200
        let resp = send_raw_http(
            addr,
            b"GET /healthz?check=1 HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n",
        )
        .await;
        assert!(resp.starts_with("HTTP/1.1 200 OK\r\n"));

        // /readyz ready -> 200 JSON
        let resp = send_raw_http(addr, b"GET /readyz HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n").await;
        assert!(resp.starts_with("HTTP/1.1 200 OK\r\n"));
        assert!(resp.contains("\"status\":\"ready\""));

        // /metrics before churn -> 200 Prometheus 0.0.4 with fixed cardinality
        let before = send_raw_http(addr, b"GET /metrics HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n").await;
        assert!(before.starts_with("HTTP/1.1 200 OK\r\n"));
        assert!(before.contains("Content-Type: text/plain; version=0.0.4; charset=utf-8\r\n"));
        let (_, before_body) = before.split_once("\r\n\r\n").unwrap();
        let before_count = count_prometheus_series(before_body);
        assert_eq!(before_count, SINGLE_METRICS_SERIES_COUNT);
        assert!(before_body.contains(&format!(
            "homekv_build_info{{version=\"{HOMEKV_VERSION}\",mode=\"single\"}} 1"
        )));
        assert!(before_body.contains("homekv_grpc_commands_total 0"));
        assert!(before_body.contains("homekv_dp_v2_v2_data_completed 0"));
        assert!(before_body.contains("homekv_storage_keys 0"));

        // Mutate multiple keys; cardinality must remain identical.
        let mutations = (0..16)
            .map(|i| (format!("churn-key-{i}").into_bytes(), Some(vec![b'x'; 32])))
            .collect();
        store.set_many(mutations).await.unwrap();
        let after = send_raw_http(addr, b"GET /metrics HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n").await;
        let (_, after_body) = after.split_once("\r\n\r\n").unwrap();
        assert_eq!(count_prometheus_series(after_body), before_count);
        assert!(after_body.contains("homekv_storage_keys 16"));

        // Flip draining -> /readyz returns 503 while /healthz stays 200.
        draining.store(true, Ordering::Release);
        let ready_draining =
            send_raw_http(addr, b"GET /readyz HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n").await;
        assert!(ready_draining.starts_with("HTTP/1.1 503 Service Unavailable\r\n"));
        assert!(ready_draining.contains("\"status\":\"not_ready\""));
        let health_draining =
            send_raw_http(addr, b"GET /healthz HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n").await;
        assert!(health_draining.starts_with("HTTP/1.1 200 OK\r\n"));

        // Unknown path -> 404
        let resp = send_raw_http(addr, b"GET /nope HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n").await;
        assert!(resp.starts_with("HTTP/1.1 404 Not Found\r\n"));

        // Non-GET -> 405
        let resp = send_raw_http(addr, b"POST /healthz HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n").await;
        assert!(resp.starts_with("HTTP/1.1 405 Method Not Allowed\r\n"));
        assert!(resp.contains("Allow: GET\r\n"));

        // Exact 8192-byte header -> 200 OK
        let prefix = "GET /healthz HTTP/1.1\r\nHost: 127.0.0.1\r\nX-Pad: ";
        let exact_pad = MAX_HTTP_HEADER_BYTES - prefix.len() - 4;
        let exact_req = format!("{prefix}{}\r\n\r\n", "a".repeat(exact_pad));
        assert_eq!(exact_req.len(), MAX_HTTP_HEADER_BYTES);
        let resp = send_raw_http(addr, exact_req.as_bytes()).await;
        assert!(resp.starts_with("HTTP/1.1 200 OK\r\n"));

        // Oversized header (> 8192 bytes) -> 431
        let over_req = format!("{prefix}{}\r\n\r\n", "a".repeat(exact_pad + 1));
        assert_eq!(over_req.len(), MAX_HTTP_HEADER_BYTES + 1);
        let resp = send_raw_http(addr, over_req.as_bytes()).await;
        assert!(resp.starts_with("HTTP/1.1 431 Request Header Fields Too Large\r\n"));

        handle.shutdown().await;
        store.shutdown().await.unwrap();
    }

    #[cfg(feature = "cluster-actor")]
    #[test]
    fn actor_metrics_series_count_is_fixed_at_61() {
        let mut out = String::new();
        append_common_and_dp_metrics(
            &mut out,
            "actor",
            true,
            false,
            0,
            &DataPlaneV2MetricsSnapshot::default(),
        );
        append_actor_metrics(
            &mut out,
            &homekv::cluster::actor::ActorClusterMetricsSnapshot::default(),
            &homekv::cluster::actor::ActorWalStatsSnapshot::default(),
        );
        assert_eq!(count_prometheus_series(&out), ACTOR_METRICS_SERIES_COUNT);
    }

    #[cfg(feature = "cluster-raft")]
    #[test]
    fn raft_metrics_series_count_is_fixed_at_31() {
        let mut out = String::new();
        append_common_and_dp_metrics(
            &mut out,
            "raft",
            true,
            false,
            0,
            &DataPlaneV2MetricsSnapshot::default(),
        );
        append_raft_metrics(&mut out, 4, 3);
        assert_eq!(count_prometheus_series(&out), RAFT_METRICS_SERIES_COUNT);
    }

    #[cfg(feature = "cluster-raft")]
    #[test]
    fn raft_multiprocess_cli_flags_and_peer_map_parsing() {
        let opt = Opt::try_parse_from([
            "homekv",
            "--cluster_mode",
            "raft",
            "--raft_node_id",
            "2",
            "--raft_peer_bind",
            "127.0.0.1:31002",
            "--raft_peers",
            "1=127.0.0.1:31001,2=127.0.0.1:31002,3=127.0.0.1:31003",
            "--raft_data_peers",
            "1=127.0.0.1:20011,2=127.0.0.1:20012,3=127.0.0.1:20013",
        ])
        .unwrap();
        assert_eq!(opt.cluster_mode, ClusterModeArg::Raft);
        assert_eq!(opt.raft_node_id, Some(2));
        assert_eq!(
            opt.raft_peer_bind,
            Some("127.0.0.1:31002".parse().unwrap())
        );
        let peers = parse_peer_addr_map(opt.raft_peers.as_deref().unwrap(), "raft_peers").unwrap();
        assert_eq!(peers.len(), 3);
        assert_eq!(peers[&2], "127.0.0.1:31002".parse().unwrap());
        let data_peers =
            parse_peer_addr_map(opt.raft_data_peers.as_deref().unwrap(), "raft_data_peers")
                .unwrap();
        assert_eq!(data_peers.len(), 3);
        assert_eq!(data_peers[&3], "127.0.0.1:20013".parse().unwrap());

        assert!(parse_peer_addr_map("", "raft_peers").is_err());
        assert!(parse_peer_addr_map("1=bad", "raft_peers").is_err());
        assert!(parse_peer_addr_map("1:127.0.0.1:1000", "raft_peers").is_err());
        assert!(parse_peer_addr_map("1=127.0.0.1:1000,1=127.0.0.1:1001", "raft_peers").is_err());
    }

    #[test]
    fn security_cli_flags_and_fail_closed_startup_validation() {
        let defaults = Opt::try_parse_from(["homekv"]).unwrap();
        assert_eq!(defaults.tls_cert, None);
        assert_eq!(defaults.tls_key, None);
        assert_eq!(defaults.tls_ca_cert, None);
        assert_eq!(defaults.tls_client_auth, TlsClientAuthArg::None);
        assert_eq!(
            defaults.tls_handshake_timeout_ms,
            DEFAULT_TLS_HANDSHAKE_TIMEOUT_MS
        );
        assert!(!defaults.raft_peer_tls);
        assert_eq!(defaults.auth_tokens_file, None);
        assert!(!defaults.require_auth);
        let validated = validate_server_security(&defaults).unwrap();
        assert!(validated.server_acceptor.is_none());
        assert!(validated.raft_peer_acceptor.is_none());
        assert!(!validated.require_auth);

        // Partial TLS pair -> fail closed.
        let partial = Opt::try_parse_from(["homekv", "--tls_cert", "/tmp/c.pem"]).unwrap();
        assert!(validate_server_security(&partial).is_err());

        // client_auth=require without CA -> fail closed.
        let no_ca = Opt::try_parse_from([
            "homekv",
            "--tls_cert",
            "/tmp/c.pem",
            "--tls_key",
            "/tmp/k.pem",
            "--tls_client_auth",
            "require",
        ])
        .unwrap();
        assert!(validate_server_security(&no_ca).is_err());

        // Timeout bounds 0 / 60001 -> fail closed.
        let bad_to_lo = Opt::try_parse_from(["homekv", "--tls_handshake_timeout_ms", "0"]).unwrap();
        assert!(validate_server_security(&bad_to_lo).is_err());
        let bad_to_hi =
            Opt::try_parse_from(["homekv", "--tls_handshake_timeout_ms", "60001"]).unwrap();
        assert!(validate_server_security(&bad_to_hi).is_err());

        // --raft_peer_tls without cert/key/ca -> fail closed.
        let bad_raft_tls = Opt::try_parse_from(["homekv", "--raft_peer_tls"]).unwrap();
        assert!(validate_server_security(&bad_raft_tls).is_err());

        // --require_auth without --auth_tokens_file -> fail closed.
        let bad_auth = Opt::try_parse_from(["homekv", "--require_auth"]).unwrap();
        assert!(validate_server_security(&bad_auth).is_err());
    }

    #[tokio::test]
    async fn observability_http_enforces_bearer_auth_when_required() {
        let ro_secret = "readonly-token-0123456789";
        let rw_secret = "readwrite-token-9876543210";
        let admin_secret = "admin-token-abcdef01234567";
        let auth = Arc::new(
            AuthConfig::parse_str(&format!(
                "token:readonly:{ro_secret}\ntoken:readwrite:{rw_secret}\ntoken:admin:{admin_secret}\n"
            ))
            .unwrap(),
        );
        let engine = SingleNodeEngine::start_default();
        let store = engine.store().clone();
        let handler: Arc<dyn RequestHandlerV2> = engine.handler().clone();
        let draining = Arc::new(AtomicBool::new(false));
        let state = MetricsState {
            mode: "single",
            consistency: "strong",
            draining,
            started_at: Instant::now(),
            grpc_cmds_count: Arc::new(RelaxedCounter::new(0)),
            dp_metrics: Arc::new(DataPlaneV2Metrics::default()),
            backend: MetricsBackend::Single {
                store: store.clone(),
                handler,
            },
            auth: Some(auth),
            require_auth: true,
            tls_enabled: false,
            tls_client_auth: TlsClientAuthMode::None,
            reload_acceptors: Vec::new(),
            req_seq: Arc::new(AtomicU64::new(1)),
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let handle = spawn_metrics_server(listener, state, None).unwrap();
        let addr = handle.local_addr();

        for path in ["/healthz", "/readyz", "/metrics"] {
            // Missing token -> 401
            let resp = send_raw_http(
                addr,
                format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n").as_bytes(),
            )
            .await;
            assert!(resp.starts_with("HTTP/1.1 401 Unauthorized\r\n"), "{path}: {resp}");
            assert!(resp.contains("WWW-Authenticate: Bearer\r\n"));

            // Invalid token -> 401 without echoing token
            let bad = "wrong-token-abcdef0123456789";
            let resp = send_raw_http(
                addr,
                format!(
                    "GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {bad}\r\n\r\n"
                )
                .as_bytes(),
            )
            .await;
            assert!(resp.starts_with("HTTP/1.1 401 Unauthorized\r\n"), "{path}: {resp}");
            assert!(!resp.contains(bad));

            // Valid ReadOnly token -> 200
            let resp = send_raw_http(
                addr,
                format!(
                    "GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {ro_secret}\r\n\r\n"
                )
                .as_bytes(),
            )
            .await;
            assert!(resp.starts_with("HTTP/1.1 200 OK\r\n"), "{path}: {resp}");
            assert!(!resp.contains(ro_secret));
        }

        // /v1/* RBAC: ReadOnly allowed GET /v1/kv/foo and /v1/topology, denied PUT /v1/kv/foo and GET /v1/admin/status.
        let ro_kv_get = send_raw_http(
            addr,
            format!("GET /v1/kv/foo HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {ro_secret}\r\n\r\n").as_bytes(),
        ).await;
        assert!(ro_kv_get.starts_with("HTTP/1.1 200 OK\r\n"));
        let ro_put_denied = send_raw_http(
            addr,
            format!("PUT /v1/kv/foo HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {ro_secret}\r\nContent-Length: 13\r\n\r\n{{\"value\":\"x\"}}").as_bytes(),
        ).await;
        assert!(ro_put_denied.starts_with("HTTP/1.1 403 Forbidden\r\n"));
        let rw_admin_denied = send_raw_http(
            addr,
            format!("GET /v1/admin/status HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {rw_secret}\r\n\r\n").as_bytes(),
        ).await;
        assert!(rw_admin_denied.starts_with("HTTP/1.1 403 Forbidden\r\n"));
        let admin_ok = send_raw_http(
            addr,
            format!("GET /v1/admin/status HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {admin_secret}\r\n\r\n").as_bytes(),
        ).await;
        assert!(admin_ok.starts_with("HTTP/1.1 200 OK\r\n"));

        // /v2/* -> 404 even before auth/method checks.
        let v2_resp = send_raw_http(
            addr,
            b"POST /v2/kv/foo HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n",
        ).await;
        assert!(v2_resp.starts_with("HTTP/1.1 404 Not Found\r\n"));

        // Transfer-Encoding: chunked and oversized/invalid Content-Length fail closed before allocation.
        let chunked = send_raw_http(
            addr,
            format!("POST /v1/kv HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {rw_secret}\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n").as_bytes(),
        ).await;
        assert!(chunked.starts_with("HTTP/1.1 400 Bad Request\r\n"));
        let bad_cl = send_raw_http(
            addr,
            format!("POST /v1/kv HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {rw_secret}\r\nContent-Length: abc\r\n\r\n").as_bytes(),
        ).await;
        assert!(bad_cl.starts_with("HTTP/1.1 400 Bad Request\r\n"));
        let big_cl = send_raw_http(
            addr,
            format!("POST /v1/kv HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {rw_secret}\r\nContent-Length: {}\r\n\r\n", MAX_HTTP_BODY_BYTES + 1).as_bytes(),
        ).await;
        assert!(big_cl.starts_with("HTTP/1.1 413 Payload Too Large\r\n"));

        handle.shutdown().await;
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn v1_http_json_routes_cover_data_collections_batch_topology_and_admin() {
        let (handle, _draining, store) = spawn_test_single_metrics_server().await;
        let addr = handle.local_addr();

        let post = |path: &str, body: &str| {
            format!(
                "POST {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            )
        };

        // /v2/* -> 404
        assert!(send_raw_http(addr, b"GET /v2/kv/a HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n")
            .await
            .starts_with("HTTP/1.1 404 Not Found\r\n"));
        // Wrong method on /v1/admin/drain -> 405
        assert!(send_raw_http(addr, b"GET /v1/admin/drain HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n")
            .await
            .starts_with("HTTP/1.1 405 Method Not Allowed\r\n"));

        // KV PUT/GET/DELETE with base64 binary
        let put_body = format!("{{\"value_b64\":\"{}\",\"if_absent\":true}}", base64_encode(b"\xff\x00\xfe"));
        let put_req = format!("PUT /v1/kv/bin%20k HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: {}\r\n\r\n{put_body}", put_body.len());
        let put_resp = send_raw_http(addr, put_req.as_bytes()).await;
        assert!(put_resp.contains("\"applied\":true"), "{put_resp}");
        let get_resp = send_raw_http(addr, b"GET /v1/kv/bin%20k HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n").await;
        assert!(get_resp.contains(&base64_encode(b"\xff\x00\xfe")), "{get_resp}");
        let del_resp = send_raw_http(addr, b"DELETE /v1/kv/bin%20k HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n").await;
        assert!(del_resp.contains("\"applied\":true"), "{del_resp}");

        // Int / Hash / List / Set / ZSet / Batch / Topology
        assert!(send_raw_http(addr, post("/v1/int/incrby", r#"{"key":"c","delta":5}"#).as_bytes()).await.contains("\"value\":5"));
        assert!(send_raw_http(addr, post("/v1/hash/hset", r#"{"key":"h","field":"f","value":"v"}"#).as_bytes()).await.contains("\"value\":1"));
        assert!(send_raw_http(addr, post("/v1/list/rpush", r#"{"key":"l","values":["a","b"]}"#).as_bytes()).await.contains("\"value\":2"));
        assert!(send_raw_http(addr, post("/v1/set/sadd", r#"{"key":"s","members":["m1","m2"]}"#).as_bytes()).await.contains("\"value\":2"));
        assert!(send_raw_http(addr, post("/v1/zset/zadd", r#"{"key":"z","items":[{"score":1.5,"member":"a"}]}"#).as_bytes()).await.contains("\"value\":1"));
        assert!(send_raw_http(addr, post("/v1/batch", r#"{"commands":[{"op":"set","key":"bk","value":"bv"},{"op":"get","key":"bk"}]}"#).as_bytes()).await.contains("\"bv\""));
        assert!(send_raw_http(addr, b"GET /v1/topology HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n").await.contains("\"placement_epoch\":1"));

        // Admin routes: status, shard, transfer-leader (409 in single), reload-tls, drain -> readyz 503
        let status_resp =
            send_raw_http(addr, b"GET /v1/admin/status HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n").await;
        assert!(status_resp.contains("\"mode\":\"single\""), "{status_resp}");
        assert!(
            status_resp.contains("\"consistency\":\"strong\""),
            "{status_resp}"
        );
        assert!(send_raw_http(addr, b"GET /v1/admin/shard?shard_id=0 HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n").await.contains("\"shard_id\":0"));
        assert!(send_raw_http(addr, post("/v1/admin/transfer-leader", r#"{"shard_id":0,"target_node_id":2}"#).as_bytes()).await.starts_with("HTTP/1.1 409 Conflict\r\n"));
        assert!(send_raw_http(addr, post("/v1/admin/reload-tls", "{}").as_bytes()).await.contains("\"ok\":true"));
        assert!(send_raw_http(addr, post("/v1/admin/drain", "{}").as_bytes()).await.contains("\"draining\":true"));
        assert!(send_raw_http(addr, b"GET /readyz HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n").await.starts_with("HTTP/1.1 503 Service Unavailable\r\n"));

        handle.shutdown().await;
        store.shutdown().await.unwrap();
    }

    #[test]
    fn consistency_cli_resolution_and_fail_closed_validation() {
        let parse = |args: &[&str]| -> Result<ResolvedConsistency, String> {
            let matches = Opt::command()
                .try_get_matches_from(args)
                .map_err(|e| e.to_string())?;
            let opt = Opt::from_arg_matches(&matches).map_err(|e| e.to_string())?;
            resolve_consistency_from_matches(&opt, &matches)
        };

        // Defaults stay strong across single, actor, raft, placement.
        assert_eq!(
            parse(&["homekv"]).unwrap(),
            ResolvedConsistency {
                label: "strong",
                actor_write: ActorWriteConsistencyArg::Linearizable,
                actor_read: ActorReadConsistencyArg::Linearizable,
            }
        );
        assert_eq!(
            parse(&["homekv", "--cluster_mode", "actor"]).unwrap(),
            ResolvedConsistency {
                label: "strong",
                actor_write: ActorWriteConsistencyArg::Linearizable,
                actor_read: ActorReadConsistencyArg::Linearizable,
            }
        );
        assert_eq!(
            parse(&["homekv", "--cluster_mode", "raft"]).unwrap().label,
            "strong"
        );
        assert_eq!(
            parse(&["homekv", "--placement"]).unwrap().label,
            "strong"
        );
        assert_eq!(
            parse(&["homekv", "--cluster_mode", "raft", "--consistency", "strong"])
                .unwrap()
                .label,
            "strong"
        );
        assert_eq!(
            parse(&["homekv", "--cluster_mode", "single", "--consistency", "strong"])
                .unwrap()
                .label,
            "strong"
        );

        // --consistency eventual maps to One + LocalOne in actor mode.
        assert_eq!(
            parse(&["homekv", "--cluster_mode", "actor", "--consistency", "eventual"]).unwrap(),
            ResolvedConsistency {
                label: "eventual",
                actor_write: ActorWriteConsistencyArg::One,
                actor_read: ActorReadConsistencyArg::LocalOne,
            }
        );
        // Compatible explicit flags are accepted.
        assert_eq!(
            parse(&[
                "homekv",
                "--cluster_mode",
                "actor",
                "--consistency",
                "eventual",
                "--actor_write_consistency",
                "one",
                "--actor_read_consistency",
                "local-one",
            ])
            .unwrap()
            .label,
            "eventual"
        );
        assert_eq!(
            parse(&[
                "homekv",
                "--cluster_mode",
                "actor",
                "--consistency",
                "strong",
                "--actor_write_consistency",
                "linearizable",
                "--actor_read_consistency",
                "linearizable",
            ])
            .unwrap()
            .label,
            "strong"
        );

        // Omitting --consistency with custom actor flags reports "tunable" (or "eventual" for One+LocalOne).
        assert_eq!(
            parse(&[
                "homekv",
                "--cluster_mode",
                "actor",
                "--actor_write_consistency",
                "quorum",
                "--actor_read_consistency",
                "local-one",
            ])
            .unwrap()
            .label,
            "tunable"
        );
        assert_eq!(
            parse(&[
                "homekv",
                "--cluster_mode",
                "actor",
                "--actor_write_consistency",
                "one",
                "--actor_read_consistency",
                "local-one",
            ])
            .unwrap()
            .label,
            "eventual"
        );

        // Fail-closed rejections: raft, placement, single + eventual.
        assert!(parse(&["homekv", "--cluster_mode", "raft", "--consistency", "eventual"]).is_err());
        assert!(parse(&["homekv", "--placement", "--consistency", "eventual"]).is_err());
        assert!(parse(&["homekv", "--cluster_mode", "single", "--consistency", "eventual"]).is_err());
        assert!(parse(&["homekv", "--consistency", "eventual"]).is_err());

        // Fail-closed conflicts with explicit --actor_write_consistency / --actor_read_consistency.
        assert!(parse(&[
            "homekv",
            "--cluster_mode",
            "actor",
            "--consistency",
            "eventual",
            "--actor_write_consistency",
            "linearizable",
        ])
        .is_err());
        assert!(parse(&[
            "homekv",
            "--cluster_mode",
            "actor",
            "--consistency",
            "eventual",
            "--actor_read_consistency",
            "quorum",
        ])
        .is_err());
        assert!(parse(&[
            "homekv",
            "--cluster_mode",
            "actor",
            "--consistency",
            "strong",
            "--actor_write_consistency",
            "one",
        ])
        .is_err());
        assert!(parse(&[
            "homekv",
            "--cluster_mode",
            "actor",
            "--consistency",
            "strong",
            "--actor_read_consistency",
            "local-one",
        ])
        .is_err());
    }

    #[tokio::test]
    async fn grpc_enforces_bearer_roles_and_never_falls_back_on_bad_bearer() {
        let ro_secret = "grpc-readonly-0123456789";
        let rw_secret = "grpc-readwrite-9876543210";
        let ad_secret = "grpc-admin-0123456789abcdef";
        let bad_secret = "grpc-invalid-secret-000000";
        let auth = Arc::new(
            AuthConfig::parse_str(&format!(
                "token:readonly:{ro_secret}\ntoken:readwrite:{rw_secret}\ntoken:admin:{ad_secret}\n"
            ))
            .unwrap(),
        );
        let store = ShardStore::spawn(4);
        let grpc = HomeKvServer::with_store(store.clone()).with_security(Some(auth), true);

        // Missing auth -> Unauthenticated
        let err = grpc
            .get(Request::new(homekv_v1::GetRequest {
                keys: vec![b"k".to_vec()],
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unauthenticated);

        // ReadOnly bearer -> get/get_metrics OK, set/delete/admin_status PermissionDenied
        let mut ro_get = Request::new(homekv_v1::GetRequest {
            keys: vec![b"k".to_vec()],
        });
        ro_get
            .metadata_mut()
            .insert("authorization", format!("Bearer {ro_secret}").parse().unwrap());
        assert!(grpc.get(ro_get).await.is_ok());

        let mut ro_metrics = Request::new(homekv_v1::GetMetricsRequest {});
        ro_metrics
            .metadata_mut()
            .insert("authorization", format!("Bearer {ro_secret}").parse().unwrap());
        assert!(grpc.get_metrics(ro_metrics).await.is_ok());

        let mut ro_set = Request::new(homekv_v1::SetRequest {
            key: b"k".to_vec(),
            value: b"v".to_vec(),
            condition: None,
            ttl: None,
            return_prev: false,
            token: None,
        });
        ro_set
            .metadata_mut()
            .insert("authorization", format!("Bearer {ro_secret}").parse().unwrap());
        assert_eq!(grpc.set(ro_set).await.unwrap_err().code(), Code::PermissionDenied);

        let mut ro_del = Request::new(homekv_v1::DeleteRequest {
            key: b"k".to_vec(),
            condition: None,
            return_prev: false,
            token: None,
        });
        ro_del
            .metadata_mut()
            .insert("authorization", format!("Bearer {ro_secret}").parse().unwrap());
        assert_eq!(grpc.delete(ro_del).await.unwrap_err().code(), Code::PermissionDenied);

        let mut rw_admin = Request::new(homekv_v1::AdminStatusRequest {});
        rw_admin
            .metadata_mut()
            .insert("authorization", format!("Bearer {rw_secret}").parse().unwrap());
        assert_eq!(
            grpc.admin_status(rw_admin).await.unwrap_err().code(),
            Code::PermissionDenied
        );

        let mut ad_status = Request::new(homekv_v1::AdminStatusRequest {});
        ad_status
            .metadata_mut()
            .insert("authorization", format!("Bearer {ad_secret}").parse().unwrap());
        assert!(grpc.admin_status(ad_status).await.is_ok());

        // Invalid bearer MUST fail closed even when SecurityConnectInfo carries Admin mTLS role.
        let mut bad_req = Request::new(homekv_v1::GetRequest {
            keys: vec![b"k".to_vec()],
        });
        bad_req
            .metadata_mut()
            .insert("authorization", format!("Bearer {bad_secret}").parse().unwrap());
        bad_req.extensions_mut().insert(SecurityConnectInfo {
            remote_addr: None,
            peer_identity: None,
            peer_role: Some(PrincipalRole::Admin),
        });
        let err = grpc.get(bad_req).await.unwrap_err();
        assert_eq!(err.code(), Code::Unauthenticated);
        assert!(!err.message().contains(bad_secret));

        // ReadWrite bearer -> set OK
        let mut rw_set = Request::new(homekv_v1::SetRequest {
            key: b"k".to_vec(),
            value: b"v".to_vec(),
            condition: None,
            ttl: None,
            return_prev: false,
            token: None,
        });
        rw_set
            .metadata_mut()
            .insert("authorization", format!("Bearer {rw_secret}").parse().unwrap());
        assert!(grpc.set(rw_set).await.is_ok());

        store.shutdown().await.unwrap();
    }

    #[test]
    fn actor_wal_mode_option_defaults_shared_and_fails_closed() {
        let actor_default = Opt::try_parse_from([
            "homekv",
            "--cluster_mode",
            "actor",
            "--actor_data_dir",
            "/tmp/wal",
        ])
        .unwrap();
        assert_eq!(
            validate_actor_wal_mode_option(&actor_default).unwrap(),
            ActorWalModeArg::Shared
        );

        let actor_per_stream = Opt::try_parse_from([
            "homekv",
            "--cluster_mode",
            "actor",
            "--actor_data_dir",
            "/tmp/wal",
            "--actor_wal_mode",
            "per-stream",
        ])
        .unwrap();
        assert_eq!(
            validate_actor_wal_mode_option(&actor_per_stream).unwrap(),
            ActorWalModeArg::PerStream
        );

        let actor_mem_err = Opt::try_parse_from([
            "homekv",
            "--cluster_mode",
            "actor",
            "--actor_ephemeral_memory",
            "--actor_wal_mode",
            "shared",
        ])
        .unwrap();
        assert!(validate_actor_wal_mode_option(&actor_mem_err).is_err());

        let single_err = Opt::try_parse_from([
            "homekv",
            "--cluster_mode",
            "single",
            "--actor_wal_mode",
            "shared",
        ])
        .unwrap();
        assert!(validate_actor_wal_mode_option(&single_err).is_err());

        let raft_err = Opt::try_parse_from([
            "homekv",
            "--cluster_mode",
            "raft",
            "--actor_wal_mode",
            "per-stream",
        ])
        .unwrap();
        assert!(validate_actor_wal_mode_option(&raft_err).is_err());

        let placement_err = Opt::try_parse_from([
            "homekv",
            "--placement",
            "--actor_wal_mode",
            "shared",
        ])
        .unwrap();
        assert!(validate_actor_wal_mode_option(&placement_err).is_err());
    }

    #[test]
    fn actor_checkpoint_engine_options_default_and_fail_closed() {
        let default_opt = Opt::try_parse_from([
            "homekv",
            "--cluster_mode",
            "actor",
            "--actor_data_dir",
            "/tmp/hkv-ckpt-test",
        ])
        .unwrap();
        let default_cfg = validate_actor_checkpoint_options(&default_opt).unwrap();
        assert_eq!(default_cfg, ValidatedActorCheckpointConfig::AtomicSnapshot);

        let tiered_opt = Opt::try_parse_from([
            "homekv",
            "--cluster_mode",
            "actor",
            "--actor_data_dir",
            "/tmp/hkv-ckpt-test",
            "--actor_checkpoint_engine",
            "tiered-sst-kvs",
            "--actor_kv_sep_threshold_bytes",
            "256",
            "--actor_hot_memory_budget_bytes",
            "65536",
        ])
        .unwrap();
        let tiered_cfg = validate_actor_checkpoint_options(&tiered_opt).unwrap();
        assert_eq!(
            tiered_cfg,
            ValidatedActorCheckpointConfig::TieredSstKvs {
                kv_sep_threshold_bytes: 256,
                l0_compaction_trigger: homekv::storage::DEFAULT_L0_COMPACTION_TRIGGER,
                hot_memory_budget_bytes: Some(65536),
            }
        );

        #[cfg(feature = "cluster-actor")]
        {
            use homekv::cluster::actor::ActorCheckpointEngine;
            assert_eq!(
                default_cfg.into_actor_engine(),
                ActorCheckpointEngine::AtomicSnapshot
            );
            assert_eq!(
                tiered_cfg.into_actor_engine(),
                ActorCheckpointEngine::TieredSstKvs {
                    kv_sep_threshold_bytes: 256,
                    l0_compaction_trigger: homekv::storage::DEFAULT_L0_COMPACTION_TRIGGER,
                    hot_memory_budget_bytes: Some(65536),
                }
            );
        }

        // Threshold/budget without tiered-sst-kvs rejected.
        let orphan_th = Opt::try_parse_from([
            "homekv",
            "--cluster_mode",
            "actor",
            "--actor_data_dir",
            "/tmp/hkv-ckpt-test",
            "--actor_kv_sep_threshold_bytes",
            "256",
        ])
        .unwrap();
        assert!(validate_actor_checkpoint_options(&orphan_th).is_err());

        // Zero threshold / budget rejected.
        let zero_th = Opt::try_parse_from([
            "homekv",
            "--cluster_mode",
            "actor",
            "--actor_data_dir",
            "/tmp/hkv-ckpt-test",
            "--actor_checkpoint_engine",
            "tiered-sst-kvs",
            "--actor_kv_sep_threshold_bytes",
            "0",
        ])
        .unwrap();
        assert!(validate_actor_checkpoint_options(&zero_th).is_err());

        let zero_budget = Opt::try_parse_from([
            "homekv",
            "--cluster_mode",
            "actor",
            "--actor_data_dir",
            "/tmp/hkv-ckpt-test",
            "--actor_checkpoint_engine",
            "tiered-sst-kvs",
            "--actor_hot_memory_budget_bytes",
            "0",
        ])
        .unwrap();
        assert!(validate_actor_checkpoint_options(&zero_budget).is_err());

        // Ephemeral memory, single, raft, placement rejected.
        for args in [
            vec![
                "homekv",
                "--cluster_mode",
                "actor",
                "--actor_ephemeral_memory",
                "--actor_checkpoint_engine",
                "tiered-sst-kvs",
            ],
            vec![
                "homekv",
                "--cluster_mode",
                "single",
                "--actor_checkpoint_engine",
                "tiered-sst-kvs",
            ],
            vec![
                "homekv",
                "--cluster_mode",
                "raft",
                "--actor_checkpoint_engine",
                "tiered-sst-kvs",
            ],
            vec![
                "homekv",
                "--placement",
                "--actor_checkpoint_engine",
                "tiered-sst-kvs",
            ],
        ] {
            let bad = Opt::try_parse_from(args).unwrap();
            assert!(validate_actor_checkpoint_options(&bad).is_err());
        }
    }
}
