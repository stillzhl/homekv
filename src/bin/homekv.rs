use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use atomic_counter::{AtomicCounter, RelaxedCounter};
use clap::{Parser, ValueEnum};
use simplelog::{ColorChoice, Config as LogConfig, LevelFilter, TermLogger, TerminalMode};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
#[cfg(test)]
use tokio::net::TcpStream;
use tokio::sync::{watch, Semaphore};
use tonic::transport::Server;
use tonic::{Code, Request, Response, Status};

use homekv::cluster::ClusterBackendKind;
#[cfg(feature = "cluster-actor")]
use homekv::data_model::{DataCommand, DataResponse, DeleteCondition, SetCondition, TtlSpec};
use homekv::data_plane::{CodecLimits, CodecLimitsV2};
use homekv::data_plane_runtime::{
    serve_listener_v2_with_metrics, serve_stream_v2_with_metrics, DataPlaneV2Metrics,
    DataPlaneV2MetricsSnapshot, RequestHandlerV2, RuntimeError, RuntimeLimits,
};
use homekv::security::{
    find_http_header_value, peek_and_authenticate_connection, security_error_to_grpc_status,
    set_tcp_nodelay, spawn_tonic_accept_loop, validate_security_options, AuthConfig,
    AuthenticatedPrefixStream, AuthorizedDataPlaneHandler, PrincipalRole, SecurityConnectInfo,
    SecurityError, SecurityOptionsInput, TlsClientAuthMode, TlsServerAcceptor,
    ValidatedSecurityOptions, DEFAULT_MAX_CONCURRENT_HANDSHAKES, DEFAULT_TLS_HANDSHAKE_TIMEOUT_MS,
};
use homekv::single_node::{SingleNodeConfig, SingleNodeEngine};
use homekv::storage::{ShardStore, ShardStoreMetrics};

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

// GRPC Service
use homekv_service::home_kv_service_server::{HomeKvService, HomeKvServiceServer};
use homekv_service::*;

mod homekv_service {
    tonic::include_proto!("homekv_service");
}

const HOMEKV_VERSION: &str = env!("CARGO_PKG_VERSION");
const MAX_HTTP_HEADER_BYTES: usize = 8192;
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
    // RelaxedCounter is more suitable for counting metrics
    cmds_count: Arc<RelaxedCounter>,
}

impl StoreStatus {
    fn new() -> Self {
        StoreStatus {
            cmds_count: Arc::new(RelaxedCounter::new(0)),
        }
    }
}

enum HomeKvBackend {
    Single(ShardStore),
    #[cfg(feature = "cluster-actor")]
    Actor(Arc<homekv::cluster::actor::ActorClusterNode>),
}

pub struct HomeKvServer {
    backend: HomeKvBackend,
    status: StoreStatus,
    auth: Option<Arc<AuthConfig>>,
    require_auth: bool,
    #[cfg(feature = "gossip")]
    _honey_bees: Option<Arc<Mutex<HoneyBees>>>,
}

impl HomeKvServer {
    pub fn with_store(store: ShardStore) -> Self {
        HomeKvServer {
            backend: HomeKvBackend::Single(store),
            status: StoreStatus::new(),
            auth: None,
            require_auth: false,
            #[cfg(feature = "gossip")]
            _honey_bees: None,
        }
    }

    #[cfg(feature = "gossip")]
    pub fn with_store_and_honey_bees(store: ShardStore, honey_bees: Arc<Mutex<HoneyBees>>) -> Self {
        HomeKvServer {
            backend: HomeKvBackend::Single(store),
            status: StoreStatus::new(),
            auth: None,
            require_auth: false,
            _honey_bees: Some(honey_bees),
        }
    }

    #[cfg(feature = "gossip")]
    pub fn with_honey_bees(honey_bees: Arc<Mutex<HoneyBees>>) -> Self {
        Self::with_store_and_honey_bees(ShardStore::spawn_default(), honey_bees)
    }

    #[cfg(feature = "cluster-actor")]
    pub fn with_actor_node(node: Arc<homekv::cluster::actor::ActorClusterNode>) -> Self {
        HomeKvServer {
            backend: HomeKvBackend::Actor(node),
            status: StoreStatus::new(),
            auth: None,
            require_auth: false,
            #[cfg(feature = "gossip")]
            _honey_bees: None,
        }
    }

    fn with_security(mut self, auth: Option<Arc<AuthConfig>>, require_auth: bool) -> Self {
        self.auth = auth;
        self.require_auth = require_auth;
        self
    }

    fn authorize_grpc<T>(
        &self,
        request: &Request<T>,
        required: PrincipalRole,
    ) -> std::result::Result<(), Status> {
        if !self.require_auth {
            return Ok(());
        }
        let Some(auth) = self.auth.as_ref() else {
            return Err(Status::new(Code::Unauthenticated, "authentication required"));
        };
        let peer_role = request
            .extensions()
            .get::<SecurityConnectInfo>()
            .and_then(|info| info.peer_role);
        auth.authorize_grpc_metadata(request.metadata(), peer_role, required)
            .map(|_| ())
            .map_err(security_error_to_grpc_status)
    }

    fn storage_error() -> Status {
        Status::new(Code::Internal, "Internal Storage Error")
    }
}

#[tonic::async_trait]
impl HomeKvService for HomeKvServer {
    async fn get(
        &self,
        request: Request<GetRequest>,
    ) -> std::result::Result<Response<GetResponse>, Status> {
        self.authorize_grpc(&request, PrincipalRole::ReadOnly)?;
        self.status.cmds_count.inc();

        let keys = request.into_inner().keys;
        log::trace!("grpc request: cmd=get keys={}", keys.len());
        let records = match &self.backend {
            HomeKvBackend::Single(store) => {
                let raw_keys: Vec<Vec<u8>> =
                    keys.iter().map(|key| key.as_bytes().to_vec()).collect();
                let values = store
                    .get_many(&raw_keys)
                    .await
                    .map_err(|_| Self::storage_error())?;
                keys.into_iter()
                    .zip(values.into_iter())
                    .map(|(key, value)| Record { key, value })
                    .collect()
            }
            #[cfg(feature = "cluster-actor")]
            HomeKvBackend::Actor(node) => {
                let mut out = Vec::with_capacity(keys.len());
                for key in keys {
                    let res = node
                        .execute(
                            None,
                            DataCommand::Get {
                                key: key.as_bytes().to_vec(),
                            },
                        )
                        .await
                        .map_err(|e| Status::new(Code::Unavailable, e.to_string()))?;
                    let value = match res {
                        Ok(DataResponse::OptBytes(val)) => val,
                        Ok(_) => None,
                        Err(e) => return Err(Status::new(Code::InvalidArgument, e.to_string())),
                    };
                    out.push(Record { key, value });
                }
                out
            }
        };

        Ok(Response::new(GetResponse { records }))
    }

    async fn set(
        &self,
        request: Request<SetRequest>,
    ) -> std::result::Result<Response<SetResponse>, Status> {
        self.authorize_grpc(&request, PrincipalRole::ReadWrite)?;
        self.status.cmds_count.inc();

        let records = request.into_inner().records;
        log::trace!("grpc request: cmd=set keys={}", records.len());
        match &self.backend {
            HomeKvBackend::Single(store) => {
                let mutations = records
                    .into_iter()
                    .map(|record| (record.key.into_bytes(), record.value))
                    .collect();
                store
                    .set_many(mutations)
                    .await
                    .map_err(|_| Self::storage_error())?;
            }
            #[cfg(feature = "cluster-actor")]
            HomeKvBackend::Actor(node) => {
                for record in records {
                    let op = match record.value {
                        Some(value) => DataCommand::Set {
                            key: record.key.into_bytes(),
                            value,
                            condition: SetCondition::Always,
                            ttl: TtlSpec::Clear,
                            return_prev: false,
                        },
                        None => DataCommand::Del {
                            key: record.key.into_bytes(),
                            condition: DeleteCondition::Always,
                            return_prev: false,
                        },
                    };
                    node.execute(None, op)
                        .await
                        .map_err(|e| Status::new(Code::Unavailable, e.to_string()))?
                        .map_err(|e| Status::new(Code::InvalidArgument, e.to_string()))?;
                }
            }
        }

        Ok(Response::new(SetResponse { succ: true }))
    }

    async fn del(
        &self,
        request: Request<DelRequest>,
    ) -> std::result::Result<Response<DelResponse>, Status> {
        self.authorize_grpc(&request, PrincipalRole::ReadWrite)?;
        self.status.cmds_count.inc();

        let keys = request.into_inner().keys;
        log::trace!("grpc request: cmd=del keys={}", keys.len());
        match &self.backend {
            HomeKvBackend::Single(store) => {
                let raw_keys = keys.into_iter().map(String::into_bytes).collect();
                store
                    .delete_many(raw_keys)
                    .await
                    .map_err(|_| Self::storage_error())?;
            }
            #[cfg(feature = "cluster-actor")]
            HomeKvBackend::Actor(node) => {
                for key in keys {
                    node.execute(
                        None,
                        DataCommand::Del {
                            key: key.into_bytes(),
                            condition: DeleteCondition::Always,
                            return_prev: false,
                        },
                    )
                    .await
                    .map_err(|e| Status::new(Code::Unavailable, e.to_string()))?
                    .map_err(|e| Status::new(Code::InvalidArgument, e.to_string()))?;
                }
            }
        }

        Ok(Response::new(DelResponse { succ: true }))
    }

    async fn metrics(
        &self,
        request: Request<()>,
    ) -> std::result::Result<Response<MetricsResponse>, Status> {
        self.authorize_grpc(&request, PrincipalRole::ReadOnly)?;
        log::trace!("grpc request: cmd=metrics");
        let (keys_count, values_size_in_bytes) = match &self.backend {
            HomeKvBackend::Single(store) => {
                let storage = store.metrics().await.map_err(|_| Self::storage_error())?;
                (storage.key_count as u32, storage.logical_bytes as u64)
            }
            #[cfg(feature = "cluster-actor")]
            HomeKvBackend::Actor(node) => (node.persisted_shards().len() as u32, 0),
        };
        Ok(Response::new(MetricsResponse {
            metrics: Some(Metrics {
                keys_count,
                values_size_in_bytes,
                cmds_count: self.status.cmds_count.get() as u64,
            }),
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
    // Defines the compact data-plane port.
    #[arg(long = "compact_port", default_value = "20003")]
    compact_port: u32,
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

async fn reload_acceptors_blocking(acceptors: &[Arc<TlsServerAcceptor>]) {
    if acceptors.is_empty() {
        return;
    }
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
            for (idx, res) in outcomes {
                match res {
                    Ok(()) => log::info!("TLS certificate reload succeeded (acceptor={idx})"),
                    Err(err) => log::warn!(
                        "TLS certificate reload failed (acceptor={idx}); keeping active config: {err}"
                    ),
                }
            }
        }
        Err(err) => {
            log::warn!("TLS certificate reload task aborted; keeping active config: {err}");
        }
    }
}

async fn wait_for_shutdown_signal_with_reload(reload_acceptors: Vec<Arc<TlsServerAcceptor>>) {
    while !unix_signal::shutdown_requested() {
        if unix_signal::take_reload_tls() {
            reload_acceptors_blocking(&reload_acceptors).await;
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
            let _ = serve_listener_v2_with_metrics(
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
                            let _ = serve_stream_v2_with_metrics(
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
                            let _ = serve_stream_v2_with_metrics(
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
                            let _ = serve_stream_v2_with_metrics(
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
    Single(ShardStore),
    #[cfg(feature = "cluster-actor")]
    Actor(Arc<homekv::cluster::actor::ActorClusterNode>),
    #[cfg(feature = "cluster-raft")]
    Raft {
        node: RaftMetricsTarget,
        shards: Vec<u16>,
    },
}

#[derive(Clone)]
struct MetricsState {
    mode: &'static str,
    draining: Arc<AtomicBool>,
    grpc_cmds_count: Arc<RelaxedCounter>,
    dp_metrics: Arc<DataPlaneV2Metrics>,
    backend: MetricsBackend,
    auth: Option<Arc<AuthConfig>>,
    require_auth: bool,
}

impl MetricsState {
    async fn is_ready(&self) -> bool {
        if self.draining.load(Ordering::Acquire) {
            return false;
        }
        match &self.backend {
            MetricsBackend::Single(_) => true,
            #[cfg(feature = "cluster-actor")]
            MetricsBackend::Actor(_) => true,
            #[cfg(feature = "cluster-raft")]
            MetricsBackend::Raft { node, .. } => node.is_ready().await,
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
            MetricsBackend::Single(store) => {
                let storage = store.metrics().await.unwrap_or(ShardStoreMetrics {
                    key_count: 0,
                    logical_bytes: 0,
                    applied_mutations: 0,
                    overload_rejections: 0,
                });
                append_single_metrics(&mut out, &storage);
            }
            #[cfg(feature = "cluster-actor")]
            MetricsBackend::Actor(node) => {
                let actor = node.metrics();
                let wal = node.wal_stats().unwrap_or_default();
                append_actor_metrics(&mut out, &actor, &wal);
            }
            #[cfg(feature = "cluster-raft")]
            MetricsBackend::Raft { node, shards } => {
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
    Complete(Vec<u8>),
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
            return Ok(HttpHeadResult::Complete(buf[..end].to_vec()));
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

async fn drain_bounded_after_close<S: AsyncRead + Unpin>(stream: &mut S) {
    // Consume a small bounded tail after half-close so Linux does not reset the socket
    // with unread client bytes before the client finishes reading our 431 response.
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

async fn handle_http_connection_io<S: AsyncRead + AsyncWrite + Unpin>(
    mut stream: S,
    state: &MetricsState,
    peer_role: Option<PrincipalRole>,
) -> Result<(), std::io::Error> {
    let head =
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

    let raw_head = match head {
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
        HttpHeadResult::Complete(bytes) => bytes,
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

    if method != "GET" {
        return write_http_response(
            &mut stream,
            "405 Method Not Allowed",
            "text/plain; charset=utf-8",
            Some("Allow: GET\r\n"),
            "method not allowed\n",
        )
        .await;
    }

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
        match auth.authorize_http_request(auth_header, peer_role, PrincipalRole::ReadOnly) {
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

    let path = target.split_once('?').map_or(target, |(p, _)| p);
    match path {
        "/healthz" => {
            let body = format!(
                "{{\"status\":\"ok\",\"mode\":\"{}\",\"version\":\"{HOMEKV_VERSION}\"}}",
                state.mode
            );
            write_http_response(&mut stream, "200 OK", "application/json", None, &body).await
        }
        "/readyz" => {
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
        "/metrics" => {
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
        _ => {
            write_http_response(
                &mut stream,
                "404 Not Found",
                "text/plain; charset=utf-8",
                None,
                "not found\n",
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

    let mut data_endpoints: BTreeMap<u64, String> = match opt.raft_data_peers.as_deref() {
        Some(spec) => parse_peer_addr_map(spec, "raft_data_peers")?
            .into_iter()
            .map(|(id, addr)| (id, addr.to_string()))
            .collect(),
        None => BTreeMap::new(),
    };
    data_endpoints
        .entry(local_node_id)
        .or_insert(advertised_compact_addr);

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
        dp_handler,
        codec_limits,
        runtime_limits,
        &security,
    )?;
    let dp_metrics = compact_handle.metrics().clone();

    let draining = Arc::new(AtomicBool::new(false));
    let metrics_state = MetricsState {
        mode: "raft",
        draining: draining.clone(),
        grpc_cmds_count: Arc::new(RelaxedCounter::new(0)),
        dp_metrics,
        backend: MetricsBackend::Raft {
            node: RaftMetricsTarget::MultiProcess(node.clone()),
            shards,
        },
        auth: security.auth_config.clone(),
        require_auth: security.require_auth,
    };
    let metrics_handle = metrics_listener
        .map(|listener| {
            spawn_metrics_server(listener, metrics_state, security.server_acceptor.clone())
        })
        .transpose()?;

    log::info!(
        "homekv multi-process raft node running: id={} peer={:?} compact={} metrics={:?} tls={} raft_peer_tls={} require_auth={}",
        local_node_id,
        node.peer_local_addr(),
        compact_handle.local_addr(),
        metrics_handle.as_ref().map(MetricsServerHandle::local_addr),
        security.server_acceptor.is_some(),
        security.raft_peer_acceptor.is_some(),
        security.require_auth,
    );

    wait_for_shutdown_signal_with_reload(reload_acceptors).await;
    draining.store(true, Ordering::Release);
    log::info!("shutdown signal received; draining homekv (multi-process raft mode)");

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
        dp_handler,
        codec_limits,
        runtime_limits,
        &security,
    )?;
    let dp_metrics = compact_handle.metrics().clone();

    let draining = Arc::new(AtomicBool::new(false));
    let metrics_state = MetricsState {
        mode: "raft",
        draining: draining.clone(),
        grpc_cmds_count: Arc::new(RelaxedCounter::new(0)),
        dp_metrics,
        backend: MetricsBackend::Raft {
            node: RaftMetricsTarget::Embedded(node.clone()),
            shards,
        },
        auth: security.auth_config.clone(),
        require_auth: security.require_auth,
    };
    let metrics_handle = metrics_listener
        .map(|listener| {
            spawn_metrics_server(listener, metrics_state, security.server_acceptor.clone())
        })
        .transpose()?;

    log::info!(
        "homekv placement node (cluster-raft) running: compact={} metrics={:?} tls={} require_auth={}",
        compact_handle.local_addr(),
        metrics_handle.as_ref().map(MetricsServerHandle::local_addr),
        security.server_acceptor.is_some(),
        security.require_auth,
    );

    wait_for_shutdown_signal_with_reload(reload_acceptors).await;
    draining.store(true, Ordering::Release);
    log::info!("shutdown signal received; draining homekv (raft mode)");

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
) -> Result<(), Box<dyn std::error::Error>> {
    use homekv::cluster::actor::{
        ActorClusterNode, ActorFormationMode, ActorNodeConfig, ActorPersistenceConfig,
        ActorQuicRemotingConfig, ActorQuicTlsMode, ActorRoutingPolicy, ActorWalConfig,
        ReadConsistency, ReadLeaseScope, ReplicaSpreadPolicy, ReplicationConfig, TopologyLocation,
        WriteConsistency,
    };
    use std::num::{NonZeroU64, NonZeroUsize};
    use tellus::cluster::transport::QuicConfig;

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
    let write_consistency = match opt.actor_write_consistency {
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
    let read_consistency = match opt.actor_read_consistency {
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

    let snapshot_every_n_events = NonZeroU64::new(opt.actor_snapshot_interval);
    let persistence = match validated.persistence {
        ValidatedActorPersistence::Disk(dir) => ActorPersistenceConfig::Disk(
            ActorWalConfig::new(dir)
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
        dp_handler,
        codec_limits,
        runtime_limits,
        &security,
    )?;
    let dp_metrics = compact_handle.metrics().clone();

    let enforced_auth = if security.require_auth {
        security.auth_config.clone()
    } else {
        None
    };
    let homekv =
        HomeKvServer::with_actor_node(node.clone()).with_security(enforced_auth.clone(), security.require_auth);
    let grpc_cmds_count = homekv.status.cmds_count.clone();
    let draining = Arc::new(AtomicBool::new(false));
    let metrics_state = MetricsState {
        mode: "actor",
        draining: draining.clone(),
        grpc_cmds_count,
        dp_metrics,
        backend: MetricsBackend::Actor(node.clone()),
        auth: security.auth_config.clone(),
        require_auth: security.require_auth,
    };
    let metrics_handle = metrics_listener
        .map(|listener| {
            spawn_metrics_server(listener, metrics_state, security.server_acceptor.clone())
        })
        .transpose()?;

    log::info!(
        "homekv actor node running: grpc={server_addr} compact={} rf={} metrics={:?} tls={} require_auth={}",
        compact_handle.local_addr(),
        validated.replication_factor,
        metrics_handle.as_ref().map(MetricsServerHandle::local_addr),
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

    let reload_acceptors = collect_reload_acceptors(&security);
    let engine = SingleNodeEngine::start(SingleNodeConfig {
        data_endpoint: advertised_compact_addr.to_string(),
        ..SingleNodeConfig::default()
    });
    let store = engine.store().clone();
    let dp_handler = engine.handler().clone();
    let compact_handle = spawn_data_plane_v2_server(
        compact_listener,
        dp_handler,
        codec_limits,
        runtime_limits,
        &security,
    )?;
    let dp_metrics = compact_handle.metrics().clone();

    let enforced_auth = if security.require_auth {
        security.auth_config.clone()
    } else {
        None
    };
    #[cfg(feature = "gossip")]
    let homekv = HomeKvServer::with_store_and_honey_bees(store.clone(), honey_bees)
        .with_security(enforced_auth.clone(), security.require_auth);
    #[cfg(not(feature = "gossip"))]
    let homekv =
        HomeKvServer::with_store(store.clone()).with_security(enforced_auth.clone(), security.require_auth);
    let grpc_cmds_count = homekv.status.cmds_count.clone();

    let draining = Arc::new(AtomicBool::new(false));
    let metrics_state = MetricsState {
        mode: "single",
        draining: draining.clone(),
        grpc_cmds_count,
        dp_metrics,
        backend: MetricsBackend::Single(store),
        auth: security.auth_config.clone(),
        require_auth: security.require_auth,
    };
    let metrics_handle = metrics_listener
        .map(|listener| {
            spawn_metrics_server(listener, metrics_state, security.server_acceptor.clone())
        })
        .transpose()?;

    log::info!(
        "homekv single node running: grpc={server_addr} compact={} metrics={:?} tls={} require_auth={}",
        compact_handle.local_addr(),
        metrics_handle.as_ref().map(MetricsServerHandle::local_addr),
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
    let opt = Opt::parse();
    // Validate TLS/mTLS/auth configuration fail-closed BEFORE initializing logs or binding ports.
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
        ClusterModeArg::Actor => run_actor(opt, security).await,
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
        let store = ShardStore::spawn(8);
        let draining = Arc::new(AtomicBool::new(false));
        let state = MetricsState {
            mode: "single",
            draining: draining.clone(),
            grpc_cmds_count: Arc::new(RelaxedCounter::new(0)),
            dp_metrics: Arc::new(DataPlaneV2Metrics::default()),
            backend: MetricsBackend::Single(store.clone()),
            auth: None,
            require_auth: false,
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
        let key = "shared-protocol-key".to_string();
        let value = b"shared-value".to_vec();

        grpc.set(Request::new(SetRequest {
            records: vec![Record {
                key: key.clone(),
                value: Some(value.clone()),
            }],
        }))
        .await
        .unwrap();

        let compact_get = compact
            .handle(CompactRequest {
                request_id: 1,
                shard_id: shard_for_key(key.as_bytes()).as_u16(),
                body: RequestBody::Get {
                    key: key.as_bytes().to_vec(),
                },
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
        assert!(before_body.contains("homekv_build_info{version=\"0.4.0\",mode=\"single\"} 1"));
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
        let auth = Arc::new(
            AuthConfig::parse_str(&format!(
                "token:readonly:{ro_secret}\ntoken:readwrite:{rw_secret}\n"
            ))
            .unwrap(),
        );
        let store = ShardStore::spawn(4);
        let draining = Arc::new(AtomicBool::new(false));
        let state = MetricsState {
            mode: "single",
            draining,
            grpc_cmds_count: Arc::new(RelaxedCounter::new(0)),
            dp_metrics: Arc::new(DataPlaneV2Metrics::default()),
            backend: MetricsBackend::Single(store.clone()),
            auth: Some(auth),
            require_auth: true,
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

        handle.shutdown().await;
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn grpc_enforces_bearer_roles_and_never_falls_back_on_bad_bearer() {
        let ro_secret = "grpc-readonly-0123456789";
        let rw_secret = "grpc-readwrite-9876543210";
        let bad_secret = "grpc-invalid-secret-000000";
        let auth = Arc::new(
            AuthConfig::parse_str(&format!(
                "token:readonly:{ro_secret}\ntoken:readwrite:{rw_secret}\n"
            ))
            .unwrap(),
        );
        let store = ShardStore::spawn(4);
        let grpc = HomeKvServer::with_store(store.clone()).with_security(Some(auth), true);

        // Missing auth -> Unauthenticated
        let err = grpc
            .get(Request::new(GetRequest {
                keys: vec!["k".into()],
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unauthenticated);

        // ReadOnly bearer -> get/metrics OK, set/del PermissionDenied
        let mut ro_get = Request::new(GetRequest {
            keys: vec!["k".into()],
        });
        ro_get
            .metadata_mut()
            .insert("authorization", format!("Bearer {ro_secret}").parse().unwrap());
        assert!(grpc.get(ro_get).await.is_ok());

        let mut ro_metrics = Request::new(());
        ro_metrics
            .metadata_mut()
            .insert("authorization", format!("Bearer {ro_secret}").parse().unwrap());
        assert!(grpc.metrics(ro_metrics).await.is_ok());

        let mut ro_set = Request::new(SetRequest {
            records: vec![Record {
                key: "k".into(),
                value: Some(b"v".to_vec()),
            }],
        });
        ro_set
            .metadata_mut()
            .insert("authorization", format!("Bearer {ro_secret}").parse().unwrap());
        assert_eq!(grpc.set(ro_set).await.unwrap_err().code(), Code::PermissionDenied);

        let mut ro_del = Request::new(DelRequest {
            keys: vec!["k".into()],
        });
        ro_del
            .metadata_mut()
            .insert("authorization", format!("Bearer {ro_secret}").parse().unwrap());
        assert_eq!(grpc.del(ro_del).await.unwrap_err().code(), Code::PermissionDenied);

        // Invalid bearer MUST fail closed even when SecurityConnectInfo carries Admin mTLS role.
        let mut bad_req = Request::new(GetRequest {
            keys: vec!["k".into()],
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
        let mut rw_set = Request::new(SetRequest {
            records: vec![Record {
                key: "k".into(),
                value: Some(b"v".to_vec()),
            }],
        });
        rw_set
            .metadata_mut()
            .insert("authorization", format!("Bearer {rw_secret}").parse().unwrap());
        assert!(grpc.set(rw_set).await.is_ok());

        store.shutdown().await.unwrap();
    }
}
