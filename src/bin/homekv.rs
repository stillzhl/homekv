use std::net::SocketAddr;
use std::sync::Arc;
#[cfg(any(
    feature = "cluster-actor",
    feature = "cluster-raft",
    feature = "gossip"
))]
use std::time::Duration;

use atomic_counter::{AtomicCounter, RelaxedCounter};
use clap::{Parser, ValueEnum};
use tokio::net::TcpListener;
use tonic::transport::Server;
use tonic::{Code, Request, Response, Status};

use homekv::cluster::ClusterBackendKind;
#[cfg(feature = "cluster-actor")]
use homekv::data_model::{DataCommand, DataResponse, DeleteCondition, SetCondition, TtlSpec};
use homekv::data_plane::{CodecLimits, CodecLimitsV2};
use homekv::data_plane_runtime::{serve_listener_v2, RuntimeLimits};
use homekv::single_node::{SingleNodeConfig, SingleNodeEngine};
use homekv::storage::ShardStore;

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
    #[cfg(feature = "gossip")]
    _honey_bees: Option<Arc<Mutex<HoneyBees>>>,
}

impl HomeKvServer {
    pub fn with_store(store: ShardStore) -> Self {
        HomeKvServer {
            backend: HomeKvBackend::Single(store),
            status: StoreStatus::new(),
            #[cfg(feature = "gossip")]
            _honey_bees: None,
        }
    }

    #[cfg(feature = "gossip")]
    pub fn with_store_and_honey_bees(store: ShardStore, honey_bees: Arc<Mutex<HoneyBees>>) -> Self {
        HomeKvServer {
            backend: HomeKvBackend::Single(store),
            status: StoreStatus::new(),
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
            #[cfg(feature = "gossip")]
            _honey_bees: None,
        }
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
        self.status.cmds_count.inc();

        println!("Got a request: {:?}", request);
        let keys = request.into_inner().keys;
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
        self.status.cmds_count.inc();

        println!("Got a request: {:?}", request);
        let records = request.into_inner().records;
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
        self.status.cmds_count.inc();

        println!("Got a request: {:?}", request);
        let keys = request.into_inner().keys;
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

    #[allow(unused_variables)]
    async fn metrics(
        &self,
        request: Request<()>,
    ) -> std::result::Result<Response<MetricsResponse>, Status> {
        println!("Got a metrics request");
        let (keys_count, values_size_in_bytes) = match &self.backend {
            HomeKvBackend::Single(store) => {
                let storage = store.metrics().await.map_err(|_| Self::storage_error())?;
                (storage.key_count as u32, storage.logical_bytes as u64)
            }
            #[cfg(feature = "cluster-actor")]
            HomeKvBackend::Actor(_node) => (0, 0),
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
    /// Node identity for `--cluster_mode actor`.
    #[arg(long = "actor_node_id", default_value = "1")]
    actor_node_id: u64,
    /// Optional QUIC remoting bind address for `--cluster_mode actor` (e.g. `127.0.0.1:21001`).
    #[arg(long = "actor_bind")]
    actor_bind: Option<SocketAddr>,
    /// Comma-separated seed QUIC addresses for `--cluster_mode actor`.
    #[arg(long = "actor_seeds", value_delimiter = ',')]
    actor_seeds: Vec<SocketAddr>,
    /// Replication factor for `--cluster_mode actor`.
    #[arg(long = "actor_rf", default_value = "1")]
    actor_rf: usize,
    /// Write consistency level for `--cluster_mode actor`.
    #[arg(long = "actor_write_consistency", value_enum, default_value_t = ActorWriteConsistencyArg::One)]
    actor_write_consistency: ActorWriteConsistencyArg,
    /// Read consistency level for `--cluster_mode actor`.
    #[arg(long = "actor_read_consistency", value_enum, default_value_t = ActorReadConsistencyArg::LocalOne)]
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
    /// Optional durable WAL + snapshot directory for `--cluster_mode actor` (`tellus::persistence`).
    #[arg(long = "actor_data_dir")]
    actor_data_dir: Option<String>,
    /// Snapshot every N persisted WAL events per shard (`0` disables periodic snapshots).
    #[arg(long = "actor_snapshot_interval", default_value = "128")]
    actor_snapshot_interval: u64,
    /// Disable `fsync` on actor WAL/snapshot writes (local testing only).
    #[arg(long = "actor_no_fsync", default_value = "false")]
    actor_no_fsync: bool,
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
async fn run_placement(opt: Opt) -> Result<(), Box<dyn std::error::Error>> {
    use homekv::placement_node::{PlacementNode, PlacementNodeConfig};

    let cluster_id = parse_cluster_id(&opt.placement_cluster_id, "placement_cluster_id")?;
    let node_ids = parse_node_ids(&opt.placement_node_ids)?;
    let config = PlacementNodeConfig {
        node_ids: node_ids.clone(),
        catalog_voters: [node_ids[0], node_ids[1], node_ids[2]],
        data_dir: opt.placement_data_dir.into(),
        cluster_id,
        shards: parse_shards(&opt.placement_shards)?,
        drive_interval: Duration::from_millis(opt.placement_drive_interval_ms),
        reconcile_interval: Duration::from_millis(opt.placement_reconcile_interval_ms),
        ..PlacementNodeConfig::default()
    };
    config.validate()?;

    let node = PlacementNode::start(config).await?;
    eprintln!("homekv placement node (cluster-raft) running; press Ctrl-C to stop");
    std::future::pending::<()>().await;
    node.shutdown();
    Ok(())
}

#[cfg(not(feature = "cluster-raft"))]
async fn run_placement(_opt: Opt) -> Result<(), Box<dyn std::error::Error>> {
    Err(
        "raft/placement mode is not compiled in this binary; rebuild with `--features cluster-raft`"
            .into(),
    )
}

#[cfg(feature = "cluster-actor")]
async fn run_actor(opt: Opt) -> Result<(), Box<dyn std::error::Error>> {
    use homekv::cluster::actor::{
        ActorClusterNode, ActorFormationMode, ActorNodeConfig, ActorPersistenceConfig,
        ActorQuicRemotingConfig, ActorQuicTlsMode, ActorRoutingPolicy, ActorWalConfig,
        ReadConsistency, ReadLeaseScope, ReplicaSpreadPolicy, ReplicationConfig, TopologyLocation,
        WriteConsistency,
    };
    use std::num::{NonZeroU64, NonZeroUsize};
    use tellus::cluster::transport::QuicConfig;

    let server_addr: SocketAddr = format!("{}:{}", opt.host, opt.port).parse()?;
    let compact_addr: SocketAddr = format!("{}:{}", opt.compact_host, opt.compact_port).parse()?;
    let (codec_limits, runtime_limits) = compact_limits(&opt)?;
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

    let snapshot_every_n_events = NonZeroU64::new(opt.actor_snapshot_interval);
    let persistence = match opt.actor_data_dir {
        Some(dir) => ActorPersistenceConfig::Disk(
            ActorWalConfig::new(dir)
                .with_fsync(!opt.actor_no_fsync)
                .with_snapshot_every_n_events(snapshot_every_n_events),
        ),
        None => ActorPersistenceConfig::Memory {
            snapshot_every_n_events,
        },
    };

    let actor_cfg = ActorNodeConfig {
        node_id: opt.actor_node_id,
        cluster_id,
        data_endpoint: advertised_compact_addr.to_string(),
        location,
        replication: ReplicationConfig {
            replication_factor: opt.actor_rf,
            spread_policy: ReplicaSpreadPolicy::RegionAndZoneSpread,
            write_consistency,
            read_consistency,
        },
        routing_policy,
        persistence,
        remoting,
        ..ActorNodeConfig::default()
    };
    let node = Arc::new(ActorClusterNode::start(actor_cfg).await?);
    let compact_handle =
        node.serve_data_plane_v2_listener(compact_listener, codec_limits, runtime_limits)?;

    let homekv = HomeKvServer::with_actor_node(node.clone());
    let grpc_result = Server::builder()
        .add_service(HomeKvServiceServer::new(homekv))
        .serve(server_addr)
        .await;

    compact_handle.shutdown().await;
    let shutdown_result = node.shutdown().await;

    grpc_result?;
    shutdown_result?;
    Ok(())
}

#[cfg(not(feature = "cluster-actor"))]
async fn run_actor(_opt: Opt) -> Result<(), Box<dyn std::error::Error>> {
    Err("actor cluster mode is not compiled in this binary; rebuild with `--features cluster-actor`".into())
}

async fn run_single(opt: Opt) -> Result<(), Box<dyn std::error::Error>> {
    let server_addr: SocketAddr = format!("{}:{}", opt.host, opt.port).parse()?;
    let compact_addr: SocketAddr = format!("{}:{}", opt.compact_host, opt.compact_port).parse()?;
    let (codec_limits, runtime_limits) = compact_limits(&opt)?;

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
    let engine = SingleNodeEngine::start(SingleNodeConfig {
        data_endpoint: advertised_compact_addr.to_string(),
        ..SingleNodeConfig::default()
    });
    let store = engine.store().clone();

    #[cfg(feature = "gossip")]
    let homekv = HomeKvServer::with_store_and_honey_bees(store.clone(), honey_bees);
    #[cfg(not(feature = "gossip"))]
    let homekv = HomeKvServer::with_store(store.clone());

    let compact_handler = engine.handler().clone();
    let compact_task = tokio::spawn(serve_listener_v2(
        compact_listener,
        compact_handler,
        codec_limits,
        runtime_limits,
    ));

    let grpc_result = Server::builder()
        .add_service(HomeKvServiceServer::new(homekv))
        .serve(server_addr)
        .await;

    compact_task.abort();
    let _ = compact_task.await;
    let shutdown_result = engine.shutdown().await;

    grpc_result?;
    shutdown_result?;
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let opt = Opt::parse();
    let _compiled = ClusterBackendKind::compiled_backends();

    if opt.placement || opt.cluster_mode == ClusterModeArg::Raft {
        return run_placement(opt).await;
    }

    match opt.cluster_mode {
        ClusterModeArg::Single => run_single(opt).await,
        ClusterModeArg::Actor => run_actor(opt).await,
        ClusterModeArg::Raft => run_placement(opt).await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use homekv::data_plane::{Request as CompactRequest, RequestBody, Status as CompactStatus};
    use homekv::data_plane_adapter::ShardRequestHandler;
    use homekv::data_plane_runtime::RequestHandler;
    use homekv::storage::shard_for_key;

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
}
