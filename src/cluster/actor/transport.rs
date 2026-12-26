//! Multi-process QUIC remoting adapter powered by `tellus::cluster`.
//!
//! Because `tellus::cluster::start_endpoint` holds a process-global singleton
//! endpoint, each OS process starts at most one [`TellusQuicCluster`].
//! In-process multi-node tests use [`super::node::ActorClusterMesh`] instead,
//! sharing 100% of the same [`ClusterNodeActor`](super::coordinator_actor::ClusterNodeActor)
//! and [`ShardReplicaActor`](super::shard_actor::ShardReplicaActor) code.

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use tellus::cluster::transport::{QuicConfig, QuicTransport};
use tellus::cluster::{self, receptionist, BootstrapConfig, EndpointConfig, FixedSeeds, Key};
use tellus::{ActorId, ActorRef};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::cluster::actor::messages::{
    ActorNodeError, ClusterWireMessage, CLUSTER_ACTOR_RECEPTIONIST_KEY,
};
use crate::cluster::actor::sharding::{ActorMemberInfo, ShardPlacementTable};

/// TLS configuration for `tellus::cluster` QUIC remoting.
#[derive(Clone, Debug)]
pub enum ActorQuicTlsMode {
    /// Production mutual TLS with explicit certificates and root CA bundle.
    MutualTls(QuicConfig),
    /// Self-signed unverified QUIC transport for local development and tests.
    InsecureDev,
}

/// How a QUIC-enabled Actor node joins or initializes the `tellus::cluster`.
#[derive(Clone, Debug)]
pub enum ActorFormationMode {
    /// Discover seeds and let `tellus::cluster::bootstrap` form or join.
    Bootstrap {
        min_nodes: NonZeroUsize,
        settle: Duration,
    },
    /// Deliberately form a new single-node cluster seed (`tellus::cluster::form`).
    FormNew,
    /// Explicitly join an already-formed cluster at `seeds` (`tellus::cluster::join`).
    JoinSeeds,
}

/// Configuration for bootstrapping a `tellus::cluster` QUIC endpoint.
#[derive(Clone, Debug)]
pub struct ActorQuicRemotingConfig {
    pub bind_addr: SocketAddr,
    pub seeds: Vec<SocketAddr>,
    pub formation: ActorFormationMode,
    pub tls_mode: ActorQuicTlsMode,
}

impl ActorQuicRemotingConfig {
    pub fn dev(bind_addr: SocketAddr, seeds: Vec<SocketAddr>) -> Self {
        let min_nodes =
            NonZeroUsize::new(seeds.len().clamp(1, 2)).expect("clamped value is non-zero");
        Self {
            bind_addr,
            seeds,
            formation: ActorFormationMode::Bootstrap {
                min_nodes,
                settle: Duration::from_millis(400),
            },
            tls_mode: ActorQuicTlsMode::InsecureDev,
        }
    }

    pub fn dev_form(bind_addr: SocketAddr) -> Self {
        Self {
            bind_addr,
            seeds: Vec::new(),
            formation: ActorFormationMode::FormNew,
            tls_mode: ActorQuicTlsMode::InsecureDev,
        }
    }

    pub fn dev_join(bind_addr: SocketAddr, seeds: Vec<SocketAddr>) -> Self {
        Self {
            bind_addr,
            seeds,
            formation: ActorFormationMode::JoinSeeds,
            tls_mode: ActorQuicTlsMode::InsecureDev,
        }
    }
}

/// Handle managing a running `tellus::cluster` QUIC endpoint and receptionist
/// discovery loop for one OS process.
pub struct TellusQuicCluster {
    local_addr: SocketAddr,
    discovery_task: JoinHandle<()>,
}

impl TellusQuicCluster {
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Start the process-global `tellus::cluster` endpoint, form/join/bootstrap
    /// a cluster, register `node_ref` with the receptionist, and spawn a
    /// background discovery loop announcing peers symmetrically.
    pub async fn start(
        cfg: ActorQuicRemotingConfig,
        self_info: ActorMemberInfo,
        node_ref: ActorRef<ClusterWireMessage>,
        placement_rx: watch::Receiver<Arc<ShardPlacementTable>>,
        fast_repl_addr: Option<SocketAddr>,
    ) -> Result<Self, ActorNodeError> {
        let transport = match cfg.tls_mode {
            ActorQuicTlsMode::MutualTls(ref quic_cfg) => QuicTransport::from_config(quic_cfg)
                .map_err(|e| ActorNodeError::Remoting(e.to_string()))?,
            ActorQuicTlsMode::InsecureDev => QuicTransport::dev(cfg.bind_addr)
                .map_err(|e| ActorNodeError::Remoting(e.to_string()))?,
        };
        let local_addr = transport
            .local_addr()
            .map_err(|e| ActorNodeError::Remoting(e.to_string()))?;

        let mut endpoint_cfg = EndpointConfig::new(local_addr);
        endpoint_cfg.heartbeat_interval = Duration::from_millis(500);
        endpoint_cfg.watch_refresh_interval = Duration::from_millis(500);

        cluster::start_endpoint(endpoint_cfg, transport)
            .map_err(|e| ActorNodeError::Remoting(e.to_string()))?;

        match cfg.formation {
            ActorFormationMode::FormNew => {
                cluster::form().map_err(|e| ActorNodeError::Remoting(e.to_string()))?;
            }
            ActorFormationMode::JoinSeeds => {
                if cfg.seeds.is_empty() {
                    return Err(ActorNodeError::InvalidConfig(
                        "JoinSeeds formation requires at least one seed address".into(),
                    ));
                }
                cluster::join(&cfg.seeds)
                    .await
                    .map_err(|e| ActorNodeError::Remoting(e.to_string()))?;
            }
            ActorFormationMode::Bootstrap { min_nodes, settle } => {
                let mut seed_addrs = cfg.seeds;
                if seed_addrs.is_empty() {
                    seed_addrs.push(local_addr);
                }
                let seeds = FixedSeeds::new(seed_addrs)
                    .map_err(|e| ActorNodeError::Remoting(format!("{e:?}")))?;

                let mut bootstrap_cfg = BootstrapConfig::new();
                bootstrap_cfg.min_nodes = min_nodes;
                bootstrap_cfg.settle = settle;
                bootstrap_cfg.resolve_interval = Duration::from_millis(250);

                cluster::bootstrap(seeds, bootstrap_cfg)
                    .await
                    .map_err(|e| ActorNodeError::Remoting(e.to_string()))?;
            }
        }

        let key: Key<ClusterWireMessage> = Key::new(CLUSTER_ACTOR_RECEPTIONIST_KEY);
        cluster::register(&key, &node_ref).map_err(|e| ActorNodeError::Remoting(e.to_string()))?;

        let mut sub =
            receptionist::subscribe(&key).map_err(|e| ActorNodeError::Remoting(e.to_string()))?;

        let self_actor_id = node_ref.actor_id();
        let fast_repl_addr_str = fast_repl_addr.map(|a| a.to_string());
        let discovery_task = tokio::spawn(async move {
            let mut announced: BTreeSet<ActorId> = BTreeSet::new();
            loop {
                let refs = match sub.current() {
                    Ok(list) => list,
                    Err(_) => break,
                };
                for peer_ref in refs {
                    let pid = peer_ref.actor_id();
                    if pid != self_actor_id && announced.insert(pid) {
                        let observed_epoch = placement_rx.borrow().epoch();
                        peer_ref.tell(ClusterWireMessage::AnnouncePeer {
                            node_id: self_info.node_id,
                            observed_epoch,
                            data_endpoint: self_info.data_endpoint.clone(),
                            cloud_region: self_info.location.cloud_region.clone(),
                            availability_zone: self_info.location.availability_zone.clone(),
                            node_ref: node_ref.clone(),
                            reply_to: None,
                        });
                        if let Some(ref addr_str) = fast_repl_addr_str {
                            peer_ref.tell(ClusterWireMessage::SetFastReplEndpoint {
                                node_id: self_info.node_id,
                                addr: addr_str.clone(),
                            });
                        }
                    }
                }
                sub.changed().await;
            }
        });

        Ok(Self {
            local_addr,
            discovery_task,
        })
    }

    pub async fn leave_and_stop(self) {
        self.discovery_task.abort();
        let _ = self.discovery_task.await;
        let _ = cluster::leave().await;
    }
}
