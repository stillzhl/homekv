//! Public [`ActorClusterNode`], [`ActorClusterMesh`], and
//! [`ActorDataPlaneHandler`] facade uniting leaderless `tellus` actors with
//! HomeKV's Compact Data Plane v1/v2 and [`ClusterIngressNode`] SPI.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use tellus::{
    ActorConfig, ActorRef, ActorSystem, Host, InMemoryStore, MailboxCapacity, Persistence,
    RestartPolicy, SupervisionStrategy,
};
use tokio::net::TcpListener;
use tokio::sync::{watch, Mutex};
use tokio::task::JoinHandle;

use crate::cluster::actor::coordinator_actor::{
    ClusterNodeActor, ClusterNodeActorConfig, ShardHostSpawner,
};
use crate::cluster::actor::messages::{
    ActorClusterMetrics, ActorClusterMetricsSnapshot, ActorNodeError, ActorRoutingPolicy,
    ClusterWireMessage, ShardOutcome, REPLY_PEER_ACK,
};
use crate::cluster::actor::persistence::{
    ActorPersistenceConfig, ActorWalStatsSnapshot, ActorWalStore, MeteredStore,
};
use crate::cluster::actor::replication::ReplicationConfig;
use crate::cluster::actor::shard_actor::ShardReplicaActor;
use crate::cluster::actor::sharding::{ActorMemberInfo, ShardPlacementTable, TopologyLocation};
use crate::cluster::actor::transport::{ActorQuicRemotingConfig, TellusQuicCluster};
use crate::cluster::traits::{ClusterIngressNode, ShardRouteJudge};
use crate::cluster::types::{
    ClusterBackendKind, ClusterNodeId, RouteDecision, RouteRedirect, ROUTE_REDIRECT_FORMAT_VERSION,
};
use crate::data_model::{
    Clock, DataCommand, DataError, DataResponse, DeleteCondition, IdempotencyToken, SetCondition,
    SystemClock, TtlSpec,
};
use crate::data_plane::{
    CodecLimitsV2, Mutation as WireMutation, Request, RequestBody, RequestPayloadV2, RequestV2,
    Status, TopologySnapshot,
};
use crate::data_plane_runtime::{
    serve_listener_v2_with_metrics, DataPlaneV2Metrics, HandlerResponse, HandlerResponseV2,
    RequestHandler, RequestHandlerV2, RuntimeError, RuntimeLimits,
};
use crate::storage::shard_for_key;

/// Configuration for one symmetric [`ActorClusterNode`].
#[derive(Clone)]
pub struct ActorNodeConfig {
    pub node_id: ClusterNodeId,
    pub cluster_id: [u8; 16],
    pub data_endpoint: String,
    pub location: TopologyLocation,
    pub replication: ReplicationConfig,
    pub routing_policy: ActorRoutingPolicy,
    pub ask_timeout: Duration,
    pub shard_mailbox_capacity: Option<NonZeroUsize>,
    pub shard_idle_passivation: Option<Duration>,
    pub persistence: ActorPersistenceConfig,
    pub clock: Arc<dyn Clock>,
    pub remoting: Option<ActorQuicRemotingConfig>,
}

impl Default for ActorNodeConfig {
    fn default() -> Self {
        Self {
            node_id: 1,
            cluster_id: *b"homekv-actor-001",
            data_endpoint: "127.0.0.1:20003".to_string(),
            location: TopologyLocation::local(),
            replication: ReplicationConfig::default(),
            routing_policy: ActorRoutingPolicy::default(),
            ask_timeout: Duration::from_secs(5),
            shard_mailbox_capacity: NonZeroUsize::new(4096),
            shard_idle_passivation: None,
            persistence: ActorPersistenceConfig::default(),
            clock: Arc::new(SystemClock),
            remoting: None,
        }
    }
}

impl ActorNodeConfig {
    pub fn validate(&self) -> Result<(), ActorNodeError> {
        if self.node_id == 0 {
            return Err(ActorNodeError::InvalidConfig("node_id must be > 0".into()));
        }
        if self.replication.replication_factor == 0 {
            return Err(ActorNodeError::InvalidConfig(
                "replication_factor must be >= 1".into(),
            ));
        }
        if self.ask_timeout.is_zero() {
            return Err(ActorNodeError::InvalidConfig(
                "ask_timeout must be > 0".into(),
            ));
        }
        if self.persistence.store_timeout().is_zero() {
            return Err(ActorNodeError::InvalidConfig(
                "persistence store_timeout must be > 0".into(),
            ));
        }
        Ok(())
    }
}

/// Running TCP Data Plane v1+v2 server handle attached to an [`ActorClusterNode`].
pub struct ActorDataPlaneServerHandle {
    local_addr: SocketAddr,
    handler: Arc<ActorDataPlaneHandler>,
    metrics: Arc<DataPlaneV2Metrics>,
    task: Option<JoinHandle<Result<(), RuntimeError>>>,
}

impl ActorDataPlaneServerHandle {
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub fn endpoint(&self) -> String {
        self.local_addr.to_string()
    }

    pub fn handler(&self) -> &Arc<ActorDataPlaneHandler> {
        &self.handler
    }

    pub fn metrics(&self) -> &Arc<DataPlaneV2Metrics> {
        &self.metrics
    }

    pub async fn shutdown(mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
            let _ = task.await;
        }
    }
}

/// Compact Data Plane v1+v2 handler backed by a leaderless [`ActorClusterNode`].
#[derive(Clone)]
pub struct ActorDataPlaneHandler {
    node_id: ClusterNodeId,
    location: TopologyLocation,
    node_ref: ActorRef<ClusterWireMessage>,
    placement_rx: watch::Receiver<Arc<ShardPlacementTable>>,
    ask_timeout: Duration,
}

impl ActorDataPlaneHandler {
    async fn dispatch_command(
        &self,
        shard_id: u16,
        token: Option<IdempotencyToken>,
        op: DataCommand,
    ) -> ShardOutcome {
        if shard_for_key(op.key()).as_u16() != shard_id {
            return ShardOutcome::WrongShard;
        }
        let command_bincode = match bincode::serialize(&op) {
            Ok(bytes) => bytes,
            Err(e) => return ShardOutcome::InternalError(e.to_string()),
        };
        let (has_token, token_client_id, token_seq_no) = match token {
            Some(t) => (true, t.client_id, t.seq_no),
            None => (false, 0, 0),
        };
        match self
            .node_ref
            .ask(self.ask_timeout, |reply_to| {
                ClusterWireMessage::CoordinateCommand {
                    shard_id,
                    hops: 0,
                    has_token,
                    token_client_id,
                    token_seq_no,
                    command_bincode,
                    reply_to,
                }
            })
            .await
        {
            Ok(reply) => reply.into_shard_outcome(),
            Err(err) => ShardOutcome::InternalError(err.to_string()),
        }
    }
}

#[async_trait]
impl RequestHandler for ActorDataPlaneHandler {
    async fn handle(&self, request: Request) -> HandlerResponse {
        match request.body {
            RequestBody::Get { key } => {
                match self
                    .dispatch_command(request.shard_id, None, DataCommand::Get { key })
                    .await
                {
                    ShardOutcome::Applied(Ok(DataResponse::OptBytes(Some(value)))) => {
                        HandlerResponse::ok(value)
                    }
                    ShardOutcome::Applied(Ok(DataResponse::OptBytes(None))) => {
                        HandlerResponse::new(Status::NotFound, Vec::new())
                    }
                    ShardOutcome::Applied(Err(DataError::WrongType)) => {
                        HandlerResponse::new(Status::MalformedRequest, Vec::new())
                    }
                    ShardOutcome::Redirect(redirect) => {
                        HandlerResponse::new(Status::StaleRouteOrNotOwner, redirect.encode())
                    }
                    ShardOutcome::WrongShard => {
                        HandlerResponse::new(Status::WrongShard, Vec::new())
                    }
                    ShardOutcome::Overloaded => {
                        HandlerResponse::new(Status::Overloaded, Vec::new())
                    }
                    ShardOutcome::Unavailable | ShardOutcome::QuorumTimeout => {
                        HandlerResponse::new(Status::ClosedOrUnavailable, Vec::new())
                    }
                    _ => HandlerResponse::new(Status::InternalError, Vec::new()),
                }
            }
            RequestBody::Set { key, value } => {
                let op = DataCommand::Set {
                    key,
                    value,
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                };
                match self.dispatch_command(request.shard_id, None, op).await {
                    ShardOutcome::Applied(Ok(_)) => HandlerResponse::ok(Vec::new()),
                    ShardOutcome::Redirect(redirect) => {
                        HandlerResponse::new(Status::StaleRouteOrNotOwner, redirect.encode())
                    }
                    ShardOutcome::WrongShard => {
                        HandlerResponse::new(Status::WrongShard, Vec::new())
                    }
                    ShardOutcome::Overloaded => {
                        HandlerResponse::new(Status::Overloaded, Vec::new())
                    }
                    ShardOutcome::Unavailable | ShardOutcome::QuorumTimeout => {
                        HandlerResponse::new(Status::ClosedOrUnavailable, Vec::new())
                    }
                    _ => HandlerResponse::new(Status::InternalError, Vec::new()),
                }
            }
            RequestBody::Delete { key } => {
                let op = DataCommand::Del {
                    key,
                    condition: DeleteCondition::Always,
                    return_prev: false,
                };
                match self.dispatch_command(request.shard_id, None, op).await {
                    ShardOutcome::Applied(Ok(_)) => HandlerResponse::ok(Vec::new()),
                    ShardOutcome::Redirect(redirect) => {
                        HandlerResponse::new(Status::StaleRouteOrNotOwner, redirect.encode())
                    }
                    ShardOutcome::WrongShard => {
                        HandlerResponse::new(Status::WrongShard, Vec::new())
                    }
                    ShardOutcome::Overloaded => {
                        HandlerResponse::new(Status::Overloaded, Vec::new())
                    }
                    ShardOutcome::Unavailable | ShardOutcome::QuorumTimeout => {
                        HandlerResponse::new(Status::ClosedOrUnavailable, Vec::new())
                    }
                    _ => HandlerResponse::new(Status::InternalError, Vec::new()),
                }
            }
            RequestBody::Batch { mutations } => {
                if mutations.is_empty() {
                    return HandlerResponse::new(Status::MalformedRequest, Vec::new());
                }
                for mutation in &mutations {
                    let key = match mutation {
                        WireMutation::Set { key, .. } | WireMutation::Delete { key } => key,
                    };
                    if shard_for_key(key).as_u16() != request.shard_id {
                        return HandlerResponse::new(Status::WrongShard, Vec::new());
                    }
                }
                for mutation in mutations {
                    let op = match mutation {
                        WireMutation::Set { key, value } => DataCommand::Set {
                            key,
                            value,
                            condition: SetCondition::Always,
                            ttl: TtlSpec::Clear,
                            return_prev: false,
                        },
                        WireMutation::Delete { key } => DataCommand::Del {
                            key,
                            condition: DeleteCondition::Always,
                            return_prev: false,
                        },
                    };
                    match self.dispatch_command(request.shard_id, None, op).await {
                        ShardOutcome::Applied(Ok(_)) => {}
                        ShardOutcome::Redirect(redirect) => {
                            return HandlerResponse::new(
                                Status::StaleRouteOrNotOwner,
                                redirect.encode(),
                            );
                        }
                        ShardOutcome::WrongShard => {
                            return HandlerResponse::new(Status::WrongShard, Vec::new());
                        }
                        ShardOutcome::Overloaded => {
                            return HandlerResponse::new(Status::Overloaded, Vec::new());
                        }
                        ShardOutcome::Unavailable | ShardOutcome::QuorumTimeout => {
                            return HandlerResponse::new(Status::ClosedOrUnavailable, Vec::new());
                        }
                        _ => return HandlerResponse::new(Status::InternalError, Vec::new()),
                    }
                }
                HandlerResponse::ok(Vec::new())
            }
        }
    }
}

#[async_trait]
impl RequestHandlerV2 for ActorDataPlaneHandler {
    async fn handle_v1(&self, request: Request) -> HandlerResponse {
        <Self as RequestHandler>::handle(self, request).await
    }

    async fn handle_v2(&self, request: RequestV2) -> HandlerResponseV2 {
        match request.payload {
            RequestPayloadV2::TopologyQuery { min_epoch } => {
                if request.shard_id != 0 || request.token.is_some() {
                    return HandlerResponseV2::empty(Status::MalformedRequest);
                }
                let snap = self
                    .placement_rx
                    .borrow()
                    .to_topology_snapshot_for(self.node_id, &self.location);
                if let Some(required) = min_epoch {
                    if snap.placement_epoch < required {
                        return HandlerResponseV2::empty(Status::ClosedOrUnavailable);
                    }
                }
                HandlerResponseV2::ok_topology(snap)
            }
            RequestPayloadV2::Data(op) => {
                if op.is_read_only() && request.token.is_some() {
                    return HandlerResponseV2::empty(Status::MalformedRequest);
                }
                match self
                    .dispatch_command(request.shard_id, request.token, op)
                    .await
                {
                    ShardOutcome::Applied(Ok(data)) => HandlerResponseV2::ok_data(data),
                    ShardOutcome::Applied(Err(err)) => HandlerResponseV2::domain_error(err),
                    ShardOutcome::Redirect(redirect) => HandlerResponseV2::redirect(redirect),
                    ShardOutcome::WrongShard => HandlerResponseV2::empty(Status::WrongShard),
                    ShardOutcome::Overloaded => HandlerResponseV2::empty(Status::Overloaded),
                    ShardOutcome::Unavailable | ShardOutcome::QuorumTimeout => {
                        HandlerResponseV2::empty(Status::ClosedOrUnavailable)
                    }
                    ShardOutcome::InternalError(_) => {
                        HandlerResponseV2::empty(Status::InternalError)
                    }
                }
            }
        }
    }
}

/// Running symmetric node in a leaderless `tellus` Actor cluster.
pub struct ActorClusterNode {
    node_id: ClusterNodeId,
    data_endpoint: String,
    location: TopologyLocation,
    ask_timeout: Duration,
    node_ref: ActorRef<ClusterWireMessage>,
    placement_rx: watch::Receiver<Arc<ShardPlacementTable>>,
    metrics: Arc<ActorClusterMetrics>,
    wal_store: Option<ActorWalStore>,
    system: Mutex<Option<ActorSystem<ClusterWireMessage>>>,
    quic: Mutex<Option<TellusQuicCluster>>,
}

impl ActorClusterNode {
    pub async fn start(config: ActorNodeConfig) -> Result<Self, ActorNodeError> {
        config.validate()?;
        let self_info = ActorMemberInfo {
            node_id: config.node_id,
            data_endpoint: config.data_endpoint.clone(),
            actor_endpoint: config.remoting.as_ref().map(|r| r.bind_addr),
            location: config.location.clone(),
        };
        let mut initial_members = BTreeMap::new();
        initial_members.insert(self_info.node_id, self_info.clone());
        let initial_placement = Arc::new(ShardPlacementTable::compute(
            config.cluster_id,
            1,
            config.replication.replication_factor,
            config.replication.spread_policy,
            initial_members,
        ));
        let (placement_tx, placement_rx) = watch::channel(initial_placement);
        let metrics = Arc::new(ActorClusterMetrics::default());

        let node_id = config.node_id;
        let clock = config.clock.clone();
        let passivation_enabled = config.shard_idle_passivation.is_some();
        let snapshot_every_n_events = config.persistence.snapshot_every_n_events();
        let store_timeout = config.persistence.store_timeout();
        let mailbox = match config.shard_mailbox_capacity {
            Some(cap) => MailboxCapacity::Bounded(cap),
            None => MailboxCapacity::Unbounded,
        };
        let shard_config = ActorConfig::default()
            .with_mailbox_capacity(mailbox)
            .with_supervision_strategy(SupervisionStrategy::Restart(RestartPolicy::new(
                NonZeroU32::new(5).expect("5 is non-zero"),
            )));

        let (wal_store, initial_touched_shards, spawn_shard_host): (
            Option<ActorWalStore>,
            BTreeSet<u16>,
            ShardHostSpawner,
        ) = match config.persistence {
            ActorPersistenceConfig::Memory { .. } => {
                let store = MeteredStore::new(InMemoryStore::default(), metrics.clone());
                let metrics_cb = metrics.clone();
                let spawner: ShardHostSpawner = Arc::new(move |root_ctx, host_config| {
                    let store = store.clone();
                    let clock = clock.clone();
                    let metrics_cb = metrics_cb.clone();
                    let host_actor = Host::new(host_config, move |&shard_id: &u16, host_ctx| {
                        let persistence = Persistence::new(store.clone())
                            .with_snapshot_store(store.clone())
                            .with_timeout(store_timeout)
                            .expect("validated non-zero store_timeout");
                        host_ctx.spawn_event_sourced_with_config(
                            ShardReplicaActor::new(
                                node_id,
                                shard_id,
                                clock.clone(),
                                passivation_enabled,
                                snapshot_every_n_events,
                                metrics_cb.clone(),
                            ),
                            persistence,
                            shard_config,
                        )
                    });
                    root_ctx.spawn(host_actor)
                });
                (None, BTreeSet::new(), spawner)
            }
            ActorPersistenceConfig::Disk(wal_cfg) => {
                let wal = ActorWalStore::open(wal_cfg)
                    .map_err(|e| ActorNodeError::Persistence(e.to_string()))?;
                let initial_shards = wal.persisted_shards_for_node(node_id);
                let store = MeteredStore::new(wal.clone(), metrics.clone());
                let metrics_cb = metrics.clone();
                let spawner: ShardHostSpawner = Arc::new(move |root_ctx, host_config| {
                    let store = store.clone();
                    let clock = clock.clone();
                    let metrics_cb = metrics_cb.clone();
                    let host_actor = Host::new(host_config, move |&shard_id: &u16, host_ctx| {
                        let persistence = Persistence::new(store.clone())
                            .with_snapshot_store(store.clone())
                            .with_timeout(store_timeout)
                            .expect("validated non-zero store_timeout");
                        host_ctx.spawn_event_sourced_with_config(
                            ShardReplicaActor::new(
                                node_id,
                                shard_id,
                                clock.clone(),
                                passivation_enabled,
                                snapshot_every_n_events,
                                metrics_cb.clone(),
                            ),
                            persistence,
                            shard_config,
                        )
                    });
                    root_ctx.spawn(host_actor)
                });
                (Some(wal), initial_shards, spawner)
            }
        };

        let root_actor = ClusterNodeActor::new(ClusterNodeActorConfig {
            self_info: self_info.clone(),
            cluster_id: config.cluster_id,
            replication: config.replication,
            routing_policy: config.routing_policy,
            shard_mailbox_capacity: config.shard_mailbox_capacity,
            shard_idle_passivation: config.shard_idle_passivation,
            clock: config.clock,
            placement_tx,
            metrics: metrics.clone(),
            initial_touched_shards,
            spawn_shard_host,
        });

        let system = ActorSystem::new(root_actor);
        let node_ref = system.root().clone();

        let quic = if let Some(remoting_cfg) = config.remoting {
            let handle = TellusQuicCluster::start(
                remoting_cfg,
                self_info,
                node_ref.clone(),
                placement_rx.clone(),
            )
            .await?;
            Some(handle)
        } else {
            None
        };

        Ok(Self {
            node_id: config.node_id,
            data_endpoint: config.data_endpoint,
            location: config.location,
            ask_timeout: config.ask_timeout,
            node_ref,
            placement_rx,
            metrics,
            wal_store,
            system: Mutex::new(Some(system)),
            quic: Mutex::new(quic),
        })
    }

    pub fn node_id(&self) -> ClusterNodeId {
        self.node_id
    }

    pub fn data_endpoint(&self) -> &str {
        &self.data_endpoint
    }

    pub fn location(&self) -> &TopologyLocation {
        &self.location
    }

    pub fn node_ref(&self) -> &ActorRef<ClusterWireMessage> {
        &self.node_ref
    }

    pub async fn quic_addr(&self) -> Option<SocketAddr> {
        self.quic
            .lock()
            .await
            .as_ref()
            .map(TellusQuicCluster::local_addr)
    }

    pub fn placement(&self) -> Arc<ShardPlacementTable> {
        self.placement_rx.borrow().clone()
    }

    pub fn topology_snapshot(&self) -> TopologySnapshot {
        self.placement_rx
            .borrow()
            .to_topology_snapshot_for(self.node_id, &self.location)
    }

    pub fn metrics(&self) -> ActorClusterMetricsSnapshot {
        self.metrics.snapshot()
    }

    pub fn wal_stats(&self) -> Option<ActorWalStatsSnapshot> {
        self.wal_store.as_ref().map(ActorWalStore::stats)
    }

    pub fn persisted_shards(&self) -> BTreeSet<u16> {
        self.wal_store
            .as_ref()
            .map_or_else(BTreeSet::new, |s| s.persisted_shards_for_node(self.node_id))
    }

    pub fn data_plane_handler(&self) -> Arc<ActorDataPlaneHandler> {
        Arc::new(ActorDataPlaneHandler {
            node_id: self.node_id,
            location: self.location.clone(),
            node_ref: self.node_ref.clone(),
            placement_rx: self.placement_rx.clone(),
            ask_timeout: self.ask_timeout,
        })
    }

    /// Connect this node symmetrically to `peer` using native `tellus::ActorRef`
    /// messaging and ordered Death Watch (`context.watch`).
    pub async fn connect_peer(&self, peer: &ActorClusterNode) -> Result<(), ActorNodeError> {
        let observed_epoch = peer.placement_rx.borrow().epoch();
        let reply = self
            .node_ref
            .ask(self.ask_timeout, |reply_to| {
                ClusterWireMessage::AnnouncePeer {
                    node_id: peer.node_id,
                    observed_epoch,
                    data_endpoint: peer.data_endpoint.clone(),
                    cloud_region: peer.location.cloud_region.clone(),
                    availability_zone: peer.location.availability_zone.clone(),
                    node_ref: peer.node_ref.clone(),
                    reply_to: Some(reply_to),
                }
            })
            .await
            .map_err(|e| ActorNodeError::Ask(e.to_string()))?;
        if reply.status_tag != REPLY_PEER_ACK {
            return Err(ActorNodeError::Internal(format!(
                "unexpected AnnouncePeer ack tag {}",
                reply.status_tag
            )));
        }
        Ok(())
    }

    /// Wait until this node's placement view reflects at least `min_members` nodes.
    pub async fn wait_for_members(
        &self,
        min_members: usize,
        timeout: Duration,
    ) -> Result<Arc<ShardPlacementTable>, ActorNodeError> {
        let mut rx = self.placement_rx.clone();
        let fut = async {
            loop {
                let current = rx.borrow().clone();
                if current.members().len() >= min_members {
                    return current;
                }
                if rx.changed().await.is_err() {
                    return current;
                }
            }
        };
        tokio::time::timeout(timeout, fut)
            .await
            .map_err(|_| ActorNodeError::Ask("timed out waiting for cluster members".into()))
    }

    /// Wait until this node's placement view drops to at most `max_members` nodes.
    pub async fn wait_for_max_members(
        &self,
        max_members: usize,
        timeout: Duration,
    ) -> Result<Arc<ShardPlacementTable>, ActorNodeError> {
        let mut rx = self.placement_rx.clone();
        let fut = async {
            loop {
                let current = rx.borrow().clone();
                if current.members().len() <= max_members {
                    return current;
                }
                if rx.changed().await.is_err() {
                    return current;
                }
            }
        };
        tokio::time::timeout(timeout, fut)
            .await
            .map_err(|_| ActorNodeError::Ask("timed out waiting for member removal".into()))
    }

    /// Execute one [`DataCommand`] through this node's actor tree.
    pub async fn execute(
        &self,
        token: Option<IdempotencyToken>,
        op: DataCommand,
    ) -> Result<Result<DataResponse, DataError>, ActorNodeError> {
        let shard_id = shard_for_key(op.key()).as_u16();
        let handler = self.data_plane_handler();
        match handler.dispatch_command(shard_id, token, op).await {
            ShardOutcome::Applied(res) => Ok(res),
            ShardOutcome::Redirect(r) => Err(ActorNodeError::Redirect(r)),
            ShardOutcome::Unavailable => Err(ActorNodeError::Unavailable),
            ShardOutcome::Overloaded => Err(ActorNodeError::Overloaded),
            ShardOutcome::QuorumTimeout => Err(ActorNodeError::QuorumTimeout),
            ShardOutcome::WrongShard => Err(ActorNodeError::WrongShard),
            ShardOutcome::InternalError(msg) => Err(ActorNodeError::Internal(msg)),
        }
    }

    /// Serve Data Plane v1+v2 multiplexed traffic over an already-bound listener.
    pub fn serve_data_plane_v2_listener(
        &self,
        listener: TcpListener,
        codec_limits: CodecLimitsV2,
        runtime_limits: RuntimeLimits,
    ) -> Result<ActorDataPlaneServerHandle, RuntimeError> {
        let runtime_limits = runtime_limits.validate()?;
        let local_addr = listener.local_addr()?;
        let handler = self.data_plane_handler();
        let metrics = Arc::new(DataPlaneV2Metrics::default());
        let task = tokio::spawn(serve_listener_v2_with_metrics(
            listener,
            handler.clone(),
            codec_limits,
            runtime_limits,
            metrics.clone(),
        ));
        Ok(ActorDataPlaneServerHandle {
            local_addr,
            handler,
            metrics,
            task: Some(task),
        })
    }

    pub async fn start_data_plane_v2(
        &self,
        bind_addr: &str,
        codec_limits: CodecLimitsV2,
        runtime_limits: RuntimeLimits,
    ) -> Result<ActorDataPlaneServerHandle, RuntimeError> {
        let listener = TcpListener::bind(bind_addr).await?;
        self.serve_data_plane_v2_listener(listener, codec_limits, runtime_limits)
    }

    /// Stop this node cleanly (leaving QUIC cluster first if enabled), causing
    /// all watchers to receive `tellus` `Incoming::Terminated` signals.
    pub async fn shutdown(&self) -> Result<(), ActorNodeError> {
        let quic = self.quic.lock().await.take();
        if let Some(quic) = quic {
            quic.leave_and_stop().await;
        }
        let system = self.system.lock().await.take();
        if let Some(system) = system {
            system.stop();
            system
                .terminated()
                .await
                .map_err(|e| ActorNodeError::Internal(e.to_string()))?;
        }
        Ok(())
    }
}

#[async_trait]
impl ShardRouteJudge for ActorClusterNode {
    async fn resolve_shard(&self, shard_id: u16) -> RouteDecision {
        let placement = self.placement_rx.borrow().clone();
        if placement.is_replica(shard_id, self.node_id) {
            RouteDecision::Local {
                route_epoch: placement.epoch(),
            }
        } else if let Some(nearest) =
            placement.nearest_replica_for(shard_id, self.node_id, &self.location)
        {
            RouteDecision::Redirect(RouteRedirect {
                format_version: ROUTE_REDIRECT_FORMAT_VERSION,
                route_epoch: placement.epoch(),
                leader_hint: Some(nearest),
                endpoint_hint: placement.replica_endpoint(nearest).map(ToOwned::to_owned),
            })
        } else {
            RouteDecision::Unavailable
        }
    }
}

#[async_trait]
impl ClusterIngressNode for ActorClusterNode {
    fn backend_kind(&self) -> ClusterBackendKind {
        ClusterBackendKind::Actor
    }

    fn data_plane_handler(&self) -> Arc<dyn RequestHandlerV2> {
        ActorClusterNode::data_plane_handler(self)
    }

    async fn topology_snapshot(&self, min_epoch: Option<u64>) -> Option<TopologySnapshot> {
        let snap = self.topology_snapshot();
        if let Some(required) = min_epoch {
            if snap.placement_epoch < required {
                return None;
            }
        }
        Some(snap)
    }

    async fn shutdown(&self) -> Result<(), String> {
        ActorClusterNode::shutdown(self)
            .await
            .map_err(|e| e.to_string())
    }
}

/// Helper forming an in-process full-mesh cluster of [`ActorClusterNode`]s.
pub struct ActorClusterMesh;

impl ActorClusterMesh {
    /// Connect every pair of nodes symmetrically and wait until all nodes
    /// observe the complete membership set.
    pub async fn form(
        nodes: &[Arc<ActorClusterNode>],
        timeout: Duration,
    ) -> Result<(), ActorNodeError> {
        for i in 0..nodes.len() {
            for j in (i + 1)..nodes.len() {
                nodes[i].connect_peer(&nodes[j]).await?;
            }
        }
        for node in nodes {
            node.wait_for_members(nodes.len(), timeout).await?;
        }
        Ok(())
    }
}
