//! Public [`ActorClusterNode`], [`ActorClusterMesh`], and
//! [`ActorDataPlaneHandler`] facade uniting leaderless `tellus` actors with
//! HomeKV's Compact Data Plane v1/v2 and [`ClusterIngressNode`] SPI.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use tellus::{
    ActorConfig, ActorRef, ActorSystem, AskError, Host, HostEnvelope, MailboxCapacity, Persistence,
    RestartPolicy, SupervisionStrategy,
};
use tokio::net::TcpListener;
use tokio::sync::{watch, Mutex};
use tokio::task::{JoinHandle, JoinSet};

use crate::cluster::actor::consensus::{
    compute_grantor_guard_until, reconfig_guard_wait_ms, Ballot, DEFAULT_CLOCK_DRIFT_GUARD,
    DEFAULT_LEASE_DURATION,
};
use crate::cluster::actor::coordinator_actor::{
    allocate_eventual_memory_shards, AsyncReplicationBatcher, ClusterNodeActor,
    ClusterNodeActorConfig, EventualMemoryShard, FastReplHub, LinearizableReplBatcher,
    NodeShardDirectory, ShardHostSpawner, StrongReplHub, TouchedShardBitmap,
    LINEARIZABLE_REPL_BATCH_FLUSH_WINDOW, LINEARIZABLE_REPL_BATCH_MAX_ENTRIES,
};
use crate::cluster::actor::messages::{
    ActorClusterMetrics, ActorClusterMetricsSnapshot, ActorNodeError, ActorRoutingPolicy,
    ClusterWireMessage, LeaseRenewEntryWire, ShardOutcome, REPLY_OK_DATA, REPLY_PEER_ACK,
    REPLY_SNAPSHOT,
};
use crate::cluster::actor::persistence::{
    ActorPersistenceConfig, ActorWalStatsSnapshot, ActorWalStore, BincodePersistenceCodec,
    EphemeralMemoryStore, MeteredStore,
};
use crate::cluster::actor::replication::{
    ReadConsistency, ReadLeaseScope, ReplicationConfig, WriteConsistency,
};
use crate::cluster::actor::shard_actor::{
    allocate_direct_shard_table, allocate_shard_read_views, allocate_strong_memory_shard_table,
    ask_shard_direct_or_host, FastSetReplyToken, MemoryShardReplicaActor, PrimaryWriteBatchItem,
    PrimaryWriteCoalescer, PrimaryWriteReply, ShardReadFastView, ShardReplicaActor,
    ShardReplicaCommand, SiblingReplica, StrongMemoryShardCell, StrongMemoryShardTable,
};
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
    serve_listener_v2_with_metrics, AsyncV2FastSetCompletion, DataPlaneV2Metrics, HandlerResponse,
    HandlerResponseV2, RequestHandler, RequestHandlerV2, RuntimeError, RuntimeLimits,
};
use crate::storage::{shard_for_key, LOGICAL_SHARD_COUNT};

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
///
/// Uses the lock-free [`NodeShardDirectory`] published via `watch` to bypass
/// `ClusterNodeActor`'s single mailbox, eliminate double-`bincode` serialization
/// on local shard commands, and execute 0-RTT Bodega leased reads directly in
/// memory via [`ShardReadFastView`].
#[derive(Clone)]
pub struct ActorDataPlaneHandler {
    node_id: ClusterNodeId,
    location: TopologyLocation,
    node_ref: ActorRef<ClusterWireMessage>,
    placement_rx: watch::Receiver<Arc<ShardPlacementTable>>,
    directory_rx: watch::Receiver<Option<Arc<NodeShardDirectory>>>,
    ask_timeout: Duration,
}

impl ActorDataPlaneHandler {
    fn map_ask_error(err: AskError) -> ShardOutcome {
        match err {
            AskError::MailboxFull => ShardOutcome::Overloaded,
            AskError::Timeout(_) => ShardOutcome::QuorumTimeout,
            other => ShardOutcome::InternalError(other.to_string()),
        }
    }

    async fn dispatch_via_coordinator(
        &self,
        shard_id: u16,
        token: Option<IdempotencyToken>,
        op: DataCommand,
    ) -> ShardOutcome {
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
            Err(err) => Self::map_ask_error(err),
        }
    }

    fn build_siblings(&self, dir: &NodeShardDirectory, shard_id: u16) -> Vec<SiblingReplica> {
        let self_id = self.node_id;
        let self_region = &self.location.cloud_region;
        dir.placement
            .replicas_ordered_by_locality(shard_id, self_id, &self.location)
            .into_iter()
            .filter(|&id| id != self_id)
            .filter_map(|node_id| {
                dir.peers.get(&node_id).map(|peer| SiblingReplica {
                    node_id,
                    same_region: peer.info.location.cloud_region == *self_region,
                    node_ref: peer.node_ref.clone(),
                })
            })
            .collect()
    }

    fn build_primary_peer(
        &self,
        dir: &NodeShardDirectory,
        primary_id: Option<ClusterNodeId>,
    ) -> Option<SiblingReplica> {
        let self_id = self.node_id;
        let self_region = &self.location.cloud_region;
        primary_id.filter(|&pid| pid != self_id).and_then(|pid| {
            dir.peers.get(&pid).map(|peer| SiblingReplica {
                node_id: pid,
                same_region: peer.info.location.cloud_region == *self_region,
                node_ref: peer.node_ref.clone(),
            })
        })
    }

    fn try_fast_linearizable_read(
        &self,
        dir: &NodeShardDirectory,
        shard_id: u16,
        primary_id: Option<ClusterNodeId>,
        is_primary: bool,
        op: &DataCommand,
    ) -> Option<Result<DataResponse, DataError>> {
        let ReadConsistency::Linearizable { lease_scope, .. } = dir.replication.read_consistency
        else {
            return None;
        };
        let primary_same_region = primary_id
            .and_then(|pid| dir.peers.get(&pid))
            .is_some_and(|p| p.info.location.cloud_region == self.location.cloud_region);
        let want_lease = is_primary
            || matches!(lease_scope, ReadLeaseScope::AllReplicas)
            || primary_same_region;
        if !want_lease {
            return None;
        }
        let outcome = dir.read_views[shard_id as usize].try_read(
            dir.placement.epoch(),
            dir.clock.as_ref(),
            op,
        )?;
        dir.metrics
            .coordinated_reads_total
            .fetch_add(1, Ordering::Relaxed);
        dir.metrics
            .local_lease_reads_total
            .fetch_add(1, Ordering::Relaxed);
        dir.metrics
            .quorum_reads_completed
            .fetch_add(1, Ordering::Relaxed);
        Some(outcome)
    }

    fn try_fast_local_one_read(
        &self,
        dir: &NodeShardDirectory,
        shard_id: u16,
        op: &DataCommand,
    ) -> Option<Result<DataResponse, DataError>> {
        if !matches!(dir.replication.read_consistency, ReadConsistency::LocalOne) {
            return None;
        }
        let outcome = dir.read_views[shard_id as usize].try_read_local_one(dir.clock.as_ref(), op)?;
        dir.metrics
            .coordinated_reads_total
            .fetch_add(1, Ordering::Relaxed);
        dir.metrics
            .quorum_reads_completed
            .fetch_add(1, Ordering::Relaxed);
        Some(outcome)
    }

    fn execute_eventual_local(
        &self,
        dir: &NodeShardDirectory,
        eventual_shards: &[EventualMemoryShard],
        shard_id: u16,
        token: Option<IdempotencyToken>,
        op: DataCommand,
    ) -> Result<DataResponse, DataError> {
        dir.touched_bitmap.mark(shard_id);
        let slot = &eventual_shards[shard_id as usize];
        if op.is_read_only() {
            let outcome = slot.execute_read(dir.clock.as_ref(), &op);
            dir.metrics
                .coordinated_reads_total
                .fetch_add(1, Ordering::Relaxed);
            dir.metrics
                .quorum_reads_completed
                .fetch_add(1, Ordering::Relaxed);
            return outcome;
        }
        let (outcome, delta) = slot.execute_write(
            self.node_id,
            shard_id,
            dir.placement.epoch(),
            dir.clock.as_ref(),
            token,
            op,
        );
        dir.metrics
            .coordinated_writes_total
            .fetch_add(1, Ordering::Relaxed);
        if let Some(entry) = delta {
            if let Some(ref batcher) = dir.replication_batcher {
                batcher.enqueue_for_replicas(
                    dir.placement.replicas_for(shard_id),
                    &dir.peers,
                    self.node_id,
                    entry,
                );
            }
            dir.metrics
                .quorum_writes_completed
                .fetch_add(1, Ordering::Relaxed);
        }
        outcome
    }

    async fn dispatch_command(
        &self,
        shard_id: u16,
        token: Option<IdempotencyToken>,
        op: DataCommand,
    ) -> ShardOutcome {
        if shard_id >= LOGICAL_SHARD_COUNT || shard_for_key(op.key()).as_u16() != shard_id {
            return ShardOutcome::WrongShard;
        }
        let dir_opt = self.directory_rx.borrow().clone();
        let Some(dir) = dir_opt else {
            return self.dispatch_via_coordinator(shard_id, token, op).await;
        };

        let self_id = self.node_id;
        let primary_id = dir.placement.primary_replica_for(shard_id);
        let is_primary = primary_id == Some(self_id);
        let is_lin_write = !op.is_read_only()
            && matches!(
                dir.replication.write_consistency,
                WriteConsistency::Linearizable { .. }
            );
        let is_local = if is_lin_write {
            is_primary
        } else {
            is_primary || dir.placement.is_replica(shard_id, self_id)
        };

        if is_local {
            if let Some(ref eventual_shards) = dir.eventual_shards {
                if op.is_read_only() && token.is_some() {
                    return ShardOutcome::InternalError(
                        "read-only command cannot carry idempotency token".into(),
                    );
                }
                let outcome =
                    self.execute_eventual_local(&dir, eventual_shards, shard_id, token, op);
                return ShardOutcome::Applied(outcome);
            }

            // 0-RTT Bodega leased read fast-view (or LocalOne Disk fast-view):
            // execute directly in memory without entering the shard actor mailbox.
            if op.is_read_only() && token.is_none() {
                if let Some(outcome) =
                    self.try_fast_linearizable_read(&dir, shard_id, primary_id, is_primary, &op)
                {
                    return ShardOutcome::Applied(outcome);
                }
                if let Some(outcome) = self.try_fast_local_one_read(&dir, shard_id, &op) {
                    return ShardOutcome::Applied(outcome);
                }
            }

            dir.touched_bitmap.mark(shard_id);
            let epoch = dir.placement.epoch();
            let replication = dir.replication;

            if is_lin_write {
                if let Some(ref coalescer) = dir.primary_write_coalescer {
                    let (tx, rx) = tokio::sync::oneshot::channel();
                    let write_timeout = replication
                        .write_consistency
                        .timeout()
                        .unwrap_or(self.ask_timeout);
                    coalescer.submit(
                        shard_id,
                        PrimaryWriteBatchItem {
                            epoch,
                            token,
                            op,
                            siblings: dir.siblings_by_shard[shard_id as usize].clone(),
                            replication,
                            deadline: Instant::now() + write_timeout,
                            reply_to: PrimaryWriteReply::Oneshot(tx),
                        },
                        dir.direct_shards.clone(),
                        dir.host.clone(),
                    );
                    return match rx.await {
                        Ok(reply) => reply.into_shard_outcome(),
                        Err(_) => ShardOutcome::Unavailable,
                    };
                }
            }

            let siblings = self.build_siblings(&dir, shard_id);

            let primary_peer = if is_lin_write {
                None
            } else {
                self.build_primary_peer(&dir, primary_id)
            };
            let local_region_replicas = dir
                .placement
                .replicas_in_region(shard_id, &self.location.cloud_region);

            return match ask_shard_direct_or_host(
                dir.direct_shards.as_ref(),
                &dir.host,
                shard_id,
                self.ask_timeout,
                |reply_to| ShardReplicaCommand::Coordinate {
                    epoch,
                    token,
                    op: op.clone(),
                    is_primary,
                    primary_peer: primary_peer.clone(),
                    siblings: siblings.clone(),
                    local_region_replicas,
                    replication,
                    reply_to,
                },
            )
            .await
            {
                Ok(reply) => reply.into_shard_outcome(),
                Err(err) => Self::map_ask_error(err),
            };
        }

        // Non-local shard: forward directly to target peer or return redirect
        // without passing through ClusterNodeActor's mailbox.
        let (target_id, redirect) = if is_lin_write {
            let endpoint_hint = primary_id
                .and_then(|id| dir.placement.replica_endpoint(id))
                .map(ToOwned::to_owned);
            (
                primary_id,
                RouteRedirect {
                    format_version: ROUTE_REDIRECT_FORMAT_VERSION,
                    route_epoch: dir.placement.epoch(),
                    leader_hint: primary_id,
                    endpoint_hint,
                },
            )
        } else {
            let nearest = dir
                .placement
                .nearest_replica_for(shard_id, self_id, &self.location);
            let endpoint_hint = nearest
                .and_then(|id| dir.placement.replica_endpoint(id))
                .map(ToOwned::to_owned);
            (
                nearest,
                RouteRedirect {
                    format_version: ROUTE_REDIRECT_FORMAT_VERSION,
                    route_epoch: dir.placement.epoch(),
                    leader_hint: nearest,
                    endpoint_hint,
                },
            )
        };

        if let ActorRoutingPolicy::TransparentForward { max_hops } = dir.routing_policy {
            if max_hops > 0 {
                if let Some(tid) = target_id {
                    if let Some(peer) = dir.peers.get(&tid) {
                        let command_bincode = match bincode::serialize(&op) {
                            Ok(bytes) => bytes,
                            Err(e) => return ShardOutcome::InternalError(e.to_string()),
                        };
                        let (has_token, token_client_id, token_seq_no) = match token {
                            Some(t) => (true, t.client_id, t.seq_no),
                            None => (false, 0, 0),
                        };
                        dir.metrics
                            .locality_forwards_total
                            .fetch_add(1, Ordering::Relaxed);
                        return match peer
                            .node_ref
                            .ask(self.ask_timeout, |reply_to| {
                                ClusterWireMessage::CoordinateCommand {
                                    shard_id,
                                    hops: 1,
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
                            Err(err) => Self::map_ask_error(err),
                        };
                    }
                }
            }
        }
        dir.metrics.redirects_total.fetch_add(1, Ordering::Relaxed);
        ShardOutcome::Redirect(redirect)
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
    fn try_handle_v2_fast(&self, request: RequestV2) -> Result<HandlerResponseV2, RequestV2> {
        if request.shard_id >= LOGICAL_SHARD_COUNT {
            return Err(request);
        }
        let RequestPayloadV2::Data(ref op) = request.payload else {
            return Err(request);
        };
        let key_shard = shard_for_key(op.key()).as_u16();
        if key_shard != request.shard_id {
            return Err(request);
        }
        enum FastDispatch {
            Handled(HandlerResponseV2),
            Fallback,
        }
        let decision = {
            let borrowed = self.directory_rx.borrow();
            let Some(ref dir) = *borrowed else {
                return Err(request);
            };
            let primary_id = dir.placement.primary_replica_for(request.shard_id);
            let is_primary = primary_id == Some(self.node_id);
            let is_local = is_primary || dir.placement.is_replica(request.shard_id, self.node_id);
            if !is_local {
                FastDispatch::Fallback
            } else if let Some(ref eventual_shards) = dir.eventual_shards {
                if op.is_read_only() && request.token.is_some() {
                    FastDispatch::Handled(HandlerResponseV2::empty(Status::MalformedRequest))
                } else {
                    let shard_id = request.shard_id;
                    let token = request.token;
                    let RequestPayloadV2::Data(op) = request.payload else {
                        unreachable!()
                    };
                    return match self.execute_eventual_local(
                        dir,
                        eventual_shards,
                        shard_id,
                        token,
                        op,
                    ) {
                        Ok(data) => Ok(HandlerResponseV2::ok_data(data)),
                        Err(err) => Ok(HandlerResponseV2::domain_error(err)),
                    };
                }
            } else if request.token.is_some() || !op.is_read_only() {
                FastDispatch::Fallback
            } else if let Some(outcome) = self
                .try_fast_linearizable_read(dir, request.shard_id, primary_id, is_primary, op)
                .or_else(|| self.try_fast_local_one_read(dir, request.shard_id, op))
            {
                match outcome {
                    Ok(data) => FastDispatch::Handled(HandlerResponseV2::ok_data(data)),
                    Err(err) => FastDispatch::Handled(HandlerResponseV2::domain_error(err)),
                }
            } else {
                FastDispatch::Fallback
            }
        };
        match decision {
            FastDispatch::Handled(resp) => Ok(resp),
            FastDispatch::Fallback => Err(request),
        }
    }

    fn try_handle_v2_get_into(
        &self,
        shard_id: u16,
        key: &[u8],
        out: &mut Vec<u8>,
    ) -> Option<Result<bool, Status>> {
        let res = self.try_handle_v2_get_into_batched(shard_id, key, out)?;
        if res.is_ok() {
            self.flush_fast_get_metrics(1);
        }
        Some(res)
    }

    fn try_handle_v2_get_into_batched(
        &self,
        shard_id: u16,
        key: &[u8],
        out: &mut Vec<u8>,
    ) -> Option<Result<bool, Status>> {
        if shard_id >= LOGICAL_SHARD_COUNT || shard_for_key(key).as_u16() != shard_id {
            return None;
        }
        let borrowed = self.directory_rx.borrow();
        let dir = borrowed.as_ref()?;
        if let Some(ref eventual_shards) = dir.eventual_shards {
            let is_local = dir.placement.primary_replica_for(shard_id) == Some(self.node_id)
                || dir.placement.is_replica(shard_id, self.node_id);
            if !is_local {
                return None;
            }
            let found = eventual_shards[shard_id as usize].try_get_bytes_into(
                dir.clock.as_ref(),
                key,
                out,
            )?;
            return Some(Ok(found));
        }
        match dir.replication.read_consistency {
            ReadConsistency::LocalOne => {
                let is_local = dir.placement.primary_replica_for(shard_id) == Some(self.node_id)
                    || dir.placement.is_replica(shard_id, self.node_id);
                if !is_local {
                    return None;
                }
                let found = dir.read_views[shard_id as usize].try_read_local_one_bytes_into(
                    dir.clock.as_ref(),
                    key,
                    out,
                )?;
                Some(Ok(found))
            }
            ReadConsistency::Linearizable { lease_scope, .. } => {
                if !matches!(lease_scope, ReadLeaseScope::AllReplicas) {
                    let primary_id = dir.placement.primary_replica_for(shard_id);
                    let is_primary = primary_id == Some(self.node_id);
                    if !is_primary && !dir.placement.is_replica(shard_id, self.node_id) {
                        return None;
                    }
                    let primary_same_region = primary_id
                        .and_then(|pid| dir.peers.get(&pid))
                        .is_some_and(|p| p.info.location.cloud_region == self.location.cloud_region);
                    if !is_primary && !primary_same_region {
                        return None;
                    }
                }
                let found = dir.read_views[shard_id as usize].try_read_bytes_into(
                    dir.placement.epoch(),
                    dir.clock.as_ref(),
                    key,
                    out,
                )?;
                Some(Ok(found))
            }
            _ => None,
        }
    }

    fn flush_fast_get_metrics(&self, completed_reads: u64) {
        if completed_reads == 0 {
            return;
        }
        let borrowed = self.directory_rx.borrow();
        if let Some(dir) = borrowed.as_ref() {
            dir.metrics
                .coordinated_reads_total
                .fetch_add(completed_reads, Ordering::Relaxed);
            if matches!(
                dir.replication.read_consistency,
                ReadConsistency::Linearizable { .. }
            ) {
                dir.metrics
                    .local_lease_reads_total
                    .fetch_add(completed_reads, Ordering::Relaxed);
            }
            dir.metrics
                .quorum_reads_completed
                .fetch_add(completed_reads, Ordering::Relaxed);
        }
    }

    fn try_handle_v2_set_fast(
        &self,
        shard_id: u16,
        key: &[u8],
        value: &[u8],
    ) -> Option<Result<u64, Status>> {
        if shard_id >= LOGICAL_SHARD_COUNT || shard_for_key(key).as_u16() != shard_id {
            return None;
        }
        let borrowed = self.directory_rx.borrow();
        let dir = borrowed.as_ref()?;
        let eventual_shards = dir.eventual_shards.as_ref()?;
        let is_local = dir.placement.primary_replica_for(shard_id) == Some(self.node_id)
            || dir.placement.is_replica(shard_id, self.node_id);
        if !is_local {
            return None;
        }
        dir.touched_bitmap.mark(shard_id);
        let res = eventual_shards[shard_id as usize].execute_set_bytes_fast(
            self.node_id,
            dir.placement.epoch(),
            dir.clock.as_ref(),
            key,
            value,
        );
        dir.metrics
            .coordinated_writes_total
            .fetch_add(1, Ordering::Relaxed);
        match res {
            Ok((version, eff_epoch, stamp)) => {
                if let Some(ref batcher) = dir.replication_batcher {
                    batcher.enqueue_raw_for_replicas(
                        dir.placement.replicas_for(shard_id),
                        &dir.peers,
                        self.node_id,
                        shard_id,
                        eff_epoch,
                        stamp,
                        version,
                        key,
                        value,
                    );
                }
                dir.metrics
                    .quorum_writes_completed
                    .fetch_add(1, Ordering::Relaxed);
                Some(Ok(version))
            }
            Err(_) => Some(Err(Status::InternalError)),
        }
    }

    fn try_submit_v2_set_async(
        &self,
        request_id: u64,
        shard_id: u16,
        key: &[u8],
        value: &[u8],
        reply_tx: &tokio::sync::mpsc::UnboundedSender<AsyncV2FastSetCompletion>,
    ) -> bool {
        if shard_id >= LOGICAL_SHARD_COUNT || shard_for_key(key).as_u16() != shard_id {
            return false;
        }
        let borrowed = self.directory_rx.borrow();
        let Some(ref dir) = *borrowed else {
            return false;
        };
        if dir.eventual_shards.is_some() {
            return false;
        }
        let Some(ref coalescer) = dir.primary_write_coalescer else {
            return false;
        };
        if dir.placement.primary_replica_for(shard_id) != Some(self.node_id) {
            return false;
        }
        let replication = dir.replication;
        let write_timeout = match replication.write_consistency {
            WriteConsistency::Linearizable { timeout } => timeout,
            _ => return false,
        };
        dir.touched_bitmap.mark(shard_id);
        let epoch = dir.placement.epoch();
        let deadline = Instant::now() + write_timeout;
        let siblings = dir.siblings_by_shard[shard_id as usize].clone();
        if let (Some(ref mem_table), Some(ref direct_table)) =
            (&dir.strong_memory_shards, &dir.direct_shards)
        {
            if let Some(cell) = mem_table[shard_id as usize].get() {
                if let Some(origin_ref) = direct_table[shard_id as usize]
                    .read()
                    .ok()
                    .and_then(|g| g.clone())
                {
                    if cell.try_inline_primary_set(
                        epoch,
                        request_id,
                        key,
                        value,
                        siblings.clone(),
                        replication,
                        deadline,
                        reply_tx,
                        &origin_ref,
                    ) {
                        return true;
                    }
                }
            }
        }
        coalescer.submit(
            shard_id,
            PrimaryWriteBatchItem {
                epoch,
                token: None,
                op: DataCommand::Set {
                    key: key.to_vec(),
                    value: value.to_vec(),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                },
                siblings,
                replication,
                deadline,
                reply_to: PrimaryWriteReply::FastSet(FastSetReplyToken::new(
                    request_id,
                    reply_tx.clone(),
                )),
            },
            dir.direct_shards.clone(),
            dir.host.clone(),
        );
        true
    }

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
            RequestPayloadV2::ShardScan(query) => {
                self.dispatch_shard_scan(request.shard_id, request.token, query)
                    .await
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

impl ActorDataPlaneHandler {
    async fn dispatch_shard_scan(
        &self,
        shard_id: u16,
        token: Option<IdempotencyToken>,
        query: crate::data_plane::ShardScanQuery,
    ) -> HandlerResponseV2 {
        let limits = CodecLimitsV2::default();
        if shard_id >= LOGICAL_SHARD_COUNT {
            return HandlerResponseV2::empty(Status::WrongShard);
        }
        if crate::data_plane::validate_shard_scan_query(token, &query, limits).is_err() {
            return HandlerResponseV2::empty(Status::MalformedRequest);
        }
        let dir_opt = self.directory_rx.borrow().clone();
        let Some(dir) = dir_opt else {
            return HandlerResponseV2::empty(Status::ClosedOrUnavailable);
        };
        let primary_id = dir.placement.primary_replica_for(shard_id);
        let is_primary = primary_id == Some(self.node_id);
        let is_local = is_primary || dir.placement.is_replica(shard_id, self.node_id);

        if let Some(ref eventual_shards) = dir.eventual_shards {
            if !is_local {
                if let Some(pid) = primary_id {
                    let endpoint_hint = dir.peers.get(&pid).map(|p| p.info.data_endpoint.clone());
                    return HandlerResponseV2::redirect(RouteRedirect {
                        format_version: ROUTE_REDIRECT_FORMAT_VERSION,
                        route_epoch: dir.placement.epoch(),
                        leader_hint: Some(pid),
                        endpoint_hint,
                    });
                }
                return HandlerResponseV2::empty(Status::ClosedOrUnavailable);
            }
            dir.metrics
                .coordinated_reads_total
                .fetch_add(1, Ordering::Relaxed);
            return match eventual_shards[shard_id as usize].scan_range(
                dir.clock.as_ref(),
                &query,
                limits,
            ) {
                Ok(page) => {
                    dir.metrics
                        .quorum_reads_completed
                        .fetch_add(1, Ordering::Relaxed);
                    HandlerResponseV2::ok_shard_scan(page)
                }
                Err(crate::data_plane::CodecError::ValueTooLarge { .. }) => {
                    HandlerResponseV2::empty(Status::InternalError)
                }
                Err(_) => HandlerResponseV2::empty(Status::MalformedRequest),
            };
        }

        match dir.replication.read_consistency {
            ReadConsistency::Linearizable { lease_scope, .. } => {
                let primary_same_region = primary_id
                    .and_then(|pid| dir.peers.get(&pid))
                    .is_some_and(|p| p.info.location.cloud_region == self.location.cloud_region);
                let scope_ok = matches!(lease_scope, ReadLeaseScope::AllReplicas)
                    || is_primary
                    || primary_same_region;
                if is_local && scope_ok {
                    if let Some(res) = dir.read_views[shard_id as usize].try_scan(
                        dir.placement.epoch(),
                        dir.clock.as_ref(),
                        &query,
                        limits,
                    ) {
                        dir.metrics
                            .coordinated_reads_total
                            .fetch_add(1, Ordering::Relaxed);
                        return match res {
                            Ok(page) => {
                                // Strictly increment local_lease_reads_total ONLY on 0-RTT Linearizable hit.
                                dir.metrics
                                    .local_lease_reads_total
                                    .fetch_add(1, Ordering::Relaxed);
                                dir.metrics
                                    .quorum_reads_completed
                                    .fetch_add(1, Ordering::Relaxed);
                                HandlerResponseV2::ok_shard_scan(page)
                            }
                            Err(crate::data_plane::CodecError::ValueTooLarge { .. }) => {
                                HandlerResponseV2::empty(Status::InternalError)
                            }
                            Err(_) => HandlerResponseV2::empty(Status::MalformedRequest),
                        };
                    }
                }
                self.dispatch_primary_shard_scan(&dir, shard_id, primary_id, is_primary, query, limits)
                    .await
            }
            ReadConsistency::Quorum { .. } | ReadConsistency::LocalQuorum { .. } => {
                // Route Quorum/LocalQuorum shard scans to the fenced primary linearizable path
                // (never incrementing local_lease_reads_total).
                self.dispatch_primary_shard_scan(&dir, shard_id, primary_id, is_primary, query, limits)
                    .await
            }
            ReadConsistency::LocalOne => {
                if is_local {
                    if let Some(res) = dir.read_views[shard_id as usize].try_scan_local_one(
                        dir.clock.as_ref(),
                        &query,
                        limits,
                    ) {
                        dir.metrics
                            .coordinated_reads_total
                            .fetch_add(1, Ordering::Relaxed);
                        return match res {
                            Ok(page) => {
                                dir.metrics
                                    .quorum_reads_completed
                                    .fetch_add(1, Ordering::Relaxed);
                                HandlerResponseV2::ok_shard_scan(page)
                            }
                            Err(crate::data_plane::CodecError::ValueTooLarge { .. }) => {
                                HandlerResponseV2::empty(Status::InternalError)
                            }
                            Err(_) => HandlerResponseV2::empty(Status::MalformedRequest),
                        };
                    }
                }
                self.dispatch_primary_shard_scan(&dir, shard_id, primary_id, is_primary, query, limits)
                    .await
            }
        }
    }

    async fn dispatch_primary_shard_scan(
        &self,
        dir: &Arc<NodeShardDirectory>,
        shard_id: u16,
        primary_id: Option<ClusterNodeId>,
        is_primary: bool,
        query: crate::data_plane::ShardScanQuery,
        limits: CodecLimitsV2,
    ) -> HandlerResponseV2 {
        let Some(pid) = primary_id else {
            return HandlerResponseV2::empty(Status::ClosedOrUnavailable);
        };
        let target_ref = if is_primary {
            self.node_ref.clone()
        } else if let Some(peer) = dir.peers.get(&pid) {
            peer.node_ref.clone()
        } else {
            return HandlerResponseV2::empty(Status::ClosedOrUnavailable);
        };
        let Ok(request_frame) = crate::data_plane::encode_request_v2(
            &RequestV2 {
                request_id: 1,
                shard_id,
                token: None,
                payload: RequestPayloadV2::ShardScan(query),
            },
            limits,
        ) else {
            return HandlerResponseV2::empty(Status::MalformedRequest);
        };
        dir.metrics
            .coordinated_reads_total
            .fetch_add(1, Ordering::Relaxed);
        let epoch = dir.placement.epoch();
        let as_of_ts_ms = dir.clock.now_ms();
        let ask_res = target_ref
            .ask(self.ask_timeout, |reply_to| {
                ClusterWireMessage::PrimaryShardScanAndLease {
                    shard_id,
                    epoch,
                    as_of_ts_ms,
                    request_frame,
                    reply_to,
                }
            })
            .await;
        match ask_res {
            Ok(reply) if reply.ok => {
                match crate::data_plane::decode_response_v2(&reply.response_frame, limits) {
                    Ok(resp) if resp.status == Status::Ok => {
                        HandlerResponseV2::new(Status::Ok, resp.payload)
                    }
                    _ => HandlerResponseV2::empty(Status::InternalError),
                }
            }
            Ok(reply) if reply.timed_out => HandlerResponseV2::empty(Status::ClosedOrUnavailable),
            _ => HandlerResponseV2::empty(Status::ClosedOrUnavailable),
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
    peers_rx: watch::Receiver<BTreeMap<ClusterNodeId, ActorRef<ClusterWireMessage>>>,
    directory_rx: watch::Receiver<Option<Arc<NodeShardDirectory>>>,
    read_views: Arc<[Arc<ShardReadFastView>]>,
    replication_batcher: Option<Arc<AsyncReplicationBatcher>>,
    lin_repl_batcher: Option<Arc<LinearizableReplBatcher>>,
    fast_repl: Option<Arc<FastReplHub>>,
    strong_repl: Option<Arc<StrongReplHub>>,
    next_config_epoch: AtomicU64,
    metrics: Arc<ActorClusterMetrics>,
    wal_store: Option<ActorWalStore>,
    system: Mutex<Option<ActorSystem<ClusterWireMessage>>>,
    quic: Mutex<Option<TellusQuicCluster>>,
    lease_heartbeat: Mutex<Option<JoinHandle<()>>>,
    batch_flusher: Mutex<Option<JoinHandle<()>>>,
    lin_batch_flusher: Mutex<Option<JoinHandle<()>>>,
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
        let (peers_tx, peers_rx) = watch::channel(BTreeMap::new());
        let (directory_tx, directory_rx) = watch::channel(None);
        let touched_bitmap = Arc::new(TouchedShardBitmap::new());
        let read_views = allocate_shard_read_views();
        let eventual_shards = match (
            &config.persistence,
            config.replication.write_consistency,
            config.replication.read_consistency,
            config.shard_idle_passivation,
        ) {
            (
                ActorPersistenceConfig::Memory { .. },
                WriteConsistency::One,
                ReadConsistency::LocalOne,
                None,
            ) => Some(allocate_eventual_memory_shards()),
            _ => None,
        };
        if eventual_shards.is_none()
            && matches!(config.replication.read_consistency, ReadConsistency::LocalOne)
        {
            for view in read_views.iter() {
                view.enable_local_one_mirror();
            }
        }
        let metrics = Arc::new(ActorClusterMetrics::default());
        // Fail-closed security: bind plaintext loopback TCP replication ONLY for
        // InsecureDev + EventualMemoryShard. Production MutualTls stays strictly on QUIC.
        let fast_repl = match (&eventual_shards, &config.remoting) {
            (Some(shards), Some(remoting_cfg))
                if matches!(
                    remoting_cfg.tls_mode,
                    crate::cluster::actor::transport::ActorQuicTlsMode::InsecureDev
                ) =>
            {
                let hub = FastReplHub::start(
                    remoting_cfg.bind_addr.ip(),
                    shards.clone(),
                    metrics.clone(),
                    touched_bitmap.clone(),
                )
                .await
                .map_err(|e| ActorNodeError::Remoting(format!("fast repl bind failed: {e}")))?;
                Some(hub)
            }
            _ => None,
        };
        let replication_batcher = if matches!(
            config.replication.write_consistency,
            WriteConsistency::One
        ) {
            Some(Arc::new(
                AsyncReplicationBatcher::default().with_fast_repl(fast_repl.clone()),
            ))
        } else {
            None
        };

        let node_id = config.node_id;
        let clock = config.clock.clone();
        let passivation_enabled = config.shard_idle_passivation.is_some();
        let snapshot_every_n_events = config.persistence.snapshot_every_n_events();
        let store_timeout = config.persistence.store_timeout();
        // P1-1: populate DirectShardTable strictly when passivation is disabled so Host
        // idle tracking is never bypassed while passivation is active.
        let direct_shards = (!passivation_enabled).then(allocate_direct_shard_table);
        let primary_write_coalescer = matches!(
            config.replication.write_consistency,
            WriteConsistency::Linearizable { .. }
        )
        .then(PrimaryWriteCoalescer::new);
        // Fail-closed security: bind plaintext binary TCP strong replication ONLY for
        // InsecureDev + Linearizable + !passivation_enabled. MutualTls stays strictly on QUIC.
        let strong_repl = match (&direct_shards, config.replication.write_consistency, &config.remoting)
        {
            (Some(table), WriteConsistency::Linearizable { .. }, Some(remoting_cfg))
                if matches!(
                    remoting_cfg.tls_mode,
                    crate::cluster::actor::transport::ActorQuicTlsMode::InsecureDev
                ) =>
            {
                let hub = StrongReplHub::start(
                    remoting_cfg.bind_addr.ip(),
                    node_id,
                    table.clone(),
                    read_views.clone(),
                    directory_rx.clone(),
                    touched_bitmap.clone(),
                )
                .await
                .map_err(|e| ActorNodeError::Remoting(format!("strong repl bind failed: {e}")))?;
                Some(hub)
            }
            _ => None,
        };
        let lin_repl_batcher = if matches!(
            config.replication.write_consistency,
            WriteConsistency::Linearizable { .. }
        ) {
            Some(Arc::new(
                LinearizableReplBatcher::new(
                    LINEARIZABLE_REPL_BATCH_MAX_ENTRIES,
                    LINEARIZABLE_REPL_BATCH_FLUSH_WINDOW,
                    store_timeout.max(config.ask_timeout),
                )
                .with_strong_repl(strong_repl.clone()),
            ))
        } else {
            None
        };
        let mailbox = match config.shard_mailbox_capacity {
            Some(cap) => MailboxCapacity::Bounded(cap),
            None => MailboxCapacity::Unbounded,
        };
        let shard_config = ActorConfig::default()
            .with_mailbox_capacity(mailbox)
            .with_supervision_strategy(SupervisionStrategy::Restart(RestartPolicy::new(
                NonZeroU32::new(5).expect("5 is non-zero"),
            )));

        let use_strong_memory_fast = matches!(config.persistence, ActorPersistenceConfig::Memory { .. })
            && !passivation_enabled
            && matches!(
                config.replication.write_consistency,
                WriteConsistency::Linearizable { .. }
            );
        let strong_memory_shards: Option<StrongMemoryShardTable> =
            use_strong_memory_fast.then(allocate_strong_memory_shard_table);

        let (wal_store, initial_touched_shards, spawn_shard_host): (
            Option<ActorWalStore>,
            BTreeSet<u16>,
            ShardHostSpawner,
        ) = match config.persistence {
            ActorPersistenceConfig::Memory { .. } if use_strong_memory_fast => {
                let metrics_cb = metrics.clone();
                let views_cb = read_views.clone();
                let batcher_cb = replication_batcher.clone();
                let lin_batcher_cb = lin_repl_batcher.clone();
                let direct_cb = direct_shards.clone();
                let strong_mem_cb = strong_memory_shards.clone();
                let spawner: ShardHostSpawner = Arc::new(move |root_ctx, host_config| {
                    let clock = clock.clone();
                    let metrics_cb = metrics_cb.clone();
                    let views_cb = views_cb.clone();
                    let batcher_cb = batcher_cb.clone();
                    let lin_batcher_cb = lin_batcher_cb.clone();
                    let direct_cb = direct_cb.clone();
                    let strong_mem_cb = strong_mem_cb.clone();
                    let host_actor = Host::new(host_config, move |&shard_id: &u16, host_ctx| {
                        let fast_view = views_cb[shard_id as usize].clone();
                        let shard_actor = ShardReplicaActor::new_with_fast_view(
                            node_id,
                            shard_id,
                            clock.clone(),
                            false,
                            snapshot_every_n_events,
                            metrics_cb.clone(),
                            fast_view,
                        )
                        .with_replication_batcher(batcher_cb.clone())
                        .with_lin_repl_batcher(lin_batcher_cb.clone());
                        let cell = Arc::new(StrongMemoryShardCell::new(shard_actor));
                        let shard_ref = host_ctx.spawn_with_config(
                            MemoryShardReplicaActor::new(cell.clone()),
                            shard_config,
                        );
                        if let Some(ref table) = direct_cb {
                            *table[shard_id as usize]
                                .write()
                                .unwrap_or_else(|e| e.into_inner()) = Some(shard_ref.clone());
                        }
                        if let Some(ref mem_table) = strong_mem_cb {
                            let _ = mem_table[shard_id as usize].set(cell);
                        }
                        shard_ref
                    });
                    root_ctx.spawn(host_actor)
                });
                (None, BTreeSet::new(), spawner)
            }
            ActorPersistenceConfig::Memory { .. } => {
                let store = MeteredStore::new(EphemeralMemoryStore::default(), metrics.clone());
                let metrics_cb = metrics.clone();
                let views_cb = read_views.clone();
                let batcher_cb = replication_batcher.clone();
                let lin_batcher_cb = lin_repl_batcher.clone();
                let direct_cb = direct_shards.clone();
                let spawner: ShardHostSpawner = Arc::new(move |root_ctx, host_config| {
                    let store = store.clone();
                    let clock = clock.clone();
                    let metrics_cb = metrics_cb.clone();
                    let views_cb = views_cb.clone();
                    let batcher_cb = batcher_cb.clone();
                    let lin_batcher_cb = lin_batcher_cb.clone();
                    let direct_cb = direct_cb.clone();
                    let host_actor = Host::new(host_config, move |&shard_id: &u16, host_ctx| {
                        let persistence = Persistence::new(store.clone())
                            .with_snapshot_store(store.clone())
                            .with_codec(BincodePersistenceCodec)
                            .with_timeout(store_timeout)
                            .expect("validated non-zero store_timeout");
                        let fast_view = views_cb[shard_id as usize].clone();
                        let shard_ref = host_ctx.spawn_event_sourced_with_config(
                            ShardReplicaActor::new_with_fast_view(
                                node_id,
                                shard_id,
                                clock.clone(),
                                passivation_enabled,
                                snapshot_every_n_events,
                                metrics_cb.clone(),
                                fast_view,
                            )
                            .with_replication_batcher(batcher_cb.clone())
                            .with_lin_repl_batcher(lin_batcher_cb.clone()),
                            persistence,
                            shard_config,
                        );
                        if let Some(ref table) = direct_cb {
                            *table[shard_id as usize]
                                .write()
                                .unwrap_or_else(|e| e.into_inner()) = Some(shard_ref.clone());
                        }
                        shard_ref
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
                let views_cb = read_views.clone();
                let batcher_cb = replication_batcher.clone();
                let lin_batcher_cb = lin_repl_batcher.clone();
                let direct_cb = direct_shards.clone();
                let spawner: ShardHostSpawner = Arc::new(move |root_ctx, host_config| {
                    let store = store.clone();
                    let clock = clock.clone();
                    let metrics_cb = metrics_cb.clone();
                    let views_cb = views_cb.clone();
                    let batcher_cb = batcher_cb.clone();
                    let lin_batcher_cb = lin_batcher_cb.clone();
                    let direct_cb = direct_cb.clone();
                    let host_actor = Host::new(host_config, move |&shard_id: &u16, host_ctx| {
                        let persistence = Persistence::new(store.clone())
                            .with_snapshot_store(store.clone())
                            .with_timeout(store_timeout)
                            .expect("validated non-zero store_timeout");
                        let fast_view = views_cb[shard_id as usize].clone();
                        let shard_ref = host_ctx.spawn_event_sourced_with_config(
                            ShardReplicaActor::new_with_fast_view(
                                node_id,
                                shard_id,
                                clock.clone(),
                                passivation_enabled,
                                snapshot_every_n_events,
                                metrics_cb.clone(),
                                fast_view,
                            )
                            .with_replication_batcher(batcher_cb.clone())
                            .with_lin_repl_batcher(lin_batcher_cb.clone()),
                            persistence,
                            shard_config,
                        );
                        if let Some(ref table) = direct_cb {
                            *table[shard_id as usize]
                                .write()
                                .unwrap_or_else(|e| e.into_inner()) = Some(shard_ref.clone());
                        }
                        shard_ref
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
            store_timeout,
            clock: config.clock,
            placement_tx,
            peers_tx,
            directory_tx,
            touched_bitmap,
            read_views: read_views.clone(),
            direct_shards: direct_shards.clone(),
            primary_write_coalescer: primary_write_coalescer.clone(),
            strong_memory_shards,
            eventual_shards: eventual_shards.clone(),
            replication_batcher: replication_batcher.clone(),
            fast_repl: fast_repl.clone(),
            strong_repl: strong_repl.clone(),
            metrics: metrics.clone(),
            initial_touched_shards,
            spawn_shard_host,
        });

        let has_eventual_shards = eventual_shards.is_some();
        let fast_repl_addr = fast_repl
            .as_ref()
            .map(|h| h.local_addr())
            .or_else(|| strong_repl.as_ref().map(|h| h.local_addr()));
        let system = ActorSystem::new(root_actor);
        let node_ref = system.root().clone();

        let quic = if let Some(remoting_cfg) = config.remoting {
            let handle = TellusQuicCluster::start(
                remoting_cfg,
                self_info,
                node_ref.clone(),
                placement_rx.clone(),
                fast_repl_addr,
            )
            .await?;
            Some(handle)
        } else {
            None
        };

        let lease_heartbeat_task = (!has_eventual_shards)
            .then(|| spawn_node_lease_heartbeat(config.node_id, directory_rx.clone()));
        let batch_flusher_task = replication_batcher
            .as_ref()
            .map(|batcher| spawn_replication_batch_flusher(batcher.clone(), directory_rx.clone()));
        let lin_batch_flusher_task = lin_repl_batcher.as_ref().map(|b| b.spawn_flusher());

        Ok(Self {
            node_id: config.node_id,
            data_endpoint: config.data_endpoint,
            location: config.location,
            ask_timeout: config.ask_timeout,
            node_ref,
            placement_rx,
            peers_rx,
            directory_rx,
            read_views,
            replication_batcher,
            lin_repl_batcher,
            fast_repl,
            strong_repl,
            next_config_epoch: AtomicU64::new(2),
            metrics,
            wal_store,
            system: Mutex::new(Some(system)),
            quic: Mutex::new(quic),
            lease_heartbeat: Mutex::new(lease_heartbeat_task),
            batch_flusher: Mutex::new(batch_flusher_task),
            lin_batch_flusher: Mutex::new(lin_batch_flusher_task),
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

    /// Return the atomic-fenced 0-RTT read fast-view for `shard_id` (if valid).
    pub fn shard_read_fast_view(&self, shard_id: u16) -> Option<&Arc<ShardReadFastView>> {
        self.read_views.get(shard_id as usize)
    }

    /// Return the bound loopback `FastReplHub` TCP address, if enabled
    /// (strictly `InsecureDev` + `EventualMemoryShard`; always `None` under `MutualTls`).
    pub fn fast_repl_addr(&self) -> Option<SocketAddr> {
        self.fast_repl.as_ref().map(|h| h.local_addr())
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
            directory_rx: self.directory_rx.clone(),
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

    fn allocate_config_epoch(&self) -> u64 {
        let min_epoch = self.placement_rx.borrow().epoch().saturating_add(1);
        loop {
            let cur = self.next_config_epoch.load(Ordering::Relaxed);
            let next = cur.max(min_epoch);
            if self
                .next_config_epoch
                .compare_exchange(
                    cur,
                    next.saturating_add(2),
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                )
                .is_ok()
            {
                return next;
            }
        }
    }

    /// Initiate a consensus-safe joint-quorum reconfiguration
    /// (`Stable -> Joint(config_epoch, old_voters, new_voters, learners)`) on `shard_id`.
    pub async fn begin_shard_reconfig(
        &self,
        shard_id: u16,
        config_epoch: u64,
        old_voters: BTreeSet<ClusterNodeId>,
        new_voters: BTreeSet<ClusterNodeId>,
    ) -> Result<(), ActorNodeError> {
        if shard_id >= LOGICAL_SHARD_COUNT {
            return Err(ActorNodeError::WrongShard);
        }
        let old_vec: Vec<u64> = old_voters.into_iter().collect();
        let new_vec: Vec<u64> = new_voters.into_iter().collect();
        let ack = self
            .node_ref
            .ask(self.ask_timeout, |reply_to| {
                ClusterWireMessage::BeginShardReconfig {
                    shard_id,
                    config_epoch,
                    old_voters: old_vec,
                    new_voters: new_vec,
                    reply_to: Some(reply_to),
                }
            })
            .await
            .map_err(|e| ActorNodeError::Ask(e.to_string()))?;
        if !ack.ok {
            return Err(ActorNodeError::Internal(format!(
                "BeginShardReconfig rejected for shard {shard_id} epoch {config_epoch}"
            )));
        }
        Ok(())
    }

    /// Finalize a `Joint` reconfiguration (`Joint -> Stable(config_epoch + 1)`).
    /// Fails closed if any learner has not caught up to `committed_seq`.
    pub async fn finalize_shard_reconfig(
        &self,
        shard_id: u16,
        config_epoch: u64,
    ) -> Result<(), ActorNodeError> {
        if shard_id >= LOGICAL_SHARD_COUNT {
            return Err(ActorNodeError::WrongShard);
        }
        let ack = self
            .node_ref
            .ask(self.ask_timeout, |reply_to| {
                ClusterWireMessage::FinalizeShardReconfig {
                    shard_id,
                    config_epoch,
                    reply_to: Some(reply_to),
                }
            })
            .await
            .map_err(|e| ActorNodeError::Ask(e.to_string()))?;
        if !ack.ok {
            return Err(ActorNodeError::Internal(format!(
                "FinalizeShardReconfig rejected fail-closed for shard {shard_id} epoch {config_epoch}"
            )));
        }
        Ok(())
    }

    /// Transfer primary ownership of `shard_id` to `target_node_id` after
    /// snapshot catch-up (via `Joint` if `target_node_id` is outside current
    /// voters) and waiting out the monotonic `ceil(L + DELTA)` lease guard.
    pub async fn transfer_shard_primary(
        &self,
        shard_id: u16,
        target_node_id: ClusterNodeId,
    ) -> Result<(), ActorNodeError> {
        if shard_id >= LOGICAL_SHARD_COUNT {
            return Err(ActorNodeError::WrongShard);
        }
        if target_node_id == 0 {
            return Err(ActorNodeError::InvalidConfig(
                "target_node_id must be > 0".into(),
            ));
        }
        let peers = self.peers_rx.borrow().clone();
        if target_node_id != self.node_id && !peers.contains_key(&target_node_id) {
            return Err(ActorNodeError::Unavailable);
        }

        let placement = self.placement();
        let old_voters = placement.voter_set_for(shard_id);
        let mut handoff_voters = old_voters.clone();
        handoff_voters.insert(target_node_id);

        if target_node_id != self.node_id {
            let target_ref = peers
                .get(&target_node_id)
                .cloned()
                .ok_or(ActorNodeError::Unavailable)?;

            // Push fresh snapshot from self to target and wait for durable install ack.
            let snap_reply = self
                .node_ref
                .ask(self.ask_timeout, |reply_to| {
                    ClusterWireMessage::FetchShardSnapshot { shard_id, reply_to }
                })
                .await
                .map_err(|e| ActorNodeError::Ask(e.to_string()))?;
            if snap_reply.status_tag != REPLY_SNAPSHOT {
                return Err(ActorNodeError::Internal(format!(
                    "FetchShardSnapshot failed with tag {}",
                    snap_reply.status_tag
                )));
            }
            let (snap_epoch, snapshot_bincode): (u64, Vec<u8>) =
                bincode::deserialize(&snap_reply.payload_bincode)
                    .map_err(|e| ActorNodeError::Encoding(e.to_string()))?;
            let install_ack = target_ref
                .ask(self.ask_timeout, |reply_to| {
                    ClusterWireMessage::InstallShardSnapshot {
                        shard_id,
                        epoch: snap_epoch.max(placement.epoch()),
                        snapshot_bincode,
                        ack_to: Some(reply_to),
                    }
                })
                .await
                .map_err(|e| ActorNodeError::Ask(e.to_string()))?;
            if !install_ack.ok {
                return Err(ActorNodeError::Internal(format!(
                    "target {target_node_id} rejected snapshot install for shard {shard_id}"
                )));
            }

            // Enter Joint if target is outside current voters, await learner catch-up & finalize.
            if !old_voters.contains(&target_node_id) && !old_voters.is_empty() {
                let config_epoch = self.allocate_config_epoch();
                self.begin_shard_reconfig(
                    shard_id,
                    config_epoch,
                    old_voters.clone(),
                    handoff_voters.clone(),
                )
                .await?;
                let deadline = tokio::time::Instant::now() + self.ask_timeout;
                loop {
                    if self
                        .finalize_shard_reconfig(shard_id, config_epoch)
                        .await
                        .is_ok()
                    {
                        break;
                    }
                    if tokio::time::Instant::now() >= deadline {
                        return Err(ActorNodeError::QuorumTimeout);
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
        }

        // Wait out unacked old Bodega Roster Leases across ceil(L + DELTA).
        tokio::time::sleep(Duration::from_millis(reconfig_guard_wait_ms())).await;

        // Re-snapshot live peers after the catch-up and guard wait so newly joined
        // spectators receive the handoff and departed targets fail closed.
        let peers = self.peers_rx.borrow().clone();
        if target_node_id != self.node_id && !peers.contains_key(&target_node_id) {
            return Err(ActorNodeError::Unavailable);
        }

        let handoff_epoch = self.placement().epoch().saturating_add(1);
        let voter_vec: Vec<u64> = handoff_voters.into_iter().collect();

        // Step down local primary first (when transferring away), then ask ALL
        // live peers (including spectators and target) concurrently so no peer
        // observes a stale pre-transfer primary when transfer_shard_primary returns.
        if target_node_id != self.node_id {
            let step_ack = self
                .node_ref
                .ask(self.ask_timeout, |reply_to| {
                    ClusterWireMessage::ShardPrimaryHandoff {
                        shard_id,
                        epoch: handoff_epoch,
                        new_primary_id: target_node_id,
                        voters: voter_vec.clone(),
                        reply_to: Some(reply_to),
                    }
                })
                .await
                .map_err(|e| {
                    ActorNodeError::Ask(format!(
                        "local step-down ShardPrimaryHandoff failed for shard {shard_id}: {e}"
                    ))
                })?;
            if !step_ack.ok {
                return Err(ActorNodeError::Internal(format!(
                    "local step-down failed for shard {shard_id}"
                )));
            }

            let mut join_set = JoinSet::new();
            let timeout = self.ask_timeout;
            for (&pid, pref) in &peers {
                let peer_ref = pref.clone();
                let voters = voter_vec.clone();
                join_set.spawn(async move {
                    let res = peer_ref
                        .ask(timeout, |reply_to| {
                            ClusterWireMessage::ShardPrimaryHandoff {
                                shard_id,
                                epoch: handoff_epoch,
                                new_primary_id: target_node_id,
                                voters,
                                reply_to: Some(reply_to),
                            }
                        })
                        .await;
                    (pid, res)
                });
            }

            let mut target_rejected = false;
            let mut failures = Vec::new();
            while let Some(joined) = join_set.join_next().await {
                match joined {
                    Ok((pid, Ok(ack))) if ack.ok => {
                        let _ = pid;
                    }
                    Ok((pid, Ok(_))) => {
                        if pid == target_node_id {
                            target_rejected = true;
                        }
                        failures.push(format!("peer {pid} rejected handoff"));
                    }
                    Ok((pid, Err(err))) => {
                        failures.push(format!("peer {pid} ask failed/timed out: {err}"));
                    }
                    Err(join_err) => {
                        failures.push(format!("handoff task join failed: {join_err}"));
                    }
                }
            }
            if !failures.is_empty() {
                if target_rejected && failures.len() == 1 {
                    return Err(ActorNodeError::QuorumTimeout);
                }
                return Err(ActorNodeError::Ask(format!(
                    "ShardPrimaryHandoff for shard {shard_id} -> node {target_node_id} epoch {handoff_epoch} did not receive ack from all live peers (partial handoff may be retried idempotently): {}",
                    failures.join("; ")
                )));
            }
        } else {
            let mut join_set = JoinSet::new();
            let timeout = self.ask_timeout;
            let self_id = self.node_id;
            let self_ref = self.node_ref.clone();
            let self_voters = voter_vec.clone();
            join_set.spawn(async move {
                let res = self_ref
                    .ask(timeout, |reply_to| {
                        ClusterWireMessage::ShardPrimaryHandoff {
                            shard_id,
                            epoch: handoff_epoch,
                            new_primary_id: self_id,
                            voters: self_voters,
                            reply_to: Some(reply_to),
                        }
                    })
                    .await;
                (self_id, res)
            });
            for (&pid, pref) in &peers {
                let peer_ref = pref.clone();
                let voters = voter_vec.clone();
                join_set.spawn(async move {
                    let res = peer_ref
                        .ask(timeout, |reply_to| {
                            ClusterWireMessage::ShardPrimaryHandoff {
                                shard_id,
                                epoch: handoff_epoch,
                                new_primary_id: self_id,
                                voters,
                                reply_to: Some(reply_to),
                            }
                        })
                        .await;
                    (pid, res)
                });
            }

            let mut self_rejected = false;
            let mut failures = Vec::new();
            while let Some(joined) = join_set.join_next().await {
                match joined {
                    Ok((pid, Ok(ack))) if ack.ok => {
                        let _ = pid;
                    }
                    Ok((pid, Ok(_))) => {
                        if pid == self_id {
                            self_rejected = true;
                        }
                        failures.push(format!("peer {pid} rejected handoff"));
                    }
                    Ok((pid, Err(err))) => {
                        failures.push(format!("peer {pid} ask failed/timed out: {err}"));
                    }
                    Err(join_err) => {
                        failures.push(format!("handoff task join failed: {join_err}"));
                    }
                }
            }
            if !failures.is_empty() {
                if self_rejected && failures.len() == 1 {
                    return Err(ActorNodeError::QuorumTimeout);
                }
                return Err(ActorNodeError::Ask(format!(
                    "self-transfer ShardPrimaryHandoff for shard {shard_id} -> node {self_id} epoch {handoff_epoch} did not receive ack from all live peers (partial handoff may be retried idempotently): {}",
                    failures.join("; ")
                )));
            }
        }
        Ok(())
    }

    /// Gracefully drain all shards for which this node holds primary ownership,
    /// transferring leadership to caught-up peers after waiting out
    /// `ceil(L + DELTA)` unacked Bodega Roster Leases, and broadcast
    /// `LeaveNotice` to connected peers.
    pub async fn drain_and_handoff(&self) -> Result<(), ActorNodeError> {
        let reply = self
            .node_ref
            .ask(self.ask_timeout, |reply_to| {
                ClusterWireMessage::DrainNodeShards { reply_to }
            })
            .await
            .map_err(|e| ActorNodeError::Ask(e.to_string()))?;
        if reply.status_tag != REPLY_OK_DATA {
            return Err(ActorNodeError::Internal(format!(
                "DrainNodeShards failed with status tag {}",
                reply.status_tag
            )));
        }
        let resp: DataResponse = bincode::deserialize(&reply.payload_bincode)
            .map_err(|e| ActorNodeError::Encoding(e.to_string()))?;
        let DataResponse::OptBytes(Some(bytes)) = resp else {
            return Err(ActorNodeError::Encoding(
                "unexpected DrainNodeShards payload".into(),
            ));
        };
        let handoffs: Vec<(u16, ClusterNodeId)> =
            bincode::deserialize(&bytes).map_err(|e| ActorNodeError::Encoding(e.to_string()))?;

        let mut waited_guard = false;
        for (shard_id, target_node_id) in handoffs {
            if target_node_id == 0 {
                return Err(ActorNodeError::Unavailable);
            }
            self.transfer_shard_primary(shard_id, target_node_id)
                .await?;
            waited_guard = true;
        }

        if !waited_guard {
            tokio::time::sleep(Duration::from_millis(reconfig_guard_wait_ms())).await;
        }

        let peers = self.peers_rx.borrow().clone();
        for pref in peers.values() {
            pref.tell(ClusterWireMessage::LeaveNotice {
                node_id: self.node_id,
            });
        }
        Ok(())
    }

    /// Flush all pending outbound `AsyncReplicationBatcher` and `LinearizableReplBatcher`
    /// deltas immediately. Returns the total number of entries dispatched to sibling peers.
    pub fn flush_replication(&self) -> usize {
        let async_n = self
            .replication_batcher
            .as_ref()
            .map_or(0, |b| b.flush_all());
        let lin_n = self
            .lin_repl_batcher
            .as_ref()
            .map_or(0, |b| b.flush_all());
        async_n + lin_n
    }

    /// Stop this node cleanly (draining pending replication batches and
    /// leaving the QUIC cluster first if enabled), causing all watchers to receive
    /// `tellus` `Incoming::Terminated` signals.
    pub async fn shutdown(&self) -> Result<(), ActorNodeError> {
        if let Some(bf) = self.batch_flusher.lock().await.take() {
            bf.abort();
            let _ = bf.await;
        }
        if let Some(lbf) = self.lin_batch_flusher.lock().await.take() {
            lbf.abort();
            let _ = lbf.await;
        }
        let _ = self.flush_replication();
        if let Some(ref hub) = self.fast_repl {
            let deadline = Instant::now() + Duration::from_millis(50);
            while hub.inflight() > 0 && Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            hub.shutdown();
        }
        if let Some(ref hub) = self.strong_repl {
            hub.shutdown();
        }
        if let Some(hb) = self.lease_heartbeat.lock().await.take() {
            hb.abort();
            let _ = hb.await;
        }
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

/// Periodic `2 ms` flusher for `WriteConsistency::One` fire-and-forget batches.
fn spawn_replication_batch_flusher(
    batcher: Arc<AsyncReplicationBatcher>,
    directory_rx: watch::Receiver<Option<Arc<NodeShardDirectory>>>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(batcher.flush_interval());
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            ticker.tick().await;
            if directory_rx.has_changed().is_err() {
                break;
            }
            if let Some(dir) = directory_rx.borrow().clone() {
                let _ = batcher.flush_for_live_peers(&dir.peers);
            }
        }
    })
}

/// Coalesced per-`(primary, peer)` Bodega Roster Lease heartbeat.
///
/// Every `35ms` (well inside `DEFAULT_LEASE_DURATION = 120ms`), gathers all
/// already-fenced primary shards on this node and sends ONE `BatchLeaseRenew`
/// RPC per sibling peer instead of 1,024 independent per-shard RPCs.
/// Strictly linearizable:
/// - Advances local `ShardReadFastView::guard_until` to `t_send + L + DELTA`
///   BEFORE outbound wire send (preserving `t_p_send <= t_a_recv`).
/// - Applies returned acks through `ShardReplicaCommand::ApplyPrimaryLeaseRenew`,
///   enforcing exact per-shard `(epoch, fence)` and joint-quorum checks.
fn spawn_node_lease_heartbeat(
    self_id: ClusterNodeId,
    directory_rx: watch::Receiver<Option<Arc<NodeShardDirectory>>>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_millis(55));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            ticker.tick().await;
            if directory_rx.has_changed().is_err() {
                break;
            }
            let Some(dir) = directory_rx.borrow().clone() else {
                continue;
            };
            if !matches!(
                dir.replication.read_consistency,
                ReadConsistency::Linearizable { .. }
            ) {
                continue;
            }
            let rf = dir.replication.replication_factor.max(1);
            if rf <= 1 || dir.peers.is_empty() {
                continue;
            }

            let mut per_peer: BTreeMap<ClusterNodeId, Vec<LeaseRenewEntryWire>> = BTreeMap::new();
            let mut candidates: BTreeMap<u16, (u64, Ballot)> = BTreeMap::new();
            for sid in 0..LOGICAL_SHARD_COUNT {
                if dir.placement.primary_replica_for(sid) != Some(self_id) {
                    continue;
                }
                let Some((epoch, fence, hlc)) =
                    dir.read_views[sid as usize].primary_renew_candidate()
                else {
                    continue;
                };
                if dir.placement.epoch() != epoch {
                    continue;
                }
                let entry = LeaseRenewEntryWire {
                    shard_id: sid,
                    epoch,
                    fence,
                    as_of_ts_ms: hlc,
                };
                let mut any_peer = false;
                for &peer_id in dir.placement.replicas_for(sid) {
                    if peer_id != self_id && dir.peers.contains_key(&peer_id) {
                        per_peer.entry(peer_id).or_default().push(entry.clone());
                        any_peer = true;
                    }
                }
                if any_peer {
                    candidates.insert(sid, (epoch, fence));
                }
            }
            if per_peer.is_empty() {
                continue;
            }

            let t_send = Instant::now();
            let guard_deadline = compute_grantor_guard_until(
                t_send,
                DEFAULT_LEASE_DURATION,
                DEFAULT_CLOCK_DRIFT_GUARD,
            );
            for &sid in candidates.keys() {
                dir.read_views[sid as usize].advance_guard_until(guard_deadline);
            }

            let mut join = JoinSet::new();
            let ask_timeout = Duration::from_millis(80);
            for (peer_id, entries) in per_peer {
                let Some(peer) = dir.peers.get(&peer_id) else {
                    continue;
                };
                let peer_ref = peer.node_ref.clone();
                join.spawn(async move {
                    peer_ref
                        .ask(ask_timeout, |reply_to| ClusterWireMessage::BatchLeaseRenew {
                            entries,
                            reply_to,
                        })
                        .await
                        .ok()
                });
            }

            let mut acks: BTreeMap<u16, BTreeSet<ClusterNodeId>> = BTreeMap::new();
            for &sid in candidates.keys() {
                let mut set = BTreeSet::new();
                set.insert(self_id);
                acks.insert(sid, set);
            }
            while let Some(res) = join.join_next().await {
                let Ok(Some(batch_reply)) = res else {
                    continue;
                };
                let from = batch_reply.from_node_id;
                for rep in batch_reply.replies {
                    if rep.ok {
                        if let Some(&(epoch, fence)) = candidates.get(&rep.shard_id) {
                            if rep.promised_fence == fence && epoch > 0 {
                                if let Some(set) = acks.get_mut(&rep.shard_id) {
                                    set.insert(from);
                                }
                            }
                        }
                    }
                }
            }

            let needed_majority = rf / 2 + 1;
            for (sid, (epoch, fence)) in candidates {
                if let Some(ok_nodes) = acks.remove(&sid) {
                    if ok_nodes.len() >= needed_majority
                        && dir.read_views[sid as usize]
                            .try_extend_primary_lease_fast(epoch, fence, t_send)
                    {
                        continue;
                    }
                    if ok_nodes.len() > 1 {
                        dir.host.tell(HostEnvelope {
                            key: sid,
                            message: ShardReplicaCommand::ApplyPrimaryLeaseRenew {
                                epoch,
                                fence,
                                t_send,
                                ok_nodes,
                                rf,
                            },
                        });
                    }
                }
            }
        }
    })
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

#[cfg(test)]
mod reconfig_tests {
    use super::*;

    fn find_key_for_primary(
        placement: &ShardPlacementTable,
        primary: ClusterNodeId,
    ) -> (u16, Vec<u8>) {
        for i in 0..20_000u32 {
            let key = format!("rc-k-{i}").into_bytes();
            let shard_id = shard_for_key(&key).as_u16();
            if placement.primary_replica_for(shard_id) == Some(primary) {
                return (shard_id, key);
            }
        }
        panic!("could not find key for primary {primary}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn n5_rf3_transfer_shard_primary_and_drain_and_handoff_preserve_linearizable_state() {
        let cluster_id = *b"homekv-reconfig5";
        let mut nodes = Vec::new();
        for (id, region, zone) in [
            (1u64, "us-east-1", "a"),
            (2u64, "us-east-1", "b"),
            (3u64, "us-west-2", "a"),
            (4u64, "us-west-2", "b"),
            (5u64, "eu-west-1", "a"),
        ] {
            let node = Arc::new(
                ActorClusterNode::start(ActorNodeConfig {
                    node_id: id,
                    cluster_id,
                    data_endpoint: format!("127.0.0.1:{}", 21000 + id),
                    location: TopologyLocation::new(region, zone),
                    replication: ReplicationConfig::linearizable(3, Duration::from_secs(2)),
                    routing_policy: ActorRoutingPolicy::TransparentForward { max_hops: 2 },
                    ..ActorNodeConfig::default()
                })
                .await
                .expect("start actor node"),
            );
            nodes.push(node);
        }
        ActorClusterMesh::form(&nodes, Duration::from_secs(5))
            .await
            .expect("form N=5, RF=3 mesh");

        let placement = nodes[0].placement();
        let (shard_id, key) = find_key_for_primary(&placement, 1);
        let old_voters = placement.voter_set_for(shard_id);
        let target_node_id = (1u64..=5)
            .find(|id| !old_voters.contains(id))
            .expect("N=5, RF=3 has non-voter peer");

        // Write initial value via primary node 1.
        assert_eq!(
            nodes[0]
                .execute(
                    None,
                    DataCommand::Set {
                        key: key.clone(),
                        value: b"before-handoff".to_vec(),
                        condition: SetCondition::Always,
                        ttl: TtlSpec::Clear,
                        return_prev: false,
                    },
                )
                .await
                .unwrap()
                .unwrap()
                .is_applied_mutation(),
            true
        );

        // Transfer primary ownership to a peer outside old_voters (exercises Joint + catch-up + guard).
        let started = tokio::time::Instant::now();
        nodes[0]
            .transfer_shard_primary(shard_id, target_node_id)
            .await
            .expect("transfer_shard_primary succeeds");
        assert!(
            started.elapsed() >= Duration::from_millis(reconfig_guard_wait_ms()),
            "transfer_shard_primary must wait out ceil(L + DELTA)"
        );
        // Every live node — including non-target spectators — MUST agree immediately.
        for n in &nodes {
            assert_eq!(
                n.placement().primary_replica_for(shard_id),
                Some(target_node_id),
                "node {} observed stale primary after transfer_shard_primary",
                n.node_id()
            );
        }

        // New primary serves read of pre-handoff value and accepts a fresh write.
        let target = &nodes[(target_node_id - 1) as usize];
        assert_eq!(
            target
                .execute(None, DataCommand::Get { key: key.clone() })
                .await
                .unwrap()
                .unwrap(),
            DataResponse::OptBytes(Some(b"before-handoff".to_vec()))
        );
        // Fast-view synchronous 0-RTT read hits directly without entering mailbox.
        let handler = target.data_plane_handler();
        let before_fast = target.metrics().local_lease_reads_total;
        let fast_req = RequestV2 {
            request_id: 42,
            shard_id,
            token: None,
            payload: RequestPayloadV2::Data(DataCommand::Get { key: key.clone() }),
        };
        let fast_state = target
            .shard_read_fast_view(shard_id)
            .unwrap()
            .snapshot_fence_state();
        assert!(
            handler.try_handle_v2_fast(fast_req).is_ok(),
            "leased clean primary shard should serve 0-RTT read via try_handle_v2_fast (placement_epoch={}, fast_state={fast_state:?})",
            target.placement().epoch()
        );
        assert_eq!(target.metrics().local_lease_reads_total, before_fast + 1);
        target
            .execute(
                None,
                DataCommand::Set {
                    key: key.clone(),
                    value: b"after-handoff".to_vec(),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                },
            )
            .await
            .unwrap()
            .unwrap();

        // Gracefully drain target_node_id and verify survivors observe departure and retain value.
        target
            .drain_and_handoff()
            .await
            .expect("drain_and_handoff succeeds");
        let survivor = nodes
            .iter()
            .find(|n| n.node_id() != target_node_id)
            .unwrap();
        survivor
            .wait_for_max_members(4, Duration::from_secs(5))
            .await
            .expect("survivor sees drained departure");
        assert_eq!(
            survivor
                .execute(None, DataCommand::Get { key })
                .await
                .unwrap()
                .unwrap(),
            DataResponse::OptBytes(Some(b"after-handoff".to_vec()))
        );
        assert_eq!(ActorClusterMetricsSnapshot::SERIES_COUNT, 24);

        for n in nodes {
            n.shutdown().await.unwrap();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn self_transfer_updates_all_peers_and_dead_peer_times_out_cleanly() {
        let cluster_id = *b"homekv-selfxfer3";
        let mut nodes = Vec::new();
        for id in 1u64..=3 {
            let node = Arc::new(
                ActorClusterNode::start(ActorNodeConfig {
                    node_id: id,
                    cluster_id,
                    data_endpoint: format!("127.0.0.1:{}", 21200 + id),
                    location: TopologyLocation::new("us-east-1", format!("z-{id}")),
                    replication: ReplicationConfig::linearizable(3, Duration::from_secs(2)),
                    ask_timeout: Duration::from_millis(400),
                    ..ActorNodeConfig::default()
                })
                .await
                .expect("start node"),
            );
            nodes.push(node);
        }
        ActorClusterMesh::form(&nodes, Duration::from_secs(5))
            .await
            .expect("form RF=3 mesh");

        let placement = nodes[0].placement();
        let (shard_id, key) = find_key_for_primary(&placement, 2);
        nodes[1]
            .execute(
                None,
                DataCommand::Set {
                    key: key.clone(),
                    value: b"v1".to_vec(),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                },
            )
            .await
            .unwrap()
            .unwrap();

        // Self-transfer on node 1 must notify nodes 2 and 3 synchronously before returning.
        nodes[0]
            .transfer_shard_primary(shard_id, 1)
            .await
            .expect("self-transfer succeeds");
        for n in &nodes {
            assert_eq!(
                n.placement().primary_replica_for(shard_id),
                Some(1),
                "node {} missed self-transfer primary override",
                n.node_id()
            );
        }

        // Verify fast-view epoch mismatch falls back cleanly.
        let fast_view = nodes[0].shard_read_fast_view(shard_id).unwrap();
        let wrong_epoch = nodes[0].placement().epoch().saturating_add(99);
        assert!(
            fast_view
                .try_read(
                    wrong_epoch,
                    &SystemClock,
                    &DataCommand::Get { key: key.clone() }
                )
                .is_none(),
            "fast-view must reject mismatched placement epoch"
        );

        // Shut down node 3 so peer 3 is unreachable; transfer_shard_primary must return Err without deadlock.
        let node3 = nodes.pop().unwrap();
        node3.shutdown().await.unwrap();
        // Immediately attempt self-transfer before death watch might remove node 3 (or succeed if already removed).
        let _ = nodes[0].transfer_shard_primary(shard_id, 1).await;
        // Wait for surviving pair to converge and retry idempotently.
        nodes[0]
            .wait_for_max_members(2, Duration::from_secs(5))
            .await
            .expect("survivors converge after node 3 shutdown");
        nodes[0]
            .transfer_shard_primary(shard_id, 2)
            .await
            .expect("idempotent retry succeeds on live peers");
        for n in &nodes {
            assert_eq!(n.placement().primary_replica_for(shard_id), Some(2));
        }

        for n in nodes {
            n.shutdown().await.unwrap();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn premature_finalize_reconfig_rejected_fail_closed_before_learner_catchup() {
        let cluster_id = *b"homekv-reconfail";
        let mut nodes = Vec::new();
        for id in 1u64..=3 {
            let node = Arc::new(
                ActorClusterNode::start(ActorNodeConfig {
                    node_id: id,
                    cluster_id,
                    data_endpoint: format!("127.0.0.1:{}", 21100 + id),
                    location: TopologyLocation::new("us-east-1", format!("z-{id}")),
                    replication: ReplicationConfig::linearizable(3, Duration::from_secs(2)),
                    ..ActorNodeConfig::default()
                })
                .await
                .expect("start node"),
            );
            nodes.push(node);
        }
        ActorClusterMesh::form(&nodes, Duration::from_secs(5))
            .await
            .expect("form RF=3 mesh");

        let shard_id = 0u16;
        let old_voters: BTreeSet<ClusterNodeId> = [1, 2, 3].into_iter().collect();
        let new_voters: BTreeSet<ClusterNodeId> = [3, 4, 5].into_iter().collect();
        nodes[0]
            .begin_shard_reconfig(shard_id, 10, old_voters, new_voters)
            .await
            .expect("enter joint with unreachable learners 4 and 5");
        // Finalize MUST fail closed because learners 4 and 5 have not caught up.
        assert!(
            nodes[0]
                .finalize_shard_reconfig(shard_id, 10)
                .await
                .is_err(),
            "premature finalize before learner catch-up must fail closed"
        );

        for n in nodes {
            n.shutdown().await.unwrap();
        }
    }

    #[test]
    fn eventual_memory_shard_alignment_lww_tie_break_tombstones_ttl_and_tokens() {
        use crate::cluster::actor::replication::ReplicaStamp;
        use crate::data_model::SimClock;

        assert_eq!(std::mem::align_of::<EventualMemoryShard>(), 64);
        assert_eq!(std::mem::size_of::<EventualMemoryShard>() % 64, 0);

        let clock = SimClock::new(1_000);
        let shard = EventualMemoryShard::new();
        let key = b"ev-k1".to_vec();
        let sid = shard_for_key(&key).as_u16();

        // Write with idempotency token and replay.
        let tok = IdempotencyToken {
            client_id: 7,
            seq_no: 1,
        };
        let (res1, delta1) = shard.execute_write(
            1,
            sid,
            1,
            &clock,
            Some(tok),
            DataCommand::Incr { key: key.clone() },
        );
        assert_eq!(res1.unwrap(), DataResponse::Int(1));
        assert!(delta1.is_some());
        let (res_dup, delta_dup) = shard.execute_write(
            1,
            sid,
            1,
            &clock,
            Some(tok),
            DataCommand::Incr { key: key.clone() },
        );
        assert_eq!(res_dup.unwrap(), DataResponse::Int(1));
        assert!(delta_dup.is_none());

        // Set string with 50ms TTL, verify zero-alloc read before and after expiry.
        let ttl_key = b"ev-ttl".to_vec();
        let ttl_sid = shard_for_key(&ttl_key).as_u16();
        let (set_res, set_delta) = shard.execute_write(
            1,
            ttl_sid,
            1,
            &clock,
            None,
            DataCommand::Set {
                key: ttl_key.clone(),
                value: b"short-lived".to_vec(),
                condition: SetCondition::Always,
                ttl: TtlSpec::RelativeMs(50),
                return_prev: false,
            },
        );
        assert!(set_res.unwrap().is_applied_mutation());
        let set_delta = set_delta.unwrap();

        let mut buf = Vec::new();
        assert_eq!(
            shard.try_get_bytes_into(&clock, &ttl_key, &mut buf),
            Some(true)
        );
        assert_eq!(buf, b"short-lived");

        clock.advance_ms(60);
        buf.clear();
        assert_eq!(
            shard.try_get_bytes_into(&clock, &ttl_key, &mut buf),
            Some(false)
        );
        assert!(buf.is_empty());

        // LWW tie-break & tombstone anti-resurrection.
        let lww_key = b"ev-lww".to_vec();
        let s_low = ReplicaStamp {
            hlc_ts_ms: 2_000,
            origin_node_id: 1,
            origin_seq: 1,
        };
        let s_high = ReplicaStamp {
            hlc_ts_ms: 2_000,
            origin_node_id: 2,
            origin_seq: 1,
        };
        let rec_low = bincode::deserialize(&set_delta.record_bincode).unwrap();
        let rec_none: Option<crate::data_model::EntryRecord> = None;
        let (applied_low, _) = shard.apply_lww_entry(1, s_low, lww_key.clone(), rec_low);
        assert!(applied_low);
        let (applied_tomb, _) = shard.apply_lww_entry(1, s_high, lww_key.clone(), rec_none);
        assert!(applied_tomb);
        // Stale pre-delete SET must be ignored and never resurrect deleted key.
        let rec_low2 = bincode::deserialize(&set_delta.record_bincode).unwrap();
        let (applied_stale, _) = shard.apply_lww_entry(1, s_low, lww_key.clone(), rec_low2);
        assert!(!applied_stale);
        let out = shard
            .execute_read(&clock, &DataCommand::Get { key: lww_key })
            .unwrap();
        assert_eq!(out, DataResponse::OptBytes(None));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn async_replication_batcher_dedups_hot_keys_caps_at_256_and_flushes_on_timer_and_shutdown()
    {
        use crate::cluster::actor::messages::BatchedReplicaEntryWire;
        use crate::cluster::actor::replication::ReplicaStamp;

        let ev_repl = ReplicationConfig {
            replication_factor: 3,
            write_consistency: WriteConsistency::One,
            read_consistency: ReadConsistency::LocalOne,
            ..ReplicationConfig::default()
        };
        let cluster_id = *b"homekv-evbatch01";
        let mut nodes = Vec::new();
        for id in 1u64..=3 {
            nodes.push(Arc::new(
                ActorClusterNode::start(ActorNodeConfig {
                    node_id: id,
                    cluster_id,
                    data_endpoint: format!("127.0.0.1:{}", 21200 + id),
                    location: TopologyLocation::new("us-east-1", format!("z-{id}")),
                    replication: ev_repl,
                    ..ActorNodeConfig::default()
                })
                .await
                .unwrap(),
            ));
        }
        ActorClusterMesh::form(&nodes, Duration::from_secs(5))
            .await
            .unwrap();

        // 1) Direct batcher test: hot-key overwrite dedup retains strictly highest ReplicaStamp.
        let batcher = AsyncReplicationBatcher::new(256, Duration::from_millis(50));
        let target_ref = nodes[1].node_ref().clone();
        let hot_key = b"hot-dedup-key".to_vec();
        let hot_sid = shard_for_key(&hot_key).as_u16();
        let make_rec = |v: &[u8]| {
            bincode::serialize(&Some(crate::data_model::EntryRecord {
                version: 1,
                expires_at_ms: None,
                value: crate::data_model::DataValue::Bytes(v.to_vec()),
            }))
            .unwrap()
        };
        batcher.enqueue(
            2,
            target_ref.clone(),
            BatchedReplicaEntryWire {
                shard_id: hot_sid,
                epoch: 1,
                stamp: ReplicaStamp {
                    hlc_ts_ms: 5_000,
                    origin_node_id: 1,
                    origin_seq: 1,
                },
                key: hot_key.clone(),
                record_bincode: make_rec(b"old"),
            },
        );
        batcher.enqueue(
            2,
            target_ref.clone(),
            BatchedReplicaEntryWire {
                shard_id: hot_sid,
                epoch: 1,
                stamp: ReplicaStamp {
                    hlc_ts_ms: 5_000,
                    origin_node_id: 1,
                    origin_seq: 2,
                },
                key: hot_key.clone(),
                record_bincode: make_rec(b"newest"),
            },
        );
        // Out-of-order older stamp must NOT replace newer stamp.
        batcher.enqueue(
            2,
            target_ref.clone(),
            BatchedReplicaEntryWire {
                shard_id: hot_sid,
                epoch: 1,
                stamp: ReplicaStamp {
                    hlc_ts_ms: 4_999,
                    origin_node_id: 9,
                    origin_seq: 9,
                },
                key: hot_key.clone(),
                record_bincode: make_rec(b"stale"),
            },
        );
        assert_eq!(batcher.pending_for_peer(2), 1);
        assert_eq!(batcher.flush_all(), 1);
        assert_eq!(batcher.pending_len(), 0);

        // 2) Enqueue 256 distinct keys -> triggers immediate cap flush (pending drops to 0).
        for i in 0u32..256 {
            let k = format!("cap-{i}").into_bytes();
            let sid = shard_for_key(&k).as_u16();
            batcher.enqueue(
                2,
                target_ref.clone(),
                BatchedReplicaEntryWire {
                    shard_id: sid,
                    epoch: 1,
                    stamp: ReplicaStamp {
                        hlc_ts_ms: 6_000,
                        origin_node_id: 1,
                        origin_seq: 10 + u64::from(i),
                    },
                    key: k,
                    record_bincode: make_rec(b"v"),
                },
            );
        }
        assert_eq!(batcher.pending_for_peer(2), 0);

        // 3) Dead-peer pruning drops queued entries for absent peers.
        batcher.enqueue(
            999,
            target_ref,
            BatchedReplicaEntryWire {
                shard_id: hot_sid,
                epoch: 1,
                stamp: ReplicaStamp {
                    hlc_ts_ms: 7_000,
                    origin_node_id: 1,
                    origin_seq: 1,
                },
                key: b"orphan".to_vec(),
                record_bincode: make_rec(b"x"),
            },
        );
        assert_eq!(batcher.pending_for_peer(999), 1);
        batcher.flush_for_live_peers(&BTreeMap::new());
        assert_eq!(batcher.pending_len(), 0);

        // 4) End-to-end eventual fast-path SET/GET/DEL + 2ms timer flush + metric checks.
        let handler0 = nodes[0].data_plane_handler();
        let e2e_key = b"e2e-ev-key".to_vec();
        let e2e_sid = shard_for_key(&e2e_key).as_u16();
        let set_fast = handler0
            .try_handle_v2_fast(RequestV2 {
                request_id: 10,
                shard_id: e2e_sid,
                token: Some(IdempotencyToken {
                    client_id: 42,
                    seq_no: 1,
                }),
                payload: RequestPayloadV2::Data(DataCommand::Set {
                    key: e2e_key.clone(),
                    value: b"eventual-value".to_vec(),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                }),
            })
            .expect("EventualMemoryShard executes SET synchronously with token");
        assert_eq!(set_fast.status, Status::Ok);

        // Zero-alloc batched GET on node 0 MUST NOT increment local_lease_reads_total.
        let mut out = Vec::new();
        assert_eq!(
            handler0.try_handle_v2_get_into_batched(e2e_sid, &e2e_key, &mut out),
            Some(Ok(true))
        );
        assert_eq!(out, b"eventual-value");
        handler0.flush_fast_get_metrics(1);
        let m0 = nodes[0].metrics();
        assert!(m0.coordinated_reads_total >= 1);
        assert!(m0.quorum_reads_completed >= 1);
        assert_eq!(m0.local_lease_reads_total, 0);

        // Wait for 2ms periodic flusher to replicate hot_key + cap + e2e_key across all 3 nodes.
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            let n1_ok = matches!(
                nodes[1]
                    .execute(None, DataCommand::Get { key: e2e_key.clone() })
                    .await,
                Ok(Ok(DataResponse::OptBytes(Some(ref v)))) if v == b"eventual-value"
            );
            let n2_ok = matches!(
                nodes[2]
                    .execute(None, DataCommand::Get { key: e2e_key.clone() })
                    .await,
                Ok(Ok(DataResponse::OptBytes(Some(ref v)))) if v == b"eventual-value"
            );
            if n1_ok
                && n2_ok
                && nodes[1].metrics().replica_syncs_applied_total > 0
                && nodes[2].metrics().replica_syncs_applied_total > 0
            {
                break;
            }
            assert!(Instant::now() < deadline, "eventual replicas did not converge");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            nodes[1]
                .execute(None, DataCommand::Get { key: hot_key })
                .await
                .unwrap()
                .unwrap(),
            DataResponse::OptBytes(Some(b"newest".to_vec()))
        );

        // Delete tombstone converges via flush_replication().
        assert!(handler0
            .try_handle_v2_fast(RequestV2 {
                request_id: 11,
                shard_id: e2e_sid,
                token: None,
                payload: RequestPayloadV2::Data(DataCommand::Del {
                    key: e2e_key.clone(),
                    condition: DeleteCondition::Always,
                    return_prev: false,
                }),
            })
            .is_ok());
        let _ = nodes[0].flush_replication();
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            let n1_gone = matches!(
                nodes[1]
                    .execute(None, DataCommand::Get { key: e2e_key.clone() })
                    .await,
                Ok(Ok(DataResponse::OptBytes(None)))
            );
            let n2_gone = matches!(
                nodes[2]
                    .execute(None, DataCommand::Get { key: e2e_key.clone() })
                    .await,
                Ok(Ok(DataResponse::OptBytes(None)))
            );
            if n1_gone && n2_gone {
                break;
            }
            assert!(Instant::now() < deadline, "delete tombstone did not converge");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        // Shutdown drains cleanly.
        for n in nodes {
            n.shutdown().await.unwrap();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn disk_wal_eventual_mode_persists_and_serves_local_one_fast_view_with_zero_lease_count()
    {
        use crate::cluster::actor::persistence::ActorWalConfig;

        let dir = std::env::temp_dir().join(format!(
            "homekv-disk-ev-{}-{}",
            std::process::id(),
            Instant::now().elapsed().as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let cfg = ActorNodeConfig {
            node_id: 1,
            cluster_id: *b"homekv-diskev001",
            data_endpoint: "127.0.0.1:21301".to_string(),
            location: TopologyLocation::new("us-east-1", "z-1"),
            replication: ReplicationConfig {
                replication_factor: 1,
                write_consistency: WriteConsistency::One,
                read_consistency: ReadConsistency::LocalOne,
                ..ReplicationConfig::default()
            },
            persistence: ActorPersistenceConfig::Disk(
                ActorWalConfig::new(&dir).with_fsync(false),
            ),
            ..ActorNodeConfig::default()
        };
        let node = ActorClusterNode::start(cfg).await.unwrap();
        let key = b"disk-ev-key".to_vec();
        let sid = shard_for_key(&key).as_u16();
        let res = node
            .execute(
                None,
                DataCommand::Set {
                    key: key.clone(),
                    value: b"wal-backed".to_vec(),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                },
            )
            .await
            .unwrap()
            .unwrap();
        assert!(res.is_applied_mutation());

        // Disk mode LocalOne fast-view MUST serve GET without lease deadline checks.
        let handler = node.data_plane_handler();
        let mut buf = Vec::new();
        assert_eq!(
            handler.try_handle_v2_get_into_batched(sid, &key, &mut buf),
            Some(Ok(true))
        );
        assert_eq!(buf, b"wal-backed");
        handler.flush_fast_get_metrics(1);
        let m = node.metrics();
        assert!(m.wal_events_persisted_total >= 1);
        assert!(m.coordinated_reads_total >= 1);
        assert!(m.quorum_reads_completed >= 1);
        assert_eq!(m.local_lease_reads_total, 0);

        node.shutdown().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn spec_0023_passivation_disk_and_tls_guardrails_enforced() {
        use crate::cluster::actor::persistence::ActorWalConfig;

        // 1. P1-1: Passivation-enabled Memory node MUST disable DirectShardTable,
        // StrongMemoryShardTable, and StrongReplHub.
        let passivating = ActorClusterNode::start(ActorNodeConfig {
            node_id: 1,
            cluster_id: *b"homekv-p11guard1",
            data_endpoint: "127.0.0.1:21311".to_string(),
            location: TopologyLocation::new("us-east-1", "a"),
            replication: ReplicationConfig::linearizable(1, Duration::from_secs(2)),
            shard_idle_passivation: Some(Duration::from_secs(5)),
            ..ActorNodeConfig::default()
        })
        .await
        .unwrap();
        let mut rx_pass = passivating.directory_rx.clone();
        let dir_pass = rx_pass
            .wait_for(|d| d.is_some())
            .await
            .unwrap()
            .clone()
            .expect("dir");
        assert!(dir_pass.direct_shards.is_none());
        assert!(dir_pass.strong_memory_shards.is_none());
        assert!(passivating.strong_repl.is_none());
        passivating.shutdown().await.unwrap();

        // 2. Non-passivating Memory linearizable node enables StrongMemoryShardTable,
        // while remoting=None keeps StrongReplHub strictly None (REQ-SWP-005).
        let resident_mem = ActorClusterNode::start(ActorNodeConfig {
            node_id: 1,
            cluster_id: *b"homekv-memfast01",
            data_endpoint: "127.0.0.1:21312".to_string(),
            location: TopologyLocation::new("us-east-1", "a"),
            replication: ReplicationConfig::linearizable(1, Duration::from_secs(2)),
            ..ActorNodeConfig::default()
        })
        .await
        .unwrap();
        let mut rx_mem = resident_mem.directory_rx.clone();
        let dir_mem = rx_mem
            .wait_for(|d| d.is_some())
            .await
            .unwrap()
            .clone()
            .expect("dir");
        assert!(dir_mem.direct_shards.is_some());
        assert!(dir_mem.strong_memory_shards.is_some());
        assert!(resident_mem.strong_repl.is_none());
        resident_mem.shutdown().await.unwrap();

        // 3. Disk WAL linearizable node MUST keep strong_memory_shards strictly None.
        let dir = std::env::temp_dir().join(format!(
            "homekv-disk-guard-{}-{}",
            std::process::id(),
            Instant::now().elapsed().as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let disk_node = ActorClusterNode::start(ActorNodeConfig {
            node_id: 1,
            cluster_id: *b"homekv-diskgrd01",
            data_endpoint: "127.0.0.1:21313".to_string(),
            location: TopologyLocation::new("us-east-1", "a"),
            replication: ReplicationConfig::linearizable(1, Duration::from_secs(2)),
            persistence: ActorPersistenceConfig::Disk(
                ActorWalConfig::new(&dir).with_fsync(false),
            ),
            ..ActorNodeConfig::default()
        })
        .await
        .unwrap();
        let mut rx_disk = disk_node.directory_rx.clone();
        let dir_disk = rx_disk
            .wait_for(|d| d.is_some())
            .await
            .unwrap()
            .clone()
            .expect("dir");
        assert!(dir_disk.strong_memory_shards.is_none());
        disk_node.shutdown().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn spec_0023_n3_rf3_strong_memory_inline_set_coalescer_and_token_serialization() {
        let cluster_id = *b"homekv-swp23t001";
        let mut nodes = Vec::new();
        for (id, zone) in [(1u64, "a"), (2, "b"), (3, "c")] {
            let node = Arc::new(
                ActorClusterNode::start(ActorNodeConfig {
                    node_id: id,
                    cluster_id,
                    data_endpoint: format!("127.0.0.1:{}", 21320 + id),
                    location: TopologyLocation::new("us-east-1", zone),
                    replication: ReplicationConfig::linearizable(3, Duration::from_secs(2)),
                    routing_policy: ActorRoutingPolicy::TransparentForward { max_hops: 2 },
                    ..ActorNodeConfig::default()
                })
                .await
                .expect("start actor node"),
            );
            nodes.push(node);
        }
        ActorClusterMesh::form(&nodes, Duration::from_secs(5))
            .await
            .expect("form N=3 RF=3 mesh");

        let placement = nodes[0].placement();
        let (shard_id, warm_key) = find_key_for_primary(&placement, 1);

        // Warm fence for shard_id on primary node 1.
        let warm_res = nodes[0]
            .execute(
                None,
                DataCommand::Set {
                    key: warm_key.clone(),
                    value: b"warm".to_vec(),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                },
            )
            .await
            .unwrap()
            .unwrap();
        assert!(warm_res.is_applied_mutation());

        // Exercise try_submit_v2_set_async (hitting StrongMemoryShardCell::try_inline_primary_set
        // on distinct keys AND falling back to PrimaryWriteCoalescer on same-key contention).
        let handler = nodes[0].data_plane_handler();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let mut keys_for_shard = Vec::new();
        for i in 0..10_000u32 {
            let k = format!("swp-k-{i}").into_bytes();
            if shard_for_key(&k).as_u16() == shard_id {
                keys_for_shard.push(k);
                if keys_for_shard.len() == 8 {
                    break;
                }
            }
        }
        let mut submitted = 0usize;
        for (idx, k) in keys_for_shard.iter().enumerate() {
            assert!(handler.try_submit_v2_set_async(
                idx as u64 + 1,
                shard_id,
                k,
                format!("val-{idx}").as_bytes(),
                &tx
            ));
            submitted += 1;
        }
        // Fire 4 concurrent writes to the SAME key (must serialize via per_key_write_queue).
        let hot_key = keys_for_shard[0].clone();
        for j in 0..4u64 {
            assert!(handler.try_submit_v2_set_async(
                100 + j,
                shard_id,
                &hot_key,
                format!("hot-{j}").as_bytes(),
                &tx
            ));
            submitted += 1;
        }
        for _ in 0..submitted {
            let done = tokio::time::timeout(Duration::from_secs(3), rx.recv())
                .await
                .expect("fast set reply timeout")
                .expect("fast set channel open");
            assert!(matches!(
                done.outcome,
                crate::data_plane_runtime::FastSetOutcome::OkVersion(v) if v >= 1
            ));
        }

        // P1-3: Concurrent tokenized writes with the SAME client_id on different keys
        // must preserve exact idempotency dedup semantics.
        let tok1 = IdempotencyToken {
            client_id: 777,
            seq_no: 1,
        };
        let tok2 = IdempotencyToken {
            client_id: 777,
            seq_no: 2,
        };
        let (r1, r2) = tokio::join!(
            nodes[0].execute(
                Some(tok1),
                DataCommand::Incr {
                    key: keys_for_shard[1].clone()
                }
            ),
            nodes[0].execute(
                Some(tok2),
                DataCommand::Incr {
                    key: keys_for_shard[2].clone()
                }
            )
        );
        assert!(r1.is_ok() && r2.is_ok());

        // Verify linearizable read from a backup sees the committed value.
        let read_res = nodes[1]
            .execute(
                None,
                DataCommand::Get {
                    key: keys_for_shard[3].clone(),
                },
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(read_res, DataResponse::OptBytes(Some(b"val-3".to_vec())));

        for n in nodes {
            n.shutdown().await.unwrap();
        }
    }

    trait DataRespExt {
        fn is_applied_mutation(&self) -> bool;
    }

    impl DataRespExt for DataResponse {
        fn is_applied_mutation(&self) -> bool {
            matches!(self, DataResponse::Mutation(m) if m.applied)
        }
    }
}
