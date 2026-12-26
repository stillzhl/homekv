//! Root `tellus::Actor` for a peer node in a multi-AZ / multi-region Actor cluster.
//!
//! Responsibilities:
//! - Maintains active cluster membership and cloud `(cloud_region, availability_zone)`
//!   locations, guarded by `tellus` ordered Death Watch (`context.watch`).
//! - Computes [`ShardPlacementTable`] deterministically across all 1,024 logical
//!   shards and propagates monotonic `observed_epoch` updates across peers.
//! - Supervises a `tellus::Host<u16, ShardReplicaCommand, _>` spawning
//!   [`ShardReplicaActor`] entities lazily on demand.
//! - In `WriteConsistency::Linearizable` mode, routes writes to each shard's
//!   deterministic epoch-fenced primary owner (`primary_replica_for`); in
//!   `ReadConsistency::Linearizable` mode, dispatches reads locally to any
//!   replica (enabling **0-RTT** Bodega Roster Lease local reads!). In LWW
//!   modes, any replica coordinates locally. Non-replica gateways forward via
//!   end-to-end `ReplyTo` (or emit `RouteRedirect`).

use std::collections::{BTreeMap, BTreeSet};
use std::convert::Infallible;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tellus::{
    Actor, ActorContext, ActorId, ActorRef, Control, HostConfig, HostEnvelope, Incoming, Unstashed,
    Untimed,
};
use tokio::sync::watch;

use crate::cluster::actor::consensus::{Ballot, CommittedKeyState};
use crate::cluster::actor::messages::{
    ActorClusterMetrics, ActorRoutingPolicy, BatchLeaseRenewReplyWire, ClusterWireMessage,
    ClusterWireReply, LeaseRenewReplyWire, PrimaryReadLeaseReplyWire, ReplicaAckWire,
    ShardFenceReplyWire, SlotAcceptReplyWire,
};
use crate::cluster::actor::replication::{
    ReplicationConfig, ShardReplicaSnapshot, WriteConsistency,
};
use crate::cluster::actor::shard_actor::{ShardReadFastView, ShardReplicaCommand, SiblingReplica};
use crate::cluster::actor::sharding::{ActorMemberInfo, ShardPlacementTable, TopologyLocation};
use crate::cluster::types::{ClusterNodeId, RouteRedirect, ROUTE_REDIRECT_FORMAT_VERSION};
use crate::data_model::{Clock, DataCommand, DataResponse, EntryRecord, IdempotencyToken};
use crate::storage::{shard_for_key, LOGICAL_SHARD_COUNT};

/// Factory spawning the `tellus::Host` supervising `EventSourced` shard actors.
pub type ShardHostSpawner = Arc<
    dyn Fn(
            &ActorContext<ClusterWireMessage, Untimed, Unstashed>,
            HostConfig,
        ) -> ActorRef<HostEnvelope<u16, ShardReplicaCommand>>
        + Send
        + Sync,
>;

const TOUCHED_BITMAP_WORDS: usize = (LOGICAL_SHARD_COUNT as usize).div_ceil(64);

/// Lock-free 1,024-bit touched-shard set shared between `ActorDataPlaneHandler`
/// (fast-path bypass) and `ClusterNodeActor` (snapshot push & graceful drain).
#[derive(Debug)]
pub struct TouchedShardBitmap {
    words: [AtomicU64; TOUCHED_BITMAP_WORDS],
}

impl Default for TouchedShardBitmap {
    fn default() -> Self {
        Self::new()
    }
}

impl TouchedShardBitmap {
    pub fn new() -> Self {
        Self {
            words: std::array::from_fn(|_| AtomicU64::new(0)),
        }
    }

    #[inline]
    pub fn mark(&self, shard_id: u16) {
        if shard_id < LOGICAL_SHARD_COUNT {
            let word = (shard_id / 64) as usize;
            let bit = 1u64 << (shard_id % 64);
            if self.words[word].load(Ordering::Relaxed) & bit == 0 {
                self.words[word].fetch_or(bit, Ordering::Release);
            }
        }
    }

    pub fn merge_into(&self, out: &mut BTreeSet<u16>) {
        for (word_idx, word) in self.words.iter().enumerate() {
            let mut bits = word.load(Ordering::Acquire);
            while bits != 0 {
                let tz = bits.trailing_zeros() as usize;
                let shard_id = word_idx * 64 + tz;
                if shard_id < LOGICAL_SHARD_COUNT as usize {
                    out.insert(shard_id as u16);
                }
                bits &= bits - 1;
            }
        }
    }
}

/// Immutable peer descriptor stored inside [`NodeShardDirectory`].
#[derive(Clone)]
pub struct DirectoryPeer {
    pub info: ActorMemberInfo,
    pub node_ref: ActorRef<ClusterWireMessage>,
}

/// Lock-free routing and fast-read snapshot published by [`ClusterNodeActor`]
/// via `tokio::sync::watch` whenever placement, overrides, or peers change.
///
/// Lets `ActorDataPlaneHandler` bypass `ClusterNodeActor`'s single mailbox,
/// eliminate double-`bincode` serialization for local shard dispatch, and run
/// atomic-fenced 0-RTT Bodega reads directly against [`ShardReadFastView`].
#[derive(Clone)]
pub struct NodeShardDirectory {
    pub placement: Arc<ShardPlacementTable>,
    pub host: ActorRef<HostEnvelope<u16, ShardReplicaCommand>>,
    pub peers: Arc<BTreeMap<ClusterNodeId, DirectoryPeer>>,
    pub replication: ReplicationConfig,
    pub routing_policy: ActorRoutingPolicy,
    pub clock: Arc<dyn Clock>,
    pub metrics: Arc<ActorClusterMetrics>,
    pub touched_bitmap: Arc<TouchedShardBitmap>,
    pub read_views: Arc<[Arc<ShardReadFastView>]>,
}

struct PeerEntry {
    info: ActorMemberInfo,
    node_ref: ActorRef<ClusterWireMessage>,
}

/// Mutable state owned exclusively by [`ClusterNodeActor`].
pub struct ClusterNodeState {
    host: ActorRef<HostEnvelope<u16, ShardReplicaCommand>>,
    peers: BTreeMap<ClusterNodeId, PeerEntry>,
    actor_id_to_node: BTreeMap<ActorId, ClusterNodeId>,
    placement: Arc<ShardPlacementTable>,
    /// Shards known to hold local state (writes, replica syncs, snapshots, or
    /// recovered disk streams) so they are pushed during membership expansions
    /// or AZ/node failures.
    touched_shards: BTreeSet<u16>,
    /// Explicit primary transfer overrides honored by `ShardPlacementTable`
    /// until the target leaves or a subsequent transfer supersedes it.
    primary_overrides: BTreeMap<u16, ClusterNodeId>,
}

/// Configuration passed into [`ClusterNodeActor`].
pub struct ClusterNodeActorConfig {
    pub self_info: ActorMemberInfo,
    pub cluster_id: [u8; 16],
    pub replication: ReplicationConfig,
    pub routing_policy: ActorRoutingPolicy,
    pub shard_mailbox_capacity: Option<NonZeroUsize>,
    pub shard_idle_passivation: Option<Duration>,
    pub clock: Arc<dyn Clock>,
    pub placement_tx: watch::Sender<Arc<ShardPlacementTable>>,
    pub peers_tx: watch::Sender<BTreeMap<ClusterNodeId, ActorRef<ClusterWireMessage>>>,
    pub directory_tx: watch::Sender<Option<Arc<NodeShardDirectory>>>,
    pub touched_bitmap: Arc<TouchedShardBitmap>,
    pub read_views: Arc<[Arc<ShardReadFastView>]>,
    pub metrics: Arc<ActorClusterMetrics>,
    pub initial_touched_shards: BTreeSet<u16>,
    pub spawn_shard_host: ShardHostSpawner,
}

/// Root actor of an [`ActorClusterNode`](super::node::ActorClusterNode)'s `ActorSystem`.
pub struct ClusterNodeActor {
    cfg: ClusterNodeActorConfig,
}

impl ClusterNodeActor {
    pub fn new(cfg: ClusterNodeActorConfig) -> Self {
        Self { cfg }
    }

    fn build_directory(
        &self,
        state: &ClusterNodeState,
        placement: Arc<ShardPlacementTable>,
    ) -> Arc<NodeShardDirectory> {
        let mut peers = BTreeMap::new();
        for (&id, entry) in &state.peers {
            peers.insert(
                id,
                DirectoryPeer {
                    info: entry.info.clone(),
                    node_ref: entry.node_ref.clone(),
                },
            );
        }
        Arc::new(NodeShardDirectory {
            placement,
            host: state.host.clone(),
            peers: Arc::new(peers),
            replication: self.cfg.replication,
            routing_policy: self.cfg.routing_policy,
            clock: self.cfg.clock.clone(),
            metrics: self.cfg.metrics.clone(),
            touched_bitmap: self.cfg.touched_bitmap.clone(),
            read_views: self.cfg.read_views.clone(),
        })
    }

    fn all_touched_shards(&self, state: &mut ClusterNodeState) -> BTreeSet<u16> {
        self.cfg.touched_bitmap.merge_into(&mut state.touched_shards);
        state.touched_shards.clone()
    }

    fn publish_placement(
        &self,
        state: &mut ClusterNodeState,
        min_next_epoch: u64,
    ) -> Arc<ShardPlacementTable> {
        let mut members = BTreeMap::new();
        members.insert(self.cfg.self_info.node_id, self.cfg.self_info.clone());
        let mut peer_refs = BTreeMap::new();
        for (id, entry) in &state.peers {
            members.insert(*id, entry.info.clone());
            peer_refs.insert(*id, entry.node_ref.clone());
        }
        let _ = self.cfg.peers_tx.send(peer_refs);
        state
            .primary_overrides
            .retain(|_, target_id| members.contains_key(target_id));
        let next_epoch = min_next_epoch.max(state.placement.epoch());
        let next = Arc::new(ShardPlacementTable::compute_with_overrides(
            self.cfg.cluster_id,
            next_epoch,
            self.cfg.replication.replication_factor,
            self.cfg.replication.spread_policy,
            members,
            state.primary_overrides.clone(),
        ));
        state.placement = next.clone();
        let dir = self.build_directory(state, next.clone());
        let _ = self.cfg.directory_tx.send(Some(dir));
        let _ = self.cfg.placement_tx.send(next.clone());
        next
    }

    fn sibling_replicas(&self, state: &ClusterNodeState, shard_id: u16) -> Vec<SiblingReplica> {
        let self_id = self.cfg.self_info.node_id;
        let self_region = &self.cfg.self_info.location.cloud_region;
        state
            .placement
            .replicas_ordered_by_locality(shard_id, self_id, &self.cfg.self_info.location)
            .into_iter()
            .filter(|&id| id != self_id)
            .filter_map(|node_id| {
                state.peers.get(&node_id).map(|peer| SiblingReplica {
                    node_id,
                    same_region: peer.info.location.cloud_region == *self_region,
                    node_ref: peer.node_ref.clone(),
                })
            })
            .collect()
    }

    fn primary_peer(
        &self,
        state: &ClusterNodeState,
        primary_id: Option<ClusterNodeId>,
    ) -> Option<SiblingReplica> {
        let self_id = self.cfg.self_info.node_id;
        let self_region = &self.cfg.self_info.location.cloud_region;
        primary_id.filter(|&pid| pid != self_id).and_then(|pid| {
            state.peers.get(&pid).map(|peer| SiblingReplica {
                node_id: pid,
                same_region: peer.info.location.cloud_region == *self_region,
                node_ref: peer.node_ref.clone(),
            })
        })
    }

    fn redirect_for(&self, placement: &ShardPlacementTable, shard_id: u16) -> RouteRedirect {
        let nearest = placement.nearest_replica_for(
            shard_id,
            self.cfg.self_info.node_id,
            &self.cfg.self_info.location,
        );
        let endpoint_hint = nearest
            .and_then(|id| placement.replica_endpoint(id))
            .map(ToOwned::to_owned);
        RouteRedirect {
            format_version: ROUTE_REDIRECT_FORMAT_VERSION,
            route_epoch: placement.epoch(),
            leader_hint: nearest,
            endpoint_hint,
        }
    }

    fn primary_redirect_for(
        &self,
        placement: &ShardPlacementTable,
        shard_id: u16,
    ) -> RouteRedirect {
        let primary = placement.primary_replica_for(shard_id);
        let endpoint_hint = primary
            .and_then(|id| placement.replica_endpoint(id))
            .map(ToOwned::to_owned);
        RouteRedirect {
            format_version: ROUTE_REDIRECT_FORMAT_VERSION,
            route_epoch: placement.epoch(),
            leader_hint: primary,
            endpoint_hint,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn forward_or_redirect(
        &self,
        state: &ClusterNodeState,
        target_id: Option<ClusterNodeId>,
        redirect: RouteRedirect,
        shard_id: u16,
        hops: u8,
        has_token: bool,
        token_client_id: u64,
        token_seq_no: u64,
        command_bincode: Vec<u8>,
        reply_to: tellus::ReplyTo<ClusterWireReply>,
    ) {
        if let ActorRoutingPolicy::TransparentForward { max_hops } = self.cfg.routing_policy {
            if hops < max_hops {
                if let Some(tid) = target_id {
                    if let Some(peer) = state.peers.get(&tid) {
                        self.cfg
                            .metrics
                            .locality_forwards_total
                            .fetch_add(1, Ordering::Relaxed);
                        peer.node_ref.tell(ClusterWireMessage::CoordinateCommand {
                            shard_id,
                            hops: hops.saturating_add(1),
                            has_token,
                            token_client_id,
                            token_seq_no,
                            command_bincode,
                            reply_to,
                        });
                        return;
                    }
                }
            }
        }
        self.cfg
            .metrics
            .redirects_total
            .fetch_add(1, Ordering::Relaxed);
        reply_to.reply(ClusterWireReply::redirect(&redirect));
    }

    fn propagate_epoch(
        &self,
        context: &ActorContext<ClusterWireMessage, Untimed, Unstashed>,
        state: &ClusterNodeState,
        epoch: u64,
    ) {
        for peer in state.peers.values() {
            peer.node_ref.tell(ClusterWireMessage::AnnouncePeer {
                node_id: self.cfg.self_info.node_id,
                observed_epoch: epoch,
                data_endpoint: self.cfg.self_info.data_endpoint.clone(),
                cloud_region: self.cfg.self_info.location.cloud_region.clone(),
                availability_zone: self.cfg.self_info.location.availability_zone.clone(),
                node_ref: context.self_ref().clone(),
                reply_to: None,
            });
        }
    }
}

impl Actor for ClusterNodeActor {
    type Message = ClusterWireMessage;
    type State = ClusterNodeState;
    type Error = Infallible;
    type Timers = Untimed;
    type Stash = Unstashed;

    fn init(
        &self,
        context: &ActorContext<Self::Message, Self::Timers, Self::Stash>,
    ) -> Result<Self::State, Self::Error> {
        let mut host_config = HostConfig::default();
        if let Some(idle_timeout) = self.cfg.shard_idle_passivation {
            if let Ok(cfg) = host_config.with_idle_timeout(idle_timeout) {
                host_config = cfg;
            }
        }
        let host = (self.cfg.spawn_shard_host)(context, host_config);
        let initial_placement = self.cfg.placement_tx.borrow().clone();
        for &shard_id in &self.cfg.initial_touched_shards {
            self.cfg.touched_bitmap.mark(shard_id);
        }

        let state = ClusterNodeState {
            host,
            peers: BTreeMap::new(),
            actor_id_to_node: BTreeMap::new(),
            placement: initial_placement.clone(),
            touched_shards: self.cfg.initial_touched_shards.clone(),
            primary_overrides: BTreeMap::new(),
        };
        let initial_dir = self.build_directory(&state, initial_placement);
        let _ = self.cfg.directory_tx.send(Some(initial_dir));

        Ok(state)
    }

    fn receive(
        &self,
        context: &ActorContext<Self::Message, Self::Timers, Self::Stash>,
        incoming: Incoming<Self::Message>,
        mut state: Self::State,
    ) -> Result<Control<Self::State>, Self::Error> {
        match incoming {
            Incoming::Terminated(dead_actor_id) => {
                if let Some(dead_node_id) = state.actor_id_to_node.remove(&dead_actor_id) {
                    let matches_current = state
                        .peers
                        .get(&dead_node_id)
                        .is_some_and(|entry| entry.node_ref.actor_id() == dead_actor_id);
                    if matches_current {
                        state.peers.remove(&dead_node_id);
                        self.cfg
                            .metrics
                            .peer_terminations_observed
                            .fetch_add(1, Ordering::Relaxed);
                        let next_epoch = state.placement.epoch().saturating_add(1);
                        let new_placement = self.publish_placement(&mut state, next_epoch);

                        let self_id = self.cfg.self_info.node_id;
                        let touched = self.all_touched_shards(&mut state);
                        for shard_id in touched {
                            if new_placement.is_replica(shard_id, self_id) {
                                for &replica_id in new_placement.replicas_for(shard_id) {
                                    if replica_id != self_id {
                                        if let Some(peer) = state.peers.get(&replica_id) {
                                            state.host.tell(HostEnvelope {
                                                key: shard_id,
                                                message:
                                                    ShardReplicaCommand::ExportAndPushSnapshot {
                                                        epoch: new_placement.epoch(),
                                                        target_ref: peer.node_ref.clone(),
                                                    },
                                            });
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }

            Incoming::Message(ClusterWireMessage::AnnouncePeer {
                node_id,
                observed_epoch,
                data_endpoint,
                cloud_region,
                availability_zone,
                node_ref,
                reply_to,
            }) => {
                if node_id == self.cfg.self_info.node_id {
                    if let Some(rt) = reply_to {
                        rt.reply(ClusterWireReply::peer_ack(
                            self.cfg.self_info.node_id,
                            self.cfg.self_info.data_endpoint.clone(),
                            self.cfg.self_info.location.cloud_region.clone(),
                            self.cfg.self_info.location.availability_zone.clone(),
                        ));
                    }
                    return Ok(Control::Continue(state));
                }

                let incoming_actor_id = node_ref.actor_id();
                let already_known = state
                    .peers
                    .get(&node_id)
                    .is_some_and(|p| p.node_ref.actor_id() == incoming_actor_id);

                if !already_known {
                    self.cfg
                        .metrics
                        .peer_announcements_total
                        .fetch_add(1, Ordering::Relaxed);

                    if let Some(prev) = state.peers.remove(&node_id) {
                        let prev_id = prev.node_ref.actor_id();
                        state.actor_id_to_node.remove(&prev_id);
                        context.unwatch(&prev.node_ref);
                    }

                    context.watch(&node_ref);
                    state.actor_id_to_node.insert(incoming_actor_id, node_id);
                    let target_ref = node_ref.clone();
                    state.peers.insert(
                        node_id,
                        PeerEntry {
                            info: ActorMemberInfo {
                                node_id,
                                data_endpoint,
                                actor_endpoint: None,
                                location: TopologyLocation::new(cloud_region, availability_zone),
                            },
                            node_ref,
                        },
                    );

                    let old_placement = state.placement.clone();
                    let target_epoch = state
                        .placement
                        .epoch()
                        .max(observed_epoch)
                        .saturating_add(1);
                    let new_placement = self.publish_placement(&mut state, target_epoch);

                    let self_id = self.cfg.self_info.node_id;
                    let touched = self.all_touched_shards(&mut state);
                    for shard_id in touched {
                        if old_placement.is_replica(shard_id, self_id)
                            && new_placement.is_replica(shard_id, node_id)
                        {
                            state.host.tell(HostEnvelope {
                                key: shard_id,
                                message: ShardReplicaCommand::ExportAndPushSnapshot {
                                    epoch: new_placement.epoch(),
                                    target_ref: target_ref.clone(),
                                },
                            });
                        }
                    }

                    self.propagate_epoch(context, &state, new_placement.epoch());
                } else if observed_epoch > state.placement.epoch() {
                    let new_placement = self.publish_placement(&mut state, observed_epoch);
                    self.propagate_epoch(context, &state, new_placement.epoch());
                }

                if let Some(rt) = reply_to {
                    rt.reply(ClusterWireReply::peer_ack(
                        self.cfg.self_info.node_id,
                        self.cfg.self_info.data_endpoint.clone(),
                        self.cfg.self_info.location.cloud_region.clone(),
                        self.cfg.self_info.location.availability_zone.clone(),
                    ));
                }
            }

            Incoming::Message(ClusterWireMessage::LeaveNotice { node_id }) => {
                if let Some(entry) = state.peers.remove(&node_id) {
                    let aid = entry.node_ref.actor_id();
                    state.actor_id_to_node.remove(&aid);
                    context.unwatch(&entry.node_ref);
                    self.cfg
                        .metrics
                        .peer_terminations_observed
                        .fetch_add(1, Ordering::Relaxed);
                    let next_epoch = state.placement.epoch().saturating_add(1);
                    self.publish_placement(&mut state, next_epoch);
                }
            }

            Incoming::Message(ClusterWireMessage::CoordinateCommand {
                shard_id,
                hops,
                has_token,
                token_client_id,
                token_seq_no,
                command_bincode,
                reply_to,
            }) => {
                if shard_id >= LOGICAL_SHARD_COUNT {
                    reply_to.reply(ClusterWireReply::wrong_shard());
                    return Ok(Control::Continue(state));
                }

                let op: DataCommand = match bincode::deserialize(&command_bincode) {
                    Ok(op) => op,
                    Err(e) => {
                        reply_to.reply(ClusterWireReply::bad_payload(&e.to_string()));
                        return Ok(Control::Continue(state));
                    }
                };
                if shard_for_key(op.key()).as_u16() != shard_id {
                    reply_to.reply(ClusterWireReply::wrong_shard());
                    return Ok(Control::Continue(state));
                }

                let self_id = self.cfg.self_info.node_id;
                let primary_id = state.placement.primary_replica_for(shard_id);
                let is_lin_write = !op.is_read_only()
                    && matches!(
                        self.cfg.replication.write_consistency,
                        WriteConsistency::Linearizable { .. }
                    );

                if is_lin_write {
                    if primary_id == Some(self_id) {
                        state.touched_shards.insert(shard_id);
                        let token = has_token.then_some(IdempotencyToken {
                            client_id: token_client_id,
                            seq_no: token_seq_no,
                        });
                        let siblings = self.sibling_replicas(&state, shard_id);
                        let local_region_replicas = state.placement.replicas_in_region(
                            shard_id,
                            &self.cfg.self_info.location.cloud_region,
                        );
                        state.host.tell(HostEnvelope {
                            key: shard_id,
                            message: ShardReplicaCommand::Coordinate {
                                epoch: state.placement.epoch(),
                                token,
                                op,
                                is_primary: true,
                                primary_peer: None,
                                siblings,
                                local_region_replicas,
                                replication: self.cfg.replication,
                                reply_to,
                            },
                        });
                    } else {
                        let redirect = self.primary_redirect_for(&state.placement, shard_id);
                        self.forward_or_redirect(
                            &state,
                            primary_id,
                            redirect,
                            shard_id,
                            hops,
                            has_token,
                            token_client_id,
                            token_seq_no,
                            command_bincode,
                            reply_to,
                        );
                    }
                } else if primary_id == Some(self_id)
                    || state.placement.is_replica(shard_id, self_id)
                {
                    state.touched_shards.insert(shard_id);
                    let token = has_token.then_some(IdempotencyToken {
                        client_id: token_client_id,
                        seq_no: token_seq_no,
                    });
                    let siblings = self.sibling_replicas(&state, shard_id);
                    let primary_peer = self.primary_peer(&state, primary_id);
                    let local_region_replicas = state
                        .placement
                        .replicas_in_region(shard_id, &self.cfg.self_info.location.cloud_region);
                    state.host.tell(HostEnvelope {
                        key: shard_id,
                        message: ShardReplicaCommand::Coordinate {
                            epoch: state.placement.epoch(),
                            token,
                            op,
                            is_primary: primary_id == Some(self_id),
                            primary_peer,
                            siblings,
                            local_region_replicas,
                            replication: self.cfg.replication,
                            reply_to,
                        },
                    });
                } else {
                    let nearest = state.placement.nearest_replica_for(
                        shard_id,
                        self_id,
                        &self.cfg.self_info.location,
                    );
                    let redirect = self.redirect_for(&state.placement, shard_id);
                    self.forward_or_redirect(
                        &state,
                        nearest,
                        redirect,
                        shard_id,
                        hops,
                        has_token,
                        token_client_id,
                        token_seq_no,
                        command_bincode,
                        reply_to,
                    );
                }
            }

            Incoming::Message(ClusterWireMessage::ReplicateEntry {
                shard_id,
                epoch,
                stamp,
                key,
                record_bincode,
                ack_to,
            }) => {
                let record: Option<EntryRecord> = match bincode::deserialize(&record_bincode) {
                    Ok(rec) => rec,
                    Err(_) => {
                        if let Some(ack) = ack_to {
                            ack.reply(ReplicaAckWire {
                                shard_id,
                                epoch,
                                from_node_id: self.cfg.self_info.node_id,
                                ok: false,
                            });
                        }
                        return Ok(Control::Continue(state));
                    }
                };
                state.touched_shards.insert(shard_id);
                state.host.tell(HostEnvelope {
                    key: shard_id,
                    message: ShardReplicaCommand::ApplyReplicaSync {
                        epoch,
                        stamp,
                        key,
                        record,
                        ack_to,
                    },
                });
            }

            Incoming::Message(ClusterWireMessage::ReadReplicaEntry {
                shard_id,
                key,
                as_of_ts_ms,
                reply_to,
            }) => {
                if shard_id < LOGICAL_SHARD_COUNT {
                    state.host.tell(HostEnvelope {
                        key: shard_id,
                        message: ShardReplicaCommand::ReadEntry {
                            key,
                            as_of_ts_ms,
                            reply_to,
                        },
                    });
                }
            }

            Incoming::Message(ClusterWireMessage::ShardFenceReq {
                shard_id,
                epoch,
                fence,
                as_of_ts_ms,
                reply_to,
            }) => {
                if shard_id >= LOGICAL_SHARD_COUNT {
                    reply_to.reply(ShardFenceReplyWire {
                        shard_id,
                        from_node_id: self.cfg.self_info.node_id,
                        ok: false,
                        promised_fence: Ballot::ZERO,
                        guard_wait_ms: 0,
                        logical_clock_ms: 0,
                        snapshot_bincode: Vec::new(),
                    });
                    return Ok(Control::Continue(state));
                }
                state.touched_shards.insert(shard_id);
                state.host.tell(HostEnvelope {
                    key: shard_id,
                    message: ShardReplicaCommand::HandleShardFenceReq {
                        epoch,
                        fence,
                        as_of_ts_ms,
                        reply_to,
                    },
                });
            }

            Incoming::Message(ClusterWireMessage::PrimaryLeaseRenew {
                shard_id,
                epoch,
                fence,
                as_of_ts_ms,
                reply_to,
            }) => {
                if shard_id >= LOGICAL_SHARD_COUNT {
                    reply_to.reply(LeaseRenewReplyWire {
                        shard_id,
                        from_node_id: self.cfg.self_info.node_id,
                        ok: false,
                        promised_fence: Ballot::ZERO,
                        logical_clock_ms: 0,
                    });
                    return Ok(Control::Continue(state));
                }
                state.touched_shards.insert(shard_id);
                state.host.tell(HostEnvelope {
                    key: shard_id,
                    message: ShardReplicaCommand::HandlePrimaryLeaseRenew {
                        epoch,
                        fence,
                        as_of_ts_ms,
                        reply_to,
                    },
                });
            }

            Incoming::Message(ClusterWireMessage::BatchLeaseRenew { entries, reply_to }) => {
                let self_id = self.cfg.self_info.node_id;
                let mut fast_replies = Vec::with_capacity(entries.len());
                let mut slow_entries = Vec::new();
                for entry in entries {
                    if entry.shard_id >= LOGICAL_SHARD_COUNT {
                        fast_replies.push(LeaseRenewReplyWire {
                            shard_id: entry.shard_id,
                            from_node_id: self_id,
                            ok: false,
                            promised_fence: Ballot::ZERO,
                            logical_clock_ms: 0,
                        });
                    } else if let Some(rep) = self.cfg.read_views[entry.shard_id as usize]
                        .try_grant_same_fence_lease(
                            entry.shard_id,
                            self_id,
                            entry.epoch,
                            entry.fence,
                            entry.as_of_ts_ms,
                        )
                    {
                        fast_replies.push(rep);
                    } else {
                        state.touched_shards.insert(entry.shard_id);
                        slow_entries.push(entry);
                    }
                }
                if slow_entries.is_empty() {
                    reply_to.reply(BatchLeaseRenewReplyWire {
                        from_node_id: self_id,
                        replies: fast_replies,
                    });
                    return Ok(Control::Continue(state));
                }
                let host = state.host.clone();
                tokio::spawn(async move {
                    use std::future::Future;
                    let ask_timeout = Duration::from_millis(80);
                    let mut pending: Vec<_> = slow_entries
                        .into_iter()
                        .map(|entry| {
                            let host = host.clone();
                            Box::pin(async move {
                                match host
                                    .ask(ask_timeout, |r| HostEnvelope {
                                        key: entry.shard_id,
                                        message: ShardReplicaCommand::HandlePrimaryLeaseRenew {
                                            epoch: entry.epoch,
                                            fence: entry.fence,
                                            as_of_ts_ms: entry.as_of_ts_ms,
                                            reply_to: r,
                                        },
                                    })
                                    .await
                                {
                                    Ok(rep) => rep,
                                    Err(_) => LeaseRenewReplyWire {
                                        shard_id: entry.shard_id,
                                        from_node_id: self_id,
                                        ok: false,
                                        promised_fence: Ballot::ZERO,
                                        logical_clock_ms: 0,
                                    },
                                }
                            })
                        })
                        .collect();
                    let mut replies = fast_replies;
                    replies.reserve(pending.len());
                    while !pending.is_empty() {
                        let done = std::future::poll_fn(|cx| {
                            let mut idx = 0;
                            let mut progressed = false;
                            while idx < pending.len() {
                                match pending[idx].as_mut().poll(cx) {
                                    std::task::Poll::Ready(rep) => {
                                        replies.push(rep);
                                        let _ = pending.swap_remove(idx);
                                        progressed = true;
                                    }
                                    std::task::Poll::Pending => {
                                        idx += 1;
                                    }
                                }
                            }
                            if progressed || pending.is_empty() {
                                std::task::Poll::Ready(())
                            } else {
                                std::task::Poll::Pending
                            }
                        })
                        .await;
                        let _ = done;
                    }
                    reply_to.reply(BatchLeaseRenewReplyWire {
                        from_node_id: self_id,
                        replies,
                    });
                });
            }

            Incoming::Message(ClusterWireMessage::LinearizableSlotAccept {
                shard_id,
                epoch,
                fence,
                seq,
                key,
                as_of_ts_ms,
                state_bincode,
                reply_to,
            }) => {
                if shard_id >= LOGICAL_SHARD_COUNT {
                    reply_to.reply(SlotAcceptReplyWire {
                        shard_id,
                        from_node_id: self.cfg.self_info.node_id,
                        ok: false,
                        promised_fence: Ballot::ZERO,
                        fence,
                        seq,
                        logical_clock_ms: 0,
                        want_roster_lease: false,
                    });
                    return Ok(Control::Continue(state));
                }
                let state_value = match CommittedKeyState::decode_bincode(&state_bincode) {
                    Ok(v) => v,
                    Err(_) => {
                        reply_to.reply(SlotAcceptReplyWire {
                            shard_id,
                            from_node_id: self.cfg.self_info.node_id,
                            ok: false,
                            promised_fence: Ballot::ZERO,
                            fence,
                            seq,
                            logical_clock_ms: 0,
                            want_roster_lease: false,
                        });
                        return Ok(Control::Continue(state));
                    }
                };
                state.touched_shards.insert(shard_id);
                state.host.tell(HostEnvelope {
                    key: shard_id,
                    message: ShardReplicaCommand::HandleLinearizableSlotAccept {
                        epoch,
                        fence,
                        seq,
                        key,
                        as_of_ts_ms,
                        state_value,
                        reply_to,
                    },
                });
            }

            Incoming::Message(ClusterWireMessage::LinearizableSlotCommit {
                shard_id,
                epoch,
                fence,
                seq,
                key,
                state_bincode,
                granted_lease_ms,
            }) => {
                if shard_id < LOGICAL_SHARD_COUNT {
                    if let Ok(state_value) = CommittedKeyState::decode_bincode(&state_bincode) {
                        state.touched_shards.insert(shard_id);
                        state.host.tell(HostEnvelope {
                            key: shard_id,
                            message: ShardReplicaCommand::HandleLinearizableSlotCommit {
                                epoch,
                                fence,
                                seq,
                                key,
                                state_value,
                                granted_lease_ms,
                            },
                        });
                    }
                }
            }

            Incoming::Message(ClusterWireMessage::PrimaryReadAndLease {
                shard_id,
                epoch,
                from_node_id,
                want_roster_lease,
                key,
                as_of_ts_ms,
                command_bincode,
                reply_to,
            }) => {
                if shard_id >= LOGICAL_SHARD_COUNT {
                    reply_to.reply(PrimaryReadLeaseReplyWire {
                        shard_id,
                        ok: false,
                        promised_fence: Ballot::ZERO,
                        active_fence: Ballot::ZERO,
                        committed_seq: 0,
                        granted_lease_ms: 0,
                        logical_clock_ms: 0,
                        reply: ClusterWireReply::wrong_shard(),
                        sync_snapshot_bincode: Vec::new(),
                    });
                    return Ok(Control::Continue(state));
                }
                let op: DataCommand = match bincode::deserialize(&command_bincode) {
                    Ok(op) => op,
                    Err(e) => {
                        reply_to.reply(PrimaryReadLeaseReplyWire {
                            shard_id,
                            ok: false,
                            promised_fence: Ballot::ZERO,
                            active_fence: Ballot::ZERO,
                            committed_seq: 0,
                            granted_lease_ms: 0,
                            logical_clock_ms: 0,
                            reply: ClusterWireReply::bad_payload(&e.to_string()),
                            sync_snapshot_bincode: Vec::new(),
                        });
                        return Ok(Control::Continue(state));
                    }
                };
                let siblings = self.sibling_replicas(&state, shard_id);
                state.host.tell(HostEnvelope {
                    key: shard_id,
                    message: ShardReplicaCommand::HandlePrimaryReadAndLease {
                        epoch,
                        from_node_id,
                        want_roster_lease,
                        key,
                        as_of_ts_ms,
                        op,
                        siblings,
                        replication: self.cfg.replication,
                        reply_to,
                    },
                });
            }

            Incoming::Message(ClusterWireMessage::InstallShardSnapshot {
                shard_id,
                epoch,
                snapshot_bincode,
                ack_to,
            }) => {
                let snapshot: ShardReplicaSnapshot = match bincode::deserialize(&snapshot_bincode) {
                    Ok(s) => s,
                    Err(_) => {
                        if let Some(ack) = ack_to {
                            ack.reply(ReplicaAckWire {
                                shard_id,
                                epoch,
                                from_node_id: self.cfg.self_info.node_id,
                                ok: false,
                            });
                        }
                        return Ok(Control::Continue(state));
                    }
                };
                state.touched_shards.insert(shard_id);
                state.host.tell(HostEnvelope {
                    key: shard_id,
                    message: ShardReplicaCommand::InstallSnapshot {
                        epoch,
                        snapshot,
                        ack_to,
                    },
                });
            }

            Incoming::Message(ClusterWireMessage::FetchShardSnapshot { shard_id, reply_to }) => {
                if shard_id >= LOGICAL_SHARD_COUNT {
                    reply_to.reply(ClusterWireReply::wrong_shard());
                } else {
                    state.host.tell(HostEnvelope {
                        key: shard_id,
                        message: ShardReplicaCommand::ExportSnapshot { reply_to },
                    });
                }
            }

            Incoming::Message(ClusterWireMessage::BeginShardReconfig {
                shard_id,
                config_epoch,
                old_voters,
                new_voters,
                reply_to,
            }) => {
                if shard_id >= LOGICAL_SHARD_COUNT {
                    if let Some(rt) = reply_to {
                        rt.reply(ReplicaAckWire {
                            shard_id,
                            epoch: config_epoch,
                            from_node_id: self.cfg.self_info.node_id,
                            ok: false,
                        });
                    }
                    return Ok(Control::Continue(state));
                }
                let old_set: BTreeSet<ClusterNodeId> = old_voters.into_iter().collect();
                let new_set: BTreeSet<ClusterNodeId> = new_voters.into_iter().collect();
                let learner_refs: Vec<(ClusterNodeId, ActorRef<ClusterWireMessage>)> = new_set
                    .difference(&old_set)
                    .filter_map(|id| state.peers.get(id).map(|p| (*id, p.node_ref.clone())))
                    .collect();
                state.touched_shards.insert(shard_id);
                state.host.tell(HostEnvelope {
                    key: shard_id,
                    message: ShardReplicaCommand::BeginReconfig {
                        config_epoch,
                        old_voters: old_set,
                        new_voters: new_set,
                        learner_refs,
                        reply_to,
                    },
                });
            }

            Incoming::Message(ClusterWireMessage::FinalizeShardReconfig {
                shard_id,
                config_epoch,
                reply_to,
            }) => {
                if shard_id >= LOGICAL_SHARD_COUNT {
                    if let Some(rt) = reply_to {
                        rt.reply(ReplicaAckWire {
                            shard_id,
                            epoch: config_epoch,
                            from_node_id: self.cfg.self_info.node_id,
                            ok: false,
                        });
                    }
                    return Ok(Control::Continue(state));
                }
                state.host.tell(HostEnvelope {
                    key: shard_id,
                    message: ShardReplicaCommand::FinalizeReconfig {
                        config_epoch,
                        reply_to,
                    },
                });
            }

            Incoming::Message(ClusterWireMessage::ShardPrimaryHandoff {
                shard_id,
                epoch,
                new_primary_id,
                voters,
                reply_to,
            }) => {
                if shard_id >= LOGICAL_SHARD_COUNT || new_primary_id == 0 {
                    if let Some(rt) = reply_to {
                        rt.reply(ReplicaAckWire {
                            shard_id,
                            epoch,
                            from_node_id: self.cfg.self_info.node_id,
                            ok: false,
                        });
                    }
                    return Ok(Control::Continue(state));
                }
                state.primary_overrides.insert(shard_id, new_primary_id);
                let target_epoch = epoch.max(state.placement.epoch());
                let next_placement = self.publish_placement(&mut state, target_epoch);
                let self_id = self.cfg.self_info.node_id;
                let self_region = &self.cfg.self_info.location.cloud_region;
                if new_primary_id == self_id {
                    state.touched_shards.insert(shard_id);
                    let mut sib_ids: BTreeSet<ClusterNodeId> = voters.into_iter().collect();
                    for &rid in next_placement.replicas_for(shard_id) {
                        sib_ids.insert(rid);
                    }
                    let siblings: Vec<SiblingReplica> = sib_ids
                        .into_iter()
                        .filter(|&id| id != self_id)
                        .filter_map(|id| {
                            state.peers.get(&id).map(|peer| SiblingReplica {
                                node_id: id,
                                same_region: peer.info.location.cloud_region == *self_region,
                                node_ref: peer.node_ref.clone(),
                            })
                        })
                        .collect();
                    let timeout = self
                        .cfg
                        .replication
                        .write_consistency
                        .timeout()
                        .unwrap_or(Duration::from_secs(2));
                    state.host.tell(HostEnvelope {
                        key: shard_id,
                        message: ShardReplicaCommand::TriggerPrimaryFence {
                            epoch: next_placement.epoch(),
                            siblings,
                            rf: self.cfg.replication.replication_factor.max(1),
                            timeout,
                            reply_to,
                        },
                    });
                } else {
                    state.host.tell(HostEnvelope {
                        key: shard_id,
                        message: ShardReplicaCommand::StepDownPrimary { reply_to },
                    });
                }
            }

            Incoming::Message(ClusterWireMessage::DrainNodeShards { reply_to }) => {
                let self_id = self.cfg.self_info.node_id;
                let touched = self.all_touched_shards(&mut state);
                let mut handoffs: Vec<(u16, ClusterNodeId)> = Vec::new();
                for shard_id in touched {
                    if state.placement.primary_replica_for(shard_id) == Some(self_id) {
                        let target = state
                            .placement
                            .replicas_for(shard_id)
                            .iter()
                            .copied()
                            .find(|&id| id != self_id && state.peers.contains_key(&id))
                            .or_else(|| state.peers.keys().copied().next())
                            .unwrap_or(0);
                        handoffs.push((shard_id, target));
                    }
                }
                let encoded = bincode::serialize(&handoffs).expect("drain handoffs serialize");
                reply_to.reply(ClusterWireReply::ok_data(&DataResponse::OptBytes(Some(
                    encoded,
                ))));
            }
        }

        Ok(Control::Continue(state))
    }
}
