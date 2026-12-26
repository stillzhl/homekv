//! Topology-aware, coordinator-less shard placement across cloud Regions and Availability Zones.
//!
//! Uses deterministic XXH3-64 rendezvous scoring over canonical
//! `(cluster_id, shard_id, node_id)` inputs so every node derives the exact
//! same replica set for all `LOGICAL_SHARD_COUNT` logical shards without any
//! coordinator singleton.
//!
//! Under [`ReplicaSpreadPolicy::RegionAndZoneSpread`] (the default), replicas
//! are selected in three passes:
//! 1. One highest-scored node from each distinct `cloud_region`.
//! 2. One highest-scored node from each remaining distinct `(cloud_region, availability_zone)`.
//! 3. Remaining highest-scored nodes until `min(RF, members.len())` is reached.
//!
//! Because there is no designated leader per shard, every node orders a shard's
//! replicas by [`LocalityTier`] relative to its own [`TopologyLocation`]
//! (`LocalNode` < `SameZone` < `SameRegion` < `RemoteRegion`).

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;

use xxhash_rust::xxh3::xxh3_64;

use crate::cluster::actor::consensus::ShardReconfigState;
use crate::cluster::types::{ClusterNodeId, PlacementEpoch};
use crate::data_plane::{TopologyNodeInfo, TopologyShardInfo, TopologySnapshot};
use crate::storage::LOGICAL_SHARD_COUNT;

/// Physical cloud placement of a node (geographical Region + Availability Zone).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TopologyLocation {
    pub cloud_region: String,
    pub availability_zone: String,
}

impl TopologyLocation {
    pub fn new(cloud_region: impl Into<String>, availability_zone: impl Into<String>) -> Self {
        Self {
            cloud_region: cloud_region.into(),
            availability_zone: availability_zone.into(),
        }
    }

    pub fn local() -> Self {
        Self {
            cloud_region: "local".to_string(),
            availability_zone: "local-a".to_string(),
        }
    }

    /// Parse canonical `"<cloud_region>/<availability_zone>"` failure domain text.
    /// If no `'/'` separator is present, treats the whole string as both region and zone.
    pub fn parse_failure_domain(raw: &str) -> Self {
        let trimmed = raw.trim();
        if let Some((region, zone)) = trimmed.split_once('/') {
            let r = region.trim();
            let z = zone.trim();
            Self {
                cloud_region: if r.is_empty() {
                    "local".to_string()
                } else {
                    r.to_string()
                },
                availability_zone: if z.is_empty() {
                    "local-a".to_string()
                } else {
                    z.to_string()
                },
            }
        } else if trimmed.is_empty() {
            Self::local()
        } else {
            Self {
                cloud_region: trimmed.to_string(),
                availability_zone: trimmed.to_string(),
            }
        }
    }

    /// Canonical wire string surfaced in `TopologyNodeInfo::failure_domain`.
    pub fn to_failure_domain(&self) -> String {
        format!("{}/{}", self.cloud_region, self.availability_zone)
    }

    /// Compute network locality tier from `self` to `other`.
    pub fn locality_to(&self, other: &Self, same_node: bool) -> LocalityTier {
        if same_node {
            LocalityTier::LocalNode
        } else if self.cloud_region == other.cloud_region
            && self.availability_zone == other.availability_zone
        {
            LocalityTier::SameZone
        } else if self.cloud_region == other.cloud_region {
            LocalityTier::SameRegion
        } else {
            LocalityTier::RemoteRegion
        }
    }
}

impl Default for TopologyLocation {
    fn default() -> Self {
        Self::local()
    }
}

/// Ordered network proximity tier between a coordinator/gateway and a replica.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum LocalityTier {
    LocalNode = 0,
    SameZone = 1,
    SameRegion = 2,
    RemoteRegion = 3,
}

/// How replica placement spreads a shard's `RF` copies across fault domains.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ReplicaSpreadPolicy {
    /// Spread across distinct `cloud_region`s first, then distinct
    /// `(cloud_region, availability_zone)` pairs, then highest score.
    #[default]
    RegionAndZoneSpread,
    /// Spread across distinct `(cloud_region, availability_zone)` pairs first,
    /// then highest score.
    ZoneSpread,
    /// Pure flat XXH3-64 rendezvous scoring ignoring fault-domain labels.
    FlatRendezvous,
}

/// Metadata describing one symmetric member node of a leaderless Actor cluster.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActorMemberInfo {
    pub node_id: ClusterNodeId,
    /// Client-facing Compact Data Plane v1/v2 TCP endpoint (e.g. `127.0.0.1:20003`).
    pub data_endpoint: String,
    /// Optional `tellus::cluster` QUIC remoting endpoint.
    pub actor_endpoint: Option<SocketAddr>,
    /// Cloud Region + Availability Zone placement of this node.
    pub location: TopologyLocation,
}

/// Immutable topology-aware shard placement table published by
/// [`ClusterNodeActor`](super::coordinator_actor::ClusterNodeActor).
///
/// Precomputes replica sets for all `LOGICAL_SHARD_COUNT` logical shards on
/// membership changes so hot-path routing is O(1).
#[derive(Clone, Debug)]
pub struct ShardPlacementTable {
    cluster_id: [u8; 16],
    epoch: PlacementEpoch,
    replication_factor: usize,
    spread_policy: ReplicaSpreadPolicy,
    members: BTreeMap<ClusterNodeId, ActorMemberInfo>,
    shard_replicas: Vec<Vec<ClusterNodeId>>,
    primary_overrides: BTreeMap<u16, ClusterNodeId>,
}

impl ShardPlacementTable {
    pub fn compute(
        cluster_id: [u8; 16],
        epoch: PlacementEpoch,
        replication_factor: usize,
        spread_policy: ReplicaSpreadPolicy,
        members: BTreeMap<ClusterNodeId, ActorMemberInfo>,
    ) -> Self {
        Self::compute_with_overrides(
            cluster_id,
            epoch,
            replication_factor,
            spread_policy,
            members,
            BTreeMap::new(),
        )
    }

    pub fn compute_with_overrides(
        cluster_id: [u8; 16],
        epoch: PlacementEpoch,
        replication_factor: usize,
        spread_policy: ReplicaSpreadPolicy,
        members: BTreeMap<ClusterNodeId, ActorMemberInfo>,
        primary_overrides: BTreeMap<u16, ClusterNodeId>,
    ) -> Self {
        let rf = replication_factor.max(1);
        let mut shard_replicas = Vec::with_capacity(LOGICAL_SHARD_COUNT as usize);
        for shard_id in 0..LOGICAL_SHARD_COUNT {
            shard_replicas.push(select_replicas_for_shard(
                &cluster_id,
                shard_id,
                rf,
                spread_policy,
                &members,
            ));
        }
        let filtered_overrides = primary_overrides
            .into_iter()
            .filter(|&(shard_id, target_id)| {
                members.contains_key(&target_id) && (shard_id as usize) < shard_replicas.len()
            })
            .collect();
        Self {
            cluster_id,
            epoch,
            replication_factor: rf,
            spread_policy,
            members,
            shard_replicas,
            primary_overrides: filtered_overrides,
        }
    }

    pub fn with_primary_override(&self, shard_id: u16, target_node_id: ClusterNodeId) -> Self {
        let mut next = self.clone();
        if self.members.contains_key(&target_node_id) {
            next.primary_overrides.insert(shard_id, target_node_id);
        }
        next
    }

    pub fn primary_overrides(&self) -> &BTreeMap<u16, ClusterNodeId> {
        &self.primary_overrides
    }

    pub fn cluster_id(&self) -> [u8; 16] {
        self.cluster_id
    }

    pub fn epoch(&self) -> PlacementEpoch {
        self.epoch
    }

    pub fn replication_factor(&self) -> usize {
        self.replication_factor
    }

    pub fn spread_policy(&self) -> ReplicaSpreadPolicy {
        self.spread_policy
    }

    pub fn members(&self) -> &BTreeMap<ClusterNodeId, ActorMemberInfo> {
        &self.members
    }

    pub fn member(&self, node_id: ClusterNodeId) -> Option<&ActorMemberInfo> {
        self.members.get(&node_id)
    }

    /// Returns the symmetric replica set for `shard_id` (length `min(RF, members.len())`).
    pub fn replicas_for(&self, shard_id: u16) -> &[ClusterNodeId] {
        self.shard_replicas
            .get(shard_id as usize)
            .map(Vec::as_slice)
            .unwrap_or(&[])
    }

    /// Returns the voter set for `shard_id`.
    pub fn voter_set_for(&self, shard_id: u16) -> BTreeSet<ClusterNodeId> {
        self.replicas_for(shard_id).iter().copied().collect()
    }

    /// Returns `(shard_id, old_voters, new_voters)` for every shard whose voter
    /// set differs between `self` and `next`.
    pub fn changed_shards_between(
        &self,
        next: &ShardPlacementTable,
    ) -> Vec<(u16, BTreeSet<ClusterNodeId>, BTreeSet<ClusterNodeId>)> {
        let mut out = Vec::new();
        for shard_id in 0..LOGICAL_SHARD_COUNT {
            let old_v = self.voter_set_for(shard_id);
            let new_v = next.voter_set_for(shard_id);
            if old_v != new_v {
                out.push((shard_id, old_v, new_v));
            }
        }
        out
    }

    /// Plan a `Stable -> Joint` [`ShardReconfigState`] transition when `next`
    /// advances placement epoch and changes `shard_id`'s voter set.
    pub fn reconfig_state_for_transition(
        &self,
        shard_id: u16,
        current: &ShardReconfigState,
        next: &ShardPlacementTable,
    ) -> Option<ShardReconfigState> {
        let next_voters = next.voter_set_for(shard_id);
        if next.epoch() <= current.config_epoch() || next_voters.is_empty() {
            return None;
        }
        if current.target_voters() == &next_voters {
            return None;
        }
        current.begin_joint(next.epoch(), next_voters).ok()
    }

    pub fn is_replica(&self, shard_id: u16, node_id: ClusterNodeId) -> bool {
        self.replicas_for(shard_id).contains(&node_id)
    }

    /// Returns the deterministic highest-ranked live replica for `shard_id`
    /// (honoring any active primary transfer override targeting a live member),
    /// acting as its epoch-fenced single-writer primary actor in `Linearizable`
    /// mode (and zero-election fallback to the next replica on Death Watch).
    pub fn primary_replica_for(&self, shard_id: u16) -> Option<ClusterNodeId> {
        if let Some(&override_id) = self.primary_overrides.get(&shard_id) {
            if self.members.contains_key(&override_id) {
                return Some(override_id);
            }
        }
        self.replicas_for(shard_id).first().copied()
    }

    /// Counts how many replicas of `shard_id` reside in `cloud_region`.
    pub fn replicas_in_region(&self, shard_id: u16, cloud_region: &str) -> usize {
        self.replicas_for(shard_id)
            .iter()
            .filter(|id| {
                self.members
                    .get(id)
                    .is_some_and(|m| m.location.cloud_region == cloud_region)
            })
            .count()
    }

    /// Orders `shard_id`'s replicas by proximity to `(observer_id, observer_loc)`
    /// (`LocalNode` < `SameZone` < `SameRegion` < `RemoteRegion`), breaking ties
    /// deterministically by rendezvous score order.
    pub fn replicas_ordered_by_locality(
        &self,
        shard_id: u16,
        observer_id: ClusterNodeId,
        observer_loc: &TopologyLocation,
    ) -> Vec<ClusterNodeId> {
        let mut ranked: Vec<(LocalityTier, usize, ClusterNodeId)> = self
            .replicas_for(shard_id)
            .iter()
            .enumerate()
            .map(|(idx, &node_id)| {
                let tier = self
                    .members
                    .get(&node_id)
                    .map_or(LocalityTier::RemoteRegion, |m| {
                        observer_loc.locality_to(&m.location, node_id == observer_id)
                    });
                (tier, idx, node_id)
            })
            .collect();
        ranked.sort_by_key(|&(tier, idx, _)| (tier, idx));
        ranked.into_iter().map(|(_, _, id)| id).collect()
    }

    /// Returns the nearest replica for `shard_id` relative to `(observer_id, observer_loc)`.
    pub fn nearest_replica_for(
        &self,
        shard_id: u16,
        observer_id: ClusterNodeId,
        observer_loc: &TopologyLocation,
    ) -> Option<ClusterNodeId> {
        self.replicas_ordered_by_locality(shard_id, observer_id, observer_loc)
            .first()
            .copied()
    }

    pub fn replica_endpoint(&self, node_id: ClusterNodeId) -> Option<&str> {
        self.members.get(&node_id).map(|m| m.data_endpoint.as_str())
    }

    /// Project placement into a Compact Data Plane v2 [`TopologySnapshot`] with
    /// replica lists and advisory `leader_hint` ordered by locality relative to
    /// `(observer_id, observer_loc)`.
    pub fn to_topology_snapshot_for(
        &self,
        observer_id: ClusterNodeId,
        observer_loc: &TopologyLocation,
    ) -> TopologySnapshot {
        let nodes = self
            .members
            .values()
            .map(|m| TopologyNodeInfo {
                node_id: m.node_id,
                data_endpoint: m.data_endpoint.clone(),
                failure_domain: m.location.to_failure_domain(),
            })
            .collect();

        let mut shards = Vec::with_capacity(LOGICAL_SHARD_COUNT as usize);
        for shard_id in 0..LOGICAL_SHARD_COUNT {
            let ordered = self.replicas_ordered_by_locality(shard_id, observer_id, observer_loc);
            let mut voters = [0u64; 3];
            for (slot, node_id) in voters.iter_mut().zip(ordered.iter().copied()) {
                *slot = node_id;
            }
            let nearest = ordered.first().copied().unwrap_or(0);
            shards.push(TopologyShardInfo {
                shard_id,
                voters,
                desired_leader: nearest,
                leader_hint: (nearest != 0).then_some(nearest),
                epoch: self.epoch,
            });
        }

        TopologySnapshot {
            cluster_id: self.cluster_id,
            placement_epoch: self.epoch,
            nodes,
            shards,
        }
    }
}

/// Deterministic XXH3-64 rendezvous weight for `(cluster_id, shard_id, node_id)`.
pub fn rendezvous_score(cluster_id: &[u8; 16], shard_id: u16, node_id: ClusterNodeId) -> u64 {
    let mut buf = [0u8; 26];
    buf[..16].copy_from_slice(cluster_id);
    buf[16..18].copy_from_slice(&shard_id.to_be_bytes());
    buf[18..26].copy_from_slice(&node_id.to_be_bytes());
    xxh3_64(&buf)
}

fn select_replicas_for_shard(
    cluster_id: &[u8; 16],
    shard_id: u16,
    replication_factor: usize,
    spread_policy: ReplicaSpreadPolicy,
    members: &BTreeMap<ClusterNodeId, ActorMemberInfo>,
) -> Vec<ClusterNodeId> {
    if members.is_empty() {
        return Vec::new();
    }
    let target = replication_factor.min(members.len());
    let mut scored: Vec<(u64, &ActorMemberInfo)> = members
        .values()
        .map(|info| (rendezvous_score(cluster_id, shard_id, info.node_id), info))
        .collect();
    scored.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.node_id.cmp(&a.1.node_id)));

    let mut chosen = Vec::with_capacity(target);
    let mut chosen_ids = BTreeSet::new();
    let mut used_regions = BTreeSet::new();
    let mut used_zones = BTreeSet::new();

    if spread_policy == ReplicaSpreadPolicy::RegionAndZoneSpread {
        // Pass 1: maximize distinct cloud Regions.
        for &(_, info) in &scored {
            if chosen.len() == target {
                break;
            }
            if used_regions.insert(info.location.cloud_region.as_str()) {
                chosen.push(info.node_id);
                chosen_ids.insert(info.node_id);
                used_zones.insert((
                    info.location.cloud_region.as_str(),
                    info.location.availability_zone.as_str(),
                ));
            }
        }
    }

    if matches!(
        spread_policy,
        ReplicaSpreadPolicy::RegionAndZoneSpread | ReplicaSpreadPolicy::ZoneSpread
    ) {
        // Pass 2: maximize distinct (cloud_region, availability_zone) pairs.
        for &(_, info) in &scored {
            if chosen.len() == target {
                break;
            }
            if chosen_ids.contains(&info.node_id) {
                continue;
            }
            let zone_key = (
                info.location.cloud_region.as_str(),
                info.location.availability_zone.as_str(),
            );
            if used_zones.insert(zone_key) {
                chosen.push(info.node_id);
                chosen_ids.insert(info.node_id);
            }
        }
    }

    // Pass 3: fill remaining slots with highest-scored nodes.
    for &(_, info) in &scored {
        if chosen.len() == target {
            break;
        }
        if chosen_ids.insert(info.node_id) {
            chosen.push(info.node_id);
        }
    }

    chosen
}
