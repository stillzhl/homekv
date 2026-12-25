//! Replication primitives for the `tellus` Actor cluster: hybrid logical
//! stamps, tunable multi-AZ / multi-region consistency levels (LWW eventual and
//! `Linearizable` with Bodega Roster Leases), quorum calculators, and shard
//! snapshots.

use std::time::Duration;

use serde_derive::{Deserialize, Serialize};
use tellus::cluster::Schema;

use crate::cluster::actor::consensus::{Ballot, LinearizableKeySnapshot};
use crate::cluster::actor::sharding::ReplicaSpreadPolicy;
use crate::cluster::types::ClusterNodeId;
use crate::data_model::EntryRecord;

/// Total-order Hybrid Logical Clock stamp attached to every replicated key
/// mutation or delete tombstone.
///
/// Ordering `(hlc_ts_ms, origin_node_id, origin_seq)` is commutative,
/// associative, and idempotent across concurrent multi-AZ / multi-region
/// coordinators, out-of-order deliveries, retries, and snapshot handoffs.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct ReplicaStamp {
    pub hlc_ts_ms: u64,
    pub origin_node_id: u64,
    pub origin_seq: u64,
}

impl Schema for ReplicaStamp {}

impl ReplicaStamp {
    /// Mint a new stamp strictly greater than `prev_max` for `node_id`,
    /// returning `None` if `hlc_ts_ms` would overflow `u64::MAX`.
    pub fn try_next(
        prev_max: Self,
        clock_ts_ms: u64,
        node_id: ClusterNodeId,
        next_seq: u64,
    ) -> Option<Self> {
        let mut hlc_ts_ms = clock_ts_ms.max(prev_max.hlc_ts_ms);
        if hlc_ts_ms == prev_max.hlc_ts_ms && node_id <= prev_max.origin_node_id {
            hlc_ts_ms = hlc_ts_ms.checked_add(1)?;
        }
        let candidate = Self {
            hlc_ts_ms,
            origin_node_id: node_id,
            origin_seq: next_seq,
        };
        if candidate <= prev_max {
            Some(Self {
                hlc_ts_ms: prev_max.hlc_ts_ms.checked_add(1)?,
                origin_node_id: node_id,
                origin_seq: next_seq,
            })
        } else {
            Some(candidate)
        }
    }

    /// Mint a new stamp strictly greater than `prev_max` for `node_id`.
    pub fn next(prev_max: Self, clock_ts_ms: u64, node_id: ClusterNodeId, next_seq: u64) -> Self {
        Self::try_next(prev_max, clock_ts_ms, node_id, next_seq).expect("hlc timestamp overflow")
    }
}

/// Which backup replicas are eligible to hold Bodega monotonic Roster Leases
/// for **0-RTT** local linearizable reads.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ReadLeaseScope {
    /// All shard replicas (across AZs and Regions) may hold read leases for
    /// 0-RTT local reads anywhere. Primary writes await
    /// `majority_quorum(RF) ∪ active_leased_roster`.
    #[default]
    AllReplicas,
    /// Only replicas sharing the shard primary's `cloud_region` hold read
    /// leases (0-RTT local reads inside the primary region with 1 local-AZ RTT
    /// writes, avoiding WAN write latency); remote-region replicas forward
    /// linearizable reads to the primary in 1 RTT.
    SameRegion,
}

/// Tunable write consistency contract for shard replica actors.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum WriteConsistency {
    /// Acknowledge after 1 replica applies; replicate asynchronously to the
    /// remaining `RF - 1` sibling replicas via fire-and-forget `tell`.
    #[default]
    One,
    /// Acknowledge once a majority of replicas inside the coordinator's
    /// `cloud_region` acknowledge (multi-AZ durability without WAN write
    /// latency); remote-region replicas receive async fire-and-forget syncs.
    LocalQuorum { timeout: Duration },
    /// Acknowledge once a global majority (`RF / 2 + 1`) of replicas confirm
    /// using HLC LWW replication (no consensus fencing).
    Quorum { timeout: Duration },
    /// Acknowledge once every replica (`RF`) confirms.
    All { timeout: Duration },
    /// Strong consistency (per-key linearizability) via epoch-fenced per-shard
    /// single-writer primary actors: commits in **1 parallel RTT** covering
    /// `majority_quorum(RF) ∪ active_leased_roster`, with zero Phase-1 prepare
    /// and zero dueling proposers.
    Linearizable { timeout: Duration },
}

impl WriteConsistency {
    pub fn timeout(self) -> Option<Duration> {
        match self {
            Self::One => None,
            Self::LocalQuorum { timeout }
            | Self::Quorum { timeout }
            | Self::All { timeout }
            | Self::Linearizable { timeout } => Some(timeout),
        }
    }
}

/// Tunable read consistency contract for shard replica actors.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ReadConsistency {
    /// Serve immediately from the local replica (0 extra network hops) or the
    /// nearest replica in the caller's AZ/Region (eventual consistency).
    #[default]
    LocalOne,
    /// Scatter-gather across local-region replicas, await local-region majority,
    /// return highest [`ReplicaStamp`] winner, and trigger async read repair.
    LocalQuorum { timeout: Duration },
    /// Scatter-gather across all `RF` replicas, await global majority
    /// (`R + W > RF` visibility with [`WriteConsistency::Quorum`]), return
    /// highest [`ReplicaStamp`] winner, and trigger async read repair.
    Quorum { timeout: Duration },
    /// Strong consistency (linearizability) via **Bodega monotonic Roster
    /// Leases**: leased replicas (primary and backups within `lease_scope`)
    /// serve clean keys locally in **0 RTT**, hold dirty keys locally for
    /// ~0.5 RTT until `LinearizableSlotCommit` arrives, and fall back to a
    /// 1-RTT primary read-and-lease refresh on cold/expired leases.
    Linearizable {
        timeout: Duration,
        lease_scope: ReadLeaseScope,
    },
}

impl ReadConsistency {
    pub fn timeout(self) -> Option<Duration> {
        match self {
            Self::LocalOne => None,
            Self::LocalQuorum { timeout }
            | Self::Quorum { timeout }
            | Self::Linearizable { timeout, .. } => Some(timeout),
        }
    }
}

/// Replication configuration shared by all nodes in an Actor cluster.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReplicationConfig {
    pub replication_factor: usize,
    pub spread_policy: ReplicaSpreadPolicy,
    pub write_consistency: WriteConsistency,
    pub read_consistency: ReadConsistency,
}

impl Default for ReplicationConfig {
    fn default() -> Self {
        Self {
            replication_factor: 1,
            spread_policy: ReplicaSpreadPolicy::RegionAndZoneSpread,
            write_consistency: WriteConsistency::One,
            read_consistency: ReadConsistency::LocalOne,
        }
    }
}

impl ReplicationConfig {
    /// Construct a topology-spread linearizable replication config with
    /// Bodega Roster Leases enabled across **all** shard replicas (0-RTT local
    /// linearizable reads anywhere, 1-RTT contention-free primary writes).
    pub fn linearizable(replication_factor: usize, timeout: Duration) -> Self {
        Self {
            replication_factor: replication_factor.max(1),
            spread_policy: ReplicaSpreadPolicy::RegionAndZoneSpread,
            write_consistency: WriteConsistency::Linearizable { timeout },
            read_consistency: ReadConsistency::Linearizable {
                timeout,
                lease_scope: ReadLeaseScope::AllReplicas,
            },
        }
    }

    /// Construct a topology-spread linearizable replication config scoping
    /// Bodega Roster Leases to the shard primary's `cloud_region` (1 local-AZ
    /// RTT writes and 0-RTT local reads inside the primary region without
    /// waiting on WAN acks).
    pub fn linearizable_local_region_leases(replication_factor: usize, timeout: Duration) -> Self {
        Self {
            replication_factor: replication_factor.max(1),
            spread_policy: ReplicaSpreadPolicy::RegionAndZoneSpread,
            write_consistency: WriteConsistency::Linearizable { timeout },
            read_consistency: ReadConsistency::Linearizable {
                timeout,
                lease_scope: ReadLeaseScope::SameRegion,
            },
        }
    }
}

/// Returns `(required_total_acks, local_region_only)` for a write operation.
pub fn write_quorum_target(
    consistency: WriteConsistency,
    rf: usize,
    local_region_replicas: usize,
) -> (usize, bool) {
    let rf = rf.max(1);
    match consistency {
        WriteConsistency::One => (1, false),
        WriteConsistency::LocalQuorum { .. } => {
            if local_region_replicas > 0 {
                ((local_region_replicas / 2) + 1, true)
            } else {
                (1, false)
            }
        }
        WriteConsistency::Quorum { .. } | WriteConsistency::Linearizable { .. } => {
            ((rf / 2) + 1, false)
        }
        WriteConsistency::All { .. } => (rf, false),
    }
}

/// Returns `(required_total_responses, local_region_only)` for a read operation.
pub fn read_quorum_target(
    consistency: ReadConsistency,
    rf: usize,
    local_region_replicas: usize,
) -> (usize, bool) {
    let rf = rf.max(1);
    match consistency {
        ReadConsistency::LocalOne => (1, false),
        ReadConsistency::LocalQuorum { .. } => {
            if local_region_replicas > 0 {
                ((local_region_replicas / 2) + 1, true)
            } else {
                (1, false)
            }
        }
        ReadConsistency::Quorum { .. } | ReadConsistency::Linearizable { .. } => {
            ((rf / 2) + 1, false)
        }
    }
}

/// Element-wise LWW + fenced-primary linearizable shard snapshot exchanged
/// during joins, handoffs, and fence recovery.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ShardReplicaSnapshot {
    pub logical_clock_ms: u64,
    pub max_stamp: ReplicaStamp,
    pub entries: Vec<(Vec<u8>, ReplicaStamp, Option<EntryRecord>)>,
    #[serde(default)]
    pub fence_ballot: Ballot,
    #[serde(default)]
    pub committed_seq: u64,
    #[serde(default)]
    pub linearizable_keys: Vec<LinearizableKeySnapshot>,
    #[serde(default)]
    pub dedup: crate::data_model::DedupTable,
}
