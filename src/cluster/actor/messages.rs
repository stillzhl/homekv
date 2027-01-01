//! Typed messages, routing policies, error types, and metrics for the
//! leaderless, multi-AZ / multi-region `tellus` Actor cluster.
//!
//! Cross-node payloads (`ClusterWireMessage`, `ClusterWireReply`,
//! `ReplicaAckWire`, `ReplicaEntryReadWire`, `ReplicaStamp`) implement
//! `tellus::cluster::Schema` (and `Manifest` for `ClusterWireMessage`).
//! `DataCommand`, `DataResponse`, `DataError`, `EntryRecord`, and
//! `ShardReplicaSnapshot` payloads travel as `bincode`-encoded `Vec<u8>` bytes
//! so all 50+ data model variants round-trip losslessly under `tellus`'s
//! default `postcard` codec while keeping `ActorRef` and `ReplyTo` as native
//! remotable `tellus` fields.

use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};

use serde_derive::{Deserialize, Serialize};
use tellus::cluster::{Manifest, Schema};
use tellus::{ActorRef, ReplyTo};

use crate::cluster::actor::consensus::Ballot;
use crate::cluster::actor::replication::ReplicaStamp;
use crate::cluster::types::{ClusterNodeId, RouteRedirect};
use crate::data_model::{DataError, DataResponse, EntryRecord};

/// Receptionist key under which every Actor cluster node registers its
/// [`ClusterNodeActor`](super::coordinator_actor::ClusterNodeActor) reference.
pub const CLUSTER_ACTOR_RECEPTIONIST_KEY: &str = "homekv.actor.cluster.v1";

/// Request routing policy when a non-replica node receives a command for a shard.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ActorRoutingPolicy {
    /// Forward transparently to the nearest replica (SameZone -> SameRegion ->
    /// RemoteRegion), preserving the caller's `ReplyTo` end-to-end. Falls back
    /// to `RouteRedirect` once `max_hops` is reached or no replica is known.
    TransparentForward { max_hops: u8 },
    /// Never forward; immediately reply with `Status::StaleRouteOrNotOwner` and
    /// an advisory [`RouteRedirect`] hinting the nearest replica.
    RedirectOnly,
}

impl Default for ActorRoutingPolicy {
    fn default() -> Self {
        Self::TransparentForward { max_hops: 2 }
    }
}

/// Decoded outcome of a [`ShardReplicaActor`](super::shard_actor::ShardReplicaActor)
/// or [`ClusterNodeActor`](super::coordinator_actor::ClusterNodeActor) command.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ShardOutcome {
    Applied(Result<DataResponse, DataError>),
    Redirect(RouteRedirect),
    Unavailable,
    Overloaded,
    QuorumTimeout,
    WrongShard,
    InternalError(String),
}

/// Errors returned by [`ActorClusterNode`](super::node::ActorClusterNode) APIs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ActorNodeError {
    InvalidConfig(String),
    Remoting(String),
    Ask(String),
    Encoding(String),
    Unavailable,
    Overloaded,
    QuorumTimeout,
    WrongShard,
    Redirect(RouteRedirect),
    Persistence(String),
    Internal(String),
}

impl fmt::Display for ActorNodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfig(msg) => write!(f, "invalid actor node config: {msg}"),
            Self::Remoting(msg) => write!(f, "actor remoting error: {msg}"),
            Self::Ask(msg) => write!(f, "actor ask error: {msg}"),
            Self::Encoding(msg) => write!(f, "actor payload encoding error: {msg}"),
            Self::Unavailable => write!(f, "actor shard unavailable"),
            Self::Overloaded => write!(f, "actor shard mailbox overloaded"),
            Self::QuorumTimeout => write!(f, "actor quorum operation timed out"),
            Self::WrongShard => write!(f, "request shard id does not match key"),
            Self::Redirect(redirect) => write!(
                f,
                "not a shard replica at epoch {}, nearest_hint={:?}",
                redirect.route_epoch, redirect.leader_hint
            ),
            Self::Persistence(msg) => write!(f, "actor persistence error: {msg}"),
            Self::Internal(msg) => write!(f, "actor internal error: {msg}"),
        }
    }
}

impl std::error::Error for ActorNodeError {}

pub const REPLY_OK_DATA: u8 = 0;
pub const REPLY_DOMAIN_ERROR: u8 = 1;
pub const REPLY_REDIRECT: u8 = 2;
pub const REPLY_UNAVAILABLE: u8 = 3;
pub const REPLY_OVERLOADED: u8 = 4;
pub const REPLY_QUORUM_TIMEOUT: u8 = 5;
pub const REPLY_WRONG_SHARD: u8 = 6;
pub const REPLY_BAD_PAYLOAD: u8 = 7;
pub const REPLY_SNAPSHOT: u8 = 8;
pub const REPLY_PEER_ACK: u8 = 9;
pub const REPLY_INTERNAL_ERROR: u8 = 10;

/// Remotable reply envelope sent via `tellus::ReplyTo<ClusterWireReply>`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterWireReply {
    pub status_tag: u8,
    pub payload_bincode: Vec<u8>,
}

impl Schema for ClusterWireReply {}

impl ClusterWireReply {
    pub fn ok_data(resp: &DataResponse) -> Self {
        Self {
            status_tag: REPLY_OK_DATA,
            payload_bincode: bincode::serialize(resp).expect("DataResponse serializes"),
        }
    }

    pub fn domain_error(err: &DataError) -> Self {
        Self {
            status_tag: REPLY_DOMAIN_ERROR,
            payload_bincode: bincode::serialize(err).expect("DataError serializes"),
        }
    }

    pub fn from_data_result(res: &Result<DataResponse, DataError>) -> Self {
        match res {
            Ok(resp) => Self::ok_data(resp),
            Err(err) => Self::domain_error(err),
        }
    }

    pub fn redirect(redirect: &RouteRedirect) -> Self {
        Self {
            status_tag: REPLY_REDIRECT,
            payload_bincode: redirect.encode(),
        }
    }

    pub fn unavailable() -> Self {
        Self {
            status_tag: REPLY_UNAVAILABLE,
            payload_bincode: Vec::new(),
        }
    }

    pub fn overloaded() -> Self {
        Self {
            status_tag: REPLY_OVERLOADED,
            payload_bincode: Vec::new(),
        }
    }

    pub fn quorum_timeout() -> Self {
        Self {
            status_tag: REPLY_QUORUM_TIMEOUT,
            payload_bincode: Vec::new(),
        }
    }

    pub fn wrong_shard() -> Self {
        Self {
            status_tag: REPLY_WRONG_SHARD,
            payload_bincode: Vec::new(),
        }
    }

    pub fn bad_payload(msg: &str) -> Self {
        Self {
            status_tag: REPLY_BAD_PAYLOAD,
            payload_bincode: msg.as_bytes().to_vec(),
        }
    }

    pub fn internal_error(msg: &str) -> Self {
        Self {
            status_tag: REPLY_INTERNAL_ERROR,
            payload_bincode: msg.as_bytes().to_vec(),
        }
    }

    pub fn snapshot(epoch: u64, snapshot_bincode: Vec<u8>) -> Self {
        Self {
            status_tag: REPLY_SNAPSHOT,
            payload_bincode: bincode::serialize(&(epoch, snapshot_bincode))
                .expect("snapshot reply serializes"),
        }
    }

    pub fn peer_ack(
        node_id: ClusterNodeId,
        data_endpoint: String,
        cloud_region: String,
        availability_zone: String,
    ) -> Self {
        Self {
            status_tag: REPLY_PEER_ACK,
            payload_bincode: bincode::serialize(&(
                node_id,
                data_endpoint,
                cloud_region,
                availability_zone,
            ))
            .expect("peer ack serializes"),
        }
    }

    pub fn into_shard_outcome(self) -> ShardOutcome {
        match self.status_tag {
            REPLY_OK_DATA => match bincode::deserialize::<DataResponse>(&self.payload_bincode) {
                Ok(resp) => ShardOutcome::Applied(Ok(resp)),
                Err(e) => ShardOutcome::InternalError(format!("decode DataResponse: {e}")),
            },
            REPLY_DOMAIN_ERROR => match bincode::deserialize::<DataError>(&self.payload_bincode) {
                Ok(err) => ShardOutcome::Applied(Err(err)),
                Err(e) => ShardOutcome::InternalError(format!("decode DataError: {e}")),
            },
            REPLY_REDIRECT => match RouteRedirect::decode(&self.payload_bincode) {
                Some(redirect) => ShardOutcome::Redirect(redirect),
                None => ShardOutcome::Unavailable,
            },
            REPLY_UNAVAILABLE => ShardOutcome::Unavailable,
            REPLY_OVERLOADED => ShardOutcome::Overloaded,
            REPLY_QUORUM_TIMEOUT => ShardOutcome::QuorumTimeout,
            REPLY_WRONG_SHARD => ShardOutcome::WrongShard,
            REPLY_BAD_PAYLOAD | REPLY_INTERNAL_ERROR => {
                let msg = String::from_utf8_lossy(&self.payload_bincode).into_owned();
                ShardOutcome::InternalError(msg)
            }
            other => ShardOutcome::InternalError(format!("unexpected reply status_tag {other}")),
        }
    }
}

/// Remotable ack sent by sibling `ShardReplicaActor`s for quorum writes or
/// snapshot handoffs.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicaAckWire {
    pub shard_id: u16,
    pub epoch: u64,
    pub from_node_id: u64,
    pub ok: bool,
}

impl Schema for ReplicaAckWire {}

/// Remotable entry read response returned during `LocalQuorum` / `Quorum` reads.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicaEntryReadWire {
    pub shard_id: u16,
    pub from_node_id: u64,
    pub stamp: Option<ReplicaStamp>,
    /// `bincode`-serialized `Option<EntryRecord>` (`None` = absent or tombstone).
    pub record_bincode: Vec<u8>,
}

impl Schema for ReplicaEntryReadWire {}

impl ReplicaEntryReadWire {
    pub fn encode_record(record: &Option<EntryRecord>) -> Vec<u8> {
        bincode::serialize(record).expect("Option<EntryRecord> serializes")
    }

    pub fn decode_record(&self) -> Result<Option<EntryRecord>, String> {
        bincode::deserialize(&self.record_bincode).map_err(|e| e.to_string())
    }
}

/// Remotable reply for [`ClusterWireMessage::ShardFenceReq`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardFenceReplyWire {
    pub shard_id: u16,
    pub from_node_id: u64,
    pub ok: bool,
    pub promised_fence: Ballot,
    pub guard_wait_ms: u64,
    pub logical_clock_ms: u64,
    /// `bincode`-serialized `ShardReplicaSnapshot`.
    pub snapshot_bincode: Vec<u8>,
}

impl Schema for ShardFenceReplyWire {}

/// Remotable reply for [`ClusterWireMessage::PrimaryLeaseRenew`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaseRenewReplyWire {
    pub shard_id: u16,
    pub from_node_id: u64,
    pub ok: bool,
    pub promised_fence: Ballot,
    pub logical_clock_ms: u64,
}

impl Schema for LeaseRenewReplyWire {}

/// One per-shard entry inside [`ClusterWireMessage::BatchLeaseRenew`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaseRenewEntryWire {
    pub shard_id: u16,
    pub epoch: u64,
    pub fence: Ballot,
    pub as_of_ts_ms: u64,
}

impl Schema for LeaseRenewEntryWire {}

/// Batched reply for [`ClusterWireMessage::BatchLeaseRenew`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchLeaseRenewReplyWire {
    pub from_node_id: u64,
    pub replies: Vec<LeaseRenewReplyWire>,
}

impl Schema for BatchLeaseRenewReplyWire {}

/// Remotable reply for [`ClusterWireMessage::LinearizableSlotAccept`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SlotAcceptReplyWire {
    pub shard_id: u16,
    pub from_node_id: u64,
    pub ok: bool,
    pub promised_fence: Ballot,
    pub fence: Ballot,
    pub seq: u64,
    pub logical_clock_ms: u64,
    pub want_roster_lease: bool,
}

impl Schema for SlotAcceptReplyWire {}

/// One per-slot accept entry inside [`ClusterWireMessage::BatchLinearizableSlotAccept`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LinearizableSlotAcceptEntryWire {
    pub shard_id: u16,
    pub epoch: u64,
    pub fence: Ballot,
    pub seq: u64,
    pub key: Vec<u8>,
    pub as_of_ts_ms: u64,
    /// `bincode`-serialized `CommittedKeyState`.
    pub state_bincode: Vec<u8>,
}

impl Schema for LinearizableSlotAcceptEntryWire {}

/// Batched reply for [`ClusterWireMessage::BatchLinearizableSlotAccept`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchSlotAcceptReplyWire {
    pub replies: Vec<SlotAcceptReplyWire>,
}

impl Schema for BatchSlotAcceptReplyWire {}

/// One per-slot commit notification inside [`ClusterWireMessage::BatchLinearizableSlotCommit`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LinearizableSlotCommitEntryWire {
    pub shard_id: u16,
    pub epoch: u64,
    pub fence: Ballot,
    pub seq: u64,
    pub key: Vec<u8>,
    /// `bincode`-serialized `CommittedKeyState` (empty when backup already accepted slot).
    pub state_bincode: Vec<u8>,
    pub granted_lease_ms: u64,
}

impl Schema for LinearizableSlotCommitEntryWire {}

/// Remotable reply for [`ClusterWireMessage::PrimaryReadAndLease`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrimaryReadLeaseReplyWire {
    pub shard_id: u16,
    pub ok: bool,
    pub promised_fence: Ballot,
    pub active_fence: Ballot,
    pub committed_seq: u64,
    pub granted_lease_ms: u64,
    pub logical_clock_ms: u64,
    pub reply: ClusterWireReply,
    /// Optional `bincode`-serialized `ShardReplicaSnapshot` when granting a lease.
    pub sync_snapshot_bincode: Vec<u8>,
}

impl Schema for PrimaryReadLeaseReplyWire {}

/// Remotable reply for [`ClusterWireMessage::PrimaryShardScanAndLease`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrimaryShardScanReplyWire {
    pub shard_id: u16,
    pub ok: bool,
    pub timed_out: bool,
    /// Encoded Compact v2 `ResponseV2` frame containing `ResponsePayloadV2::ShardScan`.
    pub response_frame: Vec<u8>,
}

impl Schema for PrimaryShardScanReplyWire {}

/// Single LWW entry (or delete tombstone when `record_bincode` encodes `None`)
/// carried inside [`ClusterWireMessage::BatchReplicateEntries`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchedReplicaEntryWire {
    pub shard_id: u16,
    pub epoch: u64,
    pub stamp: ReplicaStamp,
    pub key: Vec<u8>,
    /// `bincode`-serialized `Option<EntryRecord>` (`None` = tombstone).
    pub record_bincode: Vec<u8>,
}

impl Schema for BatchedReplicaEntryWire {}

/// Remotable wire protocol for [`ClusterNodeActor`](super::coordinator_actor::ClusterNodeActor).
///
/// Every variant carries a stable `tellus` [`Manifest`] so local and remote
/// `ActorRef<ClusterWireMessage>` calls use the exact same API across
/// in-process meshes and multi-AZ / multi-region QUIC clusters.
#[derive(Serialize, Deserialize)]
pub enum ClusterWireMessage {
    /// Announce a cluster member's location and root actor reference. Triggers
    /// `context.watch`, monotonic `observed_epoch` convergence, and snapshot
    /// handoff for mutated shards assigned to the new member.
    AnnouncePeer {
        node_id: u64,
        observed_epoch: u64,
        data_endpoint: String,
        cloud_region: String,
        availability_zone: String,
        node_ref: ActorRef<ClusterWireMessage>,
        reply_to: Option<ReplyTo<ClusterWireReply>>,
    },
    /// Coordinate a client `DataCommand` on `shard_id` (routes linearizable
    /// writes to the shard primary; dispatches linearizable reads locally for
    /// 0-RTT Bodega Roster Leases; LWW writes/reads run on any replica).
    CoordinateCommand {
        shard_id: u16,
        hops: u8,
        has_token: bool,
        token_client_id: u64,
        token_seq_no: u64,
        command_bincode: Vec<u8>,
        reply_to: ReplyTo<ClusterWireReply>,
    },
    /// Replicate a single key's LWW entry (or tombstone when encoded as `None`)
    /// from any coordinating replica or read-repair sender to a sibling replica.
    ReplicateEntry {
        shard_id: u16,
        epoch: u64,
        stamp: ReplicaStamp,
        key: Vec<u8>,
        /// `bincode`-serialized `Option<EntryRecord>`.
        record_bincode: Vec<u8>,
        ack_to: Option<ReplyTo<ReplicaAckWire>>,
    },
    /// Coalesced per-peer batch of fire-and-forget LWW entries (or tombstones)
    /// emitted by [`AsyncReplicationBatcher`](super::coordinator_actor::AsyncReplicationBatcher)
    /// in `WriteConsistency::One` mode.
    BatchReplicateEntries {
        entries: Vec<BatchedReplicaEntryWire>,
    },
    /// Flat binary batch of plain `DataValue::Bytes` (`expires_at_ms = None`)
    /// `WriteConsistency::One` deltas, avoiding per-entry `bincode` and nested
    /// `Vec<u8>` allocations across `postcard` remoting.
    BatchReplicateRaw {
        payload: Vec<u8>,
    },
    /// Advertises a peer's plaintext loopback TCP endpoint for `BatchReplicateRaw`
    /// delivery when running `--actor_insecure_dev_tls` in eventual memory mode.
    /// Never emitted or accepted when `ActorQuicTlsMode::MutualTls` is active.
    SetFastReplEndpoint {
        node_id: ClusterNodeId,
        addr: String,
    },
    /// Read a key's current `(Option<ReplicaStamp>, Option<EntryRecord>)` from
    /// a sibling replica during `LocalQuorum` or `Quorum` read coordination.
    ReadReplicaEntry {
        shard_id: u16,
        key: Vec<u8>,
        as_of_ts_ms: u64,
        reply_to: ReplyTo<ReplicaEntryReadWire>,
    },
    /// Epoch-fence a shard majority and collect state snapshots before a new
    /// shard primary activates.
    ShardFenceReq {
        shard_id: u16,
        epoch: u64,
        fence: Ballot,
        as_of_ts_ms: u64,
        reply_to: ReplyTo<ShardFenceReplyWire>,
    },
    /// 1-RTT primary lease renewal across a shard majority (used only on reads
    /// after an idle primary's monotonic lease expired).
    PrimaryLeaseRenew {
        shard_id: u16,
        epoch: u64,
        fence: Ballot,
        as_of_ts_ms: u64,
        reply_to: ReplyTo<LeaseRenewReplyWire>,
    },
    /// Coalesced per-`(primary, peer)` batch of primary lease renewals preserving
    /// independent per-shard `(shard_id, epoch, fence, as_of_ts_ms)` validation.
    BatchLeaseRenew {
        entries: Vec<LeaseRenewEntryWire>,
        reply_to: ReplyTo<BatchLeaseRenewReplyWire>,
    },
    /// 1-RTT linearizable write replication from the fenced shard primary.
    LinearizableSlotAccept {
        shard_id: u16,
        epoch: u64,
        fence: Ballot,
        seq: u64,
        key: Vec<u8>,
        as_of_ts_ms: u64,
        /// `bincode`-serialized `CommittedKeyState`.
        state_bincode: Vec<u8>,
        reply_to: ReplyTo<SlotAcceptReplyWire>,
    },
    /// Async commit notification clearing dirty-key read holds and optionally
    /// extending a backup responder's monotonic Bodega Roster Lease.
    LinearizableSlotCommit {
        shard_id: u16,
        epoch: u64,
        fence: Ballot,
        seq: u64,
        key: Vec<u8>,
        /// `bincode`-serialized `CommittedKeyState`.
        state_bincode: Vec<u8>,
        granted_lease_ms: u64,
    },
    /// 1-RTT fallback linearizable read from a backup to the shard primary
    /// that optionally acquires/renews a Bodega Roster Lease + synced snapshot.
    PrimaryReadAndLease {
        shard_id: u16,
        epoch: u64,
        from_node_id: u64,
        want_roster_lease: bool,
        key: Vec<u8>,
        as_of_ts_ms: u64,
        command_bincode: Vec<u8>,
        reply_to: ReplyTo<PrimaryReadLeaseReplyWire>,
    },
    /// 1-RTT linearizable shard range scan routed to the fenced shard primary
    /// (holds until any dirty key overlapping `[effective_start .. effective_end)` commits).
    PrimaryShardScanAndLease {
        shard_id: u16,
        epoch: u64,
        as_of_ts_ms: u64,
        /// Encoded Compact v2 `RequestV2` frame containing `RequestPayloadV2::ShardScan`.
        request_frame: Vec<u8>,
        reply_to: ReplyTo<PrimaryShardScanReplyWire>,
    },
    /// Install or merge a `ShardReplicaSnapshot` pushed during join/handoff.
    InstallShardSnapshot {
        shard_id: u16,
        epoch: u64,
        snapshot_bincode: Vec<u8>,
        ack_to: Option<ReplyTo<ReplicaAckWire>>,
    },
    /// Request the current `ShardReplicaSnapshot` for `shard_id`.
    FetchShardSnapshot {
        shard_id: u16,
        reply_to: ReplyTo<ClusterWireReply>,
    },
    /// Graceful departure notice from a peer leaving the cluster.
    LeaveNotice { node_id: u64 },
    /// Begin a consensus-safe joint-quorum reconfiguration (`Stable -> Joint`)
    /// for `shard_id`, adding `new_voters \ old_voters` as learners until
    /// snapshot+WAL catch-up reaches `committed_seq`.
    BeginShardReconfig {
        shard_id: u16,
        config_epoch: u64,
        old_voters: Vec<u64>,
        new_voters: Vec<u64>,
        reply_to: Option<ReplyTo<ReplicaAckWire>>,
    },
    /// Finalize a `Joint` reconfiguration (`Joint -> Stable(config_epoch + 1)`),
    /// failing closed if any learner has not reached `committed_seq`.
    FinalizeShardReconfig {
        shard_id: u16,
        config_epoch: u64,
        reply_to: Option<ReplyTo<ReplicaAckWire>>,
    },
    /// Notify a peer that shard primary ownership moved to `new_primary_id`
    /// under `(old_voters, new_voters)` (and optionally instruct the target to
    /// execute a fenced takeover).
    ShardPrimaryHandoff {
        shard_id: u16,
        epoch: u64,
        new_primary_id: u64,
        voters: Vec<u64>,
        reply_to: Option<ReplyTo<ReplicaAckWire>>,
    },
    /// Drain all shards for which this node is primary, handing ownership to
    /// caught-up peers before announcing graceful departure.
    DrainNodeShards { reply_to: ReplyTo<ClusterWireReply> },
    /// Coalesced cross-shard per-peer batch of 1-RTT linearizable slot accepts
    /// preserving independent per-entry `(shard_id, epoch, fence, seq)` validation.
    BatchLinearizableSlotAccept {
        entries: Vec<LinearizableSlotAcceptEntryWire>,
        reply_to: ReplyTo<BatchSlotAcceptReplyWire>,
    },
    /// Coalesced cross-shard per-peer batch of linearizable slot commit
    /// notifications clearing dirty-key holds and extending Bodega roster leases.
    BatchLinearizableSlotCommit {
        entries: Vec<LinearizableSlotCommitEntryWire>,
    },
}

impl Schema for ClusterWireMessage {}

impl Manifest for ClusterWireMessage {
    const MANIFEST: &'static str = "homekv.actor.cluster.v1";
}

/// Fixed-cardinality atomic metrics shared across a node's actors.
#[derive(Debug, Default)]
pub struct ActorClusterMetrics {
    pub coordinated_writes_total: AtomicU64,
    pub coordinated_reads_total: AtomicU64,
    pub replica_syncs_applied_total: AtomicU64,
    pub replica_stale_syncs_ignored_total: AtomicU64,
    pub read_repairs_sent_total: AtomicU64,
    pub locality_forwards_total: AtomicU64,
    pub redirects_total: AtomicU64,
    pub quorum_writes_completed: AtomicU64,
    pub quorum_reads_completed: AtomicU64,
    pub quorum_timeouts_total: AtomicU64,
    pub peer_announcements_total: AtomicU64,
    pub peer_terminations_observed: AtomicU64,
    pub snapshots_exported_total: AtomicU64,
    pub snapshots_installed_total: AtomicU64,
    pub shard_passivations_total: AtomicU64,
    pub shard_spawns_total: AtomicU64,
    pub fast_path_writes_total: AtomicU64,
    pub local_lease_reads_total: AtomicU64,
    pub held_reads_total: AtomicU64,
    pub shard_fences_total: AtomicU64,
    pub wal_appends_total: AtomicU64,
    pub wal_events_persisted_total: AtomicU64,
    pub persistence_snapshots_saved_total: AtomicU64,
    pub persistence_recoveries_total: AtomicU64,
}

impl ActorClusterMetrics {
    pub fn snapshot(&self) -> ActorClusterMetricsSnapshot {
        ActorClusterMetricsSnapshot {
            coordinated_writes_total: self.coordinated_writes_total.load(Ordering::Relaxed),
            coordinated_reads_total: self.coordinated_reads_total.load(Ordering::Relaxed),
            replica_syncs_applied_total: self.replica_syncs_applied_total.load(Ordering::Relaxed),
            replica_stale_syncs_ignored_total: self
                .replica_stale_syncs_ignored_total
                .load(Ordering::Relaxed),
            read_repairs_sent_total: self.read_repairs_sent_total.load(Ordering::Relaxed),
            locality_forwards_total: self.locality_forwards_total.load(Ordering::Relaxed),
            redirects_total: self.redirects_total.load(Ordering::Relaxed),
            quorum_writes_completed: self.quorum_writes_completed.load(Ordering::Relaxed),
            quorum_reads_completed: self.quorum_reads_completed.load(Ordering::Relaxed),
            quorum_timeouts_total: self.quorum_timeouts_total.load(Ordering::Relaxed),
            peer_announcements_total: self.peer_announcements_total.load(Ordering::Relaxed),
            peer_terminations_observed: self.peer_terminations_observed.load(Ordering::Relaxed),
            snapshots_exported_total: self.snapshots_exported_total.load(Ordering::Relaxed),
            snapshots_installed_total: self.snapshots_installed_total.load(Ordering::Relaxed),
            shard_passivations_total: self.shard_passivations_total.load(Ordering::Relaxed),
            shard_spawns_total: self.shard_spawns_total.load(Ordering::Relaxed),
            fast_path_writes_total: self.fast_path_writes_total.load(Ordering::Relaxed),
            local_lease_reads_total: self.local_lease_reads_total.load(Ordering::Relaxed),
            held_reads_total: self.held_reads_total.load(Ordering::Relaxed),
            shard_fences_total: self.shard_fences_total.load(Ordering::Relaxed),
            wal_appends_total: self.wal_appends_total.load(Ordering::Relaxed),
            wal_events_persisted_total: self.wal_events_persisted_total.load(Ordering::Relaxed),
            persistence_snapshots_saved_total: self
                .persistence_snapshots_saved_total
                .load(Ordering::Relaxed),
            persistence_recoveries_total: self.persistence_recoveries_total.load(Ordering::Relaxed),
        }
    }
}

/// Immutable point-in-time snapshot of [`ActorClusterMetrics`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActorClusterMetricsSnapshot {
    pub coordinated_writes_total: u64,
    pub coordinated_reads_total: u64,
    pub replica_syncs_applied_total: u64,
    pub replica_stale_syncs_ignored_total: u64,
    pub read_repairs_sent_total: u64,
    pub locality_forwards_total: u64,
    pub redirects_total: u64,
    pub quorum_writes_completed: u64,
    pub quorum_reads_completed: u64,
    pub quorum_timeouts_total: u64,
    pub peer_announcements_total: u64,
    pub peer_terminations_observed: u64,
    pub snapshots_exported_total: u64,
    pub snapshots_installed_total: u64,
    pub shard_passivations_total: u64,
    pub shard_spawns_total: u64,
    pub fast_path_writes_total: u64,
    pub local_lease_reads_total: u64,
    pub held_reads_total: u64,
    pub shard_fences_total: u64,
    pub wal_appends_total: u64,
    pub wal_events_persisted_total: u64,
    pub persistence_snapshots_saved_total: u64,
    pub persistence_recoveries_total: u64,
}

impl ActorClusterMetricsSnapshot {
    pub const SERIES_COUNT: usize = 24;

    pub fn series(&self) -> [(&'static str, u64); Self::SERIES_COUNT] {
        [
            ("coordinated_writes_total", self.coordinated_writes_total),
            ("coordinated_reads_total", self.coordinated_reads_total),
            (
                "replica_syncs_applied_total",
                self.replica_syncs_applied_total,
            ),
            (
                "replica_stale_syncs_ignored_total",
                self.replica_stale_syncs_ignored_total,
            ),
            ("read_repairs_sent_total", self.read_repairs_sent_total),
            ("locality_forwards_total", self.locality_forwards_total),
            ("redirects_total", self.redirects_total),
            ("quorum_writes_completed", self.quorum_writes_completed),
            ("quorum_reads_completed", self.quorum_reads_completed),
            ("quorum_timeouts_total", self.quorum_timeouts_total),
            ("peer_announcements_total", self.peer_announcements_total),
            (
                "peer_terminations_observed",
                self.peer_terminations_observed,
            ),
            ("snapshots_exported_total", self.snapshots_exported_total),
            ("snapshots_installed_total", self.snapshots_installed_total),
            ("shard_passivations_total", self.shard_passivations_total),
            ("shard_spawns_total", self.shard_spawns_total),
            ("fast_path_writes_total", self.fast_path_writes_total),
            ("local_lease_reads_total", self.local_lease_reads_total),
            ("held_reads_total", self.held_reads_total),
            ("shard_fences_total", self.shard_fences_total),
            ("wal_appends_total", self.wal_appends_total),
            (
                "wal_events_persisted_total",
                self.wal_events_persisted_total,
            ),
            (
                "persistence_snapshots_saved_total",
                self.persistence_snapshots_saved_total,
            ),
            (
                "persistence_recoveries_total",
                self.persistence_recoveries_total,
            ),
        ]
    }
}
