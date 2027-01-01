//! Multi-AZ / multi-region Actor cluster mode built on `tellus-rs`.
//!
//! Built on two orthogonal distributed primitives:
//! 1. **Topology-aware Sharding** ([`sharding`]): decentralized XXH3-64
//!    rendezvous placement spreading replicas across distinct Cloud Regions and
//!    Availability Zones (`(cloud_region, availability_zone)`), with locality
//!    ordering (`LocalNode` < `SameZone` < `SameRegion` < `RemoteRegion`).
//! 2. **Dual-mode Replication** ([`replication`], [`consensus`], [`shard_actor`]):
//!    - **Strong consistency (`Linearizable`)**: per-shard epoch-fenced
//!      single-writer primary actors (1-RTT contention-free writes, zero
//!      dueling proposers) + **Bodega-style monotonic Roster Leases** (OSDI'26)
//!      enabling **0-RTT local linearizable reads** on leased replicas with
//!      in-place read-holding on dirty keys and zero wall-clock sync.
//!    - **Tunable HLC LWW modes**: symmetric leaderless `One` / `LocalQuorum` /
//!      `Quorum` / `All` writes and `LocalOne` / `LocalQuorum` / `Quorum` reads
//!      with automatic **read repair**.

pub mod consensus;
pub mod coordinator_actor;
pub mod messages;
pub mod node;
pub mod persistence;
pub mod replication;
pub mod shard_actor;
pub mod sharding;
pub use crate::cluster::sim;
pub mod transport;
pub mod wal_inspect;

pub use consensus::{
    majority_quorum, Ballot, CommittedKeyState, CommittedTokenRecord, LinearizableKeySnapshot,
    SlotId,
};
pub use coordinator_actor::{
    allocate_eventual_memory_shards, AsyncReplicationBatcher, EventualMemoryShard,
    LinearizableReplBatcher, NodeShardDirectory, StrongReplHub, TouchedShardBitmap,
    ASYNC_REPLICATION_BATCH_FLUSH_INTERVAL, ASYNC_REPLICATION_BATCH_MAX_ENTRIES,
    LINEARIZABLE_REPL_BATCH_FLUSH_WINDOW, LINEARIZABLE_REPL_BATCH_MAX_ENTRIES,
};
pub use messages::{
    ActorClusterMetrics, ActorClusterMetricsSnapshot, ActorNodeError, ActorRoutingPolicy,
    BatchedReplicaEntryWire, ClusterWireMessage, ClusterWireReply, LeaseRenewReplyWire,
    PrimaryReadLeaseReplyWire, ReplicaAckWire, ReplicaEntryReadWire, ShardFenceReplyWire,
    ShardOutcome, SlotAcceptReplyWire, CLUSTER_ACTOR_RECEPTIONIST_KEY,
};
pub use node::{
    ActorClusterMesh, ActorClusterNode, ActorDataPlaneHandler, ActorDataPlaneServerHandle,
    ActorNodeConfig,
};
pub use persistence::{
    shard_persistence_id, ActorCheckpointEngine, ActorPersistenceConfig, ActorPersistenceError,
    ActorWalConfig, ActorWalLayout, ActorWalStatsSnapshot, ActorWalStore, EphemeralMemoryStore,
    MeteredStore, ShardDurableSnapshot, ShardWalEvent, SHARD_PERSISTENCE_ENTITY_TYPE,
};
pub use replication::{
    read_quorum_target, write_quorum_target, ReadConsistency, ReadLeaseScope, ReplicaStamp,
    ReplicationConfig, ShardReplicaSnapshot, WriteConsistency,
};
pub use shard_actor::{
    allocate_direct_shard_table, allocate_shard_read_views, allocate_strong_memory_shard_table,
    DirectShardTable, MemoryShardReplicaActor, PrimaryWriteCoalescer, ShardReadFastView,
    StrongMemoryShardCell, StrongMemoryShardTable,
};
pub use sharding::{
    ActorMemberInfo, LocalityTier, ReplicaSpreadPolicy, ShardPlacementTable, TopologyLocation,
};
pub use transport::{
    ActorFormationMode, ActorQuicRemotingConfig, ActorQuicTlsMode, TellusQuicCluster,
};
pub use wal_inspect::{
    inspect_actor_stream_dir, inspect_actor_wal_dir, looks_like_actor_wal_dir,
    ActorWalIdentitySummary, ActorWalInspectionReport, ActorWalMetaSummary,
    ActorWalSegmentChecksumStatus, ActorWalSegmentReport, ActorWalSnapshotSummary,
    ActorWalStreamReport, ActorWalVerifyStatus,
};
