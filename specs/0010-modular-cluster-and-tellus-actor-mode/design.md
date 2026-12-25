# Spec 0010 — Modular Single-Node / Cluster Isolation & `tellus` Actor Mode Design

- Status: Accepted
- Requirements: [`requirements.md`](requirements.md)

## 1. Module & Feature Flag Architecture

```text
Cargo features:
  default       = ["cluster-raft", "cluster-actor", "gossip"]
  single-node   = []                  # alias for --no-default-features
  cluster-raft  = ["dep:openraft"]    # OpenRaft Multi-Raft + Placement
  cluster-actor = ["dep:tellus"]      # Multi-AZ/Region tellus 0.6.0 Actor cluster
  gossip        = []                  # legacy honey_bees UDP gossip
```

Single-node core (`common`, `data_model`, `storage`, `data_plane`, `data_plane_runtime`, `data_plane_adapter`, `single_node`, `client`) depends only on `src/cluster/` (`ShardRouteJudge`, `ClusterIngressNode`, `RouteRedirect`, `RouteDecision`, `PlacementEpoch`, `ClusterNodeId`, `ClusterBackendKind`). `src/data_model.rs` adds only the pure leaf method `ShardData::sync_entry_record` (zero imports).

## 2. Actor Cluster Architecture (`src/cluster/actor/`)

No Akka `"Region"` naming is used in the cluster code, avoiding collision with cloud geographical Regions. The cluster is **decentralized across nodes** (1,024 shards spread uniformly via XXH3-64 rendezvous hashing) while using **single-writer primary ownership per shard** for strong consistency with low latency (aligned with Orleans/Akka/Pekko, OSDI'26 *Bodega*, and OSDI'26 *Jetpack*).

```text
ActorSystem<ClusterWireMessage>
  └── ClusterNodeActor (root; Manifest = "homekv.actor.cluster.v1")
        ├── TopologyLocation { cloud_region, availability_zone }
        ├── ShardPlacementTable (XXH3-64, RegionAndZoneSpread, primary_replica_for)
        ├── watches peer ClusterNodeActor refs (tellus context.watch)
        └── ShardHost (tellus::Host<u16, ShardReplicaCommand, _>)
              ├── ShardReplicaActor(shard_0)  [ShardData + LWW + Fence/Bodega Lease]
              ├── ShardReplicaActor(shard_k)  [SupervisionStrategy::Restart(5)]
              └── ...                         [lazy spawn; idle-guarded passivation]
```

### Module Breakdown
- [`sharding.rs`](../../src/cluster/actor/sharding.rs): `TopologyLocation`, `LocalityTier`, `ReplicaSpreadPolicy`, `ActorMemberInfo`, and `ShardPlacementTable` (3-pass spread: distinct `cloud_region` -> distinct `(cloud_region, availability_zone)` -> highest score; `primary_replica_for` returns `replicas_for(shard)[0]`).
- [`consensus.rs`](../../src/cluster/actor/consensus.rs): `Ballot`, `SlotId`, `CommittedTokenRecord`, `CommittedKeyState` (`MAX_KEY_RECENT_TOKENS = 16`), `LinearizableKeyState`, `LinearizableKeySnapshot`, `merge_fence_snapshots`, `eval_command_on_key_state`, `majority_quorum`, and drift-safe monotonic Bodega lease helpers (`DEFAULT_LEASE_DURATION = 120ms`, `DEFAULT_CLOCK_DRIFT_GUARD = 15ms`).
- [`replication.rs`](../../src/cluster/actor/replication.rs): `ReplicaStamp`, `ReadLeaseScope::{AllReplicas, SameRegion}`, `WriteConsistency::{One, LocalQuorum, Quorum, All, Linearizable}`, `ReadConsistency::{LocalOne, LocalQuorum, Quorum, Linearizable}`, `ReplicationConfig::{linearizable, linearizable_local_region_leases}`, quorum calculators, and `ShardReplicaSnapshot` (including `fence_ballot`, `committed_seq`, `linearizable_keys`).
- [`persistence.rs`](../../src/cluster/actor/persistence.rs): `ActorWalStore` implementing `tellus::{EventStore, SnapshotStore}` with `id.bin` (`HKVAID01`), segmented `wal_<seg:016x>.log` (`HKVAWL01`), atomic `meta.bin` (`HKVAMT01`), atomic `snapshot.dat` (`HKVASN01`), R3 newest-only torn-tail truncation + fsync, fail-closed sealed/acked/CRC/snapshot-head checks, orphan `*.tmp` cleanup, `compact_before_snapshot`, `MeteredStore`, `ShardWalEvent`, `ShardDurableSnapshot`, and `persisted_shards_for_node`.
- [`shard_actor.rs`](../../src/cluster/actor/shard_actor.rs): `ShardReplicaActor` implementing `tellus::EventSourced` with pure `ShardDurableState` (including shard-wide `DedupTable` in `ShardReplicaSnapshot`), `Arc<Mutex<ShardEphemeralRuntime>>`, durable-before-promise `Effect::persist(...).then(...)`, `FencePhase::Sealing` (`SlotId { fence, seq: 0 }`), `DrainReadyPrimaryWork`, full `is_idle_for_passivation` guard, and `checked_add(1)` counters across both:
  - **Fenced Primary + Bodega Roster Leases (`Linearizable`)**: epoch-fenced ownership (`ShardFenceReq` + `ceil_duration_ms` `guard_wait_ms` + post-recovery `L + DELTA` self-guard), 1-RTT primary writes covering `majority_quorum(RF) ∪ active_leased_roster`, dirty-key marking with in-place Read-Hold (single `Instant::now()` capture; same-fence delayed reply pruning only `seq <= committed_seq`), 0-RTT local linearizable reads (requiring `out_of_order_committed.is_empty()`), 1-RTT `PrimaryReadAndLease` fallback, 1-RTT `PrimaryLeaseRenew`, and timer-driven expiry of crashed backup `roster_guards`.
  - **Tunable HLC LWW modes**: lock-free local coordination, `apply_lww_entry` with delete tombstones, non-blocking `Timed` deadline sweeps, and automatic async read repair.
- [`coordinator_actor.rs`](../../src/cluster/actor/coordinator_actor.rs): `ClusterNodeActor` handling membership, Death Watch failover, monotonic `observed_epoch` convergence, reboot-seeded `touched_shards` (from `ActorWalStore::persisted_shards_for_node` and `PrimaryLeaseRenew`), primary write routing (`Linearizable`), local replica read dispatch, nearest-replica gateway forwarding/redirects, and routing of `ShardFenceReq` / `PrimaryLeaseRenew` / `LinearizableSlotAccept` / `LinearizableSlotCommit` / `PrimaryReadAndLease`.
- [`messages.rs`](../../src/cluster/actor/messages.rs): `ClusterWireMessage` (`Schema` + `Manifest`), `ClusterWireReply`, `ShardFenceReplyWire`, `LeaseRenewReplyWire`, `SlotAcceptReplyWire`, `PrimaryReadLeaseReplyWire`, `ReplicaAckWire`, `ReplicaEntryReadWire`, `ActorRoutingPolicy`, `ActorNodeError::Persistence`, and 24-series `ActorClusterMetricsSnapshot` (adding `wal_appends_total`, `wal_events_persisted_total`, `persistence_snapshots_saved_total`, `persistence_recoveries_total`).
- [`transport.rs`](../../src/cluster/actor/transport.rs): `TellusQuicCluster` (`QuicTransport` mTLS or opt-in `InsecureDev`, `ActorFormationMode::{Bootstrap, FormNew, JoinSeeds}`, receptionist discovery under `"homekv.actor.cluster.v1"`).
- [`node.rs`](../../src/cluster/actor/node.rs): `ActorClusterNode`, `ActorClusterMesh`, and `ActorDataPlaneHandler` (wiring `ActorPersistenceConfig`, `MeteredStore`, `Persistence`, `spawn_event_sourced_with_config`, `wal_stats()`, `persisted_shards()`, Compact Data Plane v1+v2, `ShardRouteJudge`, and `ClusterIngressNode`).
