# Spec 0010 — Modular Single-Node / Cluster Isolation & `tellus` Actor Mode Requirements

- Status: Accepted
- Parent: [`specs/0001-homekv-v1/requirements.md`](../0001-homekv-v1/requirements.md)
- Related ADR: [`docs/adr/0005-tellus-actor-cluster-model.md`](../../docs/adr/0005-tellus-actor-cluster-model.md)

## 1. Purpose

HomeKV supports minimal embedded single-node builds and two selectable distributed architectures behind Cargo feature flags:

1. **`cluster-raft`** — traditional OpenRaft Multi-Raft + Raft Placement Catalog consistency-core mode.
2. **`cluster-actor`** — a **multi-AZ / multi-region Actor cluster mode** built on `tellus-rs` (`tellus 0.6.0`) using **topology-aware sharding** and **dual-mode replication**:
   - **Strong consistency (`Linearizable`)**: per-shard epoch-fenced single-writer primary actors (1-RTT contention-free writes) + **Bodega-style monotonic Roster Leases** (OSDI'26) for **0-RTT local linearizable reads** on leased replicas with dirty-key read holding.
   - **Tunable HLC LWW modes**: symmetric leaderless eventual/quorum replication for AP multi-region workloads.

## 2. Feature Isolation Requirements (`REQ-MOD-*`)

- **REQ-MOD-001 (Zero-dependency single-node build)** — `cargo build --no-default-features` (or `--features single-node`) compiles zero `openraft`, zero `tellus`, and zero `honey_bees` code.
- **REQ-MOD-002 (Independent distributed backends)** — `--features cluster-actor` includes `tellus` and excludes `openraft`; `--features cluster-raft` includes `openraft` and excludes `tellus`.
- **REQ-MOD-003 (Default backward compatibility)** — `default = ["cluster-raft", "cluster-actor", "gossip"]` preserves existing CI, binaries, and `symbolics` consensus boundary invariants.
- **REQ-MOD-004 (Cluster-neutral SPI boundary)** — `data_plane*`, `client`, and `single_node` depend only on `crate::cluster`, keeping `src/client.rs` DST-pure and `src/data_model.rs` a strict leaf (`imports = #{}`).

## 3. Multi-AZ / Multi-Region Actor Requirements (`REQ-ACT-*`)

- **REQ-ACT-001 (Topology-aware sharding)** — Every node models its cloud placement as `TopologyLocation { cloud_region, availability_zone }` (canonical `"<cloud_region>/<availability_zone>"` wire label). Under `ReplicaSpreadPolicy::RegionAndZoneSpread`, deterministic XXH3-64 rendezvous placement spreads each shard's `RF` replicas across distinct Cloud Regions first, then distinct Availability Zones, then remaining highest-scored nodes.
- **REQ-ACT-002 (Lazy `ShardReplicaActor`s)** — Each replica node hosts a lazy `ShardReplicaActor` under `tellus::Host<u16, ShardReplicaCommand, _>` owning `ShardData`, per-key `ReplicaStamp`s, and linearizable slot/lease metadata lock-free with `SupervisionStrategy::Restart` backoff and optional idle passivation (guarded against active fences, in-flight writes, held reads, and pending RPCs).
- **REQ-ACT-003 (HLC LWW entry convergence & tombstones)** — LWW mutations carry strictly monotonic `ReplicaStamp { hlc_ts_ms, origin_node_id, origin_seq }`. Replicas merge `ReplicateEntry` updates and `ShardReplicaSnapshot`s element-wise (Last-Write-Wins), retaining tombstone stamps on deletes so delayed stale writes/snapshots never resurrect deleted keys.
- **REQ-ACT-004 (Tunable LWW consistency & read repair)** —
  - LWW writes support `One`, `LocalQuorum` (local `cloud_region` majority with async WAN fanout), `Quorum`, and `All`, failing closed before mutating when live replicas cannot satisfy quorum.
  - LWW reads support `LocalOne`, `LocalQuorum`, and `Quorum` (`R + W > RF` visibility with `WriteConsistency::Quorum`), merging highest `ReplicaStamp` winner and issuing async **read repair** to lagging responders.
- **REQ-ACT-005 (Locality-aware forwarding & redirects)** — In `Linearizable` write mode, non-primary nodes forward via end-to-end `ReplyTo` (or emit `RouteRedirect`) to `primary_replica_for(shard_id)`. In `Linearizable` read mode and LWW modes, any replica handles requests locally; non-replica gateways forward/redirect to the **nearest replica** (`LocalNode` < `SameZone` < `SameRegion` < `RemoteRegion`).
- **REQ-ACT-006 (Death Watch membership & fenced failover)** — `tellus` ordered Death Watch (`context.watch` / `Incoming::Terminated`) removes failed nodes/AZs, advances `placement_epoch` monotonically via `observed_epoch`, and fails over shard primaries deterministically with monotonic fence ballots + guard waits (`T_backup_lease < T_primary_roster_guard <= T_primary_lease < T_majority_fence_guard`).
- **REQ-ACT-007 (Multi-process QUIC remoting & fixed-cardinality metrics)** — Supports in-process `ActorClusterMesh` and multi-process `tellus::cluster` QUIC remoting (`QuicTransport` mTLS or opt-in `InsecureDev`, receptionist key `"homekv.actor.cluster.v1"`, `Schema` + `Manifest`, `Bootstrap` / `FormNew` / `JoinSeeds`, graceful `cluster::leave()`), plus fixed-cardinality `ActorClusterMetricsSnapshot` (`SERIES_COUNT == 24`, including 4 persistence counters).
- **REQ-ACT-008 (Strong consistency with 0-RTT local reads & 1-RTT writes)** — Under `WriteConsistency::Linearizable` / `ReadConsistency::Linearizable { timeout, lease_scope }`:
  - Per-shard epoch-fenced primary actors serialize all writes (RMW, CAS, TTL, all 6 data types) in **1 parallel RTT** covering `majority_quorum(RF) ∪ active_leased_roster`, with zero dueling proposers and zero uncommitted dirty mutations in `ShardData`.
  - Demand-driven **Bodega Roster Leases** (`ReadLeaseScope::{AllReplicas, SameRegion}`) serve clean linearizable reads in **0 RTT** from leased primary/backup replicas with **zero wall-clock sync** and hold reads on dirty keys locally until `LinearizableSlotCommit` arrives.
  - Concurrent `Incr`s never lose or duplicate updates; concurrent `Set IfAbsent` / `Del IfVersion` allow strictly one winner; real-time version monotonicity holds across all AZs; `IdempotencyToken` outcomes replicate inline (`MAX_KEY_RECENT_TOKENS = 16`) and via shard-wide `DedupTable` across primary failover and disk reboot; minority partitions fail closed with `QuorumTimeout` after lease expiry.
- **REQ-ACT-009 (Durable WAL & snapshot recovery via `tellus::persistence`)** — `ShardReplicaActor` implements `tellus::EventSourced` backed by `InMemoryStore` or disk `ActorWalStore` (`--actor_data_dir`, `--actor_snapshot_interval`, `--actor_no_fsync`). Every fence promise, slot accept/commit, LWW mutation, and snapshot merge persists via durable-before-promise `Effect::persist(...).then(...)`. `ActorWalStore` uses XXH3-64-checksummed segmented WAL files (`wal_<seg:016x>.log`), atomic `meta.bin`, `snapshot.dat`, and `id.bin`, passes official `tellus::persistence_tests` contracts, cleans orphan `*.tmp` files, truncates only torn unacked tails on the newest active segment (R3), fails closed on sealed-segment torn tails or any corrupt/missing/truncated-acked artifact, seeds `touched_shards` on reboot, enforces full `L + DELTA` quiet guard on same-`node_id` restarts, and preserves shard-wide `DedupTable` across snapshots and WAL tail replay.
