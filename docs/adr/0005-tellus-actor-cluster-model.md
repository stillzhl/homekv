# ADR 0005 — Modular Feature Flags, Per-Shard Fenced Primary Actors & Bodega Roster Leases

- Status: Accepted (revised 2026-12-24 after distributed-systems literature review)
- Date: 2026-12-24
- Related: [`ADR 0002`](0002-openraft-consensus.md), [`Spec 0010`](../../specs/0010-modular-cluster-and-tellus-actor-mode/requirements.md)

## Context

HomeKV's M3–M9 distributed architecture uses OpenRaft (`cluster-raft`) with per-shard Raft leaders, fsync-bound WAL quorums, and a Raft-replicated placement catalog. That gives strong linearizability and formal safety proofs, while incurring disk-WAL and leader-election overhead.

An earlier iteration of `cluster-actor` assumed that "Actor mode" should be **purely leaderless multi-writer** at the shard level. Re-evaluating that assumption against Actor model fundamentals and recent distributed-systems papers revealed an important correction:

1. **Actor model fundamentals** (Hewitt; Microsoft Orleans Virtual Actors; Akka/Pekko Cluster Sharding; `tellus-rs`): an Actor cluster is **decentralized across nodes** (1,024 shards spread evenly via deterministic XXH3-64 rendezvous hashing with no single master bottleneck), but each **shard/entity actor is a single-writer owner** whose mailbox serializes updates lock-free. Multi-writer mutation on the same key fights the Actor abstraction and reintroduces distributed write-write contention.
2. **Recent distributed systems literature (2020–2026)**:
   - **Giortamis et al. (VLDB 2025, *Local Reads and Linearizable Asynchronous Replication*)** & **Hu, Arpaci-Dusseau & Arpaci-Dusseau (OSDI 2026, *Bodega: Localized Linearizable Reads at Anywhere Anytime via Roster Leases*)**: prove that in crash-tolerant pure leaderless protocols (EPaxos, Tempo, CASPaxos, Gryff), **0-RTT local linearizable reads are impossible** (every read costs ≥1 quorum RTT, 2 RTTs under write interference) and concurrent hot-key writes suffer 2–4+ RTT contention spikes.
   - **Tang et al. (OSDI 2026, *Jetpack: Consensus Made Generally Fast*)**: proves 1-RTT fast paths require strict monotonic fence ballots across view/ownership changes ("the view-change hazard") so pre-failover promises cannot violate linearizability.
   - **Bodega (OSDI 2026)** & **CRAQ / Hermes (ASPLOS 2020)**: show how to combine **0-RTT local linearizable reads at any leased replica** with **1-RTT contention-free writes** via drift-safe monotonic **Roster Leases** and in-place read-holding on dirty keys.

## Decision

1. **Cargo feature-flag isolation** (`default = ["cluster-raft", "cluster-actor", "gossip"]`, `single-node`, `cluster-raft`, `cluster-actor`, `gossip`) behind the cluster-neutral `src/cluster/` SPI.
2. **Dual-mode multi-AZ / multi-region Actor cluster (`src/cluster/actor/`)**:
   - **Topology-aware sharding (`sharding.rs`)**: decentralized XXH3-64 rendezvous placement with `RegionAndZoneSpread` (distinct Cloud Regions first -> distinct AZs -> score) and locality-ordered routing (`LocalNode` < `SameZone` < `SameRegion` < `RemoteRegion`).
   - **Strong consistency (`Linearizable`, `consensus.rs`, `shard_actor.rs`)**:
     - Each shard's highest-ranked live replica (`primary_replica_for(shard_id)`) acts as its **epoch-fenced single-writer primary actor**, serializing RMW/CAS lock-free in **1 parallel RTT** covering `majority_quorum(RF) ∪ active_leased_roster` (zero Phase-1 `Prepare`, zero dueling proposers).
     - Strict monotonic fence ballots (`Ballot { round, node_id }`) + grantor guard windows (`DEFAULT_LEASE_DURATION = 120ms`, `DEFAULT_CLOCK_DRIFT_GUARD = 15ms`) prevent split-brain across ownership changes with **zero wall-clock synchronization** (`T_backup_lease < T_primary_roster_guard <= T_primary_lease < T_majority_fence_guard`).
     - Demand-driven **Bodega Roster Leases** (`ReadLeaseScope::{AllReplicas, SameRegion}`) let leased primary and backup replicas serve clean linearizable reads in **0 RTT**, hold reads on dirty keys locally until `LinearizableSlotCommit` lands (**Read-Hold**), and fall back to 1-RTT primary read-and-lease refresh on cold/expired leases or WAN replicas under `SameRegion`.
     - Inline `recent_tokens` (`MAX_KEY_RECENT_TOKENS = 16`) + `ShardData::dedup` replicate `IdempotencyToken` outcomes across primary failover.
   - **Tunable HLC LWW modes (`replication.rs`)**: symmetric leaderless `WriteConsistency::{One, LocalQuorum, Quorum, All}` and `ReadConsistency::{LocalOne, LocalQuorum, Quorum}` with automatic async read repair remain available for eventual/AP multi-region workloads.
   - **Zero-election membership updates**: `tellus` ordered Death Watch (`context.watch` / `Incoming::Terminated`) updates `placement_epoch` monotonically and triggers deterministic primary failover (plus `guard_wait_ms` fencing when switching owners).

## Trade-offs: `cluster-raft` vs `cluster-actor`

| Dimension | `cluster-raft` (OpenRaft Multi-Raft) | `cluster-actor` (`Linearizable` + Bodega) | `cluster-actor` (LWW Modes) |
| --- | --- | --- | --- |
| Cluster topology | Decentralized shards + Raft catalog | Decentralized shards (no master) | Decentralized shards (no master) |
| Shard write owner | Per-shard Raft leader | Per-shard epoch-fenced primary actor | Any replica (leaderless) |
| Write latency | 1 RTT + fsync WAL quorum | 1 parallel RTT (in-memory, zero Prepare) | 0 (`One`) / 1 local-AZ (`LocalQuorum`) / 1 RTT |
| Read latency | Leader ReadIndex / Raft lease | **0 RTT** on any leased replica (dirty read-hold) | 0 (`LocalOne`) / 1 RTT + read repair |
| Consistency | Linearizable (formal proofs) | Linearizable (epoch-fenced + monotonic leases) | Eventual / HLC LWW + tombstones |
| Contention | Single leader (no dueling) | Single primary actor (no dueling) | Lost RMW / split-brain CAS possible |
| Multi-region tuning | Fixed Raft majority | `ReadLeaseScope::SameRegion` avoids WAN write acks | `LocalQuorum` commits inside local region |
| Durability | Checksummed WAL + Snapshot v2 | `tellus::persistence` (`ActorWalStore` segmented WAL + atomic `meta.bin`/`snapshot.dat`, R3 newest-only torn tail, shard-wide `DedupTable`) | `tellus::persistence` (`ActorWalStore` + LWW snapshot handoff) |
| Verification | `symbolics` / Axiom + Nomos | Z3 `actor_leases.py` (12 proofs, 2 witnesses, 4 mutants) + `homekv/actor-cluster-persistence` + `.axl` + QUIC tests | Multi-AZ/region, LWW, read-repair, persistence, QUIC tests |

## Consequences

- Callers pick single-node, disk-durable consensus-core Raft, or low-latency Actor mode (either `Linearizable` with 0-RTT Bodega Roster Leases or tunable LWW) at compile/runtime and share Compact Data Plane v2 + `HomeKvClient`.
- Upgrading to `tellus 0.6.0` requires Rust `1.100.0` (`rust-toolchain.toml`) and `tokio >= 1.41.1`.
