# Spec 0010 — Tasks

- Status: Verified
- Requirements: [`requirements.md`](requirements.md)
- Design: [`design.md`](design.md)

1. Upgrade `rust-toolchain.toml` to `1.100.0`, bump `tokio` to `1.41.1`, and add `single-node`, `cluster-raft`, `cluster-actor`, and `gossip` Cargo feature flags. (`REQ-MOD-001`..`003`)
2. Introduce `src/cluster/` SPI and `src/single_node.rs`; decouple `data_plane*`, `client`, and `tests/m9_protocol_v2_wire.rs` without modifying the 14 Raft modules. (`REQ-MOD-003`..`004`)
3. Add pure leaf helper `ShardData::sync_entry_record` in `src/data_model.rs` (zero added imports). (`REQ-ACT-003`)
4. Refactor `src/cluster/actor/` around multi-AZ/multi-region topology-aware sharding (`sharding.rs`) and dual-mode replication (`replication.rs`, `shard_actor.rs`, `coordinator_actor.rs`, `messages.rs`, `transport.rs`, `node.rs`), removing `region_actor.rs` and `placement.rs`. (`REQ-ACT-001`..`007`)
5. Research recent distributed systems literature (VLDB'25 ALR, OSDI'26 *Bodega*, OSDI'26 *Jetpack*, ASPLOS'20 *Hermes*/CRAQ) and replace the initial leaderless CASPaxos draft with per-shard epoch-fenced single-writer primary actors + **Bodega monotonic Roster Leases** (`consensus.rs`, `sharding.rs`, `replication.rs`, `messages.rs`, `coordinator_actor.rs`, `shard_actor.rs`, `node.rs`; `SERIES_COUNT == 20`). (`REQ-ACT-006`, `REQ-ACT-008`)
6. Wire `src/bin/homekv.rs` CLI flags (`--actor_region`, `--actor_zone`, `--actor_failure_domain`, `--actor_write_consistency`, `--actor_read_consistency`, `--actor_read_lease_scope`, `--actor_rf`, `--actor_routing`). (`REQ-ACT-001`, `REQ-ACT-004`, `REQ-ACT-007`, `REQ-ACT-008`)
7. Add `tests/single_node_isolation.rs` and 12 multi-AZ / multi-region tests in `tests/actor_cluster.rs` (8 LWW/topology/passivation + 3 linearizability/Bodega/failover + 1 real two-process QUIC linearizable E2E). (`REQ-MOD-*`, `REQ-ACT-*`)
8. Update Spec 0010, ADR 0005, `README.md`, and `docs/architecture.md`, and run the full verification matrix.
9. Author and validate revision 3 Axiom `.axl` contracts (`symbolics/axl/actor_persistence_{defer,deny,allow}.axl`) prior to implementation, reviewed via the Claude Opus 5.5 gate. (`REQ-ACT-009`)
10. (`T1-actor-wal-snapshot-store`) Implement `src/cluster/actor/persistence.rs` (`ActorWalStore`, `MeteredStore`, `ShardWalEvent`, `ShardDurableSnapshot`, R3 newest-only torn-tail truncation, fail-closed corruption checks) and bump `ActorClusterMetricsSnapshot::SERIES_COUNT` from `20` to `24`. (`REQ-ACT-007`, `REQ-ACT-009`)
11. (`T2-event-sourced-shard-actor`) Upgrade `ShardReplicaActor` to `tellus::EventSourced` with durable-before-promise `Effect::persist(...).then(...)`, shard-wide `DedupTable` persistence, reboot-seeded `touched_shards`, and all 10 audit bug fixes (same-`node_id` restart guard, single `Instant::now()`, delayed read-lease pruning, `ceil_duration_ms`, full passivation guard, out-of-order commit gating, `FencePhase::Sealing`, `checked_add(1)` counters). (`REQ-ACT-006`, `REQ-ACT-008`, `REQ-ACT-009`)
12. (`T3-node-cli-and-axiom-gate`) Add CLI flags (`--actor_data_dir`, `--actor_snapshot_interval`, `--actor_no_fsync`), 3 persistence integration tests, Z3 `symbolics/formal/actor_leases.py` proofs (12 proofs, 2 witnesses, 4 mutants), 17th observation model `symbolics/models/actor_cluster.edn` + `symbolics/probes/actor_cluster.rs`, and pass `symbolics/run test` + `symbolics/run gate`. (`REQ-ACT-007`..`009`)
