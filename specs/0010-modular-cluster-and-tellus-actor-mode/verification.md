# Spec 0010 — Verification Matrix

- Status: Verified
- Requirements: [`requirements.md`](requirements.md)

| Requirement | Verification Evidence |
| --- | --- |
| `REQ-MOD-001` | `cargo tree --locked --no-default-features` (zero `openraft`/`tellus`), `cargo test --locked --no-default-features --no-fail-fast`, `tests/single_node_isolation.rs` |
| `REQ-MOD-002` | `cargo tree --locked --no-default-features --features cluster-actor` (zero `openraft`, has `tellus v0.6.0`), `cargo tree --locked --no-default-features --features cluster-raft` (zero `tellus`, has `openraft v0.9.25`) |
| `REQ-MOD-003` | `cargo test --locked --no-fail-fast`, `symbolics/probes/structure` (`data_model` strict leaf `#{}` + all 15 component boundaries), `hkvmem` smoke check |
| `REQ-MOD-004` | `cargo clippy --locked --no-default-features --all-targets`, `tests/m9_client_core.rs` source purity audit, `src/data_plane_adapter.rs::custom_route_judge_works_without_cluster_raft` |
| `REQ-ACT-001` | `tests/actor_cluster.rs::multi_region_and_multi_az_spread_placement_and_locality_hints` |
| `REQ-ACT-002` | `tests/actor_cluster.rs::leaderless_symmetric_peers_coordinate_locally_with_zero_forwards`, `tests/actor_cluster.rs::tellus_host_passivation_and_fixed_metrics_cardinality` |
| `REQ-ACT-003` | `tests/actor_cluster.rs::lww_out_of_order_convergence_tombstones_and_automatic_read_repair`, `tests/actor_cluster.rs::dynamic_node_join_converges_epoch_and_merges_lww_snapshots` |
| `REQ-ACT-004` | `tests/actor_cluster.rs::multi_region_local_quorum_commits_locally_and_replicates_async_to_remote_region`, `tests/actor_cluster.rs::lww_out_of_order_convergence_tombstones_and_automatic_read_repair` |
| `REQ-ACT-005` | `tests/actor_cluster.rs::non_replica_gateway_forwards_to_same_region_replica_or_redirects`, `tests/actor_cluster.rs::linearizable_0rtt_bodega_roster_lease_local_reads_anywhere_and_1rtt_primary_writes` |
| `REQ-ACT-006` | `tests/actor_cluster.rs::az_outage_death_watch_survives_with_zero_election_and_quorum_reads`, `tests/actor_cluster.rs::linearizable_multi_region_regional_leases_epoch_fenced_failover_and_idempotent_retry` |
| `REQ-ACT-007` | `tests/actor_cluster.rs::real_two_process_multi_az_tellus_quic_leaderless_e2e` (linearizable 2-process QUIC), `tests/actor_cluster.rs::tellus_host_passivation_and_fixed_metrics_cardinality` (`SERIES_COUNT == 24`) |
| `REQ-ACT-008` | `src/cluster/actor/consensus.rs::tests` (4 unit tests), `tests/actor_cluster.rs::linearizable_0rtt_bodega_roster_lease_local_reads_anywhere_and_1rtt_primary_writes`, `tests/actor_cluster.rs::linearizable_concurrent_multi_az_rmw_counter_cas_lock_and_realtime_order`, `tests/actor_cluster.rs::linearizable_multi_region_regional_leases_epoch_fenced_failover_and_idempotent_retry`, `tests/actor_cluster.rs::real_two_process_multi_az_tellus_quic_leaderless_e2e` |
| `REQ-ACT-009` | `symbolics/axl/actor_persistence_{defer,deny,allow}.axl`, `src/cluster/actor/persistence.rs::tests` (2 tests), `tests/actor_cluster.rs::actor_wal_store_satisfies_official_tellus_persistence_contracts`, `tests/actor_cluster.rs::actor_disk_persistence_full_cluster_reboot_snapshot_tail_and_dedup_recovery`, `tests/actor_cluster.rs::same_node_crash_reboot_enforces_full_quiet_guard_and_corrupt_disk_fails_closed`, `symbolics/formal/actor_leases.py` (Z3 4.13.3: 52 proofs, 5 witnesses, 10 mutants), `symbolics/models/actor_cluster.edn` + `symbolics/probes/actor_cluster.rs` (`symbolics/run gate`) |
