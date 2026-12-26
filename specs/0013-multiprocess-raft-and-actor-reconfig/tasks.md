# Spec 0013 — Tasks

- Status: Verified (2026-12-26; Wave 2 `.axl` review performed by `gemini-flash-worker-agy` per `#123` due to `claude-opus-5-5-high` third-party quota exhaustion — Claude Opus 5.5 review checkbox below remains honestly unchecked)
- Requirements: [`requirements.md`](requirements.md)
- Design: [`design.md`](design.md)
- Verification: [`verification.md`](verification.md)

Implementation follows the exact 3-task DAG declared in `defconsensus-v1-harness` (`symbolics/axl/consensus_v1_{defer,deny,allow}.axl`), where `T1` and `T2` execute in parallel and converge into `T3`:

```text
T1-raft-multiprocess-wire-transport ──┐
                                      ├── T3-multiprocess-and-reconfig-axiom-gate
T2-actor-joint-quorum-reconfig-and-z3 ┘
```

## Pre-Implementation Gate (Wave 1 Docs & `.axl` -> Claude Opus 5.5 Review)

- [x] Author Spec 0013 normative docs (`requirements.md`, `design.md`, `tasks.md`, `verification.md`) in `Status: Review`.
- [x] Author and machine-validate `symbolics/axl/consensus_v1_{defer,deny,allow}.axl` with byte-for-byte identical `defconsensus-v1-harness` macro (`43,782` bytes, SHA-256 `bab5d4c7ee1ccc023e062b34a38f83dcadbf12b417a5960cb1934bc2abc16ea2`), 4 required observations, 4 violation predicates, 38 pairwise `:duplicate-conflicting-id` rules, 4 fault-matrix cells, and 3-task DAG.
- [ ] **Claude Opus 5.5 Review Gate**: `.axl` models and Spec 0013 docs reviewed and approved by **Claude Opus 5.5** before any Rust, Cargo, `symbolics/formal/`, CI, or implementation edits begin. *(Left honestly unchecked: Wave 2 review in `#123` was performed by `gemini-flash-worker-agy` due to `claude-opus-5-5-high` third-party quota exhaustion.)*

## Implementation DAG (`{T1, T2}` -> `T3`)

### 1. `T1-raft-multiprocess-wire-transport` (`depends-on: []`)
- **Requirements**: `REQ-C1-001`, `REQ-C1-002`, `REQ-C1-003`
- **Scope**: `src/cluster/raft_wire.rs`, `src/cluster/mod.rs`, `src/bin/homekv.rs`
- **Obligations**: `ob-raft-wire-rpc-safe`
- **Deliverables**:
  - Implement framed binary TCP peer transport (`MAGIC = 0x484B_5257` `"HKRW"`, `VERSION = 1`), header `(cluster_id: [u8; 16], group_id: GroupId, source_node_id: RaftNodeId, target_node_id: RaftNodeId, request_id: u64, kind: GroupRpcKind, payload_len: u32)`.
  - Implement pooled `TCP_NODELAY` connections, pre-alloc frame caps (`max_rpc_frame_bytes <= 4_194_304`, `max_snapshot_frame_bytes <= 16_777_216`), `cluster_id` + `node_id` checks before decode, explicit connect/IO timeouts, drop-cancellation safety, and `SharedPeerTransport` global/peer/group/snapshot-byte admission.
  - Implement `TcpRaftNetworkFactory`, `RemotePeerRaftRpcHandler`, and `MultiProcessRaftNode` (hosting 1 `local_node_id` with disk `HomeKvRaftLogStore` + `HomeKvStateMachine` for `GroupId(0)` catalog + shard groups, inbound TCP RPC server, `LiveMembershipOperator` + `MovementDriver`, `PlacementNodeDataPlaneHandler`).
  - Add CLI flags `--raft_node_id`, `--raft_peer_bind`, `--raft_peers`, `--raft_data_peers` in `src/bin/homekv.rs` and gate `ValidatedActorPersistence`, `ValidatedActorCliOptions`, and `validate_actor_cli_options` with `#[cfg(any(feature = "cluster-actor", test))]` to silence the 3 non-actor `dead_code` warnings.
- **Done when**: All 3 RPC kinds (`:append-entries`, `:vote`, `:install-snapshot`) pass frame-cap, forged-header, admission-saturation, and 3-OS-process failover/snapshot catch-up tests; zero edits to the 17 protected modules.

### 2. `T2-actor-joint-quorum-reconfig-and-z3` (`depends-on: []`)
- **Requirements**: `REQ-C1-004`, `REQ-C1-005`, `REQ-C1-006`
- **Scope**: `src/cluster/actor/consensus.rs`, `src/cluster/actor/messages.rs`, `src/cluster/actor/sharding.rs`, `src/cluster/actor/shard_actor.rs`, `src/cluster/actor/coordinator_actor.rs`, `src/cluster/actor/node.rs`, `src/cluster/sim/actor_cluster.rs`, `symbolics/formal/actor_leases.axl`, `symbolics/formal/obligations.edn`, `symbolics/formal/gate.lisp`, `symbolics/formal/README.md`
- **Obligations**: `ob-actor-joint-reconfig-safe`, `ob-formal-z3-extension-valid`
- **Deliverables**:
  - Implement `ShardReconfigState` (`Stable { epoch, voters }` -> `Joint { epoch, old_voters, new_voters }` -> `Stable { epoch, voters }`), enforcing `maj(C_old) && maj(C_new)` + `active_leased_roster` across `C_old ∪ C_new` for `ShardFenceReq`/`LinearizableSlotAccept` during `Joint`.
  - Enforce unacked old Bodega lease guard wait `ceil(L + DELTA)`, snapshot+WAL catch-up to `C_new \ C_old` reaching `committed_seq` before `FinalizeReconfig { epoch }`, and `ActorClusterNode::drain_and_handoff()` / `transfer_shard_primary(shard_id, target_node_id)`.
  - Extend `symbolics/formal/actor_leases.axl` from `18` to `23` obligations (`+3` proofs: `actor-joint-quorum-intersection`, `actor-joint-fence-handover`, `actor-joint-bodega-read-safe`; `+1` witness: `actor-joint-reconfig-reachable`; `+1` mutant: `bad-actor-direct-switch-no-joint`), updating `obligations.edn`, `gate.lisp`, and `README.md` to `55` proofs + `6` witnesses + `11` mutants = `72` on Z3 `4.13.3`.
  - Extend `src/cluster/sim/actor_cluster.rs` with `N=5, RF=3` joint-quorum reconfig simulation and `:skip-joint-quorum-on-reconfig` negative mutation caught within `<= 32` seeds.
- **Done when**: All 3 transitions (`:expand-join-3-to-5`, `:replace-voter-disjoint-maj`, `:controlled-drain-handoff`) pass with zero split-brain and zero stale 0-RTT Bodega reads, VOPR catches `:skip-joint-quorum-on-reconfig` in `<= 32` seeds, Z3 `72/72` passes on `4.13.3`, and `ActorClusterMetricsSnapshot::SERIES_COUNT == 24` is preserved.

### 3. `T3-multiprocess-and-reconfig-axiom-gate` (`depends-on: ["T1-raft-multiprocess-wire-transport", "T2-actor-joint-quorum-reconfig-and-z3"]`)
- **Requirements**: `REQ-C1-007`
- **Scope**: `tests/v100_consensus_wire_and_reconfig.rs`, `symbolics/models/cluster_v1_consensus.axl`, `symbolics/probes/cluster_v1_consensus.rs`, `symbolics/models.lisp`, `symbolics/probe`, `symbolics/README.md`, `symbolics/tests/relation_test.lisp`, `specs/0013-multiprocess-raft-and-actor-reconfig/`
- **Obligations**: `ob-protected-boundary-untouched`, `ob-consensus-v1-verification-complete`, `fm-consensus-v1-0..3`
- **Deliverables**:
  - Author `tests/v100_consensus_wire_and_reconfig.rs` verifying multi-process Raft wire transport and Actor joint-quorum reconfiguration end to end.
  - Author the 21st Axiom bounded model `symbolics/models/cluster_v1_consensus.axl` + probe `symbolics/probes/cluster_v1_consensus.rs`, wiring `symbolics/{models.lisp,probe,README.md}` and `symbolics/tests/relation_test.lisp`.
  - Run full gates: `72/72` Z3 on `4.13.3`, `21/21` bounded models `:allow`, detached `origin/main` base-controller gate (`20/20` `:allow` + `67/67` base Z3), and `axiom agent-gate` on `consensus_v1_allow.axl` populated from real test/probe digests.
  - Confirm `0` diff bytes on all 17 protected Rust modules, `ActorClusterMetricsSnapshot::SERIES_COUNT == 24`, and all 4 pinned `requirements.md` blobs.
- **Done when**: All integration tests, dual-controller gates, and `axiom agent-gate` exit `0`, and Spec 0013 advances to `Status: Verified`.
