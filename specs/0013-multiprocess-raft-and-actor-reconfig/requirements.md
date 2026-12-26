# Spec 0013 — Multi-Process OpenRaft Wire Transport & Actor Joint-Quorum Reconfiguration Requirements

- Status: Review
- Parent: [`specs/0001-homekv-v1/requirements.md`](../0001-homekv-v1/requirements.md), [`specs/0005-three-node-openraft/requirements.md`](../0005-three-node-openraft/requirements.md), [`specs/0006-multi-raft-placement/requirements.md`](../0006-multi-raft-placement/requirements.md), [`specs/0010-modular-cluster-and-tellus-actor-mode/requirements.md`](../0010-modular-cluster-and-tellus-actor-mode/requirements.md), [`specs/0011-vopr-failure-simulation/requirements.md`](../0011-vopr-failure-simulation/requirements.md), [`specs/0012-v040-release-hardening/requirements.md`](../0012-v040-release-hardening/requirements.md)
- Base commit: `8f3cd5b7470568a52781f0ad7f958c06aefe4058` (`origin/main`, merged PR #145, tagged `v0.4.0`)
- Pre-implementation `.axl` contracts: `symbolics/axl/consensus_v1_{defer,deny,allow}.axl`

## 1. Purpose

Following the `v0.4.0` release (Spec 0012), two core distributed-consensus capabilities remain single-process or static-membership bounded:

1. **Multi-Raft (`cluster-raft`)** currently hosts all Raft node identities inside one process over an in-process transport (`PlacementNode`). Production multi-host deployment requires a real framed binary TCP peer transport reusing `SharedPeerTransport` admission bounds so each OS process hosts a single `local_node_id` while participating in real multi-process consensus, failover, and snapshot catch-up.
2. **Actor mode (`cluster-actor`)** currently computes topology-aware replica placement via rendezvous hashing (`ShardPlacementTable`) without an explicit joint-consensus reconfiguration phase. When `N > RF` (e.g., `N=5, RF=3`) and membership changes replace voters across disjoint majorities, safety requires a formal `Stable -> Joint(C_old, C_new) -> Stable` transition enforcing dual-quorum intersection, unacked Bodega lease guards, learner catch-up barriers, and controlled primary drain/handoff — backed by Z3 formal proofs and VOPR negative-control simulation.

This specification defines normative Checkpoint 1 (`REQ-C1-*`) requirements for both capabilities and their Gate-0/bounded Axiom verification suite without modifying any previously verified consensus, routing, storage, or requirement boundary.

## 2. Immutable Guardrails

Spec 0013 MUST produce **zero bytes of diff** against `origin/main` (`8f3cd5b7470568a52781f0ad7f958c06aefe4058`) for:

1. **17 protected Rust modules**: `src/raft.rs`, `src/raft_storage.rs`, `src/raft_data_plane.rs`, `src/placement.rs`, `src/routing.rs`, `src/data_model.rs`, `src/client.rs`, `src/raft_network.rs`, `src/raft_transport.rs`, `src/placement_raft.rs`, `src/placement_node.rs`, `src/movement.rs`, `src/movement_admission.rs`, `src/rebalance.rs`, `src/group_registry.rs`, `src/group_runtime.rs`, and `src/group_transport.rs`.
2. **Actor metrics cardinality constant**: `ActorClusterMetricsSnapshot::SERIES_COUNT == 24` in `src/cluster/actor/messages.rs`.
3. **4 blob-hash-pinned `requirements.md` files** (and all existing `specs/0001..0012/*/requirements.md`):
   - `specs/0001-homekv-v1/requirements.md` (`22f8d4163e3e022e68b1dbb36c376d842e5f7ab8`)
   - `specs/0005-three-node-openraft/requirements.md` (`22839371d9f513a568609b70e82575c1a2a7211b`)
   - `specs/0006-multi-raft-placement/requirements.md` (`a96df8cd3a1859ed4a8143982dc3b8c3cdad2492`)
   - `specs/0007-persistence-hardening/requirements.md` (`89c83db0d74861bbd8ebbaf928b6c2a673297c56`)
4. **Offline/locked toolchain**: `rustc 1.100.0` / `cargo 1.100.0` and pinned Z3 `4.13.3`; no new external crates outside the existing `Cargo.lock`.

## 3. Requirements (`REQ-C1-*`)

- **REQ-C1-001 (Framed Binary TCP Peer Wire Protocol & Fail-Closed Header Validation)** —
  - `src/cluster/raft_wire.rs` (exported from `src/cluster/mod.rs` under `cluster-raft`) defines a deterministic framed binary TCP wire protocol for `GroupRpcKind::{AppendEntries, Vote, InstallSnapshot}` (`src/group_transport.rs`).
  - Wire header MUST carry `MAGIC = 0x484B_5257` (`b"HKRW"`), `VERSION = 1`, `cluster_id: [u8; 16]`, `group_id: GroupId`, `source_node_id: RaftNodeId`, `target_node_id: RaftNodeId`, `request_id: u64`, `kind: GroupRpcKind`, and `payload_len: u32`.
  - Pre-allocation frame caps MUST be enforced **before** allocating payload buffers: `max_rpc_frame_bytes` (default/ceiling `4_194_304` bytes = 4 MiB) for `AppendEntries`/`Vote` and `max_snapshot_frame_bytes` (default/ceiling `16_777_216` bytes = 16 MiB, `>= max_rpc_frame_bytes`) for `InstallSnapshot`.
  - Receivers MUST validate `MAGIC`, `VERSION`, `cluster_id`, `source_node_id` (known peer), `target_node_id` (`== local_node_id`), and `request_id > 0` **before** deserializing any RPC payload. Forged `cluster_id`, wrong `target_node_id`, unknown `source_node_id`, bad magic/version, or oversized frames MUST fail closed without allocating oversized buffers or invoking `RaftRpcHandler`.

- **REQ-C1-002 (Pooled `TCP_NODELAY`, Timeouts, Cancellation Safety & `SharedPeerTransport` Admission)** —
  - Outbound peer connections use pooled `TCP_NODELAY` streams with explicit connect and per-RPC read/write timeouts.
  - Every outbound RPC acquires a `TransportPermit` via `SharedPeerTransport::try_admit` (`src/group_transport.rs`), enforcing layered global, per-peer, per-group RPC/byte limits and separate global/per-peer `snapshot_inflight_bytes` limits. Saturation MUST reject fail closed before writing bytes to a socket.
  - Dropping an in-flight RPC future MUST release its `TransportPermit` cleanly (recording cancellation, zero leaked inflight counts) and MUST NOT leave half-framed bytes on a reused pooled socket.
  - `TcpRaftNetworkFactory` implements OpenRaft's `RaftNetworkFactory<HomeKvRaftConfig>` / `RaftNetwork<HomeKvRaftConfig>`, and `RemotePeerRaftRpcHandler` implements `RaftRpcHandler` (`src/raft_network.rs`) to dispatch decoded inbound requests to the local Raft groups.

- **REQ-C1-003 (Single-Identity `MultiProcessRaftNode` & CLI Integration)** —
  - `MultiProcessRaftNode` hosts exactly one `local_node_id` per OS process with disk-backed `HomeKvRaftLogStore` + `HomeKvStateMachine` for `PLACEMENT_CATALOG_GROUP_ID` (`GroupId(0)`) and configured shard data groups, an inbound TCP RPC server, `LiveMembershipOperator` + `MovementDriver`, and `PlacementNodeDataPlaneHandler`.
  - `src/bin/homekv.rs` adds `--raft_node_id`, `--raft_peer_bind`, `--raft_peers`, and `--raft_data_peers` flags enabling real 3-OS-process Raft clusters with failover and snapshot catch-up preserving linearizability.
  - `src/bin/homekv.rs` gates `ValidatedActorPersistence`, `ValidatedActorCliOptions`, and `validate_actor_cli_options` with `#[cfg(any(feature = "cluster-actor", test))]` to eliminate the 3 non-actor `dead_code` warnings.
  - Legacy single-process `--placement` mode (`PlacementNode`) remains intact and unchanged.

- **REQ-C1-004 (Actor Joint-Consensus Reconfiguration State Machine `ShardReconfigState`)** —
  - `src/cluster/actor/{consensus,messages,sharding,shard_actor,coordinator_actor,node}.rs` introduce `ShardReconfigState`:
    - `Stable { epoch, voters }` -> `Joint { epoch, old_voters, new_voters }` -> `Stable { epoch, voters }`.
  - During `Joint { epoch, old_voters, new_voters }`, both `ShardFenceReq`/`HandleShardFenceReq` and `LinearizableSlotAccept`/`HandleLinearizableSlotAccept` MUST require dual-majority quorums `maj(old_voters) && maj(new_voters)` **and** cover `active_leased_roster` across `old_voters ∪ new_voters`.
  - Entering `Joint` or retiring old voters MUST wait out unacked old Bodega Roster Leases using the monotonic guard `ceil_duration_ms(L + DELTA)` (`DEFAULT_LEASE_DURATION + DEFAULT_CLOCK_DRIFT_GUARD`).
  - Newly added voters (`new_voters \ old_voters`) MUST complete snapshot+WAL catch-up reaching the `committed_seq` barrier before `FinalizeReconfig { epoch }` transitions the shard to `Stable { epoch, new_voters }`.
  - `ActorClusterNode` exposes controlled reconfiguration hooks: `drain_and_handoff()` and `transfer_shard_primary(shard_id, target_node_id)`.
  - `ActorClusterMetricsSnapshot::SERIES_COUNT` remains exactly `24`.

- **REQ-C1-005 (Formal Z3 Extension of `actor_leases.axl` to `23` Obligations / `72` Total)** —
  - `symbolics/formal/actor_leases.axl` extends from `18` (`12` proofs, `2` witnesses, `4` mutants) to `23` obligations (`15` proofs, `3` witnesses, `5` mutants):
    - `+3` proofs: `actor-joint-quorum-intersection`, `actor-joint-fence-handover`, `actor-joint-bodega-read-safe`.
    - `+1` witness: `actor-joint-reconfig-reachable`.
    - `+1` mutant: `bad-actor-direct-switch-no-joint`.
  - `symbolics/formal/obligations.edn`, `symbolics/formal/gate.lisp`, and `symbolics/formal/README.md` update exact expected totals to `55` proofs + `6` witnesses + `11` mutants = `72` obligations on pinned Z3 `4.13.3` with zero failures.

- **REQ-C1-006 (VOPR Joint-Quorum Reconfiguration Simulation & Negative Control)** —
  - `src/cluster/sim/actor_cluster.rs` exercises `N > RF` (e.g., `N=5, RF=3`) joint-quorum reconfigurations covering `:expand-join-3-to-5`, `:replace-voter-disjoint-maj`, and `:controlled-drain-handoff` with zero split-brain and zero stale 0-RTT Bodega reads.
  - A new negative-control mutation `:skip-joint-quorum-on-reconfig` MUST be caught deterministically by the VOPR oracle within `<= 32` seeds.

- **REQ-C1-007 (End-to-End Tests, 21st Bounded Axiom Model & Dual-Controller Gates)** —
  - `tests/v100_consensus_wire_and_reconfig.rs` verifies real 3-OS-process Raft wire transport (RPC framing, forged `cluster_id`, oversize rejection, admission saturation, failover, snapshot catch-up) and Actor joint-quorum reconfiguration (`N=5, RF=3` expansion, disjoint-majority replacement, controlled drain/handoff, VOPR mutation catch).
  - The 21st Axiom bounded model `symbolics/models/cluster_v1_consensus.axl` and probe `symbolics/probes/cluster_v1_consensus.rs` are wired into `symbolics/{models.lisp,probe,README.md}` and `symbolics/tests/relation_test.lisp`.
  - Verification MUST pass: `72/72` Z3 formal obligations on `4.13.3`, `21/21` bounded Axiom models `:allow`, `symbolics/axl/consensus_v1_allow.axl` (`axiom evaluate` & `axiom agent-gate` exit `0`), and a detached `origin/main` base-controller gate (`20/20` `:allow` + `67/67` base Z3).

## 4. Non-Goals

- Modifying any of the 17 protected Rust modules, `ActorClusterMetricsSnapshot::SERIES_COUNT`, or any `specs/0001..0012/*/requirements.md`.
- Adding mTLS/TLS encryption inside the initial `raft_wire` binary TCP protocol (tracked separately; current scope enforces `cluster_id` + `node_id` header checks and strict frame/admission bounds).
- Adding new external crate dependencies not present in `Cargo.lock`.
- Claiming universal formal proof beyond bounded SMT/Z3 obligations, Axiom models, VOPR seeds, and observed multi-process traces.
