# Spec 0013 — Multi-Process OpenRaft Wire Transport & Actor Joint-Quorum Reconfiguration Design

- Status: Review
- Requirements: [`requirements.md`](requirements.md)
- Tasks: [`tasks.md`](tasks.md)
- Verification: [`verification.md`](verification.md)

## 1. Architecture Overview

Spec 0013 executes cleanly across two parallel implementation tracks (`T1` and `T2`) that converge into a unified integration and Axiom gate (`T3`), leaving all 17 protected Rust modules, `ActorClusterMetricsSnapshot::SERIES_COUNT == 24`, and all 4 pinned `requirements.md` blobs completely untouched.

```mermaid
flowchart LR
  subgraph T1["T1: Multi-Process Raft Wire (cluster-raft)"]
    direction TB
    MP1["MultiProcessRaftNode (local_node_id)"]
    Net["TcpRaftNetworkFactory + pool (TCP_NODELAY)"]
    Adm["SharedPeerTransport (global/peer/group/snapshot)"]
    Srv["TCP Listener + RemotePeerRaftRpcHandler"]
    MP1 --> Net --> Adm
    Srv --> MP1
  end

  subgraph T2["T2: Actor Joint-Quorum Reconfig (cluster-actor)"]
    direction TB
    St["ShardReconfigState: Stable -> Joint -> Stable"]
    Q["maj(C_old) && maj(C_new) + union leased roster"]
    Z3["actor_leases.axl (18 -> 23; total 72 Z3)"]
    Sim["VOPR N=5, RF=3 + :skip-joint-quorum-on-reconfig"]
    St --> Q
    St --> Z3
    St --> Sim
  end

  T1 --> T3["T3: v100 Integration Test + 21st Model + Dual Gate"]
  T2 --> T3
```

## 2. Track `T1` — Multi-Process Raft Wire Transport (`src/cluster/raft_wire.rs`)

### 2.1 Binary Wire Frame Format

Every RPC request and response travels as a length-bounded binary frame with fixed header fields encoded in explicit big-endian network byte order:

| Offset | Size (bytes) | Field | Type / Constraint |
| --- | ---: | --- | --- |
| `0` | `4` | `magic` | `0x484B_5257` (`b"HKRW"`) |
| `4` | `1` | `version` | `1` (`u8`) |
| `5` | `1` | `msg_class` | `0 = Request`, `1 = Response` |
| `6` | `1` | `kind` | `GroupRpcKind` (`0 = AppendEntries`, `1 = Vote`, `2 = InstallSnapshot`) |
| `7` | `1` | `reserved` | `0` (must be zero; reserved for future flags) |
| `8` | `16` | `cluster_id` | `[u8; 16]` exact cluster identity match |
| `24` | `8` | `group_id` | `GroupId` (`u64`; `0 = PLACEMENT_CATALOG_GROUP_ID`, `1..=1024` data groups) |
| `32` | `8` | `source_node_id` | `RaftNodeId` (`u64`; must match configured peer on server) |
| `40` | `8` | `target_node_id` | `RaftNodeId` (`u64`; must equal receiver `local_node_id`) |
| `48` | `8` | `request_id` | `u64` (must be `> 0`; echoed on response) |
| `56` | `4` | `payload_len` | `u32` (must be `> 0` and `<= frame_cap` for `kind`) |
| `60` | `payload_len` | `payload` | `bincode`-encoded request or response (`Result<..., RaftError<...>>`) |

Frame header size is `60` bytes fixed. Pre-allocation validation runs immediately after reading the 60-byte header:

1. Reject `magic != 0x484B_5257` or `version != 1` or `reserved != 0` or unknown `kind`/`msg_class`.
2. Reject `cluster_id != expected_cluster_id`, `target_node_id != local_node_id`, unknown `source_node_id`, or `request_id == 0`.
3. Select frame cap by `kind`:
   - `AppendEntries` / `Vote`: `max_rpc_frame_bytes` (default/ceiling `4_194_304` bytes = 4 MiB).
   - `InstallSnapshot`: `max_snapshot_frame_bytes` (default/ceiling `16_777_216` bytes = 16 MiB, validated `>= max_rpc_frame_bytes`).
4. Reject `payload_len == 0` or `payload_len > cap` **before** calling `Vec::with_capacity` / allocating the payload buffer.
5. Only after all header checks pass, allocate exact `payload_len`, read with explicit IO timeout, and `bincode::deserialize`.

### 2.2 Connection Pooling, Admission & Drop-Cancellation Safety

- Each configured peer maintains a pool of width `SharedPeerTransportConfig::connection_pool_width` (`TCP_NODELAY` enabled).
- Outbound RPCs construct a `GroupRpcEnvelope::new(group_kind, rpc_kind, request_id, payload.len())` and acquire a `TransportPermit` via `SharedPeerTransport::try_admit(target_node_id, envelope)` (`src/group_transport.rs:250`).
- Saturation at any scope (`Global`, `Peer`, `Group`) or resource (`Rpcs`, `Bytes`, `SnapshotBytes`) returns `SharedPeerTransportError::Saturated` before touching a socket, translated to OpenRaft `RPCError::Network`.
- Pool slot acquisition returns a RAII guard owning the socket stream and `TransportPermit`. On clean response completion matching `request_id` (and `group_id`/`kind`), the guard calls `permit.succeed()` and returns the socket to the pool. On I/O error, timeout, header mismatch, or future drop mid-frame, the socket is dropped/closed (never returned dirty to the pool) and `TransportPermit::drop` releases all inflight counters while recording `failures` or `cancellations`.
- Connect timeout and per-RPC read/write IO timeout are bounded via explicit `tokio::time::timeout`.

### 2.3 `TcpRaftNetworkFactory`, `RemotePeerRaftRpcHandler` & `MultiProcessRaftNode`

- **`TcpRaftNetworkFactory`**: holds `local_node_id`, `cluster_id`, `group_kind`, peer address map `BTreeMap<RaftNodeId, SocketAddr>`, `SharedPeerTransport`, pool state, and `RaftWireConfig` (frame caps + timeouts). Implements `RaftNetworkFactory<HomeKvRaftConfig>` and `RaftNetwork<HomeKvRaftConfig>` (`append_entries`, `vote`, `install_snapshot`).
- **`RemotePeerRaftRpcHandler`**: wraps a group router (`BTreeMap<GroupId, Arc<dyn RaftRpcHandler>>`) and implements `RaftRpcHandler` (`src/raft_network.rs:185`), enforcing inbound `cluster_id`, `source_node_id`, `target_node_id`, and frame caps before delegating to the local group's `Raft<HomeKvRaftConfig>`.
- **`MultiProcessRaftNode`**: hosts a single `local_node_id` per OS process:
  - Opens disk-backed `HomeKvRaftLogStore` + `HomeKvStateMachine` for `PLACEMENT_CATALOG_GROUP_ID` (`GroupId(0)`) and configured shard data groups (`data_group_id(shard_id)`).
  - Binds the inbound TCP peer listener at `--raft_peer_bind` and spawns bounded accept/connection tasks.
  - Composes `LiveMembershipOperator` + `MovementDriver` (`src/movement.rs`) driven against the committed catalog.
  - Exposes `PlacementNodeDataPlaneHandler` (`src/raft_data_plane.rs`) over Compact Data Plane v2 with `--raft_data_peers` mapping every peer `RaftNodeId` to its client-facing data endpoint.
- **CLI flags (`src/bin/homekv.rs`)**:
  - `--raft_node_id <u64>` (optional; when set with `--raft_peer_bind` and `--raft_peers`, launches `MultiProcessRaftNode` instead of legacy single-process `PlacementNode`).
  - `--raft_peer_bind <SocketAddr>`.
  - `--raft_peers <id=host:port,...>`.
  - `--raft_data_peers <id=host:port,...>`.
  - Gate `ValidatedActorPersistence`, `ValidatedActorCliOptions`, and `validate_actor_cli_options` behind `#[cfg(any(feature = "cluster-actor", test))]` to silence the 3 non-actor `dead_code` warnings.

## 3. Track `T2` — Actor Joint-Quorum Reconfiguration & Z3 Extension

### 3.1 `ShardReconfigState` & Joint Consensus Protocol

In `src/cluster/actor/consensus.rs` (re-exported and persisted in `messages.rs`, `sharding.rs`, `shard_actor.rs`, `coordinator_actor.rs`, `node.rs`):

```rust
pub enum ShardReconfigState {
    Stable {
        epoch: u64,
        voters: BTreeSet<ClusterNodeId>,
    },
    Joint {
        epoch: u64,
        old_voters: BTreeSet<ClusterNodeId>,
        new_voters: BTreeSet<ClusterNodeId>,
    },
}
```

Transition protocol (eliminating disjoint-majority split-brain when `N > RF`, e.g., `N=5, RF=3`):

1. **`Stable(e, C_old)` -> `Joint(e', C_old, C_new)`**:
   - Initiated when `ShardPlacementTable` advances `epoch` to `e' > e` and changes a shard's voter set, or via `transfer_shard_primary` / `drain_and_handoff`.
   - Before retiring any old primary/leaseholder, waits out unacked old Bodega Roster Leases for `ceil_duration_ms(DEFAULT_LEASE_DURATION + DEFAULT_CLOCK_DRIFT_GUARD)` (`ceil(L + DELTA)`, `120ms + 15ms` = `135ms` baseline).
   - Starts snapshot+WAL catch-up to every learner in `C_new \ C_old`.
2. **Operations during `Joint(e', C_old, C_new)`**:
   - `ShardFenceReq` / `HandleShardFenceReq` succeeds **only** when durable fence promises reach **both** `majority_quorum(C_old.len())` members of `C_old` **and** `majority_quorum(C_new.len())` members of `C_new`, and any active lease roster covers `active_leased_roster ∩ (C_old ∪ C_new)`.
   - `LinearizableSlotAccept` / `HandleLinearizableSlotAccept` commits a slot **only** when durable accept acks satisfy `maj(C_old) && maj(C_new)` **and** all replicas in `active_leased_roster` across `C_old ∪ C_new`.
   - Any backup 0-RTT Bodega read remains safe because dirty holds are tracked across the union roster and old-config primaries cannot unilaterally form a quorum without `C_new`.
3. **Catch-up Barrier & `FinalizeReconfig { epoch }` (`Joint` -> `Stable(e', C_new)`)**:
   - `FinalizeReconfig { epoch }` is gated until every learner in `C_new \ C_old` reports snapshot+WAL installation reaching at least the shard's `committed_seq` barrier.
   - Upon finalizing into `Stable(e', C_new)`, removed voters (`C_old \ C_new`) relinquish primary/lease eligibility cleanly.
4. **Controlled Drain & Primary Handoff (`src/cluster/actor/node.rs`)**:
   - `ActorClusterNode::transfer_shard_primary(shard_id, target_node_id)`: runs joint transition (if needed), catches up `target_node_id`, waits out unacked lease guard `ceil(L + DELTA)`, triggers fenced takeover on `target_node_id`.
   - `ActorClusterNode::drain_and_handoff()`: transfers leadership/primary ownership for every locally primary shard to a caught-up peer in `C_new`, waits for `FinalizeReconfig` and unacked lease expiry, then cleanly departs.

### 3.2 Formal Z3 Extension (`symbolics/formal/actor_leases.axl`)

Extend `actor_leases.axl` from `18` obligations (`12` proofs, `2` witnesses, `4` mutants) to **`23` obligations (`15` proofs, `3` witnesses, `5` mutants)** on pinned Z3 `4.13.3`:

| Kind | Obligation ID | Property |
| --- | --- | --- |
| Proof | `actor-joint-quorum-intersection` | Any two `Joint(C_old, C_new)` quorums intersect in both `C_old` and `C_new`, and any `Joint` quorum intersects every `Stable(C_old)` and `Stable(C_new)` quorum (including disjoint 3-of-5 replacement). |
| Proof | `actor-joint-fence-handover` | Fence takeover during `Joint` preserves highest accepted/committed `SlotId` across both `C_old` and `C_new` majorities with durable-before-promise ordering. |
| Proof | `actor-joint-bodega-read-safe` | No non-primary replica holding an unexpired Bodega lease (`!dirty`) across `C_old ∪ C_new` can serve a stale value during `Joint` or immediately after `FinalizeReconfig`. |
| Witness | `actor-joint-reconfig-reachable` | Reachable state exists in `Joint(C_old, C_new)` with `N=5, RF=3`, disjoint new majority, learner catch-up reaching `committed_seq`, and valid `FinalizeReconfig`. |
| Mutant | `bad-actor-direct-switch-no-joint` | Direct `Stable(C_old) -> Stable(C_new)` switch skipping `Joint` produces a SAT split-brain counterexample (two disjoint majorities). |

Update `symbolics/formal/obligations.edn`, `symbolics/formal/gate.lisp`, and `symbolics/formal/README.md` so totals check `55` proofs + `6` witnesses + `11` mutants = `72` obligations on Z3 `4.13.3`.

### 3.3 VOPR Simulation & Negative Control (`src/cluster/sim/actor_cluster.rs`)

- Extend deterministic `N=5, RF=3` topologies to execute all three transitions: `:expand-join-3-to-5`, `:replace-voter-disjoint-maj`, and `:controlled-drain-handoff`, checking zero split-brain and zero stale 0-RTT Bodega reads.
- Add negative-control mutation `VoprBugMutation::SkipJointQuorumOnReconfig` (`:skip-joint-quorum-on-reconfig`), verified caught by the VOPR oracle within `<= 32` seeds.

## 4. Gate-0 Axiom Meta-Harness (`symbolics/axl/consensus_v1_{defer,deny,allow}.axl`)

All three files embed the byte-for-byte identical macro `(defmacro defconsensus-v1-harness [project-id cfg events] ...)` (`43,782` bytes, SHA-256 `bab5d4c7ee1ccc023e062b34a38f83dcadbf12b417a5960cb1934bc2abc16ea2`) enforcing:

- **M1**: Positive per-ID `*-record-ok`, negative `:record-not-ok`, and **38 pairwise `:duplicate-conflicting-id` rules** across every non-ID column of all 4 predicates (`14 + 12 + 8 + 4`).
- **M2**: Compile/macro-expansion-time bounds rejection on every config key (including type guards, `max_rpc_frame_bytes <= 4_194_304`, `max_snapshot_frame_bytes <= 16_777_216`, `max_snapshot_frame_bytes >= max_rpc_frame_bytes`, `min_raft_processes >= 3`, `min_actor_nodes >= 5`, `min_actor_rf >= 3`, `min_actor_nodes > min_actor_rf`, `max_mutation_catch_seeds <= 32`, exact Z3 counts `15/3/5/23` and `55/6/11/72` on `"4.13.3"`, exact protected counts `17/4/24` with `0` diff bytes).
- **M3**: Derived `:expected-*` catalogs gated on observation domain header facts.
- **M5**: Derived `*-subject` sets capturing every observed record ID into `:forall` invariants.
- **4 required observations**: `:consensus/raft-wire-rpc-check`, `:consensus/actor-joint-reconfig-check`, `:consensus/formal-z3-extension-check`, `:consensus/protected-boundary-check`.
- **4 violation predicates**: `:raft-wire-violation`, `:actor-reconfig-violation`, `:formal-z3-violation`, `:protected-boundary-violation`.
- **4 fault-matrix cells**: `fm-consensus-v1-0..3` (`[:forged-cluster-id-and-saturation :node-kill-and-disjoint-reconfig]` × `[:raft-3proc :actor-n5-rf3]` × `[5000]`).
- **Horn goal**: `[:consensus-v1-verification-complete "spec-0013"]`.
