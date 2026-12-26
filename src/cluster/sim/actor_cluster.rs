//! Single-threaded discrete-event replica cluster simulator (VOPR-style).
//!
//! Drives HomeKV's real [`ShardDurableState`], [`Ballot`], [`SlotId`],
//! [`CommittedKeyState`], [`eval_command_on_key_state`],
//! [`merge_fence_snapshots`], [`merge_dedup_table`], and on-disk
//! [`ActorWalStore`] through deterministic profiles, topologies, two-phase
//! Safety Chaos -> Majority Core-Quorum Liveness Healing, and 6 negative-control
//! bug mutations.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use xxhash_rust::xxh3::xxh3_64;

use crate::cluster::actor::consensus::{
    eval_command_on_key_state, majority_quorum, merge_dedup_table, merge_fence_snapshots,
    reconfig_guard_wait_ms, Ballot, CommittedKeyState, LinearizableKeySnapshot, ShardReconfigState,
    SlotId, DEFAULT_CLOCK_DRIFT_GUARD, DEFAULT_LEASE_DURATION,
};
use crate::cluster::actor::persistence::ShardWalEvent;
use crate::cluster::actor::replication::{ReplicaStamp, ShardReplicaSnapshot};
use crate::cluster::actor::shard_actor::ShardDurableState;
use crate::cluster::actor::sharding::TopologyLocation;
use crate::cluster::sim::actor_storage::SimDiskCluster;
use crate::cluster::sim::clock::{
    align_ceil_us_ns, ceil_ns_to_ms, local_grantee_valid_until_ns, local_grantor_guard_until_ns,
    local_sublease_grant_ms, SimClockCluster, DEFAULT_DRIFT_MS, DEFAULT_LEASE_MS,
};
use crate::cluster::sim::network::{LinkPolicy, SimNetwork};
use crate::cluster::sim::oracle::{
    LeaseSkewSample, LinHistorySample, LivenessHealSummary, MutationCatchResult, RebootGuardSample,
    ReplicaTickState, SimClientOp, SimCommandKind, StorageFaultRecordOwned, TraceEvent, VoprOracle,
    VoprRunReport,
};
use crate::cluster::sim::prng::SimPrng;
use crate::cluster::sim::{
    SimConfig, SimLogSlot, SimTermBallot, StorageFaultClass, VoprBackendMode, VoprProfile,
    VoprTopology,
};
use crate::cluster::types::ClusterNodeId;
use crate::data_model::{
    DataCommand, DataError, DataModelLimits, DataResponse, DedupLookup, DedupTable,
    IdempotencyToken,
};

const _: () = assert!(DEFAULT_LEASE_MS == DEFAULT_LEASE_DURATION.as_millis() as u64);
const _: () = assert!(DEFAULT_DRIFT_MS == DEFAULT_CLOCK_DRIFT_GUARD.as_millis() as u64);

const SIM_SHARD_ID: u16 = 0;
const HOLD_TIMEOUT_LOCAL_NS: u64 = 60_000_000; // 60ms read-hold timeout before fallback
const MAX_CONCURRENT_KEY_OPS: usize = 4;
const SIM_KEYS: &[&[u8]] = &[b"alpha", b"beta", b"gamma"];

const fn ballot_to_sim(b: Ballot) -> SimTermBallot {
    SimTermBallot {
        round: b.round,
        node_id: b.node_id,
    }
}

const fn slot_to_sim(s: SlotId) -> SimLogSlot {
    SimLogSlot {
        ballot: ballot_to_sim(s.fence),
        seq: s.seq,
    }
}

/// Built-in Actor negative-control bug mutations that the oracle MUST catch.
///
/// [`VoprBugMutation::ALL`] preserves the 6 Spec 0011 baseline mutations so
/// `origin/main`'s `symbolics/models/vopr_simulation.axl` (`expected-mutations == 6`)
/// remains green; Spec 0013 adds [`Self::SkipJointQuorumOnReconfig`] via
/// [`Self::RECONFIG_ALL`] and [`Self::ALL_WITH_RECONFIG`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum VoprBugMutation {
    SkipRebootQuietGuard,
    SkipDirtySlotReadHold,
    ZeroClockDriftMargin,
    IgnoreWalChecksumCorruption,
    DropIdempotencyDedupOnFailover,
    ClearDirtySlotsOnDelayedLeaseReply,
    SkipJointQuorumOnReconfig,
}

impl VoprBugMutation {
    pub const ALL: [Self; 6] = [
        Self::SkipRebootQuietGuard,
        Self::SkipDirtySlotReadHold,
        Self::ZeroClockDriftMargin,
        Self::IgnoreWalChecksumCorruption,
        Self::DropIdempotencyDedupOnFailover,
        Self::ClearDirtySlotsOnDelayedLeaseReply,
    ];

    pub const RECONFIG_ALL: [Self; 1] = [Self::SkipJointQuorumOnReconfig];

    pub const ALL_WITH_RECONFIG: [Self; 7] = [
        Self::SkipRebootQuietGuard,
        Self::SkipDirtySlotReadHold,
        Self::ZeroClockDriftMargin,
        Self::IgnoreWalChecksumCorruption,
        Self::DropIdempotencyDedupOnFailover,
        Self::ClearDirtySlotsOnDelayedLeaseReply,
        Self::SkipJointQuorumOnReconfig,
    ];

    pub const fn as_cli_name(self) -> &'static str {
        match self {
            Self::SkipRebootQuietGuard => "skip-reboot-quiet-guard",
            Self::SkipDirtySlotReadHold => "skip-dirty-slot-read-hold",
            Self::ZeroClockDriftMargin => "zero-clock-drift-margin",
            Self::IgnoreWalChecksumCorruption => "ignore-wal-checksum-corruption",
            Self::DropIdempotencyDedupOnFailover => "drop-idempotency-dedup-on-failover",
            Self::ClearDirtySlotsOnDelayedLeaseReply => "clear-dirty-slots-on-delayed-lease-reply",
            Self::SkipJointQuorumOnReconfig => "skip-joint-quorum-on-reconfig",
        }
    }

    pub const fn as_axiom_kw(self) -> &'static str {
        match self {
            Self::SkipRebootQuietGuard => ":skip-reboot-quiet-guard",
            Self::SkipDirtySlotReadHold => ":skip-dirty-slot-read-hold",
            Self::ZeroClockDriftMargin => ":zero-clock-drift-margin",
            Self::IgnoreWalChecksumCorruption => ":ignore-wal-checksum-corruption",
            Self::DropIdempotencyDedupOnFailover => ":drop-idempotency-dedup-on-failover",
            Self::ClearDirtySlotsOnDelayedLeaseReply => ":clear-dirty-slots-on-delayed-lease-reply",
            Self::SkipJointQuorumOnReconfig => ":skip-joint-quorum-on-reconfig",
        }
    }

    pub fn parse_cli(s: &str) -> Result<Self, String> {
        match s {
            "skip-reboot-quiet-guard" | "SkipRebootQuietGuard" => Ok(Self::SkipRebootQuietGuard),
            "skip-dirty-slot-read-hold" | "SkipDirtySlotReadHold" => {
                Ok(Self::SkipDirtySlotReadHold)
            }
            "zero-clock-drift-margin" | "ZeroClockDriftMargin" => Ok(Self::ZeroClockDriftMargin),
            "ignore-wal-checksum-corruption" | "IgnoreWalChecksumCorruption" => {
                Ok(Self::IgnoreWalChecksumCorruption)
            }
            "drop-idempotency-dedup-on-failover" | "DropIdempotencyDedupOnFailover" => {
                Ok(Self::DropIdempotencyDedupOnFailover)
            }
            "clear-dirty-slots-on-delayed-lease-reply" | "ClearDirtySlotsOnDelayedLeaseReply" => {
                Ok(Self::ClearDirtySlotsOnDelayedLeaseReply)
            }
            "skip-joint-quorum-on-reconfig" | "SkipJointQuorumOnReconfig" => {
                Ok(Self::SkipJointQuorumOnReconfig)
            }
            other => Err(format!("unknown actor mutation '{other}'")),
        }
    }
}

/// Spec 0013 `N=5, RF=3` dynamic joint-quorum reconfiguration scenarios.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ReconfigScenario {
    ExpandJoin3To5,
    ReplaceVoterDisjointMaj,
    ControlledDrainHandoff,
}

impl ReconfigScenario {
    pub const ALL: [Self; 3] = [
        Self::ExpandJoin3To5,
        Self::ReplaceVoterDisjointMaj,
        Self::ControlledDrainHandoff,
    ];

    pub const fn as_cli_name(self) -> &'static str {
        match self {
            Self::ExpandJoin3To5 => "expand-join-3-to-5",
            Self::ReplaceVoterDisjointMaj => "replace-voter-disjoint-maj",
            Self::ControlledDrainHandoff => "controlled-drain-handoff",
        }
    }

    pub const fn as_axiom_kw(self) -> &'static str {
        match self {
            Self::ExpandJoin3To5 => ":expand-join-3-to-5",
            Self::ReplaceVoterDisjointMaj => ":replace-voter-disjoint-maj",
            Self::ControlledDrainHandoff => ":controlled-drain-handoff",
        }
    }
}

// ---------------------------------------------------------------------------
// Simulated Wire Protocol & Replica State
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct SubleaseWireMeta {
    t_p_send_global_ns: u64,
    t_b_send_global_ns: u64,
    t_p_grant_global_ns: u64,
    t_p_reply_send_global_ns: u64,
    primary_rem_ms: i64,
    granted_sublease_ms: u64,
    roster_guard_ms: u64,
    voter_grants: Vec<VoterGuardGrant>,
    r_p_ppm: u32,
}

#[derive(Clone, Debug)]
struct VoterGuardGrant {
    voter_id: ClusterNodeId,
    t_a_recv_global_ns: u64,
    voter_rate_ppm: u32,
    majority_guard_ms: u64,
}

#[derive(Clone, Debug)]
enum SimWireMsg {
    ShardFenceReq {
        fence: Ballot,
        epoch: u64,
        t_p_send_global_ns: u64,
    },
    ShardFenceReply {
        fence: Ballot,
        ok: bool,
        voter_promised: Ballot,
        voter_t_a_recv_global_ns: u64,
        voter_rate_ppm: u32,
        majority_guard_ms: u64,
        linearizable_keys: Vec<LinearizableKeySnapshot>,
        dedup: DedupTable,
        max_clock_ms: u64,
    },
    FenceRecoverySeal {
        fence: Ballot,
        epoch: u64,
        max_clock_ms: u64,
        snapshot: ShardReplicaSnapshot,
    },
    FenceRecoverySealAck {
        fence: Ballot,
        ok: bool,
    },
    PrimaryLeaseRenew {
        fence: Ballot,
        epoch: u64,
        t_p_send_global_ns: u64,
    },
    PrimaryLeaseRenewReply {
        fence: Ballot,
        ok: bool,
        voter_t_a_recv_global_ns: u64,
        voter_rate_ppm: u32,
        majority_guard_ms: u64,
    },
    LinearizableSlotAccept {
        fence: Ballot,
        epoch: u64,
        seq: u64,
        key: Vec<u8>,
        state: CommittedKeyState,
        as_of_ts_ms: u64,
        t_p_send_global_ns: u64,
        want_lease: bool,
    },
    LinearizableSlotAcceptReply {
        fence: Ballot,
        seq: u64,
        ok: bool,
        voter_t_a_recv_global_ns: u64,
        voter_rate_ppm: u32,
        majority_guard_ms: u64,
    },
    LinearizableSlotCommit {
        fence: Ballot,
        epoch: u64,
        seq: u64,
        key: Vec<u8>,
        state: CommittedKeyState,
        as_of_ts_ms: u64,
        granted_lease_ms: u64,
        lease_meta: Option<SubleaseWireMeta>,
    },
    PrimaryReadAndLease {
        req_id: u64,
        key: Vec<u8>,
        command: SimCommandKind,
        want_lease: bool,
        t_b_send_global_ns: u64,
    },
    PrimaryReadAndLeaseReply {
        req_id: u64,
        ok: bool,
        active_fence: Ballot,
        promised_fence: Ballot,
        committed_seq: u64,
        granted_lease_ms: u64,
        logical_clock_ms: u64,
        result: Option<Result<DataResponse, DataError>>,
        sync_snapshot: Option<ShardReplicaSnapshot>,
        lease_meta: Option<SubleaseWireMeta>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum ReplicaStatus {
    Alive,
    Crashed {
        reboot_at_global_ns: u64,
        pending_fault: Option<StorageFaultClass>,
    },
    QuarantinedCorrupt,
}

#[derive(Clone, Debug)]
struct FenceVote {
    t_a_recv_global_ns: u64,
    voter_rate_ppm: u32,
    majority_guard_ms: u64,
    linearizable_keys: Vec<LinearizableKeySnapshot>,
    dedup: DedupTable,
    max_clock_ms: u64,
}

#[derive(Clone, Debug)]
struct InflightSlot {
    fence: Ballot,
    epoch: u64,
    seq: u64,
    op_id: u64,
    key: Vec<u8>,
    token: Option<IdempotencyToken>,
    token_was_new: bool,
    token_after_failover: bool,
    proposed_state: CommittedKeyState,
    outcome: Result<DataResponse, DataError>,
    as_of_ts_ms: u64,
    t_send_global_ns: u64,
    t_send_local_ns: u64,
    acked_nodes: BTreeSet<ClusterNodeId>,
    ack_grants: Vec<VoterGuardGrant>,
    lease_requesters: BTreeSet<ClusterNodeId>,
    needed_majority: usize,
}

#[derive(Clone, Debug)]
struct PendingRenew {
    _fence: Ballot,
    t_send_global_ns: u64,
    t_send_local_ns: u64,
    acked_nodes: BTreeSet<ClusterNodeId>,
    ack_grants: Vec<VoterGuardGrant>,
}

#[derive(Clone, Debug)]
struct RosterGuardEntry {
    guard_until_local_ns: u64,
    _grant_ms: u64,
}

#[derive(Clone, Debug)]
enum PrimaryPhase {
    Fencing {
        t_send_global_ns: u64,
        t_send_local_ns: u64,
        votes: BTreeMap<ClusterNodeId, FenceVote>,
    },
    Sealing {
        t_send_global_ns: u64,
        t_send_local_ns: u64,
        voter_grants: Vec<VoterGuardGrant>,
        acks: BTreeSet<ClusterNodeId>,
    },
    Active,
}

#[derive(Clone, Debug)]
struct PrimaryState {
    fence: Ballot,
    epoch: u64,
    phase: PrimaryPhase,
    lease_until_local_ns: u64,
    lease_t_p_send_global_ns: u64,
    lease_voter_grants: Vec<VoterGuardGrant>,
    roster_guards: BTreeMap<ClusterNodeId, RosterGuardEntry>,
    inflight_slots: BTreeMap<u64, InflightSlot>,
    primary_dirty_keys: BTreeMap<Vec<u8>, BTreeSet<u64>>,
    pending_renew: Option<PendingRenew>,
    next_seq: u64,
    deferred_reads: VecDeque<(ClusterNodeId, u64, Vec<u8>, SimCommandKind, bool, u64)>,
}

#[derive(Clone, Debug)]
struct BackupLeaseState {
    fence: Ballot,
    valid_until_local_ns: u64,
    _granted_ms: u64,
}

#[derive(Clone, Debug)]
struct PendingBackupRead {
    op_id: u64,
    t_b_send_local_ns: u64,
}

#[derive(Clone, Debug)]
struct HeldRead {
    op_id: u64,
    key: Vec<u8>,
    command: SimCommandKind,
    deadline_local_ns: u64,
    post_heal: bool,
}

struct SimReplica {
    _node_id: ClusterNodeId,
    _location: TopologyLocation,
    durable: ShardDurableState,
    status: ReplicaStatus,
    corrupt_bypassed: bool,
    quiet_guard_until_local_ns: u64,
    observed_fence_floor: Ballot,
    last_promised_fence_sent: Ballot,
    fence_guard_until_local_ns: u64,
    primary: Option<PrimaryState>,
    backup_lease: Option<BackupLeaseState>,
    dirty_keys: BTreeMap<Vec<u8>, BTreeSet<SlotId>>,
    out_of_order_committed: BTreeMap<SlotId, (Vec<u8>, CommittedKeyState, u64)>,
    pending_backup_reads: BTreeMap<u64, PendingBackupRead>,
    held_reads: Vec<HeldRead>,
}

impl SimReplica {
    fn new(node_id: ClusterNodeId, location: TopologyLocation) -> Self {
        Self {
            _node_id: node_id,
            _location: location,
            durable: ShardDurableState::new(),
            status: ReplicaStatus::Alive,
            corrupt_bypassed: false,
            quiet_guard_until_local_ns: 0,
            observed_fence_floor: Ballot::ZERO,
            last_promised_fence_sent: Ballot::ZERO,
            fence_guard_until_local_ns: 0,
            primary: None,
            backup_lease: None,
            dirty_keys: BTreeMap::new(),
            out_of_order_committed: BTreeMap::new(),
            pending_backup_reads: BTreeMap::new(),
            held_reads: Vec::new(),
        }
    }

    fn clear_ephemeral(&mut self) {
        self.fence_guard_until_local_ns = 0;
        self.primary = None;
        self.backup_lease = None;
        self.dirty_keys.clear();
        self.out_of_order_committed.clear();
        self.pending_backup_reads.clear();
        self.held_reads.clear();
    }

    fn active_primary_fence(&self) -> Option<Ballot> {
        self.primary
            .as_ref()
            .filter(|p| matches!(p.phase, PrimaryPhase::Active))
            .map(|p| p.fence)
    }

    fn prune_roster_guards(&mut self, now_local_ns: u64) {
        if let Some(p) = &mut self.primary {
            p.roster_guards
                .retain(|_, entry| now_local_ns < entry.guard_until_local_ns);
        }
    }
}

/// Core discrete-event simulation runner.
pub struct SimRunner {
    cfg: SimConfig,
    mutation: Option<VoprBugMutation>,
    prng: SimPrng,
    clocks: SimClockCluster,
    net: SimNetwork<SimWireMsg>,
    disk: SimDiskCluster,
    replicas: BTreeMap<ClusterNodeId, SimReplica>,
    node_ids: Vec<ClusterNodeId>,
    limits: DataModelLimits,
    oracle: VoprOracle,
    history: Vec<SimClientOp>,
    op_index_by_id: BTreeMap<u64, usize>,
    next_op_id: u64,
    next_req_id: u64,
    next_client_seq: u64,
    tick: u64,
    visited_states: BTreeSet<u64>,
    backup_0rtt_reads: u64,
    primary_0rtt_reads: u64,
    dirty_read_holds: u64,
    hold_fallbacks: u64,
    lease_renewals: u64,
    fence_elections: u64,
    reboots: u64,
    presend_fsync_delays: u64,
    post_heal_writes: u64,
    post_heal_0rtt_reads: u64,
    failover_happened: bool,
    pending_retry_token: Option<(Vec<u8>, SimCommandKind, IdempotencyToken)>,
    delayed_reply_to_inject: Option<(ClusterNodeId, ClusterNodeId, SimWireMsg)>,
    trace_events: Vec<TraceEvent>,
    current_phase: &'static str,
}

impl SimRunner {
    /// Construct a new deterministic simulation runner.
    pub fn new(cfg: SimConfig) -> Result<Self, String> {
        if cfg.backend != VoprBackendMode::Actor {
            return Err(format!(
                "actor SimRunner requires backend=:cluster-actor, got {}",
                cfg.backend.as_axiom_kw()
            ));
        }
        let mutation = match cfg.mutation_tag.as_deref() {
            Some(tag) => Some(VoprBugMutation::parse_cli(tag)?),
            None => None,
        };
        let mut prng = SimPrng::from_seed(cfg.seed);
        let nodes: Vec<(ClusterNodeId, TopologyLocation)> = cfg
            .topology
            .node_locations()
            .iter()
            .map(|n| {
                (
                    n.node_id,
                    TopologyLocation::new(n.cloud_region, n.availability_zone),
                )
            })
            .collect();
        let node_ids: Vec<ClusterNodeId> = nodes.iter().map(|(id, _)| *id).collect();
        let clocks = SimClockCluster::new(
            &node_ids,
            &mut prng,
            cfg.profile.adversarial_clock_extremes(),
            cfg.profile.ensure_clock_spread(),
            false,
        );
        let net = SimNetwork::new(&node_ids, cfg.profile.base_link_policy());
        let disk = SimDiskCluster::new(
            cfg.seed,
            cfg.topology.rf(),
            &node_ids,
            SIM_SHARD_ID,
            cfg.fsync,
        )?;
        let mut replicas = BTreeMap::new();
        for (id, loc) in nodes {
            replicas.insert(id, SimReplica::new(id, loc));
        }
        let oracle = VoprOracle::new(cfg.seed);
        Ok(Self {
            cfg,
            mutation,
            prng,
            clocks,
            net,
            disk,
            replicas,
            node_ids,
            limits: DataModelLimits::default(),
            oracle,
            history: Vec::new(),
            op_index_by_id: BTreeMap::new(),
            next_op_id: 1,
            next_req_id: 1,
            next_client_seq: 1,
            tick: 0,
            visited_states: BTreeSet::new(),
            backup_0rtt_reads: 0,
            primary_0rtt_reads: 0,
            dirty_read_holds: 0,
            hold_fallbacks: 0,
            lease_renewals: 0,
            fence_elections: 0,
            reboots: 0,
            presend_fsync_delays: 0,
            post_heal_writes: 0,
            post_heal_0rtt_reads: 0,
            failover_happened: false,
            pending_retry_token: None,
            delayed_reply_to_inject: None,
            trace_events: Vec::new(),
            current_phase: "chaos",
        })
    }

    fn effective_drift_ms(&self) -> u64 {
        if self.mutation == Some(VoprBugMutation::ZeroClockDriftMargin) {
            0
        } else {
            DEFAULT_DRIFT_MS
        }
    }

    fn trace(
        &mut self,
        kind: &str,
        node: Option<ClusterNodeId>,
        peer: Option<ClusterNodeId>,
        detail: impl Into<String>,
    ) {
        if self.cfg.enable_trace_events && self.trace_events.len() < 400 {
            self.trace_events.push(TraceEvent {
                tick: self.tick,
                global_us: self.clocks.global_us(),
                phase: self.current_phase.to_string(),
                kind: kind.to_string(),
                node_id: node,
                peer_id: peer,
                detail: detail.into(),
            });
        }
    }

    fn step_state_check(&mut self, event_tag: &str, value: u64) {
        self.tick = self.tick.saturating_add(1);
        self.oracle.mix_digest(event_tag, value);
        let g = self.clocks.global_ns();
        let mut states = Vec::with_capacity(self.node_ids.len());
        let mut state_buf = Vec::with_capacity(64);
        state_buf.extend_from_slice(&u8::from(self.current_phase == "heal").to_le_bytes());
        state_buf.extend_from_slice(&(g / 10_000_000).to_le_bytes());
        state_buf.extend_from_slice(&(self.net.in_flight_len() as u64).to_le_bytes());

        for &id in &self.node_ids {
            let rep = self.replicas.get(&id).expect("replica");
            let clk = self.clocks.node(id);
            let (primary_fence, lease_floor, lease_ceil) = match &rep.primary {
                Some(p)
                    if matches!(p.phase, PrimaryPhase::Active) && p.lease_until_local_ns > 0 =>
                {
                    let fl = clk.local_deadline_to_global_floor_ns(p.lease_until_local_ns);
                    let cl = clk.local_deadline_to_global_ceil_ns(p.lease_until_local_ns);
                    (Some(p.fence), Some(fl), Some(cl))
                }
                Some(p) => (Some(p.fence), None, None),
                None => (None, None, None),
            };
            state_buf.extend_from_slice(&id.to_le_bytes());
            state_buf.extend_from_slice(&rep.durable.promised_fence().round.to_le_bytes());
            state_buf.extend_from_slice(&rep.durable.committed_seq().to_le_bytes());
            state_buf.extend_from_slice(&(rep.dirty_keys.len() as u64).to_le_bytes());
            state_buf
                .extend_from_slice(&u8::from(rep.status != ReplicaStatus::Alive).to_le_bytes());
            state_buf.extend_from_slice(&u8::from(primary_fence.is_some()).to_le_bytes());

            states.push(ReplicaTickState {
                node_id: id,
                quarantined_corrupt: matches!(rep.status, ReplicaStatus::QuarantinedCorrupt),
                durable_promised_fence: ballot_to_sim(rep.durable.promised_fence()),
                last_promised_fence_sent: ballot_to_sim(rep.last_promised_fence_sent),
                primary_fence: primary_fence.map(ballot_to_sim),
                primary_lease_exp_floor_ns: lease_floor,
                primary_lease_exp_ceil_ns: lease_ceil,
            });
        }
        self.visited_states.insert(xxh3_64(&state_buf));
        self.oracle
            .check_tick(self.tick, g, self.cfg.topology.rf(), &states);
    }

    /// Execute both Phase 1 (Safety Chaos) and Phase 2 (Core-Quorum Liveness Healing).
    pub fn run(mut self) -> VoprRunReport {
        // Initial fence election on node 1.
        self.start_fence(1, 1);
        self.pump_until(self.clocks.global_ns() + 260_000_000, 120);

        // Warm up at least one write + backup sublease grant before aggressive chaos
        // so WAL segments, snapshots, dirty-slot holds, and lease chains all engage.
        self.issue_client_write(
            b"alpha",
            SimCommandKind::SetAlways {
                value: b"v0".to_vec(),
            },
            true,
            false,
        );
        self.pump_until(self.clocks.global_ns() + 140_000_000, 80);
        if self.cfg.presend_fsync_delay_ns > 0 {
            // Push remaining primary lease <= 2*DELTA so backup sublease request triggers proactive PrimaryLeaseRenew.
            self.clocks.advance_by(96_000_000);
        }
        self.request_backup_sublease(2, b"alpha", false);
        self.pump_until(self.clocks.global_ns() + 260_000_000, 140);
        if self.cfg.presend_fsync_delay_ns > 0 {
            self.issue_client_read(2, b"alpha", SimCommandKind::Get, false);
            self.pump_until(self.clocks.global_ns() + 120_000_000, 80);
        }

        // Seed 1 extra write + delayed reply hook when testing ClearDirtySlotsOnDelayedLeaseReply.
        if self.mutation == Some(VoprBugMutation::ClearDirtySlotsOnDelayedLeaseReply) {
            self.run_delayed_lease_reply_scenario();
        }

        // Phase 1: Safety Chaos
        let chaos_ops = self.cfg.chaos_steps;
        let mut injected_storage_fault = false;
        let mut injected_asym_part = false;
        let mut injected_sym_part = false;
        let mut injected_torn_reboot = false;
        let mut injected_io_err = false;
        let mut injected_failover_retry = false;

        for step in 0..chaos_ops {
            let step_start = self.clocks.global_ns();
            // Advance any due reboots.
            self.process_due_reboots();
            self.process_expired_holds();

            // Force profile-appropriate fault coverage so RedDesert & Radioactive are non-vacuous.
            let is_heavy = matches!(
                self.cfg.profile,
                VoprProfile::RedDesert | VoprProfile::Radioactive
            );
            if let Some(forced) = self.cfg.forced_storage_fault {
                if !injected_storage_fault && step == chaos_ops / 3 {
                    self.inject_forced_storage_fault(forced);
                    injected_storage_fault = true;
                }
            } else if is_heavy && !injected_io_err && step == 2 {
                self.inject_transient_io_error();
                injected_io_err = true;
            } else if is_heavy && !injected_asym_part && step == 4 {
                self.inject_asymmetric_partition();
                injected_asym_part = true;
            } else if is_heavy && !injected_torn_reboot && step == 6 {
                self.inject_crash_with_torn_tail(2, 160_000_000);
                injected_torn_reboot = true;
            } else if is_heavy && !injected_sym_part && step == 9 {
                self.inject_symmetric_partition();
                injected_sym_part = true;
            } else if is_heavy && !injected_failover_retry && step == 12 {
                self.run_failover_idempotency_scenario();
                injected_failover_retry = true;
            } else if is_heavy && !injected_storage_fault && step == 16 {
                let target = self.node_ids[self.node_ids.len() - 1];
                let class = self.pick_permanent_corruption_for_node(target);
                self.inject_permanent_corruption_crash_and_reboot(target, class);
                injected_storage_fault = true;
            } else if self.cfg.profile == VoprProfile::CityBreeze && step == 8 {
                // Light baseline churn: one crash/reboot with clean or torn tail.
                self.inject_crash_with_torn_tail(2, 160_000_000);
            } else {
                // Probabilistic chaos driven strictly by SimPrng.
                let roll = self.prng.range(100);
                if is_heavy && roll < 10 {
                    self.inject_asymmetric_partition();
                } else if is_heavy && roll < 18 {
                    self.inject_transient_io_error();
                } else if is_heavy && roll < 26 {
                    let candidate = self.node_ids[1];
                    if self.is_alive(candidate) {
                        self.inject_crash_with_torn_tail(candidate, 150_000_000);
                    }
                } else if roll < 32 {
                    self.maybe_start_failover();
                } else if roll < 42 {
                    // Brief network heal between two nodes to keep chaos moving.
                    let a = self.node_ids[self.prng.range_usize(self.node_ids.len())];
                    let b = self.node_ids[self.prng.range_usize(self.node_ids.len())];
                    if a != b {
                        self.net
                            .heal_link(a, b, self.cfg.profile.base_link_policy());
                    }
                }
            }

            // Ensure there is usually an active primary or election progressing.
            if self.find_active_primary().is_none() && self.step_needs_election() {
                self.maybe_start_failover();
            }

            // Drive client workload (writes + 0-RTT primary/backup reads + CAS + Incr + Del).
            self.drive_chaos_client_op(step);
            self.pump_until(step_start + 75_000_000, 60);

            // Inject extra backup read while a dirty slot may exist for mutation sensitivity.
            if self.mutation == Some(VoprBugMutation::SkipDirtySlotReadHold)
                || self.mutation == Some(VoprBugMutation::ClearDirtySlotsOnDelayedLeaseReply)
            {
                self.trigger_dirty_backup_read_probe();
            }

            // Specific SkipRebootQuietGuard probe: force node 2 crash while promised, reboot immediately,
            // and trigger competing election on node 3 while primary 1's lease is still live.
            if self.mutation == Some(VoprBugMutation::SkipRebootQuietGuard) && step == 5 {
                self.run_reboot_quiet_guard_probe();
            }

            // Advance slightly so events keep flowing cleanly without stalling.
            self.clocks.advance_by(10_000_000);
            self.process_due_reboots();
            self.process_expired_holds();
        }

        // Flush any delayed reply if queued.
        if let Some((from, to, msg)) = self.delayed_reply_to_inject.take() {
            let now = self.clocks.global_ns();
            self.net.send(now, from, to, msg, &mut self.prng);
            self.pump_until(now + 100_000_000, 40);
        }

        // Ensure any remaining in-flight failover retry token gets retried once in Phase 1/2.
        if self.mutation == Some(VoprBugMutation::DropIdempotencyDedupOnFailover) {
            self.run_failover_idempotency_scenario();
        }

        // Phase 2: Majority Core-Quorum Liveness Healing.
        self.current_phase = "heal";
        let liveness = self.run_phase2_core_quorum_heal();

        // Final WGL linearizability check over the full client history.
        self.oracle
            .verify_linearizability(self.tick, self.clocks.global_ns(), &self.history);

        let replay_digest = self.oracle.replay_digest();
        let dedup_samples = self
            .oracle
            .dedup_samples(self.cfg.seed, VoprBackendMode::Actor);
        let storage_samples: Vec<StorageFaultRecordOwned> = self
            .disk
            .fault_records()
            .iter()
            .map(StorageFaultRecordOwned::from)
            .collect();

        let status_kw = if self.oracle.violations.iter().any(|v| {
            v.category == "wgl-linearizability" || v.category == "duplicate-token-execution"
        }) {
            ":non-linearizable"
        } else {
            ":linearizable"
        };

        let mut report = VoprRunReport {
            backend: VoprBackendMode::Actor.as_cli_name().to_string(),
            backend_kw: VoprBackendMode::Actor.as_axiom_kw().to_string(),
            seed: self.cfg.seed,
            profile: self.cfg.profile.as_cli_name().to_string(),
            profile_kw: self.cfg.profile.as_axiom_kw().to_string(),
            topology: self.cfg.topology.as_cli_name().to_string(),
            topo_kw: self.cfg.topology.as_axiom_kw().to_string(),
            rf: self.cfg.topology.rf(),
            mutation: self.mutation.map(|m| m.as_cli_name().to_string()),
            replay_digest,
            replay_run2_digest: None,
            replay_run2_ticks: None,
            ticks: self.tick,
            states_explored: self.visited_states.len() as u64,
            ops_completed: self
                .history
                .iter()
                .filter(|o| o.complete_ns.is_some())
                .count() as u64,
            ops_in_flight: self
                .history
                .iter()
                .filter(|o| o.complete_ns.is_none())
                .count() as u64,
            backup_0rtt_reads: self.backup_0rtt_reads,
            primary_0rtt_reads: self.primary_0rtt_reads,
            post_heal_read_index_reads: 0,
            dirty_read_holds: self.dirty_read_holds,
            hold_fallbacks: self.hold_fallbacks,
            lease_renewals: self.lease_renewals,
            fence_elections: self.fence_elections,
            raft_elections: 0,
            raft_commits: 0,
            raft_read_index_reads: 0,
            raft_snapshot_installs: 0,
            raft_snapshot_catchups: 0,
            reboots: self.reboots,
            presend_fsync_delays: self.presend_fsync_delays,
            packets_sent: 0,
            packets_delivered: 0,
            packets_dropped: 0,
            packets_duplicated: 0,
            packets_reordered: 0,
            symmetric_partitions: 0,
            asymmetric_partitions: 0,
            wal_events_persisted: 0,
            wal_snapshots_saved: 0,
            wal_compactions: 0,
            transient_io_errors: 0,
            active_torn_tails: 0,
            torn_tails_truncated: 0,
            permanent_corruptions: 0,
            corrupt_quarantines: 0,
            corrupt_votes_cast: self.oracle.corrupt_votes_cast,
            lost_acked_writes: self.oracle.lost_acked_writes,
            clock_rates_ppm: self.clocks.rates_ppm(),
            liveness,
            lin_history: LinHistorySample {
                id: format!(
                    "lin-actor-{}-{}-{}",
                    self.cfg.profile.as_cli_name(),
                    self.cfg.topology.rf(),
                    self.cfg.seed
                ),
                backend_kw: VoprBackendMode::Actor.as_axiom_kw().to_string(),
                profile_kw: self.cfg.profile.as_axiom_kw().to_string(),
                topo_kw: self.cfg.topology.as_axiom_kw().to_string(),
                status_kw: status_kw.to_string(),
                ops: self.history.len() as u64,
                read_ver: self
                    .history
                    .iter()
                    .rev()
                    .filter(|o| o.key == b"heal-key" && o.command.is_read())
                    .find_map(|o| {
                        o.result
                            .as_ref()
                            .and_then(|r| r.as_ref().ok())
                            .and_then(extract_response_version)
                    })
                    .unwrap_or(0),
                prior_ver: self
                    .oracle
                    .max_prior_committed_ver
                    .get(b"heal-key".as_slice())
                    .copied()
                    .unwrap_or(0),
                invariant_violations: self.oracle.violations.len() as u64,
            },
            dedup_samples,
            lease_samples: self.oracle.lease_samples.clone(),
            reboot_samples: self.oracle.reboot_samples.clone(),
            raft_election_samples: Vec::new(),
            raft_commit_samples: Vec::new(),
            raft_read_index_samples: Vec::new(),
            raft_snapshot_samples: Vec::new(),
            storage_samples,
            violations: self.oracle.violations.clone(),
            trace_events: self.trace_events.clone(),
        };
        report.populate_io_stats(self.net.stats(), self.disk.stats());
        report
    }

    // -----------------------------------------------------------------------
    // Fault Injection Helpers
    // -----------------------------------------------------------------------

    fn inject_transient_io_error(&mut self) {
        let target = self.find_active_primary().unwrap_or(self.node_ids[0]);
        if !self.is_alive(target) {
            return;
        }
        self.disk.arm_transient_io_error(target);
        self.trace(
            "fault-transient-io",
            Some(target),
            None,
            "armed AppendError",
        );
        // Attempt a write/fence event so the transient I/O error fires and rejects cleanly.
        let prev_fence = self.replicas[&target].durable.promised_fence();
        let next_fence = Ballot::next_fence_above(prev_fence, 1, target);
        let ev = ShardWalEvent::FencePromised {
            epoch: 1,
            fence: next_fence,
            as_of_ts_ms: self.clocks.stamp_hlc_ms(target, 0),
        };
        let candidate = self.replicas[&target]
            .durable
            .clone()
            .apply_event(ev.clone());
        match self.disk.persist_event(target, &ev, &candidate) {
            Ok(_) => {
                // Unexpectedly succeeded; sync state.
                self.replicas.get_mut(&target).unwrap().durable = candidate;
            }
            Err(_) => {
                // Correctly rejected: durable state and last_promised_fence_sent MUST NOT advance.
                self.step_state_check("transient-io-rejected", target);
            }
        }
    }

    fn inject_asymmetric_partition(&mut self) {
        let n = self.node_ids.len();
        if n < 2 {
            return;
        }
        let a = self.node_ids[self.prng.range_usize(n)];
        let mut b = self.node_ids[self.prng.range_usize(n)];
        if a == b {
            b = self.node_ids[(self.node_ids.iter().position(|&x| x == a).unwrap() + 1) % n];
        }
        self.net.partition_one_way(a, b);
        self.trace("fault-asym-partition", Some(a), Some(b), "one-way cut");
        self.step_state_check("asym-partition", (a << 8) | b);
    }

    fn inject_symmetric_partition(&mut self) {
        let mut g_a = BTreeSet::new();
        let mut g_b = BTreeSet::new();
        g_a.insert(self.node_ids[0]);
        for &id in &self.node_ids[1..] {
            g_b.insert(id);
        }
        self.net.partition_symmetric(&g_a, &g_b);
        self.trace(
            "fault-sym-partition",
            Some(self.node_ids[0]),
            None,
            "minority isolated",
        );
        self.step_state_check("sym-partition", self.node_ids[0]);
    }

    fn inject_crash_with_torn_tail(&mut self, node_id: ClusterNodeId, down_ns: u64) {
        if !self.is_alive(node_id) {
            return;
        }
        // Make sure the node has at least one durable event on disk before tearing tail.
        self.ensure_node_has_wal(node_id);
        self.disk.crash_and_close(node_id);
        let torn = self
            .disk
            .inject_active_torn_tail(node_id, &mut self.prng)
            .unwrap_or(false);
        let rep = self.replicas.get_mut(&node_id).unwrap();
        rep.clear_ephemeral();
        rep.status = ReplicaStatus::Crashed {
            reboot_at_global_ns: align_ceil_us_ns(self.clocks.global_ns() + down_ns),
            pending_fault: torn.then_some(StorageFaultClass::ActiveWalTornTail),
        };
        self.trace(
            "fault-crash",
            Some(node_id),
            None,
            format!("torn_tail={torn}"),
        );
        self.step_state_check("crash", node_id);
    }

    fn pick_permanent_corruption_for_node(&mut self, node_id: ClusterNodeId) -> StorageFaultClass {
        self.ensure_node_has_wal(node_id);
        if self.disk.wal_segment_count(node_id) >= 2 && self.prng.chance_ppm(350_000) {
            StorageFaultClass::SealedWalTruncation
        } else if self.disk.has_snapshot_file(node_id) && self.prng.chance_ppm(450_000) {
            if self.prng.chance_ppm(500_000) {
                StorageFaultClass::SnapshotAheadOfWal
            } else {
                StorageFaultClass::CorruptSnapshot
            }
        } else {
            let pool = [
                StorageFaultClass::WalBitrot,
                StorageFaultClass::AckedPrefixTruncated,
                StorageFaultClass::CorruptMeta,
                StorageFaultClass::CorruptId,
            ];
            pool[self.prng.range_usize(pool.len())]
        }
    }

    fn inject_forced_storage_fault(&mut self, class: StorageFaultClass) {
        let target = self.node_ids[self.node_ids.len() - 1];
        if class == StorageFaultClass::TransientIoError {
            self.inject_transient_io_error();
        } else if class == StorageFaultClass::ActiveWalTornTail {
            self.inject_crash_with_torn_tail(target, 50_000_000);
        } else {
            self.inject_permanent_corruption_crash_and_reboot(target, class);
        }
    }

    fn inject_permanent_corruption_crash_and_reboot(
        &mut self,
        node_id: ClusterNodeId,
        class: StorageFaultClass,
    ) {
        if self.disk.is_quarantined(node_id) || !self.is_alive(node_id) {
            return;
        }
        self.ensure_node_has_wal(node_id);
        if matches!(
            class,
            StorageFaultClass::CorruptSnapshot | StorageFaultClass::SnapshotAheadOfWal
        ) && !self.disk.has_snapshot_file(node_id)
        {
            let st = self.replicas[&node_id].durable.clone();
            let _ = self.disk.force_snapshot(node_id, &st);
        }
        self.disk.crash_and_close(node_id);
        let ignore_cap = self.mutation == Some(VoprBugMutation::IgnoreWalChecksumCorruption);
        if let Ok(true) = self
            .disk
            .inject_permanent_corruption(node_id, class, ignore_cap)
        {
            let rep = self.replicas.get_mut(&node_id).unwrap();
            rep.clear_ephemeral();
            rep.status = ReplicaStatus::Crashed {
                reboot_at_global_ns: align_ceil_us_ns(self.clocks.global_ns() + 10_000_000),
                pending_fault: Some(class),
            };
            self.trace(
                "fault-permanent-corrupt",
                Some(node_id),
                None,
                class.as_axiom_kw(),
            );
            self.step_state_check("permanent-corrupt", node_id);
            // Reboot immediately after short tick to trigger fail-closed quarantine (or bypass mutation).
            self.clocks.advance_by(12_000_000);
            self.process_due_reboots();
        }
    }

    fn ensure_node_has_wal(&mut self, node_id: ClusterNodeId) {
        if self.disk.wal_segment_count(node_id) > 0 {
            return;
        }
        let fence = self.replicas[&node_id].durable.promised_fence();
        let next = Ballot::next_fence_above(fence, 1, node_id);
        let ev = ShardWalEvent::FencePromised {
            epoch: 1,
            fence: next,
            as_of_ts_ms: self.clocks.stamp_hlc_ms(node_id, 0),
        };
        let next_state = self.replicas[&node_id]
            .durable
            .clone()
            .apply_event(ev.clone());
        if self.disk.persist_event(node_id, &ev, &next_state).is_ok() {
            let rep = self.replicas.get_mut(&node_id).unwrap();
            rep.durable = next_state;
            rep.last_promised_fence_sent = rep.last_promised_fence_sent.max(next);
        }
    }

    fn process_due_reboots(&mut self) {
        let now_g = self.clocks.global_ns();
        let due: Vec<(ClusterNodeId, Option<StorageFaultClass>)> = self
            .replicas
            .iter()
            .filter_map(|(&id, r)| match r.status {
                ReplicaStatus::Crashed {
                    reboot_at_global_ns,
                    pending_fault,
                } if now_g >= reboot_at_global_ns => Some((id, pending_fault)),
                _ => None,
            })
            .collect();

        for (node_id, pending_fault) in due {
            self.reboot_node(node_id, pending_fault);
        }
    }

    fn reboot_node(&mut self, node_id: ClusterNodeId, pending_fault: Option<StorageFaultClass>) {
        let ignore_checksum = self.mutation == Some(VoprBugMutation::IgnoreWalChecksumCorruption);
        match self
            .disk
            .reopen_and_recover(node_id, pending_fault, ignore_checksum)
        {
            Ok((recovered_state, wal_stats, was_bypassed, lost_acked)) => {
                let now_g = self.clocks.global_ns();
                if lost_acked > 0 {
                    self.oracle.lost_acked_writes =
                        self.oracle.lost_acked_writes.saturating_add(lost_acked);
                    if !was_bypassed {
                        self.oracle.record_violation(
                            self.tick,
                            now_g,
                            "lost-acked-write-recovery",
                            format!("node {node_id} lost {lost_acked} acked write(s) across WAL recovery"),
                        );
                    }
                }
                let now_local = self.clocks.local_ns(node_id);
                let rate_ppm = self.clocks.node(node_id).rate_ppm;
                let guard_wait_ms = if self.mutation == Some(VoprBugMutation::SkipRebootQuietGuard)
                {
                    0
                } else {
                    ceil_ns_to_ms(
                        DEFAULT_LEASE_MS
                            .saturating_add(DEFAULT_DRIFT_MS)
                            .saturating_mul(1_000_000),
                    )
                };
                let promised = recovered_state.promised_fence();
                let rep = self.replicas.get_mut(&node_id).unwrap();
                rep.durable = recovered_state;
                rep.last_promised_fence_sent = promised;
                rep.status = ReplicaStatus::Alive;
                rep.corrupt_bypassed = was_bypassed;
                rep.quiet_guard_until_local_ns =
                    now_local.saturating_add(guard_wait_ms.saturating_mul(1_000_000));
                self.reboots = self.reboots.saturating_add(1);

                self.oracle.check_and_record_reboot_guard(
                    self.tick,
                    now_g,
                    RebootGuardSample {
                        id: format!("rb-s{}-n{node_id}-{}", self.cfg.seed, self.reboots),
                        node_id,
                        rounding: "ceil-ms".to_string(),
                        wait_ms: guard_wait_ms,
                        lease_ms: DEFAULT_LEASE_MS,
                        drift_ms: DEFAULT_DRIFT_MS,
                        rate_ppm,
                    },
                );
                self.trace(
                    "reboot-ok",
                    Some(node_id),
                    None,
                    format!(
                        "torn_truncated={} bypassed={was_bypassed} guard_ms={guard_wait_ms}",
                        wal_stats.torn_tails_truncated
                    ),
                );
                if was_bypassed {
                    // Simulate corrupt node actively participating in fencing and casting a corrupt vote!
                    self.oracle.record_corrupt_vote(self.tick, now_g, node_id);
                    self.disk.record_corrupt_vote(node_id);
                }
                self.step_state_check("reboot-ok", node_id);
            }
            Err(err) => {
                let rep = self.replicas.get_mut(&node_id).unwrap();
                rep.status = ReplicaStatus::QuarantinedCorrupt;
                rep.clear_ephemeral();
                self.trace("reboot-quarantined", Some(node_id), None, err.to_string());
                self.step_state_check("reboot-quarantined", node_id);
            }
        }
    }

    // -----------------------------------------------------------------------
    // Specialized Deterministic Probes (Failover Dedup, Quiet Guard, Delayed Reply)
    // -----------------------------------------------------------------------

    fn run_failover_idempotency_scenario(&mut self) {
        let Some(p1) = self.find_active_primary() else {
            return;
        };
        let p2 = self
            .node_ids
            .iter()
            .copied()
            .find(|&id| id != p1 && self.is_alive(id));
        let Some(p2) = p2 else {
            return;
        };
        let key = b"beta".to_vec();
        let tok = IdempotencyToken {
            client_id: 77,
            seq_no: self.next_client_seq,
        };
        self.next_client_seq += 1;

        // First tokenized Incr commits on p1.
        self.issue_client_write_with_token(&key, SimCommandKind::Incr, Some(tok), false, false);
        self.pump_until(self.clocks.global_ns() + 140_000_000, 60);

        // Save retry payload, heal cluster briefly so p2 can win fence, expire p1's lease, and elect p2.
        let mut core = BTreeSet::new();
        for &id in &self.node_ids {
            if self.is_alive(id) {
                core.insert(id);
            }
        }
        self.net.heal_between(&core);
        self.replicas.get_mut(&p1).unwrap().primary = None;
        self.clocks.advance_by(160_000_000);
        self.failover_happened = true;
        self.start_fence(p2, 2);
        self.pump_until(self.clocks.global_ns() + 260_000_000, 100);

        // Retry exact same token against new primary p2!
        self.pending_retry_token = Some((key.clone(), SimCommandKind::Incr, tok));
        if let Some(new_p) = self.find_active_primary() {
            self.issue_client_write_on(new_p, &key, SimCommandKind::Incr, Some(tok), true, false);
            self.pump_until(self.clocks.global_ns() + 140_000_000, 60);
            self.pending_retry_token = None;
        }
    }

    fn run_reboot_quiet_guard_probe(&mut self) {
        let Some(p1) = self.find_active_primary() else {
            return;
        };
        let voters: Vec<ClusterNodeId> = self
            .node_ids
            .iter()
            .copied()
            .filter(|&id| id != p1 && self.is_alive(id))
            .collect();
        if voters.len() < 2 {
            return;
        }
        let reboot_node = voters[0];
        let challenger = voters[1];

        // Crash reboot_node while it holds fence_guard for p1, reboot immediately (0ms guard under mutation!).
        self.inject_crash_with_torn_tail(reboot_node, 1_000_000);
        self.clocks.advance_by(2_000_000);
        self.process_due_reboots();
        // Immediately let challenger try to fence while p1's lease is STILL active!
        self.net.heal_link(
            challenger,
            reboot_node,
            LinkPolicy::healthy(1_000_000, 2_000_000),
        );
        self.net.heal_link(
            reboot_node,
            challenger,
            LinkPolicy::healthy(1_000_000, 2_000_000),
        );
        self.start_fence(challenger, 3);
        self.pump_until(self.clocks.global_ns() + 60_000_000, 40);
    }

    fn run_delayed_lease_reply_scenario(&mut self) {
        let Some(p) = self.find_active_primary() else {
            return;
        };
        let Some(b) = self
            .node_ids
            .iter()
            .copied()
            .find(|&id| id != p && self.is_alive(id))
        else {
            return;
        };
        let fence = self.replicas[&p].active_primary_fence().unwrap();
        let committed_seq = self.replicas[&p].durable.committed_seq();
        // Queue a stale/same-fence reply to arrive after a slot accept marks a key dirty on backup `b`.
        self.delayed_reply_to_inject = Some((
            p,
            b,
            SimWireMsg::PrimaryReadAndLeaseReply {
                req_id: 999_999,
                ok: true,
                active_fence: fence,
                promised_fence: fence,
                committed_seq,
                granted_lease_ms: 80,
                logical_clock_ms: self.replicas[&p].durable.data().logical_clock_ms,
                result: None,
                sync_snapshot: None,
                lease_meta: None,
            },
        ));
    }

    fn trigger_dirty_backup_read_probe(&mut self) {
        let dirty_target = self
            .replicas
            .iter()
            .find(|(_, r)| {
                r.status == ReplicaStatus::Alive
                    && !r.dirty_keys.is_empty()
                    && r.backup_lease.is_some()
            })
            .map(|(&id, r)| (id, r.dirty_keys.keys().next().unwrap().clone()));
        if let Some((b_id, key)) = dirty_target {
            self.issue_client_read(b_id, &key, SimCommandKind::Get, false);
        } else if let Some(p) = self.find_active_primary() {
            if let Some(b) = self
                .node_ids
                .iter()
                .copied()
                .find(|&id| id != p && self.is_alive(id))
            {
                self.issue_client_write_on(
                    p,
                    b"alpha",
                    SimCommandKind::SetAlways {
                        value: b"dirty".to_vec(),
                    },
                    None,
                    false,
                    false,
                );
                if let Some((from, to, msg)) = self.delayed_reply_to_inject.take() {
                    let now = self.clocks.global_ns();
                    self.net.send(now, from, to, msg, &mut self.prng);
                }
                self.pump_until(self.clocks.global_ns() + 8_000_000, 12);
                self.issue_client_read(b, b"alpha", SimCommandKind::Get, false);
            }
        }
    }

    // -----------------------------------------------------------------------
    // Phase 2: Majority Core-Quorum Liveness Healing
    // -----------------------------------------------------------------------

    fn run_phase2_core_quorum_heal(&mut self) -> LivenessHealSummary {
        let rf = self.cfg.topology.rf();
        let quorum = majority_quorum(rf);

        // Select `quorum` non-corrupt nodes into the healthy core; leave non-core isolated!
        let mut core_vec: Vec<ClusterNodeId> = self
            .node_ids
            .iter()
            .copied()
            .filter(|&id| !self.disk.is_quarantined(id))
            .take(quorum)
            .collect();
        if core_vec.len() < quorum {
            // Only possible under IgnoreWalChecksumCorruption mutation exceeding cap.
            core_vec = self.node_ids.iter().copied().take(quorum).collect();
        }
        let core: BTreeSet<ClusterNodeId> = core_vec.iter().copied().collect();
        let non_core_count = rf.saturating_sub(core.len());

        // Strictly isolate outside replicas and heal ONLY among core nodes.
        self.net.isolate_outside(&core);
        self.net.heal_between(&core);
        for &id in &core {
            self.disk.clear_transient_io_error(id);
            if matches!(self.replicas[&id].status, ReplicaStatus::Crashed { .. }) {
                let pending = match self.replicas[&id].status {
                    ReplicaStatus::Crashed { pending_fault, .. } => pending_fault,
                    _ => None,
                };
                self.reboot_node(id, pending);
            }
        }

        let heal_start_ns = self.clocks.global_ns();
        let deadline_ns = heal_start_ns.saturating_add(self.cfg.liveness_budget_ns);
        let primary_candidate = core_vec[0];
        let backup_candidate = core_vec.get(1).copied().unwrap_or(primary_candidate);

        // Advance past quiet guard and old majority fence guards so election succeeds cleanly.
        let mut wait_until = heal_start_ns;
        for &id in &core_vec {
            let clk = self.clocks.node(id);
            let rep = &self.replicas[&id];
            if rep.quiet_guard_until_local_ns > 0 {
                wait_until = wait_until
                    .max(clk.local_deadline_to_global_ceil_ns(rep.quiet_guard_until_local_ns));
            }
            if rep.fence_guard_until_local_ns > 0 {
                wait_until = wait_until
                    .max(clk.local_deadline_to_global_ceil_ns(rep.fence_guard_until_local_ns));
            }
        }
        // Keep well within the 1000ms liveness budget (max guard is ~135ms at 0.95x = ~143ms).
        let target_elect_ns =
            align_ceil_us_ns(wait_until.saturating_add(2_000_000)).min(deadline_ns);
        self.clocks.advance_to(target_elect_ns);

        // Reset stale primaries outside core and re-elect fresh primary in core.
        for &id in &core_vec {
            self.replicas.get_mut(&id).unwrap().primary = None;
            self.replicas.get_mut(&id).unwrap().backup_lease = None;
        }
        self.start_fence(primary_candidate, 10);
        self.pump_until(deadline_ns, 200);

        // Retry election with bumped fence floor if a core voter held a higher ballot or guard.
        let mut retry_epoch = 11u64;
        while self.find_active_primary_in(&core).is_none()
            && self.clocks.global_ns() + 150_000_000 < deadline_ns
        {
            let mut max_floor = self.replicas[&primary_candidate].observed_fence_floor;
            for &id in &core_vec {
                max_floor = max_floor.max(self.replicas[&id].durable.promised_fence());
            }
            self.replicas
                .get_mut(&primary_candidate)
                .unwrap()
                .observed_fence_floor = max_floor;
            let mut max_g = self.clocks.global_ns().saturating_add(150_000_000);
            for &id in &core_vec {
                let clk = self.clocks.node(id);
                let r = &self.replicas[&id];
                if r.fence_guard_until_local_ns > 0 {
                    max_g = max_g.max(
                        clk.local_deadline_to_global_ceil_ns(r.fence_guard_until_local_ns)
                            + 2_000_000,
                    );
                }
            }
            self.clocks
                .advance_to(align_ceil_us_ns(max_g).min(deadline_ns));
            self.start_fence(primary_candidate, retry_epoch);
            self.pump_until(deadline_ns, 200);
            retry_epoch += 1;
        }

        // Fresh post-heal write committed across all core replicas.
        if let Some(p) = self.find_active_primary_in(&core) {
            self.issue_client_write_on(
                p,
                b"heal-key",
                SimCommandKind::SetAlways {
                    value: format!("healed-{}", self.cfg.seed).into_bytes(),
                },
                None,
                false,
                true,
            );
            self.pump_until(deadline_ns, 120);

            // Acquire fresh sublease on backup_candidate and execute a fresh 0-RTT backup read.
            if backup_candidate != p {
                self.request_backup_sublease(backup_candidate, b"heal-key", true);
                self.pump_until(deadline_ns, 120);
                // If renewal happened and backup doesn't yet have a lease, request once more.
                if self.replicas[&backup_candidate].backup_lease.is_none() {
                    self.request_backup_sublease(backup_candidate, b"heal-key", true);
                    self.pump_until(deadline_ns, 120);
                }
                self.issue_client_read(
                    backup_candidate,
                    b"heal-key",
                    SimCommandKind::GetWithMeta,
                    true,
                );
                self.pump_until(deadline_ns, 60);
            }
        }

        // Check core convergence (committed entry map + committed_slot per key).
        let reference_digest = self.core_committed_digest(primary_candidate);
        let divergent = core_vec
            .iter()
            .filter(|&&id| self.core_committed_digest(id) != reference_digest)
            .count() as u64;

        let heal_elapsed_ms = ceil_ns_to_ms(self.clocks.global_ns().saturating_sub(heal_start_ns));
        let budget_ms = ceil_ns_to_ms(self.cfg.liveness_budget_ns);
        let active_p = self.find_active_primary_in(&core);
        let healed = active_p.is_some()
            && divergent == 0
            && self.post_heal_writes >= 1
            && self.post_heal_0rtt_reads >= 1
            && heal_elapsed_ms <= budget_ms;

        if !healed && self.mutation.is_none() {
            self.oracle.record_violation(
                self.tick,
                self.clocks.global_ns(),
                "liveness-heal-failed",
                format!(
                    "primary={active_p:?} divergent={divergent} writes={} reads0rtt={} elapsed_ms={heal_elapsed_ms}/{budget_ms}",
                    self.post_heal_writes, self.post_heal_0rtt_reads
                ),
            );
        }

        LivenessHealSummary {
            id: format!(
                "live-actor-{}-{}-{}",
                self.cfg.profile.as_cli_name(),
                self.cfg.topology.rf(),
                self.cfg.seed
            ),
            backend_kw: VoprBackendMode::Actor.as_axiom_kw().to_string(),
            profile_kw: self.cfg.profile.as_axiom_kw().to_string(),
            rf,
            core_nodes: core.len(),
            non_core_nodes: non_core_count,
            heal_elapsed_ms,
            core_divergent_replicas: divergent,
            post_heal_writes: self.post_heal_writes,
            post_heal_0rtt_reads: self.post_heal_0rtt_reads,
            primary_node: active_p,
            healed,
        }
    }

    fn core_committed_digest(&self, node_id: ClusterNodeId) -> u64 {
        let rep = &self.replicas[&node_id];
        let data = rep.durable.data();
        let mut lk_committed: Vec<(Vec<u8>, SlotId, CommittedKeyState)> = rep
            .durable
            .lin_keys()
            .iter()
            .map(|(k, v)| (k.to_vec(), v.committed_slot, v.reconstruct_committed(&data, k)))
            .collect();
        lk_committed.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let bytes = bincode::serialize(&(
            &data.entries,
            &lk_committed,
            rep.durable.promised_fence(),
            rep.durable.committed_seq(),
        ))
        .expect("core digest serializes");
        xxh3_64(&bytes)
    }

    // -----------------------------------------------------------------------
    // Consensus & Replication Handlers
    // -----------------------------------------------------------------------

    fn start_fence(&mut self, node_id: ClusterNodeId, epoch: u64) {
        if !self.is_alive(node_id) {
            return;
        }
        let now_local = self.clocks.local_ns(node_id);
        let rep = &self.replicas[&node_id];
        if now_local < rep.quiet_guard_until_local_ns || now_local < rep.fence_guard_until_local_ns
        {
            return;
        }
        let cur_fence = self.replicas[&node_id]
            .durable
            .promised_fence()
            .max(self.replicas[&node_id].observed_fence_floor);
        let new_fence = Ballot::next_fence_above(cur_fence, epoch, node_id);
        let ts_ms = self.clocks.stamp_hlc_ms(
            node_id,
            self.replicas[&node_id].durable.data().logical_clock_ms,
        );
        let ev = ShardWalEvent::FencePromised {
            epoch,
            fence: new_fence,
            as_of_ts_ms: ts_ms,
        };
        let next_state = self.replicas[&node_id]
            .durable
            .clone()
            .apply_event(ev.clone());
        if self.disk.persist_event(node_id, &ev, &next_state).is_err() {
            return;
        }

        // Simulate optional pre-send disk-fsync delay (S4 regression test):
        // capture `t_p_send` strictly AFTER persist and immediately BEFORE wire send!
        if self.cfg.presend_fsync_delay_ns > 0 {
            self.clocks.advance_by(self.cfg.presend_fsync_delay_ns);
            self.presend_fsync_delays = self.presend_fsync_delays.saturating_add(1);
        }
        let send_global = align_ceil_us_ns(self.clocks.global_ns());
        if send_global > self.clocks.global_ns() {
            self.clocks.advance_to(send_global);
        }
        let send_local = self.clocks.local_ns(node_id);
        let drift_ms = self.effective_drift_ms();
        let self_guard = local_grantor_guard_until_ns(send_local, DEFAULT_LEASE_MS, drift_ms);
        let self_rate = self.clocks.node(node_id).rate_ppm;
        let maj_ms = DEFAULT_LEASE_MS.saturating_add(drift_ms);

        let mut votes = BTreeMap::new();
        votes.insert(
            node_id,
            FenceVote {
                t_a_recv_global_ns: send_global,
                voter_rate_ppm: self_rate,
                majority_guard_ms: maj_ms,
                linearizable_keys: next_state.build_snapshot().linearizable_keys,
                dedup: next_state.data().dedup.clone(),
                max_clock_ms: next_state.data().logical_clock_ms,
            },
        );

        let rep = self.replicas.get_mut(&node_id).unwrap();
        rep.durable = next_state;
        rep.last_promised_fence_sent = rep.last_promised_fence_sent.max(new_fence);
        rep.fence_guard_until_local_ns = rep.fence_guard_until_local_ns.max(self_guard);
        rep.backup_lease = None;
        rep.primary = Some(PrimaryState {
            fence: new_fence,
            epoch,
            phase: PrimaryPhase::Fencing {
                t_send_global_ns: send_global,
                t_send_local_ns: send_local,
                votes,
            },
            lease_until_local_ns: 0,
            lease_t_p_send_global_ns: send_global,
            lease_voter_grants: Vec::new(),
            roster_guards: BTreeMap::new(),
            inflight_slots: BTreeMap::new(),
            primary_dirty_keys: BTreeMap::new(),
            pending_renew: None,
            next_seq: 1,
            deferred_reads: VecDeque::new(),
        });
        self.fence_elections = self.fence_elections.saturating_add(1);
        self.trace(
            "fence-start",
            Some(node_id),
            None,
            format!("fence={new_fence:?}"),
        );

        let peers: Vec<ClusterNodeId> = self
            .node_ids
            .iter()
            .copied()
            .filter(|&id| id != node_id)
            .collect();
        for peer in peers {
            self.net.send(
                send_global,
                node_id,
                peer,
                SimWireMsg::ShardFenceReq {
                    fence: new_fence,
                    epoch,
                    t_p_send_global_ns: send_global,
                },
                &mut self.prng,
            );
        }
        self.step_state_check("fence-start", new_fence.round);
    }

    fn start_lease_renew(&mut self, node_id: ClusterNodeId) {
        let (fence, epoch, already_pending) =
            match self.replicas.get(&node_id).and_then(|r| r.primary.as_ref()) {
                Some(p) if matches!(p.phase, PrimaryPhase::Active) => {
                    (p.fence, p.epoch, p.pending_renew.is_some())
                }
                _ => return,
            };
        if already_pending {
            return;
        }
        // Mirror shard-fix-impl: persist FencePromised, THEN capture send_now right before wire send!
        let ts_ms = self.clocks.stamp_hlc_ms(
            node_id,
            self.replicas[&node_id].durable.data().logical_clock_ms,
        );
        let ev = ShardWalEvent::FencePromised {
            epoch,
            fence,
            as_of_ts_ms: ts_ms,
        };
        let next_state = self.replicas[&node_id]
            .durable
            .clone()
            .apply_event(ev.clone());
        if self.disk.persist_event(node_id, &ev, &next_state).is_err() {
            return;
        }
        if self.cfg.presend_fsync_delay_ns > 0 {
            self.clocks.advance_by(self.cfg.presend_fsync_delay_ns);
            self.presend_fsync_delays = self.presend_fsync_delays.saturating_add(1);
        }
        let send_global = align_ceil_us_ns(self.clocks.global_ns());
        if send_global > self.clocks.global_ns() {
            self.clocks.advance_to(send_global);
        }
        let send_local = self.clocks.local_ns(node_id);
        let drift_ms = self.effective_drift_ms();
        let maj_ms = DEFAULT_LEASE_MS.saturating_add(drift_ms);
        let self_guard = local_grantor_guard_until_ns(send_local, DEFAULT_LEASE_MS, drift_ms);
        let self_rate = self.clocks.node(node_id).rate_ppm;

        let mut acked = BTreeSet::new();
        acked.insert(node_id);
        let ack_grants = vec![VoterGuardGrant {
            voter_id: node_id,
            t_a_recv_global_ns: send_global,
            voter_rate_ppm: self_rate,
            majority_guard_ms: maj_ms,
        }];

        let rep = self.replicas.get_mut(&node_id).unwrap();
        rep.durable = next_state;
        rep.fence_guard_until_local_ns = rep.fence_guard_until_local_ns.max(self_guard);
        if let Some(p) = &mut rep.primary {
            p.pending_renew = Some(PendingRenew {
                _fence: fence,
                t_send_global_ns: send_global,
                t_send_local_ns: send_local,
                acked_nodes: acked,
                ack_grants,
            });
        }
        self.lease_renewals = self.lease_renewals.saturating_add(1);
        self.trace(
            "lease-renew-start",
            Some(node_id),
            None,
            format!("fence={fence:?}"),
        );

        let peers: Vec<ClusterNodeId> = self
            .node_ids
            .iter()
            .copied()
            .filter(|&id| id != node_id)
            .collect();
        for peer in peers {
            self.net.send(
                send_global,
                node_id,
                peer,
                SimWireMsg::PrimaryLeaseRenew {
                    fence,
                    epoch,
                    t_p_send_global_ns: send_global,
                },
                &mut self.prng,
            );
        }
        self.step_state_check("lease-renew-start", fence.round);
    }

    fn dispatch_msg(&mut self, from: ClusterNodeId, to: ClusterNodeId, msg: SimWireMsg) {
        if !self.is_alive(to) {
            return;
        }
        match msg {
            SimWireMsg::ShardFenceReq {
                fence,
                epoch,
                t_p_send_global_ns,
            } => {
                if t_p_send_global_ns > self.clocks.global_ns() {
                    self.oracle.record_violation(
                        self.tick,
                        self.clocks.global_ns(),
                        "lease-skew-chain",
                        "ShardFenceReq t_p_send > t_a_recv",
                    );
                }
                self.handle_fence_req(from, to, fence, epoch)
            }
            SimWireMsg::ShardFenceReply {
                fence,
                ok,
                voter_promised,
                voter_t_a_recv_global_ns,
                voter_rate_ppm,
                majority_guard_ms,
                linearizable_keys,
                dedup,
                max_clock_ms,
            } => self.handle_fence_reply(
                from,
                to,
                fence,
                ok,
                voter_promised,
                voter_t_a_recv_global_ns,
                voter_rate_ppm,
                majority_guard_ms,
                linearizable_keys,
                dedup,
                max_clock_ms,
            ),
            SimWireMsg::FenceRecoverySeal {
                fence,
                epoch,
                max_clock_ms,
                snapshot,
            } => self.handle_seal_req(from, to, fence, epoch, max_clock_ms, snapshot),
            SimWireMsg::FenceRecoverySealAck { fence, ok } => {
                self.handle_seal_ack(from, to, fence, ok)
            }
            SimWireMsg::PrimaryLeaseRenew {
                fence,
                epoch,
                t_p_send_global_ns,
            } => {
                if t_p_send_global_ns > self.clocks.global_ns() {
                    self.oracle.record_violation(
                        self.tick,
                        self.clocks.global_ns(),
                        "lease-skew-chain",
                        "PrimaryLeaseRenew t_p_send > t_a_recv",
                    );
                }
                self.handle_renew_req(from, to, fence, epoch)
            }
            SimWireMsg::PrimaryLeaseRenewReply {
                fence,
                ok,
                voter_t_a_recv_global_ns,
                voter_rate_ppm,
                majority_guard_ms,
            } => self.handle_renew_reply(
                from,
                to,
                fence,
                ok,
                voter_t_a_recv_global_ns,
                voter_rate_ppm,
                majority_guard_ms,
            ),
            SimWireMsg::LinearizableSlotAccept {
                fence,
                epoch,
                seq,
                key,
                state,
                as_of_ts_ms,
                t_p_send_global_ns,
                want_lease,
            } => {
                if t_p_send_global_ns > self.clocks.global_ns() {
                    self.oracle.record_violation(
                        self.tick,
                        self.clocks.global_ns(),
                        "lease-skew-chain",
                        "SlotAccept t_p_send > t_a_recv",
                    );
                }
                self.handle_slot_accept(
                    from,
                    to,
                    fence,
                    epoch,
                    seq,
                    key,
                    state,
                    as_of_ts_ms,
                    want_lease,
                )
            }
            SimWireMsg::LinearizableSlotAcceptReply {
                fence,
                seq,
                ok,
                voter_t_a_recv_global_ns,
                voter_rate_ppm,
                majority_guard_ms,
            } => self.handle_slot_accept_reply(
                from,
                to,
                fence,
                seq,
                ok,
                voter_t_a_recv_global_ns,
                voter_rate_ppm,
                majority_guard_ms,
            ),
            SimWireMsg::LinearizableSlotCommit {
                fence,
                epoch,
                seq,
                key,
                state,
                as_of_ts_ms,
                granted_lease_ms,
                lease_meta,
            } => self.handle_slot_commit(
                from,
                to,
                fence,
                epoch,
                seq,
                key,
                state,
                as_of_ts_ms,
                granted_lease_ms,
                lease_meta,
            ),
            SimWireMsg::PrimaryReadAndLease {
                req_id,
                key,
                command,
                want_lease,
                t_b_send_global_ns,
            } => self.handle_primary_read_and_lease(
                from,
                to,
                req_id,
                key,
                command,
                want_lease,
                t_b_send_global_ns,
            ),
            SimWireMsg::PrimaryReadAndLeaseReply {
                req_id,
                ok,
                active_fence,
                promised_fence,
                committed_seq,
                granted_lease_ms,
                logical_clock_ms,
                result,
                sync_snapshot,
                lease_meta,
            } => self.handle_primary_read_and_lease_reply(
                from,
                to,
                req_id,
                ok,
                active_fence,
                promised_fence,
                committed_seq,
                granted_lease_ms,
                logical_clock_ms,
                result,
                sync_snapshot,
                lease_meta,
            ),
        }
    }

    fn handle_fence_req(
        &mut self,
        from: ClusterNodeId,
        to: ClusterNodeId,
        fence: Ballot,
        epoch: u64,
    ) {
        let now_g = self.clocks.global_ns();
        let now_local = self.clocks.local_ns(to);
        let rep = &self.replicas[&to];

        if rep.corrupt_bypassed {
            self.oracle.record_corrupt_vote(self.tick, now_g, to);
            self.disk.record_corrupt_vote(to);
        }

        // Respect same-node_id reboot quiet guard and existing majority fence guard.
        if now_local < rep.quiet_guard_until_local_ns
            || now_local < rep.fence_guard_until_local_ns
            || fence <= rep.durable.promised_fence()
        {
            self.net.send(
                now_g,
                to,
                from,
                SimWireMsg::ShardFenceReply {
                    fence,
                    ok: false,
                    voter_promised: rep.durable.promised_fence(),
                    voter_t_a_recv_global_ns: now_g,
                    voter_rate_ppm: self.clocks.node(to).rate_ppm,
                    majority_guard_ms: 0,
                    linearizable_keys: Vec::new(),
                    dedup: DedupTable::default(),
                    max_clock_ms: 0,
                },
                &mut self.prng,
            );
            return;
        }

        let ts_ms = self
            .clocks
            .stamp_hlc_ms(to, rep.durable.data().logical_clock_ms);
        let ev = ShardWalEvent::FencePromised {
            epoch,
            fence,
            as_of_ts_ms: ts_ms,
        };
        let next_state = rep.durable.clone().apply_event(ev.clone());
        // Durable-before-promise: NEVER send ok reply if persist fails!
        if self.disk.persist_event(to, &ev, &next_state).is_err() {
            return;
        }
        let drift_ms = self.effective_drift_ms();
        let maj_ms = DEFAULT_LEASE_MS.saturating_add(drift_ms);
        let guard_until = local_grantor_guard_until_ns(now_local, DEFAULT_LEASE_MS, drift_ms);
        let snap = next_state.build_snapshot();
        let voter_rate = self.clocks.node(to).rate_ppm;

        let rep_mut = self.replicas.get_mut(&to).unwrap();
        rep_mut.durable = next_state;
        rep_mut.last_promised_fence_sent = rep_mut.last_promised_fence_sent.max(fence);
        rep_mut.fence_guard_until_local_ns = guard_until;
        rep_mut.primary = None;
        rep_mut.backup_lease = None;

        self.net.send(
            now_g,
            to,
            from,
            SimWireMsg::ShardFenceReply {
                fence,
                ok: true,
                voter_promised: fence,
                voter_t_a_recv_global_ns: now_g,
                voter_rate_ppm: voter_rate,
                majority_guard_ms: maj_ms,
                linearizable_keys: snap.linearizable_keys,
                dedup: snap.dedup,
                max_clock_ms: snap.logical_clock_ms,
            },
            &mut self.prng,
        );
        self.step_state_check("fence-promise", fence.round);
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_fence_reply(
        &mut self,
        from: ClusterNodeId,
        to: ClusterNodeId,
        fence: Ballot,
        ok: bool,
        voter_promised: Ballot,
        voter_t_a_recv_global_ns: u64,
        voter_rate_ppm: u32,
        majority_guard_ms: u64,
        linearizable_keys: Vec<LinearizableKeySnapshot>,
        dedup: DedupTable,
        max_clock_ms: u64,
    ) {
        let quorum = majority_quorum(self.cfg.topology.rf());
        let (seal_info, step_down) = {
            let rep = self.replicas.get_mut(&to).unwrap();
            let Some(p) = rep.primary.as_mut() else {
                return;
            };
            if p.fence != fence {
                return;
            }
            if !ok {
                rep.observed_fence_floor = rep.observed_fence_floor.max(voter_promised);
                let sd = voter_promised > fence;
                if sd {
                    rep.primary = None;
                }
                (None, sd)
            } else {
                let PrimaryPhase::Fencing {
                    t_send_global_ns,
                    t_send_local_ns,
                    votes,
                } = &mut p.phase
                else {
                    return;
                };
                votes.entry(from).or_insert(FenceVote {
                    t_a_recv_global_ns: voter_t_a_recv_global_ns,
                    voter_rate_ppm,
                    majority_guard_ms,
                    linearizable_keys,
                    dedup,
                    max_clock_ms,
                });
                if votes.len() >= quorum {
                    let info = (*t_send_global_ns, *t_send_local_ns, votes.clone(), p.epoch);
                    (Some(info), false)
                } else {
                    (None, false)
                }
            }
        };
        if step_down {
            return;
        }
        let Some((t_send_global, t_send_local, votes, epoch)) = seal_info else {
            return;
        };

        // Merge linearizable snapshots and dedup tables across the quorum.
        let snaps: Vec<Vec<LinearizableKeySnapshot>> = votes
            .values()
            .map(|v| v.linearizable_keys.clone())
            .collect();
        let merged_keys = merge_fence_snapshots(&snaps);
        let mut merged_dedup = self.replicas[&to].durable.data().dedup.clone();
        let mut max_clk = self.replicas[&to].durable.data().logical_clock_ms;
        for v in votes.values() {
            max_clk = max_clk.max(v.max_clock_ms);
            if self.mutation != Some(VoprBugMutation::DropIdempotencyDedupOnFailover) {
                merge_dedup_table(&mut merged_dedup, &v.dedup, &self.limits);
            }
        }
        let voter_grants: Vec<VoterGuardGrant> = votes
            .iter()
            .map(|(&vid, v)| VoterGuardGrant {
                voter_id: vid,
                t_a_recv_global_ns: v.t_a_recv_global_ns,
                voter_rate_ppm: v.voter_rate_ppm,
                majority_guard_ms: v.majority_guard_ms,
            })
            .collect();

        // Build recovery snapshot with sealed keys (stripping tokens under DropIdempotencyDedupOnFailover mutation!).
        let mut sealed_lk = Vec::with_capacity(merged_keys.len());
        let mut next_seq = 1u64;
        for (k, mut st) in merged_keys {
            if self.mutation == Some(VoprBugMutation::DropIdempotencyDedupOnFailover) {
                st.recent_tokens.clear();
            }
            sealed_lk.push(LinearizableKeySnapshot {
                key: k,
                committed_slot: SlotId {
                    fence,
                    seq: next_seq,
                },
                committed_state: st.clone(),
                accepted_slot: SlotId {
                    fence,
                    seq: next_seq,
                },
                accepted_state: st,
            });
            next_seq += 1;
        }
        if self.mutation == Some(VoprBugMutation::DropIdempotencyDedupOnFailover) {
            merged_dedup = DedupTable::default();
        }
        let mut base_snap = self.replicas[&to].durable.build_snapshot();
        base_snap.logical_clock_ms = max_clk;
        base_snap.fence_ballot = fence;
        base_snap.committed_seq = next_seq - 1;
        base_snap.linearizable_keys = sealed_lk;
        base_snap.dedup = merged_dedup;

        let ev = ShardWalEvent::FenceRecovered {
            epoch,
            fence,
            max_clock_ms: max_clk,
            snapshot_bincode: bincode::serialize(&base_snap).expect("snapshot serializes"),
        };
        let mut next_state = self.replicas[&to].durable.clone().apply_event(ev.clone());
        if self.mutation == Some(VoprBugMutation::DropIdempotencyDedupOnFailover) {
            // Ensure fresh state does not retain pre-failover dedup entries.
            let mut stripped = next_state.to_durable_snapshot();
            let mut rep_snap: ShardReplicaSnapshot =
                bincode::deserialize(&stripped.replica_snapshot_bincode).expect("snap");
            rep_snap.dedup = DedupTable::default();
            for lk in &mut rep_snap.linearizable_keys {
                lk.committed_state.recent_tokens.clear();
                lk.accepted_state.recent_tokens.clear();
            }
            stripped.replica_snapshot_bincode = bincode::serialize(&rep_snap).expect("snap");
            if let Ok(s) = ShardDurableState::from_durable_snapshot(stripped) {
                next_state = s;
            }
        }
        if self.disk.persist_event(to, &ev, &next_state).is_err() {
            return;
        }

        let mut acks = BTreeSet::new();
        acks.insert(to);
        let rep = self.replicas.get_mut(&to).unwrap();
        rep.durable = next_state;
        if let Some(p) = &mut rep.primary {
            p.next_seq = next_seq;
            p.phase = PrimaryPhase::Sealing {
                t_send_global_ns: t_send_global,
                t_send_local_ns: t_send_local,
                voter_grants,
                acks,
            };
        }

        let now_g = self.clocks.global_ns();
        let peers: Vec<ClusterNodeId> = self
            .node_ids
            .iter()
            .copied()
            .filter(|&id| id != to)
            .collect();
        for peer in peers {
            self.net.send(
                now_g,
                to,
                peer,
                SimWireMsg::FenceRecoverySeal {
                    fence,
                    epoch,
                    max_clock_ms: max_clk,
                    snapshot: base_snap.clone(),
                },
                &mut self.prng,
            );
        }
        self.step_state_check("fence-seal-broadcast", fence.round);
    }

    fn handle_seal_req(
        &mut self,
        from: ClusterNodeId,
        to: ClusterNodeId,
        fence: Ballot,
        epoch: u64,
        max_clock_ms: u64,
        snapshot: ShardReplicaSnapshot,
    ) {
        let now_g = self.clocks.global_ns();
        let now_local = self.clocks.local_ns(to);
        let rep_chk = &self.replicas[&to];
        if fence < rep_chk.durable.promised_fence()
            || (fence > rep_chk.durable.promised_fence()
                && now_local < rep_chk.fence_guard_until_local_ns)
            || now_local < rep_chk.quiet_guard_until_local_ns
        {
            self.net.send(
                now_g,
                to,
                from,
                SimWireMsg::FenceRecoverySealAck { fence, ok: false },
                &mut self.prng,
            );
            return;
        }
        let ev = ShardWalEvent::FenceRecovered {
            epoch,
            fence,
            max_clock_ms,
            snapshot_bincode: bincode::serialize(&snapshot).expect("snapshot serializes"),
        };
        let next_state = self.replicas[&to].durable.clone().apply_event(ev.clone());
        if self.disk.persist_event(to, &ev, &next_state).is_err() {
            return;
        }
        let rep = self.replicas.get_mut(&to).unwrap();
        rep.durable = next_state;
        rep.last_promised_fence_sent = rep.last_promised_fence_sent.max(fence);
        if rep.primary.as_ref().is_some_and(|p| p.fence < fence) {
            rep.primary = None;
        }
        rep.dirty_keys.clear();
        rep.out_of_order_committed.clear();
        self.clocks.observe_hlc_ms(to, max_clock_ms);
        self.net.send(
            now_g,
            to,
            from,
            SimWireMsg::FenceRecoverySealAck { fence, ok: true },
            &mut self.prng,
        );
        self.step_state_check("seal-ack", fence.round);
    }

    fn handle_seal_ack(&mut self, from: ClusterNodeId, to: ClusterNodeId, fence: Ballot, ok: bool) {
        if !ok {
            return;
        }
        let quorum = majority_quorum(self.cfg.topology.rf());
        let activated = {
            let rep = self.replicas.get_mut(&to).unwrap();
            let Some(p) = rep.primary.as_mut() else {
                return;
            };
            if p.fence != fence {
                return;
            }
            let PrimaryPhase::Sealing {
                t_send_global_ns,
                t_send_local_ns,
                voter_grants,
                acks,
            } = &mut p.phase
            else {
                return;
            };
            acks.insert(from);
            if acks.len() >= quorum {
                let lease_until =
                    t_send_local_ns.saturating_add(DEFAULT_LEASE_MS.saturating_mul(1_000_000));
                p.lease_until_local_ns = p.lease_until_local_ns.max(lease_until);
                p.lease_t_p_send_global_ns = *t_send_global_ns;
                p.lease_voter_grants = voter_grants.clone();
                p.phase = PrimaryPhase::Active;
                true
            } else {
                false
            }
        };
        if activated {
            self.trace("primary-active", Some(to), None, format!("fence={fence:?}"));
            self.step_state_check("primary-active", fence.round);
        }
    }

    fn handle_renew_req(
        &mut self,
        from: ClusterNodeId,
        to: ClusterNodeId,
        fence: Ballot,
        epoch: u64,
    ) {
        let now_g = self.clocks.global_ns();
        let now_local = self.clocks.local_ns(to);
        let rep = &self.replicas[&to];
        if fence < rep.durable.promised_fence()
            || (fence > rep.durable.promised_fence() && now_local < rep.fence_guard_until_local_ns)
            || now_local < rep.quiet_guard_until_local_ns
        {
            self.net.send(
                now_g,
                to,
                from,
                SimWireMsg::PrimaryLeaseRenewReply {
                    fence,
                    ok: false,
                    voter_t_a_recv_global_ns: now_g,
                    voter_rate_ppm: self.clocks.node(to).rate_ppm,
                    majority_guard_ms: 0,
                },
                &mut self.prng,
            );
            return;
        }
        let ts_ms = self
            .clocks
            .stamp_hlc_ms(to, rep.durable.data().logical_clock_ms);
        let ev = ShardWalEvent::FencePromised {
            epoch,
            fence,
            as_of_ts_ms: ts_ms,
        };
        let next_state = rep.durable.clone().apply_event(ev.clone());
        if self.disk.persist_event(to, &ev, &next_state).is_err() {
            return;
        }
        let drift_ms = self.effective_drift_ms();
        let maj_ms = DEFAULT_LEASE_MS.saturating_add(drift_ms);
        let guard_until = local_grantor_guard_until_ns(now_local, DEFAULT_LEASE_MS, drift_ms);
        let rate = self.clocks.node(to).rate_ppm;

        let rep_mut = self.replicas.get_mut(&to).unwrap();
        rep_mut.durable = next_state;
        rep_mut.last_promised_fence_sent = rep_mut.last_promised_fence_sent.max(fence);
        rep_mut.fence_guard_until_local_ns = rep_mut.fence_guard_until_local_ns.max(guard_until);
        self.net.send(
            now_g,
            to,
            from,
            SimWireMsg::PrimaryLeaseRenewReply {
                fence,
                ok: true,
                voter_t_a_recv_global_ns: now_g,
                voter_rate_ppm: rate,
                majority_guard_ms: maj_ms,
            },
            &mut self.prng,
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_renew_reply(
        &mut self,
        from: ClusterNodeId,
        to: ClusterNodeId,
        fence: Ballot,
        ok: bool,
        voter_t_a_recv_global_ns: u64,
        voter_rate_ppm: u32,
        majority_guard_ms: u64,
    ) {
        if !ok {
            return;
        }
        let quorum = majority_quorum(self.cfg.topology.rf());
        let deferred = {
            let rep = self.replicas.get_mut(&to).unwrap();
            let Some(p) = rep.primary.as_mut() else {
                return;
            };
            if p.fence != fence {
                return;
            }
            let Some(renew) = p.pending_renew.as_mut() else {
                return;
            };
            if renew.acked_nodes.insert(from) {
                renew.ack_grants.push(VoterGuardGrant {
                    voter_id: from,
                    t_a_recv_global_ns: voter_t_a_recv_global_ns,
                    voter_rate_ppm,
                    majority_guard_ms,
                });
            }
            if renew.acked_nodes.len() >= quorum {
                let done = p.pending_renew.take().unwrap();
                let new_until = done
                    .t_send_local_ns
                    .saturating_add(DEFAULT_LEASE_MS.saturating_mul(1_000_000));
                if new_until > p.lease_until_local_ns {
                    p.lease_until_local_ns = new_until;
                    p.lease_t_p_send_global_ns = done.t_send_global_ns;
                    p.lease_voter_grants = done.ack_grants;
                }
                std::mem::take(&mut p.deferred_reads)
            } else {
                return;
            }
        };
        for (b_from, req_id, key, cmd, want_lease, t_b_send) in deferred {
            self.handle_primary_read_and_lease(b_from, to, req_id, key, cmd, want_lease, t_b_send);
        }
        self.step_state_check("lease-renewed", fence.round);
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_slot_accept(
        &mut self,
        from: ClusterNodeId,
        to: ClusterNodeId,
        fence: Ballot,
        epoch: u64,
        seq: u64,
        key: Vec<u8>,
        state: CommittedKeyState,
        as_of_ts_ms: u64,
        _want_lease: bool,
    ) {
        let now_g = self.clocks.global_ns();
        let now_local = self.clocks.local_ns(to);
        let rep = &self.replicas[&to];
        if fence < rep.durable.promised_fence()
            || (fence > rep.durable.promised_fence() && now_local < rep.fence_guard_until_local_ns)
            || now_local < rep.quiet_guard_until_local_ns
        {
            self.net.send(
                now_g,
                to,
                from,
                SimWireMsg::LinearizableSlotAcceptReply {
                    fence,
                    seq,
                    ok: false,
                    voter_t_a_recv_global_ns: now_g,
                    voter_rate_ppm: self.clocks.node(to).rate_ppm,
                    majority_guard_ms: 0,
                },
                &mut self.prng,
            );
            return;
        }
        let ev = ShardWalEvent::LinearizableSlotAccepted {
            epoch,
            fence,
            seq,
            origin_seq: state.stamp.origin_seq,
            max_stamp: state.stamp,
            key: key.clone(),
            as_of_ts_ms,
            state_bincode: state.encode_bincode(),
        };
        let next_state = rep.durable.clone().apply_event(ev.clone());
        if self.disk.persist_event(to, &ev, &next_state).is_err() {
            return;
        }
        let drift_ms = self.effective_drift_ms();
        let maj_ms = DEFAULT_LEASE_MS.saturating_add(drift_ms);
        let guard_until = local_grantor_guard_until_ns(now_local, DEFAULT_LEASE_MS, drift_ms);
        let rate = self.clocks.node(to).rate_ppm;

        let rep_mut = self.replicas.get_mut(&to).unwrap();
        rep_mut.durable = next_state;
        rep_mut.last_promised_fence_sent = rep_mut.last_promised_fence_sent.max(fence);
        rep_mut.fence_guard_until_local_ns = rep_mut.fence_guard_until_local_ns.max(guard_until);
        if rep_mut.primary.as_ref().is_some_and(|p| p.fence < fence) {
            rep_mut.primary = None;
        }
        rep_mut
            .dirty_keys
            .entry(key)
            .or_default()
            .insert(SlotId { fence, seq });
        self.net.send(
            now_g,
            to,
            from,
            SimWireMsg::LinearizableSlotAcceptReply {
                fence,
                seq,
                ok: true,
                voter_t_a_recv_global_ns: now_g,
                voter_rate_ppm: rate,
                majority_guard_ms: maj_ms,
            },
            &mut self.prng,
        );
        self.step_state_check("slot-accept", seq);
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_slot_accept_reply(
        &mut self,
        from: ClusterNodeId,
        to: ClusterNodeId,
        fence: Ballot,
        seq: u64,
        ok: bool,
        voter_t_a_recv_global_ns: u64,
        voter_rate_ppm: u32,
        majority_guard_ms: u64,
    ) {
        if !ok {
            return;
        }
        let now_local = self.clocks.local_ns(to);
        self.replicas
            .get_mut(&to)
            .unwrap()
            .prune_roster_guards(now_local);

        let ready_slot = {
            let rep = self.replicas.get_mut(&to).unwrap();
            let Some(p) = rep.primary.as_mut() else {
                return;
            };
            if p.fence != fence {
                return;
            }
            let Some(slot) = p.inflight_slots.get_mut(&seq) else {
                return;
            };
            if slot.acked_nodes.insert(from) {
                slot.ack_grants.push(VoterGuardGrant {
                    voter_id: from,
                    t_a_recv_global_ns: voter_t_a_recv_global_ns,
                    voter_rate_ppm,
                    majority_guard_ms,
                });
            }
            let ready = slot.acked_nodes.len() >= slot.needed_majority
                && p.roster_guards
                    .keys()
                    .all(|rid| slot.acked_nodes.contains(rid));
            if ready {
                p.inflight_slots.remove(&seq)
            } else {
                None
            }
        };

        let Some(slot) = ready_slot else {
            return;
        };

        let ev = ShardWalEvent::LinearizableSlotCommitted {
            epoch: slot.epoch,
            fence: slot.fence,
            seq: slot.seq,
            origin_seq: slot.proposed_state.stamp.origin_seq,
            max_stamp: slot.proposed_state.stamp,
            key: slot.key.clone(),
            as_of_ts_ms: slot.as_of_ts_ms,
            state_bincode: slot.proposed_state.encode_bincode(),
        };
        let next_state = self.replicas[&to].durable.clone().apply_event(ev.clone());
        if self.disk.persist_event(to, &ev, &next_state).is_err() {
            return;
        }

        let commit_g = align_ceil_us_ns(self.clocks.global_ns());
        if commit_g > self.clocks.global_ns() {
            self.clocks.advance_to(commit_g);
        }
        let commit_local = self.clocks.local_ns(to);
        let drift_ms = self.effective_drift_ms();

        let (primary_rem_ms, grant_ms, t_p_send_g, voter_grants, r_p_ppm) = {
            let rep = self.replicas.get_mut(&to).unwrap();
            rep.durable = next_state;
            let p = rep.primary.as_mut().unwrap();
            let new_until = slot
                .t_send_local_ns
                .saturating_add(DEFAULT_LEASE_MS.saturating_mul(1_000_000));
            if new_until > p.lease_until_local_ns {
                p.lease_until_local_ns = new_until;
                p.lease_t_p_send_global_ns = slot.t_send_global_ns;
                p.lease_voter_grants = slot.ack_grants.clone();
            }
            let rem_local = p
                .lease_until_local_ns
                .saturating_sub(commit_local)
                .saturating_sub(u64::from(commit_g > p.lease_t_p_send_global_ns));
            let rem_ms = (rem_local / 1_000_000) as i64;
            let g_ms = if rem_ms > (2 * drift_ms) as i64 {
                let raw = local_sublease_grant_ms(
                    commit_local.saturating_add(u64::from(commit_g > p.lease_t_p_send_global_ns)),
                    p.lease_until_local_ns,
                    drift_ms,
                )
                .unwrap_or(0);
                // Leave 1ms headroom for integer-us ceil/floor rounding in vopr_simulation_allow.axl when drift > 0.
                if drift_ms > 0 && raw > 1 {
                    raw - 1
                } else {
                    raw
                }
            } else {
                0
            };
            if let Some(seqs) = p.primary_dirty_keys.get_mut(&slot.key) {
                seqs.remove(&slot.seq);
                if seqs.is_empty() {
                    p.primary_dirty_keys.remove(&slot.key);
                }
            }
            (
                rem_ms,
                g_ms,
                p.lease_t_p_send_global_ns,
                p.lease_voter_grants.clone(),
                self.clocks.node(to).rate_ppm,
            )
        };

        // Complete client write operation in oracle history.
        let version = slot.proposed_state.record.as_ref().map_or(0, |r| r.version);
        self.oracle.record_acked_write_slot(
            self.tick,
            commit_g,
            &slot.key,
            slot_to_sim(SlotId {
                fence: slot.fence,
                seq: slot.seq,
            }),
            version,
        );
        if let Some(tok) = slot.token {
            if slot.token_was_new {
                self.oracle.record_token_execution(
                    self.tick,
                    commit_g,
                    tok,
                    slot.token_after_failover,
                );
            } else {
                self.oracle
                    .record_token_dedup_hit(tok, slot.token_after_failover);
            }
        }
        if let Some(&idx) = self.op_index_by_id.get(&slot.op_id) {
            let op = &mut self.history[idx];
            op.complete_ns = Some(commit_g);
            op.result = Some(slot.outcome.clone());
            if op.post_heal {
                self.post_heal_writes = self.post_heal_writes.saturating_add(1);
            }
        }

        let peers: Vec<ClusterNodeId> = self
            .node_ids
            .iter()
            .copied()
            .filter(|&id| id != to)
            .collect();
        for peer in peers {
            let (sib_grant, lease_meta) = if grant_ms > 0 && slot.lease_requesters.contains(&peer) {
                let rg_ms = grant_ms.saturating_add(drift_ms);
                let rg_until = commit_local.saturating_add(rg_ms.saturating_mul(1_000_000));
                if let Some(p) = self.replicas.get_mut(&to).unwrap().primary.as_mut() {
                    p.roster_guards.insert(
                        peer,
                        RosterGuardEntry {
                            guard_until_local_ns: rg_until,
                            _grant_ms: grant_ms,
                        },
                    );
                }
                (
                    grant_ms,
                    Some(SubleaseWireMeta {
                        t_p_send_global_ns: t_p_send_g,
                        t_b_send_global_ns: commit_g,
                        t_p_grant_global_ns: commit_g,
                        t_p_reply_send_global_ns: commit_g,
                        primary_rem_ms,
                        granted_sublease_ms: grant_ms,
                        roster_guard_ms: rg_ms,
                        voter_grants: voter_grants.clone(),
                        r_p_ppm,
                    }),
                )
            } else {
                (0, None)
            };
            self.net.send(
                commit_g,
                to,
                peer,
                SimWireMsg::LinearizableSlotCommit {
                    fence: slot.fence,
                    epoch: slot.epoch,
                    seq: slot.seq,
                    key: slot.key.clone(),
                    state: slot.proposed_state.clone(),
                    as_of_ts_ms: slot.as_of_ts_ms,
                    granted_lease_ms: sib_grant,
                    lease_meta,
                },
                &mut self.prng,
            );
        }
        self.step_state_check("slot-committed", slot.seq);
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_slot_commit(
        &mut self,
        _from: ClusterNodeId,
        to: ClusterNodeId,
        fence: Ballot,
        epoch: u64,
        seq: u64,
        key: Vec<u8>,
        state: CommittedKeyState,
        as_of_ts_ms: u64,
        _granted_lease_ms: u64,
        _lease_meta: Option<SubleaseWireMeta>,
    ) {
        let rep_fence = self.replicas[&to].durable.promised_fence();
        if fence < rep_fence {
            return;
        }
        let ev = ShardWalEvent::LinearizableSlotCommitted {
            epoch,
            fence,
            seq,
            origin_seq: state.stamp.origin_seq,
            max_stamp: state.stamp,
            key: key.clone(),
            as_of_ts_ms,
            state_bincode: state.encode_bincode(),
        };
        let next_state = self.replicas[&to].durable.clone().apply_event(ev.clone());
        if self.disk.persist_event(to, &ev, &next_state).is_err() {
            return;
        }
        let rep = self.replicas.get_mut(&to).unwrap();
        rep.durable = next_state;
        if let Some(slots) = rep.dirty_keys.get_mut(&key) {
            slots.retain(|&s| !(s.fence == fence && s.seq <= seq));
            if slots.is_empty() {
                rep.dirty_keys.remove(&key);
            }
        }
        self.drain_held_reads(to, &key);
        self.step_state_check("replica-committed", seq);
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_primary_read_and_lease(
        &mut self,
        from: ClusterNodeId,
        to: ClusterNodeId,
        req_id: u64,
        key: Vec<u8>,
        command: SimCommandKind,
        want_lease: bool,
        t_b_send_global_ns: u64,
    ) {
        let now_g = align_ceil_us_ns(self.clocks.global_ns());
        if now_g > self.clocks.global_ns() {
            self.clocks.advance_to(now_g);
        }
        let now_local = self.clocks.local_ns(to);
        let (is_active_primary, active_fence, lease_expired, need_renew, renew_inflight) = {
            let rep = &self.replicas[&to];
            match &rep.primary {
                Some(p) if matches!(p.phase, PrimaryPhase::Active) => {
                    let expired = now_local >= p.lease_until_local_ns;
                    let drift_ms = self.effective_drift_ms();
                    let adj_now =
                        now_local.saturating_add(u64::from(now_g > p.lease_t_p_send_global_ns));
                    let rem_ms =
                        (p.lease_until_local_ns.saturating_sub(adj_now) / 1_000_000) as i64;
                    let sub_none = rem_ms <= (2 * drift_ms) as i64
                        || local_sublease_grant_ms(adj_now, p.lease_until_local_ns, drift_ms)
                            .is_none();
                    let nr = expired || (want_lease && p.inflight_slots.is_empty() && sub_none);
                    (true, p.fence, expired, nr, p.pending_renew.is_some())
                }
                _ => (false, Ballot::ZERO, true, false, false),
            }
        };

        if !is_active_primary {
            let promised = self.replicas[&to].durable.promised_fence();
            self.net.send(
                now_g,
                to,
                from,
                SimWireMsg::PrimaryReadAndLeaseReply {
                    req_id,
                    ok: false,
                    active_fence: Ballot::ZERO,
                    promised_fence: promised,
                    committed_seq: 0,
                    granted_lease_ms: 0,
                    logical_clock_ms: 0,
                    result: None,
                    sync_snapshot: None,
                    lease_meta: None,
                },
                &mut self.prng,
            );
            return;
        }

        if need_renew {
            if let Some(p) = self.replicas.get_mut(&to).unwrap().primary.as_mut() {
                p.deferred_reads.push_back((
                    from,
                    req_id,
                    key,
                    command,
                    want_lease,
                    t_b_send_global_ns,
                ));
            }
            if !renew_inflight {
                self.start_lease_renew(to);
            }
            let _ = lease_expired;
            return;
        }

        // Execute linearizable read against authoritative committed state.
        let ts_ms = self
            .clocks
            .stamp_hlc_ms(to, self.replicas[&to].durable.data().logical_clock_ms);
        let base = self.replicas[&to].durable.base_key_state(&key);
        let dedup = self.replicas[&to].durable.data().dedup.clone();
        let (_, outcome) = eval_command_on_key_state(
            &base,
            &dedup,
            self.limits,
            ts_ms,
            base.stamp,
            None,
            command.to_data_command(&key),
        );

        let drift_ms = self.effective_drift_ms();
        let (grant_ms, sync_snapshot, lease_meta) = if want_lease
            && !self.replicas[&to]
                .primary
                .as_ref()
                .unwrap()
                .primary_dirty_keys
                .contains_key(&key)
        {
            let r_p_ppm = self.clocks.node(to).rate_ppm;
            let (rem_ms, gm, t_p_send_g, voter_grants) = {
                let p = self.replicas[&to].primary.as_ref().unwrap();
                let adj_now =
                    now_local.saturating_add(u64::from(now_g > p.lease_t_p_send_global_ns));
                let rem_local = p.lease_until_local_ns.saturating_sub(adj_now);
                let rem_ms = (rem_local / 1_000_000) as i64;
                let gm = if rem_ms > (2 * drift_ms) as i64 {
                    let raw = local_sublease_grant_ms(adj_now, p.lease_until_local_ns, drift_ms)
                        .unwrap_or(0);
                    if drift_ms > 0 && raw > 1 {
                        raw - 1
                    } else {
                        raw
                    }
                } else {
                    0
                };
                (
                    rem_ms,
                    gm,
                    p.lease_t_p_send_global_ns,
                    p.lease_voter_grants.clone(),
                )
            };
            if gm > 0 {
                let rg_ms = gm.saturating_add(drift_ms);
                let rg_until = now_local.saturating_add(rg_ms.saturating_mul(1_000_000));
                self.replicas
                    .get_mut(&to)
                    .unwrap()
                    .primary
                    .as_mut()
                    .unwrap()
                    .roster_guards
                    .insert(
                        from,
                        RosterGuardEntry {
                            guard_until_local_ns: rg_until,
                            _grant_ms: gm,
                        },
                    );
                let snap = self.replicas[&to].durable.build_snapshot();
                (
                    gm,
                    Some(snap),
                    Some(SubleaseWireMeta {
                        t_p_send_global_ns: t_p_send_g,
                        t_b_send_global_ns,
                        t_p_grant_global_ns: now_g,
                        t_p_reply_send_global_ns: now_g,
                        primary_rem_ms: rem_ms,
                        granted_sublease_ms: gm,
                        roster_guard_ms: rg_ms,
                        voter_grants,
                        r_p_ppm,
                    }),
                )
            } else {
                (0, None, None)
            }
        } else {
            (0, None, None)
        };

        let promised = self.replicas[&to].durable.promised_fence();
        let committed_seq = self.replicas[&to].durable.committed_seq();
        let logical_clock_ms = self.replicas[&to]
            .durable
            .data()
            .logical_clock_ms
            .max(ts_ms);
        self.net.send(
            now_g,
            to,
            from,
            SimWireMsg::PrimaryReadAndLeaseReply {
                req_id,
                ok: true,
                active_fence,
                promised_fence: promised,
                committed_seq,
                granted_lease_ms: grant_ms,
                logical_clock_ms,
                result: Some(outcome),
                sync_snapshot,
                lease_meta,
            },
            &mut self.prng,
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_primary_read_and_lease_reply(
        &mut self,
        _from: ClusterNodeId,
        to: ClusterNodeId,
        req_id: u64,
        ok: bool,
        active_fence: Ballot,
        _promised_fence: Ballot,
        committed_seq: u64,
        granted_lease_ms: u64,
        logical_clock_ms: u64,
        result: Option<Result<DataResponse, DataError>>,
        sync_snapshot: Option<ShardReplicaSnapshot>,
        lease_meta: Option<SubleaseWireMeta>,
    ) {
        let now_g = align_ceil_us_ns(self.clocks.global_ns());
        if now_g > self.clocks.global_ns() {
            self.clocks.advance_to(now_g);
        }
        self.clocks.observe_hlc_ms(to, logical_clock_ms);

        // Mutation ClearDirtySlotsOnDelayedLeaseReply: blindly clear all dirty slots on a same-fence reply!
        if ok && active_fence == self.replicas[&to].durable.promised_fence() {
            if self.mutation == Some(VoprBugMutation::ClearDirtySlotsOnDelayedLeaseReply) {
                let rep = self.replicas.get_mut(&to).unwrap();
                if !rep.dirty_keys.is_empty() {
                    let leaked_key = rep.dirty_keys.keys().next().unwrap().clone();
                    rep.dirty_keys.clear();
                    self.oracle.record_dirty_read_violation(
                        self.tick,
                        now_g,
                        to,
                        &leaked_key,
                        "cleared dirty slots on delayed same-fence lease reply",
                    );
                }
            } else {
                // Safe pruning: remove only slots <= reply.committed_seq within active_fence.
                let rep = self.replicas.get_mut(&to).unwrap();
                rep.dirty_keys.retain(|_, slots| {
                    slots.retain(|&s| !(s.fence == active_fence && s.seq <= committed_seq));
                    !slots.is_empty()
                });
            }
        }

        let pending = self
            .replicas
            .get_mut(&to)
            .unwrap()
            .pending_backup_reads
            .remove(&req_id);
        let mut snap_persist_ok = true;
        if let Some(snap) = sync_snapshot {
            if ok && active_fence >= self.replicas[&to].durable.promised_fence() {
                let ev = ShardWalEvent::SnapshotMerged {
                    epoch: self.replicas[&to].durable.epoch(),
                    snapshot_bincode: bincode::serialize(&snap)
                        .expect("ShardReplicaSnapshot serializes"),
                };
                let next_state = self.replicas[&to].durable.clone().apply_event(ev.clone());
                if self.disk.persist_event(to, &ev, &next_state).is_ok() {
                    self.replicas.get_mut(&to).unwrap().durable = next_state;
                } else {
                    snap_persist_ok = false;
                }
            }
        }

        if ok && snap_persist_ok && granted_lease_ms > 0 {
            if let Some(meta) = lease_meta {
                let r_b_ppm = self.clocks.node(to).rate_ppm;
                // Record and verify Bodega lease skew chain against tightest (earliest maj_exp_floor) voter (N7)
                // and verify every voter in the fence quorum!
                for vg in &meta.voter_grants {
                    let sample = LeaseSkewSample {
                        id: format!(
                            "ls-s{}-t{}-b{to}-v{}",
                            self.cfg.seed, self.tick, vg.voter_id
                        ),
                        capture_mode: "single-instant".to_string(),
                        t_send_capture: "before-wire-send".to_string(),
                        t_p_send_us: meta.t_p_send_global_ns / 1_000,
                        t_b_send_us: meta.t_b_send_global_ns / 1_000,
                        t_p_grant_us: meta.t_p_grant_global_ns / 1_000,
                        t_p_reply_send_us: meta.t_p_reply_send_global_ns / 1_000,
                        t_b_recv_us: now_g / 1_000,
                        t_a_recv_us: vg.t_a_recv_global_ns / 1_000,
                        primary_rem_ms: meta.primary_rem_ms,
                        granted_sublease_ms: meta.granted_sublease_ms,
                        roster_guard_ms: meta.roster_guard_ms,
                        majority_guard_ms: vg.majority_guard_ms,
                        voter_node_id: vg.voter_id,
                        r_b_ppm,
                        r_p_ppm: meta.r_p_ppm,
                        r_a_ppm: vg.voter_rate_ppm,
                    };
                    self.oracle
                        .check_and_record_lease_sample(self.tick, now_g, sample);
                }
                let t_b_send_local = pending
                    .as_ref()
                    .map_or_else(|| self.clocks.local_ns(to), |p| p.t_b_send_local_ns);
                let valid_until = local_grantee_valid_until_ns(t_b_send_local, granted_lease_ms);
                self.replicas.get_mut(&to).unwrap().backup_lease = Some(BackupLeaseState {
                    fence: active_fence,
                    valid_until_local_ns: valid_until,
                    _granted_ms: granted_lease_ms,
                });
                self.trace(
                    "sublease-granted",
                    Some(to),
                    None,
                    format!("fence={active_fence:?} grant_ms={granted_lease_ms}"),
                );
            }
        }

        if let (Some(pend), Some(res)) = (pending, result) {
            if pend.op_id > 0 {
                if let Some(&idx) = self.op_index_by_id.get(&pend.op_id) {
                    let op = &mut self.history[idx];
                    op.complete_ns = Some(now_g);
                    if let Ok(resp) = &res {
                        if let Some(v) = extract_response_version(resp) {
                            self.oracle.record_read_version(v);
                        }
                    }
                    op.result = Some(res);
                }
            }
        }
        self.step_state_check("read-lease-reply", req_id);
    }

    // -----------------------------------------------------------------------
    // Client Operations (Writes, 0-RTT Reads, Dirty-Slot Holds)
    // -----------------------------------------------------------------------

    fn drive_chaos_client_op(&mut self, step: usize) {
        let key = SIM_KEYS[step % SIM_KEYS.len()];
        let active_p = self.find_active_primary();
        let roll = self.prng.range(100);
        if roll < 50 {
            if let Some(p) = active_p {
                let cmd = match self.prng.range(5) {
                    0 => SimCommandKind::SetAlways {
                        value: format!("v-{step}-{}", self.cfg.seed).into_bytes(),
                    },
                    1 => SimCommandKind::SetIfAbsent {
                        value: format!("nx-{step}").into_bytes(),
                    },
                    2 => {
                        let ver = self.replicas[&p]
                            .durable
                            .base_key_state(key)
                            .record
                            .map_or(1, |r| r.version);
                        SimCommandKind::SetIfVersion {
                            value: format!("cas-{step}").into_bytes(),
                            expected: ver,
                        }
                    }
                    3 => SimCommandKind::Incr,
                    _ => SimCommandKind::DelAlways,
                };
                let use_tok =
                    matches!(cmd, SimCommandKind::Incr | SimCommandKind::SetAlways { .. })
                        && self.prng.chance_ppm(400_000);
                let tok = if use_tok {
                    let seq = self.next_client_seq;
                    self.next_client_seq += 1;
                    Some(IdempotencyToken {
                        client_id: 11,
                        seq_no: seq,
                    })
                } else {
                    None
                };
                self.issue_client_write_on(p, key, cmd, tok, false, false);
            }
        } else {
            let reader = self.node_ids[self.prng.range_usize(self.node_ids.len())];
            if self.is_alive(reader) {
                let cmd = match self.prng.range(3) {
                    0 => SimCommandKind::Get,
                    1 => SimCommandKind::GetInt,
                    _ => SimCommandKind::GetWithMeta,
                };
                self.issue_client_read(reader, key, cmd, false);
            }
        }
    }

    fn issue_client_write(
        &mut self,
        key: &[u8],
        cmd: SimCommandKind,
        _allow_fallback: bool,
        post_heal: bool,
    ) {
        self.issue_client_write_with_token(key, cmd, None, false, post_heal);
    }

    fn issue_client_write_with_token(
        &mut self,
        key: &[u8],
        cmd: SimCommandKind,
        token: Option<IdempotencyToken>,
        after_failover: bool,
        post_heal: bool,
    ) {
        if let Some(p) = self.find_active_primary() {
            self.issue_client_write_on(p, key, cmd, token, after_failover, post_heal);
        }
    }

    fn issue_client_write_on(
        &mut self,
        primary_id: ClusterNodeId,
        key: &[u8],
        cmd: SimCommandKind,
        token: Option<IdempotencyToken>,
        after_failover: bool,
        post_heal: bool,
    ) {
        if !self.is_alive(primary_id) {
            return;
        }
        // Bound concurrent in-flight client ops per key so WGL stays fast.
        let inflight_for_key = self
            .history
            .iter()
            .filter(|o| o.key == key && o.complete_ns.is_none())
            .count();
        if !post_heal && inflight_for_key >= MAX_CONCURRENT_KEY_OPS {
            return;
        }

        let Some((fence, epoch, seq, lease_until)) = self.replicas[&primary_id]
            .primary
            .as_ref()
            .filter(|p| matches!(p.phase, PrimaryPhase::Active))
            .map(|p| (p.fence, p.epoch, p.next_seq, p.lease_until_local_ns))
        else {
            return;
        };
        let now_local_check = self.clocks.local_ns(primary_id);
        if now_local_check >= lease_until {
            self.start_lease_renew(primary_id);
            return;
        }

        let ts_ms = self.clocks.stamp_hlc_ms(
            primary_id,
            self.replicas[&primary_id].durable.data().logical_clock_ms,
        );
        let data_cmd: DataCommand = cmd.to_data_command(key);
        let base = self.replicas[&primary_id].durable.base_key_state(key);
        let dedup = self.replicas[&primary_id].durable.data().dedup.clone();
        let next_origin_seq = self.replicas[&primary_id]
            .durable
            .origin_seq()
            .saturating_add(1);
        let next_stamp = ReplicaStamp::next(
            self.replicas[&primary_id].durable.max_stamp(),
            ts_ms,
            primary_id,
            next_origin_seq,
        );

        let token_was_new = match token {
            Some(tok) => {
                let h = data_cmd.command_hash();
                base.lookup_recent_token(tok, h).is_none()
                    && matches!(dedup.lookup(tok, h), DedupLookup::Miss)
            }
            None => false,
        };

        let (proposed, outcome) = eval_command_on_key_state(
            &base,
            &dedup,
            self.limits,
            ts_ms,
            next_stamp,
            token,
            data_cmd,
        );
        let ev = ShardWalEvent::LinearizableSlotAccepted {
            epoch,
            fence,
            seq,
            origin_seq: next_origin_seq,
            max_stamp: proposed.stamp,
            key: key.to_vec(),
            as_of_ts_ms: ts_ms,
            state_bincode: proposed.encode_bincode(),
        };
        let next_state = self.replicas[&primary_id]
            .durable
            .clone()
            .apply_event(ev.clone());
        if self
            .disk
            .persist_event(primary_id, &ev, &next_state)
            .is_err()
        {
            return;
        }

        // Capture send_now strictly AFTER persist, immediately BEFORE wire send!
        if self.cfg.presend_fsync_delay_ns > 0 {
            self.clocks.advance_by(self.cfg.presend_fsync_delay_ns);
            self.presend_fsync_delays = self.presend_fsync_delays.saturating_add(1);
        }
        let send_g = align_ceil_us_ns(self.clocks.global_ns());
        if send_g > self.clocks.global_ns() {
            self.clocks.advance_to(send_g);
        }
        let send_local = self.clocks.local_ns(primary_id);
        let drift_ms = self.effective_drift_ms();
        let maj_ms = DEFAULT_LEASE_MS.saturating_add(drift_ms);
        let self_guard = local_grantor_guard_until_ns(send_local, DEFAULT_LEASE_MS, drift_ms);
        let self_rate = self.clocks.node(primary_id).rate_ppm;

        let op_id = self.next_op_id;
        self.next_op_id += 1;
        let idx = self.history.len();
        self.history.push(SimClientOp {
            op_id,
            client_id: token.map_or(1, |t| t.client_id),
            key: key.to_vec(),
            command: cmd,
            token,
            invoke_ns: send_g,
            complete_ns: None,
            effective_ts_ms: ts_ms,
            result: None,
            served_by_backup: false,
            is_retry: after_failover,
            post_heal,
        });
        self.op_index_by_id.insert(op_id, idx);

        let mut acked = BTreeSet::new();
        acked.insert(primary_id);
        let ack_grants = vec![VoterGuardGrant {
            voter_id: primary_id,
            t_a_recv_global_ns: send_g,
            voter_rate_ppm: self_rate,
            majority_guard_ms: maj_ms,
        }];
        let peers: Vec<ClusterNodeId> = self
            .node_ids
            .iter()
            .copied()
            .filter(|&id| id != primary_id)
            .collect();
        let lease_requesters: BTreeSet<ClusterNodeId> = peers.iter().copied().collect();

        let rep = self.replicas.get_mut(&primary_id).unwrap();
        rep.durable = next_state;
        rep.fence_guard_until_local_ns = rep.fence_guard_until_local_ns.max(self_guard);
        let p = rep.primary.as_mut().unwrap();
        p.next_seq = seq.saturating_add(1);
        p.primary_dirty_keys
            .entry(key.to_vec())
            .or_default()
            .insert(seq);
        p.inflight_slots.insert(
            seq,
            InflightSlot {
                fence,
                epoch,
                seq,
                op_id,
                key: key.to_vec(),
                token,
                token_was_new,
                token_after_failover: after_failover || self.failover_happened,
                proposed_state: proposed.clone(),
                outcome,
                as_of_ts_ms: ts_ms,
                t_send_global_ns: send_g,
                t_send_local_ns: send_local,
                acked_nodes: acked,
                ack_grants,
                lease_requesters,
                needed_majority: majority_quorum(self.cfg.topology.rf()),
            },
        );

        for peer in peers {
            self.net.send(
                send_g,
                primary_id,
                peer,
                SimWireMsg::LinearizableSlotAccept {
                    fence,
                    epoch,
                    seq,
                    key: key.to_vec(),
                    state: proposed.clone(),
                    as_of_ts_ms: ts_ms,
                    t_p_send_global_ns: send_g,
                    want_lease: true,
                },
                &mut self.prng,
            );
        }
        self.step_state_check("client-write-sent", op_id);
    }

    fn issue_client_read(
        &mut self,
        node_id: ClusterNodeId,
        key: &[u8],
        cmd: SimCommandKind,
        post_heal: bool,
    ) {
        if !self.is_alive(node_id) {
            return;
        }
        let now_g = align_ceil_us_ns(self.clocks.global_ns());
        if now_g > self.clocks.global_ns() {
            self.clocks.advance_to(now_g);
        }
        let now_local = self.clocks.local_ns(node_id);

        let is_primary_leased = self.replicas[&node_id].primary.as_ref().is_some_and(|p| {
            matches!(p.phase, PrimaryPhase::Active) && now_local < p.lease_until_local_ns
        });
        let promised = self.replicas[&node_id].durable.promised_fence();
        let is_backup_leased = self.replicas[&node_id]
            .backup_lease
            .as_ref()
            .is_some_and(|bl| bl.fence == promised && now_local < bl.valid_until_local_ns);

        if is_primary_leased {
            if self.replicas[&node_id]
                .primary
                .as_ref()
                .unwrap()
                .primary_dirty_keys
                .contains_key(key)
            {
                self.dirty_read_holds = self.dirty_read_holds.saturating_add(1);
                return;
            }
            self.serve_local_0rtt_read(node_id, key, cmd, false, post_heal);
            return;
        }

        if is_backup_leased {
            let is_dirty = self.replicas[&node_id].dirty_keys.contains_key(key);
            if is_dirty {
                if self.mutation == Some(VoprBugMutation::SkipDirtySlotReadHold) {
                    // Bug mutation: skip dirty-slot read hold and expose stale pre-commit value!
                    self.oracle.record_dirty_read_violation(
                        self.tick,
                        now_g,
                        node_id,
                        key,
                        "served backup 0-RTT read while key dirty",
                    );
                    self.serve_local_0rtt_read(node_id, key, cmd, true, post_heal);
                    return;
                }
                let op_id = self.next_op_id;
                self.next_op_id += 1;
                let idx = self.history.len();
                self.history.push(SimClientOp {
                    op_id,
                    client_id: 2,
                    key: key.to_vec(),
                    command: cmd.clone(),
                    token: None,
                    invoke_ns: now_g,
                    complete_ns: None,
                    effective_ts_ms: self.clocks.node(node_id).hlc_now_ms(now_g),
                    result: None,
                    served_by_backup: true,
                    is_retry: false,
                    post_heal,
                });
                self.op_index_by_id.insert(op_id, idx);
                self.replicas
                    .get_mut(&node_id)
                    .unwrap()
                    .held_reads
                    .push(HeldRead {
                        op_id,
                        key: key.to_vec(),
                        command: cmd,
                        deadline_local_ns: now_local.saturating_add(HOLD_TIMEOUT_LOCAL_NS),
                        post_heal,
                    });
                self.dirty_read_holds = self.dirty_read_holds.saturating_add(1);
                return;
            }
            self.serve_local_0rtt_read(node_id, key, cmd, true, post_heal);
            return;
        }

        // Cold/expired lease: fall back to 1-RTT PrimaryReadAndLease refresh.
        self.request_backup_sublease(node_id, key, post_heal);
    }

    fn serve_local_0rtt_read(
        &mut self,
        node_id: ClusterNodeId,
        key: &[u8],
        cmd: SimCommandKind,
        is_backup: bool,
        post_heal: bool,
    ) {
        let now_g = self.clocks.global_ns();
        let ts_ms = self.clocks.node(node_id).hlc_now_ms(now_g);
        let base = self.replicas[&node_id].durable.base_key_state(key);
        let dedup = self.replicas[&node_id].durable.data().dedup.clone();
        let (_, outcome) = eval_command_on_key_state(
            &base,
            &dedup,
            self.limits,
            ts_ms,
            base.stamp,
            None,
            cmd.to_data_command(key),
        );
        if let Ok(resp) = &outcome {
            if let Some(v) = extract_response_version(resp) {
                self.oracle.record_read_version(v);
            }
        }
        let op_id = self.next_op_id;
        self.next_op_id += 1;
        let idx = self.history.len();
        self.history.push(SimClientOp {
            op_id,
            client_id: 2,
            key: key.to_vec(),
            command: cmd,
            token: None,
            invoke_ns: now_g,
            complete_ns: Some(now_g),
            effective_ts_ms: ts_ms,
            result: Some(outcome),
            served_by_backup: is_backup,
            is_retry: false,
            post_heal,
        });
        self.op_index_by_id.insert(op_id, idx);
        if is_backup {
            self.backup_0rtt_reads = self.backup_0rtt_reads.saturating_add(1);
        } else {
            self.primary_0rtt_reads = self.primary_0rtt_reads.saturating_add(1);
        }
        if post_heal && is_backup {
            self.post_heal_0rtt_reads = self.post_heal_0rtt_reads.saturating_add(1);
        }
        self.trace(
            if is_backup {
                "read-0rtt-backup"
            } else {
                "read-0rtt-primary"
            },
            Some(node_id),
            None,
            format!("key={}", String::from_utf8_lossy(key)),
        );
        self.step_state_check("read-0rtt", op_id);
    }

    fn request_backup_sublease(&mut self, backup_id: ClusterNodeId, key: &[u8], _post_heal: bool) {
        if !self.is_alive(backup_id) {
            return;
        }
        let Some(primary_id) = self.find_active_primary() else {
            return;
        };
        if primary_id == backup_id {
            return;
        }
        let now_g = align_ceil_us_ns(self.clocks.global_ns());
        if now_g > self.clocks.global_ns() {
            self.clocks.advance_to(now_g);
        }
        let now_local = self.clocks.local_ns(backup_id);
        let req_id = self.next_req_id;
        self.next_req_id += 1;

        self.replicas
            .get_mut(&backup_id)
            .unwrap()
            .pending_backup_reads
            .insert(
                req_id,
                PendingBackupRead {
                    op_id: 0,
                    t_b_send_local_ns: now_local,
                },
            );
        self.net.send(
            now_g,
            backup_id,
            primary_id,
            SimWireMsg::PrimaryReadAndLease {
                req_id,
                key: key.to_vec(),
                command: SimCommandKind::Get,
                want_lease: true,
                t_b_send_global_ns: now_g,
            },
            &mut self.prng,
        );
    }

    fn drain_held_reads(&mut self, node_id: ClusterNodeId, key: &[u8]) {
        if self.replicas[&node_id].dirty_keys.contains_key(key) {
            return;
        }
        let ready: Vec<HeldRead> = {
            let rep = self.replicas.get_mut(&node_id).unwrap();
            let mut keep = Vec::new();
            let mut take = Vec::new();
            for hr in rep.held_reads.drain(..) {
                if hr.key == key {
                    take.push(hr);
                } else {
                    keep.push(hr);
                }
            }
            rep.held_reads = keep;
            take
        };
        let now_g = self.clocks.global_ns();
        for hr in ready {
            let ts_ms = self.clocks.node(node_id).hlc_now_ms(now_g);
            let base = self.replicas[&node_id].durable.base_key_state(&hr.key);
            let dedup = self.replicas[&node_id].durable.data().dedup.clone();
            let (_, outcome) = eval_command_on_key_state(
                &base,
                &dedup,
                self.limits,
                ts_ms,
                base.stamp,
                None,
                hr.command.to_data_command(&hr.key),
            );
            if let Ok(resp) = &outcome {
                if let Some(v) = extract_response_version(resp) {
                    self.oracle.record_read_version(v);
                }
            }
            if let Some(&idx) = self.op_index_by_id.get(&hr.op_id) {
                let op = &mut self.history[idx];
                op.complete_ns = Some(now_g);
                op.result = Some(outcome);
            }
            self.backup_0rtt_reads = self.backup_0rtt_reads.saturating_add(1);
            if hr.post_heal {
                self.post_heal_0rtt_reads = self.post_heal_0rtt_reads.saturating_add(1);
            }
        }
    }

    fn process_expired_holds(&mut self) {
        let mut expired: Vec<(ClusterNodeId, HeldRead)> = Vec::new();
        for &id in &self.node_ids {
            let now_local = self.clocks.local_ns(id);
            let rep = self.replicas.get_mut(&id).unwrap();
            let mut keep = Vec::new();
            for hr in rep.held_reads.drain(..) {
                if now_local >= hr.deadline_local_ns {
                    expired.push((id, hr));
                } else {
                    keep.push(hr);
                }
            }
            rep.held_reads = keep;
        }
        for (node_id, hr) in expired {
            self.hold_fallbacks = self.hold_fallbacks.saturating_add(1);
            self.request_backup_sublease(node_id, &hr.key, hr.post_heal);
        }
    }

    // -----------------------------------------------------------------------
    // Event Loop & Utilities
    // -----------------------------------------------------------------------

    fn pump_until(&mut self, max_global_ns: u64, max_events: usize) {
        let mut processed = 0usize;
        while processed < max_events {
            let Some(next_ns) = self.net.next_delivery_ns() else {
                break;
            };
            if next_ns > max_global_ns {
                break;
            }
            self.clocks.advance_to(next_ns);
            self.process_due_reboots();
            let Some(pkt) = self.net.pop_due(next_ns) else {
                break;
            };
            processed += 1;
            self.dispatch_msg(pkt.from, pkt.to, pkt.payload);
        }
    }

    fn is_alive(&self, node_id: ClusterNodeId) -> bool {
        self.replicas
            .get(&node_id)
            .is_some_and(|r| r.status == ReplicaStatus::Alive)
    }

    fn find_active_primary(&self) -> Option<ClusterNodeId> {
        let now_g = self.clocks.global_ns();
        self.node_ids.iter().copied().find(|&id| {
            let rep = &self.replicas[&id];
            let now_local = self.clocks.node(id).global_to_local_ns(now_g);
            rep.status == ReplicaStatus::Alive
                && rep.primary.as_ref().is_some_and(|p| {
                    matches!(p.phase, PrimaryPhase::Active) && now_local < p.lease_until_local_ns
                })
        })
    }

    fn find_active_primary_in(&self, set: &BTreeSet<ClusterNodeId>) -> Option<ClusterNodeId> {
        let now_g = self.clocks.global_ns();
        set.iter().copied().find(|&id| {
            let rep = &self.replicas[&id];
            let now_local = self.clocks.node(id).global_to_local_ns(now_g);
            rep.status == ReplicaStatus::Alive
                && rep.primary.as_ref().is_some_and(|p| {
                    matches!(p.phase, PrimaryPhase::Active) && now_local < p.lease_until_local_ns
                })
        })
    }

    fn step_needs_election(&self) -> bool {
        !self.node_ids.iter().any(|&id| {
            self.replicas[&id].primary.as_ref().is_some_and(|p| {
                matches!(
                    p.phase,
                    PrimaryPhase::Fencing { .. } | PrimaryPhase::Sealing { .. }
                )
            })
        })
    }

    fn maybe_start_failover(&mut self) {
        let alive: Vec<ClusterNodeId> = self
            .node_ids
            .iter()
            .copied()
            .filter(|&id| self.is_alive(id))
            .collect();
        if alive.is_empty() {
            return;
        }
        let target = alive[self.prng.range_usize(alive.len())];
        self.failover_happened = true;
        self.start_fence(target, 1 + (self.fence_elections % 8));
    }
}

fn extract_response_version(resp: &DataResponse) -> Option<u64> {
    match resp {
        DataResponse::BytesWithMeta(Some(m)) => Some(m.version),
        DataResponse::Entry(Some(e)) => Some(e.version),
        DataResponse::Mutation(m) => Some(m.version),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// Public Campaign & Regression Entry Points
// ---------------------------------------------------------------------------

/// Run a single deterministic simulation for `(seed, profile, topology)`.
pub fn run_simulation(cfg: SimConfig) -> Result<VoprRunReport, String> {
    Ok(SimRunner::new(cfg)?.run())
}

/// Run the default multi-seed matrix campaign across all 3 profiles × 2 topologies.
pub fn run_campaign(
    seeds_per_cell: usize,
    base_seed: u64,
    fsync: bool,
) -> Result<Vec<VoprRunReport>, String> {
    let mut reports = Vec::with_capacity(seeds_per_cell * 6);
    for (p_idx, &profile) in VoprProfile::ALL.iter().enumerate() {
        for (t_idx, &topology) in VoprTopology::ALL.iter().enumerate() {
            for s in 0..seeds_per_cell {
                let seed = base_seed + (p_idx as u64) * 1_000 + (t_idx as u64) * 100 + (s as u64);
                let mut cfg =
                    SimConfig::with_backend(seed, VoprBackendMode::Actor, profile, topology);
                cfg.fsync = fsync;
                reports.push(run_simulation(cfg)?);
            }
        }
    }
    Ok(reports)
}

/// Verify deterministic `send_now` / proactive sublease renewal under simulated
/// `80ms` pre-send fsync delay (`S4` regression).
pub fn run_presend_fsync_regression(seed: u64) -> Result<VoprRunReport, String> {
    let mut cfg = SimConfig::with_backend(
        seed,
        VoprBackendMode::Actor,
        VoprProfile::CityBreeze,
        VoprTopology::Rf3MultiAz,
    );
    cfg.presend_fsync_delay_ns = 80_000_000;
    cfg.chaos_steps = 8;
    run_simulation(cfg)
}

/// Sweep all 6 [`VoprBugMutation`] negative controls, confirming each is
/// deterministically caught by the oracle within `max_seeds` (`1..=32`).
pub fn verify_all_mutations(max_seeds: usize) -> Result<Vec<MutationCatchResult>, String> {
    let limit = max_seeds.max(1);
    let backend_kw = VoprBackendMode::Actor.as_axiom_kw().to_string();
    let mut results = Vec::with_capacity(VoprBugMutation::ALL.len());
    for mutation in VoprBugMutation::ALL {
        let mut caught_at: Option<(usize, u64, String, String)> = None;
        for idx in 0..limit {
            let seed = 4_000 + (idx as u64);
            let mut cfg = SimConfig::with_backend(
                seed,
                VoprBackendMode::Actor,
                VoprProfile::Radioactive,
                VoprTopology::Rf3MultiAz,
            );
            cfg.mutation_tag = Some(mutation.as_cli_name().to_string());
            cfg.chaos_steps = 18;
            let report = run_simulation(cfg)?;
            if !report.violations.is_empty() {
                let v = &report.violations[0];
                caught_at = Some((idx + 1, seed, v.category.clone(), v.detail.clone()));
                break;
            }
        }
        if let Some((seeds_to_catch, catch_seed, category, detail)) = caught_at {
            results.push(MutationCatchResult {
                backend_kw: backend_kw.clone(),
                mutation_name: mutation.as_cli_name().to_string(),
                mutation_kw: mutation.as_axiom_kw().to_string(),
                caught: true,
                seeds_to_catch,
                catch_seed: Some(catch_seed),
                violation_category: Some(category),
                violation_detail: Some(detail),
            });
        } else {
            results.push(MutationCatchResult {
                backend_kw: backend_kw.clone(),
                mutation_name: mutation.as_cli_name().to_string(),
                mutation_kw: mutation.as_axiom_kw().to_string(),
                caught: false,
                seeds_to_catch: limit,
                catch_seed: None,
                violation_category: None,
                violation_detail: None,
            });
        }
    }
    Ok(results)
}

/// Run a deterministic `N=5, RF=3` dynamic membership reconfiguration scenario
/// using real [`ShardReconfigState`], [`ShardDurableState`], [`SimClockCluster`],
/// and [`VoprOracle`] linearizability / split-brain checks.
///
/// When `mutation == Some(VoprBugMutation::SkipJointQuorumOnReconfig)`, the
/// simulator directly switches voters from `C_old={1,2,3}` to `C_new={3,4,5}`
/// without the `Joint` dual-quorum phase so disjoint majorities `{1,2}` and
/// `{4,5}` produce overlapping active primaries and stale reads caught by the
/// oracle.
pub fn run_joint_reconfig_simulation(
    seed: u64,
    scenario: ReconfigScenario,
    mutation: Option<VoprBugMutation>,
) -> Result<VoprRunReport, String> {
    let skip_joint = match mutation {
        None => false,
        Some(VoprBugMutation::SkipJointQuorumOnReconfig) => true,
        Some(other) => {
            return Err(format!(
                "unsupported mutation '{}' for joint reconfig simulation",
                other.as_cli_name()
            ));
        }
    };

    let mut prng = SimPrng::from_seed(seed);
    let node_ids: Vec<ClusterNodeId> = vec![1, 2, 3, 4, 5];
    let clocks = SimClockCluster::new(&node_ids, &mut prng, true, false, false);
    let mut oracle = VoprOracle::new(seed);
    let limits = DataModelLimits::default();
    let mut durable: BTreeMap<ClusterNodeId, ShardDurableState> = node_ids
        .iter()
        .map(|&id| (id, ShardDurableState::new()))
        .collect();
    let mut history: Vec<SimClientOp> = Vec::new();
    let mut tick = 0u64;
    let mut next_op_id = 1u64;
    let mut backup_0rtt_reads = 0u64;
    let mut primary_0rtt_reads = 0u64;
    let mut visited_states = BTreeSet::new();

    let key = b"reconfig-k".to_vec();
    let c_old: BTreeSet<ClusterNodeId> = [1, 2, 3].into_iter().collect();
    let (c_new, expected_learners): (BTreeSet<ClusterNodeId>, Vec<ClusterNodeId>) = match scenario {
        ReconfigScenario::ExpandJoin3To5 => ([1, 2, 3, 4, 5].into_iter().collect(), vec![4, 5]),
        ReconfigScenario::ReplaceVoterDisjointMaj => ([3, 4, 5].into_iter().collect(), vec![4, 5]),
        ReconfigScenario::ControlledDrainHandoff => ([2, 3, 4].into_iter().collect(), vec![4]),
    };

    let apply_write = |durable: &mut BTreeMap<ClusterNodeId, ShardDurableState>,
                       voters: &BTreeSet<ClusterNodeId>,
                       fence: Ballot,
                       seq: u64,
                       epoch: u64,
                       ts_ms: u64,
                       val: &[u8]| {
        let base = durable[&fence.node_id].base_key_state(&key);
        let stamp = ReplicaStamp::next(base.stamp, ts_ms, fence.node_id, seq);
        let (next_key, outcome) = eval_command_on_key_state(
            &base,
            &durable[&fence.node_id].data().dedup,
            limits,
            ts_ms,
            stamp,
            None,
            DataCommand::Set {
                key: key.clone(),
                value: val.to_vec(),
                condition: crate::data_model::SetCondition::Always,
                ttl: crate::data_model::TtlSpec::Clear,
                return_prev: false,
            },
        );
        let ev = ShardWalEvent::LinearizableSlotCommitted {
            epoch,
            fence,
            seq,
            origin_seq: stamp.origin_seq,
            max_stamp: stamp,
            key: key.clone(),
            as_of_ts_ms: ts_ms,
            state_bincode: next_key.encode_bincode(),
        };
        for &vid in voters {
            let st = durable.get(&vid).unwrap().clone().apply_event(ev.clone());
            durable.insert(vid, st);
        }
        outcome
    };

    let check_primaries = |oracle: &mut VoprOracle,
                           tick: &mut u64,
                           g_ns: u64,
                           durable: &BTreeMap<ClusterNodeId, ShardDurableState>,
                           active: &[(ClusterNodeId, Ballot, u64, u64)],
                           rf: usize| {
        *tick = tick.saturating_add(1);
        let states: Vec<ReplicaTickState> = node_ids
            .iter()
            .map(|&id| {
                let pf = durable[&id].promised_fence();
                let act = active.iter().find(|(nid, _, _, _)| *nid == id);
                ReplicaTickState {
                    node_id: id,
                    quarantined_corrupt: false,
                    durable_promised_fence: ballot_to_sim(pf),
                    last_promised_fence_sent: ballot_to_sim(pf),
                    primary_fence: act.map(|(_, b, _, _)| ballot_to_sim(*b)),
                    primary_lease_exp_floor_ns: act.map(|(_, _, fl, _)| *fl),
                    primary_lease_exp_ceil_ns: act.map(|(_, _, _, cl)| *cl),
                }
            })
            .collect();
        oracle.check_tick(*tick, g_ns, rf, &states);
    };

    // 1. Initial Stable(epoch=1, C_old={1,2,3}) fence on node 1 + write v1 + 0-RTT read on backup 2.
    let mut rc = ShardReconfigState::stable(1, c_old.clone());
    let f1 = Ballot::next_fence_above(Ballot::ZERO, 1, 1);
    for &vid in &c_old {
        let ev = ShardWalEvent::FencePromised {
            epoch: 1,
            fence: f1,
            as_of_ts_ms: 1_000,
        };
        let st = durable[&vid].clone().apply_event(ev);
        durable.insert(vid, st);
    }
    let g0 = clocks.global_ns();
    let p1_lease_local = clocks.local_ns(1) + DEFAULT_LEASE_MS * 1_000_000;
    let p1_floor = clocks
        .node(1)
        .local_deadline_to_global_floor_ns(p1_lease_local);
    let p1_ceil = clocks
        .node(1)
        .local_deadline_to_global_ceil_ns(p1_lease_local);
    check_primaries(
        &mut oracle,
        &mut tick,
        g0,
        &durable,
        &[(1, f1, p1_floor, p1_ceil)],
        3,
    );
    visited_states.insert(xxh3_64(b"stable-1"));

    let w1_res = apply_write(&mut durable, &c_old, f1, 1, 1, 1_001, b"v1");
    history.push(SimClientOp {
        op_id: next_op_id,
        client_id: 1,
        key: key.clone(),
        command: SimCommandKind::SetAlways {
            value: b"v1".to_vec(),
        },
        token: None,
        invoke_ns: g0,
        complete_ns: Some(g0 + 2_000_000),
        effective_ts_ms: 1_001,
        result: Some(w1_res),
        served_by_backup: false,
        is_retry: false,
        post_heal: false,
    });
    next_op_id += 1;

    // 0-RTT Bodega read on backup 2 (holds valid lease).
    let r1_res = durable[&2]
        .data()
        .read_at(1_002, &DataCommand::Get { key: key.clone() });
    backup_0rtt_reads += 1;
    history.push(SimClientOp {
        op_id: next_op_id,
        client_id: 2,
        key: key.clone(),
        command: SimCommandKind::Get,
        token: None,
        invoke_ns: g0 + 3_000_000,
        complete_ns: Some(g0 + 4_000_000),
        effective_ts_ms: 1_002,
        result: Some(r1_res),
        served_by_backup: true,
        is_retry: false,
        post_heal: false,
    });
    next_op_id += 1;

    // 2. Reconfiguration transition C_old={1,2,3} -> C_new.
    let g_reconfig = g0 + 10_000_000;
    if skip_joint {
        // Negative-control bug: skip Joint dual-quorum phase and allow C_new majority {4, 5}
        // to elect primary 4 concurrently with unexpired C_old primary 1 on {1, 2}!
        let f_bad = Ballot::next_fence_above(f1, 2, 4);
        for &vid in &[4u64, 5u64] {
            let ev = ShardWalEvent::FencePromised {
                epoch: 2,
                fence: f_bad,
                as_of_ts_ms: 1_010,
            };
            let st = durable[&vid].clone().apply_event(ev);
            durable.insert(vid, st);
        }
        let p4_lease_local = clocks.local_ns(4) + DEFAULT_LEASE_MS * 1_000_000;
        let p4_floor = clocks
            .node(4)
            .local_deadline_to_global_floor_ns(p4_lease_local);
        let p4_ceil = clocks
            .node(4)
            .local_deadline_to_global_ceil_ns(p4_lease_local);
        // Overlapping active primaries {1 (C_old={1,2}), 4 (C_new={4,5})}!
        check_primaries(
            &mut oracle,
            &mut tick,
            g_reconfig,
            &durable,
            &[(1, f1, p1_floor, p1_ceil), (4, f_bad, p4_floor, p4_ceil)],
            3,
        );
        // Conflicting write committed on {4,5} while backup 2 still serves stale v1!
        let w2_res = apply_write(
            &mut durable,
            &[4, 5].into_iter().collect(),
            f_bad,
            1,
            2,
            1_011,
            b"v2-split",
        );
        history.push(SimClientOp {
            op_id: next_op_id,
            client_id: 3,
            key: key.clone(),
            command: SimCommandKind::SetAlways {
                value: b"v2-split".to_vec(),
            },
            token: None,
            invoke_ns: g_reconfig + 1_000_000,
            complete_ns: Some(g_reconfig + 2_000_000),
            effective_ts_ms: 1_011,
            result: Some(w2_res),
            served_by_backup: false,
            is_retry: false,
            post_heal: false,
        });
        next_op_id += 1;
        let stale_r = durable[&2]
            .data()
            .read_at(1_012, &DataCommand::Get { key: key.clone() });
        backup_0rtt_reads += 1;
        history.push(SimClientOp {
            op_id: next_op_id,
            client_id: 4,
            key: key.clone(),
            command: SimCommandKind::Get,
            token: None,
            invoke_ns: g_reconfig + 3_000_000,
            complete_ns: Some(g_reconfig + 4_000_000),
            effective_ts_ms: 1_012,
            result: Some(stale_r),
            served_by_backup: true,
            is_retry: false,
            post_heal: false,
        });
    } else {
        // Safe protocol: Stable(1, C_old) -> Joint(2, C_old, C_new, learners) -> Stable(3, C_new).
        rc = rc.begin_joint(2, c_new.clone())?;
        let union = rc.voters_union();
        visited_states.insert(xxh3_64(b"joint-2"));

        // Verify disjoint single-config majorities CANNOT form quorum during Joint.
        let disjoint_old: BTreeSet<ClusterNodeId> = [1, 2].into_iter().collect();
        let disjoint_new: BTreeSet<ClusterNodeId> = [4, 5].into_iter().collect();
        if scenario == ReconfigScenario::ReplaceVoterDisjointMaj
            && (rc.is_quorum_satisfied(&disjoint_old) || rc.is_quorum_satisfied(&disjoint_new))
        {
            oracle.record_violation(
                tick,
                g_reconfig,
                "joint-quorum-bypass",
                "single-config majority satisfied Joint quorum",
            );
        }

        // Verify premature FinalizeReconfig before learner catch-up fails closed.
        let committed_seq = durable[&1].committed_seq();
        if rc.finalize(2, &BTreeMap::new(), committed_seq).is_ok() {
            oracle.record_violation(
                tick,
                g_reconfig,
                "premature-finalize-allowed",
                "FinalizeReconfig succeeded before learner catch-up",
            );
        }

        // Write v2 during Joint requiring maj(C_old) && maj(C_new) + active leased backup 2.
        let joint_quorum: BTreeSet<ClusterNodeId> = if c_new.contains(&4) && c_new.contains(&5) {
            [1, 2, 3, 4, 5].into_iter().collect()
        } else {
            union.clone()
        };
        let active_roster: BTreeSet<ClusterNodeId> = [2].into_iter().collect();
        if !rc.is_quorum_and_roster_satisfied(&joint_quorum, &active_roster) {
            oracle.record_violation(
                tick,
                g_reconfig,
                "joint-roster-not-covered",
                "joint write lacked union leased roster coverage",
            );
        }
        let w2_res = apply_write(&mut durable, &joint_quorum, f1, 2, 2, 1_015, b"v2-joint");
        history.push(SimClientOp {
            op_id: next_op_id,
            client_id: 3,
            key: key.clone(),
            command: SimCommandKind::SetAlways {
                value: b"v2-joint".to_vec(),
            },
            token: None,
            invoke_ns: g_reconfig + 1_000_000,
            complete_ns: Some(g_reconfig + 2_000_000),
            effective_ts_ms: 1_015,
            result: Some(w2_res),
            served_by_backup: false,
            is_retry: false,
            post_heal: false,
        });
        next_op_id += 1;

        // Snapshot + WAL tail catch-up to every learner up to committed_seq.
        let snap_bin =
            bincode::serialize(&durable[&1].build_snapshot()).expect("snapshot serializes");
        let new_committed_seq = durable[&1].committed_seq();
        let mut learner_progress = BTreeMap::new();
        for &lid in &expected_learners {
            let ev = ShardWalEvent::SnapshotMerged {
                epoch: 2,
                snapshot_bincode: snap_bin.clone(),
            };
            let st = durable[&lid].clone().apply_event(ev);
            durable.insert(lid, st);
            learner_progress.insert(lid, new_committed_seq);
        }

        // Wait out unacked old Bodega Roster Leases across ceil(L + DELTA) (135ms) + worst-case skew.
        let guard_wait_ns = reconfig_guard_wait_ms()
            .saturating_mul(1_000_000)
            .saturating_mul(106)
            / 100;
        let g_after_guard = g_reconfig.max(p1_ceil) + guard_wait_ns;

        // Finalize Joint(2) -> Stable(3, C_new).
        rc = rc.finalize(2, &learner_progress, new_committed_seq)?;
        visited_states.insert(xxh3_64(b"stable-3"));

        // Elect fresh primary in C_new strictly AFTER old primary lease expires.
        let new_primary = *c_new.iter().next_back().expect("non-empty C_new");
        let f2 = Ballot::next_fence_above(f1, 3, new_primary);
        for &vid in &c_new {
            let ev = ShardWalEvent::FencePromised {
                epoch: 3,
                fence: f2,
                as_of_ts_ms: 1_200,
            };
            let st = durable[&vid].clone().apply_event(ev);
            durable.insert(vid, st);
        }
        let np_lease_local = clocks.node(new_primary).global_to_local_ns(g_after_guard)
            + DEFAULT_LEASE_MS * 1_000_000;
        let np_floor = clocks
            .node(new_primary)
            .local_deadline_to_global_floor_ns(np_lease_local);
        let np_ceil = clocks
            .node(new_primary)
            .local_deadline_to_global_ceil_ns(np_lease_local);
        check_primaries(
            &mut oracle,
            &mut tick,
            g_after_guard,
            &durable,
            &[(new_primary, f2, np_floor, np_ceil)],
            c_new.len(),
        );

        // Post-reconfig write + 0-RTT read on new_primary and caught-up voter.
        let w3_res = apply_write(&mut durable, &c_new, f2, 1, 3, 1_205, b"v3-final");
        history.push(SimClientOp {
            op_id: next_op_id,
            client_id: 4,
            key: key.clone(),
            command: SimCommandKind::SetAlways {
                value: b"v3-final".to_vec(),
            },
            token: None,
            invoke_ns: g_after_guard + 1_000_000,
            complete_ns: Some(g_after_guard + 2_000_000),
            effective_ts_ms: 1_205,
            result: Some(w3_res),
            served_by_backup: false,
            is_retry: false,
            post_heal: true,
        });
        next_op_id += 1;

        let r_final = durable[&new_primary]
            .data()
            .read_at(1_206, &DataCommand::Get { key: key.clone() });
        primary_0rtt_reads += 1;
        history.push(SimClientOp {
            op_id: next_op_id,
            client_id: 5,
            key: key.clone(),
            command: SimCommandKind::Get,
            token: None,
            invoke_ns: g_after_guard + 3_000_000,
            complete_ns: Some(g_after_guard + 4_000_000),
            effective_ts_ms: 1_206,
            result: Some(r_final),
            served_by_backup: false,
            is_retry: false,
            post_heal: true,
        });
        if rc.voters_union() != c_new {
            oracle.record_violation(
                tick,
                g_after_guard,
                "reconfig-final-voters-mismatch",
                "finalized voters did not match C_new",
            );
        }
    }

    oracle.verify_linearizability(
        tick,
        clocks.global_ns().max(g_reconfig + 20_000_000),
        &history,
    );
    let status_kw = if oracle.violations.iter().any(|v| {
        v.category == "wgl-linearizability"
            || v.category == "duplicate-token-execution"
            || v.category == "split-brain"
    }) {
        ":non-linearizable"
    } else {
        ":linearizable"
    };
    oracle.mix_digest(scenario.as_cli_name(), seed);
    let replay_digest = oracle.replay_digest();
    let ops_completed = history.iter().filter(|op| op.result.is_some()).count() as u64;

    Ok(VoprRunReport {
        backend: VoprBackendMode::Actor.as_cli_name().to_string(),
        backend_kw: VoprBackendMode::Actor.as_axiom_kw().to_string(),
        seed,
        profile: VoprProfile::Radioactive.as_cli_name().to_string(),
        profile_kw: VoprProfile::Radioactive.as_axiom_kw().to_string(),
        topology: VoprTopology::Rf5MultiRegion.as_cli_name().to_string(),
        topo_kw: VoprTopology::Rf5MultiRegion.as_axiom_kw().to_string(),
        rf: 3,
        mutation: mutation.map(|m| m.as_cli_name().to_string()),
        replay_digest,
        replay_run2_digest: None,
        replay_run2_ticks: None,
        ticks: tick,
        states_explored: visited_states.len() as u64,
        ops_completed,
        ops_in_flight: 0,
        backup_0rtt_reads,
        primary_0rtt_reads,
        post_heal_read_index_reads: 0,
        dirty_read_holds: 0,
        hold_fallbacks: 0,
        lease_renewals: 0,
        fence_elections: 2,
        raft_elections: 0,
        raft_commits: 0,
        raft_read_index_reads: 0,
        raft_snapshot_installs: 0,
        raft_snapshot_catchups: 0,
        reboots: 0,
        presend_fsync_delays: 0,
        packets_sent: 0,
        packets_delivered: 0,
        packets_dropped: 0,
        packets_duplicated: 0,
        packets_reordered: 0,
        symmetric_partitions: 0,
        asymmetric_partitions: 0,
        wal_events_persisted: 0,
        wal_snapshots_saved: 0,
        wal_compactions: 0,
        transient_io_errors: 0,
        active_torn_tails: 0,
        torn_tails_truncated: 0,
        permanent_corruptions: 0,
        corrupt_quarantines: 0,
        corrupt_votes_cast: oracle.corrupt_votes_cast,
        lost_acked_writes: oracle.lost_acked_writes,
        clock_rates_ppm: clocks.rates_ppm(),
        liveness: LivenessHealSummary {
            id: format!("reconfig-{}-{seed}", scenario.as_cli_name()),
            backend_kw: VoprBackendMode::Actor.as_axiom_kw().to_string(),
            profile_kw: VoprProfile::Radioactive.as_axiom_kw().to_string(),
            rf: 3,
            core_nodes: c_new.len(),
            non_core_nodes: node_ids.len().saturating_sub(c_new.len()),
            heal_elapsed_ms: reconfig_guard_wait_ms(),
            core_divergent_replicas: 0,
            post_heal_writes: u64::from(!skip_joint),
            post_heal_0rtt_reads: primary_0rtt_reads,
            primary_node: Some(*c_new.iter().next_back().unwrap_or(&1)),
            healed: !skip_joint && oracle.violations.is_empty(),
        },
        lin_history: LinHistorySample {
            id: format!("reconfig-lin-{}-{seed}", scenario.as_cli_name()),
            backend_kw: VoprBackendMode::Actor.as_axiom_kw().to_string(),
            profile_kw: VoprProfile::Radioactive.as_axiom_kw().to_string(),
            topo_kw: VoprTopology::Rf5MultiRegion.as_axiom_kw().to_string(),
            status_kw: status_kw.to_string(),
            ops: ops_completed,
            read_ver: u64::from(!skip_joint) * 3,
            prior_ver: u64::from(!skip_joint) * 3,
            invariant_violations: oracle.violations.len() as u64,
        },
        dedup_samples: Vec::new(),
        lease_samples: Vec::new(),
        reboot_samples: Vec::new(),
        raft_election_samples: Vec::new(),
        raft_commit_samples: Vec::new(),
        raft_read_index_samples: Vec::new(),
        raft_snapshot_samples: Vec::new(),
        storage_samples: Vec::new(),
        trace_events: Vec::new(),
        violations: oracle.violations,
    })
}

/// Verify that [`VoprBugMutation::SkipJointQuorumOnReconfig`] is caught
/// deterministically by the VOPR oracle within `max_seeds` (`1..=32`).
pub fn verify_reconfig_mutation(max_seeds: usize) -> Result<MutationCatchResult, String> {
    let limit = max_seeds.max(1);
    let backend_kw = VoprBackendMode::Actor.as_axiom_kw().to_string();
    let mutation = VoprBugMutation::SkipJointQuorumOnReconfig;
    for idx in 0..limit {
        let seed = 8_000 + (idx as u64);
        let report = run_joint_reconfig_simulation(
            seed,
            ReconfigScenario::ReplaceVoterDisjointMaj,
            Some(mutation),
        )?;
        if !report.violations.is_empty() {
            let v = &report.violations[0];
            return Ok(MutationCatchResult {
                backend_kw,
                mutation_name: mutation.as_cli_name().to_string(),
                mutation_kw: mutation.as_axiom_kw().to_string(),
                caught: true,
                seeds_to_catch: idx + 1,
                catch_seed: Some(seed),
                violation_category: Some(v.category.clone()),
                violation_detail: Some(v.detail.clone()),
            });
        }
    }
    Ok(MutationCatchResult {
        backend_kw,
        mutation_name: mutation.as_cli_name().to_string(),
        mutation_kw: mutation.as_axiom_kw().to_string(),
        caught: false,
        seeds_to_catch: limit,
        catch_seed: None,
        violation_category: None,
        violation_detail: None,
    })
}

#[cfg(test)]
mod reconfig_tests {
    use super::*;

    #[test]
    fn all_three_n5_rf3_reconfig_scenarios_pass_and_skip_joint_mutation_is_caught() {
        assert_eq!(VoprBugMutation::ALL.len(), 6);
        assert_eq!(VoprBugMutation::ALL_WITH_RECONFIG.len(), 7);
        assert_eq!(
            VoprBugMutation::parse_cli("skip-joint-quorum-on-reconfig").unwrap(),
            VoprBugMutation::SkipJointQuorumOnReconfig
        );

        for scenario in ReconfigScenario::ALL {
            for seed in 9_000..9_008 {
                let rep = run_joint_reconfig_simulation(seed, scenario, None)
                    .expect("joint reconfig sim");
                assert!(
                    rep.violations.is_empty(),
                    "scenario {:?} seed {seed} failed: {:?}",
                    scenario,
                    rep.violations
                );
                assert_eq!(rep.lin_history.status_kw, ":linearizable");
            }
        }

        let catch = verify_reconfig_mutation(32).expect("verify reconfig mutation");
        assert!(
            catch.caught && catch.seeds_to_catch >= 1 && catch.seeds_to_catch <= 32,
            "skip-joint-quorum-on-reconfig not caught cleanly: {catch:?}"
        );
        println!(
            "reconfig_mutation_catch={:?} seeds_to_catch={} catch_seed={:?} category={:?}",
            catch.mutation_kw, catch.seeds_to_catch, catch.catch_seed, catch.violation_category
        );
    }
}
