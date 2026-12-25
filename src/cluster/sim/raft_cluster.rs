//! Single-threaded discrete-event Multi-Raft cluster simulator (VOPR-style).
//!
//! Drives HomeKV's real [`HomeKvRaftLogStore`], [`HomeKvStateMachine`],
//! [`RaftCommand::CatalogMutation`] (`PlacementCatalog`), [`RaftCommand::Data`]
//! (with `IdempotencyToken` dedup), `HKVWAL01` segmented WAL, `HKVMTA01` meta
//! persistence, and `HKVSNAP1` snapshot build/purge/install through
//! deterministic profiles, topologies, two-phase Safety Chaos -> Majority
//! Core-Quorum Liveness Healing, and 6 negative-control bug mutations.

use std::collections::{BTreeMap, BTreeSet};

use openraft::{CommittedLeaderId, Entry, EntryPayload, LogId, SnapshotMeta, Vote};
use xxhash_rust::xxh3::xxh3_64;

use crate::cluster::sim::clock::SimClockCluster;
use crate::cluster::sim::network::SimNetwork;
use crate::cluster::sim::oracle::{
    LinHistorySample, LivenessHealSummary, MutationCatchResult, RaftCommitSample,
    RaftElectionSample, RaftReadIndexSample, RaftSnapshotInstallSample, ReplicaTickState,
    SimClientOp, SimCommandKind, StorageFaultRecordOwned, TraceEvent, VoprOracle, VoprRunReport,
};
use crate::cluster::sim::prng::SimPrng;
use crate::cluster::sim::raft_storage::SimRaftDiskCluster;
use crate::cluster::sim::{
    SimConfig, SimLogSlot, SimTermBallot, StorageFaultClass, VoprBackendMode, VoprProfile,
    VoprTopology,
};
use crate::cluster::types::ClusterNodeId;
use crate::data_model::{DataCommand, DataError, DataResponse, IdempotencyToken};
use crate::placement::{CatalogCommand, EligibleNode, PlacementCatalog, CATALOG_STATE_KEY};
use crate::raft::{HomeKvRaftConfig, RaftCommand, RaftNode, RaftNodeId, RaftResponse};

const SIM_KEYS: &[&[u8]] = &[b"alpha", b"beta", b"gamma"];
const DEDUP_KEY: &[u8] = b"dedup-key";
const HEAL_KEY: &[u8] = b"heal-key";
const SNAPSHOT_PURGE_LAG_ENTRIES: u64 = 3;
const MAX_TRACE_EVENTS: usize = 400;

/// Six built-in Raft negative-control bug mutations matching
/// `symbolics/axl/vopr_simulation_allow.axl` verbatim.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum RaftBugMutation {
    RaftSkipUpToDateVoteCheck,
    RaftCommitPriorTermWithoutCurrentEntry,
    RaftStaleLeaderReadWithoutQuorum,
    RaftAckBeforeWalPersist,
    RaftIgnoreWalOrSnapshotCorruption,
    RaftDropIdempotencyDedupOnFailover,
}

impl RaftBugMutation {
    pub const ALL: [Self; 6] = [
        Self::RaftSkipUpToDateVoteCheck,
        Self::RaftCommitPriorTermWithoutCurrentEntry,
        Self::RaftStaleLeaderReadWithoutQuorum,
        Self::RaftAckBeforeWalPersist,
        Self::RaftIgnoreWalOrSnapshotCorruption,
        Self::RaftDropIdempotencyDedupOnFailover,
    ];

    pub const fn as_cli_name(self) -> &'static str {
        match self {
            Self::RaftSkipUpToDateVoteCheck => "raft-skip-up-to-date-vote-check",
            Self::RaftCommitPriorTermWithoutCurrentEntry => {
                "raft-commit-prior-term-without-current-entry"
            }
            Self::RaftStaleLeaderReadWithoutQuorum => "raft-stale-leader-read-without-quorum",
            Self::RaftAckBeforeWalPersist => "raft-ack-before-wal-persist",
            Self::RaftIgnoreWalOrSnapshotCorruption => "raft-ignore-wal-or-snapshot-corruption",
            Self::RaftDropIdempotencyDedupOnFailover => "raft-drop-idempotency-dedup-on-failover",
        }
    }

    pub const fn as_axiom_kw(self) -> &'static str {
        match self {
            Self::RaftSkipUpToDateVoteCheck => ":raft-skip-up-to-date-vote-check",
            Self::RaftCommitPriorTermWithoutCurrentEntry => {
                ":raft-commit-prior-term-without-current-entry"
            }
            Self::RaftStaleLeaderReadWithoutQuorum => ":raft-stale-leader-read-without-quorum",
            Self::RaftAckBeforeWalPersist => ":raft-ack-before-wal-persist",
            Self::RaftIgnoreWalOrSnapshotCorruption => ":raft-ignore-wal-or-snapshot-corruption",
            Self::RaftDropIdempotencyDedupOnFailover => ":raft-drop-idempotency-dedup-on-failover",
        }
    }

    pub fn parse_cli(s: &str) -> Result<Self, String> {
        match s {
            "raft-skip-up-to-date-vote-check" | "RaftSkipUpToDateVoteCheck" => {
                Ok(Self::RaftSkipUpToDateVoteCheck)
            }
            "raft-commit-prior-term-without-current-entry"
            | "RaftCommitPriorTermWithoutCurrentEntry" => {
                Ok(Self::RaftCommitPriorTermWithoutCurrentEntry)
            }
            "raft-stale-leader-read-without-quorum" | "RaftStaleLeaderReadWithoutQuorum" => {
                Ok(Self::RaftStaleLeaderReadWithoutQuorum)
            }
            "raft-ack-before-wal-persist" | "RaftAckBeforeWalPersist" => {
                Ok(Self::RaftAckBeforeWalPersist)
            }
            "raft-ignore-wal-or-snapshot-corruption" | "RaftIgnoreWalOrSnapshotCorruption" => {
                Ok(Self::RaftIgnoreWalOrSnapshotCorruption)
            }
            "raft-drop-idempotency-dedup-on-failover" | "RaftDropIdempotencyDedupOnFailover" => {
                Ok(Self::RaftDropIdempotencyDedupOnFailover)
            }
            other => Err(format!("unknown raft mutation '{other}'")),
        }
    }
}

/// Calibrated chaos step budget per profile for on-disk Raft simulation.
pub const fn raft_chaos_steps(profile: VoprProfile) -> usize {
    match profile {
        VoprProfile::CityBreeze => 72,
        VoprProfile::RedDesert => 200,
        VoprProfile::Radioactive => 240,
    }
}

#[derive(Clone, Debug)]
enum RaftWireMsg {
    RequestVote {
        term: u64,
        candidate_id: ClusterNodeId,
        last_log_term: u64,
        last_log_index: u64,
    },
    RequestVoteReply {
        term: u64,
        voter_id: ClusterNodeId,
        vote_granted: bool,
        durable_vote_term: u64,
        voter_last_log_term: u64,
        voter_last_log_index: u64,
    },
    AppendEntries {
        term: u64,
        leader_id: ClusterNodeId,
        prev_log_term: u64,
        prev_log_index: u64,
        entries: Vec<Entry<HomeKvRaftConfig>>,
        leader_commit: u64,
    },
    AppendEntriesReply {
        term: u64,
        follower_id: ClusterNodeId,
        success: bool,
        match_index: u64,
        conflict_index: u64,
    },
    ReadIndexHeartbeat {
        term: u64,
        read_id: u64,
        leader_commit: u64,
    },
    ReadIndexHeartbeatReply {
        term: u64,
        follower_id: ClusterNodeId,
        read_id: u64,
        ok: bool,
    },
    InstallSnapshot {
        term: u64,
        leader_id: ClusterNodeId,
        meta: SnapshotMeta<RaftNodeId, RaftNode>,
        bytes: Vec<u8>,
        leader_commit: u64,
    },
    InstallSnapshotReply {
        term: u64,
        follower_id: ClusterNodeId,
        ok: bool,
        last_applied_idx: u64,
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
struct CandidateState {
    term: u64,
    last_log_term: u64,
    last_log_index: u64,
    votes_granted: BTreeSet<ClusterNodeId>,
    min_voter_durable_term: u64,
    max_voter_last_log: (u64, u64),
    log_check_skipped: bool,
}

#[derive(Clone, Debug)]
struct PendingRaftWrite {
    op_id: Option<u64>,
    key: Option<Vec<u8>>,
    token: Option<IdempotencyToken>,
    token_after_failover: bool,
    is_post_heal: bool,
    is_blank_barrier: bool,
}

#[derive(Clone, Debug)]
struct PendingReadIndex {
    op_id: u64,
    term: u64,
    committed_term: u64,
    key: Vec<u8>,
    command: SimCommandKind,
    commit_at_invoke: u64,
    barrier_idx: u64,
    t_invoke_us: u64,
    t_min_hb_send_us: u64,
    t_hb_ack_us: Option<u64>,
    hb_acks: BTreeSet<ClusterNodeId>,
    max_hb_voter_term: u64,
    post_heal: bool,
    served: bool,
}

#[derive(Clone, Debug)]
struct LeaderState {
    term: u64,
    barrier_idx: Option<u64>,
    current_term_committed: bool,
    pause_commit_for_fig8: bool,
    next_index: BTreeMap<ClusterNodeId, u64>,
    match_index: BTreeMap<ClusterNodeId, u64>,
    pending_writes: BTreeMap<u64, PendingRaftWrite>,
    pending_reads: BTreeMap<u64, PendingReadIndex>,
    last_snapshot_idx: u64,
}

#[derive(Clone, Debug)]
enum RaftRole {
    Follower,
    Candidate(CandidateState),
    Leader(LeaderState),
}

struct RaftReplica {
    _node_id: ClusterNodeId,
    status: ReplicaStatus,
    current_term: u64,
    voted_for: Option<ClusterNodeId>,
    durable_vote_term: u64,
    last_vote_term_sent: u64,
    role: RaftRole,
    commit_index: u64,
    last_applied_index: u64,
    last_applied_term: u64,
    corrupt_bypassed: bool,
    known_leader: Option<ClusterNodeId>,
}

impl RaftReplica {
    fn new(node_id: ClusterNodeId) -> Self {
        Self {
            _node_id: node_id,
            status: ReplicaStatus::Alive,
            current_term: 0,
            voted_for: None,
            durable_vote_term: 0,
            last_vote_term_sent: 0,
            role: RaftRole::Follower,
            commit_index: 0,
            last_applied_index: 0,
            last_applied_term: 0,
            corrupt_bypassed: false,
            known_leader: None,
        }
    }

    fn is_leader(&self) -> bool {
        self.status == ReplicaStatus::Alive && matches!(self.role, RaftRole::Leader(_))
    }

    fn clear_ephemeral_on_crash(&mut self) {
        self.role = RaftRole::Follower;
        self.known_leader = None;
    }
}

/// Deterministic single-threaded discrete-event Multi-Raft simulator.
pub struct RaftSimRunner {
    cfg: SimConfig,
    mutation: Option<RaftBugMutation>,
    prng: SimPrng,
    clocks: SimClockCluster,
    net: SimNetwork<RaftWireMsg>,
    disk: SimRaftDiskCluster,
    replicas: BTreeMap<ClusterNodeId, RaftReplica>,
    node_ids: Vec<ClusterNodeId>,
    oracle: VoprOracle,
    history: Vec<SimClientOp>,
    op_index_by_id: BTreeMap<u64, usize>,
    next_op_id: u64,
    next_read_id: u64,
    next_client_seq: u64,
    next_sample_seq: u64,
    tick: u64,
    visited_states: BTreeSet<u64>,
    raft_elections: u64,
    raft_commits: u64,
    raft_read_index_reads: u64,
    post_heal_read_index_reads: u64,
    raft_snapshot_installs: u64,
    raft_snapshot_catchups: u64,
    reboots: u64,
    post_heal_writes: u64,
    failover_happened: bool,
    emitted_retry_snapshot: bool,
    catalog_bootstrapped: bool,
    current_phase: &'static str,
    trace_events: Vec<TraceEvent>,
    last_fig8_uncommitted_idx: Option<u64>,
}

impl RaftSimRunner {
    /// Construct a new deterministic Multi-Raft simulator backed by real on-disk
    /// [`HomeKvRaftLogStore`] and [`HomeKvStateMachine`] instances.
    pub fn new(cfg: SimConfig) -> Result<Self, String> {
        if cfg.backend != VoprBackendMode::Raft {
            return Err(format!(
                "RaftSimRunner requires backend=:cluster-raft, got {}",
                cfg.backend.as_axiom_kw()
            ));
        }
        let mutation = match cfg.mutation_tag.as_deref() {
            Some(tag) => Some(RaftBugMutation::parse_cli(tag)?),
            None => None,
        };
        let mut prng = SimPrng::from_seed(cfg.seed);
        let node_ids: Vec<ClusterNodeId> = cfg.topology.node_ids();
        let clocks = SimClockCluster::new(
            &node_ids,
            &mut prng,
            cfg.profile.adversarial_clock_extremes(),
            cfg.profile.ensure_clock_spread(),
            false,
        );
        let net = SimNetwork::new(&node_ids, cfg.profile.base_link_policy());
        let disk =
            SimRaftDiskCluster::new_with_fsync(cfg.seed, cfg.topology.rf(), &node_ids, cfg.fsync)?;
        let mut replicas = BTreeMap::new();
        for &id in &node_ids {
            replicas.insert(id, RaftReplica::new(id));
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
            oracle,
            history: Vec::new(),
            op_index_by_id: BTreeMap::new(),
            next_op_id: 1,
            next_read_id: 1,
            next_client_seq: 1,
            next_sample_seq: 1,
            tick: 0,
            visited_states: BTreeSet::new(),
            raft_elections: 0,
            raft_commits: 0,
            raft_read_index_reads: 0,
            post_heal_read_index_reads: 0,
            raft_snapshot_installs: 0,
            raft_snapshot_catchups: 0,
            reboots: 0,
            post_heal_writes: 0,
            failover_happened: false,
            emitted_retry_snapshot: false,
            catalog_bootstrapped: false,
            current_phase: "chaos",
            trace_events: Vec::new(),
            last_fig8_uncommitted_idx: None,
        })
    }

    fn rf(&self) -> usize {
        self.cfg.topology.rf()
    }

    fn quorum(&self) -> usize {
        (self.rf() / 2) + 1
    }

    fn next_sample_id(&mut self, prefix: &str) -> String {
        let s = self.next_sample_seq;
        self.next_sample_seq = self.next_sample_seq.saturating_add(1);
        format!("{prefix}-s{}-{s}", self.cfg.seed)
    }

    fn trace(
        &mut self,
        kind: &str,
        node: Option<ClusterNodeId>,
        peer: Option<ClusterNodeId>,
        detail: impl Into<String>,
    ) {
        if self.cfg.enable_trace_events && self.trace_events.len() < MAX_TRACE_EVENTS {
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
        let mut state_buf = Vec::with_capacity(96);
        state_buf.extend_from_slice(&u8::from(self.current_phase == "heal").to_le_bytes());
        state_buf.extend_from_slice(&(g / 10_000_000).to_le_bytes());
        state_buf.extend_from_slice(&(self.net.in_flight_len() as u64).to_le_bytes());

        for &id in &self.node_ids {
            let rep = &self.replicas[&id];
            let role_tag: u8 = match &rep.role {
                RaftRole::Follower => 0,
                RaftRole::Candidate(_) => 1,
                RaftRole::Leader(_) => 2,
            };
            state_buf.extend_from_slice(&id.to_le_bytes());
            state_buf.extend_from_slice(&rep.current_term.to_le_bytes());
            state_buf.extend_from_slice(&role_tag.to_le_bytes());
            state_buf.extend_from_slice(&rep.commit_index.to_le_bytes());
            state_buf.extend_from_slice(&rep.last_applied_index.to_le_bytes());
            state_buf
                .extend_from_slice(&u8::from(rep.status != ReplicaStatus::Alive).to_le_bytes());

            let leader_fence = if rep.is_leader() {
                Some(SimTermBallot {
                    round: rep.current_term,
                    node_id: 0,
                })
            } else {
                None
            };
            states.push(ReplicaTickState {
                node_id: id,
                quarantined_corrupt: matches!(rep.status, ReplicaStatus::QuarantinedCorrupt),
                durable_promised_fence: SimTermBallot {
                    round: rep.durable_vote_term,
                    node_id: 0,
                },
                last_promised_fence_sent: SimTermBallot {
                    round: rep.last_vote_term_sent,
                    node_id: 0,
                },
                primary_fence: leader_fence,
                primary_lease_exp_floor_ns: None,
                primary_lease_exp_ceil_ns: None,
            });
        }
        self.visited_states.insert(xxh3_64(&state_buf));
        self.oracle.check_tick(self.tick, g, self.rf(), &states);
    }

    /// Execute Phase 1 (Safety Chaos) and Phase 2 (Majority Core-Quorum Healing).
    pub fn run(mut self) -> VoprRunReport {
        // Warmup: elect node 1, commit initial Blank barrier, bootstrap real PlacementCatalog,
        // write initial key, and execute a baseline ReadIndex read.
        self.start_election(1, None);
        self.pump_until(self.clocks.global_ns() + 180_000_000, 100);
        if let Some(leader) = self.find_leader() {
            self.bootstrap_catalog(leader);
            self.pump_until(self.clocks.global_ns() + 120_000_000, 80);
            self.submit_client_write(
                leader,
                b"alpha",
                SimCommandKind::SetAlways {
                    value: b"v0".to_vec(),
                },
                None,
                false,
            );
            self.pump_until(self.clocks.global_ns() + 120_000_000, 80);
            self.submit_read_index(leader, b"alpha", SimCommandKind::Get, false);
            self.pump_until(self.clocks.global_ns() + 120_000_000, 80);
        }

        // Dedicated mutation probes run early so bug mutations catch reliably in <= 2 seeds.
        match self.mutation {
            Some(RaftBugMutation::RaftSkipUpToDateVoteCheck) => {
                self.run_skip_up_to_date_vote_probe();
            }
            Some(RaftBugMutation::RaftCommitPriorTermWithoutCurrentEntry) => {
                self.run_figure8_prior_term_commit_probe();
            }
            Some(RaftBugMutation::RaftStaleLeaderReadWithoutQuorum) => {
                self.run_stale_leader_read_probe();
            }
            Some(RaftBugMutation::RaftDropIdempotencyDedupOnFailover) => {
                self.run_failover_idempotency_scenario();
            }
            Some(RaftBugMutation::RaftIgnoreWalOrSnapshotCorruption) => {
                self.run_corrupt_bypass_probe();
            }
            Some(RaftBugMutation::RaftAckBeforeWalPersist) | None => {}
        }

        // Phase 1: Safety Chaos
        let chaos_ops = self.cfg.chaos_steps;
        let is_heavy = matches!(
            self.cfg.profile,
            VoprProfile::RedDesert | VoprProfile::Radioactive
        );
        let lag_node = self.node_ids[if self.rf() == 5 { 3 } else { 2 }];
        let corrupt_target = self.node_ids[self.node_ids.len() - 1];
        let mut injected_io_err = false;
        let mut injected_asym = false;
        let mut injected_torn = false;
        let mut injected_lag_iso = false;
        let mut injected_failover_dedup = false;
        let mut injected_snap_catchup = false;
        let mut injected_perm_corrupt = false;
        let mut injected_forced = false;

        for step in 0..chaos_ops {
            let step_start = self.clocks.global_ns();
            self.process_due_reboots();

            if let Some(forced) = self.cfg.forced_storage_fault {
                if !injected_forced && step == (chaos_ops / 3).max(2) {
                    self.inject_forced_storage_fault(forced);
                    injected_forced = true;
                }
            } else if is_heavy && !injected_io_err && step == 2 {
                self.inject_transient_io_error();
                injected_io_err = true;
            } else if is_heavy && !injected_asym && step == 4 {
                self.inject_asymmetric_partition();
                injected_asym = true;
            } else if is_heavy && !injected_torn && step == 6 {
                let torn_target = self.node_ids[1];
                self.inject_crash_with_torn_tail(torn_target, 90_000_000);
                injected_torn = true;
            } else if is_heavy && !injected_lag_iso && step == 8 {
                self.isolate_lagging_follower_and_advance_snapshot(lag_node);
                injected_lag_iso = true;
            } else if is_heavy && !injected_snap_catchup && step == 9 {
                self.reconnect_and_catchup_via_snapshot(lag_node);
                injected_snap_catchup = true;
            } else if is_heavy && !injected_failover_dedup && step == 11 {
                self.run_failover_idempotency_scenario();
                injected_failover_dedup = true;
            } else if is_heavy && !injected_perm_corrupt && step == 14 {
                let class = self.pick_permanent_corruption_class();
                self.inject_permanent_corruption_crash_and_reboot(corrupt_target, class);
                injected_perm_corrupt = true;
            } else if self.cfg.profile == VoprProfile::CityBreeze && step == 6 {
                // Light baseline churn: single crash/reboot with clean or torn tail, zero permanent corruption.
                self.inject_crash_with_torn_tail(self.node_ids[1], 80_000_000);
            } else if self.cfg.profile == VoprProfile::CityBreeze && step == 10 {
                self.maybe_update_catalog_desired_leader();
            } else {
                let roll = self.prng.range(100);
                if is_heavy && roll < 6 {
                    self.inject_asymmetric_partition();
                } else if is_heavy && roll < 12 {
                    self.inject_transient_io_error();
                } else if is_heavy && roll < 18 {
                    let cand = self.node_ids[1];
                    if self.is_alive(cand) && !self.replicas[&cand].is_leader() {
                        self.inject_crash_with_torn_tail(cand, 90_000_000);
                    }
                } else if roll < 26 {
                    self.maybe_start_failover();
                } else if roll < 34 {
                    self.maybe_update_catalog_desired_leader();
                } else if roll < 68 {
                    let alive: Vec<ClusterNodeId> = self
                        .node_ids
                        .iter()
                        .copied()
                        .filter(|&id| self.is_alive(id))
                        .collect();
                    if alive.len() >= 2 {
                        let ai = self.prng.range_usize(alive.len());
                        let bi = (ai + 1 + self.prng.range_usize(alive.len() - 1)) % alive.len();
                        self.net.heal_link(
                            alive[ai],
                            alive[bi],
                            self.cfg.profile.base_link_policy(),
                        );
                    }
                }
            }

            if self.find_leader().is_none() && !self.any_candidate() {
                self.maybe_start_failover();
            }

            self.drive_chaos_client_op(step);
            if step % 4 == 0 {
                if let Some(leader) = self.find_leader() {
                    self.replicate_all_peers(leader);
                }
            }
            self.pump_until(step_start + 55_000_000, 50);

            self.clocks.advance_by(8_000_000);
            self.process_due_reboots();
        }

        // Phase 2: Majority Core-Quorum Liveness Healing
        self.current_phase = "heal";
        let liveness = self.run_phase2_core_quorum_heal();

        // Final WGL linearizability check over full client history.
        self.oracle
            .verify_linearizability(self.tick, self.clocks.global_ns(), &self.history);

        let replay_digest = self.oracle.replay_digest();
        let dedup_samples = self
            .oracle
            .dedup_samples(self.cfg.seed, VoprBackendMode::Raft);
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
            backend: VoprBackendMode::Raft.as_cli_name().to_string(),
            backend_kw: VoprBackendMode::Raft.as_axiom_kw().to_string(),
            seed: self.cfg.seed,
            profile: self.cfg.profile.as_cli_name().to_string(),
            profile_kw: self.cfg.profile.as_axiom_kw().to_string(),
            topology: self.cfg.topology.as_cli_name().to_string(),
            topo_kw: self.cfg.topology.as_axiom_kw().to_string(),
            rf: self.rf(),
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
            backup_0rtt_reads: 0,
            primary_0rtt_reads: 0,
            post_heal_read_index_reads: self.post_heal_read_index_reads,
            dirty_read_holds: 0,
            hold_fallbacks: 0,
            lease_renewals: 0,
            fence_elections: 0,
            raft_elections: self.raft_elections,
            raft_commits: self.raft_commits,
            raft_read_index_reads: self.raft_read_index_reads,
            raft_snapshot_installs: self.raft_snapshot_installs,
            raft_snapshot_catchups: self.raft_snapshot_catchups,
            reboots: self.reboots,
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
            corrupt_votes_cast: self.oracle.corrupt_votes_cast,
            lost_acked_writes: self.oracle.lost_acked_writes,
            clock_rates_ppm: self.clocks.rates_ppm(),
            liveness,
            lin_history: LinHistorySample {
                id: format!(
                    "lin-raft-{}-{}-{}",
                    self.cfg.profile.as_cli_name(),
                    self.rf(),
                    self.cfg.seed
                ),
                backend_kw: VoprBackendMode::Raft.as_axiom_kw().to_string(),
                profile_kw: self.cfg.profile.as_axiom_kw().to_string(),
                topo_kw: self.cfg.topology.as_axiom_kw().to_string(),
                status_kw: status_kw.to_string(),
                ops: self.history.len() as u64,
                read_ver: self
                    .history
                    .iter()
                    .rev()
                    .filter(|o| o.key == HEAL_KEY && o.command.is_read())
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
                    .get(HEAL_KEY)
                    .copied()
                    .unwrap_or(0),
                invariant_violations: self.oracle.violations.len() as u64,
            },
            dedup_samples,
            lease_samples: Vec::new(),
            reboot_samples: Vec::new(),
            raft_election_samples: self.oracle.raft_election_samples.clone(),
            raft_commit_samples: self.oracle.raft_commit_samples.clone(),
            raft_read_index_samples: self.oracle.raft_read_index_samples.clone(),
            raft_snapshot_samples: self.oracle.raft_snapshot_samples.clone(),
            storage_samples,
            violations: self.oracle.violations.clone(),
            trace_events: self.trace_events.clone(),
        };
        report.populate_io_stats(self.net.stats(), self.disk.stats());
        report
    }

    // -----------------------------------------------------------------------
    // Core Raft Protocol Mechanics
    // -----------------------------------------------------------------------

    fn max_observed_term(&self) -> u64 {
        self.replicas
            .values()
            .map(|r| r.current_term)
            .max()
            .unwrap_or(0)
    }

    fn log_last_term_idx(&self, node_id: ClusterNodeId) -> (u64, u64) {
        self.disk
            .get_log_state(node_id)
            .ok()
            .and_then(|st| st.last_log_id)
            .map(|id| (id.leader_id.term, id.index))
            .unwrap_or((0, 0))
    }

    fn log_term_at(&self, node_id: ClusterNodeId, index: u64) -> Option<u64> {
        if index == 0 {
            return Some(0);
        }
        let st = self.disk.get_log_state(node_id).ok()?;
        if let Some(purged) = st.last_purged_log_id {
            if index == purged.index {
                return Some(purged.leader_id.term);
            }
            if index < purged.index {
                return None;
            }
        }
        self.disk
            .get_log_entries(node_id, index..=index)
            .ok()
            .and_then(|v| v.into_iter().next())
            .map(|e| e.log_id.leader_id.term)
    }

    fn start_election(&mut self, cand_id: ClusterNodeId, explicit_term: Option<u64>) {
        if !self.is_alive(cand_id) {
            return;
        }
        let new_term = explicit_term.unwrap_or_else(|| self.max_observed_term().saturating_add(1));
        let (last_log_term, last_log_index) = self.log_last_term_idx(cand_id);
        let prev_durable = self.replicas[&cand_id].durable_vote_term;

        let ack_before_persist = self.mutation == Some(RaftBugMutation::RaftAckBeforeWalPersist);
        let self_durable_term = if ack_before_persist {
            prev_durable
        } else {
            let vote = Vote::new(new_term, cand_id);
            if self.disk.save_vote(cand_id, vote).is_err() {
                return;
            }
            new_term
        };

        let mut votes = BTreeSet::new();
        votes.insert(cand_id);

        if let Some(rep) = self.replicas.get_mut(&cand_id) {
            rep.current_term = new_term;
            rep.voted_for = Some(cand_id);
            rep.last_vote_term_sent = new_term;
            rep.durable_vote_term = self_durable_term;
            rep.known_leader = None;
            rep.role = RaftRole::Candidate(CandidateState {
                term: new_term,
                last_log_term,
                last_log_index,
                votes_granted: votes,
                min_voter_durable_term: self_durable_term,
                max_voter_last_log: (last_log_term, last_log_index),
                log_check_skipped: false,
            });
        }

        self.trace(
            "RequestVote",
            Some(cand_id),
            None,
            format!("term={new_term} last=({last_log_term},{last_log_index})"),
        );
        self.step_state_check("raft-election-start", new_term);

        let now = self.clocks.global_ns();
        let peers: Vec<ClusterNodeId> = self
            .node_ids
            .iter()
            .copied()
            .filter(|&id| id != cand_id)
            .collect();
        for peer in peers {
            self.net.send(
                now,
                cand_id,
                peer,
                RaftWireMsg::RequestVote {
                    term: new_term,
                    candidate_id: cand_id,
                    last_log_term,
                    last_log_index,
                },
                &mut self.prng,
            );
        }
    }

    fn handle_request_vote(
        &mut self,
        from: ClusterNodeId,
        voter_id: ClusterNodeId,
        term: u64,
        candidate_id: ClusterNodeId,
        cand_last_term: u64,
        cand_last_idx: u64,
    ) {
        if !self.is_alive(voter_id) {
            return;
        }
        let now = self.clocks.global_ns();
        let (voter_last_term, voter_last_idx) = self.log_last_term_idx(voter_id);

        // Bypassed corrupt node mutation: illegally grant vote from wiped state.
        if self.replicas[&voter_id].corrupt_bypassed {
            self.oracle.record_corrupt_vote(self.tick, now, voter_id);
            self.disk.record_corrupt_vote(voter_id);
            self.net.send(
                now,
                voter_id,
                from,
                RaftWireMsg::RequestVoteReply {
                    term,
                    voter_id,
                    vote_granted: true,
                    durable_vote_term: term,
                    voter_last_log_term: voter_last_term,
                    voter_last_log_index: voter_last_idx,
                },
                &mut self.prng,
            );
            return;
        }

        let cur_term = self.replicas[&voter_id].current_term;
        if term < cur_term {
            self.net.send(
                now,
                voter_id,
                from,
                RaftWireMsg::RequestVoteReply {
                    term: cur_term,
                    voter_id,
                    vote_granted: false,
                    durable_vote_term: self.replicas[&voter_id].durable_vote_term,
                    voter_last_log_term: voter_last_term,
                    voter_last_log_index: voter_last_idx,
                },
                &mut self.prng,
            );
            return;
        }
        if term > cur_term {
            self.step_down_to_follower(voter_id, term, false);
        }

        let voted_for = self.replicas[&voter_id].voted_for;
        let can_vote_id = voted_for.is_none() || voted_for == Some(candidate_id);
        let skip_log_check = self.mutation == Some(RaftBugMutation::RaftSkipUpToDateVoteCheck);
        let log_ok =
            skip_log_check || (cand_last_term, cand_last_idx) >= (voter_last_term, voter_last_idx);

        if can_vote_id && log_ok {
            let ack_before_persist =
                self.mutation == Some(RaftBugMutation::RaftAckBeforeWalPersist);
            let prev_durable = self.replicas[&voter_id].durable_vote_term;
            let durable_term = if ack_before_persist {
                prev_durable
            } else {
                let vote = Vote::new(term, candidate_id);
                if self.disk.save_vote(voter_id, vote).is_err() {
                    return;
                }
                term
            };
            if let Some(rep) = self.replicas.get_mut(&voter_id) {
                rep.voted_for = Some(candidate_id);
                rep.last_vote_term_sent = term;
                rep.durable_vote_term = durable_term;
            }
            self.trace(
                "RequestVoteReply",
                Some(voter_id),
                Some(from),
                format!("grant term={term} dur={durable_term}"),
            );
            self.net.send(
                now,
                voter_id,
                from,
                RaftWireMsg::RequestVoteReply {
                    term,
                    voter_id,
                    vote_granted: true,
                    durable_vote_term: durable_term,
                    voter_last_log_term: voter_last_term,
                    voter_last_log_index: voter_last_idx,
                },
                &mut self.prng,
            );
        } else {
            self.net.send(
                now,
                voter_id,
                from,
                RaftWireMsg::RequestVoteReply {
                    term: self.replicas[&voter_id].current_term,
                    voter_id,
                    vote_granted: false,
                    durable_vote_term: self.replicas[&voter_id].durable_vote_term,
                    voter_last_log_term: voter_last_term,
                    voter_last_log_index: voter_last_idx,
                },
                &mut self.prng,
            );
        }
        self.step_state_check("raft-rv-handle", term);
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_request_vote_reply(
        &mut self,
        cand_id: ClusterNodeId,
        reply_term: u64,
        voter_id: ClusterNodeId,
        vote_granted: bool,
        durable_vote_term: u64,
        voter_last_log_term: u64,
        voter_last_log_index: u64,
    ) {
        if !self.is_alive(cand_id) {
            return;
        }
        let cur_term = self.replicas[&cand_id].current_term;
        if reply_term > cur_term {
            self.step_down_to_follower(cand_id, reply_term, true);
            return;
        }
        if reply_term < cur_term || !vote_granted {
            return;
        }

        let skip_log = self.mutation == Some(RaftBugMutation::RaftSkipUpToDateVoteCheck);
        let quorum = self.quorum();
        let won_sample: Option<(RaftElectionSample, u64)> = {
            let rep = self.replicas.get_mut(&cand_id).expect("cand exists");
            let RaftRole::Candidate(cand) = &mut rep.role else {
                return;
            };
            if cand.term != reply_term {
                return;
            }
            if cand.votes_granted.insert(voter_id) {
                cand.min_voter_durable_term = cand.min_voter_durable_term.min(durable_vote_term);
                if (voter_last_log_term, voter_last_log_index) > cand.max_voter_last_log {
                    cand.max_voter_last_log = (voter_last_log_term, voter_last_log_index);
                }
                if skip_log {
                    cand.log_check_skipped = true;
                }
            }
            if cand.votes_granted.len() >= quorum {
                let sample_id = format!("rel-s{}-t{}-n{}", self.cfg.seed, cand.term, cand_id);
                let sample = RaftElectionSample {
                    id: sample_id,
                    term: cand.term,
                    leader_id: cand_id,
                    rf: self.cfg.topology.rf(),
                    votes_granted: cand.votes_granted.len(),
                    min_voter_durable_term: cand.min_voter_durable_term,
                    cand_last_term: cand.last_log_term,
                    cand_last_idx: cand.last_log_index,
                    max_voter_last_term: cand.max_voter_last_log.0,
                    max_voter_last_idx: cand.max_voter_last_log.1,
                    log_check_kw: if cand.log_check_skipped {
                        ":log-check-skipped".to_string()
                    } else {
                        ":log-at-least-verified".to_string()
                    },
                    r_leader_ppm: self.clocks.node(cand_id).rate_ppm,
                };
                Some((sample, cand.term))
            } else {
                None
            }
        };

        if let Some((sample, term)) = won_sample {
            self.oracle
                .check_and_record_raft_election(self.tick, self.clocks.global_ns(), sample);
            self.promote_to_leader(cand_id, term);
        }
    }

    fn promote_to_leader(&mut self, leader_id: ClusterNodeId, term: u64) {
        let (_, last_idx) = self.log_last_term_idx(leader_id);
        let mut next_index = BTreeMap::new();
        let mut match_index = BTreeMap::new();
        for &id in &self.node_ids {
            if id != leader_id {
                next_index.insert(id, last_idx + 1);
                match_index.insert(id, 0);
            }
        }
        let last_snap_idx = self
            .disk
            .get_log_state(leader_id)
            .ok()
            .and_then(|s| s.last_purged_log_id)
            .map(|p| p.index)
            .unwrap_or(0);

        let skip_barrier =
            self.mutation == Some(RaftBugMutation::RaftCommitPriorTermWithoutCurrentEntry);

        let leader_state = LeaderState {
            term,
            barrier_idx: None,
            current_term_committed: false,
            pause_commit_for_fig8: false,
            next_index,
            match_index,
            pending_writes: BTreeMap::new(),
            pending_reads: BTreeMap::new(),
            last_snapshot_idx: last_snap_idx,
        };
        if let Some(rep) = self.replicas.get_mut(&leader_id) {
            rep.role = RaftRole::Leader(leader_state);
            rep.known_leader = Some(leader_id);
        }
        for &id in &self.node_ids {
            if id != leader_id && self.is_alive(id) {
                if let Some(rep) = self.replicas.get_mut(&id) {
                    if rep.current_term <= term && matches!(rep.role, RaftRole::Follower) {
                        rep.known_leader = Some(leader_id);
                    }
                }
            }
        }
        self.raft_elections = self.raft_elections.saturating_add(1);
        self.trace(
            "Term",
            Some(leader_id),
            None,
            format!("elected leader term={term} last_idx={last_idx}"),
        );

        // Append current-term Blank barrier to satisfy Raft §5.4.2 indirect commit
        // (omitted only under RaftCommitPriorTermWithoutCurrentEntry mutation!).
        if !skip_barrier {
            let barrier_idx = last_idx + 1;
            let entry = Entry {
                log_id: LogId::new(CommittedLeaderId::new(term, leader_id), barrier_idx),
                payload: EntryPayload::Blank,
            };
            if self.disk.append_entries(leader_id, vec![entry]).is_ok() {
                if let Some(RaftRole::Leader(ls)) =
                    self.replicas.get_mut(&leader_id).map(|r| &mut r.role)
                {
                    ls.barrier_idx = Some(barrier_idx);
                    ls.pending_writes.insert(
                        barrier_idx,
                        PendingRaftWrite {
                            op_id: None,
                            key: None,
                            token: None,
                            token_after_failover: false,
                            is_post_heal: false,
                            is_blank_barrier: true,
                        },
                    );
                }
            }
        }
        self.replicate_all_peers(leader_id);
        self.step_state_check("raft-leader-elected", term);
    }

    fn step_down_to_follower(
        &mut self,
        node_id: ClusterNodeId,
        new_term: u64,
        persist_blank_vote: bool,
    ) {
        if persist_blank_vote && self.is_alive(node_id) {
            let _ = self.disk.save_vote(node_id, Vote::new(new_term, 0));
        }
        if let Some(rep) = self.replicas.get_mut(&node_id) {
            rep.current_term = new_term;
            rep.voted_for = None;
            if persist_blank_vote {
                rep.durable_vote_term = new_term;
            }
            rep.role = RaftRole::Follower;
            rep.known_leader = None;
        }
    }

    fn replicate_all_peers(&mut self, leader_id: ClusterNodeId) {
        if !self.replicas[&leader_id].is_leader() {
            return;
        }
        let peers: Vec<ClusterNodeId> = self
            .node_ids
            .iter()
            .copied()
            .filter(|&id| id != leader_id)
            .collect();
        for peer in peers {
            self.replicate_to_peer(leader_id, peer);
        }
    }

    fn replicate_to_peer(&mut self, leader_id: ClusterNodeId, peer_id: ClusterNodeId) {
        let Some((term, next_idx, leader_commit)) = self.replicas.get(&leader_id).and_then(|r| {
            let RaftRole::Leader(ls) = &r.role else {
                return None;
            };
            Some((
                ls.term,
                ls.next_index.get(&peer_id).copied().unwrap_or(1),
                r.commit_index,
            ))
        }) else {
            return;
        };

        let Ok(log_state) = self.disk.get_log_state(leader_id) else {
            return;
        };
        let purged_idx = log_state.last_purged_log_id.map(|p| p.index).unwrap_or(0);

        if next_idx <= purged_idx {
            // Follower lagged past purged prefix: ship real HKVSNAP1 snapshot!
            self.send_snapshot_to_peer(leader_id, peer_id, term, leader_commit);
            return;
        }

        let prev_log_index = next_idx.saturating_sub(1);
        let prev_log_term = self.log_term_at(leader_id, prev_log_index).unwrap_or(0);
        let entries = self
            .disk
            .get_log_entries(leader_id, next_idx..)
            .unwrap_or_default();
        let now = self.clocks.global_ns();
        self.net.send(
            now,
            leader_id,
            peer_id,
            RaftWireMsg::AppendEntries {
                term,
                leader_id,
                prev_log_term,
                prev_log_index,
                entries,
                leader_commit,
            },
            &mut self.prng,
        );
    }

    fn send_snapshot_to_peer(
        &mut self,
        leader_id: ClusterNodeId,
        peer_id: ClusterNodeId,
        term: u64,
        leader_commit: u64,
    ) {
        let snap = match self.disk.current_snapshot(leader_id) {
            Ok(Some(s)) => s,
            _ => match self.disk.build_snapshot_and_purge(leader_id, None) {
                Ok(s) => s,
                Err(_) => return,
            },
        };
        let (meta, bytes) = snap;
        let now = self.clocks.global_ns();
        self.trace(
            "InstallSnapshot",
            Some(leader_id),
            Some(peer_id),
            format!(
                "send snap_idx={:?} bytes={}",
                meta.last_log_id.map(|id| id.index),
                bytes.len()
            ),
        );
        self.net.send(
            now,
            leader_id,
            peer_id,
            RaftWireMsg::InstallSnapshot {
                term,
                leader_id,
                meta,
                bytes,
                leader_commit,
            },
            &mut self.prng,
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_append_entries(
        &mut self,
        from: ClusterNodeId,
        follower_id: ClusterNodeId,
        term: u64,
        leader_id: ClusterNodeId,
        prev_log_term: u64,
        prev_log_index: u64,
        entries: Vec<Entry<HomeKvRaftConfig>>,
        leader_commit: u64,
    ) {
        if !self.is_alive(follower_id) {
            return;
        }
        let now = self.clocks.global_ns();
        let cur_term = self.replicas[&follower_id].current_term;
        if term < cur_term {
            self.net.send(
                now,
                follower_id,
                from,
                RaftWireMsg::AppendEntriesReply {
                    term: cur_term,
                    follower_id,
                    success: false,
                    match_index: 0,
                    conflict_index: 1,
                },
                &mut self.prng,
            );
            return;
        }
        if term > cur_term || !matches!(self.replicas[&follower_id].role, RaftRole::Follower) {
            self.step_down_to_follower(follower_id, term, false);
        }
        if let Some(rep) = self.replicas.get_mut(&follower_id) {
            rep.known_leader = Some(leader_id);
        }

        let Ok(log_state) = self.disk.get_log_state(follower_id) else {
            return;
        };
        let purged_idx = log_state.last_purged_log_id.map(|p| p.index).unwrap_or(0);
        let (_, follower_last_idx) = self.log_last_term_idx(follower_id);

        if prev_log_index < purged_idx {
            // Already covered by durable snapshot; report current durable prefix.
            self.net.send(
                now,
                follower_id,
                from,
                RaftWireMsg::AppendEntriesReply {
                    term,
                    follower_id,
                    success: true,
                    match_index: purged_idx.max(self.replicas[&follower_id].last_applied_index),
                    conflict_index: purged_idx + 1,
                },
                &mut self.prng,
            );
            return;
        }

        let prev_matches = if prev_log_index == 0 {
            prev_log_term == 0
        } else {
            self.log_term_at(follower_id, prev_log_index) == Some(prev_log_term)
        };
        if !prev_matches {
            let conflict_idx = follower_last_idx.min(prev_log_index).max(purged_idx + 1);
            self.net.send(
                now,
                follower_id,
                from,
                RaftWireMsg::AppendEntriesReply {
                    term,
                    follower_id,
                    success: false,
                    match_index: 0,
                    conflict_index: conflict_idx,
                },
                &mut self.prng,
            );
            return;
        }

        // Append non-duplicate suffix, truncating uncommitted conflicting entries first.
        let mut to_append = Vec::new();
        for entry in entries {
            let idx = entry.log_id.index;
            if idx <= purged_idx {
                continue;
            }
            if let Some(existing_term) = self.log_term_at(follower_id, idx) {
                if existing_term != entry.log_id.leader_id.term
                    && idx > self.replicas[&follower_id].commit_index
                {
                    if self.disk.truncate(follower_id, entry.log_id).is_err() {
                        return;
                    }
                    to_append.push(entry);
                }
            } else {
                to_append.push(entry);
            }
        }
        if !to_append.is_empty() && self.disk.append_entries(follower_id, to_append).is_err() {
            return;
        }

        let (_, new_last_idx) = self.log_last_term_idx(follower_id);
        let new_commit = leader_commit.min(new_last_idx);
        if new_commit > self.replicas[&follower_id].commit_index {
            if let Some(cterm) = self.log_term_at(follower_id, new_commit) {
                let c_log_id = LogId::new(CommittedLeaderId::new(cterm, leader_id), new_commit);
                // Look up exact LogId from store if present so identity matches strictly.
                let exact_lid = self
                    .disk
                    .get_log_entries(follower_id, new_commit..=new_commit)
                    .ok()
                    .and_then(|v| v.into_iter().next())
                    .map(|e| e.log_id)
                    .unwrap_or(c_log_id);
                if self
                    .disk
                    .save_committed(follower_id, Some(exact_lid))
                    .is_ok()
                {
                    if let Some(rep) = self.replicas.get_mut(&follower_id) {
                        rep.commit_index = new_commit;
                    }
                    self.apply_committed_up_to(follower_id, new_commit, false);
                }
            }
        }

        self.net.send(
            now,
            follower_id,
            from,
            RaftWireMsg::AppendEntriesReply {
                term,
                follower_id,
                success: true,
                match_index: new_last_idx,
                conflict_index: new_last_idx + 1,
            },
            &mut self.prng,
        );
        self.step_state_check("raft-ae-handle", new_last_idx);
    }

    fn handle_append_entries_reply(
        &mut self,
        leader_id: ClusterNodeId,
        reply_term: u64,
        follower_id: ClusterNodeId,
        success: bool,
        match_index: u64,
        conflict_index: u64,
    ) {
        if !self.is_alive(leader_id) {
            return;
        }
        let cur_term = self.replicas[&leader_id].current_term;
        if reply_term > cur_term {
            self.step_down_to_follower(leader_id, reply_term, true);
            return;
        }
        if reply_term < cur_term {
            return;
        }

        let need_retry = {
            let Some(RaftRole::Leader(ls)) = self.replicas.get_mut(&leader_id).map(|r| &mut r.role)
            else {
                return;
            };
            if ls.term != reply_term {
                return;
            }
            if success {
                let prev_match = ls.match_index.get(&follower_id).copied().unwrap_or(0);
                if match_index > prev_match {
                    ls.match_index.insert(follower_id, match_index);
                }
                let prev_next = ls.next_index.get(&follower_id).copied().unwrap_or(1);
                ls.next_index
                    .insert(follower_id, prev_next.max(match_index + 1));
                false
            } else {
                let prev_next = ls.next_index.get(&follower_id).copied().unwrap_or(1);
                let next = conflict_index
                    .max(1)
                    .min(prev_next.saturating_sub(1).max(1));
                ls.next_index.insert(follower_id, next);
                true
            }
        };

        if need_retry {
            self.replicate_to_peer(leader_id, follower_id);
        } else {
            self.try_advance_commit(leader_id);
        }
    }

    fn try_advance_commit(&mut self, leader_id: ClusterNodeId) {
        let Some((term, old_commit, pause_fig8)) = self.replicas.get(&leader_id).and_then(|r| {
            let RaftRole::Leader(ls) = &r.role else {
                return None;
            };
            Some((ls.term, r.commit_index, ls.pause_commit_for_fig8))
        }) else {
            return;
        };
        if pause_fig8 {
            return;
        }
        let (_, last_idx) = self.log_last_term_idx(leader_id);
        if last_idx <= old_commit {
            return;
        }

        let quorum = self.quorum();
        let allow_prior_term =
            self.mutation == Some(RaftBugMutation::RaftCommitPriorTermWithoutCurrentEntry);

        let mut best_commit: Option<(u64, u64, usize)> = None;
        for idx in (old_commit + 1)..=last_idx {
            let acks = 1 + self
                .replicas
                .get(&leader_id)
                .and_then(|r| match &r.role {
                    RaftRole::Leader(ls) => {
                        Some(ls.match_index.values().filter(|&&m| m >= idx).count())
                    }
                    _ => None,
                })
                .unwrap_or(0);
            if acks < quorum {
                break;
            }
            let Some(entry_term) = self.log_term_at(leader_id, idx) else {
                continue;
            };
            // Raft §5.4.2: leader commits directly only entries from its own current term.
            if entry_term == term || allow_prior_term {
                best_commit = Some((idx, entry_term, acks));
            }
        }

        if let Some((new_commit, entry_term, acks)) = best_commit {
            let exact_lid = self
                .disk
                .get_log_entries(leader_id, new_commit..=new_commit)
                .ok()
                .and_then(|v| v.into_iter().next())
                .map(|e| e.log_id)
                .unwrap_or_else(|| {
                    LogId::new(CommittedLeaderId::new(entry_term, leader_id), new_commit)
                });
            if self
                .disk
                .save_committed(leader_id, Some(exact_lid))
                .is_err()
            {
                return;
            }
            let cid = self.next_sample_id("rcm");
            self.oracle.check_and_record_raft_commit(
                self.tick,
                self.clocks.global_ns(),
                RaftCommitSample {
                    id: cid,
                    leader_term: term,
                    entry_term,
                    rf: self.rf(),
                    acks,
                },
            );
            if let Some(rep) = self.replicas.get_mut(&leader_id) {
                rep.commit_index = new_commit;
                if let RaftRole::Leader(ls) = &mut rep.role {
                    if entry_term == term {
                        ls.current_term_committed = true;
                    }
                }
            }
            self.raft_commits = self.raft_commits.saturating_add(1);
            self.apply_committed_up_to(leader_id, new_commit, true);
            self.try_serve_ready_read_indexes(leader_id);
            self.trace(
                "AppendEntries",
                Some(leader_id),
                None,
                format!("commit idx={new_commit} term={entry_term} acks={acks}"),
            );
            self.step_state_check("raft-commit", new_commit);
        }
    }

    fn apply_committed_up_to(&mut self, node_id: ClusterNodeId, target_idx: u64, is_leader: bool) {
        let start = self.replicas[&node_id].last_applied_index + 1;
        if start > target_idx {
            return;
        }
        let Ok(entries) = self.disk.get_log_entries(node_id, start..=target_idx) else {
            return;
        };
        let now = self.clocks.global_ns();
        for entry in entries {
            let idx = entry.log_id.index;
            let entry_term = entry.log_id.leader_id.term;
            let before_hits = self.disk.dedup_hits(node_id).unwrap_or(0);
            let Ok(resps) = self.disk.apply_to_sm(node_id, vec![entry]) else {
                return;
            };
            let after_hits = self.disk.dedup_hits(node_id).unwrap_or(0);
            let resp = resps.into_iter().next().unwrap_or(RaftResponse::Noop);
            if let Some(rep) = self.replicas.get_mut(&node_id) {
                rep.last_applied_index = idx;
                rep.last_applied_term = entry_term;
            }
            if is_leader {
                let pending = self
                    .replicas
                    .get_mut(&node_id)
                    .and_then(|r| match &mut r.role {
                        RaftRole::Leader(ls) => ls.pending_writes.remove(&idx),
                        _ => None,
                    });
                if let Some(pw) = pending {
                    if pw.is_blank_barrier {
                        continue;
                    }
                    if pw.is_post_heal {
                        self.post_heal_writes = self.post_heal_writes.saturating_add(1);
                    }
                    if let Some(tok) = pw.token {
                        if after_hits > before_hits {
                            self.oracle
                                .record_token_dedup_hit(tok, pw.token_after_failover);
                        } else {
                            self.oracle.record_token_execution(
                                self.tick,
                                now,
                                tok,
                                pw.token_after_failover,
                            );
                        }
                    }
                    if let (Some(op_id), Some(key)) = (pw.op_id, pw.key) {
                        if let RaftResponse::Data(data_res) = resp {
                            let ver = data_res
                                .as_ref()
                                .ok()
                                .and_then(extract_response_version)
                                .unwrap_or(idx);
                            let slot = SimLogSlot {
                                ballot: SimTermBallot {
                                    round: entry_term,
                                    node_id: 0,
                                },
                                seq: idx,
                            };
                            self.oracle
                                .record_acked_write_slot(self.tick, now, &key, slot, ver);
                            self.complete_client_op(op_id, data_res);
                        }
                    }
                }
            }
        }
    }

    // -----------------------------------------------------------------------
    // ReadIndex (Heartbeat Quorum, NO Leases)
    // -----------------------------------------------------------------------

    fn submit_read_index(
        &mut self,
        leader_id: ClusterNodeId,
        key: &[u8],
        command: SimCommandKind,
        post_heal: bool,
    ) {
        let Some((term, committed_term, commit_at_invoke, barrier_opt)) =
            self.replicas.get(&leader_id).and_then(|r| {
                let RaftRole::Leader(ls) = &r.role else {
                    return None;
                };
                if !ls.current_term_committed
                    && self.mutation != Some(RaftBugMutation::RaftStaleLeaderReadWithoutQuorum)
                {
                    return None;
                }
                let committed_term = if ls.current_term_committed {
                    ls.term
                } else {
                    r.last_applied_term
                };
                let barrier = ls.barrier_idx.unwrap_or(r.commit_index).max(r.commit_index);
                Some((ls.term, committed_term, r.commit_index, barrier))
            })
        else {
            return;
        };

        let now = self.clocks.global_ns();
        let now_us = self.clocks.global_us();
        let op_id = self.alloc_op(
            leader_id,
            key.to_vec(),
            command.clone(),
            None,
            false,
            post_heal,
        );
        let read_id = self.next_read_id;
        self.next_read_id = self.next_read_id.saturating_add(1);

        let mut hb_acks = BTreeSet::new();
        hb_acks.insert(leader_id);

        if self.mutation == Some(RaftBugMutation::RaftStaleLeaderReadWithoutQuorum) {
            // Bug mutation: serve ReadIndex locally with ZERO heartbeat quorum!
            let applied = self.replicas[&leader_id].last_applied_index;
            let op_cmd = command.to_data_command(key);
            if let Ok(res) = self.disk.read_data(leader_id, &op_cmd) {
                let rid = self.next_sample_id("rri-stale");
                self.oracle.check_and_record_raft_read_index(
                    self.tick,
                    now,
                    RaftReadIndexSample {
                        id: rid,
                        term,
                        committed_term,
                        rf: self.rf(),
                        commit_at_invoke,
                        barrier_idx: barrier_opt,
                        applied_at_serve: applied,
                        hb_acks: 1, // < quorum!
                        max_hb_voter_term: term,
                        t_invoke_us: now_us,
                        t_min_hb_send_us: now_us,
                        t_hb_ack_us: now_us,
                        t_serve_us: now_us,
                        r_leader_ppm: self.clocks.node(leader_id).rate_ppm,
                    },
                );
                self.complete_client_op(op_id, res);
            }
            return;
        }

        let pr = PendingReadIndex {
            op_id,
            term,
            committed_term,
            key: key.to_vec(),
            command,
            commit_at_invoke,
            barrier_idx: barrier_opt,
            t_invoke_us: now_us,
            t_min_hb_send_us: now_us,
            t_hb_ack_us: None,
            hb_acks,
            max_hb_voter_term: term,
            post_heal,
            served: false,
        };
        if let Some(RaftRole::Leader(ls)) = self.replicas.get_mut(&leader_id).map(|r| &mut r.role) {
            ls.pending_reads.insert(read_id, pr);
        }

        let peers: Vec<ClusterNodeId> = self
            .node_ids
            .iter()
            .copied()
            .filter(|&id| id != leader_id)
            .collect();
        for peer in peers {
            self.net.send(
                now,
                leader_id,
                peer,
                RaftWireMsg::ReadIndexHeartbeat {
                    term,
                    read_id,
                    leader_commit: commit_at_invoke,
                },
                &mut self.prng,
            );
        }
        self.trace(
            "ReadIndex",
            Some(leader_id),
            None,
            format!("invoke read_id={read_id} barrier={barrier_opt} term={term}"),
        );
    }

    fn handle_read_index_hb(
        &mut self,
        from: ClusterNodeId,
        follower_id: ClusterNodeId,
        term: u64,
        read_id: u64,
        leader_commit: u64,
    ) {
        if !self.is_alive(follower_id) {
            return;
        }
        let now = self.clocks.global_ns();
        let cur_term = self.replicas[&follower_id].current_term;
        if term < cur_term {
            self.net.send(
                now,
                follower_id,
                from,
                RaftWireMsg::ReadIndexHeartbeatReply {
                    term: cur_term,
                    follower_id,
                    read_id,
                    ok: false,
                },
                &mut self.prng,
            );
            return;
        }
        if term > cur_term {
            self.step_down_to_follower(follower_id, term, false);
        }
        let (_, last_idx) = self.log_last_term_idx(follower_id);
        let new_commit = leader_commit.min(last_idx);
        if new_commit > self.replicas[&follower_id].commit_index {
            if let Some(rep) = self.replicas.get_mut(&follower_id) {
                rep.commit_index = new_commit;
            }
            self.apply_committed_up_to(follower_id, new_commit, false);
        }
        self.net.send(
            now,
            follower_id,
            from,
            RaftWireMsg::ReadIndexHeartbeatReply {
                term,
                follower_id,
                read_id,
                ok: true,
            },
            &mut self.prng,
        );
    }

    fn handle_read_index_hb_reply(
        &mut self,
        leader_id: ClusterNodeId,
        reply_term: u64,
        follower_id: ClusterNodeId,
        read_id: u64,
        ok: bool,
    ) {
        if !self.is_alive(leader_id) {
            return;
        }
        let cur_term = self.replicas[&leader_id].current_term;
        if reply_term > cur_term {
            self.step_down_to_follower(leader_id, reply_term, true);
            return;
        }
        if !ok || reply_term < cur_term {
            return;
        }
        let now_us = self.clocks.global_us();
        let quorum = self.quorum();
        if let Some(RaftRole::Leader(ls)) = self.replicas.get_mut(&leader_id).map(|r| &mut r.role) {
            if let Some(pr) = ls.pending_reads.get_mut(&read_id) {
                if pr.served || pr.term != reply_term {
                    return;
                }
                pr.hb_acks.insert(follower_id);
                pr.max_hb_voter_term = pr.max_hb_voter_term.max(reply_term);
                if pr.hb_acks.len() >= quorum && pr.t_hb_ack_us.is_none() {
                    pr.t_hb_ack_us = Some(now_us);
                }
            }
        }
        self.try_serve_ready_read_indexes(leader_id);
    }

    fn try_serve_ready_read_indexes(&mut self, leader_id: ClusterNodeId) {
        let Some(applied) = self.replicas.get(&leader_id).map(|r| r.last_applied_index) else {
            return;
        };
        let quorum = self.quorum();
        let ready_ids: Vec<u64> = self
            .replicas
            .get(&leader_id)
            .and_then(|r| match &r.role {
                RaftRole::Leader(ls) => Some(
                    ls.pending_reads
                        .iter()
                        .filter(|(_, pr)| {
                            !pr.served
                                && pr.t_hb_ack_us.is_some()
                                && pr.hb_acks.len() >= quorum
                                && applied >= pr.barrier_idx
                        })
                        .map(|(&id, _)| id)
                        .collect(),
                ),
                _ => None,
            })
            .unwrap_or_default();

        for rid_key in ready_ids {
            let Some(mut pr) = self
                .replicas
                .get_mut(&leader_id)
                .and_then(|r| match &mut r.role {
                    RaftRole::Leader(ls) => ls.pending_reads.remove(&rid_key),
                    _ => None,
                })
            else {
                continue;
            };
            let op_cmd = pr.command.to_data_command(&pr.key);
            let Ok(res) = self.disk.read_data(leader_id, &op_cmd) else {
                continue;
            };
            let now = self.clocks.global_ns();
            let ack_us = pr.t_hb_ack_us.unwrap_or(pr.t_min_hb_send_us);
            let serve_us = self.clocks.global_us();
            let sample_id = self.next_sample_id("rri");
            self.oracle.check_and_record_raft_read_index(
                self.tick,
                now,
                RaftReadIndexSample {
                    id: sample_id,
                    term: pr.term,
                    committed_term: pr.committed_term,
                    rf: self.rf(),
                    commit_at_invoke: pr.commit_at_invoke,
                    barrier_idx: pr.barrier_idx,
                    applied_at_serve: applied,
                    hb_acks: pr.hb_acks.len(),
                    max_hb_voter_term: pr.max_hb_voter_term,
                    t_invoke_us: pr.t_invoke_us,
                    t_min_hb_send_us: pr.t_min_hb_send_us,
                    t_hb_ack_us: ack_us,
                    t_serve_us: serve_us,
                    r_leader_ppm: self.clocks.node(leader_id).rate_ppm,
                },
            );
            self.raft_read_index_reads = self.raft_read_index_reads.saturating_add(1);
            if pr.post_heal {
                self.post_heal_read_index_reads = self.post_heal_read_index_reads.saturating_add(1);
            }
            pr.served = true;
            if let Ok(resp) = &res {
                if let Some(v) = extract_response_version(resp) {
                    self.oracle.record_read_version(v);
                }
            }
            self.complete_client_op(pr.op_id, res);
            self.trace(
                "ReadIndex",
                Some(leader_id),
                None,
                format!(
                    "served read_id={rid_key} hb_acks={} applied={applied}",
                    pr.hb_acks.len()
                ),
            );
        }
    }

    // -----------------------------------------------------------------------
    // InstallSnapshot Handling (Catch-Up & Idempotent Retry)
    // -----------------------------------------------------------------------

    #[allow(clippy::too_many_arguments)]
    fn handle_install_snapshot(
        &mut self,
        from: ClusterNodeId,
        follower_id: ClusterNodeId,
        term: u64,
        leader_id: ClusterNodeId,
        meta: SnapshotMeta<RaftNodeId, RaftNode>,
        bytes: Vec<u8>,
        leader_commit: u64,
    ) {
        if !self.is_alive(follower_id) {
            return;
        }
        let now = self.clocks.global_ns();
        let cur_term = self.replicas[&follower_id].current_term;
        if term < cur_term {
            self.net.send(
                now,
                follower_id,
                from,
                RaftWireMsg::InstallSnapshotReply {
                    term: cur_term,
                    follower_id,
                    ok: false,
                    last_applied_idx: self.replicas[&follower_id].last_applied_index,
                },
                &mut self.prng,
            );
            return;
        }
        if term > cur_term {
            self.step_down_to_follower(follower_id, term, false);
        }
        if let Some(rep) = self.replicas.get_mut(&follower_id) {
            rep.known_leader = Some(leader_id);
        }

        let prev_term = self.replicas[&follower_id].last_applied_term;
        let prev_applied_idx = self.replicas[&follower_id].last_applied_index;
        let Some(snap_lid) = meta.last_log_id else {
            return;
        };
        if snap_lid.index < prev_applied_idx {
            // Stale reordered snapshot packet: ignore without regressing applied state.
            return;
        }

        let Ok((_, post_applied)) = self.disk.install_snapshot(follower_id, &meta, &bytes) else {
            return;
        };
        if snap_lid.index > self.replicas[&follower_id].commit_index
            && self
                .disk
                .save_committed(follower_id, Some(snap_lid))
                .is_err()
        {
            return;
        }
        let post_applied_idx = post_applied.map(|p| p.index).unwrap_or(0);
        let commit_idx = leader_commit;

        let sid = self.next_sample_id("rsn");
        self.oracle.check_and_record_raft_snapshot_install(
            self.tick,
            now,
            RaftSnapshotInstallSample {
                id: sid,
                prev_term,
                prev_applied_idx,
                snap_term: snap_lid.leader_id.term,
                snap_idx: snap_lid.index,
                commit_idx,
                post_applied_idx,
                snap_bytes: bytes.len() as u64,
                max_bytes: self.disk.snapshot_max_bytes() as u64,
                meta_check_kw: ":meta-matched-and-retry-safe".to_string(),
                status_kw: ":installed-monotonic".to_string(),
            },
        );
        self.raft_snapshot_installs = self.raft_snapshot_installs.saturating_add(1);
        let is_catchup = snap_lid.index > prev_applied_idx;
        if is_catchup {
            self.raft_snapshot_catchups = self.raft_snapshot_catchups.saturating_add(1);
        }
        if let Some(rep) = self.replicas.get_mut(&follower_id) {
            rep.last_applied_index = post_applied_idx;
            rep.last_applied_term = snap_lid.leader_id.term;
            rep.commit_index = rep.commit_index.max(snap_lid.index);
        }
        self.trace(
            "InstallSnapshot",
            Some(follower_id),
            Some(from),
            format!(
                "installed prev={prev_applied_idx} snap={} catchup={is_catchup}",
                snap_lid.index
            ),
        );
        self.net.send(
            now,
            follower_id,
            from,
            RaftWireMsg::InstallSnapshotReply {
                term,
                follower_id,
                ok: true,
                last_applied_idx: post_applied_idx,
            },
            &mut self.prng,
        );

        // Emit one idempotent retry of the exact same snapshot to exercise
        // HomeKvStateMachine's snap_idx == prev_applied_idx retry-safe branch.
        if is_catchup && !self.emitted_retry_snapshot {
            self.emitted_retry_snapshot = true;
            self.net.send(
                now,
                leader_id,
                follower_id,
                RaftWireMsg::InstallSnapshot {
                    term,
                    leader_id,
                    meta,
                    bytes,
                    leader_commit,
                },
                &mut self.prng,
            );
        }
        self.step_state_check("raft-snap-install", post_applied_idx);
    }

    fn handle_install_snapshot_reply(
        &mut self,
        leader_id: ClusterNodeId,
        reply_term: u64,
        follower_id: ClusterNodeId,
        ok: bool,
        last_applied_idx: u64,
    ) {
        if !self.is_alive(leader_id) {
            return;
        }
        let cur_term = self.replicas[&leader_id].current_term;
        if reply_term > cur_term {
            self.step_down_to_follower(leader_id, reply_term, true);
            return;
        }
        if !ok || reply_term < cur_term {
            return;
        }
        if let Some(RaftRole::Leader(ls)) = self.replicas.get_mut(&leader_id).map(|r| &mut r.role) {
            let pm = ls.match_index.get(&follower_id).copied().unwrap_or(0);
            ls.match_index.insert(follower_id, pm.max(last_applied_idx));
            let pn = ls.next_index.get(&follower_id).copied().unwrap_or(1);
            ls.next_index
                .insert(follower_id, pn.max(last_applied_idx + 1));
        }
        self.try_advance_commit(leader_id);
    }

    // -----------------------------------------------------------------------
    // Client Writes & Real PlacementCatalog Commands
    // -----------------------------------------------------------------------

    fn submit_raft_command(
        &mut self,
        leader_id: ClusterNodeId,
        cmd: RaftCommand,
        pw: PendingRaftWrite,
    ) -> Option<u64> {
        let term = self.replicas.get(&leader_id).and_then(|r| match &r.role {
            RaftRole::Leader(ls) => Some(ls.term),
            _ => None,
        })?;
        let (_, last_idx) = self.log_last_term_idx(leader_id);
        let idx = last_idx + 1;
        let entry = Entry {
            log_id: LogId::new(CommittedLeaderId::new(term, leader_id), idx),
            payload: EntryPayload::Normal(cmd),
        };
        if self.disk.append_entries(leader_id, vec![entry]).is_err() {
            return None;
        }
        if let Some(RaftRole::Leader(ls)) = self.replicas.get_mut(&leader_id).map(|r| &mut r.role) {
            ls.pending_writes.insert(idx, pw);
        }
        self.replicate_all_peers(leader_id);
        Some(idx)
    }

    fn submit_client_write(
        &mut self,
        leader_id: ClusterNodeId,
        key: &[u8],
        command: SimCommandKind,
        token: Option<IdempotencyToken>,
        post_heal: bool,
    ) -> Option<u64> {
        self.submit_client_write_internal(leader_id, key, command, token, token, false, post_heal)
    }

    #[allow(clippy::too_many_arguments)]
    fn submit_client_write_internal(
        &mut self,
        leader_id: ClusterNodeId,
        key: &[u8],
        command: SimCommandKind,
        record_token: Option<IdempotencyToken>,
        wire_token: Option<IdempotencyToken>,
        after_failover: bool,
        post_heal: bool,
    ) -> Option<u64> {
        if !self.replicas[&leader_id].is_leader() {
            return None;
        }
        let op_id = self.alloc_op(
            leader_id,
            key.to_vec(),
            command.clone(),
            record_token,
            after_failover,
            post_heal,
        );
        let state_floor = self.disk.logical_clock_ms(leader_id).unwrap_or(1_000);
        let ts_ms = self.clocks.stamp_hlc_ms(leader_id, state_floor);
        let cmd = RaftCommand::Data {
            command_ts_ms: ts_ms,
            token: wire_token,
            op: command.to_data_command(key),
        };
        let res = self.submit_raft_command(
            leader_id,
            cmd,
            PendingRaftWrite {
                op_id: Some(op_id),
                key: Some(key.to_vec()),
                token: record_token,
                token_after_failover: after_failover,
                is_post_heal: post_heal,
                is_blank_barrier: false,
            },
        );
        res?;
        Some(op_id)
    }

    fn bootstrap_catalog(&mut self, leader_id: ClusterNodeId) {
        if self.catalog_bootstrapped {
            return;
        }
        let eligible_nodes: Vec<EligibleNode> = self
            .cfg
            .topology
            .node_locations()
            .iter()
            .map(|loc| EligibleNode {
                node_id: loc.node_id,
                raft_endpoint: format!("127.0.0.1:{}", 19000 + loc.node_id),
                failure_domain: format!("{}/{}", loc.cloud_region, loc.availability_zone),
            })
            .collect();
        let cmd = RaftCommand::CatalogMutation {
            command: CatalogCommand::Bootstrap {
                cluster_id: [0x42; 16],
                eligible_nodes,
            },
        };
        if self
            .submit_raft_command(
                leader_id,
                cmd,
                PendingRaftWrite {
                    op_id: None,
                    key: None,
                    token: None,
                    token_after_failover: false,
                    is_post_heal: false,
                    is_blank_barrier: true,
                },
            )
            .is_some()
        {
            self.catalog_bootstrapped = true;
            self.trace(
                "Catalog",
                Some(leader_id),
                None,
                "bootstrap PlacementCatalog",
            );
        }
    }

    fn maybe_update_catalog_desired_leader(&mut self) {
        let Some(leader_id) = self.find_leader() else {
            return;
        };
        let Ok(Some(bytes)) = self.disk.get_raw(leader_id, CATALOG_STATE_KEY) else {
            return;
        };
        let Ok(catalog) = PlacementCatalog::restore_snapshot(&bytes) else {
            return;
        };
        let Some(state) = catalog.state() else {
            return;
        };
        let Some(placement) = state.placements.get(&0) else {
            return;
        };
        let next_leader = placement.voters[self.prng.range_usize(placement.voters.len())];
        let cmd = RaftCommand::CatalogMutation {
            command: CatalogCommand::SetDesiredLeader {
                expected_epoch: state.placement_epoch,
                shard_id: 0,
                new_leader: next_leader,
            },
        };
        let _ = self.submit_raft_command(
            leader_id,
            cmd,
            PendingRaftWrite {
                op_id: None,
                key: None,
                token: None,
                token_after_failover: false,
                is_post_heal: false,
                is_blank_barrier: true,
            },
        );
    }

    fn alloc_op(
        &mut self,
        node_id: ClusterNodeId,
        key: Vec<u8>,
        command: SimCommandKind,
        token: Option<IdempotencyToken>,
        is_retry: bool,
        post_heal: bool,
    ) -> u64 {
        let op_id = self.next_op_id;
        self.next_op_id = self.next_op_id.saturating_add(1);
        let state_floor = self.disk.logical_clock_ms(node_id).unwrap_or(1_000);
        let ts_ms = self.clocks.stamp_hlc_ms(node_id, state_floor);
        let idx = self.history.len();
        self.history.push(SimClientOp {
            op_id,
            client_id: 1,
            key,
            command,
            token,
            invoke_ns: self.clocks.global_ns(),
            complete_ns: None,
            effective_ts_ms: ts_ms,
            result: None,
            served_by_backup: false,
            is_retry,
            post_heal,
        });
        self.op_index_by_id.insert(op_id, idx);
        op_id
    }

    fn complete_client_op(&mut self, op_id: u64, result: Result<DataResponse, DataError>) {
        if let Some(&idx) = self.op_index_by_id.get(&op_id) {
            if let Some(op) = self.history.get_mut(idx) {
                if op.complete_ns.is_none() {
                    op.complete_ns = Some(self.clocks.global_ns());
                    op.result = Some(result);
                }
            }
        }
    }

    // -----------------------------------------------------------------------
    // Fault Injection & Dedicated Mutation Probes
    // -----------------------------------------------------------------------

    fn inject_transient_io_error(&mut self) {
        let alive: Vec<ClusterNodeId> = self
            .node_ids
            .iter()
            .copied()
            .filter(|&id| self.is_alive(id) && !self.replicas[&id].is_leader())
            .collect();
        let Some(&target) = alive.first() else {
            return;
        };
        self.disk.arm_transient_io_error(target);
        // Trigger a rejected append right away so TransientIoError fault record is emitted cleanly.
        let dummy = Entry {
            log_id: LogId::new(
                CommittedLeaderId::new(self.replicas[&target].current_term.max(1), target),
                self.log_last_term_idx(target).1 + 1,
            ),
            payload: EntryPayload::Blank,
        };
        let _ = self.disk.append_entries(target, vec![dummy]);
        self.trace(
            "StorageFault",
            Some(target),
            None,
            "transient-io-error rejected without mutation",
        );
    }

    fn inject_asymmetric_partition(&mut self) {
        let alive: Vec<ClusterNodeId> = self
            .node_ids
            .iter()
            .copied()
            .filter(|&id| self.is_alive(id))
            .collect();
        if alive.len() < 2 {
            return;
        }
        let a = alive[self.prng.range_usize(alive.len())];
        let mut b = alive[self.prng.range_usize(alive.len())];
        if a == b {
            b = alive[(self.prng.range_usize(alive.len()) + 1) % alive.len()];
        }
        if a == b {
            return;
        }
        self.net.partition_one_way(a, b);
        self.trace(
            "Partition",
            Some(a),
            Some(b),
            format!("asymmetric one-way cut {a}->{b}"),
        );
    }

    fn inject_crash_with_torn_tail(&mut self, node_id: ClusterNodeId, down_ns: u64) {
        if !self.is_alive(node_id) {
            return;
        }
        let active_alive = self
            .node_ids
            .iter()
            .filter(|&&id| self.is_alive(id))
            .count();
        if active_alive <= self.quorum() {
            return;
        }
        self.disk.crash_and_close(node_id);
        let injected = self
            .disk
            .inject_active_torn_tail(node_id, &mut self.prng)
            .unwrap_or(false);
        let fault = if injected {
            Some(StorageFaultClass::ActiveWalTornTail)
        } else {
            None
        };
        if let Some(rep) = self.replicas.get_mut(&node_id) {
            rep.clear_ephemeral_on_crash();
            rep.status = ReplicaStatus::Crashed {
                reboot_at_global_ns: self.clocks.global_ns().saturating_add(down_ns),
                pending_fault: fault,
            };
        }
        self.trace(
            "Crash",
            Some(node_id),
            None,
            format!("crashed torn_tail={injected}"),
        );
    }

    fn isolate_lagging_follower_and_advance_snapshot(&mut self, lag_node: ClusterNodeId) {
        if !self.is_alive(lag_node) {
            return;
        }
        // Heal majority first so commits + snapshot purge proceed deterministically.
        let maj: BTreeSet<ClusterNodeId> = self
            .node_ids
            .iter()
            .copied()
            .filter(|&id| id != lag_node && !self.disk.is_quarantined(id))
            .collect();
        if maj.len() < self.quorum() {
            return;
        }
        self.net.heal_between(&maj);
        let mut iso = BTreeSet::new();
        iso.insert(lag_node);
        self.net.partition_symmetric(&iso, &maj);

        if self.find_leader().is_none_or(|l| l == lag_node) {
            let new_l = *maj.iter().next().expect("maj non-empty");
            self.start_election(new_l, None);
            self.pump_until(self.clocks.global_ns() + 140_000_000, 80);
        }

        let Some(leader) = self.find_leader() else {
            return;
        };
        for i in 0..SNAPSHOT_PURGE_LAG_ENTRIES {
            let val = format!("snap-v{i}").into_bytes();
            self.submit_client_write(
                leader,
                b"alpha",
                SimCommandKind::SetAlways { value: val },
                None,
                false,
            );
            self.pump_until(self.clocks.global_ns() + 50_000_000, 30);
        }

        // Ensure snapshot is built & WAL purged through leader's committed log_id.
        let commit_idx = self.replicas[&leader].commit_index;
        if commit_idx > 0 {
            let applied = self.replicas[&leader].last_applied_index;
            let target_idx = commit_idx.min(applied);
            if target_idx > 0 {
                let purge_lid = self
                    .disk
                    .get_log_entries(leader, target_idx..=target_idx)
                    .ok()
                    .and_then(|v| v.into_iter().next())
                    .map(|e| e.log_id);
                if self
                    .disk
                    .build_snapshot_and_purge(leader, purge_lid)
                    .is_ok()
                {
                    if let Some(RaftRole::Leader(ls)) =
                        self.replicas.get_mut(&leader).map(|r| &mut r.role)
                    {
                        ls.last_snapshot_idx = target_idx;
                    }
                    self.trace(
                        "InstallSnapshot",
                        Some(leader),
                        Some(lag_node),
                        format!("leader built+purged snapshot through idx={target_idx}"),
                    );
                }
            }
        }
    }

    fn reconnect_and_catchup_via_snapshot(&mut self, lag_node: ClusterNodeId) {
        if !self.is_alive(lag_node) {
            return;
        }
        let Some(leader) = self.find_leader() else {
            return;
        };
        let healthy = crate::cluster::sim::network::LinkPolicy::healthy(2_000_000, 4_000_000);
        self.net.heal_link(leader, lag_node, healthy);
        self.net.heal_link(lag_node, leader, healthy);
        self.replicate_to_peer(leader, lag_node);
        self.pump_until(self.clocks.global_ns() + 140_000_000, 80);
    }

    fn pick_permanent_corruption_class(&self) -> StorageFaultClass {
        let classes = StorageFaultClass::RAFT_PERMANENT_CORRUPTIONS;
        classes[(self.cfg.seed as usize) % classes.len()]
    }

    fn inject_forced_storage_fault(&mut self, fault: StorageFaultClass) {
        let target = self.node_ids[self.node_ids.len() - 1];
        match fault {
            StorageFaultClass::TransientIoError => self.inject_transient_io_error(),
            StorageFaultClass::ActiveWalTornTail => {
                self.inject_crash_with_torn_tail(target, 60_000_000);
            }
            perm if perm.is_raft_supported() => {
                self.inject_permanent_corruption_crash_and_reboot(target, perm);
            }
            _ => {}
        }
    }

    fn ensure_target_storage_prereqs(&mut self, target: ClusterNodeId, class: StorageFaultClass) {
        let Ok(log_state) = self.disk.get_log_state(target) else {
            return;
        };
        let mut next_idx = log_state.last_log_id.map(|id| id.index).unwrap_or(0) + 1;
        let term = log_state
            .last_log_id
            .map(|id| id.leader_id.term)
            .unwrap_or(1)
            .max(1);

        // Append extra padded entries if we need >= 2 segments for SealedWalTruncation
        // or at least 1 segment for WAL corruption.
        let need_segs = if class == StorageFaultClass::SealedWalTruncation {
            2
        } else {
            1
        };
        let mut guard = 0;
        while self.disk.wal_segment_count(target) < need_segs && guard < 16 {
            let entry = Entry {
                log_id: LogId::new(CommittedLeaderId::new(term, target), next_idx),
                payload: EntryPayload::Normal(RaftCommand::Data {
                    command_ts_ms: 1_000 + next_idx,
                    token: None,
                    op: DataCommand::Set {
                        key: format!("pad-{next_idx}").into_bytes(),
                        value: vec![b'z'; 192],
                        condition: crate::data_model::SetCondition::Always,
                        ttl: crate::data_model::TtlSpec::Clear,
                        return_prev: false,
                    },
                }),
            };
            if self.disk.append_entries(target, vec![entry]).is_err() {
                break;
            }
            next_idx += 1;
            guard += 1;
        }
        if matches!(
            class,
            StorageFaultClass::CorruptSnapshot | StorageFaultClass::SnapshotAheadOfWal
        ) && !self.disk.has_snapshot_file(target)
        {
            let _ = self.disk.build_snapshot_and_purge(target, None);
        }
        if !self.disk.has_meta_file(target) {
            let _ = self.disk.save_vote(target, Vote::new(term, target));
        }
    }

    fn inject_permanent_corruption_crash_and_reboot(
        &mut self,
        target: ClusterNodeId,
        class: StorageFaultClass,
    ) {
        if !self.is_alive(target) {
            return;
        }
        let max_corrupt = self.rf().saturating_sub(1) / 2;
        if self.disk.corrupt_nodes().len() >= max_corrupt {
            return;
        }
        let ignore_mut = self.mutation == Some(RaftBugMutation::RaftIgnoreWalOrSnapshotCorruption);
        self.ensure_target_storage_prereqs(target, class);
        self.disk.crash_and_close(target);
        let injected = self
            .disk
            .inject_permanent_corruption(target, class, false)
            .unwrap_or(false);
        if !injected {
            // Reopen cleanly if prerequisite wasn't met.
            let _ = self.disk.reopen_and_recover(target, None, false);
            return;
        }
        if let Some(rep) = self.replicas.get_mut(&target) {
            rep.clear_ephemeral_on_crash();
        }
        let res = self
            .disk
            .reopen_and_recover(target, Some(class), ignore_mut);
        match res {
            Ok((_metrics, bypassed, lost_acked)) => {
                self.reboots = self.reboots.saturating_add(1);
                if lost_acked > 0 {
                    self.oracle.lost_acked_writes =
                        self.oracle.lost_acked_writes.saturating_add(lost_acked);
                }
                if let Some(rep) = self.replicas.get_mut(&target) {
                    rep.status = ReplicaStatus::Alive;
                    rep.corrupt_bypassed = bypassed;
                }
                self.trace(
                    "StorageFault",
                    Some(target),
                    None,
                    format!("{:?} bypassed={bypassed} lost={lost_acked}", class),
                );
            }
            Err(_) => {
                self.reboots = self.reboots.saturating_add(1);
                if let Some(rep) = self.replicas.get_mut(&target) {
                    rep.status = ReplicaStatus::QuarantinedCorrupt;
                }
                self.trace(
                    "StorageFault",
                    Some(target),
                    None,
                    format!("{:?} failed-closed quarantined", class),
                );
            }
        }
        self.step_state_check("raft-storage-corrupt", target);
    }

    fn process_due_reboots(&mut self) {
        let now = self.clocks.global_ns();
        let due: Vec<(ClusterNodeId, Option<StorageFaultClass>)> = self
            .replicas
            .iter()
            .filter_map(|(&id, rep)| match rep.status {
                ReplicaStatus::Crashed {
                    reboot_at_global_ns,
                    pending_fault,
                } if now >= reboot_at_global_ns => Some((id, pending_fault)),
                _ => None,
            })
            .collect();
        for (id, fault) in due {
            self.reboot_node(id, fault);
        }
    }

    fn reboot_node(&mut self, node_id: ClusterNodeId, fault: Option<StorageFaultClass>) {
        let ignore_mut = self.mutation == Some(RaftBugMutation::RaftIgnoreWalOrSnapshotCorruption);
        match self.disk.reopen_and_recover(node_id, fault, ignore_mut) {
            Ok((metrics, bypassed, lost_acked)) => {
                let rec_vote_term = self
                    .disk
                    .read_vote(node_id)
                    .ok()
                    .flatten()
                    .map(|v| v.leader_id.term)
                    .unwrap_or(0);
                let rec_voted_for = self
                    .disk
                    .read_vote(node_id)
                    .ok()
                    .flatten()
                    .map(|v| v.leader_id.node_id)
                    .filter(|&id| id != 0);
                let rec_commit = self
                    .disk
                    .read_committed(node_id)
                    .ok()
                    .flatten()
                    .map(|c| c.index)
                    .unwrap_or(0);
                let (rec_applied, _) = self.disk.applied_state(node_id).unwrap_or_default();
                let rec_applied_idx = rec_applied.map(|a| a.index).unwrap_or(0);
                let rec_applied_term = rec_applied.map(|a| a.leader_id.term).unwrap_or(0);

                if lost_acked > 0 {
                    self.oracle.lost_acked_writes =
                        self.oracle.lost_acked_writes.saturating_add(lost_acked);
                }
                if let Some(rep) = self.replicas.get_mut(&node_id) {
                    rep.status = ReplicaStatus::Alive;
                    rep.role = RaftRole::Follower;
                    rep.current_term = rec_vote_term.max(rep.current_term);
                    rep.durable_vote_term = rec_vote_term;
                    rep.last_vote_term_sent = rec_vote_term;
                    rep.voted_for = rec_voted_for;
                    rep.commit_index = rec_commit.max(rec_applied_idx);
                    rep.last_applied_index = rec_applied_idx;
                    rep.last_applied_term = rec_applied_term;
                    rep.corrupt_bypassed = bypassed;
                }
                self.reboots = self.reboots.saturating_add(1);
                if metrics.torn_tail_truncations > 0 {
                    self.trace(
                        "Reboot",
                        Some(node_id),
                        None,
                        format!(
                            "truncated {} torn tail(s), recovered commit={rec_commit}",
                            metrics.torn_tail_truncations
                        ),
                    );
                } else {
                    self.trace(
                        "Reboot",
                        Some(node_id),
                        None,
                        format!("clean reboot commit={rec_commit} bypassed={bypassed}"),
                    );
                }
            }
            Err(_) => {
                self.reboots = self.reboots.saturating_add(1);
                if let Some(rep) = self.replicas.get_mut(&node_id) {
                    rep.status = ReplicaStatus::QuarantinedCorrupt;
                }
                self.trace("Reboot", Some(node_id), None, "quarantined corrupt");
            }
        }
        self.step_state_check("raft-reboot", node_id);
    }

    fn run_failover_idempotency_scenario(&mut self) {
        let Some(leader1) = self.find_leader() else {
            return;
        };
        let seq = self.next_client_seq;
        self.next_client_seq = self.next_client_seq.saturating_add(1);
        let tok = IdempotencyToken {
            client_id: 77,
            seq_no: seq,
        };
        self.submit_client_write(leader1, DEDUP_KEY, SimCommandKind::Incr, Some(tok), false);
        self.pump_until(self.clocks.global_ns() + 100_000_000, 60);

        // Fail over to a different alive non-quarantined node.
        let candidates: Vec<ClusterNodeId> = self
            .node_ids
            .iter()
            .copied()
            .filter(|&id| id != leader1 && self.is_alive(id))
            .collect();
        if let Some(&leader2) = candidates.first() {
            let maj: BTreeSet<ClusterNodeId> = self
                .node_ids
                .iter()
                .copied()
                .filter(|&id| self.is_alive(id))
                .collect();
            self.net.heal_between(&maj);
            self.failover_happened = true;
            self.start_election(leader2, None);
            self.pump_until(self.clocks.global_ns() + 140_000_000, 80);

            let active = self.find_leader().unwrap_or(leader2);
            let drop_dedup =
                self.mutation == Some(RaftBugMutation::RaftDropIdempotencyDedupOnFailover);
            let wire_tok = if drop_dedup { None } else { Some(tok) };
            self.submit_client_write_internal(
                active,
                DEDUP_KEY,
                SimCommandKind::Incr,
                Some(tok),
                wire_tok,
                true,
                false,
            );
            self.pump_until(self.clocks.global_ns() + 100_000_000, 60);
        }
    }

    fn run_skip_up_to_date_vote_probe(&mut self) {
        let Some(leader) = self.find_leader() else {
            return;
        };
        let stale_node = self.node_ids[self.node_ids.len() - 1];
        if stale_node == leader {
            return;
        }
        // Isolate stale_node while leader writes extra committed entries ahead of it.
        let mut iso = BTreeSet::new();
        iso.insert(stale_node);
        let maj: BTreeSet<ClusterNodeId> = self
            .node_ids
            .iter()
            .copied()
            .filter(|&id| id != stale_node)
            .collect();
        self.net.partition_symmetric(&iso, &maj);
        for i in 0..3 {
            self.submit_client_write(
                leader,
                b"alpha",
                SimCommandKind::SetAlways {
                    value: format!("ahead-{i}").into_bytes(),
                },
                None,
                false,
            );
            self.pump_until(self.clocks.global_ns() + 60_000_000, 30);
        }
        // Reconnect stale_node and launch election with stale log!
        self.net
            .heal_between(&self.node_ids.iter().copied().collect());
        self.start_election(stale_node, None);
        self.pump_until(self.clocks.global_ns() + 140_000_000, 80);
    }

    fn run_figure8_prior_term_commit_probe(&mut self) {
        let Some(leader) = self.find_leader() else {
            return;
        };
        let peer = self.node_ids[1];
        let term = self.replicas[&leader].current_term;
        // Pause commit advance on leader, append a term-1 entry, replicate only to peer.
        if let Some(RaftRole::Leader(ls)) = self.replicas.get_mut(&leader).map(|r| &mut r.role) {
            ls.pause_commit_for_fig8 = true;
        }
        let (_, last_idx) = self.log_last_term_idx(leader);
        let idx = last_idx + 1;
        let entry = Entry {
            log_id: LogId::new(CommittedLeaderId::new(term, leader), idx),
            payload: EntryPayload::Normal(RaftCommand::Data {
                command_ts_ms: 5_000,
                token: None,
                op: DataCommand::Set {
                    key: b"fig8".to_vec(),
                    value: b"prior-term".to_vec(),
                    condition: crate::data_model::SetCondition::Always,
                    ttl: crate::data_model::TtlSpec::Clear,
                    return_prev: false,
                },
            }),
        };
        if self.disk.append_entries(leader, vec![entry]).is_ok() {
            self.last_fig8_uncommitted_idx = Some(idx);
            self.replicate_to_peer(leader, peer);
            self.pump_until(self.clocks.global_ns() + 60_000_000, 30);
        }
        // Heal and elect leader again at term+1 with NO Blank barrier; replicating commits prior-term entry directly!
        let all: BTreeSet<ClusterNodeId> = self.node_ids.iter().copied().collect();
        self.net.heal_between(&all);
        self.start_election(leader, Some(term + 1));
        self.pump_until(self.clocks.global_ns() + 140_000_000, 80);
    }

    fn run_stale_leader_read_probe(&mut self) {
        let Some(leader) = self.find_leader() else {
            return;
        };
        self.submit_read_index(leader, b"alpha", SimCommandKind::Get, false);
        self.pump_until(self.clocks.global_ns() + 80_000_000, 40);
    }

    fn run_corrupt_bypass_probe(&mut self) {
        let target = self.node_ids[self.node_ids.len() - 1];
        self.inject_permanent_corruption_crash_and_reboot(target, StorageFaultClass::WalBitrot);
        let all: BTreeSet<ClusterNodeId> = self.node_ids.iter().copied().collect();
        self.net.heal_between(&all);
        self.start_election(self.node_ids[0], None);
        self.pump_until(self.clocks.global_ns() + 140_000_000, 80);
    }

    // -----------------------------------------------------------------------
    // Workload & Phase 2 Healing
    // -----------------------------------------------------------------------

    fn drive_chaos_client_op(&mut self, step: usize) {
        let Some(leader) = self.find_leader() else {
            return;
        };
        // Avoid piling up > 2 in-flight ops on the same key to keep WGL search instant.
        let key = SIM_KEYS[step % SIM_KEYS.len()];
        let in_flight_on_key = self
            .history
            .iter()
            .filter(|o| o.key == key && o.complete_ns.is_none())
            .count();
        if in_flight_on_key >= 1 {
            return;
        }
        match step % 5 {
            0 => {
                let val = format!("v-{step}-{}", self.prng.range(999)).into_bytes();
                self.submit_client_write(
                    leader,
                    key,
                    SimCommandKind::SetAlways { value: val },
                    None,
                    false,
                );
            }
            1 => {
                self.submit_read_index(leader, key, SimCommandKind::GetWithMeta, false);
            }
            2 => {
                let val = format!("nx-{step}").into_bytes();
                self.submit_client_write(
                    leader,
                    key,
                    SimCommandKind::SetIfAbsent { value: val },
                    None,
                    false,
                );
            }
            3 => {
                self.submit_read_index(leader, key, SimCommandKind::Get, false);
            }
            _ => {
                self.submit_client_write(leader, key, SimCommandKind::DelAlways, None, false);
            }
        }
    }

    fn run_phase2_core_quorum_heal(&mut self) -> LivenessHealSummary {
        let heal_start_ns = self.clocks.global_ns();
        let quorum = self.quorum();

        // Pick quorum non-quarantined nodes (preferring already alive).
        let mut core_vec: Vec<ClusterNodeId> = self
            .node_ids
            .iter()
            .copied()
            .filter(|&id| self.is_alive(id) && !self.disk.is_quarantined(id))
            .collect();
        if core_vec.len() < quorum {
            let all_ids = self.node_ids.clone();
            for id in all_ids {
                if core_vec.len() >= quorum {
                    break;
                }
                if !core_vec.contains(&id) && !self.disk.is_quarantined(id) {
                    if let ReplicaStatus::Crashed { pending_fault, .. } = self.replicas[&id].status
                    {
                        self.reboot_node(id, pending_fault);
                        if self.is_alive(id) {
                            core_vec.push(id);
                        }
                    }
                }
            }
        }
        core_vec.truncate(quorum);
        let core: BTreeSet<ClusterNodeId> = core_vec.iter().copied().collect();
        let non_core = self.rf().saturating_sub(core.len());

        // Clear any leftover transient I/O errors on healed core replicas.
        for &id in &core {
            self.disk.clear_transient_io_error(id);
        }

        // Heal strictly inside core and isolate outside.
        self.net.heal_between(&core);
        self.net.isolate_outside(&core);
        self.trace(
            "Heal",
            None,
            None,
            format!("phase2 core={core_vec:?} non_core={non_core}"),
        );

        // Establish a healthy committed leader inside `core` at >= max core term
        // (handles a stale-term leader stepping down upon hearing a higher-term follower).
        for _attempt in 0..3 {
            let core_max_term = core
                .iter()
                .map(|&id| self.replicas[&id].current_term)
                .max()
                .unwrap_or(0);
            let active_core_leader = self
                .find_leader()
                .filter(|&l| core.contains(&l) && self.replicas[&l].current_term >= core_max_term);
            if active_core_leader.is_none() {
                let best = core_vec
                    .iter()
                    .copied()
                    .max_by_key(|&id| self.log_last_term_idx(id));
                if let Some(cand) = best {
                    self.start_election(cand, None);
                    self.pump_until(self.clocks.global_ns() + 80_000_000, 120);
                }
            }
            if let Some(l) = self.find_leader().filter(|l| core.contains(l)) {
                self.replicate_all_peers(l);
                self.pump_until(self.clocks.global_ns() + 80_000_000, 120);
            }
            let ready = self.find_leader().is_some_and(|l| {
                core.contains(&l)
                    && matches!(
                        &self.replicas[&l].role,
                        RaftRole::Leader(ls) if ls.current_term_committed
                    )
            });
            if ready {
                break;
            }
        }

        // Execute >= 1 post-heal write and >= 1 post-heal ReadIndex read.
        if let Some(l) = self.find_leader().filter(|l| core.contains(l)) {
            self.submit_client_write(
                l,
                HEAL_KEY,
                SimCommandKind::SetAlways {
                    value: format!("healed-{}", self.cfg.seed).into_bytes(),
                },
                None,
                true,
            );
            self.pump_until(self.clocks.global_ns() + 80_000_000, 120);
            self.replicate_all_peers(l);
            self.pump_until(self.clocks.global_ns() + 80_000_000, 120);
            self.submit_read_index(l, HEAL_KEY, SimCommandKind::GetWithMeta, true);
            self.pump_until(self.clocks.global_ns() + 80_000_000, 120);
        }

        // Check state-machine digest convergence across all core replicas.
        let mut digests: BTreeSet<u64> = BTreeSet::new();
        for &id in &core {
            if let Ok(d) = self.disk.state_digest(id) {
                digests.insert(d);
            }
        }
        let divergent = if digests.len() > 1 {
            (digests.len() - 1) as u64
        } else {
            0
        };

        let elapsed_ms = (self.clocks.global_ns().saturating_sub(heal_start_ns)) / 1_000_000;
        let primary_node = self.find_leader().filter(|l| core.contains(l));
        let healed = core.len() >= quorum
            && divergent == 0
            && self.post_heal_writes >= 1
            && self.post_heal_read_index_reads >= 1
            && elapsed_ms <= self.cfg.liveness_budget_ns / 1_000_000;

        if !healed && self.mutation.is_none() {
            self.oracle.record_violation(
                self.tick,
                self.clocks.global_ns(),
                "liveness-heal-failed",
                format!(
                    "core={} divergent={divergent} writes={} ri_reads={} elapsed_ms={elapsed_ms}",
                    core.len(),
                    self.post_heal_writes,
                    self.post_heal_read_index_reads
                ),
            );
        }

        LivenessHealSummary {
            id: format!(
                "live-raft-{}-{}-{}",
                self.cfg.profile.as_cli_name(),
                self.rf(),
                self.cfg.seed
            ),
            backend_kw: VoprBackendMode::Raft.as_axiom_kw().to_string(),
            profile_kw: self.cfg.profile.as_axiom_kw().to_string(),
            rf: self.rf(),
            core_nodes: core.len(),
            non_core_nodes: non_core,
            heal_elapsed_ms: elapsed_ms,
            core_divergent_replicas: divergent,
            post_heal_writes: self.post_heal_writes,
            post_heal_0rtt_reads: 0,
            primary_node,
            healed,
        }
    }

    // -----------------------------------------------------------------------
    // Event Pump & Helpers
    // -----------------------------------------------------------------------

    fn pump_until(&mut self, deadline_ns: u64, max_packets: usize) {
        let mut processed = 0usize;
        while processed < max_packets {
            let Some(next_ns) = self.net.next_delivery_ns() else {
                break;
            };
            if next_ns > deadline_ns {
                break;
            }
            self.clocks.advance_to(next_ns);
            let Some(pkt) = self.net.pop_due(next_ns) else {
                break;
            };
            processed += 1;
            self.dispatch_packet(pkt.from, pkt.to, pkt.payload);
        }
        if deadline_ns > self.clocks.global_ns() {
            self.clocks.advance_to(deadline_ns);
        }
    }

    fn dispatch_packet(&mut self, from: ClusterNodeId, to: ClusterNodeId, msg: RaftWireMsg) {
        match msg {
            RaftWireMsg::RequestVote {
                term,
                candidate_id,
                last_log_term,
                last_log_index,
            } => self.handle_request_vote(
                from,
                to,
                term,
                candidate_id,
                last_log_term,
                last_log_index,
            ),
            RaftWireMsg::RequestVoteReply {
                term,
                voter_id,
                vote_granted,
                durable_vote_term,
                voter_last_log_term,
                voter_last_log_index,
            } => self.handle_request_vote_reply(
                to,
                term,
                voter_id,
                vote_granted,
                durable_vote_term,
                voter_last_log_term,
                voter_last_log_index,
            ),
            RaftWireMsg::AppendEntries {
                term,
                leader_id,
                prev_log_term,
                prev_log_index,
                entries,
                leader_commit,
            } => self.handle_append_entries(
                from,
                to,
                term,
                leader_id,
                prev_log_term,
                prev_log_index,
                entries,
                leader_commit,
            ),
            RaftWireMsg::AppendEntriesReply {
                term,
                follower_id,
                success,
                match_index,
                conflict_index,
            } => self.handle_append_entries_reply(
                to,
                term,
                follower_id,
                success,
                match_index,
                conflict_index,
            ),
            RaftWireMsg::ReadIndexHeartbeat {
                term,
                read_id,
                leader_commit,
            } => self.handle_read_index_hb(from, to, term, read_id, leader_commit),
            RaftWireMsg::ReadIndexHeartbeatReply {
                term,
                follower_id,
                read_id,
                ok,
            } => self.handle_read_index_hb_reply(to, term, follower_id, read_id, ok),
            RaftWireMsg::InstallSnapshot {
                term,
                leader_id,
                meta,
                bytes,
                leader_commit,
            } => {
                self.handle_install_snapshot(from, to, term, leader_id, meta, bytes, leader_commit)
            }
            RaftWireMsg::InstallSnapshotReply {
                term,
                follower_id,
                ok,
                last_applied_idx,
            } => self.handle_install_snapshot_reply(to, term, follower_id, ok, last_applied_idx),
        }
    }

    fn is_alive(&self, node_id: ClusterNodeId) -> bool {
        self.replicas
            .get(&node_id)
            .is_some_and(|r| r.status == ReplicaStatus::Alive)
    }

    fn find_leader(&self) -> Option<ClusterNodeId> {
        self.node_ids
            .iter()
            .copied()
            .filter(|&id| self.replicas[&id].is_leader())
            .max_by_key(|&id| self.replicas[&id].current_term)
    }

    fn any_candidate(&self) -> bool {
        self.replicas
            .values()
            .any(|r| r.status == ReplicaStatus::Alive && matches!(r.role, RaftRole::Candidate(_)))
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
        self.start_election(target, None);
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
// Public Entry Points
// ---------------------------------------------------------------------------

/// Run a single deterministic Multi-Raft simulation run.
pub fn run_raft_simulation(mut cfg: SimConfig) -> Result<VoprRunReport, String> {
    if cfg.backend == VoprBackendMode::Raft && cfg.chaos_steps == cfg.profile.chaos_steps() {
        cfg.chaos_steps = raft_chaos_steps(cfg.profile);
    }
    Ok(RaftSimRunner::new(cfg)?.run())
}

/// Run the 6-cell Raft campaign (`3 profiles × 2 topologies × seeds_per_cell`).
pub fn run_raft_campaign(
    seeds_per_cell: usize,
    base_seed: u64,
) -> Result<Vec<VoprRunReport>, String> {
    let mut reports = Vec::with_capacity(seeds_per_cell * 6);
    for (p_idx, &profile) in VoprProfile::ALL.iter().enumerate() {
        for (t_idx, &topology) in VoprTopology::ALL.iter().enumerate() {
            for s in 0..seeds_per_cell {
                let seed = base_seed + (p_idx as u64) * 1_000 + (t_idx as u64) * 100 + (s as u64);
                let cfg = SimConfig::with_backend(seed, VoprBackendMode::Raft, profile, topology);
                reports.push(run_raft_simulation(cfg)?);
            }
        }
    }
    Ok(reports)
}

/// Verify a single [`RaftBugMutation`] negative control is caught within `max_seeds`.
pub fn verify_raft_mutation(
    mutation: RaftBugMutation,
    max_seeds: usize,
) -> Result<MutationCatchResult, String> {
    let limit = max_seeds.max(1);
    let backend_kw = VoprBackendMode::Raft.as_axiom_kw().to_string();
    for idx in 0..limit {
        let seed = 8_000 + (idx as u64);
        let mut cfg = SimConfig::with_backend(
            seed,
            VoprBackendMode::Raft,
            VoprProfile::Radioactive,
            VoprTopology::Rf3MultiAz,
        );
        cfg.mutation_tag = Some(mutation.as_cli_name().to_string());
        cfg.chaos_steps = 12;
        let report = run_raft_simulation(cfg)?;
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

/// Verify all 6 [`RaftBugMutation`] negative controls are deterministically caught.
pub fn verify_all_raft_mutations(max_seeds: usize) -> Result<Vec<MutationCatchResult>, String> {
    let mut results = Vec::with_capacity(RaftBugMutation::ALL.len());
    for mutation in RaftBugMutation::ALL {
        results.push(verify_raft_mutation(mutation, max_seeds)?);
    }
    Ok(results)
}
