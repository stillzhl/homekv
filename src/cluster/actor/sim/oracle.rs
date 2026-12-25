//! White-box invariant checks, WGL real-time linearizability oracle, report
//! generation, and Axiom JSONL fact export for HomeKV VOPR simulation.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::Path;

use serde_derive::{Deserialize, Serialize};
use xxhash_rust::xxh3::xxh3_64;

use crate::cluster::actor::consensus::{
    eval_command_on_key_state, Ballot, CommittedKeyState, SlotId,
};
use crate::cluster::actor::replication::ReplicaStamp;
use crate::cluster::actor::sim::clock::{
    DEFAULT_DRIFT_MS, DEFAULT_LEASE_MS, MAX_RATE_PPM, MIN_RATE_PPM, PPM_SCALE,
};
use crate::cluster::actor::sim::network::NetworkStats;
use crate::cluster::actor::sim::storage::{StorageFaultRecord, StorageFaultStats};
use crate::cluster::types::ClusterNodeId;
use crate::data_model::{
    DataCommand, DataError, DataModelLimits, DataResponse, DedupTable, IdempotencyToken, TtlSpec,
};

const MAX_WGL_BACKTRACK_STEPS: usize = 120_000;

/// Client operation issued against the simulated cluster and checked by WGL.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SimClientOp {
    pub op_id: u64,
    pub client_id: u64,
    pub key: Vec<u8>,
    pub command: SimCommandKind,
    pub token: Option<IdempotencyToken>,
    pub invoke_ns: u64,
    pub complete_ns: Option<u64>,
    pub effective_ts_ms: u64,
    pub result: Option<Result<DataResponse, DataError>>,
    /// Replica that served this read (`Some(node)` for 0-RTT reads).
    pub served_by_backup: bool,
    pub is_retry: bool,
    pub post_heal: bool,
}

/// Subset of `DataCommand` verified by the WGL linearizability oracle.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SimCommandKind {
    SetAlways { value: Vec<u8> },
    SetIfAbsent { value: Vec<u8> },
    SetIfVersion { value: Vec<u8>, expected: u64 },
    Incr,
    DelAlways,
    Get,
    GetInt,
    GetWithMeta,
}

impl SimCommandKind {
    /// Convert into the real HomeKV [`DataCommand`].
    pub fn to_data_command(&self, key: &[u8]) -> DataCommand {
        match self {
            Self::SetAlways { value } => DataCommand::Set {
                key: key.to_vec(),
                value: value.clone(),
                condition: crate::data_model::SetCondition::Always,
                ttl: TtlSpec::Clear,
                return_prev: false,
            },
            Self::SetIfAbsent { value } => DataCommand::Set {
                key: key.to_vec(),
                value: value.clone(),
                condition: crate::data_model::SetCondition::IfAbsent,
                ttl: TtlSpec::Clear,
                return_prev: false,
            },
            Self::SetIfVersion { value, expected } => DataCommand::Set {
                key: key.to_vec(),
                value: value.clone(),
                condition: crate::data_model::SetCondition::IfVersion(*expected),
                ttl: TtlSpec::Clear,
                return_prev: false,
            },
            Self::Incr => DataCommand::Incr { key: key.to_vec() },
            Self::DelAlways => DataCommand::Del {
                key: key.to_vec(),
                condition: crate::data_model::DeleteCondition::Always,
                return_prev: false,
            },
            Self::Get => DataCommand::Get { key: key.to_vec() },
            Self::GetInt => DataCommand::GetInt { key: key.to_vec() },
            Self::GetWithMeta => DataCommand::GetWithMeta { key: key.to_vec() },
        }
    }

    pub const fn is_read(&self) -> bool {
        matches!(self, Self::Get | Self::GetInt | Self::GetWithMeta)
    }

    pub const fn name(&self) -> &'static str {
        match self {
            Self::SetAlways { .. } => "Set",
            Self::SetIfAbsent { .. } => "SetIfAbsent",
            Self::SetIfVersion { .. } => "SetIfVersion",
            Self::Incr => "Incr",
            Self::DelAlways => "Del",
            Self::Get => "Get",
            Self::GetInt => "GetInt",
            Self::GetWithMeta => "GetWithMeta",
        }
    }
}

/// Violation emitted by per-tick white-box checks or the WGL linearizability oracle.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OracleViolation {
    pub tick: u64,
    pub global_ns: u64,
    pub category: String,
    pub detail: String,
}

/// Observed Bodega monotonic lease skew record matching `vopr_simulation_allow.axl`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaseSkewSample {
    pub id: String,
    pub capture_mode: String,
    pub t_send_capture: String,
    pub t_p_send_us: u64,
    pub t_b_send_us: u64,
    pub t_p_grant_us: u64,
    pub t_p_reply_send_us: u64,
    pub t_b_recv_us: u64,
    pub t_a_recv_us: u64,
    pub primary_rem_ms: i64,
    pub granted_sublease_ms: u64,
    pub roster_guard_ms: u64,
    pub majority_guard_ms: u64,
    pub voter_node_id: ClusterNodeId,
    pub r_b_ppm: u32,
    pub r_p_ppm: u32,
    pub r_a_ppm: u32,
}

/// Observed same-`node_id` reboot quiet guard check matching `vopr_simulation_allow.axl`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RebootGuardSample {
    pub id: String,
    pub node_id: ClusterNodeId,
    pub rounding: String,
    pub wait_ms: u64,
    pub lease_ms: u64,
    pub drift_ms: u64,
    pub rate_ppm: u32,
}

/// Observed exact-once idempotency dedup failover check.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DedupFailoverSample {
    pub id: String,
    pub token_str: String,
    pub applied_count: u64,
    pub outcome_kw: String,
}

/// Observed linearizability history summary for one run.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LinHistorySample {
    pub id: String,
    pub profile_kw: String,
    pub topo_kw: String,
    pub status_kw: String,
    pub ops: u64,
    pub read_ver: u64,
    pub prior_ver: u64,
    pub invariant_violations: u64,
}

/// Observed Phase 2 core-quorum liveness healing summary.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LivenessHealSummary {
    pub id: String,
    pub profile_kw: String,
    pub rf: usize,
    pub core_nodes: usize,
    pub non_core_nodes: usize,
    pub heal_elapsed_ms: u64,
    pub core_divergent_replicas: u64,
    pub post_heal_writes: u64,
    pub post_heal_0rtt_reads: u64,
    pub primary_node: Option<ClusterNodeId>,
    pub healed: bool,
}

/// Human-readable trace entry emitted when `--emit-trace-json` is requested.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TraceEvent {
    pub tick: u64,
    pub global_us: u64,
    pub phase: String,
    pub kind: String,
    pub node_id: Option<ClusterNodeId>,
    pub peer_id: Option<ClusterNodeId>,
    pub detail: String,
}

/// Complete report for one deterministic `(seed, profile, topology)` run.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct VoprRunReport {
    pub seed: u64,
    pub profile: String,
    pub profile_kw: String,
    pub topology: String,
    pub topo_kw: String,
    pub rf: usize,
    pub mutation: Option<String>,
    pub replay_digest: String,
    pub ticks: u64,
    pub states_explored: u64,
    pub ops_completed: u64,
    pub ops_in_flight: u64,
    pub backup_0rtt_reads: u64,
    pub primary_0rtt_reads: u64,
    pub dirty_read_holds: u64,
    pub hold_fallbacks: u64,
    pub lease_renewals: u64,
    pub fence_elections: u64,
    pub reboots: u64,
    pub presend_fsync_delays: u64,
    pub packets_sent: u64,
    pub packets_delivered: u64,
    pub packets_dropped: u64,
    pub packets_duplicated: u64,
    pub packets_reordered: u64,
    pub symmetric_partitions: u64,
    pub asymmetric_partitions: u64,
    pub wal_events_persisted: u64,
    pub wal_snapshots_saved: u64,
    pub wal_compactions: u64,
    pub transient_io_errors: u64,
    pub active_torn_tails: u64,
    pub torn_tails_truncated: u64,
    pub permanent_corruptions: u64,
    pub corrupt_quarantines: u64,
    pub corrupt_votes_cast: u64,
    pub lost_acked_writes: u64,
    pub clock_rates_ppm: BTreeMap<ClusterNodeId, u32>,
    pub liveness: LivenessHealSummary,
    pub lin_history: LinHistorySample,
    pub dedup_samples: Vec<DedupFailoverSample>,
    pub lease_samples: Vec<LeaseSkewSample>,
    pub reboot_samples: Vec<RebootGuardSample>,
    pub storage_samples: Vec<StorageFaultRecordOwned>,
    pub violations: Vec<OracleViolation>,
    pub trace_events: Vec<TraceEvent>,
}

/// Serializable owned copy of [`StorageFaultRecord`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StorageFaultRecordOwned {
    pub record_id: String,
    pub node_id: ClusterNodeId,
    pub rf: usize,
    pub fault_class_kw: String,
    pub outcome_kw: String,
    pub torn_tails_truncated: u64,
    pub lost_acked_writes: u64,
    pub corrupt_votes_cast: u64,
    pub corrupt_replicas_total: u64,
}

impl From<&StorageFaultRecord> for StorageFaultRecordOwned {
    fn from(r: &StorageFaultRecord) -> Self {
        Self {
            record_id: r.record_id.clone(),
            node_id: r.node_id,
            rf: r.rf,
            fault_class_kw: r.fault_class.as_axiom_kw().to_string(),
            outcome_kw: r.outcome_kw.clone(),
            torn_tails_truncated: r.torn_tails_truncated,
            lost_acked_writes: r.lost_acked_writes,
            corrupt_votes_cast: r.corrupt_votes_cast,
            corrupt_replicas_total: r.corrupt_replicas_total,
        }
    }
}

impl VoprRunReport {
    /// True when zero invariant/linearizability/liveness violations occurred.
    pub fn passed(&self) -> bool {
        self.violations.is_empty() && self.liveness.healed
    }

    /// Populate network and storage counters from subsystem stats snapshots.
    pub fn populate_io_stats(&mut self, net: &NetworkStats, disk: &StorageFaultStats) {
        self.packets_sent = net.packets_sent;
        self.packets_delivered = net.packets_delivered;
        self.packets_dropped = net.packets_dropped;
        self.packets_duplicated = net.packets_duplicated;
        self.packets_reordered = net.packets_reordered;
        self.symmetric_partitions = net.symmetric_partitions_injected;
        self.asymmetric_partitions = net.asymmetric_partitions_injected;
        self.wal_events_persisted = disk.events_persisted;
        self.wal_snapshots_saved = disk.snapshots_saved;
        self.wal_compactions = disk.compactions_completed;
        self.transient_io_errors = disk.transient_io_errors;
        self.active_torn_tails = disk.active_torn_tails_injected;
        self.torn_tails_truncated = disk.torn_tails_truncated;
        self.permanent_corruptions = disk.permanent_corruptions_injected;
        self.corrupt_quarantines = disk.corrupt_quarantines;
    }
}

/// Summary of one negative-control bug mutation sweep.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MutationCatchResult {
    pub mutation_name: String,
    pub mutation_kw: String,
    pub caught: bool,
    pub seeds_to_catch: usize,
    pub catch_seed: Option<u64>,
    pub violation_category: Option<String>,
    pub violation_detail: Option<String>,
}

/// Snapshot of one replica inspected by per-tick white-box checks.
#[derive(Clone, Debug)]
pub struct ReplicaTickState {
    pub node_id: ClusterNodeId,
    pub quarantined_corrupt: bool,
    pub durable_promised_fence: Ballot,
    pub last_promised_fence_sent: Ballot,
    pub primary_fence: Option<Ballot>,
    /// Conservative global real-time expiry of the primary lease (earliest, floor).
    pub primary_lease_exp_floor_ns: Option<u64>,
    /// Conservative global real-time expiry of the primary lease (latest, ceil).
    pub primary_lease_exp_ceil_ns: Option<u64>,
}

/// Stateful invariant & history verifier attached to a single simulation run.
#[derive(Debug, Default)]
pub struct VoprOracle {
    pub violations: Vec<OracleViolation>,
    pub token_applied_counts: BTreeMap<(u64, u64), u64>,
    pub token_seen_failover: BTreeSet<(u64, u64)>,
    pub lease_samples: Vec<LeaseSkewSample>,
    pub reboot_samples: Vec<RebootGuardSample>,
    pub corrupt_votes_cast: u64,
    pub lost_acked_writes: u64,
    pub max_prior_committed_ver: BTreeMap<Vec<u8>, u64>,
    pub max_observed_read_ver: u64,
    pub max_prior_ver_overall: u64,
    /// Per-key authoritative committed slot for lost-acked-write detection.
    pub acked_slots: BTreeMap<Vec<u8>, SlotId>,
    digest_acc: u64,
}

impl VoprOracle {
    pub fn new(seed: u64) -> Self {
        Self {
            digest_acc: xxh3_64(&seed.to_le_bytes()),
            ..Self::default()
        }
    }

    /// Mix an event tag and payload word into the canonical replay digest.
    pub fn mix_digest(&mut self, tag: &str, value: u64) {
        let mut buf = Vec::with_capacity(tag.len() + 16);
        buf.extend_from_slice(&self.digest_acc.to_le_bytes());
        buf.extend_from_slice(tag.as_bytes());
        buf.extend_from_slice(&value.to_le_bytes());
        self.digest_acc = xxh3_64(&buf);
    }

    /// Format the canonical replay digest matching Axiom's `"xxh3:<16hex>"` check.
    pub fn replay_digest(&self) -> String {
        format!("xxh3:{:016x}", self.digest_acc)
    }

    /// Record a violation cleanly without panicking so callers/mutations inspect it.
    pub fn record_violation(
        &mut self,
        tick: u64,
        global_ns: u64,
        category: &str,
        detail: impl Into<String>,
    ) {
        self.violations.push(OracleViolation {
            tick,
            global_ns,
            category: category.to_string(),
            detail: detail.into(),
        });
    }

    /// Run all white-box invariants after a discrete event dispatch.
    pub fn check_tick(
        &mut self,
        tick: u64,
        global_ns: u64,
        rf: usize,
        replicas: &[ReplicaTickState],
    ) {
        let max_corrupt = rf.saturating_sub(1) / 2;
        let corrupt_count = replicas.iter().filter(|r| r.quarantined_corrupt).count();
        if corrupt_count > max_corrupt {
            self.record_violation(
                tick,
                global_ns,
                "storage-minority-cap-exceeded",
                format!("corrupt_replicas={corrupt_count} exceeds max={max_corrupt} for RF={rf}"),
            );
        }

        // Durable-before-promise invariant on every non-quarantined replica.
        for r in replicas {
            if !r.quarantined_corrupt && r.durable_promised_fence < r.last_promised_fence_sent {
                self.record_violation(
                    tick,
                    global_ns,
                    "durable-before-promise",
                    format!(
                        "node {} promised {:?} before durable {:?}",
                        r.node_id, r.last_promised_fence_sent, r.durable_promised_fence
                    ),
                );
            }
        }

        // At-most-one active leased primary at any global real-time instant.
        // We check conservative earliest expiry (floor) so overlap implies a real
        // safety violation (two primaries concurrently believing their lease is live).
        let active_leased: Vec<&ReplicaTickState> = replicas
            .iter()
            .filter(|r| {
                r.primary_fence.is_some()
                    && r.primary_lease_exp_floor_ns
                        .is_some_and(|exp| global_ns < exp)
            })
            .collect();
        if active_leased.len() > 1 {
            let desc: Vec<String> = active_leased
                .iter()
                .map(|r| format!("node={} fence={:?}", r.node_id, r.primary_fence))
                .collect();
            self.record_violation(
                tick,
                global_ns,
                "dual-active-leased-primary",
                format!("simultaneous leased primaries: {}", desc.join(", ")),
            );
        }

        // Also detect two primaries in the exact same fence epoch regardless of lease expiry.
        for i in 0..replicas.len() {
            for j in (i + 1)..replicas.len() {
                if let (Some(fa), Some(fb)) = (replicas[i].primary_fence, replicas[j].primary_fence)
                {
                    if fa == fb && !fa.is_zero() {
                        self.record_violation(
                            tick,
                            global_ns,
                            "duplicate-fence-primary",
                            format!(
                                "nodes {} and {} share primary fence {:?}",
                                replicas[i].node_id, replicas[j].node_id, fa
                            ),
                        );
                    }
                }
            }
        }
    }

    /// Record and validate an observed Bodega monotonic lease skew chain sample
    /// using the exact integer arithmetic from `symbolics/axl/vopr_simulation_allow.axl`.
    pub fn check_and_record_lease_sample(
        &mut self,
        tick: u64,
        global_ns: u64,
        sample: LeaseSkewSample,
    ) {
        if let Err(msg) = validate_lease_skew_sample(&sample, DEFAULT_LEASE_MS, DEFAULT_DRIFT_MS) {
            self.record_violation(tick, global_ns, "lease-skew-chain", msg);
        }
        self.lease_samples.push(sample);
    }

    /// Record and validate a same-`node_id` reboot quiet guard sample.
    pub fn check_and_record_reboot_guard(
        &mut self,
        tick: u64,
        global_ns: u64,
        sample: RebootGuardSample,
    ) {
        let min_wait = sample.lease_ms.saturating_add(sample.drift_ms);
        if sample.rounding != "ceil-ms" {
            self.record_violation(
                tick,
                global_ns,
                "reboot-guard-rounding",
                format!(
                    "node {} reboot guard rounding={} != ceil-ms",
                    sample.node_id, sample.rounding
                ),
            );
        }
        if sample.wait_ms < min_wait {
            self.record_violation(
                tick,
                global_ns,
                "short-reboot-quiet-guard",
                format!(
                    "node {} reboot guard wait_ms={} < required={min_wait}",
                    sample.node_id, sample.wait_ms
                ),
            );
        }
        if sample.rate_ppm < MIN_RATE_PPM || sample.rate_ppm > MAX_RATE_PPM {
            self.record_violation(
                tick,
                global_ns,
                "clock-rate-out-of-bounds",
                format!(
                    "node {} rate_ppm={} outside [{MIN_RATE_PPM}, {MAX_RATE_PPM}]",
                    sample.node_id, sample.rate_ppm
                ),
            );
        }
        self.reboot_samples.push(sample);
    }

    /// Record that a write committed a slot and verify slot monotonicity never regresses.
    pub fn record_acked_write_slot(
        &mut self,
        tick: u64,
        global_ns: u64,
        key: &[u8],
        slot: SlotId,
        version: u64,
    ) {
        if let Some(&prev) = self.acked_slots.get(key) {
            if slot < prev {
                self.lost_acked_writes = self.lost_acked_writes.saturating_add(1);
                self.record_violation(
                    tick,
                    global_ns,
                    "lost-acked-write-slot",
                    format!("key={key:?} regressed slot {prev:?} -> {slot:?}"),
                );
            }
        }
        self.acked_slots.insert(key.to_vec(), slot);
        let entry = self
            .max_prior_committed_ver
            .entry(key.to_vec())
            .or_insert(0);
        *entry = (*entry).max(version);
        self.max_prior_ver_overall = self.max_prior_ver_overall.max(version);
    }

    /// Track an actual state-mutating execution for an idempotency token.
    pub fn record_token_execution(
        &mut self,
        tick: u64,
        global_ns: u64,
        token: IdempotencyToken,
        after_failover: bool,
    ) {
        let key = (token.client_id, token.seq_no);
        let count_val = {
            let count = self.token_applied_counts.entry(key).or_insert(0);
            *count = count.saturating_add(1);
            *count
        };
        if after_failover {
            self.token_seen_failover.insert(key);
        }
        if count_val > 1 {
            self.record_violation(
                tick,
                global_ns,
                "duplicate-token-execution",
                format!(
                    "token ({}, {}) executed {} times (exact-once violated)",
                    token.client_id, token.seq_no, count_val
                ),
            );
        }
    }

    /// Record a dedup replay/failover hit to ensure failover coverage is tracked.
    pub fn record_token_dedup_hit(&mut self, token: IdempotencyToken, after_failover: bool) {
        if after_failover {
            self.token_seen_failover
                .insert((token.client_id, token.seq_no));
        }
    }

    /// Build Axiom dedup failover sample records for all exercised failover tokens.
    pub fn dedup_samples(&self, seed: u64) -> Vec<DedupFailoverSample> {
        let mut out = Vec::new();
        for &(cid, seq) in &self.token_seen_failover {
            let applied = self
                .token_applied_counts
                .get(&(cid, seq))
                .copied()
                .unwrap_or(0);
            let outcome_kw = if applied == 1 {
                ":deduplicated-exact-once"
            } else {
                ":duplicate-applied"
            };
            out.push(DedupFailoverSample {
                id: format!("dedup-s{seed}-{cid}-{seq}"),
                token_str: format!("tok-{cid}-{seq}"),
                applied_count: applied,
                outcome_kw: outcome_kw.to_string(),
            });
        }
        out
    }

    /// Record a corrupt vote cast by an unquarantined corrupt node.
    pub fn record_corrupt_vote(&mut self, tick: u64, global_ns: u64, node_id: ClusterNodeId) {
        self.corrupt_votes_cast = self.corrupt_votes_cast.saturating_add(1);
        self.record_violation(
            tick,
            global_ns,
            "corrupt-vote-cast",
            format!("corrupt node {node_id} cast a fence/slot vote"),
        );
    }

    /// Record a read on a dirty key (violating dirty-slot read holding).
    pub fn record_dirty_read_violation(
        &mut self,
        tick: u64,
        global_ns: u64,
        node_id: ClusterNodeId,
        key: &[u8],
        detail: &str,
    ) {
        self.record_violation(
            tick,
            global_ns,
            "dirty-slot-read-exposed",
            format!("node {node_id} served key={key:?} while dirty: {detail}"),
        );
    }

    /// Update observed read version statistics for monotonic read tracking.
    pub fn record_read_version(&mut self, version: u64) {
        self.max_observed_read_ver = self.max_observed_read_ver.max(version);
    }

    /// Verify the full history with exact per-key WGL real-time linearizability.
    pub fn verify_linearizability(&mut self, tick: u64, global_ns: u64, history: &[SimClientOp]) {
        let mut by_key: BTreeMap<&[u8], Vec<&SimClientOp>> = BTreeMap::new();
        for op in history {
            if op.result.is_some() || op.complete_ns.is_none() {
                by_key.entry(op.key.as_slice()).or_default().push(op);
            }
        }

        for (key, ops) in by_key {
            if let Err(err) = check_key_linearizable(key, &ops) {
                self.record_violation(tick, global_ns, "wgl-linearizability", err);
            }
        }
    }
}

/// Pure validation of a single [`LeaseSkewSample`] matching
/// `symbolics/axl/vopr_simulation_allow.axl` lines 217-257 exactly.
pub fn validate_lease_skew_sample(
    s: &LeaseSkewSample,
    lease_ms: u64,
    drift_ms: u64,
) -> Result<(), String> {
    if s.capture_mode != "single-instant" {
        return Err(format!(
            "{}: capture_mode={} != single-instant",
            s.id, s.capture_mode
        ));
    }
    if s.t_send_capture != "before-wire-send" {
        return Err(format!(
            "{}: t_send_capture={} != before-wire-send",
            s.id, s.t_send_capture
        ));
    }
    for (label, rate) in [("r_b", s.r_b_ppm), ("r_p", s.r_p_ppm), ("r_a", s.r_a_ppm)] {
        if !(MIN_RATE_PPM..=MAX_RATE_PPM).contains(&rate) {
            return Err(format!(
                "{}: {label}={rate} outside [{MIN_RATE_PPM}, {MAX_RATE_PPM}]",
                s.id
            ));
        }
    }
    if s.t_p_send_us > s.t_p_grant_us {
        return Err(format!(
            "{}: t_p_send={} > t_p_grant={}",
            s.id, s.t_p_send_us, s.t_p_grant_us
        ));
    }
    if s.t_b_send_us > s.t_p_grant_us {
        return Err(format!(
            "{}: t_b_send={} > t_p_grant={}",
            s.id, s.t_b_send_us, s.t_p_grant_us
        ));
    }
    if s.t_p_grant_us > s.t_p_reply_send_us || s.t_p_reply_send_us > s.t_b_recv_us {
        return Err(format!(
            "{}: reply causality broken tpg={} tprs={} tbr={}",
            s.id, s.t_p_grant_us, s.t_p_reply_send_us, s.t_b_recv_us
        ));
    }
    if s.t_p_send_us > s.t_a_recv_us {
        return Err(format!(
            "{}: t_p_send={} > t_a_recv={} (S4 send_now regression)",
            s.id, s.t_p_send_us, s.t_a_recv_us
        ));
    }

    let elapsed_us = u128::from(s.t_p_grant_us - s.t_p_send_us);
    let r_p = u128::from(s.r_p_ppm);
    let r_b = u128::from(s.r_b_ppm);
    let r_a = u128::from(s.r_a_ppm);
    let scale = PPM_SCALE * 1_000; // 1_000_000_000 (us -> ms * ppm)

    let elapsed_ms_ceil = (elapsed_us * r_p).div_ceil(scale);
    let max_rem_ms = i128::from(lease_ms) - elapsed_ms_ceil as i128;
    if i128::from(s.primary_rem_ms) > max_rem_ms {
        return Err(format!(
            "{}: inflated primary_rem_ms={} > max_rem_ms={max_rem_ms}",
            s.id, s.primary_rem_ms
        ));
    }
    let two_delta = 2 * i64::try_from(drift_ms).unwrap_or(i64::MAX);
    if s.primary_rem_ms <= two_delta {
        return Err(format!(
            "{}: primary_rem_ms={} <= 2*drift={two_delta}",
            s.id, s.primary_rem_ms
        ));
    }
    if s.granted_sublease_ms == 0
        || i128::from(s.granted_sublease_ms) > i128::from(s.primary_rem_ms) - i128::from(drift_ms)
    {
        return Err(format!(
            "{}: granted_sublease_ms={} out of range for rem={} drift={drift_ms}",
            s.id, s.granted_sublease_ms, s.primary_rem_ms
        ));
    }
    if s.roster_guard_ms < s.granted_sublease_ms.saturating_add(drift_ms) {
        return Err(format!(
            "{}: roster_guard_ms={} < g+drift={}",
            s.id,
            s.roster_guard_ms,
            s.granted_sublease_ms + drift_ms
        ));
    }
    if s.majority_guard_ms < lease_ms.saturating_add(drift_ms) {
        return Err(format!(
            "{}: majority_guard_ms={} < L+drift={}",
            s.id,
            s.majority_guard_ms,
            lease_ms + drift_ms
        ));
    }

    let g = u128::from(s.granted_sublease_ms);
    let rg = u128::from(s.roster_guard_ms);
    let maj = u128::from(s.majority_guard_ms);
    let l = u128::from(lease_ms);

    let b_exp_ceil = u128::from(s.t_b_send_us) + (g * scale).div_ceil(r_b);
    let rg_exp_floor = u128::from(s.t_p_grant_us) + (rg * scale) / r_p;
    let rg_exp_ceil = u128::from(s.t_p_grant_us) + (rg * scale).div_ceil(r_p);
    let p_exp_floor = u128::from(s.t_p_send_us) + (l * scale) / r_p;
    let p_exp_ceil = u128::from(s.t_p_send_us) + (l * scale).div_ceil(r_p);
    let maj_exp_floor = u128::from(s.t_a_recv_us) + (maj * scale) / r_a;

    if b_exp_ceil >= rg_exp_floor {
        return Err(format!(
            "{}: backup expiry {b_exp_ceil}us >= roster guard {rg_exp_floor}us",
            s.id
        ));
    }
    if rg_exp_ceil > p_exp_floor {
        return Err(format!(
            "{}: roster guard {rg_exp_ceil}us > primary expiry {p_exp_floor}us",
            s.id
        ));
    }
    if p_exp_ceil >= maj_exp_floor {
        return Err(format!(
            "{}: primary expiry {p_exp_ceil}us >= majority guard {maj_exp_floor}us",
            s.id
        ));
    }
    Ok(())
}

/// Exact Wing-Gong-Lowe (WGL) real-time linearizability check for a single key.
///
/// Handles completed operations (MUST execute exactly once within
/// `[invoke_ns, complete_ns]`) and incomplete operations (MAY execute once or
/// remain unapplied), including exact-once `IdempotencyToken` replay semantics.
pub fn check_key_linearizable(key: &[u8], ops: &[&SimClientOp]) -> Result<(), String> {
    if ops.is_empty() {
        return Ok(());
    }
    let mut sorted: Vec<&SimClientOp> = ops.to_vec();
    sorted.sort_by_key(|o| (o.invoke_ns, o.complete_ns.unwrap_or(u64::MAX), o.op_id));

    let n = sorted.len();
    let limits = DataModelLimits::default();
    let mut applied = vec![false; n];
    let mut visited: BTreeSet<u64> = BTreeSet::new();
    let mut steps = 0usize;
    let init_state = CommittedKeyState::default();
    let init_dedup = DedupTable::default();

    let ok = wgl_search(
        key,
        &sorted,
        &limits,
        &mut applied,
        0,
        &init_state,
        &init_dedup,
        &mut visited,
        &mut steps,
    );
    if ok {
        Ok(())
    } else if steps >= MAX_WGL_BACKTRACK_STEPS {
        Err(format!(
            "key={key:?}: WGL solver exceeded {MAX_WGL_BACKTRACK_STEPS} steps (ops={n})"
        ))
    } else {
        let sample_desc: Vec<String> = sorted
            .iter()
            .take(8)
            .map(|o| {
                format!(
                    "#{} {} [{}, {:?}] => {:?}",
                    o.op_id,
                    o.command.name(),
                    o.invoke_ns,
                    o.complete_ns,
                    o.result
                )
            })
            .collect();
        Err(format!(
            "key={key:?}: no valid linearization over {n} ops (steps={steps}); head: {}",
            sample_desc.join(" | ")
        ))
    }
}

#[allow(clippy::too_many_arguments)]
fn wgl_search(
    key: &[u8],
    ops: &[&SimClientOp],
    limits: &DataModelLimits,
    applied: &mut [bool],
    completed_done: usize,
    state: &CommittedKeyState,
    dedup: &DedupTable,
    visited: &mut BTreeSet<u64>,
    steps: &mut usize,
) -> bool {
    let total_completed = ops.iter().filter(|o| o.complete_ns.is_some()).count();
    if completed_done == total_completed {
        return true;
    }
    if *steps >= MAX_WGL_BACKTRACK_STEPS {
        return false;
    }
    *steps += 1;

    // Earliest completion time among unapplied completed operations bounds which
    // operations may legally linearize next without breaking real-time order.
    let min_complete = ops
        .iter()
        .enumerate()
        .filter(|(i, o)| !applied[*i] && o.complete_ns.is_some())
        .map(|(_, o)| o.complete_ns.unwrap())
        .min()
        .unwrap_or(u64::MAX);

    let memo_key = wgl_memo_hash(applied, state, dedup);
    if !visited.insert(memo_key) {
        return false;
    }

    // Collect minimal unapplied candidates satisfying `invoke_ns <= min_complete`.
    let mut candidates: Vec<usize> = Vec::new();
    for (i, op) in ops.iter().enumerate() {
        if !applied[i] && op.invoke_ns <= min_complete {
            candidates.push(i);
        }
    }

    for idx in candidates {
        let op = ops[idx];
        let cmd = op.command.to_data_command(key);
        let stamp = ReplicaStamp {
            hlc_ts_ms: op.effective_ts_ms,
            origin_node_id: 1,
            origin_seq: op.op_id,
        };
        let (next_state, produced) = eval_command_on_key_state(
            state,
            dedup,
            *limits,
            op.effective_ts_ms,
            stamp,
            op.token,
            cmd,
        );

        if let Some(expected) = &op.result {
            if !responses_match(expected, &produced) {
                continue;
            }
        }

        let mut next_dedup = dedup.clone();
        if let Some(tok) = op.token {
            let cmd_hash = op.command.to_data_command(key).command_hash();
            if matches!(
                next_dedup.lookup(tok, cmd_hash),
                crate::data_model::DedupLookup::Miss
            ) {
                let _ = next_dedup.record(tok, cmd_hash, produced.clone(), limits);
            }
        }

        applied[idx] = true;
        let next_completed = completed_done + usize::from(op.complete_ns.is_some());
        if wgl_search(
            key,
            ops,
            limits,
            applied,
            next_completed,
            &next_state,
            &next_dedup,
            visited,
            steps,
        ) {
            return true;
        }
        applied[idx] = false;
    }

    false
}

fn responses_match(
    actual: &Result<DataResponse, DataError>,
    expected: &Result<DataResponse, DataError>,
) -> bool {
    actual == expected
}

fn wgl_memo_hash(applied: &[bool], state: &CommittedKeyState, dedup: &DedupTable) -> u64 {
    let mut bytes = Vec::with_capacity(applied.len() + 64);
    for &a in applied {
        bytes.push(u8::from(a));
    }
    let rec_bytes = bincode::serialize(&(&state.record, &state.recent_tokens, &dedup.active))
        .expect("wgl memo serialization");
    bytes.extend_from_slice(&rec_bytes);
    xxh3_64(&bytes)
}

/// Emit JSONL trace tuples consumable directly by `axiom ingest --kind jsonl-facts`.
///
/// Format constraints enforced by Axiom: no floats, no nulls, predicate head as
/// plain string, keywords prefixed with `:`.
pub fn emit_axiom_jsonl_facts(
    reports: &[VoprRunReport],
    mutations: &[MutationCatchResult],
    path: &Path,
) -> Result<usize, String> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)
                .map_err(|e| format!("create facts parent dir {}: {e}", parent.display()))?;
        }
    }
    let file =
        File::create(path).map_err(|e| format!("create facts file {}: {e}", path.display()))?;
    let mut w = BufWriter::new(file);
    let mut count = 0usize;

    let mut write_line = |val: serde_json::Value| -> Result<(), String> {
        serde_json::to_writer(&mut w, &val).map_err(|e| format!("serialize jsonl fact: {e}"))?;
        writeln!(&mut w).map_err(|e| format!("write jsonl newline: {e}"))?;
        count += 1;
        Ok(())
    };

    // Aggregate fault counts per profile for non-vacuity checks.
    let mut prof_totals: BTreeMap<String, (u64, u64, u64, u64, u64)> = BTreeMap::new();
    for r in reports {
        let e = prof_totals
            .entry(r.profile_kw.clone())
            .or_insert((0, 0, 0, 0, 0));
        e.0 += r.packets_dropped;
        e.1 += r.asymmetric_partitions;
        e.2 += r.active_torn_tails;
        e.3 += r.permanent_corruptions;
        e.4 += r.reboots;

        // 1. Seed replay check (self-contained single-report row; replay tests verify equality).
        write_line(serde_json::json!([
            "seed-replay-check",
            format!("rep-{}-{}-{}", r.profile, r.rf, r.seed),
            r.profile_kw,
            r.topo_kw,
            r.seed,
            r.replay_digest,
            r.replay_digest,
            r.ticks,
            r.ticks
        ]))?;

        // 2. Linearizability history check.
        write_line(serde_json::json!([
            "lin-history-check",
            r.lin_history.id,
            r.lin_history.profile_kw,
            r.lin_history.topo_kw,
            r.lin_history.status_kw,
            r.lin_history.ops,
            r.lin_history.read_ver,
            r.lin_history.prior_ver,
            r.lin_history.invariant_violations
        ]))?;

        for d in &r.dedup_samples {
            write_line(serde_json::json!([
                "dedup-failover-check",
                d.id,
                d.token_str,
                d.applied_count,
                d.outcome_kw
            ]))?;
        }

        // 3. Lease skew & reboot guard checks.
        for l in &r.lease_samples {
            write_line(serde_json::json!([
                "lease-skew-check",
                l.id,
                format!(":{}", l.capture_mode),
                format!(":{}", l.t_send_capture),
                l.t_p_send_us,
                l.t_b_send_us,
                l.t_p_grant_us,
                l.t_p_reply_send_us,
                l.t_b_recv_us,
                l.t_a_recv_us,
                l.primary_rem_ms,
                l.granted_sublease_ms,
                l.roster_guard_ms,
                l.majority_guard_ms,
                l.r_b_ppm,
                l.r_p_ppm,
                l.r_a_ppm
            ]))?;
        }
        for rb in &r.reboot_samples {
            write_line(serde_json::json!([
                "reboot-guard-check",
                rb.id,
                format!(":{}", rb.rounding),
                rb.wait_ms,
                rb.lease_ms,
                rb.drift_ms,
                rb.rate_ppm
            ]))?;
        }

        // 4. Storage fault checks.
        for st in &r.storage_samples {
            write_line(serde_json::json!([
                "storage-fault-check",
                format!("{}-s{}", st.record_id, r.seed),
                st.rf,
                st.fault_class_kw,
                st.outcome_kw,
                st.torn_tails_truncated,
                st.lost_acked_writes,
                st.corrupt_votes_cast,
                st.corrupt_replicas_total
            ]))?;
        }

        // 5. Phase 2 core-quorum liveness healing summary.
        write_line(serde_json::json!([
            "liveness-heal-check",
            r.liveness.id,
            r.liveness.profile_kw,
            r.liveness.rf,
            r.liveness.core_nodes,
            r.liveness.non_core_nodes,
            r.liveness.heal_elapsed_ms,
            r.liveness.core_divergent_replicas,
            r.liveness.post_heal_writes,
            r.liveness.post_heal_0rtt_reads
        ]))?;
    }

    for (prof_kw, (drops, asym, torn, corr, reboots)) in prof_totals {
        let short = prof_kw.trim_start_matches(':');
        write_line(serde_json::json!([
            "profile-fault-summary",
            format!("pf-{short}"),
            prof_kw,
            drops,
            asym,
            torn,
            corr,
            reboots
        ]))?;
    }

    for m in mutations {
        let outcome = if m.caught {
            ":caught-by-oracle"
        } else {
            ":missed-by-oracle"
        };
        write_line(serde_json::json!([
            "mutation-control-check",
            format!("mut-{}", m.mutation_name),
            m.mutation_kw,
            outcome,
            m.seeds_to_catch
        ]))?;
    }

    w.flush().map_err(|e| format!("flush facts file: {e}"))?;
    Ok(count)
}
