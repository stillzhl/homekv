//! Per-shard epoch-fenced primary consensus and Bodega-style monotonic Roster
//! Lease primitives for strong consistency (linearizability) with low latency
//! in the `tellus` Actor cluster.
//!
//! Grounded in distributed Actor single-writer ownership (Orleans, Akka/Pekko
//! Cluster Sharding, `tellus-rs`) and recent systems papers:
//! - **Giortamis et al. (VLDB 2025)** & **Hu et al. (OSDI 2026, *Bodega*)**:
//!   0-RTT local linearizable reads are impossible in pure leaderless systems,
//!   whereas a single-writer owner per shard paired with monotonic **Roster
//!   Leases** delivers **0-RTT local linearizable reads at any leased replica**
//!   plus **1-RTT contention-free linearizable writes**.
//! - **Tang et al. (OSDI 2026, *Jetpack*)**: strict monotonic fence ballots
//!   across ownership changes eliminate view-change hazards so pre-failover
//!   promises cannot violate linearizability.
//!
//! Lease safety chain (zero wall-clock sync required, monotonic durations +
//! bounded clock drift guard `DEFAULT_CLOCK_DRIFT_GUARD`):
//! `T_backup_lease < T_primary_roster_guard <= T_primary_lease < T_majority_fence_guard`.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use serde_derive::{Deserialize, Serialize};
use tellus::cluster::Schema;

use crate::cluster::actor::replication::ReplicaStamp;
use crate::cluster::types::ClusterNodeId;
use crate::data_model::{
    DataCommand, DataError, DataModelLimits, DataResponse, DedupLookup, DedupTable, EntryRecord,
    IdempotencyToken, ShardData,
};

/// Maximum number of recent idempotency token outcomes replicated inline per
/// key inside [`CommittedKeyState`] so retries survive primary failover.
pub const MAX_KEY_RECENT_TOKENS: usize = 16;

/// Default monotonic lease duration granted to a fenced shard primary.
pub const DEFAULT_LEASE_DURATION: Duration = Duration::from_millis(120);

/// Conservative drift guard separating grantee expiry from grantor takeover.
pub const DEFAULT_CLOCK_DRIFT_GUARD: Duration = Duration::from_millis(15);

/// Total-order epoch fence ballot `(round, node_id)` identifying a shard primary
/// incarnation.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct Ballot {
    pub round: u64,
    pub node_id: u64,
}

impl Schema for Ballot {}

impl Ballot {
    pub const ZERO: Self = Self {
        round: 0,
        node_id: 0,
    };

    pub fn is_zero(self) -> bool {
        self.round == 0 && self.node_id == 0
    }

    /// Mint a fence ballot strictly greater than `floor` with
    /// `round >= placement_epoch.max(1)`, returning `None` on `u64::MAX` overflow.
    pub fn try_next_fence_above(
        floor: Self,
        placement_epoch: u64,
        node_id: ClusterNodeId,
    ) -> Option<Self> {
        let base_round = floor.round.max(placement_epoch).max(1);
        let candidate = Self {
            round: base_round,
            node_id,
        };
        if candidate > floor {
            Some(candidate)
        } else {
            Some(Self {
                round: base_round.checked_add(1)?,
                node_id,
            })
        }
    }

    /// Mint a fence ballot strictly greater than `floor` with
    /// `round >= placement_epoch.max(1)`.
    pub fn next_fence_above(floor: Self, placement_epoch: u64, node_id: ClusterNodeId) -> Self {
        Self::try_next_fence_above(floor, placement_epoch, node_id).expect("ballot round overflow")
    }
}

/// Unique ordered slot assigned by a fenced shard primary to each replicated
/// linearizable mutation.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct SlotId {
    pub fence: Ballot,
    pub seq: u64,
}

impl Schema for SlotId {}

impl SlotId {
    pub const ZERO: Self = Self {
        fence: Ballot::ZERO,
        seq: 0,
    };

    pub fn is_zero(self) -> bool {
        self.fence.is_zero() && self.seq == 0
    }
}

/// Replicated idempotency outcome for one non-idempotent mutation on a key.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommittedTokenRecord {
    pub token: IdempotencyToken,
    pub command_hash: u64,
    pub outcome: Result<DataResponse, DataError>,
}

/// Consensus-replicated value for a single key inside a shard.
///
/// Carries the authoritative [`EntryRecord`] (`None` = absent/deleted tombstone),
/// its monotonic [`ReplicaStamp`], and a bounded FIFO of recent
/// [`CommittedTokenRecord`]s for cross-replica retry deduplication.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommittedKeyState {
    pub stamp: ReplicaStamp,
    pub record: Option<EntryRecord>,
    pub recent_tokens: Vec<CommittedTokenRecord>,
}

impl CommittedKeyState {
    pub fn encode_bincode(&self) -> Vec<u8> {
        bincode::serialize(self).expect("CommittedKeyState serializes")
    }

    pub fn decode_bincode(bytes: &[u8]) -> Result<Self, String> {
        if bytes.is_empty() {
            return Ok(Self::default());
        }
        bincode::deserialize(bytes).map_err(|e| e.to_string())
    }

    /// Look up `token` inside the key's inline recent-token cache.
    /// Returns `Some(Err(DataError::IdempotencyConflict))` when the same token
    /// was previously committed with a different `command_hash`.
    pub fn lookup_recent_token(
        &self,
        token: IdempotencyToken,
        command_hash: u64,
    ) -> Option<Result<DataResponse, DataError>> {
        self.recent_tokens
            .iter()
            .find(|rec| rec.token == token)
            .map(|rec| {
                if rec.command_hash == command_hash {
                    rec.outcome.clone()
                } else {
                    Err(DataError::IdempotencyConflict)
                }
            })
    }

    /// Append a new token outcome while bounding inline history to
    /// [`MAX_KEY_RECENT_TOKENS`].
    pub fn push_recent_token(&mut self, record: CommittedTokenRecord) {
        if self.recent_tokens.iter().any(|r| r.token == record.token) {
            return;
        }
        if self.recent_tokens.len() >= MAX_KEY_RECENT_TOKENS {
            let overflow = self.recent_tokens.len() + 1 - MAX_KEY_RECENT_TOKENS;
            self.recent_tokens.drain(..overflow);
        }
        self.recent_tokens.push(record);
    }
}

/// Per-key linearizable slot state maintained by every shard replica actor.
///
/// Committed values live solely in [`ShardData::entries`] to avoid duplicating
/// every value across both `ShardData` and `lin_keys`; only uncommitted phase-1
/// accepts allocate `pending_accepted`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LinearizableKeyState {
    pub committed_slot: SlotId,
    pub committed_stamp: ReplicaStamp,
    pub recent_tokens: Option<Box<Vec<CommittedTokenRecord>>>,
    pub pending_accepted: Option<Box<(SlotId, CommittedKeyState)>>,
}

impl LinearizableKeyState {
    /// Reconstruct the committed [`CommittedKeyState`] from `ShardData`.
    ///
    /// Returns [`CommittedKeyState::default()`] when `committed_slot.is_zero()`
    /// so an LWW key that only received an uncommitted accept never exposes its
    /// LWW entry as a committed linearizable state.
    pub fn reconstruct_committed(
        &self,
        data: &crate::data_model::ShardData,
        key: &[u8],
    ) -> CommittedKeyState {
        if self.committed_slot.is_zero() {
            return CommittedKeyState::default();
        }
        CommittedKeyState {
            stamp: self.committed_stamp,
            record: data.entries.get(key).cloned(),
            recent_tokens: self.recent_tokens.as_deref().cloned().unwrap_or_default(),
        }
    }

    pub fn to_snapshot(
        &self,
        data: &crate::data_model::ShardData,
        key: Vec<u8>,
    ) -> LinearizableKeySnapshot {
        let committed_state = self.reconstruct_committed(data, &key);
        let (accepted_slot, accepted_state) = match self.pending_accepted.as_deref() {
            Some((slot, state)) => (*slot, state.clone()),
            None => (self.committed_slot, committed_state.clone()),
        };
        LinearizableKeySnapshot {
            key,
            committed_slot: self.committed_slot,
            committed_state,
            accepted_slot,
            accepted_state,
        }
    }
}

/// Serializable per-key slot metadata exchanged in `ShardReplicaSnapshot` and
/// fence recovery handshakes.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LinearizableKeySnapshot {
    pub key: Vec<u8>,
    pub committed_slot: SlotId,
    pub committed_state: CommittedKeyState,
    pub accepted_slot: SlotId,
    pub accepted_state: CommittedKeyState,
}

/// Majority quorum size `floor(RF / 2) + 1`.
pub fn majority_quorum(rf: usize) -> usize {
    (rf.max(1) / 2) + 1
}

/// Compute the grantor's monotonic guard deadline after granting or renewing
/// a lease/fence promise at `now`.
pub fn compute_grantor_guard_until(now: Instant, lease: Duration, drift: Duration) -> Instant {
    now + lease + drift
}

/// Compute a grantee's local lease expiration using the monotonic instant when
/// the grantee originally sent its request/ack (`req_sent_at`).
pub fn compute_grantee_valid_until(req_sent_at: Instant, granted_ms: u64) -> Instant {
    req_sent_at + Duration::from_millis(granted_ms)
}

/// Compute a safe sub-lease duration (in milliseconds) that a fenced primary
/// holding `primary_lease_until` may delegate to a backup responder at `now`.
///
/// Enforces `rem > 2 * drift` and subtracts `drift`, guaranteeing the backup's
/// lease expires strictly before the primary's roster guard and lease.
pub fn compute_sublease_grant_ms(
    now: Instant,
    primary_lease_until: Instant,
    drift: Duration,
) -> Option<u64> {
    let rem = primary_lease_until.saturating_duration_since(now);
    if rem > drift.saturating_mul(2) {
        let ms = (rem - drift).as_millis() as u64;
        (ms > 0).then_some(ms)
    } else {
        None
    }
}

/// Convert `dur` to integer milliseconds rounding **up** so lease/guard waits
/// never truncate sub-millisecond remainders downward (audit bug #4).
pub fn ceil_duration_ms(dur: Duration) -> u64 {
    if dur.is_zero() {
        return 0;
    }
    let nanos = dur.as_nanos();
    let ms = nanos.div_ceil(1_000_000);
    u64::try_from(ms).unwrap_or(u64::MAX)
}

/// Monotonic quiet/lease guard duration `ceil(L + DELTA)` required before
/// retiring old voters or activating a newly transferred primary across a
/// membership reconfiguration.
pub fn reconfig_guard_wait_ms() -> u64 {
    ceil_duration_ms(DEFAULT_LEASE_DURATION.saturating_add(DEFAULT_CLOCK_DRIFT_GUARD))
}

/// Monotonic guard deadline `now + L + DELTA` applied when entering `Joint` or
/// retiring old voters/leaseholders.
pub fn reconfig_guard_until(now: Instant) -> Instant {
    compute_grantor_guard_until(now, DEFAULT_LEASE_DURATION, DEFAULT_CLOCK_DRIFT_GUARD)
}

/// Consensus-safe dynamic membership reconfiguration state for a shard (`N > RF`).
///
/// Transitions:
/// `Stable { epoch, voters }`
///   -> `Joint { epoch, old_voters, new_voters, learners }`
///   -> `Stable { epoch: epoch + 1, voters: new_voters }`.
///
/// During `Joint`, epoch fencing, 1-RTT linearizable slot accepts, and primary
/// lease renewals MUST satisfy `majority(old_voters) && majority(new_voters)`
/// plus active Bodega `leased_roster` coverage across `old_voters ∪ new_voters`.
/// Newly added replicas enter as `learners` and MUST catch up via snapshot+WAL
/// tail to `committed_seq` before `finalize` permits leaving `Joint`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ShardReconfigState {
    Stable {
        epoch: u64,
        voters: BTreeSet<ClusterNodeId>,
    },
    Joint {
        epoch: u64,
        old_voters: BTreeSet<ClusterNodeId>,
        new_voters: BTreeSet<ClusterNodeId>,
        learners: BTreeSet<ClusterNodeId>,
    },
}

impl ShardReconfigState {
    pub fn stable(epoch: u64, voters: BTreeSet<ClusterNodeId>) -> Self {
        Self::Stable { epoch, voters }
    }

    pub fn config_epoch(&self) -> u64 {
        match self {
            Self::Stable { epoch, .. } | Self::Joint { epoch, .. } => *epoch,
        }
    }

    pub fn is_joint(&self) -> bool {
        matches!(self, Self::Joint { .. })
    }

    pub fn voters_union(&self) -> BTreeSet<ClusterNodeId> {
        match self {
            Self::Stable { voters, .. } => voters.clone(),
            Self::Joint {
                old_voters,
                new_voters,
                ..
            } => old_voters.union(new_voters).copied().collect(),
        }
    }

    pub fn target_voters(&self) -> &BTreeSet<ClusterNodeId> {
        match self {
            Self::Stable { voters, .. } => voters,
            Self::Joint { new_voters, .. } => new_voters,
        }
    }

    pub fn old_voters(&self) -> Option<&BTreeSet<ClusterNodeId>> {
        match self {
            Self::Stable { .. } => None,
            Self::Joint { old_voters, .. } => Some(old_voters),
        }
    }

    pub fn learners(&self) -> Option<&BTreeSet<ClusterNodeId>> {
        match self {
            Self::Stable { .. } => None,
            Self::Joint { learners, .. } => Some(learners),
        }
    }

    pub fn is_voter(&self, node_id: ClusterNodeId) -> bool {
        match self {
            Self::Stable { voters, .. } => voters.contains(&node_id),
            Self::Joint {
                old_voters,
                new_voters,
                ..
            } => old_voters.contains(&node_id) || new_voters.contains(&node_id),
        }
    }

    pub fn is_learner(&self, node_id: ClusterNodeId) -> bool {
        match self {
            Self::Stable { .. } => false,
            Self::Joint { learners, .. } => learners.contains(&node_id),
        }
    }

    pub fn is_primary_eligible(&self, node_id: ClusterNodeId) -> bool {
        match self {
            Self::Stable { voters, .. } => voters.contains(&node_id),
            Self::Joint {
                old_voters,
                new_voters,
                learners,
                ..
            } => {
                old_voters.contains(&node_id)
                    || (new_voters.contains(&node_id) && !learners.contains(&node_id))
            }
        }
    }

    /// Transition `Stable(epoch, old_voters) -> Joint(next_epoch, old_voters, new_voters, learners)`.
    ///
    /// Rejects overlapping joint transitions, non-monotonic epochs, or empty
    /// voter sets fail-closed.
    pub fn begin_joint(
        &self,
        next_epoch: u64,
        new_voters: BTreeSet<ClusterNodeId>,
    ) -> Result<Self, String> {
        let Self::Stable { epoch, voters } = self else {
            return Err("cannot begin joint reconfiguration while already in Joint state".into());
        };
        if next_epoch <= *epoch {
            return Err(format!(
                "reconfig epoch {next_epoch} must exceed current epoch {epoch}"
            ));
        }
        if voters.is_empty() || new_voters.is_empty() {
            return Err("voter sets must be non-empty for joint reconfiguration".into());
        }
        let learners = new_voters.difference(voters).copied().collect();
        Ok(Self::Joint {
            epoch: next_epoch,
            old_voters: voters.clone(),
            new_voters,
            learners,
        })
    }

    /// Returns true iff `acked` satisfies `majority(voters)` (in `Stable`) or
    /// `majority(old_voters) && majority(new_voters)` (in `Joint`).
    pub fn is_quorum_satisfied(&self, acked: &BTreeSet<ClusterNodeId>) -> bool {
        match self {
            Self::Stable { voters, .. } => {
                !voters.is_empty()
                    && voters.iter().filter(|id| acked.contains(*id)).count()
                        >= majority_quorum(voters.len())
            }
            Self::Joint {
                old_voters,
                new_voters,
                ..
            } => {
                if old_voters.is_empty() || new_voters.is_empty() {
                    return false;
                }
                let old_acks = old_voters.iter().filter(|id| acked.contains(*id)).count();
                let new_acks = new_voters.iter().filter(|id| acked.contains(*id)).count();
                old_acks >= majority_quorum(old_voters.len())
                    && new_acks >= majority_quorum(new_voters.len())
            }
        }
    }

    /// Returns true iff `acked` satisfies both the config quorum (`maj(C_old) && maj(C_new)`
    /// during `Joint`) AND covers every node in `active_leased_roster ∩ voters_union`.
    pub fn is_quorum_and_roster_satisfied(
        &self,
        acked: &BTreeSet<ClusterNodeId>,
        active_leased_roster: &BTreeSet<ClusterNodeId>,
    ) -> bool {
        if !self.is_quorum_satisfied(acked) {
            return false;
        }
        let union = self.voters_union();
        active_leased_roster
            .iter()
            .filter(|id| union.contains(*id))
            .all(|id| acked.contains(id))
    }

    /// Validate whether `FinalizeReconfig { config_epoch }` is permitted given
    /// observed learner catch-up progress (`node_id -> caught_up_seq`) and the
    /// shard's `committed_seq` barrier.
    pub fn can_finalize(
        &self,
        config_epoch: u64,
        learner_progress: &BTreeMap<ClusterNodeId, u64>,
        committed_seq: u64,
    ) -> Result<(), String> {
        let Self::Joint {
            epoch, learners, ..
        } = self
        else {
            return Err("cannot finalize reconfiguration outside Joint state".into());
        };
        if config_epoch != *epoch {
            return Err(format!(
                "finalize epoch mismatch: got {config_epoch}, expected {epoch}"
            ));
        }
        for learner_id in learners {
            match learner_progress.get(learner_id) {
                Some(&prog) if prog >= committed_seq => {}
                Some(&prog) => {
                    return Err(format!(
                        "learner {learner_id} caught up to seq {prog} < committed_seq {committed_seq}"
                    ));
                }
                None => {
                    return Err(format!(
                        "learner {learner_id} has not acknowledged snapshot catch-up (barrier committed_seq={committed_seq})"
                    ));
                }
            }
        }
        Ok(())
    }

    /// Finalize `Joint(epoch, old_voters, new_voters, learners) -> Stable(epoch + 1, new_voters)`.
    pub fn finalize(
        &self,
        config_epoch: u64,
        learner_progress: &BTreeMap<ClusterNodeId, u64>,
        committed_seq: u64,
    ) -> Result<Self, String> {
        self.can_finalize(config_epoch, learner_progress, committed_seq)?;
        let Self::Joint {
            epoch, new_voters, ..
        } = self
        else {
            unreachable!("validated Joint in can_finalize");
        };
        let next_epoch = epoch
            .checked_add(1)
            .ok_or_else(|| "reconfig epoch overflow".to_string())?;
        Ok(Self::Stable {
            epoch: next_epoch,
            voters: new_voters.clone(),
        })
    }

    pub fn encode_bincode(&self) -> Vec<u8> {
        bincode::serialize(self).expect("ShardReconfigState serializes")
    }

    pub fn decode_bincode(bytes: &[u8]) -> Result<Self, String> {
        bincode::deserialize(bytes).map_err(|e| e.to_string())
    }
}

/// Commutatively merge `src`'s shard-wide [`DedupTable`] into `dst` while
/// strictly preserving `limits` and `DedupTable::validate_structural` invariants
/// (audit bug #8).
pub fn merge_dedup_table(dst: &mut DedupTable, src: &DedupTable, limits: &DataModelLimits) {
    // 1. Merge evicted watermarks in FIFO order first so evicted entries are never resurrected.
    for &client_id in src.watermark_fifo.values() {
        let Some(&(src_max_seq, _)) = src.evicted_watermark.get(&client_id) else {
            continue;
        };
        if dst
            .evicted_watermark
            .get(&client_id)
            .is_some_and(|&(dst_max, _)| dst_max >= src_max_seq)
        {
            continue;
        }

        let to_evict: Vec<(u64, u64)> = dst
            .active
            .keys()
            .copied()
            .filter(|&(c, seq)| c == client_id && seq <= src_max_seq)
            .collect();
        for key in to_evict {
            if let Some(ev) = dst.active.remove(&key) {
                dst.fifo.remove(&ev.seq_ordinal);
                dst.total_response_bytes =
                    dst.total_response_bytes.saturating_sub(ev.response_bytes);
            }
        }

        let wm_ordinal = dst.next_ordinal;
        dst.next_ordinal = dst.next_ordinal.saturating_add(1);
        if let Some((_, prev_ord)) = dst.evicted_watermark.get(&client_id).copied() {
            dst.watermark_fifo.remove(&prev_ord);
            dst.evicted_watermark
                .insert(client_id, (src_max_seq, wm_ordinal));
            dst.watermark_fifo.insert(wm_ordinal, client_id);
        } else {
            while dst.evicted_watermark.len() >= limits.max_dedup_clients {
                if let Some((&oldest_ord, &oldest_client)) = dst.watermark_fifo.iter().next() {
                    dst.watermark_fifo.remove(&oldest_ord);
                    dst.evicted_watermark.remove(&oldest_client);
                } else {
                    break;
                }
            }
            if limits.max_dedup_clients > 0 {
                dst.evicted_watermark
                    .insert(client_id, (src_max_seq, wm_ordinal));
                dst.watermark_fifo.insert(wm_ordinal, client_id);
            }
        }
    }

    // 2. Merge active entries in FIFO order using DedupTable::record to enforce bounds.
    for key in src.fifo.values() {
        let Some(entry) = src.active.get(key) else {
            continue;
        };
        let tok = IdempotencyToken {
            client_id: entry.client_id,
            seq_no: entry.seq_no,
        };
        if matches!(dst.lookup(tok, entry.command_hash), DedupLookup::Miss) {
            let _ = dst.record(tok, entry.command_hash, entry.response.clone(), limits);
        }
    }
}

/// Merge per-key linearizable state snapshots gathered from a majority fence
/// quorum, selecting the highest accepted/committed [`SlotId`] state per key.
///
/// When `accepted_slot >= committed_slot` and `!accepted_slot.is_zero()`, the
/// accepted value is chosen so an in-flight write that reached a majority
/// before primary failover is deterministically recovered and sealed.
pub fn merge_fence_snapshots(
    snapshots: &[Vec<LinearizableKeySnapshot>],
) -> BTreeMap<Vec<u8>, CommittedKeyState> {
    let mut best: BTreeMap<Vec<u8>, (SlotId, CommittedKeyState)> = BTreeMap::new();
    for snap in snapshots {
        for entry in snap {
            let (slot, state) =
                if !entry.accepted_slot.is_zero() && entry.accepted_slot >= entry.committed_slot {
                    (entry.accepted_slot, &entry.accepted_state)
                } else {
                    (entry.committed_slot, &entry.committed_state)
                };
            let should_replace = best
                .get(&entry.key)
                .is_none_or(|(cur_slot, _)| slot > *cur_slot);
            if should_replace && !slot.is_zero() {
                best.insert(entry.key.clone(), (slot, state.clone()));
            }
        }
    }
    best.into_iter().map(|(k, (_, s))| (k, s)).collect()
}

/// Purely evaluate a write [`DataCommand`] against a key's authoritative
/// [`CommittedKeyState`] without mutating the shard's live [`ShardData`].
///
/// Checks inline `recent_tokens` and `committed_dedup` before executing `op`
/// inside an isolated single-key [`ShardData`] sandbox obeying `limits`.
pub fn eval_command_on_key_state(
    base: &CommittedKeyState,
    committed_dedup: &DedupTable,
    limits: DataModelLimits,
    ts_ms: u64,
    next_stamp: ReplicaStamp,
    token: Option<IdempotencyToken>,
    op: DataCommand,
) -> (CommittedKeyState, Result<DataResponse, DataError>) {
    let token_and_hash = if let Some(tok) = token {
        let command_hash = op.command_hash();
        if let Some(outcome) = base.lookup_recent_token(tok, command_hash) {
            return (base.clone(), outcome);
        }
        match committed_dedup.lookup(tok, command_hash) {
            DedupLookup::Hit(outcome) => return (base.clone(), outcome),
            DedupLookup::Conflict => {
                return (base.clone(), Err(DataError::IdempotencyConflict));
            }
            DedupLookup::WindowExpired => {
                return (base.clone(), Err(DataError::IdempotencyWindowExpired));
            }
            DedupLookup::Miss => Some((tok, command_hash)),
        }
    } else {
        None
    };

    let key = op.key().to_vec();
    let mut sandbox = ShardData::with_limits(limits);
    if let Some(rec) = base.record.clone() {
        sandbox.sync_entry_record(ts_ms, key.clone(), Some(rec));
    }
    let outcome = sandbox.apply_command(ts_ms, None, op);
    let new_record = sandbox.entries.remove(&key);
    let stamp = if new_record != base.record {
        next_stamp.max(base.stamp)
    } else {
        base.stamp
    };
    let mut next_state = CommittedKeyState {
        stamp,
        record: new_record,
        recent_tokens: base.recent_tokens.clone(),
    };
    if let Some((tok, command_hash)) = token_and_hash {
        next_state.push_recent_token(CommittedTokenRecord {
            token: tok,
            command_hash,
            outcome: outcome.clone(),
        });
    }
    (next_state, outcome)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data_model::{DataValue, SetCondition, TtlSpec};

    fn state_with_int(val: i64, seq: u64) -> CommittedKeyState {
        CommittedKeyState {
            stamp: ReplicaStamp {
                hlc_ts_ms: 100 + seq,
                origin_node_id: 1,
                origin_seq: seq,
            },
            record: Some(EntryRecord {
                value: DataValue::Int64(val),
                version: seq,
                expires_at_ms: None,
            }),
            recent_tokens: Vec::new(),
        }
    }

    #[test]
    fn majority_quorum_and_ballot_slot_ordering() {
        assert_eq!(majority_quorum(1), 1);
        assert_eq!(majority_quorum(2), 2);
        assert_eq!(majority_quorum(3), 2);
        assert_eq!(majority_quorum(4), 3);
        assert_eq!(majority_quorum(5), 3);

        let b0 = Ballot::ZERO;
        assert!(b0.is_zero());
        let b1 = Ballot::next_fence_above(b0, 1, 1);
        assert_eq!(
            b1,
            Ballot {
                round: 1,
                node_id: 1
            }
        );
        assert!(b1 > b0);

        // Same epoch, higher node_id strictly beats lower node_id.
        let b2 = Ballot::next_fence_above(b1, 1, 2);
        assert_eq!(
            b2,
            Ballot {
                round: 1,
                node_id: 2
            }
        );
        assert!(b2 > b1);

        // Lower node_id bumps round above floor.
        let b3 = Ballot::next_fence_above(b2, 1, 1);
        assert_eq!(
            b3,
            Ballot {
                round: 2,
                node_id: 1
            }
        );
        assert!(b3 > b2);

        // Higher placement epoch advances round directly.
        let b4 = Ballot::next_fence_above(b3, 10, 1);
        assert_eq!(
            b4,
            Ballot {
                round: 10,
                node_id: 1
            }
        );

        let s1 = SlotId { fence: b1, seq: 99 };
        let s2 = SlotId { fence: b2, seq: 1 };
        assert!(s2 > s1);
    }

    #[test]
    fn bodega_lease_chain_guarantees_grantee_expires_before_grantor_without_clock_sync() {
        let t_p_send = Instant::now();
        let t_b_recv = t_p_send + Duration::from_millis(5);
        let majority_fence_guard = compute_grantor_guard_until(
            t_b_recv,
            DEFAULT_LEASE_DURATION,
            DEFAULT_CLOCK_DRIFT_GUARD,
        );
        let primary_lease_until = t_p_send + DEFAULT_LEASE_DURATION;
        assert!(primary_lease_until < majority_fence_guard);

        let t_b_send = t_p_send + Duration::from_millis(10);
        let now_p = t_b_send + Duration::from_millis(4);
        let grant_ms =
            compute_sublease_grant_ms(now_p, primary_lease_until, DEFAULT_CLOCK_DRIFT_GUARD)
                .expect("enough remaining lease for sub-lease");
        let roster_guard = now_p + Duration::from_millis(grant_ms) + DEFAULT_CLOCK_DRIFT_GUARD;
        let backup_lease_until = compute_grantee_valid_until(t_b_send, grant_ms);

        assert!(backup_lease_until < roster_guard);
        assert!(roster_guard <= primary_lease_until);
        assert!(primary_lease_until < majority_fence_guard);

        // Too little remaining time refuses to issue a sub-lease.
        let nearly_expired = primary_lease_until - DEFAULT_CLOCK_DRIFT_GUARD;
        assert_eq!(
            compute_sublease_grant_ms(
                nearly_expired,
                primary_lease_until,
                DEFAULT_CLOCK_DRIFT_GUARD
            ),
            None
        );
    }

    #[test]
    fn merge_fence_snapshots_recovers_highest_accepted_slot_and_recent_tokens() {
        let tok = IdempotencyToken {
            client_id: 9,
            seq_no: 42,
        };
        let mut s_accepted = state_with_int(7, 2);
        s_accepted.push_recent_token(CommittedTokenRecord {
            token: tok,
            command_hash: 1234,
            outcome: Ok(DataResponse::Int(7)),
        });

        let fence1 = Ballot {
            round: 1,
            node_id: 1,
        };
        let fence2 = Ballot {
            round: 2,
            node_id: 2,
        };
        let snap_a = vec![LinearizableKeySnapshot {
            key: b"ctr".to_vec(),
            committed_slot: SlotId {
                fence: fence1,
                seq: 1,
            },
            committed_state: state_with_int(6, 1),
            accepted_slot: SlotId {
                fence: fence1,
                seq: 1,
            },
            accepted_state: state_with_int(6, 1),
        }];
        let snap_b = vec![LinearizableKeySnapshot {
            key: b"ctr".to_vec(),
            committed_slot: SlotId {
                fence: fence1,
                seq: 1,
            },
            committed_state: state_with_int(6, 1),
            accepted_slot: SlotId {
                fence: fence2,
                seq: 2,
            },
            accepted_state: s_accepted.clone(),
        }];

        let merged = merge_fence_snapshots(&[snap_a, snap_b]);
        assert_eq!(merged.get(b"ctr".as_slice()), Some(&s_accepted));
        assert_eq!(
            merged
                .get(b"ctr".as_slice())
                .unwrap()
                .lookup_recent_token(tok, 1234),
            Some(Ok(DataResponse::Int(7)))
        );
    }

    #[test]
    fn eval_command_on_key_state_supports_rmw_cas_ttl_and_token_dedup() {
        let limits = DataModelLimits::default();
        let dedup = DedupTable::default();
        let base = CommittedKeyState::default();
        let key = b"k".to_vec();
        let tok = IdempotencyToken {
            client_id: 7,
            seq_no: 1,
        };
        let stamp1 = ReplicaStamp {
            hlc_ts_ms: 1_000,
            origin_node_id: 1,
            origin_seq: 1,
        };

        // Incr with token.
        let incr_op = DataCommand::Incr { key: key.clone() };
        let (after_incr, res1) = eval_command_on_key_state(
            &base,
            &dedup,
            limits,
            1_000,
            stamp1,
            Some(tok),
            incr_op.clone(),
        );
        assert_eq!(res1, Ok(DataResponse::Int(1)));
        assert_eq!(after_incr.recent_tokens.len(), 1);

        // Retry same token on recovered state -> cached response, no double increment.
        let (after_retry, res_retry) = eval_command_on_key_state(
            &after_incr,
            &dedup,
            limits,
            1_005,
            ReplicaStamp {
                hlc_ts_ms: 1_005,
                origin_node_id: 2,
                origin_seq: 1,
            },
            Some(tok),
            incr_op,
        );
        assert_eq!(res_retry, Ok(DataResponse::Int(1)));
        assert_eq!(after_retry.record, after_incr.record);

        // Conflicting payload with same token fails with IdempotencyConflict.
        let (_, conflict) = eval_command_on_key_state(
            &after_incr,
            &dedup,
            limits,
            1_005,
            stamp1,
            Some(tok),
            DataCommand::Decr { key: key.clone() },
        );
        assert_eq!(conflict, Err(DataError::IdempotencyConflict));

        // Set IfAbsent + TTL expiry + IfVersion.
        let (s1, set_ok) = eval_command_on_key_state(
            &base,
            &dedup,
            limits,
            2_000,
            stamp1,
            None,
            DataCommand::Set {
                key: key.clone(),
                value: b"v1".to_vec(),
                condition: SetCondition::IfAbsent,
                ttl: TtlSpec::RelativeMs(500),
                return_prev: false,
            },
        );
        assert!(matches!(set_ok, Ok(DataResponse::Mutation(m)) if m.applied));
        let (_, nx_fail) = eval_command_on_key_state(
            &s1,
            &dedup,
            limits,
            2_100,
            stamp1,
            None,
            DataCommand::Set {
                key: key.clone(),
                value: b"v2".to_vec(),
                condition: SetCondition::IfAbsent,
                ttl: TtlSpec::Clear,
                return_prev: false,
            },
        );
        assert!(matches!(nx_fail, Ok(DataResponse::Mutation(m)) if !m.applied));

        // After TTL passes, Set IfAbsent succeeds again.
        let (s2, nx_after_exp) = eval_command_on_key_state(
            &s1,
            &dedup,
            limits,
            2_600,
            stamp1,
            None,
            DataCommand::Set {
                key: key.clone(),
                value: b"v2".to_vec(),
                condition: SetCondition::IfAbsent,
                ttl: TtlSpec::Clear,
                return_prev: false,
            },
        );
        assert!(matches!(nx_after_exp, Ok(DataResponse::Mutation(m)) if m.applied));
        let version = s2.record.as_ref().unwrap().version;

        // IfVersion succeeds on matching version.
        let (_, cas_ok) = eval_command_on_key_state(
            &s2,
            &dedup,
            limits,
            2_700,
            stamp1,
            None,
            DataCommand::Set {
                key,
                value: b"v3".to_vec(),
                condition: SetCondition::IfVersion(version),
                ttl: TtlSpec::Clear,
                return_prev: false,
            },
        );
        assert!(matches!(cas_ok, Ok(DataResponse::Mutation(m)) if m.applied));
    }

    #[test]
    fn joint_quorum_requires_both_old_and_new_majorities_and_union_roster() {
        let c_old: BTreeSet<ClusterNodeId> = [1, 2, 3].into_iter().collect();
        let c_new: BTreeSet<ClusterNodeId> = [3, 4, 5].into_iter().collect();
        let stable = ShardReconfigState::stable(1, c_old.clone());
        let joint = stable
            .begin_joint(2, c_new.clone())
            .expect("enter joint state");

        assert!(joint.is_joint());
        assert_eq!(joint.config_epoch(), 2);
        assert_eq!(joint.learners(), Some(&[4, 5].into_iter().collect()));
        assert!(joint.is_primary_eligible(1));
        assert!(!joint.is_primary_eligible(4)); // learner until caught up & finalized

        // Disjoint single-config majorities ({1,2} in C_old, {4,5} in C_new) MUST fail!
        assert!(!joint.is_quorum_satisfied(&[1, 2].into_iter().collect()));
        assert!(!joint.is_quorum_satisfied(&[4, 5].into_iter().collect()));
        assert!(!joint.is_quorum_satisfied(&[1, 2, 3].into_iter().collect()));
        assert!(!joint.is_quorum_satisfied(&[3, 4, 5].into_iter().collect()));

        // Dual majorities MUST succeed!
        assert!(joint.is_quorum_satisfied(&[1, 2, 4, 5].into_iter().collect()));
        assert!(joint.is_quorum_satisfied(&[1, 3, 4].into_iter().collect()));
        assert!(joint.is_quorum_satisfied(&[2, 3, 5].into_iter().collect()));

        // Active leased roster across C_old ∪ C_new must also be covered.
        let roster: BTreeSet<ClusterNodeId> = [2, 5].into_iter().collect();
        assert!(!joint.is_quorum_and_roster_satisfied(&[1, 3, 4].into_iter().collect(), &roster));
        assert!(
            joint.is_quorum_and_roster_satisfied(&[1, 2, 3, 4, 5].into_iter().collect(), &roster)
        );
        assert!(joint.is_quorum_and_roster_satisfied(&[2, 3, 5].into_iter().collect(), &roster));

        // Guard wait rounds up L + DELTA (120 + 15 = 135ms).
        assert_eq!(reconfig_guard_wait_ms(), 135);
    }

    #[test]
    fn joint_reconfig_rejects_premature_finalize_and_enforces_learner_catchup_barrier() {
        let c_old: BTreeSet<ClusterNodeId> = [1, 2, 3].into_iter().collect();
        let c_new: BTreeSet<ClusterNodeId> = [3, 4, 5].into_iter().collect();
        let stable = ShardReconfigState::stable(1, c_old);
        assert!(stable.finalize(1, &BTreeMap::new(), 0).is_err());

        let joint = stable.begin_joint(2, c_new.clone()).expect("enter joint");
        // Overlapping joint transition must fail closed.
        assert!(joint.begin_joint(3, c_new.clone()).is_err());
        // Wrong epoch fails closed.
        let mut progress = BTreeMap::new();
        progress.insert(4, 10);
        progress.insert(5, 10);
        assert!(joint.finalize(1, &progress, 10).is_err());

        // Missing learner 5 fails closed even if learner 4 reached committed_seq.
        let mut partial = BTreeMap::new();
        partial.insert(4, 10);
        assert!(joint.finalize(2, &partial, 10).is_err());

        // Lagging learner 5 (seq 9 < committed_seq 10) fails closed.
        partial.insert(5, 9);
        assert!(joint.finalize(2, &partial, 10).is_err());

        // At committed_seq == 0, unacked learners still fail closed.
        assert!(joint.finalize(2, &BTreeMap::new(), 0).is_err());

        // Both learners reaching committed_seq permits finalize -> Stable { epoch: 3, voters: C_new }.
        partial.insert(5, 10);
        let finalized = joint.finalize(2, &partial, 10).expect("finalize succeeds");
        assert_eq!(
            finalized,
            ShardReconfigState::Stable {
                epoch: 3,
                voters: c_new,
            }
        );
        assert!(!finalized.is_primary_eligible(1)); // retired voter relinquished eligibility
        assert!(finalized.is_primary_eligible(4));
        assert!(finalized.is_primary_eligible(5));
    }
}
