//! Per-shard `tellus::EventSourced` actor hosted lazily by `tellus::Host`.
//!
//! Supports two complementary replication engines per shard, both backed by
//! durable `tellus::persistence` WAL + atomic snapshots (`ActorWalStore` or
//! `EphemeralMemoryStore`):
//! 1. **Strong consistency (`Linearizable`)**: per-shard epoch-fenced
//!    single-writer primary ownership (1-RTT contention-free writes covering
//!    `majority_quorum(RF) ∪ active_leased_roster`, zero dueling proposers)
//!    paired with **Bodega-style monotonic Roster Leases** (OSDI'26) for
//!    **0-RTT local linearizable reads** on leased primary/backup replicas,
//!    in-place read-holding on dirty keys, 1-RTT primary read-and-lease
//!    fallback, majority-sealed fence recovery, and durable cross-replica
//!    `IdempotencyToken` deduplication (inline per-key + shard-wide `DedupTable`).
//! 2. **Tunable HLC LWW modes**: symmetric leaderless `One` / `LocalQuorum` /
//!    `Quorum` / `All` writes and `LocalOne` / `LocalQuorum` / `Quorum` reads
//!    with automatic **read repair**.
//!
//! All state transitions on [`ShardDurableState`] execute exclusively inside
//! the pure, total [`EventSourced::apply`] fold after durable append. All
//! outward promises, client replies, and replication messages execute inside
//! `Effect::then(...)` callbacks (durable-before-promise).

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::fmt;
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::{Duration, Instant};

use tellus::{
    Actor, ActorContext, ActorRef, AskError, Control, Effect, EventSourced, HostEnvelope, Hosted,
    Incoming, PersistenceId, ReplyTo, Timed, Unstashed,
};
use xxhash_rust::xxh3::xxh3_64;

use crate::cluster::actor::consensus::{
    ceil_duration_ms, compute_grantee_valid_until, compute_grantor_guard_until,
    compute_sublease_grant_ms, eval_command_on_key_state, majority_quorum, merge_dedup_table,
    merge_fence_snapshots, reconfig_guard_until, Ballot, CommittedKeyState, CommittedTokenRecord,
    LinearizableKeyState, ShardReconfigState, SlotId, DEFAULT_CLOCK_DRIFT_GUARD,
    DEFAULT_LEASE_DURATION,
};
use crate::cluster::actor::coordinator_actor::{
    encode_strong_accept_replies, AsyncReplicationBatcher, FxBuildHasher, LinearizableReplBatcher,
};
use crate::cluster::actor::messages::{
    ActorClusterMetrics, BatchSlotAcceptReplyWire, BatchedReplicaEntryWire, ClusterWireMessage,
    ClusterWireReply, LeaseRenewReplyWire, LinearizableSlotAcceptEntryWire,
    LinearizableSlotCommitEntryWire, PrimaryReadLeaseReplyWire, PrimaryShardScanReplyWire,
    ReplicaAckWire, ReplicaEntryReadWire, ShardFenceReplyWire, SlotAcceptReplyWire,
};
use crate::cluster::actor::persistence::{
    shard_persistence_id, ShardDurableSnapshot, ShardWalEvent,
};
use crate::cluster::actor::replication::{
    read_quorum_target, write_quorum_target, ReadConsistency, ReadLeaseScope, ReplicaStamp,
    ReplicationConfig, ShardReplicaSnapshot, WriteConsistency,
};
use crate::cluster::types::ClusterNodeId;
use crate::data_model::{
    Clock, DataCommand, DataError, DataResponse, DataValue, DedupLookup, EntryRecord,
    IdempotencyToken, MutationResult, ProposalClock, SetCondition, ShardData, TtlSpec,
};
use crate::data_plane::{
    compute_effective_scan_range, encode_response_v2, scan_shard_data_at, CodecError,
    CodecLimitsV2, ResponsePayloadV2, ResponseV2, ShardScanPage, ShardScanQuery, Status,
};
use crate::data_plane_runtime::{AsyncV2FastSetCompletion, FastSetOutcome, HandlerResponseV2};
use crate::storage::shard_for_key;

/// Stack-inline small `u64` set avoiding heap allocations on the strong-write
/// hot path (`RF <= 4` node ack sets and `<= 4` concurrent dirty slot seqs per key).
#[derive(Clone, Debug, Default)]
struct SmallU64Set {
    inline: [u64; 4],
    inline_len: u8,
    overflow: Option<Box<BTreeSet<u64>>>,
}

impl SmallU64Set {
    #[inline]
    fn new() -> Self {
        Self::default()
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.inline_len == 0 && self.overflow.as_ref().is_none_or(|o| o.is_empty())
    }

    #[inline]
    fn len(&self) -> usize {
        self.inline_len as usize + self.overflow.as_ref().map_or(0, |o| o.len())
    }

    #[inline]
    fn contains(&self, val: &u64) -> bool {
        let v = *val;
        if self.inline[..self.inline_len as usize].contains(&v) {
            return true;
        }
        self.overflow.as_ref().is_some_and(|o| o.contains(&v))
    }

    #[inline]
    fn insert(&mut self, val: u64) -> bool {
        if self.contains(&val) {
            return false;
        }
        let n = self.inline_len as usize;
        if n < 4 {
            self.inline[n] = val;
            self.inline_len += 1;
            true
        } else {
            self.overflow
                .get_or_insert_with(|| Box::new(BTreeSet::new()))
                .insert(val)
        }
    }

    #[inline]
    fn remove(&mut self, val: &u64) -> bool {
        let v = *val;
        let n = self.inline_len as usize;
        if let Some(pos) = self.inline[..n].iter().position(|&x| x == v) {
            self.inline[pos] = self.inline[n - 1];
            self.inline_len -= 1;
            return true;
        }
        self.overflow.as_mut().is_some_and(|o| o.remove(&v))
    }

    #[inline]
    fn retain(&mut self, mut pred: impl FnMut(&u64) -> bool) {
        let mut i = 0usize;
        while i < self.inline_len as usize {
            if pred(&self.inline[i]) {
                i += 1;
            } else {
                let last = (self.inline_len - 1) as usize;
                self.inline[i] = self.inline[last];
                self.inline_len -= 1;
            }
        }
        if let Some(ref mut o) = self.overflow {
            o.retain(|x| pred(x));
        }
    }

    #[inline]
    fn all_in(&self, other: &SmallU64Set) -> bool {
        for &v in &self.inline[..self.inline_len as usize] {
            if !other.contains(&v) {
                return false;
            }
        }
        if let Some(ref o) = self.overflow {
            for v in o.iter() {
                if !other.contains(v) {
                    return false;
                }
            }
        }
        true
    }

    fn to_btree_set(&self) -> BTreeSet<u64> {
        let mut out = BTreeSet::new();
        for &v in &self.inline[..self.inline_len as usize] {
            out.insert(v);
        }
        if let Some(ref o) = self.overflow {
            out.extend(o.iter().copied());
        }
        out
    }
}

/// Internal effect returned by [`ShardReplicaActor::handle_incoming`] so both
/// `EventSourced` (Disk WAL / passivating Memory) and direct in-memory
/// [`MemoryShardReplicaActor`] share 100% of protocol logic without duplicating
/// handlers.
struct ShardEffect {
    events: Vec<ShardWalEvent>,
    then: Option<Box<dyn FnOnce(&ShardDurableState) + Send>>,
    stop: bool,
}

impl ShardEffect {
    #[inline]
    fn none() -> Self {
        Self {
            events: Vec::new(),
            then: None,
            stop: false,
        }
    }

    #[inline]
    fn stop() -> Self {
        Self {
            events: Vec::new(),
            then: None,
            stop: true,
        }
    }

    #[inline]
    fn persist(event: ShardWalEvent) -> Self {
        Self {
            events: vec![event],
            then: None,
            stop: false,
        }
    }

    #[inline]
    fn persist_all(events: Vec<ShardWalEvent>) -> Self {
        Self {
            events,
            then: None,
            stop: false,
        }
    }

    #[inline]
    fn then<F>(mut self, f: F) -> Self
    where
        F: FnOnce(&ShardDurableState) + Send + 'static,
    {
        self.then = Some(Box::new(f));
        self
    }

    #[inline]
    fn and_stop(mut self) -> Self {
        self.stop = true;
        self
    }

    fn into_tellus_effect(self) -> Effect<ShardReplicaActor> {
        let mut eff = if self.events.is_empty() {
            if self.stop {
                return Effect::stop();
            }
            Effect::none()
        } else if self.events.len() == 1 {
            let ev = self.events.into_iter().next().expect("len == 1");
            Effect::persist(ev)
        } else {
            Effect::persist_all(self.events)
        };
        if let Some(then_fn) = self.then {
            eff = eff.then(then_fn);
        }
        if self.stop {
            eff = eff.and_stop();
        }
        eff
    }
}

const DEADLINE_TIMER_KEY: &str = "quorum-deadline";
const ACK_INSTANT_RETENTION: Duration = Duration::from_millis(270);

/// Unambiguous envelope sentinel (`u64::MAX` prefix + ASCII tag) carried inside
/// `ShardWalEvent::SnapshotMerged` / `ShardDurableSnapshot::replica_snapshot_bincode`
/// when persisting [`ShardReconfigState`] without changing `persistence.rs` schema.
/// Legacy raw `ShardReplicaSnapshot` payloads begin with `logical_clock_ms: u64 < u64::MAX`.
const RECONFIG_ENVELOPE_MAGIC: &[u8; 16] = b"\xff\xff\xff\xff\xff\xff\xff\xffHKVRCS01";
const RECONFIG_TAG_ONLY: u8 = 1;
const RECONFIG_TAG_WITH_SNAPSHOT: u8 = 2;

fn encode_reconfig_only_envelope(state: &ShardReconfigState) -> Vec<u8> {
    let body = state.encode_bincode();
    let mut out = Vec::with_capacity(RECONFIG_ENVELOPE_MAGIC.len() + 1 + body.len());
    out.extend_from_slice(RECONFIG_ENVELOPE_MAGIC);
    out.push(RECONFIG_TAG_ONLY);
    out.extend_from_slice(&body);
    out
}

fn encode_snapshot_with_optional_reconfig(
    snap: &ShardReplicaSnapshot,
    reconfig: Option<&ShardReconfigState>,
) -> Vec<u8> {
    let snap_bytes = bincode::serialize(snap).expect("ShardReplicaSnapshot serializes");
    let Some(rc) = reconfig else {
        return snap_bytes;
    };
    let body = bincode::serialize(&(rc.encode_bincode(), snap_bytes))
        .expect("reconfig snapshot envelope serializes");
    let mut out = Vec::with_capacity(RECONFIG_ENVELOPE_MAGIC.len() + 1 + body.len());
    out.extend_from_slice(RECONFIG_ENVELOPE_MAGIC);
    out.push(RECONFIG_TAG_WITH_SNAPSHOT);
    out.extend_from_slice(&body);
    out
}

fn decode_snapshot_envelope(
    bytes: &[u8],
) -> Result<(Option<ShardReconfigState>, Option<ShardReplicaSnapshot>), String> {
    if bytes.len() > RECONFIG_ENVELOPE_MAGIC.len()
        && &bytes[..RECONFIG_ENVELOPE_MAGIC.len()] == RECONFIG_ENVELOPE_MAGIC
    {
        let tag = bytes[RECONFIG_ENVELOPE_MAGIC.len()];
        let payload = &bytes[RECONFIG_ENVELOPE_MAGIC.len() + 1..];
        match tag {
            RECONFIG_TAG_ONLY => {
                let rc = ShardReconfigState::decode_bincode(payload)?;
                Ok((Some(rc), None))
            }
            RECONFIG_TAG_WITH_SNAPSHOT => {
                let (rc_bytes, snap_bytes): (Vec<u8>, Vec<u8>) =
                    bincode::deserialize(payload).map_err(|e| e.to_string())?;
                let rc = ShardReconfigState::decode_bincode(&rc_bytes)?;
                let snap: ShardReplicaSnapshot =
                    bincode::deserialize(&snap_bytes).map_err(|e| e.to_string())?;
                Ok((Some(rc), Some(snap)))
            }
            other => Err(format!("unknown reconfig envelope tag {other}")),
        }
    } else {
        let snap: ShardReplicaSnapshot = bincode::deserialize(bytes).map_err(|e| e.to_string())?;
        Ok((None, Some(snap)))
    }
}

fn quorum_satisfied(
    reconfig: Option<&ShardReconfigState>,
    rf: usize,
    acked: &BTreeSet<ClusterNodeId>,
) -> bool {
    match reconfig {
        Some(rc) if rc.is_joint() => rc.is_quorum_satisfied(acked),
        _ => acked.len() >= majority_quorum(rf),
    }
}

#[cfg(test)]
fn quorum_and_roster_satisfied(
    reconfig: Option<&ShardReconfigState>,
    rf: usize,
    acked: &BTreeSet<ClusterNodeId>,
    active_roster: &BTreeSet<ClusterNodeId>,
) -> bool {
    match reconfig {
        Some(rc) if rc.is_joint() => rc.is_quorum_and_roster_satisfied(acked, active_roster),
        _ => {
            acked.len() >= majority_quorum(rf) && active_roster.iter().all(|id| acked.contains(id))
        }
    }
}

#[inline]
fn quorum_and_roster_satisfied_small(
    reconfig: Option<&ShardReconfigState>,
    rf: usize,
    acked: &SmallU64Set,
    active_roster: &SmallU64Set,
) -> bool {
    match reconfig {
        Some(rc) if rc.is_joint() => {
            let acked_bt = acked.to_btree_set();
            let roster_bt = active_roster.to_btree_set();
            rc.is_quorum_and_roster_satisfied(&acked_bt, &roster_bt)
        }
        _ => acked.len() >= majority_quorum(rf) && active_roster.all_in(acked),
    }
}

fn has_quorum_capacity(
    reconfig: Option<&ShardReconfigState>,
    rf: usize,
    self_id: ClusterNodeId,
    siblings: &[SiblingReplica],
) -> bool {
    let mut avail = BTreeSet::new();
    avail.insert(self_id);
    for sib in siblings {
        avail.insert(sib.node_id);
    }
    quorum_satisfied(reconfig, rf, &avail)
}

/// Failure type returned by [`ShardReplicaActor`] (triggers `tellus` supervision).
#[derive(Debug)]
pub struct ShardActorFault(pub String);

impl fmt::Display for ShardActorFault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ShardActorFault {}

/// Atomic-fenced 0-RTT Bodega leased read fast-view shared between one
/// [`ShardReplicaActor`] and `ActorDataPlaneHandler`.
///
/// Reads execute directly in memory without entering the shard actor mailbox
/// strictly when `eligible && seq even && epoch == expected_epoch &&
/// dirty_count == 0 && inflight_persist_ops == 0 && now_ms < valid_until_ms`
/// (both `now_ms` and `valid_until_ms` are floored monotonic ms from `origin`,
/// guaranteeing zero wall-clock jump risk and zero drift slack). Any violation
/// falls back immediately to the shard actor mailbox.
struct SeqlockWriteGuard<'a> {
    seq: &'a AtomicU64,
}

impl<'a> SeqlockWriteGuard<'a> {
    #[inline]
    fn enter(seq: &'a AtomicU64) -> Self {
        // AcqRel prevents subsequent writes from hoisting above the odd bump.
        seq.fetch_add(1, Ordering::AcqRel);
        Self { seq }
    }
}

impl Drop for SeqlockWriteGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        self.seq.fetch_add(1, Ordering::Release);
    }
}

/// Shared single-copy `ShardData` backing shared between [`ShardDurableState`]
/// and [`ShardReadFastView`]. Clones deep-copy into a detached handle
/// (`seqlock: None`) to preserve value isolation.
#[derive(Debug)]
struct SharedShardData {
    inner: Arc<RwLock<ShardData>>,
    seqlock: Option<Arc<AtomicU64>>,
}

impl Clone for SharedShardData {
    fn clone(&self) -> Self {
        let cloned = self
            .inner
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        Self {
            inner: Arc::new(RwLock::new(cloned)),
            seqlock: None,
        }
    }
}

impl SharedShardData {
    fn new(data: ShardData) -> Self {
        Self {
            inner: Arc::new(RwLock::new(data)),
            seqlock: None,
        }
    }

    #[inline]
    fn read(&self) -> std::sync::RwLockReadGuard<'_, ShardData> {
        self.inner.read().unwrap_or_else(|e| e.into_inner())
    }

    #[inline]
    fn with_write<R>(&mut self, f: impl FnOnce(&mut ShardData) -> R) -> R {
        let _seq_guard = self.seqlock.as_deref().map(SeqlockWriteGuard::enter);
        let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
        let out = f(&mut guard);
        drop(guard);
        out
    }
}

pub struct ShardReadFastView {
    origin: Instant,
    epoch: AtomicU64,
    valid_until_ms: AtomicU64,
    dirty_count: AtomicU64,
    inflight_persist_ops: AtomicU64,
    seq: Arc<AtomicU64>,
    hlc_floor_ms: AtomicU64,
    synced_data_rev: AtomicU64,
    has_snapshot: AtomicBool,
    eligible: AtomicBool,
    primary_epoch: AtomicU64,
    primary_fence_round: AtomicU64,
    primary_fence_node: AtomicU64,
    primary_guard_until_ms: AtomicU64,
    primary_lease_active: AtomicBool,
    mirrored_epoch: AtomicU64,
    mirrored_promised_round: AtomicU64,
    mirrored_promised_node: AtomicU64,
    mirrored_in_reconfig: AtomicBool,
    local_one_enabled: AtomicBool,
    contiguous_committed_seq: AtomicU64,
    data: RwLock<Option<Arc<RwLock<ShardData>>>>,
}

impl Default for ShardReadFastView {
    fn default() -> Self {
        Self::new()
    }
}

impl ShardReadFastView {
    pub fn new() -> Self {
        Self {
            origin: Instant::now(),
            epoch: AtomicU64::new(0),
            valid_until_ms: AtomicU64::new(0),
            dirty_count: AtomicU64::new(0),
            inflight_persist_ops: AtomicU64::new(0),
            seq: Arc::new(AtomicU64::new(0)),
            hlc_floor_ms: AtomicU64::new(0),
            synced_data_rev: AtomicU64::new(0),
            has_snapshot: AtomicBool::new(false),
            eligible: AtomicBool::new(false),
            primary_epoch: AtomicU64::new(0),
            primary_fence_round: AtomicU64::new(0),
            primary_fence_node: AtomicU64::new(0),
            primary_guard_until_ms: AtomicU64::new(0),
            primary_lease_active: AtomicBool::new(false),
            mirrored_epoch: AtomicU64::new(0),
            mirrored_promised_round: AtomicU64::new(0),
            mirrored_promised_node: AtomicU64::new(0),
            mirrored_in_reconfig: AtomicBool::new(true),
            local_one_enabled: AtomicBool::new(false),
            contiguous_committed_seq: AtomicU64::new(0),
            data: RwLock::new(None),
        }
    }

    /// Enable zero-hop `ReadConsistency::LocalOne` mirroring on this fast-view
    /// (used in Disk WAL mode where `eligible` remains `false` because no Bodega
    /// linearizable lease is held).
    pub fn enable_local_one_mirror(&self) {
        self.local_one_enabled.store(true, Ordering::Release);
    }

    #[inline]
    pub fn is_local_one_enabled(&self) -> bool {
        self.local_one_enabled.load(Ordering::Acquire)
    }

    #[inline]
    pub(crate) fn set_mirrored_fence_state(
        &self,
        epoch: u64,
        promised: Ballot,
        in_reconfig: bool,
    ) {
        self.mirrored_epoch.store(epoch, Ordering::Release);
        self.mirrored_promised_round
            .store(promised.round, Ordering::Release);
        self.mirrored_promised_node
            .store(promised.node_id, Ordering::Release);
        self.mirrored_in_reconfig
            .store(in_reconfig, Ordering::Release);
    }

    /// Lock-free grantor fast path for same-fence `BatchLeaseRenew`.
    /// Uses Dekker-style store-load ordering against `invalidate()` in
    /// `HandleShardFenceReq`: writes `guard_until` before re-checking
    /// `mirrored_in_reconfig` / `mirrored_promised_*`, ensuring a concurrent
    /// higher fence either sees this guard and waits `L + DELTA` or forces us
    /// to return `None` and fall back cleanly to `HandlePrimaryLeaseRenew`.
    #[inline]
    pub(crate) fn try_grant_same_fence_lease(
        &self,
        shard_id: u16,
        from_node_id: u64,
        epoch: u64,
        fence: Ballot,
        as_of_ts_ms: u64,
    ) -> Option<LeaseRenewReplyWire> {
        if fence.is_zero() || self.mirrored_in_reconfig.load(Ordering::Acquire) {
            return None;
        }
        if self.mirrored_epoch.load(Ordering::Acquire) < epoch
            || self.mirrored_promised_round.load(Ordering::Acquire) != fence.round
            || self.mirrored_promised_node.load(Ordering::Acquire) != fence.node_id
        {
            return None;
        }
        let guard_deadline = compute_grantor_guard_until(
            Instant::now(),
            DEFAULT_LEASE_DURATION,
            DEFAULT_CLOCK_DRIFT_GUARD,
        );
        self.advance_guard_until(guard_deadline);
        std::sync::atomic::fence(Ordering::SeqCst);
        if self.mirrored_in_reconfig.load(Ordering::Acquire)
            || self.mirrored_epoch.load(Ordering::Acquire) < epoch
            || self.mirrored_promised_round.load(Ordering::Acquire) != fence.round
            || self.mirrored_promised_node.load(Ordering::Acquire) != fence.node_id
        {
            return None;
        }
        let hlc = self
            .hlc_floor_ms
            .fetch_max(as_of_ts_ms, Ordering::Release)
            .max(as_of_ts_ms);
        Some(LeaseRenewReplyWire {
            shard_id,
            from_node_id,
            ok: true,
            promised_fence: fence,
            logical_clock_ms: hlc,
        })
    }

    /// Lock-free primary fast path extending `valid_until_ms` after a
    /// quorum-confirmed `BatchLeaseRenew` round-trip when shard state is clean
    /// and non-reconfiguring. Returns `false` to fall back to
    /// `ShardReplicaCommand::ApplyPrimaryLeaseRenew`.
    #[inline]
    pub(crate) fn try_extend_primary_lease_fast(
        &self,
        expected_epoch: u64,
        expected_fence: Ballot,
        t_send: Instant,
    ) -> bool {
        if self.mirrored_in_reconfig.load(Ordering::Acquire)
            || !self.primary_lease_active.load(Ordering::Acquire)
            || !self.eligible.load(Ordering::Acquire)
            || !self.has_snapshot.load(Ordering::Acquire)
            || self.primary_epoch.load(Ordering::Acquire) != expected_epoch
            || self.primary_fence_round.load(Ordering::Acquire) != expected_fence.round
            || self.primary_fence_node.load(Ordering::Acquire) != expected_fence.node_id
            || self.dirty_count.load(Ordering::Acquire) != 0
            || self.inflight_persist_ops.load(Ordering::Acquire) != 0
        {
            return false;
        }
        let new_until = t_send + DEFAULT_LEASE_DURATION;
        let deadline_ms = self.instant_to_floor_ms(new_until);
        self.valid_until_ms.fetch_max(deadline_ms, Ordering::Release);
        true
    }

    #[inline]
    pub(crate) fn set_primary_lease_meta(&self, epoch: u64, fence: Ballot, active: bool) {
        if active && epoch > 0 && !fence.is_zero() {
            let prev_round = self.primary_fence_round.load(Ordering::Relaxed);
            let prev_node = self.primary_fence_node.load(Ordering::Relaxed);
            if prev_round != fence.round || prev_node != fence.node_id {
                self.contiguous_committed_seq.store(0, Ordering::Release);
            }
            self.primary_epoch.store(epoch, Ordering::Release);
            self.primary_fence_round.store(fence.round, Ordering::Release);
            self.primary_fence_node.store(fence.node_id, Ordering::Release);
            self.primary_lease_active.store(true, Ordering::Release);
        } else {
            self.contiguous_committed_seq.store(0, Ordering::Release);
            self.primary_lease_active.store(false, Ordering::Release);
        }
    }

    #[inline]
    pub(crate) fn set_contiguous_committed_seq(&self, seq: u64) {
        self.contiguous_committed_seq.store(seq, Ordering::Release);
    }

    #[inline]
    pub(crate) fn is_slot_already_committed(&self, fence: Ballot, seq: u64) -> bool {
        if seq == 0 || fence.is_zero() || !self.primary_lease_active.load(Ordering::Acquire) {
            return false;
        }
        let round = self.primary_fence_round.load(Ordering::Acquire);
        let node = self.primary_fence_node.load(Ordering::Acquire);
        if round != fence.round || node != fence.node_id {
            return false;
        }
        let committed = self.contiguous_committed_seq.load(Ordering::Acquire);
        seq <= committed
            && self.primary_lease_active.load(Ordering::Acquire)
            && self.primary_fence_round.load(Ordering::Acquire) == fence.round
            && self.primary_fence_node.load(Ordering::Acquire) == fence.node_id
    }

    #[inline]
    pub(crate) fn primary_renew_candidate(&self) -> Option<(u64, Ballot, u64)> {
        if !self.primary_lease_active.load(Ordering::Acquire) {
            return None;
        }
        let epoch = self.primary_epoch.load(Ordering::Acquire);
        let round = self.primary_fence_round.load(Ordering::Acquire);
        let node_id = self.primary_fence_node.load(Ordering::Acquire);
        if epoch == 0 || (round == 0 && node_id == 0) {
            return None;
        }
        let hlc = self.hlc_floor_ms.load(Ordering::Acquire);
        Some((epoch, Ballot { round, node_id }, hlc))
    }

    #[inline]
    pub(crate) fn advance_guard_until(&self, deadline: Instant) {
        let dur = deadline.saturating_duration_since(self.origin);
        let ceil_ms = ceil_duration_ms(dur);
        self.primary_guard_until_ms.fetch_max(ceil_ms, Ordering::Release);
    }

    #[inline]
    pub(crate) fn guard_until(&self) -> Option<Instant> {
        let ms = self.primary_guard_until_ms.load(Ordering::Acquire);
        if ms == 0 {
            None
        } else {
            Some(self.origin + Duration::from_millis(ms))
        }
    }

    #[inline]
    fn monotonic_now_ms(&self) -> u64 {
        self.origin.elapsed().as_millis().min(u64::MAX as u128) as u64
    }

    #[inline]
    fn instant_to_floor_ms(&self, deadline: Instant) -> u64 {
        deadline
            .saturating_duration_since(self.origin)
            .as_millis()
            .min(u64::MAX as u128) as u64
    }

    pub(crate) fn begin_persist(self: &Arc<Self>) -> FastViewPersistGuard {
        self.inflight_persist_ops.fetch_add(1, Ordering::AcqRel);
        FastViewPersistGuard {
            view: Arc::clone(self),
            released: false,
        }
    }

    #[inline]
    pub(crate) fn invalidate(&self) {
        self.mirrored_in_reconfig.store(true, Ordering::Release);
        self.primary_lease_active.store(false, Ordering::Release);
        self.contiguous_committed_seq.store(0, Ordering::Release);
        self.eligible.store(false, Ordering::Release);
        self.valid_until_ms.store(0, Ordering::Release);
        std::sync::atomic::fence(Ordering::SeqCst);
    }

    /// Attach `data` to this fast view so reads share the single `Arc<RwLock<ShardData>>`
    /// allocation and mutations bump `self.seq` odd/even. Does not set `has_snapshot = true`;
    /// only `publish_from_actor` publishes snapshot readiness.
    fn attach_data(&self, data: &mut SharedShardData) {
        let mut guard = self.data.write().unwrap_or_else(|e| e.into_inner());
        let _seq_guard = SeqlockWriteGuard::enter(&self.seq);
        data.seqlock = Some(Arc::clone(&self.seq));
        *guard = Some(Arc::clone(&data.inner));
    }

    pub(crate) fn reset_and_clear(&self) {
        let mut guard = self.data.write().unwrap_or_else(|e| e.into_inner());
        {
            let _seq_guard = SeqlockWriteGuard::enter(&self.seq);
            self.mirrored_in_reconfig.store(true, Ordering::Release);
            self.mirrored_epoch.store(0, Ordering::Release);
            self.mirrored_promised_round.store(0, Ordering::Release);
            self.mirrored_promised_node.store(0, Ordering::Release);
            self.primary_lease_active.store(false, Ordering::Release);
            self.contiguous_committed_seq.store(0, Ordering::Release);
            self.eligible.store(false, Ordering::Release);
            self.valid_until_ms.store(0, Ordering::Release);
            self.epoch.store(0, Ordering::Release);
            self.dirty_count.store(0, Ordering::Release);
            self.hlc_floor_ms.store(0, Ordering::Release);
            self.synced_data_rev.store(0, Ordering::Release);
            self.has_snapshot.store(false, Ordering::Release);
            *guard = None;
        }
        std::sync::atomic::fence(Ordering::SeqCst);
    }

    #[inline]
    pub(crate) fn is_fast_ready(&self) -> bool {
        self.eligible.load(Ordering::Acquire) && self.has_snapshot.load(Ordering::Acquire)
    }

    fn ensure_shared_attached(&self, state: &ShardDurableState) {
        let needs_attach = self
            .data
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .is_none_or(|arc| !Arc::ptr_eq(arc, &state.data.inner));
        if needs_attach {
            let mut guard = self.data.write().unwrap_or_else(|e| e.into_inner());
            let _seq_guard = SeqlockWriteGuard::enter(&self.seq);
            *guard = Some(Arc::clone(&state.data.inner));
        }
        self.synced_data_rev.store(state.data_rev, Ordering::Release);
        self.has_snapshot.store(true, Ordering::Release);
    }

    pub(crate) fn publish_from_actor(
        &self,
        epoch: u64,
        valid_until: Option<Instant>,
        dirty_count: u64,
        hlc_floor_ms: u64,
        eligible: bool,
        state: &ShardDurableState,
        _force_full: bool,
        _updated_key: Option<&[u8]>,
    ) {
        self.hlc_floor_ms.fetch_max(hlc_floor_ms, Ordering::Release);
        if !eligible {
            self.eligible.store(false, Ordering::Release);
            self.valid_until_ms.store(0, Ordering::Release);
            self.dirty_count.store(dirty_count, Ordering::Release);
            self.epoch.store(epoch, Ordering::Release);
            if self.local_one_enabled.load(Ordering::Acquire) {
                self.ensure_shared_attached(state);
            }
            return;
        }
        let Some(deadline) = valid_until else {
            self.eligible.store(false, Ordering::Release);
            self.valid_until_ms.store(0, Ordering::Release);
            self.dirty_count.store(dirty_count, Ordering::Release);
            self.epoch.store(epoch, Ordering::Release);
            if self.local_one_enabled.load(Ordering::Acquire) {
                self.ensure_shared_attached(state);
            }
            return;
        };
        let deadline_ms = self.instant_to_floor_ms(deadline);
        if self.monotonic_now_ms() >= deadline_ms {
            self.eligible.store(false, Ordering::Release);
            self.valid_until_ms.store(0, Ordering::Release);
            self.dirty_count.store(dirty_count, Ordering::Release);
            self.epoch.store(epoch, Ordering::Release);
            if self.local_one_enabled.load(Ordering::Acquire) {
                self.ensure_shared_attached(state);
            }
            return;
        }

        // Wait-free fast path for pure lease renewals.
        if self.eligible.load(Ordering::Acquire)
            && self.has_snapshot.load(Ordering::Acquire)
            && self.synced_data_rev.load(Ordering::Acquire) == state.data_rev
            && self.epoch.load(Ordering::Acquire) == epoch
        {
            self.dirty_count.store(dirty_count, Ordering::Release);
            self.valid_until_ms.fetch_max(deadline_ms, Ordering::Release);
            return;
        }

        self.ensure_shared_attached(state);
        self.epoch.store(epoch, Ordering::Release);
        self.dirty_count.store(dirty_count, Ordering::Release);
        self.valid_until_ms.store(deadline_ms, Ordering::Release);
        self.eligible.store(true, Ordering::Release);
    }

    /// Execute a linearizable read directly in memory if the lease, epoch,
    /// clean-shard fence, and seqlock post-check all pass strictly.
    pub fn try_read(
        &self,
        expected_epoch: u64,
        clock: &dyn Clock,
        op: &DataCommand,
    ) -> Option<Result<DataResponse, DataError>> {
        if !op.is_read_only() {
            return None;
        }
        if !self.eligible.load(Ordering::Acquire) {
            return None;
        }
        let s1 = self.seq.load(Ordering::Acquire);
        if s1 & 1 != 0 {
            return None;
        }
        if self.epoch.load(Ordering::Acquire) != expected_epoch {
            return None;
        }
        if self.dirty_count.load(Ordering::Acquire) != 0 {
            return None;
        }
        if self.inflight_persist_ops.load(Ordering::Acquire) != 0 {
            return None;
        }
        let now_ms = self.monotonic_now_ms();
        if now_ms >= self.valid_until_ms.load(Ordering::Acquire) {
            return None;
        }
        let outer = self.data.try_read().ok()?;
        let arc = outer.as_ref()?;
        let data = arc.try_read().ok()?;
        if self.seq.load(Ordering::Acquire) != s1
            || !self.eligible.load(Ordering::Acquire)
            || self.epoch.load(Ordering::Acquire) != expected_epoch
            || self.dirty_count.load(Ordering::Acquire) != 0
            || self.inflight_persist_ops.load(Ordering::Acquire) != 0
            || now_ms >= self.valid_until_ms.load(Ordering::Acquire)
        {
            return None;
        }
        let ts_ms = clock
            .now_ms()
            .max(data.logical_clock_ms)
            .max(self.hlc_floor_ms.load(Ordering::Acquire));
        let outcome = data.read_at(ts_ms, op);
        drop(data);
        drop(outer);
        if self.seq.load(Ordering::Acquire) != s1
            || !self.eligible.load(Ordering::Acquire)
            || self.epoch.load(Ordering::Acquire) != expected_epoch
            || self.dirty_count.load(Ordering::Acquire) != 0
            || self.inflight_persist_ops.load(Ordering::Acquire) != 0
            || self.monotonic_now_ms() >= self.valid_until_ms.load(Ordering::Acquire)
        {
            return None;
        }
        Some(outcome)
    }

    /// Execute a `ReadConsistency::LocalOne` read directly from the mirrored
    /// snapshot without checking Bodega lease deadlines (seqlock & TTL enforced).
    pub fn try_read_local_one(
        &self,
        clock: &dyn Clock,
        op: &DataCommand,
    ) -> Option<Result<DataResponse, DataError>> {
        if !op.is_read_only() || !self.has_snapshot.load(Ordering::Acquire) {
            return None;
        }
        let s1 = self.seq.load(Ordering::Acquire);
        if s1 & 1 != 0 {
            return None;
        }
        let outer = self.data.try_read().ok()?;
        let arc = outer.as_ref()?;
        let data = arc.try_read().ok()?;
        if self.seq.load(Ordering::Acquire) != s1 || !self.has_snapshot.load(Ordering::Acquire) {
            return None;
        }
        let ts_ms = clock
            .now_ms()
            .max(data.logical_clock_ms)
            .max(self.hlc_floor_ms.load(Ordering::Acquire));
        let outcome = data.read_at(ts_ms, op);
        drop(data);
        drop(outer);
        if self.seq.load(Ordering::Acquire) != s1 || !self.has_snapshot.load(Ordering::Acquire) {
            return None;
        }
        Some(outcome)
    }

    /// Execute a 0-RTT Bodega-leased linearizable range scan strictly when the
    /// shard view is eligible, clean, non-persisting, seqlock-even, and inside
    /// its monotonic lease window both before and after reading.
    /// Callers MUST verify `ReadLeaseScope::SameRegion` before invoking.
    pub fn try_scan(
        &self,
        expected_epoch: u64,
        clock: &dyn Clock,
        query: &ShardScanQuery,
        limits: CodecLimitsV2,
    ) -> Option<Result<ShardScanPage, CodecError>> {
        if !self.eligible.load(Ordering::Acquire) {
            return None;
        }
        let s1 = self.seq.load(Ordering::Acquire);
        if s1 & 1 != 0
            || self.epoch.load(Ordering::Acquire) != expected_epoch
            || self.dirty_count.load(Ordering::Acquire) != 0
            || self.inflight_persist_ops.load(Ordering::Acquire) != 0
        {
            return None;
        }
        let now_ms = self.monotonic_now_ms();
        if now_ms >= self.valid_until_ms.load(Ordering::Acquire) {
            return None;
        }
        let outer = self.data.try_read().ok()?;
        let arc = outer.as_ref()?;
        let data = arc.try_read().ok()?;
        if self.seq.load(Ordering::Acquire) != s1
            || !self.eligible.load(Ordering::Acquire)
            || self.epoch.load(Ordering::Acquire) != expected_epoch
            || self.dirty_count.load(Ordering::Acquire) != 0
            || self.inflight_persist_ops.load(Ordering::Acquire) != 0
            || now_ms >= self.valid_until_ms.load(Ordering::Acquire)
        {
            return None;
        }
        let ts_ms = clock
            .now_ms()
            .max(data.logical_clock_ms)
            .max(self.hlc_floor_ms.load(Ordering::Acquire));
        let outcome = scan_shard_data_at(&data, ts_ms, query, limits);
        drop(data);
        drop(outer);
        if self.seq.load(Ordering::Acquire) != s1
            || !self.eligible.load(Ordering::Acquire)
            || self.epoch.load(Ordering::Acquire) != expected_epoch
            || self.dirty_count.load(Ordering::Acquire) != 0
            || self.inflight_persist_ops.load(Ordering::Acquire) != 0
            || self.monotonic_now_ms() >= self.valid_until_ms.load(Ordering::Acquire)
        {
            return None;
        }
        Some(outcome)
    }

    /// Execute a `ReadConsistency::LocalOne` range scan directly from the
    /// mirrored snapshot, skipping Bodega lease deadline checks while retaining
    /// `has_snapshot`, even/matching seqlock safety, and TTL filtering.
    pub fn try_scan_local_one(
        &self,
        clock: &dyn Clock,
        query: &ShardScanQuery,
        limits: CodecLimitsV2,
    ) -> Option<Result<ShardScanPage, CodecError>> {
        if !self.has_snapshot.load(Ordering::Acquire) {
            return None;
        }
        let s1 = self.seq.load(Ordering::Acquire);
        if s1 & 1 != 0 {
            return None;
        }
        let outer = self.data.try_read().ok()?;
        let arc = outer.as_ref()?;
        let data = arc.try_read().ok()?;
        if self.seq.load(Ordering::Acquire) != s1 || !self.has_snapshot.load(Ordering::Acquire) {
            return None;
        }
        let ts_ms = clock
            .now_ms()
            .max(data.logical_clock_ms)
            .max(self.hlc_floor_ms.load(Ordering::Acquire));
        let outcome = scan_shard_data_at(&data, ts_ms, query, limits);
        drop(data);
        drop(outer);
        if self.seq.load(Ordering::Acquire) != s1 || !self.has_snapshot.load(Ordering::Acquire) {
            return None;
        }
        Some(outcome)
    }

    /// Zero-allocation linearizable Bytes GET directly into `out` (appending).
    /// Returns `Some(true)` if live bytes appended, `Some(false)` if missing/expired,
    /// or `None` to fall back cleanly (lease invalid, dirty, WrongType, or contention).
    #[inline]
    pub fn try_read_bytes_into(
        &self,
        expected_epoch: u64,
        clock: &dyn Clock,
        key: &[u8],
        out: &mut Vec<u8>,
    ) -> Option<bool> {
        if !self.eligible.load(Ordering::Acquire) {
            return None;
        }
        let s1 = self.seq.load(Ordering::Acquire);
        if s1 & 1 != 0
            || self.epoch.load(Ordering::Acquire) != expected_epoch
            || self.dirty_count.load(Ordering::Acquire) != 0
            || self.inflight_persist_ops.load(Ordering::Acquire) != 0
        {
            return None;
        }
        let outer = self.data.try_read().ok()?;
        let arc = outer.as_ref()?;
        let data = arc.try_read().ok()?;
        let start_len = out.len();
        let found = match data.entries.get(key) {
            None => false,
            Some(record) => {
                if record.expires_at_ms.is_some() {
                    let ts_ms = clock
                        .now_ms()
                        .max(data.logical_clock_ms)
                        .max(self.hlc_floor_ms.load(Ordering::Acquire));
                    if record.is_expired(ts_ms) {
                        false
                    } else {
                        match &record.value {
                            crate::data_model::DataValue::Bytes(bytes) => {
                                out.extend_from_slice(bytes);
                                true
                            }
                            _ => return None,
                        }
                    }
                } else {
                    match &record.value {
                        crate::data_model::DataValue::Bytes(bytes) => {
                            out.extend_from_slice(bytes);
                            true
                        }
                        _ => return None,
                    }
                }
            }
        };
        drop(data);
        drop(outer);
        // Single post-read monotonic check: by monotonicity, if now < valid_until_ms
        // strictly after copying bytes, the read occurred strictly inside the lease.
        if self.seq.load(Ordering::Acquire) != s1
            || !self.eligible.load(Ordering::Acquire)
            || self.epoch.load(Ordering::Acquire) != expected_epoch
            || self.dirty_count.load(Ordering::Acquire) != 0
            || self.inflight_persist_ops.load(Ordering::Acquire) != 0
            || self.monotonic_now_ms() >= self.valid_until_ms.load(Ordering::Acquire)
        {
            out.truncate(start_len);
            return None;
        }
        Some(found)
    }

    /// Zero-allocation `ReadConsistency::LocalOne` Bytes GET directly into `out`,
    /// omitting Bodega lease validity deadlines while preserving seqlock safety
    /// and TTL expiry checks.
    #[inline]
    pub fn try_read_local_one_bytes_into(
        &self,
        clock: &dyn Clock,
        key: &[u8],
        out: &mut Vec<u8>,
    ) -> Option<bool> {
        if !self.has_snapshot.load(Ordering::Acquire) {
            return None;
        }
        let s1 = self.seq.load(Ordering::Acquire);
        if s1 & 1 != 0 {
            return None;
        }
        let outer = self.data.try_read().ok()?;
        let arc = outer.as_ref()?;
        let data = arc.try_read().ok()?;
        let start_len = out.len();
        let found = match data.entries.get(key) {
            None => false,
            Some(record) => {
                if record.expires_at_ms.is_some() {
                    let ts_ms = clock
                        .now_ms()
                        .max(data.logical_clock_ms)
                        .max(self.hlc_floor_ms.load(Ordering::Acquire));
                    if record.is_expired(ts_ms) {
                        false
                    } else {
                        match &record.value {
                            crate::data_model::DataValue::Bytes(bytes) => {
                                out.extend_from_slice(bytes);
                                true
                            }
                            _ => return None,
                        }
                    }
                } else {
                    match &record.value {
                        crate::data_model::DataValue::Bytes(bytes) => {
                            out.extend_from_slice(bytes);
                            true
                        }
                        _ => return None,
                    }
                }
            }
        };
        drop(data);
        drop(outer);
        if self.seq.load(Ordering::Acquire) != s1 || !self.has_snapshot.load(Ordering::Acquire) {
            out.truncate(start_len);
            return None;
        }
        Some(found)
    }

    pub fn snapshot_fence_state(&self) -> (u64, u64, u64, bool) {
        (
            self.epoch.load(Ordering::Acquire),
            self.valid_until_ms.load(Ordering::Acquire),
            self.dirty_count.load(Ordering::Acquire)
                .saturating_add(self.inflight_persist_ops.load(Ordering::Acquire)),
            self.eligible.load(Ordering::Acquire),
        )
    }
}

/// RAII guard keeping `inflight_persist_ops > 0` across async `Effect::persist`.
pub(crate) struct FastViewPersistGuard {
    view: Arc<ShardReadFastView>,
    released: bool,
}

impl FastViewPersistGuard {
    pub(crate) fn release(mut self) {
        if !self.released {
            self.released = true;
            self.view
                .inflight_persist_ops
                .fetch_sub(1, Ordering::Release);
        }
    }
}

impl Drop for FastViewPersistGuard {
    fn drop(&mut self) {
        if !self.released {
            self.released = true;
            self.view
                .inflight_persist_ops
                .fetch_sub(1, Ordering::Release);
        }
    }
}

/// Allocate the heap-backed per-shard [`ShardReadFastView`] table.
pub fn allocate_shard_read_views() -> Arc<[Arc<ShardReadFastView>]> {
    let mut views = Vec::with_capacity(crate::storage::LOGICAL_SHARD_COUNT as usize);
    for _ in 0..crate::storage::LOGICAL_SHARD_COUNT {
        views.push(Arc::new(ShardReadFastView::new()));
    }
    views.into()
}

/// Per-shard direct `ActorRef` cache bypassing `tellus::Host` strictly when
/// shard idle passivation is disabled (`P1-1`), with transparent fallback to
/// `Host` on `None` or `AskError::ActorTerminated`.
pub type DirectShardTable = Arc<[RwLock<Option<ActorRef<Hosted<ShardReplicaCommand>>>>]>;

/// Allocate an empty [`DirectShardTable`] covering all `LOGICAL_SHARD_COUNT` shards.
pub fn allocate_direct_shard_table() -> DirectShardTable {
    let mut slots = Vec::with_capacity(crate::storage::LOGICAL_SHARD_COUNT as usize);
    for _ in 0..crate::storage::LOGICAL_SHARD_COUNT {
        slots.push(RwLock::new(None));
    }
    slots.into()
}

/// Look up a cached direct shard actor reference (`None` when passivation is enabled
/// or the shard has not been spawned by `Host` yet).
#[inline]
pub fn lookup_direct_shard(
    table: Option<&DirectShardTable>,
    shard_id: u16,
) -> Option<ActorRef<Hosted<ShardReplicaCommand>>> {
    let slot = table?.get(shard_id as usize)?;
    slot.read().unwrap_or_else(|e| e.into_inner()).clone()
}

/// Deliver a fire-and-forget `ShardReplicaCommand` directly to `DirectShardTable`
/// when available, transparently falling back to `Host` otherwise (`P1-1`).
#[inline]
pub fn tell_shard_direct_or_host(
    direct_shards: Option<&DirectShardTable>,
    host: &ActorRef<HostEnvelope<u16, ShardReplicaCommand>>,
    shard_id: u16,
    message: ShardReplicaCommand,
) {
    if let Some(shard_ref) = lookup_direct_shard(direct_shards, shard_id) {
        shard_ref.tell(Hosted::Message(message));
    } else {
        host.tell(HostEnvelope {
            key: shard_id,
            message,
        });
    }
}

/// Ask a shard actor directly via `DirectShardTable` when available, clearing stale
/// entries and falling back transparently to `Host` on `None` or `AskError::ActorTerminated` (`P1-1`).
pub async fn ask_shard_direct_or_host<R, F>(
    direct_shards: Option<&DirectShardTable>,
    host: &ActorRef<HostEnvelope<u16, ShardReplicaCommand>>,
    shard_id: u16,
    timeout: Duration,
    mut build: F,
) -> Result<R, AskError>
where
    R: Send + 'static,
    F: FnMut(ReplyTo<R>) -> ShardReplicaCommand,
{
    if let Some(shard_ref) = lookup_direct_shard(direct_shards, shard_id) {
        match shard_ref
            .ask(timeout, |reply_to| Hosted::Message(build(reply_to)))
            .await
        {
            Ok(reply) => return Ok(reply),
            Err(AskError::ActorTerminated) => {
                if let Some(slot) = direct_shards.and_then(|t| t.get(shard_id as usize)) {
                    *slot.write().unwrap_or_else(|e| e.into_inner()) = None;
                }
                // Fall through to Host to respawn cleanly.
            }
            Err(other) => return Err(other),
        }
    }
    host.ask(timeout, |reply_to| HostEnvelope {
        key: shard_id,
        message: build(reply_to),
    })
    .await
}

/// RAII token for zero-spawn plain `SET` completions. Guarantees that even if
/// the owning shard actor restarts or drops a write without answering, the
/// connection loop receives `ClosedOrUnavailable` so `fast_async_inflight` and
/// `active_ids` never leak.
pub struct FastSetReplyToken {
    request_id: u64,
    tx: Option<tokio::sync::mpsc::UnboundedSender<AsyncV2FastSetCompletion>>,
}

impl FastSetReplyToken {
    #[inline]
    pub fn new(
        request_id: u64,
        tx: tokio::sync::mpsc::UnboundedSender<AsyncV2FastSetCompletion>,
    ) -> Self {
        Self {
            request_id,
            tx: Some(tx),
        }
    }

    #[inline]
    pub fn send_outcome(mut self, outcome: FastSetOutcome) {
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(AsyncV2FastSetCompletion {
                request_id: self.request_id,
                outcome,
            });
        }
    }
}

impl Drop for FastSetReplyToken {
    fn drop(&mut self) {
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(AsyncV2FastSetCompletion {
                request_id: self.request_id,
                outcome: FastSetOutcome::Response(HandlerResponseV2::empty(
                    Status::ClosedOrUnavailable,
                )),
            });
        }
    }
}

/// Reply sink for primary linearizable writes supporting `tellus::ReplyTo`
/// (forwarded `CoordinateCommand`), `tokio::sync::oneshot::Sender` (direct
/// gateway `PrimaryWriteCoalescer`), and zero-spawn [`FastSetReplyToken`]
/// (plain V2 `SET` pipelining).
pub enum PrimaryWriteReply {
    Actor(ReplyTo<ClusterWireReply>),
    Oneshot(tokio::sync::oneshot::Sender<ClusterWireReply>),
    FastSet(FastSetReplyToken),
}

impl PrimaryWriteReply {
    #[inline]
    pub fn reply(self, msg: ClusterWireReply) {
        match self {
            Self::Actor(r) => r.reply(msg),
            Self::Oneshot(tx) => {
                let _ = tx.send(msg);
            }
            Self::FastSet(tok) => {
                use crate::cluster::actor::messages::ShardOutcome;
                use crate::data_model::MutationResult;
                let outcome = match msg.into_shard_outcome() {
                    ShardOutcome::Applied(Ok(DataResponse::Mutation(MutationResult {
                        applied: true,
                        version,
                        prev_value: None,
                    }))) => FastSetOutcome::OkVersion(version),
                    ShardOutcome::Applied(Ok(data)) => {
                        FastSetOutcome::Response(HandlerResponseV2::ok_data(data))
                    }
                    ShardOutcome::Applied(Err(err)) => {
                        FastSetOutcome::Response(HandlerResponseV2::domain_error(err))
                    }
                    ShardOutcome::Redirect(r) => {
                        FastSetOutcome::Response(HandlerResponseV2::redirect(r))
                    }
                    ShardOutcome::Overloaded => {
                        FastSetOutcome::Response(HandlerResponseV2::empty(Status::Overloaded))
                    }
                    ShardOutcome::WrongShard => {
                        FastSetOutcome::Response(HandlerResponseV2::empty(Status::WrongShard))
                    }
                    ShardOutcome::QuorumTimeout | ShardOutcome::Unavailable => {
                        FastSetOutcome::Response(HandlerResponseV2::empty(
                            Status::ClosedOrUnavailable,
                        ))
                    }
                    ShardOutcome::InternalError(_) => {
                        FastSetOutcome::Response(HandlerResponseV2::empty(Status::InternalError))
                    }
                };
                tok.send_outcome(outcome);
            }
        }
    }

    #[inline]
    pub fn reply_data_result(self, result: Result<DataResponse, DataError>) {
        use crate::data_model::MutationResult;
        match self {
            Self::FastSet(tok) => {
                let outcome = match result {
                    Ok(DataResponse::Mutation(MutationResult {
                        applied: true,
                        version,
                        prev_value: None,
                    })) => FastSetOutcome::OkVersion(version),
                    Ok(data) => FastSetOutcome::Response(HandlerResponseV2::ok_data(data)),
                    Err(err) => FastSetOutcome::Response(HandlerResponseV2::domain_error(err)),
                };
                tok.send_outcome(outcome);
            }
            other => other.reply(ClusterWireReply::from_data_result(&result)),
        }
    }
}

/// Reply sink for batched backup slot accepts supporting `tellus::ReplyTo`
/// (QUIC `ClusterNodeActor`), `tokio::sync::oneshot::Sender`, and zero-task
/// `DirectTcp` streaming straight into `StrongReplHub`'s TCP writer.
pub enum BatchAcceptReply {
    Actor(ReplyTo<BatchSlotAcceptReplyWire>),
    Oneshot(tokio::sync::oneshot::Sender<BatchSlotAcceptReplyWire>),
    DirectTcp {
        reply_tx: tokio::sync::mpsc::UnboundedSender<Vec<u8>>,
        rpc_pairs: Vec<((Ballot, u64), u64)>,
    },
}

impl BatchAcceptReply {
    #[inline]
    pub fn reply(self, msg: BatchSlotAcceptReplyWire) {
        match self {
            Self::Actor(r) => r.reply(msg),
            Self::Oneshot(tx) => {
                let _ = tx.send(msg);
            }
            Self::DirectTcp {
                reply_tx,
                rpc_pairs,
            } => {
                let mut tagged = Vec::with_capacity(msg.replies.len());
                for r in msg.replies {
                    if let Some(&(_, rpc_seq)) =
                        rpc_pairs.iter().find(|&&((f, s), _)| f == r.fence && s == r.seq)
                    {
                        tagged.push((rpc_seq, r));
                    }
                }
                if !tagged.is_empty() {
                    let _ = reply_tx.send(encode_strong_accept_replies(&tagged));
                }
            }
        }
    }
}

/// Single linearizable write item submitted into [`PrimaryWriteCoalescer`] and
/// executed inside [`ShardReplicaCommand::CoordinateLinearizableBatch`].
pub struct PrimaryWriteBatchItem {
    pub epoch: u64,
    pub token: Option<IdempotencyToken>,
    pub op: DataCommand,
    pub siblings: Arc<[SiblingReplica]>,
    pub replication: ReplicationConfig,
    pub deadline: Instant,
    pub reply_to: PrimaryWriteReply,
}

struct ShardWriteCoalesceQueue {
    in_flight: bool,
    pending: Vec<PrimaryWriteBatchItem>,
}

impl Default for ShardWriteCoalesceQueue {
    fn default() -> Self {
        Self {
            in_flight: false,
            pending: Vec::new(),
        }
    }
}

/// Lock-free-across-shards write coalescer batching concurrent primary linearizable
/// writes targeting the same shard into one `Effect::persist_all` (`P1-3`).
///
/// Uncontended shards dispatch immediately with zero added latency (`in_flight` transitions
/// `false -> true`); concurrent arrivals while the shard's persist is in-flight accumulate
/// and flush atomically when [`CoalescerBatchPermit`] drops.
pub struct PrimaryWriteCoalescer {
    queues: Box<[Mutex<ShardWriteCoalesceQueue>]>,
}

impl PrimaryWriteCoalescer {
    pub fn new() -> Arc<Self> {
        let mut queues = Vec::with_capacity(crate::storage::LOGICAL_SHARD_COUNT as usize);
        for _ in 0..crate::storage::LOGICAL_SHARD_COUNT {
            queues.push(Mutex::new(ShardWriteCoalesceQueue::default()));
        }
        Arc::new(Self {
            queues: queues.into_boxed_slice(),
        })
    }

    pub fn submit(
        self: &Arc<Self>,
        shard_id: u16,
        item: PrimaryWriteBatchItem,
        direct_shards: Option<DirectShardTable>,
        host: ActorRef<HostEnvelope<u16, ShardReplicaCommand>>,
    ) {
        let dispatch_now = {
            let mut q = self.queues[shard_id as usize]
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if q.in_flight {
                q.pending.push(item);
                None
            } else {
                q.in_flight = true;
                Some(vec![item])
            }
        };
        if let Some(items) = dispatch_now {
            let permit = CoalescerBatchPermit {
                coalescer: self.clone(),
                shard_id,
                direct_shards: direct_shards.clone(),
                host: host.clone(),
            };
            tell_shard_direct_or_host(
                direct_shards.as_ref(),
                &host,
                shard_id,
                ShardReplicaCommand::CoordinateLinearizableBatch {
                    items,
                    permit: Some(permit),
                },
            );
        }
    }
}

/// RAII permit guaranteeing atomic `in_flight = false` reset or next-batch drain
/// under the per-shard queue mutex even on actor restart/drop (`P1-3`).
pub struct CoalescerBatchPermit {
    coalescer: Arc<PrimaryWriteCoalescer>,
    shard_id: u16,
    direct_shards: Option<DirectShardTable>,
    host: ActorRef<HostEnvelope<u16, ShardReplicaCommand>>,
}

impl Drop for CoalescerBatchPermit {
    fn drop(&mut self) {
        let next_batch = {
            let mut q = self.coalescer.queues[self.shard_id as usize]
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if q.pending.is_empty() {
                q.in_flight = false;
                None
            } else {
                // Keep in_flight = true and drain the accumulated batch.
                let take_n = q.pending.len().min(64);
                let items: Vec<PrimaryWriteBatchItem> = q.pending.drain(..take_n).collect();
                Some(items)
            }
        };
        if let Some(items) = next_batch {
            let next_permit = CoalescerBatchPermit {
                coalescer: self.coalescer.clone(),
                shard_id: self.shard_id,
                direct_shards: self.direct_shards.clone(),
                host: self.host.clone(),
            };
            tell_shard_direct_or_host(
                self.direct_shards.as_ref(),
                &self.host,
                self.shard_id,
                ShardReplicaCommand::CoordinateLinearizableBatch {
                    items,
                    permit: Some(next_permit),
                },
            );
        }
    }
}

/// Descriptor of a sibling replica node hosting the same shard, ordered by
/// [`LocalityTier`](super::sharding::LocalityTier) (`SameZone` < `SameRegion` < `RemoteRegion`).
#[derive(Clone)]
pub struct SiblingReplica {
    pub node_id: ClusterNodeId,
    pub same_region: bool,
    pub node_ref: ActorRef<ClusterWireMessage>,
}

/// Single linearizable slot accept item routed inside a per-shard batch (Spec 0023 Wave 2).
#[derive(Clone)]
pub struct LinearizableSlotAcceptItem {
    pub epoch: u64,
    pub fence: Ballot,
    pub seq: u64,
    pub key: Vec<u8>,
    pub as_of_ts_ms: u64,
    pub state_stamp: ReplicaStamp,
    pub state_value: Option<CommittedKeyState>,
    pub state_bincode: Vec<u8>,
}

/// Single linearizable slot commit item routed inside a per-shard batch (Spec 0023 Wave 2–5).
pub struct LinearizableSlotCommitItem {
    pub epoch: u64,
    pub fence: Ballot,
    pub seq: u64,
    pub key: Vec<u8>,
    pub state_value: Option<CommittedKeyState>,
    pub state_bincode: Vec<u8>,
    pub granted_lease_ms: u64,
}

/// Local message delivered to a [`ShardReplicaActor`] through `tellus::Host`.
pub enum ShardReplicaCommand {
    /// Coordinate a read or write command on this shard replica.
    Coordinate {
        epoch: u64,
        token: Option<IdempotencyToken>,
        op: DataCommand,
        is_primary: bool,
        primary_peer: Option<SiblingReplica>,
        siblings: Vec<SiblingReplica>,
        local_region_replicas: usize,
        replication: ReplicationConfig,
        reply_to: ReplyTo<ClusterWireReply>,
    },
    /// Coordinate a coalesced batch of primary linearizable writes on this shard
    /// in a single `Effect::persist_all` (Spec 0023 Wave 3, `P1-3`).
    CoordinateLinearizableBatch {
        items: Vec<PrimaryWriteBatchItem>,
        permit: Option<CoalescerBatchPermit>,
    },
    /// Merge a single key LWW entry (or tombstone when `None`) received from a sibling.
    ApplyReplicaSync {
        epoch: u64,
        stamp: ReplicaStamp,
        key: Vec<u8>,
        record: Option<EntryRecord>,
        ack_to: Option<ReplyTo<ReplicaAckWire>>,
    },
    /// Answer a sibling coordinator's LWW quorum read request for `key`.
    ReadEntry {
        key: Vec<u8>,
        as_of_ts_ms: u64,
        reply_to: ReplyTo<ReplicaEntryReadWire>,
    },
    /// Handle an incoming primary epoch-fence request.
    HandleShardFenceReq {
        epoch: u64,
        fence: Ballot,
        as_of_ts_ms: u64,
        reply_to: ReplyTo<ShardFenceReplyWire>,
    },
    /// Handle an incoming primary monotonic lease renewal.
    HandlePrimaryLeaseRenew {
        epoch: u64,
        fence: Ballot,
        as_of_ts_ms: u64,
        reply_to: ReplyTo<LeaseRenewReplyWire>,
    },
    /// Handle an incoming 1-RTT linearizable write slot accept from the primary.
    HandleLinearizableSlotAccept {
        epoch: u64,
        fence: Ballot,
        seq: u64,
        key: Vec<u8>,
        as_of_ts_ms: u64,
        state_value: CommittedKeyState,
        state_bincode: Vec<u8>,
        reply_to: ReplyTo<SlotAcceptReplyWire>,
    },
    /// Handle a batched group of 1-RTT linearizable write slot accepts for this shard
    /// in a single `Effect::persist_all` (Spec 0023 Wave 2).
    BatchHandleLinearizableSlotAccept {
        entries: Vec<LinearizableSlotAcceptItem>,
        reply_to: BatchAcceptReply,
    },
    /// Handle an incoming linearizable write slot commit from the primary.
    HandleLinearizableSlotCommit {
        epoch: u64,
        fence: Ballot,
        seq: u64,
        key: Vec<u8>,
        state_value: Option<CommittedKeyState>,
        granted_lease_ms: u64,
    },
    /// Handle a batched group of linearizable write slot commits for this shard
    /// in a single `Effect::persist_all` (Spec 0023 Wave 2).
    BatchHandleLinearizableSlotCommit {
        entries: Vec<LinearizableSlotCommitItem>,
    },
    /// Arm the shard deadline timer if inline strong-memory writes added an
    /// earlier inflight deadline (Spec 0023 Wave 7).
    ArmDeadlineIfNeeded,
    /// Handle a 1-RTT fallback linearizable read / lease grant request on the primary.
    HandlePrimaryReadAndLease {
        epoch: u64,
        from_node_id: ClusterNodeId,
        want_roster_lease: bool,
        key: Vec<u8>,
        as_of_ts_ms: u64,
        op: DataCommand,
        siblings: Vec<SiblingReplica>,
        replication: ReplicationConfig,
        reply_to: ReplyTo<PrimaryReadLeaseReplyWire>,
    },
    /// Handle a 1-RTT linearizable shard range scan on the fenced primary,
    /// holding while any dirty key overlaps `[effective_start .. effective_end)`.
    HandlePrimaryShardScan {
        epoch: u64,
        as_of_ts_ms: u64,
        query: ShardScanQuery,
        limits: CodecLimitsV2,
        siblings: Vec<SiblingReplica>,
        replication: ReplicationConfig,
        reply_to: ReplyTo<PrimaryShardScanReplyWire>,
    },
    /// Internal callback from a sibling during LWW quorum writes.
    WriteAcked {
        op_seq: u64,
        from_node_id: ClusterNodeId,
        ok: bool,
    },
    /// Internal callback from a sibling during LWW quorum reads.
    ReadResponded {
        read_seq: u64,
        from_node_id: ClusterNodeId,
        stamp: Option<ReplicaStamp>,
        record: Option<EntryRecord>,
    },
    /// Internal callback from a sibling during primary epoch fencing.
    ShardFenceResponded {
        rpc_seq: u64,
        reply: ShardFenceReplyWire,
    },
    /// Internal callback from a sibling sealing a fence recovery snapshot (audit bug #7).
    FenceRecoveryAcked { rpc_seq: u64, ack: ReplicaAckWire },
    /// Internal callback from a sibling during primary lease renewal.
    LeaseRenewResponded {
        rpc_seq: u64,
        reply: LeaseRenewReplyWire,
    },
    /// Coalesced node-level heartbeat lease extension validated strictly per shard
    /// (preserving `primary_fence`, `primary_placement_epoch`, and joint quorum).
    ApplyPrimaryLeaseRenew {
        epoch: u64,
        fence: Ballot,
        t_send: Instant,
        ok_nodes: BTreeSet<ClusterNodeId>,
        rf: usize,
    },
    /// Internal callback from a sibling during 1-RTT linearizable slot accept.
    SlotAcceptResponded {
        seq: u64,
        rpc_seq: u64,
        reply: SlotAcceptReplyWire,
    },
    /// Batched internal callbacks from a sibling during 1-RTT linearizable slot accepts
    /// (Spec 0023 Wave 2).
    BatchSlotAcceptResponded {
        replies: Vec<(u64, u64, SlotAcceptReplyWire)>,
    },
    /// Internal callback from the primary for a backup's `PrimaryReadAndLease`.
    PrimaryReadLeaseResponded {
        rpc_seq: u64,
        reply: PrimaryReadLeaseReplyWire,
    },
    /// Internal self-signal to drain queued primary work, re-arm timers, or honor deferred passivation.
    DrainReadyPrimaryWork,
    /// Timer wake-up sweeping expired deadlines, fence guard waits, and lease holds.
    DeadlineTick,
    /// Export an LWW + linearizable [`ShardReplicaSnapshot`] to `reply_to`.
    ExportSnapshot { reply_to: ReplyTo<ClusterWireReply> },
    /// Export and push an LWW + linearizable [`ShardReplicaSnapshot`] to `target_ref`.
    ExportAndPushSnapshot {
        epoch: u64,
        target_ref: ActorRef<ClusterWireMessage>,
    },
    /// Merge an incoming [`ShardReplicaSnapshot`] commutatively.
    InstallSnapshot {
        epoch: u64,
        snapshot: ShardReplicaSnapshot,
        ack_to: Option<ReplyTo<ReplicaAckWire>>,
    },
    /// Enter `Joint(config_epoch, old_voters, new_voters, learners)` and push
    /// catch-up snapshots to newly added learners.
    BeginReconfig {
        config_epoch: u64,
        old_voters: BTreeSet<ClusterNodeId>,
        new_voters: BTreeSet<ClusterNodeId>,
        learner_refs: Vec<(ClusterNodeId, ActorRef<ClusterWireMessage>)>,
        reply_to: Option<ReplyTo<ReplicaAckWire>>,
    },
    /// Ack from a learner completing snapshot catch-up up to `pushed_seq`.
    LearnerCatchUpAcked {
        config_epoch: u64,
        pushed_seq: u64,
        ack: ReplicaAckWire,
    },
    /// Explicitly advance observed learner catch-up progress (`node_id -> seq`).
    RecordLearnerProgress {
        learner_id: ClusterNodeId,
        caught_up_seq: u64,
    },
    /// Finalize `Joint -> Stable(config_epoch + 1, new_voters)`, failing closed
    /// if any learner has not reached `committed_seq`.
    FinalizeReconfig {
        config_epoch: u64,
        reply_to: Option<ReplyTo<ReplicaAckWire>>,
    },
    /// Step down this replica's active primary role and clear its primary lease.
    StepDownPrimary {
        reply_to: Option<ReplyTo<ReplicaAckWire>>,
    },
    /// Trigger an epoch-fenced primary takeover on this replica (after catch-up
    /// and the monotonic `ceil(L + DELTA)` lease guard).
    TriggerPrimaryFence {
        epoch: u64,
        siblings: Vec<SiblingReplica>,
        rf: usize,
        timeout: Duration,
        reply_to: Option<ReplyTo<ReplicaAckWire>>,
    },
}

struct PendingWriteQuorum {
    needed_sibling_acks: usize,
    seen_nodes: BTreeSet<ClusterNodeId>,
    outcome: Result<DataResponse, DataError>,
    reply_to: ReplyTo<ClusterWireReply>,
    deadline: Instant,
}

struct ReadSample {
    stamp: Option<ReplicaStamp>,
    record: Option<EntryRecord>,
}

struct PendingReadQuorum {
    epoch: u64,
    key: Vec<u8>,
    op: DataCommand,
    as_of_ts_ms: u64,
    needed_total: usize,
    samples: BTreeMap<ClusterNodeId, ReadSample>,
    sibling_refs: BTreeMap<ClusterNodeId, ActorRef<ClusterWireMessage>>,
    reply_to: ReplyTo<ClusterWireReply>,
    deadline: Instant,
}

enum PendingPrimaryAction {
    Write {
        epoch: u64,
        token: Option<IdempotencyToken>,
        op: DataCommand,
        siblings: Arc<[SiblingReplica]>,
        replication: ReplicationConfig,
        deadline: Instant,
        reply_to: PrimaryWriteReply,
    },
    LocalRead {
        epoch: u64,
        op: DataCommand,
        siblings: Vec<SiblingReplica>,
        replication: ReplicationConfig,
        timeout: Duration,
        deadline: Instant,
        reply_to: ReplyTo<ClusterWireReply>,
    },
    RemoteReadLease {
        epoch: u64,
        from_node_id: ClusterNodeId,
        want_roster_lease: bool,
        key: Vec<u8>,
        as_of_ts_ms: u64,
        op: DataCommand,
        siblings: Vec<SiblingReplica>,
        replication: ReplicationConfig,
        deadline: Instant,
        reply_to: ReplyTo<PrimaryReadLeaseReplyWire>,
    },
    PrimaryShardScan {
        as_of_ts_ms: u64,
        query: ShardScanQuery,
        limits: CodecLimitsV2,
        replication: ReplicationConfig,
        deadline: Instant,
        reply_to: ReplyTo<PrimaryShardScanReplyWire>,
    },
}

impl PendingPrimaryAction {
    fn deadline(&self) -> Instant {
        match self {
            Self::Write { deadline, .. }
            | Self::LocalRead { deadline, .. }
            | Self::RemoteReadLease { deadline, .. }
            | Self::PrimaryShardScan { deadline, .. } => *deadline,
        }
    }

    fn rf(&self, default_rf: usize) -> usize {
        match self {
            Self::Write { replication, .. }
            | Self::LocalRead { replication, .. }
            | Self::RemoteReadLease { replication, .. }
            | Self::PrimaryShardScan { replication, .. } => replication.replication_factor.max(1),
        }
        .max(default_rf.min(1))
    }

    fn fail_timeout(self) {
        match self {
            Self::Write { reply_to, .. } => {
                reply_to.reply(ClusterWireReply::quorum_timeout());
            }
            Self::LocalRead { reply_to, .. } => {
                reply_to.reply(ClusterWireReply::quorum_timeout());
            }
            Self::RemoteReadLease { reply_to, .. } => {
                reply_to.reply(PrimaryReadLeaseReplyWire {
                    shard_id: 0,
                    ok: false,
                    promised_fence: Ballot::ZERO,
                    active_fence: Ballot::ZERO,
                    committed_seq: 0,
                    granted_lease_ms: 0,
                    logical_clock_ms: 0,
                    reply: ClusterWireReply::quorum_timeout(),
                    sync_snapshot_bincode: Vec::new(),
                });
            }
            Self::PrimaryShardScan { reply_to, .. } => {
                reply_to.reply(PrimaryShardScanReplyWire {
                    shard_id: 0,
                    ok: false,
                    timed_out: true,
                    response_frame: Vec::new(),
                });
            }
        }
    }
}

struct HeldRangeScan {
    effective_start: Vec<u8>,
    effective_end: Option<Vec<u8>>,
    query: ShardScanQuery,
    limits: CodecLimitsV2,
    as_of_ts_ms: u64,
    deadline: Instant,
    reply_to: ReplyTo<PrimaryShardScanReplyWire>,
}

fn range_overlaps_dirty(
    dirty: &BTreeMap<Vec<u8>, SmallU64Set>,
    effective_start: &[u8],
    effective_end: Option<&[u8]>,
) -> bool {
    let end_bound = match effective_end {
        Some(e) => std::ops::Bound::Excluded(e),
        None => std::ops::Bound::Unbounded,
    };
    dirty
        .range::<[u8], _>((std::ops::Bound::Included(effective_start), end_bound))
        .next()
        .is_some()
}

fn reply_primary_shard_scan(
    shard_id: u16,
    outcome: Result<ShardScanPage, CodecError>,
    limits: CodecLimitsV2,
    reply_to: ReplyTo<PrimaryShardScanReplyWire>,
) {
    match outcome {
        Ok(page) => match encode_response_v2(
            &ResponseV2 {
                request_id: 1,
                status: Status::Ok,
                payload: ResponsePayloadV2::ShardScan(page),
            },
            limits,
        ) {
            Ok(response_frame) => reply_to.reply(PrimaryShardScanReplyWire {
                shard_id,
                ok: true,
                timed_out: false,
                response_frame,
            }),
            Err(_) => reply_to.reply(PrimaryShardScanReplyWire {
                shard_id,
                ok: false,
                timed_out: false,
                response_frame: Vec::new(),
            }),
        },
        Err(_) => reply_to.reply(PrimaryShardScanReplyWire {
            shard_id,
            ok: false,
            timed_out: false,
            response_frame: Vec::new(),
        }),
    }
}

enum FencePhase {
    Collecting {
        rpc_seq: u64,
        fence: Ballot,
        epoch: u64,
        rf: usize,
        t_send: Instant,
        needed_total: usize,
        replies: BTreeMap<ClusterNodeId, ShardReplicaSnapshot>,
        max_guard_wait_ms: u64,
        max_clock_ms: u64,
        siblings: Vec<SiblingReplica>,
        deadline: Instant,
    },
    Sealing {
        rpc_seq: u64,
        fence: Ballot,
        epoch: u64,
        rf: usize,
        t_send: Instant,
        needed_total: usize,
        acked_nodes: BTreeSet<ClusterNodeId>,
        guard_activate_at: Instant,
        siblings: Vec<SiblingReplica>,
        deadline: Instant,
    },
    WaitingGuard {
        fence: Ballot,
        epoch: u64,
        t_send: Instant,
        activate_at: Instant,
        siblings: Vec<SiblingReplica>,
        deadline: Instant,
    },
}

struct LeaseRenewState {
    rpc_seq: u64,
    fence: Ballot,
    rf: usize,
    t_send: Instant,
    ok_nodes: BTreeSet<ClusterNodeId>,
    deadline: Instant,
}

struct InflightSlotWrite {
    rpc_seq: u64,
    epoch: u64,
    fence: Ballot,
    seq: u64,
    rf: usize,
    key: Vec<u8>,
    token_client_id: Option<u64>,
    t_send: Instant,
    needed_majority: usize,
    acked_nodes: SmallU64Set,
    lease_requesters: SmallU64Set,
    stamp: ReplicaStamp,
    state_bincode: Vec<u8>,
    outcome: Result<DataResponse, DataError>,
    siblings: Arc<[SiblingReplica]>,
    deadline: Instant,
    reply_to: PrimaryWriteReply,
}

struct QueuedKeyWrite {
    epoch: u64,
    token: Option<IdempotencyToken>,
    op: DataCommand,
    siblings: Arc<[SiblingReplica]>,
    replication: ReplicationConfig,
    deadline: Instant,
    reply_to: PrimaryWriteReply,
}

enum HeldReadTarget {
    Client {
        reply_to: ReplyTo<ClusterWireReply>,
    },
    RemoteLease {
        from_node_id: ClusterNodeId,
        want_roster_lease: bool,
        fence: Ballot,
        reply_to: ReplyTo<PrimaryReadLeaseReplyWire>,
    },
}

struct HeldLocalRead {
    op: DataCommand,
    as_of_ts_ms: u64,
    epoch: u64,
    want_lease: bool,
    primary_peer: Option<SiblingReplica>,
    hold_until: Instant,
    deadline: Instant,
    target: HeldReadTarget,
}

struct PendingBackupReadRpc {
    epoch: u64,
    req_sent_at: Instant,
    deadline: Instant,
    reply_to: ReplyTo<ClusterWireReply>,
}

/// Pure, deterministic durable state reconstructed strictly by
/// [`EventSourced::init`], [`EventSourced::init_from_snapshot`], and
/// [`EventSourced::apply`].
#[derive(Clone, Debug)]
pub struct ShardDurableState {
    data: SharedShardData,
    origin_seq: u64,
    max_stamp: ReplicaStamp,
    /// Per-key highest applied [`ReplicaStamp`], retained even for deleted
    /// keys (tombstones) so delayed stale writes/snapshots cannot resurrect deletes.
    key_stamps: HashMap<Box<[u8]>, ReplicaStamp, FxBuildHasher>,
    epoch: u64,
    /// Acceptor monotonic fence ballot promised on this replica.
    promised_fence: Ballot,
    next_slot_seq: u64,
    committed_seq: u64,
    /// Per-key linearizable slot metadata (committed values live in `data.entries`).
    lin_keys: HashMap<Box<[u8]>, LinearizableKeyState, FxBuildHasher>,
    /// Optional dynamic joint-quorum membership reconfiguration state.
    reconfig_state: Option<ShardReconfigState>,
    persisted_event_count: u64,
    /// Monotonic in-memory mutation counter for `data.entries`.
    data_rev: u64,
    /// Cached copy of `data.logical_clock_ms` so same-millisecond events skip
    /// exclusive `RwLock::write()` + `SeqCst` seqlock fences.
    last_clock_ms: u64,
}

impl Default for ShardDurableState {
    fn default() -> Self {
        Self::new()
    }
}

impl ShardDurableState {
    pub fn new() -> Self {
        Self {
            data: SharedShardData::new(ShardData::new()),
            origin_seq: 0,
            max_stamp: ReplicaStamp::default(),
            key_stamps: HashMap::with_hasher(FxBuildHasher),
            epoch: 0,
            promised_fence: Ballot::ZERO,
            next_slot_seq: 0,
            committed_seq: 0,
            lin_keys: HashMap::with_hasher(FxBuildHasher),
            reconfig_state: None,
            persisted_event_count: 0,
            data_rev: 0,
            last_clock_ms: 0,
        }
    }

    #[inline]
    pub(crate) fn logical_clock_ms(&self) -> u64 {
        self.last_clock_ms
    }

    #[inline]
    fn bump_clock_if_needed(&mut self, ts_ms: u64) {
        if ts_ms > self.last_clock_ms {
            self.last_clock_ms = ts_ms;
            self.data.with_write(|d| {
                d.logical_clock_ms = d.logical_clock_ms.max(ts_ms);
            });
        }
    }

    pub fn data(&self) -> std::sync::RwLockReadGuard<'_, ShardData> {
        self.data.read()
    }

    pub fn promised_fence(&self) -> Ballot {
        self.promised_fence
    }

    pub fn committed_seq(&self) -> u64 {
        self.committed_seq
    }

    pub fn reconfig_state(&self) -> Option<&ShardReconfigState> {
        self.reconfig_state.as_ref()
    }

    pub(crate) fn epoch(&self) -> u64 {
        self.epoch
    }

    pub(crate) fn origin_seq(&self) -> u64 {
        self.origin_seq
    }

    pub(crate) fn next_slot_seq(&self) -> u64 {
        self.next_slot_seq
    }

    pub(crate) fn max_stamp(&self) -> ReplicaStamp {
        self.max_stamp
    }

    pub(crate) fn key_stamps(&self) -> &HashMap<Box<[u8]>, ReplicaStamp, FxBuildHasher> {
        &self.key_stamps
    }

    pub(crate) fn lin_keys(&self) -> &HashMap<Box<[u8]>, LinearizableKeyState, FxBuildHasher> {
        &self.lin_keys
    }

    pub(crate) fn persisted_event_count(&self) -> u64 {
        self.persisted_event_count
    }

    /// Canonical deterministic XXH3-64 digest over durable replica state
    /// (excluding `persisted_event_count` so snapshot+tail parity matches full replay).
    pub fn state_digest(&self) -> u64 {
        let data = self.data.read();
        let mut sorted_stamps: Vec<(&[u8], ReplicaStamp)> = self
            .key_stamps
            .iter()
            .map(|(k, &v)| (k.as_ref(), v))
            .collect();
        sorted_stamps.sort_unstable_by(|a, b| a.0.cmp(b.0));
        let mut sorted_lin: Vec<_> = self
            .lin_keys
            .iter()
            .map(|(k, v)| v.to_snapshot(&data, k.to_vec()))
            .collect();
        sorted_lin.sort_unstable_by(|a, b| a.key.cmp(&b.key));
        let mut payload = bincode::serialize(&(
            data.logical_clock_ms,
            &data.entries,
            &data.dedup,
            self.origin_seq,
            self.max_stamp,
            &sorted_stamps,
            self.epoch,
            self.promised_fence,
            self.next_slot_seq,
            self.committed_seq,
            &sorted_lin,
        ))
        .expect("ShardDurableState digest serialization");
        drop(data);
        if let Some(rc) = &self.reconfig_state {
            payload.extend_from_slice(RECONFIG_ENVELOPE_MAGIC);
            payload.extend_from_slice(&rc.encode_bincode());
        }
        xxh3_64(&payload)
    }

    pub(crate) fn build_snapshot(&self) -> ShardReplicaSnapshot {
        let data = self.data.read();
        let mut sorted_keys: Vec<(&[u8], ReplicaStamp)> = self
            .key_stamps
            .iter()
            .map(|(k, &v)| (k.as_ref(), v))
            .collect();
        sorted_keys.sort_unstable_by(|a, b| a.0.cmp(b.0));
        let mut entries = Vec::with_capacity(sorted_keys.len());
        for (key, stamp) in sorted_keys {
            let record = data.entries.get(key).cloned();
            entries.push((key.to_vec(), stamp, record));
        }
        let mut linearizable_keys: Vec<_> = self
            .lin_keys
            .iter()
            .map(|(k, v)| v.to_snapshot(&data, k.to_vec()))
            .collect();
        linearizable_keys.sort_unstable_by(|a, b| a.key.cmp(&b.key));
        ShardReplicaSnapshot {
            logical_clock_ms: data.logical_clock_ms,
            max_stamp: self.max_stamp,
            entries,
            fence_ballot: self.promised_fence,
            committed_seq: self.committed_seq,
            linearizable_keys,
            dedup: data.dedup.clone(),
        }
    }

    pub(crate) fn to_durable_snapshot(&self) -> ShardDurableSnapshot {
        ShardDurableSnapshot {
            epoch: self.epoch,
            origin_seq: self.origin_seq,
            next_slot_seq: self.next_slot_seq,
            committed_seq: self.committed_seq,
            promised_fence: self.promised_fence,
            persisted_event_count: self.persisted_event_count,
            replica_snapshot_bincode: encode_snapshot_with_optional_reconfig(
                &self.build_snapshot(),
                self.reconfig_state.as_ref(),
            ),
        }
    }

    pub(crate) fn from_durable_snapshot(
        snap: ShardDurableSnapshot,
    ) -> Result<Self, ShardActorFault> {
        let (reconfig_opt, replica_snap_opt) =
            decode_snapshot_envelope(&snap.replica_snapshot_bincode)
                .map_err(|e| ShardActorFault(format!("decode ShardDurableSnapshot: {e}")))?;
        let mut state = Self::new();
        state.epoch = snap.epoch;
        state.origin_seq = snap.origin_seq;
        state.next_slot_seq = snap.next_slot_seq;
        state.committed_seq = snap.committed_seq;
        state.promised_fence = snap.promised_fence;
        state.persisted_event_count = snap.persisted_event_count;
        state.reconfig_state = reconfig_opt;
        if let Some(replica_snap) = replica_snap_opt {
            state.install_snapshot_data(replica_snap);
        }
        state.epoch = state.epoch.max(snap.epoch);
        state.origin_seq = state.origin_seq.max(snap.origin_seq);
        state.next_slot_seq = state.next_slot_seq.max(snap.next_slot_seq);
        if state.promised_fence == snap.promised_fence {
            state.committed_seq = state.committed_seq.max(snap.committed_seq);
        }
        state
            .data
            .read()
            .validate_structural()
            .map_err(|e| ShardActorFault(format!("invalid recovered ShardData: {e:?}")))?;
        Ok(state)
    }

    fn apply_lww_entry(
        &mut self,
        key: Vec<u8>,
        stamp: ReplicaStamp,
        record: Option<EntryRecord>,
    ) -> bool {
        if self
            .key_stamps
            .get(key.as_slice())
            .is_some_and(|cur| stamp <= *cur)
        {
            return false;
        }
        self.data.with_write(|d| {
            d.sync_entry_record(stamp.hlc_ts_ms, key.clone(), record);
        });
        self.last_clock_ms = self.last_clock_ms.max(stamp.hlc_ts_ms);
        self.data_rev = self.data_rev.saturating_add(1);
        if let Some(cur) = self.key_stamps.get_mut(key.as_slice()) {
            *cur = stamp;
        } else {
            self.key_stamps.insert(key.into_boxed_slice(), stamp);
        }
        self.max_stamp = self.max_stamp.max(stamp);
        true
    }

    fn commit_linearizable_key(
        &mut self,
        key: Vec<u8>,
        slot: SlotId,
        committed: CommittedKeyState,
    ) -> bool {
        if slot.is_zero() {
            return false;
        }
        let prev_committed = self
            .lin_keys
            .get(key.as_slice())
            .map_or(SlotId::ZERO, |k| k.committed_slot);
        if slot < prev_committed {
            return false;
        }
        let advanced = slot > prev_committed;
        if let Some(entry) = self.lin_keys.get_mut(key.as_slice()) {
            if entry
                .pending_accepted
                .as_deref()
                .is_some_and(|(s, _)| *s <= slot)
            {
                entry.pending_accepted = None;
            }
            if slot >= entry.committed_slot {
                entry.committed_slot = slot;
                entry.committed_stamp = committed.stamp;
                entry.recent_tokens = if committed.recent_tokens.is_empty() {
                    None
                } else {
                    Some(Box::new(committed.recent_tokens.clone()))
                };
            }
        } else {
            self.lin_keys.insert(
                key.clone().into_boxed_slice(),
                LinearizableKeyState {
                    committed_slot: slot,
                    committed_stamp: committed.stamp,
                    recent_tokens: if committed.recent_tokens.is_empty() {
                        None
                    } else {
                        Some(Box::new(committed.recent_tokens.clone()))
                    },
                    pending_accepted: None,
                },
            );
        }
        if !advanced {
            return false;
        }

        let stamp = committed.stamp;
        let record = committed.record;
        let recent_tokens = committed.recent_tokens;
        self.data.with_write(|d| {
            let limits = d.limits;
            for rec in &recent_tokens {
                if matches!(d.dedup.lookup(rec.token, rec.command_hash), DedupLookup::Miss) {
                    let _ = d.dedup.record(rec.token, rec.command_hash, rec.outcome.clone(), &limits);
                }
            }
            d.sync_entry_record(stamp.hlc_ts_ms, key.clone(), record);
        });
        self.last_clock_ms = self.last_clock_ms.max(stamp.hlc_ts_ms);
        self.data_rev = self.data_rev.saturating_add(1);
        if stamp > ReplicaStamp::default() {
            if let Some(cur) = self.key_stamps.get_mut(key.as_slice()) {
                if stamp >= *cur {
                    *cur = stamp;
                }
            } else {
                self.key_stamps.insert(key.into_boxed_slice(), stamp);
            }
            self.max_stamp = self.max_stamp.max(stamp);
        }
        true
    }

    pub(crate) fn install_snapshot_data(&mut self, snapshot: ShardReplicaSnapshot) {
        self.last_clock_ms = self.last_clock_ms.max(snapshot.logical_clock_ms);
        self.data.with_write(|d| {
            d.logical_clock_ms = d.logical_clock_ms.max(snapshot.logical_clock_ms);
            let limits = d.limits;
            merge_dedup_table(&mut d.dedup, &snapshot.dedup, &limits);
        });
        self.max_stamp = self.max_stamp.max(snapshot.max_stamp);
        if snapshot.fence_ballot > self.promised_fence {
            self.promised_fence = snapshot.fence_ballot;
            self.next_slot_seq = 0;
            self.committed_seq = snapshot.committed_seq;
        } else if snapshot.fence_ballot == self.promised_fence {
            self.committed_seq = self.committed_seq.max(snapshot.committed_seq);
        }
        for (key, stamp, record) in snapshot.entries {
            let _ = self.apply_lww_entry(key, stamp, record);
        }
        for lk in snapshot.linearizable_keys {
            let key = lk.key;
            if lk.accepted_slot > lk.committed_slot {
                if let Some(entry) = self.lin_keys.get_mut(key.as_slice()) {
                    if lk.accepted_slot > entry.committed_slot
                        && entry
                            .pending_accepted
                            .as_deref()
                            .is_none_or(|(s, _)| lk.accepted_slot >= *s)
                    {
                        entry.pending_accepted =
                            Some(Box::new((lk.accepted_slot, lk.accepted_state)));
                    }
                } else {
                    self.lin_keys.insert(
                        key.clone().into_boxed_slice(),
                        LinearizableKeyState {
                            pending_accepted: Some(Box::new((lk.accepted_slot, lk.accepted_state))),
                            ..LinearizableKeyState::default()
                        },
                    );
                }
            }
            if !lk.committed_slot.is_zero() {
                let _ = self.commit_linearizable_key(key, lk.committed_slot, lk.committed_state);
            }
        }
    }

    pub(crate) fn base_key_state(&self, key: &[u8]) -> CommittedKeyState {
        let data = self.data.read();
        if let Some(lk) = self.lin_keys.get(key) {
            return lk.reconstruct_committed(&data, key);
        }
        let stamp = self.key_stamps.get(key).copied().unwrap_or_default();
        let record = data.entries.get(key).cloned();
        CommittedKeyState {
            stamp,
            record,
            recent_tokens: Vec::new(),
        }
    }

    /// Evaluate a primary linearizable write with a single `ShardData` read-lock
    /// acquisition. For unconditional plain `SET` (`SetCondition::Always`,
    /// `TtlSpec::Clear`, `return_prev == false`, `token.is_none()`) within limits,
    /// avoids cloning the previous value and avoids constructing a temporary
    /// `ShardData` sandbox while producing bit-for-bit identical `CommittedKeyState`
    /// and `DataResponse`.
    #[allow(clippy::too_many_arguments)]
    fn eval_primary_command(
        &self,
        key: &[u8],
        ts_ms: u64,
        running_max_stamp: ReplicaStamp,
        node_id: ClusterNodeId,
        next_origin_seq: u64,
        token: Option<IdempotencyToken>,
        op: DataCommand,
    ) -> Result<(ReplicaStamp, CommittedKeyState, Result<DataResponse, DataError>), ShardActorFault>
    {
        let data = self.data.read();
        let lk_opt = self.lin_keys.get(key);
        let base_stamp = lk_opt
            .map(|lk| lk.committed_stamp)
            .or_else(|| self.key_stamps.get(key).copied())
            .unwrap_or_default();
        let next_stamp = ReplicaStamp::try_next(
            running_max_stamp.max(base_stamp),
            ts_ms,
            node_id,
            next_origin_seq,
        )
        .ok_or_else(|| ShardActorFault("hlc timestamp overflow".into()))?;

        if token.is_none() {
            if let DataCommand::Set {
                key: cmd_key,
                value,
                condition: SetCondition::Always,
                ttl: TtlSpec::Clear,
                return_prev: false,
            } = op
            {
                if cmd_key.len() <= data.limits.max_key_bytes
                    && value.len() <= data.limits.max_value_bytes
                {
                    let prev_version = data
                        .entries
                        .get(key)
                        .filter(|rec| !rec.is_expired(ts_ms))
                        .map_or(0, |rec| rec.version);
                    let version = prev_version + 1;
                    let recent_tokens = lk_opt
                        .and_then(|lk| lk.recent_tokens.as_deref())
                        .cloned()
                        .unwrap_or_default();
                    let state = CommittedKeyState {
                        stamp: next_stamp.max(base_stamp),
                        record: Some(EntryRecord {
                            value: DataValue::Bytes(value),
                            version,
                            expires_at_ms: None,
                        }),
                        recent_tokens,
                    };
                    let outcome = Ok(DataResponse::Mutation(MutationResult {
                        applied: true,
                        version,
                        prev_value: None,
                    }));
                    return Ok((next_stamp, state, outcome));
                }
                let op = DataCommand::Set {
                    key: cmd_key,
                    value,
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                };
                let base = if let Some(lk) = lk_opt {
                    lk.reconstruct_committed(&data, key)
                } else {
                    CommittedKeyState {
                        stamp: base_stamp,
                        record: data.entries.get(key).cloned(),
                        recent_tokens: Vec::new(),
                    }
                };
                let (proposed, outcome) = eval_command_on_key_state(
                    &base,
                    &data.dedup,
                    data.limits,
                    ts_ms,
                    next_stamp,
                    None,
                    op,
                );
                return Ok((next_stamp, proposed, outcome));
            }
        }

        let base = if let Some(lk) = lk_opt {
            lk.reconstruct_committed(&data, key)
        } else {
            CommittedKeyState {
                stamp: base_stamp,
                record: data.entries.get(key).cloned(),
                recent_tokens: Vec::new(),
            }
        };
        let (proposed, outcome) = eval_command_on_key_state(
            &base,
            &data.dedup,
            data.limits,
            ts_ms,
            next_stamp,
            token,
            op,
        );
        Ok((next_stamp, proposed, outcome))
    }

    pub(crate) fn has_any_data(&self) -> bool {
        if !self.key_stamps.is_empty() || !self.lin_keys.is_empty() {
            return true;
        }
        let data = self.data.read();
        !data.entries.is_empty() || !data.dedup.active.is_empty()
    }

    pub(crate) fn apply_event(mut self, event: ShardWalEvent) -> Self {
        self.apply_event_in_place(event);
        self
    }

    pub(crate) fn apply_event_in_place(&mut self, event: ShardWalEvent) {
        match event {
            ShardWalEvent::FencePromised {
                epoch,
                fence,
                as_of_ts_ms,
            } => {
                self.epoch = self.epoch.max(epoch);
                self.bump_clock_if_needed(as_of_ts_ms);
                if fence > self.promised_fence {
                    self.promised_fence = fence;
                    self.next_slot_seq = 0;
                    self.committed_seq = 0;
                }
            }
            ShardWalEvent::LinearizableSlotAccepted {
                epoch,
                fence,
                seq,
                origin_seq,
                max_stamp,
                key,
                as_of_ts_ms,
                state_bincode,
            } => {
                self.epoch = self.epoch.max(epoch);
                self.bump_clock_if_needed(as_of_ts_ms);
                if fence > self.promised_fence {
                    self.promised_fence = fence;
                    self.next_slot_seq = 0;
                    self.committed_seq = 0;
                }
                self.origin_seq = self.origin_seq.max(origin_seq);
                self.max_stamp = self.max_stamp.max(max_stamp);
                if fence == self.promised_fence {
                    self.next_slot_seq = self.next_slot_seq.max(seq);
                }
                if !state_bincode.is_empty() {
                    if let Ok(state_value) = CommittedKeyState::decode_bincode(&state_bincode) {
                        let slot_id = SlotId { fence, seq };
                        if let Some(lk) = self.lin_keys.get_mut(key.as_slice()) {
                            if slot_id > lk.committed_slot
                                && lk
                                    .pending_accepted
                                    .as_deref()
                                    .is_none_or(|(s, _)| slot_id >= *s)
                            {
                                lk.pending_accepted = Some(Box::new((slot_id, state_value)));
                            }
                        } else {
                            self.lin_keys.insert(
                                key.into_boxed_slice(),
                                LinearizableKeyState {
                                    pending_accepted: Some(Box::new((slot_id, state_value))),
                                    ..LinearizableKeyState::default()
                                },
                            );
                        }
                    }
                }
            }
            ShardWalEvent::LinearizableSlotCommitted {
                epoch,
                fence,
                seq,
                origin_seq,
                max_stamp,
                key,
                as_of_ts_ms,
                state_bincode,
            } => {
                self.epoch = self.epoch.max(epoch);
                self.bump_clock_if_needed(as_of_ts_ms);
                if fence > self.promised_fence {
                    self.promised_fence = fence;
                    self.next_slot_seq = 0;
                    self.committed_seq = 0;
                }
                self.origin_seq = self.origin_seq.max(origin_seq);
                self.max_stamp = self.max_stamp.max(max_stamp);
                let slot_id = SlotId { fence, seq };
                if state_bincode.is_empty() {
                    // Never invoke CommittedKeyState::decode_bincode on empty bytes!
                    enum EmptyHintAction {
                        Promote(CommittedKeyState),
                        Noop,
                        Unknown,
                    }
                    let action = match self.lin_keys.get_mut(key.as_slice()) {
                        Some(lk)
                            if lk
                                .pending_accepted
                                .as_deref()
                                .is_some_and(|(s, _)| *s == slot_id) =>
                        {
                            let (_, accepted) = *lk.pending_accepted.take().expect("matched");
                            EmptyHintAction::Promote(accepted)
                        }
                        Some(lk) if lk.committed_slot >= slot_id => EmptyHintAction::Noop,
                        _ => EmptyHintAction::Unknown,
                    };
                    match action {
                        EmptyHintAction::Promote(state_value) => {
                            if fence == self.promised_fence {
                                self.next_slot_seq = self.next_slot_seq.max(seq);
                                self.committed_seq = self.committed_seq.max(seq);
                            }
                            let _ = self.commit_linearizable_key(key, slot_id, state_value);
                        }
                        EmptyHintAction::Noop => {
                            if fence == self.promised_fence {
                                self.next_slot_seq = self.next_slot_seq.max(seq);
                                self.committed_seq = self.committed_seq.max(seq);
                            }
                        }
                        EmptyHintAction::Unknown => {
                            // Do not advance committed_seq or synthesize a tombstone.
                        }
                    }
                } else {
                    if fence == self.promised_fence {
                        self.next_slot_seq = self.next_slot_seq.max(seq);
                        self.committed_seq = self.committed_seq.max(seq);
                    }
                    if let Ok(state_value) = CommittedKeyState::decode_bincode(&state_bincode) {
                        let _ = self.commit_linearizable_key(key, slot_id, state_value);
                    }
                }
            }
            ShardWalEvent::FenceRecovered {
                epoch,
                fence,
                max_clock_ms,
                snapshot_bincode,
            } => {
                self.epoch = self.epoch.max(epoch);
                self.bump_clock_if_needed(max_clock_ms);
                if fence > self.promised_fence {
                    self.promised_fence = fence;
                    self.next_slot_seq = 0;
                    self.committed_seq = 0;
                }
                if let Ok(snap) = bincode::deserialize::<ShardReplicaSnapshot>(&snapshot_bincode) {
                    self.install_snapshot_data(snap);
                }
            }
            ShardWalEvent::LwwEntryMutated {
                epoch,
                origin_seq,
                stamp,
                key,
                as_of_ts_ms,
                record_bincode,
                token_record_bincode,
            } => {
                self.epoch = self.epoch.max(epoch);
                let next_clk = as_of_ts_ms.max(stamp.hlc_ts_ms);
                self.last_clock_ms = self.last_clock_ms.max(next_clk);
                self.data.with_write(|d| {
                    d.logical_clock_ms = d.logical_clock_ms.max(next_clk);
                    if let Some(tok_bytes) = token_record_bincode {
                        if let Ok(rec) = bincode::deserialize::<CommittedTokenRecord>(&tok_bytes) {
                            if matches!(
                                d.dedup.lookup(rec.token, rec.command_hash),
                                DedupLookup::Miss
                            ) {
                                let limits = d.limits;
                                let _ = d.dedup.record(
                                    rec.token,
                                    rec.command_hash,
                                    rec.outcome,
                                    &limits,
                                );
                            }
                        }
                    }
                });
                self.origin_seq = self.origin_seq.max(origin_seq);
                if let Some(rec_bytes) = record_bincode {
                    if let Ok(record) = bincode::deserialize::<Option<EntryRecord>>(&rec_bytes) {
                        let _ = self.apply_lww_entry(key, stamp, record);
                    }
                }
            }
            ShardWalEvent::SnapshotMerged {
                epoch,
                snapshot_bincode,
            } => {
                self.epoch = self.epoch.max(epoch);
                if let Ok((reconfig_opt, snap_opt)) = decode_snapshot_envelope(&snapshot_bincode) {
                    if let Some(rc) = reconfig_opt {
                        let should_apply = self.reconfig_state.as_ref().is_none_or(|cur| {
                            rc.config_epoch() > cur.config_epoch()
                                || (rc.config_epoch() == cur.config_epoch()
                                    && rc.is_joint()
                                    && !cur.is_joint())
                        });
                        if should_apply {
                            self.reconfig_state = Some(rc);
                        }
                    }
                    if let Some(snap) = snap_opt {
                        self.install_snapshot_data(snap);
                    }
                }
            }
        }
        self.persisted_event_count = self.persisted_event_count.saturating_add(1);
    }
}

/// Ephemeral in-memory coordination runtime (leases, RPC callbacks, pending
/// queues, read holds, passivation flag) reset cleanly in
/// [`EventSourced::recovered`].
struct ShardEphemeralRuntime {
    hlc: ProposalClock,
    read_seq: u64,
    rpc_seq: u64,
    fence_guard_until: Option<Instant>,
    reconfig_guard_until: Option<Instant>,
    learner_progress: BTreeMap<ClusterNodeId, u64>,
    pending_fence_reply: Option<ReplyTo<ReplicaAckWire>>,
    primary_fence: Option<Ballot>,
    primary_placement_epoch: u64,
    primary_lease_until: Option<Instant>,
    roster_guards: BTreeMap<ClusterNodeId, Instant>,
    fence_phase: Option<FencePhase>,
    lease_renew: Option<LeaseRenewState>,
    pending_primary_actions: VecDeque<PendingPrimaryAction>,
    inflight_slots: BTreeMap<u64, InflightSlotWrite>,
    primary_dirty_keys: BTreeMap<Vec<u8>, SmallU64Set>,
    per_key_write_queue: BTreeMap<Vec<u8>, VecDeque<QueuedKeyWrite>>,
    pending_writes: BTreeMap<u64, PendingWriteQuorum>,
    pending_reads: BTreeMap<u64, PendingReadQuorum>,
    backup_lease_fence: Ballot,
    backup_lease_epoch: u64,
    backup_wants_lease: bool,
    contiguous_committed_seq: u64,
    out_of_order_committed: BTreeSet<u64>,
    roster_lease_until: Option<Instant>,
    backup_dirty_slots: HashMap<Vec<u8>, SmallU64Set, FxBuildHasher>,
    ack_sent_instants: BTreeMap<u64, Instant>,
    pending_backup_read_rpcs: BTreeMap<u64, PendingBackupReadRpc>,
    held_reads: BTreeMap<Vec<u8>, Vec<HeldLocalRead>>,
    held_range_scans: Vec<HeldRangeScan>,
    passivate_requested: bool,
    armed_deadline: Option<Instant>,
    last_pruned_at: Option<Instant>,
}

impl ShardEphemeralRuntime {
    fn new(logical_clock_floor_ms: u64, post_recovery_guard: Option<Instant>) -> Self {
        Self {
            hlc: ProposalClock::new(logical_clock_floor_ms),
            read_seq: 0,
            rpc_seq: 0,
            fence_guard_until: post_recovery_guard,
            reconfig_guard_until: None,
            learner_progress: BTreeMap::new(),
            pending_fence_reply: None,
            primary_fence: None,
            primary_placement_epoch: 0,
            primary_lease_until: None,
            roster_guards: BTreeMap::new(),
            fence_phase: None,
            lease_renew: None,
            pending_primary_actions: VecDeque::new(),
            inflight_slots: BTreeMap::new(),
            primary_dirty_keys: BTreeMap::new(),
            per_key_write_queue: BTreeMap::new(),
            pending_writes: BTreeMap::new(),
            pending_reads: BTreeMap::new(),
            backup_lease_fence: Ballot::ZERO,
            backup_lease_epoch: 0,
            backup_wants_lease: false,
            contiguous_committed_seq: 0,
            out_of_order_committed: BTreeSet::new(),
            roster_lease_until: None,
            backup_dirty_slots: HashMap::with_hasher(FxBuildHasher),
            ack_sent_instants: BTreeMap::new(),
            pending_backup_read_rpcs: BTreeMap::new(),
            held_reads: BTreeMap::new(),
            held_range_scans: Vec::new(),
            passivate_requested: false,
            armed_deadline: None,
            last_pruned_at: None,
        }
    }

    #[inline]
    fn token_client_in_flight(&self, token: Option<IdempotencyToken>) -> bool {
        token.is_some_and(|tok| {
            self.inflight_slots
                .values()
                .any(|s| s.token_client_id == Some(tok.client_id))
        })
    }

    #[inline]
    fn has_runnable_primary_work(&self) -> bool {
        !self.pending_primary_actions.is_empty()
            || self.per_key_write_queue.iter().any(|(k, q)| {
                !self.primary_dirty_keys.contains_key(k)
                    && q.front()
                        .is_some_and(|w| !self.token_client_in_flight(w.token))
            })
    }

    fn fast_view_projection(&self, state: &ShardDurableState) -> (bool, u64, Option<Instant>, u64) {
        let dirty_count = (self.primary_dirty_keys.len()
            + self.inflight_slots.len()
            + self.backup_dirty_slots.len()
            + self.out_of_order_committed.len()) as u64;
        if self.primary_fence.is_some()
            && self.fence_phase.is_none()
            && self.primary_lease_until.is_some()
            && self.primary_placement_epoch > 0
        {
            (
                true,
                self.primary_placement_epoch,
                self.primary_lease_until,
                dirty_count,
            )
        } else if self.backup_wants_lease
            && self.backup_lease_fence == state.promised_fence
            && !state.promised_fence.is_zero()
            && self.out_of_order_committed.is_empty()
            && self.backup_lease_epoch > 0
            && self.roster_lease_until.is_some()
        {
            (
                true,
                self.backup_lease_epoch,
                self.roster_lease_until,
                dirty_count,
            )
        } else {
            (false, 0, None, dirty_count)
        }
    }

    fn sync_fast_view(
        &self,
        view: &ShardReadFastView,
        state: &ShardDurableState,
        force_full: bool,
        updated_key: Option<&[u8]>,
    ) {
        let (eligible, epoch, valid_until, dirty_count) = self.fast_view_projection(state);
        let in_reconfig = state
            .reconfig_state
            .as_ref()
            .is_some_and(ShardReconfigState::is_joint);
        view.set_mirrored_fence_state(state.epoch, state.promised_fence, in_reconfig);
        if let Some(fence) = self.primary_fence {
            let active = self.fence_phase.is_none()
                && self.primary_placement_epoch > 0
                && state.promised_fence == fence
                && state.epoch >= self.primary_placement_epoch;
            view.set_primary_lease_meta(self.primary_placement_epoch, fence, active);
            if active {
                let contiguous = self
                    .inflight_slots
                    .keys()
                    .next()
                    .map_or(state.committed_seq, |&min_inflight| {
                        state.committed_seq.min(min_inflight.saturating_sub(1))
                    });
                view.set_contiguous_committed_seq(contiguous);
            }
        } else {
            view.set_primary_lease_meta(0, Ballot::ZERO, false);
        }
        view.publish_from_actor(
            epoch,
            valid_until,
            dirty_count,
            self.hlc.last_stamped_ms().max(state.logical_clock_ms()),
            eligible,
            state,
            force_full,
            updated_key,
        );
    }

    fn next_rpc_seq(&mut self) -> Result<u64, ShardActorFault> {
        self.rpc_seq = self
            .rpc_seq
            .checked_add(1)
            .ok_or_else(|| ShardActorFault("rpc_seq overflow".into()))?;
        Ok(self.rpc_seq)
    }

    fn next_read_seq(&mut self) -> Result<u64, ShardActorFault> {
        self.read_seq = self
            .read_seq
            .checked_add(1)
            .ok_or_else(|| ShardActorFault("read_seq overflow".into()))?;
        Ok(self.read_seq)
    }

    fn prune_expired(&mut self, now: Instant) {
        self.last_pruned_at = Some(now);
        self.roster_guards.retain(|_, &mut until| until > now);
        self.ack_sent_instants.retain(|_, &mut sent_at| {
            now.saturating_duration_since(sent_at) < ACK_INSTANT_RETENTION
        });
        if self.fence_guard_until.is_some_and(|u| u <= now) {
            self.fence_guard_until = None;
        }
        if self.reconfig_guard_until.is_some_and(|u| u <= now) {
            self.reconfig_guard_until = None;
        }
        if self.primary_lease_until.is_some_and(|u| u <= now) {
            self.primary_lease_until = None;
        }
        if self.roster_lease_until.is_some_and(|u| u <= now) {
            self.roster_lease_until = None;
        }
    }

    fn reset_backup_lease_state(&mut self, new_fence: Ballot) {
        self.backup_lease_fence = new_fence;
        self.backup_lease_epoch = 0;
        self.contiguous_committed_seq = 0;
        self.out_of_order_committed.clear();
        self.roster_lease_until = None;
        self.backup_dirty_slots.clear();
        self.ack_sent_instants.clear();
    }

    fn step_down_primary(&mut self) {
        self.primary_fence = None;
        self.primary_lease_until = None;
        self.roster_guards.clear();
        self.fence_phase = None;
        self.lease_renew = None;
        while let Some(act) = self.pending_primary_actions.pop_front() {
            act.fail_timeout();
        }
        let inflight = std::mem::take(&mut self.inflight_slots);
        for (_, slot) in inflight {
            slot.reply_to.reply(ClusterWireReply::quorum_timeout());
        }
        if let Some(rt_reply) = self.pending_fence_reply.take() {
            rt_reply.reply(ReplicaAckWire {
                shard_id: 0,
                epoch: self.primary_placement_epoch,
                from_node_id: 0,
                ok: false,
            });
        }
        self.primary_dirty_keys.clear();
        let prev_held = std::mem::take(&mut self.held_reads);
        for (k, holds) in prev_held {
            let mut keep = Vec::new();
            for h in holds {
                if h.primary_peer.is_none() {
                    match h.target {
                        HeldReadTarget::Client { reply_to } => {
                            reply_to.reply(ClusterWireReply::quorum_timeout());
                        }
                        HeldReadTarget::RemoteLease { reply_to, .. } => {
                            reply_to.reply(PrimaryReadLeaseReplyWire {
                                shard_id: 0,
                                ok: false,
                                promised_fence: Ballot::ZERO,
                                active_fence: Ballot::ZERO,
                                committed_seq: 0,
                                granted_lease_ms: 0,
                                logical_clock_ms: 0,
                                reply: ClusterWireReply::quorum_timeout(),
                                sync_snapshot_bincode: Vec::new(),
                            });
                        }
                    }
                } else {
                    keep.push(h);
                }
            }
            if !keep.is_empty() {
                self.held_reads.insert(k, keep);
            }
        }
        for h in std::mem::take(&mut self.held_range_scans) {
            h.reply_to.reply(PrimaryShardScanReplyWire {
                shard_id: 0,
                ok: false,
                timed_out: true,
                response_frame: Vec::new(),
            });
        }
        let queued = std::mem::take(&mut self.per_key_write_queue);
        for (_, mut q) in queued {
            while let Some(w) = q.pop_front() {
                w.reply_to.reply(ClusterWireReply::quorum_timeout());
            }
        }
    }

    /// Audit bug #5: never passivate while any RPC, write queue, read hold,
    /// dirty slot, fence guard, primary lease, roster lease, or roster guard
    /// is still active.
    fn is_idle_for_passivation(&self, now: Instant) -> bool {
        self.pending_writes.is_empty()
            && self.pending_reads.is_empty()
            && self.fence_phase.is_none()
            && self.lease_renew.is_none()
            && self.pending_primary_actions.is_empty()
            && self.inflight_slots.is_empty()
            && self.per_key_write_queue.is_empty()
            && self.pending_backup_read_rpcs.is_empty()
            && self.held_reads.is_empty()
            && self.held_range_scans.is_empty()
            && self.backup_dirty_slots.is_empty()
            && self.fence_guard_until.is_none_or(|u| u <= now)
            && self.reconfig_guard_until.is_none_or(|u| u <= now)
            && self.primary_lease_until.is_none_or(|u| u <= now)
            && self.roster_lease_until.is_none_or(|u| u <= now)
            && self.roster_guards.values().all(|&u| u <= now)
    }

    fn earliest_deadline(&self) -> Option<Instant> {
        let mut earliest: Option<Instant> = None;
        let mut consider = |t: Instant| {
            earliest = Some(earliest.map_or(t, |cur| cur.min(t)));
        };
        for p in self.pending_writes.values() {
            consider(p.deadline);
        }
        for p in self.pending_reads.values() {
            consider(p.deadline);
        }
        match &self.fence_phase {
            Some(FencePhase::Collecting { deadline, .. })
            | Some(FencePhase::Sealing { deadline, .. }) => consider(*deadline),
            Some(FencePhase::WaitingGuard {
                activate_at,
                deadline,
                ..
            }) => consider((*activate_at).min(*deadline)),
            None => {}
        }
        if let Some(renew) = &self.lease_renew {
            consider(renew.deadline);
        }
        for slot in self.inflight_slots.values() {
            consider(slot.deadline);
            if slot.acked_nodes.len() >= slot.needed_majority {
                for &guard_until in self.roster_guards.values() {
                    consider(guard_until.min(slot.deadline));
                }
            }
        }
        for holds in self.held_reads.values() {
            for h in holds {
                consider(h.hold_until.min(h.deadline));
            }
        }
        for h in &self.held_range_scans {
            consider(h.deadline);
        }
        for rpc in self.pending_backup_read_rpcs.values() {
            consider(rpc.deadline);
        }
        if self.passivate_requested {
            if let Some(u) = self.fence_guard_until {
                consider(u);
            }
            if let Some(u) = self.reconfig_guard_until {
                consider(u);
            }
            if let Some(u) = self.primary_lease_until {
                consider(u);
            }
            if let Some(u) = self.roster_lease_until {
                consider(u);
            }
            for &u in self.roster_guards.values() {
                consider(u);
            }
        }
        earliest
    }
}

/// Shared immutable configuration + ephemeral runtime for a [`ShardReplicaActor`].
pub struct ShardReplicaActor {
    node_id: ClusterNodeId,
    shard_id: u16,
    clock: Arc<dyn Clock>,
    passivation_enabled: bool,
    snapshot_every_n_events: Option<NonZeroU64>,
    metrics: Arc<ActorClusterMetrics>,
    fast_view: Arc<ShardReadFastView>,
    replication_batcher: Option<Arc<AsyncReplicationBatcher>>,
    lin_repl_batcher: Option<Arc<LinearizableReplBatcher>>,
    runtime: Arc<Mutex<ShardEphemeralRuntime>>,
}

impl ShardReplicaActor {
    pub fn new(
        node_id: ClusterNodeId,
        shard_id: u16,
        clock: Arc<dyn Clock>,
        passivation_enabled: bool,
        snapshot_every_n_events: Option<NonZeroU64>,
        metrics: Arc<ActorClusterMetrics>,
    ) -> Self {
        Self::new_with_fast_view(
            node_id,
            shard_id,
            clock,
            passivation_enabled,
            snapshot_every_n_events,
            metrics,
            Arc::new(ShardReadFastView::new()),
        )
    }

    pub fn new_with_fast_view(
        node_id: ClusterNodeId,
        shard_id: u16,
        clock: Arc<dyn Clock>,
        passivation_enabled: bool,
        snapshot_every_n_events: Option<NonZeroU64>,
        metrics: Arc<ActorClusterMetrics>,
        fast_view: Arc<ShardReadFastView>,
    ) -> Self {
        Self {
            node_id,
            shard_id,
            clock,
            passivation_enabled,
            snapshot_every_n_events,
            metrics,
            fast_view,
            replication_batcher: None,
            lin_repl_batcher: None,
            runtime: Arc::new(Mutex::new(ShardEphemeralRuntime::new(0, None))),
        }
    }

    pub fn with_replication_batcher(
        mut self,
        batcher: Option<Arc<AsyncReplicationBatcher>>,
    ) -> Self {
        self.replication_batcher = batcher;
        self
    }

    pub fn with_lin_repl_batcher(
        mut self,
        batcher: Option<Arc<LinearizableReplBatcher>>,
    ) -> Self {
        self.lin_repl_batcher = batcher;
        self
    }

    fn arm_next_deadline_timer(
        &self,
        context: &ActorContext<Hosted<ShardReplicaCommand>, Timed, Unstashed>,
        rt: &mut ShardEphemeralRuntime,
    ) {
        self.arm_next_deadline_timer_at(context, rt, Instant::now());
    }

    fn arm_next_deadline_timer_at(
        &self,
        context: &ActorContext<Hosted<ShardReplicaCommand>, Timed, Unstashed>,
        rt: &mut ShardEphemeralRuntime,
        now: Instant,
    ) {
        let Some(deadline) = rt.earliest_deadline() else {
            if rt.armed_deadline.take().is_some() {
                context.cancel_timer(DEADLINE_TIMER_KEY);
            }
            return;
        };
        if let Some(armed) = rt.armed_deadline {
            if armed > now && deadline >= armed {
                return;
            }
        }
        rt.armed_deadline = Some(deadline);
        let delay = deadline.saturating_duration_since(now);
        context.start_timer(
            DEADLINE_TIMER_KEY,
            Hosted::Message(ShardReplicaCommand::DeadlineTick),
            delay,
        );
    }

    fn maybe_finish_with_passivation(
        &self,
        context: &ActorContext<Hosted<ShardReplicaCommand>, Timed, Unstashed>,
        rt: &mut ShardEphemeralRuntime,
        effect: ShardEffect,
    ) -> ShardEffect {
        let now = Instant::now();
        let should_prune = (self.passivation_enabled && rt.passivate_requested)
            || rt
                .last_pruned_at
                .is_none_or(|last| now.saturating_duration_since(last) >= Duration::from_millis(1));
        if should_prune {
            rt.prune_expired(now);
        }
        if self.passivation_enabled && rt.passivate_requested && rt.is_idle_for_passivation(now) {
            self.fast_view.reset_and_clear();
            self.metrics
                .shard_passivations_total
                .fetch_add(1, Ordering::Relaxed);
            if rt.armed_deadline.take().is_some() {
                context.cancel_timer(DEADLINE_TIMER_KEY);
            }
            return effect.and_stop();
        }
        self.arm_next_deadline_timer_at(context, rt, now);
        effect
    }

    fn answer_ready_held_range_scans(
        shard_id: u16,
        metrics: &ActorClusterMetrics,
        state: &ShardDurableState,
        rt: &mut ShardEphemeralRuntime,
    ) {
        if rt.held_range_scans.is_empty() {
            return;
        }
        let held = std::mem::take(&mut rt.held_range_scans);
        let mut keep = Vec::new();
        for h in held {
            if range_overlaps_dirty(
                &rt.primary_dirty_keys,
                &h.effective_start,
                h.effective_end.as_deref(),
            ) {
                keep.push(h);
                continue;
            }
            let effective_ts = state
                .data()
                .logical_clock_ms
                .max(h.as_of_ts_ms)
                .max(rt.hlc.last_stamped_ms());
            let _ = rt.hlc.observe_floor(effective_ts);
            let outcome = scan_shard_data_at(&state.data(), effective_ts, &h.query, h.limits);
            // Strictly do NOT increment local_lease_reads_total for held/primary ShardScan replies.
            metrics
                .quorum_reads_completed
                .fetch_add(1, Ordering::Relaxed);
            reply_primary_shard_scan(shard_id, outcome, h.limits, h.reply_to);
        }
        rt.held_range_scans = keep;
    }

    #[allow(clippy::too_many_arguments)]
    fn execute_primary_shard_scan(
        &self,
        context: &ActorContext<Hosted<ShardReplicaCommand>, Timed, Unstashed>,
        state: &ShardDurableState,
        rt: &mut ShardEphemeralRuntime,
        as_of_ts_ms: u64,
        query: ShardScanQuery,
        limits: CodecLimitsV2,
        deadline: Instant,
        reply_to: ReplyTo<PrimaryShardScanReplyWire>,
    ) {
        let ts_ms = rt
            .hlc
            .stamp(self.clock.as_ref(), state.data().logical_clock_ms)
            .max(as_of_ts_ms);
        if let Some((effective_start, effective_end)) = compute_effective_scan_range(
            &query.start_key,
            query.end_key.as_deref(),
            query.prefix.as_deref(),
        ) {
            if range_overlaps_dirty(
                &rt.primary_dirty_keys,
                &effective_start,
                effective_end.as_deref(),
            ) {
                self.metrics
                    .held_reads_total
                    .fetch_add(1, Ordering::Relaxed);
                rt.held_range_scans.push(HeldRangeScan {
                    effective_start,
                    effective_end,
                    query,
                    limits,
                    as_of_ts_ms: ts_ms,
                    deadline,
                    reply_to,
                });
                self.arm_next_deadline_timer(context, rt);
                return;
            }
        }
        let outcome = scan_shard_data_at(&state.data(), ts_ms, &query, limits);
        // Strictly do NOT increment local_lease_reads_total on primary fallback ShardScan.
        self.metrics
            .quorum_reads_completed
            .fetch_add(1, Ordering::Relaxed);
        reply_primary_shard_scan(self.shard_id, outcome, limits, reply_to);
    }

    fn answer_held_reads_for_key_in(
        shard_id: u16,
        metrics: &ActorClusterMetrics,
        state: &ShardDurableState,
        rt: &mut ShardEphemeralRuntime,
        key: &[u8],
    ) {
        let Some(holds) = rt.held_reads.remove(key) else {
            return;
        };
        let now = Instant::now();
        let primary_lease_valid =
            rt.primary_fence.is_some() && rt.primary_lease_until.is_some_and(|u| u > now);
        for h in holds {
            if h.primary_peer.is_none() && !primary_lease_valid {
                metrics
                    .quorum_timeouts_total
                    .fetch_add(1, Ordering::Relaxed);
                match h.target {
                    HeldReadTarget::Client { reply_to } => {
                        reply_to.reply(ClusterWireReply::quorum_timeout());
                    }
                    HeldReadTarget::RemoteLease { reply_to, .. } => {
                        reply_to.reply(PrimaryReadLeaseReplyWire {
                            shard_id,
                            ok: false,
                            promised_fence: state.promised_fence,
                            active_fence: Ballot::ZERO,
                            committed_seq: 0,
                            granted_lease_ms: 0,
                            logical_clock_ms: state.logical_clock_ms(),
                            reply: ClusterWireReply::quorum_timeout(),
                            sync_snapshot_bincode: Vec::new(),
                        });
                    }
                }
                continue;
            }
            let effective_ts = state
                .logical_clock_ms()
                .max(h.as_of_ts_ms)
                .max(rt.hlc.last_stamped_ms());
            let _ = rt.hlc.observe_floor(effective_ts);
            let outcome = state.data().read_at(effective_ts, &h.op);
            match h.target {
                HeldReadTarget::Client { reply_to } => {
                    metrics
                        .local_lease_reads_total
                        .fetch_add(1, Ordering::Relaxed);
                    metrics
                        .quorum_reads_completed
                        .fetch_add(1, Ordering::Relaxed);
                    reply_to.reply(ClusterWireReply::from_data_result(&outcome));
                }
                HeldReadTarget::RemoteLease {
                    from_node_id,
                    want_roster_lease,
                    fence,
                    reply_to,
                } => {
                    // Audit bug #2: single Instant::now() capture for grant_ms and roster_guards.
                    let grant_ms = if want_roster_lease && rt.inflight_slots.is_empty() {
                        rt.primary_lease_until
                            .and_then(|u| {
                                compute_sublease_grant_ms(now, u, DEFAULT_CLOCK_DRIFT_GUARD)
                            })
                            .unwrap_or(0)
                    } else {
                        0
                    };
                    let sync_snapshot_bincode = if grant_ms > 0 {
                        rt.roster_guards.insert(
                            from_node_id,
                            now + Duration::from_millis(grant_ms) + DEFAULT_CLOCK_DRIFT_GUARD,
                        );
                        bincode::serialize(&state.build_snapshot())
                            .expect("ShardReplicaSnapshot serializes")
                    } else {
                        Vec::new()
                    };
                    reply_to.reply(PrimaryReadLeaseReplyWire {
                        shard_id,
                        ok: true,
                        promised_fence: state.promised_fence,
                        active_fence: fence,
                        committed_seq: state.committed_seq,
                        granted_lease_ms: grant_ms,
                        logical_clock_ms: state.logical_clock_ms().max(effective_ts),
                        reply: ClusterWireReply::from_data_result(&outcome),
                        sync_snapshot_bincode,
                    });
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn send_backup_read_and_lease(
        &self,
        context: &ActorContext<Hosted<ShardReplicaCommand>, Timed, Unstashed>,
        rt: &mut ShardEphemeralRuntime,
        primary_peer: &SiblingReplica,
        epoch: u64,
        want_roster_lease: bool,
        op: &DataCommand,
        as_of_ts_ms: u64,
        deadline: Instant,
        reply_to: ReplyTo<ClusterWireReply>,
    ) -> Result<(), ShardActorFault> {
        let rpc_seq = rt.next_rpc_seq()?;
        let key = op.key().to_vec();
        let command_bincode = bincode::serialize(op).expect("DataCommand serializes");
        let reply = context.reply_to(move |reply: PrimaryReadLeaseReplyWire| {
            Hosted::Message(ShardReplicaCommand::PrimaryReadLeaseResponded { rpc_seq, reply })
        });
        let req_sent_at = Instant::now();
        primary_peer
            .node_ref
            .tell(ClusterWireMessage::PrimaryReadAndLease {
                shard_id: self.shard_id,
                epoch,
                from_node_id: self.node_id,
                want_roster_lease,
                key,
                as_of_ts_ms,
                command_bincode,
                reply_to: reply,
            });
        rt.pending_backup_read_rpcs.insert(
            rpc_seq,
            PendingBackupReadRpc {
                epoch,
                req_sent_at,
                deadline,
                reply_to,
            },
        );
        self.arm_next_deadline_timer(context, rt);
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn start_fence(
        &self,
        context: &ActorContext<Hosted<ShardReplicaCommand>, Timed, Unstashed>,
        state: &ShardDurableState,
        rt: &mut ShardEphemeralRuntime,
        epoch: u64,
        floor_ballot: Ballot,
        siblings: Vec<SiblingReplica>,
        rf: usize,
        deadline: Instant,
    ) -> Result<ShardEffect, ShardActorFault> {
        let now = Instant::now();
        let fence = Ballot::try_next_fence_above(
            state.promised_fence.max(floor_ballot),
            epoch,
            self.node_id,
        )
        .ok_or_else(|| ShardActorFault("ballot round overflow".into()))?;
        // Audit bug #1 & #4: capture self guard wait (ceil ms) BEFORE extending fence_guard_until.
        let self_guard_wait_ms = {
            let mut wait_ms = if !state.promised_fence.is_zero() && fence > state.promised_fence {
                rt.fence_guard_until
                    .map_or(0, |u| ceil_duration_ms(u.saturating_duration_since(now)))
            } else {
                0
            };
            if let Some(u) = rt.reconfig_guard_until {
                wait_ms = wait_ms.max(ceil_duration_ms(u.saturating_duration_since(now)));
            }
            wait_ms
        };
        let ts_ms = rt
            .hlc
            .stamp(self.clock.as_ref(), state.data().logical_clock_ms);
        let rpc_seq = rt.next_rpc_seq()?;

        let mut reply_handlers = Vec::with_capacity(siblings.len());
        for sib in &siblings {
            let reply = context.reply_to(move |reply: ShardFenceReplyWire| {
                Hosted::Message(ShardReplicaCommand::ShardFenceResponded { rpc_seq, reply })
            });
            reply_handlers.push((sib.node_ref.clone(), reply));
        }

        // Durable-before-promise: persist FencePromised before sending ShardFenceReq.
        self.fast_view.invalidate();
        let persist_guard = self.fast_view.begin_persist();
        let runtime = self.runtime.clone();
        let metrics = self.metrics.clone();
        let self_node_id = self.node_id;
        let shard_id = self.shard_id;
        let self_ref = context.self_ref().clone();
        let event = ShardWalEvent::FencePromised {
            epoch,
            fence,
            as_of_ts_ms: ts_ms,
        };
        Ok(
            ShardEffect::persist(event).then(move |new_state: &ShardDurableState| {
                // Capture immediately before outbound wire sends (preserving t_p_send <= t_a_recv)
                // so local fsync latency does not burn the lease before fence RPCs leave the node.
                let send_now = Instant::now();
                {
                    let mut rt = runtime.lock().expect("shard runtime lock poisoned");
                    rt.fence_guard_until = Some(compute_grantor_guard_until(
                        send_now,
                        DEFAULT_LEASE_DURATION,
                        DEFAULT_CLOCK_DRIFT_GUARD,
                    ));
                    let mut replies = BTreeMap::new();
                    replies.insert(self_node_id, new_state.build_snapshot());
                    rt.fence_phase = Some(FencePhase::Collecting {
                        rpc_seq,
                        fence,
                        epoch,
                        rf,
                        t_send: send_now,
                        needed_total: majority_quorum(rf),
                        replies,
                        max_guard_wait_ms: self_guard_wait_ms,
                        max_clock_ms: new_state.data().logical_clock_ms.max(ts_ms),
                        siblings,
                        deadline,
                    });
                }
                persist_guard.release();
                metrics.shard_fences_total.fetch_add(1, Ordering::Relaxed);
                for (sib_ref, reply) in reply_handlers {
                    sib_ref.tell(ClusterWireMessage::ShardFenceReq {
                        shard_id,
                        epoch,
                        fence,
                        as_of_ts_ms: ts_ms,
                        reply_to: reply,
                    });
                }
                self_ref.tell(Hosted::Message(ShardReplicaCommand::DrainReadyPrimaryWork));
            }),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn start_lease_renew(
        &self,
        context: &ActorContext<Hosted<ShardReplicaCommand>, Timed, Unstashed>,
        state: &ShardDurableState,
        rt: &mut ShardEphemeralRuntime,
        fence: Ballot,
        epoch: u64,
        siblings: &[SiblingReplica],
        rf: usize,
        deadline: Instant,
    ) -> Result<ShardEffect, ShardActorFault> {
        let ts_ms = rt
            .hlc
            .stamp(self.clock.as_ref(), state.data().logical_clock_ms);
        let rpc_seq = rt.next_rpc_seq()?;

        let mut reply_handlers = Vec::with_capacity(siblings.len());
        for sib in siblings {
            let reply = context.reply_to(move |reply: LeaseRenewReplyWire| {
                Hosted::Message(ShardReplicaCommand::LeaseRenewResponded { rpc_seq, reply })
            });
            reply_handlers.push((sib.node_ref.clone(), reply));
        }

        let already_persisted = state.promised_fence >= fence && state.epoch >= epoch;
        if already_persisted {
            let send_now = Instant::now();
            rt.fence_guard_until = Some(compute_grantor_guard_until(
                send_now,
                DEFAULT_LEASE_DURATION,
                DEFAULT_CLOCK_DRIFT_GUARD,
            ));
            let mut ok_nodes = BTreeSet::new();
            ok_nodes.insert(self.node_id);
            rt.lease_renew = Some(LeaseRenewState {
                rpc_seq,
                fence,
                rf,
                t_send: send_now,
                ok_nodes,
                deadline,
            });
            for (sib_ref, reply) in reply_handlers {
                sib_ref.tell(ClusterWireMessage::PrimaryLeaseRenew {
                    shard_id: self.shard_id,
                    epoch,
                    fence,
                    as_of_ts_ms: ts_ms,
                    reply_to: reply,
                });
            }
            return Ok(ShardEffect::none());
        }

        self.fast_view.invalidate();
        let persist_guard = self.fast_view.begin_persist();
        let runtime = self.runtime.clone();
        let self_node_id = self.node_id;
        let shard_id = self.shard_id;
        let self_ref = context.self_ref().clone();
        let event = ShardWalEvent::FencePromised {
            epoch,
            fence,
            as_of_ts_ms: ts_ms,
        };
        Ok(
            ShardEffect::persist(event).then(move |_new_state: &ShardDurableState| {
                // Capture immediately before outbound wire sends (preserving t_p_send <= t_a_recv)
                // so local fsync latency does not burn the lease before renew RPCs leave the node.
                let send_now = Instant::now();
                {
                    let mut rt = runtime.lock().expect("shard runtime lock poisoned");
                    rt.fence_guard_until = Some(compute_grantor_guard_until(
                        send_now,
                        DEFAULT_LEASE_DURATION,
                        DEFAULT_CLOCK_DRIFT_GUARD,
                    ));
                    let mut ok_nodes = BTreeSet::new();
                    ok_nodes.insert(self_node_id);
                    rt.lease_renew = Some(LeaseRenewState {
                        rpc_seq,
                        fence,
                        rf,
                        t_send: send_now,
                        ok_nodes,
                        deadline,
                    });
                }
                persist_guard.release();
                for (sib_ref, reply) in reply_handlers {
                    sib_ref.tell(ClusterWireMessage::PrimaryLeaseRenew {
                        shard_id,
                        epoch,
                        fence,
                        as_of_ts_ms: ts_ms,
                        reply_to: reply,
                    });
                }
                self_ref.tell(Hosted::Message(ShardReplicaCommand::DrainReadyPrimaryWork));
            }),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn activate_primary_fence(
        &self,
        context: &ActorContext<Hosted<ShardReplicaCommand>, Timed, Unstashed>,
        state: &ShardDurableState,
        rt: &mut ShardEphemeralRuntime,
        fence: Ballot,
        epoch: u64,
        t_send: Instant,
        siblings: Vec<SiblingReplica>,
    ) -> Result<ShardEffect, ShardActorFault> {
        rt.primary_fence = Some(fence);
        rt.primary_placement_epoch = epoch;
        if let Some(reply_to) = rt.pending_fence_reply.take() {
            reply_to.reply(ReplicaAckWire {
                shard_id: self.shard_id,
                epoch,
                from_node_id: self.node_id,
                ok: true,
            });
        }
        let lease_until = t_send + DEFAULT_LEASE_DURATION;
        if lease_until > Instant::now() + DEFAULT_CLOCK_DRIFT_GUARD {
            rt.primary_lease_until = Some(lease_until);
            rt.sync_fast_view(&self.fast_view, state, true, None);
            self.drain_one_pending_primary_action(context, state, rt)
        } else {
            rt.primary_lease_until = None;
            self.fast_view.invalidate();
            let rf = rt
                .pending_primary_actions
                .front()
                .map_or(1 + siblings.len(), |a| a.rf(1 + siblings.len()));
            let deadline = rt
                .pending_primary_actions
                .iter()
                .map(PendingPrimaryAction::deadline)
                .min()
                .unwrap_or_else(|| Instant::now() + Duration::from_secs(2));
            self.start_lease_renew(context, state, rt, fence, epoch, &siblings, rf, deadline)
        }
    }

    fn drain_one_pending_primary_action(
        &self,
        context: &ActorContext<Hosted<ShardReplicaCommand>, Timed, Unstashed>,
        state: &ShardDurableState,
        rt: &mut ShardEphemeralRuntime,
    ) -> Result<ShardEffect, ShardActorFault> {
        if rt.fence_phase.is_some() {
            return Ok(ShardEffect::none());
        }

        // 1. Drain one ready per-key queued write whose key is clean and token client idle.
        let clean_queued_key = rt
            .per_key_write_queue
            .iter()
            .find(|(k, q)| {
                !rt.primary_dirty_keys.contains_key(*k)
                    && q.front()
                        .is_some_and(|w| !rt.token_client_in_flight(w.token))
            })
            .map(|(k, _)| k.clone());
        if let Some(key) = clean_queued_key {
            let next_write = if let Some(q) = rt.per_key_write_queue.get_mut(&key) {
                let item = q.pop_front();
                if q.is_empty() {
                    rt.per_key_write_queue.remove(&key);
                }
                item
            } else {
                None
            };
            if let Some(w) = next_write {
                let eff = self.execute_primary_write(
                    context,
                    state,
                    rt,
                    w.epoch,
                    w.token,
                    w.op,
                    w.siblings,
                    w.replication,
                    w.deadline,
                    w.reply_to,
                )?;
                return Ok(eff);
            }
        }

        // 2. Drain pending primary actions; execute at most one ShardEffect::persist per turn.
        let mut deferred = VecDeque::new();
        let mut chosen_effect: Option<ShardEffect> = None;
        while let Some(action) = rt.pending_primary_actions.pop_front() {
            if chosen_effect.is_some() {
                deferred.push_back(action);
                continue;
            }
            match action {
                PendingPrimaryAction::Write {
                    epoch,
                    token,
                    op,
                    siblings,
                    replication,
                    deadline,
                    reply_to,
                } => {
                    chosen_effect = Some(self.execute_primary_write(
                        context,
                        state,
                        rt,
                        epoch,
                        token,
                        op,
                        siblings,
                        replication,
                        deadline,
                        reply_to,
                    )?);
                }
                PendingPrimaryAction::LocalRead {
                    epoch,
                    op,
                    siblings,
                    replication,
                    timeout,
                    deadline,
                    reply_to,
                } => {
                    if rt.primary_lease_until.is_none_or(|u| Instant::now() >= u) {
                        deferred.push_back(PendingPrimaryAction::LocalRead {
                            epoch,
                            op,
                            siblings,
                            replication,
                            timeout,
                            deadline,
                            reply_to,
                        });
                    } else {
                        self.execute_primary_local_read(
                            context, state, rt, epoch, op, deadline, reply_to,
                        );
                    }
                }
                PendingPrimaryAction::RemoteReadLease {
                    epoch,
                    from_node_id,
                    want_roster_lease,
                    key,
                    as_of_ts_ms,
                    op,
                    siblings,
                    replication,
                    deadline,
                    reply_to,
                } => {
                    if rt.primary_lease_until.is_none_or(|u| Instant::now() >= u)
                        || (want_roster_lease && rt.lease_renew.is_some())
                    {
                        deferred.push_back(PendingPrimaryAction::RemoteReadLease {
                            epoch,
                            from_node_id,
                            want_roster_lease,
                            key,
                            as_of_ts_ms,
                            op,
                            siblings,
                            replication,
                            deadline,
                            reply_to,
                        });
                    } else {
                        self.execute_primary_remote_read_lease(
                            context,
                            state,
                            rt,
                            epoch,
                            from_node_id,
                            want_roster_lease,
                            key,
                            as_of_ts_ms,
                            op,
                            deadline,
                            reply_to,
                        );
                    }
                }
                PendingPrimaryAction::PrimaryShardScan {
                    as_of_ts_ms,
                    query,
                    limits,
                    replication,
                    deadline,
                    reply_to,
                } => {
                    if rt.primary_lease_until.is_none_or(|u| Instant::now() >= u) {
                        deferred.push_back(PendingPrimaryAction::PrimaryShardScan {
                            as_of_ts_ms,
                            query,
                            limits,
                            replication,
                            deadline,
                            reply_to,
                        });
                    } else {
                        self.execute_primary_shard_scan(
                            context,
                            state,
                            rt,
                            as_of_ts_ms,
                            query,
                            limits,
                            deadline,
                            reply_to,
                        );
                    }
                }
            }
        }
        rt.pending_primary_actions = deferred;
        if chosen_effect.is_some()
            || (!rt.pending_primary_actions.is_empty()
                && rt.primary_lease_until.is_some_and(|u| Instant::now() < u))
        {
            // Continue draining remaining ready actions on the next mailbox turn.
            if chosen_effect.is_some() {
                context
                    .self_ref()
                    .tell(Hosted::Message(ShardReplicaCommand::DrainReadyPrimaryWork));
            }
        }
        Ok(chosen_effect.unwrap_or_else(ShardEffect::none))
    }

    #[allow(clippy::too_many_arguments)]
    fn execute_primary_write(
        &self,
        context: &ActorContext<Hosted<ShardReplicaCommand>, Timed, Unstashed>,
        state: &ShardDurableState,
        rt: &mut ShardEphemeralRuntime,
        epoch: u64,
        token: Option<IdempotencyToken>,
        op: DataCommand,
        siblings: Arc<[SiblingReplica]>,
        replication: ReplicationConfig,
        deadline: Instant,
        reply_to: PrimaryWriteReply,
    ) -> Result<ShardEffect, ShardActorFault> {
        let rf = replication.replication_factor.max(1);
        let needed_majority = majority_quorum(rf);
        if !has_quorum_capacity(state.reconfig_state.as_ref(), rf, self.node_id, &siblings) {
            rt.primary_lease_until = None;
            self.fast_view.invalidate();
            self.metrics
                .quorum_timeouts_total
                .fetch_add(1, Ordering::Relaxed);
            reply_to.reply(ClusterWireReply::quorum_timeout());
            return Ok(ShardEffect::none());
        }
        let Some(fence) = rt.primary_fence else {
            reply_to.reply(ClusterWireReply::quorum_timeout());
            return Ok(ShardEffect::none());
        };
        let key = op.key().to_vec();
        let token_conflict = token.is_some_and(|tok| {
            rt.inflight_slots
                .values()
                .any(|s| s.token_client_id == Some(tok.client_id))
        });
        if rt.primary_dirty_keys.contains_key(&key) || token_conflict {
            rt.per_key_write_queue
                .entry(key)
                .or_default()
                .push_back(QueuedKeyWrite {
                    epoch,
                    token,
                    op,
                    siblings,
                    replication,
                    deadline,
                    reply_to,
                });
            return Ok(ShardEffect::none());
        }

        let ts_ms = rt
            .hlc
            .stamp(self.clock.as_ref(), state.data().logical_clock_ms);
        // Audit bug #10: checked arithmetic on protocol sequence numbers.
        let seq = state
            .next_slot_seq
            .checked_add(1)
            .ok_or_else(|| ShardActorFault("next_slot_seq overflow".into()))?;
        let next_origin_seq = state
            .origin_seq
            .checked_add(1)
            .ok_or_else(|| ShardActorFault("origin_seq overflow".into()))?;
        let (next_stamp, proposed_state, outcome) = state.eval_primary_command(
            &key,
            ts_ms,
            state.max_stamp,
            self.node_id,
            next_origin_seq,
            token,
            op,
        )?;
        let proposed_stamp = proposed_state.stamp;
        let state_bincode = proposed_state.encode_bincode();

        let is_joint = state
            .reconfig_state
            .as_ref()
            .is_some_and(ShardReconfigState::is_joint);
        if needed_majority == 1 && !is_joint {
            let now = Instant::now();
            let mut events = Vec::with_capacity(2);
            if state.promised_fence < fence {
                events.push(ShardWalEvent::FencePromised {
                    epoch,
                    fence,
                    as_of_ts_ms: ts_ms,
                });
            }
            let sync_key = key.clone();
            events.push(ShardWalEvent::LinearizableSlotCommitted {
                epoch,
                fence,
                seq,
                origin_seq: next_origin_seq,
                max_stamp: next_stamp,
                key,
                as_of_ts_ms: ts_ms,
                state_bincode,
            });
            let persist_guard = self.fast_view.begin_persist();
            let fast_view = self.fast_view.clone();
            let runtime = self.runtime.clone();
            let metrics = self.metrics.clone();
            let self_ref = context.self_ref().clone();
            return Ok(
                ShardEffect::persist_all(events).then(move |new_state: &ShardDurableState| {
                    let should_drain = {
                        let mut rt = runtime.lock().expect("shard runtime lock poisoned");
                        rt.primary_lease_until = Some(now + DEFAULT_LEASE_DURATION);
                        rt.sync_fast_view(&fast_view, new_state, false, Some(&sync_key));
                        rt.has_runnable_primary_work()
                    };
                    persist_guard.release();
                    metrics
                        .fast_path_writes_total
                        .fetch_add(1, Ordering::Relaxed);
                    metrics
                        .quorum_writes_completed
                        .fetch_add(1, Ordering::Relaxed);
                    reply_to.reply_data_result(outcome);
                    if should_drain {
                        self_ref.tell(Hosted::Message(ShardReplicaCommand::DrainReadyPrimaryWork));
                    }
                }),
            );
        }

        let rpc_seq = rt.next_rpc_seq()?;
        let reply_handlers = if self.lin_repl_batcher.is_none() {
            let mut handlers = Vec::with_capacity(siblings.len());
            for sib in siblings.iter() {
                let reply = context.reply_to(move |reply: SlotAcceptReplyWire| {
                    Hosted::Message(ShardReplicaCommand::SlotAcceptResponded {
                        seq,
                        rpc_seq,
                        reply,
                    })
                });
                handlers.push((sib.node_ref.clone(), reply));
            }
            Some(handlers)
        } else {
            None
        };

        // Spec 0023 Wave 1 & Wave 2 (REQ-SWP-002, REQ-SWP-003): overlap local
        // LinearizableSlotAccepted persist with outbound sibling accepts. Capture send_now
        // strictly before wire dispatch (preserving t_p_send <= t_a_recv), arm fast_view
        // persist fence & dirty hold before dispatch, and leave acked_nodes EMPTY until
        // local ShardEffect::persist completes!
        let persist_guard = self.fast_view.begin_persist();
        let send_now = Instant::now();
        rt.fence_guard_until = Some(compute_grantor_guard_until(
            send_now,
            DEFAULT_LEASE_DURATION,
            DEFAULT_CLOCK_DRIFT_GUARD,
        ));
        rt.primary_dirty_keys
            .entry(key.clone())
            .or_default()
            .insert(seq);
        rt.inflight_slots.insert(
            seq,
            InflightSlotWrite {
                rpc_seq,
                epoch,
                fence,
                seq,
                rf,
                key: key.clone(),
                token_client_id: token.map(|t| t.client_id),
                t_send: send_now,
                needed_majority,
                acked_nodes: SmallU64Set::new(),
                lease_requesters: SmallU64Set::new(),
                stamp: proposed_stamp,
                state_bincode: state_bincode.clone(),
                outcome,
                siblings,
                deadline,
                reply_to,
            },
        );
        rt.sync_fast_view(&self.fast_view, state, false, None);

        let shard_id = self.shard_id;
        let self_ref = context.self_ref().clone();
        if let Some(ref batcher) = self.lin_repl_batcher {
            if let Some(slot_ref) = rt.inflight_slots.get(&seq) {
                for sib in slot_ref.siblings.iter() {
                    batcher.enqueue_accept(
                        sib.node_id,
                        sib.node_ref.clone(),
                        LinearizableSlotAcceptEntryWire {
                            shard_id,
                            epoch,
                            fence,
                            seq,
                            key: key.clone(),
                            as_of_ts_ms: ts_ms,
                            state_bincode: state_bincode.clone(),
                        },
                        next_stamp,
                        self_ref.clone(),
                        rpc_seq,
                    );
                }
            }
        } else if let Some(handlers) = reply_handlers {
            for (sib_ref, reply) in handlers {
                sib_ref.tell(ClusterWireMessage::LinearizableSlotAccept {
                    shard_id,
                    epoch,
                    fence,
                    seq,
                    key: key.clone(),
                    as_of_ts_ms: ts_ms,
                    state_bincode: state_bincode.clone(),
                    reply_to: reply,
                });
            }
        }

        let fast_view = self.fast_view.clone();
        let runtime = self.runtime.clone();
        let self_node_id = self.node_id;
        let event = ShardWalEvent::LinearizableSlotAccepted {
            epoch,
            fence,
            seq,
            origin_seq: next_origin_seq,
            max_stamp: next_stamp,
            key,
            as_of_ts_ms: ts_ms,
            state_bincode,
        };
        Ok(
            ShardEffect::persist(event).then(move |new_state: &ShardDurableState| {
                let should_drain = {
                    let mut rt = runtime.lock().expect("shard runtime lock poisoned");
                    if let Some(slot) = rt.inflight_slots.get_mut(&seq) {
                        if slot.rpc_seq == rpc_seq {
                            slot.acked_nodes.insert(self_node_id);
                        }
                    }
                    rt.sync_fast_view(&fast_view, new_state, false, None);
                    rt.has_runnable_primary_work()
                };
                persist_guard.release();
                if should_drain {
                    self_ref.tell(Hosted::Message(ShardReplicaCommand::DrainReadyPrimaryWork));
                }
            }),
        )
    }

    /// Execute a coalesced batch of primary linearizable writes in a single
    /// `ShardEffect::persist_all` (`Spec 0023 Wave 3`, `P1-3`).
    ///
    /// Threads running `(next_slot_seq, origin_seq, max_stamp, logical_clock_ms)`
    /// across entries, serializes same-key writes via `per_key_write_queue`, and
    /// serializes tokenized writes (`token.is_some()`) by `client_id` across both
    /// `inflight_slots` and earlier batch entries so `DedupTable` checks never observe
    /// stale state.
    fn execute_primary_write_batch(
        &self,
        context: &ActorContext<Hosted<ShardReplicaCommand>, Timed, Unstashed>,
        state: &ShardDurableState,
        rt: &mut ShardEphemeralRuntime,
        items: Vec<PrimaryWriteBatchItem>,
        permit: Option<CoalescerBatchPermit>,
    ) -> Result<ShardEffect, ShardActorFault> {
        if items.is_empty() {
            drop(permit);
            return Ok(ShardEffect::none());
        }
        let is_joint = state
            .reconfig_state
            .as_ref()
            .is_some_and(ShardReconfigState::is_joint);

        // First validate fencing / quorum capacity across items; if fencing is required,
        // enqueue into pending_primary_actions and start one fence cleanly.
        let mut runnable: Vec<PrimaryWriteBatchItem> = Vec::with_capacity(items.len());
        let mut fence_trigger: Option<(u64, Vec<SiblingReplica>, usize, Instant)> = None;
        for item in items {
            let rf = item.replication.replication_factor.max(1);
            if !has_quorum_capacity(
                state.reconfig_state.as_ref(),
                rf,
                self.node_id,
                &item.siblings,
            ) {
                rt.primary_lease_until = None;
                self.fast_view.invalidate();
                self.metrics
                    .quorum_timeouts_total
                    .fetch_add(1, Ordering::Relaxed);
                item.reply_to.reply(ClusterWireReply::quorum_timeout());
                continue;
            }
            let needs_fence = (rf > 1 || is_joint)
                && (rt.primary_fence.is_none() || rt.primary_placement_epoch < item.epoch);
            if needs_fence || rt.fence_phase.is_some() {
                if fence_trigger.is_none() && rt.fence_phase.is_none() {
                    fence_trigger = Some((item.epoch, item.siblings.to_vec(), rf, item.deadline));
                }
                rt.pending_primary_actions.push_back(PendingPrimaryAction::Write {
                    epoch: item.epoch,
                    token: item.token,
                    op: item.op,
                    siblings: item.siblings,
                    replication: item.replication,
                    deadline: item.deadline,
                    reply_to: item.reply_to,
                });
                continue;
            }
            if rt.primary_fence.is_none() && rf == 1 && !is_joint {
                let single_fence =
                    Ballot::try_next_fence_above(state.promised_fence, item.epoch, self.node_id)
                        .ok_or_else(|| ShardActorFault("ballot round overflow".into()))?;
                rt.primary_fence = Some(single_fence);
                rt.primary_placement_epoch = item.epoch;
            }
            runnable.push(item);
        }

        if let Some((f_epoch, f_siblings, f_rf, f_deadline)) = fence_trigger {
            // Re-queue any runnable items behind the fence.
            for item in runnable {
                rt.pending_primary_actions.push_back(PendingPrimaryAction::Write {
                    epoch: item.epoch,
                    token: item.token,
                    op: item.op,
                    siblings: item.siblings,
                    replication: item.replication,
                    deadline: item.deadline,
                    reply_to: item.reply_to,
                });
            }
            drop(permit);
            return self.start_fence(
                context,
                state,
                rt,
                f_epoch,
                Ballot::ZERO,
                f_siblings,
                f_rf,
                f_deadline,
            );
        }

        if runnable.is_empty() {
            drop(permit);
            return Ok(ShardEffect::none());
        }

        let Some(fence) = rt.primary_fence else {
            for item in runnable {
                item.reply_to.reply(ClusterWireReply::quorum_timeout());
            }
            drop(permit);
            return Ok(ShardEffect::none());
        };

        // Track running protocol counters and collision guards across the batch (P1-3).
        let mut running_slot_seq = state.next_slot_seq;
        let mut running_origin_seq = state.origin_seq;
        let mut running_max_stamp = state.max_stamp;
        let mut running_clock_ms = state.logical_clock_ms();
        let track_batch_keys = runnable.len() > 1;
        let has_any_tokens = runnable.iter().any(|it| it.token.is_some());
        let mut batch_claimed_keys: BTreeSet<Vec<u8>> = BTreeSet::new();
        let mut active_token_clients: BTreeSet<u64> = if has_any_tokens {
            rt.inflight_slots
                .values()
                .filter_map(|s| s.token_client_id)
                .collect()
        } else {
            BTreeSet::new()
        };

        let mut events: Vec<ShardWalEvent> = Vec::with_capacity(runnable.len() + 1);
        let mut single_node_replies: Vec<(PrimaryWriteReply, Result<DataResponse, DataError>)> =
            Vec::new();
        let mut single_node_fence_emitted = state.promised_fence >= fence;
        let mut replicated_slots: Vec<(u64, u64)> = Vec::with_capacity(runnable.len());
        let mut outbound_single_rpcs: Vec<(
            ActorRef<ClusterWireMessage>,
            u64,
            u64,
            Vec<u8>,
            u64,
            Vec<u8>,
            ReplyTo<SlotAcceptReplyWire>,
        )> = Vec::new();

        let send_now = Instant::now();
        let shard_id = self.shard_id;
        let self_ref = context.self_ref().clone();
        let mut any_replicated = false;
        let persist_guard = self.fast_view.begin_persist();

        for item in runnable {
            let key = item.op.key().to_vec();
            let token_conflict = has_any_tokens
                && item
                    .token
                    .is_some_and(|t| active_token_clients.contains(&t.client_id));
            if rt.primary_dirty_keys.contains_key(&key)
                || (track_batch_keys && batch_claimed_keys.contains(&key))
                || token_conflict
            {
                rt.per_key_write_queue
                    .entry(key)
                    .or_default()
                    .push_back(QueuedKeyWrite {
                        epoch: item.epoch,
                        token: item.token,
                        op: item.op,
                        siblings: item.siblings,
                        replication: item.replication,
                        deadline: item.deadline,
                        reply_to: item.reply_to,
                    });
                continue;
            }

            let rf = item.replication.replication_factor.max(1);
            let needed_majority = majority_quorum(rf);
            let ts_ms = rt.hlc.stamp(self.clock.as_ref(), running_clock_ms);
            running_clock_ms = running_clock_ms.max(ts_ms);
            let seq = running_slot_seq
                .checked_add(1)
                .ok_or_else(|| ShardActorFault("next_slot_seq overflow".into()))?;
            let next_origin_seq = running_origin_seq
                .checked_add(1)
                .ok_or_else(|| ShardActorFault("origin_seq overflow".into()))?;
            let (next_stamp, proposed_state, outcome) = state.eval_primary_command(
                &key,
                ts_ms,
                running_max_stamp,
                self.node_id,
                next_origin_seq,
                item.token,
                item.op,
            )?;
            let proposed_stamp = proposed_state.stamp;
            let state_bincode = proposed_state.encode_bincode();

            running_slot_seq = seq;
            running_origin_seq = next_origin_seq;
            running_max_stamp = next_stamp;
            if track_batch_keys {
                batch_claimed_keys.insert(key.clone());
            }
            if let Some(tok) = item.token {
                active_token_clients.insert(tok.client_id);
            }

            if needed_majority == 1 && !is_joint {
                if !single_node_fence_emitted {
                    events.push(ShardWalEvent::FencePromised {
                        epoch: item.epoch,
                        fence,
                        as_of_ts_ms: ts_ms,
                    });
                    single_node_fence_emitted = true;
                }
                events.push(ShardWalEvent::LinearizableSlotCommitted {
                    epoch: item.epoch,
                    fence,
                    seq,
                    origin_seq: next_origin_seq,
                    max_stamp: next_stamp,
                    key,
                    as_of_ts_ms: ts_ms,
                    state_bincode,
                });
                single_node_replies.push((item.reply_to, outcome));
                continue;
            }

            any_replicated = true;
            let rpc_seq = rt.next_rpc_seq()?;
            rt.primary_dirty_keys
                .entry(key.clone())
                .or_default()
                .insert(seq);
            rt.inflight_slots.insert(
                seq,
                InflightSlotWrite {
                    rpc_seq,
                    epoch: item.epoch,
                    fence,
                    seq,
                    rf,
                    key: key.clone(),
                    token_client_id: item.token.map(|t| t.client_id),
                    t_send: send_now,
                    needed_majority,
                    acked_nodes: SmallU64Set::new(),
                    lease_requesters: SmallU64Set::new(),
                    stamp: proposed_stamp,
                    state_bincode: state_bincode.clone(),
                    outcome,
                    siblings: item.siblings,
                    deadline: item.deadline,
                    reply_to: item.reply_to,
                },
            );
            if let Some(ref batcher) = self.lin_repl_batcher {
                if let Some(slot_ref) = rt.inflight_slots.get(&seq) {
                    for sib in slot_ref.siblings.iter() {
                        batcher.enqueue_accept(
                            sib.node_id,
                            sib.node_ref.clone(),
                            LinearizableSlotAcceptEntryWire {
                                shard_id,
                                epoch: item.epoch,
                                fence,
                                seq,
                                key: key.clone(),
                                as_of_ts_ms: ts_ms,
                                state_bincode: state_bincode.clone(),
                            },
                            next_stamp,
                            self_ref.clone(),
                            rpc_seq,
                        );
                    }
                }
            } else if let Some(slot_ref) = rt.inflight_slots.get(&seq) {
                for sib in slot_ref.siblings.iter() {
                    let reply = context.reply_to(move |reply: SlotAcceptReplyWire| {
                        Hosted::Message(ShardReplicaCommand::SlotAcceptResponded {
                            seq,
                            rpc_seq,
                            reply,
                        })
                    });
                    outbound_single_rpcs.push((
                        sib.node_ref.clone(),
                        item.epoch,
                        seq,
                        key.clone(),
                        ts_ms,
                        state_bincode.clone(),
                        reply,
                    ));
                }
            }
            events.push(ShardWalEvent::LinearizableSlotAccepted {
                epoch: item.epoch,
                fence,
                seq,
                origin_seq: next_origin_seq,
                max_stamp: next_stamp,
                key,
                as_of_ts_ms: ts_ms,
                state_bincode,
            });
            replicated_slots.push((seq, rpc_seq));
        }

        if events.is_empty() {
            drop(persist_guard);
            drop(permit);
            return Ok(ShardEffect::none());
        }

        if any_replicated {
            rt.fence_guard_until = Some(compute_grantor_guard_until(
                send_now,
                DEFAULT_LEASE_DURATION,
                DEFAULT_CLOCK_DRIFT_GUARD,
            ));
            rt.sync_fast_view(&self.fast_view, state, false, None);
        }

        for (sib_ref, epoch, seq, key, ts_ms, state_bincode, reply) in outbound_single_rpcs {
            sib_ref.tell(ClusterWireMessage::LinearizableSlotAccept {
                shard_id,
                epoch,
                fence,
                seq,
                key,
                as_of_ts_ms: ts_ms,
                state_bincode,
                reply_to: reply,
            });
        }

        let fast_view = self.fast_view.clone();
        let runtime = self.runtime.clone();
        let metrics = self.metrics.clone();
        let self_node_id = self.node_id;
        let has_single_node = !single_node_replies.is_empty();
        Ok(
            ShardEffect::persist_all(events).then(move |new_state: &ShardDurableState| {
                let should_drain = {
                    let mut rt = runtime.lock().expect("shard runtime lock poisoned");
                    if has_single_node {
                        rt.primary_lease_until = Some(send_now + DEFAULT_LEASE_DURATION);
                    }
                    for (seq, rpc_seq) in replicated_slots {
                        if let Some(slot) = rt.inflight_slots.get_mut(&seq) {
                            if slot.rpc_seq == rpc_seq {
                                slot.acked_nodes.insert(self_node_id);
                            }
                        }
                    }
                    if has_single_node {
                        rt.sync_fast_view(&fast_view, new_state, false, None);
                    }
                    rt.has_runnable_primary_work()
                };
                persist_guard.release();
                if has_single_node {
                    let n = single_node_replies.len() as u64;
                    metrics
                        .fast_path_writes_total
                        .fetch_add(n, Ordering::Relaxed);
                    metrics
                        .quorum_writes_completed
                        .fetch_add(n, Ordering::Relaxed);
                    for (reply_to, outcome) in single_node_replies {
                        reply_to.reply_data_result(outcome);
                    }
                }
                // Release permit after persist completes so any concurrent same-shard arrivals
                // flush immediately as one coalesced batch (P1-3).
                drop(permit);
                if should_drain {
                    self_ref.tell(Hosted::Message(ShardReplicaCommand::DrainReadyPrimaryWork));
                }
            }),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn execute_primary_local_read(
        &self,
        context: &ActorContext<Hosted<ShardReplicaCommand>, Timed, Unstashed>,
        state: &ShardDurableState,
        rt: &mut ShardEphemeralRuntime,
        epoch: u64,
        op: DataCommand,
        deadline: Instant,
        reply_to: ReplyTo<ClusterWireReply>,
    ) {
        let key = op.key().to_vec();
        let ts_ms = rt
            .hlc
            .stamp(self.clock.as_ref(), state.logical_clock_ms());
        if rt.primary_dirty_keys.contains_key(&key) {
            self.metrics
                .held_reads_total
                .fetch_add(1, Ordering::Relaxed);
            let hold_until = rt.primary_lease_until.map_or(deadline, |u| u.min(deadline));
            rt.held_reads.entry(key).or_default().push(HeldLocalRead {
                op,
                as_of_ts_ms: ts_ms,
                epoch,
                want_lease: false,
                primary_peer: None,
                hold_until,
                deadline,
                target: HeldReadTarget::Client { reply_to },
            });
            self.arm_next_deadline_timer(context, rt);
            return;
        }
        if !self.fast_view.is_fast_ready() {
            rt.sync_fast_view(&self.fast_view, state, false, None);
        }
        let outcome = state.data().read_at(ts_ms, &op);
        self.metrics
            .local_lease_reads_total
            .fetch_add(1, Ordering::Relaxed);
        self.metrics
            .quorum_reads_completed
            .fetch_add(1, Ordering::Relaxed);
        reply_to.reply(ClusterWireReply::from_data_result(&outcome));
    }

    #[allow(clippy::too_many_arguments)]
    fn execute_primary_remote_read_lease(
        &self,
        context: &ActorContext<Hosted<ShardReplicaCommand>, Timed, Unstashed>,
        state: &ShardDurableState,
        rt: &mut ShardEphemeralRuntime,
        epoch: u64,
        from_node_id: ClusterNodeId,
        want_roster_lease: bool,
        key: Vec<u8>,
        as_of_ts_ms: u64,
        op: DataCommand,
        deadline: Instant,
        reply_to: ReplyTo<PrimaryReadLeaseReplyWire>,
    ) {
        let Some(fence) = rt.primary_fence else {
            reply_to.reply(PrimaryReadLeaseReplyWire {
                shard_id: self.shard_id,
                ok: false,
                promised_fence: state.promised_fence,
                active_fence: Ballot::ZERO,
                committed_seq: 0,
                granted_lease_ms: 0,
                logical_clock_ms: state.data().logical_clock_ms,
                reply: ClusterWireReply::quorum_timeout(),
                sync_snapshot_bincode: Vec::new(),
            });
            return;
        };
        let _ = rt.hlc.observe_floor(as_of_ts_ms);
        let effective_ts = state
            .data()
            .logical_clock_ms
            .max(as_of_ts_ms)
            .max(rt.hlc.last_stamped_ms());

        if rt.primary_dirty_keys.contains_key(&key) {
            self.metrics
                .held_reads_total
                .fetch_add(1, Ordering::Relaxed);
            let hold_until = rt.primary_lease_until.map_or(deadline, |u| u.min(deadline));
            rt.held_reads.entry(key).or_default().push(HeldLocalRead {
                op,
                as_of_ts_ms: effective_ts,
                epoch,
                want_lease: want_roster_lease,
                primary_peer: None,
                hold_until,
                deadline,
                target: HeldReadTarget::RemoteLease {
                    from_node_id,
                    want_roster_lease,
                    fence,
                    reply_to,
                },
            });
            self.arm_next_deadline_timer(context, rt);
            return;
        }

        let outcome = state.data().read_at(effective_ts, &op);
        // Audit bug #2: single Instant::now() capture for grant_ms and roster_guards.
        let now = Instant::now();
        let (grant_ms, sync_snapshot_bincode) = if want_roster_lease && rt.inflight_slots.is_empty()
        {
            let gm = rt
                .primary_lease_until
                .and_then(|u| compute_sublease_grant_ms(now, u, DEFAULT_CLOCK_DRIFT_GUARD))
                .unwrap_or(0);
            if gm > 0 {
                rt.roster_guards.insert(
                    from_node_id,
                    now + Duration::from_millis(gm) + DEFAULT_CLOCK_DRIFT_GUARD,
                );
                (
                    gm,
                    bincode::serialize(&state.build_snapshot())
                        .expect("ShardReplicaSnapshot serializes"),
                )
            } else {
                (0, Vec::new())
            }
        } else {
            (0, Vec::new())
        };

        reply_to.reply(PrimaryReadLeaseReplyWire {
            shard_id: self.shard_id,
            ok: true,
            promised_fence: state.promised_fence,
            active_fence: fence,
            committed_seq: state.committed_seq,
            granted_lease_ms: grant_ms,
            logical_clock_ms: state.data().logical_clock_ms.max(effective_ts),
            reply: ClusterWireReply::from_data_result(&outcome),
            sync_snapshot_bincode,
        });
    }

    fn try_commit_inflight_slot(
        &self,
        context: &ActorContext<Hosted<ShardReplicaCommand>, Timed, Unstashed>,
        state: &ShardDurableState,
        rt: &mut ShardEphemeralRuntime,
        seq: u64,
    ) -> ShardEffect {
        self.try_commit_inflight_slots(context, state, rt, &[seq])
    }

    fn try_commit_inflight_slots(
        &self,
        context: &ActorContext<Hosted<ShardReplicaCommand>, Timed, Unstashed>,
        state: &ShardDurableState,
        rt: &mut ShardEphemeralRuntime,
        candidate_seqs: &[u64],
    ) -> ShardEffect {
        if candidate_seqs.is_empty() {
            return ShardEffect::none();
        }
        let mut active_roster = SmallU64Set::new();
        if !rt.roster_guards.is_empty() {
            let now = Instant::now();
            rt.roster_guards.retain(|_, &mut until| until > now);
            for &id in rt.roster_guards.keys() {
                active_roster.insert(id);
            }
        }
        let mut ready_seqs: Vec<u64> = Vec::with_capacity(candidate_seqs.len());
        for &seq in candidate_seqs {
            if ready_seqs.contains(&seq) {
                continue;
            }
            let ready = rt.inflight_slots.get(&seq).is_some_and(|slot| {
                quorum_and_roster_satisfied_small(
                    state.reconfig_state.as_ref(),
                    slot.rf,
                    &slot.acked_nodes,
                    &active_roster,
                )
            });
            if ready {
                ready_seqs.push(seq);
            }
        }
        if ready_seqs.is_empty() {
            return ShardEffect::none();
        }
        let mut events = Vec::with_capacity(ready_seqs.len());
        let mut committed_slots: Vec<(InflightSlotWrite, Vec<u8>)> =
            Vec::with_capacity(ready_seqs.len());
        let mut effective_clock_ms = state.logical_clock_ms();
        for seq in ready_seqs {
            let mut slot = rt.inflight_slots.remove(&seq).expect("checked ready");
            let slot_id = SlotId {
                fence: slot.fence,
                seq: slot.seq,
            };
            let has_local_accept = state
                .lin_keys
                .get(slot.key.as_slice())
                .and_then(|lk| lk.pending_accepted.as_deref())
                .is_some_and(|(s, _)| *s == slot_id);
            let needs_full_bincode = !has_local_accept
                || slot
                    .siblings
                    .iter()
                    .any(|sib| !slot.acked_nodes.contains(&sib.node_id));
            let state_bincode = if needs_full_bincode {
                std::mem::take(&mut slot.state_bincode)
            } else {
                Vec::new()
            };
            let local_state_bincode = if has_local_accept {
                Vec::new()
            } else {
                state_bincode.clone()
            };
            let ts_ms = effective_clock_ms.max(slot.stamp.hlc_ts_ms);
            effective_clock_ms = ts_ms;
            events.push(ShardWalEvent::LinearizableSlotCommitted {
                epoch: slot.epoch,
                fence: slot.fence,
                seq: slot.seq,
                origin_seq: slot.stamp.origin_seq,
                max_stamp: slot.stamp,
                key: slot.key.clone(),
                as_of_ts_ms: ts_ms,
                state_bincode: local_state_bincode,
            });
            committed_slots.push((slot, state_bincode));
        }

        let persist_guard = self.fast_view.begin_persist();
        let fast_view = self.fast_view.clone();
        let runtime = self.runtime.clone();
        let metrics = self.metrics.clone();
        let lin_repl_batcher = self.lin_repl_batcher.clone();
        let shard_id = self.shard_id;
        let self_ref = context.self_ref().clone();

        ShardEffect::persist_all(events).then(move |new_state: &ShardDurableState| {
            let commit_now = Instant::now();
            let n_committed = committed_slots.len() as u64;
            let mut sib_msgs: Vec<(
                ClusterNodeId,
                ActorRef<ClusterWireMessage>,
                LinearizableSlotCommitEntryWire,
            )> = Vec::with_capacity(committed_slots.len().saturating_mul(2));
            let mut replies: Vec<(PrimaryWriteReply, Result<DataResponse, DataError>)> =
                Vec::with_capacity(committed_slots.len());
            let should_drain = {
                let mut rt = runtime.lock().expect("shard runtime lock poisoned");
                let mut any_became_clean = false;
                for (slot, state_bincode) in committed_slots {
                    let new_lease_until = slot.t_send + DEFAULT_LEASE_DURATION;
                    rt.primary_lease_until = Some(
                        rt.primary_lease_until
                            .map_or(new_lease_until, |cur| cur.max(new_lease_until)),
                    );
                    let grant_ms = rt
                        .primary_lease_until
                        .and_then(|u| {
                            compute_sublease_grant_ms(commit_now, u, DEFAULT_CLOCK_DRIFT_GUARD)
                        })
                        .unwrap_or(0);
                    for sib in slot.siblings.iter() {
                        let sib_grant =
                            if grant_ms > 0 && slot.lease_requesters.contains(&sib.node_id) {
                                rt.roster_guards.insert(
                                    sib.node_id,
                                    commit_now
                                        + Duration::from_millis(grant_ms)
                                        + DEFAULT_CLOCK_DRIFT_GUARD,
                                );
                                grant_ms
                            } else {
                                0
                            };
                        let sib_state = if slot.acked_nodes.contains(&sib.node_id) {
                            Vec::new()
                        } else {
                            state_bincode.clone()
                        };
                        sib_msgs.push((
                            sib.node_id,
                            sib.node_ref.clone(),
                            LinearizableSlotCommitEntryWire {
                                shard_id,
                                epoch: slot.epoch,
                                fence: slot.fence,
                                seq: slot.seq,
                                key: slot.key.clone(),
                                state_bincode: sib_state,
                                granted_lease_ms: sib_grant,
                            },
                        ));
                    }
                    let became_clean = if let Some(seqs) = rt.primary_dirty_keys.get_mut(&slot.key)
                    {
                        seqs.remove(&slot.seq);
                        if seqs.is_empty() {
                            rt.primary_dirty_keys.remove(&slot.key);
                            true
                        } else {
                            false
                        }
                    } else {
                        true
                    };
                    if became_clean {
                        any_became_clean = true;
                        Self::answer_held_reads_for_key_in(
                            shard_id, &metrics, new_state, &mut rt, &slot.key,
                        );
                    }
                    replies.push((slot.reply_to, slot.outcome));
                }
                if any_became_clean {
                    Self::answer_ready_held_range_scans(shard_id, &metrics, new_state, &mut rt);
                }
                rt.sync_fast_view(&fast_view, new_state, false, None);
                rt.has_runnable_primary_work()
            };
            persist_guard.release();
            if let Some(ref batcher) = lin_repl_batcher {
                for (sib_node_id, sib_ref, entry) in sib_msgs {
                    batcher.enqueue_commit(sib_node_id, sib_ref, entry);
                }
            } else {
                for (_, sib_ref, entry) in sib_msgs {
                    sib_ref.tell(ClusterWireMessage::LinearizableSlotCommit {
                        shard_id: entry.shard_id,
                        epoch: entry.epoch,
                        fence: entry.fence,
                        seq: entry.seq,
                        key: entry.key,
                        state_bincode: entry.state_bincode,
                        granted_lease_ms: entry.granted_lease_ms,
                    });
                }
            }
            metrics
                .fast_path_writes_total
                .fetch_add(n_committed, Ordering::Relaxed);
            metrics
                .quorum_writes_completed
                .fetch_add(n_committed, Ordering::Relaxed);
            for (reply_to, outcome) in replies {
                reply_to.reply_data_result(outcome);
            }
            if should_drain {
                self_ref.tell(Hosted::Message(ShardReplicaCommand::DrainReadyPrimaryWork));
            }
        })
    }

    fn sweep_expired(
        &self,
        context: &ActorContext<Hosted<ShardReplicaCommand>, Timed, Unstashed>,
        state: &ShardDurableState,
        rt: &mut ShardEphemeralRuntime,
    ) -> Result<ShardEffect, ShardActorFault> {
        let now = Instant::now();
        rt.prune_expired(now);

        let expired_writes: Vec<u64> = rt
            .pending_writes
            .iter()
            .filter(|(_, p)| p.deadline <= now)
            .map(|(seq, _)| *seq)
            .collect();
        for seq in expired_writes {
            if let Some(pending) = rt.pending_writes.remove(&seq) {
                self.metrics
                    .quorum_timeouts_total
                    .fetch_add(1, Ordering::Relaxed);
                pending.reply_to.reply(ClusterWireReply::quorum_timeout());
            }
        }
        let expired_reads: Vec<u64> = rt
            .pending_reads
            .iter()
            .filter(|(_, p)| p.deadline <= now)
            .map(|(seq, _)| *seq)
            .collect();
        for seq in expired_reads {
            if let Some(pending) = rt.pending_reads.remove(&seq) {
                self.metrics
                    .quorum_timeouts_total
                    .fetch_add(1, Ordering::Relaxed);
                pending.reply_to.reply(ClusterWireReply::quorum_timeout());
            }
        }

        let mut effect = ShardEffect::none();

        // Handle FencePhase completion (WaitingGuard) or timeout (Collecting/Sealing).
        let fence_action = match &rt.fence_phase {
            Some(FencePhase::Collecting { deadline, .. }) if *deadline <= now => Some(false),
            Some(FencePhase::Sealing { deadline, .. }) if *deadline <= now => Some(false),
            Some(FencePhase::WaitingGuard { deadline, .. }) if *deadline <= now => Some(false),
            Some(FencePhase::WaitingGuard { activate_at, .. }) if *activate_at <= now => Some(true),
            _ => None,
        };
        if let Some(should_activate) = fence_action {
            if let Some(phase) = rt.fence_phase.take() {
                if should_activate {
                    if let FencePhase::WaitingGuard {
                        fence,
                        epoch,
                        t_send,
                        siblings,
                        ..
                    } = phase
                    {
                        effect = self.activate_primary_fence(
                            context, state, rt, fence, epoch, t_send, siblings,
                        )?;
                    }
                } else {
                    self.metrics
                        .quorum_timeouts_total
                        .fetch_add(1, Ordering::Relaxed);
                    while let Some(act) = rt.pending_primary_actions.pop_front() {
                        act.fail_timeout();
                    }
                }
            }
        }

        // Handle LeaseRenewState timeout.
        if rt.lease_renew.as_ref().is_some_and(|r| r.deadline <= now) {
            rt.lease_renew = None;
            rt.primary_lease_until = None;
            self.fast_view.invalidate();
            self.metrics
                .quorum_timeouts_total
                .fetch_add(1, Ordering::Relaxed);
            while let Some(act) = rt.pending_primary_actions.pop_front() {
                act.fail_timeout();
            }
        }

        // Commit all ready inflight slots that waited only on a now-expired roster guard.
        let inflight_seqs: Vec<u64> = rt.inflight_slots.keys().copied().collect();
        if effect.events_is_empty() && !inflight_seqs.is_empty() {
            let candidate = self.try_commit_inflight_slots(context, state, rt, &inflight_seqs);
            if !candidate.events_is_empty() {
                effect = candidate;
            }
        }

        // Timeout any remaining expired inflight slots.
        let timed_out_slots: Vec<u64> = rt
            .inflight_slots
            .iter()
            .filter(|(_, s)| s.deadline <= now)
            .map(|(seq, _)| *seq)
            .collect();
        for seq in timed_out_slots {
            if let Some(slot) = rt.inflight_slots.remove(&seq) {
                if let Some(seqs) = rt.primary_dirty_keys.get_mut(&slot.key) {
                    seqs.remove(&slot.seq);
                    if seqs.is_empty() {
                        rt.primary_dirty_keys.remove(&slot.key);
                        Self::answer_ready_held_range_scans(self.shard_id, &self.metrics, state, rt);
                    }
                }
                self.metrics
                    .quorum_timeouts_total
                    .fetch_add(1, Ordering::Relaxed);
                slot.reply_to.reply(ClusterWireReply::quorum_timeout());
            }
        }

        if !rt.held_range_scans.is_empty() {
            let held = std::mem::take(&mut rt.held_range_scans);
            let mut keep = Vec::new();
            for h in held {
                if h.deadline <= now {
                    self.metrics
                        .quorum_timeouts_total
                        .fetch_add(1, Ordering::Relaxed);
                    h.reply_to.reply(PrimaryShardScanReplyWire {
                        shard_id: self.shard_id,
                        ok: false,
                        timed_out: true,
                        response_frame: Vec::new(),
                    });
                } else {
                    keep.push(h);
                }
            }
            rt.held_range_scans = keep;
        }

        // Escalate or time out held reads whose lease/hold window expired.
        let hold_keys: Vec<Vec<u8>> = rt.held_reads.keys().cloned().collect();
        for key in hold_keys {
            let Some(holds) = rt.held_reads.remove(&key) else {
                continue;
            };
            let mut keep = Vec::new();
            for h in holds {
                if h.deadline <= now {
                    self.metrics
                        .quorum_timeouts_total
                        .fetch_add(1, Ordering::Relaxed);
                    match h.target {
                        HeldReadTarget::Client { reply_to } => {
                            reply_to.reply(ClusterWireReply::quorum_timeout());
                        }
                        HeldReadTarget::RemoteLease { reply_to, .. } => {
                            reply_to.reply(PrimaryReadLeaseReplyWire {
                                shard_id: self.shard_id,
                                ok: false,
                                promised_fence: state.promised_fence,
                                active_fence: Ballot::ZERO,
                                committed_seq: 0,
                                granted_lease_ms: 0,
                                logical_clock_ms: state.data().logical_clock_ms,
                                reply: ClusterWireReply::quorum_timeout(),
                                sync_snapshot_bincode: Vec::new(),
                            });
                        }
                    }
                } else if h.hold_until <= now {
                    if h.primary_peer.is_none()
                        && rt.primary_fence.is_some()
                        && (rt.primary_lease_until.is_some_and(|u| u > now)
                            || rt.primary_dirty_keys.contains_key(&key))
                    {
                        let mut extended = h;
                        extended.hold_until = rt
                            .primary_lease_until
                            .filter(|&u| u > now)
                            .map_or(extended.deadline, |u| u.min(extended.deadline));
                        keep.push(extended);
                        continue;
                    }
                    match h.target {
                        HeldReadTarget::Client { reply_to } => {
                            if let Some(ref primary) = h.primary_peer {
                                self.send_backup_read_and_lease(
                                    context,
                                    rt,
                                    primary,
                                    h.epoch,
                                    h.want_lease,
                                    &h.op,
                                    h.as_of_ts_ms,
                                    h.deadline,
                                    reply_to,
                                )?;
                            } else {
                                self.metrics
                                    .quorum_timeouts_total
                                    .fetch_add(1, Ordering::Relaxed);
                                reply_to.reply(ClusterWireReply::quorum_timeout());
                            }
                        }
                        HeldReadTarget::RemoteLease { reply_to, .. } => {
                            self.metrics
                                .quorum_timeouts_total
                                .fetch_add(1, Ordering::Relaxed);
                            reply_to.reply(PrimaryReadLeaseReplyWire {
                                shard_id: self.shard_id,
                                ok: false,
                                promised_fence: state.promised_fence,
                                active_fence: Ballot::ZERO,
                                committed_seq: 0,
                                granted_lease_ms: 0,
                                logical_clock_ms: state.logical_clock_ms(),
                                reply: ClusterWireReply::quorum_timeout(),
                                sync_snapshot_bincode: Vec::new(),
                            });
                        }
                    }
                } else {
                    keep.push(h);
                }
            }
            if !keep.is_empty() {
                rt.held_reads.insert(key, keep);
            }
        }

        // Timeout expired backup read RPCs.
        let expired_rpcs: Vec<u64> = rt
            .pending_backup_read_rpcs
            .iter()
            .filter(|(_, r)| r.deadline <= now)
            .map(|(seq, _)| *seq)
            .collect();
        for seq in expired_rpcs {
            if let Some(rpc) = rt.pending_backup_read_rpcs.remove(&seq) {
                self.metrics
                    .quorum_timeouts_total
                    .fetch_add(1, Ordering::Relaxed);
                rpc.reply_to.reply(ClusterWireReply::quorum_timeout());
            }
        }

        if effect.events_is_empty() {
            rt.sync_fast_view(&self.fast_view, state, false, None);
        }

        Ok(effect)
    }

    fn finalize_read_quorum(
        &self,
        state: &ShardDurableState,
        pending: PendingReadQuorum,
    ) -> ShardEffect {
        let mut best: Option<(ReplicaStamp, Option<EntryRecord>)> = None;
        for sample in pending.samples.values() {
            if let Some(stamp) = sample.stamp {
                if best.as_ref().is_none_or(|(b, _)| stamp > *b) {
                    best = Some((stamp, sample.record.clone()));
                }
            }
        }

        let metrics = self.metrics.clone();
        let shard_id = self.shard_id;
        let self_node_id = self.node_id;

        if let Some((win_stamp, win_record)) = best {
            let need_local_apply = state
                .key_stamps
                .get(pending.key.as_slice())
                .is_none_or(|cur| win_stamp > *cur);
            let record_bincode = ReplicaEntryReadWire::encode_record(&win_record);
            let mut repairs = Vec::new();
            for (peer_id, sample) in &pending.samples {
                if *peer_id == self_node_id {
                    continue;
                }
                let is_stale = match sample.stamp {
                    Some(peer_stamp) => peer_stamp < win_stamp,
                    None => true,
                };
                if is_stale {
                    if let Some(peer_ref) = pending.sibling_refs.get(peer_id) {
                        repairs.push(peer_ref.clone());
                    }
                }
            }
            if need_local_apply {
                let event = ShardWalEvent::LwwEntryMutated {
                    epoch: pending.epoch,
                    origin_seq: 0,
                    stamp: win_stamp,
                    key: pending.key.clone(),
                    as_of_ts_ms: pending.as_of_ts_ms,
                    record_bincode: Some(record_bincode.clone()),
                    token_record_bincode: None,
                };
                let persist_guard = self.fast_view.begin_persist();
                let fast_view = self.fast_view.clone();
                let runtime = self.runtime.clone();
                let key_for_sync = pending.key.clone();
                return ShardEffect::persist(event).then(move |new_state: &ShardDurableState| {
                    {
                        let rt = runtime.lock().expect("shard runtime lock poisoned");
                        rt.sync_fast_view(&fast_view, new_state, false, Some(&key_for_sync));
                    }
                    persist_guard.release();
                    for peer_ref in repairs {
                        peer_ref.tell(ClusterWireMessage::ReplicateEntry {
                            shard_id,
                            epoch: pending.epoch,
                            stamp: win_stamp,
                            key: pending.key.clone(),
                            record_bincode: record_bincode.clone(),
                            ack_to: None,
                        });
                        metrics
                            .read_repairs_sent_total
                            .fetch_add(1, Ordering::Relaxed);
                    }
                    let outcome = new_state.data().read_at(pending.as_of_ts_ms, &pending.op);
                    metrics
                        .quorum_reads_completed
                        .fetch_add(1, Ordering::Relaxed);
                    pending
                        .reply_to
                        .reply(ClusterWireReply::from_data_result(&outcome));
                });
            }

            for peer_ref in repairs {
                peer_ref.tell(ClusterWireMessage::ReplicateEntry {
                    shard_id,
                    epoch: pending.epoch,
                    stamp: win_stamp,
                    key: pending.key.clone(),
                    record_bincode: record_bincode.clone(),
                    ack_to: None,
                });
                self.metrics
                    .read_repairs_sent_total
                    .fetch_add(1, Ordering::Relaxed);
            }
        }

        let outcome = state.data().read_at(pending.as_of_ts_ms, &pending.op);
        self.metrics
            .quorum_reads_completed
            .fetch_add(1, Ordering::Relaxed);
        pending
            .reply_to
            .reply(ClusterWireReply::from_data_result(&outcome));
        ShardEffect::none()
    }
}

trait EffectExt {
    fn events_is_empty(&self) -> bool;
}

impl EffectExt for ShardEffect {
    fn events_is_empty(&self) -> bool {
        self.events.is_empty()
    }
}

impl ShardReplicaActor {
    fn handle_incoming(
        &self,
        context: &ActorContext<Hosted<ShardReplicaCommand>, Timed, Unstashed>,
        incoming: Incoming<Hosted<ShardReplicaCommand>>,
        state: &ShardDurableState,
    ) -> Result<ShardEffect, ShardActorFault> {
        let Incoming::Message(hosted) = incoming else {
            return Ok(ShardEffect::none());
        };

        let mut rt = self.runtime.lock().expect("shard runtime lock poisoned");
        let now = Instant::now();
        rt.prune_expired(now);

        let command = match hosted {
            Hosted::Passivate => {
                if self.passivation_enabled {
                    rt.passivate_requested = true;
                    if rt.is_idle_for_passivation(now) {
                        self.fast_view.reset_and_clear();
                        self.metrics
                            .shard_passivations_total
                            .fetch_add(1, Ordering::Relaxed);
                        if rt.armed_deadline.take().is_some() {
                            context.cancel_timer(DEADLINE_TIMER_KEY);
                        }
                        return Ok(ShardEffect::stop());
                    }
                    self.arm_next_deadline_timer(context, &mut rt);
                }
                return Ok(ShardEffect::none());
            }
            Hosted::Message(cmd) => cmd,
        };

        let effect = match command {
            ShardReplicaCommand::DrainReadyPrimaryWork => {
                self.drain_one_pending_primary_action(context, state, &mut rt)?
            }

            ShardReplicaCommand::ArmDeadlineIfNeeded => {
                self.arm_next_deadline_timer(context, &mut rt);
                ShardEffect::none()
            }

            ShardReplicaCommand::Coordinate {
                epoch,
                token,
                op,
                is_primary,
                primary_peer,
                siblings,
                local_region_replicas,
                replication,
                reply_to,
            } => {
                let key = op.key().to_vec();
                if shard_for_key(&key).as_u16() != self.shard_id {
                    reply_to.reply(ClusterWireReply::wrong_shard());
                    return Ok(self.maybe_finish_with_passivation(
                        context,
                        &mut rt,
                        ShardEffect::none(),
                    ));
                }
                if op.is_read_only() && token.is_some() {
                    reply_to.reply(ClusterWireReply::domain_error(&DataError::InvalidArgument(
                        "read-only command must not carry idempotency token".into(),
                    )));
                    return Ok(self.maybe_finish_with_passivation(
                        context,
                        &mut rt,
                        ShardEffect::none(),
                    ));
                }

                // --- Linearizable Write (primary owner only) ---
                if !op.is_read_only() {
                    if let WriteConsistency::Linearizable { timeout } =
                        replication.write_consistency
                    {
                        self.metrics
                            .coordinated_writes_total
                            .fetch_add(1, Ordering::Relaxed);
                        if !is_primary {
                            reply_to.reply(ClusterWireReply::unavailable());
                            return Ok(self.maybe_finish_with_passivation(
                                context,
                                &mut rt,
                                ShardEffect::none(),
                            ));
                        }
                        let rf = replication.replication_factor.max(1);
                        let deadline = Instant::now() + timeout;
                        if !has_quorum_capacity(
                            state.reconfig_state.as_ref(),
                            rf,
                            self.node_id,
                            &siblings,
                        ) {
                            rt.primary_lease_until = None;
                            self.fast_view.invalidate();
                            self.metrics
                                .quorum_timeouts_total
                                .fetch_add(1, Ordering::Relaxed);
                            reply_to.reply(ClusterWireReply::quorum_timeout());
                            return Ok(self.maybe_finish_with_passivation(
                                context,
                                &mut rt,
                                ShardEffect::none(),
                            ));
                        }
                        if rf == 1
                            && !state
                                .reconfig_state
                                .as_ref()
                                .is_some_and(ShardReconfigState::is_joint)
                        {
                            if rt.primary_fence.is_none() || rt.primary_placement_epoch < epoch {
                                let fence = Ballot::try_next_fence_above(
                                    state.promised_fence,
                                    epoch,
                                    self.node_id,
                                )
                                .ok_or_else(|| ShardActorFault("ballot round overflow".into()))?;
                                rt.primary_fence = Some(fence);
                                rt.primary_placement_epoch = epoch;
                                rt.primary_lease_until =
                                    Some(Instant::now() + DEFAULT_LEASE_DURATION);
                                self.metrics
                                    .shard_fences_total
                                    .fetch_add(1, Ordering::Relaxed);
                            }
                            let eff = self.execute_primary_write(
                                context,
                                state,
                                &mut rt,
                                epoch,
                                token,
                                op,
                                Arc::from(siblings),
                                replication,
                                deadline,
                                PrimaryWriteReply::Actor(reply_to),
                            )?;
                            return Ok(self.maybe_finish_with_passivation(context, &mut rt, eff));
                        }

                        let needs_fence =
                            rt.primary_fence.is_none() || rt.primary_placement_epoch < epoch;
                        if needs_fence || rt.fence_phase.is_some() {
                            rt.pending_primary_actions
                                .push_back(PendingPrimaryAction::Write {
                                    epoch,
                                    token,
                                    op,
                                    siblings: Arc::from(siblings.clone()),
                                    replication,
                                    deadline,
                                    reply_to: PrimaryWriteReply::Actor(reply_to),
                                });
                            let eff = if rt.fence_phase.is_none() {
                                self.start_fence(
                                    context,
                                    state,
                                    &mut rt,
                                    epoch,
                                    Ballot::ZERO,
                                    siblings,
                                    rf,
                                    deadline,
                                )?
                            } else {
                                ShardEffect::none()
                            };
                            return Ok(self.maybe_finish_with_passivation(context, &mut rt, eff));
                        }

                        let eff = self.execute_primary_write(
                            context,
                            state,
                            &mut rt,
                            epoch,
                            token,
                            op,
                            Arc::from(siblings),
                            replication,
                            deadline,
                            PrimaryWriteReply::Actor(reply_to),
                        )?;
                        return Ok(self.maybe_finish_with_passivation(context, &mut rt, eff));
                    }
                } else if let ReadConsistency::Linearizable {
                    timeout,
                    lease_scope,
                } = replication.read_consistency
                {
                    // --- Linearizable Read (0-RTT Bodega Roster Lease on primary OR backup) ---
                    self.metrics
                        .coordinated_reads_total
                        .fetch_add(1, Ordering::Relaxed);
                    let rf = replication.replication_factor.max(1);
                    let deadline = Instant::now() + timeout;
                    let ts_ms = rt
                        .hlc
                        .stamp(self.clock.as_ref(), state.data().logical_clock_ms);

                    if is_primary {
                        if !has_quorum_capacity(
                            state.reconfig_state.as_ref(),
                            rf,
                            self.node_id,
                            &siblings,
                        ) {
                            rt.primary_lease_until = None;
                            self.fast_view.invalidate();
                            self.metrics
                                .quorum_timeouts_total
                                .fetch_add(1, Ordering::Relaxed);
                            reply_to.reply(ClusterWireReply::quorum_timeout());
                            return Ok(self.maybe_finish_with_passivation(
                                context,
                                &mut rt,
                                ShardEffect::none(),
                            ));
                        }
                        if rf == 1
                            && !state
                                .reconfig_state
                                .as_ref()
                                .is_some_and(ShardReconfigState::is_joint)
                        {
                            rt.primary_lease_until = Some(Instant::now() + DEFAULT_LEASE_DURATION);
                            self.execute_primary_local_read(
                                context, state, &mut rt, epoch, op, deadline, reply_to,
                            );
                            return Ok(self.maybe_finish_with_passivation(
                                context,
                                &mut rt,
                                ShardEffect::none(),
                            ));
                        }
                        let needs_fence =
                            rt.primary_fence.is_none() || rt.primary_placement_epoch < epoch;
                        if needs_fence || rt.fence_phase.is_some() {
                            rt.pending_primary_actions
                                .push_back(PendingPrimaryAction::LocalRead {
                                    epoch,
                                    op,
                                    siblings: siblings.clone(),
                                    replication,
                                    timeout,
                                    deadline,
                                    reply_to,
                                });
                            let eff = if rt.fence_phase.is_none() {
                                self.start_fence(
                                    context,
                                    state,
                                    &mut rt,
                                    epoch,
                                    Ballot::ZERO,
                                    siblings,
                                    rf,
                                    deadline,
                                )?
                            } else {
                                ShardEffect::none()
                            };
                            return Ok(self.maybe_finish_with_passivation(context, &mut rt, eff));
                        }
                        if rt.primary_lease_until.is_none_or(|u| Instant::now() >= u) {
                            let fence = rt.primary_fence.expect("checked fenced");
                            rt.pending_primary_actions
                                .push_back(PendingPrimaryAction::LocalRead {
                                    epoch,
                                    op,
                                    siblings: siblings.clone(),
                                    replication,
                                    timeout,
                                    deadline,
                                    reply_to,
                                });
                            let eff = if rt.lease_renew.is_none() {
                                self.start_lease_renew(
                                    context, state, &mut rt, fence, epoch, &siblings, rf, deadline,
                                )?
                            } else {
                                ShardEffect::none()
                            };
                            return Ok(self.maybe_finish_with_passivation(context, &mut rt, eff));
                        }
                        self.execute_primary_local_read(
                            context, state, &mut rt, epoch, op, deadline, reply_to,
                        );
                        return Ok(self.maybe_finish_with_passivation(
                            context,
                            &mut rt,
                            ShardEffect::none(),
                        ));
                    }

                    // Backup linearizable read.
                    let want_lease = match lease_scope {
                        ReadLeaseScope::AllReplicas => true,
                        ReadLeaseScope::SameRegion => {
                            primary_peer.as_ref().is_some_and(|p| p.same_region)
                        }
                    };
                    rt.backup_wants_lease = want_lease;
                    if !want_lease {
                        self.fast_view.invalidate();
                    }
                    let check_now = Instant::now();
                    // Audit bug #6: require contiguous commit stream (no gapped out_of_order_committed).
                    let has_valid_lease = want_lease
                        && rt.backup_lease_fence == state.promised_fence
                        && !state.promised_fence.is_zero()
                        && rt.out_of_order_committed.is_empty()
                        && rt.roster_lease_until.is_some_and(|u| check_now < u);

                    if has_valid_lease {
                        if !rt.backup_dirty_slots.contains_key(&key) {
                            if !self.fast_view.is_fast_ready() {
                                rt.sync_fast_view(&self.fast_view, state, false, None);
                            }
                            let outcome = state.data().read_at(ts_ms, &op);
                            self.metrics
                                .local_lease_reads_total
                                .fetch_add(1, Ordering::Relaxed);
                            self.metrics
                                .quorum_reads_completed
                                .fetch_add(1, Ordering::Relaxed);
                            reply_to.reply(ClusterWireReply::from_data_result(&outcome));
                        } else {
                            self.metrics
                                .held_reads_total
                                .fetch_add(1, Ordering::Relaxed);
                            let hold_until = rt
                                .roster_lease_until
                                .expect("has_valid_lease")
                                .min(deadline);
                            rt.held_reads.entry(key).or_default().push(HeldLocalRead {
                                op,
                                as_of_ts_ms: ts_ms,
                                epoch,
                                want_lease,
                                primary_peer,
                                hold_until,
                                deadline,
                                target: HeldReadTarget::Client { reply_to },
                            });
                            self.arm_next_deadline_timer(context, &mut rt);
                        }
                        return Ok(self.maybe_finish_with_passivation(
                            context,
                            &mut rt,
                            ShardEffect::none(),
                        ));
                    }

                    if let Some(ref primary) = primary_peer {
                        if 1 + siblings.len() < majority_quorum(rf) {
                            self.metrics
                                .quorum_timeouts_total
                                .fetch_add(1, Ordering::Relaxed);
                            reply_to.reply(ClusterWireReply::quorum_timeout());
                            return Ok(self.maybe_finish_with_passivation(
                                context,
                                &mut rt,
                                ShardEffect::none(),
                            ));
                        }
                        self.send_backup_read_and_lease(
                            context, &mut rt, primary, epoch, want_lease, &op, ts_ms, deadline,
                            reply_to,
                        )?;
                    } else {
                        self.metrics
                            .quorum_timeouts_total
                            .fetch_add(1, Ordering::Relaxed);
                        reply_to.reply(ClusterWireReply::quorum_timeout());
                    }
                    return Ok(self.maybe_finish_with_passivation(
                        context,
                        &mut rt,
                        ShardEffect::none(),
                    ));
                }

                // --- Tunable HLC LWW Read / Write Paths ---
                let ts_ms = rt
                    .hlc
                    .stamp(self.clock.as_ref(), state.data().logical_clock_ms);

                if op.is_read_only() {
                    self.metrics
                        .coordinated_reads_total
                        .fetch_add(1, Ordering::Relaxed);
                    let rf = replication.replication_factor.max(1);
                    let (required_total, local_only) =
                        read_quorum_target(replication.read_consistency, rf, local_region_replicas);
                    let needed_siblings = required_total.saturating_sub(1);
                    if needed_siblings == 0 {
                        let outcome = state.data().read_at(ts_ms, &op);
                        if self.fast_view.is_local_one_enabled() {
                            rt.sync_fast_view(&self.fast_view, state, false, None);
                        }
                        self.metrics
                            .quorum_reads_completed
                            .fetch_add(1, Ordering::Relaxed);
                        reply_to.reply(ClusterWireReply::from_data_result(&outcome));
                        return Ok(self.maybe_finish_with_passivation(
                            context,
                            &mut rt,
                            ShardEffect::none(),
                        ));
                    }

                    let eligible_count = siblings
                        .iter()
                        .filter(|s| !local_only || s.same_region)
                        .count();
                    if eligible_count < needed_siblings {
                        self.metrics
                            .quorum_timeouts_total
                            .fetch_add(1, Ordering::Relaxed);
                        reply_to.reply(ClusterWireReply::quorum_timeout());
                        return Ok(self.maybe_finish_with_passivation(
                            context,
                            &mut rt,
                            ShardEffect::none(),
                        ));
                    }

                    let read_seq = rt.next_read_seq()?;
                    let timeout = replication
                        .read_consistency
                        .timeout()
                        .expect("non-LocalOne has timeout");
                    let deadline = Instant::now() + timeout;

                    let mut samples = BTreeMap::new();
                    samples.insert(
                        self.node_id,
                        ReadSample {
                            stamp: state.key_stamps.get(key.as_slice()).copied(),
                            record: state.data().entries.get(&key).cloned(),
                        },
                    );
                    let mut sibling_refs = BTreeMap::new();
                    for sib in siblings {
                        if local_only && !sib.same_region {
                            continue;
                        }
                        sibling_refs.insert(sib.node_id, sib.node_ref.clone());
                        let reply = context.reply_to(move |resp: ReplicaEntryReadWire| {
                            let record = resp.decode_record().unwrap_or(None);
                            Hosted::Message(ShardReplicaCommand::ReadResponded {
                                read_seq,
                                from_node_id: resp.from_node_id,
                                stamp: resp.stamp,
                                record,
                            })
                        });
                        sib.node_ref.tell(ClusterWireMessage::ReadReplicaEntry {
                            shard_id: self.shard_id,
                            key: key.clone(),
                            as_of_ts_ms: ts_ms,
                            reply_to: reply,
                        });
                    }

                    rt.pending_reads.insert(
                        read_seq,
                        PendingReadQuorum {
                            epoch: state.epoch.max(epoch),
                            key,
                            op,
                            as_of_ts_ms: ts_ms,
                            needed_total: required_total,
                            samples,
                            sibling_refs,
                            reply_to,
                            deadline,
                        },
                    );
                    return Ok(self.maybe_finish_with_passivation(
                        context,
                        &mut rt,
                        ShardEffect::none(),
                    ));
                }

                // LWW write path (evaluated purely, persisted via LwwEntryMutated).
                self.metrics
                    .coordinated_writes_total
                    .fetch_add(1, Ordering::Relaxed);
                let rf = replication.replication_factor.max(1);
                let (required_total, local_only) =
                    write_quorum_target(replication.write_consistency, rf, local_region_replicas);
                let needed_sibling_acks = required_total.saturating_sub(1);
                let eligible_count = siblings
                    .iter()
                    .filter(|s| !local_only || s.same_region)
                    .count();
                if needed_sibling_acks > 0 && eligible_count < needed_sibling_acks {
                    self.metrics
                        .quorum_timeouts_total
                        .fetch_add(1, Ordering::Relaxed);
                    reply_to.reply(ClusterWireReply::quorum_timeout());
                    return Ok(self.maybe_finish_with_passivation(
                        context,
                        &mut rt,
                        ShardEffect::none(),
                    ));
                }

                let command_hash = op.command_hash();
                let is_dedup_miss = match token {
                    Some(tok) => matches!(
                        state.data().dedup.lookup(tok, command_hash),
                        DedupLookup::Miss
                    ),
                    None => false,
                };
                let prev_entry = state.data().entries.get(&key).cloned();
                let cur_stamp = state.key_stamps.get(key.as_slice()).copied().unwrap_or_default();
                let next_seq = state
                    .origin_seq
                    .checked_add(1)
                    .ok_or_else(|| ShardActorFault("origin_seq overflow".into()))?;
                let stamp = ReplicaStamp::try_next(state.max_stamp, ts_ms, self.node_id, next_seq)
                    .ok_or_else(|| ShardActorFault("hlc timestamp overflow".into()))?;
                let base = CommittedKeyState {
                    stamp: cur_stamp,
                    record: prev_entry.clone(),
                    recent_tokens: Vec::new(),
                };
                let (next_state, outcome) = eval_command_on_key_state(
                    &base,
                    &state.data().dedup,
                    state.data().limits,
                    stamp.hlc_ts_ms,
                    stamp,
                    token,
                    op,
                );
                let mutated = next_state.record != prev_entry;
                if !mutated && !is_dedup_miss {
                    reply_to.reply(ClusterWireReply::from_data_result(&outcome));
                    return Ok(self.maybe_finish_with_passivation(
                        context,
                        &mut rt,
                        ShardEffect::none(),
                    ));
                }

                let token_record_bincode = if is_dedup_miss {
                    token.map(|tok| {
                        bincode::serialize(&CommittedTokenRecord {
                            token: tok,
                            command_hash,
                            outcome: outcome.clone(),
                        })
                        .expect("CommittedTokenRecord serializes")
                    })
                } else {
                    None
                };
                let record_bincode =
                    mutated.then(|| ReplicaEntryReadWire::encode_record(&next_state.record));
                let eff_epoch = state.epoch.max(epoch);
                let event = ShardWalEvent::LwwEntryMutated {
                    epoch: eff_epoch,
                    origin_seq: if mutated { next_seq } else { state.origin_seq },
                    stamp: if mutated { stamp } else { state.max_stamp },
                    key: key.clone(),
                    as_of_ts_ms: stamp.hlc_ts_ms,
                    record_bincode: record_bincode.clone(),
                    token_record_bincode,
                };

                if !mutated || needed_sibling_acks == 0 {
                    let persist_guard = self.fast_view.begin_persist();
                    let fast_view = self.fast_view.clone();
                    let metrics = self.metrics.clone();
                    let runtime = self.runtime.clone();
                    let batcher = self.replication_batcher.clone();
                    let shard_id = self.shard_id;
                    let sib_targets: Vec<(ClusterNodeId, ActorRef<ClusterWireMessage>)> =
                        if mutated {
                            siblings
                                .into_iter()
                                .map(|s| (s.node_id, s.node_ref))
                                .collect()
                        } else {
                            Vec::new()
                        };
                    ShardEffect::persist(event).then(move |new_state: &ShardDurableState| {
                        {
                            let rt = runtime.lock().expect("shard runtime lock poisoned");
                            rt.sync_fast_view(&fast_view, new_state, false, Some(&key));
                        }
                        persist_guard.release();
                        if let Some(rec_bytes) = record_bincode {
                            if let Some(batcher) = batcher {
                                if !sib_targets.is_empty() {
                                    batcher.enqueue_multi(
                                        &sib_targets,
                                        BatchedReplicaEntryWire {
                                            shard_id,
                                            epoch: eff_epoch,
                                            stamp,
                                            key,
                                            record_bincode: rec_bytes,
                                        },
                                    );
                                }
                            } else {
                                for (_, sib_ref) in sib_targets {
                                    sib_ref.tell(ClusterWireMessage::ReplicateEntry {
                                        shard_id,
                                        epoch: eff_epoch,
                                        stamp,
                                        key: key.clone(),
                                        record_bincode: rec_bytes.clone(),
                                        ack_to: None,
                                    });
                                }
                            }
                            metrics
                                .quorum_writes_completed
                                .fetch_add(1, Ordering::Relaxed);
                        }
                        reply_to.reply(ClusterWireReply::from_data_result(&outcome));
                    })
                } else {
                    let timeout = replication
                        .write_consistency
                        .timeout()
                        .expect("quorum/all write has timeout");
                    let deadline = Instant::now() + timeout;
                    let op_seq = next_seq;
                    let rec_bytes = record_bincode.expect("mutated has record_bincode");
                    let mut send_list = Vec::with_capacity(siblings.len());
                    for sib in siblings {
                        let counts_for_ack = !local_only || sib.same_region;
                        let ack_to = counts_for_ack.then(|| {
                            context.reply_to(move |ack: ReplicaAckWire| {
                                Hosted::Message(ShardReplicaCommand::WriteAcked {
                                    op_seq,
                                    from_node_id: ack.from_node_id,
                                    ok: ack.ok,
                                })
                            })
                        });
                        send_list.push((sib.node_ref, ack_to));
                    }
                    let persist_guard = self.fast_view.begin_persist();
                    let fast_view = self.fast_view.clone();
                    let runtime = self.runtime.clone();
                    let shard_id = self.shard_id;
                    let self_ref = context.self_ref().clone();
                    ShardEffect::persist(event).then(move |new_state: &ShardDurableState| {
                        {
                            let mut rt = runtime.lock().expect("shard runtime lock poisoned");
                            rt.pending_writes.insert(
                                op_seq,
                                PendingWriteQuorum {
                                    needed_sibling_acks,
                                    seen_nodes: BTreeSet::new(),
                                    outcome,
                                    reply_to,
                                    deadline,
                                },
                            );
                            rt.sync_fast_view(&fast_view, new_state, false, Some(&key));
                        }
                        persist_guard.release();
                        for (sib_ref, ack_to) in send_list {
                            sib_ref.tell(ClusterWireMessage::ReplicateEntry {
                                shard_id,
                                epoch: eff_epoch,
                                stamp,
                                key: key.clone(),
                                record_bincode: rec_bytes.clone(),
                                ack_to,
                            });
                        }
                        self_ref.tell(Hosted::Message(ShardReplicaCommand::DrainReadyPrimaryWork));
                    })
                }
            }

            ShardReplicaCommand::CoordinateLinearizableBatch { items, permit } => {
                let mut valid_items = Vec::with_capacity(items.len());
                for item in items {
                    if shard_for_key(item.op.key()).as_u16() != self.shard_id {
                        item.reply_to.reply(ClusterWireReply::wrong_shard());
                    } else {
                        valid_items.push(item);
                    }
                }
                if valid_items.is_empty() {
                    drop(permit);
                    return Ok(self.maybe_finish_with_passivation(
                        context,
                        &mut rt,
                        ShardEffect::none(),
                    ));
                }
                self.metrics
                    .coordinated_writes_total
                    .fetch_add(valid_items.len() as u64, Ordering::Relaxed);
                let eff = self.execute_primary_write_batch(
                    context,
                    state,
                    &mut rt,
                    valid_items,
                    permit,
                )?;
                return Ok(self.maybe_finish_with_passivation(context, &mut rt, eff));
            }

            ShardReplicaCommand::ApplyReplicaSync {
                epoch,
                stamp,
                key,
                record,
                ack_to,
            } => {
                if shard_for_key(&key).as_u16() != self.shard_id {
                    if let Some(ack) = ack_to {
                        ack.reply(ReplicaAckWire {
                            shard_id: self.shard_id,
                            epoch: state.epoch,
                            from_node_id: self.node_id,
                            ok: false,
                        });
                    }
                    ShardEffect::none()
                } else if state.key_stamps.get(key.as_slice()).is_some_and(|cur| stamp <= *cur) {
                    self.metrics
                        .replica_stale_syncs_ignored_total
                        .fetch_add(1, Ordering::Relaxed);
                    if let Some(ack) = ack_to {
                        ack.reply(ReplicaAckWire {
                            shard_id: self.shard_id,
                            epoch: state.epoch.max(epoch),
                            from_node_id: self.node_id,
                            ok: true,
                        });
                    }
                    ShardEffect::none()
                } else {
                    let _ = rt.hlc.observe_floor(stamp.hlc_ts_ms);
                    let record_bincode = ReplicaEntryReadWire::encode_record(&record);
                    let event = ShardWalEvent::LwwEntryMutated {
                        epoch: state.epoch.max(epoch),
                        origin_seq: state.origin_seq,
                        stamp,
                        key: key.clone(),
                        as_of_ts_ms: stamp.hlc_ts_ms,
                        record_bincode: Some(record_bincode),
                        token_record_bincode: None,
                    };
                    let persist_guard = self.fast_view.begin_persist();
                    let fast_view = self.fast_view.clone();
                    let runtime = self.runtime.clone();
                    let metrics = self.metrics.clone();
                    let shard_id = self.shard_id;
                    let from_node_id = self.node_id;
                    ShardEffect::persist(event).then(move |new_state: &ShardDurableState| {
                        {
                            let rt = runtime.lock().expect("shard runtime lock poisoned");
                            rt.sync_fast_view(&fast_view, new_state, false, Some(&key));
                        }
                        persist_guard.release();
                        metrics
                            .replica_syncs_applied_total
                            .fetch_add(1, Ordering::Relaxed);
                        if let Some(ack) = ack_to {
                            ack.reply(ReplicaAckWire {
                                shard_id,
                                epoch: new_state.epoch,
                                from_node_id,
                                ok: true,
                            });
                        }
                    })
                }
            }

            ShardReplicaCommand::ReadEntry {
                key,
                as_of_ts_ms,
                reply_to,
            } => {
                let effective_ts = state.data().logical_clock_ms.max(as_of_ts_ms);
                let _ = rt.hlc.observe_floor(effective_ts);
                let stamp = state.key_stamps.get(key.as_slice()).copied();
                let record = state
                    .data()
                    .entries
                    .get(&key)
                    .cloned()
                    .filter(|rec| !rec.is_expired(effective_ts));
                reply_to.reply(ReplicaEntryReadWire {
                    shard_id: self.shard_id,
                    from_node_id: self.node_id,
                    stamp,
                    record_bincode: ReplicaEntryReadWire::encode_record(&record),
                });
                ShardEffect::none()
            }

            ShardReplicaCommand::HandleShardFenceReq {
                epoch,
                fence,
                as_of_ts_ms,
                reply_to,
            } => {
                let _ = rt.hlc.observe_floor(as_of_ts_ms);
                let reconfig_rejected = state.reconfig_state.as_ref().is_some_and(|rc| {
                    (rc.is_joint() && epoch < rc.config_epoch())
                        || (!rc.is_voter(self.node_id) && !rc.is_learner(self.node_id))
                });
                if fence < state.promised_fence || reconfig_rejected {
                    reply_to.reply(ShardFenceReplyWire {
                        shard_id: self.shard_id,
                        from_node_id: self.node_id,
                        ok: false,
                        promised_fence: state.promised_fence,
                        guard_wait_ms: 0,
                        logical_clock_ms: state.data().logical_clock_ms.max(as_of_ts_ms),
                        snapshot_bincode: Vec::new(),
                    });
                    return Ok(self.maybe_finish_with_passivation(
                        context,
                        &mut rt,
                        ShardEffect::none(),
                    ));
                }
                let pre_promised = state.promised_fence;
                if fence > pre_promised {
                    self.fast_view.invalidate();
                }
                let persist_guard = self.fast_view.begin_persist();
                let fast_view = self.fast_view.clone();
                // Audit bug #1 & #4: wait full ceil_duration_ms whenever advancing
                // past ANY non-zero promised fence, including same-node_id restarts,
                // or any active reconfiguration lease guard.
                let guard_wait_ms = {
                    let effective_guard = match (rt.fence_guard_until, self.fast_view.guard_until()) {
                        (Some(a), Some(b)) => Some(a.max(b)),
                        (a, b) => a.or(b),
                    };
                    let mut wait_ms = if !pre_promised.is_zero() && fence > pre_promised {
                        effective_guard
                            .map_or(0, |u| ceil_duration_ms(u.saturating_duration_since(now)))
                    } else {
                        0
                    };
                    if let Some(u) = rt.reconfig_guard_until {
                        wait_ms = wait_ms.max(ceil_duration_ms(u.saturating_duration_since(now)));
                    }
                    wait_ms
                };
                let runtime = self.runtime.clone();
                let shard_id = self.shard_id;
                let from_node_id = self.node_id;
                let self_ref = context.self_ref().clone();
                let event = ShardWalEvent::FencePromised {
                    epoch: state.epoch.max(epoch),
                    fence,
                    as_of_ts_ms,
                };
                ShardEffect::persist(event).then(move |new_state: &ShardDurableState| {
                    {
                        let mut rt = runtime.lock().expect("shard runtime lock poisoned");
                        if fence > pre_promised && rt.primary_fence.is_some_and(|pf| pf < fence) {
                            rt.step_down_primary();
                        }
                        if rt.backup_lease_fence != fence {
                            rt.reset_backup_lease_state(fence);
                        }
                        rt.fence_guard_until = Some(compute_grantor_guard_until(
                            now,
                            DEFAULT_LEASE_DURATION,
                            DEFAULT_CLOCK_DRIFT_GUARD,
                        ));
                        rt.sync_fast_view(&fast_view, new_state, false, None);
                    }
                    persist_guard.release();
                    let snapshot_bincode = bincode::serialize(&new_state.build_snapshot())
                        .expect("ShardReplicaSnapshot serializes");
                    reply_to.reply(ShardFenceReplyWire {
                        shard_id,
                        from_node_id,
                        ok: true,
                        promised_fence: new_state.promised_fence,
                        guard_wait_ms,
                        logical_clock_ms: new_state.data().logical_clock_ms,
                        snapshot_bincode,
                    });
                    self_ref.tell(Hosted::Message(ShardReplicaCommand::DrainReadyPrimaryWork));
                })
            }

            ShardReplicaCommand::HandlePrimaryLeaseRenew {
                epoch,
                fence,
                as_of_ts_ms,
                reply_to,
            } => {
                let _ = rt.hlc.observe_floor(as_of_ts_ms);
                let reconfig_rejected = state.reconfig_state.as_ref().is_some_and(|rc| {
                    (rc.is_joint() && epoch < rc.config_epoch())
                        || (!rc.is_voter(self.node_id) && !rc.is_learner(self.node_id))
                });
                if fence < state.promised_fence || reconfig_rejected {
                    reply_to.reply(LeaseRenewReplyWire {
                        shard_id: self.shard_id,
                        from_node_id: self.node_id,
                        ok: false,
                        promised_fence: state.promised_fence,
                        logical_clock_ms: state.data().logical_clock_ms.max(as_of_ts_ms),
                    });
                    return Ok(self.maybe_finish_with_passivation(
                        context,
                        &mut rt,
                        ShardEffect::none(),
                    ));
                }
                if state.promised_fence == fence && state.epoch >= epoch {
                    rt.fence_guard_until = Some(compute_grantor_guard_until(
                        Instant::now(),
                        DEFAULT_LEASE_DURATION,
                        DEFAULT_CLOCK_DRIFT_GUARD,
                    ));
                    reply_to.reply(LeaseRenewReplyWire {
                        shard_id: self.shard_id,
                        from_node_id: self.node_id,
                        ok: true,
                        promised_fence: state.promised_fence,
                        logical_clock_ms: state.data().logical_clock_ms.max(as_of_ts_ms),
                    });
                    return Ok(self.maybe_finish_with_passivation(
                        context,
                        &mut rt,
                        ShardEffect::none(),
                    ));
                }
                let persist_guard = self.fast_view.begin_persist();
                let fast_view = self.fast_view.clone();
                let runtime = self.runtime.clone();
                let shard_id = self.shard_id;
                let from_node_id = self.node_id;
                let self_ref = context.self_ref().clone();
                let event = ShardWalEvent::FencePromised {
                    epoch: state.epoch.max(epoch),
                    fence,
                    as_of_ts_ms,
                };
                ShardEffect::persist(event).then(move |new_state: &ShardDurableState| {
                    {
                        let mut rt = runtime.lock().expect("shard runtime lock poisoned");
                        rt.fence_guard_until = Some(compute_grantor_guard_until(
                            Instant::now(),
                            DEFAULT_LEASE_DURATION,
                            DEFAULT_CLOCK_DRIFT_GUARD,
                        ));
                        rt.sync_fast_view(&fast_view, new_state, false, None);
                    }
                    persist_guard.release();
                    reply_to.reply(LeaseRenewReplyWire {
                        shard_id,
                        from_node_id,
                        ok: true,
                        promised_fence: new_state.promised_fence,
                        logical_clock_ms: new_state.data().logical_clock_ms,
                    });
                    self_ref.tell(Hosted::Message(ShardReplicaCommand::DrainReadyPrimaryWork));
                })
            }

            ShardReplicaCommand::HandleLinearizableSlotAccept {
                epoch,
                fence,
                seq,
                key,
                as_of_ts_ms,
                state_value,
                state_bincode,
                reply_to,
            } => {
                let _ = rt.hlc.observe_floor(as_of_ts_ms);
                let reconfig_rejected = state.reconfig_state.as_ref().is_some_and(|rc| {
                    (rc.is_joint() && epoch < rc.config_epoch())
                        || (!rc.is_voter(self.node_id) && !rc.is_learner(self.node_id))
                });
                if fence < state.promised_fence || reconfig_rejected {
                    reply_to.reply(SlotAcceptReplyWire {
                        shard_id: self.shard_id,
                        from_node_id: self.node_id,
                        ok: false,
                        promised_fence: state.promised_fence,
                        fence,
                        seq,
                        logical_clock_ms: state.data().logical_clock_ms.max(as_of_ts_ms),
                        want_roster_lease: false,
                    });
                    return Ok(self.maybe_finish_with_passivation(
                        context,
                        &mut rt,
                        ShardEffect::none(),
                    ));
                }
                let pre_promised = state.promised_fence;
                if fence > pre_promised {
                    self.fast_view.invalidate();
                }
                let persist_guard = self.fast_view.begin_persist();
                let fast_view = self.fast_view.clone();
                let state_bincode = if state_bincode.is_empty() {
                    state_value.encode_bincode()
                } else {
                    state_bincode
                };
                let event = ShardWalEvent::LinearizableSlotAccepted {
                    epoch: state.epoch.max(epoch),
                    fence,
                    seq,
                    origin_seq: state_value.stamp.origin_seq,
                    max_stamp: state_value.stamp,
                    key: key.clone(),
                    as_of_ts_ms,
                    state_bincode,
                };
                let runtime = self.runtime.clone();
                let shard_id = self.shard_id;
                let from_node_id = self.node_id;
                let self_ref = context.self_ref().clone();
                ShardEffect::persist(event).then(move |new_state: &ShardDurableState| {
                    let (want_roster_lease, should_drain) = {
                        let mut rt = runtime.lock().expect("shard runtime lock poisoned");
                        if fence > pre_promised {
                            rt.step_down_primary();
                        }
                        if rt.backup_lease_fence != fence {
                            rt.reset_backup_lease_state(fence);
                        }
                        rt.backup_lease_epoch = rt.backup_lease_epoch.max(epoch);
                        rt.fence_guard_until = Some(compute_grantor_guard_until(
                            now,
                            DEFAULT_LEASE_DURATION,
                            DEFAULT_CLOCK_DRIFT_GUARD,
                        ));
                        rt.backup_dirty_slots.entry(key).or_default().insert(seq);
                        rt.ack_sent_instants.insert(seq, now);
                        rt.sync_fast_view(&fast_view, new_state, false, None);
                        (rt.backup_wants_lease, rt.has_runnable_primary_work())
                    };
                    persist_guard.release();
                    reply_to.reply(SlotAcceptReplyWire {
                        shard_id,
                        from_node_id,
                        ok: true,
                        promised_fence: new_state.promised_fence,
                        fence,
                        seq,
                        logical_clock_ms: new_state.data().logical_clock_ms,
                        want_roster_lease,
                    });
                    if should_drain {
                        self_ref.tell(Hosted::Message(ShardReplicaCommand::DrainReadyPrimaryWork));
                    }
                })
            }

            ShardReplicaCommand::HandleLinearizableSlotCommit {
                epoch,
                fence,
                seq,
                key,
                state_value,
                granted_lease_ms,
            } => {
                if fence < state.promised_fence {
                    return Ok(self.maybe_finish_with_passivation(
                        context,
                        &mut rt,
                        ShardEffect::none(),
                    ));
                }
                let slot_id = SlotId { fence, seq };
                let matching_pending_stamp = state
                    .lin_keys
                    .get(key.as_slice())
                    .and_then(|lk| lk.pending_accepted.as_deref())
                    .filter(|(s, _)| *s == slot_id)
                    .map(|(_, st)| st.stamp);
                let already_committed = state
                    .lin_keys
                    .get(key.as_slice())
                    .is_some_and(|lk| lk.committed_slot >= slot_id);
                let (event_stamp, state_bincode) = match state_value {
                    Some(sv) => {
                        let stamp = sv.stamp;
                        let bytes = if matching_pending_stamp.is_some() {
                            Vec::new()
                        } else {
                            sv.encode_bincode()
                        };
                        (stamp, bytes)
                    }
                    None => {
                        if let Some(stamp) = matching_pending_stamp {
                            (stamp, Vec::new())
                        } else if already_committed {
                            // Idempotent no-op empty hint: keep runtime ooo/dirty/lease state advancing.
                            self.metrics
                                .replica_syncs_applied_total
                                .fetch_add(1, Ordering::Relaxed);
                            if rt.backup_lease_fence < fence {
                                rt.reset_backup_lease_state(fence);
                            }
                            if rt.backup_lease_fence == fence {
                                rt.backup_lease_epoch = rt.backup_lease_epoch.max(epoch);
                            }
                            let became_clean =
                                if let Some(seqs) = rt.backup_dirty_slots.get_mut(&key) {
                                    seqs.remove(&seq);
                                    if seqs.is_empty() {
                                        rt.backup_dirty_slots.remove(&key);
                                        true
                                    } else {
                                        false
                                    }
                                } else {
                                    true
                                };
                            if became_clean {
                                Self::answer_held_reads_for_key_in(
                                    self.shard_id,
                                    &self.metrics,
                                    state,
                                    &mut rt,
                                    &key,
                                );
                            }
                            if rt.backup_lease_fence == fence && seq > rt.contiguous_committed_seq {
                                rt.out_of_order_committed.insert(seq);
                                while let Some(next) = rt.contiguous_committed_seq.checked_add(1) {
                                    if rt.out_of_order_committed.remove(&next) {
                                        rt.contiguous_committed_seq = next;
                                    } else {
                                        break;
                                    }
                                }
                            }
                            let t0 = rt.ack_sent_instants.remove(&seq);
                            if granted_lease_ms > 0
                                && rt.backup_lease_fence == fence
                                && rt.contiguous_committed_seq >= seq
                                && rt.out_of_order_committed.is_empty()
                            {
                                if let Some(req_t0) = t0 {
                                    let valid_until =
                                        compute_grantee_valid_until(req_t0, granted_lease_ms);
                                    rt.roster_lease_until = Some(
                                        rt.roster_lease_until
                                            .map_or(valid_until, |cur| cur.max(valid_until)),
                                    );
                                }
                            }
                            rt.sync_fast_view(&self.fast_view, state, false, Some(&key));
                            return Ok(self.maybe_finish_with_passivation(
                                context,
                                &mut rt,
                                ShardEffect::none(),
                            ));
                        } else {
                            // Unknown or out-of-order empty hint: safely ignore without mutating state.
                            return Ok(self.maybe_finish_with_passivation(
                                context,
                                &mut rt,
                                ShardEffect::none(),
                            ));
                        }
                    }
                };
                let ts_ms = state.data().logical_clock_ms.max(event_stamp.hlc_ts_ms);
                let event = ShardWalEvent::LinearizableSlotCommitted {
                    epoch: state.epoch.max(epoch),
                    fence,
                    seq,
                    origin_seq: event_stamp.origin_seq,
                    max_stamp: event_stamp,
                    key: key.clone(),
                    as_of_ts_ms: ts_ms,
                    state_bincode,
                };
                let persist_guard = self.fast_view.begin_persist();
                let fast_view = self.fast_view.clone();
                let runtime = self.runtime.clone();
                let metrics = self.metrics.clone();
                let shard_id = self.shard_id;
                let self_ref = context.self_ref().clone();
                ShardEffect::persist(event).then(move |new_state: &ShardDurableState| {
                    metrics
                        .replica_syncs_applied_total
                        .fetch_add(1, Ordering::Relaxed);
                    let should_drain = {
                        let mut rt = runtime.lock().expect("shard runtime lock poisoned");
                        // Audit bug #6: reset backup lease fence for ANY seq when fence advances.
                        if rt.backup_lease_fence < fence {
                            rt.reset_backup_lease_state(fence);
                        }
                        if rt.backup_lease_fence == fence {
                            rt.backup_lease_epoch = rt.backup_lease_epoch.max(epoch);
                        }
                        let became_clean = if let Some(seqs) = rt.backup_dirty_slots.get_mut(&key) {
                            seqs.remove(&seq);
                            if seqs.is_empty() {
                                rt.backup_dirty_slots.remove(&key);
                                true
                            } else {
                                false
                            }
                        } else {
                            true
                        };
                        if became_clean {
                            Self::answer_held_reads_for_key_in(
                                shard_id, &metrics, new_state, &mut rt, &key,
                            );
                        }
                        if rt.backup_lease_fence == fence && seq > rt.contiguous_committed_seq {
                            rt.out_of_order_committed.insert(seq);
                            while let Some(next) = rt.contiguous_committed_seq.checked_add(1) {
                                if rt.out_of_order_committed.remove(&next) {
                                    rt.contiguous_committed_seq = next;
                                } else {
                                    break;
                                }
                            }
                        }
                        let t0 = rt.ack_sent_instants.remove(&seq);
                        if granted_lease_ms > 0
                            && rt.backup_lease_fence == fence
                            && rt.contiguous_committed_seq >= seq
                            && rt.out_of_order_committed.is_empty()
                        {
                            if let Some(req_t0) = t0 {
                                let valid_until =
                                    compute_grantee_valid_until(req_t0, granted_lease_ms);
                                rt.roster_lease_until = Some(
                                    rt.roster_lease_until
                                        .map_or(valid_until, |cur| cur.max(valid_until)),
                                );
                            }
                        }
                        rt.sync_fast_view(&fast_view, new_state, false, Some(&key));
                        rt.has_runnable_primary_work()
                    };
                    persist_guard.release();
                    if should_drain {
                        self_ref.tell(Hosted::Message(ShardReplicaCommand::DrainReadyPrimaryWork));
                    }
                })
            }

            ShardReplicaCommand::BatchHandleLinearizableSlotAccept { entries, reply_to } => {
                if entries.is_empty() {
                    reply_to.reply(BatchSlotAcceptReplyWire {
                        replies: Vec::new(),
                    });
                    return Ok(self.maybe_finish_with_passivation(
                        context,
                        &mut rt,
                        ShardEffect::none(),
                    ));
                }
                let pre_promised = state.promised_fence;
                let mut effective_promised_fence = state.promised_fence;
                let mut effective_epoch = state.epoch;
                let mut effective_clock_ms = state.logical_clock_ms();
                let mut any_fence_advanced = false;
                let mut immediate_replies: Vec<SlotAcceptReplyWire> = Vec::new();
                let mut events: Vec<ShardWalEvent> = Vec::with_capacity(entries.len());
                let mut accepted_meta: Vec<(u64, Ballot, u64, Vec<u8>)> =
                    Vec::with_capacity(entries.len());

                let mut any_immediate_ok = false;
                for item in entries {
                    let _ = rt.hlc.observe_floor(item.as_of_ts_ms);
                    let reconfig_rejected = state.reconfig_state.as_ref().is_some_and(|rc| {
                        (rc.is_joint() && item.epoch < rc.config_epoch())
                            || (!rc.is_voter(self.node_id) && !rc.is_learner(self.node_id))
                    });
                    // P1-2: compare against running effective_promised_fence across entries in the batch.
                    if item.fence < effective_promised_fence || reconfig_rejected {
                        immediate_replies.push(SlotAcceptReplyWire {
                            shard_id: self.shard_id,
                            from_node_id: self.node_id,
                            ok: false,
                            promised_fence: effective_promised_fence,
                            fence: item.fence,
                            seq: item.seq,
                            logical_clock_ms: effective_clock_ms.max(item.as_of_ts_ms),
                            want_roster_lease: false,
                        });
                        continue;
                    }
                    let slot_id = SlotId {
                        fence: item.fence,
                        seq: item.seq,
                    };
                    let already_committed = item.fence <= state.promised_fence
                        && state
                            .lin_keys
                            .get(item.key.as_slice())
                            .is_some_and(|lk| lk.committed_slot >= slot_id);
                    if already_committed {
                        effective_epoch = effective_epoch.max(item.epoch);
                        effective_clock_ms = effective_clock_ms
                            .max(item.as_of_ts_ms)
                            .max(item.state_stamp.hlc_ts_ms);
                        any_immediate_ok = true;
                        immediate_replies.push(SlotAcceptReplyWire {
                            shard_id: self.shard_id,
                            from_node_id: self.node_id,
                            ok: true,
                            promised_fence: effective_promised_fence,
                            fence: item.fence,
                            seq: item.seq,
                            logical_clock_ms: effective_clock_ms,
                            want_roster_lease: rt.backup_wants_lease,
                        });
                        continue;
                    }
                    if item.fence > effective_promised_fence {
                        effective_promised_fence = item.fence;
                        any_fence_advanced = true;
                    }
                    effective_epoch = effective_epoch.max(item.epoch);
                    effective_clock_ms = effective_clock_ms
                        .max(item.as_of_ts_ms)
                        .max(item.state_stamp.hlc_ts_ms);
                    let state_bincode = if item.state_bincode.is_empty() {
                        item.state_value
                            .as_ref()
                            .map_or_else(Vec::new, CommittedKeyState::encode_bincode)
                    } else {
                        item.state_bincode
                    };
                    events.push(ShardWalEvent::LinearizableSlotAccepted {
                        epoch: effective_epoch,
                        fence: item.fence,
                        seq: item.seq,
                        origin_seq: item.state_stamp.origin_seq,
                        max_stamp: item.state_stamp,
                        key: item.key.clone(),
                        as_of_ts_ms: item.as_of_ts_ms,
                        state_bincode,
                    });
                    accepted_meta.push((item.epoch, item.fence, item.seq, item.key));
                }

                if events.is_empty() {
                    if any_immediate_ok {
                        rt.fence_guard_until = Some(compute_grantor_guard_until(
                            now,
                            DEFAULT_LEASE_DURATION,
                            DEFAULT_CLOCK_DRIFT_GUARD,
                        ));
                    }
                    reply_to.reply(BatchSlotAcceptReplyWire {
                        replies: immediate_replies,
                    });
                    return Ok(self.maybe_finish_with_passivation(
                        context,
                        &mut rt,
                        ShardEffect::none(),
                    ));
                }

                if any_fence_advanced {
                    self.fast_view.invalidate();
                }
                let persist_guard = self.fast_view.begin_persist();
                let fast_view = self.fast_view.clone();
                let runtime = self.runtime.clone();
                let shard_id = self.shard_id;
                let from_node_id = self.node_id;
                let self_ref = context.self_ref().clone();

                ShardEffect::persist_all(events).then(move |new_state: &ShardDurableState| {
                    let mut replies = immediate_replies;
                    replies.reserve(accepted_meta.len());
                    let (want_roster_lease, should_drain) = {
                        let mut rt = runtime.lock().expect("shard runtime lock poisoned");
                        for (epoch, fence, seq, key) in accepted_meta {
                            if fence > pre_promised {
                                rt.step_down_primary();
                            }
                            if rt.backup_lease_fence != fence {
                                rt.reset_backup_lease_state(fence);
                            }
                            rt.backup_lease_epoch = rt.backup_lease_epoch.max(epoch);
                            rt.backup_dirty_slots.entry(key).or_default().insert(seq);
                            rt.ack_sent_instants.insert(seq, now);
                            replies.push(SlotAcceptReplyWire {
                                shard_id,
                                from_node_id,
                                ok: true,
                                promised_fence: new_state.promised_fence,
                                fence,
                                seq,
                                logical_clock_ms: new_state.logical_clock_ms(),
                                want_roster_lease: false, // filled below from rt.backup_wants_lease
                            });
                        }
                        rt.fence_guard_until = Some(compute_grantor_guard_until(
                            now,
                            DEFAULT_LEASE_DURATION,
                            DEFAULT_CLOCK_DRIFT_GUARD,
                        ));
                        rt.sync_fast_view(&fast_view, new_state, false, None);
                        (rt.backup_wants_lease, rt.has_runnable_primary_work())
                    };
                    if want_roster_lease {
                        for r in &mut replies {
                            if r.ok {
                                r.want_roster_lease = true;
                            }
                        }
                    }
                    persist_guard.release();
                    reply_to.reply(BatchSlotAcceptReplyWire { replies });
                    if should_drain {
                        self_ref.tell(Hosted::Message(ShardReplicaCommand::DrainReadyPrimaryWork));
                    }
                })
            }

            ShardReplicaCommand::BatchHandleLinearizableSlotCommit { entries } => {
                if entries.is_empty() {
                    return Ok(self.maybe_finish_with_passivation(
                        context,
                        &mut rt,
                        ShardEffect::none(),
                    ));
                }
                let mut effective_promised_fence = state.promised_fence;
                let mut effective_epoch = state.epoch;
                let mut effective_clock_ms = state.logical_clock_ms();
                let track_batch_slots = entries.len() > 1;
                let mut batch_committed_slot: HashMap<Vec<u8>, SlotId> = HashMap::new();
                let mut events: Vec<ShardWalEvent> = Vec::with_capacity(entries.len());
                // P1-2: defer all runtime updates (including already_committed empty hints)
                // into `.then(...)` when `events` is non-empty so ordering against WAL apply is exact.
                let mut applied_meta: Vec<(u64, Ballot, u64, Vec<u8>, u64)> =
                    Vec::with_capacity(entries.len());

                for item in entries {
                    if item.fence < effective_promised_fence {
                        continue;
                    }
                    let slot_id = SlotId {
                        fence: item.fence,
                        seq: item.seq,
                    };
                    let matching_pending_stamp = state
                        .lin_keys
                        .get(item.key.as_slice())
                        .and_then(|lk| lk.pending_accepted.as_deref())
                        .filter(|(s, _)| *s == slot_id)
                        .map(|(_, st)| st.stamp);
                    let already_committed = state
                        .lin_keys
                        .get(item.key.as_slice())
                        .is_some_and(|lk| lk.committed_slot >= slot_id)
                        || (track_batch_slots
                            && batch_committed_slot
                                .get(item.key.as_slice())
                                .is_some_and(|&s| s >= slot_id));

                    if let Some(stamp) = matching_pending_stamp {
                        effective_promised_fence = effective_promised_fence.max(item.fence);
                        effective_epoch = effective_epoch.max(item.epoch);
                        effective_clock_ms = effective_clock_ms.max(stamp.hlc_ts_ms);
                        if track_batch_slots {
                            batch_committed_slot
                                .entry(item.key.clone())
                                .and_modify(|s| {
                                    if slot_id > *s {
                                        *s = slot_id;
                                    }
                                })
                                .or_insert(slot_id);
                        }
                        events.push(ShardWalEvent::LinearizableSlotCommitted {
                            epoch: effective_epoch,
                            fence: item.fence,
                            seq: item.seq,
                            origin_seq: stamp.origin_seq,
                            max_stamp: stamp,
                            key: item.key.clone(),
                            as_of_ts_ms: effective_clock_ms,
                            state_bincode: Vec::new(),
                        });
                        applied_meta.push((
                            item.epoch,
                            item.fence,
                            item.seq,
                            item.key,
                            item.granted_lease_ms,
                        ));
                    } else if already_committed && item.fence <= state.promised_fence {
                        applied_meta.push((
                            item.epoch,
                            item.fence,
                            item.seq,
                            item.key,
                            item.granted_lease_ms,
                        ));
                    } else {
                        let resolved = if let Some(sv) = item.state_value {
                            let raw = if !item.state_bincode.is_empty() {
                                item.state_bincode
                            } else {
                                sv.encode_bincode()
                            };
                            Some((sv.stamp, raw))
                        } else if !item.state_bincode.is_empty() {
                            CommittedKeyState::decode_bincode(&item.state_bincode)
                                .ok()
                                .map(|sv| (sv.stamp, item.state_bincode))
                        } else {
                            None
                        };
                        if let Some((stamp, state_bincode)) = resolved {
                            effective_promised_fence = effective_promised_fence.max(item.fence);
                            effective_epoch = effective_epoch.max(item.epoch);
                            effective_clock_ms = effective_clock_ms.max(stamp.hlc_ts_ms);
                            if track_batch_slots {
                                batch_committed_slot
                                    .entry(item.key.clone())
                                    .and_modify(|s| {
                                        if slot_id > *s {
                                            *s = slot_id;
                                        }
                                    })
                                    .or_insert(slot_id);
                            }
                            events.push(ShardWalEvent::LinearizableSlotCommitted {
                                epoch: effective_epoch,
                                fence: item.fence,
                                seq: item.seq,
                                origin_seq: stamp.origin_seq,
                                max_stamp: stamp,
                                key: item.key.clone(),
                                as_of_ts_ms: effective_clock_ms,
                                state_bincode,
                            });
                            applied_meta.push((
                                item.epoch,
                                item.fence,
                                item.seq,
                                item.key,
                                item.granted_lease_ms,
                            ));
                        } else if already_committed {
                            applied_meta.push((
                                item.epoch,
                                item.fence,
                                item.seq,
                                item.key,
                                item.granted_lease_ms,
                            ));
                        }
                    }
                }

                if applied_meta.is_empty() {
                    return Ok(self.maybe_finish_with_passivation(
                        context,
                        &mut rt,
                        ShardEffect::none(),
                    ));
                }

                let apply_runtime_commits =
                    |shard_id: u16,
                     metrics: &ActorClusterMetrics,
                     fast_view: &ShardReadFastView,
                     cur_state: &ShardDurableState,
                     rt: &mut ShardEphemeralRuntime,
                     items: Vec<(u64, Ballot, u64, Vec<u8>, u64)>| {
                        let count = items.len() as u64;
                        metrics
                            .replica_syncs_applied_total
                            .fetch_add(count, Ordering::Relaxed);
                        for (epoch, fence, seq, key, granted_lease_ms) in items {
                            if rt.backup_lease_fence < fence {
                                rt.reset_backup_lease_state(fence);
                            }
                            if rt.backup_lease_fence == fence {
                                rt.backup_lease_epoch = rt.backup_lease_epoch.max(epoch);
                            }
                            let became_clean =
                                if let Some(seqs) = rt.backup_dirty_slots.get_mut(&key) {
                                    seqs.remove(&seq);
                                    if seqs.is_empty() {
                                        rt.backup_dirty_slots.remove(&key);
                                        true
                                    } else {
                                        false
                                    }
                                } else {
                                    true
                                };
                            if became_clean {
                                Self::answer_held_reads_for_key_in(
                                    shard_id, metrics, cur_state, rt, &key,
                                );
                            }
                            if rt.backup_lease_fence == fence && seq > rt.contiguous_committed_seq {
                                rt.out_of_order_committed.insert(seq);
                                while let Some(next) = rt.contiguous_committed_seq.checked_add(1) {
                                    if rt.out_of_order_committed.remove(&next) {
                                        rt.contiguous_committed_seq = next;
                                    } else {
                                        break;
                                    }
                                }
                            }
                            let t0 = rt.ack_sent_instants.remove(&seq);
                            if granted_lease_ms > 0
                                && rt.backup_lease_fence == fence
                                && rt.contiguous_committed_seq >= seq
                                && rt.out_of_order_committed.is_empty()
                            {
                                if let Some(req_t0) = t0 {
                                    let valid_until =
                                        compute_grantee_valid_until(req_t0, granted_lease_ms);
                                    rt.roster_lease_until = Some(
                                        rt.roster_lease_until
                                            .map_or(valid_until, |cur| cur.max(valid_until)),
                                    );
                                }
                            }
                        }
                        rt.sync_fast_view(fast_view, cur_state, false, None);
                    };

                if events.is_empty() {
                    apply_runtime_commits(
                        self.shard_id,
                        &self.metrics,
                        &self.fast_view,
                        state,
                        &mut rt,
                        applied_meta,
                    );
                    return Ok(self.maybe_finish_with_passivation(
                        context,
                        &mut rt,
                        ShardEffect::none(),
                    ));
                }

                let persist_guard = self.fast_view.begin_persist();
                let fast_view = self.fast_view.clone();
                let runtime = self.runtime.clone();
                let metrics = self.metrics.clone();
                let shard_id = self.shard_id;
                let self_ref = context.self_ref().clone();
                ShardEffect::persist_all(events).then(move |new_state: &ShardDurableState| {
                    let should_drain = {
                        let mut rt = runtime.lock().expect("shard runtime lock poisoned");
                        apply_runtime_commits(
                            shard_id,
                            &metrics,
                            &fast_view,
                            new_state,
                            &mut rt,
                            applied_meta,
                        );
                        rt.has_runnable_primary_work()
                    };
                    persist_guard.release();
                    if should_drain {
                        self_ref.tell(Hosted::Message(ShardReplicaCommand::DrainReadyPrimaryWork));
                    }
                })
            }

            ShardReplicaCommand::HandlePrimaryReadAndLease {
                epoch,
                from_node_id,
                want_roster_lease,
                key,
                as_of_ts_ms,
                op,
                siblings,
                replication,
                reply_to,
            } => {
                let rf = replication.replication_factor.max(1);
                let timeout = replication
                    .read_consistency
                    .timeout()
                    .unwrap_or(Duration::from_secs(2));
                let deadline = Instant::now() + timeout;
                if !has_quorum_capacity(state.reconfig_state.as_ref(), rf, self.node_id, &siblings)
                {
                    rt.primary_lease_until = None;
                    self.fast_view.invalidate();
                    reply_to.reply(PrimaryReadLeaseReplyWire {
                        shard_id: self.shard_id,
                        ok: false,
                        promised_fence: state.promised_fence,
                        active_fence: Ballot::ZERO,
                        committed_seq: 0,
                        granted_lease_ms: 0,
                        logical_clock_ms: state.data().logical_clock_ms,
                        reply: ClusterWireReply::quorum_timeout(),
                        sync_snapshot_bincode: Vec::new(),
                    });
                    return Ok(self.maybe_finish_with_passivation(
                        context,
                        &mut rt,
                        ShardEffect::none(),
                    ));
                }
                let needs_fence = rt.primary_fence.is_none() || rt.primary_placement_epoch < epoch;
                if needs_fence || rt.fence_phase.is_some() {
                    rt.pending_primary_actions
                        .push_back(PendingPrimaryAction::RemoteReadLease {
                            epoch,
                            from_node_id,
                            want_roster_lease,
                            key,
                            as_of_ts_ms,
                            op,
                            siblings: siblings.clone(),
                            replication,
                            deadline,
                            reply_to,
                        });
                    let eff = if rt.fence_phase.is_none() {
                        self.start_fence(
                            context,
                            state,
                            &mut rt,
                            epoch,
                            Ballot::ZERO,
                            siblings,
                            rf,
                            deadline,
                        )?
                    } else {
                        ShardEffect::none()
                    };
                    return Ok(self.maybe_finish_with_passivation(context, &mut rt, eff));
                }
                let check_now = Instant::now();
                let lease_expired = rt.primary_lease_until.is_none_or(|u| check_now >= u);
                let cannot_grant_sublease = want_roster_lease
                    && rt.inflight_slots.is_empty()
                    && rt.primary_lease_until.is_some_and(|u| {
                        compute_sublease_grant_ms(check_now, u, DEFAULT_CLOCK_DRIFT_GUARD).is_none()
                    });
                if lease_expired || cannot_grant_sublease {
                    let fence = rt.primary_fence.expect("checked fenced");
                    rt.pending_primary_actions
                        .push_back(PendingPrimaryAction::RemoteReadLease {
                            epoch,
                            from_node_id,
                            want_roster_lease,
                            key,
                            as_of_ts_ms,
                            op,
                            siblings: siblings.clone(),
                            replication,
                            deadline,
                            reply_to,
                        });
                    let eff = if rt.lease_renew.is_none() {
                        self.start_lease_renew(
                            context, state, &mut rt, fence, epoch, &siblings, rf, deadline,
                        )?
                    } else {
                        ShardEffect::none()
                    };
                    return Ok(self.maybe_finish_with_passivation(context, &mut rt, eff));
                }
                self.execute_primary_remote_read_lease(
                    context,
                    state,
                    &mut rt,
                    epoch,
                    from_node_id,
                    want_roster_lease,
                    key,
                    as_of_ts_ms,
                    op,
                    deadline,
                    reply_to,
                );
                ShardEffect::none()
            }

            ShardReplicaCommand::HandlePrimaryShardScan {
                epoch,
                as_of_ts_ms,
                query,
                limits,
                siblings,
                replication,
                reply_to,
            } => {
                let rf = replication.replication_factor.max(1);
                let timeout = replication
                    .read_consistency
                    .timeout()
                    .unwrap_or(Duration::from_secs(2));
                let deadline = Instant::now() + timeout;
                if !has_quorum_capacity(state.reconfig_state.as_ref(), rf, self.node_id, &siblings)
                {
                    rt.primary_lease_until = None;
                    self.fast_view.invalidate();
                    reply_to.reply(PrimaryShardScanReplyWire {
                        shard_id: self.shard_id,
                        ok: false,
                        timed_out: true,
                        response_frame: Vec::new(),
                    });
                    return Ok(self.maybe_finish_with_passivation(
                        context,
                        &mut rt,
                        ShardEffect::none(),
                    ));
                }
                let needs_fence = rt.primary_fence.is_none() || rt.primary_placement_epoch < epoch;
                if needs_fence || rt.fence_phase.is_some() {
                    rt.pending_primary_actions
                        .push_back(PendingPrimaryAction::PrimaryShardScan {
                            as_of_ts_ms,
                            query,
                            limits,
                            replication,
                            deadline,
                            reply_to,
                        });
                    let eff = if rt.fence_phase.is_none() {
                        self.start_fence(
                            context,
                            state,
                            &mut rt,
                            epoch,
                            Ballot::ZERO,
                            siblings,
                            rf,
                            deadline,
                        )?
                    } else {
                        ShardEffect::none()
                    };
                    return Ok(self.maybe_finish_with_passivation(context, &mut rt, eff));
                }
                if rt.primary_lease_until.is_none_or(|u| Instant::now() >= u) {
                    let fence = rt.primary_fence.expect("checked fenced");
                    rt.pending_primary_actions
                        .push_back(PendingPrimaryAction::PrimaryShardScan {
                            as_of_ts_ms,
                            query,
                            limits,
                            replication,
                            deadline,
                            reply_to,
                        });
                    let eff = if rt.lease_renew.is_none() {
                        self.start_lease_renew(
                            context, state, &mut rt, fence, epoch, &siblings, rf, deadline,
                        )?
                    } else {
                        ShardEffect::none()
                    };
                    return Ok(self.maybe_finish_with_passivation(context, &mut rt, eff));
                }
                self.execute_primary_shard_scan(
                    context,
                    state,
                    &mut rt,
                    as_of_ts_ms,
                    query,
                    limits,
                    deadline,
                    reply_to,
                );
                ShardEffect::none()
            }

            ShardReplicaCommand::WriteAcked {
                op_seq,
                from_node_id,
                ok,
            } => {
                if ok {
                    let completed = if let Some(pending) = rt.pending_writes.get_mut(&op_seq) {
                        pending.seen_nodes.insert(from_node_id);
                        pending.seen_nodes.len() >= pending.needed_sibling_acks
                    } else {
                        false
                    };
                    if completed {
                        if let Some(pending) = rt.pending_writes.remove(&op_seq) {
                            self.metrics
                                .quorum_writes_completed
                                .fetch_add(1, Ordering::Relaxed);
                            pending
                                .reply_to
                                .reply(ClusterWireReply::from_data_result(&pending.outcome));
                        }
                    }
                }
                ShardEffect::none()
            }

            ShardReplicaCommand::ReadResponded {
                read_seq,
                from_node_id,
                stamp,
                record,
            } => {
                let completed = if let Some(pending) = rt.pending_reads.get_mut(&read_seq) {
                    pending
                        .samples
                        .entry(from_node_id)
                        .or_insert(ReadSample { stamp, record });
                    pending.samples.len() >= pending.needed_total
                } else {
                    false
                };
                if completed {
                    if let Some(pending) = rt.pending_reads.remove(&read_seq) {
                        self.finalize_read_quorum(state, pending)
                    } else {
                        ShardEffect::none()
                    }
                } else {
                    ShardEffect::none()
                }
            }

            ShardReplicaCommand::ShardFenceResponded { rpc_seq, reply } => {
                let matches = matches!(
                    &rt.fence_phase,
                    Some(FencePhase::Collecting { rpc_seq: cur, .. }) if *cur == rpc_seq
                );
                if !matches {
                    return Ok(self.maybe_finish_with_passivation(
                        context,
                        &mut rt,
                        ShardEffect::none(),
                    ));
                }
                let phase = rt.fence_phase.take().expect("matched");
                let FencePhase::Collecting {
                    rpc_seq,
                    fence,
                    epoch,
                    rf,
                    t_send,
                    needed_total,
                    mut replies,
                    mut max_guard_wait_ms,
                    mut max_clock_ms,
                    siblings,
                    deadline,
                } = phase
                else {
                    unreachable!("matched Collecting")
                };

                if !reply.ok {
                    let higher = reply.promised_fence.max(fence);
                    if Instant::now() < deadline {
                        let rf = rt.pending_primary_actions.front().map_or(rf, |a| a.rf(rf));
                        let eff = self.start_fence(
                            context, state, &mut rt, epoch, higher, siblings, rf, deadline,
                        )?;
                        return Ok(self.maybe_finish_with_passivation(context, &mut rt, eff));
                    } else {
                        self.metrics
                            .quorum_timeouts_total
                            .fetch_add(1, Ordering::Relaxed);
                        while let Some(act) = rt.pending_primary_actions.pop_front() {
                            act.fail_timeout();
                        }
                        if let Some(rt_reply) = rt.pending_fence_reply.take() {
                            rt_reply.reply(ReplicaAckWire {
                                shard_id: self.shard_id,
                                epoch,
                                from_node_id: self.node_id,
                                ok: false,
                            });
                        }
                        return Ok(self.maybe_finish_with_passivation(
                            context,
                            &mut rt,
                            ShardEffect::none(),
                        ));
                    }
                }

                max_guard_wait_ms = max_guard_wait_ms.max(reply.guard_wait_ms);
                max_clock_ms = max_clock_ms.max(reply.logical_clock_ms);
                if let Ok(snap) =
                    bincode::deserialize::<ShardReplicaSnapshot>(&reply.snapshot_bincode)
                {
                    replies.insert(reply.from_node_id, snap);
                }

                let replied_ids: BTreeSet<ClusterNodeId> = replies.keys().copied().collect();
                if !quorum_satisfied(state.reconfig_state.as_ref(), rf, &replied_ids) {
                    rt.fence_phase = Some(FencePhase::Collecting {
                        rpc_seq,
                        fence,
                        epoch,
                        rf,
                        t_send,
                        needed_total,
                        replies,
                        max_guard_wait_ms,
                        max_clock_ms,
                        siblings,
                        deadline,
                    });
                    return Ok(self.maybe_finish_with_passivation(
                        context,
                        &mut rt,
                        ShardEffect::none(),
                    ));
                }

                // Majority (or joint C_old && C_new) fenced: construct merged recovery snapshot
                // (including DedupTable) and seal SlotId{fence, seq: 0} across a quorum (audit bug #7).
                let mut merged = state.clone();
                let mut lin_snaps = Vec::with_capacity(replies.len());
                for snap in replies.values() {
                    merged.data.with_write(|d| {
                        d.logical_clock_ms = d.logical_clock_ms.max(snap.logical_clock_ms);
                        let limits = d.limits;
                        merge_dedup_table(&mut d.dedup, &snap.dedup, &limits);
                    });
                    merged.max_stamp = merged.max_stamp.max(snap.max_stamp);
                    for (k, stamp, rec) in &snap.entries {
                        let _ = merged.apply_lww_entry(k.clone(), *stamp, rec.clone());
                    }
                    lin_snaps.push(snap.linearizable_keys.clone());
                }
                let recovered = merge_fence_snapshots(&lin_snaps);
                for (key, rec_state) in recovered {
                    let _ =
                        merged.commit_linearizable_key(key, SlotId { fence, seq: 0 }, rec_state);
                }
                let merged_clock_ms = merged.data.with_write(|d| {
                    d.logical_clock_ms = d.logical_clock_ms.max(max_clock_ms);
                    d.logical_clock_ms
                });
                merged.last_clock_ms = merged.last_clock_ms.max(merged_clock_ms);
                merged.promised_fence = fence;
                merged.next_slot_seq = 0;
                merged.committed_seq = 0;

                let recovery_snap = merged.build_snapshot();
                let snapshot_bincode =
                    bincode::serialize(&recovery_snap).expect("ShardReplicaSnapshot serializes");
                let guard_activate_at = Instant::now() + Duration::from_millis(max_guard_wait_ms);
                let _ = rt.hlc.observe_floor(merged_clock_ms);

                let is_joint = state
                    .reconfig_state
                    .as_ref()
                    .is_some_and(ShardReconfigState::is_joint);
                let seal_rpc_seq = rt.next_rpc_seq()?;
                let mut seal_sends = Vec::new();
                if needed_total > 1 || is_joint {
                    for sib in &siblings {
                        let ack_to = context.reply_to(move |ack: ReplicaAckWire| {
                            Hosted::Message(ShardReplicaCommand::FenceRecoveryAcked {
                                rpc_seq: seal_rpc_seq,
                                ack,
                            })
                        });
                        seal_sends.push((sib.node_ref.clone(), ack_to));
                    }
                }

                let persist_guard = self.fast_view.begin_persist();
                let fast_view = self.fast_view.clone();
                let runtime = self.runtime.clone();
                let self_node_id = self.node_id;
                let shard_id = self.shard_id;
                let self_ref = context.self_ref().clone();
                let event = ShardWalEvent::FenceRecovered {
                    epoch,
                    fence,
                    max_clock_ms: merged_clock_ms,
                    snapshot_bincode: snapshot_bincode.clone(),
                };
                ShardEffect::persist(event).then(move |new_state: &ShardDurableState| {
                    {
                        let mut rt = runtime.lock().expect("shard runtime lock poisoned");
                        rt.roster_guards.clear();
                        rt.primary_dirty_keys.clear();
                        rt.inflight_slots.clear();
                        if needed_total <= 1 && !is_joint {
                            if max_guard_wait_ms > 0 {
                                rt.fence_phase = Some(FencePhase::WaitingGuard {
                                    fence,
                                    epoch,
                                    t_send,
                                    activate_at: guard_activate_at,
                                    siblings,
                                    deadline,
                                });
                            } else {
                                rt.primary_fence = Some(fence);
                                rt.primary_placement_epoch = epoch;
                                rt.primary_lease_until = Some(t_send + DEFAULT_LEASE_DURATION);
                                if let Some(rt_reply) = rt.pending_fence_reply.take() {
                                    rt_reply.reply(ReplicaAckWire {
                                        shard_id,
                                        epoch,
                                        from_node_id: self_node_id,
                                        ok: true,
                                    });
                                }
                            }
                        } else {
                            let mut acked_nodes = BTreeSet::new();
                            acked_nodes.insert(self_node_id);
                            rt.fence_phase = Some(FencePhase::Sealing {
                                rpc_seq: seal_rpc_seq,
                                fence,
                                epoch,
                                rf,
                                t_send,
                                needed_total,
                                acked_nodes,
                                guard_activate_at,
                                siblings,
                                deadline,
                            });
                        }
                        rt.sync_fast_view(&fast_view, new_state, true, None);
                    }
                    persist_guard.release();
                    for (sib_ref, ack_to) in seal_sends {
                        sib_ref.tell(ClusterWireMessage::InstallShardSnapshot {
                            shard_id,
                            epoch,
                            snapshot_bincode: snapshot_bincode.clone(),
                            ack_to: Some(ack_to),
                        });
                    }
                    self_ref.tell(Hosted::Message(ShardReplicaCommand::DrainReadyPrimaryWork));
                })
            }

            ShardReplicaCommand::FenceRecoveryAcked { rpc_seq, ack } => {
                let matches = matches!(
                    &rt.fence_phase,
                    Some(FencePhase::Sealing { rpc_seq: cur, .. }) if *cur == rpc_seq
                );
                if !matches {
                    return Ok(self.maybe_finish_with_passivation(
                        context,
                        &mut rt,
                        ShardEffect::none(),
                    ));
                }
                if !ack.ok {
                    return Ok(self.maybe_finish_with_passivation(
                        context,
                        &mut rt,
                        ShardEffect::none(),
                    ));
                }
                let phase = rt.fence_phase.take().expect("matched Sealing");
                let FencePhase::Sealing {
                    rpc_seq,
                    fence,
                    epoch,
                    rf,
                    t_send,
                    needed_total,
                    mut acked_nodes,
                    guard_activate_at,
                    siblings,
                    deadline,
                } = phase
                else {
                    unreachable!("matched Sealing")
                };
                acked_nodes.insert(ack.from_node_id);
                if !quorum_satisfied(state.reconfig_state.as_ref(), rf, &acked_nodes) {
                    rt.fence_phase = Some(FencePhase::Sealing {
                        rpc_seq,
                        fence,
                        epoch,
                        rf,
                        t_send,
                        needed_total,
                        acked_nodes,
                        guard_activate_at,
                        siblings,
                        deadline,
                    });
                    ShardEffect::none()
                } else if Instant::now() < guard_activate_at {
                    rt.fence_phase = Some(FencePhase::WaitingGuard {
                        fence,
                        epoch,
                        t_send,
                        activate_at: guard_activate_at,
                        siblings,
                        deadline,
                    });
                    ShardEffect::none()
                } else {
                    self.activate_primary_fence(
                        context, state, &mut rt, fence, epoch, t_send, siblings,
                    )?
                }
            }

            ShardReplicaCommand::LeaseRenewResponded { rpc_seq, reply } => {
                let matches = rt
                    .lease_renew
                    .as_ref()
                    .is_some_and(|r| r.rpc_seq == rpc_seq);
                if !matches {
                    return Ok(self.maybe_finish_with_passivation(
                        context,
                        &mut rt,
                        ShardEffect::none(),
                    ));
                }
                let mut renew = rt.lease_renew.take().expect("matched");
                if !reply.ok {
                    rt.primary_lease_until = None;
                    if reply.promised_fence > renew.fence {
                        rt.step_down_primary();
                    }
                    self.fast_view.invalidate();
                    return Ok(self.maybe_finish_with_passivation(
                        context,
                        &mut rt,
                        ShardEffect::none(),
                    ));
                }
                let _ = rt.hlc.observe_floor(reply.logical_clock_ms);
                renew.ok_nodes.insert(reply.from_node_id);
                if !quorum_satisfied(state.reconfig_state.as_ref(), renew.rf, &renew.ok_nodes) {
                    rt.lease_renew = Some(renew);
                    ShardEffect::none()
                } else {
                    rt.primary_lease_until = Some(renew.t_send + DEFAULT_LEASE_DURATION);
                    rt.sync_fast_view(&self.fast_view, state, false, None);
                    self.drain_one_pending_primary_action(context, state, &mut rt)?
                }
            }

            ShardReplicaCommand::ApplyPrimaryLeaseRenew {
                epoch,
                fence,
                t_send,
                ok_nodes,
                rf,
            } => {
                if rt.primary_fence == Some(fence)
                    && rt.primary_placement_epoch == epoch
                    && rt.fence_phase.is_none()
                    && state.promised_fence == fence
                    && state.epoch >= epoch
                    && quorum_satisfied(state.reconfig_state.as_ref(), rf, &ok_nodes)
                {
                    let new_guard = compute_grantor_guard_until(
                        t_send,
                        DEFAULT_LEASE_DURATION,
                        DEFAULT_CLOCK_DRIFT_GUARD,
                    );
                    rt.fence_guard_until = Some(
                        rt.fence_guard_until
                            .map_or(new_guard, |old| old.max(new_guard)),
                    );
                    let new_until = t_send + DEFAULT_LEASE_DURATION;
                    rt.primary_lease_until = Some(
                        rt.primary_lease_until
                            .map_or(new_until, |old| old.max(new_until)),
                    );
                    rt.sync_fast_view(&self.fast_view, state, false, None);
                    if !rt.pending_primary_actions.is_empty() {
                        self.drain_one_pending_primary_action(context, state, &mut rt)?
                    } else {
                        ShardEffect::none()
                    }
                } else {
                    ShardEffect::none()
                }
            }

            ShardReplicaCommand::SlotAcceptResponded {
                seq,
                rpc_seq,
                reply,
            } => {
                let matches = rt
                    .inflight_slots
                    .get(&seq)
                    .is_some_and(|s| s.rpc_seq == rpc_seq);
                if !matches {
                    return Ok(self.maybe_finish_with_passivation(
                        context,
                        &mut rt,
                        ShardEffect::none(),
                    ));
                }
                if !reply.ok {
                    let higher = reply.promised_fence;
                    self.fast_view.invalidate();
                    if higher > state.promised_fence {
                        let event = ShardWalEvent::FencePromised {
                            epoch: state.epoch,
                            fence: higher,
                            as_of_ts_ms: reply.logical_clock_ms,
                        };
                        let persist_guard = self.fast_view.begin_persist();
                        let fast_view = self.fast_view.clone();
                        let runtime = self.runtime.clone();
                        let self_ref = context.self_ref().clone();
                        return Ok(ShardEffect::persist(event).then(
                            move |_new_state: &ShardDurableState| {
                                runtime
                                    .lock()
                                    .expect("shard runtime lock poisoned")
                                    .step_down_primary();
                                fast_view.invalidate();
                                persist_guard.release();
                                self_ref.tell(Hosted::Message(
                                    ShardReplicaCommand::DrainReadyPrimaryWork,
                                ));
                            },
                        ));
                    }
                    rt.step_down_primary();
                    return Ok(self.maybe_finish_with_passivation(
                        context,
                        &mut rt,
                        ShardEffect::none(),
                    ));
                }
                let _ = rt.hlc.observe_floor(reply.logical_clock_ms);
                if let Some(slot) = rt.inflight_slots.get_mut(&seq) {
                    slot.acked_nodes.insert(reply.from_node_id);
                    if reply.want_roster_lease {
                        slot.lease_requesters.insert(reply.from_node_id);
                    }
                }
                self.try_commit_inflight_slot(context, state, &mut rt, seq)
            }

            ShardReplicaCommand::BatchSlotAcceptResponded { replies } => {
                // P1-2: process any matching rejection / higher promised_fence step-down
                // strictly BEFORE committing any sibling slot from the same batch.
                let mut matched_ok: Vec<(u64, SlotAcceptReplyWire)> =
                    Vec::with_capacity(replies.len());
                let mut rejected = false;
                let mut highest_fence = Ballot::ZERO;
                let mut max_rejected_clock_ms = 0u64;
                for (seq, rpc_seq, reply) in replies {
                    let matches = rt
                        .inflight_slots
                        .get(&seq)
                        .is_some_and(|s| s.rpc_seq == rpc_seq);
                    if !matches {
                        continue;
                    }
                    if !reply.ok {
                        rejected = true;
                        if reply.promised_fence > highest_fence {
                            highest_fence = reply.promised_fence;
                        }
                        max_rejected_clock_ms =
                            max_rejected_clock_ms.max(reply.logical_clock_ms);
                    } else {
                        matched_ok.push((seq, reply));
                    }
                }
                if rejected {
                    self.fast_view.invalidate();
                    if highest_fence > state.promised_fence {
                        let event = ShardWalEvent::FencePromised {
                            epoch: state.epoch,
                            fence: highest_fence,
                            as_of_ts_ms: max_rejected_clock_ms,
                        };
                        let persist_guard = self.fast_view.begin_persist();
                        let fast_view = self.fast_view.clone();
                        let runtime = self.runtime.clone();
                        let self_ref = context.self_ref().clone();
                        return Ok(ShardEffect::persist(event).then(
                            move |_new_state: &ShardDurableState| {
                                runtime
                                    .lock()
                                    .expect("shard runtime lock poisoned")
                                    .step_down_primary();
                                fast_view.invalidate();
                                persist_guard.release();
                                self_ref.tell(Hosted::Message(
                                    ShardReplicaCommand::DrainReadyPrimaryWork,
                                ));
                            },
                        ));
                    }
                    rt.step_down_primary();
                    return Ok(self.maybe_finish_with_passivation(
                        context,
                        &mut rt,
                        ShardEffect::none(),
                    ));
                }
                if matched_ok.is_empty() {
                    return Ok(self.maybe_finish_with_passivation(
                        context,
                        &mut rt,
                        ShardEffect::none(),
                    ));
                }
                let mut candidate_seqs = Vec::with_capacity(matched_ok.len());
                for (seq, reply) in matched_ok {
                    let _ = rt.hlc.observe_floor(reply.logical_clock_ms);
                    if let Some(slot) = rt.inflight_slots.get_mut(&seq) {
                        slot.acked_nodes.insert(reply.from_node_id);
                        if reply.want_roster_lease {
                            slot.lease_requesters.insert(reply.from_node_id);
                        }
                        candidate_seqs.push(seq);
                    }
                }
                self.try_commit_inflight_slots(context, state, &mut rt, &candidate_seqs)
            }

            ShardReplicaCommand::PrimaryReadLeaseResponded { rpc_seq, reply } => {
                let Some(rpc) = rt.pending_backup_read_rpcs.remove(&rpc_seq) else {
                    return Ok(self.maybe_finish_with_passivation(
                        context,
                        &mut rt,
                        ShardEffect::none(),
                    ));
                };
                if !reply.ok {
                    self.metrics
                        .quorum_timeouts_total
                        .fetch_add(1, Ordering::Relaxed);
                    rpc.reply_to.reply(ClusterWireReply::quorum_timeout());
                    return Ok(self.maybe_finish_with_passivation(
                        context,
                        &mut rt,
                        ShardEffect::none(),
                    ));
                }
                let _ = rt.hlc.observe_floor(reply.logical_clock_ms);
                if !reply.sync_snapshot_bincode.is_empty()
                    && reply.active_fence >= state.promised_fence
                {
                    let pre_promised = state.promised_fence;
                    let event = ShardWalEvent::SnapshotMerged {
                        epoch: state.epoch.max(rpc.epoch),
                        snapshot_bincode: reply.sync_snapshot_bincode,
                    };
                    let persist_guard = self.fast_view.begin_persist();
                    let fast_view = self.fast_view.clone();
                    let runtime = self.runtime.clone();
                    let metrics = self.metrics.clone();
                    let shard_id = self.shard_id;
                    let self_ref = context.self_ref().clone();
                    return Ok(ShardEffect::persist(event).then(
                        move |new_state: &ShardDurableState| {
                            {
                                let mut rt = runtime.lock().expect("shard runtime lock poisoned");
                                // Audit bug #3: ONLY clear all dirty slots when fence strictly advances;
                                // on same-fence delayed replies prune only seq <= reply.committed_seq!
                                if reply.active_fence > pre_promised {
                                    rt.reset_backup_lease_state(reply.active_fence);
                                    rt.contiguous_committed_seq = reply.committed_seq;
                                } else if reply.active_fence == pre_promised {
                                    if rt.backup_lease_fence != reply.active_fence {
                                        rt.backup_lease_fence = reply.active_fence;
                                    }
                                    let mut became_clean_keys = Vec::new();
                                    for (k, seqs) in rt.backup_dirty_slots.iter_mut() {
                                        seqs.retain(|&s| s > reply.committed_seq);
                                        if seqs.is_empty() {
                                            became_clean_keys.push(k.clone());
                                        }
                                    }
                                    for k in became_clean_keys {
                                        rt.backup_dirty_slots.remove(&k);
                                        Self::answer_held_reads_for_key_in(
                                            shard_id, &metrics, new_state, &mut rt, &k,
                                        );
                                    }
                                    rt.contiguous_committed_seq =
                                        rt.contiguous_committed_seq.max(reply.committed_seq);
                                    let contiguous = rt.contiguous_committed_seq;
                                    rt.out_of_order_committed.retain(|&s| s > contiguous);
                                    while let Some(next) =
                                        rt.contiguous_committed_seq.checked_add(1)
                                    {
                                        if rt.out_of_order_committed.remove(&next) {
                                            rt.contiguous_committed_seq = next;
                                        } else {
                                            break;
                                        }
                                    }
                                }
                                if reply.granted_lease_ms > 0
                                    && reply.active_fence == new_state.promised_fence
                                    && rt.out_of_order_committed.is_empty()
                                {
                                    let valid_until = compute_grantee_valid_until(
                                        rpc.req_sent_at,
                                        reply.granted_lease_ms,
                                    );
                                    rt.backup_lease_epoch = rt.backup_lease_epoch.max(rpc.epoch);
                                    rt.roster_lease_until = Some(
                                        rt.roster_lease_until
                                            .map_or(valid_until, |cur| cur.max(valid_until)),
                                    );
                                }
                                rt.sync_fast_view(&fast_view, new_state, true, None);
                            }
                            persist_guard.release();
                            metrics
                                .quorum_reads_completed
                                .fetch_add(1, Ordering::Relaxed);
                            rpc.reply_to.reply(reply.reply);
                            self_ref
                                .tell(Hosted::Message(ShardReplicaCommand::DrainReadyPrimaryWork));
                        },
                    ));
                }

                if reply.granted_lease_ms > 0
                    && reply.active_fence == state.promised_fence
                    && rt.out_of_order_committed.is_empty()
                {
                    let valid_until =
                        compute_grantee_valid_until(rpc.req_sent_at, reply.granted_lease_ms);
                    rt.backup_lease_epoch = rt.backup_lease_epoch.max(rpc.epoch);
                    rt.roster_lease_until = Some(
                        rt.roster_lease_until
                            .map_or(valid_until, |cur| cur.max(valid_until)),
                    );
                    rt.sync_fast_view(&self.fast_view, state, false, None);
                }
                self.metrics
                    .quorum_reads_completed
                    .fetch_add(1, Ordering::Relaxed);
                rpc.reply_to.reply(reply.reply);
                ShardEffect::none()
            }

            ShardReplicaCommand::DeadlineTick => {
                rt.armed_deadline = None;
                self.sweep_expired(context, state, &mut rt)?
            }

            ShardReplicaCommand::ExportSnapshot { reply_to } => {
                let snap = state.build_snapshot();
                let snap_bytes =
                    bincode::serialize(&snap).expect("ShardReplicaSnapshot serializes");
                self.metrics
                    .snapshots_exported_total
                    .fetch_add(1, Ordering::Relaxed);
                reply_to.reply(ClusterWireReply::snapshot(state.epoch, snap_bytes));
                ShardEffect::none()
            }

            ShardReplicaCommand::ExportAndPushSnapshot { epoch, target_ref } => {
                if !state.has_any_data() && state.promised_fence.is_zero() {
                    return Ok(self.maybe_finish_with_passivation(
                        context,
                        &mut rt,
                        ShardEffect::none(),
                    ));
                }
                let effective_epoch = state.epoch.max(epoch);
                let snap = state.build_snapshot();
                let snapshot_bincode =
                    bincode::serialize(&snap).expect("ShardReplicaSnapshot serializes");
                self.metrics
                    .snapshots_exported_total
                    .fetch_add(1, Ordering::Relaxed);
                target_ref.tell(ClusterWireMessage::InstallShardSnapshot {
                    shard_id: self.shard_id,
                    epoch: effective_epoch,
                    snapshot_bincode,
                    ack_to: None,
                });
                ShardEffect::none()
            }

            ShardReplicaCommand::InstallSnapshot {
                epoch,
                snapshot,
                ack_to,
            } => {
                let snap_fence = snapshot.fence_ballot;
                let _ = rt.hlc.observe_floor(snapshot.max_stamp.hlc_ts_ms);
                let snapshot_bincode =
                    bincode::serialize(&snapshot).expect("ShardReplicaSnapshot serializes");
                let event = ShardWalEvent::SnapshotMerged {
                    epoch: state.epoch.max(epoch),
                    snapshot_bincode,
                };
                let pre_promised = state.promised_fence;
                if snap_fence > pre_promised {
                    self.fast_view.invalidate();
                }
                let persist_guard = self.fast_view.begin_persist();
                let fast_view = self.fast_view.clone();
                let metrics = self.metrics.clone();
                let runtime = self.runtime.clone();
                let shard_id = self.shard_id;
                let from_node_id = self.node_id;
                ShardEffect::persist(event).then(move |new_state: &ShardDurableState| {
                    {
                        let mut rt = runtime.lock().expect("shard runtime lock poisoned");
                        if snap_fence > pre_promised {
                            rt.step_down_primary();
                            if rt.backup_lease_fence < snap_fence {
                                rt.reset_backup_lease_state(snap_fence);
                            }
                        }
                        rt.sync_fast_view(&fast_view, new_state, true, None);
                    }
                    persist_guard.release();
                    metrics
                        .snapshots_installed_total
                        .fetch_add(1, Ordering::Relaxed);
                    if let Some(ack) = ack_to {
                        ack.reply(ReplicaAckWire {
                            shard_id,
                            epoch: new_state.epoch,
                            from_node_id,
                            ok: true,
                        });
                    }
                })
            }

            ShardReplicaCommand::BeginReconfig {
                config_epoch,
                old_voters,
                new_voters,
                learner_refs,
                reply_to,
            } => {
                let base = match &state.reconfig_state {
                    Some(cur) => cur.clone(),
                    None => ShardReconfigState::stable(config_epoch.saturating_sub(1), old_voters),
                };
                let joint = match base.begin_joint(config_epoch, new_voters) {
                    Ok(j) => j,
                    Err(_) => {
                        if let Some(rt_reply) = reply_to {
                            rt_reply.reply(ReplicaAckWire {
                                shard_id: self.shard_id,
                                epoch: state.epoch,
                                from_node_id: self.node_id,
                                ok: false,
                            });
                        }
                        return Ok(self.maybe_finish_with_passivation(
                            context,
                            &mut rt,
                            ShardEffect::none(),
                        ));
                    }
                };
                let retiring = match &joint {
                    ShardReconfigState::Joint {
                        old_voters,
                        new_voters,
                        ..
                    } => old_voters.difference(new_voters).next().is_some(),
                    ShardReconfigState::Stable { .. } => false,
                };
                let learners = joint.learners().cloned().unwrap_or_default();
                let pushed_seq = state.committed_seq;
                let mut learner_sends = Vec::new();
                for (learner_id, learner_ref) in learner_refs {
                    if learners.contains(&learner_id) {
                        let ack_to = context.reply_to(move |ack: ReplicaAckWire| {
                            Hosted::Message(ShardReplicaCommand::LearnerCatchUpAcked {
                                config_epoch,
                                pushed_seq,
                                ack,
                            })
                        });
                        learner_sends.push((learner_ref, ack_to));
                    }
                }
                let snap_bytes = bincode::serialize(&state.build_snapshot())
                    .expect("ShardReplicaSnapshot serializes");
                let event = ShardWalEvent::SnapshotMerged {
                    epoch: state.epoch.max(config_epoch),
                    snapshot_bincode: encode_reconfig_only_envelope(&joint),
                };
                self.fast_view.invalidate();
                let persist_guard = self.fast_view.begin_persist();
                let fast_view = self.fast_view.clone();
                let runtime = self.runtime.clone();
                let shard_id = self.shard_id;
                let from_node_id = self.node_id;
                ShardEffect::persist(event).then(move |new_state: &ShardDurableState| {
                    {
                        let mut rt = runtime.lock().expect("shard runtime lock poisoned");
                        rt.learner_progress.clear();
                        if retiring {
                            let guard = reconfig_guard_until(Instant::now());
                            rt.reconfig_guard_until =
                                Some(rt.reconfig_guard_until.map_or(guard, |cur| cur.max(guard)));
                        }
                        rt.sync_fast_view(&fast_view, new_state, false, None);
                    }
                    persist_guard.release();
                    for (learner_ref, ack_to) in learner_sends {
                        learner_ref.tell(ClusterWireMessage::InstallShardSnapshot {
                            shard_id,
                            epoch: new_state.epoch,
                            snapshot_bincode: snap_bytes.clone(),
                            ack_to: Some(ack_to),
                        });
                    }
                    if let Some(rt_reply) = reply_to {
                        rt_reply.reply(ReplicaAckWire {
                            shard_id,
                            epoch: new_state.epoch,
                            from_node_id,
                            ok: true,
                        });
                    }
                })
            }

            ShardReplicaCommand::LearnerCatchUpAcked {
                config_epoch,
                pushed_seq,
                ack,
            } => {
                if ack.ok
                    && state
                        .reconfig_state
                        .as_ref()
                        .is_some_and(|rc| rc.is_joint() && rc.config_epoch() == config_epoch)
                {
                    rt.learner_progress
                        .entry(ack.from_node_id)
                        .and_modify(|cur| *cur = (*cur).max(pushed_seq))
                        .or_insert(pushed_seq);
                }
                ShardEffect::none()
            }

            ShardReplicaCommand::RecordLearnerProgress {
                learner_id,
                caught_up_seq,
            } => {
                rt.learner_progress
                    .entry(learner_id)
                    .and_modify(|cur| *cur = (*cur).max(caught_up_seq))
                    .or_insert(caught_up_seq);
                ShardEffect::none()
            }

            ShardReplicaCommand::FinalizeReconfig {
                config_epoch,
                reply_to,
            } => {
                let Some(current) = &state.reconfig_state else {
                    if let Some(rt_reply) = reply_to {
                        rt_reply.reply(ReplicaAckWire {
                            shard_id: self.shard_id,
                            epoch: state.epoch,
                            from_node_id: self.node_id,
                            ok: false,
                        });
                    }
                    return Ok(self.maybe_finish_with_passivation(
                        context,
                        &mut rt,
                        ShardEffect::none(),
                    ));
                };
                let finalized =
                    match current.finalize(config_epoch, &rt.learner_progress, state.committed_seq)
                    {
                        Ok(st) => st,
                        Err(_) => {
                            if let Some(rt_reply) = reply_to {
                                rt_reply.reply(ReplicaAckWire {
                                    shard_id: self.shard_id,
                                    epoch: state.epoch,
                                    from_node_id: self.node_id,
                                    ok: false,
                                });
                            }
                            return Ok(self.maybe_finish_with_passivation(
                                context,
                                &mut rt,
                                ShardEffect::none(),
                            ));
                        }
                    };
                let still_member = finalized.is_voter(self.node_id);
                let event = ShardWalEvent::SnapshotMerged {
                    epoch: state.epoch.max(finalized.config_epoch()),
                    snapshot_bincode: encode_reconfig_only_envelope(&finalized),
                };
                self.fast_view.invalidate();
                let persist_guard = self.fast_view.begin_persist();
                let fast_view = self.fast_view.clone();
                let runtime = self.runtime.clone();
                let shard_id = self.shard_id;
                let from_node_id = self.node_id;
                ShardEffect::persist(event).then(move |new_state: &ShardDurableState| {
                    {
                        let mut rt = runtime.lock().expect("shard runtime lock poisoned");
                        rt.learner_progress.clear();
                        if !still_member {
                            rt.step_down_primary();
                            rt.roster_lease_until = None;
                            fast_view.invalidate();
                        } else {
                            rt.sync_fast_view(&fast_view, new_state, false, None);
                        }
                    }
                    persist_guard.release();
                    if let Some(rt_reply) = reply_to {
                        rt_reply.reply(ReplicaAckWire {
                            shard_id,
                            epoch: new_state.epoch,
                            from_node_id,
                            ok: true,
                        });
                    }
                })
            }

            ShardReplicaCommand::StepDownPrimary { reply_to } => {
                rt.step_down_primary();
                self.fast_view.invalidate();
                if let Some(rt_reply) = reply_to {
                    rt_reply.reply(ReplicaAckWire {
                        shard_id: self.shard_id,
                        epoch: state.epoch,
                        from_node_id: self.node_id,
                        ok: true,
                    });
                }
                ShardEffect::none()
            }

            ShardReplicaCommand::TriggerPrimaryFence {
                epoch,
                siblings,
                rf,
                timeout,
                reply_to,
            } => {
                if let Some(prev) = rt.pending_fence_reply.take() {
                    prev.reply(ReplicaAckWire {
                        shard_id: self.shard_id,
                        epoch: state.epoch,
                        from_node_id: self.node_id,
                        ok: false,
                    });
                }
                if !has_quorum_capacity(
                    state.reconfig_state.as_ref(),
                    rf.max(1),
                    self.node_id,
                    &siblings,
                ) {
                    if let Some(rt_reply) = reply_to {
                        rt_reply.reply(ReplicaAckWire {
                            shard_id: self.shard_id,
                            epoch,
                            from_node_id: self.node_id,
                            ok: false,
                        });
                    }
                    return Ok(self.maybe_finish_with_passivation(
                        context,
                        &mut rt,
                        ShardEffect::none(),
                    ));
                }
                rt.pending_fence_reply = reply_to;
                let deadline = Instant::now() + timeout;
                self.start_fence(
                    context,
                    state,
                    &mut rt,
                    epoch,
                    Ballot::ZERO,
                    siblings,
                    rf.max(1),
                    deadline,
                )?
            }
        };

        Ok(self.maybe_finish_with_passivation(context, &mut rt, effect))
    }
}

impl EventSourced for ShardReplicaActor {
    type Command = Hosted<ShardReplicaCommand>;
    type Timers = Timed;
    type Stash = Unstashed;
    type Event = ShardWalEvent;
    type State = ShardDurableState;
    type Snapshot = ShardDurableSnapshot;
    type Error = ShardActorFault;

    fn persistence_id(&self) -> PersistenceId {
        shard_persistence_id(self.node_id, self.shard_id)
    }

    fn init(&self) -> Result<Self::State, Self::Error> {
        Ok(ShardDurableState::new())
    }

    fn init_from_snapshot(&self, snapshot: Self::Snapshot) -> Result<Self::State, Self::Error> {
        ShardDurableState::from_durable_snapshot(snapshot)
    }

    fn recovered(
        &self,
        _context: &ActorContext<Self::Command, Self::Timers, Self::Stash>,
        mut state: Self::State,
    ) -> Result<Self::State, Self::Error> {
        self.metrics
            .shard_spawns_total
            .fetch_add(1, Ordering::Relaxed);
        let has_recovered_state = state.persisted_event_count > 0
            || !state.promised_fence.is_zero()
            || state.has_any_data();
        if has_recovered_state {
            self.metrics
                .persistence_recoveries_total
                .fetch_add(1, Ordering::Relaxed);
        }
        // Audit bug #1: after crash/restart with any durable promised_fence,
        // arm the full quiet guard (lease + drift) immediately.
        let post_recovery_guard = (!state.promised_fence.is_zero()).then(|| {
            compute_grantor_guard_until(
                Instant::now(),
                DEFAULT_LEASE_DURATION,
                DEFAULT_CLOCK_DRIFT_GUARD,
            )
        });
        self.fast_view.reset_and_clear();
        self.fast_view.attach_data(&mut state.data);
        let mut rt = self.runtime.lock().expect("shard runtime lock poisoned");
        *rt = ShardEphemeralRuntime::new(state.data().logical_clock_ms, post_recovery_guard);
        Ok(state)
    }

    fn apply(&self, state: Self::State, event: Self::Event) -> Self::State {
        state.apply_event(event)
    }

    fn snapshot(&self, state: &Self::State) -> Result<Option<Self::Snapshot>, Self::Error> {
        let should_snap = self.snapshot_every_n_events.is_some_and(|n| {
            state.persisted_event_count > 0 && state.persisted_event_count % n == 0
        });
        if should_snap {
            Ok(Some(state.to_durable_snapshot()))
        } else {
            Ok(None)
        }
    }

    fn handle(
        &self,
        context: &ActorContext<Self::Command, Self::Timers, Self::Stash>,
        incoming: Incoming<Self::Command>,
        state: &Self::State,
    ) -> Result<Effect<Self>, Self::Error> {
        self.handle_incoming(context, incoming, state)
            .map(ShardEffect::into_tellus_effect)
    }
}

/// Cache-line-aligned resident linearizable shard cell for
/// `ActorPersistenceConfig::Memory` when passivation is disabled (Spec 0023 Wave 7).
///
/// Shares 100% of [`ShardReplicaActor`] protocol semantics (fencing, Bodega
/// leases, reconfiguration, read holds, idempotency, metrics) under a strict
/// lock order (`state` -> `actor.runtime`) while eliminating `tellus::EventSourced`
/// serialization, `EphemeralMemoryStore` retention overhead, and steady-state
/// per-shard mailbox hops on `actor-strong-mem`.
#[repr(align(64))]
pub struct StrongMemoryShardCell {
    state: Mutex<ShardDurableState>,
    actor: Arc<ShardReplicaActor>,
}

/// Lock-free (`OnceLock`) 1,024-entry table of resident [`StrongMemoryShardCell`]s.
/// Strictly `None` under Disk WAL, passivation-enabled Memory, or Eventual mode.
pub type StrongMemoryShardTable = Arc<[OnceLock<Arc<StrongMemoryShardCell>>]>;

pub fn allocate_strong_memory_shard_table() -> StrongMemoryShardTable {
    let mut v = Vec::with_capacity(crate::storage::LOGICAL_SHARD_COUNT as usize);
    for _ in 0..crate::storage::LOGICAL_SHARD_COUNT {
        v.push(OnceLock::new());
    }
    v.into()
}

impl StrongMemoryShardCell {
    pub fn new(actor: ShardReplicaActor) -> Self {
        let mut state = ShardDurableState::new();
        actor.fast_view.reset_and_clear();
        actor.fast_view.attach_data(&mut state.data);
        Self {
            state: Mutex::new(state),
            actor: Arc::new(actor),
        }
    }

    /// Zero-mailbox inline primary plain-`SET` fast path for resident `Memory` mode.
    /// Returns `true` if accepted & dispatched inline; `false` if the caller should
    /// fall back to `PrimaryWriteCoalescer` / actor mailbox (unfenced, joint reconfig,
    /// dirty/queued key, RF=1, or out-of-limits).
    #[allow(clippy::too_many_arguments)]
    pub fn try_inline_primary_set(
        &self,
        epoch: u64,
        request_id: u64,
        key: &[u8],
        value: &[u8],
        siblings: Arc<[SiblingReplica]>,
        replication: ReplicationConfig,
        deadline: Instant,
        reply_tx: &tokio::sync::mpsc::UnboundedSender<AsyncV2FastSetCompletion>,
        origin_shard_ref: &ActorRef<Hosted<ShardReplicaCommand>>,
    ) -> bool {
        let rf = replication.replication_factor.max(1);
        let needed_majority = majority_quorum(rf);
        if needed_majority <= 1 || 1 + siblings.len() < needed_majority {
            return false;
        }
        let Some(ref batcher) = self.actor.lin_repl_batcher else {
            return false;
        };

        let (dispatch_info, need_arm_deadline) = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if state
                .reconfig_state
                .as_ref()
                .is_some_and(ShardReconfigState::is_joint)
            {
                return false;
            }
            if state.reconfig_state.is_some()
                && !has_quorum_capacity(
                    state.reconfig_state.as_ref(),
                    rf,
                    self.actor.node_id,
                    &siblings,
                )
            {
                return false;
            }
            let mut rt = self
                .actor
                .runtime
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if rt.fence_phase.is_some() || !rt.pending_primary_actions.is_empty() {
                return false;
            }
            let Some(fence) = rt.primary_fence else {
                return false;
            };
            if rt.primary_placement_epoch != epoch
                || state.promised_fence != fence
                || state.epoch < epoch
            {
                return false;
            }
            if rt.primary_dirty_keys.contains_key(key) || rt.per_key_write_queue.contains_key(key)
            {
                return false;
            }

            let ts_ms = rt
                .hlc
                .stamp(self.actor.clock.as_ref(), state.logical_clock_ms());
            let Some(seq) = state.next_slot_seq.checked_add(1) else {
                return false;
            };
            let Some(next_origin_seq) = state.origin_seq.checked_add(1) else {
                return false;
            };

            let (next_stamp, proposed_state, outcome) = {
                let data = state.data();
                if key.len() > data.limits.max_key_bytes
                    || value.len() > data.limits.max_value_bytes
                {
                    return false;
                }
                let lk_opt = state.lin_keys.get(key);
                let base_stamp = lk_opt
                    .map(|lk| lk.committed_stamp)
                    .or_else(|| state.key_stamps.get(key).copied())
                    .unwrap_or_default();
                let Some(next_stamp) = ReplicaStamp::try_next(
                    state.max_stamp.max(base_stamp),
                    ts_ms,
                    self.actor.node_id,
                    next_origin_seq,
                ) else {
                    return false;
                };
                let prev_version = data
                    .entries
                    .get(key)
                    .filter(|rec| !rec.is_expired(ts_ms))
                    .map_or(0, |rec| rec.version);
                let version = prev_version + 1;
                let recent_tokens = lk_opt
                    .and_then(|lk| lk.recent_tokens.as_deref())
                    .cloned()
                    .unwrap_or_default();
                let proposed = CommittedKeyState {
                    stamp: next_stamp.max(base_stamp),
                    record: Some(EntryRecord {
                        value: DataValue::Bytes(value.to_vec()),
                        version,
                        expires_at_ms: None,
                    }),
                    recent_tokens,
                };
                let outcome = Ok(DataResponse::Mutation(MutationResult {
                    applied: true,
                    version,
                    prev_value: None,
                }));
                (next_stamp, proposed, outcome)
            };

            let Ok(rpc_seq) = rt.next_rpc_seq() else {
                return false;
            };
            let proposed_stamp = proposed_state.stamp;
            let state_bincode = proposed_state.encode_bincode();
            let key_vec = key.to_vec();

            // Apply LinearizableSlotAccepted directly into resident state (zero decode_bincode).
            state.epoch = state.epoch.max(epoch);
            state.bump_clock_if_needed(ts_ms);
            state.origin_seq = state.origin_seq.max(next_origin_seq);
            state.max_stamp = state.max_stamp.max(next_stamp);
            state.next_slot_seq = state.next_slot_seq.max(seq);
            let slot_id = SlotId { fence, seq };
            if let Some(lk) = state.lin_keys.get_mut(key) {
                if slot_id > lk.committed_slot
                    && lk
                        .pending_accepted
                        .as_deref()
                        .is_none_or(|(s, _)| slot_id >= *s)
                {
                    lk.pending_accepted = Some(Box::new((slot_id, proposed_state)));
                }
            } else {
                state.lin_keys.insert(
                    key_vec.clone().into_boxed_slice(),
                    LinearizableKeyState {
                        pending_accepted: Some(Box::new((slot_id, proposed_state))),
                        ..LinearizableKeyState::default()
                    },
                );
            }
            state.persisted_event_count = state.persisted_event_count.saturating_add(1);

            let send_now = Instant::now();
            rt.fence_guard_until = Some(compute_grantor_guard_until(
                send_now,
                DEFAULT_LEASE_DURATION,
                DEFAULT_CLOCK_DRIFT_GUARD,
            ));
            rt.primary_dirty_keys
                .entry(key_vec.clone())
                .or_default()
                .insert(seq);
            let mut acked_nodes = SmallU64Set::new();
            // Safe: local accept is already applied to resident `state` above.
            acked_nodes.insert(self.actor.node_id);
            rt.inflight_slots.insert(
                seq,
                InflightSlotWrite {
                    rpc_seq,
                    epoch,
                    fence,
                    seq,
                    rf,
                    key: key_vec.clone(),
                    token_client_id: None,
                    t_send: send_now,
                    needed_majority,
                    acked_nodes,
                    lease_requesters: SmallU64Set::new(),
                    stamp: proposed_stamp,
                    state_bincode: state_bincode.clone(),
                    outcome,
                    siblings: siblings.clone(),
                    deadline,
                    reply_to: PrimaryWriteReply::FastSet(FastSetReplyToken::new(
                        request_id,
                        reply_tx.clone(),
                    )),
                },
            );
            rt.sync_fast_view(&self.actor.fast_view, &state, false, None);
            let need_arm = rt.armed_deadline.is_none_or(|a| deadline < a);
            (
                (fence, seq, rpc_seq, ts_ms, next_stamp, key_vec, state_bincode),
                need_arm,
            )
        };

        self.actor
            .metrics
            .coordinated_writes_total
            .fetch_add(1, Ordering::Relaxed);
        let (fence, seq, rpc_seq, ts_ms, next_stamp, key_vec, state_bincode) = dispatch_info;
        let shard_id = self.actor.shard_id;
        for sib in siblings.iter() {
            batcher.enqueue_accept(
                sib.node_id,
                sib.node_ref.clone(),
                LinearizableSlotAcceptEntryWire {
                    shard_id,
                    epoch,
                    fence,
                    seq,
                    key: key_vec.clone(),
                    as_of_ts_ms: ts_ms,
                    state_bincode: state_bincode.clone(),
                },
                next_stamp,
                origin_shard_ref.clone(),
                rpc_seq,
            );
        }
        if need_arm_deadline {
            origin_shard_ref.tell(Hosted::Message(ShardReplicaCommand::ArmDeadlineIfNeeded));
        }
        true
    }

    /// Zero-mailbox inline backup accept batch execution for resident `Memory` mode.
    /// Appends replies directly into `out_replies` so the caller emits one batched TCP
    /// frame across all shards in the inbound accept batch.
    pub fn try_inline_backup_accept_batch(
        &self,
        entries: Vec<LinearizableSlotAcceptItem>,
        rpc_pairs: Vec<((Ballot, u64), u64)>,
        out_replies: &mut Vec<(u64, SlotAcceptReplyWire)>,
    ) -> Result<bool, (Vec<LinearizableSlotAcceptItem>, Vec<((Ballot, u64), u64)>)> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state
            .reconfig_state
            .as_ref()
            .is_some_and(ShardReconfigState::is_joint)
        {
            return Err((entries, rpc_pairs));
        }
        let mut rt = self
            .actor
            .runtime
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        let shard_id = self.actor.shard_id;
        let from_node_id = self.actor.node_id;
        let mut any_accepted = false;

        for (item, ((_, _), rpc_seq)) in entries.into_iter().zip(rpc_pairs.into_iter()) {
            let _ = rt.hlc.observe_floor(item.as_of_ts_ms);
            let reconfig_rejected = state.reconfig_state.as_ref().is_some_and(|rc| {
                !rc.is_voter(from_node_id) && !rc.is_learner(from_node_id)
            });
            if item.fence < state.promised_fence || reconfig_rejected {
                out_replies.push((
                    rpc_seq,
                    SlotAcceptReplyWire {
                        shard_id,
                        from_node_id,
                        ok: false,
                        promised_fence: state.promised_fence,
                        fence: item.fence,
                        seq: item.seq,
                        logical_clock_ms: state.logical_clock_ms().max(item.as_of_ts_ms),
                        want_roster_lease: false,
                    },
                ));
                continue;
            }
            let decoded_state = if let Some(sv) = item.state_value {
                Some(sv)
            } else if !item.state_bincode.is_empty() {
                CommittedKeyState::decode_bincode(&item.state_bincode).ok()
            } else {
                None
            };
            let Some(state_value) = decoded_state else {
                out_replies.push((
                    rpc_seq,
                    SlotAcceptReplyWire {
                        shard_id,
                        from_node_id,
                        ok: false,
                        promised_fence: state.promised_fence,
                        fence: item.fence,
                        seq: item.seq,
                        logical_clock_ms: state.logical_clock_ms().max(item.as_of_ts_ms),
                        want_roster_lease: false,
                    },
                ));
                continue;
            };

            let pre_promised = state.promised_fence;
            state.epoch = state.epoch.max(item.epoch);
            state.bump_clock_if_needed(item.as_of_ts_ms.max(item.state_stamp.hlc_ts_ms));
            if item.fence > state.promised_fence {
                state.promised_fence = item.fence;
                state.next_slot_seq = 0;
                state.committed_seq = 0;
                self.actor.fast_view.invalidate();
                rt.step_down_primary();
            }
            state.origin_seq = state.origin_seq.max(item.state_stamp.origin_seq);
            state.max_stamp = state.max_stamp.max(item.state_stamp);
            if item.fence == state.promised_fence {
                state.next_slot_seq = state.next_slot_seq.max(item.seq);
            }
            let slot_id = SlotId {
                fence: item.fence,
                seq: item.seq,
            };
            let already_committed = state
                .lin_keys
                .get(item.key.as_slice())
                .is_some_and(|lk| lk.committed_slot >= slot_id);
            if !already_committed {
                if let Some(lk) = state.lin_keys.get_mut(item.key.as_slice()) {
                    if lk
                        .pending_accepted
                        .as_deref()
                        .is_none_or(|(s, _)| slot_id >= *s)
                    {
                        lk.pending_accepted = Some(Box::new((slot_id, state_value)));
                    }
                } else {
                    state.lin_keys.insert(
                        item.key.clone().into_boxed_slice(),
                        LinearizableKeyState {
                            pending_accepted: Some(Box::new((slot_id, state_value))),
                            ..LinearizableKeyState::default()
                        },
                    );
                }
                state.persisted_event_count = state.persisted_event_count.saturating_add(1);
            }

            if item.fence > pre_promised {
                rt.step_down_primary();
            }
            if rt.backup_lease_fence != item.fence {
                rt.reset_backup_lease_state(item.fence);
            }
            rt.backup_lease_epoch = rt.backup_lease_epoch.max(item.epoch);
            if !already_committed {
                rt.backup_dirty_slots
                    .entry(item.key)
                    .or_default()
                    .insert(item.seq);
                rt.ack_sent_instants.insert(item.seq, now);
            }
            any_accepted = true;
            out_replies.push((
                rpc_seq,
                SlotAcceptReplyWire {
                    shard_id,
                    from_node_id,
                    ok: true,
                    promised_fence: state.promised_fence,
                    fence: item.fence,
                    seq: item.seq,
                    logical_clock_ms: state.logical_clock_ms(),
                    want_roster_lease: rt.backup_wants_lease,
                },
            ));
        }

        if any_accepted {
            rt.fence_guard_until = Some(compute_grantor_guard_until(
                now,
                DEFAULT_LEASE_DURATION,
                DEFAULT_CLOCK_DRIFT_GUARD,
            ));
            rt.sync_fast_view(&self.actor.fast_view, &state, false, None);
        }
        Ok(rt.has_runnable_primary_work())
    }

    /// Zero-mailbox inline primary accept-reply handling & commit execution for
    /// resident `Memory` mode. Falls back (`Err`) on joint reconfig or step-down.
    pub fn try_inline_accept_replies(
        &self,
        replies: Vec<(u64, u64, SlotAcceptReplyWire)>,
        origin_shard_ref: Option<&ActorRef<Hosted<ShardReplicaCommand>>>,
    ) -> Result<(), Vec<(u64, u64, SlotAcceptReplyWire)>> {
        let (sib_msgs, client_replies, should_drain) = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if state
                .reconfig_state
                .as_ref()
                .is_some_and(ShardReconfigState::is_joint)
            {
                return Err(replies);
            }
            let mut rt = self
                .actor
                .runtime
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            // Step-down or reconfig rejections must go through the full actor handler.
            for (seq, rpc_seq, r) in &replies {
                if !r.ok
                    && (r.promised_fence > state.promised_fence
                        || rt
                            .inflight_slots
                            .get(seq)
                            .is_some_and(|s| s.rpc_seq == *rpc_seq))
                {
                    return Err(replies);
                }
            }

            let mut candidate_seqs: Vec<u64> = Vec::with_capacity(replies.len());
            for (seq, rpc_seq, reply) in replies {
                let _ = rt.hlc.observe_floor(reply.logical_clock_ms);
                if !reply.ok {
                    continue;
                }
                if let Some(slot) = rt.inflight_slots.get_mut(&seq) {
                    if slot.rpc_seq == rpc_seq && slot.fence == reply.fence {
                        slot.acked_nodes.insert(reply.from_node_id);
                        if reply.want_roster_lease {
                            slot.lease_requesters.insert(reply.from_node_id);
                        }
                        if !candidate_seqs.contains(&seq) {
                            candidate_seqs.push(seq);
                        }
                    }
                }
            }

            if candidate_seqs.is_empty() {
                return Ok(());
            }

            let mut active_roster = SmallU64Set::new();
            if !rt.roster_guards.is_empty() {
                let now = Instant::now();
                rt.roster_guards.retain(|_, &mut until| until > now);
                for &id in rt.roster_guards.keys() {
                    active_roster.insert(id);
                }
            }

            let mut ready_seqs: Vec<u64> = Vec::with_capacity(candidate_seqs.len());
            for seq in candidate_seqs {
                let ready = rt.inflight_slots.get(&seq).is_some_and(|slot| {
                    quorum_and_roster_satisfied_small(
                        state.reconfig_state.as_ref(),
                        slot.rf,
                        &slot.acked_nodes,
                        &active_roster,
                    )
                });
                if ready {
                    ready_seqs.push(seq);
                }
            }
            if ready_seqs.is_empty() {
                return Ok(());
            }

            let commit_now = Instant::now();
            let shard_id = self.actor.shard_id;
            let mut sib_msgs: Vec<(
                ClusterNodeId,
                ActorRef<ClusterWireMessage>,
                LinearizableSlotCommitEntryWire,
            )> = Vec::with_capacity(ready_seqs.len().saturating_mul(2));
            let mut client_replies: Vec<(PrimaryWriteReply, Result<DataResponse, DataError>)> =
                Vec::with_capacity(ready_seqs.len());
            let mut any_became_clean = false;

            for seq in ready_seqs {
                let mut slot = rt.inflight_slots.remove(&seq).expect("checked ready");
                let slot_id = SlotId {
                    fence: slot.fence,
                    seq: slot.seq,
                };
                // Apply LinearizableSlotCommitted directly into resident state.
                state.epoch = state.epoch.max(slot.epoch);
                let ts_ms = state.logical_clock_ms().max(slot.stamp.hlc_ts_ms);
                state.bump_clock_if_needed(ts_ms);
                if slot.fence > state.promised_fence {
                    state.promised_fence = slot.fence;
                    state.next_slot_seq = 0;
                    state.committed_seq = 0;
                }
                state.origin_seq = state.origin_seq.max(slot.stamp.origin_seq);
                state.max_stamp = state.max_stamp.max(slot.stamp);
                if slot.fence == state.promised_fence {
                    state.next_slot_seq = state.next_slot_seq.max(slot.seq);
                    state.committed_seq = state.committed_seq.max(slot.seq);
                }
                let promoted = state
                    .lin_keys
                    .get_mut(slot.key.as_slice())
                    .and_then(|lk| {
                        if lk
                            .pending_accepted
                            .as_deref()
                            .is_some_and(|(s, _)| *s == slot_id)
                        {
                            lk.pending_accepted.take().map(|b| b.1)
                        } else {
                            None
                        }
                    })
                    .or_else(|| CommittedKeyState::decode_bincode(&slot.state_bincode).ok());
                if let Some(sv) = promoted {
                    let _ = state.commit_linearizable_key(slot.key.clone(), slot_id, sv);
                }
                state.persisted_event_count = state.persisted_event_count.saturating_add(1);

                let new_lease_until = slot.t_send + DEFAULT_LEASE_DURATION;
                rt.primary_lease_until = Some(
                    rt.primary_lease_until
                        .map_or(new_lease_until, |cur| cur.max(new_lease_until)),
                );
                let grant_ms = rt
                    .primary_lease_until
                    .and_then(|u| {
                        compute_sublease_grant_ms(commit_now, u, DEFAULT_CLOCK_DRIFT_GUARD)
                    })
                    .unwrap_or(0);
                let state_bincode = std::mem::take(&mut slot.state_bincode);
                for sib in slot.siblings.iter() {
                    let sib_grant =
                        if grant_ms > 0 && slot.lease_requesters.contains(&sib.node_id) {
                            rt.roster_guards.insert(
                                sib.node_id,
                                commit_now
                                    + Duration::from_millis(grant_ms)
                                    + DEFAULT_CLOCK_DRIFT_GUARD,
                            );
                            grant_ms
                        } else {
                            0
                        };
                    let sib_state = if slot.acked_nodes.contains(&sib.node_id) {
                        Vec::new()
                    } else {
                        state_bincode.clone()
                    };
                    sib_msgs.push((
                        sib.node_id,
                        sib.node_ref.clone(),
                        LinearizableSlotCommitEntryWire {
                            shard_id,
                            epoch: slot.epoch,
                            fence: slot.fence,
                            seq: slot.seq,
                            key: slot.key.clone(),
                            state_bincode: sib_state,
                            granted_lease_ms: sib_grant,
                        },
                    ));
                }
                let became_clean = if let Some(seqs) = rt.primary_dirty_keys.get_mut(&slot.key) {
                    seqs.remove(&slot.seq);
                    if seqs.is_empty() {
                        rt.primary_dirty_keys.remove(&slot.key);
                        true
                    } else {
                        false
                    }
                } else {
                    true
                };
                if became_clean {
                    any_became_clean = true;
                    ShardReplicaActor::answer_held_reads_for_key_in(
                        shard_id,
                        &self.actor.metrics,
                        &state,
                        &mut rt,
                        &slot.key,
                    );
                }
                client_replies.push((slot.reply_to, slot.outcome));
            }
            if any_became_clean {
                ShardReplicaActor::answer_ready_held_range_scans(
                    shard_id,
                    &self.actor.metrics,
                    &state,
                    &mut rt,
                );
            }
            rt.sync_fast_view(&self.actor.fast_view, &state, false, None);
            let should_drain = rt.has_runnable_primary_work();
            (sib_msgs, client_replies, should_drain)
        };

        if let Some(ref batcher) = self.actor.lin_repl_batcher {
            for (sib_node_id, sib_ref, entry) in sib_msgs {
                batcher.enqueue_commit(sib_node_id, sib_ref, entry);
            }
        } else {
            for (_, sib_ref, entry) in sib_msgs {
                sib_ref.tell(ClusterWireMessage::LinearizableSlotCommit {
                    shard_id: entry.shard_id,
                    epoch: entry.epoch,
                    fence: entry.fence,
                    seq: entry.seq,
                    key: entry.key,
                    state_bincode: entry.state_bincode,
                    granted_lease_ms: entry.granted_lease_ms,
                });
            }
        }
        let n_committed = client_replies.len() as u64;
        self.actor
            .metrics
            .fast_path_writes_total
            .fetch_add(n_committed, Ordering::Relaxed);
        self.actor
            .metrics
            .quorum_writes_completed
            .fetch_add(n_committed, Ordering::Relaxed);
        for (reply_to, outcome) in client_replies {
            reply_to.reply_data_result(outcome);
        }
        if should_drain {
            if let Some(shard_ref) = origin_shard_ref {
                shard_ref.tell(Hosted::Message(ShardReplicaCommand::DrainReadyPrimaryWork));
            }
        }
        Ok(())
    }

    /// Zero-mailbox inline backup commit batch execution for resident `Memory` mode.
    pub fn try_inline_backup_commit_batch(
        &self,
        entries: Vec<LinearizableSlotCommitItem>,
        origin_shard_ref: Option<&ActorRef<Hosted<ShardReplicaCommand>>>,
    ) {
        if entries.is_empty() {
            return;
        }
        let should_drain = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let mut rt = self
                .actor
                .runtime
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let shard_id = self.actor.shard_id;
            let mut applied_count = 0u64;

            for item in entries {
                if item.fence < state.promised_fence {
                    continue;
                }
                let slot_id = SlotId {
                    fence: item.fence,
                    seq: item.seq,
                };
                let promoted_pending = state
                    .lin_keys
                    .get_mut(item.key.as_slice())
                    .and_then(|lk| {
                        if lk
                            .pending_accepted
                            .as_deref()
                            .is_some_and(|(s, _)| *s == slot_id)
                        {
                            lk.pending_accepted.take().map(|b| b.1)
                        } else {
                            None
                        }
                    });
                let already_committed = state
                    .lin_keys
                    .get(item.key.as_slice())
                    .is_some_and(|lk| lk.committed_slot >= slot_id);

                let resolved_state = if let Some(sv) = promoted_pending {
                    Some(sv)
                } else if let Some(sv) = item.state_value {
                    Some(sv)
                } else if !item.state_bincode.is_empty() {
                    CommittedKeyState::decode_bincode(&item.state_bincode).ok()
                } else {
                    None
                };

                if let Some(sv) = resolved_state {
                    let stamp = sv.stamp;
                    state.epoch = state.epoch.max(item.epoch);
                    let ts_ms = state.logical_clock_ms().max(stamp.hlc_ts_ms);
                    state.bump_clock_if_needed(ts_ms);
                    if item.fence > state.promised_fence {
                        state.promised_fence = item.fence;
                        state.next_slot_seq = 0;
                        state.committed_seq = 0;
                    }
                    state.origin_seq = state.origin_seq.max(stamp.origin_seq);
                    state.max_stamp = state.max_stamp.max(stamp);
                    if item.fence == state.promised_fence {
                        state.next_slot_seq = state.next_slot_seq.max(item.seq);
                        state.committed_seq = state.committed_seq.max(item.seq);
                    }
                    let _ = state.commit_linearizable_key(item.key.clone(), slot_id, sv);
                    state.persisted_event_count = state.persisted_event_count.saturating_add(1);
                } else if !already_committed {
                    continue;
                }

                applied_count += 1;
                if rt.backup_lease_fence < item.fence {
                    rt.reset_backup_lease_state(item.fence);
                }
                if rt.backup_lease_fence == item.fence {
                    rt.backup_lease_epoch = rt.backup_lease_epoch.max(item.epoch);
                }
                let became_clean = if let Some(seqs) = rt.backup_dirty_slots.get_mut(&item.key) {
                    seqs.remove(&item.seq);
                    if seqs.is_empty() {
                        rt.backup_dirty_slots.remove(&item.key);
                        true
                    } else {
                        false
                    }
                } else {
                    true
                };
                if became_clean {
                    ShardReplicaActor::answer_held_reads_for_key_in(
                        shard_id,
                        &self.actor.metrics,
                        &state,
                        &mut rt,
                        &item.key,
                    );
                }
                if rt.backup_lease_fence == item.fence && item.seq > rt.contiguous_committed_seq {
                    rt.out_of_order_committed.insert(item.seq);
                    while let Some(next) = rt.contiguous_committed_seq.checked_add(1) {
                        if rt.out_of_order_committed.remove(&next) {
                            rt.contiguous_committed_seq = next;
                        } else {
                            break;
                        }
                    }
                }
                let t0 = rt.ack_sent_instants.remove(&item.seq);
                if item.granted_lease_ms > 0
                    && rt.backup_lease_fence == item.fence
                    && rt.contiguous_committed_seq >= item.seq
                    && rt.out_of_order_committed.is_empty()
                {
                    if let Some(req_t0) = t0 {
                        let valid_until =
                            compute_grantee_valid_until(req_t0, item.granted_lease_ms);
                        rt.roster_lease_until = Some(
                            rt.roster_lease_until
                                .map_or(valid_until, |cur| cur.max(valid_until)),
                        );
                    }
                }
            }

            if applied_count > 0 {
                self.actor
                    .metrics
                    .replica_syncs_applied_total
                    .fetch_add(applied_count, Ordering::Relaxed);
                rt.sync_fast_view(&self.actor.fast_view, &state, false, None);
            }
            rt.has_runnable_primary_work()
        };

        if should_drain {
            if let Some(shard_ref) = origin_shard_ref {
                shard_ref.tell(Hosted::Message(ShardReplicaCommand::DrainReadyPrimaryWork));
            }
        }
    }
}

/// Plain `tellus::Actor` backing resident `ActorPersistenceConfig::Memory` shards
/// (when passivation is disabled) by sharing [`StrongMemoryShardCell`] with the
/// zero-mailbox inline fast paths (Spec 0023 Wave 7).
pub struct MemoryShardReplicaActor {
    cell: Arc<StrongMemoryShardCell>,
}

impl MemoryShardReplicaActor {
    pub fn new(cell: Arc<StrongMemoryShardCell>) -> Self {
        Self { cell }
    }
}

impl Actor for MemoryShardReplicaActor {
    type Message = Hosted<ShardReplicaCommand>;
    type State = ();
    type Error = ShardActorFault;
    type Timers = Timed;
    type Stash = Unstashed;

    fn init(
        &self,
        _context: &ActorContext<Self::Message, Self::Timers, Self::Stash>,
    ) -> Result<Self::State, Self::Error> {
        self.cell
            .actor
            .metrics
            .shard_spawns_total
            .fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn receive(
        &self,
        context: &ActorContext<Self::Message, Self::Timers, Self::Stash>,
        incoming: Incoming<Self::Message>,
        _state: Self::State,
    ) -> Result<Control<Self::State>, Self::Error> {
        let mut state = self.cell.state.lock().unwrap_or_else(|e| e.into_inner());
        let effect = self.cell.actor.handle_incoming(context, incoming, &state)?;
        for ev in effect.events {
            state.apply_event_in_place(ev);
        }
        if let Some(then_fn) = effect.then {
            then_fn(&state);
        }
        let stop = effect.stop;
        drop(state);
        Ok(if stop {
            Control::Stop
        } else {
            Control::Continue(())
        })
    }
}

#[cfg(test)]
mod reconfig_tests {
    use super::*;

    #[test]
    fn reconfig_state_persists_and_recovers_with_backward_compatible_snapshot_envelope() {
        // Legacy snapshot without reconfig_state stays raw bincode compatible.
        let mut legacy = ShardDurableState::new();
        legacy = legacy.apply_event(ShardWalEvent::FencePromised {
            epoch: 1,
            fence: Ballot {
                round: 2,
                node_id: 1,
            },
            as_of_ts_ms: 500,
        });
        let legacy_snap = legacy.to_durable_snapshot();
        let raw_decoded: ShardReplicaSnapshot =
            bincode::deserialize(&legacy_snap.replica_snapshot_bincode)
                .expect("legacy snapshot stays raw ShardReplicaSnapshot");
        assert_eq!(raw_decoded.fence_ballot.round, 2);
        let legacy_recovered =
            ShardDurableState::from_durable_snapshot(legacy_snap).expect("recover legacy");
        assert_eq!(legacy_recovered.reconfig_state(), None);
        assert_eq!(legacy_recovered.state_digest(), legacy.state_digest());

        // Joint reconfiguration persists via SnapshotMerged WAL and ShardDurableSnapshot envelope.
        let joint = ShardReconfigState::stable(1, [1, 2, 3].into_iter().collect())
            .begin_joint(2, [3, 4, 5].into_iter().collect())
            .expect("begin joint");
        let after_wal = legacy.apply_event(ShardWalEvent::SnapshotMerged {
            epoch: 2,
            snapshot_bincode: encode_reconfig_only_envelope(&joint),
        });
        assert_eq!(after_wal.reconfig_state(), Some(&joint));
        assert_eq!(after_wal.promised_fence().round, 2);

        let snap = after_wal.to_durable_snapshot();
        let recovered =
            ShardDurableState::from_durable_snapshot(snap).expect("recover joint snapshot");
        assert_eq!(recovered.reconfig_state(), Some(&joint));
        assert_eq!(recovered.promised_fence().round, 2);
        assert_eq!(recovered.state_digest(), after_wal.state_digest());
        assert_ne!(recovered.state_digest(), legacy_recovered.state_digest());

        // Finalized Stable(epoch=3) replaces Joint(epoch=2).
        let mut progress = BTreeMap::new();
        progress.insert(4, 0);
        progress.insert(5, 0);
        let stable3 = joint.finalize(2, &progress, 0).expect("finalize");
        let after_fin = recovered.apply_event(ShardWalEvent::SnapshotMerged {
            epoch: 3,
            snapshot_bincode: encode_reconfig_only_envelope(&stable3),
        });
        assert_eq!(after_fin.reconfig_state(), Some(&stable3));
    }

    #[test]
    fn joint_quorum_and_roster_helpers_reject_disjoint_majorities() {
        let joint = ShardReconfigState::stable(1, [1, 2, 3].into_iter().collect())
            .begin_joint(2, [3, 4, 5].into_iter().collect())
            .expect("begin joint");
        assert!(!quorum_satisfied(
            Some(&joint),
            3,
            &[1, 2].into_iter().collect()
        ));
        assert!(!quorum_satisfied(
            Some(&joint),
            3,
            &[4, 5].into_iter().collect()
        ));
        assert!(quorum_satisfied(
            Some(&joint),
            3,
            &[1, 3, 4].into_iter().collect()
        ));
        let roster: BTreeSet<ClusterNodeId> = [2, 5].into_iter().collect();
        assert!(!quorum_and_roster_satisfied(
            Some(&joint),
            3,
            &[1, 3, 4].into_iter().collect(),
            &roster
        ));
        assert!(quorum_and_roster_satisfied(
            Some(&joint),
            3,
            &[1, 2, 3, 4, 5].into_iter().collect(),
            &roster
        ));
    }

    #[test]
    fn spec_0023_small_u64_set_inline_and_overflow_semantics() {
        let mut s = SmallU64Set::new();
        assert!(s.is_empty());
        assert_eq!(s.len(), 0);
        for v in [10u64, 20, 30, 40] {
            assert!(s.insert(v));
            assert!(!s.insert(v));
        }
        assert!(s.overflow.is_none());
        assert_eq!(s.len(), 4);
        assert!(s.insert(50));
        assert!(s.insert(60));
        assert!(s.overflow.is_some());
        assert_eq!(s.len(), 6);
        assert!(s.contains(&10) && s.contains(&50) && !s.contains(&99));

        let mut sub = SmallU64Set::new();
        sub.insert(20);
        sub.insert(50);
        assert!(sub.all_in(&s));
        sub.insert(99);
        assert!(!sub.all_in(&s));

        assert!(s.remove(&20));
        assert!(!s.remove(&20));
        assert!(s.remove(&50));
        assert_eq!(s.len(), 4);
        s.retain(|&x| x >= 30);
        assert_eq!(s.to_btree_set(), [30, 40, 60].into_iter().collect());
    }

    #[test]
    fn spec_0023_eval_primary_command_matches_sandbox_for_plain_set_and_expiry() {
        let mut state = ShardDurableState::new();
        let key = b"k-equiv".to_vec();
        let make_set = |val: &[u8]| DataCommand::Set {
            key: key.clone(),
            value: val.to_vec(),
            condition: SetCondition::Always,
            ttl: TtlSpec::Clear,
            return_prev: false,
        };

        // 1. Absent key
        let (st1, prop1, out1) = state
            .eval_primary_command(&key, 1_000, state.max_stamp, 1, 1, None, make_set(b"v1"))
            .unwrap();
        let base1 = state.base_key_state(&key);
        let ns1 = ReplicaStamp::try_next(state.max_stamp.max(base1.stamp), 1_000, 1, 1).unwrap();
        let (ref_prop1, ref_out1) = eval_command_on_key_state(
            &base1,
            &state.data().dedup,
            state.data().limits,
            1_000,
            ns1,
            None,
            make_set(b"v1"),
        );
        assert_eq!((st1, prop1.clone(), out1), (ns1, ref_prop1, ref_out1));

        // Commit v1 with TTL expiring at 2_000
        let mut rec_with_ttl = prop1.clone();
        rec_with_ttl.record.as_mut().unwrap().expires_at_ms = Some(2_000);
        assert!(state.commit_linearizable_key(
            key.clone(),
            SlotId {
                fence: Ballot { round: 1, node_id: 1 },
                seq: 1,
            },
            rec_with_ttl,
        ));

        // 2. Existing live key (ts=1_500 < 2_000) -> version increments to 2
        let (st2, prop2, out2) = state
            .eval_primary_command(&key, 1_500, state.max_stamp, 1, 2, None, make_set(b"v2"))
            .unwrap();
        let base2 = state.base_key_state(&key);
        let ns2 = ReplicaStamp::try_next(state.max_stamp.max(base2.stamp), 1_500, 1, 2).unwrap();
        let (ref_prop2, ref_out2) = eval_command_on_key_state(
            &base2,
            &state.data().dedup,
            state.data().limits,
            1_500,
            ns2,
            None,
            make_set(b"v2"),
        );
        assert_eq!((st2, prop2, out2), (ns2, ref_prop2, ref_out2));

        // 3. Expired key (ts=2_500 >= 2_000) -> version resets to 1
        let (st3, prop3, out3) = state
            .eval_primary_command(&key, 2_500, state.max_stamp, 1, 3, None, make_set(b"v3"))
            .unwrap();
        let base3 = state.base_key_state(&key);
        let ns3 = ReplicaStamp::try_next(state.max_stamp.max(base3.stamp), 2_500, 1, 3).unwrap();
        let (ref_prop3, ref_out3) = eval_command_on_key_state(
            &base3,
            &state.data().dedup,
            state.data().limits,
            2_500,
            ns3,
            None,
            make_set(b"v3"),
        );
        assert_eq!((st3, prop3, out3), (ns3, ref_prop3, ref_out3));
    }
}
