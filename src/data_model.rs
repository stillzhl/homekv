use std::cmp::Ordering as CmpOrdering;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::hash::{Hash, Hasher};
use std::ops::Bound;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Deserializer, Serialize as SerdeSerialize, Serializer};
use serde_derive::{Deserialize as DeriveDeserialize, Serialize};
use xxhash_rust::xxh3::xxh3_64;

/// Deterministic clock abstraction for proposal timestamping and discrete-event simulation.
pub trait Clock: Send + Sync {
    fn now_ms(&self) -> u64;
}

/// Production wall-clock implementation wrapped behind `Clock`.
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_ms(&self) -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis()
            .try_into()
            .unwrap_or(u64::MAX)
    }
}

/// Virtual clock for TigerBeetle-style deterministic simulation testing.
#[derive(Debug, Default)]
pub struct SimClock {
    now_ms: AtomicU64,
}

impl SimClock {
    pub const fn new(initial_ms: u64) -> Self {
        Self {
            now_ms: AtomicU64::new(initial_ms),
        }
    }

    pub fn set_ms(&self, ts_ms: u64) {
        self.now_ms.store(ts_ms, Ordering::SeqCst);
    }

    pub fn advance_ms(&self, delta_ms: u64) -> u64 {
        let mut prev = self.now_ms.load(Ordering::SeqCst);
        loop {
            let next = prev.saturating_add(delta_ms);
            match self
                .now_ms
                .compare_exchange_weak(prev, next, Ordering::SeqCst, Ordering::SeqCst)
            {
                Ok(_) => return next,
                Err(actual) => prev = actual,
            }
        }
    }
}

impl Clock for SimClock {
    fn now_ms(&self) -> u64 {
        self.now_ms.load(Ordering::SeqCst)
    }
}

/// Monotonic leader timestamp stamper backed by an injectable `Clock`.
#[derive(Debug, Default)]
pub struct ProposalClock {
    last_stamped_ms: AtomicU64,
}

impl ProposalClock {
    pub const fn new(initial_floor_ms: u64) -> Self {
        Self {
            last_stamped_ms: AtomicU64::new(initial_floor_ms),
        }
    }

    pub fn last_stamped_ms(&self) -> u64 {
        self.last_stamped_ms.load(Ordering::SeqCst)
    }

    pub fn observe_floor(&self, floor_ms: u64) -> u64 {
        self.last_stamped_ms
            .fetch_max(floor_ms, Ordering::SeqCst)
            .max(floor_ms)
    }

    pub fn stamp(&self, clock: &dyn Clock, state_logical_clock_ms: u64) -> u64 {
        let candidate = clock.now_ms().max(state_logical_clock_ms);
        self.last_stamped_ms
            .fetch_max(candidate, Ordering::SeqCst)
            .max(candidate)
    }
}

/// Deterministic SplitMix64 PRNG seeded explicitly from a single `u64`.
#[derive(Clone, Copy, Debug, Eq, PartialEq, DeriveDeserialize, Serialize)]
pub struct SeededRng(u64);

impl SeededRng {
    pub const fn new(seed: u64) -> Self {
        Self(seed)
    }

    pub const fn state(&self) -> u64 {
        self.0
    }

    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    pub fn next_u32(&mut self) -> u32 {
        (self.next_u64() >> 32) as u32
    }

    pub fn gen_range(&mut self, upper_exclusive: usize) -> usize {
        if upper_exclusive <= 1 {
            return 0;
        }
        let bound = upper_exclusive as u64;
        let zone = (u64::MAX / bound) * bound;
        loop {
            let candidate = self.next_u64();
            if candidate < zone {
                return (candidate % bound) as usize;
            }
        }
    }
}

/// Pure, step-able background expiry selector decoupled from async timers.
pub struct ExpirySweeper;

impl ExpirySweeper {
    pub fn collect_expired(
        data: &ShardData,
        as_of_ts_ms: u64,
        max_batch: usize,
        rng: &mut SeededRng,
    ) -> Vec<Vec<u8>> {
        if max_batch == 0 || data.entries.is_empty() {
            return Vec::new();
        }
        let scan_budget = max_batch.saturating_mul(4).max(64);
        if data.entries.len() <= scan_budget {
            let offset = rng.gen_range(data.entries.len());
            return data
                .entries
                .iter()
                .skip(offset)
                .chain(data.entries.iter().take(offset))
                .filter(|(_, record)| record.is_expired(as_of_ts_ms))
                .take(max_batch)
                .map(|(key, _)| key.clone())
                .collect();
        }

        let Some((first_key, _)) = data.entries.first_key_value() else {
            return Vec::new();
        };
        let Some((last_key, _)) = data.entries.last_key_value() else {
            return Vec::new();
        };
        let lcp = first_key
            .iter()
            .zip(last_key.iter())
            .take_while(|(a, b)| a == b)
            .count();
        let per_probe = (scan_budget / 4).max(1);
        let mut collected = BTreeSet::new();

        for _ in 0..4 {
            if collected.len() >= max_batch {
                break;
            }
            let mut probe = Vec::with_capacity(lcp + 9);
            probe.extend_from_slice(&first_key[..lcp]);
            let next_byte = match (first_key.get(lcp).copied(), last_key.get(lcp).copied()) {
                (Some(lo), Some(hi)) if lo < hi => {
                    (lo as usize + rng.gen_range((hi as usize) - (lo as usize) + 1)) as u8
                }
                (None, Some(hi)) => rng.gen_range((hi as usize) + 1) as u8,
                _ => (rng.next_u64() & 0xff) as u8,
            };
            probe.push(next_byte);
            probe.extend_from_slice(&rng.next_u64().to_be_bytes());

            let forward = data.entries.range(probe.clone()..);
            let wrapped = data.entries.range(..probe);
            for (key, record) in forward.chain(wrapped).take(per_probe) {
                if record.is_expired(as_of_ts_ms) {
                    collected.insert(key.clone());
                    if collected.len() >= max_batch {
                        break;
                    }
                }
            }
        }

        collected.into_iter().collect()
    }
}

#[derive(Clone, Debug, Eq, PartialEq, DeriveDeserialize, Serialize)]
pub enum DataError {
    WrongType,
    IntegerOverflow,
    LimitExceeded(String),
    InvalidArgument(String),
    IdempotencyConflict,
    IdempotencyWindowExpired,
    StructuralCorruption(String),
}

impl fmt::Display for DataError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DataError::WrongType => {
                write!(
                    f,
                    "WRONGTYPE Operation against a key holding the wrong kind of value"
                )
            }
            DataError::IntegerOverflow => write!(f, "increment or decrement would overflow"),
            DataError::LimitExceeded(msg) => write!(f, "data model limit exceeded: {msg}"),
            DataError::InvalidArgument(msg) => write!(f, "invalid data command argument: {msg}"),
            DataError::IdempotencyConflict => {
                write!(
                    f,
                    "idempotency token reused with a conflicting command payload"
                )
            }
            DataError::IdempotencyWindowExpired => {
                write!(f, "idempotency sequence number predates eviction watermark")
            }
            DataError::StructuralCorruption(msg) => {
                write!(f, "structural data model corruption: {msg}")
            }
        }
    }
}

impl std::error::Error for DataError {}

/// Canonical total-ordered `f64` wrapper for ZSet scores.
#[derive(Clone, Copy, Debug, DeriveDeserialize, Serialize)]
pub struct TotalF64(f64);

impl TotalF64 {
    pub fn new(raw: f64) -> Result<Self, DataError> {
        if !raw.is_finite() {
            return Err(DataError::InvalidArgument(
                "zset score must be finite".into(),
            ));
        }
        let normalized = if raw == 0.0 { 0.0_f64 } else { raw };
        Ok(Self(normalized))
    }

    pub const fn get(self) -> f64 {
        self.0
    }

    pub fn is_canonical(self) -> bool {
        self.0.is_finite() && self.0.to_bits() != (-0.0_f64).to_bits()
    }

    #[cfg(test)]
    pub const fn from_raw_unchecked(raw: f64) -> Self {
        Self(raw)
    }
}

impl PartialEq for TotalF64 {
    fn eq(&self, other: &Self) -> bool {
        self.0.to_bits() == other.0.to_bits()
    }
}

impl Eq for TotalF64 {}

impl Hash for TotalF64 {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.to_bits().hash(state);
    }
}

impl PartialOrd for TotalF64 {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}

impl Ord for TotalF64 {
    fn cmp(&self, other: &Self) -> CmpOrdering {
        self.0.total_cmp(&other.0)
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, DeriveDeserialize, Serialize)]
pub struct ZAddOptions {
    pub nx: bool,
    pub xx: bool,
    pub gt: bool,
    pub lt: bool,
    pub ch: bool,
}

impl ZAddOptions {
    pub fn validate(&self) -> Result<(), DataError> {
        if self.nx && self.xx {
            return Err(DataError::InvalidArgument(
                "ZADD NX and XX options are mutually exclusive".into(),
            ));
        }
        if self.gt && self.lt {
            return Err(DataError::InvalidArgument(
                "ZADD GT and LT options are mutually exclusive".into(),
            ));
        }
        if self.nx && (self.gt || self.lt) {
            return Err(DataError::InvalidArgument(
                "ZADD GT/LT options are incompatible with NX".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, DeriveDeserialize, Serialize)]
pub enum ScoreBound {
    Unbounded,
    Inclusive(TotalF64),
    Exclusive(TotalF64),
}

impl ScoreBound {
    fn normalize_finite(self) -> Result<Self, DataError> {
        match self {
            ScoreBound::Unbounded => Ok(ScoreBound::Unbounded),
            ScoreBound::Inclusive(s) => Ok(ScoreBound::Inclusive(TotalF64::new(s.get())?)),
            ScoreBound::Exclusive(s) => Ok(ScoreBound::Exclusive(TotalF64::new(s.get())?)),
        }
    }

    fn contains_lower(self, score: TotalF64) -> bool {
        match self {
            ScoreBound::Unbounded => true,
            ScoreBound::Inclusive(min) => score >= min,
            ScoreBound::Exclusive(min) => score > min,
        }
    }

    fn contains_upper(self, score: TotalF64) -> bool {
        match self {
            ScoreBound::Unbounded => true,
            ScoreBound::Inclusive(max) => score <= max,
            ScoreBound::Exclusive(max) => score < max,
        }
    }
}

fn is_empty_score_range(min: ScoreBound, max: ScoreBound) -> bool {
    match (min, max) {
        (ScoreBound::Inclusive(lo), ScoreBound::Inclusive(hi)) => lo > hi,
        (ScoreBound::Inclusive(lo), ScoreBound::Exclusive(hi))
        | (ScoreBound::Exclusive(lo), ScoreBound::Inclusive(hi))
        | (ScoreBound::Exclusive(lo), ScoreBound::Exclusive(hi)) => lo >= hi,
        _ => false,
    }
}

type ZSetRangeBounds = (Bound<(TotalF64, Vec<u8>)>, Bound<(TotalF64, Vec<u8>)>);

fn score_range_bounds(min: ScoreBound, max: ScoreBound) -> Option<ZSetRangeBounds> {
    if is_empty_score_range(min, max) {
        return None;
    }
    let lower = match min {
        ScoreBound::Unbounded => Bound::Unbounded,
        ScoreBound::Inclusive(s) => Bound::Included((s, Vec::new())),
        ScoreBound::Exclusive(s) => {
            let next = if s.get() == 0.0 {
                0.0_f64.next_up()
            } else {
                let raw_next = s.get().next_up();
                if raw_next == 0.0 {
                    0.0_f64
                } else {
                    raw_next
                }
            };
            if next.is_finite() {
                Bound::Included((TotalF64(next), Vec::new()))
            } else {
                return None;
            }
        }
    };
    let upper = match max {
        ScoreBound::Unbounded => Bound::Unbounded,
        ScoreBound::Exclusive(s) => Bound::Excluded((s, Vec::new())),
        ScoreBound::Inclusive(s) => {
            let next = if s.get() == 0.0 {
                0.0_f64.next_up()
            } else {
                let raw_next = s.get().next_up();
                if raw_next == 0.0 {
                    0.0_f64
                } else {
                    raw_next
                }
            };
            if next.is_finite() {
                Bound::Excluded((TotalF64(next), Vec::new()))
            } else {
                Bound::Unbounded
            }
        }
    };
    Some((lower, upper))
}

#[derive(Clone, Debug, Default, Eq, PartialEq, DeriveDeserialize, Serialize)]
pub struct SortedSet {
    scores: BTreeMap<Vec<u8>, TotalF64>,
    by_score: BTreeSet<(TotalF64, Vec<u8>)>,
}

impl SortedSet {
    pub fn len(&self) -> usize {
        self.scores.len()
    }

    pub fn is_empty(&self) -> bool {
        self.scores.is_empty()
    }

    pub fn payload_bytes(&self) -> u64 {
        self.scores
            .keys()
            .map(|member| (member.len() as u64).saturating_add(8))
            .sum()
    }

    pub fn score(&self, member: &[u8]) -> Option<TotalF64> {
        self.scores.get(member).copied()
    }

    pub fn rank(&self, member: &[u8]) -> Option<u64> {
        let score = self.scores.get(member).copied()?;
        let target = (score, member.to_vec());
        Some(self.by_score.range(..target).count() as u64)
    }

    pub fn rev_rank(&self, member: &[u8]) -> Option<u64> {
        let rank = self.rank(member)?;
        Some(
            (self.scores.len() as u64)
                .saturating_sub(1)
                .saturating_sub(rank),
        )
    }

    pub fn range(&self, start: i64, stop: i64) -> Vec<(Vec<u8>, TotalF64)> {
        let Some((lo, hi)) = normalize_range(self.by_score.len(), start, stop) else {
            return Vec::new();
        };
        self.by_score
            .iter()
            .skip(lo)
            .take(hi - lo + 1)
            .map(|(score, member)| (member.clone(), *score))
            .collect()
    }

    pub fn rev_range(&self, start: i64, stop: i64) -> Vec<(Vec<u8>, TotalF64)> {
        let Some((lo, hi)) = normalize_range(self.by_score.len(), start, stop) else {
            return Vec::new();
        };
        self.by_score
            .iter()
            .rev()
            .skip(lo)
            .take(hi - lo + 1)
            .map(|(score, member)| (member.clone(), *score))
            .collect()
    }

    pub fn range_by_score(
        &self,
        min: ScoreBound,
        max: ScoreBound,
        offset: usize,
        count: Option<usize>,
    ) -> Vec<(Vec<u8>, TotalF64)> {
        if count == Some(0) {
            return Vec::new();
        }
        let Some((lower, upper)) = score_range_bounds(min, max) else {
            return Vec::new();
        };
        let iter = self
            .by_score
            .range((lower, upper))
            .filter(|(score, _)| min.contains_lower(*score) && max.contains_upper(*score))
            .skip(offset);
        match count {
            Some(limit) => iter
                .take(limit)
                .map(|(score, member)| (member.clone(), *score))
                .collect(),
            None => iter
                .map(|(score, member)| (member.clone(), *score))
                .collect(),
        }
    }

    pub fn rev_range_by_score(
        &self,
        max: ScoreBound,
        min: ScoreBound,
        offset: usize,
        count: Option<usize>,
    ) -> Vec<(Vec<u8>, TotalF64)> {
        if count == Some(0) {
            return Vec::new();
        }
        let Some((lower, upper)) = score_range_bounds(min, max) else {
            return Vec::new();
        };
        let iter = self
            .by_score
            .range((lower, upper))
            .rev()
            .filter(|(score, _)| min.contains_lower(*score) && max.contains_upper(*score))
            .skip(offset);
        match count {
            Some(limit) => iter
                .take(limit)
                .map(|(score, member)| (member.clone(), *score))
                .collect(),
            None => iter
                .map(|(score, member)| (member.clone(), *score))
                .collect(),
        }
    }

    fn apply_zadd(
        &mut self,
        options: ZAddOptions,
        items: Vec<(TotalF64, Vec<u8>)>,
    ) -> (u64, bool, i128) {
        let mut added: u64 = 0;
        let mut changed_scores: u64 = 0;
        let mut bytes_delta: i128 = 0;

        for (score, member) in items {
            if let Some(&old_score) = self.scores.get(&member) {
                if options.nx {
                    continue;
                }
                if options.gt && score <= old_score {
                    continue;
                }
                if options.lt && score >= old_score {
                    continue;
                }
                if score != old_score {
                    self.by_score.remove(&(old_score, member.clone()));
                    self.by_score.insert((score, member.clone()));
                    self.scores.insert(member, score);
                    changed_scores += 1;
                }
            } else {
                if options.xx {
                    continue;
                }
                bytes_delta += (member.len() as i128) + 8;
                self.by_score.insert((score, member.clone()));
                self.scores.insert(member, score);
                added += 1;
            }
        }

        let mutated = added > 0 || changed_scores > 0;
        let report = if options.ch {
            added + changed_scores
        } else {
            added
        };
        (report, mutated, bytes_delta)
    }

    fn remove_members(&mut self, members: &[Vec<u8>]) -> (u64, i128) {
        let mut removed: u64 = 0;
        let mut bytes_delta: i128 = 0;
        for member in members {
            if let Some(old_score) = self.scores.remove(member) {
                self.by_score.remove(&(old_score, member.clone()));
                bytes_delta -= (member.len() as i128) + 8;
                removed += 1;
            }
        }
        (removed, bytes_delta)
    }

    fn validate_structural(&self, limits: &DataModelLimits) -> Result<(), DataError> {
        if self.is_empty() {
            return Err(DataError::StructuralCorruption(
                "zset container must not be empty".into(),
            ));
        }
        if self.scores.len() > limits.max_collection_elements {
            return Err(DataError::StructuralCorruption(
                "zset exceeds max_collection_elements".into(),
            ));
        }
        if self.scores.len() != self.by_score.len() {
            return Err(DataError::StructuralCorruption(
                "zset dual index length mismatch".into(),
            ));
        }
        for (member, score) in &self.scores {
            if member.len() > limits.max_value_bytes {
                return Err(DataError::StructuralCorruption(
                    "zset member exceeds max_value_bytes".into(),
                ));
            }
            if !score.is_canonical() {
                return Err(DataError::StructuralCorruption(
                    "zset score is non-finite or unnormalized -0.0".into(),
                ));
            }
            if !self.by_score.contains(&(*score, member.clone())) {
                return Err(DataError::StructuralCorruption(
                    "zset dual index entry missing from by_score".into(),
                ));
            }
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn corrupt_insert_raw_for_test(&mut self, member: Vec<u8>, score: TotalF64) {
        self.scores.insert(member.clone(), score);
        self.by_score.insert((score, member));
    }

    #[cfg(test)]
    pub(crate) fn corrupt_desync_by_score_for_test(
        &mut self,
        extra_member: Vec<u8>,
        score: TotalF64,
    ) {
        self.by_score.insert((score, extra_member));
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, DeriveDeserialize, Serialize)]
pub enum ValueType {
    Bytes,
    Int64,
    Hash,
    List,
    Set,
    ZSet,
}

#[derive(Clone, Debug, Eq, PartialEq, DeriveDeserialize, Serialize)]
pub enum DataValue {
    Bytes(Vec<u8>),
    Int64(i64),
    Hash(BTreeMap<Vec<u8>, Vec<u8>>),
    List(VecDeque<Vec<u8>>),
    Set(BTreeSet<Vec<u8>>),
    ZSet(SortedSet),
}

impl DataValue {
    pub fn value_type(&self) -> ValueType {
        match self {
            DataValue::Bytes(_) => ValueType::Bytes,
            DataValue::Int64(_) => ValueType::Int64,
            DataValue::Hash(_) => ValueType::Hash,
            DataValue::List(_) => ValueType::List,
            DataValue::Set(_) => ValueType::Set,
            DataValue::ZSet(_) => ValueType::ZSet,
        }
    }

    pub fn payload_bytes(&self) -> u64 {
        match self {
            DataValue::Bytes(v) => v.len() as u64,
            DataValue::Int64(_) => 8,
            DataValue::Hash(m) => m
                .iter()
                .map(|(k, v)| (k.len() as u64).saturating_add(v.len() as u64))
                .sum(),
            DataValue::List(l) => l.iter().map(|e| e.len() as u64).sum(),
            DataValue::Set(s) => s.iter().map(|e| e.len() as u64).sum(),
            DataValue::ZSet(z) => z.payload_bytes(),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, DeriveDeserialize, Serialize)]
pub struct EntryRecord {
    pub value: DataValue,
    pub version: u64,
    pub expires_at_ms: Option<u64>,
}

impl EntryRecord {
    pub fn is_expired(&self, as_of_ts_ms: u64) -> bool {
        self.expires_at_ms.is_some_and(|exp| as_of_ts_ms >= exp)
    }

    pub fn logical_bytes(&self, key: &[u8]) -> u64 {
        (key.len() as u64).saturating_add(self.value.payload_bytes())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, DeriveDeserialize, Serialize)]
pub struct DataModelLimits {
    pub max_key_bytes: usize,
    pub max_value_bytes: usize,
    pub max_command_elements: usize,
    pub max_collection_elements: usize,
    pub max_dedup_entries: usize,
    pub max_dedup_response_bytes: usize,
    pub max_dedup_clients: usize,
}

impl Default for DataModelLimits {
    fn default() -> Self {
        Self {
            max_key_bytes: 8 * 1024,
            max_value_bytes: 16 * 1024 * 1024,
            max_command_elements: 10_000,
            max_collection_elements: 1_000_000,
            max_dedup_entries: 4_096,
            max_dedup_response_bytes: 2 * 1024 * 1024,
            max_dedup_clients: 8_192,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, DeriveDeserialize, Serialize)]
pub enum TtlSpec {
    Keep,
    Clear,
    RelativeMs(u64),
    AbsoluteMs(u64),
}

#[derive(Clone, Debug, Eq, PartialEq, DeriveDeserialize, Serialize)]
pub enum SetCondition {
    Always,
    IfAbsent,
    IfPresent,
    IfVersion(u64),
    IfValueEq(Vec<u8>),
}

#[derive(Clone, Debug, Eq, PartialEq, DeriveDeserialize, Serialize)]
pub enum DeleteCondition {
    Always,
    IfVersion(u64),
    IfValueEq(Vec<u8>),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, DeriveDeserialize, Serialize)]
pub struct IdempotencyToken {
    pub client_id: u64,
    pub seq_no: u64,
}

/// Monotonic per-client token generator for replicated idempotency retries (`REQ-DM-DEDUP-001`).
///
/// Preserves the exact `initial_seq_no` supplied to [`IdempotencySession::new`] and
/// advances `next_seq_no` monotonically with `fetch_add(1, Ordering::Relaxed)`.
#[derive(Debug)]
pub struct IdempotencySession {
    client_id: u64,
    next_seq_no: AtomicU64,
}

impl IdempotencySession {
    pub const fn new(client_id: u64, initial_seq_no: u64) -> Self {
        Self {
            client_id,
            next_seq_no: AtomicU64::new(initial_seq_no),
        }
    }

    pub const fn client_id(&self) -> u64 {
        self.client_id
    }

    pub fn peek_next_seq_no(&self) -> u64 {
        self.next_seq_no.load(Ordering::Relaxed)
    }

    pub fn next_token(&self) -> IdempotencyToken {
        let seq_no = self.next_seq_no.fetch_add(1, Ordering::Relaxed);
        IdempotencyToken {
            client_id: self.client_id,
            seq_no,
        }
    }

    pub fn token_for_command(&self, op: &DataCommand) -> Option<IdempotencyToken> {
        if !op.is_read_only() && op.requires_default_idempotency() {
            Some(self.next_token())
        } else {
            None
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, DeriveDeserialize, Serialize)]
pub struct MutationResult {
    pub applied: bool,
    pub version: u64,
    pub prev_value: Option<DataValue>,
}

#[derive(Clone, Debug, Eq, PartialEq, DeriveDeserialize, Serialize)]
pub struct BytesMetaView {
    pub value: Vec<u8>,
    pub version: u64,
    pub expires_at_ms: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, DeriveDeserialize, Serialize)]
pub enum DataCommand {
    // Bytes / General Key
    Get {
        key: Vec<u8>,
    },
    GetWithMeta {
        key: Vec<u8>,
    },
    Inspect {
        key: Vec<u8>,
    },
    Set {
        key: Vec<u8>,
        value: Vec<u8>,
        condition: SetCondition,
        ttl: TtlSpec,
        return_prev: bool,
    },
    GetSet {
        key: Vec<u8>,
        value: Vec<u8>,
    },
    Append {
        key: Vec<u8>,
        suffix: Vec<u8>,
    },
    StrLen {
        key: Vec<u8>,
    },
    Del {
        key: Vec<u8>,
        condition: DeleteCondition,
        return_prev: bool,
    },
    Exists {
        key: Vec<u8>,
    },
    Type {
        key: Vec<u8>,
    },

    // Int64 Counter
    GetInt {
        key: Vec<u8>,
    },
    Incr {
        key: Vec<u8>,
    },
    Decr {
        key: Vec<u8>,
    },
    IncrBy {
        key: Vec<u8>,
        delta: i64,
    },
    DecrBy {
        key: Vec<u8>,
        delta: i64,
    },

    // Hash
    HSet {
        key: Vec<u8>,
        entries: Vec<(Vec<u8>, Vec<u8>)>,
    },
    HGet {
        key: Vec<u8>,
        field: Vec<u8>,
    },
    HmGet {
        key: Vec<u8>,
        fields: Vec<Vec<u8>>,
    },
    HDel {
        key: Vec<u8>,
        fields: Vec<Vec<u8>>,
    },
    HGetAll {
        key: Vec<u8>,
    },
    HLen {
        key: Vec<u8>,
    },
    HExists {
        key: Vec<u8>,
        field: Vec<u8>,
    },
    HIncrBy {
        key: Vec<u8>,
        field: Vec<u8>,
        delta: i64,
    },

    // List
    LPush {
        key: Vec<u8>,
        values: Vec<Vec<u8>>,
    },
    RPush {
        key: Vec<u8>,
        values: Vec<Vec<u8>>,
    },
    LPop {
        key: Vec<u8>,
        count: usize,
    },
    RPop {
        key: Vec<u8>,
        count: usize,
    },
    LIndex {
        key: Vec<u8>,
        index: i64,
    },
    LRange {
        key: Vec<u8>,
        start: i64,
        stop: i64,
    },
    LLen {
        key: Vec<u8>,
    },

    // Set
    SAdd {
        key: Vec<u8>,
        members: Vec<Vec<u8>>,
    },
    SRem {
        key: Vec<u8>,
        members: Vec<Vec<u8>>,
    },
    SIsMember {
        key: Vec<u8>,
        member: Vec<u8>,
    },
    SMembers {
        key: Vec<u8>,
    },
    SCard {
        key: Vec<u8>,
    },

    // ZSet
    ZAdd {
        key: Vec<u8>,
        options: ZAddOptions,
        items: Vec<(TotalF64, Vec<u8>)>,
    },
    ZIncrBy {
        key: Vec<u8>,
        delta: f64,
        member: Vec<u8>,
    },
    ZRem {
        key: Vec<u8>,
        members: Vec<Vec<u8>>,
    },
    ZScore {
        key: Vec<u8>,
        member: Vec<u8>,
    },
    ZRank {
        key: Vec<u8>,
        member: Vec<u8>,
    },
    ZRevRank {
        key: Vec<u8>,
        member: Vec<u8>,
    },
    ZRange {
        key: Vec<u8>,
        start: i64,
        stop: i64,
    },
    ZRevRange {
        key: Vec<u8>,
        start: i64,
        stop: i64,
    },
    ZRangeByScore {
        key: Vec<u8>,
        min: ScoreBound,
        max: ScoreBound,
        offset: usize,
        count: Option<usize>,
    },
    ZRevRangeByScore {
        key: Vec<u8>,
        max: ScoreBound,
        min: ScoreBound,
        offset: usize,
        count: Option<usize>,
    },
    ZCard {
        key: Vec<u8>,
    },

    // TTL
    Expire {
        key: Vec<u8>,
        seconds: i64,
    },
    PExpire {
        key: Vec<u8>,
        milliseconds: i64,
    },
    ExpireAt {
        key: Vec<u8>,
        unix_seconds: i64,
    },
    PExpireAt {
        key: Vec<u8>,
        unix_ms: i64,
    },
    Persist {
        key: Vec<u8>,
    },
    Ttl {
        key: Vec<u8>,
    },
    PTtl {
        key: Vec<u8>,
    },
}

impl DataCommand {
    pub fn key(&self) -> &[u8] {
        match self {
            DataCommand::Get { key }
            | DataCommand::GetWithMeta { key }
            | DataCommand::Inspect { key }
            | DataCommand::Set { key, .. }
            | DataCommand::GetSet { key, .. }
            | DataCommand::Append { key, .. }
            | DataCommand::StrLen { key }
            | DataCommand::Del { key, .. }
            | DataCommand::Exists { key }
            | DataCommand::Type { key }
            | DataCommand::GetInt { key }
            | DataCommand::Incr { key }
            | DataCommand::Decr { key }
            | DataCommand::IncrBy { key, .. }
            | DataCommand::DecrBy { key, .. }
            | DataCommand::HSet { key, .. }
            | DataCommand::HGet { key, .. }
            | DataCommand::HmGet { key, .. }
            | DataCommand::HDel { key, .. }
            | DataCommand::HGetAll { key }
            | DataCommand::HLen { key }
            | DataCommand::HExists { key, .. }
            | DataCommand::HIncrBy { key, .. }
            | DataCommand::LPush { key, .. }
            | DataCommand::RPush { key, .. }
            | DataCommand::LPop { key, .. }
            | DataCommand::RPop { key, .. }
            | DataCommand::LIndex { key, .. }
            | DataCommand::LRange { key, .. }
            | DataCommand::LLen { key }
            | DataCommand::SAdd { key, .. }
            | DataCommand::SRem { key, .. }
            | DataCommand::SIsMember { key, .. }
            | DataCommand::SMembers { key }
            | DataCommand::SCard { key }
            | DataCommand::ZAdd { key, .. }
            | DataCommand::ZIncrBy { key, .. }
            | DataCommand::ZRem { key, .. }
            | DataCommand::ZScore { key, .. }
            | DataCommand::ZRank { key, .. }
            | DataCommand::ZRevRank { key, .. }
            | DataCommand::ZRange { key, .. }
            | DataCommand::ZRevRange { key, .. }
            | DataCommand::ZRangeByScore { key, .. }
            | DataCommand::ZRevRangeByScore { key, .. }
            | DataCommand::ZCard { key }
            | DataCommand::Expire { key, .. }
            | DataCommand::PExpire { key, .. }
            | DataCommand::ExpireAt { key, .. }
            | DataCommand::PExpireAt { key, .. }
            | DataCommand::Persist { key }
            | DataCommand::Ttl { key }
            | DataCommand::PTtl { key } => key,
        }
    }

    pub fn is_read_only(&self) -> bool {
        matches!(
            self,
            DataCommand::Get { .. }
                | DataCommand::GetWithMeta { .. }
                | DataCommand::Inspect { .. }
                | DataCommand::StrLen { .. }
                | DataCommand::Exists { .. }
                | DataCommand::Type { .. }
                | DataCommand::GetInt { .. }
                | DataCommand::HGet { .. }
                | DataCommand::HmGet { .. }
                | DataCommand::HGetAll { .. }
                | DataCommand::HLen { .. }
                | DataCommand::HExists { .. }
                | DataCommand::LIndex { .. }
                | DataCommand::LRange { .. }
                | DataCommand::LLen { .. }
                | DataCommand::SIsMember { .. }
                | DataCommand::SMembers { .. }
                | DataCommand::SCard { .. }
                | DataCommand::ZScore { .. }
                | DataCommand::ZRank { .. }
                | DataCommand::ZRevRank { .. }
                | DataCommand::ZRange { .. }
                | DataCommand::ZRevRange { .. }
                | DataCommand::ZRangeByScore { .. }
                | DataCommand::ZRevRangeByScore { .. }
                | DataCommand::ZCard { .. }
                | DataCommand::Ttl { .. }
                | DataCommand::PTtl { .. }
        )
    }

    /// Returns `true` for non-idempotent or conditional mutations that should carry
    /// an [`IdempotencyToken`] by default (`REQ-DM-DEDUP-001`), and `false` for
    /// read-only and unconditionally idempotent writes.
    pub fn requires_default_idempotency(&self) -> bool {
        match self {
            DataCommand::Set {
                condition,
                return_prev,
                ..
            } => *condition != SetCondition::Always || *return_prev,
            DataCommand::Del {
                condition,
                return_prev,
                ..
            } => *condition != DeleteCondition::Always || *return_prev,
            DataCommand::GetSet { .. }
            | DataCommand::Append { .. }
            | DataCommand::Incr { .. }
            | DataCommand::Decr { .. }
            | DataCommand::IncrBy { .. }
            | DataCommand::DecrBy { .. }
            | DataCommand::HIncrBy { .. }
            | DataCommand::LPush { .. }
            | DataCommand::RPush { .. }
            | DataCommand::LPop { .. }
            | DataCommand::RPop { .. }
            | DataCommand::ZIncrBy { .. } => true,
            DataCommand::Get { .. }
            | DataCommand::GetWithMeta { .. }
            | DataCommand::Inspect { .. }
            | DataCommand::StrLen { .. }
            | DataCommand::Exists { .. }
            | DataCommand::Type { .. }
            | DataCommand::GetInt { .. }
            | DataCommand::HSet { .. }
            | DataCommand::HGet { .. }
            | DataCommand::HmGet { .. }
            | DataCommand::HDel { .. }
            | DataCommand::HGetAll { .. }
            | DataCommand::HLen { .. }
            | DataCommand::HExists { .. }
            | DataCommand::LIndex { .. }
            | DataCommand::LRange { .. }
            | DataCommand::LLen { .. }
            | DataCommand::SAdd { .. }
            | DataCommand::SRem { .. }
            | DataCommand::SIsMember { .. }
            | DataCommand::SMembers { .. }
            | DataCommand::SCard { .. }
            | DataCommand::ZAdd { .. }
            | DataCommand::ZRem { .. }
            | DataCommand::ZScore { .. }
            | DataCommand::ZRank { .. }
            | DataCommand::ZRevRank { .. }
            | DataCommand::ZRange { .. }
            | DataCommand::ZRevRange { .. }
            | DataCommand::ZRangeByScore { .. }
            | DataCommand::ZRevRangeByScore { .. }
            | DataCommand::ZCard { .. }
            | DataCommand::Expire { .. }
            | DataCommand::PExpire { .. }
            | DataCommand::ExpireAt { .. }
            | DataCommand::PExpireAt { .. }
            | DataCommand::Persist { .. }
            | DataCommand::Ttl { .. }
            | DataCommand::PTtl { .. } => false,
        }
    }

    /// Canonical command hash independent of leader-stamped `command_ts_ms`.
    pub fn command_hash(&self) -> u64 {
        let encoded = bincode::serialize(self).unwrap_or_default();
        xxh3_64(&encoded)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, DeriveDeserialize, Serialize)]
pub enum DataResponse {
    OptBytes(Option<Vec<u8>>),
    BytesWithMeta(Option<BytesMetaView>),
    Entry(Option<EntryRecord>),
    Mutation(MutationResult),
    PrevValue(Option<DataValue>),
    Uint(u64),
    OptUint(Option<u64>),
    Int(i64),
    OptInt(Option<i64>),
    Bool(bool),
    OptType(Option<ValueType>),
    OptBytesList(Vec<Option<Vec<u8>>>),
    BytesList(Vec<Vec<u8>>),
    FieldValues(Vec<(Vec<u8>, Vec<u8>)>),
    Score(TotalF64),
    OptScore(Option<TotalF64>),
    ScoredMembers(Vec<(Vec<u8>, TotalF64)>),
}

#[derive(Clone, Debug, Eq, PartialEq, DeriveDeserialize, Serialize)]
pub struct DedupEntry {
    pub seq_ordinal: u64,
    pub client_id: u64,
    pub seq_no: u64,
    pub command_hash: u64,
    pub response: Result<DataResponse, DataError>,
    pub response_bytes: usize,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DedupLookup {
    Miss,
    Hit(Result<DataResponse, DataError>),
    Conflict,
    WindowExpired,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, DeriveDeserialize, Serialize)]
pub struct DedupTable {
    pub next_ordinal: u64,
    pub total_response_bytes: usize,
    pub active: BTreeMap<(u64, u64), DedupEntry>,
    pub fifo: BTreeMap<u64, (u64, u64)>,
    pub evicted_watermark: BTreeMap<u64, (u64, u64)>,
    pub watermark_fifo: BTreeMap<u64, u64>,
}

impl DedupTable {
    pub fn lookup(&self, token: IdempotencyToken, command_hash: u64) -> DedupLookup {
        if let Some(entry) = self.active.get(&(token.client_id, token.seq_no)) {
            if entry.command_hash == command_hash {
                return DedupLookup::Hit(entry.response.clone());
            }
            return DedupLookup::Conflict;
        }
        if let Some(&(max_evicted_seq, _)) = self.evicted_watermark.get(&token.client_id) {
            if token.seq_no <= max_evicted_seq {
                return DedupLookup::WindowExpired;
            }
        }
        DedupLookup::Miss
    }

    pub fn client_evicted_watermark(&self, client_id: u64) -> Option<u64> {
        self.evicted_watermark
            .get(&client_id)
            .map(|&(max_seq, _)| max_seq)
    }

    fn advance_watermark(&mut self, client_id: u64, seq_no: u64, limits: &DataModelLimits) {
        let wm_ordinal = self.next_ordinal;
        self.next_ordinal = self.next_ordinal.saturating_add(1);
        if let Some((prev_seq, prev_ordinal)) = self.evicted_watermark.get(&client_id).copied() {
            self.watermark_fifo.remove(&prev_ordinal);
            let new_seq = prev_seq.max(seq_no);
            self.evicted_watermark
                .insert(client_id, (new_seq, wm_ordinal));
            self.watermark_fifo.insert(wm_ordinal, client_id);
        } else {
            while self.evicted_watermark.len() >= limits.max_dedup_clients {
                if let Some((&oldest_ord, &oldest_client)) = self.watermark_fifo.iter().next() {
                    self.watermark_fifo.remove(&oldest_ord);
                    self.evicted_watermark.remove(&oldest_client);
                } else {
                    break;
                }
            }
            if limits.max_dedup_clients > 0 {
                self.evicted_watermark
                    .insert(client_id, (seq_no, wm_ordinal));
                self.watermark_fifo.insert(wm_ordinal, client_id);
            }
        }
    }

    /// Records the deterministic outcome for `(client_id, seq_no)`. Returns the
    /// number of evictions performed (including direct watermark fallback for oversized payloads).
    pub fn record(
        &mut self,
        token: IdempotencyToken,
        command_hash: u64,
        outcome: Result<DataResponse, DataError>,
        limits: &DataModelLimits,
    ) -> u64 {
        let response_bytes = bincode::serialized_size(&outcome)
            .unwrap_or(usize::MAX as u64)
            .try_into()
            .unwrap_or(usize::MAX);
        if limits.max_dedup_entries == 0 || response_bytes > limits.max_dedup_response_bytes {
            self.advance_watermark(token.client_id, token.seq_no, limits);
            return 1;
        }

        let mut evictions: u64 = 0;
        while self.active.len() >= limits.max_dedup_entries
            || self.total_response_bytes.saturating_add(response_bytes)
                > limits.max_dedup_response_bytes
        {
            let Some((&oldest_ord, &oldest_key)) = self.fifo.iter().next() else {
                break;
            };
            self.fifo.remove(&oldest_ord);
            if let Some(evicted) = self.active.remove(&oldest_key) {
                self.total_response_bytes = self
                    .total_response_bytes
                    .saturating_sub(evicted.response_bytes);
                self.advance_watermark(evicted.client_id, evicted.seq_no, limits);
                evictions += 1;
            }
        }

        let seq_ordinal = self.next_ordinal;
        self.next_ordinal = self.next_ordinal.saturating_add(1);
        let key = (token.client_id, token.seq_no);
        self.active.insert(
            key,
            DedupEntry {
                seq_ordinal,
                client_id: token.client_id,
                seq_no: token.seq_no,
                command_hash,
                response: outcome,
                response_bytes,
            },
        );
        self.fifo.insert(seq_ordinal, key);
        self.total_response_bytes += response_bytes;
        evictions
    }

    pub fn validate_structural(&self, limits: &DataModelLimits) -> Result<(), DataError> {
        if self.active.len() > limits.max_dedup_entries {
            return Err(DataError::StructuralCorruption(
                "dedup active entries exceed max_dedup_entries".into(),
            ));
        }
        if self.active.len() != self.fifo.len() {
            return Err(DataError::StructuralCorruption(
                "dedup active and fifo length mismatch".into(),
            ));
        }
        if self.total_response_bytes > limits.max_dedup_response_bytes {
            return Err(DataError::StructuralCorruption(
                "dedup total_response_bytes exceeds max_dedup_response_bytes".into(),
            ));
        }
        if self.evicted_watermark.len() > limits.max_dedup_clients {
            return Err(DataError::StructuralCorruption(
                "dedup evicted_watermark exceeds max_dedup_clients".into(),
            ));
        }
        if self.evicted_watermark.len() != self.watermark_fifo.len() {
            return Err(DataError::StructuralCorruption(
                "dedup evicted_watermark and watermark_fifo length mismatch".into(),
            ));
        }

        let mut summed_bytes: usize = 0;
        for (key, entry) in &self.active {
            if (entry.client_id, entry.seq_no) != *key {
                return Err(DataError::StructuralCorruption(
                    "dedup entry key mismatch".into(),
                ));
            }
            if entry.seq_ordinal >= self.next_ordinal {
                return Err(DataError::StructuralCorruption(
                    "dedup entry seq_ordinal >= next_ordinal".into(),
                ));
            }
            if self.fifo.get(&entry.seq_ordinal) != Some(key) {
                return Err(DataError::StructuralCorruption(
                    "dedup fifo index missing entry".into(),
                ));
            }
            summed_bytes = summed_bytes
                .checked_add(entry.response_bytes)
                .ok_or_else(|| {
                    DataError::StructuralCorruption("dedup response_bytes overflow".into())
                })?;
        }
        if summed_bytes != self.total_response_bytes {
            return Err(DataError::StructuralCorruption(
                "dedup total_response_bytes mismatch".into(),
            ));
        }

        for (client_id, &(_max_seq, last_ordinal)) in &self.evicted_watermark {
            if last_ordinal >= self.next_ordinal {
                return Err(DataError::StructuralCorruption(
                    "dedup watermark last_ordinal >= next_ordinal".into(),
                ));
            }
            if self.watermark_fifo.get(&last_ordinal) != Some(client_id) {
                return Err(DataError::StructuralCorruption(
                    "dedup watermark_fifo index missing client".into(),
                ));
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq, DeriveDeserialize, Serialize)]
pub struct DataModelMetricsSnapshot {
    pub keys_bytes: u64,
    pub keys_int64: u64,
    pub keys_hash: u64,
    pub keys_list: u64,
    pub keys_set: u64,
    pub keys_zset: u64,
    pub logical_bytes: u64,
    pub logical_clock_ms: u64,
    pub lazy_expirations: u64,
    pub active_expirations: u64,
    pub cas_attempts: u64,
    pub cas_succeeded: u64,
    pub cas_rejected: u64,
    pub wrong_type_errors: u64,
    pub overflow_errors: u64,
    pub limit_exceeded_errors: u64,
    pub dedup_entries: u64,
    pub dedup_bytes: u64,
    pub dedup_hits: u64,
    pub dedup_conflicts: u64,
    pub dedup_window_expired: u64,
    pub dedup_evictions: u64,
}

impl DataModelMetricsSnapshot {
    pub const SERIES_COUNT: usize = 22;

    pub fn series(&self) -> [(&'static str, u64); Self::SERIES_COUNT] {
        [
            ("keys_bytes", self.keys_bytes),
            ("keys_int64", self.keys_int64),
            ("keys_hash", self.keys_hash),
            ("keys_list", self.keys_list),
            ("keys_set", self.keys_set),
            ("keys_zset", self.keys_zset),
            ("logical_bytes", self.logical_bytes),
            ("logical_clock_ms", self.logical_clock_ms),
            ("lazy_expirations", self.lazy_expirations),
            ("active_expirations", self.active_expirations),
            ("cas_attempts", self.cas_attempts),
            ("cas_succeeded", self.cas_succeeded),
            ("cas_rejected", self.cas_rejected),
            ("wrong_type_errors", self.wrong_type_errors),
            ("overflow_errors", self.overflow_errors),
            ("limit_exceeded_errors", self.limit_exceeded_errors),
            ("dedup_entries", self.dedup_entries),
            ("dedup_bytes", self.dedup_bytes),
            ("dedup_hits", self.dedup_hits),
            ("dedup_conflicts", self.dedup_conflicts),
            ("dedup_window_expired", self.dedup_window_expired),
            ("dedup_evictions", self.dedup_evictions),
        ]
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct TypeCounts {
    bytes: u64,
    int64: u64,
    hash: u64,
    list: u64,
    set: u64,
    zset: u64,
}

impl TypeCounts {
    fn from_entries(entries: &BTreeMap<Vec<u8>, EntryRecord>) -> Self {
        let mut counts = Self::default();
        for record in entries.values() {
            counts.inc(record.value.value_type());
        }
        counts
    }

    fn inc(&mut self, ty: ValueType) {
        match ty {
            ValueType::Bytes => self.bytes += 1,
            ValueType::Int64 => self.int64 += 1,
            ValueType::Hash => self.hash += 1,
            ValueType::List => self.list += 1,
            ValueType::Set => self.set += 1,
            ValueType::ZSet => self.zset += 1,
        }
    }

    fn dec(&mut self, ty: ValueType) {
        match ty {
            ValueType::Bytes => self.bytes = self.bytes.saturating_sub(1),
            ValueType::Int64 => self.int64 = self.int64.saturating_sub(1),
            ValueType::Hash => self.hash = self.hash.saturating_sub(1),
            ValueType::List => self.list = self.list.saturating_sub(1),
            ValueType::Set => self.set = self.set.saturating_sub(1),
            ValueType::ZSet => self.zset = self.zset.saturating_sub(1),
        }
    }
}

#[derive(Debug, Default)]
struct RuntimeCounters {
    lazy_expirations: AtomicU64,
    active_expirations: AtomicU64,
    cas_attempts: AtomicU64,
    cas_succeeded: AtomicU64,
    cas_rejected: AtomicU64,
    wrong_type_errors: AtomicU64,
    overflow_errors: AtomicU64,
    limit_exceeded_errors: AtomicU64,
    dedup_hits: AtomicU64,
    dedup_conflicts: AtomicU64,
    dedup_window_expired: AtomicU64,
    dedup_evictions: AtomicU64,
}

impl Clone for RuntimeCounters {
    fn clone(&self) -> Self {
        Self {
            lazy_expirations: AtomicU64::new(self.lazy_expirations.load(Ordering::Relaxed)),
            active_expirations: AtomicU64::new(self.active_expirations.load(Ordering::Relaxed)),
            cas_attempts: AtomicU64::new(self.cas_attempts.load(Ordering::Relaxed)),
            cas_succeeded: AtomicU64::new(self.cas_succeeded.load(Ordering::Relaxed)),
            cas_rejected: AtomicU64::new(self.cas_rejected.load(Ordering::Relaxed)),
            wrong_type_errors: AtomicU64::new(self.wrong_type_errors.load(Ordering::Relaxed)),
            overflow_errors: AtomicU64::new(self.overflow_errors.load(Ordering::Relaxed)),
            limit_exceeded_errors: AtomicU64::new(
                self.limit_exceeded_errors.load(Ordering::Relaxed),
            ),
            dedup_hits: AtomicU64::new(self.dedup_hits.load(Ordering::Relaxed)),
            dedup_conflicts: AtomicU64::new(self.dedup_conflicts.load(Ordering::Relaxed)),
            dedup_window_expired: AtomicU64::new(self.dedup_window_expired.load(Ordering::Relaxed)),
            dedup_evictions: AtomicU64::new(self.dedup_evictions.load(Ordering::Relaxed)),
        }
    }
}

/// Complete authoritative per-shard Data Model v2 state.
#[derive(Clone, Debug, Default)]
pub struct ShardData {
    pub logical_clock_ms: u64,
    pub entries: BTreeMap<Vec<u8>, EntryRecord>,
    pub dedup: DedupTable,
    pub logical_bytes: u64,
    pub limits: DataModelLimits,
    type_counts: TypeCounts,
    counters: RuntimeCounters,
}

impl PartialEq for ShardData {
    fn eq(&self, other: &Self) -> bool {
        self.logical_clock_ms == other.logical_clock_ms
            && self.entries == other.entries
            && self.dedup == other.dedup
            && self.logical_bytes == other.logical_bytes
            && self.limits == other.limits
    }
}

impl Eq for ShardData {}

#[derive(Serialize)]
struct ShardDataWireRef<'a> {
    logical_clock_ms: u64,
    entries: &'a BTreeMap<Vec<u8>, EntryRecord>,
    dedup: &'a DedupTable,
    logical_bytes: u64,
    limits: DataModelLimits,
}

#[derive(DeriveDeserialize)]
struct ShardDataWire {
    logical_clock_ms: u64,
    entries: BTreeMap<Vec<u8>, EntryRecord>,
    dedup: DedupTable,
    logical_bytes: u64,
    limits: DataModelLimits,
}

impl SerdeSerialize for ShardData {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        ShardDataWireRef {
            logical_clock_ms: self.logical_clock_ms,
            entries: &self.entries,
            dedup: &self.dedup,
            logical_bytes: self.logical_bytes,
            limits: self.limits,
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for ShardData {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let wire = ShardDataWire::deserialize(deserializer)?;
        let type_counts = TypeCounts::from_entries(&wire.entries);
        Ok(Self {
            logical_clock_ms: wire.logical_clock_ms,
            entries: wire.entries,
            dedup: wire.dedup,
            logical_bytes: wire.logical_bytes,
            limits: wire.limits,
            type_counts,
            counters: RuntimeCounters::default(),
        })
    }
}

impl ShardData {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_limits(limits: DataModelLimits) -> Self {
        Self {
            limits,
            ..Self::default()
        }
    }

    pub fn from_v1_bytes_map(map: BTreeMap<Vec<u8>, Vec<u8>>) -> Self {
        let mut entries = BTreeMap::new();
        let mut logical_bytes: u64 = 0;
        let mut type_counts = TypeCounts::default();
        for (key, value) in map {
            let record = EntryRecord {
                value: DataValue::Bytes(value),
                version: 1,
                expires_at_ms: None,
            };
            logical_bytes = logical_bytes.saturating_add(record.logical_bytes(&key));
            type_counts.inc(ValueType::Bytes);
            entries.insert(key, record);
        }
        Self {
            logical_clock_ms: 0,
            entries,
            dedup: DedupTable::default(),
            logical_bytes,
            limits: DataModelLimits::default(),
            type_counts,
            counters: RuntimeCounters::default(),
        }
    }

    pub fn project_live_bytes(&self) -> BTreeMap<Vec<u8>, Vec<u8>> {
        let mut out = BTreeMap::new();
        for (key, record) in &self.entries {
            if !record.is_expired(self.logical_clock_ms) {
                if let DataValue::Bytes(bytes) = &record.value {
                    out.insert(key.clone(), bytes.clone());
                }
            }
        }
        out
    }

    pub fn state_digest(&self) -> u64 {
        let encoded = bincode::serialize(self).unwrap_or_default();
        xxh3_64(&encoded)
    }

    pub fn needs_expiry_barrier(&self, key: &[u8], leader_clock_ms: u64) -> bool {
        self.entries.get(key).is_some_and(|record| {
            !record.is_expired(self.logical_clock_ms) && record.is_expired(leader_clock_ms)
        })
    }

    pub fn validate_structural(&self) -> Result<(), DataError> {
        if self.limits.max_key_bytes == 0
            || self.limits.max_value_bytes == 0
            || self.limits.max_command_elements == 0
            || self.limits.max_collection_elements == 0
            || self.limits.max_dedup_entries == 0
            || self.limits.max_dedup_response_bytes == 0
            || self.limits.max_dedup_clients == 0
        {
            return Err(DataError::StructuralCorruption(
                "DataModelLimits capacities must all be positive".into(),
            ));
        }

        let mut computed_logical_bytes: u64 = 0;
        for (key, record) in &self.entries {
            if key.len() > self.limits.max_key_bytes {
                return Err(DataError::StructuralCorruption(
                    "entry key exceeds max_key_bytes".into(),
                ));
            }
            if record.version == 0 {
                return Err(DataError::StructuralCorruption(
                    "entry version must be >= 1".into(),
                ));
            }
            match &record.value {
                DataValue::Bytes(v) => {
                    if v.len() > self.limits.max_value_bytes {
                        return Err(DataError::StructuralCorruption(
                            "bytes value exceeds max_value_bytes".into(),
                        ));
                    }
                }
                DataValue::Int64(_) => {}
                DataValue::Hash(m) => {
                    if m.is_empty() {
                        return Err(DataError::StructuralCorruption(
                            "hash container must not be empty".into(),
                        ));
                    }
                    if m.len() > self.limits.max_collection_elements {
                        return Err(DataError::StructuralCorruption(
                            "hash exceeds max_collection_elements".into(),
                        ));
                    }
                    for (field, val) in m {
                        if field.len() > self.limits.max_value_bytes
                            || val.len() > self.limits.max_value_bytes
                        {
                            return Err(DataError::StructuralCorruption(
                                "hash field/value exceeds max_value_bytes".into(),
                            ));
                        }
                    }
                }
                DataValue::List(l) => {
                    if l.is_empty() {
                        return Err(DataError::StructuralCorruption(
                            "list container must not be empty".into(),
                        ));
                    }
                    if l.len() > self.limits.max_collection_elements {
                        return Err(DataError::StructuralCorruption(
                            "list exceeds max_collection_elements".into(),
                        ));
                    }
                    for elem in l {
                        if elem.len() > self.limits.max_value_bytes {
                            return Err(DataError::StructuralCorruption(
                                "list element exceeds max_value_bytes".into(),
                            ));
                        }
                    }
                }
                DataValue::Set(s) => {
                    if s.is_empty() {
                        return Err(DataError::StructuralCorruption(
                            "set container must not be empty".into(),
                        ));
                    }
                    if s.len() > self.limits.max_collection_elements {
                        return Err(DataError::StructuralCorruption(
                            "set exceeds max_collection_elements".into(),
                        ));
                    }
                    for member in s {
                        if member.len() > self.limits.max_value_bytes {
                            return Err(DataError::StructuralCorruption(
                                "set member exceeds max_value_bytes".into(),
                            ));
                        }
                    }
                }
                DataValue::ZSet(z) => z.validate_structural(&self.limits)?,
            }
            computed_logical_bytes = computed_logical_bytes
                .checked_add(record.logical_bytes(key))
                .ok_or_else(|| {
                    DataError::StructuralCorruption("logical_bytes u64 overflow".into())
                })?;
        }

        if computed_logical_bytes != self.logical_bytes {
            return Err(DataError::StructuralCorruption(format!(
                "logical_bytes mismatch: header {}, computed {}",
                self.logical_bytes, computed_logical_bytes
            )));
        }

        if TypeCounts::from_entries(&self.entries) != self.type_counts {
            return Err(DataError::StructuralCorruption(
                "type_counts mismatch".into(),
            ));
        }

        self.dedup.validate_structural(&self.limits)
    }

    pub fn metrics(&self) -> DataModelMetricsSnapshot {
        DataModelMetricsSnapshot {
            keys_bytes: self.type_counts.bytes,
            keys_int64: self.type_counts.int64,
            keys_hash: self.type_counts.hash,
            keys_list: self.type_counts.list,
            keys_set: self.type_counts.set,
            keys_zset: self.type_counts.zset,
            logical_bytes: self.logical_bytes,
            logical_clock_ms: self.logical_clock_ms,
            lazy_expirations: self.counters.lazy_expirations.load(Ordering::Relaxed),
            active_expirations: self.counters.active_expirations.load(Ordering::Relaxed),
            cas_attempts: self.counters.cas_attempts.load(Ordering::Relaxed),
            cas_succeeded: self.counters.cas_succeeded.load(Ordering::Relaxed),
            cas_rejected: self.counters.cas_rejected.load(Ordering::Relaxed),
            wrong_type_errors: self.counters.wrong_type_errors.load(Ordering::Relaxed),
            overflow_errors: self.counters.overflow_errors.load(Ordering::Relaxed),
            limit_exceeded_errors: self.counters.limit_exceeded_errors.load(Ordering::Relaxed),
            dedup_entries: self.dedup.active.len() as u64,
            dedup_bytes: self.dedup.total_response_bytes as u64,
            dedup_hits: self.counters.dedup_hits.load(Ordering::Relaxed),
            dedup_conflicts: self.counters.dedup_conflicts.load(Ordering::Relaxed),
            dedup_window_expired: self.counters.dedup_window_expired.load(Ordering::Relaxed),
            dedup_evictions: self.counters.dedup_evictions.load(Ordering::Relaxed),
        }
    }

    // Legacy raw byte helpers for M0-M5 compatibility layers (`M8-T2`/`M8-T3`).
    pub fn get_bytes(&self, key: &[u8]) -> Option<&[u8]> {
        let record = self.entries.get(key)?;
        if record.is_expired(self.logical_clock_ms) {
            return None;
        }
        match &record.value {
            DataValue::Bytes(bytes) => Some(bytes.as_slice()),
            _ => None,
        }
    }

    pub fn put_bytes_raw(&mut self, key: Vec<u8>, value: Vec<u8>) {
        self.purge_if_expired(&key);
        let key_len = key.len() as u64;
        let new_val_len = value.len() as u64;
        if let Some(existing) = self.entries.get_mut(&key) {
            let old_ty = existing.value.value_type();
            let old_val_len = existing.value.payload_bytes();
            existing.value = DataValue::Bytes(value);
            existing.version += 1;
            existing.expires_at_ms = None;
            self.type_counts.dec(old_ty);
            self.type_counts.inc(ValueType::Bytes);
            self.apply_bytes_delta((new_val_len as i128) - (old_val_len as i128));
        } else {
            self.type_counts.inc(ValueType::Bytes);
            self.apply_bytes_delta((key_len as i128) + (new_val_len as i128));
            self.entries.insert(
                key,
                EntryRecord {
                    value: DataValue::Bytes(value),
                    version: 1,
                    expires_at_ms: None,
                },
            );
        }
    }

    pub fn delete_raw(&mut self, key: &[u8]) -> bool {
        self.remove_entry(key).is_some()
    }

    /// Synchronize a single key's authoritative [`EntryRecord`] (or tombstone
    /// deletion when `None`) while preserving `type_counts` and `logical_bytes`
    /// invariants. Used by leaderless replica LWW entry sync and read repair.
    pub fn sync_entry_record(
        &mut self,
        as_of_ts_ms: u64,
        key: Vec<u8>,
        record: Option<EntryRecord>,
    ) {
        self.logical_clock_ms = self.logical_clock_ms.max(as_of_ts_ms);
        self.remove_entry(&key);
        if let Some(rec) = record {
            if !rec.is_expired(self.logical_clock_ms) {
                let added_bytes = rec.logical_bytes(&key);
                self.type_counts.inc(rec.value.value_type());
                self.logical_bytes = self.logical_bytes.saturating_add(added_bytes);
                self.entries.insert(key, rec);
            }
        }
    }

    pub fn apply_expire_batch(&mut self, as_of_ts_ms: u64, keys: &[Vec<u8>]) -> u64 {
        self.logical_clock_ms = self.logical_clock_ms.max(as_of_ts_ms);
        let mut expired: u64 = 0;
        for key in keys {
            if self
                .entries
                .get(key)
                .is_some_and(|record| record.is_expired(self.logical_clock_ms))
            {
                self.remove_entry(key);
                self.counters
                    .active_expirations
                    .fetch_add(1, Ordering::Relaxed);
                expired += 1;
            }
        }
        expired
    }

    pub fn read(&self, op: &DataCommand) -> Result<DataResponse, DataError> {
        self.read_at(self.logical_clock_ms, op)
    }

    pub fn read_at(&self, as_of_ts_ms: u64, op: &DataCommand) -> Result<DataResponse, DataError> {
        if !op.is_read_only() {
            return Err(DataError::InvalidArgument(
                "read_at only accepts read-only DataCommand variants".into(),
            ));
        }
        if op.key().len() > self.limits.max_key_bytes {
            self.counters
                .limit_exceeded_errors
                .fetch_add(1, Ordering::Relaxed);
            return Err(DataError::LimitExceeded(format!(
                "key length {} exceeds max_key_bytes {}",
                op.key().len(),
                self.limits.max_key_bytes
            )));
        }

        let live = self
            .entries
            .get(op.key())
            .filter(|record| !record.is_expired(as_of_ts_ms));

        match op {
            DataCommand::Get { .. } => match live {
                None => Ok(DataResponse::OptBytes(None)),
                Some(rec) => match &rec.value {
                    DataValue::Bytes(v) => Ok(DataResponse::OptBytes(Some(v.clone()))),
                    _ => Err(self.record_wrong_type()),
                },
            },
            DataCommand::GetWithMeta { .. } => match live {
                None => Ok(DataResponse::BytesWithMeta(None)),
                Some(rec) => match &rec.value {
                    DataValue::Bytes(v) => Ok(DataResponse::BytesWithMeta(Some(BytesMetaView {
                        value: v.clone(),
                        version: rec.version,
                        expires_at_ms: rec.expires_at_ms,
                    }))),
                    _ => Err(self.record_wrong_type()),
                },
            },
            DataCommand::Inspect { .. } => Ok(DataResponse::Entry(live.cloned())),
            DataCommand::StrLen { .. } => match live {
                None => Ok(DataResponse::Uint(0)),
                Some(rec) => match &rec.value {
                    DataValue::Bytes(v) => Ok(DataResponse::Uint(v.len() as u64)),
                    _ => Err(self.record_wrong_type()),
                },
            },
            DataCommand::Exists { .. } => Ok(DataResponse::Bool(live.is_some())),
            DataCommand::Type { .. } => {
                Ok(DataResponse::OptType(live.map(|r| r.value.value_type())))
            }
            DataCommand::GetInt { .. } => match live {
                None => Ok(DataResponse::OptInt(None)),
                Some(rec) => match &rec.value {
                    DataValue::Int64(n) => Ok(DataResponse::OptInt(Some(*n))),
                    _ => Err(self.record_wrong_type()),
                },
            },
            DataCommand::HGet { field, .. } => match live {
                None => Ok(DataResponse::OptBytes(None)),
                Some(rec) => match &rec.value {
                    DataValue::Hash(m) => Ok(DataResponse::OptBytes(m.get(field).cloned())),
                    _ => Err(self.record_wrong_type()),
                },
            },
            DataCommand::HmGet { fields, .. } => {
                if fields.len() > self.limits.max_command_elements {
                    return Err(self.record_limit_exceeded(format!(
                        "hmget field count {} exceeds max_command_elements {}",
                        fields.len(),
                        self.limits.max_command_elements
                    )));
                }
                match live {
                    None => Ok(DataResponse::OptBytesList(vec![None; fields.len()])),
                    Some(rec) => match &rec.value {
                        DataValue::Hash(m) => Ok(DataResponse::OptBytesList(
                            fields.iter().map(|f| m.get(f).cloned()).collect(),
                        )),
                        _ => Err(self.record_wrong_type()),
                    },
                }
            }
            DataCommand::HGetAll { .. } => match live {
                None => Ok(DataResponse::FieldValues(Vec::new())),
                Some(rec) => match &rec.value {
                    DataValue::Hash(m) => Ok(DataResponse::FieldValues(
                        m.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
                    )),
                    _ => Err(self.record_wrong_type()),
                },
            },
            DataCommand::HLen { .. } => match live {
                None => Ok(DataResponse::Uint(0)),
                Some(rec) => match &rec.value {
                    DataValue::Hash(m) => Ok(DataResponse::Uint(m.len() as u64)),
                    _ => Err(self.record_wrong_type()),
                },
            },
            DataCommand::HExists { field, .. } => match live {
                None => Ok(DataResponse::Bool(false)),
                Some(rec) => match &rec.value {
                    DataValue::Hash(m) => Ok(DataResponse::Bool(m.contains_key(field))),
                    _ => Err(self.record_wrong_type()),
                },
            },
            DataCommand::LIndex { index, .. } => match live {
                None => Ok(DataResponse::OptBytes(None)),
                Some(rec) => match &rec.value {
                    DataValue::List(l) => Ok(DataResponse::OptBytes(
                        normalize_index(l.len(), *index).and_then(|i| l.get(i).cloned()),
                    )),
                    _ => Err(self.record_wrong_type()),
                },
            },
            DataCommand::LRange { start, stop, .. } => match live {
                None => Ok(DataResponse::BytesList(Vec::new())),
                Some(rec) => match &rec.value {
                    DataValue::List(l) => {
                        let Some((lo, hi)) = normalize_range(l.len(), *start, *stop) else {
                            return Ok(DataResponse::BytesList(Vec::new()));
                        };
                        Ok(DataResponse::BytesList(l.range(lo..=hi).cloned().collect()))
                    }
                    _ => Err(self.record_wrong_type()),
                },
            },
            DataCommand::LLen { .. } => match live {
                None => Ok(DataResponse::Uint(0)),
                Some(rec) => match &rec.value {
                    DataValue::List(l) => Ok(DataResponse::Uint(l.len() as u64)),
                    _ => Err(self.record_wrong_type()),
                },
            },
            DataCommand::SIsMember { member, .. } => match live {
                None => Ok(DataResponse::Bool(false)),
                Some(rec) => match &rec.value {
                    DataValue::Set(s) => Ok(DataResponse::Bool(s.contains(member))),
                    _ => Err(self.record_wrong_type()),
                },
            },
            DataCommand::SMembers { .. } => match live {
                None => Ok(DataResponse::BytesList(Vec::new())),
                Some(rec) => match &rec.value {
                    DataValue::Set(s) => Ok(DataResponse::BytesList(s.iter().cloned().collect())),
                    _ => Err(self.record_wrong_type()),
                },
            },
            DataCommand::SCard { .. } => match live {
                None => Ok(DataResponse::Uint(0)),
                Some(rec) => match &rec.value {
                    DataValue::Set(s) => Ok(DataResponse::Uint(s.len() as u64)),
                    _ => Err(self.record_wrong_type()),
                },
            },
            DataCommand::ZScore { member, .. } => match live {
                None => Ok(DataResponse::OptScore(None)),
                Some(rec) => match &rec.value {
                    DataValue::ZSet(z) => Ok(DataResponse::OptScore(z.score(member))),
                    _ => Err(self.record_wrong_type()),
                },
            },
            DataCommand::ZRank { member, .. } => match live {
                None => Ok(DataResponse::OptUint(None)),
                Some(rec) => match &rec.value {
                    DataValue::ZSet(z) => Ok(DataResponse::OptUint(z.rank(member))),
                    _ => Err(self.record_wrong_type()),
                },
            },
            DataCommand::ZRevRank { member, .. } => match live {
                None => Ok(DataResponse::OptUint(None)),
                Some(rec) => match &rec.value {
                    DataValue::ZSet(z) => Ok(DataResponse::OptUint(z.rev_rank(member))),
                    _ => Err(self.record_wrong_type()),
                },
            },
            DataCommand::ZRange { start, stop, .. } => match live {
                None => Ok(DataResponse::ScoredMembers(Vec::new())),
                Some(rec) => match &rec.value {
                    DataValue::ZSet(z) => Ok(DataResponse::ScoredMembers(z.range(*start, *stop))),
                    _ => Err(self.record_wrong_type()),
                },
            },
            DataCommand::ZRevRange { start, stop, .. } => match live {
                None => Ok(DataResponse::ScoredMembers(Vec::new())),
                Some(rec) => match &rec.value {
                    DataValue::ZSet(z) => {
                        Ok(DataResponse::ScoredMembers(z.rev_range(*start, *stop)))
                    }
                    _ => Err(self.record_wrong_type()),
                },
            },
            DataCommand::ZRangeByScore {
                min,
                max,
                offset,
                count,
                ..
            } => {
                let min = min.normalize_finite()?;
                let max = max.normalize_finite()?;
                match live {
                    None => Ok(DataResponse::ScoredMembers(Vec::new())),
                    Some(rec) => match &rec.value {
                        DataValue::ZSet(z) => Ok(DataResponse::ScoredMembers(
                            z.range_by_score(min, max, *offset, *count),
                        )),
                        _ => Err(self.record_wrong_type()),
                    },
                }
            }
            DataCommand::ZRevRangeByScore {
                max,
                min,
                offset,
                count,
                ..
            } => {
                let min = min.normalize_finite()?;
                let max = max.normalize_finite()?;
                match live {
                    None => Ok(DataResponse::ScoredMembers(Vec::new())),
                    Some(rec) => match &rec.value {
                        DataValue::ZSet(z) => Ok(DataResponse::ScoredMembers(
                            z.rev_range_by_score(max, min, *offset, *count),
                        )),
                        _ => Err(self.record_wrong_type()),
                    },
                }
            }
            DataCommand::ZCard { .. } => match live {
                None => Ok(DataResponse::Uint(0)),
                Some(rec) => match &rec.value {
                    DataValue::ZSet(z) => Ok(DataResponse::Uint(z.len() as u64)),
                    _ => Err(self.record_wrong_type()),
                },
            },
            DataCommand::Ttl { .. } => match live {
                None => Ok(DataResponse::Int(-2)),
                Some(rec) => Ok(DataResponse::Int(match rec.expires_at_ms {
                    None => -1,
                    Some(exp) => {
                        (exp.saturating_sub(as_of_ts_ms) / 1000).min(i64::MAX as u64) as i64
                    }
                })),
            },
            DataCommand::PTtl { .. } => match live {
                None => Ok(DataResponse::Int(-2)),
                Some(rec) => Ok(DataResponse::Int(match rec.expires_at_ms {
                    None => -1,
                    Some(exp) => exp.saturating_sub(as_of_ts_ms).min(i64::MAX as u64) as i64,
                })),
            },
            _ => unreachable!("is_read_only() guarded above"),
        }
    }

    pub fn apply_command(
        &mut self,
        command_ts_ms: u64,
        token: Option<IdempotencyToken>,
        op: DataCommand,
    ) -> Result<DataResponse, DataError> {
        let dedup_ctx = if let Some(tok) = token {
            let cmd_hash = op.command_hash();
            match self.dedup.lookup(tok, cmd_hash) {
                DedupLookup::Hit(outcome) => {
                    self.counters.dedup_hits.fetch_add(1, Ordering::Relaxed);
                    return outcome;
                }
                DedupLookup::Conflict => {
                    self.counters
                        .dedup_conflicts
                        .fetch_add(1, Ordering::Relaxed);
                    return Err(DataError::IdempotencyConflict);
                }
                DedupLookup::WindowExpired => {
                    self.counters
                        .dedup_window_expired
                        .fetch_add(1, Ordering::Relaxed);
                    return Err(DataError::IdempotencyWindowExpired);
                }
                DedupLookup::Miss => Some((tok, cmd_hash)),
            }
        } else {
            None
        };

        self.logical_clock_ms = self.logical_clock_ms.max(command_ts_ms);
        let outcome = self.execute_command_inner(op);
        if let Some((tok, cmd_hash)) = dedup_ctx {
            let evictions = self
                .dedup
                .record(tok, cmd_hash, outcome.clone(), &self.limits);
            if evictions > 0 {
                self.counters
                    .dedup_evictions
                    .fetch_add(evictions, Ordering::Relaxed);
            }
        }
        outcome
    }

    fn execute_command_inner(&mut self, op: DataCommand) -> Result<DataResponse, DataError> {
        if op.key().len() > self.limits.max_key_bytes {
            return Err(self.record_limit_exceeded(format!(
                "key length {} exceeds max_key_bytes {}",
                op.key().len(),
                self.limits.max_key_bytes
            )));
        }

        if op.is_read_only() {
            self.purge_if_expired(op.key());
            return self.read_at(self.logical_clock_ms, &op);
        }

        self.purge_if_expired(op.key());

        match op {
            DataCommand::Set {
                key,
                value,
                condition,
                ttl,
                return_prev,
            } => self.apply_set(key, value, condition, ttl, return_prev),
            DataCommand::GetSet { key, value } => self.apply_get_set(key, value),
            DataCommand::Append { key, suffix } => self.apply_append(key, suffix),
            DataCommand::Del {
                key,
                condition,
                return_prev,
            } => self.apply_del(key, condition, return_prev),
            DataCommand::Incr { key } => self.apply_counter(key, |v| v.checked_add(1)),
            DataCommand::Decr { key } => self.apply_counter(key, |v| v.checked_sub(1)),
            DataCommand::IncrBy { key, delta } => self.apply_counter(key, |v| v.checked_add(delta)),
            DataCommand::DecrBy { key, delta } => self.apply_counter(key, |v| v.checked_sub(delta)),
            DataCommand::HSet { key, entries } => self.apply_hset(key, entries),
            DataCommand::HDel { key, fields } => self.apply_hdel(&key, &fields),
            DataCommand::HIncrBy { key, field, delta } => self.apply_hincrby(key, field, delta),
            DataCommand::LPush { key, values } => self.apply_list_push(key, values, true),
            DataCommand::RPush { key, values } => self.apply_list_push(key, values, false),
            DataCommand::LPop { key, count } => self.apply_list_pop(&key, count, true),
            DataCommand::RPop { key, count } => self.apply_list_pop(&key, count, false),
            DataCommand::SAdd { key, members } => self.apply_sadd(key, members),
            DataCommand::SRem { key, members } => self.apply_srem(&key, &members),
            DataCommand::ZAdd {
                key,
                options,
                items,
            } => self.apply_zadd(key, options, items),
            DataCommand::ZIncrBy { key, delta, member } => self.apply_zincrby(key, delta, member),
            DataCommand::ZRem { key, members } => self.apply_zrem(&key, &members),
            DataCommand::Expire { key, seconds } => {
                let outcome = if seconds <= 0 {
                    self.remove_entry(&key).is_some()
                } else {
                    let target = self
                        .logical_clock_ms
                        .saturating_add((seconds as u64).saturating_mul(1000));
                    self.set_expiration(&key, Some(target))
                };
                Ok(DataResponse::Bool(outcome))
            }
            DataCommand::PExpire { key, milliseconds } => {
                let outcome = if milliseconds <= 0 {
                    self.remove_entry(&key).is_some()
                } else {
                    let target = self.logical_clock_ms.saturating_add(milliseconds as u64);
                    self.set_expiration(&key, Some(target))
                };
                Ok(DataResponse::Bool(outcome))
            }
            DataCommand::ExpireAt { key, unix_seconds } => {
                let outcome = if unix_seconds <= 0 {
                    self.remove_entry(&key).is_some()
                } else {
                    let target = (unix_seconds as u64).saturating_mul(1000);
                    if target <= self.logical_clock_ms {
                        self.remove_entry(&key).is_some()
                    } else {
                        self.set_expiration(&key, Some(target))
                    }
                };
                Ok(DataResponse::Bool(outcome))
            }
            DataCommand::PExpireAt { key, unix_ms } => {
                let outcome = if unix_ms <= 0 || (unix_ms as u64) <= self.logical_clock_ms {
                    self.remove_entry(&key).is_some()
                } else {
                    self.set_expiration(&key, Some(unix_ms as u64))
                };
                Ok(DataResponse::Bool(outcome))
            }
            DataCommand::Persist { key } => {
                let cleared = if let Some(rec) = self.entries.get_mut(&key) {
                    if rec.expires_at_ms.take().is_some() {
                        rec.version += 1;
                        true
                    } else {
                        false
                    }
                } else {
                    false
                };
                Ok(DataResponse::Bool(cleared))
            }
            _ => unreachable!("all read-only commands handled before match"),
        }
    }

    fn apply_set(
        &mut self,
        key: Vec<u8>,
        value: Vec<u8>,
        condition: SetCondition,
        ttl: TtlSpec,
        return_prev: bool,
    ) -> Result<DataResponse, DataError> {
        if value.len() > self.limits.max_value_bytes {
            return Err(self.record_limit_exceeded(format!(
                "value length {} exceeds max_value_bytes {}",
                value.len(),
                self.limits.max_value_bytes
            )));
        }

        let is_conditional = !matches!(condition, SetCondition::Always);
        if is_conditional {
            self.counters.cas_attempts.fetch_add(1, Ordering::Relaxed);
        }

        let matched = {
            let existing = self.entries.get(&key);
            match &condition {
                SetCondition::Always => true,
                SetCondition::IfAbsent => existing.is_none(),
                SetCondition::IfPresent => existing.is_some(),
                SetCondition::IfVersion(expected_ver) => {
                    existing.is_some_and(|e| e.version == *expected_ver)
                }
                SetCondition::IfValueEq(expected_bytes) => {
                    existing.is_some_and(|e| match &e.value {
                        DataValue::Bytes(cur) => cur == expected_bytes,
                        _ => false,
                    })
                }
            }
        };

        if !matched {
            if is_conditional {
                self.counters.cas_rejected.fetch_add(1, Ordering::Relaxed);
            }
            let existing = self.entries.get(&key);
            let prev_value = if return_prev {
                existing.map(|e| e.value.clone())
            } else {
                None
            };
            let version = existing.map_or(0, |e| e.version);
            return Ok(DataResponse::Mutation(MutationResult {
                applied: false,
                version,
                prev_value,
            }));
        }

        if is_conditional {
            self.counters.cas_succeeded.fetch_add(1, Ordering::Relaxed);
        }

        let existing_exp = self.entries.get(&key).and_then(|e| e.expires_at_ms);
        let resolved_ttl = match ttl {
            TtlSpec::Keep => Some(existing_exp),
            TtlSpec::Clear => Some(None),
            TtlSpec::RelativeMs(0) => None,
            TtlSpec::RelativeMs(ms) => Some(Some(self.logical_clock_ms.saturating_add(ms))),
            TtlSpec::AbsoluteMs(ts) => {
                if ts <= self.logical_clock_ms {
                    None
                } else {
                    Some(Some(ts))
                }
            }
        };

        let Some(new_exp) = resolved_ttl else {
            let removed = self.remove_entry(&key);
            let prev_value = if return_prev {
                removed.map(|e| e.value)
            } else {
                None
            };
            return Ok(DataResponse::Mutation(MutationResult {
                applied: true,
                version: 0,
                prev_value,
            }));
        };

        let new_val_len = value.len() as u64;
        if let Some(existing) = self.entries.get_mut(&key) {
            let prev_value = if return_prev {
                Some(existing.value.clone())
            } else {
                None
            };
            let old_ty = existing.value.value_type();
            let old_val_len = existing.value.payload_bytes();
            existing.value = DataValue::Bytes(value);
            existing.version += 1;
            let version = existing.version;
            existing.expires_at_ms = new_exp;
            self.type_counts.dec(old_ty);
            self.type_counts.inc(ValueType::Bytes);
            self.apply_bytes_delta((new_val_len as i128) - (old_val_len as i128));
            Ok(DataResponse::Mutation(MutationResult {
                applied: true,
                version,
                prev_value,
            }))
        } else {
            let key_len = key.len() as u64;
            self.type_counts.inc(ValueType::Bytes);
            self.apply_bytes_delta((key_len as i128) + (new_val_len as i128));
            self.entries.insert(
                key,
                EntryRecord {
                    value: DataValue::Bytes(value),
                    version: 1,
                    expires_at_ms: new_exp,
                },
            );
            Ok(DataResponse::Mutation(MutationResult {
                applied: true,
                version: 1,
                prev_value: None,
            }))
        }
    }

    fn apply_get_set(&mut self, key: Vec<u8>, value: Vec<u8>) -> Result<DataResponse, DataError> {
        if value.len() > self.limits.max_value_bytes {
            return Err(self.record_limit_exceeded(format!(
                "value length {} exceeds max_value_bytes {}",
                value.len(),
                self.limits.max_value_bytes
            )));
        }
        let new_val_len = value.len() as u64;
        if let Some(existing) = self.entries.get_mut(&key) {
            let old_ty = existing.value.value_type();
            let old_val_len = existing.value.payload_bytes();
            let prev = std::mem::replace(&mut existing.value, DataValue::Bytes(value));
            existing.version += 1;
            existing.expires_at_ms = None;
            self.type_counts.dec(old_ty);
            self.type_counts.inc(ValueType::Bytes);
            self.apply_bytes_delta((new_val_len as i128) - (old_val_len as i128));
            Ok(DataResponse::PrevValue(Some(prev)))
        } else {
            let key_len = key.len() as u64;
            self.type_counts.inc(ValueType::Bytes);
            self.apply_bytes_delta((key_len as i128) + (new_val_len as i128));
            self.entries.insert(
                key,
                EntryRecord {
                    value: DataValue::Bytes(value),
                    version: 1,
                    expires_at_ms: None,
                },
            );
            Ok(DataResponse::PrevValue(None))
        }
    }

    fn apply_append(&mut self, key: Vec<u8>, suffix: Vec<u8>) -> Result<DataResponse, DataError> {
        if suffix.len() > self.limits.max_value_bytes {
            return Err(self.record_limit_exceeded(format!(
                "append suffix length {} exceeds max_value_bytes {}",
                suffix.len(),
                self.limits.max_value_bytes
            )));
        }
        if let Some(existing) = self.entries.get_mut(&key) {
            match &mut existing.value {
                DataValue::Bytes(buf) => {
                    let new_len = buf.len().saturating_add(suffix.len());
                    if new_len > self.limits.max_value_bytes {
                        return Err(self.record_limit_exceeded(format!(
                            "appended value length {} exceeds max_value_bytes {}",
                            new_len, self.limits.max_value_bytes
                        )));
                    }
                    let added = suffix.len() as u64;
                    if !suffix.is_empty() {
                        buf.extend_from_slice(&suffix);
                        existing.version += 1;
                    }
                    let final_len = buf.len() as u64;
                    self.apply_bytes_delta(added as i128);
                    Ok(DataResponse::Uint(final_len))
                }
                _ => Err(self.record_wrong_type()),
            }
        } else {
            let key_len = key.len() as u64;
            let val_len = suffix.len() as u64;
            self.type_counts.inc(ValueType::Bytes);
            self.apply_bytes_delta((key_len as i128) + (val_len as i128));
            self.entries.insert(
                key,
                EntryRecord {
                    value: DataValue::Bytes(suffix),
                    version: 1,
                    expires_at_ms: None,
                },
            );
            Ok(DataResponse::Uint(val_len))
        }
    }

    fn apply_del(
        &mut self,
        key: Vec<u8>,
        condition: DeleteCondition,
        return_prev: bool,
    ) -> Result<DataResponse, DataError> {
        let is_conditional = !matches!(condition, DeleteCondition::Always);
        if is_conditional {
            self.counters.cas_attempts.fetch_add(1, Ordering::Relaxed);
        }

        let matched = {
            let existing = self.entries.get(&key);
            match &condition {
                DeleteCondition::Always => existing.is_some(),
                DeleteCondition::IfVersion(expected_ver) => {
                    existing.is_some_and(|e| e.version == *expected_ver)
                }
                DeleteCondition::IfValueEq(expected_bytes) => {
                    existing.is_some_and(|e| match &e.value {
                        DataValue::Bytes(cur) => cur == expected_bytes,
                        _ => false,
                    })
                }
            }
        };

        if !matched {
            if is_conditional {
                self.counters.cas_rejected.fetch_add(1, Ordering::Relaxed);
            }
            let existing = self.entries.get(&key);
            let prev_value = if return_prev {
                existing.map(|e| e.value.clone())
            } else {
                None
            };
            let version = existing.map_or(0, |e| e.version);
            return Ok(DataResponse::Mutation(MutationResult {
                applied: false,
                version,
                prev_value,
            }));
        }

        if is_conditional {
            self.counters.cas_succeeded.fetch_add(1, Ordering::Relaxed);
        }
        let removed = self.remove_entry(&key);
        let prev_value = if return_prev {
            removed.map(|e| e.value)
        } else {
            None
        };
        Ok(DataResponse::Mutation(MutationResult {
            applied: true,
            version: 0,
            prev_value,
        }))
    }

    fn apply_counter<F>(&mut self, key: Vec<u8>, op: F) -> Result<DataResponse, DataError>
    where
        F: FnOnce(i64) -> Option<i64>,
    {
        if let Some(existing) = self.entries.get(&key) {
            match &existing.value {
                DataValue::Int64(cur) => {
                    let Some(next) = op(*cur) else {
                        self.counters
                            .overflow_errors
                            .fetch_add(1, Ordering::Relaxed);
                        return Err(DataError::IntegerOverflow);
                    };
                    let rec = self.entries.get_mut(&key).expect("entry checked above");
                    rec.value = DataValue::Int64(next);
                    rec.version += 1;
                    Ok(DataResponse::Int(next))
                }
                DataValue::Bytes(raw) => {
                    let Some(parsed) = parse_strict_i64(raw) else {
                        return Err(self.record_wrong_type());
                    };
                    let Some(next) = op(parsed) else {
                        self.counters
                            .overflow_errors
                            .fetch_add(1, Ordering::Relaxed);
                        return Err(DataError::IntegerOverflow);
                    };
                    let old_len = raw.len() as i128;
                    let rec = self.entries.get_mut(&key).expect("entry checked above");
                    rec.value = DataValue::Int64(next);
                    rec.version += 1;
                    self.type_counts.dec(ValueType::Bytes);
                    self.type_counts.inc(ValueType::Int64);
                    self.apply_bytes_delta(8 - old_len);
                    Ok(DataResponse::Int(next))
                }
                _ => Err(self.record_wrong_type()),
            }
        } else {
            let Some(next) = op(0) else {
                self.counters
                    .overflow_errors
                    .fetch_add(1, Ordering::Relaxed);
                return Err(DataError::IntegerOverflow);
            };
            let key_len = key.len() as i128;
            self.type_counts.inc(ValueType::Int64);
            self.apply_bytes_delta(key_len + 8);
            self.entries.insert(
                key,
                EntryRecord {
                    value: DataValue::Int64(next),
                    version: 1,
                    expires_at_ms: None,
                },
            );
            Ok(DataResponse::Int(next))
        }
    }

    fn apply_hset(
        &mut self,
        key: Vec<u8>,
        entries: Vec<(Vec<u8>, Vec<u8>)>,
    ) -> Result<DataResponse, DataError> {
        if entries.is_empty() {
            return Err(DataError::InvalidArgument(
                "HSET requires at least one field-value pair".into(),
            ));
        }
        if entries.len() > self.limits.max_command_elements {
            return Err(self.record_limit_exceeded(format!(
                "HSET element count {} exceeds max_command_elements {}",
                entries.len(),
                self.limits.max_command_elements
            )));
        }
        for (field, val) in &entries {
            if field.len() > self.limits.max_value_bytes || val.len() > self.limits.max_value_bytes
            {
                return Err(self
                    .record_limit_exceeded("HSET field or value exceeds max_value_bytes".into()));
            }
        }

        if let Some(existing) = self.entries.get(&key) {
            let DataValue::Hash(map) = &existing.value else {
                return Err(self.record_wrong_type());
            };
            let mut new_distinct = BTreeSet::new();
            for (field, _) in &entries {
                if !map.contains_key(field) {
                    new_distinct.insert(field.as_slice());
                }
            }
            if map.len().saturating_add(new_distinct.len()) > self.limits.max_collection_elements {
                return Err(
                    self.record_limit_exceeded("hash would exceed max_collection_elements".into())
                );
            }

            let rec = self.entries.get_mut(&key).expect("entry checked above");
            let DataValue::Hash(map) = &mut rec.value else {
                unreachable!()
            };
            let mut inserted: u64 = 0;
            let mut mutated = false;
            let mut bytes_delta: i128 = 0;
            for (field, val) in entries {
                match map.get_mut(&field) {
                    Some(prev) => {
                        if *prev != val {
                            bytes_delta += (val.len() as i128) - (prev.len() as i128);
                            *prev = val;
                            mutated = true;
                        }
                    }
                    None => {
                        bytes_delta += (field.len() as i128) + (val.len() as i128);
                        map.insert(field, val);
                        inserted += 1;
                        mutated = true;
                    }
                }
            }
            if mutated {
                rec.version += 1;
            }
            self.apply_bytes_delta(bytes_delta);
            Ok(DataResponse::Uint(inserted))
        } else {
            let mut new_distinct = BTreeSet::new();
            for (field, _) in &entries {
                new_distinct.insert(field.as_slice());
            }
            if new_distinct.len() > self.limits.max_collection_elements {
                return Err(
                    self.record_limit_exceeded("hash would exceed max_collection_elements".into())
                );
            }

            let mut map: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
            let mut inserted: u64 = 0;
            let mut map_bytes: u64 = 0;
            for (field, val) in entries {
                match map.get_mut(&field) {
                    Some(prev) => {
                        map_bytes = map_bytes
                            .saturating_sub(prev.len() as u64)
                            .saturating_add(val.len() as u64);
                        *prev = val;
                    }
                    None => {
                        map_bytes = map_bytes
                            .saturating_add(field.len() as u64)
                            .saturating_add(val.len() as u64);
                        map.insert(field, val);
                        inserted += 1;
                    }
                }
            }
            let key_len = key.len() as i128;
            self.type_counts.inc(ValueType::Hash);
            self.apply_bytes_delta(key_len + (map_bytes as i128));
            self.entries.insert(
                key,
                EntryRecord {
                    value: DataValue::Hash(map),
                    version: 1,
                    expires_at_ms: None,
                },
            );
            Ok(DataResponse::Uint(inserted))
        }
    }

    fn apply_hdel(&mut self, key: &[u8], fields: &[Vec<u8>]) -> Result<DataResponse, DataError> {
        if fields.is_empty() {
            return Err(DataError::InvalidArgument(
                "HDEL requires at least one field".into(),
            ));
        }
        if fields.len() > self.limits.max_command_elements {
            return Err(self.record_limit_exceeded(format!(
                "HDEL field count {} exceeds max_command_elements {}",
                fields.len(),
                self.limits.max_command_elements
            )));
        }
        let Some(existing) = self.entries.get_mut(key) else {
            return Ok(DataResponse::Uint(0));
        };
        let DataValue::Hash(map) = &mut existing.value else {
            return Err(self.record_wrong_type());
        };
        let mut removed: u64 = 0;
        let mut bytes_delta: i128 = 0;
        for field in fields {
            if let Some(old_val) = map.remove(field) {
                bytes_delta -= (field.len() as i128) + (old_val.len() as i128);
                removed += 1;
            }
        }
        let empty_now = map.is_empty();
        if empty_now {
            self.apply_bytes_delta(bytes_delta);
            self.remove_entry(key);
        } else {
            if removed > 0 {
                existing.version += 1;
            }
            self.apply_bytes_delta(bytes_delta);
        }
        Ok(DataResponse::Uint(removed))
    }

    fn apply_hincrby(
        &mut self,
        key: Vec<u8>,
        field: Vec<u8>,
        delta: i64,
    ) -> Result<DataResponse, DataError> {
        if field.len() > self.limits.max_value_bytes {
            return Err(self.record_limit_exceeded("HINCRBY field exceeds max_value_bytes".into()));
        }
        if let Some(existing) = self.entries.get(&key) {
            let DataValue::Hash(map) = &existing.value else {
                return Err(self.record_wrong_type());
            };
            let current = match map.get(&field) {
                Some(raw) => parse_strict_i64(raw).ok_or_else(|| {
                    DataError::InvalidArgument("hash value is not an integer".into())
                })?,
                None => {
                    if map.len().saturating_add(1) > self.limits.max_collection_elements {
                        return Err(self.record_limit_exceeded(
                            "hash would exceed max_collection_elements".into(),
                        ));
                    }
                    0
                }
            };
            let Some(next) = current.checked_add(delta) else {
                self.counters
                    .overflow_errors
                    .fetch_add(1, Ordering::Relaxed);
                return Err(DataError::IntegerOverflow);
            };
            let encoded = next.to_string().into_bytes();
            let rec = self.entries.get_mut(&key).expect("entry checked above");
            let DataValue::Hash(map) = &mut rec.value else {
                unreachable!()
            };
            let bytes_delta: i128 = match map.get_mut(&field) {
                Some(prev) => {
                    let d = (encoded.len() as i128) - (prev.len() as i128);
                    *prev = encoded;
                    d
                }
                None => {
                    let d = (field.len() as i128) + (encoded.len() as i128);
                    map.insert(field, encoded);
                    d
                }
            };
            rec.version += 1;
            self.apply_bytes_delta(bytes_delta);
            Ok(DataResponse::Int(next))
        } else {
            let encoded = delta.to_string().into_bytes();
            let payload_len = (field.len() as i128) + (encoded.len() as i128);
            let mut map = BTreeMap::new();
            map.insert(field, encoded);
            let key_len = key.len() as i128;
            self.type_counts.inc(ValueType::Hash);
            self.apply_bytes_delta(key_len + payload_len);
            self.entries.insert(
                key,
                EntryRecord {
                    value: DataValue::Hash(map),
                    version: 1,
                    expires_at_ms: None,
                },
            );
            Ok(DataResponse::Int(delta))
        }
    }

    fn apply_list_push(
        &mut self,
        key: Vec<u8>,
        values: Vec<Vec<u8>>,
        front: bool,
    ) -> Result<DataResponse, DataError> {
        if values.is_empty() {
            return Err(DataError::InvalidArgument(
                "list push requires at least one element".into(),
            ));
        }
        if values.len() > self.limits.max_command_elements {
            return Err(self.record_limit_exceeded(format!(
                "list push element count {} exceeds max_command_elements {}",
                values.len(),
                self.limits.max_command_elements
            )));
        }
        let mut added_bytes: i128 = 0;
        for val in &values {
            if val.len() > self.limits.max_value_bytes {
                return Err(
                    self.record_limit_exceeded("list element exceeds max_value_bytes".into())
                );
            }
            added_bytes += val.len() as i128;
        }

        if let Some(existing) = self.entries.get(&key) {
            let DataValue::List(list) = &existing.value else {
                return Err(self.record_wrong_type());
            };
            if list.len().saturating_add(values.len()) > self.limits.max_collection_elements {
                return Err(
                    self.record_limit_exceeded("list would exceed max_collection_elements".into())
                );
            }
            let rec = self.entries.get_mut(&key).expect("entry checked above");
            let DataValue::List(list) = &mut rec.value else {
                unreachable!()
            };
            for val in values {
                if front {
                    list.push_front(val);
                } else {
                    list.push_back(val);
                }
            }
            let new_len = list.len() as u64;
            rec.version += 1;
            self.apply_bytes_delta(added_bytes);
            Ok(DataResponse::Uint(new_len))
        } else {
            if values.len() > self.limits.max_collection_elements {
                return Err(
                    self.record_limit_exceeded("list would exceed max_collection_elements".into())
                );
            }
            let mut list = VecDeque::with_capacity(values.len());
            for val in values {
                if front {
                    list.push_front(val);
                } else {
                    list.push_back(val);
                }
            }
            let new_len = list.len() as u64;
            let key_len = key.len() as i128;
            self.type_counts.inc(ValueType::List);
            self.apply_bytes_delta(key_len + added_bytes);
            self.entries.insert(
                key,
                EntryRecord {
                    value: DataValue::List(list),
                    version: 1,
                    expires_at_ms: None,
                },
            );
            Ok(DataResponse::Uint(new_len))
        }
    }

    fn apply_list_pop(
        &mut self,
        key: &[u8],
        count: usize,
        front: bool,
    ) -> Result<DataResponse, DataError> {
        if count == 0 {
            return Err(DataError::InvalidArgument(
                "LPOP/RPOP count must be >= 1".into(),
            ));
        }
        if count > self.limits.max_command_elements {
            return Err(self.record_limit_exceeded(format!(
                "LPOP/RPOP count {} exceeds max_command_elements {}",
                count, self.limits.max_command_elements
            )));
        }
        let Some(existing) = self.entries.get_mut(key) else {
            return Ok(DataResponse::BytesList(Vec::new()));
        };
        let DataValue::List(list) = &mut existing.value else {
            return Err(self.record_wrong_type());
        };
        let actual_count = count.min(list.len());
        let mut popped = Vec::with_capacity(actual_count);
        let mut removed_bytes: i128 = 0;
        for _ in 0..actual_count {
            let item = if front {
                list.pop_front()
            } else {
                list.pop_back()
            };
            if let Some(bytes) = item {
                removed_bytes -= bytes.len() as i128;
                popped.push(bytes);
            }
        }
        let empty_now = list.is_empty();
        if empty_now {
            self.apply_bytes_delta(removed_bytes);
            self.remove_entry(key);
        } else {
            if !popped.is_empty() {
                existing.version += 1;
            }
            self.apply_bytes_delta(removed_bytes);
        }
        Ok(DataResponse::BytesList(popped))
    }

    fn apply_sadd(
        &mut self,
        key: Vec<u8>,
        members: Vec<Vec<u8>>,
    ) -> Result<DataResponse, DataError> {
        if members.is_empty() {
            return Err(DataError::InvalidArgument(
                "SADD requires at least one member".into(),
            ));
        }
        if members.len() > self.limits.max_command_elements {
            return Err(self.record_limit_exceeded(format!(
                "SADD member count {} exceeds max_command_elements {}",
                members.len(),
                self.limits.max_command_elements
            )));
        }
        for m in &members {
            if m.len() > self.limits.max_value_bytes {
                return Err(
                    self.record_limit_exceeded("SADD member exceeds max_value_bytes".into())
                );
            }
        }

        if let Some(existing) = self.entries.get(&key) {
            let DataValue::Set(set) = &existing.value else {
                return Err(self.record_wrong_type());
            };
            let mut new_distinct = BTreeSet::new();
            for m in &members {
                if !set.contains(m) {
                    new_distinct.insert(m.as_slice());
                }
            }
            if set.len().saturating_add(new_distinct.len()) > self.limits.max_collection_elements {
                return Err(
                    self.record_limit_exceeded("set would exceed max_collection_elements".into())
                );
            }
            let rec = self.entries.get_mut(&key).expect("entry checked above");
            let DataValue::Set(set) = &mut rec.value else {
                unreachable!()
            };
            let mut added: u64 = 0;
            let mut bytes_delta: i128 = 0;
            for m in members {
                let m_len = m.len() as i128;
                if set.insert(m) {
                    added += 1;
                    bytes_delta += m_len;
                }
            }
            if added > 0 {
                rec.version += 1;
            }
            self.apply_bytes_delta(bytes_delta);
            Ok(DataResponse::Uint(added))
        } else {
            let mut new_distinct = BTreeSet::new();
            for m in &members {
                new_distinct.insert(m.as_slice());
            }
            if new_distinct.len() > self.limits.max_collection_elements {
                return Err(
                    self.record_limit_exceeded("set would exceed max_collection_elements".into())
                );
            }
            let mut set = BTreeSet::new();
            let mut payload_bytes: i128 = 0;
            for m in members {
                let m_len = m.len() as i128;
                if set.insert(m) {
                    payload_bytes += m_len;
                }
            }
            let added = set.len() as u64;
            let key_len = key.len() as i128;
            self.type_counts.inc(ValueType::Set);
            self.apply_bytes_delta(key_len + payload_bytes);
            self.entries.insert(
                key,
                EntryRecord {
                    value: DataValue::Set(set),
                    version: 1,
                    expires_at_ms: None,
                },
            );
            Ok(DataResponse::Uint(added))
        }
    }

    fn apply_srem(&mut self, key: &[u8], members: &[Vec<u8>]) -> Result<DataResponse, DataError> {
        if members.is_empty() {
            return Err(DataError::InvalidArgument(
                "SREM requires at least one member".into(),
            ));
        }
        if members.len() > self.limits.max_command_elements {
            return Err(self.record_limit_exceeded(format!(
                "SREM member count {} exceeds max_command_elements {}",
                members.len(),
                self.limits.max_command_elements
            )));
        }
        let Some(existing) = self.entries.get_mut(key) else {
            return Ok(DataResponse::Uint(0));
        };
        let DataValue::Set(set) = &mut existing.value else {
            return Err(self.record_wrong_type());
        };
        let mut removed: u64 = 0;
        let mut bytes_delta: i128 = 0;
        for m in members {
            if set.remove(m) {
                removed += 1;
                bytes_delta -= m.len() as i128;
            }
        }
        let empty_now = set.is_empty();
        if empty_now {
            self.apply_bytes_delta(bytes_delta);
            self.remove_entry(key);
        } else {
            if removed > 0 {
                existing.version += 1;
            }
            self.apply_bytes_delta(bytes_delta);
        }
        Ok(DataResponse::Uint(removed))
    }

    fn apply_zadd(
        &mut self,
        key: Vec<u8>,
        options: ZAddOptions,
        items: Vec<(TotalF64, Vec<u8>)>,
    ) -> Result<DataResponse, DataError> {
        options.validate()?;
        if items.is_empty() {
            return Err(DataError::InvalidArgument(
                "ZADD requires at least one score-member item".into(),
            ));
        }
        if items.len() > self.limits.max_command_elements {
            return Err(self.record_limit_exceeded(format!(
                "ZADD item count {} exceeds max_command_elements {}",
                items.len(),
                self.limits.max_command_elements
            )));
        }
        let mut normalized_items = Vec::with_capacity(items.len());
        for (score, member) in items {
            let norm = TotalF64::new(score.get())?;
            if member.len() > self.limits.max_value_bytes {
                return Err(
                    self.record_limit_exceeded("ZADD member exceeds max_value_bytes".into())
                );
            }
            normalized_items.push((norm, member));
        }

        if let Some(existing) = self.entries.get(&key) {
            let DataValue::ZSet(zset) = &existing.value else {
                return Err(self.record_wrong_type());
            };
            if !options.xx {
                let mut new_distinct = BTreeSet::new();
                for (_, m) in &normalized_items {
                    if zset.score(m).is_none() {
                        new_distinct.insert(m.as_slice());
                    }
                }
                if zset.len().saturating_add(new_distinct.len())
                    > self.limits.max_collection_elements
                {
                    return Err(self.record_limit_exceeded(
                        "zset would exceed max_collection_elements".into(),
                    ));
                }
            }

            let rec = self.entries.get_mut(&key).expect("entry checked above");
            let DataValue::ZSet(zset) = &mut rec.value else {
                unreachable!()
            };
            let (report, mutated, bytes_delta) = zset.apply_zadd(options, normalized_items);
            if mutated {
                rec.version += 1;
            }
            self.apply_bytes_delta(bytes_delta);
            Ok(DataResponse::Uint(report))
        } else {
            if options.xx {
                return Ok(DataResponse::Uint(0));
            }
            let mut new_distinct = BTreeSet::new();
            for (_, m) in &normalized_items {
                new_distinct.insert(m.as_slice());
            }
            if new_distinct.len() > self.limits.max_collection_elements {
                return Err(
                    self.record_limit_exceeded("zset would exceed max_collection_elements".into())
                );
            }
            let mut zset = SortedSet::default();
            let (report, _mutated, payload_delta) = zset.apply_zadd(options, normalized_items);
            if !zset.is_empty() {
                let key_len = key.len() as i128;
                self.type_counts.inc(ValueType::ZSet);
                self.apply_bytes_delta(key_len + payload_delta);
                self.entries.insert(
                    key,
                    EntryRecord {
                        value: DataValue::ZSet(zset),
                        version: 1,
                        expires_at_ms: None,
                    },
                );
            }
            Ok(DataResponse::Uint(report))
        }
    }

    fn apply_zincrby(
        &mut self,
        key: Vec<u8>,
        delta: f64,
        member: Vec<u8>,
    ) -> Result<DataResponse, DataError> {
        if !delta.is_finite() {
            return Err(DataError::InvalidArgument(
                "zset increment delta must be finite".into(),
            ));
        }
        if member.len() > self.limits.max_value_bytes {
            return Err(self.record_limit_exceeded("ZINCRBY member exceeds max_value_bytes".into()));
        }

        if let Some(existing) = self.entries.get(&key) {
            let DataValue::ZSet(zset) = &existing.value else {
                return Err(self.record_wrong_type());
            };
            let old_opt = zset.score(&member);
            if old_opt.is_none()
                && zset.len().saturating_add(1) > self.limits.max_collection_elements
            {
                return Err(
                    self.record_limit_exceeded("zset would exceed max_collection_elements".into())
                );
            }
            let base = old_opt.map_or(0.0, TotalF64::get);
            let new_score = TotalF64::new(base + delta)?;
            let rec = self.entries.get_mut(&key).expect("entry checked above");
            let DataValue::ZSet(zset) = &mut rec.value else {
                unreachable!()
            };
            let opts = ZAddOptions::default();
            let (_, _, bytes_delta) = zset.apply_zadd(opts, vec![(new_score, member)]);
            rec.version += 1;
            self.apply_bytes_delta(bytes_delta);
            Ok(DataResponse::Score(new_score))
        } else {
            let new_score = TotalF64::new(0.0 + delta)?;
            let mut zset = SortedSet::default();
            let (_, _, payload_delta) =
                zset.apply_zadd(ZAddOptions::default(), vec![(new_score, member)]);
            let key_len = key.len() as i128;
            self.type_counts.inc(ValueType::ZSet);
            self.apply_bytes_delta(key_len + payload_delta);
            self.entries.insert(
                key,
                EntryRecord {
                    value: DataValue::ZSet(zset),
                    version: 1,
                    expires_at_ms: None,
                },
            );
            Ok(DataResponse::Score(new_score))
        }
    }

    fn apply_zrem(&mut self, key: &[u8], members: &[Vec<u8>]) -> Result<DataResponse, DataError> {
        if members.is_empty() {
            return Err(DataError::InvalidArgument(
                "ZREM requires at least one member".into(),
            ));
        }
        if members.len() > self.limits.max_command_elements {
            return Err(self.record_limit_exceeded(format!(
                "ZREM member count {} exceeds max_command_elements {}",
                members.len(),
                self.limits.max_command_elements
            )));
        }
        let Some(existing) = self.entries.get_mut(key) else {
            return Ok(DataResponse::Uint(0));
        };
        let DataValue::ZSet(zset) = &mut existing.value else {
            return Err(self.record_wrong_type());
        };
        let (removed, bytes_delta) = zset.remove_members(members);
        let empty_now = zset.is_empty();
        if empty_now {
            self.apply_bytes_delta(bytes_delta);
            self.remove_entry(key);
        } else {
            if removed > 0 {
                existing.version += 1;
            }
            self.apply_bytes_delta(bytes_delta);
        }
        Ok(DataResponse::Uint(removed))
    }

    fn set_expiration(&mut self, key: &[u8], expires_at_ms: Option<u64>) -> bool {
        if let Some(record) = self.entries.get_mut(key) {
            record.expires_at_ms = expires_at_ms;
            record.version += 1;
            true
        } else {
            false
        }
    }

    fn purge_if_expired(&mut self, key: &[u8]) {
        if self
            .entries
            .get(key)
            .is_some_and(|record| record.is_expired(self.logical_clock_ms))
        {
            self.remove_entry(key);
            self.counters
                .lazy_expirations
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    fn remove_entry(&mut self, key: &[u8]) -> Option<EntryRecord> {
        let removed = self.entries.remove(key)?;
        self.type_counts.dec(removed.value.value_type());
        let entry_bytes = removed.logical_bytes(key) as i128;
        self.apply_bytes_delta(-entry_bytes);
        Some(removed)
    }

    fn apply_bytes_delta(&mut self, delta: i128) {
        if delta >= 0 {
            self.logical_bytes = self.logical_bytes.saturating_add(delta as u64);
        } else {
            self.logical_bytes = self.logical_bytes.saturating_sub((-delta) as u64);
        }
    }

    fn record_wrong_type(&self) -> DataError {
        self.counters
            .wrong_type_errors
            .fetch_add(1, Ordering::Relaxed);
        DataError::WrongType
    }

    fn record_limit_exceeded(&self, msg: String) -> DataError {
        self.counters
            .limit_exceeded_errors
            .fetch_add(1, Ordering::Relaxed);
        DataError::LimitExceeded(msg)
    }
}

fn parse_strict_i64(bytes: &[u8]) -> Option<i64> {
    if bytes.is_empty() || bytes.starts_with(b"+") {
        return None;
    }
    if bytes.first().is_some_and(|b| b.is_ascii_whitespace())
        || bytes.last().is_some_and(|b| b.is_ascii_whitespace())
    {
        return None;
    }
    let s = std::str::from_utf8(bytes).ok()?;
    s.parse::<i64>().ok()
}

fn normalize_index(len: usize, index: i64) -> Option<usize> {
    let len_i = len as i128;
    let idx = if index < 0 {
        len_i + (index as i128)
    } else {
        index as i128
    };
    if idx < 0 || idx >= len_i {
        None
    } else {
        Some(idx as usize)
    }
}

fn normalize_range(len: usize, start: i64, stop: i64) -> Option<(usize, usize)> {
    if len == 0 {
        return None;
    }
    let len_i = len as i128;
    let mut s = if start < 0 {
        len_i + (start as i128)
    } else {
        start as i128
    };
    let mut e = if stop < 0 {
        len_i + (stop as i128)
    } else {
        stop as i128
    };
    if s < 0 {
        s = 0;
    }
    if e >= len_i {
        e = len_i - 1;
    }
    if s > e || s >= len_i || e < 0 {
        return None;
    }
    Some((s as usize, e as usize))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    fn recompute_logical_bytes(data: &ShardData) -> u64 {
        data.entries.iter().map(|(k, r)| r.logical_bytes(k)).sum()
    }

    fn set_cmd(key: &[u8], val: &[u8]) -> DataCommand {
        DataCommand::Set {
            key: key.to_vec(),
            value: val.to_vec(),
            condition: SetCondition::Always,
            ttl: TtlSpec::Clear,
            return_prev: false,
        }
    }

    fn key(s: &str) -> Vec<u8> {
        s.as_bytes().to_vec()
    }

    #[test]
    fn test_entry_record_versioning_and_noop_isolation() {
        let mut shard = ShardData::new();
        let res = shard
            .apply_command(100, None, set_cmd(b"k1", b"v1"))
            .unwrap();
        assert_eq!(
            res,
            DataResponse::Mutation(MutationResult {
                applied: true,
                version: 1,
                prev_value: None
            })
        );

        // Read must not change version.
        let meta = shard
            .read(&DataCommand::GetWithMeta { key: key("k1") })
            .unwrap();
        assert_eq!(
            meta,
            DataResponse::BytesWithMeta(Some(BytesMetaView {
                value: key("v1"),
                version: 1,
                expires_at_ms: None
            }))
        );

        // Failed conditional Set must not change version.
        let res = shard
            .apply_command(
                101,
                None,
                DataCommand::Set {
                    key: key("k1"),
                    value: key("v2"),
                    condition: SetCondition::IfVersion(99),
                    ttl: TtlSpec::Keep,
                    return_prev: true,
                },
            )
            .unwrap();
        assert_eq!(
            res,
            DataResponse::Mutation(MutationResult {
                applied: false,
                version: 1,
                prev_value: Some(DataValue::Bytes(key("v1")))
            })
        );

        // Overwrite, Expire, Persist each advance version +1; second Persist (no-op) does not.
        shard
            .apply_command(102, None, set_cmd(b"k1", b"v2"))
            .unwrap();
        assert_eq!(shard.entries.get(b"k1".as_slice()).unwrap().version, 2);
        assert_eq!(
            shard
                .apply_command(
                    103,
                    None,
                    DataCommand::Expire {
                        key: key("k1"),
                        seconds: 10
                    }
                )
                .unwrap(),
            DataResponse::Bool(true)
        );
        assert_eq!(shard.entries.get(b"k1".as_slice()).unwrap().version, 3);
        assert_eq!(
            shard
                .apply_command(104, None, DataCommand::Persist { key: key("k1") })
                .unwrap(),
            DataResponse::Bool(true)
        );
        assert_eq!(shard.entries.get(b"k1".as_slice()).unwrap().version, 4);
        assert_eq!(
            shard
                .apply_command(105, None, DataCommand::Persist { key: key("k1") })
                .unwrap(),
            DataResponse::Bool(false)
        );
        assert_eq!(shard.entries.get(b"k1".as_slice()).unwrap().version, 4);
        assert_eq!(shard.logical_bytes, recompute_logical_bytes(&shard));
    }

    #[test]
    fn test_wrong_type_isolation_matrix_and_cross_type_replace() {
        let mut shard = ShardData::new();
        shard
            .apply_command(1, None, set_cmd(b"bytes_k", b"abc"))
            .unwrap();
        shard
            .apply_command(1, None, DataCommand::Incr { key: key("int_k") })
            .unwrap();
        shard
            .apply_command(
                1,
                None,
                DataCommand::HSet {
                    key: key("hash_k"),
                    entries: vec![(key("f"), key("v"))],
                },
            )
            .unwrap();
        shard
            .apply_command(
                1,
                None,
                DataCommand::RPush {
                    key: key("list_k"),
                    values: vec![key("e")],
                },
            )
            .unwrap();
        shard
            .apply_command(
                1,
                None,
                DataCommand::SAdd {
                    key: key("set_k"),
                    members: vec![key("m")],
                },
            )
            .unwrap();
        shard
            .apply_command(
                1,
                None,
                DataCommand::ZAdd {
                    key: key("zset_k"),
                    options: ZAddOptions::default(),
                    items: vec![(TotalF64::new(1.5).unwrap(), key("z"))],
                },
            )
            .unwrap();

        let digest_before = shard.state_digest();
        let bytes_ops: Vec<(&[u8], DataCommand)> = vec![
            (b"int_k", DataCommand::Get { key: key("int_k") }),
            (
                b"hash_k",
                DataCommand::Append {
                    key: key("hash_k"),
                    suffix: key("x"),
                },
            ),
            (
                b"bytes_k",
                DataCommand::Incr {
                    key: key("bytes_k"),
                },
            ),
            (
                b"list_k",
                DataCommand::IncrBy {
                    key: key("list_k"),
                    delta: 5,
                },
            ),
            (
                b"bytes_k",
                DataCommand::HSet {
                    key: key("bytes_k"),
                    entries: vec![(key("a"), key("b"))],
                },
            ),
            (
                b"int_k",
                DataCommand::LPush {
                    key: key("int_k"),
                    values: vec![key("a")],
                },
            ),
            (
                b"hash_k",
                DataCommand::SAdd {
                    key: key("hash_k"),
                    members: vec![key("a")],
                },
            ),
            (
                b"set_k",
                DataCommand::ZIncrBy {
                    key: key("set_k"),
                    delta: 1.0,
                    member: key("a"),
                },
            ),
            (b"zset_k", DataCommand::HGetAll { key: key("zset_k") }),
            (
                b"zset_k",
                DataCommand::LPop {
                    key: key("zset_k"),
                    count: 1,
                },
            ),
            (b"zset_k", DataCommand::SMembers { key: key("zset_k") }),
            (b"list_k", DataCommand::ZCard { key: key("list_k") }),
        ];

        for (_, cmd) in bytes_ops {
            let err = shard.apply_command(1, None, cmd).unwrap_err();
            assert_eq!(err, DataError::WrongType);
        }
        assert_eq!(shard.state_digest(), digest_before);

        // Cross-type GetSet, Set, and Del succeed regardless of prior variant.
        let prev = shard
            .apply_command(
                3,
                None,
                DataCommand::GetSet {
                    key: key("hash_k"),
                    value: key("replaced"),
                },
            )
            .unwrap();
        assert!(matches!(
            prev,
            DataResponse::PrevValue(Some(DataValue::Hash(_)))
        ));
        assert_eq!(
            shard
                .read(&DataCommand::Type { key: key("hash_k") })
                .unwrap(),
            DataResponse::OptType(Some(ValueType::Bytes))
        );
        shard
            .apply_command(4, None, set_cmd(b"zset_k", b"plain"))
            .unwrap();
        assert_eq!(
            shard
                .read(&DataCommand::Type { key: key("zset_k") })
                .unwrap(),
            DataResponse::OptType(Some(ValueType::Bytes))
        );
        assert!(matches!(
            shard
                .apply_command(
                    5,
                    None,
                    DataCommand::Del {
                        key: key("list_k"),
                        condition: DeleteCondition::Always,
                        return_prev: false,
                    },
                )
                .unwrap(),
            DataResponse::Mutation(MutationResult { applied: true, .. })
        ));
        assert!(shard.validate_structural().is_ok());
    }

    #[test]
    fn test_bytes_append_strlen_getset() {
        let mut shard = ShardData::new();
        assert_eq!(
            shard
                .apply_command(
                    10,
                    None,
                    DataCommand::Append {
                        key: key("greeting"),
                        suffix: key("hello")
                    }
                )
                .unwrap(),
            DataResponse::Uint(5)
        );
        shard
            .apply_command(
                10,
                None,
                DataCommand::Expire {
                    key: key("greeting"),
                    seconds: 50,
                },
            )
            .unwrap();
        assert_eq!(
            shard
                .apply_command(
                    11,
                    None,
                    DataCommand::Append {
                        key: key("greeting"),
                        suffix: key(" world")
                    }
                )
                .unwrap(),
            DataResponse::Uint(11)
        );
        assert_eq!(
            shard
                .read(&DataCommand::StrLen {
                    key: key("greeting")
                })
                .unwrap(),
            DataResponse::Uint(11)
        );
        // Append preserves existing TTL.
        assert_eq!(
            shard
                .entries
                .get(b"greeting".as_slice())
                .unwrap()
                .expires_at_ms,
            Some(50_010)
        );
        assert!(shard.validate_structural().is_ok());
    }

    #[test]
    fn test_int64_promotion_and_checked_overflow_boundaries() {
        let mut shard = ShardData::new();
        shard
            .apply_command(
                1,
                None,
                DataCommand::Set {
                    key: key("max"),
                    value: i64::MAX.to_string().into_bytes(),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::RelativeMs(5000),
                    return_prev: false,
                },
            )
            .unwrap();
        // Promotion preserves TTL and increments version.
        assert_eq!(
            shard
                .apply_command(
                    2,
                    None,
                    DataCommand::DecrBy {
                        key: key("max"),
                        delta: 2
                    }
                )
                .unwrap(),
            DataResponse::Int(i64::MAX - 2)
        );
        assert_eq!(
            shard.read(&DataCommand::Type { key: key("max") }).unwrap(),
            DataResponse::OptType(Some(ValueType::Int64))
        );
        assert_eq!(
            shard.entries.get(b"max".as_slice()).unwrap().expires_at_ms,
            Some(5001)
        );
        // Overflow must not mutate.
        let digest_before = shard.state_digest();
        assert_eq!(
            shard
                .apply_command(
                    2,
                    None,
                    DataCommand::IncrBy {
                        key: key("max"),
                        delta: 10
                    }
                )
                .unwrap_err(),
            DataError::IntegerOverflow
        );
        assert_eq!(shard.state_digest(), digest_before);

        // DecrBy(i64::MIN) on 0 must fail cleanly without panicking on `-i64::MIN`.
        assert_eq!(
            shard
                .apply_command(
                    4,
                    None,
                    DataCommand::DecrBy {
                        key: key("zero_min"),
                        delta: i64::MIN
                    }
                )
                .unwrap_err(),
            DataError::IntegerOverflow
        );
        assert!(!shard.entries.contains_key(b"zero_min".as_slice()));

        // Whitespace / plus / non-integer ASCII bytes remain Bytes and fail with WrongType.
        for bad in [&b" 42"[..], &b"42 "[..], &b"+42"[..], &b""[..]] {
            shard
                .apply_command(5, None, set_cmd(b"bad_int", bad))
                .unwrap();
            assert_eq!(
                shard
                    .apply_command(
                        6,
                        None,
                        DataCommand::Incr {
                            key: key("bad_int")
                        }
                    )
                    .unwrap_err(),
                DataError::WrongType
            );
        }
        assert!(shard.validate_structural().is_ok());
    }

    #[test]
    fn test_hash_operations_and_ordering() {
        let mut shard = ShardData::new();
        assert_eq!(
            shard
                .apply_command(
                    1,
                    None,
                    DataCommand::HSet {
                        key: key("h"),
                        entries: vec![
                            (key("z_field"), key("1")),
                            (key("a_field"), key("10")),
                            (key("a_field"), key("20")),
                        ],
                    }
                )
                .unwrap(),
            DataResponse::Uint(2)
        );
        assert_eq!(
            shard.read(&DataCommand::HGetAll { key: key("h") }).unwrap(),
            DataResponse::FieldValues(vec![
                (key("a_field"), key("20")),
                (key("z_field"), key("1")),
            ])
        );
        assert_eq!(
            shard
                .read(&DataCommand::HmGet {
                    key: key("h"),
                    fields: vec![key("z_field"), key("missing"), key("a_field")],
                })
                .unwrap(),
            DataResponse::OptBytesList(vec![Some(key("1")), None, Some(key("20"))])
        );
        assert_eq!(
            shard
                .apply_command(
                    2,
                    None,
                    DataCommand::HIncrBy {
                        key: key("h"),
                        field: key("a_field"),
                        delta: 5
                    }
                )
                .unwrap(),
            DataResponse::Int(25)
        );
        assert_eq!(
            shard
                .apply_command(
                    3,
                    None,
                    DataCommand::HSet {
                        key: key("h"),
                        entries: vec![(key("txt"), key("not_int"))]
                    }
                )
                .unwrap(),
            DataResponse::Uint(1)
        );
        assert!(matches!(
            shard.apply_command(
                4,
                None,
                DataCommand::HIncrBy {
                    key: key("h"),
                    field: key("txt"),
                    delta: 1
                }
            ),
            Err(DataError::InvalidArgument(_))
        ));
        assert!(shard.validate_structural().is_ok());
    }

    #[test]
    fn test_list_deque_and_negative_indices() {
        let mut shard = ShardData::new();
        assert_eq!(
            shard
                .apply_command(
                    1,
                    None,
                    DataCommand::RPush {
                        key: key("l"),
                        values: vec![key("b"), key("c"), key("d")]
                    }
                )
                .unwrap(),
            DataResponse::Uint(3)
        );
        assert_eq!(
            shard
                .apply_command(
                    2,
                    None,
                    DataCommand::LPush {
                        key: key("l"),
                        values: vec![key("a")]
                    }
                )
                .unwrap(),
            DataResponse::Uint(4)
        );
        assert_eq!(
            shard
                .read(&DataCommand::LIndex {
                    key: key("l"),
                    index: -1
                })
                .unwrap(),
            DataResponse::OptBytes(Some(key("d")))
        );
        assert_eq!(
            shard
                .read(&DataCommand::LRange {
                    key: key("l"),
                    start: -3,
                    stop: -1
                })
                .unwrap(),
            DataResponse::BytesList(vec![key("b"), key("c"), key("d")])
        );
        assert_eq!(
            shard
                .apply_command(
                    3,
                    None,
                    DataCommand::LPop {
                        key: key("l"),
                        count: 2
                    }
                )
                .unwrap(),
            DataResponse::BytesList(vec![key("a"), key("b")])
        );
        assert_eq!(
            shard
                .apply_command(
                    4,
                    None,
                    DataCommand::RPop {
                        key: key("l"),
                        count: 5
                    }
                )
                .unwrap(),
            DataResponse::BytesList(vec![key("d"), key("c")])
        );
        // Empty container auto-deleted.
        assert_eq!(
            shard.read(&DataCommand::Exists { key: key("l") }).unwrap(),
            DataResponse::Bool(false)
        );
        assert_eq!(shard.logical_bytes, 0);
    }

    #[test]
    fn test_set_operations_and_canonical_order() {
        let mut shard = ShardData::new();
        assert_eq!(
            shard
                .apply_command(
                    1,
                    None,
                    DataCommand::SAdd {
                        key: key("s"),
                        members: vec![key("c"), key("a"), key("b"), key("a")]
                    }
                )
                .unwrap(),
            DataResponse::Uint(3)
        );
        assert_eq!(
            shard
                .read(&DataCommand::SMembers { key: key("s") })
                .unwrap(),
            DataResponse::BytesList(vec![key("a"), key("b"), key("c")])
        );
        assert_eq!(
            shard
                .read(&DataCommand::SIsMember {
                    key: key("s"),
                    member: key("b")
                })
                .unwrap(),
            DataResponse::Bool(true)
        );
        assert_eq!(
            shard
                .apply_command(
                    2,
                    None,
                    DataCommand::SRem {
                        key: key("s"),
                        members: vec![key("a"), key("b"), key("z")]
                    }
                )
                .unwrap(),
            DataResponse::Uint(2)
        );
        assert_eq!(
            shard.read(&DataCommand::SCard { key: key("s") }).unwrap(),
            DataResponse::Uint(1)
        );
        assert!(shard.validate_structural().is_ok());
    }

    #[test]
    fn test_total_f64_normalization_and_validation() {
        assert!(matches!(
            TotalF64::new(f64::NAN),
            Err(DataError::InvalidArgument(_))
        ));
        assert!(matches!(
            TotalF64::new(f64::INFINITY),
            Err(DataError::InvalidArgument(_))
        ));
        assert!(matches!(
            TotalF64::new(f64::NEG_INFINITY),
            Err(DataError::InvalidArgument(_))
        ));
        let neg_zero = TotalF64::new(-0.0).unwrap();
        let pos_zero = TotalF64::new(0.0).unwrap();
        assert_eq!(neg_zero, pos_zero);
        assert_eq!(neg_zero.get().to_bits(), 0.0_f64.to_bits());
        assert!(neg_zero.is_canonical());

        let uncanonical = TotalF64::from_raw_unchecked(-0.0);
        assert!(!uncanonical.is_canonical());
    }

    #[test]
    fn test_zadd_options_and_zset_queries() {
        let mut shard = ShardData::new();
        // Invalid modifier combinations rejected cleanly.
        assert!(ZAddOptions {
            nx: true,
            xx: true,
            ..Default::default()
        }
        .validate()
        .is_err());
        assert!(ZAddOptions {
            gt: true,
            lt: true,
            ..Default::default()
        }
        .validate()
        .is_err());
        assert!(ZAddOptions {
            nx: true,
            gt: true,
            ..Default::default()
        }
        .validate()
        .is_err());

        // XX on absent key must not allocate empty container.
        assert_eq!(
            shard
                .apply_command(
                    1,
                    None,
                    DataCommand::ZAdd {
                        key: key("zs"),
                        options: ZAddOptions {
                            xx: true,
                            ..Default::default()
                        },
                        items: vec![(TotalF64::new(1.0).unwrap(), key("a"))]
                    }
                )
                .unwrap(),
            DataResponse::Uint(0)
        );
        assert!(!shard.entries.contains_key(b"zs".as_slice()));

        shard
            .apply_command(
                2,
                None,
                DataCommand::ZAdd {
                    key: key("zs"),
                    options: ZAddOptions::default(),
                    items: vec![
                        (TotalF64::new(10.0).unwrap(), key("b")),
                        (TotalF64::new(10.0).unwrap(), key("a")),
                        (TotalF64::new(5.0).unwrap(), key("c")),
                    ],
                },
            )
            .unwrap();
        // GT+CH updates b (12 > 10), skips a (8 < 10), inserts d (20).
        let changed = shard
            .apply_command(
                3,
                None,
                DataCommand::ZAdd {
                    key: key("zs"),
                    options: ZAddOptions {
                        gt: true,
                        ch: true,
                        ..Default::default()
                    },
                    items: vec![
                        (TotalF64::new(12.0).unwrap(), key("b")),
                        (TotalF64::new(8.0).unwrap(), key("a")),
                        (TotalF64::new(20.0).unwrap(), key("d")),
                    ],
                },
            )
            .unwrap();
        assert_eq!(changed, DataResponse::Uint(2));
        assert_eq!(
            shard
                .read(&DataCommand::ZRank {
                    key: key("zs"),
                    member: key("a")
                })
                .unwrap(),
            DataResponse::OptUint(Some(1))
        );
        assert_eq!(
            shard
                .read(&DataCommand::ZRevRank {
                    key: key("zs"),
                    member: key("d")
                })
                .unwrap(),
            DataResponse::OptUint(Some(0))
        );
        // Exclusive zero & inverted range checks (never panicking on lo > hi).
        assert_eq!(
            shard
                .read(&DataCommand::ZRangeByScore {
                    key: key("zs"),
                    min: ScoreBound::Exclusive(TotalF64::new(5.0).unwrap()),
                    max: ScoreBound::Inclusive(TotalF64::new(12.0).unwrap()),
                    offset: 0,
                    count: None,
                })
                .unwrap(),
            DataResponse::ScoredMembers(vec![
                (key("a"), TotalF64::new(10.0).unwrap()),
                (key("b"), TotalF64::new(12.0).unwrap()),
            ])
        );
        assert_eq!(
            shard
                .read(&DataCommand::ZRevRangeByScore {
                    key: key("zs"),
                    max: ScoreBound::Exclusive(TotalF64::new(10.0).unwrap()),
                    min: ScoreBound::Inclusive(TotalF64::new(20.0).unwrap()),
                    offset: 0,
                    count: None,
                })
                .unwrap(),
            DataResponse::ScoredMembers(Vec::new())
        );

        // ZINCRBY overflow to infinity leaves key intact (use 1e308 + f64::MAX -> +inf).
        shard
            .apply_command(
                4,
                None,
                DataCommand::ZAdd {
                    key: key("zs"),
                    options: ZAddOptions::default(),
                    items: vec![(TotalF64::new(1.0e308).unwrap(), key("huge"))],
                },
            )
            .unwrap();
        let digest_before = shard.state_digest();
        assert!(matches!(
            shard.apply_command(
                4,
                None,
                DataCommand::ZIncrBy {
                    key: key("zs"),
                    delta: f64::MAX,
                    member: key("huge")
                }
            ),
            Err(DataError::InvalidArgument(_))
        ));
        assert_eq!(shard.state_digest(), digest_before);
        assert!(shard.validate_structural().is_ok());
    }

    #[test]
    fn test_empty_container_auto_deletion_all_collection_types() {
        let mut shard = ShardData::new();
        shard
            .apply_command(
                1,
                None,
                DataCommand::HSet {
                    key: key("h"),
                    entries: vec![(key("f"), key("v"))],
                },
            )
            .unwrap();
        shard
            .apply_command(
                1,
                None,
                DataCommand::HDel {
                    key: key("h"),
                    fields: vec![key("f")],
                },
            )
            .unwrap();
        shard
            .apply_command(
                1,
                None,
                DataCommand::LPush {
                    key: key("l"),
                    values: vec![key("x")],
                },
            )
            .unwrap();
        shard
            .apply_command(
                1,
                None,
                DataCommand::RPop {
                    key: key("l"),
                    count: 1,
                },
            )
            .unwrap();
        shard
            .apply_command(
                1,
                None,
                DataCommand::SAdd {
                    key: key("s"),
                    members: vec![key("m")],
                },
            )
            .unwrap();
        shard
            .apply_command(
                1,
                None,
                DataCommand::SRem {
                    key: key("s"),
                    members: vec![key("m")],
                },
            )
            .unwrap();
        shard
            .apply_command(
                1,
                None,
                DataCommand::ZAdd {
                    key: key("z"),
                    options: ZAddOptions::default(),
                    items: vec![(TotalF64::new(1.0).unwrap(), key("m"))],
                },
            )
            .unwrap();
        shard
            .apply_command(
                1,
                None,
                DataCommand::ZRem {
                    key: key("z"),
                    members: vec![key("m")],
                },
            )
            .unwrap();

        assert!(shard.entries.is_empty());
        assert_eq!(shard.logical_bytes, 0);
        let m = shard.metrics();
        assert_eq!(
            (m.keys_hash, m.keys_list, m.keys_set, m.keys_zset),
            (0, 0, 0, 0)
        );
    }

    #[test]
    fn test_limits_enforced_without_partial_mutation() {
        let mut shard = ShardData::with_limits(DataModelLimits {
            max_key_bytes: 8,
            max_value_bytes: 10,
            max_command_elements: 3,
            max_collection_elements: 4,
            ..DataModelLimits::default()
        });

        assert!(matches!(
            shard.apply_command(1, None, set_cmd(b"0123456789", b"v")),
            Err(DataError::LimitExceeded(_))
        ));
        assert!(matches!(
            shard.apply_command(1, None, set_cmd(b"k", b"01234567890")),
            Err(DataError::LimitExceeded(_))
        ));
        shard
            .apply_command(
                1,
                None,
                DataCommand::SAdd {
                    key: key("s"),
                    members: vec![key("1"), key("2"), key("3")],
                },
            )
            .unwrap();
        let digest = shard.state_digest();
        // Adding 2 new members would reach 5 > max_collection_elements (4); reject completely!
        assert!(matches!(
            shard.apply_command(
                1,
                None,
                DataCommand::SAdd {
                    key: key("s"),
                    members: vec![key("4"), key("5")],
                },
            ),
            Err(DataError::LimitExceeded(_))
        ));
        assert_eq!(shard.state_digest(), digest);
    }

    #[test]
    fn test_cas_set_and_delete_conditions_and_post_expiry() {
        let mut shard = ShardData::new();
        // Set IfAbsent succeeds at t=100 with TTL 500ms -> expires at 600ms.
        let r1 = shard
            .apply_command(
                100,
                None,
                DataCommand::Set {
                    key: key("cas"),
                    value: key("v1"),
                    condition: SetCondition::IfAbsent,
                    ttl: TtlSpec::RelativeMs(500),
                    return_prev: false,
                },
            )
            .unwrap();
        assert_eq!(
            r1,
            DataResponse::Mutation(MutationResult {
                applied: true,
                version: 1,
                prev_value: None
            })
        );

        // IfValueEq mismatch fails without mutating.
        let r2 = shard
            .apply_command(
                200,
                None,
                DataCommand::Set {
                    key: key("cas"),
                    value: key("v2"),
                    condition: SetCondition::IfValueEq(key("wrong")),
                    ttl: TtlSpec::Clear,
                    return_prev: true,
                },
            )
            .unwrap();
        assert_eq!(
            r2,
            DataResponse::Mutation(MutationResult {
                applied: false,
                version: 1,
                prev_value: Some(DataValue::Bytes(key("v1")))
            })
        );

        // Delete IfVersion mismatch fails.
        let d_fail = shard
            .apply_command(
                300,
                None,
                DataCommand::Del {
                    key: key("cas"),
                    condition: DeleteCondition::IfVersion(2),
                    return_prev: false,
                },
            )
            .unwrap();
        assert_eq!(
            d_fail,
            DataResponse::Mutation(MutationResult {
                applied: false,
                version: 1,
                prev_value: None
            })
        );

        // At t=600ms key is expired -> treated as absent for IfPresent & IfAbsent!
        let r_present_after = shard
            .apply_command(
                600,
                None,
                DataCommand::Set {
                    key: key("cas"),
                    value: key("v2"),
                    condition: SetCondition::IfPresent,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                },
            )
            .unwrap();
        assert_eq!(
            r_present_after,
            DataResponse::Mutation(MutationResult {
                applied: false,
                version: 0,
                prev_value: None
            })
        );

        let r_absent_after = shard
            .apply_command(
                601,
                None,
                DataCommand::Set {
                    key: key("cas"),
                    value: key("v3"),
                    condition: SetCondition::IfAbsent,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                },
            )
            .unwrap();
        assert_eq!(
            r_absent_after,
            DataResponse::Mutation(MutationResult {
                applied: true,
                version: 1,
                prev_value: None
            })
        );

        let d_ok = shard
            .apply_command(
                602,
                None,
                DataCommand::Del {
                    key: key("cas"),
                    condition: DeleteCondition::IfValueEq(key("v3")),
                    return_prev: true,
                },
            )
            .unwrap();
        assert_eq!(
            d_ok,
            DataResponse::Mutation(MutationResult {
                applied: true,
                version: 0,
                prev_value: Some(DataValue::Bytes(key("v3")))
            })
        );
    }

    #[test]
    fn test_ttl_matrix_barrier_sweep_and_proposal_clock_skew() {
        let mut shard = ShardData::new();
        let sim_clock = SimClock::new(10_000);
        let proposal_clock = ProposalClock::new(0);

        let ts1 = proposal_clock.stamp(&sim_clock, shard.logical_clock_ms);
        assert_eq!(ts1, 10_000);
        // Simulate backward wall clock skew! ProposalClock must stay monotonic.
        sim_clock.set_ms(4_000);
        let ts2 = proposal_clock.stamp(&sim_clock, shard.logical_clock_ms);
        assert!(ts2 >= ts1);

        // Set with PExpireAt in the past immediately discards without storing expired key.
        shard
            .apply_command(
                ts2,
                None,
                DataCommand::Set {
                    key: key("already_dead"),
                    value: key("v"),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::AbsoluteMs(ts2),
                    return_prev: false,
                },
            )
            .unwrap();
        assert!(!shard.entries.contains_key(b"already_dead".as_slice()));

        // Set key expiring at ts2 + 5_000.
        shard
            .apply_command(
                ts2,
                None,
                DataCommand::Set {
                    key: key("ttl_k"),
                    value: key("live"),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::RelativeMs(5_000),
                    return_prev: false,
                },
            )
            .unwrap();
        assert!(!shard.needs_expiry_barrier(b"ttl_k", ts2 + 4_999));
        assert!(shard.needs_expiry_barrier(b"ttl_k", ts2 + 5_000));

        // Active sweep race safety: key refreshed to ts2 + 20_000 must NOT be deleted by stale batch at ts2 + 5_000!
        shard
            .apply_command(
                ts2 + 1_000,
                None,
                DataCommand::PExpire {
                    key: key("ttl_k"),
                    milliseconds: 19_000,
                },
            )
            .unwrap();
        let expired = shard.apply_expire_batch(ts2 + 5_000, &[key("ttl_k")]);
        assert_eq!(expired, 0);
        assert_eq!(
            shard.read(&DataCommand::Get { key: key("ttl_k") }).unwrap(),
            DataResponse::OptBytes(Some(key("live")))
        );

        // Once time passes ts2 + 20_000, ExpireBatch removes it cleanly.
        let expired2 = shard.apply_expire_batch(ts2 + 20_000, &[key("ttl_k")]);
        assert_eq!(expired2, 1);
        assert_eq!(
            shard
                .read(&DataCommand::PTtl { key: key("ttl_k") })
                .unwrap(),
            DataResponse::Int(-2)
        );
    }

    #[test]
    fn test_dedup_hit_conflict_window_expired_and_client_churn_bounds() {
        let limits = DataModelLimits {
            max_dedup_entries: 3,
            max_dedup_response_bytes: 512,
            max_dedup_clients: 4,
            ..DataModelLimits::default()
        };
        let mut shard = ShardData::with_limits(limits);
        let tok1 = IdempotencyToken {
            client_id: 7,
            seq_no: 1,
        };
        let cmd_incr = DataCommand::Incr { key: key("cnt") };
        assert_eq!(
            shard
                .apply_command(100, Some(tok1), cmd_incr.clone())
                .unwrap(),
            DataResponse::Int(1)
        );
        let digest_after_tok1 = shard.state_digest();
        // Retry even with newer leader-stamped timestamp replays cached result cleanly without mutating state.
        assert_eq!(
            shard
                .apply_command(250, Some(tok1), cmd_incr.clone())
                .unwrap(),
            DataResponse::Int(1)
        );
        assert_eq!(shard.state_digest(), digest_after_tok1);
        assert_eq!(
            shard
                .read(&DataCommand::GetInt { key: key("cnt") })
                .unwrap(),
            DataResponse::OptInt(Some(1))
        );

        // Same token with different payload -> IdempotencyConflict, state_digest untouched.
        assert_eq!(
            shard
                .apply_command(
                    260,
                    Some(tok1),
                    DataCommand::IncrBy {
                        key: key("cnt"),
                        delta: 5
                    }
                )
                .unwrap_err(),
            DataError::IdempotencyConflict
        );
        assert_eq!(shard.state_digest(), digest_after_tok1);

        // Domain error is cached and replayed identically too.
        let tok_err = IdempotencyToken {
            client_id: 7,
            seq_no: 2,
        };
        let bad_lpush = DataCommand::LPush {
            key: key("cnt"),
            values: vec![key("x")],
        };
        assert_eq!(
            shard
                .apply_command(270, Some(tok_err), bad_lpush.clone())
                .unwrap_err(),
            DataError::WrongType
        );
        assert_eq!(
            shard
                .apply_command(280, Some(tok_err), bad_lpush)
                .unwrap_err(),
            DataError::WrongType
        );

        // Push 2 more entries -> total 4 exceeds max_dedup_entries=3, evicting tok1!
        for seq in 3..=4 {
            shard
                .apply_command(
                    290 + seq,
                    Some(IdempotencyToken {
                        client_id: 7,
                        seq_no: seq,
                    }),
                    cmd_incr.clone(),
                )
                .unwrap();
        }
        assert_eq!(shard.dedup.active.len(), 3);
        assert_eq!(shard.dedup.client_evicted_watermark(7), Some(1));
        assert_eq!(
            shard.apply_command(310, Some(tok1), cmd_incr).unwrap_err(),
            DataError::IdempotencyWindowExpired
        );

        // Oversized response triggers immediate watermark without violating byte cap.
        let big_cmd = DataCommand::Set {
            key: key("big_k"),
            value: vec![b'a'; 1024],
            condition: SetCondition::Always,
            ttl: TtlSpec::Clear,
            return_prev: true,
        };
        shard
            .apply_command(
                320,
                Some(IdempotencyToken {
                    client_id: 99,
                    seq_no: 1,
                }),
                big_cmd,
            )
            .unwrap();
        let big_prev = DataCommand::Get { key: key("big_k") };
        let tok_big = IdempotencyToken {
            client_id: 99,
            seq_no: 2,
        };
        shard.apply_command(321, Some(tok_big), big_prev).unwrap();
        assert!(shard.dedup.total_response_bytes <= limits.max_dedup_response_bytes);
        assert_eq!(shard.dedup.client_evicted_watermark(99), Some(2));

        // Client churn across 20 unique clients stays <= max_dedup_clients (4).
        for cid in 1000..1020 {
            shard
                .apply_command(
                    400 + cid,
                    Some(IdempotencyToken {
                        client_id: cid,
                        seq_no: 1,
                    }),
                    DataCommand::Incr { key: key("churn") },
                )
                .unwrap();
        }
        assert!(shard.dedup.active.len() <= limits.max_dedup_entries);
        assert!(shard.dedup.evicted_watermark.len() <= limits.max_dedup_clients);
        assert!(shard.validate_structural().is_ok());
    }

    #[test]
    fn test_snapshot_v1_upgrade_bincode_roundtrip_and_structural_corruption() {
        let mut v1 = BTreeMap::new();
        v1.insert(key("a"), key("alpha"));
        v1.insert(key("b"), key("beta"));
        let upgraded = ShardData::from_v1_bytes_map(v1.clone());
        assert_eq!(upgraded.project_live_bytes(), v1);
        assert!(upgraded.validate_structural().is_ok());

        let mut shard = ShardData::new();
        shard
            .apply_command(
                10,
                Some(IdempotencyToken {
                    client_id: 1,
                    seq_no: 1,
                }),
                DataCommand::ZAdd {
                    key: key("zs"),
                    options: ZAddOptions::default(),
                    items: vec![(TotalF64::new(3.5).unwrap(), key("m1"))],
                },
            )
            .unwrap();
        let bytes = bincode::serialize(&shard).unwrap();
        let decoded: ShardData = bincode::deserialize(&bytes).unwrap();
        assert_eq!(decoded, shard);
        assert_eq!(decoded.state_digest(), shard.state_digest());
        assert_eq!(decoded.metrics().keys_zset, 1);

        // Corrupt 1: version == 0.
        let mut bad_ver = shard.clone();
        bad_ver.entries.get_mut(b"zs".as_slice()).unwrap().version = 0;
        assert!(matches!(
            bad_ver.validate_structural(),
            Err(DataError::StructuralCorruption(_))
        ));

        // Corrupt 2: empty container.
        let mut empty_list = shard.clone();
        empty_list.entries.insert(
            key("empty_l"),
            EntryRecord {
                value: DataValue::List(VecDeque::new()),
                version: 1,
                expires_at_ms: None,
            },
        );
        assert!(matches!(
            empty_list.validate_structural(),
            Err(DataError::StructuralCorruption(_))
        ));

        // Corrupt 3: non-canonical -0.0 or NaN score.
        let mut bad_score = shard.clone();
        if let DataValue::ZSet(z) = &mut bad_score.entries.get_mut(b"zs".as_slice()).unwrap().value
        {
            z.corrupt_insert_raw_for_test(key("negz"), TotalF64::from_raw_unchecked(-0.0));
        }
        assert!(matches!(
            bad_score.validate_structural(),
            Err(DataError::StructuralCorruption(_))
        ));

        // Corrupt 4: ZSet dual index desync.
        let mut desync_zset = shard.clone();
        if let DataValue::ZSet(z) =
            &mut desync_zset.entries.get_mut(b"zs".as_slice()).unwrap().value
        {
            z.corrupt_desync_by_score_for_test(key("ghost"), TotalF64::new(9.0).unwrap());
        }
        assert!(matches!(
            desync_zset.validate_structural(),
            Err(DataError::StructuralCorruption(_))
        ));

        // Corrupt 5: logical_bytes mismatch.
        let mut bad_bytes = shard.clone();
        bad_bytes.logical_bytes += 1;
        assert!(matches!(
            bad_bytes.validate_structural(),
            Err(DataError::StructuralCorruption(_))
        ));

        // Corrupt 6: dedup length mismatch.
        let mut bad_dedup = shard.clone();
        bad_dedup.dedup.fifo.clear();
        assert!(matches!(
            bad_dedup.validate_structural(),
            Err(DataError::StructuralCorruption(_))
        ));
    }

    #[test]
    fn test_metrics_fixed_cardinality_under_key_and_client_churn() {
        let mut small = ShardData::new();
        for i in 0..10 {
            small
                .apply_command(
                    10,
                    Some(IdempotencyToken {
                        client_id: 1,
                        seq_no: i + 1,
                    }),
                    set_cmd(format!("k{i}").as_bytes(), b"v"),
                )
                .unwrap();
        }
        let mut large = ShardData::new();
        for i in 0..10_000_u64 {
            large
                .apply_command(
                    10,
                    Some(IdempotencyToken {
                        client_id: i,
                        seq_no: 1,
                    }),
                    set_cmd(format!("k{i}").as_bytes(), b"v"),
                )
                .unwrap();
        }
        let small_json: serde_json::Value = serde_json::to_value(small.metrics()).unwrap();
        let large_json: serde_json::Value = serde_json::to_value(large.metrics()).unwrap();
        let small_keys: BTreeSet<String> =
            small_json.as_object().unwrap().keys().cloned().collect();
        let large_keys: BTreeSet<String> =
            large_json.as_object().unwrap().keys().cloned().collect();
        assert_eq!(small_keys.len(), 22);
        assert_eq!(small_keys, large_keys);
    }

    #[test]
    fn test_expiry_sweeper_shared_prefix_sampling() {
        let mut shard = ShardData::new();
        for i in 0..300_u32 {
            let k = format!("tenant/0001/user/session/{i:04}").into_bytes();
            let ttl = if i % 2 == 0 {
                TtlSpec::AbsoluteMs(1_000)
            } else {
                TtlSpec::AbsoluteMs(10_000)
            };
            shard
                .apply_command(
                    500,
                    None,
                    DataCommand::Set {
                        key: k,
                        value: vec![b'x'; 8],
                        condition: SetCondition::Always,
                        ttl,
                        return_prev: false,
                    },
                )
                .unwrap();
        }
        let mut rng_a = SeededRng::new(0x5eed_c0de);
        let mut rng_b = SeededRng::new(0x5eed_c0de);
        let batch_a = ExpirySweeper::collect_expired(&shard, 2_000, 16, &mut rng_a);
        let batch_b = ExpirySweeper::collect_expired(&shard, 2_000, 16, &mut rng_b);
        assert_eq!(batch_a, batch_b);
        assert!(!batch_a.is_empty());
        assert!(batch_a.len() <= 16);
        assert!(batch_a
            .iter()
            .all(|k| shard.entries.get(k).unwrap().is_expired(2_000)));
    }

    #[test]
    fn test_dst_500_step_seed_replay_and_logical_bytes_invariant() {
        fn run_dst_trace(seed: u64) -> (Vec<u64>, Vec<u8>) {
            let sim_clock = SimClock::new(1_000);
            let pclock = ProposalClock::new(0);
            let mut rng = SeededRng::new(seed);
            let mut shard = ShardData::new();
            let mut digests = Vec::with_capacity(500);

            for step in 0..500_u64 {
                // Deliberately include slight backward wall-clock jitter and forward ticks.
                if step % 17 == 0 {
                    sim_clock.set_ms(sim_clock.now_ms().saturating_sub(25));
                } else {
                    sim_clock.advance_ms((rng.next_u32() % 40 + 5) as u64);
                }
                let ts = pclock.stamp(&sim_clock, shard.logical_clock_ms);
                let key_idx = rng.gen_range(12);
                let k = format!("k_{key_idx}").into_bytes();
                let client_id = (rng.gen_range(5) + 1) as u64;
                let tok = if step % 3 == 0 {
                    Some(IdempotencyToken {
                        client_id,
                        seq_no: step + 1,
                    })
                } else {
                    None
                };

                let cmd = match rng.gen_range(9) {
                    0 => DataCommand::Set {
                        key: k,
                        value: format!("val_{step}").into_bytes(),
                        condition: if step % 4 == 0 {
                            SetCondition::IfAbsent
                        } else {
                            SetCondition::Always
                        },
                        ttl: if step % 5 == 0 {
                            TtlSpec::RelativeMs(200)
                        } else {
                            TtlSpec::Clear
                        },
                        return_prev: step % 2 == 0,
                    },
                    1 => DataCommand::IncrBy {
                        key: k,
                        delta: (rng.gen_range(10) as i64) - 3,
                    },
                    2 => DataCommand::HSet {
                        key: k,
                        entries: vec![(
                            format!("f_{}", rng.gen_range(4)).into_bytes(),
                            format!("v_{step}").into_bytes(),
                        )],
                    },
                    3 => DataCommand::HDel {
                        key: k,
                        fields: vec![format!("f_{}", rng.gen_range(4)).into_bytes()],
                    },
                    4 => DataCommand::RPush {
                        key: k,
                        values: vec![format!("item_{step}").into_bytes()],
                    },
                    5 => DataCommand::LPop { key: k, count: 1 },
                    6 => DataCommand::SAdd {
                        key: k,
                        members: vec![format!("m_{}", rng.gen_range(6)).into_bytes()],
                    },
                    7 => DataCommand::ZAdd {
                        key: k,
                        options: ZAddOptions::default(),
                        items: vec![(
                            TotalF64::new((rng.gen_range(50) as f64) - 10.0).unwrap(),
                            format!("zm_{}", rng.gen_range(5)).into_bytes(),
                        )],
                    },
                    _ => DataCommand::Get { key: k },
                };

                let _ = shard.apply_command(ts, tok, cmd);

                if step % 10 == 0 {
                    let expired_keys = ExpirySweeper::collect_expired(&shard, ts, 4, &mut rng);
                    if !expired_keys.is_empty() {
                        shard.apply_expire_batch(ts, &expired_keys);
                    }
                }

                assert_eq!(shard.logical_bytes, recompute_logical_bytes(&shard));
                assert!(shard.validate_structural().is_ok());
                digests.push(shard.state_digest());
            }

            let snap_bytes = bincode::serialize(&shard).unwrap();
            (digests, snap_bytes)
        }

        let (digests_a, snap_a) = run_dst_trace(0xdead_beef_cafe_1234);
        let (digests_b, snap_b) = run_dst_trace(0xdead_beef_cafe_1234);
        assert_eq!(digests_a, digests_b);
        assert_eq!(snap_a, snap_b);
        let (_, snap_diff_seed) = run_dst_trace(0x1111_2222_3333_4444);
        assert_ne!(snap_a, snap_diff_seed);
    }

    #[test]
    fn test_source_purity_no_ambient_nondeterminism_in_production_code() {
        let src = include_str!("data_model.rs");
        let prod = src
            .split("#[cfg(test)]")
            .next()
            .expect("source must have production section");
        for forbidden in [
            "HashMap",
            "HashSet",
            "Instant::now",
            "thread_rng",
            "crate::",
            "super::",
            "openraft",
            "tokio",
        ] {
            assert!(
                !prod.contains(forbidden),
                "production data_model.rs must not contain {forbidden}"
            );
        }
        let sys_time_calls: Vec<_> = prod.match_indices("SystemTime::now").collect();
        assert_eq!(
            sys_time_calls.len(),
            1,
            "SystemTime::now may appear ONLY once inside SystemClock::now_ms"
        );
    }

    #[test]
    fn test_seeded_rng_determinism_and_range_bounds() {
        let mut r1 = SeededRng::new(42);
        let mut r2 = SeededRng::new(42);
        for _ in 0..64 {
            assert_eq!(r1.next_u64(), r2.next_u64());
            let bucket = r1.gen_range(13);
            let bucket2 = r2.gen_range(13);
            assert_eq!(bucket, bucket2);
            assert!(bucket < 13);
        }
        assert_eq!(r1.gen_range(0), 0);
        assert_eq!(r1.gen_range(1), 0);
        assert_eq!(r1.state(), r2.state());
    }

    #[test]
    fn test_sim_clock_and_proposal_clock_floor_continuity() {
        let clock = SimClock::new(500);
        assert_eq!(clock.now_ms(), 500);
        assert_eq!(clock.advance_ms(250), 750);
        assert_eq!(clock.advance_ms(u64::MAX), u64::MAX);

        clock.set_ms(100);
        let pclock = ProposalClock::new(1_000);
        assert_eq!(pclock.stamp(&clock, 200), 1_000);
        assert_eq!(pclock.observe_floor(2_500), 2_500);
        assert_eq!(pclock.last_stamped_ms(), 2_500);
        assert_eq!(pclock.stamp(&clock, 3_000), 3_000);
    }

    #[test]
    fn test_legacy_raw_bytes_helpers_and_expiry_projection() {
        let mut shard = ShardData::new();
        shard.put_bytes_raw(key("persist"), key("v1"));
        shard
            .apply_command(
                100,
                None,
                DataCommand::Set {
                    key: key("ephemeral"),
                    value: key("temp"),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::RelativeMs(50),
                    return_prev: false,
                },
            )
            .unwrap();
        assert_eq!(shard.get_bytes(b"persist"), Some(b"v1".as_slice()));
        assert_eq!(shard.get_bytes(b"ephemeral"), Some(b"temp".as_slice()));

        // Advancing logical clock past 150ms hides ephemeral from raw helpers & projection.
        shard.apply_expire_batch(150, &[]);
        assert_eq!(shard.get_bytes(b"ephemeral"), None);
        let projected = shard.project_live_bytes();
        assert_eq!(projected.len(), 1);
        assert_eq!(projected.get(b"persist".as_slice()), Some(&key("v1")));

        assert!(shard.delete_raw(b"persist"));
        assert!(!shard.delete_raw(b"missing"));
        assert_eq!(shard.get_bytes(b"persist"), None);
    }

    #[test]
    fn test_shard_data_eq_ignores_runtime_counters() {
        let mut a = ShardData::new();
        let mut b = ShardData::new();
        a.apply_command(10, None, set_cmd(b"k", b"v")).unwrap();
        b.apply_command(10, None, set_cmd(b"k", b"v")).unwrap();

        // Trigger extra error/read/CAS counters on `a` without changing consensus state.
        let _ = a.read(&DataCommand::HGet {
            key: key("k"),
            field: key("f"),
        });
        let _ = a.apply_command(
            10,
            None,
            DataCommand::Set {
                key: key("k"),
                value: key("v2"),
                condition: SetCondition::IfAbsent,
                ttl: TtlSpec::Clear,
                return_prev: false,
            },
        );
        assert!(a.metrics().wrong_type_errors > b.metrics().wrong_type_errors);
        assert!(a.metrics().cas_rejected > b.metrics().cas_rejected);
        assert_eq!(a, b);
        assert_eq!(a.state_digest(), b.state_digest());
    }

    #[test]
    fn test_set_ttl_spec_keep_clear_relative_zero_and_past_absolute() {
        let mut shard = ShardData::new();
        shard
            .apply_command(
                1_000,
                None,
                DataCommand::Set {
                    key: key("k"),
                    value: key("v1"),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::RelativeMs(500),
                    return_prev: false,
                },
            )
            .unwrap();
        // Keep preserves 1_500ms expiry.
        shard
            .apply_command(
                1_100,
                None,
                DataCommand::Set {
                    key: key("k"),
                    value: key("v2"),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Keep,
                    return_prev: false,
                },
            )
            .unwrap();
        assert_eq!(
            shard.entries.get(b"k".as_slice()).unwrap().expires_at_ms,
            Some(1_500)
        );
        // Clear removes expiry.
        shard
            .apply_command(
                1_200,
                None,
                DataCommand::Set {
                    key: key("k"),
                    value: key("v3"),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                },
            )
            .unwrap();
        assert_eq!(
            shard.entries.get(b"k".as_slice()).unwrap().expires_at_ms,
            None
        );
        // RelativeMs(0) deletes existing key immediately on Set and returns prev_value.
        let r_zero = shard
            .apply_command(
                1_300,
                None,
                DataCommand::Set {
                    key: key("k"),
                    value: key("v4"),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::RelativeMs(0),
                    return_prev: true,
                },
            )
            .unwrap();
        assert_eq!(
            r_zero,
            DataResponse::Mutation(MutationResult {
                applied: true,
                version: 0,
                prev_value: Some(DataValue::Bytes(key("v3")))
            })
        );
        assert!(!shard.entries.contains_key(b"k".as_slice()));
    }

    #[test]
    fn test_expire_at_pexpire_at_ttl_pttl_edge_cases() {
        let mut shard = ShardData::new();
        assert_eq!(
            shard
                .read(&DataCommand::Ttl { key: key("absent") })
                .unwrap(),
            DataResponse::Int(-2)
        );
        assert_eq!(
            shard
                .read(&DataCommand::PTtl { key: key("absent") })
                .unwrap(),
            DataResponse::Int(-2)
        );
        shard
            .apply_command(5_000, None, set_cmd(b"k", b"v"))
            .unwrap();
        assert_eq!(
            shard.read(&DataCommand::Ttl { key: key("k") }).unwrap(),
            DataResponse::Int(-1)
        );

        assert_eq!(
            shard
                .apply_command(
                    5_000,
                    None,
                    DataCommand::ExpireAt {
                        key: key("k"),
                        unix_seconds: 12,
                    }
                )
                .unwrap(),
            DataResponse::Bool(true)
        );
        assert_eq!(
            shard.read(&DataCommand::Ttl { key: key("k") }).unwrap(),
            DataResponse::Int(7)
        );
        assert_eq!(
            shard.read(&DataCommand::PTtl { key: key("k") }).unwrap(),
            DataResponse::Int(7_000)
        );

        // Non-positive PExpire immediately removes the live key.
        assert_eq!(
            shard
                .apply_command(
                    5_000,
                    None,
                    DataCommand::PExpire {
                        key: key("k"),
                        milliseconds: -10,
                    }
                )
                .unwrap(),
            DataResponse::Bool(true)
        );
        assert!(!shard.entries.contains_key(b"k".as_slice()));

        // PExpireAt in the past removes live key too.
        shard
            .apply_command(5_000, None, set_cmd(b"k2", b"v"))
            .unwrap();
        assert_eq!(
            shard
                .apply_command(
                    5_000,
                    None,
                    DataCommand::PExpireAt {
                        key: key("k2"),
                        unix_ms: 4_999,
                    }
                )
                .unwrap(),
            DataResponse::Bool(true)
        );
        assert!(!shard.entries.contains_key(b"k2".as_slice()));
    }

    #[test]
    fn test_zset_ties_neg_zero_range_and_rev_range_consistency() {
        let mut shard = ShardData::new();
        shard
            .apply_command(
                1,
                None,
                DataCommand::ZAdd {
                    key: key("z"),
                    options: ZAddOptions::default(),
                    items: vec![
                        (TotalF64::new(-0.0).unwrap(), key("b")),
                        (TotalF64::new(0.0).unwrap(), key("a")),
                        (TotalF64::new(2.0).unwrap(), key("c")),
                    ],
                },
            )
            .unwrap();
        assert_eq!(
            shard
                .read(&DataCommand::ZRange {
                    key: key("z"),
                    start: 0,
                    stop: -1
                })
                .unwrap(),
            DataResponse::ScoredMembers(vec![
                (key("a"), TotalF64::new(0.0).unwrap()),
                (key("b"), TotalF64::new(0.0).unwrap()),
                (key("c"), TotalF64::new(2.0).unwrap()),
            ])
        );
        assert_eq!(
            shard
                .read(&DataCommand::ZRevRange {
                    key: key("z"),
                    start: 0,
                    stop: 1
                })
                .unwrap(),
            DataResponse::ScoredMembers(vec![
                (key("c"), TotalF64::new(2.0).unwrap()),
                (key("b"), TotalF64::new(0.0).unwrap()),
            ])
        );
        assert_eq!(
            shard
                .read(&DataCommand::ZScore {
                    key: key("z"),
                    member: key("b")
                })
                .unwrap(),
            DataResponse::OptScore(Some(TotalF64::new(0.0).unwrap()))
        );
    }

    #[test]
    fn test_zadd_nx_lt_and_zincrby_creation_and_nan_rejection() {
        let mut shard = ShardData::new();
        assert_eq!(
            shard
                .apply_command(
                    1,
                    None,
                    DataCommand::ZIncrBy {
                        key: key("z"),
                        delta: 4.5,
                        member: key("m1")
                    }
                )
                .unwrap(),
            DataResponse::Score(TotalF64::new(4.5).unwrap())
        );
        // LT lowers existing score 4.5 -> 2.0, NX refuses overwrite of m1.
        assert_eq!(
            shard
                .apply_command(
                    2,
                    None,
                    DataCommand::ZAdd {
                        key: key("z"),
                        options: ZAddOptions {
                            lt: true,
                            ch: true,
                            ..Default::default()
                        },
                        items: vec![
                            (TotalF64::new(6.0).unwrap(), key("m1")),
                            (TotalF64::new(2.0).unwrap(), key("m1")),
                        ],
                    }
                )
                .unwrap(),
            DataResponse::Uint(1)
        );
        assert_eq!(
            shard
                .apply_command(
                    3,
                    None,
                    DataCommand::ZAdd {
                        key: key("z"),
                        options: ZAddOptions {
                            nx: true,
                            ..Default::default()
                        },
                        items: vec![
                            (TotalF64::new(100.0).unwrap(), key("m1")),
                            (TotalF64::new(3.0).unwrap(), key("m2")),
                        ],
                    }
                )
                .unwrap(),
            DataResponse::Uint(1)
        );
        assert_eq!(
            shard
                .read(&DataCommand::ZScore {
                    key: key("z"),
                    member: key("m1")
                })
                .unwrap(),
            DataResponse::OptScore(Some(TotalF64::new(2.0).unwrap()))
        );
        assert!(matches!(
            shard.apply_command(
                4,
                None,
                DataCommand::ZIncrBy {
                    key: key("z"),
                    delta: f64::NAN,
                    member: key("m1")
                }
            ),
            Err(DataError::InvalidArgument(_))
        ));
    }

    #[test]
    fn test_noop_mutations_do_not_advance_version() {
        let mut shard = ShardData::new();
        shard
            .apply_command(
                1,
                None,
                DataCommand::HSet {
                    key: key("h"),
                    entries: vec![(key("f"), key("v"))],
                },
            )
            .unwrap();
        shard
            .apply_command(
                2,
                None,
                DataCommand::SAdd {
                    key: key("s"),
                    members: vec![key("m")],
                },
            )
            .unwrap();
        shard
            .apply_command(
                3,
                None,
                DataCommand::ZAdd {
                    key: key("z"),
                    options: ZAddOptions::default(),
                    items: vec![(TotalF64::new(5.0).unwrap(), key("zm"))],
                },
            )
            .unwrap();

        // Identical HSet / HDel missing / SAdd duplicate / SRem missing / ZAdd blocked / ZRem missing
        shard
            .apply_command(
                4,
                None,
                DataCommand::HSet {
                    key: key("h"),
                    entries: vec![(key("f"), key("v"))],
                },
            )
            .unwrap();
        shard
            .apply_command(
                5,
                None,
                DataCommand::HDel {
                    key: key("h"),
                    fields: vec![key("missing")],
                },
            )
            .unwrap();
        shard
            .apply_command(
                6,
                None,
                DataCommand::SAdd {
                    key: key("s"),
                    members: vec![key("m")],
                },
            )
            .unwrap();
        shard
            .apply_command(
                7,
                None,
                DataCommand::SRem {
                    key: key("s"),
                    members: vec![key("missing")],
                },
            )
            .unwrap();
        shard
            .apply_command(
                8,
                None,
                DataCommand::ZAdd {
                    key: key("z"),
                    options: ZAddOptions {
                        gt: true,
                        ..Default::default()
                    },
                    items: vec![(TotalF64::new(1.0).unwrap(), key("zm"))],
                },
            )
            .unwrap();
        shard
            .apply_command(
                9,
                None,
                DataCommand::ZRem {
                    key: key("z"),
                    members: vec![key("missing")],
                },
            )
            .unwrap();

        assert_eq!(shard.entries.get(b"h".as_slice()).unwrap().version, 1);
        assert_eq!(shard.entries.get(b"s".as_slice()).unwrap().version, 1);
        assert_eq!(shard.entries.get(b"z".as_slice()).unwrap().version, 1);
    }

    #[test]
    fn test_dedup_byte_cap_eviction_preserves_later_and_evicts_oldest() {
        let mut shard = ShardData::with_limits(DataModelLimits {
            max_dedup_entries: 100,
            max_dedup_response_bytes: 180,
            max_dedup_clients: 16,
            ..DataModelLimits::default()
        });
        for seq in 1..=6_u64 {
            let val = vec![b'x'; 40];
            shard
                .apply_command(
                    seq,
                    Some(IdempotencyToken {
                        client_id: 1,
                        seq_no: seq,
                    }),
                    DataCommand::GetSet {
                        key: key("k"),
                        value: val,
                    },
                )
                .unwrap();
        }
        assert!(shard.dedup.total_response_bytes <= 180);
        assert!(shard.dedup.client_evicted_watermark(1).is_some());
        assert!(shard.metrics().dedup_evictions > 0);
        // Latest seq must still be cached cleanly and validate structurally.
        assert!(shard.dedup.active.contains_key(&(1, 6)));
        assert!(shard.validate_structural().is_ok());
    }

    #[test]
    fn test_wrong_type_and_overflow_metrics_accuracy() {
        let mut shard = ShardData::new();
        shard
            .apply_command(
                1,
                None,
                DataCommand::Set {
                    key: key("num"),
                    value: i64::MAX.to_string().into_bytes(),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                },
            )
            .unwrap();
        assert_eq!(
            shard
                .apply_command(2, None, DataCommand::Incr { key: key("num") })
                .unwrap_err(),
            DataError::IntegerOverflow
        );
        assert_eq!(
            shard
                .apply_command(3, None, DataCommand::LLen { key: key("num") })
                .unwrap_err(),
            DataError::WrongType
        );
        let m = shard.metrics();
        assert_eq!(m.overflow_errors, 1);
        assert_eq!(m.wrong_type_errors, 1);
    }

    #[test]
    fn test_requires_default_idempotency_classification() {
        let k = key("k");
        let reads = [
            DataCommand::Get { key: k.clone() },
            DataCommand::GetWithMeta { key: k.clone() },
            DataCommand::Inspect { key: k.clone() },
            DataCommand::StrLen { key: k.clone() },
            DataCommand::Exists { key: k.clone() },
            DataCommand::Type { key: k.clone() },
            DataCommand::GetInt { key: k.clone() },
            DataCommand::HGet {
                key: k.clone(),
                field: key("f"),
            },
            DataCommand::HmGet {
                key: k.clone(),
                fields: vec![key("f")],
            },
            DataCommand::HGetAll { key: k.clone() },
            DataCommand::HLen { key: k.clone() },
            DataCommand::HExists {
                key: k.clone(),
                field: key("f"),
            },
            DataCommand::LIndex {
                key: k.clone(),
                index: 0,
            },
            DataCommand::LRange {
                key: k.clone(),
                start: 0,
                stop: -1,
            },
            DataCommand::LLen { key: k.clone() },
            DataCommand::SIsMember {
                key: k.clone(),
                member: key("m"),
            },
            DataCommand::SMembers { key: k.clone() },
            DataCommand::SCard { key: k.clone() },
            DataCommand::ZScore {
                key: k.clone(),
                member: key("m"),
            },
            DataCommand::ZRank {
                key: k.clone(),
                member: key("m"),
            },
            DataCommand::ZRevRank {
                key: k.clone(),
                member: key("m"),
            },
            DataCommand::ZRange {
                key: k.clone(),
                start: 0,
                stop: -1,
            },
            DataCommand::ZRevRange {
                key: k.clone(),
                start: 0,
                stop: -1,
            },
            DataCommand::ZRangeByScore {
                key: k.clone(),
                min: ScoreBound::Unbounded,
                max: ScoreBound::Unbounded,
                offset: 0,
                count: None,
            },
            DataCommand::ZRevRangeByScore {
                key: k.clone(),
                max: ScoreBound::Unbounded,
                min: ScoreBound::Unbounded,
                offset: 0,
                count: None,
            },
            DataCommand::ZCard { key: k.clone() },
            DataCommand::Ttl { key: k.clone() },
            DataCommand::PTtl { key: k.clone() },
        ];
        for op in reads {
            assert!(op.is_read_only());
            assert!(!op.requires_default_idempotency(), "{op:?}");
        }

        let idempotent_writes = [
            DataCommand::Set {
                key: k.clone(),
                value: key("v"),
                condition: SetCondition::Always,
                ttl: TtlSpec::Clear,
                return_prev: false,
            },
            DataCommand::Del {
                key: k.clone(),
                condition: DeleteCondition::Always,
                return_prev: false,
            },
            DataCommand::HSet {
                key: k.clone(),
                entries: vec![(key("f"), key("v"))],
            },
            DataCommand::HDel {
                key: k.clone(),
                fields: vec![key("f")],
            },
            DataCommand::SAdd {
                key: k.clone(),
                members: vec![key("m")],
            },
            DataCommand::SRem {
                key: k.clone(),
                members: vec![key("m")],
            },
            DataCommand::ZAdd {
                key: k.clone(),
                options: ZAddOptions::default(),
                items: vec![(TotalF64::new(1.0).unwrap(), key("m"))],
            },
            DataCommand::ZRem {
                key: k.clone(),
                members: vec![key("m")],
            },
            DataCommand::Expire {
                key: k.clone(),
                seconds: 5,
            },
            DataCommand::PExpire {
                key: k.clone(),
                milliseconds: 5_000,
            },
            DataCommand::ExpireAt {
                key: k.clone(),
                unix_seconds: 100,
            },
            DataCommand::PExpireAt {
                key: k.clone(),
                unix_ms: 100_000,
            },
            DataCommand::Persist { key: k.clone() },
        ];
        for op in &idempotent_writes {
            assert!(!op.is_read_only());
            assert!(!op.requires_default_idempotency(), "{op:?}");
        }

        let non_idempotent_writes = [
            DataCommand::Set {
                key: k.clone(),
                value: key("v"),
                condition: SetCondition::IfAbsent,
                ttl: TtlSpec::Clear,
                return_prev: false,
            },
            DataCommand::Set {
                key: k.clone(),
                value: key("v"),
                condition: SetCondition::IfPresent,
                ttl: TtlSpec::Clear,
                return_prev: false,
            },
            DataCommand::Set {
                key: k.clone(),
                value: key("v"),
                condition: SetCondition::IfVersion(1),
                ttl: TtlSpec::Clear,
                return_prev: false,
            },
            DataCommand::Set {
                key: k.clone(),
                value: key("v"),
                condition: SetCondition::IfValueEq(key("old")),
                ttl: TtlSpec::Clear,
                return_prev: false,
            },
            DataCommand::Set {
                key: k.clone(),
                value: key("v"),
                condition: SetCondition::Always,
                ttl: TtlSpec::Clear,
                return_prev: true,
            },
            DataCommand::Del {
                key: k.clone(),
                condition: DeleteCondition::IfVersion(1),
                return_prev: false,
            },
            DataCommand::Del {
                key: k.clone(),
                condition: DeleteCondition::IfValueEq(key("old")),
                return_prev: false,
            },
            DataCommand::Del {
                key: k.clone(),
                condition: DeleteCondition::Always,
                return_prev: true,
            },
            DataCommand::GetSet {
                key: k.clone(),
                value: key("v"),
            },
            DataCommand::Append {
                key: k.clone(),
                suffix: key("x"),
            },
            DataCommand::Incr { key: k.clone() },
            DataCommand::Decr { key: k.clone() },
            DataCommand::IncrBy {
                key: k.clone(),
                delta: 3,
            },
            DataCommand::DecrBy {
                key: k.clone(),
                delta: 3,
            },
            DataCommand::HIncrBy {
                key: k.clone(),
                field: key("f"),
                delta: 2,
            },
            DataCommand::LPush {
                key: k.clone(),
                values: vec![key("x")],
            },
            DataCommand::RPush {
                key: k.clone(),
                values: vec![key("x")],
            },
            DataCommand::LPop {
                key: k.clone(),
                count: 1,
            },
            DataCommand::RPop {
                key: k.clone(),
                count: 1,
            },
            DataCommand::ZIncrBy {
                key: k.clone(),
                delta: 1.5,
                member: key("m"),
            },
        ];
        for op in &non_idempotent_writes {
            assert!(!op.is_read_only());
            assert!(op.requires_default_idempotency(), "{op:?}");
        }

        // Explicit token is still honored on unconditionally idempotent writes.
        let mut shard = ShardData::new();
        let explicit_tok = IdempotencyToken {
            client_id: 9,
            seq_no: 1,
        };
        assert_eq!(
            shard
                .apply_command(10, Some(explicit_tok), idempotent_writes[0].clone())
                .unwrap(),
            DataResponse::Mutation(MutationResult {
                applied: true,
                version: 1,
                prev_value: None,
            })
        );
        assert_eq!(
            shard
                .apply_command(20, Some(explicit_tok), idempotent_writes[0].clone())
                .unwrap(),
            DataResponse::Mutation(MutationResult {
                applied: true,
                version: 1,
                prev_value: None,
            })
        );
        assert_eq!(shard.metrics().dedup_hits, 1);
    }

    #[test]
    fn test_idempotency_session_token_allocation_and_replay() {
        let session = IdempotencySession::new(77, 10);
        assert_eq!(session.client_id(), 77);
        assert_eq!(session.peek_next_seq_no(), 10);

        let read = DataCommand::Get { key: key("k") };
        let plain_set = set_cmd(b"k", b"v");
        let plain_del = DataCommand::Del {
            key: key("k"),
            condition: DeleteCondition::Always,
            return_prev: false,
        };
        assert_eq!(session.token_for_command(&read), None);
        assert_eq!(session.token_for_command(&plain_set), None);
        assert_eq!(session.token_for_command(&plain_del), None);
        assert_eq!(session.peek_next_seq_no(), 10);

        let direct = session.next_token();
        assert_eq!(
            direct,
            IdempotencyToken {
                client_id: 77,
                seq_no: 10
            }
        );
        assert_eq!(session.peek_next_seq_no(), 11);

        let incr = DataCommand::Incr { key: key("cnt") };
        let tok_incr = session
            .token_for_command(&incr)
            .expect("Incr must allocate token");
        assert_eq!(
            tok_incr,
            IdempotencyToken {
                client_id: 77,
                seq_no: 11
            }
        );
        assert_eq!(session.peek_next_seq_no(), 12);

        let cas = DataCommand::Set {
            key: key("cas"),
            value: key("v"),
            condition: SetCondition::IfAbsent,
            ttl: TtlSpec::Clear,
            return_prev: false,
        };
        let tok_cas = session
            .token_for_command(&cas)
            .expect("CAS Set must allocate token");
        assert_eq!(
            tok_cas,
            IdempotencyToken {
                client_id: 77,
                seq_no: 12
            }
        );
        assert_eq!(session.peek_next_seq_no(), 13);

        // Starting from 0 is preserved explicitly.
        let zero_session = IdempotencySession::new(88, 0);
        assert_eq!(zero_session.peek_next_seq_no(), 0);
        assert_eq!(
            zero_session.next_token(),
            IdempotencyToken {
                client_id: 88,
                seq_no: 0
            }
        );
        assert_eq!(zero_session.peek_next_seq_no(), 1);

        // Replaying captured session token deduplicates cleanly.
        let mut shard = ShardData::new();
        assert_eq!(
            shard
                .apply_command(100, Some(tok_incr), incr.clone())
                .unwrap(),
            DataResponse::Int(1)
        );
        assert_eq!(
            shard.apply_command(200, Some(tok_incr), incr).unwrap(),
            DataResponse::Int(1)
        );
        assert_eq!(shard.metrics().dedup_hits, 1);
    }

    #[test]
    fn test_metrics_snapshot_series_matches_schema_and_values() {
        assert_eq!(DataModelMetricsSnapshot::SERIES_COUNT, 22);
        let snap = DataModelMetricsSnapshot {
            keys_bytes: 1,
            keys_int64: 2,
            keys_hash: 3,
            keys_list: 4,
            keys_set: 5,
            keys_zset: 6,
            logical_bytes: 1234,
            logical_clock_ms: 5678,
            lazy_expirations: 7,
            active_expirations: 8,
            cas_attempts: 9,
            cas_succeeded: 6,
            cas_rejected: 3,
            wrong_type_errors: 10,
            overflow_errors: 11,
            limit_exceeded_errors: 12,
            dedup_entries: 13,
            dedup_bytes: 2048,
            dedup_hits: 14,
            dedup_conflicts: 15,
            dedup_window_expired: 16,
            dedup_evictions: 17,
        };
        let series = snap.series();
        assert_eq!(series.len(), DataModelMetricsSnapshot::SERIES_COUNT);

        let json_obj = serde_json::to_value(&snap).unwrap();
        let map = json_obj.as_object().unwrap();
        assert_eq!(map.len(), DataModelMetricsSnapshot::SERIES_COUNT);

        let mut seen = BTreeSet::new();
        for (name, val) in series {
            assert!(seen.insert(name), "duplicate series name {name}");
            assert_eq!(map.get(name).and_then(|v| v.as_u64()), Some(val));
        }
        assert_eq!(seen.len(), 22);
    }
}
