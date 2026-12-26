//! Unified ordered shard index candidates for ADR 0004 evaluation.
//!
//! Provides two comparable single-writer / multi-reader in-tree indexes with
//! zero external crate additions (`std` only):
//! - [`CompactBTreeSeqlockIndex`]: `#[repr(align(64))]` odd/even `ShardVersion`
//!   seqlock + `std::sync::RwLock<BTreeMap<Box<[u8]>, OrderedValueEntry>>`.
//! - [`ConcurrentSkipListSeqlockIndex`]: `#[repr(align(64))]` SWMR skip-list
//!   with lock-free multi-reader `AtomicPtr` tower traversal, collision-free
//!   per-thread registered epoch reclamation (`VecDeque<(u64, RetiredItem)>`),
//!   and odd/even `ShardVersion` seqlock for atomic batch visibility.

use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::ops::Bound;
use std::ptr;
use std::sync::atomic::{fence, AtomicBool, AtomicPtr, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex, RwLock, Weak};
use std::thread;
use std::time::Instant;

use serde_derive::{Deserialize, Serialize};

use crate::data_model::ValueType;

#[derive(Default)]
struct FxBuildHasher;

struct FxHasher(u64);

const FX_SEED: u64 = 0x517cc1b727220a95;

impl std::hash::BuildHasher for FxBuildHasher {
    type Hasher = FxHasher;
    #[inline]
    fn build_hasher(&self) -> Self::Hasher {
        FxHasher(0)
    }
}

impl std::hash::Hasher for FxHasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }
    #[inline]
    fn write(&mut self, mut bytes: &[u8]) {
        let mut h = self.0;
        while bytes.len() >= 8 {
            let w = u64::from_ne_bytes(bytes[..8].try_into().unwrap());
            h = (h.rotate_left(5) ^ w).wrapping_mul(FX_SEED);
            bytes = &bytes[8..];
        }
        if bytes.len() >= 4 {
            let w = u32::from_ne_bytes(bytes[..4].try_into().unwrap()) as u64;
            h = (h.rotate_left(5) ^ w).wrapping_mul(FX_SEED);
            bytes = &bytes[4..];
        }
        if bytes.len() >= 2 {
            let w = u16::from_ne_bytes(bytes[..2].try_into().unwrap()) as u64;
            h = (h.rotate_left(5) ^ w).wrapping_mul(FX_SEED);
            bytes = &bytes[2..];
        }
        if let Some(&b) = bytes.first() {
            h = (h.rotate_left(5) ^ b as u64).wrapping_mul(FX_SEED);
        }
        self.0 = h;
    }
}

type FxHashMap<K, V> = HashMap<K, V, FxBuildHasher>;

pub const SKIPLIST_MAX_HEIGHT: usize = 20;
const DEFAULT_RECLAIM_COUNT_THRESHOLD: usize = 64;
const DEFAULT_RECLAIM_BYTES_THRESHOLD: usize = 64 * 1024;

static NEXT_INDEX_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OrderedValueEntry {
    pub value_type: ValueType,
    pub version: u64,
    pub expires_at_ms: Option<u64>,
    pub value: Vec<u8>,
}

impl OrderedValueEntry {
    /// Matches `EntryRecord::is_expired` (`src/data_model.rs:727`).
    #[inline]
    pub fn is_expired(&self, as_of_ts_ms: u64) -> bool {
        self.expires_at_ms.is_some_and(|exp| as_of_ts_ms >= exp)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum OrderedWriteOp {
    Put {
        key: Vec<u8>,
        entry: OrderedValueEntry,
    },
    Delete {
        key: Vec<u8>,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OrderedScanItem {
    pub key: Vec<u8>,
    pub value_type: ValueType,
    pub version: u64,
    pub value: Option<Vec<u8>>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct OrderedIndexMetrics {
    pub live_keys: usize,
    pub live_logical_bytes: usize,
    pub retired_bytes: usize,
    pub seqlock_retries: u64,
    pub reclaimed_nodes: u64,
}

pub trait OrderedShardIndex: Send + Sync {
    fn get_into(&self, key: &[u8], as_of_ts_ms: u64, out: &mut Vec<u8>) -> bool;
    fn put(&self, key: Vec<u8>, entry: OrderedValueEntry);
    fn delete(&self, key: &[u8]) -> bool;
    fn apply_batch(&self, ops: &[OrderedWriteOp]);
    fn scan_range(
        &self,
        start_key: &[u8],
        end_key: Option<&[u8]>,
        as_of_ts_ms: u64,
        limit: usize,
        include_values: bool,
    ) -> (Vec<OrderedScanItem>, Option<Vec<u8>>);
    fn len(&self) -> usize;
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    fn live_logical_bytes(&self) -> usize;
    fn retired_bytes(&self) -> usize;
    fn metrics(&self) -> OrderedIndexMetrics;
}

/// Cache-line-aligned odd/even shard version seqlock with fail-closed poisoning
/// on writer panic unwind so half-applied atomic batches are never published.
#[repr(align(64))]
struct ShardVersion {
    seq: AtomicU64,
    poisoned: AtomicBool,
}

impl ShardVersion {
    const fn new() -> Self {
        Self {
            seq: AtomicU64::new(0),
            poisoned: AtomicBool::new(false),
        }
    }

    #[inline]
    fn assert_not_poisoned(&self) {
        assert!(
            !self.poisoned.load(Ordering::Acquire),
            "ordered shard index poisoned after prior writer panic"
        );
    }

    #[inline]
    fn load_even_or_retry(&self, retries: &AtomicU64) -> u64 {
        loop {
            self.assert_not_poisoned();
            let s = self.seq.load(Ordering::Acquire);
            if s & 1 == 0 {
                return s;
            }
            retries.fetch_add(1, Ordering::Relaxed);
            std::hint::spin_loop();
        }
    }

    #[inline]
    fn validate(&self, start_seq: u64) -> bool {
        self.assert_not_poisoned();
        self.seq.load(Ordering::Acquire) == start_seq
    }
}

struct VersionWriteGuard<'a> {
    version: &'a ShardVersion,
    completed: bool,
}

impl<'a> VersionWriteGuard<'a> {
    #[inline]
    fn enter(version: &'a ShardVersion) -> Self {
        version.assert_not_poisoned();
        // AcqRel prevents subsequent writes from hoisting above the odd bump.
        version.seq.fetch_add(1, Ordering::AcqRel);
        Self {
            version,
            completed: false,
        }
    }

    #[inline]
    fn commit(mut self) {
        self.completed = true;
    }
}

impl Drop for VersionWriteGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        if !self.completed {
            // Mark poisoned before restoring seq to even so readers fail closed
            // immediately instead of spinning forever or accepting partial state.
            self.version.poisoned.store(true, Ordering::Release);
        }
        // Release publishes all preceding writes before returning seq to even.
        self.version.seq.fetch_add(1, Ordering::Release);
    }
}

// ---------------------------------------------------------------------------
// Candidate A: CompactBTreeSeqlockIndex
// ---------------------------------------------------------------------------

#[repr(align(64))]
pub struct CompactBTreeSeqlockIndex {
    version: ShardVersion,
    inner: RwLock<BTreeMap<Box<[u8]>, OrderedValueEntry>>,
    live_keys: AtomicUsize,
    live_logical_bytes: AtomicUsize,
    seqlock_retries: AtomicU64,
}

impl Default for CompactBTreeSeqlockIndex {
    fn default() -> Self {
        Self::new()
    }
}

impl CompactBTreeSeqlockIndex {
    pub fn new() -> Self {
        Self {
            version: ShardVersion::new(),
            inner: RwLock::new(BTreeMap::new()),
            live_keys: AtomicUsize::new(0),
            live_logical_bytes: AtomicUsize::new(0),
            seqlock_retries: AtomicU64::new(0),
        }
    }

    fn put_locked(
        map: &mut BTreeMap<Box<[u8]>, OrderedValueEntry>,
        live_keys: &AtomicUsize,
        live_logical_bytes: &AtomicUsize,
        key: Vec<u8>,
        entry: OrderedValueEntry,
    ) {
        let key_len = key.len();
        let new_val_len = entry.value.len();
        if let Some(existing) = map.get_mut(key.as_slice()) {
            let old_val_len = existing.value.len();
            *existing = entry;
            let cur = live_logical_bytes.load(Ordering::Relaxed);
            let next = cur
                .checked_sub(old_val_len)
                .and_then(|v| v.checked_add(new_val_len))
                .expect("btree live_logical_bytes arithmetic overflow");
            live_logical_bytes.store(next, Ordering::Release);
        } else {
            map.insert(key.into_boxed_slice(), entry);
            live_keys.fetch_add(1, Ordering::Release);
            let cur = live_logical_bytes.load(Ordering::Relaxed);
            let next = cur
                .checked_add(key_len)
                .and_then(|v| v.checked_add(new_val_len))
                .expect("btree live_logical_bytes arithmetic overflow");
            live_logical_bytes.store(next, Ordering::Release);
        }
    }

    fn delete_locked(
        map: &mut BTreeMap<Box<[u8]>, OrderedValueEntry>,
        live_keys: &AtomicUsize,
        live_logical_bytes: &AtomicUsize,
        key: &[u8],
    ) -> bool {
        if let Some(old) = map.remove(key) {
            live_keys.fetch_sub(1, Ordering::Release);
            let delta = key
                .len()
                .checked_add(old.value.len())
                .expect("btree delete byte size overflow");
            let cur = live_logical_bytes.load(Ordering::Relaxed);
            let next = cur
                .checked_sub(delta)
                .expect("btree live_logical_bytes underflow");
            live_logical_bytes.store(next, Ordering::Release);
            true
        } else {
            false
        }
    }
}

impl OrderedShardIndex for CompactBTreeSeqlockIndex {
    fn get_into(&self, key: &[u8], as_of_ts_ms: u64, out: &mut Vec<u8>) -> bool {
        let orig_len = out.len();
        loop {
            let s1 = self.version.load_even_or_retry(&self.seqlock_retries);
            let found = {
                let guard = self.inner.read().expect("btree lock poisoned");
                match guard.get(key) {
                    Some(entry) if !entry.is_expired(as_of_ts_ms) => {
                        out.extend_from_slice(&entry.value);
                        true
                    }
                    _ => false,
                }
            };
            if self.version.validate(s1) {
                return found;
            }
            out.truncate(orig_len);
            self.seqlock_retries.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn put(&self, key: Vec<u8>, entry: OrderedValueEntry) {
        let mut guard = self.inner.write().expect("btree lock poisoned");
        let ver = VersionWriteGuard::enter(&self.version);
        Self::put_locked(&mut guard, &self.live_keys, &self.live_logical_bytes, key, entry);
        ver.commit();
    }

    fn delete(&self, key: &[u8]) -> bool {
        let mut guard = self.inner.write().expect("btree lock poisoned");
        let ver = VersionWriteGuard::enter(&self.version);
        let removed = Self::delete_locked(&mut guard, &self.live_keys, &self.live_logical_bytes, key);
        ver.commit();
        removed
    }

    fn apply_batch(&self, ops: &[OrderedWriteOp]) {
        if ops.is_empty() {
            return;
        }
        let mut guard = self.inner.write().expect("btree lock poisoned");
        let ver = VersionWriteGuard::enter(&self.version);
        for op in ops {
            match op {
                OrderedWriteOp::Put { key, entry } => Self::put_locked(
                    &mut guard,
                    &self.live_keys,
                    &self.live_logical_bytes,
                    key.clone(),
                    entry.clone(),
                ),
                OrderedWriteOp::Delete { key } => {
                    Self::delete_locked(&mut guard, &self.live_keys, &self.live_logical_bytes, key);
                }
            }
        }
        ver.commit();
    }

    fn scan_range(
        &self,
        start_key: &[u8],
        end_key: Option<&[u8]>,
        as_of_ts_ms: u64,
        limit: usize,
        include_values: bool,
    ) -> (Vec<OrderedScanItem>, Option<Vec<u8>>) {
        if limit == 0 || end_key.is_some_and(|e| start_key >= e) {
            return (Vec::new(), None);
        }
        let end_bound = match end_key {
            Some(e) => Bound::Excluded(e),
            None => Bound::Unbounded,
        };
        loop {
            let s1 = self.version.load_even_or_retry(&self.seqlock_retries);
            let mut items = Vec::with_capacity(limit.min(1024));
            let mut next_start = None;
            {
                let guard = self.inner.read().expect("btree lock poisoned");
                for (k, entry) in guard.range::<[u8], _>((Bound::Included(start_key), end_bound)) {
                    if entry.is_expired(as_of_ts_ms) {
                        continue;
                    }
                    if items.len() == limit {
                        next_start = Some(k.to_vec());
                        break;
                    }
                    items.push(OrderedScanItem {
                        key: k.to_vec(),
                        value_type: entry.value_type,
                        version: entry.version,
                        value: include_values.then(|| entry.value.clone()),
                    });
                }
            }
            if self.version.validate(s1) {
                return (items, next_start);
            }
            self.seqlock_retries.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn len(&self) -> usize {
        self.live_keys.load(Ordering::Acquire)
    }

    fn live_logical_bytes(&self) -> usize {
        self.live_logical_bytes.load(Ordering::Acquire)
    }

    fn retired_bytes(&self) -> usize {
        0
    }

    fn metrics(&self) -> OrderedIndexMetrics {
        OrderedIndexMetrics {
            live_keys: self.len(),
            live_logical_bytes: self.live_logical_bytes(),
            retired_bytes: 0,
            seqlock_retries: self.seqlock_retries.load(Ordering::Relaxed),
            reclaimed_nodes: 0,
        }
    }
}

// ---------------------------------------------------------------------------
// Candidate B: ConcurrentSkipListSeqlockIndex
// ---------------------------------------------------------------------------

#[repr(align(64))]
struct ReaderSlot {
    epoch: AtomicU64,
    in_use: AtomicBool,
}

impl ReaderSlot {
    fn new() -> Self {
        Self {
            epoch: AtomicU64::new(0),
            in_use: AtomicBool::new(true),
        }
    }
}

struct ReaderRegistry {
    slots: RwLock<Vec<Arc<ReaderSlot>>>,
    free: Mutex<Vec<usize>>,
}

impl ReaderRegistry {
    fn new() -> Self {
        Self {
            slots: RwLock::new(Vec::new()),
            free: Mutex::new(Vec::new()),
        }
    }

    fn acquire(&self) -> (usize, Arc<ReaderSlot>) {
        if let Some(idx) = self.free.lock().unwrap_or_else(|e| e.into_inner()).pop() {
            let slots = self.slots.read().unwrap_or_else(|e| e.into_inner());
            let slot = Arc::clone(&slots[idx]);
            slot.epoch.store(0, Ordering::Release);
            slot.in_use.store(true, Ordering::Release);
            return (idx, slot);
        }
        let mut slots = self.slots.write().unwrap_or_else(|e| e.into_inner());
        let idx = slots.len();
        let slot = Arc::new(ReaderSlot::new());
        slots.push(Arc::clone(&slot));
        (idx, slot)
    }

    fn release(&self, idx: usize) {
        let slots = self.slots.read().unwrap_or_else(|e| e.into_inner());
        if let Some(slot) = slots.get(idx) {
            slot.epoch.store(0, Ordering::Release);
            slot.in_use.store(false, Ordering::Release);
        }
        drop(slots);
        self.free.lock().unwrap_or_else(|e| e.into_inner()).push(idx);
    }

    fn min_active_epoch(&self) -> u64 {
        let slots = self.slots.read().unwrap_or_else(|e| e.into_inner());
        let mut min_epoch = u64::MAX;
        for slot in slots.iter() {
            let e = slot.epoch.load(Ordering::Acquire);
            if e != 0 && e < min_epoch {
                min_epoch = e;
            }
        }
        min_epoch
    }
}

struct ThreadSlotHandle {
    registry: Weak<ReaderRegistry>,
    slot_idx: usize,
    slot: Arc<ReaderSlot>,
    depth: usize,
}

impl Drop for ThreadSlotHandle {
    fn drop(&mut self) {
        self.slot.epoch.store(0, Ordering::Release);
        if let Some(registry) = self.registry.upgrade() {
            registry.release(self.slot_idx);
        }
    }
}

thread_local! {
    static THREAD_READER_SLOTS: RefCell<HashMap<u64, ThreadSlotHandle>> = RefCell::new(HashMap::new());
}

struct SkipNode {
    key: Box<[u8]>,
    value: AtomicPtr<OrderedValueEntry>,
    height: usize,
    next: Box<[AtomicPtr<SkipNode>]>,
}

impl SkipNode {
    fn sentinel() -> Box<Self> {
        let next = (0..SKIPLIST_MAX_HEIGHT)
            .map(|_| AtomicPtr::new(ptr::null_mut()))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Box::new(Self {
            key: Box::new([]),
            value: AtomicPtr::new(ptr::null_mut()),
            height: SKIPLIST_MAX_HEIGHT,
            next,
        })
    }

    fn new(key: Vec<u8>, value_ptr: *mut OrderedValueEntry, height: usize) -> Box<Self> {
        let next = (0..height)
            .map(|_| AtomicPtr::new(ptr::null_mut()))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Box::new(Self {
            key: key.into_boxed_slice(),
            value: AtomicPtr::new(value_ptr),
            height,
            next,
        })
    }
}

enum RetiredItem {
    Node {
        ptr: *mut SkipNode,
        logical_bytes: usize,
    },
    Value {
        ptr: *mut OrderedValueEntry,
        logical_bytes: usize,
    },
}

// SAFETY: Every `RetiredItem` owns an allocation that has been logically replaced
// or fully unlinked from the skip-list under `writer` before insertion into
// `WriterState::retired`. No thread ever mutates the allocation again, and the
// raw pointer is only converted back with `Box::from_raw` under `writer` once
// quiescent epoch reclamation confirms no reader holds an epoch `<= retire_epoch`,
// or during exclusive `&mut self` `Drop`. Keeping raw pointers avoids Stacked/Tree
// Borrows aliasing violations while concurrent readers hold shared references.
unsafe impl Send for RetiredItem {}

impl RetiredItem {
    fn logical_bytes(&self) -> usize {
        match self {
            Self::Node { logical_bytes, .. } | Self::Value { logical_bytes, .. } => *logical_bytes,
        }
    }

    fn is_node(&self) -> bool {
        matches!(self, Self::Node { .. })
    }

    /// Reclaim the retired heap allocation.
    ///
    /// # Safety
    /// Caller must guarantee no thread holds a reference to `ptr` (either
    /// quiescent epoch check passed `retire_epoch < min_active_epoch`, or
    /// called from `ConcurrentSkipListSeqlockIndex::drop(&mut self)`).
    unsafe fn reclaim(self) {
        match self {
            Self::Node { ptr, .. } => {
                // SAFETY: guaranteed by caller; value pointer was retired separately.
                drop(unsafe { Box::from_raw(ptr) });
            }
            Self::Value { ptr, .. } => {
                // SAFETY: guaranteed by caller.
                drop(unsafe { Box::from_raw(ptr) });
            }
        }
    }
}

struct WriterState {
    rng_state: u64,
    retired: VecDeque<(u64, RetiredItem)>,
}

impl WriterState {
    fn new(seed: u64) -> Self {
        let non_zero = if seed == 0 { 0x9e37_79b9_7f4a_7c15 } else { seed };
        Self {
            rng_state: non_zero,
            retired: VecDeque::new(),
        }
    }

    fn random_height(&mut self) -> usize {
        let mut x = self.rng_state;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.rng_state = x;
        let bits = x.wrapping_mul(0x2545_f491_4f6c_dd1d);
        let mut height = 1;
        let mut shift = 0;
        // Geometric p = 1/2 up to SKIPLIST_MAX_HEIGHT.
        while height < SKIPLIST_MAX_HEIGHT && ((bits >> shift) & 1) == 1 {
            height += 1;
            shift += 1;
        }
        height
    }
}

struct ReaderGuard {
    index_id: u64,
}

impl Drop for ReaderGuard {
    fn drop(&mut self) {
        THREAD_READER_SLOTS.with(|cell| {
            let mut map = cell.borrow_mut();
            if let Some(handle) = map.get_mut(&self.index_id) {
                debug_assert!(handle.depth > 0);
                handle.depth -= 1;
                if handle.depth == 0 {
                    // Release unpin once outermost re-entrant guard exits.
                    handle.slot.epoch.store(0, Ordering::Release);
                }
            }
        });
    }
}

#[repr(align(64))]
pub struct ConcurrentSkipListSeqlockIndex {
    index_id: u64,
    version: ShardVersion,
    head: Box<SkipNode>,
    readers: Arc<ReaderRegistry>,
    global_epoch: AtomicU64,
    writer: Mutex<WriterState>,
    live_keys: AtomicUsize,
    live_logical_bytes: AtomicUsize,
    retired_bytes: AtomicUsize,
    seqlock_retries: AtomicU64,
    reclaimed_nodes: AtomicU64,
}

impl Default for ConcurrentSkipListSeqlockIndex {
    fn default() -> Self {
        Self::new()
    }
}

impl ConcurrentSkipListSeqlockIndex {
    pub fn new() -> Self {
        Self::with_seed(0x51a7_c0de_f00d_beef)
    }

    pub fn with_seed(seed: u64) -> Self {
        Self {
            index_id: NEXT_INDEX_ID.fetch_add(1, Ordering::Relaxed),
            version: ShardVersion::new(),
            head: SkipNode::sentinel(),
            readers: Arc::new(ReaderRegistry::new()),
            // Start at 1 so 0 is unambiguously reserved for unpinned ReaderSlots.
            global_epoch: AtomicU64::new(1),
            writer: Mutex::new(WriterState::new(seed)),
            live_keys: AtomicUsize::new(0),
            live_logical_bytes: AtomicUsize::new(0),
            retired_bytes: AtomicUsize::new(0),
            seqlock_retries: AtomicU64::new(0),
            reclaimed_nodes: AtomicU64::new(0),
        }
    }

    #[inline]
    fn enter_reader(&self) -> ReaderGuard {
        let index_id = self.index_id;
        THREAD_READER_SLOTS.with(|cell| {
            let mut map = cell.borrow_mut();
            if !map.contains_key(&index_id) {
                map.retain(|_, h| h.depth > 0 || h.registry.strong_count() > 0);
                let (slot_idx, slot) = self.readers.acquire();
                map.insert(
                    index_id,
                    ThreadSlotHandle {
                        registry: Arc::downgrade(&self.readers),
                        slot_idx,
                        slot,
                        depth: 0,
                    },
                );
            }
            let handle = map.get_mut(&index_id).expect("reader slot inserted");
            if handle.depth == 0 {
                // Dekker-fenced loop handles arbitrarily many concurrent epoch bumps.
                loop {
                    let e = self.global_epoch.load(Ordering::Acquire);
                    handle.slot.epoch.store(e, Ordering::Release);
                    fence(Ordering::SeqCst);
                    if self.global_epoch.load(Ordering::Acquire) == e {
                        break;
                    }
                }
            }
            handle.depth += 1;
        });
        ReaderGuard { index_id }
    }

    fn reclaim_locked(&self, writer: &mut WriterState) -> usize {
        if writer.retired.is_empty() {
            return 0;
        }
        // Advance epoch with AcqRel then SeqCst fence (Dekker pairing with reader enter()).
        self.global_epoch.fetch_add(1, Ordering::AcqRel);
        fence(Ordering::SeqCst);
        let min_active = self.readers.min_active_epoch();
        let mut reclaimed = 0usize;
        while let Some((retire_epoch, _)) = writer.retired.front() {
            if *retire_epoch >= min_active {
                break;
            }
            let (_, item) = writer.retired.pop_front().expect("checked front");
            let bytes = item.logical_bytes();
            let is_node = item.is_node();
            // SAFETY: `retire_epoch < min_active` ensures no active reader entered
            // before the unlink/swap and epoch bump that preceded retirement.
            unsafe { item.reclaim() };
            let cur_ret = self.retired_bytes.load(Ordering::Relaxed);
            self.retired_bytes.store(
                cur_ret
                    .checked_sub(bytes)
                    .expect("skiplist retired_bytes underflow"),
                Ordering::Release,
            );
            if is_node {
                self.reclaimed_nodes.fetch_add(1, Ordering::Relaxed);
            }
            reclaimed += 1;
        }
        reclaimed
    }

    /// Explicitly attempt quiescent reclamation of retired nodes/values.
    pub fn try_reclaim(&self) -> usize {
        let mut writer = self.writer.lock().expect("skiplist writer lock poisoned");
        self.reclaim_locked(&mut writer)
    }

    pub fn reclaimed_nodes(&self) -> u64 {
        self.reclaimed_nodes.load(Ordering::Relaxed)
    }

    pub fn current_epoch(&self) -> u64 {
        self.global_epoch.load(Ordering::Acquire)
    }

    fn maybe_reclaim_locked(&self, writer: &mut WriterState) {
        if writer.retired.len() >= DEFAULT_RECLAIM_COUNT_THRESHOLD
            || self.retired_bytes.load(Ordering::Relaxed) >= DEFAULT_RECLAIM_BYTES_THRESHOLD
        {
            self.reclaim_locked(writer);
        }
    }

    fn find_preds_locked(&self, key: &[u8]) -> ([*const SkipNode; SKIPLIST_MAX_HEIGHT], *mut SkipNode) {
        let mut preds: [*const SkipNode; SKIPLIST_MAX_HEIGHT] = [ptr::null(); SKIPLIST_MAX_HEIGHT];
        let mut curr: *const SkipNode = &*self.head;
        for level in (0..SKIPLIST_MAX_HEIGHT).rev() {
            loop {
                // SAFETY: caller holds `writer`, so no concurrent writer mutates links
                // or frees nodes while traversing.
                let next = unsafe { (*curr).next[level].load(Ordering::Relaxed) };
                if next.is_null() {
                    break;
                }
                // SAFETY: `next` is a live node in the skip-list owned by `self`.
                let next_key = unsafe { &(*next).key };
                if next_key.as_ref() < key {
                    curr = next;
                } else {
                    break;
                }
            }
            preds[level] = curr;
        }
        // SAFETY: `curr` is `head` or a live node in the skip-list.
        let candidate = unsafe { (*curr).next[0].load(Ordering::Relaxed) };
        let exact = if !candidate.is_null() {
            // SAFETY: `candidate` is a live node in the skip-list.
            if unsafe { (*candidate).key.as_ref() } == key {
                candidate
            } else {
                ptr::null_mut()
            }
        } else {
            ptr::null_mut()
        };
        (preds, exact)
    }

    fn put_locked(&self, writer: &mut WriterState, key: Vec<u8>, entry: OrderedValueEntry) {
        let key_len = key.len();
        let new_val_len = entry.value.len();
        let (preds, existing) = self.find_preds_locked(&key);
        if !existing.is_null() {
            // Pre-reserve before mutating shared pointer so unlink-to-retire push is infallible.
            writer.retired.reserve(1);
            let new_val_ptr = Box::into_raw(Box::new(entry));
            // SAFETY: `existing` is a live node owned by `self` under `writer`.
            let old_val_ptr = unsafe { (*existing).value.swap(new_val_ptr, Ordering::AcqRel) };
            let old_val_len = if !old_val_ptr.is_null() {
                // SAFETY: `old_val_ptr` was uniquely installed by writer and is not freed yet.
                unsafe { (*old_val_ptr).value.len() }
            } else {
                0
            };
            // Value-only replace retires old value bytes ONLY (not `key.len()`).
            if !old_val_ptr.is_null() {
                let retire_epoch = self.global_epoch.load(Ordering::Relaxed);
                writer.retired.push_back((
                    retire_epoch,
                    RetiredItem::Value {
                        ptr: old_val_ptr,
                        logical_bytes: old_val_len,
                    },
                ));
                let cur_ret = self.retired_bytes.load(Ordering::Relaxed);
                self.retired_bytes.store(
                    cur_ret
                        .checked_add(old_val_len)
                        .expect("skiplist retired_bytes overflow"),
                    Ordering::Release,
                );
            }
            let cur_live = self.live_logical_bytes.load(Ordering::Relaxed);
            let next_live = cur_live
                .checked_sub(old_val_len)
                .and_then(|v| v.checked_add(new_val_len))
                .expect("skiplist live_logical_bytes arithmetic overflow");
            self.live_logical_bytes.store(next_live, Ordering::Release);
            return;
        }

        let height = writer.random_height();
        let val_ptr = Box::into_raw(Box::new(entry));
        let node_ptr = Box::into_raw(SkipNode::new(key, val_ptr, height));
        // Populate `node.next[0..height]` first, then link bottom-up with Release stores
        // so lock-free readers traversing a shortcut see a valid level-0 chain.
        for level in 0..height {
            // SAFETY: `preds[level]` is a live node under `writer`; `node_ptr` is newly
            // allocated and not yet published.
            unsafe {
                let next_at_level = (*preds[level]).next[level].load(Ordering::Relaxed);
                (*node_ptr).next[level].store(next_at_level, Ordering::Relaxed);
                (*preds[level]).next[level].store(node_ptr, Ordering::Release);
            }
        }
        self.live_keys.fetch_add(1, Ordering::Release);
        let cur_live = self.live_logical_bytes.load(Ordering::Relaxed);
        let next_live = cur_live
            .checked_add(key_len)
            .and_then(|v| v.checked_add(new_val_len))
            .expect("skiplist live_logical_bytes arithmetic overflow");
        self.live_logical_bytes.store(next_live, Ordering::Release);
    }

    fn delete_locked(&self, writer: &mut WriterState, key: &[u8]) -> bool {
        let (preds, target) = self.find_preds_locked(key);
        if target.is_null() {
            return false;
        }
        // Pre-reserve before mutating links so unlink-to-retire push is infallible.
        writer.retired.reserve(2);
        // SAFETY: `target` is a live node under `writer`.
        let (height, key_len, old_val_ptr) = unsafe {
            let h = (*target).height;
            let kl = (&(*target).key).len();
            // Logical tombstone first so readers skip immediately.
            let ov = (*target).value.swap(ptr::null_mut(), Ordering::Release);
            (h, kl, ov)
        };
        let old_val_len = if !old_val_ptr.is_null() {
            // SAFETY: `old_val_ptr` is unreferenced for mutation and not yet freed.
            unsafe { (*old_val_ptr).value.len() }
        } else {
            0
        };
        // Unlink top-down with Release stores, keeping `target.next[level]` intact
        // so concurrent readers traversing through `target` continue cleanly.
        for level in (0..height).rev() {
            // SAFETY: `preds[level]` and `target` are valid under `writer`.
            unsafe {
                let next_at_level = (*target).next[level].load(Ordering::Relaxed);
                if (*preds[level]).next[level].load(Ordering::Relaxed) == target {
                    (*preds[level]).next[level].store(next_at_level, Ordering::Release);
                }
            }
        }
        // Capture `retire_epoch` strictly AFTER full top-down unlink completes.
        let retire_epoch = self.global_epoch.load(Ordering::Relaxed);
        if !old_val_ptr.is_null() {
            writer.retired.push_back((
                retire_epoch,
                RetiredItem::Value {
                    ptr: old_val_ptr,
                    logical_bytes: old_val_len,
                },
            ));
        }
        writer.retired.push_back((
            retire_epoch,
            RetiredItem::Node {
                ptr: target,
                logical_bytes: key_len,
            },
        ));
        let delta = key_len
            .checked_add(old_val_len)
            .expect("skiplist delete byte size overflow");
        self.live_keys.fetch_sub(1, Ordering::Release);
        let cur_live = self.live_logical_bytes.load(Ordering::Relaxed);
        self.live_logical_bytes.store(
            cur_live
                .checked_sub(delta)
                .expect("skiplist live_logical_bytes underflow"),
            Ordering::Release,
        );
        let cur_ret = self.retired_bytes.load(Ordering::Relaxed);
        self.retired_bytes.store(
            cur_ret
                .checked_add(delta)
                .expect("skiplist retired_bytes overflow"),
            Ordering::Release,
        );
        true
    }

    /// Lower-bound lock-free search returning the first node with `node.key >= start_key`.
    /// Caller MUST hold an active [`ReaderGuard`].
    fn lower_bound_node(&self, start_key: &[u8]) -> *mut SkipNode {
        let mut curr: *const SkipNode = &*self.head;
        for level in (0..SKIPLIST_MAX_HEIGHT).rev() {
            loop {
                // SAFETY: active ReaderGuard prevents reclamation of any reachable
                // or concurrently unlinked node (whose `next[level]` stays intact).
                let next = unsafe { (*curr).next[level].load(Ordering::Acquire) };
                if next.is_null() {
                    break;
                }
                // SAFETY: active ReaderGuard guarantees `next` remains valid.
                let next_key = unsafe { &(*next).key };
                if next_key.as_ref() < start_key {
                    curr = next;
                } else {
                    break;
                }
            }
        }
        // SAFETY: `curr` is `head` or a node guarded by ReaderGuard.
        unsafe { (*curr).next[0].load(Ordering::Acquire) }
    }
}

impl Drop for ConcurrentSkipListSeqlockIndex {
    fn drop(&mut self) {
        // Exclusive `&mut self`: no concurrent readers or writers exist.
        let mut curr = self.head.next[0].load(Ordering::Relaxed);
        while !curr.is_null() {
            // SAFETY: exclusive ownership in Drop; `head` itself is dropped by field drop.
            let node = unsafe { Box::from_raw(curr) };
            let next = node.next[0].load(Ordering::Relaxed);
            let val = node.value.load(Ordering::Relaxed);
            if !val.is_null() {
                // SAFETY: live node's value pointer was not retired separately.
                drop(unsafe { Box::from_raw(val) });
            }
            drop(node);
            curr = next;
        }
        let writer = self.writer.get_mut().unwrap_or_else(|e| e.into_inner());
        while let Some((_, item)) = writer.retired.pop_front() {
            // SAFETY: exclusive ownership in Drop.
            unsafe { item.reclaim() };
        }
        self.live_keys.store(0, Ordering::Relaxed);
        self.live_logical_bytes.store(0, Ordering::Relaxed);
        self.retired_bytes.store(0, Ordering::Relaxed);
    }
}

impl OrderedShardIndex for ConcurrentSkipListSeqlockIndex {
    fn get_into(&self, key: &[u8], as_of_ts_ms: u64, out: &mut Vec<u8>) -> bool {
        let orig_len = out.len();
        let _pin = self.enter_reader();
        loop {
            let s1 = self.version.load_even_or_retry(&self.seqlock_retries);
            let node = self.lower_bound_node(key);
            let found = if !node.is_null() {
                // SAFETY: active `_pin` ReaderGuard prevents reclamation.
                unsafe {
                    if (*node).key.as_ref() == key {
                        let val_ptr = (*node).value.load(Ordering::Acquire);
                        if !val_ptr.is_null() {
                            let entry = &*val_ptr;
                            if !entry.is_expired(as_of_ts_ms) {
                                out.extend_from_slice(&entry.value);
                                true
                            } else {
                                false
                            }
                        } else {
                            false
                        }
                    } else {
                        false
                    }
                }
            } else {
                false
            };
            if self.version.validate(s1) {
                return found;
            }
            out.truncate(orig_len);
            self.seqlock_retries.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn put(&self, key: Vec<u8>, entry: OrderedValueEntry) {
        let mut writer = self.writer.lock().expect("skiplist writer lock poisoned");
        let ver = VersionWriteGuard::enter(&self.version);
        self.put_locked(&mut writer, key, entry);
        ver.commit();
        self.maybe_reclaim_locked(&mut writer);
    }

    fn delete(&self, key: &[u8]) -> bool {
        let mut writer = self.writer.lock().expect("skiplist writer lock poisoned");
        let ver = VersionWriteGuard::enter(&self.version);
        let removed = self.delete_locked(&mut writer, key);
        ver.commit();
        self.maybe_reclaim_locked(&mut writer);
        removed
    }

    fn apply_batch(&self, ops: &[OrderedWriteOp]) {
        if ops.is_empty() {
            return;
        }
        let mut writer = self.writer.lock().expect("skiplist writer lock poisoned");
        let ver = VersionWriteGuard::enter(&self.version);
        for op in ops {
            match op {
                OrderedWriteOp::Put { key, entry } => {
                    self.put_locked(&mut writer, key.clone(), entry.clone());
                }
                OrderedWriteOp::Delete { key } => {
                    self.delete_locked(&mut writer, key);
                }
            }
        }
        ver.commit();
        self.maybe_reclaim_locked(&mut writer);
    }

    fn scan_range(
        &self,
        start_key: &[u8],
        end_key: Option<&[u8]>,
        as_of_ts_ms: u64,
        limit: usize,
        include_values: bool,
    ) -> (Vec<OrderedScanItem>, Option<Vec<u8>>) {
        if limit == 0 || end_key.is_some_and(|e| start_key >= e) {
            return (Vec::new(), None);
        }
        let _pin = self.enter_reader();
        loop {
            let s1 = self.version.load_even_or_retry(&self.seqlock_retries);
            let mut items = Vec::with_capacity(limit.min(1024));
            let mut next_start = None;
            let mut node = self.lower_bound_node(start_key);
            while !node.is_null() {
                // SAFETY: active `_pin` ReaderGuard prevents reclamation.
                unsafe {
                    let k = (*node).key.as_ref();
                    if end_key.is_some_and(|e| k >= e) {
                        break;
                    }
                    let val_ptr = (*node).value.load(Ordering::Acquire);
                    if !val_ptr.is_null() {
                        let entry = &*val_ptr;
                        if !entry.is_expired(as_of_ts_ms) {
                            if items.len() == limit {
                                next_start = Some(k.to_vec());
                                break;
                            }
                            items.push(OrderedScanItem {
                                key: k.to_vec(),
                                value_type: entry.value_type,
                                version: entry.version,
                                value: include_values.then(|| entry.value.clone()),
                            });
                        }
                    }
                    node = (*node).next[0].load(Ordering::Acquire);
                }
            }
            if self.version.validate(s1) {
                return (items, next_start);
            }
            self.seqlock_retries.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn len(&self) -> usize {
        self.live_keys.load(Ordering::Acquire)
    }

    fn live_logical_bytes(&self) -> usize {
        self.live_logical_bytes.load(Ordering::Acquire)
    }

    fn retired_bytes(&self) -> usize {
        self.retired_bytes.load(Ordering::Acquire)
    }

    fn metrics(&self) -> OrderedIndexMetrics {
        OrderedIndexMetrics {
            live_keys: self.len(),
            live_logical_bytes: self.live_logical_bytes(),
            retired_bytes: self.retired_bytes(),
            seqlock_retries: self.seqlock_retries.load(Ordering::Relaxed),
            reclaimed_nodes: self.reclaimed_nodes.load(Ordering::Relaxed),
        }
    }
}

// ---------------------------------------------------------------------------
// ADR 0004 Microbenchmark Harness (invoked by `hkvv1bench --suite ordered-index`)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct OrderedIndexBenchRow {
    pub candidate: String,
    pub workload: String,
    pub threads: usize,
    pub total_ops: u64,
    pub elapsed_ms: f64,
    pub ops_per_sec: f64,
    pub p50_ns: u64,
    pub p95_ns: u64,
    pub p99_ns: u64,
    pub p999_ns: u64,
    pub bytes_per_entry: f64,
    pub live_logical_bytes: usize,
    pub retired_bytes: usize,
    pub seqlock_retries: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct OrderedIndexBenchReport {
    pub num_keys: usize,
    pub value_size: usize,
    pub ops_per_thread: usize,
    pub seed: u64,
    pub rows: Vec<OrderedIndexBenchRow>,
}

fn bench_key(idx: usize) -> Vec<u8> {
    format!("k:{idx:010}").into_bytes()
}

fn percentile(sorted: &[u64], pct: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = ((sorted.len() - 1) as f64 * pct).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

fn xorshift64(state: &mut u64) -> u64 {
    let mut x = *state;
    x ^= x >> 12;
    x ^= x << 25;
    x ^= x >> 27;
    *state = x;
    x.wrapping_mul(0x2545_f491_4f6c_dd1d)
}

fn run_trait_bench<I: OrderedShardIndex + 'static>(
    candidate: &str,
    index: Arc<I>,
    num_keys: usize,
    ops_per_thread: usize,
    value_size: usize,
    seed: u64,
) -> Vec<OrderedIndexBenchRow> {
    let base_val = vec![b'v'; value_size];
    for i in 0..num_keys {
        index.put(
            bench_key(i),
            OrderedValueEntry {
                value_type: ValueType::Bytes,
                version: 1,
                expires_at_ms: None,
                value: base_val.clone(),
            },
        );
    }

    let keys: Arc<Vec<Vec<u8>>> = Arc::new((0..num_keys).map(bench_key).collect());
    let mut rows = Vec::new();

    // Point GET scaling: 1, 8, 32 threads
    for threads in [1usize, 8, 32] {
        let barrier = Arc::new(Barrier::new(threads));
        let start_t = Instant::now();
        let handles: Vec<_> = (0..threads)
            .map(|tid| {
                let idx = Arc::clone(&index);
                let ks = Arc::clone(&keys);
                let bar = Arc::clone(&barrier);
                let mut rng = seed ^ (tid as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ 1;
                thread::spawn(move || {
                    let mut lats = Vec::with_capacity(ops_per_thread.min(4096));
                    let sample_stride = (ops_per_thread / 4096).max(1);
                    let mut out = Vec::with_capacity(value_size);
                    bar.wait();
                    for step in 0..ops_per_thread {
                        let k = &ks[(xorshift64(&mut rng) as usize) % ks.len()];
                        out.clear();
                        let sample = step % sample_stride == 0;
                        let t0 = if sample { Some(Instant::now()) } else { None };
                        let _ = idx.get_into(k, 1, &mut out);
                        if let Some(t) = t0 {
                            lats.push(t.elapsed().as_nanos() as u64);
                        }
                    }
                    lats
                })
            })
            .collect();
        let mut all_lats = Vec::new();
        for h in handles {
            all_lats.extend(h.join().expect("bench thread panicked"));
        }
        let elapsed_ms = start_t.elapsed().as_secs_f64() * 1000.0;
        all_lats.sort_unstable();
        let total_ops = (threads * ops_per_thread) as u64;
        let m = index.metrics();
        rows.push(OrderedIndexBenchRow {
            candidate: candidate.to_string(),
            workload: "point_get".to_string(),
            threads,
            total_ops,
            elapsed_ms,
            ops_per_sec: total_ops as f64 / (elapsed_ms / 1000.0).max(1e-9),
            p50_ns: percentile(&all_lats, 0.50),
            p95_ns: percentile(&all_lats, 0.95),
            p99_ns: percentile(&all_lats, 0.99),
            p999_ns: percentile(&all_lats, 0.999),
            bytes_per_entry: m.live_logical_bytes as f64 / m.live_keys.max(1) as f64,
            live_logical_bytes: m.live_logical_bytes,
            retired_bytes: m.retired_bytes,
            seqlock_retries: m.seqlock_retries,
        });
    }

    // Mixed 80/20 (8 threads)
    {
        let threads = 8usize;
        let barrier = Arc::new(Barrier::new(threads));
        let start_t = Instant::now();
        let handles: Vec<_> = (0..threads)
            .map(|tid| {
                let idx = Arc::clone(&index);
                let ks = Arc::clone(&keys);
                let bar = Arc::clone(&barrier);
                let val = base_val.clone();
                let mut rng = seed ^ (tid as u64).wrapping_mul(0xbf58_476d_1ce4_e5b9) ^ 7;
                thread::spawn(move || {
                    let mut lats = Vec::with_capacity(ops_per_thread.min(4096));
                    let sample_stride = (ops_per_thread / 4096).max(1);
                    let mut out = Vec::with_capacity(val.len());
                    bar.wait();
                    for step in 0..ops_per_thread {
                        let r = xorshift64(&mut rng);
                        let ki = (r as usize) % ks.len();
                        let sample = step % sample_stride == 0;
                        let t0 = if sample { Some(Instant::now()) } else { None };
                        if r % 5 == 0 {
                            idx.put(
                                ks[ki].clone(),
                                OrderedValueEntry {
                                    value_type: ValueType::Bytes,
                                    version: step as u64 + 2,
                                    expires_at_ms: None,
                                    value: val.clone(),
                                },
                            );
                        } else {
                            out.clear();
                            let _ = idx.get_into(&ks[ki], 1, &mut out);
                        }
                        if let Some(t) = t0 {
                            lats.push(t.elapsed().as_nanos() as u64);
                        }
                    }
                    lats
                })
            })
            .collect();
        let mut all_lats = Vec::new();
        for h in handles {
            all_lats.extend(h.join().expect("mixed bench panicked"));
        }
        let elapsed_ms = start_t.elapsed().as_secs_f64() * 1000.0;
        all_lats.sort_unstable();
        let total_ops = (threads * ops_per_thread) as u64;
        let m = index.metrics();
        rows.push(OrderedIndexBenchRow {
            candidate: candidate.to_string(),
            workload: "mixed_80_20".to_string(),
            threads,
            total_ops,
            elapsed_ms,
            ops_per_sec: total_ops as f64 / (elapsed_ms / 1000.0).max(1e-9),
            p50_ns: percentile(&all_lats, 0.50),
            p95_ns: percentile(&all_lats, 0.95),
            p99_ns: percentile(&all_lats, 0.99),
            p999_ns: percentile(&all_lats, 0.999),
            bytes_per_entry: m.live_logical_bytes as f64 / m.live_keys.max(1) as f64,
            live_logical_bytes: m.live_logical_bytes,
            retired_bytes: m.retired_bytes,
            seqlock_retries: m.seqlock_retries,
        });
    }

    // Atomic batches (4 keys per batch, 1 writer + 7 readers)
    {
        let batch_ops = (ops_per_thread / 4).max(10);
        let total_ops = batch_ops as u64;
        let start_t = Instant::now();
        let mut lats = Vec::with_capacity(batch_ops.min(4096));
        let stride = (batch_ops / 4096).max(1);
        let mut rng = seed ^ 0x4242_1337;
        for step in 0..batch_ops {
            let base_i = (xorshift64(&mut rng) as usize) % num_keys.max(4);
            let ops: Vec<OrderedWriteOp> = (0..4)
                .map(|j| OrderedWriteOp::Put {
                    key: keys[(base_i + j) % keys.len()].clone(),
                    entry: OrderedValueEntry {
                        value_type: ValueType::Bytes,
                        version: step as u64 + 100,
                        expires_at_ms: None,
                        value: base_val.clone(),
                    },
                })
                .collect();
            let t0 = if step % stride == 0 {
                Some(Instant::now())
            } else {
                None
            };
            index.apply_batch(&ops);
            if let Some(t) = t0 {
                lats.push(t.elapsed().as_nanos() as u64);
            }
        }
        let elapsed_ms = start_t.elapsed().as_secs_f64() * 1000.0;
        lats.sort_unstable();
        let m = index.metrics();
        rows.push(OrderedIndexBenchRow {
            candidate: candidate.to_string(),
            workload: "atomic_batch_4".to_string(),
            threads: 1,
            total_ops,
            elapsed_ms,
            ops_per_sec: total_ops as f64 / (elapsed_ms / 1000.0).max(1e-9),
            p50_ns: percentile(&lats, 0.50),
            p95_ns: percentile(&lats, 0.95),
            p99_ns: percentile(&lats, 0.99),
            p999_ns: percentile(&lats, 0.999),
            bytes_per_entry: m.live_logical_bytes as f64 / m.live_keys.max(1) as f64,
            live_logical_bytes: m.live_logical_bytes,
            retired_bytes: m.retired_bytes,
            seqlock_retries: m.seqlock_retries,
        });
    }

    // Range scan limit=100 (8 threads)
    {
        let threads = 8usize;
        let scan_ops = (ops_per_thread / 10).max(10);
        let barrier = Arc::new(Barrier::new(threads));
        let start_t = Instant::now();
        let handles: Vec<_> = (0..threads)
            .map(|tid| {
                let idx = Arc::clone(&index);
                let ks = Arc::clone(&keys);
                let bar = Arc::clone(&barrier);
                let mut rng = seed ^ (tid as u64).wrapping_mul(0x94d0_49bb_1331_11eb) ^ 19;
                thread::spawn(move || {
                    let mut lats = Vec::with_capacity(scan_ops.min(4096));
                    let stride = (scan_ops / 4096).max(1);
                    bar.wait();
                    for step in 0..scan_ops {
                        let start_k = &ks[(xorshift64(&mut rng) as usize) % ks.len()];
                        let t0 = if step % stride == 0 {
                            Some(Instant::now())
                        } else {
                            None
                        };
                        let _ = idx.scan_range(start_k, None, 1, 100, true);
                        if let Some(t) = t0 {
                            lats.push(t.elapsed().as_nanos() as u64);
                        }
                    }
                    lats
                })
            })
            .collect();
        let mut all_lats = Vec::new();
        for h in handles {
            all_lats.extend(h.join().expect("scan bench panicked"));
        }
        let elapsed_ms = start_t.elapsed().as_secs_f64() * 1000.0;
        all_lats.sort_unstable();
        let total_ops = (threads * scan_ops) as u64;
        let m = index.metrics();
        rows.push(OrderedIndexBenchRow {
            candidate: candidate.to_string(),
            workload: "range_scan_100".to_string(),
            threads,
            total_ops,
            elapsed_ms,
            ops_per_sec: total_ops as f64 / (elapsed_ms / 1000.0).max(1e-9),
            p50_ns: percentile(&all_lats, 0.50),
            p95_ns: percentile(&all_lats, 0.95),
            p99_ns: percentile(&all_lats, 0.99),
            p999_ns: percentile(&all_lats, 0.999),
            bytes_per_entry: m.live_logical_bytes as f64 / m.live_keys.max(1) as f64,
            live_logical_bytes: m.live_logical_bytes,
            retired_bytes: m.retired_bytes,
            seqlock_retries: m.seqlock_retries,
        });
    }

    rows
}

fn run_fxhashmap_baseline(
    num_keys: usize,
    ops_per_thread: usize,
    value_size: usize,
    seed: u64,
) -> Vec<OrderedIndexBenchRow> {
    let base_val = vec![b'v'; value_size];
    let mut map: FxHashMap<Box<[u8]>, OrderedValueEntry> = FxHashMap::default();
    let mut live_bytes = 0usize;
    for i in 0..num_keys {
        let k = bench_key(i);
        live_bytes += k.len() + base_val.len();
        map.insert(
            k.into_boxed_slice(),
            OrderedValueEntry {
                value_type: ValueType::Bytes,
                version: 1,
                expires_at_ms: None,
                value: base_val.clone(),
            },
        );
    }
    let shared = Arc::new(RwLock::new(map));
    let keys: Arc<Vec<Vec<u8>>> = Arc::new((0..num_keys).map(bench_key).collect());
    let mut rows = Vec::new();
    for threads in [1usize, 8, 32] {
        let barrier = Arc::new(Barrier::new(threads));
        let start_t = Instant::now();
        let handles: Vec<_> = (0..threads)
            .map(|tid| {
                let s = Arc::clone(&shared);
                let ks = Arc::clone(&keys);
                let bar = Arc::clone(&barrier);
                let mut rng = seed ^ (tid as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ 1;
                thread::spawn(move || {
                    let mut lats = Vec::with_capacity(ops_per_thread.min(4096));
                    let stride = (ops_per_thread / 4096).max(1);
                    let mut out = Vec::with_capacity(value_size);
                    bar.wait();
                    for step in 0..ops_per_thread {
                        let k = &ks[(xorshift64(&mut rng) as usize) % ks.len()];
                        out.clear();
                        let t0 = if step % stride == 0 {
                            Some(Instant::now())
                        } else {
                            None
                        };
                        let g = s.read().expect("fxhashmap lock poisoned");
                        if let Some(e) = g.get(k.as_slice()) {
                            out.extend_from_slice(&e.value);
                        }
                        drop(g);
                        if let Some(t) = t0 {
                            lats.push(t.elapsed().as_nanos() as u64);
                        }
                    }
                    lats
                })
            })
            .collect();
        let mut all_lats = Vec::new();
        for h in handles {
            all_lats.extend(h.join().expect("fxhashmap bench panicked"));
        }
        let elapsed_ms = start_t.elapsed().as_secs_f64() * 1000.0;
        all_lats.sort_unstable();
        let total_ops = (threads * ops_per_thread) as u64;
        rows.push(OrderedIndexBenchRow {
            candidate: "fxhashmap_rwlock_baseline".to_string(),
            workload: "point_get".to_string(),
            threads,
            total_ops,
            elapsed_ms,
            ops_per_sec: total_ops as f64 / (elapsed_ms / 1000.0).max(1e-9),
            p50_ns: percentile(&all_lats, 0.50),
            p95_ns: percentile(&all_lats, 0.95),
            p99_ns: percentile(&all_lats, 0.99),
            p999_ns: percentile(&all_lats, 0.999),
            bytes_per_entry: live_bytes as f64 / num_keys.max(1) as f64,
            live_logical_bytes: live_bytes,
            retired_bytes: 0,
            seqlock_retries: 0,
        });
    }
    rows
}

pub fn run_ordered_index_bench(
    num_keys: usize,
    ops_per_thread: usize,
    value_size: usize,
    seed: u64,
) -> OrderedIndexBenchReport {
    let mut rows = Vec::new();
    let btree = Arc::new(CompactBTreeSeqlockIndex::new());
    rows.extend(run_trait_bench(
        "compact_btree_seqlock",
        btree,
        num_keys,
        ops_per_thread,
        value_size,
        seed,
    ));
    let skiplist = Arc::new(ConcurrentSkipListSeqlockIndex::with_seed(seed));
    rows.extend(run_trait_bench(
        "concurrent_skiplist_seqlock",
        skiplist,
        num_keys,
        ops_per_thread,
        value_size,
        seed,
    ));
    rows.extend(run_fxhashmap_baseline(
        num_keys,
        ops_per_thread,
        value_size,
        seed,
    ));
    OrderedIndexBenchReport {
        num_keys,
        value_size,
        ops_per_thread,
        seed,
        rows,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    fn mk_entry(val: Vec<u8>, version: u64, expires_at_ms: Option<u64>) -> OrderedValueEntry {
        OrderedValueEntry {
            value_type: ValueType::Bytes,
            version,
            expires_at_ms,
            value: val,
        }
    }

    fn verify_basic_and_scan<I: OrderedShardIndex>(idx: &I) {
        let mut out = Vec::new();
        assert!(!idx.get_into(b"a", 10, &mut out));

        idx.put(b"a".to_vec(), mk_entry(b"va".to_vec(), 1, Some(100)));
        idx.put(b"b".to_vec(), mk_entry(b"vb".to_vec(), 2, None));
        idx.put(vec![0xFF, 0xFE], mk_entry(b"hi1".to_vec(), 3, None));
        idx.put(vec![0xFF, 0xFF], mk_entry(b"hi2".to_vec(), 4, None));
        assert_eq!(idx.len(), 4);

        // TTL boundary: as_of_ts_ms >= exp is expired.
        assert!(idx.get_into(b"a", 99, &mut out));
        assert_eq!(out, b"va");
        out.clear();
        assert!(!idx.get_into(b"a", 100, &mut out));

        // limit == 0 and inverted range return empty.
        assert_eq!(idx.scan_range(b"", None, 0, 0, true), (vec![], None));
        assert_eq!(idx.scan_range(b"z", Some(b"a"), 0, 10, true), (vec![], None));
        assert_eq!(idx.scan_range(b"b", Some(b"b"), 0, 10, true), (vec![], None));

        // Paginated scan with inclusive cursor at 0xFF boundary and TTL filtering.
        let (p1, next1) = idx.scan_range(b"", None, 100, 2, false);
        assert_eq!(p1.len(), 2);
        assert_eq!(p1[0].key, b"b");
        assert!(p1[0].value.is_none());
        assert_eq!(p1[1].key, vec![0xFF, 0xFE]);
        assert_eq!(next1, Some(vec![0xFF, 0xFF]));

        let (p2, next2) = idx.scan_range(&next1.unwrap(), None, 100, 2, true);
        assert_eq!(p2.len(), 1);
        assert_eq!(p2[0].key, vec![0xFF, 0xFF]);
        assert_eq!(p2[0].value.as_deref(), Some(b"hi2".as_slice()));
        assert_eq!(next2, None);

        assert!(idx.delete(b"b"));
        assert!(!idx.delete(b"b"));
        assert_eq!(idx.len(), 3);
    }

    #[test]
    fn btree_basic_ttl_and_cursor() {
        let idx = CompactBTreeSeqlockIndex::new();
        verify_basic_and_scan(&idx);
    }

    #[test]
    fn skiplist_basic_ttl_and_cursor() {
        let idx = ConcurrentSkipListSeqlockIndex::new();
        verify_basic_and_scan(&idx);
        assert_eq!(idx.try_reclaim(), 2);
        assert_eq!(idx.try_reclaim(), 0); // idempotent drain
    }

    #[test]
    fn byte_accounting_matches_spec_0019_exact_formula() {
        let k = vec![b'k'; 32];
        let v1 = vec![1u8; 96];
        let v2 = vec![2u8; 224];
        let v3 = vec![3u8; 64];

        let bt = CompactBTreeSeqlockIndex::new();
        bt.put(k.clone(), mk_entry(v1.clone(), 1, None));
        assert_eq!((bt.live_logical_bytes(), bt.retired_bytes()), (128, 0));
        bt.put(k.clone(), mk_entry(v2.clone(), 2, None));
        assert_eq!((bt.live_logical_bytes(), bt.retired_bytes()), (256, 0));
        bt.put(k.clone(), mk_entry(v3.clone(), 3, None));
        assert_eq!((bt.live_logical_bytes(), bt.retired_bytes()), (96, 0));
        assert!(bt.delete(&k));
        assert_eq!((bt.live_logical_bytes(), bt.retired_bytes()), (0, 0));

        let sl = ConcurrentSkipListSeqlockIndex::new();
        sl.put(k.clone(), mk_entry(v1, 1, None));
        assert_eq!((sl.live_logical_bytes(), sl.retired_bytes()), (128, 0));
        sl.put(k.clone(), mk_entry(v2, 2, None));
        // Value-only replace retires old value (96), NOT key.len() (32).
        assert_eq!((sl.live_logical_bytes(), sl.retired_bytes()), (256, 96));
        sl.put(k.clone(), mk_entry(v3, 3, None));
        assert_eq!((sl.live_logical_bytes(), sl.retired_bytes()), (96, 320));
        sl.try_reclaim();
        assert_eq!((sl.live_logical_bytes(), sl.retired_bytes()), (96, 0));
        assert!(sl.delete(&k));
        assert_eq!((sl.live_logical_bytes(), sl.retired_bytes()), (0, 96));
        sl.try_reclaim();
        assert_eq!((sl.live_logical_bytes(), sl.retired_bytes()), (0, 0));
    }

    #[test]
    fn skiplist_epoch_pin_and_reentrancy_prevent_early_reclaim() {
        let sl = ConcurrentSkipListSeqlockIndex::new();
        sl.put(b"alpha".to_vec(), mk_entry(vec![7u8; 64], 1, None));

        // Re-entrant pins keep outer epoch pinned after inner guard drops.
        let g1 = sl.enter_reader();
        let g2 = sl.enter_reader();
        assert!(sl.delete(b"alpha"));
        assert_eq!(sl.retired_bytes(), 5 + 64);
        assert_eq!(sl.try_reclaim(), 0);
        assert_eq!(sl.retired_bytes(), 5 + 64);

        drop(g2);
        // Outer guard g1 is still active -> must STILL retain retired node.
        assert_eq!(sl.try_reclaim(), 0);
        assert_eq!(sl.retired_bytes(), 5 + 64);

        drop(g1);
        assert!(sl.try_reclaim() >= 2);
        assert_eq!(sl.retired_bytes(), 0);
    }

    #[test]
    fn seqlock_atomic_batch_and_concurrent_readers_no_partial_view() {
        fn check<I: OrderedShardIndex + 'static>(idx: Arc<I>) {
            let batch_keys: Vec<Vec<u8>> = (0..8).map(|i| format!("b:{i}").into_bytes()).collect();
            let stop = Arc::new(AtomicBool::new(false));
            let violations = Arc::new(AtomicUsize::new(0));
            let mut readers = Vec::new();
            for _ in 0..4 {
                let id = Arc::clone(&idx);
                let st = Arc::clone(&stop);
                let vio = Arc::clone(&violations);
                readers.push(thread::spawn(move || {
                    while !st.load(Ordering::Relaxed) {
                        let (items, _) = id.scan_range(b"b:", Some(b"b;"), 0, 16, true);
                        if !items.is_empty() {
                            if items.len() != 8 {
                                vio.fetch_add(1, Ordering::Relaxed);
                            } else {
                                let v0 = items[0].version;
                                if items.iter().any(|it| it.version != v0) {
                                    vio.fetch_add(1, Ordering::Relaxed);
                                }
                            }
                        }
                    }
                }));
            }
            for round in 1..=200u64 {
                let ops: Vec<OrderedWriteOp> = batch_keys
                    .iter()
                    .map(|k| OrderedWriteOp::Put {
                        key: k.clone(),
                        entry: mk_entry(vec![(round & 0xFF) as u8; 16], round, None),
                    })
                    .collect();
                idx.apply_batch(&ops);
            }
            stop.store(true, Ordering::Release);
            for r in readers {
                r.join().unwrap();
            }
            assert_eq!(violations.load(Ordering::Relaxed), 0);
        }

        check(Arc::new(CompactBTreeSeqlockIndex::new()));
        check(Arc::new(ConcurrentSkipListSeqlockIndex::new()));
    }

    #[test]
    fn skiplist_concurrent_churn_and_drop_cleanup() {
        let sl = Arc::new(ConcurrentSkipListSeqlockIndex::new());
        let stop = Arc::new(AtomicBool::new(false));
        let mut readers = Vec::new();
        for _ in 0..6 {
            let s = Arc::clone(&sl);
            let st = Arc::clone(&stop);
            readers.push(thread::spawn(move || {
                let mut out = Vec::new();
                while !st.load(Ordering::Relaxed) {
                    for i in 0..32 {
                        let k = format!("c:{i:03}").into_bytes();
                        out.clear();
                        let _ = s.get_into(&k, 0, &mut out);
                    }
                    let _ = s.scan_range(b"c:", Some(b"c;"), 0, 16, true);
                }
            }));
        }
        for round in 0..120u64 {
            let k = format!("c:{:03}", round % 32).into_bytes();
            if round % 3 == 0 {
                sl.delete(&k);
            } else {
                sl.put(k, mk_entry(vec![(round & 0xFF) as u8; 48], round, None));
            }
        }
        stop.store(true, Ordering::Release);
        for r in readers {
            r.join().unwrap();
        }
        sl.try_reclaim();
        assert_eq!(sl.retired_bytes(), 0);
        drop(sl);
    }

    #[test]
    fn version_write_guard_poisons_and_fails_closed_on_panic() {
        let ver = ShardVersion::new();
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _g = VersionWriteGuard::enter(&ver);
            panic!("simulated mid-batch panic");
        }));
        assert!(res.is_err());
        assert_eq!(ver.seq.load(Ordering::Acquire) & 1, 0);
        assert!(ver.poisoned.load(Ordering::Acquire));
        let retry_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let retries = AtomicU64::new(0);
            let _ = ver.load_even_or_retry(&retries);
        }));
        assert!(retry_res.is_err());
    }
}
