//! Root `tellus::Actor` for a peer node in a multi-AZ / multi-region Actor cluster.
//!
//! Responsibilities:
//! - Maintains active cluster membership and cloud `(cloud_region, availability_zone)`
//!   locations, guarded by `tellus` ordered Death Watch (`context.watch`).
//! - Computes [`ShardPlacementTable`] deterministically across all 1,024 logical
//!   shards and propagates monotonic `observed_epoch` updates across peers.
//! - Supervises a `tellus::Host<u16, ShardReplicaCommand, _>` spawning
//!   [`ShardReplicaActor`] entities lazily on demand.
//! - In `WriteConsistency::Linearizable` mode, routes writes to each shard's
//!   deterministic epoch-fenced primary owner (`primary_replica_for`); in
//!   `ReadConsistency::Linearizable` mode, dispatches reads locally to any
//!   replica (enabling **0-RTT** Bodega Roster Lease local reads!). In LWW
//!   modes, any replica coordinates locally. Non-replica gateways forward via
//!   end-to-end `ReplyTo` (or emit `RouteRedirect`).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::convert::Infallible;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use tellus::{
    Actor, ActorContext, ActorId, ActorRef, Control, HostConfig, HostEnvelope, Hosted, Incoming,
    Unstashed, Untimed,
};
use tokio::sync::{watch, Notify};

use crate::cluster::actor::consensus::{merge_dedup_table, Ballot, CommittedKeyState};
use crate::cluster::actor::messages::{
    ActorClusterMetrics, ActorRoutingPolicy, BatchLeaseRenewReplyWire, BatchSlotAcceptReplyWire,
    BatchedReplicaEntryWire, ClusterWireMessage, ClusterWireReply, LeaseRenewReplyWire,
    LinearizableSlotAcceptEntryWire, LinearizableSlotCommitEntryWire, PrimaryReadLeaseReplyWire,
    ReplicaAckWire, ReplicaEntryReadWire, ShardFenceReplyWire, SlotAcceptReplyWire,
};
use crate::cluster::actor::replication::{
    ReplicaStamp, ReplicationConfig, ShardReplicaSnapshot, WriteConsistency,
};
use crate::cluster::actor::shard_actor::{
    tell_shard_direct_or_host, BatchAcceptReply, DirectShardTable, LinearizableSlotAcceptItem,
    LinearizableSlotCommitItem, PrimaryWriteBatchItem, PrimaryWriteCoalescer, PrimaryWriteReply,
    ShardReadFastView, ShardReplicaCommand, SiblingReplica, StrongMemoryShardTable,
};
use crate::cluster::actor::sharding::{ActorMemberInfo, ShardPlacementTable, TopologyLocation};
use crate::cluster::types::{ClusterNodeId, RouteRedirect, ROUTE_REDIRECT_FORMAT_VERSION};
use crate::data_model::{
    Clock, DataCommand, DataError, DataResponse, DataValue, DedupLookup, EntryRecord,
    IdempotencyToken, SetCondition, ShardData, TtlSpec,
};
use crate::storage::{shard_for_key, LOGICAL_SHARD_COUNT};

/// Maximum coalesced entries buffered per target peer before immediate flush.
pub const ASYNC_REPLICATION_BATCH_MAX_ENTRIES: usize = 256;

/// Periodic timer interval flushing non-empty outbound async replication batches.
pub const ASYNC_REPLICATION_BATCH_FLUSH_INTERVAL: Duration = Duration::from_millis(2);

/// Lightweight zero-dependency Fx-style hasher for internal shard/batch maps.
#[derive(Default, Clone, Copy)]
pub(crate) struct FxBuildHasher;

pub(crate) struct FxHasher(u64);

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
            h = (h.rotate_left(5) ^ (b as u64)).wrapping_mul(FX_SEED);
        }
        self.0 = h;
    }
}

type FxHashMap<K, V> = HashMap<K, V, FxBuildHasher>;

/// Exact `bincode` 1.x wire-compatible encoder for
/// `Some(EntryRecord { value: DataValue::Bytes(bytes), version, expires_at_ms: None })`.
#[inline]
pub(crate) fn encode_plain_bytes_record_bincode(bytes: &[u8], version: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(22 + bytes.len());
    out.push(1u8); // Option::Some
    out.extend_from_slice(&0u32.to_le_bytes()); // DataValue::Bytes variant index
    out.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
    out.extend_from_slice(bytes);
    out.extend_from_slice(&version.to_le_bytes());
    out.push(0u8); // expires_at_ms: None
    out
}

/// Fast-path `bincode` 1.x decoder for `Option<EntryRecord>` covering
/// tombstones (`None`) and plain `DataValue::Bytes` without TTL, falling back
/// to `bincode::deserialize` for all other variants.
#[inline]
pub(crate) fn decode_record_bincode_fast(raw: &[u8]) -> Result<Option<EntryRecord>, bincode::Error> {
    if raw.len() == 1 && raw[0] == 0 {
        return Ok(None);
    }
    if raw.len() >= 22 && raw[0] == 1 && raw[1..5] == [0, 0, 0, 0] {
        let len = u64::from_le_bytes(raw[5..13].try_into().unwrap()) as usize;
        let Some(val_end) = 13usize.checked_add(len) else {
            return bincode::deserialize(raw);
        };
        if val_end.checked_add(9) == Some(raw.len()) && raw[raw.len() - 1] == 0 {
            let version = u64::from_le_bytes(raw[val_end..val_end + 8].try_into().unwrap());
            return Ok(Some(EntryRecord {
                value: DataValue::Bytes(raw[13..val_end].to_vec()),
                version,
                expires_at_ms: None,
            }));
        }
    }
    bincode::deserialize(raw)
}

#[inline]
fn encode_entry_record_opt_fast(record: Option<&EntryRecord>) -> Vec<u8> {
    match record {
        None => vec![0u8],
        Some(EntryRecord {
            value: DataValue::Bytes(bytes),
            version,
            expires_at_ms: None,
        }) => encode_plain_bytes_record_bincode(bytes, *version),
        Some(rec) => bincode::serialize(&Some(rec)).expect("Option<&EntryRecord> serializes"),
    }
}

const RAW_ENTRY_HEADER_LEN: usize = 48;
const RAW_DEAD_SHARD: u16 = u16::MAX;
const INLINE_KEY_MAX: usize = 24;

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct InlineKey {
    len: u8,
    bytes: [u8; INLINE_KEY_MAX],
}

impl InlineKey {
    #[inline]
    fn from_slice(key: &[u8]) -> Option<Self> {
        if key.len() > INLINE_KEY_MAX {
            return None;
        }
        let mut bytes = [0u8; INLINE_KEY_MAX];
        bytes[..key.len()].copy_from_slice(key);
        Some(Self {
            len: key.len() as u8,
            bytes,
        })
    }
}

#[inline]
fn write_raw_entry_header(
    dst: &mut [u8],
    shard_id: u16,
    epoch: u64,
    stamp: ReplicaStamp,
    version: u64,
    klen: u16,
    vlen: u32,
) {
    dst[0..2].copy_from_slice(&shard_id.to_le_bytes());
    dst[2..10].copy_from_slice(&epoch.to_le_bytes());
    dst[10..18].copy_from_slice(&stamp.hlc_ts_ms.to_le_bytes());
    dst[18..26].copy_from_slice(&stamp.origin_node_id.to_le_bytes());
    dst[26..34].copy_from_slice(&stamp.origin_seq.to_le_bytes());
    dst[34..42].copy_from_slice(&version.to_le_bytes());
    dst[42..44].copy_from_slice(&klen.to_le_bytes());
    dst[44..48].copy_from_slice(&vlen.to_le_bytes());
}

#[inline]
fn read_raw_entry_stamp(src: &[u8]) -> ReplicaStamp {
    ReplicaStamp {
        hlc_ts_ms: u64::from_le_bytes(src[10..18].try_into().unwrap()),
        origin_node_id: u64::from_le_bytes(src[18..26].try_into().unwrap()),
        origin_seq: u64::from_le_bytes(src[26..34].try_into().unwrap()),
    }
}

struct PeerPendingBatch {
    peer_ref: ActorRef<ClusterWireMessage>,
    entries: FxHashMap<Vec<u8>, BatchedReplicaEntryWire>,
    raw_buf: Vec<u8>,
    raw_cap_bytes: usize,
    raw_slots: FxHashMap<InlineKey, usize>,
    raw_overflow: FxHashMap<Vec<u8>, usize>,
    raw_count: usize,
}

impl PeerPendingBatch {
    fn new(peer_ref: ActorRef<ClusterWireMessage>, capacity: usize) -> Self {
        let raw_cap_bytes = capacity.saturating_mul(128).max(4096);
        Self {
            peer_ref,
            entries: HashMap::with_capacity_and_hasher(capacity, FxBuildHasher),
            raw_buf: Vec::with_capacity(raw_cap_bytes),
            raw_cap_bytes,
            raw_slots: HashMap::with_capacity_and_hasher(capacity, FxBuildHasher),
            raw_overflow: HashMap::with_hasher(FxBuildHasher),
            raw_count: 0,
        }
    }

    #[inline]
    fn total_len(&self) -> usize {
        self.entries.len() + self.raw_count
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.entries.is_empty() && self.raw_count == 0
    }

    #[inline]
    fn insert_lww(&mut self, entry: BatchedReplicaEntryWire) {
        if let Some(existing) = self.entries.get_mut(&entry.key) {
            if entry.stamp > existing.stamp {
                *existing = entry;
            }
        } else {
            let key = entry.key.clone();
            self.entries.insert(key, entry);
        }
    }

    #[inline]
    fn insert_raw_lww(
        &mut self,
        shard_id: u16,
        epoch: u64,
        stamp: ReplicaStamp,
        version: u64,
        key: &[u8],
        value: &[u8],
    ) {
        let klen = key.len();
        let vlen = value.len();
        if let Some(ikey) = InlineKey::from_slice(key) {
            if let Some(&off) = self.raw_slots.get(&ikey) {
                let hdr = &self.raw_buf[off..off + RAW_ENTRY_HEADER_LEN];
                if stamp <= read_raw_entry_stamp(hdr) {
                    return;
                }
                let old_vlen = u32::from_le_bytes(hdr[44..48].try_into().unwrap()) as usize;
                if old_vlen == vlen {
                    write_raw_entry_header(
                        &mut self.raw_buf[off..off + RAW_ENTRY_HEADER_LEN],
                        shard_id,
                        epoch,
                        stamp,
                        version,
                        klen as u16,
                        vlen as u32,
                    );
                    let vstart = off + RAW_ENTRY_HEADER_LEN + klen;
                    self.raw_buf[vstart..vstart + vlen].copy_from_slice(value);
                    return;
                }
                self.raw_buf[off..off + 2].copy_from_slice(&RAW_DEAD_SHARD.to_le_bytes());
            } else {
                self.raw_count += 1;
            }
            let off = self.raw_buf.len();
            self.raw_buf.reserve(RAW_ENTRY_HEADER_LEN + klen + vlen);
            let mut hdr = [0u8; RAW_ENTRY_HEADER_LEN];
            write_raw_entry_header(&mut hdr, shard_id, epoch, stamp, version, klen as u16, vlen as u32);
            self.raw_buf.extend_from_slice(&hdr);
            self.raw_buf.extend_from_slice(key);
            self.raw_buf.extend_from_slice(value);
            self.raw_slots.insert(ikey, off);
        } else {
            if let Some(&off) = self.raw_overflow.get(key) {
                let hdr = &self.raw_buf[off..off + RAW_ENTRY_HEADER_LEN];
                if stamp <= read_raw_entry_stamp(hdr) {
                    return;
                }
                let old_vlen = u32::from_le_bytes(hdr[44..48].try_into().unwrap()) as usize;
                if old_vlen == vlen {
                    write_raw_entry_header(
                        &mut self.raw_buf[off..off + RAW_ENTRY_HEADER_LEN],
                        shard_id,
                        epoch,
                        stamp,
                        version,
                        klen as u16,
                        vlen as u32,
                    );
                    let vstart = off + RAW_ENTRY_HEADER_LEN + klen;
                    self.raw_buf[vstart..vstart + vlen].copy_from_slice(value);
                    return;
                }
                self.raw_buf[off..off + 2].copy_from_slice(&RAW_DEAD_SHARD.to_le_bytes());
            } else {
                self.raw_count += 1;
            }
            let off = self.raw_buf.len();
            self.raw_buf.reserve(RAW_ENTRY_HEADER_LEN + klen + vlen);
            let mut hdr = [0u8; RAW_ENTRY_HEADER_LEN];
            write_raw_entry_header(&mut hdr, shard_id, epoch, stamp, version, klen as u16, vlen as u32);
            self.raw_buf.extend_from_slice(&hdr);
            self.raw_buf.extend_from_slice(key);
            self.raw_buf.extend_from_slice(value);
            self.raw_overflow.insert(key.to_vec(), off);
        }
    }

    fn drain(&mut self) -> Vec<BatchedReplicaEntryWire> {
        let mut out = Vec::with_capacity(self.entries.len());
        for (_, entry) in self.entries.drain() {
            out.push(entry);
        }
        out
    }

    fn drain_raw(&mut self, hub: Option<&FastReplHub>) -> (Vec<u8>, usize) {
        let count = self.raw_count;
        self.raw_count = 0;
        self.raw_slots.clear();
        self.raw_overflow.clear();
        let next_buf = if let Some(h) = hub {
            h.take_buf(self.raw_cap_bytes)
        } else {
            Vec::with_capacity(self.raw_cap_bytes)
        };
        let payload = std::mem::replace(&mut self.raw_buf, next_buf);
        (payload, count)
    }
}

/// Persistent unencrypted loopback TCP replication lane for `BatchReplicateRaw`,
/// enabled STRICTLY when `ActorQuicTlsMode::InsecureDev` is configured together
/// with `EventualMemoryShard` (`Memory` + `One` + `LocalOne` + no passivation).
/// Production `ActorQuicTlsMode::MutualTls` never binds or dials this listener.
pub struct FastReplHub {
    local_addr: std::net::SocketAddr,
    peers: RwLock<FxHashMap<ClusterNodeId, tokio::sync::mpsc::UnboundedSender<Vec<u8>>>>,
    inflight: Arc<AtomicU64>,
    buf_pool: Arc<Mutex<Vec<Vec<u8>>>>,
    tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
}

impl FastReplHub {
    pub async fn start(
        bind_ip: std::net::IpAddr,
        eventual_shards: Arc<[EventualMemoryShard]>,
        metrics: Arc<ActorClusterMetrics>,
        touched_bitmap: Arc<TouchedShardBitmap>,
    ) -> Result<Arc<Self>, std::io::Error> {
        let listener = tokio::net::TcpListener::bind((bind_ip, 0)).await?;
        let local_addr = listener.local_addr()?;
        let hub = Arc::new(Self {
            local_addr,
            peers: RwLock::new(HashMap::with_hasher(FxBuildHasher)),
            inflight: Arc::new(AtomicU64::new(0)),
            buf_pool: Arc::new(Mutex::new(Vec::with_capacity(64))),
            tasks: Mutex::new(Vec::new()),
        });
        let accept_hub = Arc::downgrade(&hub);
        let accept_task = tokio::spawn(async move {
            use tokio::io::AsyncReadExt as _;
            const MAX_RAW_FRAME: usize = 16 * 1024 * 1024;
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let _ = stream.set_nodelay(true);
                let shards = eventual_shards.clone();
                let met = metrics.clone();
                let bmp = touched_bitmap.clone();
                let reader_task = tokio::spawn(async move {
                    let mut read_buf = vec![0u8; 128 * 1024];
                    let mut read_pos = 0usize;
                    let mut read_end = 0usize;
                    let mut spans = Vec::with_capacity(256);
                    loop {
                        while read_end - read_pos >= 4 {
                            let len_bytes: [u8; 4] =
                                read_buf[read_pos..read_pos + 4].try_into().unwrap();
                            let frame_len = u32::from_le_bytes(len_bytes) as usize;
                            if frame_len == 0 || frame_len > MAX_RAW_FRAME {
                                return;
                            }
                            let total = 4 + frame_len;
                            if read_end - read_pos < total {
                                if total > read_buf.len() {
                                    if read_pos > 0 {
                                        read_buf.copy_within(read_pos..read_end, 0);
                                        read_end -= read_pos;
                                        read_pos = 0;
                                    }
                                    read_buf.resize(total, 0);
                                }
                                break;
                            }
                            let _ = apply_raw_batch_to_eventual_shards(
                                &read_buf[read_pos + 4..read_pos + total],
                                &shards,
                                &met,
                                &bmp,
                                &mut spans,
                            );
                            read_pos += total;
                        }
                        if read_pos == read_end {
                            read_pos = 0;
                            read_end = 0;
                        } else if read_pos > read_buf.len() / 2 {
                            read_buf.copy_within(read_pos..read_end, 0);
                            read_end -= read_pos;
                            read_pos = 0;
                        }
                        let Ok(n) = stream.read(&mut read_buf[read_end..]).await else {
                            break;
                        };
                        if n == 0 {
                            break;
                        }
                        read_end += n;
                    }
                });
                if let Some(h) = accept_hub.upgrade() {
                    h.tasks.lock().unwrap_or_else(|e| e.into_inner()).push(reader_task);
                } else {
                    reader_task.abort();
                    break;
                }
            }
        });
        hub.tasks.lock().unwrap_or_else(|e| e.into_inner()).push(accept_task);
        Ok(hub)
    }

    pub fn local_addr(&self) -> std::net::SocketAddr {
        self.local_addr
    }

    pub fn inflight(&self) -> u64 {
        self.inflight.load(Ordering::Acquire)
    }

    #[inline]
    fn take_buf(&self, cap: usize) -> Vec<u8> {
        if let Some(mut buf) = self.buf_pool.lock().unwrap_or_else(|e| e.into_inner()).pop() {
            buf.clear();
            buf
        } else {
            Vec::with_capacity(cap)
        }
    }

    #[inline]
    fn recycle_buf(pool: &Mutex<Vec<Vec<u8>>>, mut buf: Vec<u8>) {
        if buf.capacity() >= 4096 && buf.capacity() <= 128 * 1024 {
            let mut guard = pool.lock().unwrap_or_else(|e| e.into_inner());
            if guard.len() < 128 {
                buf.clear();
                guard.push(buf);
            }
        }
    }

    pub fn register_peer(self: &Arc<Self>, peer_id: ClusterNodeId, addr: std::net::SocketAddr) {
        {
            let guard = self.peers.read().unwrap_or_else(|e| e.into_inner());
            if guard.contains_key(&peer_id) {
                return;
            }
        }
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<Vec<u8>>();
        {
            let mut guard = self.peers.write().unwrap_or_else(|e| e.into_inner());
            if guard.contains_key(&peer_id) {
                return;
            }
            guard.insert(peer_id, tx);
        }
        let inflight = self.inflight.clone();
        let pool = self.buf_pool.clone();
        let hub_weak = Arc::downgrade(self);
        let writer_task = tokio::spawn(async move {
            use tokio::io::AsyncWriteExt as _;
            let mut connected = None;
            for _ in 0..20 {
                match tokio::net::TcpStream::connect(addr).await {
                    Ok(s) => {
                        let _ = s.set_nodelay(true);
                        connected = Some(s);
                        break;
                    }
                    Err(_) => {
                        tokio::time::sleep(Duration::from_millis(25)).await;
                    }
                }
            }
            let Some(mut stream) = connected else {
                let mut drained = 0u64;
                while let Ok(b) = rx.try_recv() {
                    Self::recycle_buf(&pool, b);
                    drained += 1;
                }
                if drained > 0 {
                    inflight.fetch_sub(drained, Ordering::Release);
                }
                if let Some(h) = hub_weak.upgrade() {
                    h.peers.write().unwrap_or_else(|e| e.into_inner()).remove(&peer_id);
                }
                return;
            };
            let mut write_buf = Vec::with_capacity(64 * 1024);
            while let Some(first) = rx.recv().await {
                write_buf.clear();
                let len = first.len() as u32;
                write_buf.extend_from_slice(&len.to_le_bytes());
                write_buf.extend_from_slice(&first);
                Self::recycle_buf(&pool, first);
                let mut batch_cnt = 1u64;
                while batch_cnt < 64 {
                    match rx.try_recv() {
                        Ok(next) => {
                            let nlen = next.len() as u32;
                            write_buf.extend_from_slice(&nlen.to_le_bytes());
                            write_buf.extend_from_slice(&next);
                            Self::recycle_buf(&pool, next);
                            batch_cnt += 1;
                        }
                        Err(_) => break,
                    }
                }
                let ok = stream.write_all(&write_buf).await.is_ok();
                inflight.fetch_sub(batch_cnt, Ordering::Release);
                if !ok {
                    break;
                }
            }
            if let Some(h) = hub_weak.upgrade() {
                h.peers.write().unwrap_or_else(|e| e.into_inner()).remove(&peer_id);
            }
        });
        self.tasks.lock().unwrap_or_else(|e| e.into_inner()).push(writer_task);
    }

    #[inline]
    pub fn send_raw(&self, peer_id: ClusterNodeId, payload: Vec<u8>) -> Result<(), Vec<u8>> {
        let guard = self.peers.read().unwrap_or_else(|e| e.into_inner());
        let Some(tx) = guard.get(&peer_id) else {
            return Err(payload);
        };
        self.inflight.fetch_add(1, Ordering::Relaxed);
        if let Err(err) = tx.send(payload) {
            self.inflight.fetch_sub(1, Ordering::Release);
            return Err(err.0);
        }
        Ok(())
    }

    pub fn shutdown(&self) {
        let mut tasks = self.tasks.lock().unwrap_or_else(|e| e.into_inner());
        for handle in tasks.drain(..) {
            handle.abort();
        }
    }
}

/// Apply a flat `BatchReplicateRaw` frame directly to `eventual_shards`, reusing
/// `spans` and updating existing `DataValue::Bytes` values in place when lengths match.
/// Returns `(applied_total, stale_total, touched_shards)`.
pub(crate) fn apply_raw_batch_to_eventual_shards(
    payload: &[u8],
    eventual_shards: &[EventualMemoryShard],
    metrics: &ActorClusterMetrics,
    touched_bitmap: &TouchedShardBitmap,
    spans: &mut Vec<(u16, usize)>,
) -> (u64, u64) {
    spans.clear();
    let mut pos = 0usize;
    while pos.saturating_add(RAW_ENTRY_HEADER_LEN) <= payload.len() {
        let hdr = &payload[pos..pos + RAW_ENTRY_HEADER_LEN];
        let shard_id = u16::from_le_bytes(hdr[0..2].try_into().unwrap());
        let klen = u16::from_le_bytes(hdr[42..44].try_into().unwrap()) as usize;
        let vlen = u32::from_le_bytes(hdr[44..48].try_into().unwrap()) as usize;
        let Some(next) = pos
            .checked_add(RAW_ENTRY_HEADER_LEN)
            .and_then(|x| x.checked_add(klen))
            .and_then(|x| x.checked_add(vlen))
        else {
            break;
        };
        if next > payload.len() {
            break;
        }
        if shard_id != RAW_DEAD_SHARD && shard_id < LOGICAL_SHARD_COUNT {
            spans.push((shard_id, pos));
        }
        pos = next;
    }
    if spans.is_empty() {
        return (0, 0);
    }
    if spans.len() > 1 {
        spans.sort_unstable_by_key(|&(sid, _)| sid);
    }
    let mut applied_total = 0u64;
    let mut stale_total = 0u64;
    let mut i = 0usize;
    while i < spans.len() {
        let shard_id = spans[i].0;
        let mut applied = 0u64;
        let mut stale = 0u64;
        {
            let mut guard = eventual_shards[shard_id as usize]
                .inner
                .write()
                .unwrap_or_else(|e| e.into_inner());
            while i < spans.len() && spans[i].0 == shard_id {
                let off = spans[i].1;
                i += 1;
                let hdr = &payload[off..off + RAW_ENTRY_HEADER_LEN];
                let epoch = u64::from_le_bytes(hdr[2..10].try_into().unwrap());
                let stamp = read_raw_entry_stamp(hdr);
                let version = u64::from_le_bytes(hdr[34..42].try_into().unwrap());
                let klen = u16::from_le_bytes(hdr[42..44].try_into().unwrap()) as usize;
                let vlen = u32::from_le_bytes(hdr[44..48].try_into().unwrap()) as usize;
                let kstart = off + RAW_ENTRY_HEADER_LEN;
                let vstart = kstart + klen;
                let key = &payload[kstart..vstart];
                if shard_for_key(key).as_u16() != shard_id {
                    continue;
                }
                let value = &payload[vstart..vstart + vlen];
                if guard.apply_lww_raw_entry_locked(epoch, stamp, version, key, value) {
                    applied += 1;
                } else {
                    stale += 1;
                }
            }
        }
        if applied > 0 {
            touched_bitmap.mark(shard_id);
        }
        applied_total += applied;
        stale_total += stale;
    }
    if applied_total > 0 {
        metrics
            .replica_syncs_applied_total
            .fetch_add(applied_total, Ordering::Relaxed);
    }
    if stale_total > 0 {
        metrics
            .replica_stale_syncs_ignored_total
            .fetch_add(stale_total, Ordering::Relaxed);
    }
    (applied_total, stale_total)
}

/// Per-node fire-and-forget replication batcher for `WriteConsistency::One`.
///
/// Coalesces outbound sibling deltas per target peer up to `max_entries` (default
/// `256`) or `flush_interval` (default `2 ms`), deduplicating repeated hot-key
/// overwrites within each batch by retaining strictly the highest
/// [`ReplicaStamp`].
#[derive(Clone)]
pub struct AsyncReplicationBatcher {
    max_entries: usize,
    flush_interval: Duration,
    inner: Arc<Mutex<BTreeMap<ClusterNodeId, PeerPendingBatch>>>,
    fast_repl: Option<Arc<FastReplHub>>,
}

impl Default for AsyncReplicationBatcher {
    fn default() -> Self {
        Self::new(
            ASYNC_REPLICATION_BATCH_MAX_ENTRIES,
            ASYNC_REPLICATION_BATCH_FLUSH_INTERVAL,
        )
    }
}

impl AsyncReplicationBatcher {
    pub fn new(max_entries: usize, flush_interval: Duration) -> Self {
        Self {
            max_entries: max_entries.max(1),
            flush_interval: flush_interval.max(Duration::from_millis(1)),
            inner: Arc::new(Mutex::new(BTreeMap::new())),
            fast_repl: None,
        }
    }

    pub fn with_fast_repl(mut self, fast_repl: Option<Arc<FastReplHub>>) -> Self {
        self.fast_repl = fast_repl;
        self
    }

    #[inline]
    fn send_raw_batch(
        &self,
        peer_id: ClusterNodeId,
        target_ref: &ActorRef<ClusterWireMessage>,
        payload: Vec<u8>,
    ) {
        if let Some(ref hub) = self.fast_repl {
            match hub.send_raw(peer_id, payload) {
                Ok(()) => return,
                Err(fallback) => {
                    target_ref.tell(ClusterWireMessage::BatchReplicateRaw { payload: fallback });
                    return;
                }
            }
        }
        target_ref.tell(ClusterWireMessage::BatchReplicateRaw { payload });
    }

    pub fn max_entries(&self) -> usize {
        self.max_entries
    }

    pub fn flush_interval(&self) -> Duration {
        self.flush_interval
    }

    pub fn pending_len(&self) -> usize {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.values().map(PeerPendingBatch::total_len).sum()
    }

    pub fn pending_for_peer(&self, peer_id: ClusterNodeId) -> usize {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.get(&peer_id).map_or(0, PeerPendingBatch::total_len)
    }

    /// Enqueue one delta for a single target peer, immediately emitting a
    /// `BatchReplicateEntries` message if that peer hits `max_entries`.
    pub fn enqueue(
        &self,
        target_peer_id: ClusterNodeId,
        peer_ref: ActorRef<ClusterWireMessage>,
        entry: BatchedReplicaEntryWire,
    ) {
        let to_send = {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let batch = guard
                .entry(target_peer_id)
                .or_insert_with(|| PeerPendingBatch::new(peer_ref.clone(), self.max_entries));
            batch.peer_ref = peer_ref;
            batch.insert_lww(entry);
            if batch.total_len() >= self.max_entries {
                let raw = if batch.raw_count > 0 {
                    Some(batch.drain_raw(self.fast_repl.as_deref()).0)
                } else {
                    None
                };
                let ents = if !batch.entries.is_empty() {
                    Some(batch.drain())
                } else {
                    None
                };
                Some((batch.peer_ref.clone(), raw, ents))
            } else {
                None
            }
        };
        if let Some((target_ref, raw, ents)) = to_send {
            if let Some(payload) = raw {
                target_ref.tell(ClusterWireMessage::BatchReplicateRaw { payload });
            }
            if let Some(entries) = ents {
                target_ref.tell(ClusterWireMessage::BatchReplicateEntries { entries });
            }
        }
    }

    /// Enqueue one delta for multiple target sibling peers under a single lock
    /// acquisition, moving `entry` into the last target.
    pub fn enqueue_multi(
        &self,
        targets: &[(ClusterNodeId, ActorRef<ClusterWireMessage>)],
        entry: BatchedReplicaEntryWire,
    ) {
        if targets.is_empty() {
            return;
        }
        let mut to_send: Vec<(
            ActorRef<ClusterWireMessage>,
            Option<Vec<u8>>,
            Option<Vec<BatchedReplicaEntryWire>>,
        )> = Vec::new();
        {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let last_idx = targets.len() - 1;
            let mut entry_opt = Some(entry);
            for (idx, (peer_id, peer_ref)) in targets.iter().enumerate() {
                let item = if idx == last_idx {
                    entry_opt.take().expect("last target moves entry")
                } else {
                    entry_opt.as_ref().expect("entry present").clone()
                };
                let batch = guard
                    .entry(*peer_id)
                    .or_insert_with(|| PeerPendingBatch::new(peer_ref.clone(), self.max_entries));
                batch.peer_ref = peer_ref.clone();
                batch.insert_lww(item);
                if batch.total_len() >= self.max_entries {
                    let raw = if batch.raw_count > 0 {
                        Some(batch.drain_raw(self.fast_repl.as_deref()).0)
                    } else {
                        None
                    };
                    let ents = if !batch.entries.is_empty() {
                        Some(batch.drain())
                    } else {
                        None
                    };
                    to_send.push((batch.peer_ref.clone(), raw, ents));
                }
            }
        }
        for (target_ref, raw, ents) in to_send {
            if let Some(payload) = raw {
                target_ref.tell(ClusterWireMessage::BatchReplicateRaw { payload });
            }
            if let Some(entries) = ents {
                target_ref.tell(ClusterWireMessage::BatchReplicateEntries { entries });
            }
        }
    }

    /// Zero-allocation sibling enqueue using `NodeShardDirectory` directly:
    /// avoids building a `Vec` of targets and skips cloning `ActorRef` on warm
    /// peer batches.
    pub fn enqueue_for_replicas(
        &self,
        replicas: &[ClusterNodeId],
        peers: &BTreeMap<ClusterNodeId, DirectoryPeer>,
        self_node_id: ClusterNodeId,
        entry: BatchedReplicaEntryWire,
    ) {
        let mut live_ids = [0u64; 8];
        let mut live_count = 0usize;
        for &id in replicas {
            if id != self_node_id && peers.contains_key(&id) {
                if live_count < live_ids.len() {
                    live_ids[live_count] = id;
                    live_count += 1;
                }
            }
        }
        if live_count == 0 {
            return;
        }
        let mut to_send: [Option<(ActorRef<ClusterWireMessage>, Vec<BatchedReplicaEntryWire>)>; 8] =
            std::array::from_fn(|_| None);
        let mut to_send_raw: [Option<(ActorRef<ClusterWireMessage>, Vec<u8>)>; 8] =
            std::array::from_fn(|_| None);
        let mut send_count = 0usize;
        let mut raw_send_count = 0usize;
        {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let mut entry_opt = Some(entry);
            let last_idx = live_count - 1;
            for (idx, &peer_id) in live_ids[..live_count].iter().enumerate() {
                let item = if idx == last_idx {
                    entry_opt.take().expect("last target moves entry")
                } else {
                    entry_opt.as_ref().expect("entry present").clone()
                };
                let batch = guard.entry(peer_id).or_insert_with(|| {
                    let pref = peers[&peer_id].node_ref.clone();
                    PeerPendingBatch::new(pref, self.max_entries)
                });
                batch.insert_lww(item);
                if batch.total_len() >= self.max_entries {
                    let pref = peers[&peer_id].node_ref.clone();
                    batch.peer_ref = pref.clone();
                    if batch.raw_count > 0 {
                        to_send_raw[raw_send_count] = Some((pref.clone(), batch.drain_raw(self.fast_repl.as_deref()).0));
                        raw_send_count += 1;
                    }
                    if !batch.entries.is_empty() {
                        to_send[send_count] = Some((pref, batch.drain()));
                        send_count += 1;
                    }
                }
            }
        }
        for slot in &mut to_send_raw[..raw_send_count] {
            if let Some((target_ref, payload)) = slot.take() {
                target_ref.tell(ClusterWireMessage::BatchReplicateRaw { payload });
            }
        }
        for slot in &mut to_send[..send_count] {
            if let Some((target_ref, entries)) = slot.take() {
                target_ref.tell(ClusterWireMessage::BatchReplicateEntries { entries });
            }
        }
    }

    /// Zero-`Vec`, zero-`bincode` flat enqueue for plain `DataValue::Bytes`
    /// (`expires_at_ms = None`) writes directly from borrowed slices.
    #[inline]
    pub fn enqueue_raw_for_replicas(
        &self,
        replicas: &[ClusterNodeId],
        peers: &BTreeMap<ClusterNodeId, DirectoryPeer>,
        self_node_id: ClusterNodeId,
        shard_id: u16,
        epoch: u64,
        stamp: ReplicaStamp,
        version: u64,
        key: &[u8],
        value: &[u8],
    ) {
        let mut live_ids = [0u64; 8];
        let mut live_count = 0usize;
        for &id in replicas {
            if id != self_node_id && peers.contains_key(&id) {
                if live_count < live_ids.len() {
                    live_ids[live_count] = id;
                    live_count += 1;
                }
            }
        }
        if live_count == 0 {
            return;
        }
        let mut to_send: [Option<(ClusterNodeId, ActorRef<ClusterWireMessage>, Vec<u8>)>; 8] =
            std::array::from_fn(|_| None);
        let mut to_send_ents: [Option<(ActorRef<ClusterWireMessage>, Vec<BatchedReplicaEntryWire>)>; 8] =
            std::array::from_fn(|_| None);
        let mut send_count = 0usize;
        let mut ent_send_count = 0usize;
        {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            for &peer_id in &live_ids[..live_count] {
                let batch = guard.entry(peer_id).or_insert_with(|| {
                    let pref = peers[&peer_id].node_ref.clone();
                    PeerPendingBatch::new(pref, self.max_entries)
                });
                batch.insert_raw_lww(shard_id, epoch, stamp, version, key, value);
                if batch.total_len() >= self.max_entries {
                    let pref = peers[&peer_id].node_ref.clone();
                    batch.peer_ref = pref.clone();
                    if batch.raw_count > 0 {
                        to_send[send_count] = Some((peer_id, pref.clone(), batch.drain_raw(self.fast_repl.as_deref()).0));
                        send_count += 1;
                    }
                    if !batch.entries.is_empty() {
                        to_send_ents[ent_send_count] = Some((pref, batch.drain()));
                        ent_send_count += 1;
                    }
                }
            }
        }
        for slot in &mut to_send[..send_count] {
            if let Some((peer_id, target_ref, payload)) = slot.take() {
                self.send_raw_batch(peer_id, &target_ref, payload);
            }
        }
        for slot in &mut to_send_ents[..ent_send_count] {
            if let Some((target_ref, entries)) = slot.take() {
                target_ref.tell(ClusterWireMessage::BatchReplicateEntries { entries });
            }
        }
    }

    /// Drain and dispatch all pending per-peer batches immediately. Returns the
    /// total number of entries sent.
    pub fn flush_all(&self) -> usize {
        let mut drained_raw = Vec::new();
        let mut drained = Vec::new();
        let mut sent = 0usize;
        {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            for (&peer_id, batch) in guard.iter_mut() {
                if batch.is_empty() {
                    continue;
                }
                if batch.raw_count > 0 {
                    let (payload, cnt) = batch.drain_raw(self.fast_repl.as_deref());
                    sent += cnt;
                    drained_raw.push((peer_id, batch.peer_ref.clone(), payload));
                }
                if !batch.entries.is_empty() {
                    let entries = batch.drain();
                    sent += entries.len();
                    drained.push((batch.peer_ref.clone(), entries));
                }
            }
        }
        for (peer_id, target_ref, payload) in drained_raw {
            self.send_raw_batch(peer_id, &target_ref, payload);
        }
        for (target_ref, entries) in drained {
            target_ref.tell(ClusterWireMessage::BatchReplicateEntries { entries });
        }
        sent
    }

    /// Prune unreachable peers not present in `live_peers` (avoiding unbounded
    /// buffering for dead nodes; reconnect/join recovers via snapshot push) and
    /// flush all remaining non-empty batches.
    pub fn flush_for_live_peers(&self, live_peers: &BTreeMap<ClusterNodeId, DirectoryPeer>) -> usize {
        let mut drained_raw = Vec::new();
        let mut drained = Vec::new();
        let mut sent = 0usize;
        {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            guard.retain(|peer_id, _| live_peers.contains_key(peer_id));
            for (&peer_id, batch) in guard.iter_mut() {
                if batch.is_empty() {
                    continue;
                }
                if let Some(peer) = live_peers.get(&peer_id) {
                    batch.peer_ref = peer.node_ref.clone();
                    if batch.raw_count > 0 {
                        let (payload, cnt) = batch.drain_raw(self.fast_repl.as_deref());
                        sent += cnt;
                        drained_raw.push((peer_id, batch.peer_ref.clone(), payload));
                    }
                    if !batch.entries.is_empty() {
                        let entries = batch.drain();
                        sent += entries.len();
                        drained.push((batch.peer_ref.clone(), entries));
                    }
                }
            }
        }
        for (peer_id, target_ref, payload) in drained_raw {
            self.send_raw_batch(peer_id, &target_ref, payload);
        }
        for (target_ref, entries) in drained {
            target_ref.tell(ClusterWireMessage::BatchReplicateEntries { entries });
        }
        sent
    }
}

/// Maximum linearizable slot accepts/commits coalesced per target peer before immediate flush.
pub const LINEARIZABLE_REPL_BATCH_MAX_ENTRIES: usize = 64;

/// Adaptive micro-batch window for coalescing cross-shard linearizable accepts/commits.
pub const LINEARIZABLE_REPL_BATCH_FLUSH_WINDOW: Duration = Duration::from_micros(50);

const STRONG_TAG_ACCEPT_BATCH: u8 = 1;
const STRONG_TAG_ACCEPT_REPLY_BATCH: u8 = 2;
const STRONG_TAG_COMMIT_BATCH: u8 = 3;
const STRONG_MAX_FRAME_BYTES: usize = 32 * 1024 * 1024;
const STRONG_REPLY_WIRE_LEN: usize = 2 + 8 + 1 + 1 + 8 + 16 + 16 + 8 + 8; // 68 bytes

#[inline]
fn put_ballot(buf: &mut Vec<u8>, b: Ballot) {
    buf.extend_from_slice(&b.round.to_le_bytes());
    buf.extend_from_slice(&b.node_id.to_le_bytes());
}

#[inline]
fn read_u16_le(src: &[u8], off: &mut usize) -> Option<u16> {
    let end = off.checked_add(2)?;
    let bytes: [u8; 2] = src.get(*off..end)?.try_into().ok()?;
    *off = end;
    Some(u16::from_le_bytes(bytes))
}

#[inline]
fn read_u32_le(src: &[u8], off: &mut usize) -> Option<u32> {
    let end = off.checked_add(4)?;
    let bytes: [u8; 4] = src.get(*off..end)?.try_into().ok()?;
    *off = end;
    Some(u32::from_le_bytes(bytes))
}

#[inline]
fn read_u64_le(src: &[u8], off: &mut usize) -> Option<u64> {
    let end = off.checked_add(8)?;
    let bytes: [u8; 8] = src.get(*off..end)?.try_into().ok()?;
    *off = end;
    Some(u64::from_le_bytes(bytes))
}

#[inline]
fn read_ballot_le(src: &[u8], off: &mut usize) -> Option<Ballot> {
    let round = read_u64_le(src, off)?;
    let node_id = read_u64_le(src, off)?;
    Some(Ballot { round, node_id })
}

fn encode_strong_accept_batch(batch: &[PendingLinearizableAccept]) -> Vec<u8> {
    let est_bytes: usize = 5
        + batch
            .iter()
            .map(|p| 90 + p.entry.key.len() + p.entry.state_bincode.len())
            .sum::<usize>();
    let mut buf = Vec::with_capacity(est_bytes);
    buf.push(STRONG_TAG_ACCEPT_BATCH);
    buf.extend_from_slice(&(batch.len() as u32).to_le_bytes());
    for item in batch {
        let e = &item.entry;
        buf.extend_from_slice(&e.shard_id.to_le_bytes());
        buf.extend_from_slice(&e.epoch.to_le_bytes());
        put_ballot(&mut buf, e.fence);
        buf.extend_from_slice(&e.seq.to_le_bytes());
        buf.extend_from_slice(&e.as_of_ts_ms.to_le_bytes());
        buf.extend_from_slice(&item.rpc_seq.to_le_bytes());
        buf.extend_from_slice(&item.max_stamp.hlc_ts_ms.to_le_bytes());
        buf.extend_from_slice(&item.max_stamp.origin_node_id.to_le_bytes());
        buf.extend_from_slice(&item.max_stamp.origin_seq.to_le_bytes());
        buf.extend_from_slice(&(e.key.len() as u32).to_le_bytes());
        buf.extend_from_slice(&e.key);
        buf.extend_from_slice(&(e.state_bincode.len() as u32).to_le_bytes());
        buf.extend_from_slice(&e.state_bincode);
    }
    buf
}

pub(crate) fn encode_strong_accept_replies(replies: &[(u64, SlotAcceptReplyWire)]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(5 + replies.len() * STRONG_REPLY_WIRE_LEN);
    buf.push(STRONG_TAG_ACCEPT_REPLY_BATCH);
    buf.extend_from_slice(&(replies.len() as u32).to_le_bytes());
    for (rpc_seq, r) in replies {
        buf.extend_from_slice(&r.shard_id.to_le_bytes());
        buf.extend_from_slice(&r.from_node_id.to_le_bytes());
        buf.push(u8::from(r.ok));
        buf.push(u8::from(r.want_roster_lease));
        buf.extend_from_slice(&rpc_seq.to_le_bytes());
        put_ballot(&mut buf, r.promised_fence);
        put_ballot(&mut buf, r.fence);
        buf.extend_from_slice(&r.seq.to_le_bytes());
        buf.extend_from_slice(&r.logical_clock_ms.to_le_bytes());
    }
    buf
}

fn encode_strong_commit_batch(entries: &[LinearizableSlotCommitEntryWire]) -> Vec<u8> {
    let est_bytes: usize = 5
        + entries
            .iter()
            .map(|e| 58 + e.key.len() + e.state_bincode.len())
            .sum::<usize>();
    let mut buf = Vec::with_capacity(est_bytes);
    buf.push(STRONG_TAG_COMMIT_BATCH);
    buf.extend_from_slice(&(entries.len() as u32).to_le_bytes());
    for e in entries {
        buf.extend_from_slice(&e.shard_id.to_le_bytes());
        buf.extend_from_slice(&e.epoch.to_le_bytes());
        put_ballot(&mut buf, e.fence);
        buf.extend_from_slice(&e.seq.to_le_bytes());
        buf.extend_from_slice(&e.granted_lease_ms.to_le_bytes());
        buf.extend_from_slice(&(e.key.len() as u32).to_le_bytes());
        buf.extend_from_slice(&e.key);
        buf.extend_from_slice(&(e.state_bincode.len() as u32).to_le_bytes());
        buf.extend_from_slice(&e.state_bincode);
    }
    buf
}

/// Persistent full-duplex multiplexed binary TCP replication hub for
/// `WriteConsistency::Linearizable` strictly under `ActorQuicTlsMode::InsecureDev`
/// with passivation disabled (Spec 0023 Wave 3–4).
///
/// Production `ActorQuicTlsMode::MutualTls` never binds or dials this listener and
/// remains strictly on authenticated QUIC via [`LinearizableReplBatcher`].
/// Eliminates QUIC stream setup, `ClusterNodeActor` mailbox hops, `tellus::Host`
/// hops, per-shard `tokio::spawn` tasks, and 64-shard `JoinSet` straggler barriers
/// by streaming each shard's accept replies back directly in-place on persist completion.
pub struct StrongReplHub {
    local_addr: std::net::SocketAddr,
    self_node_id: ClusterNodeId,
    direct_shards: DirectShardTable,
    read_views: Arc<[Arc<ShardReadFastView>]>,
    directory_rx: watch::Receiver<Option<Arc<NodeShardDirectory>>>,
    touched_bitmap: Arc<TouchedShardBitmap>,
    peers: RwLock<FxHashMap<ClusterNodeId, tokio::sync::mpsc::UnboundedSender<Vec<u8>>>>,
    tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
}

impl StrongReplHub {
    pub async fn start(
        bind_ip: std::net::IpAddr,
        self_node_id: ClusterNodeId,
        direct_shards: DirectShardTable,
        read_views: Arc<[Arc<ShardReadFastView>]>,
        directory_rx: watch::Receiver<Option<Arc<NodeShardDirectory>>>,
        touched_bitmap: Arc<TouchedShardBitmap>,
    ) -> Result<Arc<Self>, std::io::Error> {
        let listener = tokio::net::TcpListener::bind((bind_ip, 0)).await?;
        let local_addr = listener.local_addr()?;
        let hub = Arc::new(Self {
            local_addr,
            self_node_id,
            direct_shards,
            read_views,
            directory_rx,
            touched_bitmap,
            peers: RwLock::new(HashMap::with_hasher(FxBuildHasher)),
            tasks: Mutex::new(Vec::new()),
        });
        let accept_hub = Arc::downgrade(&hub);
        let accept_task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let _ = stream.set_nodelay(true);
                let Some(h) = accept_hub.upgrade() else {
                    break;
                };
                let (read_half, write_half) = stream.into_split();
                let (reply_tx, reply_rx) = tokio::sync::mpsc::unbounded_channel::<Vec<u8>>();
                let writer = tokio::spawn(Self::run_writer_loop(write_half, reply_rx, None));
                let reader = tokio::spawn(Self::run_server_reader_loop(
                    read_half,
                    reply_tx,
                    h.self_node_id,
                    h.direct_shards.clone(),
                    h.directory_rx.clone(),
                    h.touched_bitmap.clone(),
                ));
                let mut guard = h.tasks.lock().unwrap_or_else(|e| e.into_inner());
                guard.push(writer);
                guard.push(reader);
            }
        });
        hub.tasks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(accept_task);
        Ok(hub)
    }

    pub fn local_addr(&self) -> std::net::SocketAddr {
        self.local_addr
    }

    async fn run_writer_loop(
        mut write_half: tokio::net::tcp::OwnedWriteHalf,
        mut rx: tokio::sync::mpsc::UnboundedReceiver<Vec<u8>>,
        on_disconnect: Option<(std::sync::Weak<Self>, ClusterNodeId)>,
    ) {
        use tokio::io::AsyncWriteExt as _;
        let mut write_buf = Vec::with_capacity(64 * 1024);
        while let Some(first) = rx.recv().await {
            write_buf.clear();
            write_buf.extend_from_slice(&(first.len() as u32).to_le_bytes());
            write_buf.extend_from_slice(&first);
            let mut cnt = 1usize;
            while cnt < 64 {
                match rx.try_recv() {
                    Ok(next) => {
                        write_buf.extend_from_slice(&(next.len() as u32).to_le_bytes());
                        write_buf.extend_from_slice(&next);
                        cnt += 1;
                    }
                    Err(_) => break,
                }
            }
            if write_half.write_all(&write_buf).await.is_err() {
                break;
            }
        }
        if let Some((weak, peer_id)) = on_disconnect {
            if let Some(h) = weak.upgrade() {
                h.peers
                    .write()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&peer_id);
            }
        }
    }

    async fn run_server_reader_loop(
        mut read_half: tokio::net::tcp::OwnedReadHalf,
        reply_tx: tokio::sync::mpsc::UnboundedSender<Vec<u8>>,
        self_node_id: ClusterNodeId,
        direct_shards: DirectShardTable,
        directory_rx: watch::Receiver<Option<Arc<NodeShardDirectory>>>,
        touched_bitmap: Arc<TouchedShardBitmap>,
    ) {
        use tokio::io::AsyncReadExt as _;
        let mut read_buf = vec![0u8; 128 * 1024];
        let mut read_pos = 0usize;
        let mut read_end = 0usize;
        loop {
            while read_end - read_pos >= 4 {
                let len_bytes: [u8; 4] = read_buf[read_pos..read_pos + 4].try_into().unwrap();
                let frame_len = u32::from_le_bytes(len_bytes) as usize;
                if frame_len == 0 || frame_len > STRONG_MAX_FRAME_BYTES {
                    return;
                }
                let total = 4 + frame_len;
                if read_end - read_pos < total {
                    if total > read_buf.len() {
                        if read_pos > 0 {
                            read_buf.copy_within(read_pos..read_end, 0);
                            read_end -= read_pos;
                            read_pos = 0;
                        }
                        read_buf.resize(total, 0);
                    }
                    break;
                }
                let frame = &read_buf[read_pos + 4..read_pos + total];
                let Some(dir) = directory_rx.borrow().clone() else {
                    read_pos += total;
                    continue;
                };
                match frame[0] {
                    STRONG_TAG_ACCEPT_BATCH => {
                        Self::handle_accept_batch_frame(
                            &frame[1..],
                            self_node_id,
                            &direct_shards,
                            dir.strong_memory_shards.as_ref(),
                            &dir.host,
                            &touched_bitmap,
                            &reply_tx,
                        );
                    }
                    STRONG_TAG_COMMIT_BATCH => {
                        Self::handle_commit_batch_frame(
                            &frame[1..],
                            &direct_shards,
                            dir.strong_memory_shards.as_ref(),
                            &dir.host,
                            &touched_bitmap,
                        );
                    }
                    _ => return,
                }
                read_pos += total;
            }
            if read_pos == read_end {
                read_pos = 0;
                read_end = 0;
            } else if read_pos > read_buf.len() / 2 {
                read_buf.copy_within(read_pos..read_end, 0);
                read_end -= read_pos;
                read_pos = 0;
            }
            let Ok(n) = read_half.read(&mut read_buf[read_end..]).await else {
                break;
            };
            if n == 0 {
                break;
            }
            read_end += n;
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_accept_batch_frame(
        body: &[u8],
        self_node_id: ClusterNodeId,
        direct_shards: &DirectShardTable,
        strong_memory_shards: Option<&StrongMemoryShardTable>,
        host: &ActorRef<HostEnvelope<u16, ShardReplicaCommand>>,
        touched_bitmap: &TouchedShardBitmap,
        reply_tx: &tokio::sync::mpsc::UnboundedSender<Vec<u8>>,
    ) {
        let mut off = 0usize;
        let Some(count) = read_u32_le(body, &mut off) else {
            return;
        };
        let mut batched_replies: Vec<(u64, SlotAcceptReplyWire)> = Vec::with_capacity(count as usize);
        let mut per_shard: FxHashMap<
            u16,
            (Vec<LinearizableSlotAcceptItem>, Vec<((Ballot, u64), u64)>),
        > = HashMap::with_hasher(FxBuildHasher);

        for _ in 0..count {
            let Some(shard_id) = read_u16_le(body, &mut off) else {
                return;
            };
            let Some(epoch) = read_u64_le(body, &mut off) else {
                return;
            };
            let Some(fence) = read_ballot_le(body, &mut off) else {
                return;
            };
            let Some(seq) = read_u64_le(body, &mut off) else {
                return;
            };
            let Some(as_of_ts_ms) = read_u64_le(body, &mut off) else {
                return;
            };
            let Some(rpc_seq) = read_u64_le(body, &mut off) else {
                return;
            };
            let Some(stamp_hlc) = read_u64_le(body, &mut off) else {
                return;
            };
            let Some(stamp_node) = read_u64_le(body, &mut off) else {
                return;
            };
            let Some(stamp_origin) = read_u64_le(body, &mut off) else {
                return;
            };
            let Some(key_len) = read_u32_le(body, &mut off) else {
                return;
            };
            let Some(key_end) = off.checked_add(key_len as usize) else {
                return;
            };
            let Some(key_slice) = body.get(off..key_end) else {
                return;
            };
            off = key_end;
            let Some(state_len) = read_u32_le(body, &mut off) else {
                return;
            };
            let Some(state_end) = off.checked_add(state_len as usize) else {
                return;
            };
            let Some(state_slice) = body.get(off..state_end) else {
                return;
            };
            off = state_end;

            if shard_id >= LOGICAL_SHARD_COUNT || state_slice.is_empty() {
                batched_replies.push((
                    rpc_seq,
                    SlotAcceptReplyWire {
                        shard_id,
                        from_node_id: self_node_id,
                        ok: false,
                        promised_fence: Ballot::ZERO,
                        fence,
                        seq,
                        logical_clock_ms: 0,
                        want_roster_lease: false,
                    },
                ));
                continue;
            }
            touched_bitmap.mark(shard_id);
            let entry = per_shard
                .entry(shard_id)
                .or_insert_with(|| (Vec::with_capacity(4), Vec::with_capacity(4)));
            entry.0.push(LinearizableSlotAcceptItem {
                epoch,
                fence,
                seq,
                key: key_slice.to_vec(),
                as_of_ts_ms,
                state_stamp: ReplicaStamp {
                    hlc_ts_ms: stamp_hlc,
                    origin_node_id: stamp_node,
                    origin_seq: stamp_origin,
                },
                state_value: None,
                state_bincode: state_slice.to_vec(),
            });
            entry.1.push(((fence, seq), rpc_seq));
        }

        // Resident Memory fast path: execute inline and coalesce all shard replies into
        // ONE TCP reply frame. Disk WAL / unfenced / joint-reconfig fall back to DirectTcp.
        for (shard_id, (shard_entries, rpc_pairs)) in per_shard {
            if let Some(cell) = strong_memory_shards.and_then(|t| t[shard_id as usize].get()) {
                match cell.try_inline_backup_accept_batch(
                    shard_entries,
                    rpc_pairs,
                    &mut batched_replies,
                ) {
                    Ok(should_drain) => {
                        if should_drain {
                            tell_shard_direct_or_host(
                                Some(direct_shards),
                                host,
                                shard_id,
                                ShardReplicaCommand::DrainReadyPrimaryWork,
                            );
                        }
                        continue;
                    }
                    Err((fallback_entries, fallback_pairs)) => {
                        tell_shard_direct_or_host(
                            Some(direct_shards),
                            host,
                            shard_id,
                            ShardReplicaCommand::BatchHandleLinearizableSlotAccept {
                                entries: fallback_entries,
                                reply_to: BatchAcceptReply::DirectTcp {
                                    reply_tx: reply_tx.clone(),
                                    rpc_pairs: fallback_pairs,
                                },
                            },
                        );
                        continue;
                    }
                }
            }
            tell_shard_direct_or_host(
                Some(direct_shards),
                host,
                shard_id,
                ShardReplicaCommand::BatchHandleLinearizableSlotAccept {
                    entries: shard_entries,
                    reply_to: BatchAcceptReply::DirectTcp {
                        reply_tx: reply_tx.clone(),
                        rpc_pairs,
                    },
                },
            );
        }

        if !batched_replies.is_empty() {
            let _ = reply_tx.send(encode_strong_accept_replies(&batched_replies));
        }
    }

    fn handle_commit_batch_frame(
        body: &[u8],
        direct_shards: &DirectShardTable,
        strong_memory_shards: Option<&StrongMemoryShardTable>,
        host: &ActorRef<HostEnvelope<u16, ShardReplicaCommand>>,
        touched_bitmap: &TouchedShardBitmap,
    ) {
        let mut off = 0usize;
        let Some(count) = read_u32_le(body, &mut off) else {
            return;
        };
        let mut per_shard: FxHashMap<u16, Vec<LinearizableSlotCommitItem>> =
            HashMap::with_hasher(FxBuildHasher);
        for _ in 0..count {
            let Some(shard_id) = read_u16_le(body, &mut off) else {
                return;
            };
            let Some(epoch) = read_u64_le(body, &mut off) else {
                return;
            };
            let Some(fence) = read_ballot_le(body, &mut off) else {
                return;
            };
            let Some(seq) = read_u64_le(body, &mut off) else {
                return;
            };
            let Some(granted_lease_ms) = read_u64_le(body, &mut off) else {
                return;
            };
            let Some(key_len) = read_u32_le(body, &mut off) else {
                return;
            };
            let Some(key_end) = off.checked_add(key_len as usize) else {
                return;
            };
            let Some(key_slice) = body.get(off..key_end) else {
                return;
            };
            off = key_end;
            let Some(state_len) = read_u32_le(body, &mut off) else {
                return;
            };
            let Some(state_end) = off.checked_add(state_len as usize) else {
                return;
            };
            let Some(state_slice) = body.get(off..state_end) else {
                return;
            };
            off = state_end;
            if shard_id >= LOGICAL_SHARD_COUNT {
                continue;
            }
            touched_bitmap.mark(shard_id);
            per_shard
                .entry(shard_id)
                .or_insert_with(|| Vec::with_capacity(4))
                .push(LinearizableSlotCommitItem {
                    epoch,
                    fence,
                    seq,
                    key: key_slice.to_vec(),
                    state_value: None,
                    state_bincode: state_slice.to_vec(),
                    granted_lease_ms,
                });
        }
        for (shard_id, shard_entries) in per_shard {
            if let Some(cell) = strong_memory_shards.and_then(|t| t[shard_id as usize].get()) {
                let origin_ref = direct_shards[shard_id as usize]
                    .read()
                    .ok()
                    .and_then(|g| g.clone());
                cell.try_inline_backup_commit_batch(shard_entries, origin_ref.as_ref());
                continue;
            }
            tell_shard_direct_or_host(
                Some(direct_shards),
                host,
                shard_id,
                ShardReplicaCommand::BatchHandleLinearizableSlotCommit {
                    entries: shard_entries,
                },
            );
        }
    }

    async fn run_client_reply_reader_loop(
        mut read_half: tokio::net::tcp::OwnedReadHalf,
        direct_shards: DirectShardTable,
        read_views: Arc<[Arc<ShardReadFastView>]>,
        directory_rx: watch::Receiver<Option<Arc<NodeShardDirectory>>>,
    ) {
        use tokio::io::AsyncReadExt as _;
        let mut read_buf = vec![0u8; 64 * 1024];
        let mut read_pos = 0usize;
        let mut read_end = 0usize;
        loop {
            while read_end - read_pos >= 4 {
                let len_bytes: [u8; 4] = read_buf[read_pos..read_pos + 4].try_into().unwrap();
                let frame_len = u32::from_le_bytes(len_bytes) as usize;
                if frame_len == 0 || frame_len > STRONG_MAX_FRAME_BYTES {
                    return;
                }
                let total = 4 + frame_len;
                if read_end - read_pos < total {
                    if total > read_buf.len() {
                        if read_pos > 0 {
                            read_buf.copy_within(read_pos..read_end, 0);
                            read_end -= read_pos;
                            read_pos = 0;
                        }
                        read_buf.resize(total, 0);
                    }
                    break;
                }
                let frame = &read_buf[read_pos + 4..read_pos + total];
                if frame[0] == STRONG_TAG_ACCEPT_REPLY_BATCH {
                    if let Some(dir) = directory_rx.borrow().clone() {
                        Self::dispatch_reply_batch_frame(
                            &frame[1..],
                            &direct_shards,
                            dir.strong_memory_shards.as_ref(),
                            &read_views,
                            &dir.host,
                        );
                    }
                }
                read_pos += total;
            }
            if read_pos == read_end {
                read_pos = 0;
                read_end = 0;
            } else if read_pos > read_buf.len() / 2 {
                read_buf.copy_within(read_pos..read_end, 0);
                read_end -= read_pos;
                read_pos = 0;
            }
            let Ok(n) = read_half.read(&mut read_buf[read_end..]).await else {
                break;
            };
            if n == 0 {
                break;
            }
            read_end += n;
        }
    }

    fn dispatch_reply_batch_frame(
        body: &[u8],
        direct_shards: &DirectShardTable,
        strong_memory_shards: Option<&StrongMemoryShardTable>,
        read_views: &[Arc<ShardReadFastView>],
        host: &ActorRef<HostEnvelope<u16, ShardReplicaCommand>>,
    ) {
        let mut off = 0usize;
        let Some(count) = read_u32_le(body, &mut off) else {
            return;
        };
        let mut per_shard: FxHashMap<u16, Vec<(u64, u64, SlotAcceptReplyWire)>> =
            HashMap::with_hasher(FxBuildHasher);
        for _ in 0..count {
            let Some(shard_id) = read_u16_le(body, &mut off) else {
                return;
            };
            let Some(from_node_id) = read_u64_le(body, &mut off) else {
                return;
            };
            let Some(&ok_b) = body.get(off) else {
                return;
            };
            off += 1;
            let Some(&want_b) = body.get(off) else {
                return;
            };
            off += 1;
            let Some(rpc_seq) = read_u64_le(body, &mut off) else {
                return;
            };
            let Some(promised_fence) = read_ballot_le(body, &mut off) else {
                return;
            };
            let Some(fence) = read_ballot_le(body, &mut off) else {
                return;
            };
            let Some(seq) = read_u64_le(body, &mut off) else {
                return;
            };
            let Some(logical_clock_ms) = read_u64_le(body, &mut off) else {
                return;
            };
            if shard_id >= LOGICAL_SHARD_COUNT {
                continue;
            }
            let ok = ok_b != 0;
            let want_roster_lease = want_b != 0;
            // Skip waking the primary shard actor for redundant post-quorum 2nd-backup
            // accept replies whose slot is already strictly below the minimum inflight seq.
            // Rejections (`!ok`) and lease-grant requests (`want_roster_lease`) are ALWAYS delivered.
            if ok
                && !want_roster_lease
                && read_views[shard_id as usize].is_slot_already_committed(fence, seq)
            {
                continue;
            }
            let reply = SlotAcceptReplyWire {
                shard_id,
                from_node_id,
                ok,
                promised_fence,
                fence,
                seq,
                logical_clock_ms,
                want_roster_lease,
            };
            per_shard
                .entry(shard_id)
                .or_insert_with(|| Vec::with_capacity(4))
                .push((seq, rpc_seq, reply));
        }
        for (shard_id, mut shard_replies) in per_shard {
            if let Some(cell) = strong_memory_shards.and_then(|t| t[shard_id as usize].get()) {
                let origin_ref = direct_shards[shard_id as usize]
                    .read()
                    .ok()
                    .and_then(|g| g.clone());
                match cell.try_inline_accept_replies(shard_replies, origin_ref.as_ref()) {
                    Ok(()) => continue,
                    Err(fallback) => shard_replies = fallback,
                }
            }
            if shard_replies.len() == 1 {
                let (seq, rpc_seq, reply) = shard_replies.into_iter().next().unwrap();
                tell_shard_direct_or_host(
                    Some(direct_shards),
                    host,
                    shard_id,
                    ShardReplicaCommand::SlotAcceptResponded {
                        seq,
                        rpc_seq,
                        reply,
                    },
                );
            } else {
                tell_shard_direct_or_host(
                    Some(direct_shards),
                    host,
                    shard_id,
                    ShardReplicaCommand::BatchSlotAcceptResponded {
                        replies: shard_replies,
                    },
                );
            }
        }
    }

    pub fn register_peer(self: &Arc<Self>, peer_id: ClusterNodeId, addr: std::net::SocketAddr) {
        {
            let guard = self.peers.read().unwrap_or_else(|e| e.into_inner());
            if guard.contains_key(&peer_id) {
                return;
            }
        }
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<Vec<u8>>();
        {
            let mut guard = self.peers.write().unwrap_or_else(|e| e.into_inner());
            if guard.contains_key(&peer_id) {
                return;
            }
            guard.insert(peer_id, tx);
        }
        let hub_weak = Arc::downgrade(self);
        let direct_shards = self.direct_shards.clone();
        let read_views = self.read_views.clone();
        let directory_rx = self.directory_rx.clone();
        let conn_task = tokio::spawn(async move {
            let mut connected = None;
            for _ in 0..20 {
                match tokio::net::TcpStream::connect(addr).await {
                    Ok(s) => {
                        let _ = s.set_nodelay(true);
                        connected = Some(s);
                        break;
                    }
                    Err(_) => {
                        tokio::time::sleep(Duration::from_millis(25)).await;
                    }
                }
            }
            let Some(stream) = connected else {
                if let Some(h) = hub_weak.upgrade() {
                    h.peers
                        .write()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove(&peer_id);
                }
                return;
            };
            let (read_half, write_half) = stream.into_split();
            let reader_handle = tokio::spawn(Self::run_client_reply_reader_loop(
                read_half,
                direct_shards,
                read_views,
                directory_rx,
            ));
            Self::run_writer_loop(write_half, rx, Some((hub_weak, peer_id))).await;
            reader_handle.abort();
        });
        self.tasks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(conn_task);
    }

    pub(crate) fn send_accept_batch(
        &self,
        peer_id: ClusterNodeId,
        batch: &[PendingLinearizableAccept],
    ) -> Result<(), ()> {
        let tx = {
            let guard = self.peers.read().unwrap_or_else(|e| e.into_inner());
            guard.get(&peer_id).cloned()
        };
        let Some(tx) = tx else {
            return Err(());
        };
        let frame = encode_strong_accept_batch(batch);
        tx.send(frame).map_err(|_| ())
    }

    pub fn send_commit_batch(
        &self,
        peer_id: ClusterNodeId,
        entries: &[LinearizableSlotCommitEntryWire],
    ) -> Result<(), ()> {
        let tx = {
            let guard = self.peers.read().unwrap_or_else(|e| e.into_inner());
            guard.get(&peer_id).cloned()
        };
        let Some(tx) = tx else {
            return Err(());
        };
        let frame = encode_strong_commit_batch(entries);
        tx.send(frame).map_err(|_| ())
    }

    pub fn shutdown(&self) {
        self.peers
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        let tasks = std::mem::take(&mut *self.tasks.lock().unwrap_or_else(|e| e.into_inner()));
        for t in tasks {
            t.abort();
        }
    }
}

pub(crate) struct PendingLinearizableAccept {
    entry: LinearizableSlotAcceptEntryWire,
    max_stamp: ReplicaStamp,
    origin_shard_ref: ActorRef<Hosted<ShardReplicaCommand>>,
    rpc_seq: u64,
}

struct PeerLinearizableQueue {
    peer_ref: ActorRef<ClusterWireMessage>,
    accepts: Vec<PendingLinearizableAccept>,
    commits: Vec<LinearizableSlotCommitEntryWire>,
}

/// Cross-shard per-peer batcher for 1-RTT linearizable slot accepts and commits
/// (Spec 0023 Wave 2–4, REQ-SWP-003).
///
/// Coalesces outbound `LinearizableSlotAccept` and `LinearizableSlotCommit` across
/// all shards targeting the same sibling peer into single batched RPCs (over
/// [`StrongReplHub`] persistent TCP when enabled in `InsecureDev`, or authenticated
/// QUIC in `MutualTls` / fallback), correlating replies strictly by
/// `(shard_id, fence, seq)` without per-write temporary `context.reply_to` actors
/// or synthesized `ok: false` timeouts (`P1-2`).
#[derive(Clone)]
pub struct LinearizableReplBatcher {
    max_entries: usize,
    flush_window: Duration,
    ask_timeout: Duration,
    strong_repl: Option<Arc<StrongReplHub>>,
    inner: Arc<Mutex<FxHashMap<ClusterNodeId, PeerLinearizableQueue>>>,
    notify: Arc<Notify>,
    commit_notify: Arc<Notify>,
}

impl LinearizableReplBatcher {
    pub fn new(max_entries: usize, flush_window: Duration, ask_timeout: Duration) -> Self {
        Self {
            max_entries: max_entries.max(1),
            flush_window,
            ask_timeout: ask_timeout.max(Duration::from_secs(2)),
            strong_repl: None,
            inner: Arc::new(Mutex::new(HashMap::with_hasher(FxBuildHasher))),
            notify: Arc::new(Notify::new()),
            commit_notify: Arc::new(Notify::new()),
        }
    }

    pub fn with_strong_repl(mut self, strong_repl: Option<Arc<StrongReplHub>>) -> Self {
        self.strong_repl = strong_repl;
        self
    }

    pub fn flush_window(&self) -> Duration {
        self.flush_window
    }

    pub fn enqueue_accept(
        &self,
        peer_id: ClusterNodeId,
        peer_ref: ActorRef<ClusterWireMessage>,
        entry: LinearizableSlotAcceptEntryWire,
        max_stamp: ReplicaStamp,
        origin_shard_ref: ActorRef<Hosted<ShardReplicaCommand>>,
        rpc_seq: u64,
    ) {
        let mut flush_now: Option<(
            ActorRef<ClusterWireMessage>,
            Vec<LinearizableSlotCommitEntryWire>,
            Vec<PendingLinearizableAccept>,
        )> = None;
        let mut wake = false;
        {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let q = guard.entry(peer_id).or_insert_with(|| PeerLinearizableQueue {
                peer_ref: peer_ref.clone(),
                accepts: Vec::with_capacity(self.max_entries),
                commits: Vec::with_capacity(self.max_entries.max(256)),
            });
            q.peer_ref = peer_ref;
            let was_empty = q.accepts.is_empty();
            q.accepts.push(PendingLinearizableAccept {
                entry,
                max_stamp,
                origin_shard_ref,
                rpc_seq,
            });
            if q.accepts.len() >= self.max_entries {
                let drained_commits = if q.commits.is_empty() {
                    Vec::new()
                } else {
                    std::mem::replace(
                        &mut q.commits,
                        Vec::with_capacity(self.max_entries.max(256)),
                    )
                };
                let drained_accepts = std::mem::replace(
                    &mut q.accepts,
                    Vec::with_capacity(self.max_entries),
                );
                flush_now = Some((q.peer_ref.clone(), drained_commits, drained_accepts));
            } else if was_empty {
                wake = true;
            }
        }
        if let Some((target_ref, commits, batch)) = flush_now {
            if !commits.is_empty() {
                self.dispatch_commit_batch(peer_id, target_ref.clone(), commits);
            }
            self.dispatch_accept_batch(peer_id, target_ref, batch);
        } else if wake {
            self.notify.notify_one();
        }
    }

    pub fn enqueue_commit(
        &self,
        peer_id: ClusterNodeId,
        peer_ref: ActorRef<ClusterWireMessage>,
        entry: LinearizableSlotCommitEntryWire,
    ) {
        let max_commit_entries = self.max_entries.max(256);
        let mut flush_now: Option<(
            ActorRef<ClusterWireMessage>,
            Vec<LinearizableSlotCommitEntryWire>,
        )> = None;
        let mut wake_commit = false;
        {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let q = guard.entry(peer_id).or_insert_with(|| PeerLinearizableQueue {
                peer_ref: peer_ref.clone(),
                accepts: Vec::with_capacity(self.max_entries),
                commits: Vec::with_capacity(max_commit_entries),
            });
            q.peer_ref = peer_ref;
            let was_empty = q.commits.is_empty();
            q.commits.push(entry);
            if q.commits.len() >= max_commit_entries {
                let drained = std::mem::replace(
                    &mut q.commits,
                    Vec::with_capacity(max_commit_entries),
                );
                flush_now = Some((q.peer_ref.clone(), drained));
            } else if was_empty {
                wake_commit = true;
            }
        }
        if let Some((target_ref, entries)) = flush_now {
            self.dispatch_commit_batch(peer_id, target_ref, entries);
        } else if wake_commit {
            self.commit_notify.notify_one();
        }
    }

    fn dispatch_commit_batch(
        &self,
        peer_id: ClusterNodeId,
        peer_ref: ActorRef<ClusterWireMessage>,
        entries: Vec<LinearizableSlotCommitEntryWire>,
    ) {
        if entries.is_empty() {
            return;
        }
        if let Some(ref hub) = self.strong_repl {
            if hub.send_commit_batch(peer_id, &entries).is_ok() {
                return;
            }
        }
        peer_ref.tell(ClusterWireMessage::BatchLinearizableSlotCommit { entries });
    }

    fn dispatch_accept_batch(
        &self,
        peer_id: ClusterNodeId,
        peer_ref: ActorRef<ClusterWireMessage>,
        batch: Vec<PendingLinearizableAccept>,
    ) {
        if batch.is_empty() {
            return;
        }
        if let Some(ref hub) = self.strong_repl {
            if hub.send_accept_batch(peer_id, &batch).is_ok() {
                return;
            }
        }
        let ask_timeout = self.ask_timeout;
        let mut wire_entries = Vec::with_capacity(batch.len());
        let mut routing: HashMap<(u16, Ballot, u64), (ActorRef<Hosted<ShardReplicaCommand>>, u64)> =
            HashMap::with_capacity(batch.len());
        for item in batch {
            let key = (item.entry.shard_id, item.entry.fence, item.entry.seq);
            routing.insert(key, (item.origin_shard_ref, item.rpc_seq));
            wire_entries.push(item.entry);
        }
        tokio::spawn(async move {
            let Ok(BatchSlotAcceptReplyWire { replies }) = peer_ref
                .ask(ask_timeout, |reply_to| {
                    ClusterWireMessage::BatchLinearizableSlotAccept {
                        entries: wire_entries,
                        reply_to,
                    }
                })
                .await
            else {
                // P1-2: never synthesize ok=false on ask failure/timeout; primary's
                // per-slot deadline sweeper handles missing sibling replies cleanly.
                return;
            };
            let mut per_shard: HashMap<
                ActorId,
                (
                    ActorRef<Hosted<ShardReplicaCommand>>,
                    Vec<(u64, u64, SlotAcceptReplyWire)>,
                ),
            > = HashMap::new();
            for reply in replies {
                let key = (reply.shard_id, reply.fence, reply.seq);
                if let Some((origin_ref, rpc_seq)) = routing.remove(&key) {
                    let seq = reply.seq;
                    per_shard
                        .entry(origin_ref.actor_id())
                        .or_insert_with(|| (origin_ref, Vec::with_capacity(4)))
                        .1
                        .push((seq, rpc_seq, reply));
                }
            }
            for (_, (shard_ref, shard_replies)) in per_shard {
                if shard_replies.len() == 1 {
                    let (seq, rpc_seq, reply) = shard_replies.into_iter().next().unwrap();
                    shard_ref.tell(Hosted::Message(ShardReplicaCommand::SlotAcceptResponded {
                        seq,
                        rpc_seq,
                        reply,
                    }));
                } else {
                    shard_ref.tell(Hosted::Message(
                        ShardReplicaCommand::BatchSlotAcceptResponded {
                            replies: shard_replies,
                        },
                    ));
                }
            }
        });
    }

    pub fn flush_all(&self) -> usize {
        let max_commit_entries = self.max_entries.max(256);
        let mut drained_accepts: Vec<(
            ClusterNodeId,
            ActorRef<ClusterWireMessage>,
            Vec<PendingLinearizableAccept>,
        )> = Vec::new();
        let mut drained_commits: Vec<(
            ClusterNodeId,
            ActorRef<ClusterWireMessage>,
            Vec<LinearizableSlotCommitEntryWire>,
        )> = Vec::new();
        let mut count = 0usize;
        {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            for (&peer_id, q) in guard.iter_mut() {
                if !q.accepts.is_empty() {
                    let batch = std::mem::replace(
                        &mut q.accepts,
                        Vec::with_capacity(self.max_entries),
                    );
                    count += batch.len();
                    drained_accepts.push((peer_id, q.peer_ref.clone(), batch));
                }
                if !q.commits.is_empty() {
                    let entries = std::mem::replace(
                        &mut q.commits,
                        Vec::with_capacity(max_commit_entries),
                    );
                    count += entries.len();
                    drained_commits.push((peer_id, q.peer_ref.clone(), entries));
                }
            }
        }
        for (peer_id, peer_ref, entries) in drained_commits {
            self.dispatch_commit_batch(peer_id, peer_ref, entries);
        }
        for (peer_id, peer_ref, batch) in drained_accepts {
            self.dispatch_accept_batch(peer_id, peer_ref, batch);
        }
        count
    }

    fn flush_accepts_only(&self) -> usize {
        let max_commit_entries = self.max_entries.max(256);
        let mut drained: Vec<(
            ClusterNodeId,
            ActorRef<ClusterWireMessage>,
            Vec<LinearizableSlotCommitEntryWire>,
            Vec<PendingLinearizableAccept>,
        )> = Vec::new();
        let mut count = 0usize;
        {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            for (&peer_id, q) in guard.iter_mut() {
                if !q.accepts.is_empty() {
                    let commits = if q.commits.is_empty() {
                        Vec::new()
                    } else {
                        std::mem::replace(
                            &mut q.commits,
                            Vec::with_capacity(max_commit_entries),
                        )
                    };
                    let batch = std::mem::replace(
                        &mut q.accepts,
                        Vec::with_capacity(self.max_entries),
                    );
                    count += commits.len() + batch.len();
                    drained.push((peer_id, q.peer_ref.clone(), commits, batch));
                }
            }
        }
        for (peer_id, peer_ref, commits, batch) in drained {
            if !commits.is_empty() {
                self.dispatch_commit_batch(peer_id, peer_ref.clone(), commits);
            }
            self.dispatch_accept_batch(peer_id, peer_ref, batch);
        }
        count
    }

    fn flush_commits_only(&self) -> usize {
        let max_commit_entries = self.max_entries.max(256);
        let mut drained_commits: Vec<(
            ClusterNodeId,
            ActorRef<ClusterWireMessage>,
            Vec<LinearizableSlotCommitEntryWire>,
        )> = Vec::new();
        let mut count = 0usize;
        {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            for (&peer_id, q) in guard.iter_mut() {
                if !q.commits.is_empty() {
                    let entries = std::mem::replace(
                        &mut q.commits,
                        Vec::with_capacity(max_commit_entries),
                    );
                    count += entries.len();
                    drained_commits.push((peer_id, q.peer_ref.clone(), entries));
                }
            }
        }
        for (peer_id, peer_ref, entries) in drained_commits {
            self.dispatch_commit_batch(peer_id, peer_ref, entries);
        }
        count
    }

    pub fn spawn_flusher(self: &Arc<Self>) -> tokio::task::JoinHandle<()> {
        let batcher = self.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = batcher.notify.notified() => {
                        // Yield once to coalesce same-tick pipelined shards, flushing any
                        // queued commits ahead of outbound accepts for each peer.
                        tokio::task::yield_now().await;
                        batcher.flush_accepts_only();
                    }
                    _ = batcher.commit_notify.notified() => {
                        tokio::task::yield_now().await;
                        batcher.flush_commits_only();
                    }
                }
            }
        })
    }
}

/// Mutable in-memory shard state owned by [`EventualMemoryShard`].
///
/// Disjoint partition invariant: a key is either in `fast_bytes` (plain TTL-free
/// `DataValue::Bytes` with `(stamp, version, value)`) OR in `(key_stamps, data.entries)`
/// (tombstones, TTL entries, and rich types) — never both.
pub struct EventualShardState {
    pub data: ShardData,
    pub(crate) key_stamps: FxHashMap<Vec<u8>, ReplicaStamp>,
    pub(crate) fast_bytes: FxHashMap<Vec<u8>, (ReplicaStamp, u64, Vec<u8>)>,
    pub epoch: u64,
    pub origin_seq: u64,
    pub max_stamp: ReplicaStamp,
}

impl Default for EventualShardState {
    fn default() -> Self {
        Self {
            data: ShardData::new(),
            key_stamps: HashMap::with_hasher(FxBuildHasher),
            fast_bytes: HashMap::with_hasher(FxBuildHasher),
            epoch: 0,
            origin_seq: 0,
            max_stamp: ReplicaStamp::default(),
        }
    }
}

impl EventualShardState {
    #[inline]
    fn demote_fast_key(&mut self, key: &[u8]) {
        if let Some((st, ver, val)) = self.fast_bytes.remove(key) {
            let kvec = key.to_vec();
            self.data.sync_entry_record(
                st.hlc_ts_ms,
                kvec.clone(),
                Some(EntryRecord {
                    value: DataValue::Bytes(val),
                    version: ver,
                    expires_at_ms: None,
                }),
            );
            self.key_stamps.insert(kvec, st);
        }
    }

    #[inline]
    fn apply_lww_entry_locked(
        &mut self,
        epoch: u64,
        stamp: ReplicaStamp,
        key: Vec<u8>,
        record: Option<EntryRecord>,
    ) -> bool {
        if let Some((cur_st, _, _)) = self.fast_bytes.get(&key) {
            if stamp <= *cur_st {
                return false;
            }
            self.fast_bytes.remove(&key);
        } else if let Some(cur) = self.key_stamps.get(&key) {
            if stamp <= *cur {
                return false;
            }
        }
        self.epoch = self.epoch.max(epoch);
        self.max_stamp = self.max_stamp.max(stamp);
        if stamp.hlc_ts_ms > self.data.logical_clock_ms {
            self.data.logical_clock_ms = stamp.hlc_ts_ms;
        }
        if let Some(EntryRecord {
            value: DataValue::Bytes(bytes),
            version,
            expires_at_ms: None,
        }) = record
        {
            if self.key_stamps.remove(&key).is_some() {
                let _ = self.data.sync_entry_record(stamp.hlc_ts_ms, key.clone(), None);
            }
            self.fast_bytes.insert(key, (stamp, version, bytes));
            return true;
        }
        if let Some(cur) = self.key_stamps.get_mut(&key) {
            *cur = stamp;
            self.data.sync_entry_record(stamp.hlc_ts_ms, key, record);
        } else {
            self.data
                .sync_entry_record(stamp.hlc_ts_ms, key.clone(), record);
            self.key_stamps.insert(key, stamp);
        }
        true
    }

    #[inline]
    fn apply_lww_raw_entry_locked(
        &mut self,
        epoch: u64,
        stamp: ReplicaStamp,
        version: u64,
        key: &[u8],
        value: &[u8],
    ) -> bool {
        if let Some((cur_st, cur_ver, buf)) = self.fast_bytes.get_mut(key) {
            if stamp <= *cur_st {
                return false;
            }
            *cur_st = stamp;
            *cur_ver = version;
            if buf.len() == value.len() {
                buf.copy_from_slice(value);
            } else {
                buf.clear();
                buf.extend_from_slice(value);
            }
            self.epoch = self.epoch.max(epoch);
            self.max_stamp = self.max_stamp.max(stamp);
            if stamp.hlc_ts_ms > self.data.logical_clock_ms {
                self.data.logical_clock_ms = stamp.hlc_ts_ms;
            }
            return true;
        }
        if let Some(cur) = self.key_stamps.get(key) {
            if stamp <= *cur {
                return false;
            }
            self.key_stamps.remove(key);
            if self.data.entries.contains_key(key) {
                self.data.sync_entry_record(stamp.hlc_ts_ms, key.to_vec(), None);
            }
        }
        self.epoch = self.epoch.max(epoch);
        self.max_stamp = self.max_stamp.max(stamp);
        if stamp.hlc_ts_ms > self.data.logical_clock_ms {
            self.data.logical_clock_ms = stamp.hlc_ts_ms;
        }
        self.fast_bytes
            .insert(key.to_vec(), (stamp, version, value.to_vec()));
        true
    }
}

/// Cache-line-aligned zero-hop in-memory shard slot active only when
/// `ActorPersistenceConfig::Memory` + `WriteConsistency::One` +
/// `ReadConsistency::LocalOne`.
#[repr(align(64))]
pub struct EventualMemoryShard {
    inner: RwLock<EventualShardState>,
}

impl Default for EventualMemoryShard {
    fn default() -> Self {
        Self::new()
    }
}

impl EventualMemoryShard {
    pub fn new() -> Self {
        Self {
            inner: RwLock::new(EventualShardState::default()),
        }
    }

    /// Zero-allocation Bytes GET directly into `out` (enforcing TTL expiry).
    /// Returns `Some(true)` if live bytes appended, `Some(false)` if missing/expired,
    /// or `None` on lock contention or non-Bytes value (`WrongType` fallback).
    #[inline]
    pub fn try_get_bytes_into(
        &self,
        clock: &dyn Clock,
        key: &[u8],
        out: &mut Vec<u8>,
    ) -> Option<bool> {
        let guard = self.inner.try_read().ok()?;
        if let Some((_, _, bytes)) = guard.fast_bytes.get(key) {
            out.extend_from_slice(bytes);
            return Some(true);
        }
        match guard.data.entries.get(key) {
            None => Some(false),
            Some(record) => {
                if record.expires_at_ms.is_some() {
                    let ts_ms = clock.now_ms().max(guard.data.logical_clock_ms);
                    if record.is_expired(ts_ms) {
                        return Some(false);
                    }
                }
                match &record.value {
                    DataValue::Bytes(bytes) => {
                        out.extend_from_slice(bytes);
                        Some(true)
                    }
                    _ => None,
                }
            }
        }
    }

    /// Execute any read-only [`DataCommand`] synchronously under a shared read lock.
    pub fn execute_read(&self, clock: &dyn Clock, op: &DataCommand) -> Result<DataResponse, DataError> {
        let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
        if let Some((_, ver, bytes)) = guard.fast_bytes.get(op.key()) {
            return match op {
                DataCommand::Get { .. } => Ok(DataResponse::OptBytes(Some(bytes.clone()))),
                DataCommand::GetWithMeta { .. } => Ok(DataResponse::BytesWithMeta(Some(
                    crate::data_model::BytesMetaView {
                        value: bytes.clone(),
                        version: *ver,
                        expires_at_ms: None,
                    },
                ))),
                DataCommand::Inspect { .. } => Ok(DataResponse::Entry(Some(EntryRecord {
                    value: DataValue::Bytes(bytes.clone()),
                    version: *ver,
                    expires_at_ms: None,
                }))),
                DataCommand::Exists { .. } => Ok(DataResponse::Bool(true)),
                DataCommand::Type { .. } => {
                    Ok(DataResponse::OptType(Some(crate::data_model::ValueType::Bytes)))
                }
                DataCommand::StrLen { .. } => Ok(DataResponse::Uint(bytes.len() as u64)),
                _ => Err(DataError::WrongType),
            };
        }
        let ts_ms = clock.now_ms().max(guard.data.logical_clock_ms);
        guard.data.read_at(ts_ms, op)
    }

    /// Execute a range scan merging `fast_bytes` and `data.entries` with TTL filtering.
    pub fn scan_range(
        &self,
        clock: &dyn Clock,
        query: &crate::data_plane::ShardScanQuery,
        limits: crate::data_plane::CodecLimitsV2,
    ) -> Result<crate::data_plane::ShardScanPage, crate::data_plane::CodecError> {
        let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
        let ts_ms = clock.now_ms().max(guard.data.logical_clock_ms);
        let fast_iter = guard
            .fast_bytes
            .iter()
            .map(|(k, (_, ver, val))| (k.clone(), *ver, val.clone()));
        crate::data_plane::scan_fast_bytes_and_data_at(fast_iter, &guard.data, ts_ms, query, limits)
    }

    /// Execute any mutating [`DataCommand`] synchronously under an exclusive write lock,
    /// minting a monotonic [`ReplicaStamp`] and returning an encoded replication delta
    /// (with the lock already released before the caller enqueues into
    /// [`AsyncReplicationBatcher`]).
    pub fn execute_write(
        &self,
        self_node_id: ClusterNodeId,
        shard_id: u16,
        placement_epoch: u64,
        clock: &dyn Clock,
        token: Option<IdempotencyToken>,
        op: DataCommand,
    ) -> (Result<DataResponse, DataError>, Option<BatchedReplicaEntryWire>) {
        let key = op.key().to_vec();
        let is_plain_unconditional_set = token.is_none()
            && matches!(
                &op,
                DataCommand::Set {
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                    ..
                }
            );
        let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
        guard.demote_fast_key(&key);
        if let Some(tok) = token {
            let cmd_hash = op.command_hash();
            match guard.data.dedup.lookup(tok, cmd_hash) {
                DedupLookup::Hit(_) | DedupLookup::Conflict | DedupLookup::WindowExpired => {
                    let ts_ms = clock.now_ms().max(guard.data.logical_clock_ms);
                    let outcome = guard.data.apply_command(ts_ms, Some(tok), op);
                    return (outcome, None);
                }
                DedupLookup::Miss => {}
            }
        }
        let ts_ms = clock.now_ms().max(guard.data.logical_clock_ms);
        let Some(next_seq) = guard.origin_seq.checked_add(1) else {
            return (Err(DataError::IntegerOverflow), None);
        };
        let Some(stamp) = ReplicaStamp::try_next(guard.max_stamp, ts_ms, self_node_id, next_seq)
        else {
            return (Err(DataError::IntegerOverflow), None);
        };

        let (outcome, mutated) = if is_plain_unconditional_set {
            let outcome = guard.data.apply_command(stamp.hlc_ts_ms, None, op);
            let ok = outcome.is_ok();
            (outcome, ok)
        } else {
            let prev_entry = guard.data.entries.get(&key).cloned();
            let outcome = guard.data.apply_command(stamp.hlc_ts_ms, token, op);
            let changed = guard.data.entries.get(&key) != prev_entry.as_ref();
            (outcome, changed)
        };

        if !mutated {
            return (outcome, None);
        }

        let eff_epoch = guard.epoch.max(placement_epoch);
        guard.epoch = eff_epoch;
        guard.origin_seq = next_seq;
        guard.max_stamp = stamp;
        let record_bincode = encode_entry_record_opt_fast(guard.data.entries.get(&key));
        if let Some(cur) = guard.key_stamps.get_mut(&key) {
            *cur = stamp;
        } else {
            guard.key_stamps.insert(key.clone(), stamp);
        }
        let delta = BatchedReplicaEntryWire {
            shard_id,
            epoch: eff_epoch,
            stamp,
            key,
            record_bincode,
        };
        (outcome, Some(delta))
    }

    /// Single-lookup, zero-`bincode`, zero-alloc overwrite fast path for plain
    /// unconditional `SET` (`condition=Always`, `ttl=Clear`, `return_prev=false`,
    /// `token=None`). Returns `(version, eff_epoch, stamp)` on success.
    #[inline]
    pub fn execute_set_bytes_fast(
        &self,
        self_node_id: ClusterNodeId,
        placement_epoch: u64,
        clock: &dyn Clock,
        key: &[u8],
        value: &[u8],
    ) -> Result<(u64, u64, ReplicaStamp), DataError> {
        let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
        if value.len() > guard.data.limits.max_value_bytes {
            return Err(DataError::LimitExceeded(format!(
                "value length {} exceeds max_value_bytes {}",
                value.len(),
                guard.data.limits.max_value_bytes
            )));
        }
        let ts_ms = clock.now_ms().max(guard.data.logical_clock_ms);
        let Some(next_seq) = guard.origin_seq.checked_add(1) else {
            return Err(DataError::IntegerOverflow);
        };
        let Some(stamp) = ReplicaStamp::try_next(guard.max_stamp, ts_ms, self_node_id, next_seq)
        else {
            return Err(DataError::IntegerOverflow);
        };
        let eff_epoch = guard.epoch.max(placement_epoch);
        if let Some((cur_st, cur_ver, buf)) = guard.fast_bytes.get_mut(key) {
            *cur_st = stamp;
            *cur_ver += 1;
            let version = *cur_ver;
            if buf.len() == value.len() {
                buf.copy_from_slice(value);
            } else {
                buf.clear();
                buf.extend_from_slice(value);
            }
            guard.epoch = eff_epoch;
            guard.origin_seq = next_seq;
            guard.max_stamp = stamp;
            guard.data.logical_clock_ms = guard.data.logical_clock_ms.max(stamp.hlc_ts_ms);
            return Ok((version, eff_epoch, stamp));
        }
        // Not in fast_bytes: validate & apply via ShardData for new/TTL/rich keys,
        // then promote plain TTL-free Bytes into fast_bytes for O(1) subsequent ops.
        if guard.data.entries.contains_key(key) {
            let op = DataCommand::Set {
                key: key.to_vec(),
                value: value.to_vec(),
                condition: SetCondition::Always,
                ttl: TtlSpec::Clear,
                return_prev: false,
            };
            let outcome = guard.data.apply_command(stamp.hlc_ts_ms, None, op)?;
            let version = match outcome {
                DataResponse::Mutation(m) => m.version,
                _ => 0,
            };
            guard.data.sync_entry_record(stamp.hlc_ts_ms, key.to_vec(), None);
            guard.key_stamps.remove(key);
            guard
                .fast_bytes
                .insert(key.to_vec(), (stamp, version, value.to_vec()));
            guard.epoch = eff_epoch;
            guard.origin_seq = next_seq;
            guard.max_stamp = stamp;
            return Ok((version, eff_epoch, stamp));
        }
        let op = DataCommand::Set {
            key: key.to_vec(),
            value: value.to_vec(),
            condition: SetCondition::Always,
            ttl: TtlSpec::Clear,
            return_prev: false,
        };
        let outcome = guard.data.apply_command(stamp.hlc_ts_ms, None, op)?;
        let version = match outcome {
            DataResponse::Mutation(m) => m.version,
            _ => 1,
        };
        let kvec = key.to_vec();
        guard.data.sync_entry_record(stamp.hlc_ts_ms, kvec.clone(), None);
        guard.key_stamps.remove(key);
        guard.fast_bytes.insert(kvec, (stamp, version, value.to_vec()));
        guard.epoch = eff_epoch;
        guard.origin_seq = next_seq;
        guard.max_stamp = stamp;
        Ok((version, eff_epoch, stamp))
    }

    pub fn read_replica_entry(
        &self,
        key: &[u8],
        as_of_ts_ms: u64,
    ) -> (Option<ReplicaStamp>, Option<EntryRecord>) {
        let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
        if let Some((st, ver, bytes)) = guard.fast_bytes.get(key) {
            return (
                Some(*st),
                Some(EntryRecord {
                    value: DataValue::Bytes(bytes.clone()),
                    version: *ver,
                    expires_at_ms: None,
                }),
            );
        }
        let effective_ts = guard.data.logical_clock_ms.max(as_of_ts_ms);
        let stamp = guard.key_stamps.get(key).copied();
        let record = guard
            .data
            .entries
            .get(key)
            .cloned()
            .filter(|rec| !rec.is_expired(effective_ts));
        (stamp, record)
    }

    /// Merge a single LWW entry (or delete tombstone when `record` is `None`).
    /// Returns `(applied, effective_epoch)`.
    pub fn apply_lww_entry(
        &self,
        epoch: u64,
        stamp: ReplicaStamp,
        key: Vec<u8>,
        record: Option<EntryRecord>,
    ) -> (bool, u64) {
        let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
        let applied = guard.apply_lww_entry_locked(epoch, stamp, key, record);
        (applied, guard.epoch)
    }

    /// Merge a batch of LWW entries belonging to this shard under one write lock.
    /// Returns `(applied_count, stale_ignored_count)`.
    pub fn apply_lww_batch(
        &self,
        entries: Vec<(u64, ReplicaStamp, Vec<u8>, Option<EntryRecord>)>,
    ) -> (u64, u64) {
        let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
        let mut applied = 0u64;
        let mut stale = 0u64;
        for (epoch, stamp, key, record) in entries {
            if guard.apply_lww_entry_locked(epoch, stamp, key, record) {
                applied += 1;
            } else {
                stale += 1;
            }
        }
        (applied, stale)
    }

    pub fn has_any_data(&self) -> bool {
        let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
        !guard.fast_bytes.is_empty()
            || !guard.key_stamps.is_empty()
            || !guard.data.entries.is_empty()
            || !guard.data.dedup.active.is_empty()
    }

    pub fn build_snapshot(&self) -> (u64, ShardReplicaSnapshot) {
        let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
        let mut entries = Vec::with_capacity(guard.fast_bytes.len() + guard.key_stamps.len());
        for (key, (stamp, ver, bytes)) in &guard.fast_bytes {
            entries.push((
                key.clone(),
                *stamp,
                Some(EntryRecord {
                    value: DataValue::Bytes(bytes.clone()),
                    version: *ver,
                    expires_at_ms: None,
                }),
            ));
        }
        for (key, &stamp) in &guard.key_stamps {
            let record = guard.data.entries.get(key).cloned();
            entries.push((key.clone(), stamp, record));
        }
        let snap = ShardReplicaSnapshot {
            logical_clock_ms: guard.data.logical_clock_ms,
            max_stamp: guard.max_stamp,
            entries,
            dedup: guard.data.dedup.clone(),
            ..ShardReplicaSnapshot::default()
        };
        (guard.epoch, snap)
    }

    pub fn install_snapshot(&self, epoch: u64, snapshot: ShardReplicaSnapshot) -> u64 {
        let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
        guard.epoch = guard.epoch.max(epoch);
        guard.data.logical_clock_ms = guard.data.logical_clock_ms.max(snapshot.logical_clock_ms);
        guard.max_stamp = guard.max_stamp.max(snapshot.max_stamp);
        let limits = guard.data.limits;
        merge_dedup_table(&mut guard.data.dedup, &snapshot.dedup, &limits);
        for (key, stamp, record) in snapshot.entries {
            let _ = guard.apply_lww_entry_locked(epoch, stamp, key, record);
        }
        guard.epoch
    }
}

/// Allocate the 1,024 cache-line-aligned [`EventualMemoryShard`] slots.
pub fn allocate_eventual_memory_shards() -> Arc<[EventualMemoryShard]> {
    let mut shards = Vec::with_capacity(LOGICAL_SHARD_COUNT as usize);
    for _ in 0..LOGICAL_SHARD_COUNT {
        shards.push(EventualMemoryShard::new());
    }
    shards.into()
}

/// Factory spawning the `tellus::Host` supervising `EventSourced` shard actors.
pub type ShardHostSpawner = Arc<
    dyn Fn(
            &ActorContext<ClusterWireMessage, Untimed, Unstashed>,
            HostConfig,
        ) -> ActorRef<HostEnvelope<u16, ShardReplicaCommand>>
        + Send
        + Sync,
>;

const TOUCHED_BITMAP_WORDS: usize = (LOGICAL_SHARD_COUNT as usize).div_ceil(64);

/// Lock-free 1,024-bit touched-shard set shared between `ActorDataPlaneHandler`
/// (fast-path bypass) and `ClusterNodeActor` (snapshot push & graceful drain).
#[derive(Debug)]
pub struct TouchedShardBitmap {
    words: [AtomicU64; TOUCHED_BITMAP_WORDS],
}

impl Default for TouchedShardBitmap {
    fn default() -> Self {
        Self::new()
    }
}

impl TouchedShardBitmap {
    pub fn new() -> Self {
        Self {
            words: std::array::from_fn(|_| AtomicU64::new(0)),
        }
    }

    #[inline]
    pub fn mark(&self, shard_id: u16) {
        if shard_id < LOGICAL_SHARD_COUNT {
            let word = (shard_id / 64) as usize;
            let bit = 1u64 << (shard_id % 64);
            if self.words[word].load(Ordering::Relaxed) & bit == 0 {
                self.words[word].fetch_or(bit, Ordering::Release);
            }
        }
    }

    pub fn merge_into(&self, out: &mut BTreeSet<u16>) {
        for (word_idx, word) in self.words.iter().enumerate() {
            let mut bits = word.load(Ordering::Acquire);
            while bits != 0 {
                let tz = bits.trailing_zeros() as usize;
                let shard_id = word_idx * 64 + tz;
                if shard_id < LOGICAL_SHARD_COUNT as usize {
                    out.insert(shard_id as u16);
                }
                bits &= bits - 1;
            }
        }
    }
}

/// Immutable peer descriptor stored inside [`NodeShardDirectory`].
#[derive(Clone)]
pub struct DirectoryPeer {
    pub info: ActorMemberInfo,
    pub node_ref: ActorRef<ClusterWireMessage>,
}

/// Lock-free routing and fast-read snapshot published by [`ClusterNodeActor`]
/// via `tokio::sync::watch` whenever placement, overrides, or peers change.
///
/// Lets `ActorDataPlaneHandler` bypass `ClusterNodeActor`'s single mailbox,
/// eliminate double-`bincode` serialization for local shard dispatch, and run
/// atomic-fenced 0-RTT Bodega reads directly against [`ShardReadFastView`] (or
/// zero-hop reads/writes against [`EventualMemoryShard`] in memory `One`/`LocalOne`).
#[derive(Clone)]
pub struct NodeShardDirectory {
    pub placement: Arc<ShardPlacementTable>,
    pub host: ActorRef<HostEnvelope<u16, ShardReplicaCommand>>,
    pub direct_shards: Option<DirectShardTable>,
    pub primary_write_coalescer: Option<Arc<PrimaryWriteCoalescer>>,
    pub peers: Arc<BTreeMap<ClusterNodeId, DirectoryPeer>>,
    pub siblings_by_shard: Arc<[Arc<[SiblingReplica]>]>,
    pub replication: ReplicationConfig,
    pub routing_policy: ActorRoutingPolicy,
    pub clock: Arc<dyn Clock>,
    pub metrics: Arc<ActorClusterMetrics>,
    pub touched_bitmap: Arc<TouchedShardBitmap>,
    pub read_views: Arc<[Arc<ShardReadFastView>]>,
    pub strong_memory_shards: Option<StrongMemoryShardTable>,
    pub eventual_shards: Option<Arc<[EventualMemoryShard]>>,
    pub replication_batcher: Option<Arc<AsyncReplicationBatcher>>,
}

struct PeerEntry {
    info: ActorMemberInfo,
    node_ref: ActorRef<ClusterWireMessage>,
}

/// Mutable state owned exclusively by [`ClusterNodeActor`].
pub struct ClusterNodeState {
    host: ActorRef<HostEnvelope<u16, ShardReplicaCommand>>,
    peers: BTreeMap<ClusterNodeId, PeerEntry>,
    actor_id_to_node: BTreeMap<ActorId, ClusterNodeId>,
    placement: Arc<ShardPlacementTable>,
    /// Shards known to hold local state (writes, replica syncs, snapshots, or
    /// recovered disk streams) so they are pushed during membership expansions
    /// or AZ/node failures.
    touched_shards: BTreeSet<u16>,
    /// Explicit primary transfer overrides honored by `ShardPlacementTable`
    /// until the target leaves or a subsequent transfer supersedes it.
    primary_overrides: BTreeMap<u16, ClusterNodeId>,
}

/// Configuration passed into [`ClusterNodeActor`].
pub struct ClusterNodeActorConfig {
    pub self_info: ActorMemberInfo,
    pub cluster_id: [u8; 16],
    pub replication: ReplicationConfig,
    pub store_timeout: Duration,
    pub routing_policy: ActorRoutingPolicy,
    pub shard_mailbox_capacity: Option<NonZeroUsize>,
    pub shard_idle_passivation: Option<Duration>,
    pub clock: Arc<dyn Clock>,
    pub placement_tx: watch::Sender<Arc<ShardPlacementTable>>,
    pub peers_tx: watch::Sender<BTreeMap<ClusterNodeId, ActorRef<ClusterWireMessage>>>,
    pub directory_tx: watch::Sender<Option<Arc<NodeShardDirectory>>>,
    pub touched_bitmap: Arc<TouchedShardBitmap>,
    pub read_views: Arc<[Arc<ShardReadFastView>]>,
    pub direct_shards: Option<DirectShardTable>,
    pub primary_write_coalescer: Option<Arc<PrimaryWriteCoalescer>>,
    pub strong_memory_shards: Option<StrongMemoryShardTable>,
    pub eventual_shards: Option<Arc<[EventualMemoryShard]>>,
    pub replication_batcher: Option<Arc<AsyncReplicationBatcher>>,
    pub fast_repl: Option<Arc<FastReplHub>>,
    pub strong_repl: Option<Arc<StrongReplHub>>,
    pub metrics: Arc<ActorClusterMetrics>,
    pub initial_touched_shards: BTreeSet<u16>,
    pub spawn_shard_host: ShardHostSpawner,
}

/// Root actor of an [`ActorClusterNode`](super::node::ActorClusterNode)'s `ActorSystem`.
pub struct ClusterNodeActor {
    cfg: ClusterNodeActorConfig,
}

impl ClusterNodeActor {
    pub fn new(cfg: ClusterNodeActorConfig) -> Self {
        Self { cfg }
    }

    fn build_directory(
        &self,
        state: &ClusterNodeState,
        placement: Arc<ShardPlacementTable>,
    ) -> Arc<NodeShardDirectory> {
        let mut peers = BTreeMap::new();
        for (&id, entry) in &state.peers {
            peers.insert(
                id,
                DirectoryPeer {
                    info: entry.info.clone(),
                    node_ref: entry.node_ref.clone(),
                },
            );
        }
        let self_id = self.cfg.self_info.node_id;
        let self_region = &self.cfg.self_info.location.cloud_region;
        let mut siblings_by_shard: Vec<Arc<[SiblingReplica]>> =
            Vec::with_capacity(LOGICAL_SHARD_COUNT as usize);
        for shard_id in 0..LOGICAL_SHARD_COUNT {
            let sibs: Vec<SiblingReplica> = placement
                .replicas_ordered_by_locality(shard_id, self_id, &self.cfg.self_info.location)
                .into_iter()
                .filter(|&id| id != self_id)
                .filter_map(|node_id| {
                    state.peers.get(&node_id).map(|peer| SiblingReplica {
                        node_id,
                        same_region: peer.info.location.cloud_region == *self_region,
                        node_ref: peer.node_ref.clone(),
                    })
                })
                .collect();
            siblings_by_shard.push(Arc::from(sibs));
        }
        Arc::new(NodeShardDirectory {
            placement,
            host: state.host.clone(),
            direct_shards: self.cfg.direct_shards.clone(),
            primary_write_coalescer: self.cfg.primary_write_coalescer.clone(),
            peers: Arc::new(peers),
            siblings_by_shard: Arc::from(siblings_by_shard),
            replication: self.cfg.replication,
            routing_policy: self.cfg.routing_policy,
            clock: self.cfg.clock.clone(),
            metrics: self.cfg.metrics.clone(),
            touched_bitmap: self.cfg.touched_bitmap.clone(),
            read_views: self.cfg.read_views.clone(),
            strong_memory_shards: self.cfg.strong_memory_shards.clone(),
            eventual_shards: self.cfg.eventual_shards.clone(),
            replication_batcher: self.cfg.replication_batcher.clone(),
        })
    }

    fn all_touched_shards(&self, state: &mut ClusterNodeState) -> BTreeSet<u16> {
        self.cfg.touched_bitmap.merge_into(&mut state.touched_shards);
        state.touched_shards.clone()
    }

    fn push_shard_snapshot(
        &self,
        state: &ClusterNodeState,
        shard_id: u16,
        epoch: u64,
        target_ref: ActorRef<ClusterWireMessage>,
    ) {
        if let Some(ref eventual_shards) = self.cfg.eventual_shards {
            let slot = &eventual_shards[shard_id as usize];
            if !slot.has_any_data() {
                return;
            }
            let (snap_epoch, snap) = slot.build_snapshot();
            let snapshot_bincode =
                bincode::serialize(&snap).expect("ShardReplicaSnapshot serializes");
            self.cfg
                .metrics
                .snapshots_exported_total
                .fetch_add(1, Ordering::Relaxed);
            target_ref.tell(ClusterWireMessage::InstallShardSnapshot {
                shard_id,
                epoch: snap_epoch.max(epoch),
                snapshot_bincode,
                ack_to: None,
            });
            return;
        }
        state.host.tell(HostEnvelope {
            key: shard_id,
            message: ShardReplicaCommand::ExportAndPushSnapshot { epoch, target_ref },
        });
    }

    fn publish_placement(
        &self,
        state: &mut ClusterNodeState,
        min_next_epoch: u64,
    ) -> Arc<ShardPlacementTable> {
        let mut members = BTreeMap::new();
        members.insert(self.cfg.self_info.node_id, self.cfg.self_info.clone());
        let mut peer_refs = BTreeMap::new();
        for (id, entry) in &state.peers {
            members.insert(*id, entry.info.clone());
            peer_refs.insert(*id, entry.node_ref.clone());
        }
        let _ = self.cfg.peers_tx.send(peer_refs);
        state
            .primary_overrides
            .retain(|_, target_id| members.contains_key(target_id));
        let next_epoch = min_next_epoch.max(state.placement.epoch());
        let next = Arc::new(ShardPlacementTable::compute_with_overrides(
            self.cfg.cluster_id,
            next_epoch,
            self.cfg.replication.replication_factor,
            self.cfg.replication.spread_policy,
            members,
            state.primary_overrides.clone(),
        ));
        state.placement = next.clone();
        let dir = self.build_directory(state, next.clone());
        let _ = self.cfg.directory_tx.send(Some(dir));
        let _ = self.cfg.placement_tx.send(next.clone());
        next
    }

    fn sibling_replicas(&self, state: &ClusterNodeState, shard_id: u16) -> Vec<SiblingReplica> {
        let self_id = self.cfg.self_info.node_id;
        let self_region = &self.cfg.self_info.location.cloud_region;
        state
            .placement
            .replicas_ordered_by_locality(shard_id, self_id, &self.cfg.self_info.location)
            .into_iter()
            .filter(|&id| id != self_id)
            .filter_map(|node_id| {
                state.peers.get(&node_id).map(|peer| SiblingReplica {
                    node_id,
                    same_region: peer.info.location.cloud_region == *self_region,
                    node_ref: peer.node_ref.clone(),
                })
            })
            .collect()
    }

    fn primary_peer(
        &self,
        state: &ClusterNodeState,
        primary_id: Option<ClusterNodeId>,
    ) -> Option<SiblingReplica> {
        let self_id = self.cfg.self_info.node_id;
        let self_region = &self.cfg.self_info.location.cloud_region;
        primary_id.filter(|&pid| pid != self_id).and_then(|pid| {
            state.peers.get(&pid).map(|peer| SiblingReplica {
                node_id: pid,
                same_region: peer.info.location.cloud_region == *self_region,
                node_ref: peer.node_ref.clone(),
            })
        })
    }

    fn redirect_for(&self, placement: &ShardPlacementTable, shard_id: u16) -> RouteRedirect {
        let nearest = placement.nearest_replica_for(
            shard_id,
            self.cfg.self_info.node_id,
            &self.cfg.self_info.location,
        );
        let endpoint_hint = nearest
            .and_then(|id| placement.replica_endpoint(id))
            .map(ToOwned::to_owned);
        RouteRedirect {
            format_version: ROUTE_REDIRECT_FORMAT_VERSION,
            route_epoch: placement.epoch(),
            leader_hint: nearest,
            endpoint_hint,
        }
    }

    fn primary_redirect_for(
        &self,
        placement: &ShardPlacementTable,
        shard_id: u16,
    ) -> RouteRedirect {
        let primary = placement.primary_replica_for(shard_id);
        let endpoint_hint = primary
            .and_then(|id| placement.replica_endpoint(id))
            .map(ToOwned::to_owned);
        RouteRedirect {
            format_version: ROUTE_REDIRECT_FORMAT_VERSION,
            route_epoch: placement.epoch(),
            leader_hint: primary,
            endpoint_hint,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn forward_or_redirect(
        &self,
        state: &ClusterNodeState,
        target_id: Option<ClusterNodeId>,
        redirect: RouteRedirect,
        shard_id: u16,
        hops: u8,
        has_token: bool,
        token_client_id: u64,
        token_seq_no: u64,
        command_bincode: Vec<u8>,
        reply_to: tellus::ReplyTo<ClusterWireReply>,
    ) {
        if let ActorRoutingPolicy::TransparentForward { max_hops } = self.cfg.routing_policy {
            if hops < max_hops {
                if let Some(tid) = target_id {
                    if let Some(peer) = state.peers.get(&tid) {
                        self.cfg
                            .metrics
                            .locality_forwards_total
                            .fetch_add(1, Ordering::Relaxed);
                        peer.node_ref.tell(ClusterWireMessage::CoordinateCommand {
                            shard_id,
                            hops: hops.saturating_add(1),
                            has_token,
                            token_client_id,
                            token_seq_no,
                            command_bincode,
                            reply_to,
                        });
                        return;
                    }
                }
            }
        }
        self.cfg
            .metrics
            .redirects_total
            .fetch_add(1, Ordering::Relaxed);
        reply_to.reply(ClusterWireReply::redirect(&redirect));
    }

    fn propagate_epoch(
        &self,
        context: &ActorContext<ClusterWireMessage, Untimed, Unstashed>,
        state: &ClusterNodeState,
        epoch: u64,
    ) {
        for peer in state.peers.values() {
            peer.node_ref.tell(ClusterWireMessage::AnnouncePeer {
                node_id: self.cfg.self_info.node_id,
                observed_epoch: epoch,
                data_endpoint: self.cfg.self_info.data_endpoint.clone(),
                cloud_region: self.cfg.self_info.location.cloud_region.clone(),
                availability_zone: self.cfg.self_info.location.availability_zone.clone(),
                node_ref: context.self_ref().clone(),
                reply_to: None,
            });
        }
    }
}

impl Actor for ClusterNodeActor {
    type Message = ClusterWireMessage;
    type State = ClusterNodeState;
    type Error = Infallible;
    type Timers = Untimed;
    type Stash = Unstashed;

    fn init(
        &self,
        context: &ActorContext<Self::Message, Self::Timers, Self::Stash>,
    ) -> Result<Self::State, Self::Error> {
        let mut host_config = HostConfig::default();
        if let Some(idle_timeout) = self.cfg.shard_idle_passivation {
            if let Ok(cfg) = host_config.with_idle_timeout(idle_timeout) {
                host_config = cfg;
            }
        }
        let host = (self.cfg.spawn_shard_host)(context, host_config);
        let initial_placement = self.cfg.placement_tx.borrow().clone();
        for &shard_id in &self.cfg.initial_touched_shards {
            self.cfg.touched_bitmap.mark(shard_id);
        }

        let state = ClusterNodeState {
            host,
            peers: BTreeMap::new(),
            actor_id_to_node: BTreeMap::new(),
            placement: initial_placement.clone(),
            touched_shards: self.cfg.initial_touched_shards.clone(),
            primary_overrides: BTreeMap::new(),
        };
        let initial_dir = self.build_directory(&state, initial_placement);
        let _ = self.cfg.directory_tx.send(Some(initial_dir));

        Ok(state)
    }

    fn receive(
        &self,
        context: &ActorContext<Self::Message, Self::Timers, Self::Stash>,
        incoming: Incoming<Self::Message>,
        mut state: Self::State,
    ) -> Result<Control<Self::State>, Self::Error> {
        match incoming {
            Incoming::Terminated(dead_actor_id) => {
                if let Some(dead_node_id) = state.actor_id_to_node.remove(&dead_actor_id) {
                    let matches_current = state
                        .peers
                        .get(&dead_node_id)
                        .is_some_and(|entry| entry.node_ref.actor_id() == dead_actor_id);
                    if matches_current {
                        state.peers.remove(&dead_node_id);
                        self.cfg
                            .metrics
                            .peer_terminations_observed
                            .fetch_add(1, Ordering::Relaxed);
                        let next_epoch = state.placement.epoch().saturating_add(1);
                        let new_placement = self.publish_placement(&mut state, next_epoch);

                        let self_id = self.cfg.self_info.node_id;
                        let touched = self.all_touched_shards(&mut state);
                        for shard_id in touched {
                            if new_placement.is_replica(shard_id, self_id) {
                                for &replica_id in new_placement.replicas_for(shard_id) {
                                    if replica_id != self_id {
                                        if let Some(peer) = state.peers.get(&replica_id) {
                                            self.push_shard_snapshot(
                                                &state,
                                                shard_id,
                                                new_placement.epoch(),
                                                peer.node_ref.clone(),
                                            );
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }

            Incoming::Message(ClusterWireMessage::AnnouncePeer {
                node_id,
                observed_epoch,
                data_endpoint,
                cloud_region,
                availability_zone,
                node_ref,
                reply_to,
            }) => {
                if node_id == self.cfg.self_info.node_id {
                    if let Some(rt) = reply_to {
                        rt.reply(ClusterWireReply::peer_ack(
                            self.cfg.self_info.node_id,
                            self.cfg.self_info.data_endpoint.clone(),
                            self.cfg.self_info.location.cloud_region.clone(),
                            self.cfg.self_info.location.availability_zone.clone(),
                        ));
                    }
                    return Ok(Control::Continue(state));
                }

                let incoming_actor_id = node_ref.actor_id();
                let already_known = state
                    .peers
                    .get(&node_id)
                    .is_some_and(|p| p.node_ref.actor_id() == incoming_actor_id);

                if !already_known {
                    self.cfg
                        .metrics
                        .peer_announcements_total
                        .fetch_add(1, Ordering::Relaxed);

                    if let Some(prev) = state.peers.remove(&node_id) {
                        let prev_id = prev.node_ref.actor_id();
                        state.actor_id_to_node.remove(&prev_id);
                        context.unwatch(&prev.node_ref);
                    }

                    context.watch(&node_ref);
                    state.actor_id_to_node.insert(incoming_actor_id, node_id);
                    let target_ref = node_ref.clone();
                    state.peers.insert(
                        node_id,
                        PeerEntry {
                            info: ActorMemberInfo {
                                node_id,
                                data_endpoint,
                                actor_endpoint: None,
                                location: TopologyLocation::new(cloud_region, availability_zone),
                            },
                            node_ref,
                        },
                    );

                    let old_placement = state.placement.clone();
                    let target_epoch = state
                        .placement
                        .epoch()
                        .max(observed_epoch)
                        .saturating_add(1);
                    let new_placement = self.publish_placement(&mut state, target_epoch);

                    let self_id = self.cfg.self_info.node_id;
                    let touched = self.all_touched_shards(&mut state);
                    for shard_id in touched {
                        if old_placement.is_replica(shard_id, self_id)
                            && new_placement.is_replica(shard_id, node_id)
                        {
                            self.push_shard_snapshot(
                                &state,
                                shard_id,
                                new_placement.epoch(),
                                target_ref.clone(),
                            );
                        }
                    }

                    self.propagate_epoch(context, &state, new_placement.epoch());
                } else if observed_epoch > state.placement.epoch() {
                    let new_placement = self.publish_placement(&mut state, observed_epoch);
                    self.propagate_epoch(context, &state, new_placement.epoch());
                }

                if let Some(rt) = reply_to {
                    rt.reply(ClusterWireReply::peer_ack(
                        self.cfg.self_info.node_id,
                        self.cfg.self_info.data_endpoint.clone(),
                        self.cfg.self_info.location.cloud_region.clone(),
                        self.cfg.self_info.location.availability_zone.clone(),
                    ));
                }
            }

            Incoming::Message(ClusterWireMessage::LeaveNotice { node_id }) => {
                if let Some(entry) = state.peers.remove(&node_id) {
                    let aid = entry.node_ref.actor_id();
                    state.actor_id_to_node.remove(&aid);
                    context.unwatch(&entry.node_ref);
                    self.cfg
                        .metrics
                        .peer_terminations_observed
                        .fetch_add(1, Ordering::Relaxed);
                    let next_epoch = state.placement.epoch().saturating_add(1);
                    self.publish_placement(&mut state, next_epoch);
                }
            }

            Incoming::Message(ClusterWireMessage::CoordinateCommand {
                shard_id,
                hops,
                has_token,
                token_client_id,
                token_seq_no,
                command_bincode,
                reply_to,
            }) => {
                if shard_id >= LOGICAL_SHARD_COUNT {
                    reply_to.reply(ClusterWireReply::wrong_shard());
                    return Ok(Control::Continue(state));
                }

                let op: DataCommand = match bincode::deserialize(&command_bincode) {
                    Ok(op) => op,
                    Err(e) => {
                        reply_to.reply(ClusterWireReply::bad_payload(&e.to_string()));
                        return Ok(Control::Continue(state));
                    }
                };
                if shard_for_key(op.key()).as_u16() != shard_id {
                    reply_to.reply(ClusterWireReply::wrong_shard());
                    return Ok(Control::Continue(state));
                }

                let self_id = self.cfg.self_info.node_id;
                let primary_id = state.placement.primary_replica_for(shard_id);
                let is_lin_write = !op.is_read_only()
                    && matches!(
                        self.cfg.replication.write_consistency,
                        WriteConsistency::Linearizable { .. }
                    );

                if is_lin_write {
                    if primary_id == Some(self_id) {
                        state.touched_shards.insert(shard_id);
                        let token = has_token.then_some(IdempotencyToken {
                            client_id: token_client_id,
                            seq_no: token_seq_no,
                        });
                        let siblings = self.sibling_replicas(&state, shard_id);
                        let local_region_replicas = state.placement.replicas_in_region(
                            shard_id,
                            &self.cfg.self_info.location.cloud_region,
                        );
                        if let Some(ref coalescer) = self.cfg.primary_write_coalescer {
                            let timeout = self
                                .cfg
                                .replication
                                .write_consistency
                                .timeout()
                                .unwrap_or(Duration::from_secs(2));
                            coalescer.submit(
                                shard_id,
                                PrimaryWriteBatchItem {
                                    epoch: state.placement.epoch(),
                                    token,
                                    op,
                                    siblings: Arc::from(siblings),
                                    replication: self.cfg.replication,
                                    deadline: Instant::now() + timeout,
                                    reply_to: PrimaryWriteReply::Actor(reply_to),
                                },
                                self.cfg.direct_shards.clone(),
                                state.host.clone(),
                            );
                        } else {
                            tell_shard_direct_or_host(
                                self.cfg.direct_shards.as_ref(),
                                &state.host,
                                shard_id,
                                ShardReplicaCommand::Coordinate {
                                    epoch: state.placement.epoch(),
                                    token,
                                    op,
                                    is_primary: true,
                                    primary_peer: None,
                                    siblings,
                                    local_region_replicas,
                                    replication: self.cfg.replication,
                                    reply_to,
                                },
                            );
                        }
                    } else {
                        let redirect = self.primary_redirect_for(&state.placement, shard_id);
                        self.forward_or_redirect(
                            &state,
                            primary_id,
                            redirect,
                            shard_id,
                            hops,
                            has_token,
                            token_client_id,
                            token_seq_no,
                            command_bincode,
                            reply_to,
                        );
                    }
                } else if primary_id == Some(self_id)
                    || state.placement.is_replica(shard_id, self_id)
                {
                    state.touched_shards.insert(shard_id);
                    let token = has_token.then_some(IdempotencyToken {
                        client_id: token_client_id,
                        seq_no: token_seq_no,
                    });
                    if let Some(ref eventual_shards) = self.cfg.eventual_shards {
                        self.cfg.touched_bitmap.mark(shard_id);
                        let slot = &eventual_shards[shard_id as usize];
                        if op.is_read_only() {
                            if token.is_some() {
                                reply_to.reply(ClusterWireReply::bad_payload(
                                    "read-only command cannot carry idempotency token",
                                ));
                            } else {
                                let outcome = slot.execute_read(self.cfg.clock.as_ref(), &op);
                                self.cfg
                                    .metrics
                                    .coordinated_reads_total
                                    .fetch_add(1, Ordering::Relaxed);
                                self.cfg
                                    .metrics
                                    .quorum_reads_completed
                                    .fetch_add(1, Ordering::Relaxed);
                                reply_to.reply(ClusterWireReply::from_data_result(&outcome));
                            }
                        } else {
                            let (outcome, delta) = slot.execute_write(
                                self_id,
                                shard_id,
                                state.placement.epoch(),
                                self.cfg.clock.as_ref(),
                                token,
                                op,
                            );
                            self.cfg
                                .metrics
                                .coordinated_writes_total
                                .fetch_add(1, Ordering::Relaxed);
                            if let Some(entry) = delta {
                                if let Some(ref batcher) = self.cfg.replication_batcher {
                                    let targets: Vec<(ClusterNodeId, ActorRef<ClusterWireMessage>)> =
                                        state
                                            .placement
                                            .replicas_for(shard_id)
                                            .iter()
                                            .copied()
                                            .filter(|&id| id != self_id)
                                            .filter_map(|id| {
                                                state
                                                    .peers
                                                    .get(&id)
                                                    .map(|peer| (id, peer.node_ref.clone()))
                                            })
                                            .collect();
                                    batcher.enqueue_multi(&targets, entry);
                                }
                                self.cfg
                                    .metrics
                                    .quorum_writes_completed
                                    .fetch_add(1, Ordering::Relaxed);
                            }
                            reply_to.reply(ClusterWireReply::from_data_result(&outcome));
                        }
                        return Ok(Control::Continue(state));
                    }
                    let siblings = self.sibling_replicas(&state, shard_id);
                    let primary_peer = self.primary_peer(&state, primary_id);
                    let local_region_replicas = state
                        .placement
                        .replicas_in_region(shard_id, &self.cfg.self_info.location.cloud_region);
                    state.host.tell(HostEnvelope {
                        key: shard_id,
                        message: ShardReplicaCommand::Coordinate {
                            epoch: state.placement.epoch(),
                            token,
                            op,
                            is_primary: primary_id == Some(self_id),
                            primary_peer,
                            siblings,
                            local_region_replicas,
                            replication: self.cfg.replication,
                            reply_to,
                        },
                    });
                } else {
                    let nearest = state.placement.nearest_replica_for(
                        shard_id,
                        self_id,
                        &self.cfg.self_info.location,
                    );
                    let redirect = self.redirect_for(&state.placement, shard_id);
                    self.forward_or_redirect(
                        &state,
                        nearest,
                        redirect,
                        shard_id,
                        hops,
                        has_token,
                        token_client_id,
                        token_seq_no,
                        command_bincode,
                        reply_to,
                    );
                }
            }

            Incoming::Message(ClusterWireMessage::ReplicateEntry {
                shard_id,
                epoch,
                stamp,
                key,
                record_bincode,
                ack_to,
            }) => {
                if shard_id >= LOGICAL_SHARD_COUNT || shard_for_key(&key).as_u16() != shard_id {
                    if let Some(ack) = ack_to {
                        ack.reply(ReplicaAckWire {
                            shard_id,
                            epoch,
                            from_node_id: self.cfg.self_info.node_id,
                            ok: false,
                        });
                    }
                    return Ok(Control::Continue(state));
                }
                let record: Option<EntryRecord> = match decode_record_bincode_fast(&record_bincode) {
                    Ok(rec) => rec,
                    Err(_) => {
                        if let Some(ack) = ack_to {
                            ack.reply(ReplicaAckWire {
                                shard_id,
                                epoch,
                                from_node_id: self.cfg.self_info.node_id,
                                ok: false,
                            });
                        }
                        return Ok(Control::Continue(state));
                    }
                };
                if let Some(ref eventual_shards) = self.cfg.eventual_shards {
                    let (applied, eff_epoch) =
                        eventual_shards[shard_id as usize].apply_lww_entry(epoch, stamp, key, record);
                    if applied {
                        state.touched_shards.insert(shard_id);
                        self.cfg.touched_bitmap.mark(shard_id);
                        self.cfg
                            .metrics
                            .replica_syncs_applied_total
                            .fetch_add(1, Ordering::Relaxed);
                    } else {
                        self.cfg
                            .metrics
                            .replica_stale_syncs_ignored_total
                            .fetch_add(1, Ordering::Relaxed);
                    }
                    if let Some(ack) = ack_to {
                        ack.reply(ReplicaAckWire {
                            shard_id,
                            epoch: eff_epoch,
                            from_node_id: self.cfg.self_info.node_id,
                            ok: true,
                        });
                    }
                    return Ok(Control::Continue(state));
                }
                state.touched_shards.insert(shard_id);
                state.host.tell(HostEnvelope {
                    key: shard_id,
                    message: ShardReplicaCommand::ApplyReplicaSync {
                        epoch,
                        stamp,
                        key,
                        record,
                        ack_to,
                    },
                });
            }

            Incoming::Message(ClusterWireMessage::BatchReplicateEntries { mut entries }) => {
                if let Some(ref eventual_shards) = self.cfg.eventual_shards {
                    entries.sort_unstable_by_key(|e| e.shard_id);
                    let mut applied_total = 0u64;
                    let mut stale_total = 0u64;
                    let mut iter = entries.into_iter().peekable();
                    while let Some(first) = iter.next() {
                        let shard_id = first.shard_id;
                        if shard_id >= LOGICAL_SHARD_COUNT {
                            while iter.peek().is_some_and(|e| e.shard_id == shard_id) {
                                let _ = iter.next();
                            }
                            continue;
                        }
                        let mut applied = 0u64;
                        let mut stale = 0u64;
                        {
                            let mut guard = eventual_shards[shard_id as usize]
                                .inner
                                .write()
                                .unwrap_or_else(|e| e.into_inner());
                            let mut cur = Some(first);
                            while let Some(entry) = cur {
                                if shard_for_key(&entry.key).as_u16() == shard_id {
                                    if let Ok(record) =
                                        decode_record_bincode_fast(&entry.record_bincode)
                                    {
                                        if guard.apply_lww_entry_locked(
                                            entry.epoch,
                                            entry.stamp,
                                            entry.key,
                                            record,
                                        ) {
                                            applied += 1;
                                        } else {
                                            stale += 1;
                                        }
                                    }
                                }
                                cur = if iter.peek().is_some_and(|e| e.shard_id == shard_id) {
                                    iter.next()
                                } else {
                                    None
                                };
                            }
                        }
                        if applied > 0 {
                            state.touched_shards.insert(shard_id);
                            self.cfg.touched_bitmap.mark(shard_id);
                        }
                        applied_total += applied;
                        stale_total += stale;
                    }
                    if applied_total > 0 {
                        self.cfg
                            .metrics
                            .replica_syncs_applied_total
                            .fetch_add(applied_total, Ordering::Relaxed);
                    }
                    if stale_total > 0 {
                        self.cfg
                            .metrics
                            .replica_stale_syncs_ignored_total
                            .fetch_add(stale_total, Ordering::Relaxed);
                    }
                    return Ok(Control::Continue(state));
                }
                for entry in entries {
                    if entry.shard_id >= LOGICAL_SHARD_COUNT
                        || shard_for_key(&entry.key).as_u16() != entry.shard_id
                    {
                        continue;
                    }
                    let Ok(record) = decode_record_bincode_fast(&entry.record_bincode) else {
                        continue;
                    };
                    state.touched_shards.insert(entry.shard_id);
                    state.host.tell(HostEnvelope {
                        key: entry.shard_id,
                        message: ShardReplicaCommand::ApplyReplicaSync {
                            epoch: entry.epoch,
                            stamp: entry.stamp,
                            key: entry.key,
                            record,
                            ack_to: None,
                        },
                    });
                }
            }

            Incoming::Message(ClusterWireMessage::BatchReplicateRaw { payload }) => {
                if let Some(ref eventual_shards) = self.cfg.eventual_shards {
                    let mut spans = Vec::new();
                    let _ = apply_raw_batch_to_eventual_shards(
                        &payload,
                        eventual_shards,
                        &self.cfg.metrics,
                        &self.cfg.touched_bitmap,
                        &mut spans,
                    );
                    return Ok(Control::Continue(state));
                }
                let mut pos = 0usize;
                while pos.saturating_add(RAW_ENTRY_HEADER_LEN) <= payload.len() {
                    let hdr = &payload[pos..pos + RAW_ENTRY_HEADER_LEN];
                    let shard_id = u16::from_le_bytes(hdr[0..2].try_into().unwrap());
                    let klen = u16::from_le_bytes(hdr[42..44].try_into().unwrap()) as usize;
                    let vlen = u32::from_le_bytes(hdr[44..48].try_into().unwrap()) as usize;
                    let Some(next) = pos
                        .checked_add(RAW_ENTRY_HEADER_LEN)
                        .and_then(|x| x.checked_add(klen))
                        .and_then(|x| x.checked_add(vlen))
                    else {
                        break;
                    };
                    if next > payload.len() {
                        break;
                    }
                    if shard_id != RAW_DEAD_SHARD && shard_id < LOGICAL_SHARD_COUNT {
                        let epoch = u64::from_le_bytes(hdr[2..10].try_into().unwrap());
                        let stamp = read_raw_entry_stamp(hdr);
                        let version = u64::from_le_bytes(hdr[34..42].try_into().unwrap());
                        let kstart = pos + RAW_ENTRY_HEADER_LEN;
                        let vstart = kstart + klen;
                        let key = &payload[kstart..vstart];
                        if shard_for_key(key).as_u16() == shard_id {
                            let value = &payload[vstart..vstart + vlen];
                            state.touched_shards.insert(shard_id);
                            state.host.tell(HostEnvelope {
                                key: shard_id,
                                message: ShardReplicaCommand::ApplyReplicaSync {
                                    epoch,
                                    stamp,
                                    key: key.to_vec(),
                                    record: Some(EntryRecord {
                                        value: DataValue::Bytes(value.to_vec()),
                                        version,
                                        expires_at_ms: None,
                                    }),
                                    ack_to: None,
                                },
                            });
                        }
                    }
                    pos = next;
                }
            }

            Incoming::Message(ClusterWireMessage::SetFastReplEndpoint { node_id, addr }) => {
                if node_id != self.cfg.self_info.node_id && self.cfg.eventual_shards.is_some() {
                    if let Some(ref hub) = self.cfg.fast_repl {
                        if let Ok(socket_addr) = addr.parse::<std::net::SocketAddr>() {
                            hub.register_peer(node_id, socket_addr);
                        }
                    }
                } else if node_id != self.cfg.self_info.node_id {
                    if let Some(ref hub) = self.cfg.strong_repl {
                        if let Ok(socket_addr) = addr.parse::<std::net::SocketAddr>() {
                            hub.register_peer(node_id, socket_addr);
                        }
                    }
                }
            }

            Incoming::Message(ClusterWireMessage::ReadReplicaEntry {
                shard_id,
                key,
                as_of_ts_ms,
                reply_to,
            }) => {
                if shard_id < LOGICAL_SHARD_COUNT {
                    if let Some(ref eventual_shards) = self.cfg.eventual_shards {
                        let (stamp, record) =
                            eventual_shards[shard_id as usize].read_replica_entry(&key, as_of_ts_ms);
                        reply_to.reply(ReplicaEntryReadWire {
                            shard_id,
                            from_node_id: self.cfg.self_info.node_id,
                            stamp,
                            record_bincode: ReplicaEntryReadWire::encode_record(&record),
                        });
                        return Ok(Control::Continue(state));
                    }
                    state.host.tell(HostEnvelope {
                        key: shard_id,
                        message: ShardReplicaCommand::ReadEntry {
                            key,
                            as_of_ts_ms,
                            reply_to,
                        },
                    });
                }
            }

            Incoming::Message(ClusterWireMessage::ShardFenceReq {
                shard_id,
                epoch,
                fence,
                as_of_ts_ms,
                reply_to,
            }) => {
                if shard_id >= LOGICAL_SHARD_COUNT {
                    reply_to.reply(ShardFenceReplyWire {
                        shard_id,
                        from_node_id: self.cfg.self_info.node_id,
                        ok: false,
                        promised_fence: Ballot::ZERO,
                        guard_wait_ms: 0,
                        logical_clock_ms: 0,
                        snapshot_bincode: Vec::new(),
                    });
                    return Ok(Control::Continue(state));
                }
                state.touched_shards.insert(shard_id);
                state.host.tell(HostEnvelope {
                    key: shard_id,
                    message: ShardReplicaCommand::HandleShardFenceReq {
                        epoch,
                        fence,
                        as_of_ts_ms,
                        reply_to,
                    },
                });
            }

            Incoming::Message(ClusterWireMessage::PrimaryLeaseRenew {
                shard_id,
                epoch,
                fence,
                as_of_ts_ms,
                reply_to,
            }) => {
                if shard_id >= LOGICAL_SHARD_COUNT {
                    reply_to.reply(LeaseRenewReplyWire {
                        shard_id,
                        from_node_id: self.cfg.self_info.node_id,
                        ok: false,
                        promised_fence: Ballot::ZERO,
                        logical_clock_ms: 0,
                    });
                    return Ok(Control::Continue(state));
                }
                state.touched_shards.insert(shard_id);
                state.host.tell(HostEnvelope {
                    key: shard_id,
                    message: ShardReplicaCommand::HandlePrimaryLeaseRenew {
                        epoch,
                        fence,
                        as_of_ts_ms,
                        reply_to,
                    },
                });
            }

            Incoming::Message(ClusterWireMessage::BatchLeaseRenew { entries, reply_to }) => {
                let self_id = self.cfg.self_info.node_id;
                let mut fast_replies = Vec::with_capacity(entries.len());
                let mut slow_entries = Vec::new();
                for entry in entries {
                    if entry.shard_id >= LOGICAL_SHARD_COUNT {
                        fast_replies.push(LeaseRenewReplyWire {
                            shard_id: entry.shard_id,
                            from_node_id: self_id,
                            ok: false,
                            promised_fence: Ballot::ZERO,
                            logical_clock_ms: 0,
                        });
                    } else if let Some(rep) = self.cfg.read_views[entry.shard_id as usize]
                        .try_grant_same_fence_lease(
                            entry.shard_id,
                            self_id,
                            entry.epoch,
                            entry.fence,
                            entry.as_of_ts_ms,
                        )
                    {
                        fast_replies.push(rep);
                    } else {
                        state.touched_shards.insert(entry.shard_id);
                        slow_entries.push(entry);
                    }
                }
                if slow_entries.is_empty() {
                    reply_to.reply(BatchLeaseRenewReplyWire {
                        from_node_id: self_id,
                        replies: fast_replies,
                    });
                    return Ok(Control::Continue(state));
                }
                let host = state.host.clone();
                tokio::spawn(async move {
                    use std::future::Future;
                    let ask_timeout = Duration::from_millis(80);
                    let mut pending: Vec<_> = slow_entries
                        .into_iter()
                        .map(|entry| {
                            let host = host.clone();
                            Box::pin(async move {
                                match host
                                    .ask(ask_timeout, |r| HostEnvelope {
                                        key: entry.shard_id,
                                        message: ShardReplicaCommand::HandlePrimaryLeaseRenew {
                                            epoch: entry.epoch,
                                            fence: entry.fence,
                                            as_of_ts_ms: entry.as_of_ts_ms,
                                            reply_to: r,
                                        },
                                    })
                                    .await
                                {
                                    Ok(rep) => rep,
                                    Err(_) => LeaseRenewReplyWire {
                                        shard_id: entry.shard_id,
                                        from_node_id: self_id,
                                        ok: false,
                                        promised_fence: Ballot::ZERO,
                                        logical_clock_ms: 0,
                                    },
                                }
                            })
                        })
                        .collect();
                    let mut replies = fast_replies;
                    replies.reserve(pending.len());
                    while !pending.is_empty() {
                        let done = std::future::poll_fn(|cx| {
                            let mut idx = 0;
                            let mut progressed = false;
                            while idx < pending.len() {
                                match pending[idx].as_mut().poll(cx) {
                                    std::task::Poll::Ready(rep) => {
                                        replies.push(rep);
                                        let _ = pending.swap_remove(idx);
                                        progressed = true;
                                    }
                                    std::task::Poll::Pending => {
                                        idx += 1;
                                    }
                                }
                            }
                            if progressed || pending.is_empty() {
                                std::task::Poll::Ready(())
                            } else {
                                std::task::Poll::Pending
                            }
                        })
                        .await;
                        let _ = done;
                    }
                    reply_to.reply(BatchLeaseRenewReplyWire {
                        from_node_id: self_id,
                        replies,
                    });
                });
            }

            Incoming::Message(ClusterWireMessage::LinearizableSlotAccept {
                shard_id,
                epoch,
                fence,
                seq,
                key,
                as_of_ts_ms,
                state_bincode,
                reply_to,
            }) => {
                if shard_id >= LOGICAL_SHARD_COUNT {
                    reply_to.reply(SlotAcceptReplyWire {
                        shard_id,
                        from_node_id: self.cfg.self_info.node_id,
                        ok: false,
                        promised_fence: Ballot::ZERO,
                        fence,
                        seq,
                        logical_clock_ms: 0,
                        want_roster_lease: false,
                    });
                    return Ok(Control::Continue(state));
                }
                if state_bincode.is_empty() {
                    reply_to.reply(SlotAcceptReplyWire {
                        shard_id,
                        from_node_id: self.cfg.self_info.node_id,
                        ok: false,
                        promised_fence: Ballot::ZERO,
                        fence,
                        seq,
                        logical_clock_ms: 0,
                        want_roster_lease: false,
                    });
                    return Ok(Control::Continue(state));
                }
                let state_value = match CommittedKeyState::decode_bincode(&state_bincode) {
                    Ok(v) => v,
                    Err(_) => {
                        reply_to.reply(SlotAcceptReplyWire {
                            shard_id,
                            from_node_id: self.cfg.self_info.node_id,
                            ok: false,
                            promised_fence: Ballot::ZERO,
                            fence,
                            seq,
                            logical_clock_ms: 0,
                            want_roster_lease: false,
                        });
                        return Ok(Control::Continue(state));
                    }
                };
                state.touched_shards.insert(shard_id);
                state.host.tell(HostEnvelope {
                    key: shard_id,
                    message: ShardReplicaCommand::HandleLinearizableSlotAccept {
                        epoch,
                        fence,
                        seq,
                        key,
                        as_of_ts_ms,
                        state_value,
                        state_bincode,
                        reply_to,
                    },
                });
            }

            Incoming::Message(ClusterWireMessage::LinearizableSlotCommit {
                shard_id,
                epoch,
                fence,
                seq,
                key,
                state_bincode,
                granted_lease_ms,
            }) => {
                if shard_id < LOGICAL_SHARD_COUNT {
                    let state_value = if state_bincode.is_empty() {
                        Some(None)
                    } else {
                        CommittedKeyState::decode_bincode(&state_bincode)
                            .ok()
                            .map(Some)
                    };
                    if let Some(state_value) = state_value {
                        state.touched_shards.insert(shard_id);
                        state.host.tell(HostEnvelope {
                            key: shard_id,
                            message: ShardReplicaCommand::HandleLinearizableSlotCommit {
                                epoch,
                                fence,
                                seq,
                                key,
                                state_value,
                                granted_lease_ms,
                            },
                        });
                    }
                }
            }

            Incoming::Message(ClusterWireMessage::BatchLinearizableSlotAccept {
                entries,
                reply_to,
            }) => {
                if entries.is_empty() {
                    reply_to.reply(BatchSlotAcceptReplyWire {
                        replies: Vec::new(),
                    });
                    return Ok(Control::Continue(state));
                }
                let self_node_id = self.cfg.self_info.node_id;
                let mut immediate_replies: Vec<SlotAcceptReplyWire> = Vec::new();
                let mut per_shard: FxHashMap<u16, Vec<LinearizableSlotAcceptItem>> =
                    HashMap::with_hasher(FxBuildHasher);
                for entry in entries {
                    if entry.shard_id >= LOGICAL_SHARD_COUNT || entry.state_bincode.is_empty() {
                        immediate_replies.push(SlotAcceptReplyWire {
                            shard_id: entry.shard_id,
                            from_node_id: self_node_id,
                            ok: false,
                            promised_fence: Ballot::ZERO,
                            fence: entry.fence,
                            seq: entry.seq,
                            logical_clock_ms: 0,
                            want_roster_lease: false,
                        });
                        continue;
                    }
                    let state_value = match CommittedKeyState::decode_bincode(&entry.state_bincode)
                    {
                        Ok(v) => v,
                        Err(_) => {
                            immediate_replies.push(SlotAcceptReplyWire {
                                shard_id: entry.shard_id,
                                from_node_id: self_node_id,
                                ok: false,
                                promised_fence: Ballot::ZERO,
                                fence: entry.fence,
                                seq: entry.seq,
                                logical_clock_ms: 0,
                                want_roster_lease: false,
                            });
                            continue;
                        }
                    };
                    state.touched_shards.insert(entry.shard_id);
                    per_shard
                        .entry(entry.shard_id)
                        .or_insert_with(|| Vec::with_capacity(4))
                        .push(LinearizableSlotAcceptItem {
                            epoch: entry.epoch,
                            fence: entry.fence,
                            seq: entry.seq,
                            key: entry.key,
                            as_of_ts_ms: entry.as_of_ts_ms,
                            state_stamp: state_value.stamp,
                            state_value: Some(state_value),
                            state_bincode: entry.state_bincode,
                        });
                }
                if per_shard.is_empty() {
                    reply_to.reply(BatchSlotAcceptReplyWire {
                        replies: immediate_replies,
                    });
                    return Ok(Control::Continue(state));
                }
                let ask_timeout = self.cfg.store_timeout.max(Duration::from_secs(2));
                let mut rxs = Vec::with_capacity(per_shard.len());
                for (shard_id, shard_entries) in per_shard {
                    let (tx, rx) = tokio::sync::oneshot::channel();
                    tell_shard_direct_or_host(
                        self.cfg.direct_shards.as_ref(),
                        &state.host,
                        shard_id,
                        ShardReplicaCommand::BatchHandleLinearizableSlotAccept {
                            entries: shard_entries,
                            reply_to: BatchAcceptReply::Oneshot(tx),
                        },
                    );
                    rxs.push(rx);
                }
                tokio::spawn(async move {
                    let mut all_replies = immediate_replies;
                    let deadline = tokio::time::Instant::now() + ask_timeout;
                    for rx in rxs {
                        // P1-2: omit timed-out/failed shard asks rather than synthesizing ok=false.
                        if let Ok(Ok(BatchSlotAcceptReplyWire { replies })) =
                            tokio::time::timeout_at(deadline, rx).await
                        {
                            all_replies.extend(replies);
                        }
                    }
                    reply_to.reply(BatchSlotAcceptReplyWire {
                        replies: all_replies,
                    });
                });
            }

            Incoming::Message(ClusterWireMessage::BatchLinearizableSlotCommit { entries }) => {
                if !entries.is_empty() {
                    let mut per_shard: FxHashMap<u16, Vec<LinearizableSlotCommitItem>> =
                        HashMap::with_hasher(FxBuildHasher);
                    for entry in entries {
                        if entry.shard_id >= LOGICAL_SHARD_COUNT {
                            continue;
                        }
                        state.touched_shards.insert(entry.shard_id);
                        per_shard
                            .entry(entry.shard_id)
                            .or_insert_with(|| Vec::with_capacity(4))
                            .push(LinearizableSlotCommitItem {
                                epoch: entry.epoch,
                                fence: entry.fence,
                                seq: entry.seq,
                                key: entry.key,
                                state_value: None,
                                state_bincode: entry.state_bincode,
                                granted_lease_ms: entry.granted_lease_ms,
                            });
                    }
                    for (shard_id, shard_entries) in per_shard {
                        tell_shard_direct_or_host(
                            self.cfg.direct_shards.as_ref(),
                            &state.host,
                            shard_id,
                            ShardReplicaCommand::BatchHandleLinearizableSlotCommit {
                                entries: shard_entries,
                            },
                        );
                    }
                }
            }

            Incoming::Message(ClusterWireMessage::PrimaryReadAndLease {
                shard_id,
                epoch,
                from_node_id,
                want_roster_lease,
                key,
                as_of_ts_ms,
                command_bincode,
                reply_to,
            }) => {
                if shard_id >= LOGICAL_SHARD_COUNT {
                    reply_to.reply(PrimaryReadLeaseReplyWire {
                        shard_id,
                        ok: false,
                        promised_fence: Ballot::ZERO,
                        active_fence: Ballot::ZERO,
                        committed_seq: 0,
                        granted_lease_ms: 0,
                        logical_clock_ms: 0,
                        reply: ClusterWireReply::wrong_shard(),
                        sync_snapshot_bincode: Vec::new(),
                    });
                    return Ok(Control::Continue(state));
                }
                let op: DataCommand = match bincode::deserialize(&command_bincode) {
                    Ok(op) => op,
                    Err(e) => {
                        reply_to.reply(PrimaryReadLeaseReplyWire {
                            shard_id,
                            ok: false,
                            promised_fence: Ballot::ZERO,
                            active_fence: Ballot::ZERO,
                            committed_seq: 0,
                            granted_lease_ms: 0,
                            logical_clock_ms: 0,
                            reply: ClusterWireReply::bad_payload(&e.to_string()),
                            sync_snapshot_bincode: Vec::new(),
                        });
                        return Ok(Control::Continue(state));
                    }
                };
                let siblings = self.sibling_replicas(&state, shard_id);
                state.host.tell(HostEnvelope {
                    key: shard_id,
                    message: ShardReplicaCommand::HandlePrimaryReadAndLease {
                        epoch,
                        from_node_id,
                        want_roster_lease,
                        key,
                        as_of_ts_ms,
                        op,
                        siblings,
                        replication: self.cfg.replication,
                        reply_to,
                    },
                });
            }

            Incoming::Message(ClusterWireMessage::PrimaryShardScanAndLease {
                shard_id,
                epoch,
                as_of_ts_ms,
                request_frame,
                reply_to,
            }) => {
                if shard_id >= LOGICAL_SHARD_COUNT {
                    reply_to.reply(crate::cluster::actor::messages::PrimaryShardScanReplyWire {
                        shard_id,
                        ok: false,
                        timed_out: false,
                        response_frame: Vec::new(),
                    });
                    return Ok(Control::Continue(state));
                }
                let limits = crate::data_plane::CodecLimitsV2::default();
                let query = match crate::data_plane::decode_request_v2(&request_frame, limits) {
                    Ok(req) if req.shard_id == shard_id && req.token.is_none() => {
                        match req.payload {
                            crate::data_plane::RequestPayloadV2::ShardScan(q) => q,
                            _ => {
                                reply_to.reply(
                                    crate::cluster::actor::messages::PrimaryShardScanReplyWire {
                                        shard_id,
                                        ok: false,
                                        timed_out: false,
                                        response_frame: Vec::new(),
                                    },
                                );
                                return Ok(Control::Continue(state));
                            }
                        }
                    }
                    _ => {
                        reply_to.reply(
                            crate::cluster::actor::messages::PrimaryShardScanReplyWire {
                                shard_id,
                                ok: false,
                                timed_out: false,
                                response_frame: Vec::new(),
                            },
                        );
                        return Ok(Control::Continue(state));
                    }
                };
                let siblings = self.sibling_replicas(&state, shard_id);
                state.host.tell(HostEnvelope {
                    key: shard_id,
                    message: ShardReplicaCommand::HandlePrimaryShardScan {
                        epoch,
                        as_of_ts_ms,
                        query,
                        limits,
                        siblings,
                        replication: self.cfg.replication,
                        reply_to,
                    },
                });
            }

            Incoming::Message(ClusterWireMessage::InstallShardSnapshot {
                shard_id,
                epoch,
                snapshot_bincode,
                ack_to,
            }) => {
                if shard_id >= LOGICAL_SHARD_COUNT {
                    if let Some(ack) = ack_to {
                        ack.reply(ReplicaAckWire {
                            shard_id,
                            epoch,
                            from_node_id: self.cfg.self_info.node_id,
                            ok: false,
                        });
                    }
                    return Ok(Control::Continue(state));
                }
                let snapshot: ShardReplicaSnapshot = match bincode::deserialize(&snapshot_bincode) {
                    Ok(s) => s,
                    Err(_) => {
                        if let Some(ack) = ack_to {
                            ack.reply(ReplicaAckWire {
                                shard_id,
                                epoch,
                                from_node_id: self.cfg.self_info.node_id,
                                ok: false,
                            });
                        }
                        return Ok(Control::Continue(state));
                    }
                };
                state.touched_shards.insert(shard_id);
                if let Some(ref eventual_shards) = self.cfg.eventual_shards {
                    self.cfg.touched_bitmap.mark(shard_id);
                    let eff_epoch =
                        eventual_shards[shard_id as usize].install_snapshot(epoch, snapshot);
                    self.cfg
                        .metrics
                        .snapshots_installed_total
                        .fetch_add(1, Ordering::Relaxed);
                    if let Some(ack) = ack_to {
                        ack.reply(ReplicaAckWire {
                            shard_id,
                            epoch: eff_epoch,
                            from_node_id: self.cfg.self_info.node_id,
                            ok: true,
                        });
                    }
                    return Ok(Control::Continue(state));
                }
                state.host.tell(HostEnvelope {
                    key: shard_id,
                    message: ShardReplicaCommand::InstallSnapshot {
                        epoch,
                        snapshot,
                        ack_to,
                    },
                });
            }

            Incoming::Message(ClusterWireMessage::FetchShardSnapshot { shard_id, reply_to }) => {
                if shard_id >= LOGICAL_SHARD_COUNT {
                    reply_to.reply(ClusterWireReply::wrong_shard());
                } else if let Some(ref eventual_shards) = self.cfg.eventual_shards {
                    let (snap_epoch, snap) = eventual_shards[shard_id as usize].build_snapshot();
                    let snap_bytes =
                        bincode::serialize(&snap).expect("ShardReplicaSnapshot serializes");
                    self.cfg
                        .metrics
                        .snapshots_exported_total
                        .fetch_add(1, Ordering::Relaxed);
                    reply_to.reply(ClusterWireReply::snapshot(snap_epoch, snap_bytes));
                } else {
                    state.host.tell(HostEnvelope {
                        key: shard_id,
                        message: ShardReplicaCommand::ExportSnapshot { reply_to },
                    });
                }
            }

            Incoming::Message(ClusterWireMessage::BeginShardReconfig {
                shard_id,
                config_epoch,
                old_voters,
                new_voters,
                reply_to,
            }) => {
                if shard_id >= LOGICAL_SHARD_COUNT {
                    if let Some(rt) = reply_to {
                        rt.reply(ReplicaAckWire {
                            shard_id,
                            epoch: config_epoch,
                            from_node_id: self.cfg.self_info.node_id,
                            ok: false,
                        });
                    }
                    return Ok(Control::Continue(state));
                }
                let old_set: BTreeSet<ClusterNodeId> = old_voters.into_iter().collect();
                let new_set: BTreeSet<ClusterNodeId> = new_voters.into_iter().collect();
                let learner_refs: Vec<(ClusterNodeId, ActorRef<ClusterWireMessage>)> = new_set
                    .difference(&old_set)
                    .filter_map(|id| state.peers.get(id).map(|p| (*id, p.node_ref.clone())))
                    .collect();
                state.touched_shards.insert(shard_id);
                state.host.tell(HostEnvelope {
                    key: shard_id,
                    message: ShardReplicaCommand::BeginReconfig {
                        config_epoch,
                        old_voters: old_set,
                        new_voters: new_set,
                        learner_refs,
                        reply_to,
                    },
                });
            }

            Incoming::Message(ClusterWireMessage::FinalizeShardReconfig {
                shard_id,
                config_epoch,
                reply_to,
            }) => {
                if shard_id >= LOGICAL_SHARD_COUNT {
                    if let Some(rt) = reply_to {
                        rt.reply(ReplicaAckWire {
                            shard_id,
                            epoch: config_epoch,
                            from_node_id: self.cfg.self_info.node_id,
                            ok: false,
                        });
                    }
                    return Ok(Control::Continue(state));
                }
                state.host.tell(HostEnvelope {
                    key: shard_id,
                    message: ShardReplicaCommand::FinalizeReconfig {
                        config_epoch,
                        reply_to,
                    },
                });
            }

            Incoming::Message(ClusterWireMessage::ShardPrimaryHandoff {
                shard_id,
                epoch,
                new_primary_id,
                voters,
                reply_to,
            }) => {
                if shard_id >= LOGICAL_SHARD_COUNT || new_primary_id == 0 {
                    if let Some(rt) = reply_to {
                        rt.reply(ReplicaAckWire {
                            shard_id,
                            epoch,
                            from_node_id: self.cfg.self_info.node_id,
                            ok: false,
                        });
                    }
                    return Ok(Control::Continue(state));
                }
                state.primary_overrides.insert(shard_id, new_primary_id);
                let target_epoch = epoch.max(state.placement.epoch());
                let next_placement = self.publish_placement(&mut state, target_epoch);
                let self_id = self.cfg.self_info.node_id;
                let self_region = &self.cfg.self_info.location.cloud_region;
                if new_primary_id == self_id {
                    state.touched_shards.insert(shard_id);
                    let mut sib_ids: BTreeSet<ClusterNodeId> = voters.into_iter().collect();
                    for &rid in next_placement.replicas_for(shard_id) {
                        sib_ids.insert(rid);
                    }
                    let siblings: Vec<SiblingReplica> = sib_ids
                        .into_iter()
                        .filter(|&id| id != self_id)
                        .filter_map(|id| {
                            state.peers.get(&id).map(|peer| SiblingReplica {
                                node_id: id,
                                same_region: peer.info.location.cloud_region == *self_region,
                                node_ref: peer.node_ref.clone(),
                            })
                        })
                        .collect();
                    let timeout = self
                        .cfg
                        .replication
                        .write_consistency
                        .timeout()
                        .unwrap_or(Duration::from_secs(2));
                    state.host.tell(HostEnvelope {
                        key: shard_id,
                        message: ShardReplicaCommand::TriggerPrimaryFence {
                            epoch: next_placement.epoch(),
                            siblings,
                            rf: self.cfg.replication.replication_factor.max(1),
                            timeout,
                            reply_to,
                        },
                    });
                } else {
                    state.host.tell(HostEnvelope {
                        key: shard_id,
                        message: ShardReplicaCommand::StepDownPrimary { reply_to },
                    });
                }
            }

            Incoming::Message(ClusterWireMessage::DrainNodeShards { reply_to }) => {
                let self_id = self.cfg.self_info.node_id;
                let touched = self.all_touched_shards(&mut state);
                let mut handoffs: Vec<(u16, ClusterNodeId)> = Vec::new();
                for shard_id in touched {
                    if state.placement.primary_replica_for(shard_id) == Some(self_id) {
                        let target = state
                            .placement
                            .replicas_for(shard_id)
                            .iter()
                            .copied()
                            .find(|&id| id != self_id && state.peers.contains_key(&id))
                            .or_else(|| state.peers.keys().copied().next())
                            .unwrap_or(0);
                        handoffs.push((shard_id, target));
                    }
                }
                let encoded = bincode::serialize(&handoffs).expect("drain handoffs serialize");
                reply_to.reply(ClusterWireReply::ok_data(&DataResponse::OptBytes(Some(
                    encoded,
                ))));
            }
        }

        Ok(Control::Continue(state))
    }
}
