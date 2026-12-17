//! Spec 0007 M5-T4 — corruption detection, torn-tail vs mid-state
//! discrimination, ordering invariants, multi-group fault isolation, and
//! no-newer-than-committed recovery (`REQ-M5-COR-001..004`, `REQ-M5-BASE-003`,
//! `REQ-DUR-004`, `verification.md` §7).

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, OpenOptions};
use std::future::Future;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use homekv::raft::{
    HomeKvRaftConfig, HomeKvSnapshotData, HomeKvStateMachine, RaftCommand, RaftNode, RaftNodeId,
};
use homekv::raft_network::HomeKvRaftNetworkFactory;
use homekv::raft_storage::{HomeKvRaftLogStore, HomeKvRaftStorageMetrics, RaftWalConfig};
use homekv::raft_transport::{BootstrapNode, TestLinkController, ThreeNodeBootstrap};
use openraft::error::{ClientWriteError, InitializeError, RaftError};
use openraft::storage::{RaftLogStorage, RaftLogStorageExt, RaftSnapshotBuilder, RaftStateMachine};
use openraft::{
    CommittedLeaderId, Config, Entry, EntryPayload, LogId, Membership, Raft, RaftLogReader,
    ServerState, StoredMembership, Vote,
};
use serde_derive::{Deserialize, Serialize};
use tokio::io::AsyncWriteExt;
use xxhash_rust::xxh3::xxh3_64;

const WAL_MAGIC: &[u8; 8] = b"HKVWAL01";
const WAL_HEADER_LEN: usize = 20;
const META_MAGIC: &[u8; 8] = b"HKVMTA01";
const META_VERSION: u32 = 1;
const META_HEADER_LEN: usize = 28;
const SNAP_MAGIC: &[u8; 8] = b"HKVSNAP1";
const SNAP_HEADER_LEN: usize = 24;

static TEST_DIR_SEQ: AtomicU64 = AtomicU64::new(0);
static REAL_CLUSTER_GUARD: LazyLock<tokio::sync::Mutex<()>> =
    LazyLock::new(|| tokio::sync::Mutex::new(()));

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let seq = TEST_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "homekv-m5-cor-{tag}-{}-{seq}-{nonce}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn copy_dir_all(src: &Path, dst: &Path) {
    fs::create_dir_all(dst).unwrap();
    for entry in fs::read_dir(src).unwrap() {
        let entry = entry.unwrap();
        let target = dst.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir_all(&entry.path(), &target);
        } else {
            fs::copy(entry.path(), &target).unwrap();
        }
    }
}

fn log_id(index: u64) -> LogId<RaftNodeId> {
    LogId::new(CommittedLeaderId::new(1, 1), index)
}

fn set_entry(index: u64, key: &[u8], value: &[u8]) -> Entry<HomeKvRaftConfig> {
    Entry {
        log_id: log_id(index),
        payload: EntryPayload::Normal(RaftCommand::Set {
            key: key.to_vec(),
            value: value.to_vec(),
        }),
    }
}

fn kv_entry(index: u64) -> Entry<HomeKvRaftConfig> {
    set_entry(
        index,
        format!("key-{index:04}").as_bytes(),
        format!("value-payload-{index:04}").as_bytes(),
    )
}

fn wal_segments(dir: &Path) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = fs::read_dir(dir.join("wal"))
        .unwrap()
        .filter_map(|e| e.ok().map(|item| item.path()))
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .map(|n| n.starts_with("seg_") && n.ends_with(".wal"))
                .unwrap_or(false)
        })
        .collect();
    files.sort();
    files
}

fn small_wal_config() -> RaftWalConfig {
    RaftWalConfig {
        segment_max_bytes: 512,
        ..RaftWalConfig::default()
    }
}

fn flip_bit(bytes: &mut [u8], offset: usize, bit: u8) {
    bytes[offset] ^= 1u8 << bit;
}

fn record_offsets(segment: &[u8]) -> Vec<(usize, usize)> {
    let mut offsets = Vec::new();
    let mut pos = 0usize;
    while pos + WAL_HEADER_LEN <= segment.len() {
        assert_eq!(&segment[pos..pos + 8], WAL_MAGIC);
        let payload_len =
            u32::from_le_bytes(segment[pos + 8..pos + 12].try_into().unwrap()) as usize;
        let total = WAL_HEADER_LEN + payload_len;
        assert!(pos + total <= segment.len());
        offsets.push((pos, total));
        pos += total;
    }
    assert_eq!(pos, segment.len());
    offsets
}

fn encode_wal_record(entry: &Entry<HomeKvRaftConfig>) -> Vec<u8> {
    let payload = bincode::serialize(entry).unwrap();
    let mut out = Vec::with_capacity(WAL_HEADER_LEN + payload.len());
    out.extend_from_slice(WAL_MAGIC);
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(&xxh3_64(&payload).to_le_bytes());
    out.extend_from_slice(&payload);
    out
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct WireSegmentRef {
    seq: u64,
    first_index: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct WireWalMetadata {
    vote: Option<Vote<RaftNodeId>>,
    committed: Option<LogId<RaftNodeId>>,
    last_purged_log_id: Option<LogId<RaftNodeId>>,
    last_log_id: Option<LogId<RaftNodeId>>,
    segments: Vec<WireSegmentRef>,
    next_seq: u64,
}

fn decode_wire_meta(dir: &Path) -> WireWalMetadata {
    let raw = fs::read(dir.join("meta")).unwrap();
    assert!(raw.len() >= META_HEADER_LEN);
    assert_eq!(&raw[0..8], META_MAGIC);
    bincode::deserialize(&raw[META_HEADER_LEN..]).unwrap()
}

fn encode_wire_meta(meta: &WireWalMetadata) -> Vec<u8> {
    let payload = bincode::serialize(meta).unwrap();
    let mut out = Vec::with_capacity(META_HEADER_LEN + payload.len());
    out.extend_from_slice(META_MAGIC);
    out.extend_from_slice(&META_VERSION.to_le_bytes());
    out.extend_from_slice(&(payload.len() as u64).to_le_bytes());
    out.extend_from_slice(&xxh3_64(&payload).to_le_bytes());
    out.extend_from_slice(&payload);
    out
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct WireSnapshotImage {
    format_version: u16,
    shard_id: u64,
    last_applied: Option<LogId<RaftNodeId>>,
    membership: StoredMembership<RaftNodeId, RaftNode>,
    data: homekv::data_model::ShardData,
}

fn encode_wire_snapshot(image: &WireSnapshotImage) -> Vec<u8> {
    let payload = bincode::serialize(image).unwrap();
    let mut out = Vec::with_capacity(SNAP_HEADER_LEN + payload.len());
    out.extend_from_slice(SNAP_MAGIC);
    out.extend_from_slice(&(payload.len() as u64).to_le_bytes());
    out.extend_from_slice(&xxh3_64(&payload).to_le_bytes());
    out.extend_from_slice(&payload);
    out
}

async fn append_batched(store: &mut HomeKvRaftLogStore, end: u64, step: u64) {
    let mut idx = 1;
    while idx <= end {
        let stop = (idx + step - 1).min(end);
        let batch: Vec<_> = (idx..=stop).map(kv_entry).collect();
        store.blocking_append(batch).await.unwrap();
        idx = stop + 1;
    }
}

#[tokio::test]
async fn bit_flip_in_wal_record_body_middle_segment_fails_closed() {
    let dir = TempDir::new("wal-body-bitflip");
    let cfg = small_wal_config();
    let mut store = HomeKvRaftLogStore::open_with_config(dir.path(), cfg).unwrap();
    append_batched(&mut store, 25, 3).await;
    drop(store);

    let segments = wal_segments(dir.path());
    assert!(segments.len() >= 3);
    let mid_seg = &segments[segments.len() / 2];
    let mut raw = fs::read(mid_seg).unwrap();
    let records = record_offsets(&raw);
    let (rec_off, rec_len) = records[0];
    let body_offset = rec_off + WAL_HEADER_LEN + (rec_len - WAL_HEADER_LEN) / 2;
    flip_bit(&mut raw, body_offset, 3);
    fs::write(mid_seg, &raw).unwrap();

    let err = HomeKvRaftLogStore::open_with_config(dir.path(), cfg).unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("checksum mismatch") || msg.contains("decode failed"),
        "unexpected error: {msg}"
    );
}

#[tokio::test]
async fn bit_flip_in_wal_record_frame_length_fails_closed() {
    let base = TempDir::new("wal-len-base");
    let cfg = small_wal_config();
    let mut store = HomeKvRaftLogStore::open_with_config(base.path(), cfg).unwrap();
    append_batched(&mut store, 20, 3).await;
    drop(store);
    assert!(wal_segments(base.path()).len() >= 2);

    for use_sealed in [true, false] {
        // Regime 1: flip MSB so length > WAL_MAX_RECORD_BYTES.
        let copy_huge = TempDir::new("wal-len-huge");
        copy_dir_all(base.path(), copy_huge.path());
        let segs = wal_segments(copy_huge.path());
        let target = if use_sealed {
            &segs[0]
        } else {
            segs.last().unwrap()
        };
        let mut raw = fs::read(target).unwrap();
        flip_bit(&mut raw, 11, 7);
        fs::write(target, &raw).unwrap();
        let err = HomeKvRaftLogStore::open_with_config(copy_huge.path(), cfg).unwrap_err();
        assert!(
            err.to_string().contains("invalid WAL record length"),
            "{err}"
        );

        // Regime 2: flip bit making declared length exceed remaining segment bytes.
        let copy_over = TempDir::new("wal-len-overrun");
        copy_dir_all(base.path(), copy_over.path());
        let segs = wal_segments(copy_over.path());
        let target = if use_sealed {
            &segs[0]
        } else {
            segs.last().unwrap()
        };
        let mut raw = fs::read(target).unwrap();
        let records = record_offsets(&raw);
        let (off, _) = if use_sealed {
            records[0]
        } else {
            *records.last().unwrap()
        };
        flip_bit(&mut raw, off + 9, 2); // +1024 bytes > remaining
        fs::write(target, &raw).unwrap();
        let err = HomeKvRaftLogStore::open_with_config(copy_over.path(), cfg).unwrap_err();
        let msg = err.to_string();
        if use_sealed {
            assert!(
                msg.contains("truncated WAL record in sealed segment"),
                "{msg}"
            );
        } else {
            assert!(
                msg.contains("not recoverable from newest segment")
                    || msg.contains("contains no valid records"),
                "{msg}"
            );
        }

        // Regime 3: flip LSB making declared length slightly smaller/larger within segment.
        let copy_small = TempDir::new("wal-len-lsb");
        copy_dir_all(base.path(), copy_small.path());
        let segs = wal_segments(copy_small.path());
        let target = if use_sealed {
            &segs[0]
        } else {
            segs.last().unwrap()
        };
        let mut raw = fs::read(target).unwrap();
        flip_bit(&mut raw, 8, 0);
        fs::write(target, &raw).unwrap();
        assert!(HomeKvRaftLogStore::open_with_config(copy_small.path(), cfg).is_err());

        // Regime 4: zero record length fails closed.
        let copy_zero = TempDir::new("wal-len-zero");
        copy_dir_all(base.path(), copy_zero.path());
        let segs = wal_segments(copy_zero.path());
        let target = if use_sealed {
            &segs[0]
        } else {
            segs.last().unwrap()
        };
        let mut raw = fs::read(target).unwrap();
        raw[8..12].copy_from_slice(&0u32.to_le_bytes());
        fs::write(target, &raw).unwrap();
        let err = HomeKvRaftLogStore::open_with_config(copy_zero.path(), cfg).unwrap_err();
        assert!(
            err.to_string().contains("invalid WAL record length"),
            "{err}"
        );
    }
}

#[tokio::test]
async fn bit_flip_in_wal_record_frame_checksum_fails_closed() {
    let base = TempDir::new("wal-crc-base");
    let cfg = small_wal_config();
    let mut store = HomeKvRaftLogStore::open_with_config(base.path(), cfg).unwrap();
    append_batched(&mut store, 20, 3).await;
    drop(store);
    assert!(wal_segments(base.path()).len() >= 2);

    // Case A: sealed middle segment record CRC flip.
    let copy_a = TempDir::new("wal-crc-sealed");
    copy_dir_all(base.path(), copy_a.path());
    let seg_a = wal_segments(copy_a.path())[0].clone();
    let mut raw_a = fs::read(&seg_a).unwrap();
    flip_bit(&mut raw_a, 12, 0);
    fs::write(&seg_a, &raw_a).unwrap();
    let err_a = HomeKvRaftLogStore::open_with_config(copy_a.path(), cfg).unwrap_err();
    assert!(
        err_a.to_string().contains("WAL record checksum mismatch"),
        "{err_a}"
    );

    // Case B: newest segment acknowledged record CRC flip.
    let copy_b = TempDir::new("wal-crc-newest");
    copy_dir_all(base.path(), copy_b.path());
    let seg_b = wal_segments(copy_b.path()).pop().unwrap();
    let mut raw_b = fs::read(&seg_b).unwrap();
    flip_bit(&mut raw_b, 16, 7);
    fs::write(&seg_b, &raw_b).unwrap();
    let err_b = HomeKvRaftLogStore::open_with_config(copy_b.path(), cfg).unwrap_err();
    assert!(
        err_b.to_string().contains("WAL record checksum mismatch"),
        "{err_b}"
    );
}

#[tokio::test]
async fn bit_flip_in_wal_record_magic_fails_closed() {
    let base = TempDir::new("wal-magic-base");
    let cfg = small_wal_config();
    let mut store = HomeKvRaftLogStore::open_with_config(base.path(), cfg).unwrap();
    append_batched(&mut store, 20, 3).await;
    drop(store);

    for use_sealed in [true, false] {
        let copy = TempDir::new("wal-magic-case");
        copy_dir_all(base.path(), copy.path());
        let segs = wal_segments(copy.path());
        let seg = if use_sealed {
            &segs[0]
        } else {
            segs.last().unwrap()
        };
        let mut raw = fs::read(seg).unwrap();
        let records = record_offsets(&raw);
        let (off, _) = if records.len() > 1 {
            records[1]
        } else {
            records[0]
        };
        flip_bit(&mut raw, off + 2, 4);
        fs::write(seg, &raw).unwrap();
        let err = HomeKvRaftLogStore::open_with_config(copy.path(), cfg).unwrap_err();
        assert!(
            err.to_string().contains("invalid WAL record magic"),
            "{err}"
        );
    }
}

#[tokio::test]
async fn bit_flip_in_metadata_image_header_and_payload_fails_closed() {
    let base = TempDir::new("meta-corrupt-base");
    let mut store = HomeKvRaftLogStore::open(base.path()).unwrap();
    append_batched(&mut store, 6, 2).await;
    store.save_committed(Some(log_id(4))).await.unwrap();
    drop(store);

    // Flip 1 bit across magic, version, declared length, checksum, and payload.
    for (label, offset, bit, expect_substr) in [
        ("magic", 0usize, 0u8, "invalid Raft storage magic"),
        ("version", 8, 1, "unsupported Raft storage format version"),
        ("length", 12, 2, "truncated or overlong Raft storage image"),
        ("checksum", 20, 0, "checksum mismatch"),
        ("payload", META_HEADER_LEN + 2, 5, "checksum mismatch"),
    ] {
        let copy = TempDir::new(&format!("meta-{label}"));
        copy_dir_all(base.path(), copy.path());
        let meta_path = copy.path().join("meta");
        let mut bytes = fs::read(&meta_path).unwrap();
        assert!(bytes.len() > offset);
        flip_bit(&mut bytes, offset, bit);
        fs::write(&meta_path, &bytes).unwrap();
        let err = HomeKvRaftLogStore::open(copy.path()).unwrap_err();
        assert!(
            err.to_string().contains(expect_substr),
            "{label}: unexpected {err}"
        );
    }

    // Truncated header fails closed.
    let copy_trunc = TempDir::new("meta-trunc");
    copy_dir_all(base.path(), copy_trunc.path());
    let meta_path = copy_trunc.path().join("meta");
    let mut bytes = fs::read(&meta_path).unwrap();
    bytes.truncate(16);
    fs::write(&meta_path, &bytes).unwrap();
    let err = HomeKvRaftLogStore::open(copy_trunc.path()).unwrap_err();
    assert!(
        err.to_string().contains("truncated Raft storage header"),
        "{err}"
    );
}

#[tokio::test]
async fn bit_flip_in_snapshot_image_at_rest_fails_closed() {
    let base = TempDir::new("snap-rest-base");
    let base_snap = base.path().join("node.snapshot");
    let mut sm = HomeKvStateMachine::open(&base_snap).unwrap();
    sm.apply([
        set_entry(1, b"alpha", b"v1"),
        set_entry(2, b"beta", b"v2"),
        set_entry(3, b"gamma", b"v3"),
    ])
    .await
    .unwrap();
    sm.get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    drop(sm);

    let orig = fs::read(&base_snap).unwrap();
    assert!(orig.len() > SNAP_HEADER_LEN + 8);

    for (label, offset, bit) in [
        ("magic", 1usize, 0u8),
        ("length", 8, 1),
        ("checksum", 17, 4),
        ("payload", SNAP_HEADER_LEN + 6, 3),
    ] {
        let dir = TempDir::new(&format!("snap-rest-{label}"));
        let path = dir.path().join("node.snapshot");
        let mut bad = orig.clone();
        flip_bit(&mut bad, offset, bit);
        fs::write(&path, &bad).unwrap();
        assert!(
            HomeKvStateMachine::open(&path).is_err(),
            "{label}: expected open to fail closed"
        );
    }

    let dir_trunc = TempDir::new("snap-rest-trunc");
    let trunc_path = dir_trunc.path().join("node.snapshot");
    fs::write(&trunc_path, &orig[..12]).unwrap();
    assert!(HomeKvStateMachine::open(&trunc_path).is_err());
}

#[tokio::test]
async fn bit_flip_in_snapshot_bytes_during_install_fails_closed_preserving_live_and_durable_state()
{
    let dir = TempDir::new("snap-install-corrupt");
    let path = dir.path().join("target.snapshot");
    let mut target = HomeKvStateMachine::open(&path).unwrap();
    target
        .apply([set_entry(1, b"k", b"v1"), set_entry(2, b"k2", b"durable")])
        .await
        .unwrap();
    let prior_snap = target
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    target
        .apply([set_entry(3, b"live", b"kept")])
        .await
        .unwrap();
    let before_view = target.view().await;
    let before_disk = fs::read(&path).unwrap();

    let mut source = HomeKvStateMachine::default();
    source
        .apply([set_entry(1, b"k", b"v1"), set_entry(5, b"k", b"incoming")])
        .await
        .unwrap();
    let incoming = source
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    let valid_bytes = incoming.snapshot.into_inner();
    assert!(valid_bytes.len() > SNAP_HEADER_LEN + 8);

    let mut expected_failures = 0u64;
    for (label, offset, bit) in [
        ("magic", 0usize, 0u8),
        ("length", 8, 2),
        ("checksum", 18, 5),
        ("payload", SNAP_HEADER_LEN + 4, 1),
    ] {
        let mut corrupted = valid_bytes.clone();
        flip_bit(&mut corrupted, offset, bit);

        // Path 1: streamed receive via begin_receiving_snapshot.
        let mut recv = target.begin_receiving_snapshot().await.unwrap();
        for chunk in corrupted.chunks(7) {
            recv.write_all(chunk).await.unwrap();
        }
        assert!(
            target.install_snapshot(&incoming.meta, recv).await.is_err(),
            "{label} stream install should fail"
        );
        expected_failures += 1;

        // Path 2: direct HomeKvSnapshotData delivery.
        assert!(
            target
                .install_snapshot(
                    &incoming.meta,
                    Box::new(HomeKvSnapshotData::from(corrupted)),
                )
                .await
                .is_err(),
            "{label} direct install should fail"
        );
        expected_failures += 1;

        assert_eq!(target.view().await, before_view);
        assert_eq!(fs::read(&path).unwrap(), before_disk);
        let live_snap = target.get_current_snapshot().await.unwrap().unwrap();
        assert_eq!(live_snap.meta, prior_snap.meta);
        assert_eq!(live_snap.snapshot.into_inner(), before_disk);
    }

    assert_eq!(
        target.snapshot_metrics().install_failures,
        expected_failures
    );
    drop(target);

    let reopened = HomeKvStateMachine::open(&path).unwrap();
    let reopened_view = reopened.view().await;
    assert_eq!(reopened_view.last_applied, Some(log_id(2)));
    assert_eq!(reopened.get(b"k2").await, Some(b"durable".to_vec()));
    assert_eq!(reopened.get(b"k").await, Some(b"v1".to_vec()));
}

#[tokio::test]
async fn torn_tail_vs_mid_state_corruption_discrimination_matrix() {
    let base = TempDir::new("disc-base");
    let cfg = small_wal_config();
    let mut store = HomeKvRaftLogStore::open_with_config(base.path(), cfg).unwrap();
    append_batched(&mut store, 14, 2).await;
    drop(store);
    assert!(wal_segments(base.path()).len() >= 2);
    let rec15 = encode_wal_record(&kv_entry(15));

    // 1. Torn header (<20B) past durable tail -> truncates and serves 1..=14.
    {
        let dir = TempDir::new("disc-torn-hdr");
        copy_dir_all(base.path(), dir.path());
        let newest = wal_segments(dir.path()).pop().unwrap();
        let len_before = fs::metadata(&newest).unwrap().len();
        let mut f = OpenOptions::new().append(true).open(&newest).unwrap();
        f.write_all(&rec15[..10]).unwrap();
        let metrics = HomeKvRaftStorageMetrics::default();
        let reopened =
            HomeKvRaftLogStore::open_with_config_and_metrics(dir.path(), cfg, metrics.clone())
                .unwrap();
        assert_eq!(metrics.snapshot().torn_tail_truncations, 1);
        assert_eq!(fs::metadata(&newest).unwrap().len(), len_before);
        let logs = reopened.clone().try_get_log_entries(..).await.unwrap();
        assert_eq!(
            logs.iter().map(|e| e.log_id.index).collect::<Vec<_>>(),
            (1..=14).collect::<Vec<_>>()
        );
    }

    // 2. Torn payload (full 20B header + partial payload) past durable tail -> truncates.
    {
        let dir = TempDir::new("disc-torn-body");
        copy_dir_all(base.path(), dir.path());
        let newest = wal_segments(dir.path()).pop().unwrap();
        let len_before = fs::metadata(&newest).unwrap().len();
        let mut f = OpenOptions::new().append(true).open(&newest).unwrap();
        f.write_all(&rec15[..WAL_HEADER_LEN + 5]).unwrap();
        let metrics = HomeKvRaftStorageMetrics::default();
        let reopened =
            HomeKvRaftLogStore::open_with_config_and_metrics(dir.path(), cfg, metrics.clone())
                .unwrap();
        assert_eq!(metrics.snapshot().torn_tail_truncations, 1);
        assert_eq!(fs::metadata(&newest).unwrap().len(), len_before);
        assert_eq!(
            reopened
                .clone()
                .try_get_log_entries(..)
                .await
                .unwrap()
                .len(),
            14
        );
    }

    // 3. Truncation inside an acknowledged record at end of newest segment -> fails closed.
    {
        let dir = TempDir::new("disc-trunc-acked");
        copy_dir_all(base.path(), dir.path());
        let newest = wal_segments(dir.path()).pop().unwrap();
        let mut raw = fs::read(&newest).unwrap();
        raw.truncate(raw.len() - 2);
        fs::write(&newest, &raw).unwrap();
        assert!(HomeKvRaftLogStore::open_with_config(dir.path(), cfg).is_err());
    }

    // 4. Truncation in a sealed segment -> fails closed.
    {
        let dir = TempDir::new("disc-trunc-sealed");
        copy_dir_all(base.path(), dir.path());
        let sealed = wal_segments(dir.path())[0].clone();
        let mut raw = fs::read(&sealed).unwrap();
        raw.truncate(raw.len() - 3);
        fs::write(&sealed, &raw).unwrap();
        assert!(HomeKvRaftLogStore::open_with_config(dir.path(), cfg).is_err());
    }

    // 5. Bit flip in middle record of sealed segment (later valid records intact) -> fails closed, never skips.
    {
        let dir = TempDir::new("disc-mid-sealed");
        copy_dir_all(base.path(), dir.path());
        let sealed = wal_segments(dir.path())[0].clone();
        let mut raw = fs::read(&sealed).unwrap();
        let recs = record_offsets(&raw);
        let (off, len) = recs[0];
        flip_bit(
            &mut raw,
            off + WAL_HEADER_LEN + (len - WAL_HEADER_LEN) / 2,
            1,
        );
        fs::write(&sealed, &raw).unwrap();
        assert!(HomeKvRaftLogStore::open_with_config(dir.path(), cfg).is_err());
    }

    // 6. Bit flip in middle record of newest segment -> fails closed, never truncates acked data.
    {
        let dir = TempDir::new("disc-mid-newest");
        copy_dir_all(base.path(), dir.path());
        let newest = wal_segments(dir.path()).pop().unwrap();
        let mut raw = fs::read(&newest).unwrap();
        let recs = record_offsets(&raw);
        let (off, len) = recs[0];
        flip_bit(
            &mut raw,
            off + WAL_HEADER_LEN + (len - WAL_HEADER_LEN) / 2,
            2,
        );
        fs::write(&newest, &raw).unwrap();
        assert!(HomeKvRaftLogStore::open_with_config(dir.path(), cfg).is_err());
    }

    // 7. Corrupt >=20-byte non-magic frame appended past durable tail -> fails closed.
    {
        let dir = TempDir::new("disc-bad-past-tail");
        copy_dir_all(base.path(), dir.path());
        let newest = wal_segments(dir.path()).pop().unwrap();
        let mut f = OpenOptions::new().append(true).open(&newest).unwrap();
        let mut garbage = Vec::from(&b"NOTWAL00"[..]);
        garbage.extend_from_slice(&[0xaa; 24]);
        f.write_all(&garbage).unwrap();
        let err = HomeKvRaftLogStore::open_with_config(dir.path(), cfg).unwrap_err();
        assert!(
            err.to_string().contains("invalid WAL record magic"),
            "{err}"
        );
    }
}

#[tokio::test]
async fn wal_ordering_and_inventory_violations_fail_closed() {
    let base = TempDir::new("wal-order-base");
    let cfg = small_wal_config();
    let mut store = HomeKvRaftLogStore::open_with_config(base.path(), cfg).unwrap();
    append_batched(&mut store, 18, 3).await;
    drop(store);
    assert!(wal_segments(base.path()).len() >= 2);

    // 1. Missing inventoried segment file.
    {
        let dir = TempDir::new("order-missing-seg");
        copy_dir_all(base.path(), dir.path());
        let seg0 = wal_segments(dir.path())[0].clone();
        fs::remove_file(&seg0).unwrap();
        assert!(HomeKvRaftLogStore::open_with_config(dir.path(), cfg).is_err());
    }

    // 2. Empty sealed segment file (0 bytes).
    {
        let dir = TempDir::new("order-empty-sealed");
        copy_dir_all(base.path(), dir.path());
        let seg0 = wal_segments(dir.path())[0].clone();
        fs::write(&seg0, b"").unwrap();
        let err = HomeKvRaftLogStore::open_with_config(dir.path(), cfg).unwrap_err();
        assert!(
            err.to_string().contains("contains no valid records"),
            "{err}"
        );
    }

    // 3. Rewritten valid-CRC records introducing a log-index hole inside a segment.
    {
        let dir = TempDir::new("order-hole");
        let mut s = HomeKvRaftLogStore::open(dir.path()).unwrap();
        s.blocking_append(vec![kv_entry(1), kv_entry(2), kv_entry(3)])
            .await
            .unwrap();
        drop(s);
        let seg = wal_segments(dir.path()).pop().unwrap();
        let mut forged = encode_wal_record(&kv_entry(1));
        forged.extend_from_slice(&encode_wal_record(&kv_entry(3)));
        fs::write(&seg, &forged).unwrap();
        let err = HomeKvRaftLogStore::open(dir.path()).unwrap_err();
        assert!(
            err.to_string().contains("hole in persisted Raft log"),
            "{err}"
        );
    }

    // 4. Segment starting at wrong first_index vs inventory.
    {
        let dir = TempDir::new("order-first-index");
        let mut s = HomeKvRaftLogStore::open(dir.path()).unwrap();
        s.blocking_append(vec![kv_entry(1), kv_entry(2)])
            .await
            .unwrap();
        drop(s);
        let seg = wal_segments(dir.path()).pop().unwrap();
        fs::write(&seg, encode_wal_record(&kv_entry(2))).unwrap();
        let err = HomeKvRaftLogStore::open(dir.path()).unwrap_err();
        assert!(
            err.to_string().contains("starts at index 2, expected 1"),
            "{err}"
        );
    }
}

#[tokio::test]
async fn snapshot_version_shard_and_ordering_corruption_fails_closed_at_open_and_install() {
    let dir = TempDir::new("snap-semantic-corrupt");
    let target_path = dir.path().join("target.snapshot");
    let mut target = HomeKvStateMachine::open(&target_path).unwrap();
    target.apply([set_entry(1, b"k", b"v1")]).await.unwrap();
    target
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    let before_view = target.view().await;
    let before_disk = fs::read(&target_path).unwrap();

    // Build a valid reference snapshot so we inherit real format_version & shard_id.
    let mut source = HomeKvStateMachine::default();
    let voters = BTreeSet::from([1u64, 2, 3]);
    let membership = Membership::new(vec![voters], BTreeMap::<RaftNodeId, RaftNode>::new());
    source
        .apply([
            set_entry(1, b"k", b"v1"),
            Entry {
                log_id: log_id(2),
                payload: EntryPayload::Membership(membership.clone()),
            },
            set_entry(3, b"k", b"v3"),
        ])
        .await
        .unwrap();
    let valid_snap = source
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    let valid_meta = valid_snap.meta.clone();
    let valid_raw = valid_snap.snapshot.into_inner();
    let base_img: WireSnapshotImage = bincode::deserialize(&valid_raw[SNAP_HEADER_LEN..]).unwrap();

    let mut wrong_version = base_img.clone();
    wrong_version.format_version = base_img.format_version.wrapping_add(1);

    let mut wrong_shard = base_img.clone();
    wrong_shard.shard_id = base_img.shard_id.wrapping_add(1);

    let mut membership_beyond_applied = base_img.clone();
    membership_beyond_applied.last_applied = Some(log_id(2));
    membership_beyond_applied.membership =
        StoredMembership::new(Some(log_id(5)), membership.clone());

    let mut empty_with_data = base_img;
    empty_with_data.last_applied = None;
    empty_with_data.membership = StoredMembership::new(None, membership);
    empty_with_data.data = homekv::data_model::ShardData::from_v1_bytes_map(BTreeMap::from([(
        b"ghost".to_vec(),
        b"val".to_vec(),
    )]));

    for (idx, (label, img, meta_applied, meta_membership)) in [
        (
            "wrong_version",
            wrong_version,
            valid_meta.last_log_id,
            valid_meta.last_membership.clone(),
        ),
        (
            "wrong_shard",
            wrong_shard,
            valid_meta.last_log_id,
            valid_meta.last_membership.clone(),
        ),
        (
            "membership_exceeds_last_applied",
            membership_beyond_applied.clone(),
            membership_beyond_applied.last_applied,
            membership_beyond_applied.membership.clone(),
        ),
        (
            "empty_with_data",
            empty_with_data.clone(),
            None,
            empty_with_data.membership.clone(),
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let bad_bytes = encode_wire_snapshot(&img);
        let at_rest = dir.path().join(format!("rest-{idx}-{label}.snapshot"));
        fs::write(&at_rest, &bad_bytes).unwrap();
        assert!(
            HomeKvStateMachine::open(&at_rest).is_err(),
            "{label}: open should fail"
        );

        let mut install_meta = valid_meta.clone();
        install_meta.last_log_id = meta_applied;
        install_meta.last_membership = meta_membership;
        assert!(
            target
                .install_snapshot(&install_meta, Box::new(HomeKvSnapshotData::from(bad_bytes)))
                .await
                .is_err(),
            "{label}: install_snapshot should fail"
        );
        assert_eq!(target.view().await, before_view);
        assert_eq!(fs::read(&target_path).unwrap(), before_disk);
    }
}

async fn wait_for<F, Fut, T>(mut f: F, timeout: Duration, what: &str) -> T
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Option<T>>,
{
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Some(val) = f().await {
            return val;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {what}"
        );
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
}

struct GroupReplica {
    raft: Raft<HomeKvRaftConfig>,
    sm: Arc<HomeKvStateMachine>,
}

struct MultiGroupCluster {
    root: PathBuf,
    shard: u16,
    ids: Vec<RaftNodeId>,
    factories: BTreeMap<RaftNodeId, HomeKvRaftNetworkFactory>,
    nodes: BTreeMap<RaftNodeId, GroupReplica>,
    cfg: Arc<Config>,
    wal_cfg: RaftWalConfig,
    snapshot_files: bool,
}

impl MultiGroupCluster {
    async fn start(
        root: PathBuf,
        tag: &str,
        shard: u16,
        port_base: u16,
        wal_cfg: RaftWalConfig,
        snapshot_files: bool,
    ) -> Self {
        let ids = vec![1u64, 2, 3];
        let links = TestLinkController::default();
        let bootstrap = ThreeNodeBootstrap::new_extended(
            format!("homekv-cor-{tag}-{shard}"),
            ids.iter().map(|id| BootstrapNode {
                id: *id,
                raft_endpoint: format!("127.0.0.1:{}", port_base + *id as u16),
            }),
        )
        .unwrap();
        let raft_cfg = Config {
            cluster_name: format!("homekv-cor-{tag}-{shard}"),
            heartbeat_interval: 100,
            election_timeout_min: 150,
            election_timeout_max: 300,
            ..Default::default()
        }
        .validate()
        .unwrap();
        let mut factories = BTreeMap::new();
        for id in &ids {
            factories.insert(
                *id,
                HomeKvRaftNetworkFactory::new_extended(*id, bootstrap.clone(), 64, links.clone())
                    .unwrap(),
            );
        }
        let mut cluster = Self {
            root,
            shard,
            ids: ids.clone(),
            factories,
            nodes: BTreeMap::new(),
            cfg: Arc::new(raft_cfg),
            wal_cfg,
            snapshot_files,
        };
        for id in &ids {
            cluster.start_node(*id).await.unwrap();
        }
        let members: BTreeMap<RaftNodeId, RaftNode> = ids
            .iter()
            .map(|id| {
                (
                    *id,
                    RaftNode::new(bootstrap.nodes[id].raft_endpoint.clone()),
                )
            })
            .collect();
        match cluster.nodes[&1].raft.initialize(members).await {
            Ok(_) | Err(RaftError::APIError(InitializeError::NotAllowed(_))) => {}
            Err(e) => panic!("initialize failed: {e:?}"),
        }
        cluster
    }

    fn store_path(&self, id: RaftNodeId) -> PathBuf {
        self.root
            .join(format!("node-{id}"))
            .join("groups")
            .join(format!("{:04}", self.shard))
            .join(format!("node-{id}.raft"))
    }

    fn snapshot_path(&self, id: RaftNodeId) -> PathBuf {
        self.root
            .join(format!("node-{id}"))
            .join("groups")
            .join(format!("{:04}", self.shard))
            .join(format!("node-{id}.snapshot"))
    }

    async fn start_node(&mut self, id: RaftNodeId) -> Result<(), String> {
        let store = HomeKvRaftLogStore::open_with_config(self.store_path(id), self.wal_cfg)
            .map_err(|e| format!("log store open failed: {e}"))?;
        let sm = if self.snapshot_files {
            HomeKvStateMachine::open(self.snapshot_path(id))
                .map_err(|e| format!("snapshot open failed: {e}"))?
        } else {
            HomeKvStateMachine::default()
        };
        let sm = Arc::new(sm);
        let raft = Raft::new(
            id,
            self.cfg.clone(),
            self.factories[&id].clone(),
            store,
            (*sm).clone(),
        )
        .await
        .map_err(|e| format!("raft start failed: {e:?}"))?;
        for factory in self.factories.values() {
            factory
                .register_handler(id, Arc::new(raft.clone()))
                .map_err(|e| format!("handler reg failed: {e:?}"))?;
        }
        self.nodes.insert(id, GroupReplica { raft, sm });
        Ok(())
    }

    async fn shutdown_node(&mut self, id: RaftNodeId) {
        if let Some(node) = self.nodes.remove(&id) {
            node.raft.shutdown().await.unwrap();
        }
    }

    async fn shutdown_all(&mut self) {
        for id in self.ids.clone() {
            self.shutdown_node(id).await;
        }
    }

    fn leader(&self) -> Option<RaftNodeId> {
        self.nodes.iter().find_map(|(id, n)| {
            (n.raft.metrics().borrow().state == ServerState::Leader).then_some(*id)
        })
    }

    async fn write(&self, key: &[u8], value: &[u8]) {
        let req = RaftCommand::Set {
            key: key.to_vec(),
            value: value.to_vec(),
        };
        wait_for(
            || async {
                let leader = self.leader()?;
                match self.nodes[&leader].raft.client_write(req.clone()).await {
                    Ok(_) => Some(()),
                    Err(RaftError::APIError(ClientWriteError::ForwardToLeader(_))) => None,
                    Err(e) => panic!("write error: {e:?}"),
                }
            },
            Duration::from_secs(20),
            "quorum write",
        )
        .await;
    }

    async fn wait_applied(&self, ids: &[RaftNodeId], key: &[u8], value: &[u8]) {
        wait_for(
            || async {
                for id in ids {
                    let node = self.nodes.get(id)?;
                    if node.sm.get(key).await != Some(value.to_vec()) {
                        return None;
                    }
                }
                Some(())
            },
            Duration::from_secs(20),
            "replicas applied value",
        )
        .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn corrupt_wal_group_fails_closed_while_sibling_group_opens_and_serves() {
    let _guard = REAL_CLUSTER_GUARD.lock().await;
    let root = TempDir::new("iso-wal");
    let wal_cfg = small_wal_config();
    let mut group_a = MultiGroupCluster::start(
        root.path().to_path_buf(),
        "iso-wal",
        10,
        29100,
        wal_cfg,
        false,
    )
    .await;
    let mut group_b = MultiGroupCluster::start(
        root.path().to_path_buf(),
        "iso-wal",
        20,
        29120,
        wal_cfg,
        false,
    )
    .await;

    for i in 1..=15 {
        group_a
            .write(format!("a-{i}").as_bytes(), format!("va-{i}").as_bytes())
            .await;
        group_b
            .write(format!("b-{i}").as_bytes(), format!("vb-{i}").as_bytes())
            .await;
    }
    group_a.wait_applied(&[1, 2, 3], b"a-15", b"va-15").await;
    group_b.wait_applied(&[1, 2, 3], b"b-15", b"vb-15").await;

    group_a.shutdown_node(3).await;
    group_b.shutdown_node(3).await;

    let segs_a = wal_segments(&group_a.store_path(3));
    assert!(segs_a.len() >= 2);
    let mut raw = fs::read(&segs_a[0]).unwrap();
    let recs = record_offsets(&raw);
    let (off, len) = recs[0];
    flip_bit(
        &mut raw,
        off + WAL_HEADER_LEN + (len - WAL_HEADER_LEN) / 2,
        2,
    );
    fs::write(&segs_a[0], &raw).unwrap();

    // Affected group replica 3 fails closed; 2/3 quorum serves.
    assert!(group_a.start_node(3).await.is_err());
    group_a.write(b"a-quorum", b"still-serves").await;
    group_a
        .wait_applied(&[1, 2], b"a-quorum", b"still-serves")
        .await;

    // Sibling group replica 3 reopens cleanly and serves reads & new writes.
    group_b.start_node(3).await.unwrap();
    assert_eq!(
        group_b.nodes[&3].sm.get(b"b-15").await,
        Some(b"vb-15".to_vec())
    );
    group_b.write(b"b-after", b"healthy").await;
    group_b
        .wait_applied(&[1, 2, 3], b"b-after", b"healthy")
        .await;

    group_a.shutdown_all().await;
    group_b.shutdown_all().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn corrupt_metadata_in_one_group_isolates_sibling_group() {
    let _guard = REAL_CLUSTER_GUARD.lock().await;
    let root = TempDir::new("iso-meta");
    let wal_cfg = small_wal_config();
    let mut group_a = MultiGroupCluster::start(
        root.path().to_path_buf(),
        "iso-meta",
        11,
        29200,
        wal_cfg,
        false,
    )
    .await;
    let mut group_b = MultiGroupCluster::start(
        root.path().to_path_buf(),
        "iso-meta",
        21,
        29220,
        wal_cfg,
        false,
    )
    .await;

    group_a.write(b"k1", b"v1").await;
    group_b.write(b"k2", b"v2").await;
    group_a.wait_applied(&[1, 2, 3], b"k1", b"v1").await;
    group_b.wait_applied(&[1, 2, 3], b"k2", b"v2").await;

    group_a.shutdown_node(3).await;
    group_b.shutdown_node(3).await;

    let meta_a = group_a.store_path(3).join("meta");
    let mut meta_bytes = fs::read(&meta_a).unwrap();
    flip_bit(&mut meta_bytes, 22, 3);
    fs::write(&meta_a, &meta_bytes).unwrap();

    assert!(group_a.start_node(3).await.is_err());
    group_a.write(b"k1-q", b"ok").await;
    group_a.wait_applied(&[1, 2], b"k1-q", b"ok").await;

    group_b.start_node(3).await.unwrap();
    group_b.write(b"k2-next", b"ok").await;
    group_b.wait_applied(&[1, 2, 3], b"k2-next", b"ok").await;

    group_a.shutdown_all().await;
    group_b.shutdown_all().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn corrupt_snapshot_in_one_group_isolates_sibling_group() {
    let _guard = REAL_CLUSTER_GUARD.lock().await;
    let root = TempDir::new("iso-snap");
    let wal_cfg = small_wal_config();
    let mut group_a = MultiGroupCluster::start(
        root.path().to_path_buf(),
        "iso-snap",
        12,
        29300,
        wal_cfg,
        true,
    )
    .await;
    let mut group_b = MultiGroupCluster::start(
        root.path().to_path_buf(),
        "iso-snap",
        22,
        29320,
        wal_cfg,
        true,
    )
    .await;

    group_a.write(b"sa", b"va").await;
    group_b.write(b"sb", b"vb").await;
    group_a.wait_applied(&[1, 2, 3], b"sa", b"va").await;
    group_b.wait_applied(&[1, 2, 3], b"sb", b"vb").await;

    group_a.nodes[&3].raft.trigger().snapshot().await.unwrap();
    group_b.nodes[&3].raft.trigger().snapshot().await.unwrap();
    let snap_a = group_a.snapshot_path(3);
    let snap_b = group_b.snapshot_path(3);
    wait_for(
        || async { (snap_a.exists() && snap_b.exists()).then_some(()) },
        Duration::from_secs(15),
        "durable snapshots created on node 3",
    )
    .await;

    group_a.shutdown_node(3).await;
    group_b.shutdown_node(3).await;

    let mut snap_bytes = fs::read(&snap_a).unwrap();
    flip_bit(&mut snap_bytes, SNAP_HEADER_LEN + 5, 1);
    fs::write(&snap_a, &snap_bytes).unwrap();

    assert!(group_a.start_node(3).await.is_err());
    group_a.write(b"sa2", b"va2").await;
    group_a.wait_applied(&[1, 2], b"sa2", b"va2").await;

    group_b.start_node(3).await.unwrap();
    group_b.write(b"sb2", b"vb2").await;
    group_b.wait_applied(&[1, 2, 3], b"sb2", b"vb2").await;

    group_a.shutdown_all().await;
    group_b.shutdown_all().await;
}

#[tokio::test]
async fn recovery_never_exposes_state_newer_than_committed_after_torn_tail_or_tampered_meta() {
    let dir = TempDir::new("no-newer-committed");
    let mut store = HomeKvRaftLogStore::open(dir.path()).unwrap();
    let entries: Vec<_> = (1..=5).map(kv_entry).collect();
    store.blocking_append(entries).await.unwrap();
    store.save_committed(Some(log_id(3))).await.unwrap();
    drop(store);

    // Part A: append a torn tail past durable tail 5; recovery must expose <= 5 and committed prefix 1..=3.
    let newest = wal_segments(dir.path()).pop().unwrap();
    let rec6 = encode_wal_record(&kv_entry(6));
    let mut f = OpenOptions::new().append(true).open(&newest).unwrap();
    f.write_all(&rec6[..WAL_HEADER_LEN + 3]).unwrap();
    drop(f);

    let metrics = HomeKvRaftStorageMetrics::default();
    let mut reopened = HomeKvRaftLogStore::open_with_metrics(dir.path(), metrics.clone()).unwrap();
    assert_eq!(metrics.snapshot().torn_tail_truncations, 1);
    let recovered_state = reopened.get_log_state().await.unwrap();
    assert_eq!(recovered_state.last_log_id, Some(log_id(5)));
    let recovered = reopened.try_get_log_entries(..).await.unwrap();
    assert_eq!(
        recovered.iter().map(|e| e.log_id.index).collect::<Vec<_>>(),
        vec![1, 2, 3, 4, 5]
    );
    let committed = decode_wire_meta(dir.path()).committed.unwrap();
    assert_eq!(committed, log_id(3));
    let mut sm = HomeKvStateMachine::default();
    sm.apply(
        recovered
            .into_iter()
            .filter(|e| e.log_id.index <= committed.index)
            .collect::<Vec<_>>(),
    )
    .await
    .unwrap();
    assert_eq!(sm.view().await.last_applied, Some(log_id(3)));
    assert_eq!(sm.get(b"key-0004").await, None);
    drop(reopened);

    // Part B1: valid-CRC metadata claiming committed > durable log fails closed.
    let dir_exceed = TempDir::new("meta-committed-exceeds");
    copy_dir_all(dir.path(), dir_exceed.path());
    let mut meta_exceed = decode_wire_meta(dir_exceed.path());
    meta_exceed.committed = Some(log_id(99));
    fs::write(
        dir_exceed.path().join("meta"),
        encode_wire_meta(&meta_exceed),
    )
    .unwrap();
    let err_exceed = HomeKvRaftLogStore::open(dir_exceed.path()).unwrap_err();
    assert!(
        err_exceed.to_string().contains("exceeds durable log"),
        "{err_exceed}"
    );

    // Part B2: valid-CRC metadata claiming committed with conflicting term fails closed.
    let dir_term = TempDir::new("meta-committed-term");
    copy_dir_all(dir.path(), dir_term.path());
    let mut meta_term = decode_wire_meta(dir_term.path());
    meta_term.committed = Some(LogId::new(CommittedLeaderId::new(99, 1), 3));
    fs::write(dir_term.path().join("meta"), encode_wire_meta(&meta_term)).unwrap();
    let err_term = HomeKvRaftLogStore::open(dir_term.path()).unwrap_err();
    assert!(
        err_term
            .to_string()
            .contains("committed Raft log identity mismatch"),
        "{err_term}"
    );
}
