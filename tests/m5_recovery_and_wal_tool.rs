//! Spec 0007 M5-T5 — recovery-time bounds, post-purge bounded replay,
//! no-newer-than-committed recovery equivalence, offline read-only WAL tool
//! (`hkvwal`), and bounded-cardinality storage/snapshot observability
//! (`REQ-M5-REC-001..003`, `REQ-M5-OPS-001..003`, `verification.md` §8–§9).

use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use homekv::raft::{HomeKvRaftConfig, HomeKvStateMachine, RaftCommand, RaftNodeId};
use homekv::raft_storage::{
    HomeKvRaftLogStore, HomeKvRaftStorageMetrics, RaftWalConfig, WalInspectionReport,
    WalSegmentChecksumStatus, WalVerifyStatus,
};
use openraft::storage::{RaftLogStorage, RaftLogStorageExt, RaftSnapshotBuilder, RaftStateMachine};
use openraft::{CommittedLeaderId, Entry, EntryPayload, LogId, RaftLogReader, Vote};
use xxhash_rust::xxh3::xxh3_64;

const WAL_MAGIC: &[u8; 8] = b"HKVWAL01";
const WAL_HEADER_LEN: usize = 20;

static TEST_DIR_SEQ: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let seq = TEST_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "homekv-m5-t5-{tag}-{}-{seq}-{nonce}",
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
        format!("k-{index:06}").as_bytes(),
        format!("v-{index:06}").as_bytes(),
    )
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

fn run_hkvwal(args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_hkvwal"))
        .args(args)
        .output()
        .expect("invoke hkvwal binary")
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct FileFingerprint {
    size: u64,
    xxh3: u64,
    modified: Option<SystemTime>,
}

fn collect_tree_fingerprints(root: &Path) -> BTreeMap<String, FileFingerprint> {
    fn walk(base: &Path, dir: &Path, out: &mut BTreeMap<String, FileFingerprint>) {
        let mut entries: Vec<_> = fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().path())
            .collect();
        entries.sort();
        for path in entries {
            let rel = path
                .strip_prefix(base)
                .unwrap()
                .to_string_lossy()
                .into_owned();
            if path.is_dir() {
                walk(base, &path, out);
            } else {
                let meta = fs::metadata(&path).unwrap();
                let bytes = fs::read(&path).unwrap();
                out.insert(
                    rel,
                    FileFingerprint {
                        size: meta.len(),
                        xxh3: xxh3_64(&bytes),
                        modified: meta.modified().ok(),
                    },
                );
            }
        }
    }
    let mut map = BTreeMap::new();
    walk(root, root, &mut map);
    map
}

#[tokio::test]
async fn recovery_100k_entries_across_rotated_segments_meets_budget() {
    let dir = TempDir::new("rec-100k");
    let cfg = RaftWalConfig {
        segment_max_bytes: 512 * 1024,
        max_linger: Duration::ZERO,
        max_batch_bytes: 2 * 1024 * 1024,
    };
    let mut store = HomeKvRaftLogStore::open_with_config(dir.path(), cfg).unwrap();

    const TOTAL_ENTRIES: u64 = 100_000;
    const CHUNK: u64 = 2_000;
    let mut next = 1u64;
    while next <= TOTAL_ENTRIES {
        let end = (next + CHUNK - 1).min(TOTAL_ENTRIES);
        let batch: Vec<_> = (next..=end).map(kv_entry).collect();
        store.blocking_append(batch).await.unwrap();
        next = end + 1;
    }
    drop(store);

    let segments = wal_segments(dir.path());
    let total_bytes: u64 = segments
        .iter()
        .map(|p| fs::metadata(p).unwrap().len())
        .sum();
    assert!(segments.len() >= 5, "expected >= 5 rotated segments");

    let metrics = HomeKvRaftStorageMetrics::default();
    let started = Instant::now();
    let mut reopened =
        HomeKvRaftLogStore::open_with_config_and_metrics(dir.path(), cfg, metrics.clone()).unwrap();
    let elapsed = started.elapsed();

    let snap = metrics.snapshot();
    assert_eq!(snap.recovery_attempts, 1);
    assert_eq!(snap.recovery_failures, 0);
    assert_eq!(snap.recovered_segments, segments.len() as u64);
    assert_eq!(snap.recovered_records, TOTAL_ENTRIES);

    let recovered = reopened.try_get_log_entries(..).await.unwrap();
    assert_eq!(recovered.len() as u64, TOTAL_ENTRIES);
    assert_eq!(recovered.first().unwrap().log_id.index, 1);
    assert_eq!(recovered.last().unwrap().log_id.index, TOTAL_ENTRIES);

    const BUDGET_MS: u128 = 15_000;
    eprintln!(
        "M5-T5 recovery measurement (debug test profile): entries={TOTAL_ENTRIES} segments={} total_bytes={total_bytes} elapsed_ms={} budget_ms={BUDGET_MS}",
        segments.len(),
        elapsed.as_millis()
    );
    assert!(
        elapsed.as_millis() <= BUDGET_MS,
        "100k recovery took {} ms > budget {BUDGET_MS} ms",
        elapsed.as_millis()
    );
}

#[tokio::test]
async fn recovery_replays_only_post_purge_segments() {
    let dir = TempDir::new("rec-post-purge");
    let cfg = RaftWalConfig {
        segment_max_bytes: 512,
        ..RaftWalConfig::default()
    };
    let mut store = HomeKvRaftLogStore::open_with_config(dir.path(), cfg).unwrap();
    let mut idx = 1u64;
    while idx <= 200 {
        let stop = (idx + 4).min(200);
        let batch: Vec<_> = (idx..=stop).map(kv_entry).collect();
        store.blocking_append(batch).await.unwrap();
        idx = stop + 1;
    }
    let initial_segments = wal_segments(dir.path()).len();
    assert!(initial_segments >= 15);

    store.purge(log_id(160)).await.unwrap();
    drop(store);

    let post_purge_segments = wal_segments(dir.path()).len();
    assert!(post_purge_segments < initial_segments);

    // Plant an uninventoried orphan pre-purge segment on disk; recovery drops it without replaying.
    let orphan_path = dir
        .path()
        .join("wal")
        .join("seg_00000000000000000001_0000000999.wal");
    fs::write(&orphan_path, encode_wal_record(&kv_entry(1))).unwrap();

    let metrics = HomeKvRaftStorageMetrics::default();
    let mut reopened =
        HomeKvRaftLogStore::open_with_config_and_metrics(dir.path(), cfg, metrics.clone()).unwrap();
    let snap = metrics.snapshot();
    assert_eq!(snap.recovered_segments, post_purge_segments as u64);
    assert_eq!(snap.recovered_records, 40);
    assert_eq!(snap.orphan_segment_deletions, 1);

    let logs = reopened.try_get_log_entries(..).await.unwrap();
    let indexes: Vec<u64> = logs.iter().map(|e| e.log_id.index).collect();
    assert_eq!(indexes, (161..=200).collect::<Vec<_>>());
}

#[tokio::test]
async fn no_newer_than_committed_recovery_equivalence_across_crash_points() {
    // Subcase A: WAL with committed prefix 1..=4, uncommitted 5..=6, plus torn tail 7.
    {
        let dir = TempDir::new("equiv-wal");
        let mut store = HomeKvRaftLogStore::open(dir.path()).unwrap();
        let entries: Vec<_> = (1..=6).map(kv_entry).collect();
        store.blocking_append(entries.clone()).await.unwrap();
        store.save_committed(Some(log_id(4))).await.unwrap();
        drop(store);

        let mut expected_sm = HomeKvStateMachine::default();
        expected_sm.apply(entries[..4].to_vec()).await.unwrap();
        let expected_view = expected_sm.view().await;

        let newest = wal_segments(dir.path()).pop().unwrap();
        let rec7 = encode_wal_record(&kv_entry(7));
        let mut f = OpenOptions::new().append(true).open(&newest).unwrap();
        f.write_all(&rec7[..WAL_HEADER_LEN + 2]).unwrap();
        drop(f);

        let mut reopened = HomeKvRaftLogStore::open(dir.path()).unwrap();
        let committed = reopened.read_committed().await.unwrap().unwrap();
        assert_eq!(committed, log_id(4));
        let recovered = reopened.try_get_log_entries(..).await.unwrap();
        assert_eq!(
            recovered.iter().map(|e| e.log_id.index).collect::<Vec<_>>(),
            vec![1, 2, 3, 4, 5, 6]
        );
        let mut recovered_sm = HomeKvStateMachine::default();
        recovered_sm
            .apply(
                recovered
                    .into_iter()
                    .filter(|e| e.log_id.index <= committed.index)
                    .collect::<Vec<_>>(),
            )
            .await
            .unwrap();
        assert_eq!(recovered_sm.view().await, expected_view);
        assert_eq!(recovered_sm.get(b"k-000005").await, None);
    }

    // Subcase B: durable snapshot through 3 + committed WAL 4..=6 + uncommitted 7 + torn 8.
    {
        let dir = TempDir::new("equiv-snap-wal");
        let snap_path = dir.path().join("node.snapshot");
        let entries: Vec<_> = (1..=7).map(kv_entry).collect();

        let mut expected_sm = HomeKvStateMachine::default();
        expected_sm.apply(entries[..6].to_vec()).await.unwrap();
        let expected_view = expected_sm.view().await;

        let mut sm = HomeKvStateMachine::open(&snap_path).unwrap();
        sm.apply(entries[..3].to_vec()).await.unwrap();
        sm.get_snapshot_builder()
            .await
            .build_snapshot()
            .await
            .unwrap();
        drop(sm);

        let wal_dir = dir.path().join("raft");
        let mut store = HomeKvRaftLogStore::open(&wal_dir).unwrap();
        store.blocking_append(entries).await.unwrap();
        store.save_committed(Some(log_id(6))).await.unwrap();
        drop(store);

        let newest = wal_segments(&wal_dir).pop().unwrap();
        let rec8 = encode_wal_record(&kv_entry(8));
        let mut f = OpenOptions::new().append(true).open(&newest).unwrap();
        f.write_all(&rec8[..8]).unwrap();
        drop(f);

        let mut recovered_sm = HomeKvStateMachine::open(&snap_path).unwrap();
        let snap_idx = recovered_sm.view().await.last_applied.unwrap().index;
        assert_eq!(snap_idx, 3);
        let mut reopened = HomeKvRaftLogStore::open(&wal_dir).unwrap();
        let committed = reopened.read_committed().await.unwrap().unwrap();
        assert_eq!(committed, log_id(6));
        let logs = reopened
            .try_get_log_entries((snap_idx + 1)..=committed.index)
            .await
            .unwrap();
        recovered_sm.apply(logs).await.unwrap();
        assert_eq!(recovered_sm.view().await, expected_view);
        assert_eq!(recovered_sm.get(b"k-000007").await, None);
    }
}

#[tokio::test]
async fn hkvwal_inspect_healthy_multi_segment_dir_text_and_json_stable() {
    let dir = TempDir::new("tool-inspect");
    let cfg = RaftWalConfig {
        segment_max_bytes: 512,
        ..RaftWalConfig::default()
    };
    let mut store = HomeKvRaftLogStore::open_with_config(dir.path(), cfg).unwrap();
    let mut idx = 1u64;
    while idx <= 20 {
        let stop = (idx + 2).min(20);
        let batch: Vec<_> = (idx..=stop).map(kv_entry).collect();
        store.blocking_append(batch).await.unwrap();
        idx = stop + 1;
    }
    store.save_vote(&Vote::new(2, 1)).await.unwrap();
    store.save_committed(Some(log_id(15))).await.unwrap();
    store.purge(log_id(5)).await.unwrap();
    drop(store);

    let dir_str = dir.path().to_str().unwrap();
    let json_out = run_hkvwal(&["inspect", dir_str, "--json"]);
    assert!(json_out.status.success());
    let report: WalInspectionReport = serde_json::from_slice(&json_out.stdout).unwrap();
    assert_eq!(report.status, WalVerifyStatus::Ok);
    assert!(report.metadata.exists && report.metadata.valid);
    assert_eq!(report.metadata.vote, Some(Vote::new(2, 1)));
    assert_eq!(report.metadata.committed, Some(log_id(15)));
    assert_eq!(report.metadata.last_purged_log_id, Some(log_id(5)));
    assert_eq!(report.metadata.last_log_id, Some(log_id(20)));
    assert!(report.segments.len() >= 2);
    assert_eq!(
        report.segments.iter().map(|s| s.record_count).sum::<u64>(),
        report.segments.iter().fold(0u64, |acc, s| acc
            + (s.last_index.unwrap() - s.first_index.unwrap() + 1))
    );
    assert!(report
        .segments
        .iter()
        .all(|s| s.checksum_status == WalSegmentChecksumStatus::Ok));

    let text_out = run_hkvwal(&["inspect", dir_str]);
    assert!(text_out.status.success());
    let text = String::from_utf8(text_out.stdout).unwrap();
    assert!(text.contains("status=ok\n"), "{text}");
    assert!(text.contains("meta exists=true valid=true"), "{text}");
    assert!(text.contains("checksum=ok\n"), "{text}");
}

#[tokio::test]
async fn hkvwal_verify_exits_zero_on_healthy_directory() {
    let dir = TempDir::new("tool-verify-ok");
    let mut store = HomeKvRaftLogStore::open(dir.path()).unwrap();
    store
        .blocking_append((1..=8).map(kv_entry).collect::<Vec<_>>())
        .await
        .unwrap();
    drop(store);

    let dir_str = dir.path().to_str().unwrap();
    let plain = run_hkvwal(&["verify", dir_str]);
    assert_eq!(plain.status.code(), Some(0));
    let text = String::from_utf8(plain.stdout).unwrap();
    assert!(text.contains("status=ok\n"), "{text}");

    let json = run_hkvwal(&["verify", dir_str, "--json"]);
    assert_eq!(json.status.code(), Some(0));
    let report: WalInspectionReport = serde_json::from_slice(&json.stdout).unwrap();
    assert_eq!(report.status, WalVerifyStatus::Ok);
}

#[tokio::test]
async fn hkvwal_verify_fails_nonzero_on_bitflip_and_classifies_mid_state_corruption() {
    let dir = TempDir::new("tool-verify-corrupt");
    let cfg = RaftWalConfig {
        segment_max_bytes: 512,
        ..RaftWalConfig::default()
    };
    let mut store = HomeKvRaftLogStore::open_with_config(dir.path(), cfg).unwrap();
    let mut idx = 1u64;
    while idx <= 16 {
        let stop = (idx + 1).min(16);
        let batch: Vec<_> = (idx..=stop).map(kv_entry).collect();
        store.blocking_append(batch).await.unwrap();
        idx = stop + 1;
    }
    drop(store);

    let seg0 = wal_segments(dir.path())[0].clone();
    let mut bytes = fs::read(&seg0).unwrap();
    let mid = bytes.len() / 2;
    bytes[mid] ^= 0x08;
    fs::write(&seg0, &bytes).unwrap();

    let dir_str = dir.path().to_str().unwrap();
    let json = run_hkvwal(&["verify", dir_str, "--json"]);
    assert_eq!(json.status.code(), Some(2));
    let report: WalInspectionReport = serde_json::from_slice(&json.stdout).unwrap();
    assert_eq!(report.status, WalVerifyStatus::Corrupt);
    assert!(report.torn_tail_candidates.is_empty());
    assert!(!report.corruption_findings.is_empty());
    assert_eq!(
        report.segments[0].checksum_status,
        WalSegmentChecksumStatus::Corrupt
    );
}

#[tokio::test]
async fn hkvwal_verify_classifies_torn_tail_distinctly_from_corruption() {
    // Part A: torn partial record past durable tail -> exit 0, TornTail reported distinctly.
    let dir_torn = TempDir::new("tool-torn");
    let mut store = HomeKvRaftLogStore::open(dir_torn.path()).unwrap();
    store
        .blocking_append((1..=6).map(kv_entry).collect::<Vec<_>>())
        .await
        .unwrap();
    drop(store);

    let newest = wal_segments(dir_torn.path()).pop().unwrap();
    let rec7 = encode_wal_record(&kv_entry(7));
    let mut f = OpenOptions::new().append(true).open(&newest).unwrap();
    f.write_all(&rec7[..12]).unwrap();
    drop(f);

    let json_torn = run_hkvwal(&["verify", dir_torn.path().to_str().unwrap(), "--json"]);
    assert_eq!(json_torn.status.code(), Some(0));
    let report: WalInspectionReport = serde_json::from_slice(&json_torn.stdout).unwrap();
    assert_eq!(report.status, WalVerifyStatus::TornTail);
    assert_eq!(report.torn_tail_candidates.len(), 1);
    assert!(report.corruption_findings.is_empty());
    assert_eq!(
        report.segments[0].checksum_status,
        WalSegmentChecksumStatus::TornTail
    );
    assert_eq!(report.segments[0].trailing_bytes, 12);

    // Part B: truncated acknowledged tail record -> exit 2, Corrupt (not TornTail).
    let dir_trunc = TempDir::new("tool-trunc-acked");
    let mut store_b = HomeKvRaftLogStore::open(dir_trunc.path()).unwrap();
    store_b
        .blocking_append((1..=6).map(kv_entry).collect::<Vec<_>>())
        .await
        .unwrap();
    drop(store_b);

    let newest_b = wal_segments(dir_trunc.path()).pop().unwrap();
    let mut raw = fs::read(&newest_b).unwrap();
    raw.truncate(raw.len() - 2);
    fs::write(&newest_b, &raw).unwrap();

    let json_trunc = run_hkvwal(&["verify", dir_trunc.path().to_str().unwrap(), "--json"]);
    assert_eq!(json_trunc.status.code(), Some(2));
    let report_b: WalInspectionReport = serde_json::from_slice(&json_trunc.stdout).unwrap();
    assert_eq!(report_b.status, WalVerifyStatus::Corrupt);
    assert!(report_b.torn_tail_candidates.is_empty());
}

#[tokio::test]
async fn hkvwal_verify_detects_missing_inventoried_segment_corrupt_meta_and_reports_orphans() {
    let cfg = RaftWalConfig {
        segment_max_bytes: 512,
        ..RaftWalConfig::default()
    };

    // 1. Missing inventoried segment -> Missing / exit 2.
    {
        let dir = TempDir::new("tool-missing-seg");
        let mut store = HomeKvRaftLogStore::open_with_config(dir.path(), cfg).unwrap();
        let mut idx = 1u64;
        while idx <= 16 {
            let stop = (idx + 1).min(16);
            store
                .blocking_append((idx..=stop).map(kv_entry).collect::<Vec<_>>())
                .await
                .unwrap();
            idx = stop + 1;
        }
        drop(store);
        fs::remove_file(wal_segments(dir.path())[0].clone()).unwrap();

        let out = run_hkvwal(&["verify", dir.path().to_str().unwrap(), "--json"]);
        assert_eq!(out.status.code(), Some(2));
        let report: WalInspectionReport = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(report.status, WalVerifyStatus::Corrupt);
        assert_eq!(
            report.segments[0].checksum_status,
            WalSegmentChecksumStatus::Missing
        );
    }

    // 2. Corrupt metadata image -> valid=false / exit 2.
    {
        let dir = TempDir::new("tool-bad-meta");
        let mut store = HomeKvRaftLogStore::open_with_config(dir.path(), cfg).unwrap();
        store
            .blocking_append((1..=4).map(kv_entry).collect::<Vec<_>>())
            .await
            .unwrap();
        drop(store);
        let meta_path = dir.path().join("meta");
        let mut bytes = fs::read(&meta_path).unwrap();
        bytes[22] ^= 0x04;
        fs::write(&meta_path, &bytes).unwrap();

        let out = run_hkvwal(&["verify", dir.path().to_str().unwrap(), "--json"]);
        assert_eq!(out.status.code(), Some(2));
        let report: WalInspectionReport = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(report.status, WalVerifyStatus::Corrupt);
        assert!(!report.metadata.valid);
    }

    // 3. Orphan segment + .tmp staging file reported cleanly with exit 0.
    {
        let dir = TempDir::new("tool-orphan-staging");
        let mut store = HomeKvRaftLogStore::open_with_config(dir.path(), cfg).unwrap();
        store
            .blocking_append((1..=4).map(kv_entry).collect::<Vec<_>>())
            .await
            .unwrap();
        drop(store);
        let orphan_name = "seg_00000000000000000005_0000000099.wal";
        fs::write(
            dir.path().join("wal").join(orphan_name),
            encode_wal_record(&kv_entry(5)),
        )
        .unwrap();
        fs::write(dir.path().join("meta.tmp"), b"staging").unwrap();

        let out = run_hkvwal(&["verify", dir.path().to_str().unwrap(), "--json"]);
        assert_eq!(out.status.code(), Some(0));
        let report: WalInspectionReport = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(report.status, WalVerifyStatus::Ok);
        assert_eq!(report.orphan_segments, vec![orphan_name]);
        assert_eq!(report.staging_files, vec!["meta.tmp"]);
    }
}

#[tokio::test]
async fn hkvwal_never_modifies_directory_or_files() {
    let dir = TempDir::new("tool-readonly");
    let cfg = RaftWalConfig {
        segment_max_bytes: 512,
        ..RaftWalConfig::default()
    };
    let mut store = HomeKvRaftLogStore::open_with_config(dir.path(), cfg).unwrap();
    let mut idx = 1u64;
    while idx <= 16 {
        let stop = (idx + 1).min(16);
        store
            .blocking_append((idx..=stop).map(kv_entry).collect::<Vec<_>>())
            .await
            .unwrap();
        idx = stop + 1;
    }
    drop(store);

    // Add torn tail, orphan, and .tmp staging file so every code path is exercised without mutation.
    let newest = wal_segments(dir.path()).pop().unwrap();
    let rec17 = encode_wal_record(&kv_entry(17));
    let mut f = OpenOptions::new().append(true).open(&newest).unwrap();
    f.write_all(&rec17[..9]).unwrap();
    drop(f);
    fs::write(
        dir.path()
            .join("wal")
            .join("seg_00000000000000000099_0000000099.wal"),
        b"orphan",
    )
    .unwrap();
    fs::write(dir.path().join("meta.tmp"), b"tmp").unwrap();

    let before = collect_tree_fingerprints(dir.path());
    let dir_str = dir.path().to_str().unwrap();
    for args in [
        vec!["inspect", dir_str],
        vec!["inspect", dir_str, "--json"],
        vec!["verify", dir_str],
        vec!["verify", dir_str, "--json"],
    ] {
        let out = run_hkvwal(&args);
        assert_eq!(out.status.code(), Some(0));
    }
    let after = collect_tree_fingerprints(dir.path());
    assert_eq!(before, after, "hkvwal must never mutate directory or files");
}

#[tokio::test]
async fn storage_and_snapshot_metrics_cover_req_m5_ops_003_with_bounded_cardinality() {
    let dir = TempDir::new("ops003-metrics");
    let wal_dir = dir.path().join("wal-store");
    let cfg = RaftWalConfig {
        segment_max_bytes: 512,
        ..RaftWalConfig::default()
    };
    let metrics = HomeKvRaftStorageMetrics::default();
    let mut store =
        HomeKvRaftLogStore::open_with_config_and_metrics(&wal_dir, cfg, metrics.clone()).unwrap();

    // 5 initial entries -> record JSON key set for cardinality comparison.
    store
        .blocking_append((1..=5).map(kv_entry).collect::<Vec<_>>())
        .await
        .unwrap();
    let small_keys: BTreeMap<String, serde_json::Value> =
        serde_json::from_value(serde_json::to_value(metrics.snapshot()).unwrap()).unwrap();

    // Grow to 500 entries, rotate, purge, truncate, and reopen across a torn tail.
    let mut idx = 6u64;
    while idx <= 500 {
        let stop = (idx + 9).min(500);
        store
            .blocking_append((idx..=stop).map(kv_entry).collect::<Vec<_>>())
            .await
            .unwrap();
        idx = stop + 1;
    }
    store.save_committed(Some(log_id(490))).await.unwrap();
    store.purge(log_id(100)).await.unwrap();
    store.truncate(log_id(495)).await.unwrap();
    drop(store);

    let newest = wal_segments(&wal_dir).pop().unwrap();
    let rec = encode_wal_record(&kv_entry(495));
    let mut f = OpenOptions::new().append(true).open(&newest).unwrap();
    f.write_all(&rec[..7]).unwrap();
    drop(f);

    let reopened =
        HomeKvRaftLogStore::open_with_config_and_metrics(&wal_dir, cfg, metrics.clone()).unwrap();
    let snap = reopened.metrics();
    assert!(snap.append_attempts > 0);
    assert!(snap.appended_entries >= 500);
    assert!(snap.durable_persist_attempts > 0);
    assert!(snap.recovery_attempts >= 1);
    assert!(snap.group_commit_batches > 0);
    assert!(snap.group_commit_batched_entries >= 500);
    assert!(snap.group_commit_batch_bytes > 0);
    assert!(snap.group_commit_wal_syncs > 0);
    assert!(snap.segment_rotations > 0);
    assert!(snap.segment_deletions > 0);
    assert_eq!(snap.truncations, 1);
    assert_eq!(snap.purges, 1);
    assert_eq!(snap.torn_tail_truncations, 1);
    assert!(snap.recovered_segments > 0);
    assert_eq!(snap.recovered_records, 494 - 100);
    assert_eq!(snap.segments_current, snap.recovered_segments);

    let large_keys: BTreeMap<String, serde_json::Value> =
        serde_json::from_value(serde_json::to_value(snap).unwrap()).unwrap();
    assert_eq!(
        small_keys.keys().collect::<Vec<_>>(),
        large_keys.keys().collect::<Vec<_>>(),
        "metric cardinality must remain strictly fixed regardless of log size"
    );

    // Snapshot build/install/rejection metrics (REQ-M5-OPS-003).
    let snap_path = dir.path().join("sm.snapshot");
    let mut sm = HomeKvStateMachine::open_with_snapshot_receive_limit(&snap_path, 4096).unwrap();
    sm.apply((1..=4).map(kv_entry).collect::<Vec<_>>())
        .await
        .unwrap();
    let built = sm
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    let mut target =
        HomeKvStateMachine::open_with_snapshot_receive_limit(dir.path().join("target.snap"), 4096)
            .unwrap();
    target
        .install_snapshot(&built.meta, built.snapshot)
        .await
        .unwrap();
    let snap_metrics = target.snapshot_metrics();
    assert_eq!(snap_metrics.install_attempts, 1);
    assert_eq!(snap_metrics.installs_succeeded, 1);
    assert!(snap_metrics.install_bytes > 0);
    assert_eq!(sm.snapshot_metrics().builds_succeeded, 1);
    assert!(sm.snapshot_metrics().build_bytes > 0);
}
