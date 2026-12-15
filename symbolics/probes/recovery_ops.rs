use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::SystemTime;

use homekv::raft::{HomeKvRaftConfig, RaftCommand, RaftNodeId};
use homekv::raft_storage::{
    inspect_wal_dir, HomeKvRaftLogStore, HomeKvRaftStorageMetrics, RaftWalConfig, WalVerifyStatus,
};
use openraft::storage::{RaftLogStorage, RaftLogStorageExt};
use openraft::{CommittedLeaderId, Entry, EntryPayload, LogId, RaftLogReader};
use xxhash_rust::xxh3::xxh3_64;

const WAL_MAGIC: &[u8; 8] = b"HKVWAL01";
const WAL_HEADER_LEN: usize = 20;

struct ProbeDir {
    path: PathBuf,
}

impl ProbeDir {
    fn new(label: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let id = SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "homekv-nomos-recovery-ops-{}-{}-{id}",
            std::process::id(),
            label
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).expect("create recovery_ops probe dir");
        Self { path }
    }
}

impl Drop for ProbeDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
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
            .expect("read dir for fingerprint")
            .map(|e| e.expect("dir entry").path())
            .collect();
        entries.sort();
        for path in entries {
            let rel = path
                .strip_prefix(base)
                .expect("strip prefix")
                .to_string_lossy()
                .into_owned();
            if path.is_dir() {
                walk(base, &path, out);
            } else {
                let meta = fs::metadata(&path).expect("file metadata");
                let bytes = fs::read(&path).expect("read file bytes");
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

fn log_id(index: u64) -> LogId<RaftNodeId> {
    LogId::new(CommittedLeaderId::new(1, 1), index)
}

fn wal_entry(index: u64) -> Entry<HomeKvRaftConfig> {
    Entry {
        log_id: log_id(index),
        payload: EntryPayload::Normal(RaftCommand::Set {
            key: format!("key-{index:04}").into_bytes(),
            value: format!("val-payload-{index:04}").into_bytes(),
        }),
    }
}

fn encode_wal_record(entry: &Entry<HomeKvRaftConfig>) -> Vec<u8> {
    let payload = bincode::serialize(entry).expect("serialize WAL entry");
    let mut out = Vec::with_capacity(WAL_HEADER_LEN + payload.len());
    out.extend_from_slice(WAL_MAGIC);
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(&xxh3_64(&payload).to_le_bytes());
    out.extend_from_slice(&payload);
    out
}

fn wal_segments(dir: &Path) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = fs::read_dir(dir.join("wal"))
        .expect("read wal dir")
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

fn metric_keys(snapshot: &impl serde::Serialize) -> Vec<String> {
    let value = serde_json::to_value(snapshot).expect("serialize metrics snapshot");
    let obj = value.as_object().expect("metrics snapshot JSON object");
    let mut keys: Vec<String> = obj.keys().cloned().collect();
    keys.sort();
    keys
}

fn edn_str(s: &str) -> String {
    let escaped = s.replace('\\', "\\\\").replace('"', "\\\"");
    format!("\"{escaped}\"")
}

#[tokio::test]
async fn nomos_recovery_ops_observations() {
    let out_dir = std::env::var("NOMOS_OUTPUT").expect("NOMOS_OUTPUT must be set");
    let purges = ["none", "purged"];
    let scenarios = [
        "healthy",
        "orphan-staging",
        "torn-tail",
        "trunc-acked",
        "bitflip-sealed",
        "missing-segment",
        "corrupt-meta",
    ];
    let wal_cfg = RaftWalConfig {
        segment_max_bytes: 512,
        ..RaftWalConfig::default()
    };
    let rec25 = encode_wal_record(&wal_entry(25));
    let mut rows = Vec::new();

    for purge in purges {
        for scenario in scenarios {
            let dir = ProbeDir::new(&format!("{purge}-{scenario}"));
            let expected_indices: Vec<u64> = if purge == "purged" {
                (7..=24).collect()
            } else {
                (1..=24).collect()
            };
            let expected_records = expected_indices.len() as u64;

            {
                let mut store =
                    HomeKvRaftLogStore::open_with_config(&dir.path, wal_cfg).expect("open store");
                let mut idx = 1u64;
                while idx <= 24 {
                    let stop = (idx + 1).min(24);
                    let batch: Vec<_> = (idx..=stop).map(wal_entry).collect();
                    store.blocking_append(batch).await.expect("append entries");
                    idx = stop + 1;
                }
                if purge == "purged" {
                    store.purge(log_id(6)).await.expect("purge prefix 6");
                }
            }

            let segs = wal_segments(&dir.path);
            assert!(
                segs.len() >= 2,
                "expected >= 2 WAL segments for {purge}/{scenario}"
            );
            let sealed = &segs[0];
            let newest = segs.last().expect("newest segment");
            let meta_path = dir.path.join("meta");

            match scenario {
                "healthy" => {}
                "orphan-staging" => {
                    fs::write(
                        dir.path
                            .join("wal")
                            .join("seg_00000000000000000001_0000000999.wal"),
                        encode_wal_record(&wal_entry(1)),
                    )
                    .expect("write orphan segment");
                    fs::write(dir.path.join("meta.tmp"), b"staging").expect("write staging file");
                }
                "torn-tail" => {
                    let mut file = OpenOptions::new()
                        .append(true)
                        .open(newest)
                        .expect("open newest for torn tail");
                    file.write_all(&rec25[..12]).expect("append torn tail");
                }
                "trunc-acked" => {
                    let mut raw = fs::read(newest).expect("read newest segment");
                    let new_len = raw.len().saturating_sub(2);
                    raw.truncate(new_len);
                    fs::write(newest, &raw).expect("write truncated newest segment");
                }
                "bitflip-sealed" => {
                    let mut bytes = fs::read(sealed).expect("read sealed segment");
                    let idx = bytes.len() - 4;
                    bytes[idx] ^= 0x08;
                    fs::write(sealed, &bytes).expect("write bitflipped sealed segment");
                }
                "missing-segment" => {
                    fs::remove_file(sealed).expect("remove sealed segment");
                }
                "corrupt-meta" => {
                    let mut bytes = fs::read(&meta_path).expect("read meta");
                    bytes[22] ^= 0x04;
                    fs::write(&meta_path, &bytes).expect("write corrupt meta");
                }
                other => panic!("unexpected scenario {other}"),
            }

            let before = collect_tree_fingerprints(&dir.path);
            let report = inspect_wal_dir(&dir.path).expect("inspect_wal_dir");
            let after = collect_tree_fingerprints(&dir.path);
            let read_only = before == after;

            let inspect_status = match report.status {
                WalVerifyStatus::Ok => "ok",
                WalVerifyStatus::TornTail => "torn_tail",
                WalVerifyStatus::Corrupt => "corrupt",
            };
            let has_torn_candidate = !report.torn_tail_candidates.is_empty();
            let has_corrupt_finding = !report.corruption_findings.is_empty();
            let orphan_reported =
                !report.orphan_segments.is_empty() && !report.staging_files.is_empty();

            let metrics = HomeKvRaftStorageMetrics::default();
            let keys_before = metric_keys(&metrics.snapshot());
            let (opened, recovered_records, exact_prefix) =
                match HomeKvRaftLogStore::open_with_config_and_metrics(
                    &dir.path,
                    wal_cfg,
                    metrics.clone(),
                ) {
                    Ok(mut reopened) => {
                        let snap = metrics.snapshot();
                        let logs = reopened
                            .try_get_log_entries(..)
                            .await
                            .expect("read reopened logs");
                        let actual_indices: Vec<u64> =
                            logs.iter().map(|entry| entry.log_id.index).collect();
                        let prefix_ok = actual_indices == expected_indices
                            && snap.recovered_segments == snap.segments_current
                            && snap.recovery_attempts == 1;
                        (true, snap.recovered_records, prefix_ok)
                    }
                    Err(_) => (false, 0, false),
                };
            let keys_after = metric_keys(&metrics.snapshot());
            let metrics_fixed = !keys_before.is_empty() && keys_before == keys_after;

            rows.push(format!(
                "{{:purge {} :scenario {} :read-only {read_only} :inspect-status {} :has-torn-candidate {has_torn_candidate} :has-corrupt-finding {has_corrupt_finding} :orphan-reported {orphan_reported} :opened {opened} :expected-records {expected_records} :recovered-records {recovered_records} :exact-prefix {exact_prefix} :metrics-fixed {metrics_fixed}}}",
                edn_str(purge),
                edn_str(scenario),
                edn_str(inspect_status),
            ));
        }
    }

    let body = format!("[\n{}\n]\n", rows.join("\n"));
    fs::write(Path::new(&out_dir).join("recovery_ops.edn"), body).expect("write recovery_ops.edn");
}
