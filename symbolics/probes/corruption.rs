use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use homekv::raft::{HomeKvRaftConfig, HomeKvStateMachine, RaftCommand, RaftNode, RaftNodeId};
use homekv::raft_storage::{HomeKvRaftLogStore, HomeKvRaftStorageMetrics, RaftWalConfig};
use openraft::storage::{RaftLogStorageExt, RaftSnapshotBuilder, RaftStateMachine};
use openraft::{
    CommittedLeaderId, Entry, EntryPayload, LogId, RaftLogReader, StoredMembership, Vote,
};
use serde_derive::{Deserialize, Serialize};
use xxhash_rust::xxh3::xxh3_64;

const WAL_MAGIC: &[u8; 8] = b"HKVWAL01";
const WAL_HEADER_LEN: usize = 20;
const META_MAGIC: &[u8; 8] = b"HKVMTA01";
const META_VERSION: u32 = 1;
const META_HEADER_LEN: usize = 28;
const SNAP_MAGIC: &[u8; 8] = b"HKVSNAP1";
const SNAP_HEADER_LEN: usize = 24;

struct ProbeDir {
    path: PathBuf,
}

impl ProbeDir {
    fn new(label: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let id = SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "homekv-nomos-corruption-{}-{}-{id}",
            std::process::id(),
            label
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).expect("create corruption probe dir");
        Self { path }
    }
}

impl Drop for ProbeDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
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

#[derive(Clone, Debug, Deserialize, Serialize)]
struct WireSnapshotImageV1 {
    format_version: u16,
    shard_id: u64,
    last_applied: Option<LogId<RaftNodeId>>,
    membership: StoredMembership<RaftNodeId, RaftNode>,
    data: BTreeMap<Vec<u8>, Vec<u8>>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct WireSnapshotImageV2 {
    format_version: u16,
    shard_id: u64,
    last_applied: Option<LogId<RaftNodeId>>,
    membership: StoredMembership<RaftNodeId, RaftNode>,
    data: homekv::data_model::ShardData,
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

fn wal_entry(index: u64) -> Entry<HomeKvRaftConfig> {
    set_entry(
        index,
        format!("key-{index:04}").as_bytes(),
        format!("val-payload-{index:04}").as_bytes(),
    )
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

fn encode_wire_meta(meta: &WireWalMetadata) -> Vec<u8> {
    let payload = bincode::serialize(meta).expect("serialize wire meta");
    let mut out = Vec::with_capacity(META_HEADER_LEN + payload.len());
    out.extend_from_slice(META_MAGIC);
    out.extend_from_slice(&META_VERSION.to_le_bytes());
    out.extend_from_slice(&(payload.len() as u64).to_le_bytes());
    out.extend_from_slice(&xxh3_64(&payload).to_le_bytes());
    out.extend_from_slice(&payload);
    out
}

fn encode_wire_snapshot<T: serde::Serialize>(image: &T) -> Vec<u8> {
    let payload = bincode::serialize(image).expect("serialize wire snapshot");
    let mut out = Vec::with_capacity(SNAP_HEADER_LEN + payload.len());
    out.extend_from_slice(SNAP_MAGIC);
    out.extend_from_slice(&(payload.len() as u64).to_le_bytes());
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

fn segment_first_index(path: &Path) -> u64 {
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .expect("segment file name");
    let rest = name
        .strip_prefix("seg_")
        .and_then(|s| s.strip_suffix(".wal"))
        .expect("segment prefix/suffix");
    let (first, _) = rest.split_once('_').expect("segment underscore");
    first.parse().expect("parse segment first_index")
}

fn flip_first_record_body_bit(path: &Path) {
    let mut bytes = fs::read(path).expect("read segment");
    assert!(bytes.len() > WAL_HEADER_LEN + 4);
    let len = u32::from_le_bytes(bytes[8..12].try_into().unwrap()) as usize;
    let body_mid = WAL_HEADER_LEN + len / 2;
    bytes[body_mid] ^= 0x04;
    fs::write(path, &bytes).expect("write bitflipped segment");
}

fn truncate_trailing(path: &Path, count: usize) {
    let mut bytes = fs::read(path).expect("read file for trunc");
    let new_len = bytes.len().saturating_sub(count);
    bytes.truncate(new_len);
    fs::write(path, &bytes).expect("write truncated file");
}

fn append_bytes(path: &Path, suffix: &[u8]) {
    let mut file = OpenOptions::new()
        .append(true)
        .open(path)
        .expect("open file for append");
    file.write_all(suffix).expect("append trailing bytes");
}

fn format_recovered_logs(entries: &[Entry<HomeKvRaftConfig>]) -> String {
    let Some(first) = entries.first() else {
        return "empty".to_string();
    };
    let mut expected = first.log_id.index;
    for entry in entries {
        if entry.log_id.index != expected {
            return "non-consecutive".to_string();
        }
        expected += 1;
    }
    format!("{}..{}", first.log_id.index, expected - 1)
}

async fn format_snapshot_view(sm: &HomeKvStateMachine) -> String {
    let view = sm.view().await;
    let idx = view.last_applied.map(|id| id.index).unwrap_or(0);
    let k = view
        .data
        .get(b"k".as_slice())
        .map(|b| String::from_utf8_lossy(b).into_owned())
        .unwrap_or_else(|| "missing".to_string());
    let k2 = view
        .data
        .get(b"k2".as_slice())
        .map(|b| String::from_utf8_lossy(b).into_owned())
        .unwrap_or_else(|| "missing".to_string());
    format!("{idx}:{k},{k2}")
}

#[tokio::test]
async fn nomos_corruption() {
    let out_dir = std::env::var("NOMOS_OUTPUT").expect("NOMOS_OUTPUT must be set");
    let surfaces = ["wal-sealed", "wal-newest", "meta", "snapshot"];
    let faults = ["none", "bitflip", "trunc-acked", "structural", "torn-tail"];
    let wal_cfg = RaftWalConfig {
        segment_max_bytes: 512,
        ..RaftWalConfig::default()
    };
    let rec15 = encode_wal_record(&wal_entry(15));
    let mut rows = Vec::new();

    for surface in surfaces {
        for fault in faults {
            let dir = ProbeDir::new(&format!("{surface}-{fault}"));
            let primary = dir.path.join("primary");
            let sibling = dir.path.join("sibling");

            if surface == "snapshot" {
                let primary_snap = primary.join("snapshot.bin");
                let sibling_snap = sibling.join("snapshot.bin");
                let expected = "2:v1,v2";

                {
                    let mut sm_p = HomeKvStateMachine::open(&primary_snap).expect("open primary");
                    sm_p.apply([set_entry(1, b"k", b"v1"), set_entry(2, b"k2", b"v2")])
                        .await
                        .expect("apply primary");
                    sm_p.get_snapshot_builder()
                        .await
                        .build_snapshot()
                        .await
                        .expect("build primary snap");

                    let mut sm_s = HomeKvStateMachine::open(&sibling_snap).expect("open sibling");
                    sm_s.apply([set_entry(1, b"k", b"v1"), set_entry(2, b"k2", b"v2")])
                        .await
                        .expect("apply sibling");
                    sm_s.get_snapshot_builder()
                        .await
                        .build_snapshot()
                        .await
                        .expect("build sibling snap");
                }

                match fault {
                    "none" => {}
                    "bitflip" => {
                        let mut bytes = fs::read(&primary_snap).expect("read snap");
                        bytes[SNAP_HEADER_LEN + 4] ^= 0x10;
                        fs::write(&primary_snap, &bytes).expect("write flipped snap");
                    }
                    "trunc-acked" => truncate_trailing(&primary_snap, 3),
                    "structural" => {
                        let bytes = fs::read(&primary_snap).expect("read snap");
                        let format_version = u16::from_le_bytes(
                            bytes[SNAP_HEADER_LEN..SNAP_HEADER_LEN + 2]
                                .try_into()
                                .unwrap(),
                        );
                        let rewritten = match format_version {
                            1 => {
                                let mut img: WireSnapshotImageV1 =
                                    bincode::deserialize(&bytes[SNAP_HEADER_LEN..])
                                        .expect("decode v1 snap");
                                img.last_applied = None;
                                encode_wire_snapshot(&img)
                            }
                            2 => {
                                let mut img: WireSnapshotImageV2 =
                                    bincode::deserialize(&bytes[SNAP_HEADER_LEN..])
                                        .expect("decode v2 snap");
                                img.last_applied = None;
                                encode_wire_snapshot(&img)
                            }
                            other => panic!("unexpected snapshot format_version {other}"),
                        };
                        fs::write(&primary_snap, rewritten).expect("write structural snap");
                    }
                    "torn-tail" => append_bytes(&primary_snap, b"0123456789"),
                    other => panic!("unexpected fault {other}"),
                }

                let (opened, truncated, recovered) = match HomeKvStateMachine::open(&primary_snap) {
                    Ok(sm) => (true, false, format_snapshot_view(&sm).await),
                    Err(_) => (false, false, "error".to_string()),
                };
                let sibling_ok = match HomeKvStateMachine::open(&sibling_snap) {
                    Ok(sm) => format_snapshot_view(&sm).await == expected,
                    Err(_) => false,
                };

                rows.push(format!(
                    "{{:surface \"{surface}\" :fault \"{fault}\" :expected \"{expected}\" :opened {opened} :truncated {truncated} :recovered \"{recovered}\" :sibling-ok {sibling_ok}}}"
                ));
            } else {
                let expected = "1..14";
                {
                    let mut p = HomeKvRaftLogStore::open_with_config(&primary, wal_cfg)
                        .expect("open primary");
                    let mut idx = 1u64;
                    while idx <= 14 {
                        let stop = (idx + 1).min(14);
                        let batch: Vec<_> = (idx..=stop).map(wal_entry).collect();
                        p.blocking_append(batch).await.expect("append primary");
                        idx = stop + 1;
                    }

                    let mut s = HomeKvRaftLogStore::open_with_config(&sibling, wal_cfg)
                        .expect("open sibling");
                    let batch: Vec<_> = (1..=4).map(wal_entry).collect();
                    s.blocking_append(batch).await.expect("append sibling");
                }

                let segs = wal_segments(&primary);
                assert!(segs.len() >= 2, "expected multiple WAL segments");
                let sealed = &segs[0];
                let newest = segs.last().unwrap();
                let meta_path = primary.join("meta");

                match (surface, fault) {
                    (_, "none") => {}
                    ("wal-sealed", "bitflip") => flip_first_record_body_bit(sealed),
                    ("wal-newest", "bitflip") => flip_first_record_body_bit(newest),
                    ("meta", "bitflip") => {
                        let mut bytes = fs::read(&meta_path).expect("read meta");
                        bytes[META_HEADER_LEN + 2] ^= 0x20;
                        fs::write(&meta_path, &bytes).expect("write flipped meta");
                    }
                    ("wal-sealed", "trunc-acked") => truncate_trailing(sealed, 3),
                    ("wal-newest", "trunc-acked") => truncate_trailing(newest, 3),
                    ("meta", "trunc-acked") => truncate_trailing(&meta_path, 3),
                    ("wal-sealed", "structural") => {
                        fs::write(sealed, b"").expect("write empty sealed seg");
                    }
                    ("wal-newest", "structural") => {
                        let first = segment_first_index(newest);
                        let mismatched = encode_wal_record(&wal_entry(first + 1));
                        fs::write(newest, mismatched).expect("write mismatched newest seg");
                    }
                    ("meta", "structural") => {
                        let bytes = fs::read(&meta_path).expect("read meta");
                        let mut meta: WireWalMetadata =
                            bincode::deserialize(&bytes[META_HEADER_LEN..]).expect("decode meta");
                        meta.last_log_id = None;
                        fs::write(&meta_path, encode_wire_meta(&meta))
                            .expect("write structural meta");
                    }
                    ("wal-sealed", "torn-tail") => append_bytes(sealed, &rec15[..10]),
                    ("wal-newest", "torn-tail") => append_bytes(newest, &rec15[..10]),
                    ("meta", "torn-tail") => append_bytes(&meta_path, &rec15[..10]),
                    (s, f) => panic!("unexpected surface/fault {s}/{f}"),
                }

                let metrics = HomeKvRaftStorageMetrics::default();
                let (opened, truncated, recovered) =
                    match HomeKvRaftLogStore::open_with_config_and_metrics(
                        &primary,
                        wal_cfg,
                        metrics.clone(),
                    ) {
                        Ok(mut store) => {
                            let entries = store
                                .try_get_log_entries(..)
                                .await
                                .expect("read recovered logs");
                            (
                                true,
                                metrics.snapshot().torn_tail_truncations > 0,
                                format_recovered_logs(&entries),
                            )
                        }
                        Err(_) => (false, false, "error".to_string()),
                    };

                let sibling_ok = match HomeKvRaftLogStore::open_with_config(&sibling, wal_cfg) {
                    Ok(mut sib) => {
                        let entries = sib.try_get_log_entries(..).await.unwrap_or_default();
                        format_recovered_logs(&entries) == "1..4"
                    }
                    Err(_) => false,
                };

                rows.push(format!(
                    "{{:surface \"{surface}\" :fault \"{fault}\" :expected \"{expected}\" :opened {opened} :truncated {truncated} :recovered \"{recovered}\" :sibling-ok {sibling_ok}}}"
                ));
            }
        }
    }

    let body = format!("[\n{}\n]\n", rows.join("\n"));
    fs::write(Path::new(&out_dir).join("corruption.edn"), body).expect("write corruption.edn");
}
