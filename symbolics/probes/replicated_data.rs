use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use homekv::data_model::{
    DataCommand, DataError, DataValue, DeleteCondition, EntryRecord, ExpirySweeper, SeededRng,
    SetCondition, ShardData, TotalF64, TtlSpec, ZAddOptions,
};
use homekv::raft::{
    HomeKvRaftConfig, HomeKvStateMachine, RaftCommand, RaftNode, RaftNodeId, RaftResponse,
};
use homekv::raft_storage::HomeKvRaftLogStore;
use openraft::storage::{RaftLogStorage, RaftLogStorageExt, RaftSnapshotBuilder, RaftStateMachine};
use openraft::{
    CommittedLeaderId, Entry, EntryPayload, LogId, Membership, RaftLogReader, SnapshotMeta,
    StorageError, StorageIOError, StoredMembership,
};
use serde_derive::{Deserialize, Serialize};
use tokio::io::AsyncWriteExt;
use xxhash_rust::xxh3::xxh3_64;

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
            "homekv-nomos-replicated-data-{}-{}-{id}",
            std::process::id(),
            label
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).expect("create replicated_data probe dir");
        Self { path }
    }
}

impl Drop for ProbeDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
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
    data: ShardData,
}

fn b(s: &str) -> Vec<u8> {
    s.as_bytes().to_vec()
}

fn log_id(index: u64) -> LogId<RaftNodeId> {
    LogId::new(CommittedLeaderId::new(1, 1), index)
}

fn membership_entry(index: u64) -> Entry<HomeKvRaftConfig> {
    let voters = BTreeSet::from([1_u64, 2, 3]);
    let membership = Membership::new(vec![voters], BTreeMap::new());
    Entry {
        log_id: log_id(index),
        payload: EntryPayload::Membership(membership),
    }
}

fn stored_voters_membership(index: u64) -> StoredMembership<RaftNodeId, RaftNode> {
    let voters = BTreeSet::from([1_u64, 2, 3]);
    StoredMembership::new(
        Some(log_id(index)),
        Membership::new(vec![voters], BTreeMap::new()),
    )
}

fn normal_entry(index: u64, command: RaftCommand) -> Entry<HomeKvRaftConfig> {
    Entry {
        log_id: log_id(index),
        payload: EntryPayload::Normal(command),
    }
}

fn data_entry(index: u64, command_ts_ms: u64, op: DataCommand) -> Entry<HomeKvRaftConfig> {
    normal_entry(
        index,
        RaftCommand::Data {
            command_ts_ms,
            token: None,
            op,
        },
    )
}

fn set_always(key: &[u8], value: &[u8], ttl: TtlSpec) -> DataCommand {
    DataCommand::Set {
        key: key.to_vec(),
        value: value.to_vec(),
        condition: SetCondition::Always,
        ttl,
        return_prev: false,
    }
}

fn encode_hkvsnap1_payload(payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(SNAP_HEADER_LEN + payload.len());
    out.extend_from_slice(SNAP_MAGIC);
    out.extend_from_slice(&(payload.len() as u64).to_le_bytes());
    out.extend_from_slice(&xxh3_64(payload).to_le_bytes());
    out.extend_from_slice(payload);
    out
}

fn encode_hkvsnap1<T: serde::Serialize>(image: &T) -> Vec<u8> {
    let payload = bincode::serialize(image).expect("serialize wire snapshot");
    encode_hkvsnap1_payload(&payload)
}

fn peek_snapshot_version(bytes: &[u8]) -> u16 {
    if bytes.len() < SNAP_HEADER_LEN + 2 || &bytes[..8] != SNAP_MAGIC {
        return 0;
    }
    u16::from_le_bytes(
        bytes[SNAP_HEADER_LEN..SNAP_HEADER_LEN + 2]
            .try_into()
            .expect("2-byte format_version"),
    )
}

fn independent_logical_bytes(shard: &ShardData) -> u64 {
    shard
        .entries
        .iter()
        .map(|(k, rec)| {
            let payload: u64 = match &rec.value {
                DataValue::Bytes(v) => v.len() as u64,
                DataValue::Int64(_) => 8,
                DataValue::Hash(m) => m
                    .iter()
                    .map(|(f, v)| (f.len() as u64) + (v.len() as u64))
                    .sum(),
                DataValue::List(l) => l.iter().map(|e| e.len() as u64).sum(),
                DataValue::Set(s) => s.iter().map(|m| m.len() as u64).sum(),
                DataValue::ZSet(z) => z
                    .range(0, -1)
                    .iter()
                    .map(|(m, _)| (m.len() as u64) + 8)
                    .sum(),
            };
            (k.len() as u64) + payload
        })
        .sum()
}

fn fmt_digest(digest: u64) -> String {
    format!("{digest:016x}")
}

fn edn_str(s: &str) -> String {
    let escaped = s.replace('\\', "\\\\").replace('"', "\\\"");
    format!("\"{escaped}\"")
}

async fn applied_index(sm: &mut HomeKvStateMachine) -> u64 {
    sm.applied_state()
        .await
        .expect("applied_state")
        .0
        .map(|id| id.index)
        .unwrap_or(0)
}

async fn persist_wal(wal_dir: &Path, entries: &[Entry<HomeKvRaftConfig>]) {
    let mut store = HomeKvRaftLogStore::open(wal_dir).expect("open WAL store");
    store
        .blocking_append(entries.to_vec())
        .await
        .expect("append WAL entries");
    if let Some(last) = entries.last() {
        store
            .save_committed(Some(last.log_id))
            .await
            .expect("save committed log_id");
    }
}

async fn read_wal_from(wal_dir: &Path, start_index: u64) -> Vec<Entry<HomeKvRaftConfig>> {
    let mut store = HomeKvRaftLogStore::open(wal_dir).expect("reopen WAL store");
    store
        .try_get_log_entries(start_index..)
        .await
        .expect("read WAL entries")
}

#[allow(clippy::result_large_err)]
async fn stream_install_snapshot(
    sm: &mut HomeKvStateMachine,
    meta: &SnapshotMeta<RaftNodeId, RaftNode>,
    raw_bytes: &[u8],
) -> Result<(), StorageError<RaftNodeId>> {
    let mut recv = sm.begin_receiving_snapshot().await?;
    let split = raw_bytes.len() / 2;
    if split > 0 {
        recv.write_all(&raw_bytes[..split])
            .await
            .map_err(|e| StorageIOError::write_snapshot(Some(meta.signature()), &e))?;
    }
    recv.write_all(&raw_bytes[split..])
        .await
        .map_err(|e| StorageIOError::write_snapshot(Some(meta.signature()), &e))?;
    recv.shutdown()
        .await
        .map_err(|e| StorageIOError::write_snapshot(Some(meta.signature()), &e))?;
    sm.install_snapshot(meta, recv).await
}

async fn wal_replay_digest(entries: &[Entry<HomeKvRaftConfig>]) -> String {
    let mut sm = HomeKvStateMachine::default();
    sm.apply(entries.to_vec())
        .await
        .expect("clean WAL baseline replay");
    fmt_digest(sm.state_digest().await)
}

fn build_corrupt_v2_cases(
    membership: &StoredMembership<RaftNodeId, RaftNode>,
) -> Vec<(SnapshotMeta<RaftNodeId, RaftNode>, Vec<u8>)> {
    let future_log = log_id(10);
    let future_meta = SnapshotMeta {
        last_log_id: Some(future_log),
        last_membership: membership.clone(),
        snapshot_id: "m3-1-10".to_string(),
    };
    let empty_meta = SnapshotMeta {
        last_log_id: None,
        last_membership: membership.clone(),
        snapshot_id: "m3-empty".to_string(),
    };

    let mut cases = Vec::new();

    // 1. EntryRecord with version == 0.
    {
        let mut sd = ShardData::from_v1_bytes_map(BTreeMap::from([(b("k"), b("v"))]));
        sd.entries.get_mut(b("k").as_slice()).unwrap().version = 0;
        cases.push((
            future_meta.clone(),
            encode_hkvsnap1(&WireSnapshotImageV2 {
                format_version: 2,
                shard_id: 0,
                last_applied: Some(future_log),
                membership: membership.clone(),
                data: sd,
            }),
        ));
    }

    // 2. Empty Hash container retained in entries.
    {
        let mut sd = ShardData::new();
        sd.entries.insert(
            b("empty-h"),
            EntryRecord {
                value: DataValue::Hash(BTreeMap::new()),
                version: 1,
                expires_at_ms: None,
            },
        );
        sd.logical_bytes = b("empty-h").len() as u64;
        cases.push((
            future_meta.clone(),
            encode_hkvsnap1(&WireSnapshotImageV2 {
                format_version: 2,
                shard_id: 0,
                last_applied: Some(future_log),
                membership: membership.clone(),
                data: sd,
            }),
        ));
    }

    // 3. logical_bytes mismatch.
    {
        let mut sd = ShardData::from_v1_bytes_map(BTreeMap::from([(b("k"), b("v"))]));
        sd.logical_bytes += 5;
        cases.push((
            future_meta.clone(),
            encode_hkvsnap1(&WireSnapshotImageV2 {
                format_version: 2,
                shard_id: 0,
                last_applied: Some(future_log),
                membership: membership.clone(),
                data: sd,
            }),
        ));
    }

    // 4 & 5. Uncanonical -0.0 score & desynced SortedSet dual index.
    {
        let mut sd_zero = ShardData::new();
        sd_zero
            .apply_command(
                10,
                None,
                DataCommand::ZAdd {
                    key: b("zk"),
                    options: ZAddOptions::default(),
                    items: vec![(TotalF64::new(0.0).unwrap(), b("m0"))],
                },
            )
            .unwrap();
        let mut sd_other = ShardData::new();
        sd_other
            .apply_command(
                10,
                None,
                DataCommand::ZAdd {
                    key: b("zk"),
                    options: ZAddOptions::default(),
                    items: vec![(TotalF64::new(42.5).unwrap(), b("m0"))],
                },
            )
            .unwrap();
        let payload_zero = bincode::serialize(&WireSnapshotImageV2 {
            format_version: 2,
            shard_id: 0,
            last_applied: Some(future_log),
            membership: membership.clone(),
            data: sd_zero,
        })
        .unwrap();
        let payload_other = bincode::serialize(&WireSnapshotImageV2 {
            format_version: 2,
            shard_id: 0,
            last_applied: Some(future_log),
            membership: membership.clone(),
            data: sd_other,
        })
        .unwrap();
        let score_positions: Vec<usize> = (0..=payload_zero.len() - 8)
            .filter(|&i| {
                payload_zero[i..i + 8] == 0.0_f64.to_le_bytes()
                    && payload_other[i..i + 8] == 42.5_f64.to_le_bytes()
            })
            .collect();
        assert_eq!(
            score_positions.len(),
            2,
            "expected scores and by_score slots"
        );

        let mut neg_zero_payload = payload_zero;
        for &pos in &score_positions {
            neg_zero_payload[pos..pos + 8].copy_from_slice(&(-0.0_f64).to_le_bytes());
        }
        cases.push((
            future_meta.clone(),
            encode_hkvsnap1_payload(&neg_zero_payload),
        ));

        let mut desync_payload = payload_other;
        let second_pos = score_positions[1];
        desync_payload[second_pos..second_pos + 8].copy_from_slice(&99.5_f64.to_le_bytes());
        cases.push((
            future_meta.clone(),
            encode_hkvsnap1_payload(&desync_payload),
        ));
    }

    // 6. Zero capacity in DataModelLimits.
    {
        let mut sd = ShardData::new();
        sd.limits.max_key_bytes = 0;
        cases.push((
            future_meta,
            encode_hkvsnap1(&WireSnapshotImageV2 {
                format_version: 2,
                shard_id: 0,
                last_applied: Some(future_log),
                membership: membership.clone(),
                data: sd,
            }),
        ));
    }

    // 7. Empty last_applied with nonzero logical_clock_ms.
    {
        let mut sd = ShardData::new();
        sd.logical_clock_ms = 999;
        cases.push((
            empty_meta,
            encode_hkvsnap1(&WireSnapshotImageV2 {
                format_version: 2,
                shard_id: 0,
                last_applied: None,
                membership: membership.clone(),
                data: sd,
            }),
        ));
    }

    cases
}

struct ScenarioRow {
    path: &'static str,
    scenario: &'static str,
    status: &'static str,
    initial_digest: String,
    leader_digest: String,
    follower_a_digest: String,
    follower_b_digest: String,
    recovery_digest: String,
    wal_parity_digest: String,
    leader_applied: u64,
    follower_a_applied: u64,
    follower_b_applied: u64,
    recovery_applied: u64,
    key_count: u64,
    logical_bytes: u64,
    expected_bytes: u64,
    structural_ok: bool,
    snapshot_version: u64,
    cas_final_version: u64,
    wrong_type_rejected: bool,
    pre_wt_digest: String,
    pre_wt_version: u64,
    post_wt_version: u64,
    pre_wt_bytes: u64,
    v1_upgraded_version: u64,
    v1_upgraded_expires_none: bool,
    v1_upgraded_clock_ms: u64,
    v1_upgraded_structural_ok: bool,
    corrupt_rejected: bool,
    prior_digest: String,
    after_corrupt_digest: String,
    prior_applied: u64,
    after_corrupt_applied: u64,
    expired_count: u64,
    kept_key_live: bool,
    logical_clock_ms: u64,
}

impl ScenarioRow {
    fn to_edn(&self) -> String {
        format!(
            "{{:path {} :scenario {} :status {} :initial-digest {} :leader-digest {} :follower-a-digest {} :follower-b-digest {} :recovery-digest {} :wal-parity-digest {} :leader-applied {} :follower-a-applied {} :follower-b-applied {} :recovery-applied {} :key-count {} :logical-bytes {} :expected-bytes {} :structural-ok {} :snapshot-version {} :cas-final-version {} :wrong-type-rejected {} :pre-wt-digest {} :pre-wt-version {} :post-wt-version {} :pre-wt-bytes {} :v1-upgraded-version {} :v1-upgraded-expires-none {} :v1-upgraded-clock-ms {} :v1-upgraded-structural-ok {} :corrupt-rejected {} :prior-digest {} :after-corrupt-digest {} :prior-applied {} :after-corrupt-applied {} :expired-count {} :kept-key-live {} :logical-clock-ms {}}}",
            edn_str(self.path),
            edn_str(self.scenario),
            edn_str(self.status),
            edn_str(&self.initial_digest),
            edn_str(&self.leader_digest),
            edn_str(&self.follower_a_digest),
            edn_str(&self.follower_b_digest),
            edn_str(&self.recovery_digest),
            edn_str(&self.wal_parity_digest),
            self.leader_applied,
            self.follower_a_applied,
            self.follower_b_applied,
            self.recovery_applied,
            self.key_count,
            self.logical_bytes,
            self.expected_bytes,
            self.structural_ok,
            self.snapshot_version,
            self.cas_final_version,
            self.wrong_type_rejected,
            edn_str(&self.pre_wt_digest),
            self.pre_wt_version,
            self.post_wt_version,
            self.pre_wt_bytes,
            self.v1_upgraded_version,
            self.v1_upgraded_expires_none,
            self.v1_upgraded_clock_ms,
            self.v1_upgraded_structural_ok,
            self.corrupt_rejected,
            edn_str(&self.prior_digest),
            edn_str(&self.after_corrupt_digest),
            self.prior_applied,
            self.after_corrupt_applied,
            self.expired_count,
            self.kept_key_live,
            self.logical_clock_ms,
        )
    }
}

fn scenario_entries(scenario: &str) -> (Vec<Entry<HomeKvRaftConfig>>, usize) {
    match scenario {
        "rich-types" => (
            vec![
                membership_entry(1),
                data_entry(
                    2,
                    101,
                    set_always(b"k-bytes".as_slice(), b"hello".as_slice(), TtlSpec::Clear),
                ),
                data_entry(
                    3,
                    102,
                    DataCommand::IncrBy {
                        key: b("k-int"),
                        delta: 15,
                    },
                ),
                data_entry(
                    4,
                    103,
                    DataCommand::HSet {
                        key: b("k-hash"),
                        entries: vec![(b("f1"), b("v1")), (b("f2"), b("v2"))],
                    },
                ),
                data_entry(
                    5,
                    104,
                    DataCommand::RPush {
                        key: b("k-list"),
                        values: vec![b("a"), b("b")],
                    },
                ),
                data_entry(
                    6,
                    105,
                    DataCommand::SAdd {
                        key: b("k-set"),
                        members: vec![b("s1"), b("s2")],
                    },
                ),
                data_entry(
                    7,
                    106,
                    DataCommand::ZAdd {
                        key: b("k-zset"),
                        options: ZAddOptions::default(),
                        items: vec![
                            (TotalF64::new(10.0).unwrap(), b("z1")),
                            (TotalF64::new(20.5).unwrap(), b("z2")),
                        ],
                    },
                ),
                data_entry(
                    8,
                    107,
                    DataCommand::Append {
                        key: b("k-bytes"),
                        suffix: b("-v2"),
                    },
                ),
                data_entry(
                    9,
                    108,
                    DataCommand::ZIncrBy {
                        key: b("k-zset"),
                        delta: 5.0,
                        member: b("z1"),
                    },
                ),
            ],
            5,
        ),
        "cas-version" => (
            vec![
                membership_entry(1),
                data_entry(
                    2,
                    201,
                    DataCommand::Set {
                        key: b("cas-k"),
                        value: b("v1"),
                        condition: SetCondition::IfAbsent,
                        ttl: TtlSpec::Clear,
                        return_prev: false,
                    },
                ),
                data_entry(
                    3,
                    202,
                    DataCommand::Set {
                        key: b("cas-k"),
                        value: b("bad"),
                        condition: SetCondition::IfAbsent,
                        ttl: TtlSpec::Clear,
                        return_prev: true,
                    },
                ),
                data_entry(
                    4,
                    203,
                    DataCommand::Set {
                        key: b("cas-k"),
                        value: b("v2"),
                        condition: SetCondition::IfVersion(1),
                        ttl: TtlSpec::Clear,
                        return_prev: true,
                    },
                ),
                data_entry(
                    5,
                    204,
                    DataCommand::Set {
                        key: b("cas-k"),
                        value: b("bad"),
                        condition: SetCondition::IfVersion(1),
                        ttl: TtlSpec::Clear,
                        return_prev: false,
                    },
                ),
                data_entry(
                    6,
                    205,
                    DataCommand::Set {
                        key: b("cas-k"),
                        value: b("v3"),
                        condition: SetCondition::IfVersion(2),
                        ttl: TtlSpec::Clear,
                        return_prev: true,
                    },
                ),
                data_entry(
                    7,
                    206,
                    DataCommand::Del {
                        key: b("cas-k"),
                        condition: DeleteCondition::IfVersion(99),
                        return_prev: true,
                    },
                ),
            ],
            4,
        ),
        "wrong-type-isolation" => (
            vec![
                membership_entry(1),
                data_entry(
                    2,
                    300,
                    set_always(
                        b"wt-bytes".as_slice(),
                        b"not-an-int".as_slice(),
                        TtlSpec::Clear,
                    ),
                ),
                data_entry(
                    3,
                    310,
                    DataCommand::HSet {
                        key: b("wt-hash"),
                        entries: vec![(b("f"), b("v"))],
                    },
                ),
                data_entry(
                    4,
                    320,
                    DataCommand::SAdd {
                        key: b("wt-set"),
                        members: vec![b("m")],
                    },
                ),
                data_entry(5, 320, DataCommand::Incr { key: b("wt-bytes") }),
                data_entry(
                    6,
                    320,
                    DataCommand::ZAdd {
                        key: b("wt-hash"),
                        options: ZAddOptions::default(),
                        items: vec![(TotalF64::new(1.0).unwrap(), b("m"))],
                    },
                ),
                data_entry(
                    7,
                    320,
                    DataCommand::HSet {
                        key: b("wt-set"),
                        entries: vec![(b("f"), b("v"))],
                    },
                ),
            ],
            3,
        ),
        "v1-snapshot-upgrade" => (
            vec![
                membership_entry(1),
                normal_entry(
                    2,
                    RaftCommand::Set {
                        key: b("alpha"),
                        value: b("41"),
                    },
                ),
                normal_entry(
                    3,
                    RaftCommand::Set {
                        key: b("beta"),
                        value: b("two"),
                    },
                ),
                data_entry(4, 500, DataCommand::Incr { key: b("alpha") }),
                data_entry(
                    5,
                    600,
                    DataCommand::HSet {
                        key: b("gamma"),
                        entries: vec![(b("f1"), b("v1"))],
                    },
                ),
            ],
            4,
        ),
        "corrupt-v2-reject" => (
            vec![
                membership_entry(1),
                data_entry(
                    2,
                    100,
                    set_always(b("keep").as_slice(), b"safe".as_slice(), TtlSpec::Clear),
                ),
                data_entry(
                    3,
                    110,
                    DataCommand::ZAdd {
                        key: b("zk"),
                        options: ZAddOptions::default(),
                        items: vec![
                            (TotalF64::new(0.0).unwrap(), b("m0")),
                            (TotalF64::new(42.5).unwrap(), b("m1")),
                        ],
                    },
                ),
                data_entry(
                    4,
                    120,
                    DataCommand::HSet {
                        key: b("hk"),
                        entries: vec![(b("f1"), b("v1"))],
                    },
                ),
                data_entry(
                    5,
                    130,
                    DataCommand::IncrBy {
                        key: b("cnt"),
                        delta: 7,
                    },
                ),
            ],
            3,
        ),
        "expire-batch-parity" => (
            vec![
                membership_entry(1),
                data_entry(
                    2,
                    1_000,
                    set_always(b"ttl-exp", b"ephemeral", TtlSpec::RelativeMs(500)),
                ),
                data_entry(
                    3,
                    1_000,
                    set_always(b"ttl-keep", b"kept", TtlSpec::RelativeMs(500)),
                ),
                data_entry(
                    4,
                    1_200,
                    DataCommand::PExpire {
                        key: b("ttl-keep"),
                        milliseconds: 2_000,
                    },
                ),
                data_entry(
                    5,
                    1_400,
                    set_always(b"ttl-other", b"bye", TtlSpec::RelativeMs(50)),
                ),
                data_entry(6, 1_400, set_always(b"ttl-stay", b"stay", TtlSpec::Clear)),
                normal_entry(
                    7,
                    RaftCommand::ExpireBatch {
                        as_of_ts_ms: 1_500,
                        keys: vec![b("ttl-exp"), b("ttl-other"), b("ttl-keep"), b("absent")],
                    },
                ),
            ],
            4,
        ),
        other => panic!("unexpected scenario {other}"),
    }
}

async fn run_cell(path: &'static str, scenario: &'static str) -> ScenarioRow {
    let dir = ProbeDir::new(&format!("{path}-{scenario}"));
    let (entries, mid_count) = scenario_entries(scenario);
    let wal_parity_digest = wal_replay_digest(&entries).await;

    let leader_snap_path = dir.path.join("leader.snapshot");
    let fa_snap_path = dir.path.join("follower-a.snapshot");
    let fb_snap_path = dir.path.join("follower-b.snapshot");
    let rec_snap_path = dir.path.join("recovery.snapshot");

    let leader_wal_dir = dir.path.join("leader.wal");
    let fa_wal_dir = dir.path.join("follower-a.wal");
    let fb_wal_dir = dir.path.join("follower-b.wal");
    let rec_wal_dir = dir.path.join("recovery.wal");

    let mut leader = HomeKvStateMachine::open(&leader_snap_path).expect("open leader");
    let mut follower_a = HomeKvStateMachine::open(&fa_snap_path).expect("open follower-a");
    let mut follower_b = HomeKvStateMachine::open(&fb_snap_path).expect("open follower-b");
    let mut recovery = HomeKvStateMachine::open(&rec_snap_path).expect("open recovery");

    let initial_digest = fmt_digest(leader.state_digest().await);

    let mut snapshot_version: u64 = 0;
    let mut wrong_type_rejected = false;
    let mut pre_wt_digest = "none".to_string();
    let mut pre_wt_version: u64 = 0;
    let mut post_wt_version: u64 = 0;
    let mut pre_wt_bytes: u64 = 0;

    let mut v1_upgraded_version: u64 = 0;
    let mut v1_upgraded_expires_none = false;
    let mut v1_upgraded_clock_ms: u64 = 0;
    let mut v1_upgraded_structural_ok = false;

    let mut corrupt_rejected = false;
    let mut prior_digest = "none".to_string();
    let mut after_corrupt_digest = "none".to_string();
    let mut prior_applied: u64 = 0;
    let mut after_corrupt_applied: u64 = 0;

    let mut expired_count: u64 = 0;
    let mut kept_key_live = false;

    if scenario == "v1-snapshot-upgrade" {
        let membership = stored_voters_membership(1);
        let v1_image = WireSnapshotImageV1 {
            format_version: 1,
            shard_id: 0,
            last_applied: Some(log_id(3)),
            membership: membership.clone(),
            data: BTreeMap::from([(b("alpha"), b("41")), (b("beta"), b("two"))]),
        };
        let v1_bytes = encode_hkvsnap1(&v1_image);
        let v1_meta = SnapshotMeta {
            last_log_id: Some(log_id(3)),
            last_membership: membership,
            snapshot_id: "m3-1-3".to_string(),
        };

        fs::write(&leader_snap_path, &v1_bytes).expect("write legacy v1 snapshot");
        leader = HomeKvStateMachine::open(&leader_snap_path).expect("open upgraded v1 leader");
        stream_install_snapshot(&mut follower_a, &v1_meta, &v1_bytes)
            .await
            .expect("install v1 snapshot on follower-a");
        stream_install_snapshot(&mut follower_b, &v1_meta, &v1_bytes)
            .await
            .expect("install v1 snapshot on follower-b");

        let views = [
            leader.view_v2().await,
            follower_a.view_v2().await,
            follower_b.view_v2().await,
        ];
        v1_upgraded_version = views
            .iter()
            .flat_map(|v| v.data.entries.values().map(|r| r.version))
            .find(|&ver| ver != 1)
            .unwrap_or(1);
        v1_upgraded_expires_none = views
            .iter()
            .all(|v| v.data.entries.values().all(|r| r.expires_at_ms.is_none()));
        v1_upgraded_clock_ms = views
            .iter()
            .map(|v| v.data.logical_clock_ms)
            .max()
            .unwrap_or(0);
        v1_upgraded_structural_ok = views.iter().all(|v| v.data.validate_structural().is_ok());

        persist_wal(&leader_wal_dir, &entries).await;
        persist_wal(&fa_wal_dir, &entries).await;
        persist_wal(&fb_wal_dir, &entries).await;
        persist_wal(&rec_wal_dir, &entries).await;

        if path == "wal-replay" {
            let tail_l = read_wal_from(&leader_wal_dir, 4).await;
            let tail_a = read_wal_from(&fa_wal_dir, 4).await;
            let tail_b = read_wal_from(&fb_wal_dir, 4).await;
            let full_rec = read_wal_from(&rec_wal_dir, 1).await;

            leader.apply(tail_l).await.expect("leader apply v1 tail");
            follower_a
                .apply(tail_a)
                .await
                .expect("follower-a apply v1 tail");
            follower_b
                .apply(tail_b)
                .await
                .expect("follower-b apply v1 tail");
            recovery
                .apply(full_rec)
                .await
                .expect("recovery replay full WAL");
        } else {
            let mid_entry = read_wal_from(&leader_wal_dir, 4)
                .await
                .into_iter()
                .take(1)
                .collect::<Vec<_>>();
            leader
                .apply(mid_entry)
                .await
                .expect("leader apply pre-snapshot entry 4");
            let mid_snap = leader
                .get_snapshot_builder()
                .await
                .build_snapshot()
                .await
                .expect("build upgraded Snapshot v2 at index 4");
            let mid_meta = mid_snap.meta;
            let mid_bytes = mid_snap.snapshot.into_inner();
            snapshot_version = u64::from(peek_snapshot_version(&mid_bytes));

            let tail_l = read_wal_from(&leader_wal_dir, 5).await;
            leader.apply(tail_l).await.expect("leader apply tail 5");

            stream_install_snapshot(&mut follower_a, &mid_meta, &mid_bytes)
                .await
                .expect("follower-a install Snapshot v2");
            stream_install_snapshot(&mut follower_b, &mid_meta, &mid_bytes)
                .await
                .expect("follower-b install Snapshot v2");
            stream_install_snapshot(&mut recovery, &mid_meta, &mid_bytes)
                .await
                .expect("recovery install Snapshot v2");
            drop(recovery);
            recovery =
                HomeKvStateMachine::open(&rec_snap_path).expect("reopen recovery Snapshot v2");

            let tail_a = read_wal_from(&fa_wal_dir, 5).await;
            let tail_b = read_wal_from(&fb_wal_dir, 5).await;
            let tail_r = read_wal_from(&rec_wal_dir, 5).await;
            follower_a.apply(tail_a).await.expect("follower-a tail 5");
            follower_b.apply(tail_b).await.expect("follower-b tail 5");
            recovery.apply(tail_r).await.expect("recovery tail 5");
        }
    } else if scenario == "wrong-type-isolation" {
        persist_wal(&leader_wal_dir, &entries).await;
        persist_wal(&fa_wal_dir, &entries).await;
        persist_wal(&fb_wal_dir, &entries).await;
        persist_wal(&rec_wal_dir, &entries).await;

        let setup_end = 4_usize;
        if path == "wal-replay" {
            let setup_l = entries[..setup_end].to_vec();
            let setup_a = read_wal_from(&fa_wal_dir, 1).await[..setup_end].to_vec();
            let setup_b = read_wal_from(&fb_wal_dir, 1).await[..setup_end].to_vec();
            let setup_r = read_wal_from(&rec_wal_dir, 1).await[..setup_end].to_vec();

            leader.apply(setup_l).await.expect("leader setup");
            follower_a.apply(setup_a).await.expect("follower-a setup");
            follower_b.apply(setup_b).await.expect("follower-b setup");
            recovery.apply(setup_r).await.expect("recovery setup");
        } else {
            leader
                .apply(entries[..mid_count].to_vec())
                .await
                .expect("leader prefix");
            let mid_snap = leader
                .get_snapshot_builder()
                .await
                .build_snapshot()
                .await
                .expect("mid Snapshot v2");
            let mid_meta = mid_snap.meta;
            let mid_bytes = mid_snap.snapshot.into_inner();
            snapshot_version = u64::from(peek_snapshot_version(&mid_bytes));

            leader
                .apply(entries[mid_count..setup_end].to_vec())
                .await
                .expect("leader setup tail");

            stream_install_snapshot(&mut follower_a, &mid_meta, &mid_bytes)
                .await
                .expect("follower-a mid snap");
            stream_install_snapshot(&mut follower_b, &mid_meta, &mid_bytes)
                .await
                .expect("follower-b mid snap");
            stream_install_snapshot(&mut recovery, &mid_meta, &mid_bytes)
                .await
                .expect("recovery mid snap");
            drop(recovery);
            recovery = HomeKvStateMachine::open(&rec_snap_path).expect("reopen recovery snap");

            let mid_idx = mid_count as u64;
            let tail_setup_a =
                read_wal_from(&fa_wal_dir, mid_idx + 1).await[..(setup_end - mid_count)].to_vec();
            let tail_setup_b =
                read_wal_from(&fb_wal_dir, mid_idx + 1).await[..(setup_end - mid_count)].to_vec();
            let tail_setup_r =
                read_wal_from(&rec_wal_dir, mid_idx + 1).await[..(setup_end - mid_count)].to_vec();
            follower_a
                .apply(tail_setup_a)
                .await
                .expect("follower-a setup tail");
            follower_b
                .apply(tail_setup_b)
                .await
                .expect("follower-b setup tail");
            recovery
                .apply(tail_setup_r)
                .await
                .expect("recovery setup tail");
        }

        let pre_views = [
            leader.view_v2().await,
            follower_a.view_v2().await,
            follower_b.view_v2().await,
            recovery.view_v2().await,
        ];
        pre_wt_digest = fmt_digest(pre_views[0].data.state_digest());
        pre_wt_bytes = pre_views[0].data.logical_bytes;
        pre_wt_version = pre_views
            .iter()
            .flat_map(|v| v.data.entries.values().map(|r| r.version))
            .find(|&ver| ver != 1)
            .unwrap_or(1);

        let wt_tail_l = read_wal_from(&leader_wal_dir, (setup_end + 1) as u64).await;
        let wt_tail_a = read_wal_from(&fa_wal_dir, (setup_end + 1) as u64).await;
        let wt_tail_b = read_wal_from(&fb_wal_dir, (setup_end + 1) as u64).await;
        let wt_tail_r = read_wal_from(&rec_wal_dir, (setup_end + 1) as u64).await;

        let res_l = leader.apply(wt_tail_l).await.expect("leader wt apply");
        let res_a = follower_a
            .apply(wt_tail_a)
            .await
            .expect("follower-a wt apply");
        let res_b = follower_b
            .apply(wt_tail_b)
            .await
            .expect("follower-b wt apply");
        let res_r = recovery.apply(wt_tail_r).await.expect("recovery wt apply");

        let expected_wt = vec![
            RaftResponse::Data(Err(DataError::WrongType)),
            RaftResponse::Data(Err(DataError::WrongType)),
            RaftResponse::Data(Err(DataError::WrongType)),
        ];
        wrong_type_rejected = res_l == expected_wt
            && res_a == expected_wt
            && res_b == expected_wt
            && res_r == expected_wt;

        let post_views = [
            leader.view_v2().await,
            follower_a.view_v2().await,
            follower_b.view_v2().await,
            recovery.view_v2().await,
        ];
        post_wt_version = post_views
            .iter()
            .flat_map(|v| v.data.entries.values().map(|r| r.version))
            .find(|&ver| ver != pre_wt_version)
            .unwrap_or(pre_wt_version);
    } else {
        // Standard WAL replay vs Snapshot v2 + tail execution for:
        // rich-types, cas-version, corrupt-v2-reject, expire-batch-parity
        persist_wal(&leader_wal_dir, &entries).await;
        persist_wal(&fa_wal_dir, &entries).await;
        persist_wal(&fb_wal_dir, &entries).await;
        persist_wal(&rec_wal_dir, &entries).await;

        if path == "wal-replay" {
            let wal_l = read_wal_from(&leader_wal_dir, 1).await;
            let wal_a = read_wal_from(&fa_wal_dir, 1).await;
            let wal_b = read_wal_from(&fb_wal_dir, 1).await;
            let wal_r = read_wal_from(&rec_wal_dir, 1).await;

            if scenario == "expire-batch-parity" {
                let prefix_len = entries.len() - 1;
                leader
                    .apply(wal_l[..prefix_len].to_vec())
                    .await
                    .expect("leader expire prefix");
                follower_a
                    .apply(wal_a[..prefix_len].to_vec())
                    .await
                    .expect("follower-a expire prefix");
                follower_b
                    .apply(wal_b[..prefix_len].to_vec())
                    .await
                    .expect("follower-b expire prefix");
                recovery
                    .apply(wal_r[..prefix_len].to_vec())
                    .await
                    .expect("recovery expire prefix");

                let mut rng = SeededRng::new(0x5EED_0008);
                let swept: BTreeSet<Vec<u8>> = ExpirySweeper::collect_expired(
                    &leader.view_v2().await.data,
                    1_500,
                    16,
                    &mut rng,
                )
                .into_iter()
                .collect();
                assert_eq!(swept, BTreeSet::from([b("ttl-exp"), b("ttl-other")]));

                let r_l = leader
                    .apply(wal_l[prefix_len..].to_vec())
                    .await
                    .expect("leader expire tail");
                let r_a = follower_a
                    .apply(wal_a[prefix_len..].to_vec())
                    .await
                    .expect("follower-a expire tail");
                let r_b = follower_b
                    .apply(wal_b[prefix_len..].to_vec())
                    .await
                    .expect("follower-b expire tail");
                let r_r = recovery
                    .apply(wal_r[prefix_len..].to_vec())
                    .await
                    .expect("recovery expire tail");

                if r_l == r_a && r_l == r_b && r_l == r_r {
                    if let [RaftResponse::Expired { count }] = r_l.as_slice() {
                        expired_count = *count;
                    }
                }
            } else {
                leader.apply(wal_l).await.expect("leader WAL replay");
                follower_a
                    .apply(wal_a)
                    .await
                    .expect("follower-a WAL replay");
                follower_b
                    .apply(wal_b)
                    .await
                    .expect("follower-b WAL replay");
                recovery.apply(wal_r).await.expect("recovery WAL replay");
            }
        } else {
            leader
                .apply(entries[..mid_count].to_vec())
                .await
                .expect("leader prefix apply");
            let mid_snap = leader
                .get_snapshot_builder()
                .await
                .build_snapshot()
                .await
                .expect("leader build mid Snapshot v2");
            let mid_meta = mid_snap.meta;
            let mid_bytes = mid_snap.snapshot.into_inner();
            snapshot_version = u64::from(peek_snapshot_version(&mid_bytes));

            stream_install_snapshot(&mut follower_a, &mid_meta, &mid_bytes)
                .await
                .expect("follower-a install mid Snapshot v2");
            stream_install_snapshot(&mut follower_b, &mid_meta, &mid_bytes)
                .await
                .expect("follower-b install mid Snapshot v2");
            stream_install_snapshot(&mut recovery, &mid_meta, &mid_bytes)
                .await
                .expect("recovery install mid Snapshot v2");
            drop(recovery);
            recovery =
                HomeKvStateMachine::open(&rec_snap_path).expect("reopen recovery Snapshot v2");

            let start_idx = (mid_count + 1) as u64;
            let tail_l = read_wal_from(&leader_wal_dir, start_idx).await;
            let tail_a = read_wal_from(&fa_wal_dir, start_idx).await;
            let tail_b = read_wal_from(&fb_wal_dir, start_idx).await;
            let tail_r = read_wal_from(&rec_wal_dir, start_idx).await;

            if scenario == "expire-batch-parity" {
                let prefix_len = tail_l.len() - 1;
                leader
                    .apply(tail_l[..prefix_len].to_vec())
                    .await
                    .expect("leader expire tail prefix");
                follower_a
                    .apply(tail_a[..prefix_len].to_vec())
                    .await
                    .expect("follower-a expire tail prefix");
                follower_b
                    .apply(tail_b[..prefix_len].to_vec())
                    .await
                    .expect("follower-b expire tail prefix");
                recovery
                    .apply(tail_r[..prefix_len].to_vec())
                    .await
                    .expect("recovery expire tail prefix");

                let mut rng = SeededRng::new(0x5EED_0008);
                let swept: BTreeSet<Vec<u8>> = ExpirySweeper::collect_expired(
                    &leader.view_v2().await.data,
                    1_500,
                    16,
                    &mut rng,
                )
                .into_iter()
                .collect();
                assert_eq!(swept, BTreeSet::from([b("ttl-exp"), b("ttl-other")]));

                let r_l = leader
                    .apply(tail_l[prefix_len..].to_vec())
                    .await
                    .expect("leader expire tail");
                let r_a = follower_a
                    .apply(tail_a[prefix_len..].to_vec())
                    .await
                    .expect("follower-a expire tail");
                let r_b = follower_b
                    .apply(tail_b[prefix_len..].to_vec())
                    .await
                    .expect("follower-b expire tail");
                let r_r = recovery
                    .apply(tail_r[prefix_len..].to_vec())
                    .await
                    .expect("recovery expire tail");

                if r_l == r_a && r_l == r_b && r_l == r_r {
                    if let [RaftResponse::Expired { count }] = r_l.as_slice() {
                        expired_count = *count;
                    }
                }
            } else {
                leader.apply(tail_l).await.expect("leader tail apply");
                follower_a
                    .apply(tail_a)
                    .await
                    .expect("follower-a tail apply");
                follower_b
                    .apply(tail_b)
                    .await
                    .expect("follower-b tail apply");
                recovery.apply(tail_r).await.expect("recovery tail apply");
            }
        }

        if scenario == "corrupt-v2-reject" {
            let snap_l = leader
                .get_snapshot_builder()
                .await
                .build_snapshot()
                .await
                .expect("leader build prior snap");
            let snap_a = follower_a
                .get_snapshot_builder()
                .await
                .build_snapshot()
                .await
                .expect("follower-a build prior snap");
            let snap_b = follower_b
                .get_snapshot_builder()
                .await
                .build_snapshot()
                .await
                .expect("follower-b build prior snap");
            assert_eq!(peek_snapshot_version(&snap_l.snapshot.into_inner()), 2);
            assert_eq!(peek_snapshot_version(&snap_a.snapshot.into_inner()), 2);
            assert_eq!(peek_snapshot_version(&snap_b.snapshot.into_inner()), 2);

            let prior_disk_l = fs::read(&leader_snap_path).expect("read leader prior disk");
            let prior_disk_a = fs::read(&fa_snap_path).expect("read follower-a prior disk");
            let prior_disk_b = fs::read(&fb_snap_path).expect("read follower-b prior disk");

            prior_digest = fmt_digest(leader.state_digest().await);
            prior_applied = applied_index(&mut leader).await;

            let corrupt_cases = build_corrupt_v2_cases(&stored_voters_membership(1));
            let mut all_rejected = true;
            for (idx, (bad_meta, bad_bytes)) in corrupt_cases.iter().enumerate() {
                let bad_path = dir.path.join(format!("corrupt-v2-{idx}.snapshot"));
                fs::write(&bad_path, bad_bytes).expect("write corrupt v2 snap");
                if HomeKvStateMachine::open(&bad_path).is_ok() {
                    all_rejected = false;
                }
                if stream_install_snapshot(&mut leader, bad_meta, bad_bytes)
                    .await
                    .is_ok()
                {
                    all_rejected = false;
                }
                if stream_install_snapshot(&mut follower_a, bad_meta, bad_bytes)
                    .await
                    .is_ok()
                {
                    all_rejected = false;
                }
                if stream_install_snapshot(&mut follower_b, bad_meta, bad_bytes)
                    .await
                    .is_ok()
                {
                    all_rejected = false;
                }
            }

            let disk_unchanged = fs::read(&leader_snap_path).ok().as_ref() == Some(&prior_disk_l)
                && fs::read(&fa_snap_path).ok().as_ref() == Some(&prior_disk_a)
                && fs::read(&fb_snap_path).ok().as_ref() == Some(&prior_disk_b);
            let meta_unchanged = leader
                .get_current_snapshot()
                .await
                .ok()
                .flatten()
                .map(|s| s.meta)
                == Some(snap_l.meta)
                && follower_a
                    .get_current_snapshot()
                    .await
                    .ok()
                    .flatten()
                    .map(|s| s.meta)
                    == Some(snap_a.meta)
                && follower_b
                    .get_current_snapshot()
                    .await
                    .ok()
                    .flatten()
                    .map(|s| s.meta)
                    == Some(snap_b.meta);

            corrupt_rejected = all_rejected && disk_unchanged && meta_unchanged;

            let dig_l = fmt_digest(leader.state_digest().await);
            let dig_a = fmt_digest(follower_a.state_digest().await);
            let dig_b = fmt_digest(follower_b.state_digest().await);
            after_corrupt_digest = if dig_l != prior_digest {
                dig_l
            } else if dig_a != prior_digest {
                dig_a
            } else if dig_b != prior_digest {
                dig_b
            } else {
                prior_digest.clone()
            };

            let app_l = applied_index(&mut leader).await;
            let app_a = applied_index(&mut follower_a).await;
            let app_b = applied_index(&mut follower_b).await;
            after_corrupt_applied = if app_l != prior_applied {
                app_l
            } else if app_a != prior_applied {
                app_a
            } else if app_b != prior_applied {
                app_b
            } else {
                prior_applied
            };
        }
    }

    let leader_view = leader.view_v2().await;
    let fa_view = follower_a.view_v2().await;
    let fb_view = follower_b.view_v2().await;
    let rec_view = recovery.view_v2().await;

    let leader_digest = fmt_digest(leader_view.data.state_digest());
    let follower_a_digest = fmt_digest(fa_view.data.state_digest());
    let follower_b_digest = fmt_digest(fb_view.data.state_digest());
    let recovery_digest = fmt_digest(rec_view.data.state_digest());

    let leader_applied = applied_index(&mut leader).await;
    let follower_a_applied = applied_index(&mut follower_a).await;
    let follower_b_applied = applied_index(&mut follower_b).await;
    let recovery_applied = applied_index(&mut recovery).await;

    let expected_bytes = independent_logical_bytes(&leader_view.data);
    let m_l = leader.data_metrics().await;
    let m_a = follower_a.data_metrics().await;
    let m_b = follower_b.data_metrics().await;
    let m_r = recovery.data_metrics().await;

    let logical_bytes = [
        leader_view.data.logical_bytes,
        fa_view.data.logical_bytes,
        fb_view.data.logical_bytes,
        rec_view.data.logical_bytes,
        m_l.logical_bytes,
        m_a.logical_bytes,
        m_b.logical_bytes,
        m_r.logical_bytes,
    ]
    .into_iter()
    .find(|&bytes| bytes != expected_bytes)
    .unwrap_or(expected_bytes);

    let leader_keys = leader_view.data.entries.len() as u64;
    let key_count = [
        fa_view.data.entries.len() as u64,
        fb_view.data.entries.len() as u64,
        rec_view.data.entries.len() as u64,
        m_l.keys_bytes
            + m_l.keys_int64
            + m_l.keys_hash
            + m_l.keys_list
            + m_l.keys_set
            + m_l.keys_zset,
        m_a.keys_bytes
            + m_a.keys_int64
            + m_a.keys_hash
            + m_a.keys_list
            + m_a.keys_set
            + m_a.keys_zset,
        m_b.keys_bytes
            + m_b.keys_int64
            + m_b.keys_hash
            + m_b.keys_list
            + m_b.keys_set
            + m_b.keys_zset,
        m_r.keys_bytes
            + m_r.keys_int64
            + m_r.keys_hash
            + m_r.keys_list
            + m_r.keys_set
            + m_r.keys_zset,
    ]
    .into_iter()
    .find(|&cnt| cnt != leader_keys)
    .unwrap_or(leader_keys);

    let structural_ok = leader_view.data.validate_structural().is_ok()
        && fa_view.data.validate_structural().is_ok()
        && fb_view.data.validate_structural().is_ok()
        && rec_view.data.validate_structural().is_ok();

    let cas_final_version = if scenario == "cas-version" {
        let ver_l = leader_view
            .data
            .entries
            .get(b("cas-k").as_slice())
            .map(|r| r.version)
            .unwrap_or(0);
        let ver_a = fa_view
            .data
            .entries
            .get(b("cas-k").as_slice())
            .map(|r| r.version)
            .unwrap_or(0);
        let ver_b = fb_view
            .data
            .entries
            .get(b("cas-k").as_slice())
            .map(|r| r.version)
            .unwrap_or(0);
        let ver_r = rec_view
            .data
            .entries
            .get(b("cas-k").as_slice())
            .map(|r| r.version)
            .unwrap_or(0);
        if ver_a != ver_l {
            ver_a
        } else if ver_b != ver_l {
            ver_b
        } else if ver_r != ver_l {
            ver_r
        } else {
            ver_l
        }
    } else {
        0
    };

    if scenario == "expire-batch-parity" {
        let sms = [&leader, &follower_a, &follower_b, &recovery];
        let mut all_ok = true;
        for sm in sms {
            if sm.get(b("ttl-exp").as_slice()).await.is_some()
                || sm.get(b("ttl-other").as_slice()).await.is_some()
                || sm.get(b("ttl-keep").as_slice()).await != Some(b("kept"))
                || sm.get(b("ttl-stay").as_slice()).await != Some(b("stay"))
            {
                all_ok = false;
            }
        }
        kept_key_live = all_ok;
    }

    let status = match scenario {
        "rich-types" => "converged",
        "cas-version" => "cas-converged",
        "wrong-type-isolation" => "wrong-type",
        "v1-snapshot-upgrade" => "upgraded",
        "corrupt-v2-reject" => "rejected",
        "expire-batch-parity" => "expired",
        other => panic!("unexpected scenario {other}"),
    };

    let logical_clock_ms = leader.logical_clock_ms().await;

    ScenarioRow {
        path,
        scenario,
        status,
        initial_digest,
        leader_digest,
        follower_a_digest,
        follower_b_digest,
        recovery_digest,
        wal_parity_digest,
        leader_applied,
        follower_a_applied,
        follower_b_applied,
        recovery_applied,
        key_count,
        logical_bytes,
        expected_bytes,
        structural_ok,
        snapshot_version,
        cas_final_version,
        wrong_type_rejected,
        pre_wt_digest,
        pre_wt_version,
        post_wt_version,
        pre_wt_bytes,
        v1_upgraded_version,
        v1_upgraded_expires_none,
        v1_upgraded_clock_ms,
        v1_upgraded_structural_ok,
        corrupt_rejected,
        prior_digest,
        after_corrupt_digest,
        prior_applied,
        after_corrupt_applied,
        expired_count,
        kept_key_live,
        logical_clock_ms,
    }
}

#[tokio::test]
async fn nomos_replicated_data_observations() {
    let out_dir = std::env::var("NOMOS_OUTPUT").expect("NOMOS_OUTPUT must be set");
    let paths = ["wal-replay", "snapshot-v2-tail"];
    let scenarios = [
        "rich-types",
        "cas-version",
        "wrong-type-isolation",
        "v1-snapshot-upgrade",
        "corrupt-v2-reject",
        "expire-batch-parity",
    ];

    let mut rows = Vec::with_capacity(paths.len() * scenarios.len());
    for path in paths {
        for scenario in scenarios {
            rows.push(run_cell(path, scenario).await.to_edn());
        }
    }

    let body = format!("[\n{}\n]\n", rows.join("\n"));
    fs::write(Path::new(&out_dir).join("replicated_data.edn"), body)
        .expect("write replicated_data.edn");
}
