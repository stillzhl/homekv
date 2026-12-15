mod support;

use std::collections::BTreeMap;
use std::fs;
use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use homekv::raft::{
    HomeKvRaftConfig, HomeKvSnapshotData, HomeKvStateMachine, RaftCommand, RaftNode,
    StateMachineView,
};
use homekv::raft_network::HomeKvRaftNetworkFactory;
use homekv::raft_storage::{HomeKvRaftLogStore, RaftWalConfig};
use homekv::raft_transport::{BootstrapNode, TestLinkController, ThreeNodeBootstrap};
use openraft::raft::Raft;
use openraft::storage::{RaftLogStorage, RaftLogStorageExt, RaftSnapshotBuilder, RaftStateMachine};
use openraft::{
    CommittedLeaderId, Config, Entry, EntryPayload, LogId, RaftLogReader, SnapshotPolicy,
    StoredMembership,
};
use serde_derive::Serialize;
use tokio::io::AsyncWriteExt;
use xxhash_rust::xxh3::xxh3_64;

fn unique_test_dir(tag: &str) -> PathBuf {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let path = std::env::temp_dir().join(format!(
        "homekv-m5-snap-{tag}-{}-{nonce}",
        std::process::id()
    ));
    fs::create_dir_all(&path).unwrap();
    path
}

struct TempDir(PathBuf);
impl TempDir {
    fn new(tag: &str) -> Self {
        Self(unique_test_dir(tag))
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn log_id(index: u64) -> LogId<u64> {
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

#[derive(Serialize)]
struct WireSnapshotImage {
    format_version: u16,
    shard_id: u64,
    last_applied: Option<LogId<u64>>,
    membership: StoredMembership<u64, RaftNode>,
    data: BTreeMap<Vec<u8>, Vec<u8>>,
}

fn encode_tampered_envelope(
    format_version: u16,
    shard_id: u64,
    last_applied: LogId<u64>,
) -> Vec<u8> {
    let image = WireSnapshotImage {
        format_version,
        shard_id,
        last_applied: Some(last_applied),
        membership: StoredMembership::default(),
        data: BTreeMap::from([(b"k".to_vec(), b"tampered".to_vec())]),
    };
    let payload = bincode::serialize(&image).unwrap();
    let mut bytes = Vec::with_capacity(24 + payload.len());
    bytes.extend_from_slice(b"HKVSNAP1");
    bytes.extend_from_slice(&(payload.len() as u64).to_le_bytes());
    bytes.extend_from_slice(&xxh3_64(&payload).to_le_bytes());
    bytes.extend_from_slice(&payload);
    bytes
}

#[tokio::test]
async fn generation_cross_check_and_reopen_preserve_exact_metadata_and_payload() {
    let dir = TempDir::new("gen-crosscheck");
    let path = dir.0.join("replica.snapshot");
    let mut sm = HomeKvStateMachine::open(&path).unwrap();

    sm.apply([
        set_entry(1, b"alpha", b"one"),
        set_entry(2, b"beta", b"two"),
    ])
    .await
    .unwrap();
    let snap = sm
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    let bytes = fs::read(&path).unwrap();

    // Outer envelope sanity: magic, length, XXH3 checksum, and stored bytes match.
    assert_eq!(&bytes[..8], b"HKVSNAP1");
    let declared_len = u64::from_le_bytes(bytes[8..16].try_into().unwrap()) as usize;
    let declared_crc = u64::from_le_bytes(bytes[16..24].try_into().unwrap());
    assert_eq!(bytes.len(), 24 + declared_len);
    assert_eq!(xxh3_64(&bytes[24..]), declared_crc);

    sm.verify_durable_snapshot(&snap.meta).unwrap();
    assert_eq!(snap.meta.last_log_id, Some(log_id(2)));
    assert_eq!(snap.snapshot.into_inner(), bytes);

    // An abandoned partial `.tmp` file must not override the durable snapshot.
    fs::write(path.with_extension("tmp"), b"HKVSNAP1\x01\x00").unwrap();
    let mut reopened = HomeKvStateMachine::open(&path).unwrap();
    let view = reopened.view().await;
    assert_eq!(view.last_applied, Some(log_id(2)));
    assert_eq!(view.data.get(b"alpha".as_slice()), Some(&b"one".to_vec()));
    assert_eq!(view.data.get(b"beta".as_slice()), Some(&b"two".to_vec()));
    let retained = reopened.get_current_snapshot().await.unwrap().unwrap();
    assert_eq!(retained.meta, snap.meta);
    assert_eq!(retained.snapshot.into_inner(), bytes);
}

#[tokio::test]
async fn install_rejects_wrong_version_and_wrong_shard_without_touching_live_state() {
    let dir = TempDir::new("wrong-version-shard");
    let path = dir.0.join("replica.snapshot");
    let mut target = HomeKvStateMachine::open(&path).unwrap();
    target.apply([set_entry(1, b"k", b"v1")]).await.unwrap();
    let prior = target
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    let disk_before = fs::read(&path).unwrap();
    target.apply([set_entry(2, b"live", b"v2")]).await.unwrap();
    let live_before = target.view().await;

    let incoming_id = log_id(5);
    let wrong_version = encode_tampered_envelope(99, 0, incoming_id);
    let wrong_shard = encode_tampered_envelope(1, 42, incoming_id);

    // Build matching SnapshotMeta using a legitimate snapshot at log_id(5).
    let mut src = HomeKvStateMachine::default();
    src.apply([set_entry(5, b"k", b"tampered")]).await.unwrap();
    let donor_meta = src
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap()
        .meta;

    assert!(target
        .install_snapshot(
            &donor_meta,
            Box::new(HomeKvSnapshotData::from(wrong_version))
        )
        .await
        .is_err());
    assert!(target
        .install_snapshot(&donor_meta, Box::new(HomeKvSnapshotData::from(wrong_shard)))
        .await
        .is_err());

    assert_eq!(target.view().await, live_before);
    let current = target.get_current_snapshot().await.unwrap().unwrap();
    assert_eq!(current.meta, prior.meta);
    assert_eq!(fs::read(&path).unwrap(), disk_before);
    assert_eq!(target.snapshot_metrics().install_failures, 2);
    assert_eq!(target.snapshot_metrics().installs_succeeded, 0);
}

#[tokio::test]
async fn purge_through_snapshot_requires_durable_snapshot_cover_before_advancing() {
    let dir = TempDir::new("purge-coord");
    let wal_dir = dir.0.join("wal-store");
    let snap_path = dir.0.join("sm.snapshot");
    let wal_cfg = RaftWalConfig {
        segment_max_bytes: 320,
        ..RaftWalConfig::default()
    };

    let mut store = HomeKvRaftLogStore::open_with_config(&wal_dir, wal_cfg).unwrap();
    let mut sm = HomeKvStateMachine::open(&snap_path).unwrap();

    for idx in 1..=20u64 {
        let entry = set_entry(idx, format!("k{idx:02}").as_bytes(), b"payload-value-0001");
        store.blocking_append([entry.clone()]).await.unwrap();
        if idx <= 10 {
            sm.apply([entry]).await.unwrap();
        }
    }
    store.save_committed(Some(log_id(10))).await.unwrap();

    // Without any snapshot, purge coordination refuses both committed and uncommitted targets.
    assert!(store
        .purge_through_snapshot(&mut sm, log_id(5))
        .await
        .is_err());
    assert!(store
        .purge_through_snapshot(&mut sm, log_id(15))
        .await
        .is_err());
    assert_eq!(
        store.get_log_state().await.unwrap().last_purged_log_id,
        None
    );

    // Build durable snapshot covering index 10.
    let snap = sm
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    assert_eq!(snap.meta.last_log_id, Some(log_id(10)));
    let valid_snap_bytes = fs::read(&snap_path).unwrap();

    // Targets past snapshot cover or with mismatched identity fail closed.
    assert!(store
        .purge_through_snapshot(&mut sm, log_id(11))
        .await
        .is_err());
    assert!(store
        .purge_through_snapshot(&mut sm, LogId::new(CommittedLeaderId::new(9, 1), 10))
        .await
        .is_err());

    // Corrupting the on-disk snapshot blocks coordinated purge before touching WAL metadata.
    let mut bad_bytes = valid_snap_bytes.clone();
    let last = bad_bytes.len() - 1;
    bad_bytes[last] ^= 0xff;
    fs::write(&snap_path, &bad_bytes).unwrap();
    assert!(store
        .purge_through_snapshot(&mut sm, log_id(10))
        .await
        .is_err());
    assert_eq!(
        store.get_log_state().await.unwrap().last_purged_log_id,
        None
    );

    // Missing durable snapshot on disk also blocks coordinated purge.
    fs::remove_file(&snap_path).unwrap();
    assert!(store
        .purge_through_snapshot(&mut sm, log_id(10))
        .await
        .is_err());
    assert_eq!(
        store.get_log_state().await.unwrap().last_purged_log_id,
        None
    );

    // Restoring durable snapshot lets coordinated purge proceed and survive reopen.
    fs::write(&snap_path, &valid_snap_bytes).unwrap();
    store
        .purge_through_snapshot(&mut sm, log_id(10))
        .await
        .unwrap();
    assert_eq!(
        store.get_log_state().await.unwrap().last_purged_log_id,
        Some(log_id(10))
    );
    drop(store);

    let mut reopened = HomeKvRaftLogStore::open_with_config(&wal_dir, wal_cfg).unwrap();
    let state = reopened.get_log_state().await.unwrap();
    assert_eq!(state.last_purged_log_id, Some(log_id(10)));
    assert_eq!(state.last_log_id, Some(log_id(20)));
    let retained: Vec<u64> = reopened
        .try_get_log_entries(..)
        .await
        .unwrap()
        .into_iter()
        .map(|e| e.log_id.index)
        .collect();
    assert_eq!(retained, (11..=20).collect::<Vec<u64>>());
}

#[tokio::test]
async fn truncation_never_crosses_committed_property_sweep() {
    let root = TempDir::new("truncate-committed-sweep");
    let wal_cfg = RaftWalConfig {
        segment_max_bytes: 300,
        ..RaftWalConfig::default()
    };

    for committed_idx in [1u64, 4, 8, 12, 16, 20] {
        let wal_dir = root.0.join(format!("case-{committed_idx}"));
        let mut store = HomeKvRaftLogStore::open_with_config(&wal_dir, wal_cfg).unwrap();
        for idx in 1..=20u64 {
            store
                .blocking_append([set_entry(idx, format!("k{idx}").as_bytes(), b"val-123456")])
                .await
                .unwrap();
        }
        store
            .save_committed(Some(log_id(committed_idx)))
            .await
            .unwrap();

        // Any truncation at or below committed_idx must be rejected with zero state mutation.
        for trunc_idx in 1..=committed_idx {
            assert!(
                store.truncate(log_id(trunc_idx)).await.is_err(),
                "truncate({trunc_idx}) crossed committed={committed_idx}"
            );
            assert_eq!(
                store.try_get_log_entries(..).await.unwrap().len(),
                20,
                "failed truncate mutated log length"
            );
        }

        // Truncating strictly above committed_idx succeeds hole-free across reopen.
        if committed_idx < 20 {
            let cut = committed_idx + 1;
            store.truncate(log_id(cut)).await.unwrap();
            drop(store);

            let mut reopened = HomeKvRaftLogStore::open_with_config(&wal_dir, wal_cfg).unwrap();
            let state = reopened.get_log_state().await.unwrap();
            assert_eq!(state.last_log_id, Some(log_id(committed_idx)));
            assert_eq!(
                reopened.read_committed().await.unwrap(),
                Some(log_id(committed_idx))
            );
            let kept: Vec<u64> = reopened
                .try_get_log_entries(..)
                .await
                .unwrap()
                .into_iter()
                .map(|e| e.log_id.index)
                .collect();
            assert_eq!(kept, (1..=committed_idx).collect::<Vec<u64>>());
        }
    }
}

fn cluster_bootstrap() -> ThreeNodeBootstrap {
    ThreeNodeBootstrap::new(
        "homekv-m5-snap-hardening",
        [
            BootstrapNode {
                id: 1,
                raft_endpoint: "127.0.0.1:19801".into(),
            },
            BootstrapNode {
                id: 2,
                raft_endpoint: "127.0.0.1:19802".into(),
            },
            BootstrapNode {
                id: 3,
                raft_endpoint: "127.0.0.1:19803".into(),
            },
        ],
    )
    .unwrap()
}

fn cluster_membership() -> BTreeMap<u64, RaftNode> {
    BTreeMap::from([
        (1, RaftNode::new("127.0.0.1:19801")),
        (2, RaftNode::new("127.0.0.1:19802")),
        (3, RaftNode::new("127.0.0.1:19803")),
    ])
}

fn cluster_config() -> Arc<Config> {
    Arc::new(
        Config {
            cluster_name: "homekv-m5-snap-hardening".into(),
            heartbeat_interval: 25,
            election_timeout_min: 120,
            election_timeout_max: 240,
            enable_elect: true,
            snapshot_policy: SnapshotPolicy::Never,
            max_in_snapshot_log_to_keep: 0,
            purge_batch_size: 1,
            ..Default::default()
        }
        .validate()
        .unwrap(),
    )
}

async fn bounded<T>(phase: &str, fut: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(10), fut)
        .await
        .unwrap_or_else(|_| panic!("{phase}: timed out"))
}

async fn wait_for_view(sm: &HomeKvStateMachine, expected: &StateMachineView, phase: &str) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let actual = sm.view().await;
        if actual.data == expected.data
            && actual.membership == expected.membership
            && actual.last_applied.map(|id| id.index) >= expected.last_applied.map(|id| id.index)
        {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{phase}: state mismatch expected={expected:?} actual={actual:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn real_cluster_snapshot_and_purge_coordination_recovers_exact_committed_state() {
    let root = TempDir::new("cluster-snap-purge");
    let links = TestLinkController::default();
    let cfg = cluster_config();
    let boot = cluster_bootstrap();

    let mut factories = BTreeMap::new();
    let mut stores = BTreeMap::new();
    let mut state_machines = BTreeMap::new();
    let mut nodes = BTreeMap::new();

    for id in 1..=3 {
        let factory = HomeKvRaftNetworkFactory::new(id, boot.clone(), 16, links.clone()).unwrap();
        let store = HomeKvRaftLogStore::open(root.0.join(format!("node-{id}.raft"))).unwrap();
        let sm = HomeKvStateMachine::open(root.0.join(format!("node-{id}.snapshot"))).unwrap();
        let raft = bounded(
            "start node",
            Raft::new(id, cfg.clone(), factory.clone(), store.clone(), sm.clone()),
        )
        .await
        .unwrap();
        factories.insert(id, factory);
        stores.insert(id, store);
        state_machines.insert(id, sm);
        nodes.insert(id, raft);
    }
    for factory in factories.values() {
        for (id, raft) in &nodes {
            factory
                .register_handler(*id, Arc::new(raft.clone()))
                .unwrap();
        }
    }

    bounded(
        "initialize cluster",
        nodes[&1].initialize(cluster_membership()),
    )
    .await
    .unwrap();
    let leader = support::authoritative_leader(&nodes, None).await;

    for idx in 1..=12u8 {
        bounded(
            "commit entry",
            nodes[&leader].client_write(RaftCommand::Set {
                key: vec![b'k', idx],
                value: vec![b'v', idx],
            }),
        )
        .await
        .unwrap();
    }

    let before_snap = state_machines[&leader].view().await;
    let snap_target_idx = before_snap.last_applied.unwrap().index;
    for sm in state_machines.values() {
        wait_for_view(sm, &before_snap, "pre-snapshot replication").await;
    }

    // Attempting log purge before any snapshot is built must NOT advance purged boundary.
    bounded(
        "pre-snapshot purge_log",
        nodes[&leader].trigger().purge_log(8),
    )
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(
        stores[&leader]
            .clone()
            .get_log_state()
            .await
            .unwrap()
            .last_purged_log_id,
        None
    );

    // Build durable snapshot on all voters and purge covered logs on leader.
    bounded(
        "trigger leader snapshot",
        nodes[&leader].trigger().snapshot(),
    )
    .await
    .unwrap();
    let mut leader_sm = state_machines[&leader].clone();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let snap_meta = loop {
        if let Some(snap) = leader_sm.get_current_snapshot().await.unwrap() {
            if snap.meta.last_log_id.map(|id| id.index) == Some(snap_target_idx) {
                break snap.meta;
            }
        }
        assert!(tokio::time::Instant::now() < deadline, "snapshot not built");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    leader_sm.verify_durable_snapshot(&snap_meta).unwrap();

    bounded(
        "purge through snapshot",
        nodes[&leader].trigger().purge_log(snap_target_idx),
    )
    .await
    .unwrap();
    let mut leader_store = stores[&leader].clone();
    let purge_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        if leader_store
            .get_log_state()
            .await
            .unwrap()
            .last_purged_log_id
            == snap_meta.last_log_id
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < purge_deadline,
            "leader failed to purge through snapshot index"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Restart leader from its persisted WAL + snapshot and verify exact committed state recovery.
    let restart_id = leader;
    nodes.remove(&restart_id).unwrap().shutdown().await.unwrap();
    let reopened_store =
        HomeKvRaftLogStore::open(root.0.join(format!("node-{restart_id}.raft"))).unwrap();
    let reopened_sm =
        HomeKvStateMachine::open(root.0.join(format!("node-{restart_id}.snapshot"))).unwrap();
    let reopened_view = reopened_sm.view().await;
    assert_eq!(reopened_view.last_applied, before_snap.last_applied);
    assert_eq!(reopened_view.data, before_snap.data);

    let restarted = bounded(
        "restart node",
        Raft::new(
            restart_id,
            cfg.clone(),
            factories[&restart_id].clone(),
            reopened_store,
            reopened_sm.clone(),
        ),
    )
    .await
    .unwrap();
    for factory in factories.values() {
        factory
            .register_handler(restart_id, Arc::new(restarted.clone()))
            .unwrap();
    }
    nodes.insert(restart_id, restarted);
    state_machines.insert(restart_id, reopened_sm);

    let active_leader = support::authoritative_leader(&nodes, None).await;
    bounded(
        "post-restart write",
        nodes[&active_leader].client_write(RaftCommand::Set {
            key: b"after-restart".to_vec(),
            value: b"ok".to_vec(),
        }),
    )
    .await
    .unwrap();
    let final_expected = state_machines[&active_leader].view().await;
    for sm in state_machines.values() {
        wait_for_view(sm, &final_expected, "post-restart convergence").await;
    }

    for raft in nodes.into_values() {
        raft.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn receive_byte_bound_rejects_oversized_declared_snapshot_without_unbounded_allocation() {
    let dir = TempDir::new("recv-byte-bound");
    let snap_path = dir.0.join("bounded.snapshot");
    let mut sm = HomeKvStateMachine::open_with_snapshot_receive_limit(&snap_path, 128).unwrap();

    let mut buf = sm.begin_receiving_snapshot().await.unwrap();
    buf.write_all(b"HKVSNAP1").await.unwrap();
    let huge_declared_payload = (1024u64 * 1024 * 1024).to_le_bytes();
    assert!(buf.write_all(&huge_declared_payload).await.is_err());

    assert!(buf.len() < 24);
    let metrics = sm.snapshot_metrics();
    assert!(metrics.receive_peak_bytes <= 128);
    assert!(metrics.receive_rejections >= 1);
}
