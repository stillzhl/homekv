use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use homekv::data_model::{
    DataCommand, DataError, DataModelLimits, DataModelMetricsSnapshot, DataResponse, DataValue,
    DeleteCondition, IdempotencySession, IdempotencyToken, MutationResult, SeededRng, SetCondition,
    ShardData, SimClock, TotalF64, TtlSpec, ZAddOptions,
};
use homekv::raft::{
    HomeKvRaftConfig, HomeKvSnapshotBuilder, HomeKvStateMachine, RaftCommand, RaftMutation,
    RaftNode, RaftNodeId, ReplicatedDataError, ReplicatedDataRuntime, StateMachineViewV2,
    DEFAULT_SNAPSHOT_RECEIVE_LIMIT_BYTES,
};
use homekv::raft_network::HomeKvRaftNetworkFactory;
use homekv::raft_storage::{HomeKvRaftLogStore, RaftWalConfig};
use homekv::raft_transport::{BootstrapNode, TestLinkController, ThreeNodeBootstrap};
use openraft::error::{CheckIsLeaderError, ClientWriteError, InitializeError, RaftError};
use openraft::raft::Raft;
use openraft::storage::{RaftLogStorage, RaftSnapshotBuilder, RaftStateMachine};
use openraft::{
    Config, Entry, RaftLogReader, ServerState, SnapshotMeta, SnapshotPolicy, StorageError,
    StorageIOError,
};
use tokio::io::AsyncWriteExt;

const SNAP_MAGIC: &[u8; 8] = b"HKVSNAP1";
const SNAP_HEADER_LEN: usize = 24;

static DIR_SEQ: AtomicU64 = AtomicU64::new(0);
static PORT_SEQ: AtomicU64 = AtomicU64::new(0);

struct ProbeDir {
    path: PathBuf,
}

impl ProbeDir {
    fn new(label: &str) -> Self {
        let id = DIR_SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "homekv-nomos-dedup-metrics-{}-{}-{id}",
            std::process::id(),
            label
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).expect("create idempotency_and_metrics probe dir");
        Self { path }
    }
}

impl Drop for ProbeDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn b(s: &str) -> Vec<u8> {
    s.as_bytes().to_vec()
}

fn fmt_digest(digest: u64) -> String {
    format!("{digest:016x}")
}

fn edn_str(s: &str) -> String {
    let escaped = s.replace('\\', "\\\\").replace('"', "\\\"");
    format!("\"{escaped}\"")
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

fn check_metrics_series(
    metrics: &DataModelMetricsSnapshot,
    expected_names: Option<&Vec<&'static str>>,
) -> (u64, u64, bool, Vec<&'static str>) {
    let series = metrics.series();
    let series_count = series.len() as u64;
    let series_names: Vec<&'static str> = series.iter().map(|(name, _)| *name).collect();
    let json_val = serde_json::to_value(metrics).expect("serialize metrics snapshot");
    let json_obj = json_val.as_object().expect("metrics json object");
    let json_key_count = json_obj.len() as u64;

    let series_set: BTreeSet<&str> = series_names.iter().copied().collect();
    let json_set: BTreeSet<&str> = json_obj.keys().map(|s| s.as_str()).collect();
    let values_match_json = series
        .iter()
        .all(|(name, val)| json_obj.get(*name).and_then(|v| v.as_u64()) == Some(*val));
    let names_match_prior = expected_names.is_none() || expected_names == Some(&series_names);
    let ok = series.len() == DataModelMetricsSnapshot::SERIES_COUNT
        && series_set.len() == DataModelMetricsSnapshot::SERIES_COUNT
        && json_obj.len() == DataModelMetricsSnapshot::SERIES_COUNT
        && series_set == json_set
        && values_match_json
        && names_match_prior;
    (series_count, json_key_count, ok, series_names)
}

async fn check_all_voters_metrics(
    cluster: &DedupProbeCluster,
    expected_names: &[&'static str],
) -> (u64, u64, bool) {
    let expected = expected_names.to_vec();
    let mut series_count = 0_u64;
    let mut json_key_count = 0_u64;
    let mut all_ok = true;
    for rt in cluster.runtimes.values() {
        let m = rt.data_metrics().await;
        let (sc, jk, ok, _) = check_metrics_series(&m, Some(&expected));
        series_count = sc;
        json_key_count = jk;
        if !ok {
            all_ok = false;
        }
    }
    (series_count, json_key_count, all_ok)
}

async fn verify_data_limits_constructors() {
    let dir = ProbeDir::new("limits-ctors");
    let snap_path = dir.path.join("limits.snapshot");
    let zero_entries = DataModelLimits {
        max_dedup_entries: 0,
        ..DataModelLimits::default()
    };
    let zero_bytes = DataModelLimits {
        max_dedup_response_bytes: 0,
        ..DataModelLimits::default()
    };
    let zero_clients = DataModelLimits {
        max_dedup_clients: 0,
        ..DataModelLimits::default()
    };
    assert!(matches!(
        HomeKvStateMachine::with_data_limits(zero_entries),
        Err(DataError::StructuralCorruption(_))
    ));
    assert!(matches!(
        HomeKvStateMachine::with_data_limits(zero_bytes),
        Err(DataError::StructuralCorruption(_))
    ));
    assert!(matches!(
        HomeKvStateMachine::with_data_limits(zero_clients),
        Err(DataError::StructuralCorruption(_))
    ));
    assert!(
        HomeKvStateMachine::open_with_data_limits(&snap_path, 0, DataModelLimits::default())
            .is_err()
    );
    assert!(HomeKvStateMachine::open_with_data_limits(
        &snap_path,
        DEFAULT_SNAPSHOT_RECEIVE_LIMIT_BYTES,
        zero_entries
    )
    .is_err());

    let custom = DataModelLimits {
        max_dedup_entries: 3,
        max_dedup_response_bytes: 512,
        max_dedup_clients: 5,
        ..DataModelLimits::default()
    };
    let mem = HomeKvStateMachine::with_data_limits(custom).expect("with_data_limits custom");
    assert_eq!(mem.view_v2().await.data.limits, custom);
}

async fn authoritative_leader(
    nodes: &BTreeMap<RaftNodeId, Raft<HomeKvRaftConfig>>,
    excluded: Option<RaftNodeId>,
) -> RaftNodeId {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    let mut last_error = String::from("no leader candidate");
    loop {
        let snapshots: Vec<_> = nodes
            .iter()
            .map(|(id, raft)| (*id, raft.metrics().borrow().clone()))
            .collect();
        let leaders: Vec<_> = snapshots
            .iter()
            .filter_map(|(id, metrics)| {
                (Some(*id) != excluded && metrics.state == ServerState::Leader).then_some(*id)
            })
            .collect();
        assert!(
            tokio::time::Instant::now() < deadline,
            "read quorum did not become ready: {last_error}; metrics={snapshots:?}"
        );
        if let [id] = leaders.as_slice() {
            match tokio::time::timeout_at(deadline, nodes[id].ensure_linearizable()).await {
                Ok(Ok(_)) => return *id,
                Ok(Err(RaftError::APIError(
                    error @ (CheckIsLeaderError::QuorumNotEnough(_)
                    | CheckIsLeaderError::ForwardToLeader(_)),
                ))) => {
                    last_error = format!("node {id}: {error:?}");
                }
                Ok(Err(error)) => panic!("fatal read-barrier failure on node {id}: {error:?}"),
                Err(_) => panic!("read barrier timed out on node {id}; metrics={snapshots:?}"),
            }
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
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

struct DedupProbeCluster {
    root: ProbeDir,
    cluster_name: String,
    limits: DataModelLimits,
    links: TestLinkController,
    factories: BTreeMap<RaftNodeId, HomeKvRaftNetworkFactory>,
    nodes: BTreeMap<RaftNodeId, Raft<HomeKvRaftConfig>>,
    state_machines: BTreeMap<RaftNodeId, HomeKvStateMachine>,
    stores: BTreeMap<RaftNodeId, HomeKvRaftLogStore>,
    clocks: BTreeMap<RaftNodeId, Arc<SimClock>>,
    runtimes: BTreeMap<RaftNodeId, ReplicatedDataRuntime>,
}

impl DedupProbeCluster {
    fn node_config(cluster_name: &str, enable_elect: bool) -> Arc<Config> {
        Arc::new(
            Config {
                cluster_name: cluster_name.to_string(),
                heartbeat_interval: 25,
                election_timeout_min: 120,
                election_timeout_max: 240,
                enable_elect,
                snapshot_policy: SnapshotPolicy::Never,
                snapshot_max_chunk_size: 512,
                max_in_snapshot_log_to_keep: 0,
                purge_batch_size: 1,
                ..Default::default()
            }
            .validate()
            .expect("valid raft config"),
        )
    }

    async fn start(
        tag: &str,
        non_voting_follower: Option<RaftNodeId>,
        initial_clocks: [u64; 3],
        limits: DataModelLimits,
    ) -> Self {
        let root = ProbeDir::new(tag);
        let port_base = 33_000 + ((PORT_SEQ.fetch_add(1, Ordering::Relaxed) % 200) * 10) as u16;
        let cluster_name = format!("homekv-nomos-dedup-{tag}-{port_base}");
        let bootstrap = ThreeNodeBootstrap::new(
            cluster_name.clone(),
            [
                BootstrapNode {
                    id: 1,
                    raft_endpoint: format!("127.0.0.1:{}", port_base + 1),
                },
                BootstrapNode {
                    id: 2,
                    raft_endpoint: format!("127.0.0.1:{}", port_base + 2),
                },
                BootstrapNode {
                    id: 3,
                    raft_endpoint: format!("127.0.0.1:{}", port_base + 3),
                },
            ],
        )
        .expect("three node bootstrap");
        let links = TestLinkController::default();

        let mut factories = BTreeMap::new();
        let mut nodes = BTreeMap::new();
        let mut state_machines = BTreeMap::new();
        let mut stores = BTreeMap::new();
        let mut clocks = BTreeMap::new();
        let mut runtimes = BTreeMap::new();

        for id in 1..=3_u64 {
            let cfg = Self::node_config(&cluster_name, Some(id) != non_voting_follower);
            let factory = HomeKvRaftNetworkFactory::new(id, bootstrap.clone(), 64, links.clone())
                .expect("raft network factory");
            let store = HomeKvRaftLogStore::open_with_config(
                root.path.join(format!("node-{id}.raft")),
                RaftWalConfig::default(),
            )
            .expect("open WAL store");
            let sm = HomeKvStateMachine::open_with_data_limits(
                root.path.join(format!("node-{id}.snapshot")),
                DEFAULT_SNAPSHOT_RECEIVE_LIMIT_BYTES,
                limits,
            )
            .expect("open state machine with limits");
            let raft = tokio::time::timeout(
                Duration::from_secs(10),
                Raft::new(id, cfg, factory.clone(), store.clone(), sm.clone()),
            )
            .await
            .expect("start raft node timeout")
            .expect("start raft node");
            let clock = Arc::new(SimClock::new(initial_clocks[(id - 1) as usize]));
            let rt = ReplicatedDataRuntime::with_clock(raft.clone(), sm.clone(), clock.clone());

            factories.insert(id, factory);
            stores.insert(id, store);
            state_machines.insert(id, sm);
            nodes.insert(id, raft);
            clocks.insert(id, clock);
            runtimes.insert(id, rt);
        }

        for factory in factories.values() {
            for (id, raft) in &nodes {
                factory
                    .register_handler(*id, Arc::new(raft.clone()))
                    .expect("register handler");
            }
        }

        let members = BTreeMap::from([
            (1, RaftNode::new(format!("127.0.0.1:{}", port_base + 1))),
            (2, RaftNode::new(format!("127.0.0.1:{}", port_base + 2))),
            (3, RaftNode::new(format!("127.0.0.1:{}", port_base + 3))),
        ]);
        match nodes[&1].initialize(members).await {
            Ok(_) | Err(RaftError::APIError(InitializeError::NotAllowed(_))) => {}
            Err(e) => panic!("initialize cluster failed: {e:?}"),
        }

        Self {
            root,
            cluster_name,
            limits,
            links,
            factories,
            nodes,
            state_machines,
            stores,
            clocks,
            runtimes,
        }
    }

    async fn leader(&self) -> RaftNodeId {
        authoritative_leader(&self.nodes, None).await
    }

    fn followers_of(&self, leader: RaftNodeId) -> Vec<RaftNodeId> {
        self.nodes
            .keys()
            .copied()
            .filter(|&id| id != leader)
            .collect()
    }

    fn set_all_clocks(&self, ts_ms: u64) {
        for clock in self.clocks.values() {
            clock.set_ms(ts_ms);
        }
    }

    async fn execute_authoritative(
        &self,
        token: Option<IdempotencyToken>,
        op: DataCommand,
    ) -> Result<DataResponse, ReplicatedDataError> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let leader = self.leader().await;
            match self.runtimes[&leader].execute(token, op.clone()).await {
                Err(ReplicatedDataError::NotLeader { .. })
                    if tokio::time::Instant::now() < deadline =>
                {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                Err(ReplicatedDataError::Consensus(ref msg))
                    if msg.contains("not enough for a quorum")
                        && tokio::time::Instant::now() < deadline =>
                {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                other => return other,
            }
        }
    }

    async fn execute_session_authoritative(
        &self,
        session: &IdempotencySession,
        op: DataCommand,
    ) -> Result<DataResponse, ReplicatedDataError> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let token = session.token_for_command(&op);
        loop {
            let leader = self.leader().await;
            match self.runtimes[&leader].execute(token, op.clone()).await {
                Err(ReplicatedDataError::NotLeader { .. })
                    if tokio::time::Instant::now() < deadline =>
                {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                Err(ReplicatedDataError::Consensus(ref msg))
                    if msg.contains("not enough for a quorum")
                        && tokio::time::Instant::now() < deadline =>
                {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                other => return other,
            }
        }
    }

    async fn write_raw_batch(&self, mutations: Vec<RaftMutation>) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let leader = self.leader().await;
            match self.nodes[&leader]
                .client_write(RaftCommand::Batch {
                    mutations: mutations.clone(),
                })
                .await
            {
                Ok(_) => return,
                Err(RaftError::APIError(ClientWriteError::ForwardToLeader(_)))
                    if tokio::time::Instant::now() < deadline =>
                {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                Err(err) => panic!("batch write failed: {err:?}"),
            }
        }
    }

    async fn snapshot_and_purge_with_isolated_follower(
        &self,
        leader_id: RaftNodeId,
        isolated_id: RaftNodeId,
        write_token: Option<IdempotencyToken>,
        write_op: DataCommand,
        post_snap_ops: Vec<(Option<IdempotencyToken>, DataCommand)>,
    ) -> (
        Result<DataResponse, ReplicatedDataError>,
        Vec<Result<DataResponse, ReplicatedDataError>>,
        SnapshotMeta<RaftNodeId, RaftNode>,
        Vec<u8>,
        u64,
    ) {
        for peer in 1..=3_u64 {
            if peer != isolated_id {
                self.links.partition_bidirectional(isolated_id, peer);
            }
        }

        let write_result = self.runtimes[&leader_id]
            .execute(write_token, write_op)
            .await;
        if let Err(ref err) = write_result {
            if !matches!(err, ReplicatedDataError::Data(_)) {
                panic!("quorum write while follower isolated failed: {err:?}");
            }
        }

        let target_idx = self.state_machines[&leader_id]
            .view_v2()
            .await
            .last_applied
            .expect("leader applied")
            .index;

        tokio::time::timeout(
            Duration::from_secs(8),
            self.nodes[&leader_id].trigger().snapshot(),
        )
        .await
        .expect("trigger snapshot timeout")
        .expect("trigger snapshot");

        let mut leader_sm = self.state_machines[&leader_id].clone();
        let snap = {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
            loop {
                if let Some(snapshot) = leader_sm
                    .get_current_snapshot()
                    .await
                    .expect("get_current_snapshot")
                {
                    if snapshot.meta.last_log_id.map(|id| id.index) == Some(target_idx) {
                        break snapshot;
                    }
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "leader did not publish Snapshot v2 at index {target_idx}"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };

        let snap_meta = snap.meta;
        let snap_bytes = snap.snapshot.into_inner();
        let snap_version = u64::from(peek_snapshot_version(&snap_bytes));

        let mut post_results = Vec::with_capacity(post_snap_ops.len());
        for (tok, op) in post_snap_ops {
            let res = self.runtimes[&leader_id].execute(tok, op).await;
            if let Err(ref err) = res {
                if !matches!(err, ReplicatedDataError::Data(_)) {
                    panic!("post-snapshot quorum write while follower isolated failed: {err:?}");
                }
            }
            post_results.push(res);
        }

        tokio::time::timeout(
            Duration::from_secs(8),
            self.nodes[&leader_id].trigger().purge_log(target_idx),
        )
        .await
        .expect("purge_log timeout")
        .expect("purge_log");

        let mut leader_store = self.stores[&leader_id].clone();
        let purge_deadline = tokio::time::Instant::now() + Duration::from_secs(8);
        loop {
            let st = leader_store.get_log_state().await.expect("get_log_state");
            if st.last_purged_log_id.map(|id| id.index) == Some(target_idx) {
                break;
            }
            assert!(
                tokio::time::Instant::now() < purge_deadline,
                "leader did not purge WAL through {target_idx}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        for peer in 1..=3_u64 {
            if peer != isolated_id {
                self.links.heal_bidirectional(isolated_id, peer);
            }
        }

        let mut isolated_sm = self.state_machines[&isolated_id].clone();
        let install_deadline = tokio::time::Instant::now() + Duration::from_secs(8);
        loop {
            if let Some(installed) = isolated_sm
                .get_current_snapshot()
                .await
                .expect("isolated get_current_snapshot")
            {
                if installed.meta == snap_meta {
                    break;
                }
            }
            assert!(
                tokio::time::Instant::now() < install_deadline,
                "isolated follower did not install Snapshot v2"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        (
            write_result,
            post_results,
            snap_meta,
            snap_bytes,
            snap_version,
        )
    }

    async fn isolate_and_kill(&mut self, node_id: RaftNodeId) {
        for peer in 1..=3_u64 {
            if peer != node_id {
                self.links.partition_bidirectional(node_id, peer);
            }
        }
        self.runtimes.remove(&node_id);
        self.state_machines.remove(&node_id);
        self.stores.remove(&node_id);
        if let Some(raft) = self.nodes.remove(&node_id) {
            tokio::time::timeout(Duration::from_secs(10), raft.shutdown())
                .await
                .expect("raft node kill timeout")
                .expect("raft node kill");
        }
    }

    async fn restart_node(&mut self, node_id: RaftNodeId, enable_elect: bool) {
        let cfg = Self::node_config(&self.cluster_name, enable_elect);
        let factory = self.factories[&node_id].clone();
        let store = HomeKvRaftLogStore::open_with_config(
            self.root.path.join(format!("node-{node_id}.raft")),
            RaftWalConfig::default(),
        )
        .expect("reopen WAL store");
        let sm = HomeKvStateMachine::open_with_data_limits(
            self.root.path.join(format!("node-{node_id}.snapshot")),
            DEFAULT_SNAPSHOT_RECEIVE_LIMIT_BYTES,
            self.limits,
        )
        .expect("reopen state machine with limits");
        let raft = tokio::time::timeout(
            Duration::from_secs(10),
            Raft::new(node_id, cfg, factory, store.clone(), sm.clone()),
        )
        .await
        .expect("restart raft node timeout")
        .expect("restart raft node");

        for f in self.factories.values() {
            f.register_handler(node_id, Arc::new(raft.clone()))
                .expect("re-register handler");
        }

        let rt = ReplicatedDataRuntime::with_clock(
            raft.clone(),
            sm.clone(),
            self.clocks[&node_id].clone(),
        );
        self.stores.insert(node_id, store);
        self.state_machines.insert(node_id, sm);
        self.nodes.insert(node_id, raft);
        self.runtimes.insert(node_id, rt);

        for peer in 1..=3_u64 {
            if peer != node_id {
                self.links.heal_bidirectional(node_id, peer);
            }
        }
    }

    async fn wait_all_converged(&self) -> StateMachineViewV2 {
        let leader = self.leader().await;
        let expected = self.state_machines[&leader].view_v2().await;
        assert!(expected.data.validate_structural().is_ok());
        let target_idx = expected.last_applied.map(|id| id.index).unwrap_or(0);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        for (&id, sm) in &self.state_machines {
            loop {
                let actual = sm.view_v2().await;
                let actual_idx = actual.last_applied.map(|l| l.index).unwrap_or(0);
                if actual_idx >= target_idx
                    && actual.data.state_digest() == expected.data.state_digest()
                {
                    assert_eq!(
                        actual.data, expected.data,
                        "replica {id} diverged from leader"
                    );
                    assert!(actual.data.validate_structural().is_ok());
                    break;
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "replica {id} did not converge: expected idx={target_idx}, actual idx={actual_idx}"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
        expected
    }

    async fn shutdown_nodes(&mut self) {
        let ids: Vec<RaftNodeId> = self.nodes.keys().copied().collect();
        for id in ids {
            if let Some(raft) = self.nodes.remove(&id) {
                tokio::time::timeout(Duration::from_secs(10), raft.shutdown())
                    .await
                    .expect("raft shutdown timeout")
                    .expect("raft shutdown");
            }
        }
    }
}

async fn recover_state_summary(
    wal_dir: &Path,
    snap_checkpoint: Option<&(SnapshotMeta<RaftNodeId, RaftNode>, Vec<u8>)>,
    leader_last_applied: u64,
    limits: DataModelLimits,
    recovery_tag: &str,
) -> (String, u64, u64) {
    if let Some((snap_meta, snap_bytes)) = snap_checkpoint {
        let dir = ProbeDir::new(recovery_tag);
        let snap_path = dir.path.join("recovery.snapshot");
        let mut sm = HomeKvStateMachine::open_with_data_limits(
            &snap_path,
            DEFAULT_SNAPSHOT_RECEIVE_LIMIT_BYTES,
            limits,
        )
        .expect("open recovery sm with limits");
        stream_install_snapshot(&mut sm, snap_meta, snap_bytes)
            .await
            .expect("stream install snapshot for recovery");
        drop(sm);

        let mut reopened = HomeKvStateMachine::open_with_data_limits(
            &snap_path,
            DEFAULT_SNAPSHOT_RECEIVE_LIMIT_BYTES,
            limits,
        )
        .expect("reopen snapshot v2 with limits");
        let snap_idx = snap_meta
            .last_log_id
            .map(|id| id.index)
            .expect("snapshot last_log_id");
        let tail: Vec<_> = read_wal_from(wal_dir, snap_idx + 1)
            .await
            .into_iter()
            .filter(|e| e.log_id.index <= leader_last_applied)
            .collect();
        reopened.apply(tail).await.expect("apply recovery WAL tail");

        let mut builder: HomeKvSnapshotBuilder = reopened.get_snapshot_builder().await;
        let rebuilt = builder
            .build_snapshot()
            .await
            .expect("HomeKvSnapshotBuilder build recovery v2 snapshot");
        assert_eq!(peek_snapshot_version(&rebuilt.snapshot.into_inner()), 2);
        drop(reopened);

        let final_sm = HomeKvStateMachine::open_with_data_limits(
            &snap_path,
            DEFAULT_SNAPSHOT_RECEIVE_LIMIT_BYTES,
            limits,
        )
        .expect("reopen rebuilt snapshot v2 with limits");
        let view = final_sm.view_v2().await;
        assert!(view.data.validate_structural().is_ok());
        assert_eq!(view.data.limits, limits);
        (
            fmt_digest(final_sm.state_digest().await),
            view.data.dedup.active.len() as u64,
            view.data.dedup.evicted_watermark.len() as u64,
        )
    } else {
        let wal: Vec<_> = read_wal_from(wal_dir, 1)
            .await
            .into_iter()
            .filter(|e| e.log_id.index <= leader_last_applied)
            .collect();
        let mut sm = HomeKvStateMachine::with_data_limits(limits)
            .expect("HomeKvStateMachine::with_data_limits");
        sm.apply(wal).await.expect("replay full WAL");
        let view = sm.view_v2().await;
        assert!(view.data.validate_structural().is_ok());
        assert_eq!(view.data.limits, limits);
        (
            fmt_digest(sm.state_digest().await),
            view.data.dedup.active.len() as u64,
            view.data.dedup.evicted_watermark.len() as u64,
        )
    }
}

struct ScenarioRow {
    path: &'static str,
    scenario: &'static str,
    status: &'static str,
    initial_digest: String,
    before_retry_digest: String,
    leader_digest: String,
    follower_a_digest: String,
    follower_b_digest: String,
    recovery_digest: String,
    snapshot_version: u64,
    key_count: u64,
    logical_bytes: u64,
    expected_bytes: u64,
    version_before: u64,
    version_after: u64,
    dedup_hits: u64,
    dedup_conflicts: u64,
    dedup_window_expired: u64,
    dedup_evictions: u64,
    dedup_entries: u64,
    max_dedup_entries: u64,
    dedup_bytes: u64,
    max_dedup_bytes: u64,
    watermark_clients: u64,
    max_dedup_clients: u64,
    recovery_active_entries: u64,
    recovery_watermark_count: u64,
    retry_response_matched: bool,
    conflict_rejected: bool,
    window_expired_rejected: bool,
    rejection_no_double_count: bool,
    session_seq_untokenized_ok: bool,
    series_count: u64,
    json_key_count: u64,
    metrics_keys_match: bool,
}

impl ScenarioRow {
    fn to_edn(&self) -> String {
        format!(
            "{{:path {} :scenario {} :status {} :initial-digest {} :before-retry-digest {} :leader-digest {} :follower-a-digest {} :follower-b-digest {} :recovery-digest {} :snapshot-version {} :key-count {} :logical-bytes {} :expected-bytes {} :version-before {} :version-after {} :dedup-hits {} :dedup-conflicts {} :dedup-window-expired {} :dedup-evictions {} :dedup-entries {} :max-dedup-entries {} :dedup-bytes {} :max-dedup-bytes {} :watermark-clients {} :max-dedup-clients {} :recovery-active-entries {} :recovery-watermark-count {} :retry-response-matched {} :conflict-rejected {} :window-expired-rejected {} :rejection-no-double-count {} :session-seq-untokenized-ok {} :series-count {} :json-key-count {} :metrics-keys-match {}}}",
            edn_str(self.path),
            edn_str(self.scenario),
            edn_str(self.status),
            edn_str(&self.initial_digest),
            edn_str(&self.before_retry_digest),
            edn_str(&self.leader_digest),
            edn_str(&self.follower_a_digest),
            edn_str(&self.follower_b_digest),
            edn_str(&self.recovery_digest),
            self.snapshot_version,
            self.key_count,
            self.logical_bytes,
            self.expected_bytes,
            self.version_before,
            self.version_after,
            self.dedup_hits,
            self.dedup_conflicts,
            self.dedup_window_expired,
            self.dedup_evictions,
            self.dedup_entries,
            self.max_dedup_entries,
            self.dedup_bytes,
            self.max_dedup_bytes,
            self.watermark_clients,
            self.max_dedup_clients,
            self.recovery_active_entries,
            self.recovery_watermark_count,
            self.retry_response_matched,
            self.conflict_rejected,
            self.window_expired_rejected,
            self.rejection_no_double_count,
            self.session_seq_untokenized_ok,
            self.series_count,
            self.json_key_count,
            self.metrics_keys_match,
        )
    }
}

async fn run_cell(path: &'static str, scenario: &'static str) -> ScenarioRow {
    let snapshot_mode = path == "snapshot-v2-install";

    match scenario {
        "non-idempotent-retry" => {
            let limits = DataModelLimits {
                max_dedup_entries: 16,
                max_dedup_response_bytes: 16 * 1024,
                max_dedup_clients: 16,
                ..DataModelLimits::default()
            };
            let initial_digest = fmt_digest(
                HomeKvStateMachine::with_data_limits(limits)
                    .expect("with_data_limits")
                    .state_digest()
                    .await,
            );
            let mut cluster = DedupProbeCluster::start(
                "non-idem",
                snapshot_mode.then_some(3),
                [10_000; 3],
                limits,
            )
            .await;
            let old_leader = cluster.leader().await;
            let (_, _, pre_ok, expected_names) =
                check_metrics_series(&cluster.runtimes[&old_leader].data_metrics().await, None);

            let session = IdempotencySession::new(101, 1);
            let mut session_seq_untokenized_ok = session.client_id() == 101
                && session.peek_next_seq_no() == 1
                && cluster
                    .execute_session_authoritative(&session, DataCommand::Get { key: b("missing") })
                    .await
                    .ok()
                    == Some(DataResponse::OptBytes(None))
                && cluster
                    .execute_session_authoritative(
                        &session,
                        DataCommand::Set {
                            key: b("plain_s"),
                            value: b("sv1"),
                            condition: SetCondition::Always,
                            ttl: TtlSpec::Clear,
                            return_prev: false,
                        },
                    )
                    .await
                    .is_ok()
                && cluster
                    .execute_session_authoritative(
                        &session,
                        DataCommand::HSet {
                            key: b("plain_h"),
                            entries: vec![(b("f"), b("1"))],
                        },
                    )
                    .await
                    .is_ok()
                && session.peek_next_seq_no() == 1;

            for op in [
                DataCommand::Set {
                    key: b("del_k"),
                    value: b("dv1"),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                },
                DataCommand::RPush {
                    key: b("lpop_k"),
                    values: vec![b("p1"), b("p2"), b("p3")],
                },
                DataCommand::Set {
                    key: b("getset_k"),
                    value: b("old_gs"),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                },
                DataCommand::Set {
                    key: b("append_k"),
                    value: b("hello"),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                },
            ] {
                cluster
                    .execute_authoritative(None, op)
                    .await
                    .expect("seed prerequisite");
            }
            let pre_tok_view = cluster.wait_all_converged().await;
            if !pre_tok_view.data.dedup.active.is_empty() {
                session_seq_untokenized_ok = false;
            }

            let ops = vec![
                DataCommand::Set {
                    key: b("cas_k"),
                    value: b("v1"),
                    condition: SetCondition::IfAbsent,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                },
                DataCommand::Set {
                    key: b("cas_k"),
                    value: b("v2"),
                    condition: SetCondition::IfVersion(1),
                    ttl: TtlSpec::Clear,
                    return_prev: true,
                },
                DataCommand::Incr { key: b("incr_k") },
                DataCommand::DecrBy {
                    key: b("decr_k"),
                    delta: 3,
                },
                DataCommand::HIncrBy {
                    key: b("h_k"),
                    field: b("f"),
                    delta: 5,
                },
                DataCommand::ZIncrBy {
                    key: b("z_k"),
                    delta: 2.5,
                    member: b("m"),
                },
                DataCommand::LPush {
                    key: b("lp_k"),
                    values: vec![b("a"), b("b")],
                },
                DataCommand::LPop {
                    key: b("lpop_k"),
                    count: 1,
                },
                DataCommand::RPop {
                    key: b("lpop_k"),
                    count: 1,
                },
                DataCommand::GetSet {
                    key: b("getset_k"),
                    value: b("new_gs"),
                },
                DataCommand::Append {
                    key: b("append_k"),
                    suffix: b(" world"),
                },
                DataCommand::Del {
                    key: b("del_k"),
                    condition: DeleteCondition::IfVersion(1),
                    return_prev: true,
                },
            ];

            let mut committed = Vec::with_capacity(ops.len());
            let mut snap_checkpoint = None;
            let mut snapshot_version = 0_u64;

            let mut ops_iter = ops.into_iter().enumerate();
            while let Some((idx, op)) = ops_iter.next() {
                let seq = session.peek_next_seq_no();
                let tok = session.token_for_command(&op).expect("tokenized op");
                if snapshot_mode && idx == 10 {
                    let (_, op11) = ops_iter.next().expect("op 11");
                    let tok11 = session.token_for_command(&op11).expect("tok 11");
                    let (write_res, mut post_res, meta, bytes, ver) = cluster
                        .snapshot_and_purge_with_isolated_follower(
                            old_leader,
                            3,
                            Some(tok),
                            op.clone(),
                            vec![(Some(tok11), op11.clone())],
                        )
                        .await;
                    snapshot_version = ver;
                    snap_checkpoint = Some((meta, bytes));
                    committed.push((tok, op, write_res.expect("commit snapshot checkpoint op")));
                    committed.push((
                        tok11,
                        op11,
                        post_res
                            .pop()
                            .expect("post snap result")
                            .expect("commit post snap op"),
                    ));
                    if session.peek_next_seq_no() != seq + 2 {
                        session_seq_untokenized_ok = false;
                    }
                } else {
                    let resp = cluster
                        .execute_authoritative(Some(tok), op.clone())
                        .await
                        .expect("commit tokenized op");
                    committed.push((tok, op, resp));
                    if session.peek_next_seq_no() != seq + 1 {
                        session_seq_untokenized_ok = false;
                    }
                }
            }

            let pre_retry_view = cluster.wait_all_converged().await;
            let before_retry_digest = fmt_digest(pre_retry_view.data.state_digest());
            let version_before = pre_retry_view.data.entries[&b("cas_k")].version;

            cluster.isolate_and_kill(old_leader).await;
            let new_leader = cluster.leader().await;
            let mutations_before = cluster.state_machines[&new_leader]
                .metrics()
                .mutations_applied;

            let mut retry_response_matched = true;
            for (tok, op, expected_resp) in &committed {
                let retry_resp = cluster
                    .execute_authoritative(Some(*tok), op.clone())
                    .await
                    .expect("retry tokenized op");
                if &retry_resp != expected_resp {
                    retry_response_matched = false;
                }
            }
            if cluster.state_machines[&new_leader]
                .metrics()
                .mutations_applied
                != mutations_before
            {
                retry_response_matched = false;
            }
            let post_retry_m = cluster.runtimes[&new_leader].data_metrics().await;

            cluster.restart_node(old_leader, false).await;
            let final_view = cluster.wait_all_converged().await;
            let final_leader = cluster.leader().await;
            let final_followers = cluster.followers_of(final_leader);

            let leader_digest =
                fmt_digest(cluster.state_machines[&final_leader].state_digest().await);
            let follower_a_digest = fmt_digest(
                cluster.state_machines[&final_followers[0]]
                    .state_digest()
                    .await,
            );
            let follower_b_digest = fmt_digest(
                cluster.state_machines[&final_followers[1]]
                    .state_digest()
                    .await,
            );
            let (series_count, json_key_count, voters_metrics_ok) =
                check_all_voters_metrics(&cluster, &expected_names).await;
            let metrics_keys_match = pre_ok && voters_metrics_ok;

            let version_after = final_view.data.entries[&b("cas_k")].version;
            let key_count = final_view.data.entries.len() as u64;
            let expected_bytes = independent_logical_bytes(&final_view.data);
            let logical_bytes = if post_retry_m.logical_bytes == final_view.data.logical_bytes {
                final_view.data.logical_bytes
            } else {
                post_retry_m.logical_bytes
            };
            let leader_last_applied = final_view.last_applied.map(|id| id.index).unwrap_or(0);
            let wal_dir = cluster.root.path.join(format!("node-{final_leader}.raft"));

            cluster.shutdown_nodes().await;
            let (recovery_digest, recovery_active_entries, recovery_watermark_count) =
                recover_state_summary(
                    &wal_dir,
                    snap_checkpoint.as_ref(),
                    leader_last_applied,
                    limits,
                    "non-idem-recover",
                )
                .await;

            ScenarioRow {
                path,
                scenario,
                status: "session-retry-ok",
                initial_digest,
                before_retry_digest,
                leader_digest,
                follower_a_digest,
                follower_b_digest,
                recovery_digest,
                snapshot_version,
                key_count,
                logical_bytes,
                expected_bytes,
                version_before,
                version_after,
                dedup_hits: post_retry_m.dedup_hits,
                dedup_conflicts: post_retry_m.dedup_conflicts,
                dedup_window_expired: post_retry_m.dedup_window_expired,
                dedup_evictions: post_retry_m.dedup_evictions,
                dedup_entries: final_view.data.dedup.active.len() as u64,
                max_dedup_entries: limits.max_dedup_entries as u64,
                dedup_bytes: final_view.data.dedup.total_response_bytes as u64,
                max_dedup_bytes: limits.max_dedup_response_bytes as u64,
                watermark_clients: final_view.data.dedup.evicted_watermark.len() as u64,
                max_dedup_clients: limits.max_dedup_clients as u64,
                recovery_active_entries,
                recovery_watermark_count,
                retry_response_matched,
                conflict_rejected: false,
                window_expired_rejected: false,
                rejection_no_double_count: false,
                session_seq_untokenized_ok,
                series_count,
                json_key_count,
                metrics_keys_match,
            }
        }
        "cached-rejection-retry" => {
            let limits = DataModelLimits {
                max_dedup_entries: 16,
                max_dedup_response_bytes: 8 * 1024,
                max_dedup_clients: 16,
                max_collection_elements: 2,
                ..DataModelLimits::default()
            };
            let initial_digest = fmt_digest(
                HomeKvStateMachine::with_data_limits(limits)
                    .expect("with_data_limits")
                    .state_digest()
                    .await,
            );
            let mut cluster = DedupProbeCluster::start(
                "cached-rej",
                snapshot_mode.then_some(3),
                [20_000; 3],
                limits,
            )
            .await;
            let old_leader = cluster.leader().await;
            let (_, _, pre_ok, expected_names) =
                check_metrics_series(&cluster.runtimes[&old_leader].data_metrics().await, None);

            for op in [
                DataCommand::Set {
                    key: b("str_k"),
                    value: b("not-int"),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                },
                DataCommand::IncrBy {
                    key: b("max_k"),
                    delta: i64::MAX,
                },
                DataCommand::Set {
                    key: b("cas_k"),
                    value: b("v1"),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                },
                DataCommand::SAdd {
                    key: b("set_k"),
                    members: vec![b("m1"), b("m2")],
                },
            ] {
                cluster
                    .execute_authoritative(None, op)
                    .await
                    .expect("seed rejection prerequisite");
            }

            let tok_wt = IdempotencyToken {
                client_id: 202,
                seq_no: 1,
            };
            let op_wt = DataCommand::Incr { key: b("str_k") };
            assert_eq!(
                cluster
                    .execute_authoritative(Some(tok_wt), op_wt.clone())
                    .await,
                Err(ReplicatedDataError::Data(DataError::WrongType))
            );

            let tok_ov = IdempotencyToken {
                client_id: 202,
                seq_no: 2,
            };
            let op_ov = DataCommand::Incr { key: b("max_k") };
            assert_eq!(
                cluster
                    .execute_authoritative(Some(tok_ov), op_ov.clone())
                    .await,
                Err(ReplicatedDataError::Data(DataError::IntegerOverflow))
            );

            let tok_lim = IdempotencyToken {
                client_id: 202,
                seq_no: 3,
            };
            let op_lim = DataCommand::SAdd {
                key: b("set_k"),
                members: vec![b("m3")],
            };
            let tok_cas_fail = IdempotencyToken {
                client_id: 202,
                seq_no: 4,
            };
            let op_cas_fail = DataCommand::Set {
                key: b("cas_k"),
                value: b("v2"),
                condition: SetCondition::IfVersion(99),
                ttl: TtlSpec::Clear,
                return_prev: true,
            };
            let expected_cas = DataResponse::Mutation(MutationResult {
                applied: false,
                version: 1,
                prev_value: Some(DataValue::Bytes(b("v1"))),
            });
            let mut snap_checkpoint = None;
            let mut snapshot_version = 0_u64;
            if snapshot_mode {
                let (write_res, mut post_res, meta, bytes, ver) = cluster
                    .snapshot_and_purge_with_isolated_follower(
                        old_leader,
                        3,
                        Some(tok_lim),
                        op_lim.clone(),
                        vec![(Some(tok_cas_fail), op_cas_fail.clone())],
                    )
                    .await;
                assert!(matches!(
                    write_res,
                    Err(ReplicatedDataError::Data(DataError::LimitExceeded(_)))
                ));
                assert_eq!(
                    post_res
                        .pop()
                        .expect("cas fail result")
                        .expect("cas mismatch outcome"),
                    expected_cas
                );
                snapshot_version = ver;
                snap_checkpoint = Some((meta, bytes));
            } else {
                assert!(matches!(
                    cluster
                        .execute_authoritative(Some(tok_lim), op_lim.clone())
                        .await,
                    Err(ReplicatedDataError::Data(DataError::LimitExceeded(_)))
                ));
                assert_eq!(
                    cluster
                        .execute_authoritative(Some(tok_cas_fail), op_cas_fail.clone())
                        .await
                        .expect("cas mismatch outcome"),
                    expected_cas
                );
            }

            let pre_retry_view = cluster.wait_all_converged().await;
            let before_retry_digest = fmt_digest(pre_retry_view.data.state_digest());
            let version_before = pre_retry_view.data.entries[&b("cas_k")].version;

            cluster.isolate_and_kill(old_leader).await;
            let new_leader = cluster.leader().await;
            let pre_m = cluster.runtimes[&new_leader].data_metrics().await;
            let pre_applied = cluster.state_machines[&new_leader]
                .metrics()
                .mutations_applied;

            let r_wt = cluster.execute_authoritative(Some(tok_wt), op_wt).await;
            let r_ov = cluster.execute_authoritative(Some(tok_ov), op_ov).await;
            let r_lim = cluster.execute_authoritative(Some(tok_lim), op_lim).await;
            let r_cas = cluster
                .execute_authoritative(Some(tok_cas_fail), op_cas_fail)
                .await;

            let retry_response_matched = r_wt
                == Err(ReplicatedDataError::Data(DataError::WrongType))
                && r_ov == Err(ReplicatedDataError::Data(DataError::IntegerOverflow))
                && matches!(
                    r_lim,
                    Err(ReplicatedDataError::Data(DataError::LimitExceeded(_)))
                )
                && r_cas.as_ref().ok() == Some(&expected_cas);

            let post_m = cluster.runtimes[&new_leader].data_metrics().await;
            let post_applied = cluster.state_machines[&new_leader]
                .metrics()
                .mutations_applied;
            let rejection_no_double_count = post_applied == pre_applied
                && pre_m.wrong_type_errors == 1
                && post_m.wrong_type_errors == 1
                && pre_m.overflow_errors == 1
                && post_m.overflow_errors == 1
                && pre_m.limit_exceeded_errors == 1
                && post_m.limit_exceeded_errors == 1
                && pre_m.cas_attempts == 1
                && post_m.cas_attempts == 1
                && pre_m.cas_rejected == 1
                && post_m.cas_rejected == 1
                && post_m.cas_succeeded == 0;

            cluster.restart_node(old_leader, false).await;
            let final_view = cluster.wait_all_converged().await;
            let final_leader = cluster.leader().await;
            let final_followers = cluster.followers_of(final_leader);

            let leader_digest =
                fmt_digest(cluster.state_machines[&final_leader].state_digest().await);
            let follower_a_digest = fmt_digest(
                cluster.state_machines[&final_followers[0]]
                    .state_digest()
                    .await,
            );
            let follower_b_digest = fmt_digest(
                cluster.state_machines[&final_followers[1]]
                    .state_digest()
                    .await,
            );
            let (series_count, json_key_count, voters_metrics_ok) =
                check_all_voters_metrics(&cluster, &expected_names).await;
            let metrics_keys_match = pre_ok && voters_metrics_ok;

            let version_after = final_view.data.entries[&b("cas_k")].version;
            let key_count = final_view.data.entries.len() as u64;
            let expected_bytes = independent_logical_bytes(&final_view.data);
            let logical_bytes = if post_m.logical_bytes == final_view.data.logical_bytes {
                final_view.data.logical_bytes
            } else {
                post_m.logical_bytes
            };
            let leader_last_applied = final_view.last_applied.map(|id| id.index).unwrap_or(0);
            let wal_dir = cluster.root.path.join(format!("node-{final_leader}.raft"));

            cluster.shutdown_nodes().await;
            let (recovery_digest, recovery_active_entries, recovery_watermark_count) =
                recover_state_summary(
                    &wal_dir,
                    snap_checkpoint.as_ref(),
                    leader_last_applied,
                    limits,
                    "cached-rej-recover",
                )
                .await;

            ScenarioRow {
                path,
                scenario,
                status: "rejection-cached-ok",
                initial_digest,
                before_retry_digest,
                leader_digest,
                follower_a_digest,
                follower_b_digest,
                recovery_digest,
                snapshot_version,
                key_count,
                logical_bytes,
                expected_bytes,
                version_before,
                version_after,
                dedup_hits: post_m.dedup_hits,
                dedup_conflicts: post_m.dedup_conflicts,
                dedup_window_expired: post_m.dedup_window_expired,
                dedup_evictions: post_m.dedup_evictions,
                dedup_entries: final_view.data.dedup.active.len() as u64,
                max_dedup_entries: limits.max_dedup_entries as u64,
                dedup_bytes: final_view.data.dedup.total_response_bytes as u64,
                max_dedup_bytes: limits.max_dedup_response_bytes as u64,
                watermark_clients: final_view.data.dedup.evicted_watermark.len() as u64,
                max_dedup_clients: limits.max_dedup_clients as u64,
                recovery_active_entries,
                recovery_watermark_count,
                retry_response_matched,
                conflict_rejected: false,
                window_expired_rejected: false,
                rejection_no_double_count,
                session_seq_untokenized_ok: false,
                series_count,
                json_key_count,
                metrics_keys_match,
            }
        }
        "payload-conflict" => {
            let limits = DataModelLimits {
                max_dedup_entries: 16,
                max_dedup_response_bytes: 8 * 1024,
                max_dedup_clients: 16,
                ..DataModelLimits::default()
            };
            let initial_digest = fmt_digest(
                HomeKvStateMachine::with_data_limits(limits)
                    .expect("with_data_limits")
                    .state_digest()
                    .await,
            );
            let mut cluster = DedupProbeCluster::start(
                "conflict",
                snapshot_mode.then_some(3),
                [30_000; 3],
                limits,
            )
            .await;
            let old_leader = cluster.leader().await;
            let (_, _, pre_ok, expected_names) =
                check_metrics_series(&cluster.runtimes[&old_leader].data_metrics().await, None);

            let tok = IdempotencyToken {
                client_id: 303,
                seq_no: 1,
            };
            let orig_op = DataCommand::Incr { key: b("conf_k") };
            let keep_op = DataCommand::Set {
                key: b("keep_k"),
                value: b("anchor"),
                condition: SetCondition::Always,
                ttl: TtlSpec::Clear,
                return_prev: false,
            };
            let mut snap_checkpoint = None;
            let mut snapshot_version = 0_u64;
            if snapshot_mode {
                let (write_res, mut post_res, meta, bytes, ver) = cluster
                    .snapshot_and_purge_with_isolated_follower(
                        old_leader,
                        3,
                        Some(tok),
                        orig_op.clone(),
                        vec![(None, keep_op)],
                    )
                    .await;
                assert_eq!(write_res.expect("orig conf_k incr"), DataResponse::Int(1));
                post_res.pop().expect("keep_k res").expect("write keep_k");
                snapshot_version = ver;
                snap_checkpoint = Some((meta, bytes));
            } else {
                assert_eq!(
                    cluster
                        .execute_authoritative(Some(tok), orig_op.clone())
                        .await
                        .expect("orig conf_k incr"),
                    DataResponse::Int(1)
                );
                cluster
                    .execute_authoritative(None, keep_op)
                    .await
                    .expect("write keep_k");
            }

            let pre_retry_view = cluster.wait_all_converged().await;
            let before_retry_digest = fmt_digest(pre_retry_view.data.state_digest());
            let version_before = pre_retry_view.data.entries[&b("conf_k")].version;

            let conf1 = cluster
                .execute_authoritative(
                    Some(tok),
                    DataCommand::IncrBy {
                        key: b("conf_k"),
                        delta: 5,
                    },
                )
                .await
                == Err(ReplicatedDataError::Data(DataError::IdempotencyConflict));

            cluster.isolate_and_kill(old_leader).await;
            let new_leader = cluster.leader().await;

            let conf2 = cluster
                .execute_authoritative(
                    Some(tok),
                    DataCommand::Set {
                        key: b("conf_k"),
                        value: b("999"),
                        condition: SetCondition::Always,
                        ttl: TtlSpec::Clear,
                        return_prev: false,
                    },
                )
                .await
                == Err(ReplicatedDataError::Data(DataError::IdempotencyConflict));

            let retry_response_matched =
                cluster.execute_authoritative(Some(tok), orig_op).await.ok()
                    == Some(DataResponse::Int(1));
            let post_m = cluster.runtimes[&new_leader].data_metrics().await;

            cluster.restart_node(old_leader, false).await;
            let final_view = cluster.wait_all_converged().await;
            let final_leader = cluster.leader().await;
            let final_followers = cluster.followers_of(final_leader);

            let leader_digest =
                fmt_digest(cluster.state_machines[&final_leader].state_digest().await);
            let follower_a_digest = fmt_digest(
                cluster.state_machines[&final_followers[0]]
                    .state_digest()
                    .await,
            );
            let follower_b_digest = fmt_digest(
                cluster.state_machines[&final_followers[1]]
                    .state_digest()
                    .await,
            );
            let (series_count, json_key_count, voters_metrics_ok) =
                check_all_voters_metrics(&cluster, &expected_names).await;
            let metrics_keys_match = pre_ok && voters_metrics_ok;

            let version_after = final_view.data.entries[&b("conf_k")].version;
            let key_count = final_view.data.entries.len() as u64;
            let expected_bytes = independent_logical_bytes(&final_view.data);
            let logical_bytes = if post_m.logical_bytes == final_view.data.logical_bytes {
                final_view.data.logical_bytes
            } else {
                post_m.logical_bytes
            };
            let leader_last_applied = final_view.last_applied.map(|id| id.index).unwrap_or(0);
            let wal_dir = cluster.root.path.join(format!("node-{final_leader}.raft"));

            cluster.shutdown_nodes().await;
            let (recovery_digest, recovery_active_entries, recovery_watermark_count) =
                recover_state_summary(
                    &wal_dir,
                    snap_checkpoint.as_ref(),
                    leader_last_applied,
                    limits,
                    "conflict-recover",
                )
                .await;

            ScenarioRow {
                path,
                scenario,
                status: "conflict-rejected-ok",
                initial_digest,
                before_retry_digest,
                leader_digest,
                follower_a_digest,
                follower_b_digest,
                recovery_digest,
                snapshot_version,
                key_count,
                logical_bytes,
                expected_bytes,
                version_before,
                version_after,
                dedup_hits: post_m.dedup_hits,
                dedup_conflicts: post_m.dedup_conflicts,
                dedup_window_expired: post_m.dedup_window_expired,
                dedup_evictions: post_m.dedup_evictions,
                dedup_entries: final_view.data.dedup.active.len() as u64,
                max_dedup_entries: limits.max_dedup_entries as u64,
                dedup_bytes: final_view.data.dedup.total_response_bytes as u64,
                max_dedup_bytes: limits.max_dedup_response_bytes as u64,
                watermark_clients: final_view.data.dedup.evicted_watermark.len() as u64,
                max_dedup_clients: limits.max_dedup_clients as u64,
                recovery_active_entries,
                recovery_watermark_count,
                retry_response_matched,
                conflict_rejected: conf1 && conf2,
                window_expired_rejected: false,
                rejection_no_double_count: false,
                session_seq_untokenized_ok: false,
                series_count,
                json_key_count,
                metrics_keys_match,
            }
        }
        "entry-window-eviction" => {
            let limits = DataModelLimits {
                max_dedup_entries: 4,
                max_dedup_response_bytes: 16 * 1024,
                max_dedup_clients: 16,
                ..DataModelLimits::default()
            };
            let initial_digest = fmt_digest(
                HomeKvStateMachine::with_data_limits(limits)
                    .expect("with_data_limits")
                    .state_digest()
                    .await,
            );
            let mut cluster = DedupProbeCluster::start(
                "window-evict",
                snapshot_mode.then_some(3),
                [40_000; 3],
                limits,
            )
            .await;
            let old_leader = cluster.leader().await;
            let (_, _, pre_ok, expected_names) =
                check_metrics_series(&cluster.runtimes[&old_leader].data_metrics().await, None);

            let mut snap_checkpoint = None;
            let mut snapshot_version = 0_u64;
            let mut expected_cnt = 0_i64;
            for seq in 1..=4_u64 {
                for client_id in [1_u64, 2_u64] {
                    if snapshot_mode && seq == 4 && client_id == 2 {
                        continue;
                    }
                    expected_cnt += 1;
                    let tok = IdempotencyToken {
                        client_id,
                        seq_no: seq,
                    };
                    let op = DataCommand::Incr { key: b("ev_cnt") };
                    if snapshot_mode && seq == 4 && client_id == 1 {
                        let tok_4_2 = IdempotencyToken {
                            client_id: 2,
                            seq_no: 4,
                        };
                        let (write_res, mut post_res, meta, bytes, ver) = cluster
                            .snapshot_and_purge_with_isolated_follower(
                                old_leader,
                                3,
                                Some(tok),
                                op.clone(),
                                vec![(Some(tok_4_2), op)],
                            )
                            .await;
                        assert_eq!(
                            write_res.expect("checkpoint ev_cnt"),
                            DataResponse::Int(expected_cnt)
                        );
                        expected_cnt += 1;
                        assert_eq!(
                            post_res
                                .pop()
                                .expect("post snap ev_cnt")
                                .expect("post snap incr"),
                            DataResponse::Int(expected_cnt)
                        );
                        snapshot_version = ver;
                        snap_checkpoint = Some((meta, bytes));
                    } else {
                        let res = cluster
                            .execute_authoritative(Some(tok), op)
                            .await
                            .expect("ev_cnt incr");
                        assert_eq!(res, DataResponse::Int(expected_cnt));
                    }
                }
            }

            let pre_retry_view = cluster.wait_all_converged().await;
            let before_retry_digest = fmt_digest(pre_retry_view.data.state_digest());
            let version_before = pre_retry_view.data.entries[&b("ev_cnt")].version;
            assert_eq!(
                pre_retry_view.data.dedup.client_evicted_watermark(1),
                Some(2)
            );
            assert_eq!(
                pre_retry_view.data.dedup.client_evicted_watermark(2),
                Some(2)
            );

            cluster.isolate_and_kill(old_leader).await;
            let new_leader = cluster.leader().await;

            let mut window_expired_rejected = true;
            for (client_id, seq_no) in [(1_u64, 1_u64), (1, 2), (2, 1), (2, 2)] {
                if cluster
                    .execute_authoritative(
                        Some(IdempotencyToken { client_id, seq_no }),
                        DataCommand::Incr { key: b("ev_cnt") },
                    )
                    .await
                    != Err(ReplicatedDataError::Data(
                        DataError::IdempotencyWindowExpired,
                    ))
                {
                    window_expired_rejected = false;
                }
            }

            let r_1_3 = cluster
                .execute_authoritative(
                    Some(IdempotencyToken {
                        client_id: 1,
                        seq_no: 3,
                    }),
                    DataCommand::Incr { key: b("ev_cnt") },
                )
                .await
                .ok();
            let r_2_4 = cluster
                .execute_authoritative(
                    Some(IdempotencyToken {
                        client_id: 2,
                        seq_no: 4,
                    }),
                    DataCommand::Incr { key: b("ev_cnt") },
                )
                .await
                .ok();
            let retry_response_matched =
                r_1_3 == Some(DataResponse::Int(5)) && r_2_4 == Some(DataResponse::Int(8));
            let post_m = cluster.runtimes[&new_leader].data_metrics().await;

            cluster.restart_node(old_leader, false).await;
            let final_view = cluster.wait_all_converged().await;
            let final_leader = cluster.leader().await;
            let final_followers = cluster.followers_of(final_leader);

            let leader_digest =
                fmt_digest(cluster.state_machines[&final_leader].state_digest().await);
            let follower_a_digest = fmt_digest(
                cluster.state_machines[&final_followers[0]]
                    .state_digest()
                    .await,
            );
            let follower_b_digest = fmt_digest(
                cluster.state_machines[&final_followers[1]]
                    .state_digest()
                    .await,
            );
            let (series_count, json_key_count, voters_metrics_ok) =
                check_all_voters_metrics(&cluster, &expected_names).await;
            let metrics_keys_match = pre_ok && voters_metrics_ok;

            let version_after = final_view.data.entries[&b("ev_cnt")].version;
            let key_count = final_view.data.entries.len() as u64;
            let expected_bytes = independent_logical_bytes(&final_view.data);
            let logical_bytes = if post_m.logical_bytes == final_view.data.logical_bytes {
                final_view.data.logical_bytes
            } else {
                post_m.logical_bytes
            };
            let leader_last_applied = final_view.last_applied.map(|id| id.index).unwrap_or(0);
            let wal_dir = cluster.root.path.join(format!("node-{final_leader}.raft"));

            cluster.shutdown_nodes().await;
            let (recovery_digest, recovery_active_entries, recovery_watermark_count) =
                recover_state_summary(
                    &wal_dir,
                    snap_checkpoint.as_ref(),
                    leader_last_applied,
                    limits,
                    "window-evict-recover",
                )
                .await;

            ScenarioRow {
                path,
                scenario,
                status: "window-eviction-ok",
                initial_digest,
                before_retry_digest,
                leader_digest,
                follower_a_digest,
                follower_b_digest,
                recovery_digest,
                snapshot_version,
                key_count,
                logical_bytes,
                expected_bytes,
                version_before,
                version_after,
                dedup_hits: post_m.dedup_hits,
                dedup_conflicts: post_m.dedup_conflicts,
                dedup_window_expired: post_m.dedup_window_expired,
                dedup_evictions: post_m.dedup_evictions,
                dedup_entries: final_view.data.dedup.active.len() as u64,
                max_dedup_entries: limits.max_dedup_entries as u64,
                dedup_bytes: final_view.data.dedup.total_response_bytes as u64,
                max_dedup_bytes: limits.max_dedup_response_bytes as u64,
                watermark_clients: final_view.data.dedup.evicted_watermark.len() as u64,
                max_dedup_clients: limits.max_dedup_clients as u64,
                recovery_active_entries,
                recovery_watermark_count,
                retry_response_matched,
                conflict_rejected: false,
                window_expired_rejected,
                rejection_no_double_count: false,
                session_seq_untokenized_ok: false,
                series_count,
                json_key_count,
                metrics_keys_match,
            }
        }
        "byte-and-client-cap" => {
            let limits = DataModelLimits {
                max_dedup_entries: 6,
                max_dedup_response_bytes: 256,
                max_dedup_clients: 8,
                ..DataModelLimits::default()
            };
            let initial_digest = fmt_digest(
                HomeKvStateMachine::with_data_limits(limits)
                    .expect("with_data_limits")
                    .state_digest()
                    .await,
            );
            let mut cluster = DedupProbeCluster::start(
                "byte-client-cap",
                snapshot_mode.then_some(3),
                [50_000; 3],
                limits,
            )
            .await;
            let old_leader = cluster.leader().await;
            let (_, _, pre_ok, expected_names) =
                check_metrics_series(&cluster.runtimes[&old_leader].data_metrics().await, None);

            // Phase A: Byte cap eviction + oversized direct watermark fallback.
            for seq in 1..=4_u64 {
                cluster
                    .execute_authoritative(
                        Some(IdempotencyToken {
                            client_id: 10,
                            seq_no: seq,
                        }),
                        DataCommand::GetSet {
                            key: b("gs_cap"),
                            value: vec![b'a' + (seq as u8); 80],
                        },
                    )
                    .await
                    .expect("getset byte cap");
            }
            let mid_bytes = cluster.wait_all_converged().await;
            assert!(mid_bytes.data.dedup.total_response_bytes <= 256);
            assert!(
                mid_bytes
                    .data
                    .dedup
                    .client_evicted_watermark(10)
                    .unwrap_or(0)
                    >= 2
            );

            cluster
                .execute_authoritative(
                    None,
                    DataCommand::Set {
                        key: b("big_k"),
                        value: vec![b'Z'; 600],
                        condition: SetCondition::Always,
                        ttl: TtlSpec::Clear,
                        return_prev: false,
                    },
                )
                .await
                .expect("seed big_k");
            let oversized_tok = IdempotencyToken {
                client_id: 20,
                seq_no: 1,
            };
            let oversized_op = DataCommand::GetSet {
                key: b("big_k"),
                value: b("tiny"),
            };
            assert_eq!(
                cluster
                    .execute_authoritative(Some(oversized_tok), oversized_op.clone())
                    .await
                    .expect("oversized getset"),
                DataResponse::PrevValue(Some(DataValue::Bytes(vec![b'Z'; 600])))
            );

            let exp_byte_evicted = cluster
                .execute_authoritative(
                    Some(IdempotencyToken {
                        client_id: 10,
                        seq_no: 1,
                    }),
                    DataCommand::GetSet {
                        key: b("gs_cap"),
                        value: vec![b'b'; 80],
                    },
                )
                .await
                == Err(ReplicatedDataError::Data(
                    DataError::IdempotencyWindowExpired,
                ));
            let exp_oversized = cluster
                .execute_authoritative(Some(oversized_tok), oversized_op)
                .await
                == Err(ReplicatedDataError::Data(
                    DataError::IdempotencyWindowExpired,
                ));

            // Phase B: Ephemeral client watermark FIFO cap across 20 clients (100..120).
            let mut snap_checkpoint = None;
            let mut snapshot_version = 0_u64;
            if snapshot_mode {
                for cid in 100..115_u64 {
                    cluster
                        .execute_authoritative(
                            Some(IdempotencyToken {
                                client_id: cid,
                                seq_no: 1,
                            }),
                            DataCommand::Incr {
                                key: b("client_cnt"),
                            },
                        )
                        .await
                        .expect("client churn incr");
                }
                let post_ops: Vec<_> = (116..120_u64)
                    .map(|cid| {
                        (
                            Some(IdempotencyToken {
                                client_id: cid,
                                seq_no: 1,
                            }),
                            DataCommand::Incr {
                                key: b("client_cnt"),
                            },
                        )
                    })
                    .collect();
                let (write_res, post_res, meta, bytes, ver) = cluster
                    .snapshot_and_purge_with_isolated_follower(
                        old_leader,
                        3,
                        Some(IdempotencyToken {
                            client_id: 115,
                            seq_no: 1,
                        }),
                        DataCommand::Incr {
                            key: b("client_cnt"),
                        },
                        post_ops,
                    )
                    .await;
                assert_eq!(
                    write_res.expect("checkpoint client_cnt"),
                    DataResponse::Int(16)
                );
                assert_eq!(post_res.len(), 4);
                for res in post_res {
                    res.expect("post snap client churn incr");
                }
                snapshot_version = ver;
                snap_checkpoint = Some((meta, bytes));
            } else {
                for cid in 100..120_u64 {
                    cluster
                        .execute_authoritative(
                            Some(IdempotencyToken {
                                client_id: cid,
                                seq_no: 1,
                            }),
                            DataCommand::Incr {
                                key: b("client_cnt"),
                            },
                        )
                        .await
                        .expect("client churn incr");
                }
            }

            let pre_retry_view = cluster.wait_all_converged().await;
            let before_retry_digest = fmt_digest(pre_retry_view.data.state_digest());
            let version_before = pre_retry_view.data.entries[&b("client_cnt")].version;
            assert_eq!(pre_retry_view.data.dedup.evicted_watermark.len(), 8);

            cluster.isolate_and_kill(old_leader).await;
            let new_leader = cluster.leader().await;

            // Client 110 is retained in the 8-client watermark FIFO (106..=113); 119 is active.
            let exp_client_evicted = cluster
                .execute_authoritative(
                    Some(IdempotencyToken {
                        client_id: 110,
                        seq_no: 1,
                    }),
                    DataCommand::Incr {
                        key: b("client_cnt"),
                    },
                )
                .await
                == Err(ReplicatedDataError::Data(
                    DataError::IdempotencyWindowExpired,
                ));
            let retry_response_matched = cluster
                .execute_authoritative(
                    Some(IdempotencyToken {
                        client_id: 119,
                        seq_no: 1,
                    }),
                    DataCommand::Incr {
                        key: b("client_cnt"),
                    },
                )
                .await
                .ok()
                == Some(DataResponse::Int(20));

            let window_expired_rejected = exp_byte_evicted && exp_oversized && exp_client_evicted;
            let post_m = cluster.runtimes[&new_leader].data_metrics().await;

            cluster.restart_node(old_leader, false).await;
            let final_view = cluster.wait_all_converged().await;
            let final_leader = cluster.leader().await;
            let final_followers = cluster.followers_of(final_leader);

            let leader_digest =
                fmt_digest(cluster.state_machines[&final_leader].state_digest().await);
            let follower_a_digest = fmt_digest(
                cluster.state_machines[&final_followers[0]]
                    .state_digest()
                    .await,
            );
            let follower_b_digest = fmt_digest(
                cluster.state_machines[&final_followers[1]]
                    .state_digest()
                    .await,
            );
            let (series_count, json_key_count, voters_metrics_ok) =
                check_all_voters_metrics(&cluster, &expected_names).await;
            let metrics_keys_match = pre_ok && voters_metrics_ok;

            let version_after = final_view.data.entries[&b("client_cnt")].version;
            let key_count = final_view.data.entries.len() as u64;
            let expected_bytes = independent_logical_bytes(&final_view.data);
            let logical_bytes = if post_m.logical_bytes == final_view.data.logical_bytes {
                final_view.data.logical_bytes
            } else {
                post_m.logical_bytes
            };
            let leader_last_applied = final_view.last_applied.map(|id| id.index).unwrap_or(0);
            let wal_dir = cluster.root.path.join(format!("node-{final_leader}.raft"));

            cluster.shutdown_nodes().await;
            let (recovery_digest, recovery_active_entries, recovery_watermark_count) =
                recover_state_summary(
                    &wal_dir,
                    snap_checkpoint.as_ref(),
                    leader_last_applied,
                    limits,
                    "byte-client-recover",
                )
                .await;

            ScenarioRow {
                path,
                scenario,
                status: "caps-enforced-ok",
                initial_digest,
                before_retry_digest,
                leader_digest,
                follower_a_digest,
                follower_b_digest,
                recovery_digest,
                snapshot_version,
                key_count,
                logical_bytes,
                expected_bytes,
                version_before,
                version_after,
                dedup_hits: post_m.dedup_hits,
                dedup_conflicts: post_m.dedup_conflicts,
                dedup_window_expired: post_m.dedup_window_expired,
                dedup_evictions: post_m.dedup_evictions,
                dedup_entries: final_view.data.dedup.active.len() as u64,
                max_dedup_entries: limits.max_dedup_entries as u64,
                dedup_bytes: final_view.data.dedup.total_response_bytes as u64,
                max_dedup_bytes: limits.max_dedup_response_bytes as u64,
                watermark_clients: final_view.data.dedup.evicted_watermark.len() as u64,
                max_dedup_clients: limits.max_dedup_clients as u64,
                recovery_active_entries,
                recovery_watermark_count,
                retry_response_matched,
                conflict_rejected: false,
                window_expired_rejected,
                rejection_no_double_count: false,
                session_seq_untokenized_ok: false,
                series_count,
                json_key_count,
                metrics_keys_match,
            }
        }
        "fixed-metrics-series" => {
            let limits = DataModelLimits {
                max_dedup_entries: 8,
                max_dedup_response_bytes: 4 * 1024,
                max_dedup_clients: 16,
                max_collection_elements: 3,
                ..DataModelLimits::default()
            };
            let initial_digest = fmt_digest(
                HomeKvStateMachine::with_data_limits(limits)
                    .expect("with_data_limits")
                    .state_digest()
                    .await,
            );
            let mut cluster = DedupProbeCluster::start(
                "metrics-series",
                snapshot_mode.then_some(3),
                [10_000; 3],
                limits,
            )
            .await;
            let old_leader = cluster.leader().await;
            let (_, _, pre_ok, expected_names) =
                check_metrics_series(&cluster.runtimes[&old_leader].data_metrics().await, None);

            // Populate all 6 data types + lazy/active TTL + CAS + deterministic error counters.
            for op in [
                DataCommand::Set {
                    key: b("obs_bytes"),
                    value: b("hello"),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                },
                DataCommand::IncrBy {
                    key: b("obs_int"),
                    delta: 10,
                },
                DataCommand::IncrBy {
                    key: b("obs_max"),
                    delta: i64::MAX,
                },
                DataCommand::HSet {
                    key: b("obs_hash"),
                    entries: vec![(b("f"), b("1"))],
                },
                DataCommand::RPush {
                    key: b("obs_list"),
                    values: vec![b("a")],
                },
                DataCommand::SAdd {
                    key: b("obs_set"),
                    members: vec![b("m1")],
                },
                DataCommand::ZAdd {
                    key: b("obs_zset"),
                    options: ZAddOptions::default(),
                    items: vec![(TotalF64::new(1.5).expect("finite score"), b("z1"))],
                },
            ] {
                cluster
                    .execute_authoritative(None, op)
                    .await
                    .expect("seed 6-type key");
            }

            for k in ["lazy_1", "act_1", "act_2"] {
                cluster
                    .execute_authoritative(
                        None,
                        DataCommand::Set {
                            key: b(k),
                            value: b("v"),
                            condition: SetCondition::Always,
                            ttl: TtlSpec::RelativeMs(500),
                            return_prev: false,
                        },
                    )
                    .await
                    .expect("seed ttl key");
            }
            cluster.set_all_clocks(11_000);
            assert_eq!(
                cluster
                    .execute_authoritative(
                        None,
                        DataCommand::Del {
                            key: b("lazy_1"),
                            condition: DeleteCondition::Always,
                            return_prev: false,
                        },
                    )
                    .await
                    .expect("lazy expiry del"),
                DataResponse::Mutation(MutationResult {
                    applied: false,
                    version: 0,
                    prev_value: None,
                })
            );
            let mut rng = SeededRng::new(0x1234);
            let cur_leader = cluster.leader().await;
            assert_eq!(
                cluster.runtimes[&cur_leader]
                    .sweep_expired_once(10, &mut rng)
                    .await
                    .expect("active sweep"),
                2
            );

            for op in [
                DataCommand::Set {
                    key: b("cas_k"),
                    value: b("1"),
                    condition: SetCondition::IfAbsent,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                },
                DataCommand::Set {
                    key: b("cas_k"),
                    value: b("2"),
                    condition: SetCondition::IfVersion(1),
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                },
                DataCommand::Set {
                    key: b("cas_k"),
                    value: b("nope"),
                    condition: SetCondition::IfVersion(99),
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                },
            ] {
                cluster
                    .execute_authoritative(None, op)
                    .await
                    .expect("cas op");
            }
            assert_eq!(
                cluster
                    .execute_authoritative(None, DataCommand::Incr { key: b("obs_hash") })
                    .await,
                Err(ReplicatedDataError::Data(DataError::WrongType))
            );
            assert_eq!(
                cluster
                    .execute_authoritative(None, DataCommand::Incr { key: b("obs_max") })
                    .await,
                Err(ReplicatedDataError::Data(DataError::IntegerOverflow))
            );
            assert!(matches!(
                cluster
                    .execute_authoritative(
                        None,
                        DataCommand::SAdd {
                            key: b("obs_set"),
                            members: vec![b("m2"), b("m3"), b("m4")],
                        },
                    )
                    .await,
                Err(ReplicatedDataError::Data(DataError::LimitExceeded(_)))
            ));

            // Multi-key churn: 200 distinct bulk keys.
            cluster.set_all_clocks(12_000);
            for chunk in 0..2_u32 {
                let mut mutations = Vec::with_capacity(100);
                for offset in 0..100_u32 {
                    let idx = chunk * 100 + offset;
                    mutations.push(RaftMutation::Set {
                        key: format!("bulk-{idx:04}").into_bytes(),
                        value: b("x"),
                    });
                }
                cluster.write_raw_batch(mutations).await;
            }

            // Multi-client churn: 30 distinct clients (1000..1030).
            let mut snap_checkpoint = None;
            let mut snapshot_version = 0_u64;
            if snapshot_mode {
                for cid in 1000..1020_u64 {
                    cluster
                        .execute_authoritative(
                            Some(IdempotencyToken {
                                client_id: cid,
                                seq_no: 1,
                            }),
                            DataCommand::Incr {
                                key: b("churn_cnt"),
                            },
                        )
                        .await
                        .expect("client churn incr");
                }
                let post_ops: Vec<_> = (1021..1030_u64)
                    .map(|cid| {
                        (
                            Some(IdempotencyToken {
                                client_id: cid,
                                seq_no: 1,
                            }),
                            DataCommand::Incr {
                                key: b("churn_cnt"),
                            },
                        )
                    })
                    .collect();
                let (write_res, post_res, meta, bytes, ver) = cluster
                    .snapshot_and_purge_with_isolated_follower(
                        old_leader,
                        3,
                        Some(IdempotencyToken {
                            client_id: 1020,
                            seq_no: 1,
                        }),
                        DataCommand::Incr {
                            key: b("churn_cnt"),
                        },
                        post_ops,
                    )
                    .await;
                assert_eq!(
                    write_res.expect("checkpoint churn_cnt"),
                    DataResponse::Int(21)
                );
                assert_eq!(post_res.len(), 9);
                for res in post_res {
                    res.expect("post snap client churn incr");
                }
                snapshot_version = ver;
                snap_checkpoint = Some((meta, bytes));
            } else {
                for cid in 1000..1030_u64 {
                    cluster
                        .execute_authoritative(
                            Some(IdempotencyToken {
                                client_id: cid,
                                seq_no: 1,
                            }),
                            DataCommand::Incr {
                                key: b("churn_cnt"),
                            },
                        )
                        .await
                        .expect("client churn incr");
                }
            }

            let pre_retry_view = cluster.wait_all_converged().await;
            let before_retry_digest = fmt_digest(pre_retry_view.data.state_digest());
            let version_before = pre_retry_view.data.entries[&b("churn_cnt")].version;

            cluster.isolate_and_kill(old_leader).await;
            let new_leader = cluster.leader().await;

            let retry_response_matched = cluster
                .execute_authoritative(
                    Some(IdempotencyToken {
                        client_id: 1029,
                        seq_no: 1,
                    }),
                    DataCommand::Incr {
                        key: b("churn_cnt"),
                    },
                )
                .await
                .ok()
                == Some(DataResponse::Int(30));
            let conflict_rejected = cluster
                .execute_authoritative(
                    Some(IdempotencyToken {
                        client_id: 1029,
                        seq_no: 1,
                    }),
                    DataCommand::Decr {
                        key: b("churn_cnt"),
                    },
                )
                .await
                == Err(ReplicatedDataError::Data(DataError::IdempotencyConflict));
            let window_expired_rejected = cluster
                .execute_authoritative(
                    Some(IdempotencyToken {
                        client_id: 1010,
                        seq_no: 1,
                    }),
                    DataCommand::Incr {
                        key: b("churn_cnt"),
                    },
                )
                .await
                == Err(ReplicatedDataError::Data(
                    DataError::IdempotencyWindowExpired,
                ));

            let post_m = cluster.runtimes[&new_leader].data_metrics().await;

            cluster.restart_node(old_leader, false).await;
            let final_view = cluster.wait_all_converged().await;
            let final_leader = cluster.leader().await;
            let final_followers = cluster.followers_of(final_leader);

            let leader_digest =
                fmt_digest(cluster.state_machines[&final_leader].state_digest().await);
            let follower_a_digest = fmt_digest(
                cluster.state_machines[&final_followers[0]]
                    .state_digest()
                    .await,
            );
            let follower_b_digest = fmt_digest(
                cluster.state_machines[&final_followers[1]]
                    .state_digest()
                    .await,
            );
            let (series_count, json_key_count, voters_metrics_ok) =
                check_all_voters_metrics(&cluster, &expected_names).await;
            let expected_bytes = independent_logical_bytes(&final_view.data);
            let metrics_values_ok = post_m.keys_bytes == 202
                && post_m.keys_int64 == 3
                && post_m.keys_hash == 1
                && post_m.keys_list == 1
                && post_m.keys_set == 1
                && post_m.keys_zset == 1
                && post_m.logical_bytes == expected_bytes
                && post_m.lazy_expirations == 1
                && post_m.active_expirations == 2
                && post_m.cas_attempts == 3
                && post_m.cas_succeeded == 2
                && post_m.cas_rejected == 1
                && post_m.wrong_type_errors == 1
                && post_m.overflow_errors == 1
                && post_m.limit_exceeded_errors == 1
                && post_m.dedup_entries == 8
                && post_m.dedup_hits == 1
                && post_m.dedup_conflicts == 1
                && post_m.dedup_window_expired == 1
                && post_m.dedup_evictions == 22;
            let metrics_keys_match = pre_ok && voters_metrics_ok && metrics_values_ok;

            let version_after = final_view.data.entries[&b("churn_cnt")].version;
            let key_count = final_view.data.entries.len() as u64;
            let logical_bytes = if post_m.logical_bytes == final_view.data.logical_bytes {
                final_view.data.logical_bytes
            } else {
                post_m.logical_bytes
            };
            let leader_last_applied = final_view.last_applied.map(|id| id.index).unwrap_or(0);
            let wal_dir = cluster.root.path.join(format!("node-{final_leader}.raft"));

            cluster.shutdown_nodes().await;
            let (recovery_digest, recovery_active_entries, recovery_watermark_count) =
                recover_state_summary(
                    &wal_dir,
                    snap_checkpoint.as_ref(),
                    leader_last_applied,
                    limits,
                    "metrics-recover",
                )
                .await;

            ScenarioRow {
                path,
                scenario,
                status: "metrics-cardinality-ok",
                initial_digest,
                before_retry_digest,
                leader_digest,
                follower_a_digest,
                follower_b_digest,
                recovery_digest,
                snapshot_version,
                key_count,
                logical_bytes,
                expected_bytes,
                version_before,
                version_after,
                dedup_hits: post_m.dedup_hits,
                dedup_conflicts: post_m.dedup_conflicts,
                dedup_window_expired: post_m.dedup_window_expired,
                dedup_evictions: post_m.dedup_evictions,
                dedup_entries: final_view.data.dedup.active.len() as u64,
                max_dedup_entries: limits.max_dedup_entries as u64,
                dedup_bytes: final_view.data.dedup.total_response_bytes as u64,
                max_dedup_bytes: limits.max_dedup_response_bytes as u64,
                watermark_clients: final_view.data.dedup.evicted_watermark.len() as u64,
                max_dedup_clients: limits.max_dedup_clients as u64,
                recovery_active_entries,
                recovery_watermark_count,
                retry_response_matched,
                conflict_rejected,
                window_expired_rejected,
                rejection_no_double_count: false,
                session_seq_untokenized_ok: false,
                series_count,
                json_key_count,
                metrics_keys_match,
            }
        }
        other => panic!("unexpected scenario {other}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nomos_idempotency_and_metrics_observations() {
    let out_dir = std::env::var("NOMOS_OUTPUT").expect("NOMOS_OUTPUT must be set");
    verify_data_limits_constructors().await;

    let paths = ["wal-failover", "snapshot-v2-install"];
    let scenarios = [
        "non-idempotent-retry",
        "cached-rejection-retry",
        "payload-conflict",
        "entry-window-eviction",
        "byte-and-client-cap",
        "fixed-metrics-series",
    ];

    let mut rows = Vec::with_capacity(paths.len() * scenarios.len());
    for path in paths {
        for scenario in scenarios {
            rows.push(run_cell(path, scenario).await.to_edn());
        }
    }

    let body = format!("[\n{}\n]\n", rows.join("\n"));
    fs::write(
        Path::new(&out_dir).join("idempotency_and_metrics.edn"),
        body,
    )
    .expect("write idempotency_and_metrics.edn");
}
