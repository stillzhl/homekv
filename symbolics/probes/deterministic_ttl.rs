use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use homekv::data_model::{
    BytesMetaView, Clock, DataCommand, DataResponse, DataValue, IdempotencyToken, MutationResult,
    ProposalClock, SeededRng, SetCondition, ShardData, SimClock, TotalF64, TtlSpec, ZAddOptions,
};
use homekv::raft::{
    execute_replicated_data_with_clock, HomeKvRaftConfig, HomeKvStateMachine, RaftCommand,
    RaftNode, RaftNodeId, RaftResponse, ReplicatedDataError, ReplicatedDataRuntime,
    StateMachineViewV2,
};
use homekv::raft_network::HomeKvRaftNetworkFactory;
use homekv::raft_storage::{HomeKvRaftLogStore, RaftWalConfig};
use homekv::raft_transport::{BootstrapNode, TestLinkController, ThreeNodeBootstrap};
use openraft::error::{CheckIsLeaderError, InitializeError, RaftError};
use openraft::raft::Raft;
use openraft::storage::{RaftLogStorage, RaftStateMachine};
use openraft::{
    Config, Entry, EntryPayload, RaftLogReader, ServerState, SnapshotMeta, SnapshotPolicy,
    StorageError, StorageIOError,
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
            "homekv-nomos-deterministic-ttl-{}-{}-{id}",
            std::process::id(),
            label
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).expect("create deterministic_ttl probe dir");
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

fn set_ttl_cmd(key: &str, value: &str, condition: SetCondition, ttl: TtlSpec) -> DataCommand {
    DataCommand::Set {
        key: b(key),
        value: b(value),
        condition,
        ttl,
        return_prev: false,
    }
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

struct TtlCluster {
    root: ProbeDir,
    cluster_name: String,
    links: TestLinkController,
    factories: BTreeMap<RaftNodeId, HomeKvRaftNetworkFactory>,
    nodes: BTreeMap<RaftNodeId, Raft<HomeKvRaftConfig>>,
    state_machines: BTreeMap<RaftNodeId, HomeKvStateMachine>,
    stores: BTreeMap<RaftNodeId, HomeKvRaftLogStore>,
    clocks: BTreeMap<RaftNodeId, Arc<SimClock>>,
    runtimes: BTreeMap<RaftNodeId, ReplicatedDataRuntime>,
}

impl TtlCluster {
    fn node_config(cluster_name: &str, enable_elect: bool) -> Arc<Config> {
        Arc::new(
            Config {
                cluster_name: cluster_name.to_string(),
                heartbeat_interval: 25,
                election_timeout_min: 120,
                election_timeout_max: 240,
                enable_elect,
                snapshot_policy: SnapshotPolicy::Never,
                snapshot_max_chunk_size: 128,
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
    ) -> Self {
        let root = ProbeDir::new(tag);
        let port_base = 29_000 + ((PORT_SEQ.fetch_add(1, Ordering::Relaxed) % 200) * 10) as u16;
        let cluster_name = format!("homekv-nomos-ttl-{tag}-{port_base}");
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
            let factory = HomeKvRaftNetworkFactory::new(id, bootstrap.clone(), 32, links.clone())
                .expect("raft network factory");
            let store = HomeKvRaftLogStore::open_with_config(
                root.path.join(format!("node-{id}.raft")),
                RaftWalConfig::default(),
            )
            .expect("open WAL store");
            let sm = HomeKvStateMachine::open(root.path.join(format!("node-{id}.snapshot")))
                .expect("open state machine");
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

    fn last_log_index(&self, node_id: RaftNodeId) -> u64 {
        self.nodes[&node_id]
            .metrics()
            .borrow()
            .last_log_index
            .unwrap_or(0)
    }

    async fn execute_authoritative(
        &self,
        op: DataCommand,
    ) -> Result<DataResponse, ReplicatedDataError> {
        self.execute_authoritative_tok(None, op).await
    }

    async fn execute_authoritative_tok(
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

    async fn sweep_authoritative(
        &self,
        max_batch: usize,
        rng: &mut SeededRng,
    ) -> Result<u64, ReplicatedDataError> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let leader = self.leader().await;
            let mut probe_rng = *rng;
            match self.runtimes[&leader]
                .sweep_expired_once(max_batch, &mut probe_rng)
                .await
            {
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
                other => {
                    *rng = probe_rng;
                    return other;
                }
            }
        }
    }

    async fn snapshot_and_purge_with_isolated_follower(
        &self,
        leader_id: RaftNodeId,
        isolated_id: RaftNodeId,
        write_token: Option<IdempotencyToken>,
        write_op: DataCommand,
        post_snap_op: Option<DataCommand>,
    ) -> (SnapshotMeta<RaftNodeId, RaftNode>, Vec<u8>, u64) {
        for peer in 1..=3_u64 {
            if peer != isolated_id {
                self.links.partition_bidirectional(isolated_id, peer);
            }
        }

        self.runtimes[&leader_id]
            .execute(write_token, write_op)
            .await
            .expect("quorum write while follower isolated");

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

        if let Some(op) = post_snap_op {
            self.runtimes[&leader_id]
                .execute(None, op)
                .await
                .expect("post-snapshot quorum write while follower isolated");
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

        (snap_meta, snap_bytes, snap_version)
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
        let sm = HomeKvStateMachine::open(self.root.path.join(format!("node-{node_id}.snapshot")))
            .expect("reopen state machine");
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

    async fn wait_nodes_converged(&self, ids: &[RaftNodeId]) -> StateMachineViewV2 {
        let leader = self.leader().await;
        let expected = self.state_machines[&leader].view_v2().await;
        assert!(expected.data.validate_structural().is_ok());
        let target_idx = expected.last_applied.map(|id| id.index).unwrap_or(0);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        for &id in ids {
            let sm = &self.state_machines[&id];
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

    async fn wait_all_converged(&self) -> StateMachineViewV2 {
        let all_ids: Vec<RaftNodeId> = self.nodes.keys().copied().collect();
        self.wait_nodes_converged(&all_ids).await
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

struct ScenarioRow {
    mode: &'static str,
    scenario: &'static str,
    status: &'static str,
    initial_digest: String,
    leader_digest: String,
    follower_a_digest: String,
    follower_b_digest: String,
    dst_replay_digest: String,
    initial_clock_ms: u64,
    command_ts_ms: u64,
    logical_clock_ms: u64,
    leader_clock_monotonic: bool,
    snapshot_version: u64,
    key_count: u64,
    logical_bytes: u64,
    expected_bytes: u64,
    read_barrier_committed: bool,
    key_live: bool,
    zombie_resurrected: bool,
    cas_stale_applied: bool,
    cas_absent_applied: bool,
    cas_final_version: u64,
    lazy_expirations: u64,
    active_expirations: u64,
    kept_key_live: bool,
    dst_seed_diverged: bool,
}

impl ScenarioRow {
    fn to_edn(&self) -> String {
        format!(
            "{{:mode {} :scenario {} :status {} :initial-digest {} :leader-digest {} :follower-a-digest {} :follower-b-digest {} :dst-replay-digest {} :initial-clock-ms {} :command-ts-ms {} :logical-clock-ms {} :leader-clock-monotonic {} :snapshot-version {} :key-count {} :logical-bytes {} :expected-bytes {} :read-barrier-committed {} :key-live {} :zombie-resurrected {} :cas-stale-applied {} :cas-absent-applied {} :cas-final-version {} :lazy-expirations {} :active-expirations {} :kept-key-live {} :dst-seed-diverged {}}}",
            edn_str(self.mode),
            edn_str(self.scenario),
            edn_str(self.status),
            edn_str(&self.initial_digest),
            edn_str(&self.leader_digest),
            edn_str(&self.follower_a_digest),
            edn_str(&self.follower_b_digest),
            edn_str(&self.dst_replay_digest),
            self.initial_clock_ms,
            self.command_ts_ms,
            self.logical_clock_ms,
            self.leader_clock_monotonic,
            self.snapshot_version,
            self.key_count,
            self.logical_bytes,
            self.expected_bytes,
            self.read_barrier_committed,
            self.key_live,
            self.zombie_resurrected,
            self.cas_stale_applied,
            self.cas_absent_applied,
            self.cas_final_version,
            self.lazy_expirations,
            self.active_expirations,
            self.kept_key_live,
            self.dst_seed_diverged,
        )
    }
}

async fn recover_digest(
    wal_dir: &Path,
    snap_checkpoint: Option<&(SnapshotMeta<RaftNodeId, RaftNode>, Vec<u8>)>,
    leader_last_applied: u64,
    recovery_tag: &str,
) -> String {
    if let Some((snap_meta, snap_bytes)) = snap_checkpoint {
        let dir = ProbeDir::new(recovery_tag);
        let snap_path = dir.path.join("recovery.snapshot");
        let mut sm = HomeKvStateMachine::open(&snap_path).expect("open recovery sm");
        stream_install_snapshot(&mut sm, snap_meta, snap_bytes)
            .await
            .expect("stream install snapshot for recovery");
        drop(sm);
        let mut reopened = HomeKvStateMachine::open(&snap_path).expect("reopen snapshot v2");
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
        fmt_digest(reopened.state_digest().await)
    } else {
        let wal: Vec<_> = read_wal_from(wal_dir, 1)
            .await
            .into_iter()
            .filter(|e| e.log_id.index <= leader_last_applied)
            .collect();
        let mut sm = HomeKvStateMachine::default();
        sm.apply(wal).await.expect("replay full WAL");
        fmt_digest(sm.state_digest().await)
    }
}

struct DstRunSummary {
    initial_digest: String,
    leader_digest: String,
    follower_a_digest: String,
    follower_b_digest: String,
    replay_digest: String,
    command_ts_ms: u64,
    logical_clock_ms: u64,
    snapshot_version: u64,
    key_count: u64,
    logical_bytes: u64,
    expected_bytes: u64,
    lazy_expirations: u64,
    active_expirations: u64,
    monotonic_ok: bool,
}

async fn run_dst_schedule(tag: &str, seed: u64, snapshot_failover: bool) -> DstRunSummary {
    let mut cluster = TtlCluster::start(tag, snapshot_failover.then_some(3), [10_000; 3]).await;
    let initial_digest = fmt_digest(HomeKvStateMachine::default().state_digest().await);
    let mut leader = cluster.leader().await;
    let mut rng = SeededRng::new(seed);
    let mut snap_checkpoint: Option<(SnapshotMeta<RaftNodeId, RaftNode>, Vec<u8>)> = None;
    let mut snapshot_version = 0_u64;
    let mut prev_ts = 10_000_u64;
    let mut monotonic_ok = true;

    for step in 0..24_u64 {
        let now = 10_000 + step * 150;
        cluster.set_all_clocks(now);
        let key = format!("dst-k-{}", rng.gen_range(8));
        let tok = if step % 3 == 0 {
            Some(IdempotencyToken {
                client_id: (rng.gen_range(3) + 1) as u64,
                seq_no: step + 1,
            })
        } else {
            None
        };

        let op = match step % 6 {
            0 => set_ttl_cmd(
                &key,
                &format!("v-{step}"),
                SetCondition::Always,
                TtlSpec::RelativeMs(350),
            ),
            1 => set_ttl_cmd(
                &key,
                &format!("nx-{step}"),
                SetCondition::IfAbsent,
                TtlSpec::AbsoluteMs(now + 500),
            ),
            2 => DataCommand::HSet {
                key: format!("h-{}", rng.gen_range(4)).into_bytes(),
                entries: vec![(b("f"), format!("hv-{step}").into_bytes())],
            },
            3 => DataCommand::PExpire {
                key: format!("h-{}", rng.gen_range(4)).into_bytes(),
                milliseconds: 300,
            },
            4 => DataCommand::Get { key: b(&key) },
            _ => DataCommand::ZAdd {
                key: format!("z-{}", rng.gen_range(3)).into_bytes(),
                options: ZAddOptions::default(),
                items: vec![(TotalF64::new((step as f64) * 1.5).unwrap(), b("m"))],
            },
        };

        if snapshot_failover && step == 12 {
            let followers = cluster.followers_of(leader);
            let isolated = 3_u64;
            let (meta, bytes, ver) = cluster
                .snapshot_and_purge_with_isolated_follower(leader, isolated, tok, op, None)
                .await;
            snapshot_version = ver;
            snap_checkpoint = Some((meta, bytes));

            let pre_failover_clock = cluster.state_machines[&leader].logical_clock_ms().await;
            if pre_failover_clock < prev_ts {
                monotonic_ok = false;
            }
            prev_ts = pre_failover_clock;

            for &f in &followers {
                cluster.clocks[&f].set_ms(9_000);
            }
            cluster.isolate_and_kill(leader).await;
            let new_leader = cluster.leader().await;
            let synced = cluster.runtimes[&new_leader].sync_proposal_floor().await;
            if synced < prev_ts {
                monotonic_ok = false;
            }
            leader = new_leader;
        } else {
            let _ = cluster.execute_authoritative_tok(tok, op).await;
            let cur_leader = cluster.leader().await;
            let cur_ts = cluster.runtimes[&cur_leader]
                .proposal_clock()
                .last_stamped_ms();
            if cur_ts < prev_ts {
                monotonic_ok = false;
            }
            prev_ts = cur_ts;
            if step % 4 == 3 {
                let _ = cluster
                    .sweep_authoritative(3, &mut rng)
                    .await
                    .expect("dst sweep");
            }
        }
    }

    cluster.set_all_clocks(20_000);
    let _ = cluster
        .sweep_authoritative(4, &mut rng)
        .await
        .expect("final dst sweep");
    if snapshot_failover {
        let missing_id = (1..=3_u64)
            .find(|id| !cluster.nodes.contains_key(id))
            .expect("killed old leader");
        cluster.restart_node(missing_id, false).await;
    }
    let final_view = cluster.wait_all_converged().await;
    let final_leader = cluster.leader().await;
    let followers = cluster.followers_of(final_leader);

    let leader_digest = fmt_digest(cluster.state_machines[&final_leader].state_digest().await);
    let follower_a_digest = fmt_digest(cluster.state_machines[&followers[0]].state_digest().await);
    let follower_b_digest = fmt_digest(cluster.state_machines[&followers[1]].state_digest().await);

    let metrics = cluster.state_machines[&final_leader].data_metrics().await;
    let command_ts_ms = cluster.runtimes[&final_leader]
        .proposal_clock()
        .last_stamped_ms();
    let logical_clock_ms = final_view.data.logical_clock_ms;
    let expected_bytes = independent_logical_bytes(&final_view.data);
    let logical_bytes = if metrics.logical_bytes == final_view.data.logical_bytes {
        final_view.data.logical_bytes
    } else {
        metrics.logical_bytes
    };
    let key_count = final_view.data.entries.len() as u64;
    let leader_last_applied = final_view.last_applied.map(|id| id.index).unwrap_or(0);
    let wal_dir = cluster.root.path.join(format!("node-{final_leader}.raft"));

    cluster.shutdown_nodes().await;
    let replay_digest = recover_digest(
        &wal_dir,
        snap_checkpoint.as_ref(),
        leader_last_applied,
        "dst-recover",
    )
    .await;

    DstRunSummary {
        initial_digest,
        leader_digest,
        follower_a_digest,
        follower_b_digest,
        replay_digest,
        command_ts_ms,
        logical_clock_ms,
        snapshot_version,
        key_count,
        logical_bytes,
        expected_bytes,
        lazy_expirations: metrics.lazy_expirations,
        active_expirations: metrics.active_expirations,
        monotonic_ok: monotonic_ok && command_ts_ms >= prev_ts,
    }
}

async fn run_cell(mode: &'static str, scenario: &'static str) -> ScenarioRow {
    let snapshot_mode = mode == "snapshot-v2-failover";
    let empty_digest = fmt_digest(HomeKvStateMachine::default().state_digest().await);

    match scenario {
        "clock-skew-monotonic" => {
            const TEN_HOURS_MS: u64 = 10 * 3_600 * 1_000;
            const BASE_TS: u64 = 100_000_000;
            let mut cluster =
                TtlCluster::start("clock-skew", snapshot_mode.then_some(3), [BASE_TS; 3]).await;
            let old_leader = cluster.leader().await;
            let followers = cluster.followers_of(old_leader);
            let fast_follower = followers[0];
            let slow_follower = if snapshot_mode { 3 } else { followers[1] };

            cluster.clocks[&old_leader].set_ms(BASE_TS);
            cluster.clocks[&fast_follower].set_ms(BASE_TS + TEN_HOURS_MS);
            cluster.clocks[&slow_follower].set_ms(BASE_TS - TEN_HOURS_MS);

            let mut monotonic_ok = true;
            if !matches!(
                cluster.runtimes[&fast_follower]
                    .execute(None, DataCommand::Get { key: b("k_mono_1") })
                    .await,
                Err(ReplicatedDataError::NotLeader { .. })
            ) || cluster.runtimes[&fast_follower]
                .proposal_clock()
                .last_stamped_ms()
                != 0
            {
                monotonic_ok = false;
            }

            let old_rt = cluster.runtimes[&old_leader].clone();
            old_rt
                .execute(
                    None,
                    set_ttl_cmd(
                        "k_mono_1",
                        "v1",
                        SetCondition::Always,
                        TtlSpec::RelativeMs(10_000),
                    ),
                )
                .await
                .expect("write k_mono_1");
            let ts1 = old_rt.proposal_clock().last_stamped_ms();

            // Backward wall-clock jump on active leader (-1_000_000 ms).
            cluster.clocks[&old_leader].set_ms(BASE_TS - 1_000_000);
            old_rt
                .execute(
                    None,
                    set_ttl_cmd(
                        "k_mono_2",
                        "v2",
                        SetCondition::Always,
                        TtlSpec::RelativeMs(5_000),
                    ),
                )
                .await
                .expect("write k_mono_2");
            let ts2 = old_rt.proposal_clock().last_stamped_ms();
            if ts2 < ts1 {
                monotonic_ok = false;
            }

            cluster.clocks[&old_leader].set_ms(BASE_TS + 1_000);
            let k3_op = set_ttl_cmd(
                "k_mono_3",
                "v3",
                SetCondition::Always,
                TtlSpec::RelativeMs(20_000),
            );
            let mut snap_checkpoint = None;
            let mut snapshot_version = 0_u64;
            if snapshot_mode {
                let (meta, bytes, ver) = cluster
                    .snapshot_and_purge_with_isolated_follower(
                        old_leader,
                        slow_follower,
                        None,
                        k3_op,
                        None,
                    )
                    .await;
                snapshot_version = ver;
                snap_checkpoint = Some((meta, bytes));
            } else {
                old_rt.execute(None, k3_op).await.expect("write k_mono_3");
            }
            let ts3 = old_rt.proposal_clock().last_stamped_ms();
            if ts3 < ts2 {
                monotonic_ok = false;
            }
            cluster.wait_all_converged().await;

            // Lag both followers below committed logical_clock_ms (99_500_000 < 100_001_000).
            for &f in &followers {
                cluster.clocks[&f].set_ms(BASE_TS - 500_000);
                if cluster.runtimes[&f].proposal_clock().last_stamped_ms() != 0 {
                    monotonic_ok = false;
                }
            }

            cluster.isolate_and_kill(old_leader).await;
            let new_leader = cluster.leader().await;
            let synced_floor = cluster.runtimes[&new_leader].sync_proposal_floor().await;
            if synced_floor < ts3 {
                monotonic_ok = false;
            }

            cluster
                .execute_authoritative(set_ttl_cmd(
                    "k_mono_4",
                    "v4",
                    SetCondition::Always,
                    TtlSpec::RelativeMs(3_000),
                ))
                .await
                .expect("write k_mono_4");
            let ts4 = cluster.runtimes[&new_leader]
                .proposal_clock()
                .last_stamped_ms();
            if ts4 < synced_floor {
                monotonic_ok = false;
            }

            let fresh_pclock = ProposalClock::new(0);
            let cur_leader = cluster.leader().await;
            let cur_rt = &cluster.runtimes[&cur_leader];
            execute_replicated_data_with_clock(
                cur_rt.raft(),
                cur_rt.state_machine(),
                cluster.clocks[&cur_leader].as_ref(),
                &fresh_pclock,
                None,
                set_ttl_cmd(
                    "k_mono_5",
                    "v5",
                    SetCondition::Always,
                    TtlSpec::RelativeMs(4_000),
                ),
            )
            .await
            .expect("write k_mono_5");
            let ts5 = fresh_pclock.last_stamped_ms();
            if ts5 < ts4 {
                monotonic_ok = false;
            }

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

            let m = cluster.state_machines[&final_leader].data_metrics().await;
            for &id in &[final_leader, final_followers[0], final_followers[1]] {
                if cluster.state_machines[&id].logical_clock_ms().await != ts5 {
                    monotonic_ok = false;
                }
            }

            let command_ts_ms = cluster.runtimes[&final_leader]
                .proposal_clock()
                .last_stamped_ms();
            let logical_clock_ms = final_view.data.logical_clock_ms;
            let expected_bytes = independent_logical_bytes(&final_view.data);
            let logical_bytes = if m.logical_bytes == final_view.data.logical_bytes {
                final_view.data.logical_bytes
            } else {
                m.logical_bytes
            };
            let key_count = final_view.data.entries.len() as u64;
            let leader_last_applied = final_view.last_applied.map(|id| id.index).unwrap_or(0);
            let wal_dir = cluster.root.path.join(format!("node-{final_leader}.raft"));

            cluster.shutdown_nodes().await;
            let dst_replay_digest = recover_digest(
                &wal_dir,
                snap_checkpoint.as_ref(),
                leader_last_applied,
                "skew-recover",
            )
            .await;

            ScenarioRow {
                mode,
                scenario,
                status: "monotonic-converged",
                initial_digest: empty_digest,
                leader_digest,
                follower_a_digest,
                follower_b_digest,
                dst_replay_digest,
                initial_clock_ms: BASE_TS,
                command_ts_ms,
                logical_clock_ms,
                leader_clock_monotonic: monotonic_ok,
                snapshot_version,
                key_count,
                logical_bytes,
                expected_bytes,
                read_barrier_committed: false,
                key_live: false,
                zombie_resurrected: false,
                cas_stale_applied: false,
                cas_absent_applied: false,
                cas_final_version: 0,
                lazy_expirations: m.lazy_expirations,
                active_expirations: m.active_expirations,
                kept_key_live: false,
                dst_seed_diverged: false,
            }
        }
        "read-barrier-no-zombie" => {
            const BASE_TS: u64 = 10_000;
            let mut cluster =
                TtlCluster::start("no-zombie", snapshot_mode.then_some(3), [BASE_TS; 3]).await;
            let old_leader = cluster.leader().await;
            let followers = cluster.followers_of(old_leader);
            let slow_follower = if snapshot_mode { 3 } else { followers[1] };

            let old_rt = cluster.runtimes[&old_leader].clone();
            let z_keep_op = set_ttl_cmd("z_keep", "alive", SetCondition::Always, TtlSpec::Clear);
            let z_dead_op = set_ttl_cmd(
                "z_dead",
                "ephemeral",
                SetCondition::Always,
                TtlSpec::RelativeMs(1_000),
            );
            let mut snap_checkpoint = None;
            let mut snapshot_version = 0_u64;
            if snapshot_mode {
                let (meta, bytes, ver) = cluster
                    .snapshot_and_purge_with_isolated_follower(
                        old_leader,
                        slow_follower,
                        None,
                        z_dead_op,
                        Some(z_keep_op),
                    )
                    .await;
                snapshot_version = ver;
                snap_checkpoint = Some((meta, bytes));
            } else {
                old_rt.execute(None, z_dead_op).await.expect("write z_dead");
                old_rt.execute(None, z_keep_op).await.expect("write z_keep");
            }
            cluster.wait_all_converged().await;

            // Followers lag well behind expiry time (5_000 < 11_000).
            for &f in &followers {
                cluster.clocks[&f].set_ms(5_000);
            }
            cluster.clocks[&old_leader].set_ms(11_500);

            let log_idx_before = cluster.last_log_index(old_leader);
            let pre_kill_read = old_rt
                .execute(None, DataCommand::Get { key: b("z_dead") })
                .await
                .expect("read barrier Get");
            let log_idx_after = cluster.last_log_index(old_leader);
            let mut store = cluster.stores[&old_leader].clone();
            let barrier_entries = store
                .try_get_log_entries((log_idx_before + 1)..=log_idx_after)
                .await
                .expect("read barrier WAL entries");
            let has_expire_batch = barrier_entries.iter().any(|entry| {
                matches!(
                    &entry.payload,
                    EntryPayload::Normal(RaftCommand::ExpireBatch { keys, .. })
                        if keys == &vec![b("z_dead")]
                )
            });
            let read_barrier_committed = log_idx_after == log_idx_before + 1 && has_expire_batch;
            let pre_kill_dead = pre_kill_read == DataResponse::OptBytes(None);

            // Immediate kill right after read barrier returns absent.
            cluster.isolate_and_kill(old_leader).await;
            let new_leader = cluster.leader().await;

            let get_after = cluster
                .execute_authoritative(DataCommand::Get { key: b("z_dead") })
                .await
                .expect("post-failover Get");
            let exists_after = cluster
                .execute_authoritative(DataCommand::Exists { key: b("z_dead") })
                .await
                .expect("post-failover Exists");
            let pttl_after = cluster
                .execute_authoritative(DataCommand::PTtl { key: b("z_dead") })
                .await
                .expect("post-failover PTtl");
            let keep_after = cluster
                .execute_authoritative(DataCommand::Get { key: b("z_keep") })
                .await
                .expect("post-failover z_keep");

            let zombie_resurrected = !(get_after == DataResponse::OptBytes(None)
                && exists_after == DataResponse::Bool(false)
                && pttl_after == DataResponse::Int(-2));
            let key_live = !pre_kill_dead || zombie_resurrected;

            let monotonic_ok = cluster.clocks[&new_leader].now_ms() == 5_000
                && cluster.state_machines[&new_leader].logical_clock_ms().await >= 11_500
                && cluster.runtimes[&new_leader]
                    .proposal_clock()
                    .last_stamped_ms()
                    >= 11_500;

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

            let m = cluster.state_machines[&final_leader].data_metrics().await;
            let command_ts_ms = cluster.runtimes[&final_leader]
                .proposal_clock()
                .last_stamped_ms();
            let logical_clock_ms = final_view.data.logical_clock_ms;
            let expected_bytes = independent_logical_bytes(&final_view.data);
            let logical_bytes = if m.logical_bytes == final_view.data.logical_bytes {
                final_view.data.logical_bytes
            } else {
                m.logical_bytes
            };
            let key_count = final_view.data.entries.len() as u64;
            let leader_last_applied = final_view.last_applied.map(|id| id.index).unwrap_or(0);
            let wal_dir = cluster.root.path.join(format!("node-{final_leader}.raft"));
            let status = if keep_after == DataResponse::OptBytes(Some(b("alive"))) {
                "barrier-committed"
            } else {
                "error"
            };

            cluster.shutdown_nodes().await;
            let dst_replay_digest = recover_digest(
                &wal_dir,
                snap_checkpoint.as_ref(),
                leader_last_applied,
                "no-zombie-recover",
            )
            .await;

            ScenarioRow {
                mode,
                scenario,
                status,
                initial_digest: empty_digest,
                leader_digest,
                follower_a_digest,
                follower_b_digest,
                dst_replay_digest,
                initial_clock_ms: BASE_TS,
                command_ts_ms,
                logical_clock_ms,
                leader_clock_monotonic: monotonic_ok,
                snapshot_version,
                key_count,
                logical_bytes,
                expected_bytes,
                read_barrier_committed,
                key_live,
                zombie_resurrected,
                cas_stale_applied: false,
                cas_absent_applied: false,
                cas_final_version: 0,
                lazy_expirations: m.lazy_expirations,
                active_expirations: m.active_expirations,
                kept_key_live: false,
                dst_seed_diverged: false,
            }
        }
        "ttl-command-matrix" => {
            const BASE_TS: u64 = 100_000;
            let mut cluster =
                TtlCluster::start("ttl-matrix", snapshot_mode.then_some(3), [BASE_TS; 3]).await;
            let old_leader = cluster.leader().await;
            let followers = cluster.followers_of(old_leader);
            let slow_follower = if snapshot_mode { 3 } else { followers[1] };
            let rt = cluster.runtimes[&old_leader].clone();

            let mut matrix_ok = true;
            matrix_ok &= rt
                .execute(
                    None,
                    set_ttl_cmd(
                        "ttl_k",
                        "v1",
                        SetCondition::Always,
                        TtlSpec::RelativeMs(10_000),
                    ),
                )
                .await
                .is_ok();
            matrix_ok &= rt
                .execute(None, DataCommand::Ttl { key: b("ttl_k") })
                .await
                .ok()
                == Some(DataResponse::Int(10));

            cluster.set_all_clocks(101_000);
            matrix_ok &= rt
                .execute(
                    None,
                    set_ttl_cmd("ttl_k", "v2", SetCondition::Always, TtlSpec::Keep),
                )
                .await
                .is_ok();
            matrix_ok &= rt
                .execute(None, DataCommand::PTtl { key: b("ttl_k") })
                .await
                .ok()
                == Some(DataResponse::Int(9_000));

            cluster.set_all_clocks(102_000);
            matrix_ok &= rt
                .execute(
                    None,
                    set_ttl_cmd("ttl_k", "v3", SetCondition::Always, TtlSpec::Clear),
                )
                .await
                .is_ok();
            matrix_ok &= rt
                .execute(None, DataCommand::Ttl { key: b("ttl_k") })
                .await
                .ok()
                == Some(DataResponse::Int(-1));

            matrix_ok &= rt
                .execute(
                    None,
                    set_ttl_cmd(
                        "ttl_k",
                        "v4",
                        SetCondition::Always,
                        TtlSpec::AbsoluteMs(150_000),
                    ),
                )
                .await
                .is_ok();
            matrix_ok &= rt
                .execute(None, DataCommand::PTtl { key: b("ttl_k") })
                .await
                .ok()
                == Some(DataResponse::Int(48_000));

            cluster.set_all_clocks(103_000);
            matrix_ok &= rt
                .execute(
                    None,
                    DataCommand::Expire {
                        key: b("ttl_k"),
                        seconds: 20,
                    },
                )
                .await
                .ok()
                == Some(DataResponse::Bool(true));

            cluster.set_all_clocks(104_000);
            matrix_ok &= rt
                .execute(
                    None,
                    DataCommand::PExpire {
                        key: b("ttl_k"),
                        milliseconds: 5_500,
                    },
                )
                .await
                .ok()
                == Some(DataResponse::Bool(true));

            cluster.set_all_clocks(105_000);
            matrix_ok &= rt
                .execute(
                    None,
                    DataCommand::ExpireAt {
                        key: b("ttl_k"),
                        unix_seconds: 200,
                    },
                )
                .await
                .ok()
                == Some(DataResponse::Bool(true));

            cluster.set_all_clocks(106_000);
            matrix_ok &= rt
                .execute(
                    None,
                    DataCommand::PExpireAt {
                        key: b("ttl_k"),
                        unix_ms: 205_432,
                    },
                )
                .await
                .ok()
                == Some(DataResponse::Bool(true));
            matrix_ok &= rt
                .execute(None, DataCommand::PTtl { key: b("ttl_k") })
                .await
                .ok()
                == Some(DataResponse::Int(99_432));

            let aux_op = set_ttl_cmd(
                "ttl_aux",
                "aux",
                SetCondition::Always,
                TtlSpec::RelativeMs(200_000),
            );
            let mut snap_checkpoint = None;
            let mut snapshot_version = 0_u64;
            if snapshot_mode {
                let (meta, bytes, ver) = cluster
                    .snapshot_and_purge_with_isolated_follower(
                        old_leader,
                        slow_follower,
                        None,
                        aux_op,
                        None,
                    )
                    .await;
                snapshot_version = ver;
                snap_checkpoint = Some((meta, bytes));
                for &f in &followers {
                    cluster.clocks[&f].set_ms(100_000);
                }
                cluster.isolate_and_kill(old_leader).await;
                let new_leader = cluster.leader().await;
                let synced = cluster.runtimes[&new_leader].sync_proposal_floor().await;
                matrix_ok &= synced >= 106_000;
            } else {
                matrix_ok &= rt.execute(None, aux_op).await.is_ok();
            }

            matrix_ok &= cluster
                .execute_authoritative(DataCommand::Persist { key: b("ttl_k") })
                .await
                .ok()
                == Some(DataResponse::Bool(true));
            matrix_ok &= cluster
                .execute_authoritative(DataCommand::Ttl { key: b("ttl_k") })
                .await
                .ok()
                == Some(DataResponse::Int(-1));
            matrix_ok &= cluster
                .execute_authoritative(set_ttl_cmd(
                    "ttl_doa",
                    "dead",
                    SetCondition::Always,
                    TtlSpec::RelativeMs(0),
                ))
                .await
                .ok()
                == Some(DataResponse::Mutation(MutationResult {
                    applied: true,
                    version: 0,
                    prev_value: None,
                }));
            matrix_ok &= cluster
                .execute_authoritative(set_ttl_cmd(
                    "ttl_ephem",
                    "tmp",
                    SetCondition::Always,
                    TtlSpec::Clear,
                ))
                .await
                .is_ok();
            matrix_ok &= cluster
                .execute_authoritative(DataCommand::PExpire {
                    key: b("ttl_ephem"),
                    milliseconds: -5,
                })
                .await
                .ok()
                == Some(DataResponse::Bool(true));

            if snapshot_mode {
                cluster.restart_node(old_leader, false).await;
            }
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

            let m = cluster.state_machines[&final_leader].data_metrics().await;
            let command_ts_ms = cluster.runtimes[&final_leader]
                .proposal_clock()
                .last_stamped_ms();
            let logical_clock_ms = final_view.data.logical_clock_ms;
            let monotonic_ok = command_ts_ms >= 106_000 && logical_clock_ms >= command_ts_ms;
            let expected_bytes = independent_logical_bytes(&final_view.data);
            let logical_bytes = if m.logical_bytes == final_view.data.logical_bytes {
                final_view.data.logical_bytes
            } else {
                m.logical_bytes
            };
            let key_count = final_view.data.entries.len() as u64;
            let leader_last_applied = final_view.last_applied.map(|id| id.index).unwrap_or(0);
            let wal_dir = cluster.root.path.join(format!("node-{final_leader}.raft"));
            let status = if matrix_ok { "ttl-matrix-ok" } else { "error" };

            cluster.shutdown_nodes().await;
            let dst_replay_digest = recover_digest(
                &wal_dir,
                snap_checkpoint.as_ref(),
                leader_last_applied,
                "ttl-matrix-recover",
            )
            .await;

            ScenarioRow {
                mode,
                scenario,
                status,
                initial_digest: empty_digest,
                leader_digest,
                follower_a_digest,
                follower_b_digest,
                dst_replay_digest,
                initial_clock_ms: BASE_TS,
                command_ts_ms,
                logical_clock_ms,
                leader_clock_monotonic: monotonic_ok,
                snapshot_version,
                key_count,
                logical_bytes,
                expected_bytes,
                read_barrier_committed: false,
                key_live: false,
                zombie_resurrected: false,
                cas_stale_applied: false,
                cas_absent_applied: false,
                cas_final_version: 0,
                lazy_expirations: m.lazy_expirations,
                active_expirations: m.active_expirations,
                kept_key_live: false,
                dst_seed_diverged: false,
            }
        }
        "cas-post-expiry" => {
            const BASE_TS: u64 = 10_000;
            let mut cluster =
                TtlCluster::start("cas-post-expiry", snapshot_mode.then_some(3), [BASE_TS; 3])
                    .await;
            let old_leader = cluster.leader().await;
            let followers = cluster.followers_of(old_leader);
            let slow_follower = if snapshot_mode { 3 } else { followers[1] };
            let old_rt = cluster.runtimes[&old_leader].clone();

            for k in ["cas_ver", "cas_xx", "cas_eq"] {
                old_rt
                    .execute(
                        None,
                        set_ttl_cmd(k, "v1", SetCondition::Always, TtlSpec::RelativeMs(500)),
                    )
                    .await
                    .expect("seed cas key");
            }
            let nx_seed_op = set_ttl_cmd(
                "cas_nx",
                "v1",
                SetCondition::Always,
                TtlSpec::RelativeMs(500),
            );
            let mut snap_checkpoint = None;
            let mut snapshot_version = 0_u64;
            let mut monotonic_ok = true;
            if snapshot_mode {
                let (meta, bytes, ver) = cluster
                    .snapshot_and_purge_with_isolated_follower(
                        old_leader,
                        slow_follower,
                        None,
                        nx_seed_op,
                        None,
                    )
                    .await;
                snapshot_version = ver;
                snap_checkpoint = Some((meta, bytes));
                for &f in &followers {
                    cluster.clocks[&f].set_ms(9_000);
                }
                cluster.isolate_and_kill(old_leader).await;
                let new_leader = cluster.leader().await;
                let synced = cluster.runtimes[&new_leader].sync_proposal_floor().await;
                if synced < BASE_TS {
                    monotonic_ok = false;
                }
                if cluster
                    .execute_authoritative(DataCommand::Get { key: b("cas_ver") })
                    .await
                    .ok()
                    != Some(DataResponse::OptBytes(Some(b("v1"))))
                {
                    monotonic_ok = false;
                }
            } else {
                old_rt.execute(None, nx_seed_op).await.expect("seed cas_nx");
            }
            cluster.wait_all_converged().await;

            cluster.set_all_clocks(10_600);

            let mut cas_stale_applied = false;
            for op in [
                DataCommand::Set {
                    key: b("cas_ver"),
                    value: b("nope"),
                    condition: SetCondition::IfVersion(1),
                    ttl: TtlSpec::Clear,
                    return_prev: true,
                },
                DataCommand::Set {
                    key: b("cas_xx"),
                    value: b("nope"),
                    condition: SetCondition::IfPresent,
                    ttl: TtlSpec::Clear,
                    return_prev: true,
                },
                DataCommand::Set {
                    key: b("cas_eq"),
                    value: b("nope"),
                    condition: SetCondition::IfValueEq(b("v1")),
                    ttl: TtlSpec::Clear,
                    return_prev: true,
                },
            ] {
                match cluster.execute_authoritative(op).await {
                    Ok(DataResponse::Mutation(m)) if !m.applied && m.version == 0 => {}
                    _ => cas_stale_applied = true,
                }
            }

            let absent_res = cluster
                .execute_authoritative(set_ttl_cmd(
                    "cas_nx",
                    "recreated",
                    SetCondition::IfAbsent,
                    TtlSpec::Clear,
                ))
                .await
                .expect("cas IfAbsent");
            let cas_absent_applied = absent_res
                == DataResponse::Mutation(MutationResult {
                    applied: true,
                    version: 1,
                    prev_value: None,
                });

            let v2_res = cluster
                .execute_authoritative(set_ttl_cmd(
                    "cas_nx",
                    "recreated-v2",
                    SetCondition::IfVersion(1),
                    TtlSpec::Clear,
                ))
                .await
                .expect("cas IfVersion(1)");
            let cas_final_version = match v2_res {
                DataResponse::Mutation(m) if m.applied => m.version,
                _ => 0,
            };

            if snapshot_mode {
                cluster.restart_node(old_leader, false).await;
            }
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

            let m = cluster.state_machines[&final_leader].data_metrics().await;
            let command_ts_ms = cluster.runtimes[&final_leader]
                .proposal_clock()
                .last_stamped_ms();
            let logical_clock_ms = final_view.data.logical_clock_ms;
            let expected_bytes = independent_logical_bytes(&final_view.data);
            let logical_bytes = if m.logical_bytes == final_view.data.logical_bytes {
                final_view.data.logical_bytes
            } else {
                m.logical_bytes
            };
            let key_count = final_view.data.entries.len() as u64;
            let leader_last_applied = final_view.last_applied.map(|id| id.index).unwrap_or(0);
            let wal_dir = cluster.root.path.join(format!("node-{final_leader}.raft"));
            let status = if m.cas_attempts == 5 && m.cas_succeeded == 2 && m.cas_rejected == 3 {
                "cas-post-expiry-ok"
            } else {
                "error"
            };

            cluster.shutdown_nodes().await;
            let dst_replay_digest = recover_digest(
                &wal_dir,
                snap_checkpoint.as_ref(),
                leader_last_applied,
                "cas-recover",
            )
            .await;

            ScenarioRow {
                mode,
                scenario,
                status,
                initial_digest: empty_digest,
                leader_digest,
                follower_a_digest,
                follower_b_digest,
                dst_replay_digest,
                initial_clock_ms: BASE_TS,
                command_ts_ms,
                logical_clock_ms,
                leader_clock_monotonic: monotonic_ok && command_ts_ms >= BASE_TS,
                snapshot_version,
                key_count,
                logical_bytes,
                expected_bytes,
                read_barrier_committed: false,
                key_live: false,
                zombie_resurrected: false,
                cas_stale_applied,
                cas_absent_applied,
                cas_final_version,
                lazy_expirations: m.lazy_expirations,
                active_expirations: m.active_expirations,
                kept_key_live: false,
                dst_seed_diverged: false,
            }
        }
        "sweep-refresh-race" => {
            const BASE_TS: u64 = 1_000;
            let mut cluster =
                TtlCluster::start("sweep-race", snapshot_mode.then_some(3), [BASE_TS; 3]).await;
            let old_leader = cluster.leader().await;
            let followers = cluster.followers_of(old_leader);
            let slow_follower = if snapshot_mode { 3 } else { followers[1] };
            let old_rt = cluster.runtimes[&old_leader].clone();

            for i in 0..4_u64 {
                old_rt
                    .execute(
                        None,
                        set_ttl_cmd(
                            &format!("race-{i}"),
                            &format!("val-{i}"),
                            SetCondition::Always,
                            TtlSpec::RelativeMs(500),
                        ),
                    )
                    .await
                    .expect("seed race key");
            }
            let race4_op = set_ttl_cmd(
                "race-4",
                "val-4",
                SetCondition::Always,
                TtlSpec::RelativeMs(500),
            );
            let mut snap_checkpoint = None;
            let mut snapshot_version = 0_u64;
            let mut monotonic_ok = true;
            if snapshot_mode {
                let (meta, bytes, ver) = cluster
                    .snapshot_and_purge_with_isolated_follower(
                        old_leader,
                        slow_follower,
                        None,
                        race4_op,
                        None,
                    )
                    .await;
                snapshot_version = ver;
                snap_checkpoint = Some((meta, bytes));
                for &f in &followers {
                    cluster.clocks[&f].set_ms(800);
                }
                cluster.isolate_and_kill(old_leader).await;
                let new_leader = cluster.leader().await;
                let synced = cluster.runtimes[&new_leader].sync_proposal_floor().await;
                if synced < BASE_TS {
                    monotonic_ok = false;
                }
            } else {
                old_rt.execute(None, race4_op).await.expect("seed race-4");
            }
            cluster.wait_all_converged().await;

            let cur_leader = cluster.leader().await;
            let mut rng = SeededRng::new(0x9988_7766);
            let sampled = cluster.state_machines[&cur_leader]
                .collect_expired_keys(2_000, 10, &mut rng)
                .await;
            assert_eq!(sampled.len(), 5);
            let refreshed_key = sampled[0].clone();

            // Refresh TTL to 12_000 before stale ExpireBatch{as_of_ts_ms: 2_000} commits.
            cluster.set_all_clocks(1_200);
            let pexpire_ok = cluster
                .execute_authoritative(DataCommand::PExpire {
                    key: refreshed_key.clone(),
                    milliseconds: 10_800,
                })
                .await
                .ok()
                == Some(DataResponse::Bool(true));

            cluster.set_all_clocks(2_000);
            let cur_leader = cluster.leader().await;
            let as_of = cluster.runtimes[&cur_leader]
                .proposal_clock()
                .stamp(cluster.clocks[&cur_leader].as_ref(), 2_000);
            let stale_write = cluster.runtimes[&cur_leader]
                .raft()
                .client_write(RaftCommand::ExpireBatch {
                    as_of_ts_ms: as_of,
                    keys: sampled,
                })
                .await
                .expect("stale ExpireBatch commit");
            let stale_expired_ok = stale_write.data == RaftResponse::Expired { count: 4 };

            for i in 0..2_u64 {
                cluster
                    .execute_authoritative(set_ttl_cmd(
                        &format!("sweep-extra-{i}"),
                        "stale",
                        SetCondition::Always,
                        TtlSpec::RelativeMs(100),
                    ))
                    .await
                    .expect("write sweep-extra");
            }
            cluster.set_all_clocks(2_500);
            let swept = cluster
                .sweep_authoritative(4, &mut rng)
                .await
                .expect("sweep_expired_once");

            let refreshed_name = String::from_utf8(refreshed_key.clone()).expect("utf8 key");
            let expected_val = format!("val-{}", refreshed_name.strip_prefix("race-").unwrap());
            let kept_read = cluster
                .execute_authoritative(DataCommand::GetWithMeta { key: refreshed_key })
                .await
                .expect("read refreshed key");
            let kept_key_live = pexpire_ok
                && stale_expired_ok
                && swept == 2
                && kept_read
                    == DataResponse::BytesWithMeta(Some(BytesMetaView {
                        value: expected_val.into_bytes(),
                        version: 2,
                        expires_at_ms: Some(12_000),
                    }));

            if snapshot_mode {
                cluster.restart_node(old_leader, false).await;
            }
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

            let m = cluster.state_machines[&final_leader].data_metrics().await;
            let command_ts_ms = cluster.runtimes[&final_leader]
                .proposal_clock()
                .last_stamped_ms();
            let logical_clock_ms = final_view.data.logical_clock_ms;
            let expected_bytes = independent_logical_bytes(&final_view.data);
            let logical_bytes = if m.logical_bytes == final_view.data.logical_bytes {
                final_view.data.logical_bytes
            } else {
                m.logical_bytes
            };
            let key_count = final_view.data.entries.len() as u64;
            let leader_last_applied = final_view.last_applied.map(|id| id.index).unwrap_or(0);
            let wal_dir = cluster.root.path.join(format!("node-{final_leader}.raft"));

            cluster.shutdown_nodes().await;
            let dst_replay_digest = recover_digest(
                &wal_dir,
                snap_checkpoint.as_ref(),
                leader_last_applied,
                "sweep-recover",
            )
            .await;

            ScenarioRow {
                mode,
                scenario,
                status: "sweep-preserved-refresh",
                initial_digest: empty_digest,
                leader_digest,
                follower_a_digest,
                follower_b_digest,
                dst_replay_digest,
                initial_clock_ms: BASE_TS,
                command_ts_ms,
                logical_clock_ms,
                leader_clock_monotonic: monotonic_ok && command_ts_ms >= BASE_TS,
                snapshot_version,
                key_count,
                logical_bytes,
                expected_bytes,
                read_barrier_committed: false,
                key_live: false,
                zombie_resurrected: false,
                cas_stale_applied: false,
                cas_absent_applied: false,
                cas_final_version: 0,
                lazy_expirations: m.lazy_expirations,
                active_expirations: m.active_expirations,
                kept_key_live,
                dst_seed_diverged: false,
            }
        }
        "dst-seed-parity" => {
            const SEED: u64 = 0xDEAD_BEEF_2026_0008;
            let trace_a = run_dst_schedule("dst-a", SEED, snapshot_mode).await;
            let trace_b = run_dst_schedule("dst-b", SEED, false).await;
            let trace_other = run_dst_schedule("dst-other", SEED ^ 0xffff, false).await;

            let dst_seed_diverged = trace_other.leader_digest != trace_a.leader_digest;
            let dst_replay_digest = if trace_b.leader_digest == trace_a.leader_digest
                && trace_a.replay_digest == trace_a.leader_digest
            {
                trace_a.leader_digest.clone()
            } else if trace_b.leader_digest != trace_a.leader_digest {
                trace_b.leader_digest
            } else {
                trace_a.replay_digest
            };

            ScenarioRow {
                mode,
                scenario,
                status: "dst-parity-ok",
                initial_digest: trace_a.initial_digest,
                leader_digest: trace_a.leader_digest,
                follower_a_digest: trace_a.follower_a_digest,
                follower_b_digest: trace_a.follower_b_digest,
                dst_replay_digest,
                initial_clock_ms: 10_000,
                command_ts_ms: trace_a.command_ts_ms,
                logical_clock_ms: trace_a.logical_clock_ms,
                leader_clock_monotonic: trace_a.monotonic_ok,
                snapshot_version: trace_a.snapshot_version,
                key_count: trace_a.key_count,
                logical_bytes: trace_a.logical_bytes,
                expected_bytes: trace_a.expected_bytes,
                read_barrier_committed: false,
                key_live: false,
                zombie_resurrected: false,
                cas_stale_applied: false,
                cas_absent_applied: false,
                cas_final_version: 0,
                lazy_expirations: trace_a.lazy_expirations,
                active_expirations: trace_a.active_expirations,
                kept_key_live: false,
                dst_seed_diverged,
            }
        }
        other => panic!("unexpected scenario {other}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nomos_deterministic_ttl_observations() {
    let out_dir = std::env::var("NOMOS_OUTPUT").expect("NOMOS_OUTPUT must be set");
    let modes = ["direct-cluster", "snapshot-v2-failover"];
    let scenarios = [
        "clock-skew-monotonic",
        "read-barrier-no-zombie",
        "ttl-command-matrix",
        "cas-post-expiry",
        "sweep-refresh-race",
        "dst-seed-parity",
    ];

    let mut rows = Vec::with_capacity(modes.len() * scenarios.len());
    for mode in modes {
        for scenario in scenarios {
            rows.push(run_cell(mode, scenario).await.to_edn());
        }
    }

    let body = format!("[\n{}\n]\n", rows.join("\n"));
    fs::write(Path::new(&out_dir).join("deterministic_ttl.edn"), body)
        .expect("write deterministic_ttl.edn");
}
