mod support;

use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use homekv::data_model::{
    Clock, DataCommand, DataResponse, DeleteCondition, IdempotencyToken, MutationResult,
    ProposalClock, SeededRng, SetCondition, SimClock, TotalF64, TtlSpec, ValueType, ZAddOptions,
};
use homekv::raft::{
    execute_replicated_data_with_clock, is_raft_leader, ExpirySweepConfig, HomeKvRaftConfig,
    HomeKvStateMachine, RaftCommand, RaftNode, RaftNodeId, RaftResponse, ReplicatedDataError,
    ReplicatedDataRuntime, StateMachineViewV2,
};
use homekv::raft_network::HomeKvRaftNetworkFactory;
use homekv::raft_storage::{HomeKvRaftLogStore, RaftWalConfig};
use homekv::raft_transport::{BootstrapNode, TestLinkController, ThreeNodeBootstrap};
use openraft::error::InitializeError;
use openraft::raft::Raft;
use openraft::storage::RaftSnapshotBuilder;
use openraft::storage::RaftStateMachine;
use openraft::{Config, EntryPayload, RaftLogReader, SnapshotPolicy};

static DIR_SEQ: AtomicU64 = AtomicU64::new(0);
static PORT_SEQ: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let seq = DIR_SEQ.fetch_add(1, Ordering::Relaxed);
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "homekv-m8-ttl-{tag}-{}-{seq}-{nonce}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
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

struct TtlCluster {
    _root: TempDir,
    links: TestLinkController,
    nodes: BTreeMap<RaftNodeId, Raft<HomeKvRaftConfig>>,
    state_machines: BTreeMap<RaftNodeId, HomeKvStateMachine>,
    stores: BTreeMap<RaftNodeId, HomeKvRaftLogStore>,
    clocks: BTreeMap<RaftNodeId, Arc<SimClock>>,
    runtimes: BTreeMap<RaftNodeId, ReplicatedDataRuntime>,
}

impl TtlCluster {
    async fn start(
        tag: &str,
        non_voting_follower: Option<RaftNodeId>,
        initial_clocks: [u64; 3],
    ) -> Self {
        let root = TempDir::new(tag);
        let port_base = 28_000 + ((PORT_SEQ.fetch_add(1, Ordering::Relaxed) % 200) * 10) as u16;
        let cluster_name = format!("homekv-m8-ttl-{tag}-{port_base}");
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
        .unwrap();
        let links = TestLinkController::default();

        let mut factories = BTreeMap::new();
        let mut nodes = BTreeMap::new();
        let mut state_machines = BTreeMap::new();
        let mut stores = BTreeMap::new();
        let mut clocks = BTreeMap::new();
        let mut runtimes = BTreeMap::new();

        for id in 1..=3u64 {
            let cfg = Arc::new(
                Config {
                    cluster_name: cluster_name.clone(),
                    heartbeat_interval: 25,
                    election_timeout_min: 120,
                    election_timeout_max: 240,
                    enable_elect: Some(id) != non_voting_follower,
                    snapshot_policy: SnapshotPolicy::Never,
                    max_in_snapshot_log_to_keep: 0,
                    purge_batch_size: 1,
                    ..Default::default()
                }
                .validate()
                .unwrap(),
            );
            let factory =
                HomeKvRaftNetworkFactory::new(id, bootstrap.clone(), 32, links.clone()).unwrap();
            let store = HomeKvRaftLogStore::open_with_config(
                root.0.join(format!("node-{id}.raft")),
                RaftWalConfig::default(),
            )
            .unwrap();
            let sm = HomeKvStateMachine::open(root.0.join(format!("node-{id}.snapshot"))).unwrap();
            let raft = tokio::time::timeout(
                Duration::from_secs(10),
                Raft::new(id, cfg, factory.clone(), store.clone(), sm.clone()),
            )
            .await
            .expect("start raft node timeout")
            .unwrap();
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
                    .unwrap();
            }
        }

        let members = BTreeMap::from([
            (1, RaftNode::new(format!("127.0.0.1:{}", port_base + 1))),
            (2, RaftNode::new(format!("127.0.0.1:{}", port_base + 2))),
            (3, RaftNode::new(format!("127.0.0.1:{}", port_base + 3))),
        ]);
        match nodes[&1].initialize(members).await {
            Ok(_) | Err(openraft::error::RaftError::APIError(InitializeError::NotAllowed(_))) => {}
            Err(e) => panic!("initialize cluster failed: {e:?}"),
        }

        Self {
            _root: root,
            links,
            nodes,
            state_machines,
            stores,
            clocks,
            runtimes,
        }
    }

    async fn leader(&self) -> RaftNodeId {
        support::authoritative_leader(&self.nodes, None).await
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
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let leader = self.leader().await;
            match self.runtimes[&leader].execute(None, op.clone()).await {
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

    async fn isolate_and_kill(&mut self, node_id: RaftNodeId) {
        let peers: Vec<RaftNodeId> = self
            .nodes
            .keys()
            .copied()
            .filter(|&id| id != node_id)
            .collect();
        for peer in peers {
            self.links.partition_bidirectional(node_id, peer);
        }
        if let Some(raft) = self.nodes.remove(&node_id) {
            tokio::time::timeout(Duration::from_secs(10), raft.shutdown())
                .await
                .expect("raft node kill timeout")
                .unwrap();
        }
    }

    async fn shutdown(self) {
        for raft in self.nodes.into_values() {
            tokio::time::timeout(Duration::from_secs(10), raft.shutdown())
                .await
                .expect("raft shutdown timeout")
                .unwrap();
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn follower_wall_clock_skew_causes_zero_state_divergence() {
    const TEN_HOURS_MS: u64 = 10 * 3_600 * 1_000;
    const BASE_TS: u64 = 100_000_000;

    let cluster = TtlCluster::start("clock-skew", None, [BASE_TS, BASE_TS, BASE_TS]).await;
    let leader = cluster.leader().await;
    let followers = cluster.followers_of(leader);
    let fast_follower = followers[0];
    let slow_follower = followers[1];

    cluster.clocks[&leader].set_ms(BASE_TS);
    cluster.clocks[&fast_follower].set_ms(BASE_TS + TEN_HOURS_MS);
    cluster.clocks[&slow_follower].set_ms(BASE_TS - TEN_HOURS_MS);

    let rt = &cluster.runtimes[&leader];

    // Follower runtimes reject reads and writes without advancing their ProposalClock.
    assert!(matches!(
        cluster.runtimes[&fast_follower]
            .execute(None, DataCommand::Get { key: b("k1") })
            .await,
        Err(ReplicatedDataError::NotLeader { .. })
    ));
    assert!(matches!(
        cluster.runtimes[&fast_follower]
            .execute(
                None,
                set_ttl_cmd("k1", "bad", SetCondition::Always, TtlSpec::Clear)
            )
            .await,
        Err(ReplicatedDataError::NotLeader { .. })
    ));
    assert_eq!(
        cluster.runtimes[&fast_follower]
            .proposal_clock()
            .last_stamped_ms(),
        0
    );

    rt.execute(
        None,
        set_ttl_cmd(
            "k_rel",
            "v_rel",
            SetCondition::Always,
            TtlSpec::RelativeMs(60_000),
        ),
    )
    .await
    .unwrap();
    rt.execute(
        None,
        set_ttl_cmd(
            "k_abs",
            "v_abs",
            SetCondition::Always,
            TtlSpec::AbsoluteMs(BASE_TS + 120_000),
        ),
    )
    .await
    .unwrap();
    rt.execute(
        None,
        DataCommand::HSet {
            key: b("k_hash"),
            entries: vec![(b("f1"), b("v1"))],
        },
    )
    .await
    .unwrap();
    rt.execute(
        None,
        DataCommand::PExpire {
            key: b("k_hash"),
            milliseconds: 90_000,
        },
    )
    .await
    .unwrap();

    let view = cluster.wait_all_converged().await;
    assert_eq!(view.data.logical_clock_ms, BASE_TS);
    let leader_digest = cluster.state_machines[&leader].state_digest().await;
    assert_eq!(
        cluster.state_machines[&fast_follower].state_digest().await,
        leader_digest
    );
    assert_eq!(
        cluster.state_machines[&slow_follower].state_digest().await,
        leader_digest
    );

    // Advance only the leader past k_rel (60_000 ms), trigger linearizable read barrier.
    cluster.clocks[&leader].set_ms(BASE_TS + 70_000);
    assert_eq!(
        rt.execute(None, DataCommand::Get { key: b("k_rel") })
            .await
            .unwrap(),
        DataResponse::OptBytes(None)
    );
    assert_eq!(
        rt.execute(None, DataCommand::Get { key: b("k_abs") })
            .await
            .unwrap(),
        DataResponse::OptBytes(Some(b("v_abs")))
    );

    let after = cluster.wait_all_converged().await;
    assert_eq!(after.data.logical_clock_ms, BASE_TS + 70_000);
    assert!(!after.data.entries.contains_key(b("k_rel").as_slice()));
    assert!(after.data.entries.contains_key(b("k_abs").as_slice()));

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn proposal_clock_monotonicity_under_backward_jump_and_lagging_failover() {
    let mut cluster = TtlCluster::start("clock-monotonic", None, [500_000; 3]).await;
    let old_leader = cluster.leader().await;
    let followers = cluster.followers_of(old_leader);

    let old_rt = cluster.runtimes[&old_leader].clone();
    old_rt
        .execute(
            None,
            set_ttl_cmd("k1", "v1", SetCondition::Always, TtlSpec::RelativeMs(1_000)),
        )
        .await
        .unwrap();
    assert_eq!(old_rt.proposal_clock().last_stamped_ms(), 500_000);

    // Backward wall-clock jump on the active leader (-100_000 ms).
    cluster.clocks[&old_leader].set_ms(400_000);
    old_rt
        .execute(
            None,
            set_ttl_cmd("k2", "v2", SetCondition::Always, TtlSpec::RelativeMs(1_000)),
        )
        .await
        .unwrap();
    assert_eq!(old_rt.proposal_clock().last_stamped_ms(), 500_000);
    assert_eq!(
        old_rt
            .execute(None, DataCommand::GetWithMeta { key: b("k2") })
            .await
            .unwrap(),
        DataResponse::BytesWithMeta(Some(homekv::data_model::BytesMetaView {
            value: b("v2"),
            version: 1,
            expires_at_ms: Some(501_000),
        }))
    );

    cluster.wait_all_converged().await;

    // Set both followers to lag by -60_000 ms behind the committed logical clock (440_000 < 500_000).
    for &f in &followers {
        cluster.clocks[&f].set_ms(440_000);
        assert_eq!(cluster.runtimes[&f].proposal_clock().last_stamped_ms(), 0);
    }

    cluster.isolate_and_kill(old_leader).await;
    let new_leader = support::authoritative_leader(&cluster.nodes, None).await;
    assert_ne!(new_leader, old_leader);

    let new_rt = &cluster.runtimes[&new_leader];
    // Verify sync_proposal_floor initializes ProposalClock >= replicated logical_clock_ms.
    let synced_floor = new_rt.sync_proposal_floor().await;
    assert_eq!(synced_floor, 500_000);
    assert_eq!(new_rt.proposal_clock().last_stamped_ms(), 500_000);

    // Also verify a fresh ProposalClock(0) passed directly observes sm_clock >= 500_000 even with lagging SimClock.
    let fresh_pclock = ProposalClock::new(0);
    let k3_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let leader_id = cluster.leader().await;
        let rt = &cluster.runtimes[&leader_id];
        match execute_replicated_data_with_clock(
            rt.raft(),
            rt.state_machine(),
            cluster.clocks[&leader_id].as_ref(),
            &fresh_pclock,
            None,
            set_ttl_cmd("k3", "v3", SetCondition::Always, TtlSpec::RelativeMs(2_000)),
        )
        .await
        {
            Ok(_) => break,
            Err(ReplicatedDataError::NotLeader { .. })
                if tokio::time::Instant::now() < k3_deadline =>
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Err(ReplicatedDataError::Consensus(ref msg))
                if msg.contains("not enough for a quorum")
                    && tokio::time::Instant::now() < k3_deadline =>
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Err(err) => panic!("k3 post-failover write failed: {err:?}"),
        }
    }
    assert_eq!(fresh_pclock.last_stamped_ms(), 500_000);

    cluster
        .execute_authoritative(set_ttl_cmd(
            "k4",
            "v4",
            SetCondition::Always,
            TtlSpec::RelativeMs(3_000),
        ))
        .await
        .unwrap();
    assert_eq!(
        cluster
            .execute_authoritative(DataCommand::GetWithMeta { key: b("k4") })
            .await
            .unwrap(),
        DataResponse::BytesWithMeta(Some(homekv::data_model::BytesMetaView {
            value: b("v4"),
            version: 1,
            expires_at_ms: Some(503_000),
        }))
    );

    cluster.wait_nodes_converged(&followers).await;
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn zero_zombie_resurrection_after_read_barrier_and_leader_crash() {
    let mut cluster = TtlCluster::start("no-zombie", None, [5_000; 3]).await;
    let old_leader = cluster.leader().await;
    let followers = cluster.followers_of(old_leader);

    cluster.clocks[&old_leader].set_ms(10_000);
    for &f in &followers {
        cluster.clocks[&f].set_ms(5_000);
    }

    let old_rt = cluster.runtimes[&old_leader].clone();
    for (k, ttl_ms) in [("z_get", 1_000), ("z_exists", 2_000), ("z_ttl", 3_000)] {
        old_rt
            .execute(
                None,
                set_ttl_cmd(k, "live", SetCondition::Always, TtlSpec::RelativeMs(ttl_ms)),
            )
            .await
            .unwrap();
    }

    // Trigger synchronous ExpireBatch barriers on Get, Exists, and Ttl sequentially.
    cluster.clocks[&old_leader].set_ms(11_500);
    assert_eq!(
        old_rt
            .execute(None, DataCommand::Get { key: b("z_get") })
            .await
            .unwrap(),
        DataResponse::OptBytes(None)
    );
    cluster.clocks[&old_leader].set_ms(12_500);
    assert_eq!(
        old_rt
            .execute(None, DataCommand::Exists { key: b("z_exists") })
            .await
            .unwrap(),
        DataResponse::Bool(false)
    );
    cluster.clocks[&old_leader].set_ms(13_500);
    assert_eq!(
        old_rt
            .execute(None, DataCommand::Ttl { key: b("z_ttl") })
            .await
            .unwrap(),
        DataResponse::Int(-2)
    );

    // Immediately kill old leader and elect a follower stuck at SimClock = 5_000.
    cluster.isolate_and_kill(old_leader).await;
    let new_leader = support::authoritative_leader(&cluster.nodes, None).await;
    assert_ne!(new_leader, old_leader);
    assert_eq!(cluster.clocks[&new_leader].now_ms(), 5_000);

    let new_rt = &cluster.runtimes[&new_leader];
    assert!(new_rt.state_machine().logical_clock_ms().await >= 13_500);

    for k in ["z_get", "z_exists", "z_ttl"] {
        assert_eq!(
            cluster
                .execute_authoritative(DataCommand::Get { key: b(k) })
                .await
                .unwrap(),
            DataResponse::OptBytes(None)
        );
        assert_eq!(
            cluster
                .execute_authoritative(DataCommand::Exists { key: b(k) })
                .await
                .unwrap(),
            DataResponse::Bool(false)
        );
        assert_eq!(
            cluster
                .execute_authoritative(DataCommand::Ttl { key: b(k) })
                .await
                .unwrap(),
            DataResponse::Int(-2)
        );
    }

    // IfAbsent CAS on new leader succeeds with version 1 because expired key is gone.
    assert_eq!(
        cluster
            .execute_authoritative(set_ttl_cmd(
                "z_get",
                "fresh",
                SetCondition::IfAbsent,
                TtlSpec::Clear,
            ))
            .await
            .unwrap(),
        DataResponse::Mutation(MutationResult {
            applied: true,
            version: 1,
            prev_value: None,
        })
    );

    cluster.wait_nodes_converged(&followers).await;
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn read_before_expiry_emits_zero_raft_log_writes() {
    let cluster = TtlCluster::start("read-before-expiry", None, [10_000; 3]).await;
    let leader = cluster.leader().await;
    let rt = &cluster.runtimes[&leader];

    rt.execute(
        None,
        set_ttl_cmd(
            "fresh",
            "val",
            SetCondition::Always,
            TtlSpec::RelativeMs(5_000),
        ),
    )
    .await
    .unwrap();
    cluster.wait_all_converged().await;

    let log_idx_before = cluster.last_log_index(leader);
    let applied_before = cluster.state_machines[&leader].view_v2().await.last_applied;

    // Advance leader clock just below expires_at_ms (14_999 < 15_000).
    cluster.clocks[&leader].set_ms(14_999);
    assert_eq!(
        rt.execute(None, DataCommand::Get { key: b("fresh") })
            .await
            .unwrap(),
        DataResponse::OptBytes(Some(b("val")))
    );
    assert_eq!(
        rt.execute(None, DataCommand::Exists { key: b("fresh") })
            .await
            .unwrap(),
        DataResponse::Bool(true)
    );
    assert_eq!(
        rt.execute(None, DataCommand::Ttl { key: b("fresh") })
            .await
            .unwrap(),
        DataResponse::Int(5)
    );
    assert_eq!(
        rt.execute(None, DataCommand::PTtl { key: b("fresh") })
            .await
            .unwrap(),
        DataResponse::Int(5_000)
    );
    assert_eq!(
        rt.execute(None, DataCommand::Type { key: b("fresh") })
            .await
            .unwrap(),
        DataResponse::OptType(Some(ValueType::Bytes))
    );

    assert_eq!(cluster.last_log_index(leader), log_idx_before);
    assert_eq!(
        cluster.state_machines[&leader].view_v2().await.last_applied,
        applied_before
    );
    let mut store = cluster.stores[&leader].clone();
    let entries_before = store.try_get_log_entries(..).await.unwrap();
    assert!(!entries_before.iter().any(|e| matches!(
        e.payload,
        EntryPayload::Normal(RaftCommand::ExpireBatch { .. })
    )));

    // Crossing the expiry boundary (15_000 >= 15_000) emits exactly one ExpireBatch log write.
    cluster.clocks[&leader].set_ms(15_000);
    assert_eq!(
        rt.execute(None, DataCommand::Get { key: b("fresh") })
            .await
            .unwrap(),
        DataResponse::OptBytes(None)
    );
    assert_eq!(cluster.last_log_index(leader), log_idx_before + 1);
    assert_eq!(
        rt.execute(None, DataCommand::PTtl { key: b("fresh") })
            .await
            .unwrap(),
        DataResponse::Int(-2)
    );

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn full_ttl_command_matrix_across_rf3() {
    let cluster = TtlCluster::start("ttl-matrix", None, [100_000; 3]).await;
    let leader = cluster.leader().await;
    let rt = &cluster.runtimes[&leader];

    // 1. Set with RelativeMs(10_000) -> expires_at_ms = 110_000.
    assert_eq!(
        rt.execute(
            None,
            set_ttl_cmd("k", "v1", SetCondition::Always, TtlSpec::RelativeMs(10_000)),
        )
        .await
        .unwrap(),
        DataResponse::Mutation(MutationResult {
            applied: true,
            version: 1,
            prev_value: None,
        })
    );
    assert_eq!(
        rt.execute(None, DataCommand::Ttl { key: b("k") })
            .await
            .unwrap(),
        DataResponse::Int(10)
    );
    assert_eq!(
        rt.execute(None, DataCommand::PTtl { key: b("k") })
            .await
            .unwrap(),
        DataResponse::Int(10_000)
    );

    // 2. Set with TtlSpec::Keep at 101_000 preserves 110_000.
    cluster.set_all_clocks(101_000);
    assert_eq!(
        rt.execute(
            None,
            set_ttl_cmd("k", "v2", SetCondition::Always, TtlSpec::Keep),
        )
        .await
        .unwrap(),
        DataResponse::Mutation(MutationResult {
            applied: true,
            version: 2,
            prev_value: None,
        })
    );
    assert_eq!(
        rt.execute(None, DataCommand::PTtl { key: b("k") })
            .await
            .unwrap(),
        DataResponse::Int(9_000)
    );

    // 3. Set with TtlSpec::Clear clears expiration (-1).
    cluster.set_all_clocks(102_000);
    rt.execute(
        None,
        set_ttl_cmd("k", "v3", SetCondition::Always, TtlSpec::Clear),
    )
    .await
    .unwrap();
    assert_eq!(
        rt.execute(None, DataCommand::Ttl { key: b("k") })
            .await
            .unwrap(),
        DataResponse::Int(-1)
    );
    assert_eq!(
        rt.execute(None, DataCommand::PTtl { key: b("k") })
            .await
            .unwrap(),
        DataResponse::Int(-1)
    );

    // 4. Set with TtlSpec::AbsoluteMs(150_000).
    rt.execute(
        None,
        set_ttl_cmd(
            "k",
            "v4",
            SetCondition::Always,
            TtlSpec::AbsoluteMs(150_000),
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        rt.execute(None, DataCommand::PTtl { key: b("k") })
            .await
            .unwrap(),
        DataResponse::Int(48_000)
    );

    // 5. EXPIRE (seconds).
    cluster.set_all_clocks(103_000);
    assert_eq!(
        rt.execute(
            None,
            DataCommand::Expire {
                key: b("k"),
                seconds: 20,
            },
        )
        .await
        .unwrap(),
        DataResponse::Bool(true)
    );
    assert_eq!(
        rt.execute(None, DataCommand::PTtl { key: b("k") })
            .await
            .unwrap(),
        DataResponse::Int(20_000)
    );

    // 6. PEXPIRE (milliseconds).
    cluster.set_all_clocks(104_000);
    assert_eq!(
        rt.execute(
            None,
            DataCommand::PExpire {
                key: b("k"),
                milliseconds: 5_500,
            },
        )
        .await
        .unwrap(),
        DataResponse::Bool(true)
    );
    assert_eq!(
        rt.execute(None, DataCommand::Ttl { key: b("k") })
            .await
            .unwrap(),
        DataResponse::Int(5)
    );
    assert_eq!(
        rt.execute(None, DataCommand::PTtl { key: b("k") })
            .await
            .unwrap(),
        DataResponse::Int(5_500)
    );

    // 7. EXPIREAT (unix_seconds).
    cluster.set_all_clocks(105_000);
    assert_eq!(
        rt.execute(
            None,
            DataCommand::ExpireAt {
                key: b("k"),
                unix_seconds: 200,
            },
        )
        .await
        .unwrap(),
        DataResponse::Bool(true)
    );
    assert_eq!(
        rt.execute(None, DataCommand::PTtl { key: b("k") })
            .await
            .unwrap(),
        DataResponse::Int(95_000)
    );

    // 8. PEXPIREAT (unix_ms).
    cluster.set_all_clocks(106_000);
    assert_eq!(
        rt.execute(
            None,
            DataCommand::PExpireAt {
                key: b("k"),
                unix_ms: 205_432,
            },
        )
        .await
        .unwrap(),
        DataResponse::Bool(true)
    );
    assert_eq!(
        rt.execute(None, DataCommand::PTtl { key: b("k") })
            .await
            .unwrap(),
        DataResponse::Int(99_432)
    );

    // 9. PERSIST clears TTL -> true first time, false when already persistent or absent.
    assert_eq!(
        rt.execute(None, DataCommand::Persist { key: b("k") })
            .await
            .unwrap(),
        DataResponse::Bool(true)
    );
    assert_eq!(
        rt.execute(None, DataCommand::Ttl { key: b("k") })
            .await
            .unwrap(),
        DataResponse::Int(-1)
    );
    assert_eq!(
        rt.execute(None, DataCommand::Persist { key: b("k") })
            .await
            .unwrap(),
        DataResponse::Bool(false)
    );
    assert_eq!(
        rt.execute(None, DataCommand::Persist { key: b("missing") })
            .await
            .unwrap(),
        DataResponse::Bool(false)
    );
    assert_eq!(
        rt.execute(
            None,
            DataCommand::Expire {
                key: b("missing"),
                seconds: 10,
            },
        )
        .await
        .unwrap(),
        DataResponse::Bool(false)
    );
    assert_eq!(
        rt.execute(None, DataCommand::PTtl { key: b("missing") })
            .await
            .unwrap(),
        DataResponse::Int(-2)
    );

    let view = cluster.wait_all_converged().await;
    assert_eq!(view.data.entries[&b("k")].version, 9);
    assert_eq!(view.data.entries[&b("k")].expires_at_ms, None);

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn immediate_expiry_and_lazy_expiration_reclaim_logical_bytes() {
    let cluster = TtlCluster::start("immediate-lazy", None, [100_000; 3]).await;
    let leader = cluster.leader().await;
    let rt = &cluster.runtimes[&leader];

    // 1. Set with RelativeMs(0) and AbsoluteMs(ts <= command_ts_ms) on absent and live keys.
    assert_eq!(
        rt.execute(
            None,
            set_ttl_cmd("doa_rel", "v", SetCondition::Always, TtlSpec::RelativeMs(0)),
        )
        .await
        .unwrap(),
        DataResponse::Mutation(MutationResult {
            applied: true,
            version: 0,
            prev_value: None,
        })
    );
    assert_eq!(
        rt.execute(
            None,
            set_ttl_cmd(
                "doa_abs",
                "v",
                SetCondition::Always,
                TtlSpec::AbsoluteMs(100_000)
            ),
        )
        .await
        .unwrap(),
        DataResponse::Mutation(MutationResult {
            applied: true,
            version: 0,
            prev_value: None,
        })
    );

    // Existing live keys overwritten/expired via Set/Expire/PExpire/ExpireAt/PExpireAt.
    for (k, cmd) in [
        (
            "imm_set_rel0",
            set_ttl_cmd(
                "imm_set_rel0",
                "v2",
                SetCondition::Always,
                TtlSpec::RelativeMs(0),
            ),
        ),
        (
            "imm_set_abs_past",
            set_ttl_cmd(
                "imm_set_abs_past",
                "v2",
                SetCondition::Always,
                TtlSpec::AbsoluteMs(99_999),
            ),
        ),
        (
            "imm_expire0",
            DataCommand::Expire {
                key: b("imm_expire0"),
                seconds: 0,
            },
        ),
        (
            "imm_pexpire_neg",
            DataCommand::PExpire {
                key: b("imm_pexpire_neg"),
                milliseconds: -5,
            },
        ),
        (
            "imm_expire_at_eq",
            DataCommand::ExpireAt {
                key: b("imm_expire_at_eq"),
                unix_seconds: 100,
            },
        ),
        (
            "imm_pexpire_at_past",
            DataCommand::PExpireAt {
                key: b("imm_pexpire_at_past"),
                unix_ms: 50_000,
            },
        ),
    ] {
        rt.execute(
            None,
            set_ttl_cmd(k, "initial", SetCondition::Always, TtlSpec::Clear),
        )
        .await
        .unwrap();
        let res = rt.execute(None, cmd).await.unwrap();
        match res {
            DataResponse::Mutation(m) => assert!(m.applied && m.version == 0),
            DataResponse::Bool(removed) => assert!(removed),
            other => panic!("unexpected immediate-expiry response for {k}: {other:?}"),
        }
    }

    let after_imm = cluster.wait_all_converged().await;
    assert_eq!(after_imm.data.logical_bytes, 0);
    assert!(after_imm.data.entries.is_empty());

    // 2. Lazy expirations on subsequent commands increment `lazy_expirations` and reclaim bytes.
    for k in ["lazy_del", "lazy_exp", "lazy_incr", "lazy_set"] {
        rt.execute(
            None,
            set_ttl_cmd(
                k,
                "payload-1234",
                SetCondition::Always,
                TtlSpec::RelativeMs(500),
            ),
        )
        .await
        .unwrap();
    }
    let before_lazy = cluster.wait_all_converged().await;
    assert!(before_lazy.data.logical_bytes > 0);

    cluster.set_all_clocks(101_000);
    assert_eq!(
        rt.execute(
            None,
            DataCommand::Del {
                key: b("lazy_del"),
                condition: DeleteCondition::Always,
                return_prev: false,
            },
        )
        .await
        .unwrap(),
        DataResponse::Mutation(MutationResult {
            applied: false,
            version: 0,
            prev_value: None,
        })
    );
    assert_eq!(
        rt.execute(
            None,
            DataCommand::Expire {
                key: b("lazy_exp"),
                seconds: 10,
            },
        )
        .await
        .unwrap(),
        DataResponse::Bool(false)
    );
    assert_eq!(
        rt.execute(
            None,
            DataCommand::Incr {
                key: b("lazy_incr")
            }
        )
        .await
        .unwrap(),
        DataResponse::Int(1)
    );
    assert_eq!(
        rt.execute(
            None,
            set_ttl_cmd(
                "lazy_set",
                "dead",
                SetCondition::Always,
                TtlSpec::RelativeMs(0)
            ),
        )
        .await
        .unwrap(),
        DataResponse::Mutation(MutationResult {
            applied: true,
            version: 0,
            prev_value: None,
        })
    );

    let after_lazy = cluster.wait_all_converged().await;
    assert_eq!(
        after_lazy.data.logical_bytes,
        (b("lazy_incr").len() + 8) as u64
    );
    for sm in cluster.state_machines.values() {
        let m = sm.data_metrics().await;
        assert_eq!(m.lazy_expirations, 4);
        assert_eq!(m.keys_bytes, 0);
        assert_eq!(m.keys_int64, 1);
    }

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cas_post_expiry_evaluation_and_lazy_eviction() {
    let cluster = TtlCluster::start("cas-post-expiry", None, [10_000; 3]).await;
    let leader = cluster.leader().await;
    let rt = &cluster.runtimes[&leader];

    for k in ["k_nx", "k_xx", "k_ver", "k_eq", "k_del_ver", "k_del_eq"] {
        rt.execute(
            None,
            set_ttl_cmd(k, "v1", SetCondition::Always, TtlSpec::RelativeMs(500)),
        )
        .await
        .unwrap();
    }
    cluster.wait_all_converged().await;

    cluster.set_all_clocks(10_600);

    // IfAbsent succeeds with version 1.
    assert_eq!(
        rt.execute(
            None,
            set_ttl_cmd("k_nx", "recreated", SetCondition::IfAbsent, TtlSpec::Clear),
        )
        .await
        .unwrap(),
        DataResponse::Mutation(MutationResult {
            applied: true,
            version: 1,
            prev_value: None,
        })
    );

    // IfPresent, IfVersion, IfValueEq all fail and lazily evict expired entries.
    for op in [
        DataCommand::Set {
            key: b("k_xx"),
            value: b("nope"),
            condition: SetCondition::IfPresent,
            ttl: TtlSpec::Clear,
            return_prev: true,
        },
        DataCommand::Set {
            key: b("k_ver"),
            value: b("nope"),
            condition: SetCondition::IfVersion(1),
            ttl: TtlSpec::Clear,
            return_prev: true,
        },
        DataCommand::Set {
            key: b("k_eq"),
            value: b("nope"),
            condition: SetCondition::IfValueEq(b("v1")),
            ttl: TtlSpec::Clear,
            return_prev: true,
        },
        DataCommand::Del {
            key: b("k_del_ver"),
            condition: DeleteCondition::IfVersion(1),
            return_prev: true,
        },
        DataCommand::Del {
            key: b("k_del_eq"),
            condition: DeleteCondition::IfValueEq(b("v1")),
            return_prev: true,
        },
    ] {
        assert_eq!(
            rt.execute(None, op).await.unwrap(),
            DataResponse::Mutation(MutationResult {
                applied: false,
                version: 0,
                prev_value: None,
            })
        );
    }

    let view = cluster.wait_all_converged().await;
    assert_eq!(view.data.entries.len(), 1);
    assert!(view.data.entries.contains_key(b("k_nx").as_slice()));
    assert_eq!(
        view.data.logical_bytes,
        (b("k_nx").len() + b("recreated").len()) as u64
    );
    for sm in cluster.state_machines.values() {
        let m = sm.data_metrics().await;
        assert_eq!(m.lazy_expirations, 6);
        assert_eq!(m.cas_attempts, 6);
        assert_eq!(m.cas_succeeded, 1);
        assert_eq!(m.cas_rejected, 5);
    }

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rich_collection_ttl_expiry_reclaims_bytes_and_gauges() {
    let cluster = TtlCluster::start("rich-ttl", None, [10_000; 3]).await;
    let leader = cluster.leader().await;
    let rt = &cluster.runtimes[&leader];

    rt.execute(
        None,
        DataCommand::HSet {
            key: b("h"),
            entries: vec![(b("f1"), b("val1")), (b("f2"), b("val2"))],
        },
    )
    .await
    .unwrap();
    rt.execute(
        None,
        DataCommand::RPush {
            key: b("l"),
            values: vec![b("a"), b("b"), b("c")],
        },
    )
    .await
    .unwrap();
    rt.execute(
        None,
        DataCommand::SAdd {
            key: b("s"),
            members: vec![b("m1"), b("m2")],
        },
    )
    .await
    .unwrap();
    rt.execute(
        None,
        DataCommand::ZAdd {
            key: b("z"),
            options: ZAddOptions::default(),
            items: vec![
                (TotalF64::new(10.0).unwrap(), b("z1")),
                (TotalF64::new(20.0).unwrap(), b("z2")),
            ],
        },
    )
    .await
    .unwrap();

    for (key, ms) in [("h", 1_000), ("l", 1_500), ("s", 2_000), ("z", 2_500)] {
        assert_eq!(
            rt.execute(
                None,
                DataCommand::PExpire {
                    key: b(key),
                    milliseconds: ms,
                },
            )
            .await
            .unwrap(),
            DataResponse::Bool(true)
        );
    }

    let populated = cluster.wait_all_converged().await;
    assert!(populated.data.logical_bytes > 0);
    let m_pop = cluster.state_machines[&leader].data_metrics().await;
    assert_eq!(m_pop.keys_hash, 1);
    assert_eq!(m_pop.keys_list, 1);
    assert_eq!(m_pop.keys_set, 1);
    assert_eq!(m_pop.keys_zset, 1);

    // Advance past all 4 expirations; read barrier expires "h" and advances logical_clock_ms,
    // and active sweep clears any remaining expired containers from entries.
    cluster.set_all_clocks(15_000);
    assert_eq!(
        rt.execute(None, DataCommand::HGetAll { key: b("h") })
            .await
            .unwrap(),
        DataResponse::FieldValues(Vec::new())
    );
    assert_eq!(
        rt.execute(
            None,
            DataCommand::LRange {
                key: b("l"),
                start: 0,
                stop: -1,
            },
        )
        .await
        .unwrap(),
        DataResponse::BytesList(Vec::new())
    );
    assert_eq!(
        rt.execute(None, DataCommand::SMembers { key: b("s") })
            .await
            .unwrap(),
        DataResponse::BytesList(Vec::new())
    );
    assert_eq!(
        rt.execute(
            None,
            DataCommand::ZRange {
                key: b("z"),
                start: 0,
                stop: -1,
            },
        )
        .await
        .unwrap(),
        DataResponse::ScoredMembers(Vec::new())
    );

    let mut rng = SeededRng::new(0x777);
    assert_eq!(rt.sweep_expired_once(16, &mut rng).await.unwrap(), 3);

    let emptied = cluster.wait_all_converged().await;
    assert_eq!(emptied.data.logical_bytes, 0);
    assert!(emptied.data.entries.is_empty());

    for sm in cluster.state_machines.values() {
        let m = sm.data_metrics().await;
        assert_eq!(m.logical_bytes, 0);
        assert_eq!(m.keys_hash, 0);
        assert_eq!(m.keys_list, 0);
        assert_eq!(m.keys_set, 0);
        assert_eq!(m.keys_zset, 0);
    }

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn active_sweep_respects_batch_bounds_and_rejects_followers() {
    let cluster = TtlCluster::start("sweep-batch", Some(3), [1_000; 3]).await;
    let leader = cluster.leader().await;
    let followers = cluster.followers_of(leader);
    let rt = &cluster.runtimes[&leader];

    let mut rng = SeededRng::new(0x1122_3344);
    // Follower rejects sweep without touching ProposalClock.
    assert!(matches!(
        cluster.runtimes[&followers[0]]
            .sweep_expired_once(10, &mut rng)
            .await,
        Err(ReplicatedDataError::NotLeader { .. })
    ));
    assert_eq!(
        cluster.runtimes[&followers[0]]
            .proposal_clock()
            .last_stamped_ms(),
        0
    );

    // Nothing expired -> returns Ok(0) with zero Raft log writes.
    let idx_empty = cluster.last_log_index(leader);
    assert_eq!(rt.sweep_expired_once(10, &mut rng).await.unwrap(), 0);
    assert_eq!(cluster.last_log_index(leader), idx_empty);

    for i in 0..12 {
        rt.execute(
            None,
            set_ttl_cmd(
                &format!("exp-{i:02}"),
                "v",
                SetCondition::Always,
                TtlSpec::RelativeMs(1_000),
            ),
        )
        .await
        .unwrap();
    }
    for i in 0..4 {
        rt.execute(
            None,
            set_ttl_cmd(
                &format!("keep-{i:02}"),
                "v",
                SetCondition::Always,
                TtlSpec::RelativeMs(50_000),
            ),
        )
        .await
        .unwrap();
    }
    cluster.wait_all_converged().await;

    cluster.set_all_clocks(3_000);
    // max_batch == 0 returns Ok(0) with zero Raft writes.
    let idx_before_zero = cluster.last_log_index(leader);
    assert_eq!(rt.sweep_expired_once(0, &mut rng).await.unwrap(), 0);
    assert_eq!(cluster.last_log_index(leader), idx_before_zero);

    assert_eq!(rt.sweep_expired_once(5, &mut rng).await.unwrap(), 5);
    assert_eq!(rt.sweep_expired_once(5, &mut rng).await.unwrap(), 5);
    assert_eq!(rt.sweep_expired_once(5, &mut rng).await.unwrap(), 2);

    let idx_done = cluster.last_log_index(leader);
    assert_eq!(rt.sweep_expired_once(5, &mut rng).await.unwrap(), 0);
    assert_eq!(cluster.last_log_index(leader), idx_done);

    let view = cluster.wait_all_converged().await;
    assert_eq!(view.data.entries.len(), 4);
    for sm in cluster.state_machines.values() {
        assert_eq!(sm.data_metrics().await.active_expirations, 12);
    }

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn active_sweep_vs_concurrent_ttl_refresh_race_safety() {
    let cluster = TtlCluster::start("sweep-refresh-race", None, [1_000; 3]).await;
    let leader = cluster.leader().await;
    let rt = &cluster.runtimes[&leader];

    for i in 0..5 {
        rt.execute(
            None,
            set_ttl_cmd(
                &format!("race-{i}"),
                &format!("val-{i}"),
                SetCondition::Always,
                TtlSpec::RelativeMs(500),
            ),
        )
        .await
        .unwrap();
    }
    cluster.wait_all_converged().await;

    // Sample expired candidates as of t = 2_000.
    let mut rng = SeededRng::new(0x9988_7766);
    let sampled = rt
        .state_machine()
        .collect_expired_keys(2_000, 10, &mut rng)
        .await;
    assert_eq!(sampled.len(), 5);
    let refreshed_key = sampled[0].clone();

    // Concurrent PExpire stamped before expiry (t = 1_200 -> expires_at_ms = 12_000)
    // commits through Raft before the stale ExpireBatch { as_of_ts_ms: 2_000 } arrives.
    cluster.set_all_clocks(1_200);
    assert_eq!(
        rt.execute(
            None,
            DataCommand::PExpire {
                key: refreshed_key.clone(),
                milliseconds: 10_800,
            },
        )
        .await
        .unwrap(),
        DataResponse::Bool(true)
    );
    cluster.set_all_clocks(2_000);

    // Submit the stale ExpireBatch sampled prior to refresh.
    let write = rt
        .raft()
        .client_write(RaftCommand::ExpireBatch {
            as_of_ts_ms: 2_000,
            keys: sampled.clone(),
        })
        .await
        .unwrap();
    assert_eq!(write.data, RaftResponse::Expired { count: 4 });

    let view = cluster.wait_all_converged().await;
    assert_eq!(view.data.entries.len(), 1);
    assert!(view.data.entries.contains_key(&refreshed_key));

    let refreshed_name = String::from_utf8(refreshed_key.clone()).unwrap();
    let expected_val = format!("val-{}", refreshed_name.strip_prefix("race-").unwrap());
    assert_eq!(
        rt.execute(
            None,
            DataCommand::GetWithMeta {
                key: refreshed_key.clone(),
            },
        )
        .await
        .unwrap(),
        DataResponse::BytesWithMeta(Some(homekv::data_model::BytesMetaView {
            value: expected_val.into_bytes(),
            version: 2,
            expires_at_ms: Some(12_000),
        }))
    );

    for sm in cluster.state_machines.values() {
        assert_eq!(sm.data_metrics().await.active_expirations, 4);
    }

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn background_expiry_sweeper_task_autosweeps_and_shuts_down_cleanly() {
    let default_cfg = ExpirySweepConfig::default();
    assert_eq!(default_cfg.interval, Duration::from_millis(100));
    assert_eq!(default_cfg.max_batch, 64);
    assert_eq!(default_cfg.seed, 0x484B_565F_5454_4C38);

    let cluster = TtlCluster::start("bg-sweeper", None, [10_000; 3]).await;
    let leader = cluster.leader().await;
    let followers = cluster.followers_of(leader);
    let rt = &cluster.runtimes[&leader];

    for i in 0..16 {
        rt.execute(
            None,
            set_ttl_cmd(
                &format!("auto-{i:02}"),
                "ephemeral",
                SetCondition::Always,
                TtlSpec::RelativeMs(500),
            ),
        )
        .await
        .unwrap();
    }
    for i in 0..2 {
        rt.execute(
            None,
            set_ttl_cmd(
                &format!("persist-{i}"),
                "keep",
                SetCondition::Always,
                TtlSpec::Clear,
            ),
        )
        .await
        .unwrap();
    }
    cluster.wait_all_converged().await;

    cluster.set_all_clocks(11_000);

    let cfg = ExpirySweepConfig {
        interval: Duration::from_millis(15),
        max_batch: 6,
        seed: 0x1234_5678,
    };
    let tasks: Vec<_> = cluster
        .nodes
        .keys()
        .map(|id| cluster.runtimes[id].spawn_expiry_sweeper(cfg))
        .collect();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let m = cluster.state_machines[&leader].data_metrics().await;
        if m.active_expirations == 16 && m.keys_bytes == 2 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "background sweeper did not clear expired keys in time: {m:?}"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    // Followers silently skipped ticks without stamping ProposalClock.
    for &f in &followers {
        assert_eq!(cluster.runtimes[&f].proposal_clock().last_stamped_ms(), 0);
    }

    for task in tasks {
        tokio::time::timeout(Duration::from_secs(2), task.shutdown())
            .await
            .expect("sweeper shutdown timeout");
    }

    // Also verify abort-on-drop cleanly aborts without blocking.
    let drop_task = rt.spawn_expiry_sweeper(ExpirySweepConfig {
        interval: Duration::ZERO,
        max_batch: 0,
        seed: 1,
    });
    drop(drop_task);

    cluster.wait_all_converged().await;
    cluster.shutdown().await;
}

async fn run_dst_cluster_schedule(
    tag: &str,
    seed: u64,
) -> (
    u64,
    StateMachineViewV2,
    Vec<openraft::Entry<HomeKvRaftConfig>>,
) {
    let cluster = TtlCluster::start(tag, None, [10_000; 3]).await;
    let leader = cluster.leader().await;
    let rt = &cluster.runtimes[&leader];
    let mut rng = SeededRng::new(seed);

    for step in 0..24u64 {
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

        let _ = rt.execute(tok, op).await;
        if step % 4 == 3 {
            let _ = rt.sweep_expired_once(3, &mut rng).await.unwrap();
        }
    }

    cluster.set_all_clocks(20_000);
    let _ = rt.sweep_expired_once(4, &mut rng).await.unwrap();
    let final_view = cluster.wait_all_converged().await;
    let digest = cluster.state_machines[&leader].state_digest().await;

    let mut store = cluster.stores[&leader].clone();
    let wal_entries = store.try_get_log_entries(..).await.unwrap();

    cluster.shutdown().await;
    (digest, final_view, wal_entries)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dst_determinism_and_wal_vs_snapshot_v2_parity() {
    let seed = 0xDEAD_BEEF_2026_0008;
    let (digest_a, view_a, wal_a) = run_dst_cluster_schedule("dst-a", seed).await;
    let (digest_b, view_b, _wal_b) = run_dst_cluster_schedule("dst-b", seed).await;

    assert_eq!(digest_a, digest_b);
    assert_eq!(view_a.data, view_b.data);

    // Different seed must yield a distinct deterministic sweep state.
    let (digest_other, _, _) = run_dst_cluster_schedule("dst-other", seed ^ 0xffff).await;
    assert_ne!(digest_a, digest_other);

    // Full WAL replay vs mid-stream Snapshot v2 (reopen + install_snapshot) + WAL tail replay.
    let dir = TempDir::new("dst-wal-snap");
    let snap_path = dir.0.join("mid.snapshot");
    let mid = wal_a.len() / 2;
    assert!(mid > 0 && mid < wal_a.len());

    let mut full_wal_sm = HomeKvStateMachine::default();
    full_wal_sm.apply(wal_a.clone()).await.unwrap();

    let mut snap_sm = HomeKvStateMachine::open(&snap_path).unwrap();
    snap_sm.apply(wal_a[..mid].to_vec()).await.unwrap();
    let built_snap = snap_sm
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    drop(snap_sm);

    let mut reopened_tail_sm = HomeKvStateMachine::open(&snap_path).unwrap();
    reopened_tail_sm.apply(wal_a[mid..].to_vec()).await.unwrap();

    let mut installed_tail_sm = HomeKvStateMachine::default();
    installed_tail_sm
        .install_snapshot(&built_snap.meta, built_snap.snapshot)
        .await
        .unwrap();
    installed_tail_sm
        .apply(wal_a[mid..].to_vec())
        .await
        .unwrap();

    assert_eq!(full_wal_sm.state_digest().await, digest_a);
    assert_eq!(reopened_tail_sm.state_digest().await, digest_a);
    assert_eq!(installed_tail_sm.state_digest().await, digest_a);
    assert_eq!(
        full_wal_sm.view_v2().await,
        reopened_tail_sm.view_v2().await
    );
    assert_eq!(
        full_wal_sm.view_v2().await,
        installed_tail_sm.view_v2().await
    );
    assert_eq!(full_wal_sm.view_v2().await.data, view_a.data);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn runtime_constructors_debug_and_read_barrier_refresh_interleaving() {
    let cluster = TtlCluster::start("rt-misc", None, [10_000; 3]).await;
    let leader = cluster.leader().await;
    let follower = cluster.followers_of(leader)[0];

    assert!(is_raft_leader(&cluster.nodes[&leader]).is_ok());
    assert!(is_raft_leader(&cluster.nodes[&follower]).is_err());

    let default_rt = ReplicatedDataRuntime::new(
        cluster.nodes[&leader].clone(),
        cluster.state_machines[&leader].clone(),
    );
    assert!(format!("{default_rt:?}").contains("ReplicatedDataRuntime"));
    assert!(default_rt.clock().now_ms() > 0);

    let custom_pclock = Arc::new(ProposalClock::new(25_000));
    let custom_rt = ReplicatedDataRuntime::with_clocks(
        cluster.nodes[&leader].clone(),
        cluster.state_machines[&leader].clone(),
        cluster.clocks[&leader].clone(),
        custom_pclock.clone(),
    );
    assert_eq!(custom_rt.proposal_clock().last_stamped_ms(), 25_000);

    custom_rt
        .execute(
            None,
            set_ttl_cmd("k", "v1", SetCondition::Always, TtlSpec::RelativeMs(1_000)),
        )
        .await
        .unwrap();
    // ProposalClock(25_000) stamped 25_000 -> expires_at_ms = 26_000.
    // Simulate concurrent refresh before read barrier ExpireBatch commits at 26_500.
    custom_rt
        .execute(
            None,
            DataCommand::PExpire {
                key: b("k"),
                milliseconds: 5_000,
            },
        )
        .await
        .unwrap();
    let write = custom_rt
        .raft()
        .client_write(RaftCommand::ExpireBatch {
            as_of_ts_ms: 26_500,
            keys: vec![b("k")],
        })
        .await
        .unwrap();
    assert_eq!(write.data, RaftResponse::Expired { count: 0 });
    assert_eq!(
        custom_rt
            .execute(None, DataCommand::Get { key: b("k") })
            .await
            .unwrap(),
        DataResponse::OptBytes(Some(b("v1")))
    );

    cluster.wait_all_converged().await;
    cluster.shutdown().await;
}
