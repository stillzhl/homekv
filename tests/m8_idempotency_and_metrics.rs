mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use homekv::data_model::{
    DataCommand, DataError, DataModelLimits, DataModelMetricsSnapshot, DataResponse, DataValue,
    DeleteCondition, IdempotencySession, IdempotencyToken, MutationResult, SeededRng, SetCondition,
    ShardData, SimClock, TotalF64, TtlSpec, ZAddOptions,
};
use homekv::raft::{
    HomeKvRaftConfig, HomeKvStateMachine, RaftCommand, RaftMutation, RaftNode, RaftNodeId,
    ReplicatedDataError, ReplicatedDataRuntime, StateMachineViewV2,
    DEFAULT_SNAPSHOT_RECEIVE_LIMIT_BYTES,
};
use homekv::raft_network::HomeKvRaftNetworkFactory;
use homekv::raft_storage::{HomeKvRaftLogStore, RaftWalConfig};
use homekv::raft_transport::{BootstrapNode, TestLinkController, ThreeNodeBootstrap};
use openraft::error::{ClientWriteError, InitializeError, RaftError};
use openraft::raft::Raft;
use openraft::storage::{RaftLogStorage, RaftStateMachine};
use openraft::{Config, SnapshotPolicy};
use tokio::task::JoinSet;

const SNAP_MAGIC: &[u8; 8] = b"HKVSNAP1";
const SNAP_HEADER_LEN: usize = 24;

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
            "homekv-m8-dedup-{tag}-{}-{seq}-{nonce}",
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

fn peek_snapshot_version(bytes: &[u8]) -> u16 {
    assert!(bytes.len() >= SNAP_HEADER_LEN + 2);
    assert_eq!(&bytes[..8], SNAP_MAGIC);
    u16::from_le_bytes(
        bytes[SNAP_HEADER_LEN..SNAP_HEADER_LEN + 2]
            .try_into()
            .unwrap(),
    )
}

struct DedupCluster {
    root: TempDir,
    cluster_name: String,
    bootstrap: ThreeNodeBootstrap,
    limits: DataModelLimits,
    non_voting_follower: Option<RaftNodeId>,
    links: TestLinkController,
    nodes: BTreeMap<RaftNodeId, Raft<HomeKvRaftConfig>>,
    state_machines: BTreeMap<RaftNodeId, HomeKvStateMachine>,
    stores: BTreeMap<RaftNodeId, HomeKvRaftLogStore>,
    clocks: BTreeMap<RaftNodeId, Arc<SimClock>>,
    runtimes: BTreeMap<RaftNodeId, ReplicatedDataRuntime>,
}

impl DedupCluster {
    async fn start(
        tag: &str,
        non_voting_follower: Option<RaftNodeId>,
        initial_clocks: [u64; 3],
        limits: DataModelLimits,
    ) -> Self {
        let root = TempDir::new(tag);
        let port_base = 30_000 + ((PORT_SEQ.fetch_add(1, Ordering::Relaxed) % 200) * 10) as u16;
        let cluster_name = format!("homekv-m8-dedup-{tag}-{port_base}");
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

        let (nodes, state_machines, stores, clocks, runtimes) = Self::boot_nodes(
            &root.0,
            &cluster_name,
            &bootstrap,
            non_voting_follower,
            initial_clocks,
            limits,
            &links,
            true,
        )
        .await;

        Self {
            root,
            cluster_name,
            bootstrap,
            limits,
            non_voting_follower,
            links,
            nodes,
            state_machines,
            stores,
            clocks,
            runtimes,
        }
    }

    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    async fn boot_nodes(
        root_dir: &std::path::Path,
        cluster_name: &str,
        bootstrap: &ThreeNodeBootstrap,
        non_voting_follower: Option<RaftNodeId>,
        initial_clocks: [u64; 3],
        limits: DataModelLimits,
        links: &TestLinkController,
        initialize_if_needed: bool,
    ) -> (
        BTreeMap<RaftNodeId, Raft<HomeKvRaftConfig>>,
        BTreeMap<RaftNodeId, HomeKvStateMachine>,
        BTreeMap<RaftNodeId, HomeKvRaftLogStore>,
        BTreeMap<RaftNodeId, Arc<SimClock>>,
        BTreeMap<RaftNodeId, ReplicatedDataRuntime>,
    ) {
        let mut factories = BTreeMap::new();
        let mut nodes = BTreeMap::new();
        let mut state_machines = BTreeMap::new();
        let mut stores = BTreeMap::new();
        let mut clocks = BTreeMap::new();
        let mut runtimes = BTreeMap::new();

        for id in 1..=3u64 {
            let cfg = Arc::new(
                Config {
                    cluster_name: cluster_name.to_string(),
                    heartbeat_interval: 25,
                    election_timeout_min: 240,
                    election_timeout_max: 400,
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
                HomeKvRaftNetworkFactory::new(id, bootstrap.clone(), 64, links.clone()).unwrap();
            let store = HomeKvRaftLogStore::open_with_config(
                root_dir.join(format!("node-{id}.raft")),
                RaftWalConfig::default(),
            )
            .unwrap();
            let sm = HomeKvStateMachine::open_with_data_limits(
                root_dir.join(format!("node-{id}.snapshot")),
                DEFAULT_SNAPSHOT_RECEIVE_LIMIT_BYTES,
                limits,
            )
            .unwrap();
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

        if initialize_if_needed {
            let members = BTreeMap::from([
                (1, RaftNode::new(bootstrap.nodes[&1].raft_endpoint.clone())),
                (2, RaftNode::new(bootstrap.nodes[&2].raft_endpoint.clone())),
                (3, RaftNode::new(bootstrap.nodes[&3].raft_endpoint.clone())),
            ]);
            match nodes[&1].initialize(members).await {
                Ok(_) | Err(RaftError::APIError(InitializeError::NotAllowed(_))) => {}
                Err(e) => panic!("initialize cluster failed: {e:?}"),
            }
        }

        (nodes, state_machines, stores, clocks, runtimes)
    }

    async fn restart_all(self, clocks_after: [u64; 3]) -> Self {
        let Self {
            root,
            cluster_name,
            bootstrap,
            limits,
            non_voting_follower,
            nodes,
            ..
        } = self;

        for raft in nodes.into_values() {
            tokio::time::timeout(Duration::from_secs(10), raft.shutdown())
                .await
                .expect("raft shutdown timeout")
                .unwrap();
        }

        let links = TestLinkController::default();
        let (nodes, state_machines, stores, clocks, runtimes) = Self::boot_nodes(
            &root.0,
            &cluster_name,
            &bootstrap,
            non_voting_follower,
            clocks_after,
            limits,
            &links,
            false,
        )
        .await;

        Self {
            root,
            cluster_name,
            bootstrap,
            limits,
            non_voting_follower,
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

    fn snapshot_path(&self, id: RaftNodeId) -> PathBuf {
        self.root.0.join(format!("node-{id}.snapshot"))
    }

    async fn execute_on(
        nodes: &BTreeMap<RaftNodeId, Raft<HomeKvRaftConfig>>,
        runtimes: &BTreeMap<RaftNodeId, ReplicatedDataRuntime>,
        token: Option<IdempotencyToken>,
        op: DataCommand,
    ) -> Result<DataResponse, ReplicatedDataError> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let leader = support::authoritative_leader(nodes, None).await;
            match runtimes[&leader].execute(token, op.clone()).await {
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

    async fn execute_authoritative(
        &self,
        token: Option<IdempotencyToken>,
        op: DataCommand,
    ) -> Result<DataResponse, ReplicatedDataError> {
        Self::execute_on(&self.nodes, &self.runtimes, token, op).await
    }

    async fn execute_session_authoritative(
        &self,
        session: &IdempotencySession,
        op: DataCommand,
    ) -> Result<DataResponse, ReplicatedDataError> {
        let token = session.token_for_command(&op);
        self.execute_authoritative(token, op).await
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
async fn exact_retry_after_leader_crash_across_all_non_idempotent_mutations() {
    let mut cluster = DedupCluster::start(
        "retry-all-mutations",
        None,
        [50_000; 3],
        DataModelLimits::default(),
    )
    .await;
    let old_leader = cluster.leader().await;
    let old_rt = cluster.runtimes[&old_leader].clone();

    // Seed prerequisites (for Del, LPop, RPop, GetSet, Append) without tokens.
    let setup_ops = vec![
        DataCommand::Set {
            key: b("del_ver"),
            value: b("dv1"),
            condition: SetCondition::Always,
            ttl: TtlSpec::Clear,
            return_prev: false,
        },
        DataCommand::Set {
            key: b("del_eq"),
            value: b("dv2"),
            condition: SetCondition::Always,
            ttl: TtlSpec::Clear,
            return_prev: false,
        },
        DataCommand::RPush {
            key: b("lpop_k"),
            values: vec![b("p1"), b("p2"), b("p3")],
        },
        DataCommand::RPush {
            key: b("rpop_k"),
            values: vec![b("q1"), b("q2"), b("q3")],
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
    ];
    for op in setup_ops {
        old_rt.execute(None, op).await.unwrap();
    }

    // All non-idempotent & conditional mutations committed on old leader with distinct tokens.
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
        DataCommand::Set {
            key: b("cas_k"),
            value: b("v3"),
            condition: SetCondition::IfValueEq(b("v2")),
            ttl: TtlSpec::Clear,
            return_prev: true,
        },
        DataCommand::Set {
            key: b("cas_k"),
            value: b("v4"),
            condition: SetCondition::IfPresent,
            ttl: TtlSpec::Clear,
            return_prev: true,
        },
        DataCommand::Del {
            key: b("del_ver"),
            condition: DeleteCondition::IfVersion(1),
            return_prev: true,
        },
        DataCommand::Del {
            key: b("del_eq"),
            condition: DeleteCondition::IfValueEq(b("dv2")),
            return_prev: true,
        },
        DataCommand::Incr { key: b("incr_k") },
        DataCommand::Decr { key: b("decr_k") },
        DataCommand::IncrBy {
            key: b("incrby_k"),
            delta: 7,
        },
        DataCommand::DecrBy {
            key: b("decrby_k"),
            delta: 5,
        },
        DataCommand::HIncrBy {
            key: b("hincr_k"),
            field: b("f"),
            delta: 9,
        },
        DataCommand::ZIncrBy {
            key: b("zincr_k"),
            delta: 3.5,
            member: b("m"),
        },
        DataCommand::LPush {
            key: b("lpush_k"),
            values: vec![b("a"), b("b")],
        },
        DataCommand::RPush {
            key: b("rpush_k"),
            values: vec![b("x"), b("y")],
        },
        DataCommand::LPop {
            key: b("lpop_k"),
            count: 1,
        },
        DataCommand::RPop {
            key: b("rpop_k"),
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
    ];

    let mut committed = Vec::with_capacity(ops.len());
    for (idx, op) in ops.into_iter().enumerate() {
        let tok = IdempotencyToken {
            client_id: 101,
            seq_no: (idx + 1) as u64,
        };
        let resp = old_rt.execute(Some(tok), op.clone()).await.unwrap();
        committed.push((tok, op, resp));
    }

    // Immediate leader crash before client observes replies or slow follower finishes catching up.
    cluster.isolate_and_kill(old_leader).await;
    let new_leader = support::authoritative_leader(&cluster.nodes, None).await;
    assert_ne!(new_leader, old_leader);

    let surviving: Vec<RaftNodeId> = cluster.nodes.keys().copied().collect();
    let pre_retry_mutations = cluster.state_machines[&new_leader]
        .metrics()
        .mutations_applied;

    // Retry every single command verbatim against the new leader.
    for (tok, op, expected_resp) in &committed {
        let retry_resp = cluster
            .execute_authoritative(Some(*tok), op.clone())
            .await
            .unwrap();
        assert_eq!(&retry_resp, expected_resp, "mismatch on retry for {op:?}");
    }

    let view = cluster.wait_nodes_converged(&surviving).await;
    assert_eq!(
        cluster.state_machines[&new_leader]
            .metrics()
            .mutations_applied,
        pre_retry_mutations
    );

    for &id in &surviving {
        let m = cluster.runtimes[&id].data_metrics().await;
        assert_eq!(m.dedup_hits, committed.len() as u64);
    }

    // Verify single execution of each mutation and exact version invariants.
    let cas_rec = view.data.entries.get(&b("cas_k")).unwrap();
    assert_eq!(cas_rec.value, DataValue::Bytes(b("v4")));
    assert_eq!(cas_rec.version, 4);
    assert!(!view.data.entries.contains_key(&b("del_ver")));
    assert!(!view.data.entries.contains_key(&b("del_eq")));

    assert_eq!(view.data.entries[&b("incr_k")].value, DataValue::Int64(1));
    assert_eq!(view.data.entries[&b("incr_k")].version, 1);
    assert_eq!(view.data.entries[&b("decr_k")].value, DataValue::Int64(-1));
    assert_eq!(view.data.entries[&b("decr_k")].version, 1);
    assert_eq!(view.data.entries[&b("incrby_k")].value, DataValue::Int64(7));
    assert_eq!(view.data.entries[&b("incrby_k")].version, 1);
    assert_eq!(
        view.data.entries[&b("decrby_k")].value,
        DataValue::Int64(-5)
    );
    assert_eq!(view.data.entries[&b("decrby_k")].version, 1);
    assert_eq!(
        view.data
            .read(&DataCommand::HGet {
                key: b("hincr_k"),
                field: b("f"),
            })
            .unwrap(),
        DataResponse::OptBytes(Some(b("9")))
    );
    assert_eq!(view.data.entries[&b("hincr_k")].version, 1);
    assert_eq!(
        view.data
            .read(&DataCommand::ZScore {
                key: b("zincr_k"),
                member: b("m"),
            })
            .unwrap(),
        DataResponse::OptScore(Some(TotalF64::new(3.5).unwrap()))
    );
    assert_eq!(view.data.entries[&b("zincr_k")].version, 1);
    assert_eq!(
        view.data
            .read(&DataCommand::LRange {
                key: b("lpush_k"),
                start: 0,
                stop: -1,
            })
            .unwrap(),
        DataResponse::BytesList(vec![b("b"), b("a")])
    );
    assert_eq!(view.data.entries[&b("lpush_k")].version, 1);
    assert_eq!(
        view.data
            .read(&DataCommand::LRange {
                key: b("rpush_k"),
                start: 0,
                stop: -1,
            })
            .unwrap(),
        DataResponse::BytesList(vec![b("x"), b("y")])
    );
    assert_eq!(view.data.entries[&b("rpush_k")].version, 1);
    assert_eq!(
        view.data
            .read(&DataCommand::LRange {
                key: b("lpop_k"),
                start: 0,
                stop: -1,
            })
            .unwrap(),
        DataResponse::BytesList(vec![b("p2"), b("p3")])
    );
    assert_eq!(view.data.entries[&b("lpop_k")].version, 2);
    assert_eq!(
        view.data
            .read(&DataCommand::LRange {
                key: b("rpop_k"),
                start: 0,
                stop: -1,
            })
            .unwrap(),
        DataResponse::BytesList(vec![b("q1"), b("q2")])
    );
    assert_eq!(view.data.entries[&b("rpop_k")].version, 2);
    assert_eq!(
        view.data.entries[&b("getset_k")].value,
        DataValue::Bytes(b("new_gs"))
    );
    assert_eq!(view.data.entries[&b("getset_k")].version, 2);
    assert_eq!(
        view.data.entries[&b("append_k")].value,
        DataValue::Bytes(b("hello world"))
    );
    assert_eq!(view.data.entries[&b("append_k")].version, 2);

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tokenized_deterministic_rejections_cached_without_double_counting() {
    let mut cluster = DedupCluster::start(
        "cached-rejections",
        None,
        [20_000; 3],
        DataModelLimits::default(),
    )
    .await;
    let old_leader = cluster.leader().await;
    let old_rt = cluster.runtimes[&old_leader].clone();

    old_rt
        .execute(
            None,
            DataCommand::Set {
                key: b("str"),
                value: b("not-int"),
                condition: SetCondition::Always,
                ttl: TtlSpec::Clear,
                return_prev: false,
            },
        )
        .await
        .unwrap();
    old_rt
        .execute(
            None,
            DataCommand::IncrBy {
                key: b("max_i64"),
                delta: i64::MAX,
            },
        )
        .await
        .unwrap();
    old_rt
        .execute(
            None,
            DataCommand::Set {
                key: b("cas_k"),
                value: b("v1"),
                condition: SetCondition::Always,
                ttl: TtlSpec::Clear,
                return_prev: false,
            },
        )
        .await
        .unwrap();

    let tok_wt = IdempotencyToken {
        client_id: 202,
        seq_no: 1,
    };
    let op_wt = DataCommand::Incr { key: b("str") };
    assert_eq!(
        old_rt.execute(Some(tok_wt), op_wt.clone()).await,
        Err(ReplicatedDataError::Data(DataError::WrongType))
    );

    let tok_ov = IdempotencyToken {
        client_id: 202,
        seq_no: 2,
    };
    let op_ov = DataCommand::Incr { key: b("max_i64") };
    assert_eq!(
        old_rt.execute(Some(tok_ov), op_ov.clone()).await,
        Err(ReplicatedDataError::Data(DataError::IntegerOverflow))
    );

    let tok_cas_fail = IdempotencyToken {
        client_id: 202,
        seq_no: 3,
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
    assert_eq!(
        old_rt
            .execute(Some(tok_cas_fail), op_cas_fail.clone())
            .await
            .unwrap(),
        expected_cas
    );

    cluster.wait_all_converged().await;
    cluster.isolate_and_kill(old_leader).await;
    let new_leader = support::authoritative_leader(&cluster.nodes, None).await;
    let surviving: Vec<RaftNodeId> = cluster.nodes.keys().copied().collect();
    let mutations_before_retry = cluster.state_machines[&new_leader]
        .metrics()
        .mutations_applied;

    // Retries on new leader return cached rejections verbatim.
    assert_eq!(
        cluster.execute_authoritative(Some(tok_wt), op_wt).await,
        Err(ReplicatedDataError::Data(DataError::WrongType))
    );
    assert_eq!(
        cluster.execute_authoritative(Some(tok_ov), op_ov).await,
        Err(ReplicatedDataError::Data(DataError::IntegerOverflow))
    );
    assert_eq!(
        cluster
            .execute_authoritative(Some(tok_cas_fail), op_cas_fail)
            .await
            .unwrap(),
        expected_cas
    );

    cluster.wait_nodes_converged(&surviving).await;
    assert_eq!(
        cluster.state_machines[&new_leader]
            .metrics()
            .mutations_applied,
        mutations_before_retry
    );

    for &id in &surviving {
        let m = cluster.runtimes[&id].data_metrics().await;
        assert_eq!(m.dedup_hits, 3);
        assert_eq!(m.wrong_type_errors, 1);
        assert_eq!(m.overflow_errors, 1);
        assert_eq!(m.cas_attempts, 1);
        assert_eq!(m.cas_rejected, 1);
        assert_eq!(m.cas_succeeded, 0);
    }

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn payload_mismatch_conflict_leaves_state_digest_unchanged_across_failover() {
    let mut cluster = DedupCluster::start(
        "payload-conflict",
        None,
        [30_000; 3],
        DataModelLimits::default(),
    )
    .await;
    let old_leader = cluster.leader().await;
    let tok = IdempotencyToken {
        client_id: 303,
        seq_no: 1,
    };
    let orig_op = DataCommand::Incr { key: b("k") };

    assert_eq!(
        cluster.runtimes[&old_leader]
            .execute(Some(tok), orig_op.clone())
            .await
            .unwrap(),
        DataResponse::Int(1)
    );
    let converged_before = cluster.wait_all_converged().await;
    let digest_before = converged_before.data.state_digest();

    // Same-leader conflict must reject with IdempotencyConflict and preserve state_digest().
    assert_eq!(
        cluster.runtimes[&old_leader]
            .execute(
                Some(tok),
                DataCommand::IncrBy {
                    key: b("k"),
                    delta: 5,
                },
            )
            .await,
        Err(ReplicatedDataError::Data(DataError::IdempotencyConflict))
    );
    let after_same_leader = cluster.wait_all_converged().await;
    assert_eq!(after_same_leader.data.state_digest(), digest_before);
    for sm in cluster.state_machines.values() {
        assert_eq!(sm.data_metrics().await.dedup_conflicts, 1);
    }

    // Fail over to a new leader and test payload conflict again.
    cluster.isolate_and_kill(old_leader).await;
    let surviving: Vec<RaftNodeId> = cluster.nodes.keys().copied().collect();
    assert_eq!(
        cluster
            .execute_authoritative(
                Some(tok),
                DataCommand::Set {
                    key: b("k"),
                    value: b("999"),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                },
            )
            .await,
        Err(ReplicatedDataError::Data(DataError::IdempotencyConflict))
    );
    // Original command still hits cached Int(1).
    assert_eq!(
        cluster
            .execute_authoritative(Some(tok), orig_op)
            .await
            .unwrap(),
        DataResponse::Int(1)
    );

    let after_failover = cluster.wait_nodes_converged(&surviving).await;
    assert_eq!(after_failover.data.state_digest(), digest_before);
    for &id in &surviving {
        let m = cluster.runtimes[&id].data_metrics().await;
        assert_eq!(m.dedup_conflicts, 2);
        assert_eq!(m.dedup_hits, 1);
    }

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dedup_entry_count_eviction_and_window_expired_across_all_voters() {
    let limits = DataModelLimits {
        max_dedup_entries: 4,
        max_dedup_response_bytes: 16 * 1024,
        max_dedup_clients: 16,
        ..DataModelLimits::default()
    };
    let cluster = DedupCluster::start("count-eviction", None, [40_000; 3], limits).await;

    // Interleave Client 1 (seq 1..=4) and Client 2 (seq 1..=4).
    // Capacity 4 -> evicted: (1,1),(2,1),(1,2),(2,2); active: (1,3),(2,3),(1,4),(2,4).
    let mut expected_cnt = 0_i64;
    for seq in 1..=4_u64 {
        for client_id in [1_u64, 2_u64] {
            expected_cnt += 1;
            let res = cluster
                .execute_authoritative(
                    Some(IdempotencyToken {
                        client_id,
                        seq_no: seq,
                    }),
                    DataCommand::Incr { key: b("cnt") },
                )
                .await
                .unwrap();
            assert_eq!(res, DataResponse::Int(expected_cnt));
        }
    }

    let view = cluster.wait_all_converged().await;
    assert_eq!(view.data.dedup.active.len(), 4);
    assert_eq!(view.data.dedup.client_evicted_watermark(1), Some(2));
    assert_eq!(view.data.dedup.client_evicted_watermark(2), Some(2));
    for sm in cluster.state_machines.values() {
        let sm_view = sm.view_v2().await;
        assert_eq!(sm_view.data.dedup.active.len(), 4);
        assert_eq!(sm_view.data.dedup.client_evicted_watermark(1), Some(2));
        assert_eq!(sm_view.data.dedup.client_evicted_watermark(2), Some(2));
        assert_eq!(sm.data_metrics().await.dedup_evictions, 4);
    }

    // Retrying evicted sequence numbers fails closed with IdempotencyWindowExpired.
    for (client_id, seq_no) in [(1_u64, 1_u64), (1, 2), (2, 1), (2, 2)] {
        assert_eq!(
            cluster
                .execute_authoritative(
                    Some(IdempotencyToken { client_id, seq_no }),
                    DataCommand::Incr { key: b("cnt") },
                )
                .await,
            Err(ReplicatedDataError::Data(
                DataError::IdempotencyWindowExpired
            ))
        );
    }

    // Retrying active sequence numbers returns cached responses without incrementing counter.
    // (1,3) was step 5, (2,4) was step 8.
    assert_eq!(
        cluster
            .execute_authoritative(
                Some(IdempotencyToken {
                    client_id: 1,
                    seq_no: 3,
                }),
                DataCommand::Incr { key: b("cnt") },
            )
            .await
            .unwrap(),
        DataResponse::Int(5)
    );
    assert_eq!(
        cluster
            .execute_authoritative(
                Some(IdempotencyToken {
                    client_id: 2,
                    seq_no: 4,
                }),
                DataCommand::Incr { key: b("cnt") },
            )
            .await
            .unwrap(),
        DataResponse::Int(8)
    );

    let after = cluster.wait_all_converged().await;
    assert_eq!(after.data.entries[&b("cnt")].value, DataValue::Int64(8));
    for sm in cluster.state_machines.values() {
        let m = sm.data_metrics().await;
        assert_eq!(m.dedup_window_expired, 4);
        assert_eq!(m.dedup_hits, 2);
        assert_eq!(m.dedup_entries, 4);
    }

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dedup_response_byte_cap_and_oversized_response_watermark() {
    let limits = DataModelLimits {
        max_dedup_entries: 64,
        max_dedup_response_bytes: 256,
        max_dedup_clients: 16,
        ..DataModelLimits::default()
    };
    let cluster = DedupCluster::start("byte-cap", None, [50_000; 3], limits).await;

    // 5 GetSet calls storing 80-byte payloads -> PrevValue(~100B) exceeds 256B cap after ~2 entries.
    for seq in 1..=5_u64 {
        let val = vec![b'a' + (seq as u8); 80];
        cluster
            .execute_authoritative(
                Some(IdempotencyToken {
                    client_id: 10,
                    seq_no: seq,
                }),
                DataCommand::GetSet {
                    key: b("gs_cap"),
                    value: val,
                },
            )
            .await
            .unwrap();
    }

    let mid = cluster.wait_all_converged().await;
    assert!(mid.data.dedup.total_response_bytes <= 256);
    assert!(mid.data.dedup.active.len() < 5);
    let wm10 = mid.data.dedup.client_evicted_watermark(10).unwrap();
    assert!(wm10 >= 2);
    for sm in cluster.state_machines.values() {
        let m = sm.data_metrics().await;
        assert!(m.dedup_bytes <= 256);
        assert!(m.dedup_evictions > 0);
    }

    // Evicted seq returns WindowExpired; latest seq 5 hits cache.
    assert_eq!(
        cluster
            .execute_authoritative(
                Some(IdempotencyToken {
                    client_id: 10,
                    seq_no: 2,
                }),
                DataCommand::GetSet {
                    key: b("gs_cap"),
                    value: vec![b'a' + 2; 80],
                },
            )
            .await,
        Err(ReplicatedDataError::Data(
            DataError::IdempotencyWindowExpired
        ))
    );
    assert_eq!(
        cluster
            .execute_authoritative(
                Some(IdempotencyToken {
                    client_id: 10,
                    seq_no: 5,
                }),
                DataCommand::GetSet {
                    key: b("gs_cap"),
                    value: vec![b'a' + 5; 80],
                },
            )
            .await
            .unwrap(),
        DataResponse::PrevValue(Some(DataValue::Bytes(vec![b'a' + 4; 80])))
    );

    // Single oversized response (> 256 bytes) stays under budget and advances client watermark.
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
        .unwrap();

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
            .unwrap(),
        DataResponse::PrevValue(Some(DataValue::Bytes(vec![b'Z'; 600])))
    );

    let after_oversized = cluster.wait_all_converged().await;
    assert!(after_oversized.data.dedup.total_response_bytes <= 256);
    assert!(!after_oversized.data.dedup.active.contains_key(&(20, 1)));
    assert_eq!(
        after_oversized.data.dedup.client_evicted_watermark(20),
        Some(1)
    );

    // Retrying the oversized token fails closed with IdempotencyWindowExpired.
    assert_eq!(
        cluster
            .execute_authoritative(Some(oversized_tok), oversized_op)
            .await,
        Err(ReplicatedDataError::Data(
            DataError::IdempotencyWindowExpired
        ))
    );
    assert_eq!(
        cluster
            .execute_authoritative(None, DataCommand::Get { key: b("big_k") })
            .await
            .unwrap(),
        DataResponse::OptBytes(Some(b("tiny")))
    );
    cluster.wait_all_converged().await;
    for sm in cluster.state_machines.values() {
        let m = sm.data_metrics().await;
        assert!(m.dedup_bytes <= 256);
        assert_eq!(m.dedup_window_expired, 2);
    }

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ephemeral_client_watermark_eviction_bound_across_all_voters() {
    let limits = DataModelLimits {
        max_dedup_entries: 4,
        max_dedup_response_bytes: 64 * 1024,
        max_dedup_clients: 32,
        ..DataModelLimits::default()
    };
    let cluster = DedupCluster::start("client-watermark-cap", None, [60_000; 3], limits).await;
    let _ = cluster.leader().await;

    // Drive 200 distinct ephemeral clients through consensus.
    let mut next_cid = 1_u64;
    while next_cid <= 200 {
        let mut set = JoinSet::new();
        let batch_end = (next_cid + 24).min(201);
        for cid in next_cid..batch_end {
            let nodes = cluster.nodes.clone();
            let runtimes = cluster.runtimes.clone();
            set.spawn(async move {
                DedupCluster::execute_on(
                    &nodes,
                    &runtimes,
                    Some(IdempotencyToken {
                        client_id: cid,
                        seq_no: 1,
                    }),
                    DataCommand::Incr { key: b("churn") },
                )
                .await
            });
        }
        while let Some(res) = set.join_next().await {
            res.unwrap().unwrap();
        }
        next_cid = batch_end;
    }

    let view = cluster.wait_all_converged().await;
    assert_eq!(view.data.entries[&b("churn")].value, DataValue::Int64(200));
    for sm in cluster.state_machines.values() {
        let v = sm.view_v2().await;
        assert!(v.data.dedup.active.len() <= 4);
        assert_eq!(v.data.dedup.active.len(), 4);
        assert!(v.data.dedup.evicted_watermark.len() <= 32);
        assert_eq!(v.data.dedup.evicted_watermark.len(), 32);
        assert!(v.data.dedup.watermark_fifo.len() <= 32);
        assert_eq!(v.data.dedup.watermark_fifo.len(), 32);
        assert!(v.data.validate_structural().is_ok());
        assert_eq!(sm.data_metrics().await.dedup_evictions, 196);
    }

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wal_replay_durability_of_dedup_table_and_watermarks() {
    let limits = DataModelLimits {
        max_dedup_entries: 3,
        max_dedup_response_bytes: 8 * 1024,
        max_dedup_clients: 16,
        ..DataModelLimits::default()
    };
    let cluster = DedupCluster::start("wal-durability", None, [70_000; 3], limits).await;

    // 6 tokenized operations from client 55: seq 1..=3 evicted, seq 4..=6 active.
    for seq in 1..=6_u64 {
        let res = cluster
            .execute_authoritative(
                Some(IdempotencyToken {
                    client_id: 55,
                    seq_no: seq,
                }),
                DataCommand::Incr { key: b("wal_cnt") },
            )
            .await
            .unwrap();
        assert_eq!(res, DataResponse::Int(seq as i64));
    }

    let pre_shutdown = cluster.wait_all_converged().await;
    let expected_digest = pre_shutdown.data.state_digest();
    assert_eq!(pre_shutdown.data.dedup.active.len(), 3);
    assert_eq!(
        pre_shutdown.data.dedup.client_evicted_watermark(55),
        Some(3)
    );
    for id in 1..=3_u64 {
        assert!(!cluster.snapshot_path(id).exists());
    }

    // Shut down all 3 RF=3 nodes and reopen purely from WAL.
    let reopened = cluster.restart_all([70_000; 3]).await;
    let post_reopen = reopened.wait_all_converged().await;
    assert_eq!(post_reopen.data.state_digest(), expected_digest);
    assert_eq!(post_reopen.data, pre_shutdown.data);
    for sm in reopened.state_machines.values() {
        assert_eq!(sm.state_digest().await, expected_digest);
        let v = sm.view_v2().await;
        assert_eq!(v.data.dedup.client_evicted_watermark(55), Some(3));
        assert_eq!(v.data.dedup.active.len(), 3);
    }

    // Active token hits cache after WAL replay.
    assert_eq!(
        reopened
            .execute_authoritative(
                Some(IdempotencyToken {
                    client_id: 55,
                    seq_no: 5,
                }),
                DataCommand::Incr { key: b("wal_cnt") },
            )
            .await
            .unwrap(),
        DataResponse::Int(5)
    );
    // Evicted token fails closed with IdempotencyWindowExpired after WAL replay.
    assert_eq!(
        reopened
            .execute_authoritative(
                Some(IdempotencyToken {
                    client_id: 55,
                    seq_no: 2,
                }),
                DataCommand::Incr { key: b("wal_cnt") },
            )
            .await,
        Err(ReplicatedDataError::Data(
            DataError::IdempotencyWindowExpired
        ))
    );
    // Conflict on active token after WAL replay fails closed.
    assert_eq!(
        reopened
            .execute_authoritative(
                Some(IdempotencyToken {
                    client_id: 55,
                    seq_no: 6,
                }),
                DataCommand::IncrBy {
                    key: b("wal_cnt"),
                    delta: 10,
                },
            )
            .await,
        Err(ReplicatedDataError::Data(DataError::IdempotencyConflict))
    );

    let after = reopened.wait_all_converged().await;
    assert_eq!(after.data.entries[&b("wal_cnt")].value, DataValue::Int64(6));
    for sm in reopened.state_machines.values() {
        let m = sm.data_metrics().await;
        assert_eq!(m.dedup_hits, 1);
        assert_eq!(m.dedup_window_expired, 1);
        assert_eq!(m.dedup_conflicts, 1);
    }

    reopened.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn snapshot_v2_persistence_and_follower_install_of_dedup_table() {
    let limits = DataModelLimits {
        max_dedup_entries: 4,
        max_dedup_response_bytes: 8 * 1024,
        max_dedup_clients: 16,
        ..DataModelLimits::default()
    };
    let mut cluster = DedupCluster::start("snap-v2-dedup", None, [80_000; 3], limits).await;
    let leader = cluster.leader().await;
    let followers = cluster.followers_of(leader);
    let lagging = followers[0];
    let majority: Vec<RaftNodeId> = cluster
        .nodes
        .keys()
        .copied()
        .filter(|&id| id != lagging)
        .collect();

    // Partition lagging voter so it must catch up via Snapshot v2 + tail WAL.
    for &peer in &majority {
        cluster.links.partition_bidirectional(lagging, peer);
    }

    for seq in 1..=7_u64 {
        let res = cluster
            .execute_authoritative(
                Some(IdempotencyToken {
                    client_id: 88,
                    seq_no: seq,
                }),
                DataCommand::Incr { key: b("snap_cnt") },
            )
            .await
            .unwrap();
        assert_eq!(res, DataResponse::Int(seq as i64));
    }

    let snap_idx = cluster.state_machines[&leader]
        .view_v2()
        .await
        .last_applied
        .unwrap()
        .index;
    cluster.nodes[&leader].trigger().snapshot().await.unwrap();

    let mut leader_sm = cluster.state_machines[&leader].clone();
    let snap_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let snap_meta = loop {
        if let Some(snap) = leader_sm.get_current_snapshot().await.unwrap() {
            if snap.meta.last_log_id.map(|id| id.index) == Some(snap_idx) {
                break snap.meta;
            }
        }
        assert!(
            tokio::time::Instant::now() < snap_deadline,
            "snapshot build timeout"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let snap_bytes = fs::read(cluster.snapshot_path(leader)).unwrap();
    assert_eq!(peek_snapshot_version(&snap_bytes), 2);

    cluster.nodes[&leader]
        .trigger()
        .purge_log(snap_idx)
        .await
        .unwrap();
    let mut leader_store = cluster.stores[&leader].clone();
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
            "purge timeout"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Heal lagging voter -> installs Snapshot v2 containing active dedup entries & watermarks.
    for &peer in &majority {
        cluster.links.heal_bidirectional(lagging, peer);
    }
    let mut lagging_sm = cluster.state_machines[&lagging].clone();
    let install_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(snap) = lagging_sm.get_current_snapshot().await.unwrap() {
            if snap.meta == snap_meta {
                break;
            }
        }
        assert!(
            tokio::time::Instant::now() < install_deadline,
            "follower snapshot install timeout"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Trailing WAL entry after Snapshot v2 install (seq 8 evicts seq 4).
    assert_eq!(
        cluster
            .execute_authoritative(
                Some(IdempotencyToken {
                    client_id: 88,
                    seq_no: 8,
                }),
                DataCommand::Incr { key: b("snap_cnt") },
            )
            .await
            .unwrap(),
        DataResponse::Int(8)
    );

    let converged = cluster.wait_all_converged().await;
    let expected_digest = converged.data.state_digest();
    for sm in cluster.state_machines.values() {
        assert_eq!(sm.state_digest().await, expected_digest);
        let v = sm.view_v2().await;
        assert_eq!(v.data, converged.data);
        assert_eq!(v.data.dedup.active.len(), 4);
        assert_eq!(v.data.dedup.client_evicted_watermark(88), Some(4));
    }

    // Kill old leader and verify duplicate/expired/conflict correctness on surviving voters.
    cluster.isolate_and_kill(leader).await;
    let surviving: Vec<RaftNodeId> = cluster.nodes.keys().copied().collect();

    assert_eq!(
        cluster
            .execute_authoritative(
                Some(IdempotencyToken {
                    client_id: 88,
                    seq_no: 6,
                }),
                DataCommand::Incr { key: b("snap_cnt") },
            )
            .await
            .unwrap(),
        DataResponse::Int(6)
    );
    assert_eq!(
        cluster
            .execute_authoritative(
                Some(IdempotencyToken {
                    client_id: 88,
                    seq_no: 2,
                }),
                DataCommand::Incr { key: b("snap_cnt") },
            )
            .await,
        Err(ReplicatedDataError::Data(
            DataError::IdempotencyWindowExpired
        ))
    );
    assert_eq!(
        cluster
            .execute_authoritative(
                Some(IdempotencyToken {
                    client_id: 88,
                    seq_no: 4,
                }),
                DataCommand::Incr { key: b("snap_cnt") },
            )
            .await,
        Err(ReplicatedDataError::Data(
            DataError::IdempotencyWindowExpired
        ))
    );
    assert_eq!(
        cluster
            .execute_authoritative(
                Some(IdempotencyToken {
                    client_id: 88,
                    seq_no: 8,
                }),
                DataCommand::Decr { key: b("snap_cnt") },
            )
            .await,
        Err(ReplicatedDataError::Data(DataError::IdempotencyConflict))
    );

    cluster.wait_nodes_converged(&surviving).await;
    for &id in &surviving {
        let m = cluster.runtimes[&id].data_metrics().await;
        assert_eq!(m.dedup_hits, 1);
        assert_eq!(m.dedup_window_expired, 2);
        assert_eq!(m.dedup_conflicts, 1);
    }

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retry_across_failover_with_advanced_command_ts_ms_preserves_state_digest() {
    let mut cluster = DedupCluster::start(
        "advanced-ts-retry",
        None,
        [100_000; 3],
        DataModelLimits::default(),
    )
    .await;
    let old_leader = cluster.leader().await;
    let old_rt = cluster.runtimes[&old_leader].clone();

    let tok_ttl = IdempotencyToken {
        client_id: 33,
        seq_no: 1,
    };
    let op_ttl = DataCommand::Set {
        key: b("ttl_k"),
        value: b("v1"),
        condition: SetCondition::IfAbsent,
        ttl: TtlSpec::RelativeMs(10_000),
        return_prev: false,
    };
    assert_eq!(
        old_rt.execute(Some(tok_ttl), op_ttl.clone()).await.unwrap(),
        DataResponse::Mutation(MutationResult {
            applied: true,
            version: 1,
            prev_value: None,
        })
    );

    let tok_incr = IdempotencyToken {
        client_id: 33,
        seq_no: 2,
    };
    let op_incr = DataCommand::Incr { key: b("cnt") };
    assert_eq!(
        old_rt
            .execute(Some(tok_incr), op_incr.clone())
            .await
            .unwrap(),
        DataResponse::Int(1)
    );

    let pre = cluster.wait_all_converged().await;
    let digest_before = pre.data.state_digest();
    assert_eq!(pre.data.logical_clock_ms, 100_000);

    // Advance SimClocks well past ttl_k's 110_000 expiry before failover and retry.
    cluster.set_all_clocks(150_000);
    cluster.isolate_and_kill(old_leader).await;
    let surviving: Vec<RaftNodeId> = cluster.nodes.keys().copied().collect();

    assert_eq!(
        cluster
            .execute_authoritative(Some(tok_ttl), op_ttl)
            .await
            .unwrap(),
        DataResponse::Mutation(MutationResult {
            applied: true,
            version: 1,
            prev_value: None,
        })
    );
    assert_eq!(
        cluster
            .execute_authoritative(Some(tok_incr), op_incr)
            .await
            .unwrap(),
        DataResponse::Int(1)
    );

    let post = cluster.wait_nodes_converged(&surviving).await;
    assert_eq!(post.data.state_digest(), digest_before);
    assert_eq!(post.data.logical_clock_ms, 100_000);
    assert_eq!(post.data.entries[&b("ttl_k")].expires_at_ms, Some(110_000));
    for &id in &surviving {
        assert_eq!(cluster.runtimes[&id].data_metrics().await.dedup_hits, 2);
    }

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idempotency_session_and_execute_session_behavior() {
    let mut cluster = DedupCluster::start(
        "session-exec",
        None,
        [10_000; 3],
        DataModelLimits::default(),
    )
    .await;
    let session = IdempotencySession::new(501, 1);
    assert_eq!(session.client_id(), 501);
    assert_eq!(session.peek_next_seq_no(), 1);

    // Reads and unconditionally idempotent writes remain untokenized.
    assert_eq!(
        cluster
            .execute_session_authoritative(&session, DataCommand::Get { key: b("missing") })
            .await
            .unwrap(),
        DataResponse::OptBytes(None)
    );
    assert_eq!(session.peek_next_seq_no(), 1);

    assert_eq!(
        cluster
            .execute_session_authoritative(
                &session,
                DataCommand::Set {
                    key: b("plain"),
                    value: b("v1"),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                },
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
        cluster
            .execute_session_authoritative(
                &session,
                DataCommand::HSet {
                    key: b("plain_h"),
                    entries: vec![(b("f"), b("v"))],
                },
            )
            .await
            .unwrap(),
        DataResponse::Uint(1)
    );
    assert_eq!(session.peek_next_seq_no(), 1);
    let view_untokenized = cluster.wait_all_converged().await;
    assert!(view_untokenized.data.dedup.active.is_empty());

    // Non-idempotent & conditional mutations automatically mint sequential tokens.
    let seq_incr = session.peek_next_seq_no();
    let incr_op = DataCommand::Incr { key: b("sess_cnt") };
    assert_eq!(
        cluster
            .execute_session_authoritative(&session, incr_op.clone())
            .await
            .unwrap(),
        DataResponse::Int(1)
    );
    assert_eq!(session.peek_next_seq_no(), seq_incr + 1);

    let seq_cas = session.peek_next_seq_no();
    let cas_op = DataCommand::Set {
        key: b("plain"),
        value: b("v2"),
        condition: SetCondition::IfVersion(1),
        ttl: TtlSpec::Clear,
        return_prev: true,
    };
    assert_eq!(
        cluster
            .execute_session_authoritative(&session, cas_op.clone())
            .await
            .unwrap(),
        DataResponse::Mutation(MutationResult {
            applied: true,
            version: 2,
            prev_value: Some(DataValue::Bytes(b("v1"))),
        })
    );
    assert_eq!(session.peek_next_seq_no(), seq_cas + 1);

    let seq_del = session.peek_next_seq_no();
    let del_op = DataCommand::Del {
        key: b("plain"),
        condition: DeleteCondition::Always,
        return_prev: true,
    };
    assert_eq!(
        cluster
            .execute_session_authoritative(&session, del_op.clone())
            .await
            .unwrap(),
        DataResponse::Mutation(MutationResult {
            applied: true,
            version: 0,
            prev_value: Some(DataValue::Bytes(b("v2"))),
        })
    );
    assert_eq!(session.peek_next_seq_no(), seq_del + 1);

    // Direct call via ReplicatedDataRuntime::execute_session on current leader.
    let leader = cluster.leader().await;
    let seq_append = session.peek_next_seq_no();
    let append_op = DataCommand::Append {
        key: b("sess_app"),
        suffix: b("abc"),
    };
    assert_eq!(
        cluster.runtimes[&leader]
            .execute_session(&session, append_op.clone())
            .await
            .unwrap(),
        DataResponse::Uint(3)
    );
    assert_eq!(session.peek_next_seq_no(), seq_append + 1);

    // Fail over and replay the captured tokens via execute(); none double-apply.
    cluster.isolate_and_kill(leader).await;
    let surviving: Vec<RaftNodeId> = cluster.nodes.keys().copied().collect();

    assert_eq!(
        cluster
            .execute_authoritative(
                Some(IdempotencyToken {
                    client_id: 501,
                    seq_no: seq_incr,
                }),
                incr_op,
            )
            .await
            .unwrap(),
        DataResponse::Int(1)
    );
    assert_eq!(
        cluster
            .execute_authoritative(
                Some(IdempotencyToken {
                    client_id: 501,
                    seq_no: seq_cas,
                }),
                cas_op,
            )
            .await
            .unwrap(),
        DataResponse::Mutation(MutationResult {
            applied: true,
            version: 2,
            prev_value: Some(DataValue::Bytes(b("v1"))),
        })
    );
    assert_eq!(
        cluster
            .execute_authoritative(
                Some(IdempotencyToken {
                    client_id: 501,
                    seq_no: seq_del,
                }),
                del_op,
            )
            .await
            .unwrap(),
        DataResponse::Mutation(MutationResult {
            applied: true,
            version: 0,
            prev_value: Some(DataValue::Bytes(b("v2"))),
        })
    );
    assert_eq!(
        cluster
            .execute_authoritative(
                Some(IdempotencyToken {
                    client_id: 501,
                    seq_no: seq_append,
                }),
                append_op,
            )
            .await
            .unwrap(),
        DataResponse::Uint(3)
    );

    let after = cluster.wait_nodes_converged(&surviving).await;
    assert_eq!(
        after.data.entries[&b("sess_cnt")].value,
        DataValue::Int64(1)
    );
    assert_eq!(
        after.data.entries[&b("sess_app")].value,
        DataValue::Bytes(b("abc"))
    );
    assert!(!after.data.entries.contains_key(&b("plain")));
    for &id in &surviving {
        let m = cluster.runtimes[&id].data_metrics().await;
        assert_eq!(m.dedup_hits, 4);
        assert_eq!(m.dedup_entries, 4);
    }

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fixed_cardinality_observability_all_22_series_under_key_and_client_churn() {
    let limits = DataModelLimits {
        max_dedup_entries: 16,
        max_dedup_response_bytes: 16 * 1024,
        max_dedup_clients: 32,
        max_collection_elements: 3,
        ..DataModelLimits::default()
    };
    let cluster = DedupCluster::start("observability", None, [10_000; 3], limits).await;

    // 1. All 6 data types live simultaneously.
    cluster
        .execute_authoritative(
            None,
            DataCommand::Set {
                key: b("obs_bytes"),
                value: b("hello"),
                condition: SetCondition::Always,
                ttl: TtlSpec::Clear,
                return_prev: false,
            },
        )
        .await
        .unwrap();
    cluster
        .execute_authoritative(
            None,
            DataCommand::IncrBy {
                key: b("obs_int"),
                delta: 10,
            },
        )
        .await
        .unwrap();
    cluster
        .execute_authoritative(
            None,
            DataCommand::IncrBy {
                key: b("obs_max"),
                delta: i64::MAX,
            },
        )
        .await
        .unwrap();
    cluster
        .execute_authoritative(
            None,
            DataCommand::HSet {
                key: b("obs_hash"),
                entries: vec![(b("f"), b("1"))],
            },
        )
        .await
        .unwrap();
    cluster
        .execute_authoritative(
            None,
            DataCommand::RPush {
                key: b("obs_list"),
                values: vec![b("a")],
            },
        )
        .await
        .unwrap();
    cluster
        .execute_authoritative(
            None,
            DataCommand::SAdd {
                key: b("obs_set"),
                members: vec![b("m1")],
            },
        )
        .await
        .unwrap();
    cluster
        .execute_authoritative(
            None,
            DataCommand::ZAdd {
                key: b("obs_zset"),
                options: ZAddOptions::default(),
                items: vec![(TotalF64::new(1.5).unwrap(), b("z1"))],
            },
        )
        .await
        .unwrap();

    // 2. TTL lazy + active expirations.
    for k in ["lazy_1", "lazy_2", "act_1", "act_2", "act_3"] {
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
            .unwrap();
    }
    cluster.set_all_clocks(11_000);

    // Lazy expiration via Del + Set(IfPresent) -> 2 lazy expirations + 1 rejected CAS.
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
            .unwrap(),
        DataResponse::Mutation(MutationResult {
            applied: false,
            version: 0,
            prev_value: None,
        })
    );
    assert_eq!(
        cluster
            .execute_authoritative(
                None,
                DataCommand::Set {
                    key: b("lazy_2"),
                    value: b("new"),
                    condition: SetCondition::IfPresent,
                    ttl: TtlSpec::Clear,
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

    // Active expiration sweep removes act_1, act_2, act_3 -> 3 active expirations.
    let leader = cluster.leader().await;
    let mut rng = SeededRng::new(0x1234);
    assert_eq!(
        cluster.runtimes[&leader]
            .sweep_expired_once(10, &mut rng)
            .await
            .unwrap(),
        3
    );

    // 3. CAS wins (2) and additional rejection (1).
    assert_eq!(
        cluster
            .execute_authoritative(
                None,
                DataCommand::Set {
                    key: b("cas_k"),
                    value: b("1"),
                    condition: SetCondition::IfAbsent,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                },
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
        cluster
            .execute_authoritative(
                None,
                DataCommand::Set {
                    key: b("cas_k"),
                    value: b("2"),
                    condition: SetCondition::IfVersion(1),
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                },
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
        cluster
            .execute_authoritative(
                None,
                DataCommand::Set {
                    key: b("cas_k"),
                    value: b("nope"),
                    condition: SetCondition::IfVersion(99),
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                },
            )
            .await
            .unwrap(),
        DataResponse::Mutation(MutationResult {
            applied: false,
            version: 2,
            prev_value: None,
        })
    );

    // 4. WrongType, IntegerOverflow, LimitExceeded via replicated writes.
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

    // 5. Dedup hits, conflicts, window-expired, evictions.
    for seq in 1..=20_u64 {
        cluster
            .execute_authoritative(
                Some(IdempotencyToken {
                    client_id: 1,
                    seq_no: seq,
                }),
                DataCommand::Incr { key: b("obs_int") },
            )
            .await
            .unwrap();
    }
    // 2 hits.
    for _ in 0..2 {
        assert_eq!(
            cluster
                .execute_authoritative(
                    Some(IdempotencyToken {
                        client_id: 1,
                        seq_no: 20,
                    }),
                    DataCommand::Incr { key: b("obs_int") },
                )
                .await
                .unwrap(),
            DataResponse::Int(30)
        );
    }
    // 1 conflict.
    assert_eq!(
        cluster
            .execute_authoritative(
                Some(IdempotencyToken {
                    client_id: 1,
                    seq_no: 19,
                }),
                DataCommand::Decr { key: b("obs_int") },
            )
            .await,
        Err(ReplicatedDataError::Data(DataError::IdempotencyConflict))
    );
    // 2 window-expired.
    for seq in 1..=2_u64 {
        assert_eq!(
            cluster
                .execute_authoritative(
                    Some(IdempotencyToken {
                        client_id: 1,
                        seq_no: seq,
                    }),
                    DataCommand::Incr { key: b("obs_int") },
                )
                .await,
            Err(ReplicatedDataError::Data(
                DataError::IdempotencyWindowExpired
            ))
        );
    }

    // 6. Drive 2,100 distinct keys + 320 distinct clients to test cardinality invariance.
    cluster.set_all_clocks(12_000);
    let mut bulk_logical_bytes: u64 = 0;
    for chunk in 0..21_u32 {
        let mut mutations = Vec::with_capacity(100);
        for offset in 0..100_u32 {
            let idx = chunk * 100 + offset;
            let k = format!("bulk-{idx:04}").into_bytes();
            let v = b"x";
            bulk_logical_bytes += (k.len() + v.len()) as u64;
            mutations.push(RaftMutation::Set {
                key: k,
                value: v.to_vec(),
            });
        }
        cluster.write_raw_batch(mutations).await;
    }

    let _ = cluster.leader().await;
    let mut next_cid = 1000_u64;
    while next_cid < 1320 {
        let mut set = JoinSet::new();
        let batch_end = (next_cid + 32).min(1320);
        for cid in next_cid..batch_end {
            let nodes = cluster.nodes.clone();
            let runtimes = cluster.runtimes.clone();
            set.spawn(async move {
                DedupCluster::execute_on(
                    &nodes,
                    &runtimes,
                    Some(IdempotencyToken {
                        client_id: cid,
                        seq_no: 1,
                    }),
                    DataCommand::Incr {
                        key: b("churn_cnt"),
                    },
                )
                .await
            });
        }
        while let Some(res) = set.join_next().await {
            res.unwrap().unwrap();
        }
        next_cid = batch_end;
    }

    let view = cluster.wait_all_converged().await;
    let base_logical_bytes: u64 = (9 + 5) // obs_bytes
        + (7 + 8) // obs_int
        + (7 + 8) // obs_max
        + (8 + 1 + 1) // obs_hash
        + (8 + 1) // obs_list
        + (7 + 2) // obs_set
        + (8 + 2 + 8) // obs_zset
        + (5 + 1) // cas_k
        + (9 + 8); // churn_cnt
    let expected_logical_bytes = base_logical_bytes + bulk_logical_bytes;
    let expected_dedup_bytes = 16
        * bincode::serialized_size(&Ok::<DataResponse, DataError>(DataResponse::Int(1))).unwrap();

    assert_eq!(DataModelMetricsSnapshot::SERIES_COUNT, 22);
    for &id in cluster.nodes.keys() {
        let metrics = cluster.runtimes[&id].data_metrics().await;
        let series = metrics.series();
        assert_eq!(series.len(), DataModelMetricsSnapshot::SERIES_COUNT);

        let expected_series: [(&str, u64); 22] = [
            ("keys_bytes", 2102),
            ("keys_int64", 3),
            ("keys_hash", 1),
            ("keys_list", 1),
            ("keys_set", 1),
            ("keys_zset", 1),
            ("logical_bytes", expected_logical_bytes),
            ("logical_clock_ms", 12_000),
            ("lazy_expirations", 2),
            ("active_expirations", 3),
            ("cas_attempts", 4),
            ("cas_succeeded", 2),
            ("cas_rejected", 2),
            ("wrong_type_errors", 1),
            ("overflow_errors", 1),
            ("limit_exceeded_errors", 1),
            ("dedup_entries", 16),
            ("dedup_bytes", expected_dedup_bytes),
            ("dedup_hits", 2),
            ("dedup_conflicts", 1),
            ("dedup_window_expired", 2),
            ("dedup_evictions", 324),
        ];
        assert_eq!(series, expected_series);

        let json_val = serde_json::to_value(&metrics).unwrap();
        let json_obj = json_val.as_object().unwrap();
        assert_eq!(json_obj.len(), 22);
        let series_names: BTreeSet<String> = series.iter().map(|(k, _)| (*k).to_string()).collect();
        let json_keys: BTreeSet<String> = json_obj.keys().cloned().collect();
        assert_eq!(json_keys, series_names);
        assert_eq!(view.data.dedup.evicted_watermark.len(), 32);
    }

    cluster.shutdown().await;
}

async fn run_dst_dedup_failover_trace(
    tag: &str,
    seed: u64,
) -> (u64, DataModelMetricsSnapshot, ShardData) {
    let limits = DataModelLimits {
        max_dedup_entries: 6,
        max_dedup_response_bytes: 4096,
        max_dedup_clients: 12,
        ..DataModelLimits::default()
    };
    let mut cluster = DedupCluster::start(tag, None, [10_000; 3], limits).await;
    let mut rng = SeededRng::new(seed);
    let mut recorded_tokens: Vec<(IdempotencyToken, DataCommand)> = Vec::new();
    let mut next_seq: BTreeMap<u64, u64> = BTreeMap::new();

    // Seed deterministic baseline keys before randomized trace.
    cluster
        .execute_authoritative(
            None,
            DataCommand::Set {
                key: b("dst_str"),
                value: b("not_int"),
                condition: SetCondition::Always,
                ttl: TtlSpec::Clear,
                return_prev: false,
            },
        )
        .await
        .unwrap();

    for step in 0..32_u64 {
        let now = if step % 9 == 0 {
            10_000 + step * 100 - 50 // backward SimClock step; ProposalClock remains monotonic
        } else {
            10_000 + step * 120
        };
        cluster.set_all_clocks(now);

        // Mid-trace leader failover at step 18.
        if step == 18 {
            let old_leader = cluster.leader().await;
            cluster.isolate_and_kill(old_leader).await;
            let _ = support::authoritative_leader(&cluster.nodes, None).await;
        }

        let choice = rng.gen_range(10);
        if choice < 2 && !recorded_tokens.is_empty() {
            // Exact retry of an earlier token (may hit cache or return WindowExpired).
            let pick = rng.gen_range(recorded_tokens.len());
            let (tok, op) = recorded_tokens[pick].clone();
            let _ = cluster.execute_authoritative(Some(tok), op).await;
        } else if choice == 2 && !recorded_tokens.is_empty() {
            // Payload conflict (or WindowExpired if already evicted).
            let pick = rng.gen_range(recorded_tokens.len());
            let (tok, _) = recorded_tokens[pick];
            let conflict_op = DataCommand::Append {
                key: b("dst_conflict"),
                suffix: format!("c_{step}").into_bytes(),
            };
            let _ = cluster.execute_authoritative(Some(tok), conflict_op).await;
        } else {
            let cid = (rng.gen_range(8) + 1) as u64;
            let seq_entry = next_seq.entry(cid).or_insert(1);
            let seq_no = *seq_entry;
            *seq_entry += 1;
            let tok = IdempotencyToken {
                client_id: cid,
                seq_no,
            };
            let key_name = format!("dst_k_{}", rng.gen_range(5));
            let op = match rng.gen_range(8) {
                0 => DataCommand::IncrBy {
                    key: b(&key_name),
                    delta: (rng.gen_range(9) as i64) - 2,
                },
                1 => DataCommand::Set {
                    key: b(&key_name),
                    value: format!("v_{step}").into_bytes(),
                    condition: SetCondition::IfAbsent,
                    ttl: TtlSpec::RelativeMs(300),
                    return_prev: true,
                },
                2 => DataCommand::HIncrBy {
                    key: b(&format!("dst_h_{}", rng.gen_range(3))),
                    field: b("score"),
                    delta: 3,
                },
                3 => DataCommand::ZIncrBy {
                    key: b(&format!("dst_z_{}", rng.gen_range(2))),
                    delta: 1.25,
                    member: b("m"),
                },
                4 => DataCommand::LPush {
                    key: b(&format!("dst_l_{}", rng.gen_range(2))),
                    values: vec![format!("el_{step}").into_bytes()],
                },
                5 => DataCommand::LPop {
                    key: b(&format!("dst_l_{}", rng.gen_range(2))),
                    count: 1,
                },
                6 => DataCommand::GetSet {
                    key: b(&key_name),
                    value: format!("gs_{step}").into_bytes(),
                },
                _ => DataCommand::Incr { key: b("dst_str") }, // deterministic replicated WrongType
            };
            let _ = cluster.execute_authoritative(Some(tok), op.clone()).await;
            recorded_tokens.push((tok, op));
        }

        if step % 5 == 4 {
            let leader = cluster.leader().await;
            let _ = cluster.runtimes[&leader]
                .sweep_expired_once(3, &mut rng)
                .await
                .unwrap();
        }
    }

    let surviving: Vec<RaftNodeId> = cluster.nodes.keys().copied().collect();
    let final_view = cluster.wait_nodes_converged(&surviving).await;
    let leader = cluster.leader().await;
    let digest = cluster.state_machines[&leader].state_digest().await;
    let metrics = cluster.runtimes[&leader].data_metrics().await;

    cluster.shutdown().await;
    (digest, metrics, final_view.data)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tigerbeetle_style_dst_determinism_with_failover_and_dedup_eviction() {
    let seed = 0x5EED_DEDE_0008_0005;
    let (digest_a, metrics_a, data_a) = run_dst_dedup_failover_trace("dst-a", seed).await;
    let (digest_b, metrics_b, data_b) = run_dst_dedup_failover_trace("dst-b", seed).await;

    assert_eq!(digest_a, digest_b);
    assert_eq!(metrics_a, metrics_b);
    assert_eq!(data_a, data_b);
    assert!(metrics_a.dedup_evictions > 0);
    assert!(metrics_a.wrong_type_errors > 0);

    // Distinct seed must yield a distinct deterministic state digest.
    let (digest_other, _, _) = run_dst_dedup_failover_trace("dst-c", seed ^ 0xffff).await;
    assert_ne!(digest_a, digest_other);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn with_data_limits_and_open_with_data_limits_fail_closed_and_reopen() {
    let dir = TempDir::new("data-limits-ctors");
    let snap_path = dir.0.join("limits.snapshot");

    // Zero capacity in any DataModelLimits field fails closed.
    let bad_limits = DataModelLimits {
        max_dedup_entries: 0,
        ..DataModelLimits::default()
    };
    assert!(matches!(
        HomeKvStateMachine::with_data_limits(bad_limits),
        Err(DataError::StructuralCorruption(_))
    ));
    assert!(HomeKvStateMachine::open_with_data_limits(
        &snap_path,
        DEFAULT_SNAPSHOT_RECEIVE_LIMIT_BYTES,
        bad_limits
    )
    .is_err());

    let tight = DataModelLimits {
        max_dedup_entries: 2,
        max_dedup_response_bytes: 512,
        max_dedup_clients: 4,
        ..DataModelLimits::default()
    };
    assert!(HomeKvStateMachine::open_with_data_limits(&snap_path, 0, tight).is_err());

    let in_mem = HomeKvStateMachine::with_data_limits(tight).unwrap();
    assert_eq!(in_mem.view_v2().await.data.limits, tight);

    let mut sm = HomeKvStateMachine::open_with_data_limits(
        &snap_path,
        DEFAULT_SNAPSHOT_RECEIVE_LIMIT_BYTES,
        tight,
    )
    .unwrap();
    assert_eq!(sm.view_v2().await.data.limits, tight);

    // Apply 3 tokenized commands under tight max_dedup_entries = 2, build Snapshot v2, reopen.
    for seq in 1..=3_u64 {
        sm.apply([openraft::Entry {
            log_id: openraft::LogId::new(openraft::CommittedLeaderId::new(1, 1), seq),
            payload: openraft::EntryPayload::Normal(RaftCommand::Data {
                command_ts_ms: 1_000 + seq,
                token: Some(IdempotencyToken {
                    client_id: 9,
                    seq_no: seq,
                }),
                op: DataCommand::Incr { key: b("k") },
            }),
        }])
        .await
        .unwrap();
    }
    openraft::storage::RaftSnapshotBuilder::build_snapshot(&mut sm.get_snapshot_builder().await)
        .await
        .unwrap();
    drop(sm);

    let reopened = HomeKvStateMachine::open_with_data_limits(
        &snap_path,
        DEFAULT_SNAPSHOT_RECEIVE_LIMIT_BYTES,
        tight,
    )
    .unwrap();
    let v = reopened.view_v2().await;
    assert_eq!(v.data.limits, tight);
    assert_eq!(v.data.dedup.active.len(), 2);
    assert_eq!(v.data.dedup.client_evicted_watermark(9), Some(1));
}
