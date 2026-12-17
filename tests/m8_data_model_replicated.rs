mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use homekv::data_model::{
    DataCommand, DataError, DataModelLimits, DataResponse, DataValue, DeleteCondition, EntryRecord,
    IdempotencyToken, MutationResult, ScoreBound, SetCondition, ShardData, TotalF64, TtlSpec,
    ZAddOptions,
};
use homekv::placement::{CatalogCommand, CatalogResponse, EligibleNode};
use homekv::raft::{
    execute_replicated_data, HomeKvRaftConfig, HomeKvSnapshotData, HomeKvStateMachine, RaftCommand,
    RaftMutation, RaftNode, RaftNodeId, RaftResponse, ReplicatedDataError, StateMachineViewV2,
};
use homekv::raft_network::HomeKvRaftNetworkFactory;
use homekv::raft_storage::{HomeKvRaftLogStore, RaftWalConfig};
use homekv::raft_transport::{BootstrapNode, TestLinkController, ThreeNodeBootstrap};
use openraft::error::{ClientWriteError, InitializeError, RaftError};
use openraft::raft::Raft;
use openraft::storage::{RaftLogStorage, RaftLogStorageExt, RaftSnapshotBuilder, RaftStateMachine};
use openraft::{
    CommittedLeaderId, Config, Entry, EntryPayload, LogId, Membership, RaftLogReader, SnapshotMeta,
    SnapshotPolicy, StoredMembership,
};
use serde_derive::{Deserialize, Serialize};
use xxhash_rust::xxh3::xxh3_64;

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
            "homekv-m8-raft-{tag}-{}-{seq}-{nonce}",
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

#[derive(Clone, Debug, Deserialize, Serialize)]
struct WireSnapshotV1 {
    format_version: u16,
    shard_id: u64,
    last_applied: Option<LogId<RaftNodeId>>,
    membership: StoredMembership<RaftNodeId, RaftNode>,
    data: BTreeMap<Vec<u8>, Vec<u8>>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct WireSnapshotV2 {
    format_version: u16,
    shard_id: u64,
    last_applied: Option<LogId<RaftNodeId>>,
    membership: StoredMembership<RaftNodeId, RaftNode>,
    data: ShardData,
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
    let payload = bincode::serialize(image).unwrap();
    encode_hkvsnap1_payload(&payload)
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

fn b(s: &str) -> Vec<u8> {
    s.as_bytes().to_vec()
}

fn log_id(index: u64) -> LogId<RaftNodeId> {
    LogId::new(CommittedLeaderId::new(1, 1), index)
}

fn normal(index: u64, command: RaftCommand) -> Entry<HomeKvRaftConfig> {
    Entry {
        log_id: log_id(index),
        payload: EntryPayload::Normal(command),
    }
}

fn set_cmd(key: Vec<u8>, value: Vec<u8>) -> DataCommand {
    DataCommand::Set {
        key,
        value,
        condition: SetCondition::Always,
        ttl: TtlSpec::Clear,
        return_prev: false,
    }
}

struct ReplicatedCluster {
    _root: TempDir,
    links: TestLinkController,
    nodes: BTreeMap<RaftNodeId, Raft<HomeKvRaftConfig>>,
    state_machines: BTreeMap<RaftNodeId, HomeKvStateMachine>,
    stores: BTreeMap<RaftNodeId, HomeKvRaftLogStore>,
}

impl ReplicatedCluster {
    async fn start(tag: &str, non_voting_follower: Option<RaftNodeId>) -> Self {
        let root = TempDir::new(tag);
        let port_base = 24_000 + ((PORT_SEQ.fetch_add(1, Ordering::Relaxed) % 200) * 10) as u16;
        let cluster_name = format!("homekv-m8-{tag}-{port_base}");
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
            _root: root,
            links,
            nodes,
            state_machines,
            stores,
        }
    }

    async fn leader(&self) -> RaftNodeId {
        support::authoritative_leader(&self.nodes, None).await
    }

    fn follower_of(&self, leader: RaftNodeId) -> RaftNodeId {
        *self
            .nodes
            .keys()
            .find(|&&id| id != leader)
            .expect("cluster has followers")
    }

    async fn write_raw(&self, command: RaftCommand) -> RaftResponse {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        loop {
            let leader = self.leader().await;
            match self.nodes[&leader].client_write(command.clone()).await {
                Ok(res) => return res.data,
                Err(RaftError::APIError(ClientWriteError::ForwardToLeader(_)))
                    if tokio::time::Instant::now() < deadline =>
                {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                Err(err) => panic!("replicated write failed: {err:?}"),
            }
        }
    }

    async fn write_data(
        &self,
        command_ts_ms: u64,
        token: Option<IdempotencyToken>,
        op: DataCommand,
    ) -> Result<DataResponse, DataError> {
        match self
            .write_raw(RaftCommand::Data {
                command_ts_ms,
                token,
                op,
            })
            .await
        {
            RaftResponse::Data(res) => res,
            other => panic!("unexpected RaftResponse for Data command: {other:?}"),
        }
    }

    async fn wait_all_converged(&self) -> StateMachineViewV2 {
        let leader = self.leader().await;
        let expected = self.state_machines[&leader].view_v2().await;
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
async fn rf3_replicates_all_six_data_types_with_identical_state_digest() {
    let cluster = ReplicatedCluster::start("all-six-types", None).await;

    // 1. Bytes
    assert_eq!(
        cluster
            .write_data(100, None, set_cmd(b("k-bytes"), b("hello")))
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
            .write_data(
                101,
                None,
                DataCommand::Append {
                    key: b("k-bytes"),
                    suffix: b(" world"),
                },
            )
            .await
            .unwrap(),
        DataResponse::Uint(11)
    );
    assert_eq!(
        cluster
            .write_data(
                102,
                None,
                DataCommand::GetSet {
                    key: b("k-bytes"),
                    value: b("99"),
                },
            )
            .await
            .unwrap(),
        DataResponse::PrevValue(Some(DataValue::Bytes(b("hello world"))))
    );
    // Strict ASCII integer promotion Bytes -> Int64
    assert_eq!(
        cluster
            .write_data(103, None, DataCommand::Incr { key: b("k-bytes") },)
            .await
            .unwrap(),
        DataResponse::Int(100)
    );

    // 2. Int64
    assert_eq!(
        cluster
            .write_data(
                104,
                None,
                DataCommand::IncrBy {
                    key: b("k-int"),
                    delta: 15,
                },
            )
            .await
            .unwrap(),
        DataResponse::Int(15)
    );
    assert_eq!(
        cluster
            .write_data(
                105,
                None,
                DataCommand::DecrBy {
                    key: b("k-int"),
                    delta: 4,
                },
            )
            .await
            .unwrap(),
        DataResponse::Int(11)
    );

    // 3. Hash
    assert_eq!(
        cluster
            .write_data(
                106,
                None,
                DataCommand::HSet {
                    key: b("k-hash"),
                    entries: vec![(b("f2"), b("v2")), (b("f1"), b("v1"))],
                },
            )
            .await
            .unwrap(),
        DataResponse::Uint(2)
    );
    assert_eq!(
        cluster
            .write_data(
                107,
                None,
                DataCommand::HIncrBy {
                    key: b("k-hash"),
                    field: b("cnt"),
                    delta: 7,
                },
            )
            .await
            .unwrap(),
        DataResponse::Int(7)
    );

    // 4. List
    assert_eq!(
        cluster
            .write_data(
                108,
                None,
                DataCommand::RPush {
                    key: b("k-list"),
                    values: vec![b("b"), b("c")],
                },
            )
            .await
            .unwrap(),
        DataResponse::Uint(2)
    );
    assert_eq!(
        cluster
            .write_data(
                109,
                None,
                DataCommand::LPush {
                    key: b("k-list"),
                    values: vec![b("a")],
                },
            )
            .await
            .unwrap(),
        DataResponse::Uint(3)
    );

    // 5. Set
    assert_eq!(
        cluster
            .write_data(
                110,
                None,
                DataCommand::SAdd {
                    key: b("k-set"),
                    members: vec![b("s2"), b("s1"), b("s1")],
                },
            )
            .await
            .unwrap(),
        DataResponse::Uint(2)
    );

    // 6. ZSet
    assert_eq!(
        cluster
            .write_data(
                111,
                None,
                DataCommand::ZAdd {
                    key: b("k-zset"),
                    options: ZAddOptions::default(),
                    items: vec![
                        (TotalF64::new(20.0).unwrap(), b("z2")),
                        (TotalF64::new(10.0).unwrap(), b("z1")),
                    ],
                },
            )
            .await
            .unwrap(),
        DataResponse::Uint(2)
    );
    assert_eq!(
        cluster
            .write_data(
                112,
                None,
                DataCommand::ZIncrBy {
                    key: b("k-zset"),
                    delta: 5.5,
                    member: b("z1"),
                },
            )
            .await
            .unwrap(),
        DataResponse::Score(TotalF64::new(15.5).unwrap())
    );

    // Keep a Bytes key as well to verify all 6 variants exist simultaneously.
    cluster
        .write_data(113, None, set_cmd(b("k-raw"), b("raw-val")))
        .await
        .unwrap();

    let view = cluster.wait_all_converged().await;
    assert_eq!(view.data.logical_clock_ms, 113);
    assert!(view.data.validate_structural().is_ok());

    let leader = cluster.leader().await;
    let metrics = cluster.state_machines[&leader].data_metrics().await;
    assert_eq!(metrics.keys_bytes, 1);
    assert_eq!(metrics.keys_int64, 2);
    assert_eq!(metrics.keys_hash, 1);
    assert_eq!(metrics.keys_list, 1);
    assert_eq!(metrics.keys_set, 1);
    assert_eq!(metrics.keys_zset, 1);

    // Verify digests and reads match on all 3 nodes.
    let expected_digest = cluster.state_machines[&leader].state_digest().await;
    for sm in cluster.state_machines.values() {
        assert_eq!(sm.state_digest().await, expected_digest);
        assert_eq!(sm.get(&b("k-raw")).await, Some(b("raw-val")));
        assert_eq!(
            sm.read_data(&DataCommand::HGetAll { key: b("k-hash") })
                .await
                .unwrap(),
            DataResponse::FieldValues(vec![
                (b("cnt"), b("7")),
                (b("f1"), b("v1")),
                (b("f2"), b("v2")),
            ])
        );
        assert_eq!(
            sm.read_data(&DataCommand::LRange {
                key: b("k-list"),
                start: 0,
                stop: -1,
            })
            .await
            .unwrap(),
            DataResponse::BytesList(vec![b("a"), b("b"), b("c")])
        );
        assert_eq!(
            sm.read_data(&DataCommand::SMembers { key: b("k-set") })
                .await
                .unwrap(),
            DataResponse::BytesList(vec![b("s1"), b("s2")])
        );
        assert_eq!(
            sm.read_data(&DataCommand::ZRangeByScore {
                key: b("k-zset"),
                min: ScoreBound::Unbounded,
                max: ScoreBound::Unbounded,
                offset: 0,
                count: None,
            })
            .await
            .unwrap(),
            DataResponse::ScoredMembers(vec![
                (b("z1"), TotalF64::new(15.5).unwrap()),
                (b("z2"), TotalF64::new(20.0).unwrap()),
            ])
        );
    }

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wrong_type_overflow_and_limits_fail_closed_without_mutating_replicas() {
    let cluster = ReplicatedCluster::start("fail-isolation", None).await;
    cluster
        .write_data(10, None, set_cmd(b("str"), b("not-an-int")))
        .await
        .unwrap();
    cluster
        .write_data(
            11,
            None,
            DataCommand::IncrBy {
                key: b("max-int"),
                delta: i64::MAX,
            },
        )
        .await
        .unwrap();
    cluster
        .write_data(
            12,
            None,
            DataCommand::HSet {
                key: b("h"),
                entries: vec![(b("f"), b("v"))],
            },
        )
        .await
        .unwrap();

    let before = cluster.wait_all_converged().await;
    let before_digest = before.data.state_digest();

    // WrongType on non-int Bytes and on Hash at identical ts preserves exact state_digest().
    assert_eq!(
        cluster
            .write_data(12, None, DataCommand::Incr { key: b("str") })
            .await,
        Err(DataError::WrongType)
    );
    assert_eq!(
        cluster.wait_all_converged().await.data.state_digest(),
        before_digest
    );

    assert_eq!(
        cluster
            .write_data(
                14,
                None,
                DataCommand::ZAdd {
                    key: b("h"),
                    options: ZAddOptions::default(),
                    items: vec![(TotalF64::new(1.0).unwrap(), b("m"))],
                },
            )
            .await,
        Err(DataError::WrongType)
    );

    // IntegerOverflow.
    assert_eq!(
        cluster
            .write_data(15, None, DataCommand::Incr { key: b("max-int") })
            .await,
        Err(DataError::IntegerOverflow)
    );

    // LimitExceeded (key > default 8 KiB max_key_bytes).
    let oversized_key = vec![b'x'; DataModelLimits::default().max_key_bytes + 1];
    assert!(matches!(
        cluster
            .write_data(16, None, set_cmd(oversized_key, b("v")))
            .await,
        Err(DataError::LimitExceeded(_))
    ));

    // InvalidArgument (non-finite ZIncrBy).
    assert!(matches!(
        cluster
            .write_data(
                17,
                None,
                DataCommand::ZIncrBy {
                    key: b("z"),
                    delta: f64::NAN,
                    member: b("m"),
                },
            )
            .await,
        Err(DataError::InvalidArgument(_))
    ));

    let after = cluster.wait_all_converged().await;
    assert_eq!(after.data.entries, before.data.entries);
    assert_eq!(after.data.logical_bytes, before.data.logical_bytes);
    assert_eq!(after.data.logical_clock_ms, 17);

    let leader = cluster.leader().await;
    let metrics = cluster.state_machines[&leader].data_metrics().await;
    assert_eq!(metrics.wrong_type_errors, 2);
    assert_eq!(metrics.overflow_errors, 1);
    assert_eq!(metrics.limit_exceeded_errors, 1);

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replicated_cas_conditions_and_prev_value_semantics() {
    let cluster = ReplicatedCluster::start("cas-semantics", None).await;

    // IfPresent on absent key fails without creating entry.
    assert_eq!(
        cluster
            .write_data(
                10,
                None,
                DataCommand::Set {
                    key: b("cas"),
                    value: b("v0"),
                    condition: SetCondition::IfPresent,
                    ttl: TtlSpec::Clear,
                    return_prev: true,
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

    // IfAbsent creates version 1.
    assert_eq!(
        cluster
            .write_data(
                11,
                None,
                DataCommand::Set {
                    key: b("cas"),
                    value: b("v1"),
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

    // IfAbsent fails on live key, reports version 1 and prev_value.
    assert_eq!(
        cluster
            .write_data(
                12,
                None,
                DataCommand::Set {
                    key: b("cas"),
                    value: b("v2"),
                    condition: SetCondition::IfAbsent,
                    ttl: TtlSpec::Clear,
                    return_prev: true,
                },
            )
            .await
            .unwrap(),
        DataResponse::Mutation(MutationResult {
            applied: false,
            version: 1,
            prev_value: Some(DataValue::Bytes(b("v1"))),
        })
    );

    // IfVersion mismatch rejects; exact match updates to version 2.
    assert_eq!(
        cluster
            .write_data(
                13,
                None,
                DataCommand::Set {
                    key: b("cas"),
                    value: b("bad"),
                    condition: SetCondition::IfVersion(9),
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                },
            )
            .await
            .unwrap(),
        DataResponse::Mutation(MutationResult {
            applied: false,
            version: 1,
            prev_value: None,
        })
    );
    assert_eq!(
        cluster
            .write_data(
                14,
                None,
                DataCommand::Set {
                    key: b("cas"),
                    value: b("v2"),
                    condition: SetCondition::IfVersion(1),
                    ttl: TtlSpec::Clear,
                    return_prev: true,
                },
            )
            .await
            .unwrap(),
        DataResponse::Mutation(MutationResult {
            applied: true,
            version: 2,
            prev_value: Some(DataValue::Bytes(b("v1"))),
        })
    );

    // IfValueEq set and conditional delete.
    assert_eq!(
        cluster
            .write_data(
                15,
                None,
                DataCommand::Set {
                    key: b("cas"),
                    value: b("v3"),
                    condition: SetCondition::IfValueEq(b("v2")),
                    ttl: TtlSpec::Clear,
                    return_prev: true,
                },
            )
            .await
            .unwrap(),
        DataResponse::Mutation(MutationResult {
            applied: true,
            version: 3,
            prev_value: Some(DataValue::Bytes(b("v2"))),
        })
    );
    assert_eq!(
        cluster
            .write_data(
                16,
                None,
                DataCommand::Del {
                    key: b("cas"),
                    condition: DeleteCondition::IfVersion(2),
                    return_prev: true,
                },
            )
            .await
            .unwrap(),
        DataResponse::Mutation(MutationResult {
            applied: false,
            version: 3,
            prev_value: Some(DataValue::Bytes(b("v3"))),
        })
    );
    assert_eq!(
        cluster
            .write_data(
                17,
                None,
                DataCommand::Del {
                    key: b("cas"),
                    condition: DeleteCondition::IfValueEq(b("v3")),
                    return_prev: true,
                },
            )
            .await
            .unwrap(),
        DataResponse::Mutation(MutationResult {
            applied: true,
            version: 0,
            prev_value: Some(DataValue::Bytes(b("v3"))),
        })
    );

    let view = cluster.wait_all_converged().await;
    assert!(view.data.entries.is_empty());
    let leader = cluster.leader().await;
    let metrics = cluster.state_machines[&leader].data_metrics().await;
    assert_eq!(metrics.cas_attempts, 8);
    assert_eq!(metrics.cas_succeeded, 4);
    assert_eq!(metrics.cas_rejected, 4);

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn auto_empty_container_deletion_updates_logical_bytes_and_metrics_across_replicas() {
    let cluster = ReplicatedCluster::start("empty-containers", None).await;

    cluster
        .write_data(
            1,
            None,
            DataCommand::HSet {
                key: b("hk"),
                entries: vec![(b("f"), b("val"))],
            },
        )
        .await
        .unwrap();
    cluster
        .write_data(
            2,
            None,
            DataCommand::LPush {
                key: b("lk"),
                values: vec![b("elem")],
            },
        )
        .await
        .unwrap();
    cluster
        .write_data(
            3,
            None,
            DataCommand::SAdd {
                key: b("sk"),
                members: vec![b("mem")],
            },
        )
        .await
        .unwrap();
    cluster
        .write_data(
            4,
            None,
            DataCommand::ZAdd {
                key: b("zk"),
                options: ZAddOptions::default(),
                items: vec![(TotalF64::new(1.5).unwrap(), b("zmem"))],
            },
        )
        .await
        .unwrap();

    let populated = cluster.wait_all_converged().await;
    let expected_bytes = (2 + 1 + 3) + (2 + 4) + (2 + 3) + (2 + 4 + 8);
    assert_eq!(populated.data.logical_bytes, expected_bytes as u64);

    // Empty all 4 containers.
    cluster
        .write_data(
            5,
            None,
            DataCommand::HDel {
                key: b("hk"),
                fields: vec![b("f")],
            },
        )
        .await
        .unwrap();
    cluster
        .write_data(
            6,
            None,
            DataCommand::LPop {
                key: b("lk"),
                count: 1,
            },
        )
        .await
        .unwrap();
    cluster
        .write_data(
            7,
            None,
            DataCommand::SRem {
                key: b("sk"),
                members: vec![b("mem")],
            },
        )
        .await
        .unwrap();
    cluster
        .write_data(
            8,
            None,
            DataCommand::ZRem {
                key: b("zk"),
                members: vec![b("zmem")],
            },
        )
        .await
        .unwrap();

    let emptied = cluster.wait_all_converged().await;
    assert_eq!(emptied.data.logical_bytes, 0);
    assert!(emptied.data.entries.is_empty());
    assert!(emptied.data.validate_structural().is_ok());

    for sm in cluster.state_machines.values() {
        for key in [b("hk"), b("lk"), b("sk"), b("zk")] {
            assert_eq!(
                sm.read_data(&DataCommand::Exists { key: key.clone() })
                    .await
                    .unwrap(),
                DataResponse::Bool(false)
            );
            assert_eq!(
                sm.read_data(&DataCommand::Type { key }).await.unwrap(),
                DataResponse::OptType(None)
            );
        }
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
async fn legacy_commands_and_catalog_interop_with_v2_state_machine() {
    let cluster = ReplicatedCluster::start("legacy-interop", None).await;

    assert_eq!(
        cluster
            .write_raw(RaftCommand::Set {
                key: b("legacy-a"),
                value: b("v1"),
            })
            .await,
        RaftResponse::Applied { mutations: 1 }
    );
    assert_eq!(
        cluster
            .write_raw(RaftCommand::Initialize {
                key: b("init-k"),
                value: b("first"),
            })
            .await,
        RaftResponse::Applied { mutations: 1 }
    );
    assert_eq!(
        cluster
            .write_raw(RaftCommand::Initialize {
                key: b("init-k"),
                value: b("first"),
            })
            .await,
        RaftResponse::AlreadyPresent
    );
    assert_eq!(
        cluster
            .write_raw(RaftCommand::Initialize {
                key: b("init-k"),
                value: b("conflict"),
            })
            .await,
        RaftResponse::Conflict
    );
    assert_eq!(
        cluster
            .write_raw(RaftCommand::Batch {
                mutations: vec![
                    RaftMutation::Set {
                        key: b("legacy-b"),
                        value: b("v2"),
                    },
                    RaftMutation::Delete { key: b("legacy-a") },
                ],
            })
            .await,
        RaftResponse::Applied { mutations: 2 }
    );
    assert_eq!(
        cluster
            .write_raw(RaftCommand::CatalogMutation {
                command: CatalogCommand::Bootstrap {
                    cluster_id: *b"homekv-m8-test01",
                    eligible_nodes: vec![
                        EligibleNode {
                            node_id: 1,
                            raft_endpoint: "127.0.0.1:1".into(),
                            failure_domain: "a".into(),
                        },
                        EligibleNode {
                            node_id: 2,
                            raft_endpoint: "127.0.0.1:2".into(),
                            failure_domain: "b".into(),
                        },
                        EligibleNode {
                            node_id: 3,
                            raft_endpoint: "127.0.0.1:3".into(),
                            failure_domain: "c".into(),
                        },
                    ],
                },
            })
            .await,
        RaftResponse::CatalogApplied {
            response: CatalogResponse::Initialized { placement_epoch: 1 },
        }
    );

    // Typed non-bytes collection is hidden from M3 StateMachineView::data and get().
    cluster
        .write_data(
            50,
            None,
            DataCommand::SAdd {
                key: b("typed-set"),
                members: vec![b("m1")],
            },
        )
        .await
        .unwrap();

    cluster.wait_all_converged().await;
    let leader = cluster.leader().await;
    let sm = &cluster.state_machines[&leader];

    assert_eq!(sm.get(&b("legacy-a")).await, None);
    assert_eq!(sm.get(&b("legacy-b")).await, Some(b("v2")));
    assert_eq!(sm.get(&b("init-k")).await, Some(b("first")));
    assert_eq!(sm.get(&b("typed-set")).await, None);

    let legacy_view = sm.view().await;
    assert_eq!(
        legacy_view.data.get(b("legacy-b").as_slice()),
        Some(&b("v2"))
    );
    assert!(!legacy_view.data.contains_key(b("typed-set").as_slice()));

    // Legacy Initialize must conflict on a non-Bytes live key.
    assert_eq!(
        cluster
            .write_raw(RaftCommand::Initialize {
                key: b("typed-set"),
                value: b("raw"),
            })
            .await,
        RaftResponse::Conflict
    );

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn execute_replicated_data_routes_reads_writes_and_rejects_followers() {
    let cluster = ReplicatedCluster::start("exec-helper", Some(3)).await;
    let leader = cluster.leader().await;
    let follower = cluster.follower_of(leader);

    // Follower rejects both linearizable reads and writes with NotLeader.
    let read_follower = execute_replicated_data(
        &cluster.nodes[&follower],
        &cluster.state_machines[&follower],
        10,
        None,
        DataCommand::Get { key: b("k1") },
    )
    .await;
    assert!(matches!(
        read_follower,
        Err(ReplicatedDataError::NotLeader { .. })
    ));

    let write_follower = execute_replicated_data(
        &cluster.nodes[&follower],
        &cluster.state_machines[&follower],
        10,
        None,
        set_cmd(b("k1"), b("v1")),
    )
    .await;
    assert!(matches!(
        write_follower,
        Err(ReplicatedDataError::NotLeader { .. })
    ));

    // Leader executes writes through client_write and reads via ensure_linearizable + read_data.
    assert_eq!(
        execute_replicated_data(
            &cluster.nodes[&leader],
            &cluster.state_machines[&leader],
            100,
            None,
            set_cmd(b("k1"), b("v1")),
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
        execute_replicated_data(
            &cluster.nodes[&leader],
            &cluster.state_machines[&leader],
            0,
            None,
            DataCommand::Get { key: b("k1") },
        )
        .await
        .unwrap(),
        DataResponse::OptBytes(Some(b("v1")))
    );
    assert_eq!(
        execute_replicated_data(
            &cluster.nodes[&leader],
            &cluster.state_machines[&leader],
            101,
            None,
            DataCommand::Incr { key: b("k1") },
        )
        .await,
        Err(ReplicatedDataError::Data(DataError::WrongType))
    );

    cluster.wait_all_converged().await;
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replicated_ttl_and_expire_batch_convergence_across_replicas() {
    let cluster = ReplicatedCluster::start("ttl-expire", None).await;

    cluster
        .write_data(
            1_000,
            None,
            DataCommand::Set {
                key: b("ttl-expire"),
                value: b("soon"),
                condition: SetCondition::Always,
                ttl: TtlSpec::RelativeMs(500),
                return_prev: false,
            },
        )
        .await
        .unwrap();
    cluster
        .write_data(
            1_000,
            None,
            DataCommand::Set {
                key: b("ttl-refresh"),
                value: b("keep"),
                condition: SetCondition::Always,
                ttl: TtlSpec::RelativeMs(500),
                return_prev: false,
            },
        )
        .await
        .unwrap();

    let leader = cluster.leader().await;
    let leader_sm = &cluster.state_machines[&leader];
    assert!(
        !leader_sm
            .needs_expiry_barrier(&b("ttl-expire"), 1_400)
            .await
    );
    assert!(
        leader_sm
            .needs_expiry_barrier(&b("ttl-expire"), 1_500)
            .await
    );

    // Refresh one key's TTL beyond the upcoming ExpireBatch timestamp.
    cluster
        .write_data(
            1_200,
            None,
            DataCommand::PExpire {
                key: b("ttl-refresh"),
                milliseconds: 2_000,
            },
        )
        .await
        .unwrap();

    assert_eq!(
        cluster
            .write_raw(RaftCommand::ExpireBatch {
                as_of_ts_ms: 1_500,
                keys: vec![b("ttl-expire"), b("ttl-refresh"), b("absent")],
            })
            .await,
        RaftResponse::Expired { count: 1 }
    );

    let view = cluster.wait_all_converged().await;
    assert_eq!(view.data.logical_clock_ms, 1_500);
    assert!(!view.data.entries.contains_key(b("ttl-expire").as_slice()));
    assert!(view.data.entries.contains_key(b("ttl-refresh").as_slice()));

    for sm in cluster.state_machines.values() {
        assert_eq!(sm.logical_clock_ms().await, 1_500);
        assert_eq!(sm.get(&b("ttl-expire")).await, None);
        assert_eq!(sm.get(&b("ttl-refresh")).await, Some(b("keep")));
        assert!(!sm
            .view()
            .await
            .data
            .contains_key(b("ttl-expire").as_slice()));
    }

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replicated_idempotency_dedup_survives_replication_and_snapshot() {
    let cluster = ReplicatedCluster::start("dedup-replicated", None).await;
    let tok1 = Some(IdempotencyToken {
        client_id: 77,
        seq_no: 1,
    });
    let tok2 = Some(IdempotencyToken {
        client_id: 77,
        seq_no: 2,
    });

    assert_eq!(
        cluster
            .write_data(100, tok1, DataCommand::Incr { key: b("counter") })
            .await
            .unwrap(),
        DataResponse::Int(1)
    );
    // Exact retry with a later leader timestamp must return cached Int(1) without incrementing.
    assert_eq!(
        cluster
            .write_data(200, tok1, DataCommand::Incr { key: b("counter") })
            .await
            .unwrap(),
        DataResponse::Int(1)
    );
    // Reusing tok1 with a conflicting op must fail with IdempotencyConflict.
    assert_eq!(
        cluster
            .write_data(
                210,
                tok1,
                DataCommand::IncrBy {
                    key: b("counter"),
                    delta: 5,
                },
            )
            .await,
        Err(DataError::IdempotencyConflict)
    );

    // Distinct sequence number executes once.
    assert_eq!(
        cluster
            .write_data(220, tok2, DataCommand::Incr { key: b("counter") })
            .await
            .unwrap(),
        DataResponse::Int(2)
    );

    let view = cluster.wait_all_converged().await;
    let leader = cluster.leader().await;
    let mut leader_sm = cluster.state_machines[&leader].clone();
    let snap = leader_sm
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();

    let mut restored = HomeKvStateMachine::default();
    restored
        .install_snapshot(&snap.meta, snap.snapshot)
        .await
        .unwrap();
    assert_eq!(restored.state_digest().await, view.data.state_digest());

    // Replaying tok2 on restored state machine after snapshot install must still hit dedup.
    let res = restored
        .apply([normal(
            view.last_applied.unwrap().index + 1,
            RaftCommand::Data {
                command_ts_ms: 300,
                token: tok2,
                op: DataCommand::Incr { key: b("counter") },
            },
        )])
        .await
        .unwrap();
    assert_eq!(res, vec![RaftResponse::Data(Ok(DataResponse::Int(2)))]);
    assert_eq!(
        restored
            .read_data(&DataCommand::GetInt { key: b("counter") })
            .await
            .unwrap(),
        DataResponse::OptInt(Some(2))
    );

    cluster.shutdown().await;
}

#[tokio::test]
async fn snapshot_v2_round_trip_preserves_entries_versions_ttls_clock_and_dedup() {
    let dir = TempDir::new("snap-v2-roundtrip");
    let snap_path = dir.0.join("sm.snapshot");
    let mut sm = HomeKvStateMachine::open(&snap_path).unwrap();

    let tok = Some(IdempotencyToken {
        client_id: 9,
        seq_no: 1,
    });
    sm.apply([
        normal(
            1,
            RaftCommand::Data {
                command_ts_ms: 5_000,
                token: None,
                op: DataCommand::Set {
                    key: b("b"),
                    value: b("v1"),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::RelativeMs(10_000),
                    return_prev: false,
                },
            },
        ),
        normal(
            2,
            RaftCommand::Data {
                command_ts_ms: 5_100,
                token: None,
                op: DataCommand::Set {
                    key: b("b"),
                    value: b("v2"),
                    condition: SetCondition::IfVersion(1),
                    ttl: TtlSpec::Keep,
                    return_prev: false,
                },
            },
        ),
        normal(
            3,
            RaftCommand::Data {
                command_ts_ms: 5_200,
                token: tok,
                op: DataCommand::ZAdd {
                    key: b("z"),
                    options: ZAddOptions::default(),
                    items: vec![
                        (TotalF64::new(-3.5).unwrap(), b("a")),
                        (TotalF64::new(0.0).unwrap(), b("b")),
                    ],
                },
            },
        ),
    ])
    .await
    .unwrap();

    let built = sm
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    let disk_bytes = fs::read(&snap_path).unwrap();
    assert_eq!(peek_snapshot_version(&disk_bytes), 2);
    assert_eq!(built.snapshot.len(), disk_bytes.len());

    let expected_view = sm.view_v2().await;
    let expected_digest = sm.state_digest().await;
    drop(sm);

    // 1. Reopen from durable Snapshot v2 file.
    let mut reopened = HomeKvStateMachine::open(&snap_path).unwrap();
    assert_eq!(reopened.state_digest().await, expected_digest);
    assert_eq!(reopened.view_v2().await, expected_view);
    assert_eq!(reopened.logical_clock_ms().await, 5_200);
    assert!(reopened
        .view_v2()
        .await
        .data
        .dedup
        .active
        .contains_key(&(9, 1)));
    assert_eq!(
        reopened
            .read_data(&DataCommand::GetWithMeta { key: b("b") })
            .await
            .unwrap(),
        DataResponse::BytesWithMeta(Some(homekv::data_model::BytesMetaView {
            value: b("v2"),
            version: 2,
            expires_at_ms: Some(15_000),
        }))
    );
    let replay = reopened
        .apply([normal(
            4,
            RaftCommand::Data {
                command_ts_ms: 5_300,
                token: tok,
                op: DataCommand::ZAdd {
                    key: b("z"),
                    options: ZAddOptions::default(),
                    items: vec![
                        (TotalF64::new(-3.5).unwrap(), b("a")),
                        (TotalF64::new(0.0).unwrap(), b("b")),
                    ],
                },
            },
        )])
        .await
        .unwrap();
    assert_eq!(replay, vec![RaftResponse::Data(Ok(DataResponse::Uint(2)))]);
    assert_eq!(reopened.data_metrics().await.dedup_hits, 1);

    // 2. Install into fresh state machine.
    let mut installed = HomeKvStateMachine::default();
    installed
        .install_snapshot(&built.meta, Box::new(HomeKvSnapshotData::from(disk_bytes)))
        .await
        .unwrap();
    assert_eq!(installed.state_digest().await, expected_digest);
    assert_eq!(installed.view_v2().await, expected_view);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lagging_follower_catches_up_via_snapshot_v2_and_trailing_wal() {
    let cluster = ReplicatedCluster::start("lagging-v2", Some(3)).await;
    let leader = cluster.leader().await;
    assert_ne!(leader, 3);

    cluster
        .write_data(
            100,
            None,
            DataCommand::HSet {
                key: b("seed"),
                entries: vec![(b("k1"), b("v1"))],
            },
        )
        .await
        .unwrap();
    cluster.wait_all_converged().await;

    // Partition follower 3 while leader commits rich typed updates, snapshots v2, and purges WAL.
    for peer in [1u64, 2] {
        cluster.links.partition_bidirectional(3, peer);
    }

    for i in 1..=6u64 {
        cluster
            .write_data(
                200 + i,
                None,
                DataCommand::ZAdd {
                    key: b("scores"),
                    options: ZAddOptions::default(),
                    items: vec![(
                        TotalF64::new(i as f64).unwrap(),
                        format!("m{i}").into_bytes(),
                    )],
                },
            )
            .await
            .unwrap();
    }
    let snap_idx = cluster.state_machines[&leader]
        .view_v2()
        .await
        .last_applied
        .unwrap()
        .index;
    cluster.nodes[&leader].trigger().snapshot().await.unwrap();

    let mut leader_sm = cluster.state_machines[&leader].clone();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let snap_meta = loop {
        if let Some(snap) = leader_sm.get_current_snapshot().await.unwrap() {
            if snap.meta.last_log_id.map(|id| id.index) == Some(snap_idx) {
                break snap.meta;
            }
        }
        assert!(tokio::time::Instant::now() < deadline, "snapshot timeout");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };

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

    for peer in [1u64, 2] {
        cluster.links.heal_bidirectional(3, peer);
    }

    let mut follower_sm = cluster.state_machines[&3].clone();
    let install_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(snap) = follower_sm.get_current_snapshot().await.unwrap() {
            if snap.meta == snap_meta {
                break;
            }
        }
        assert!(
            tokio::time::Instant::now() < install_deadline,
            "follower snapshot catchup timeout"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Trailing WAL entry after Snapshot v2 install.
    cluster
        .write_data(
            500,
            None,
            DataCommand::IncrBy {
                key: b("tail-counter"),
                delta: 42,
            },
        )
        .await
        .unwrap();

    let final_view = cluster.wait_all_converged().await;
    assert_eq!(
        cluster.state_machines[&3].state_digest().await,
        final_view.data.state_digest()
    );

    cluster.shutdown().await;
}

#[tokio::test]
async fn snapshot_v1_read_upgrade_works_in_open_and_install_snapshot() {
    let dir = TempDir::new("snap-v1-upgrade");
    let v1_path = dir.0.join("v1.snapshot");
    let target_path = dir.0.join("target.snapshot");

    let voters = BTreeSet::from([1u64, 2, 3]);
    let membership = StoredMembership::new(
        Some(log_id(1)),
        Membership::new(vec![voters], BTreeMap::new()),
    );
    let v1_map = BTreeMap::from([(b("alpha"), b("41")), (b("beta"), b("two"))]);
    let v1_image = WireSnapshotV1 {
        format_version: 1,
        shard_id: 0,
        last_applied: Some(log_id(4)),
        membership: membership.clone(),
        data: v1_map.clone(),
    };
    let v1_bytes = encode_hkvsnap1(&v1_image);
    let v1_meta = SnapshotMeta {
        last_log_id: Some(log_id(4)),
        last_membership: membership,
        snapshot_id: "m3-1-4".to_string(),
    };

    // 1. Open v1 snapshot from disk.
    fs::write(&v1_path, &v1_bytes).unwrap();
    let mut reopened = HomeKvStateMachine::open(&v1_path).unwrap();
    assert_eq!(reopened.logical_clock_ms().await, 0);
    assert_eq!(reopened.view().await.data, v1_map);
    let expected_upgraded = ShardData::from_v1_bytes_map(v1_map.clone());
    assert_eq!(reopened.view_v2().await.data, expected_upgraded);
    assert_eq!(
        reopened.state_digest().await,
        expected_upgraded.state_digest()
    );

    // Upgraded v1 entries have version == 1 and promote/CAS cleanly.
    let res = reopened
        .apply([normal(
            5,
            RaftCommand::Data {
                command_ts_ms: 100,
                token: None,
                op: DataCommand::Incr { key: b("alpha") },
            },
        )])
        .await
        .unwrap();
    assert_eq!(res, vec![RaftResponse::Data(Ok(DataResponse::Int(42)))]);

    // Building a snapshot after upgrade emits Snapshot v2.
    let built_v2 = reopened
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    assert_eq!(peek_snapshot_version(&built_v2.snapshot.into_inner()), 2);

    // 2. Install v1 snapshot onto an older live state machine.
    let mut target = HomeKvStateMachine::open(&target_path).unwrap();
    target
        .apply([normal(
            1,
            RaftCommand::Set {
                key: b("old"),
                value: b("stale"),
            },
        )])
        .await
        .unwrap();
    target
        .install_snapshot(&v1_meta, Box::new(HomeKvSnapshotData::from(v1_bytes)))
        .await
        .unwrap();
    assert_eq!(target.view().await.data, v1_map);
    assert_eq!(target.view_v2().await.data, expected_upgraded);
    assert_eq!(
        HomeKvStateMachine::open(&target_path)
            .unwrap()
            .view_v2()
            .await,
        target.view_v2().await
    );
}

#[tokio::test]
async fn snapshot_v2_structural_corruption_fails_closed_preserving_prior_state() {
    let dir = TempDir::new("snap-v2-structural");
    let target_path = dir.0.join("target.snapshot");
    let mut target = HomeKvStateMachine::open(&target_path).unwrap();
    target
        .apply([normal(
            1,
            RaftCommand::Set {
                key: b("keep"),
                value: b("safe"),
            },
        )])
        .await
        .unwrap();
    let prior_snap = target
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    let prior_view = target.view_v2().await;
    let prior_disk = fs::read(&target_path).unwrap();

    let membership = StoredMembership::new(
        Some(log_id(1)),
        Membership::new(vec![BTreeSet::from([1u64, 2, 3])], BTreeMap::new()),
    );
    let incoming_log = log_id(5);
    let incoming_meta = SnapshotMeta {
        last_log_id: Some(incoming_log),
        last_membership: membership.clone(),
        snapshot_id: "m3-1-5".to_string(),
    };

    let mut invalid_cases: Vec<(&str, Vec<u8>)> = Vec::new();

    // Case 1: EntryRecord version == 0.
    {
        let mut sd = ShardData::from_v1_bytes_map(BTreeMap::from([(b("k"), b("v"))]));
        sd.entries.get_mut(b("k").as_slice()).unwrap().version = 0;
        invalid_cases.push((
            "version_zero",
            encode_hkvsnap1(&WireSnapshotV2 {
                format_version: 2,
                shard_id: 0,
                last_applied: Some(incoming_log),
                membership: membership.clone(),
                data: sd,
            }),
        ));
    }

    // Case 2: Empty Hash container retained in entries.
    {
        let mut sd = ShardData::new();
        sd.entries.insert(
            b("empty-hash"),
            EntryRecord {
                value: DataValue::Hash(BTreeMap::new()),
                version: 1,
                expires_at_ms: None,
            },
        );
        sd.logical_bytes = b("empty-hash").len() as u64;
        invalid_cases.push((
            "empty_container",
            encode_hkvsnap1(&WireSnapshotV2 {
                format_version: 2,
                shard_id: 0,
                last_applied: Some(incoming_log),
                membership: membership.clone(),
                data: sd,
            }),
        ));
    }

    // Case 3: logical_bytes mismatch.
    {
        let mut sd = ShardData::from_v1_bytes_map(BTreeMap::from([(b("k"), b("v"))]));
        sd.logical_bytes += 5;
        invalid_cases.push((
            "logical_bytes_mismatch",
            encode_hkvsnap1(&WireSnapshotV2 {
                format_version: 2,
                shard_id: 0,
                last_applied: Some(incoming_log),
                membership: membership.clone(),
                data: sd,
            }),
        ));
    }

    // Case 4 & 5: Uncanonical -0.0 score & desynced SortedSet dual index.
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

        let payload_zero = bincode::serialize(&WireSnapshotV2 {
            format_version: 2,
            shard_id: 0,
            last_applied: Some(incoming_log),
            membership: membership.clone(),
            data: sd_zero,
        })
        .unwrap();
        let payload_other = bincode::serialize(&WireSnapshotV2 {
            format_version: 2,
            shard_id: 0,
            last_applied: Some(incoming_log),
            membership: membership.clone(),
            data: sd_other,
        })
        .unwrap();
        assert_eq!(payload_zero.len(), payload_other.len());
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

        // Uncanonical -0.0 in both SortedSet slots.
        let mut neg_zero_payload = payload_zero;
        for &pos in &score_positions {
            neg_zero_payload[pos..pos + 8].copy_from_slice(&(-0.0_f64).to_le_bytes());
        }
        invalid_cases.push((
            "uncanonical_neg_zero",
            encode_hkvsnap1_payload(&neg_zero_payload),
        ));

        // Desynced SortedSet: mutate only the second slot (by_score) to 99.5 while scores keeps 42.5.
        let mut desync_payload = payload_other;
        let second_pos = score_positions[1];
        desync_payload[second_pos..second_pos + 8].copy_from_slice(&99.5_f64.to_le_bytes());
        invalid_cases.push((
            "desynced_sorted_set",
            encode_hkvsnap1_payload(&desync_payload),
        ));
    }

    // Case 6: DedupTable total_response_bytes mismatch.
    {
        let mut sd = ShardData::new();
        sd.apply_command(
            10,
            Some(IdempotencyToken {
                client_id: 1,
                seq_no: 1,
            }),
            set_cmd(b("k"), b("v")),
        )
        .unwrap();
        sd.dedup.total_response_bytes += 1;
        invalid_cases.push((
            "dedup_bytes_mismatch",
            encode_hkvsnap1(&WireSnapshotV2 {
                format_version: 2,
                shard_id: 0,
                last_applied: Some(incoming_log),
                membership: membership.clone(),
                data: sd,
            }),
        ));
    }

    // Case 7: Zero capacity in DataModelLimits.
    {
        let mut sd = ShardData::new();
        sd.limits.max_key_bytes = 0;
        invalid_cases.push((
            "zero_limits",
            encode_hkvsnap1(&WireSnapshotV2 {
                format_version: 2,
                shard_id: 0,
                last_applied: Some(incoming_log),
                membership: membership.clone(),
                data: sd,
            }),
        ));
    }

    for (idx, (label, bad_bytes)) in invalid_cases.into_iter().enumerate() {
        let rest_path = dir.0.join(format!("corrupt-{idx}-{label}.snapshot"));
        fs::write(&rest_path, &bad_bytes).unwrap();
        assert!(
            HomeKvStateMachine::open(&rest_path).is_err(),
            "{label}: open() must fail closed"
        );
        assert!(
            target
                .install_snapshot(
                    &incoming_meta,
                    Box::new(HomeKvSnapshotData::from(bad_bytes))
                )
                .await
                .is_err(),
            "{label}: install_snapshot() must fail closed"
        );
        assert_eq!(target.view_v2().await, prior_view);
        assert_eq!(fs::read(&target_path).unwrap(), prior_disk);
        let live_snap = target.get_current_snapshot().await.unwrap().unwrap();
        assert_eq!(live_snap.meta, prior_snap.meta);
    }
}

#[tokio::test]
async fn snapshot_v2_trailing_bytes_and_unapplied_metadata_corruption_fail_closed() {
    let dir = TempDir::new("snap-v2-trailing");
    let target_path = dir.0.join("target.snapshot");
    let mut target = HomeKvStateMachine::open(&target_path).unwrap();
    target
        .apply([normal(
            1,
            RaftCommand::Set {
                key: b("k"),
                value: b("ok"),
            },
        )])
        .await
        .unwrap();
    let built = target
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    let prior_view = target.view_v2().await;
    let prior_disk = fs::read(&target_path).unwrap();

    // 1. Valid CRC + valid v2 payload + trailing garbage bytes.
    let valid_raw = built.snapshot.into_inner();
    let mut extended_payload = valid_raw[SNAP_HEADER_LEN..].to_vec();
    extended_payload.extend_from_slice(b"trailing-garbage");
    let trailing_v2 = encode_hkvsnap1_payload(&extended_payload);
    let rest_trailing = dir.0.join("trailing-v2.snapshot");
    fs::write(&rest_trailing, &trailing_v2).unwrap();
    assert!(HomeKvStateMachine::open(&rest_trailing).is_err());

    let membership = StoredMembership::new(
        None,
        Membership::new(vec![BTreeSet::from([1u64, 2, 3])], BTreeMap::new()),
    );
    let meta_empty = SnapshotMeta {
        last_log_id: None,
        last_membership: membership.clone(),
        snapshot_id: "m3-empty".to_string(),
    };

    // 2. Valid CRC + valid v1 payload + trailing garbage bytes.
    let mut v1_payload = bincode::serialize(&WireSnapshotV1 {
        format_version: 1,
        shard_id: 0,
        last_applied: Some(log_id(5)),
        membership: membership.clone(),
        data: BTreeMap::from([(b("k"), b("v"))]),
    })
    .unwrap();
    v1_payload.extend_from_slice(&[0xaa, 0xbb]);
    let trailing_v1 = encode_hkvsnap1_payload(&v1_payload);
    let rest_v1 = dir.0.join("trailing-v1.snapshot");
    fs::write(&rest_v1, &trailing_v1).unwrap();
    assert!(HomeKvStateMachine::open(&rest_v1).is_err());

    // 3. last_applied == None with logical_clock_ms != 0 or non-empty DedupTable.
    let mut clock_nonzero = ShardData::new();
    clock_nonzero.logical_clock_ms = 999;
    let clock_bytes = encode_hkvsnap1(&WireSnapshotV2 {
        format_version: 2,
        shard_id: 0,
        last_applied: None,
        membership: membership.clone(),
        data: clock_nonzero,
    });
    assert!(target
        .install_snapshot(&meta_empty, Box::new(HomeKvSnapshotData::from(clock_bytes)))
        .await
        .is_err());

    let mut dedup_nonempty = ShardData::new();
    dedup_nonempty.dedup.record(
        IdempotencyToken {
            client_id: 1,
            seq_no: 1,
        },
        1234,
        Ok(DataResponse::Bool(true)),
        &DataModelLimits::default(),
    );
    let dedup_bytes = encode_hkvsnap1(&WireSnapshotV2 {
        format_version: 2,
        shard_id: 0,
        last_applied: None,
        membership,
        data: dedup_nonempty,
    });
    assert!(target
        .install_snapshot(&meta_empty, Box::new(HomeKvSnapshotData::from(dedup_bytes)))
        .await
        .is_err());

    assert_eq!(target.view_v2().await, prior_view);
    assert_eq!(fs::read(&target_path).unwrap(), prior_disk);
}

#[tokio::test]
async fn same_position_install_snapshot_compares_full_shard_data() {
    let mut target = HomeKvStateMachine::default();
    target
        .apply([normal(
            5,
            RaftCommand::Data {
                command_ts_ms: 1_000,
                token: None,
                op: DataCommand::Set {
                    key: b("k"),
                    value: b("v"),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::RelativeMs(5_000),
                    return_prev: false,
                },
            },
        )])
        .await
        .unwrap();
    let target_snap = target
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();

    // Exact same ShardData at same position succeeds (idempotent retry).
    target
        .install_snapshot(&target_snap.meta, target_snap.snapshot)
        .await
        .unwrap();

    // Same key/value bytes at same position, but different TTL / logical_clock_ms -> rejected.
    let mut diff_clock = HomeKvStateMachine::default();
    diff_clock
        .apply([normal(
            5,
            RaftCommand::Data {
                command_ts_ms: 2_000,
                token: None,
                op: DataCommand::Set {
                    key: b("k"),
                    value: b("v"),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::RelativeMs(5_000),
                    return_prev: false,
                },
            },
        )])
        .await
        .unwrap();
    let diff_snap = diff_clock
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    assert!(target
        .install_snapshot(&diff_snap.meta, diff_snap.snapshot)
        .await
        .is_err());

    // Same key/value bytes and logical_clock_ms, but different TTL -> rejected.
    let mut diff_ttl = HomeKvStateMachine::default();
    diff_ttl
        .apply([normal(
            5,
            RaftCommand::Data {
                command_ts_ms: 1_000,
                token: None,
                op: DataCommand::Set {
                    key: b("k"),
                    value: b("v"),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                },
            },
        )])
        .await
        .unwrap();
    let diff_ttl_snap = diff_ttl
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    assert!(target
        .install_snapshot(&diff_ttl_snap.meta, diff_ttl_snap.snapshot)
        .await
        .is_err());

    // Same key/value bytes, same TTL, and same logical_clock_ms, but version 2 vs 1 -> rejected.
    let mut diff_ver = HomeKvStateMachine::default();
    diff_ver
        .apply([
            normal(
                4,
                RaftCommand::Data {
                    command_ts_ms: 900,
                    token: None,
                    op: DataCommand::Set {
                        key: b("k"),
                        value: b("old"),
                        condition: SetCondition::Always,
                        ttl: TtlSpec::Clear,
                        return_prev: false,
                    },
                },
            ),
            normal(
                5,
                RaftCommand::Data {
                    command_ts_ms: 1_000,
                    token: None,
                    op: DataCommand::Set {
                        key: b("k"),
                        value: b("v"),
                        condition: SetCondition::Always,
                        ttl: TtlSpec::RelativeMs(5_000),
                        return_prev: false,
                    },
                },
            ),
        ])
        .await
        .unwrap();
    assert_eq!(
        diff_ver
            .view_v2()
            .await
            .data
            .entries
            .get(b("k").as_slice())
            .unwrap()
            .version,
        2
    );
    let diff_ver_snap = diff_ver
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    assert!(target
        .install_snapshot(&diff_ver_snap.meta, diff_ver_snap.snapshot)
        .await
        .is_err());
}

#[tokio::test]
async fn clean_wal_replay_matches_snapshot_v2_plus_wal_tail_digest() {
    let dir = TempDir::new("wal-vs-snap-replay");
    let wal_dir = dir.0.join("wal");
    let snap_path = dir.0.join("mid.snapshot");

    let mut store = HomeKvRaftLogStore::open(&wal_dir).unwrap();
    let entries = vec![
        normal(
            1,
            RaftCommand::Set {
                key: b("legacy"),
                value: b("v0"),
            },
        ),
        normal(
            2,
            RaftCommand::Data {
                command_ts_ms: 1_000,
                token: Some(IdempotencyToken {
                    client_id: 5,
                    seq_no: 1,
                }),
                op: DataCommand::IncrBy {
                    key: b("cnt"),
                    delta: 10,
                },
            },
        ),
        normal(
            3,
            RaftCommand::Data {
                command_ts_ms: 1_100,
                token: None,
                op: DataCommand::HSet {
                    key: b("h"),
                    entries: vec![(b("f1"), b("v1")), (b("f2"), b("v2"))],
                },
            },
        ),
        normal(
            4,
            RaftCommand::Data {
                command_ts_ms: 1_200,
                token: None,
                op: DataCommand::ZAdd {
                    key: b("z"),
                    options: ZAddOptions::default(),
                    items: vec![(TotalF64::new(3.25).unwrap(), b("m1"))],
                },
            },
        ),
        normal(
            5,
            RaftCommand::Data {
                command_ts_ms: 1_300,
                token: Some(IdempotencyToken {
                    client_id: 5,
                    seq_no: 1,
                }),
                op: DataCommand::IncrBy {
                    key: b("cnt"),
                    delta: 10,
                },
            },
        ),
        normal(
            6,
            RaftCommand::Data {
                command_ts_ms: 1_400,
                token: None,
                op: DataCommand::Set {
                    key: b("temp"),
                    value: b("bye"),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::RelativeMs(50),
                    return_prev: false,
                },
            },
        ),
        normal(
            7,
            RaftCommand::ExpireBatch {
                as_of_ts_ms: 1_500,
                keys: vec![b("temp")],
            },
        ),
    ];
    store.blocking_append(entries).await.unwrap();
    store.save_committed(Some(log_id(7))).await.unwrap();
    drop(store);

    let mut reopened = HomeKvRaftLogStore::open(&wal_dir).unwrap();
    let wal_entries = reopened.try_get_log_entries(..).await.unwrap();

    // Path A: clean replay of entire WAL 1..=7.
    let mut clean_sm = HomeKvStateMachine::default();
    clean_sm.apply(wal_entries.clone()).await.unwrap();

    // Path B: replay 1..=4 -> Snapshot v2 -> reopen -> replay WAL tail 5..=7.
    let mut snap_sm = HomeKvStateMachine::open(&snap_path).unwrap();
    snap_sm.apply(wal_entries[..4].to_vec()).await.unwrap();
    snap_sm
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    drop(snap_sm);

    let mut tail_sm = HomeKvStateMachine::open(&snap_path).unwrap();
    tail_sm.apply(wal_entries[4..].to_vec()).await.unwrap();

    assert_eq!(clean_sm.state_digest().await, tail_sm.state_digest().await);
    assert_eq!(clean_sm.view_v2().await, tail_sm.view_v2().await);
    assert_eq!(clean_sm.logical_clock_ms().await, 1_500);
    assert_eq!(tail_sm.logical_clock_ms().await, 1_500);
}

#[tokio::test]
async fn data_metrics_maintains_fixed_cardinality_across_state_transitions() {
    let mut sm = HomeKvStateMachine::default();
    let empty_keys: BTreeSet<String> = serde_json::to_value(sm.data_metrics().await)
        .unwrap()
        .as_object()
        .unwrap()
        .keys()
        .cloned()
        .collect();
    assert_eq!(empty_keys.len(), 22);

    let tok = Some(IdempotencyToken {
        client_id: 1,
        seq_no: 1,
    });
    sm.apply([
        normal(
            1,
            RaftCommand::Data {
                command_ts_ms: 100,
                token: tok,
                op: set_cmd(b("b"), b("v")),
            },
        ),
        normal(
            2,
            RaftCommand::Data {
                command_ts_ms: 101,
                token: tok,
                op: set_cmd(b("b"), b("v")),
            },
        ),
        normal(
            3,
            RaftCommand::Data {
                command_ts_ms: 102,
                token: None,
                op: DataCommand::Incr { key: b("i") },
            },
        ),
        normal(
            4,
            RaftCommand::Data {
                command_ts_ms: 103,
                token: None,
                op: DataCommand::HSet {
                    key: b("h"),
                    entries: vec![(b("f"), b("v"))],
                },
            },
        ),
        normal(
            5,
            RaftCommand::Data {
                command_ts_ms: 104,
                token: None,
                op: DataCommand::Incr { key: b("h") },
            },
        ),
        normal(
            6,
            RaftCommand::Data {
                command_ts_ms: 105,
                token: None,
                op: DataCommand::Set {
                    key: b("b"),
                    value: b("nope"),
                    condition: SetCondition::IfAbsent,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                },
            },
        ),
    ])
    .await
    .unwrap();

    let populated_val = serde_json::to_value(sm.data_metrics().await).unwrap();
    let populated_keys: BTreeSet<String> =
        populated_val.as_object().unwrap().keys().cloned().collect();
    assert_eq!(populated_keys, empty_keys);

    let m = sm.data_metrics().await;
    assert_eq!(m.keys_bytes, 1);
    assert_eq!(m.keys_int64, 1);
    assert_eq!(m.keys_hash, 1);
    assert_eq!(m.dedup_hits, 1);
    assert_eq!(m.wrong_type_errors, 1);
    assert_eq!(m.cas_attempts, 1);
    assert_eq!(m.cas_rejected, 1);
}
