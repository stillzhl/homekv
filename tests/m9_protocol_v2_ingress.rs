use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::future::Future;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use homekv::data_model::{
    Clock, DataCommand, DataError, DataModelLimits, DataResponse, IdempotencyToken, MutationResult,
    ScoreBound, SetCondition, SimClock, SystemClock, TotalF64, TtlSpec, ValueType, ZAddOptions,
};
use homekv::data_plane::{
    decode_prefix_versioned, decode_response, decode_response_v2, encode_request,
    encode_request_v2, CodecLimits, CodecLimitsV2, FrameKind, Request, RequestBody,
    RequestPayloadV2, RequestV2, Response, ResponsePayloadV2, ResponseV2, Status, TopologySnapshot,
    FRAME_PREFIX_LEN, VERSION_V1, VERSION_V2,
};
use homekv::data_plane_adapter::ShardRequestHandler;
use homekv::data_plane_runtime::{
    serve_listener, serve_listener_v2_with_metrics, DataPlaneV2Metrics, DataPlaneV2MetricsSnapshot,
    HandlerResponse, HandlerResponseV2, RequestHandlerV2, RuntimeLimits,
};
use homekv::placement::{CatalogCommand, CatalogResponse, EligibleNode, PlacementCatalog};
use homekv::placement_node::{DataPlaneV2ServerHandle, PlacementNode, PlacementNodeConfig};
use homekv::raft::{
    HomeKvRaftConfig, HomeKvStateMachine, RaftNode, RaftNodeId,
    DEFAULT_SNAPSHOT_RECEIVE_LIMIT_BYTES,
};
use homekv::raft_data_plane::{
    PlacementIngressMetricsSnapshot, PlacementNodeDataPlaneHandler,
    ReplicatedHandlerMetricsSnapshot, ReplicatedShardRequestHandler,
};
use homekv::raft_network::HomeKvRaftNetworkFactory;
use homekv::raft_storage::{HomeKvRaftLogStore, RaftWalConfig};
use homekv::raft_transport::{BootstrapNode, LinkRule, TestLinkController, ThreeNodeBootstrap};
use homekv::routing::{CommittedRouteResolver, RedirectCause, RouteRedirect};
use homekv::storage::{shard_for_key, ShardStore, LOGICAL_SHARD_COUNT};
use openraft::error::InitializeError;
use openraft::raft::Raft;
use openraft::{Config, ServerState, SnapshotPolicy};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, RwLock, Semaphore};
use tokio::time::timeout;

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
            "homekv-m9-ingress-{tag}-{}-{seq}-{nonce}",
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

fn key_for_shard(target: u16, prefix: &str) -> Vec<u8> {
    (0..1_000_000u32)
        .map(|i| format!("{prefix}-{i}").into_bytes())
        .find(|key| shard_for_key(key).as_u16() == target)
        .expect("find key for shard")
}

fn limits_v2() -> CodecLimitsV2 {
    CodecLimitsV2::default()
}

fn runtime_limits() -> RuntimeLimits {
    RuntimeLimits {
        max_in_flight: 64,
        response_queue_capacity: 64,
    }
}

async fn send_v1_frame(stream: &mut TcpStream, req: &Request, limits: CodecLimits) {
    let wire = encode_request(req, limits).unwrap();
    stream.write_all(&wire).await.unwrap();
}

async fn send_v2_frame(stream: &mut TcpStream, req: &RequestV2, limits: CodecLimitsV2) {
    let wire = encode_request_v2(req, limits).unwrap();
    stream.write_all(&wire).await.unwrap();
}

enum AnyResponse {
    V1(Response),
    V2(ResponseV2),
}

async fn read_any_response(stream: &mut TcpStream, limits: CodecLimitsV2) -> AnyResponse {
    let mut prefix = [0u8; FRAME_PREFIX_LEN];
    stream.read_exact(&mut prefix).await.unwrap();
    let decoded = decode_prefix_versioned(&prefix, limits.base).unwrap();
    assert_eq!(decoded.kind, FrameKind::Response);
    let mut frame = prefix.to_vec();
    frame.resize(FRAME_PREFIX_LEN + decoded.payload_len as usize, 0);
    stream
        .read_exact(&mut frame[FRAME_PREFIX_LEN..])
        .await
        .unwrap();
    match decoded.version {
        VERSION_V1 => AnyResponse::V1(decode_response(&frame, limits.base).unwrap()),
        VERSION_V2 => AnyResponse::V2(decode_response_v2(&frame, limits).unwrap()),
        other => panic!("unexpected response version {other}"),
    }
}

async fn read_v2_response(stream: &mut TcpStream, limits: CodecLimitsV2) -> ResponseV2 {
    match read_any_response(stream, limits).await {
        AnyResponse::V2(resp) => resp,
        AnyResponse::V1(resp) => panic!("expected v2 response, got v1 {resp:?}"),
    }
}

async fn rpc_v2(stream: &mut TcpStream, req: &RequestV2, limits: CodecLimitsV2) -> ResponseV2 {
    send_v2_frame(stream, req, limits).await;
    timeout(Duration::from_secs(10), read_v2_response(stream, limits))
        .await
        .expect("v2 response timeout")
}

async fn one_shot_v2(endpoint: &str, req: &RequestV2) -> ResponseV2 {
    let mut stream = TcpStream::connect(endpoint).await.unwrap();
    stream.set_nodelay(true).unwrap();
    rpc_v2(&mut stream, req, limits_v2()).await
}

fn data_req(
    request_id: u64,
    shard_id: u16,
    token: Option<IdempotencyToken>,
    op: DataCommand,
) -> RequestV2 {
    RequestV2 {
        request_id,
        shard_id,
        token,
        payload: RequestPayloadV2::Data(op),
    }
}

fn topo_req(request_id: u64, min_epoch: Option<u64>) -> RequestV2 {
    RequestV2 {
        request_id,
        shard_id: 0,
        token: None,
        payload: RequestPayloadV2::TopologyQuery { min_epoch },
    }
}

async fn wait_for<F, Fut, T>(mut f: F, timeout_dur: Duration, what: &str) -> T
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Option<T>>,
{
    let deadline = tokio::time::Instant::now() + timeout_dur;
    loop {
        if let Some(val) = f().await {
            return val;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {what}"
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
}

struct Rf3V2Cluster {
    _root: TempDir,
    links: TestLinkController,
    nodes: BTreeMap<RaftNodeId, Raft<HomeKvRaftConfig>>,
    state_machines: BTreeMap<RaftNodeId, HomeKvStateMachine>,
    clocks: BTreeMap<RaftNodeId, Arc<SimClock>>,
    handlers: BTreeMap<RaftNodeId, ReplicatedShardRequestHandler>,
    endpoints: BTreeMap<RaftNodeId, String>,
    metrics: BTreeMap<RaftNodeId, Arc<DataPlaneV2Metrics>>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Rf3V2Cluster {
    async fn start(
        tag: &str,
        shard_id: u16,
        initial_clocks: [u64; 3],
        max_inflight: usize,
        with_redirect_metadata: bool,
        non_voting_follower: Option<RaftNodeId>,
    ) -> Self {
        let root = TempDir::new(tag);
        let port_base = 24_000 + ((PORT_SEQ.fetch_add(1, Ordering::Relaxed) % 200) * 10) as u16;
        let cluster_name = format!("homekv-m9-rf3-{tag}-{port_base}");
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
        let mut clocks = BTreeMap::new();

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
                HomeKvRaftNetworkFactory::new(id, bootstrap.clone(), 64, links.clone()).unwrap();
            let store = HomeKvRaftLogStore::open_with_config(
                root.0.join(format!("node-{id}.raft")),
                RaftWalConfig::default(),
            )
            .unwrap();
            let sm = HomeKvStateMachine::open_with_data_limits(
                root.0.join(format!("node-{id}.snapshot")),
                DEFAULT_SNAPSHOT_RECEIVE_LIMIT_BYTES,
                DataModelLimits::default(),
            )
            .unwrap();
            let raft = Raft::new(id, cfg, factory.clone(), store, sm.clone())
                .await
                .unwrap();
            factories.insert(id, factory);
            nodes.insert(id, raft);
            state_machines.insert(id, sm);
            clocks.insert(
                id,
                Arc::new(SimClock::new(initial_clocks[(id - 1) as usize])),
            );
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

        let mut listeners = BTreeMap::new();
        let mut endpoints = BTreeMap::new();
        for id in 1..=3u64 {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            endpoints.insert(id, listener.local_addr().unwrap().to_string());
            listeners.insert(id, listener);
        }

        let mut handlers = BTreeMap::new();
        let mut metrics = BTreeMap::new();
        let mut tasks = Vec::new();
        for id in 1..=3u64 {
            let mut handler = ReplicatedShardRequestHandler::new_with_clock(
                nodes[&id].clone(),
                state_machines[&id].clone(),
                shard_id,
                max_inflight,
                clocks[&id].clone(),
            );
            if with_redirect_metadata {
                handler = handler.with_redirect_metadata(1, endpoints.clone());
            }
            let m = Arc::new(DataPlaneV2Metrics::default());
            let listener = listeners.remove(&id).unwrap();
            let h_arc = Arc::new(handler.clone());
            let m_clone = m.clone();
            tasks.push(tokio::spawn(async move {
                let _ = serve_listener_v2_with_metrics(
                    listener,
                    h_arc,
                    limits_v2(),
                    runtime_limits(),
                    m_clone,
                )
                .await;
            }));
            handlers.insert(id, handler);
            metrics.insert(id, m);
        }

        Self {
            _root: root,
            links,
            nodes,
            state_machines,
            clocks,
            handlers,
            endpoints,
            metrics,
            tasks,
        }
    }

    async fn leader(&self, excluded: Option<RaftNodeId>) -> RaftNodeId {
        wait_for(
            || async {
                let leaders: Vec<RaftNodeId> = self
                    .nodes
                    .iter()
                    .filter_map(|(id, raft)| {
                        if Some(*id) == excluded {
                            return None;
                        }
                        let watch = raft.metrics();
                        let m = watch.borrow();
                        (m.state == ServerState::Leader && m.current_leader == Some(*id))
                            .then_some(*id)
                    })
                    .collect();
                if let [id] = leaders.as_slice() {
                    if self.nodes[id].ensure_linearizable().await.is_ok() {
                        return Some(*id);
                    }
                }
                None
            },
            Duration::from_secs(10),
            "authoritative RF=3 leader",
        )
        .await
    }

    async fn stop(self) {
        for task in self.tasks {
            task.abort();
        }
        for raft in self.nodes.into_values() {
            let _ = raft.shutdown().await;
        }
    }
}

struct BlockingDualHandler {
    started: mpsc::Sender<u64>,
    release: Arc<Semaphore>,
}

#[async_trait]
impl RequestHandlerV2 for BlockingDualHandler {
    async fn handle_v2(&self, request: RequestV2) -> HandlerResponseV2 {
        let _ = self.started.send(request.request_id).await;
        let permit = self.release.acquire().await.unwrap();
        permit.forget();
        HandlerResponseV2::ok_data(DataResponse::Bool(true))
    }

    async fn handle_v1(&self, request: Request) -> HandlerResponse {
        let _ = self.started.send(request.request_id).await;
        let permit = self.release.acquire().await.unwrap();
        permit.forget();
        HandlerResponse::ok(b"v1-ok".to_vec())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dual_version_tcp_socket_multiplexes_v1_and_v2_concurrently() {
    let store = ShardStore::spawn(16);
    let handler = Arc::new(ShardRequestHandler::local(store.clone()));
    let metrics = Arc::new(DataPlaneV2Metrics::default());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    let server = tokio::spawn(serve_listener_v2_with_metrics(
        listener,
        handler,
        limits_v2(),
        runtime_limits(),
        metrics.clone(),
    ));

    let mut client = TcpStream::connect(addr).await.unwrap();
    client.set_nodelay(true).unwrap();

    let key_v1 = b"mux-v1-key".to_vec();
    let shard_v1 = shard_for_key(&key_v1).as_u16();
    let key_v2 = b"mux-v2-key".to_vec();
    let shard_v2 = shard_for_key(&key_v2).as_u16();
    let key_hash = b"mux-hash-key".to_vec();
    let shard_hash = shard_for_key(&key_hash).as_u16();

    // First write via v1 Set and v2 HSet/Set concurrently on the same TCP stream.
    send_v1_frame(
        &mut client,
        &Request {
            request_id: 1,
            shard_id: shard_v1,
            body: RequestBody::Set {
                key: key_v1.clone(),
                value: b"41".to_vec(),
            },
        },
        limits_v2().base,
    )
    .await;
    send_v2_frame(
        &mut client,
        &data_req(
            2,
            shard_v2,
            None,
            DataCommand::Set {
                key: key_v2.clone(),
                value: b"hello-v2".to_vec(),
                condition: SetCondition::Always,
                ttl: TtlSpec::Keep,
                return_prev: false,
            },
        ),
        limits_v2(),
    )
    .await;
    send_v2_frame(
        &mut client,
        &data_req(
            3,
            shard_hash,
            None,
            DataCommand::HSet {
                key: key_hash.clone(),
                entries: vec![(b("f1"), b("v1"))],
            },
        ),
        limits_v2(),
    )
    .await;

    let mut seen = BTreeSet::new();
    for _ in 0..3 {
        match read_any_response(&mut client, limits_v2()).await {
            AnyResponse::V1(resp) => {
                assert_eq!(resp.request_id, 1);
                assert_eq!(resp.status, Status::Ok);
                seen.insert(1u64);
            }
            AnyResponse::V2(resp) => {
                assert_eq!(resp.status, Status::Ok);
                assert!(matches!(resp.payload, ResponsePayloadV2::Data(_)));
                seen.insert(resp.request_id);
            }
        }
    }
    assert_eq!(seen, BTreeSet::from([1, 2, 3]));

    // Cross-protocol state sharing: v2 IncrBy reads/promotes the value written by v1 Set,
    // and v1 Get reads the updated bytes written by v2 IncrBy / v2 Set!
    let incr = rpc_v2(
        &mut client,
        &data_req(
            4,
            shard_v1,
            None,
            DataCommand::IncrBy {
                key: key_v1.clone(),
                delta: 1,
            },
        ),
        limits_v2(),
    )
    .await;
    assert_eq!(incr.status, Status::Ok);
    assert_eq!(incr.payload, ResponsePayloadV2::Data(DataResponse::Int(42)));

    send_v1_frame(
        &mut client,
        &Request {
            request_id: 5,
            shard_id: shard_v2,
            body: RequestBody::Get { key: key_v2 },
        },
        limits_v2().base,
    )
    .await;
    send_v2_frame(
        &mut client,
        &data_req(6, shard_hash, None, DataCommand::HGetAll { key: key_hash }),
        limits_v2(),
    )
    .await;

    let mut read_v1 = false;
    let mut read_v2 = false;
    for _ in 0..2 {
        match read_any_response(&mut client, limits_v2()).await {
            AnyResponse::V1(resp) => {
                assert_eq!(resp.request_id, 5);
                assert_eq!(resp.status, Status::Ok);
                assert_eq!(resp.body, b"hello-v2");
                read_v1 = true;
            }
            AnyResponse::V2(resp) => {
                assert_eq!(resp.request_id, 6);
                assert_eq!(
                    resp.payload,
                    ResponsePayloadV2::Data(DataResponse::FieldValues(vec![(b("f1"), b("v1"))]))
                );
                read_v2 = true;
            }
        }
    }
    assert!(read_v1 && read_v2);

    drop(client);
    server.abort();
    store.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dual_version_rejects_duplicate_inflight_request_id_and_correlated_malformed_frames() {
    let (started_tx, mut started_rx) = mpsc::channel(8);
    let release = Arc::new(Semaphore::new(0));
    let handler = Arc::new(BlockingDualHandler {
        started: started_tx,
        release: release.clone(),
    });
    let metrics = Arc::new(DataPlaneV2Metrics::default());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(serve_listener_v2_with_metrics(
        listener,
        handler,
        limits_v2(),
        runtime_limits(),
        metrics.clone(),
    ));

    let mut client = TcpStream::connect(addr).await.unwrap();
    client.set_nodelay(true).unwrap();

    // Send v2 request id=7 (blocks inside handler), then duplicate v2 id=7 AND duplicate v1 id=7.
    let v2_req = data_req(
        7,
        0,
        None,
        DataCommand::Get {
            key: b("k").to_vec(),
        },
    );
    send_v2_frame(&mut client, &v2_req, limits_v2()).await;
    assert_eq!(started_rx.recv().await, Some(7));

    send_v2_frame(&mut client, &v2_req, limits_v2()).await;
    let dup_v2 = read_v2_response(&mut client, limits_v2()).await;
    assert_eq!(dup_v2.request_id, 7);
    assert_eq!(dup_v2.status, Status::DuplicateInflightRequestId);
    assert_eq!(dup_v2.payload, ResponsePayloadV2::Empty);

    send_v1_frame(
        &mut client,
        &Request {
            request_id: 7,
            shard_id: 0,
            body: RequestBody::Get {
                key: b("k").to_vec(),
            },
        },
        limits_v2().base,
    )
    .await;
    match read_any_response(&mut client, limits_v2()).await {
        AnyResponse::V1(resp) => {
            assert_eq!(resp.request_id, 7);
            assert_eq!(resp.status, Status::DuplicateInflightRequestId);
        }
        AnyResponse::V2(resp) => panic!("expected v1 duplicate rejection, got v2: {resp:?}"),
    }

    release.add_permits(1);
    let ok_v2 = read_v2_response(&mut client, limits_v2()).await;
    assert_eq!(ok_v2.request_id, 7);
    assert_eq!(ok_v2.status, Status::Ok);

    // Send malformed v2 frame (invalid opcode 0xff) with extractable request_id = 88.
    let mut bad_v2 = encode_request_v2(
        &data_req(
            88,
            0,
            None,
            DataCommand::Get {
                key: b("k").to_vec(),
            },
        ),
        limits_v2(),
    )
    .unwrap();
    bad_v2[FRAME_PREFIX_LEN + 13] = 0xff;
    client.write_all(&bad_v2).await.unwrap();
    let bad_resp = read_v2_response(&mut client, limits_v2()).await;
    assert_eq!(bad_resp.request_id, 88);
    assert_eq!(bad_resp.status, Status::MalformedRequest);
    assert_eq!(bad_resp.payload, ResponsePayloadV2::Empty);

    // Connection stays usable afterwards.
    send_v2_frame(
        &mut client,
        &data_req(
            89,
            0,
            None,
            DataCommand::Get {
                key: b("k").to_vec(),
            },
        ),
        limits_v2(),
    )
    .await;
    assert_eq!(started_rx.recv().await, Some(89));
    release.add_permits(1);
    let ok_89 = read_v2_response(&mut client, limits_v2()).await;
    assert_eq!(ok_89.request_id, 89);
    assert_eq!(ok_89.status, Status::Ok);

    drop(client);
    server.abort();

    // Legacy v1-strict serve_listener MUST continue rejecting VERSION_V2 frames (REQ-P2-BASE-003).
    let store = ShardStore::spawn(4);
    let v1_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let v1_addr = v1_listener.local_addr().unwrap();
    let v1_server = tokio::spawn(serve_listener(
        v1_listener,
        Arc::new(ShardRequestHandler::local(store.clone())),
        limits_v2().base,
        runtime_limits(),
    ));
    let mut v1_client = TcpStream::connect(v1_addr).await.unwrap();
    send_v2_frame(&mut v1_client, &v2_req, limits_v2()).await;
    let mut buf = [0u8; 16];
    let n = v1_client.read(&mut buf).await.unwrap();
    assert_eq!(n, 0, "v1-strict listener must close connection on v2 frame");
    v1_server.abort();
    store.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dual_version_server_metrics_have_fixed_cardinality_and_accurate_counts() {
    let store = ShardStore::spawn(8);
    let catalog = {
        let mut c = PlacementCatalog::default();
        c.apply(CatalogCommand::Bootstrap {
            cluster_id: *b"homekv-m9-metric",
            eligible_nodes: vec![
                EligibleNode {
                    node_id: 1,
                    raft_endpoint: "n1".into(),
                    failure_domain: "fd-1".into(),
                },
                EligibleNode {
                    node_id: 2,
                    raft_endpoint: "n2".into(),
                    failure_domain: "fd-2".into(),
                },
                EligibleNode {
                    node_id: 3,
                    raft_endpoint: "n3".into(),
                    failure_domain: "fd-3".into(),
                },
            ],
        })
        .unwrap();
        c
    };
    let snap = TopologySnapshot {
        cluster_id: *b"homekv-m9-metric",
        placement_epoch: 1,
        nodes: vec![],
        shards: vec![],
    };
    let local_handler = Arc::new(
        ShardRequestHandler::local(store.clone())
            .with_route_resolver(CommittedRouteResolver::new(
                1,
                Arc::new(RwLock::new(catalog.clone())),
            ))
            .with_topology(snap),
    );
    let metrics = Arc::new(DataPlaneV2Metrics::default());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(serve_listener_v2_with_metrics(
        listener,
        local_handler,
        limits_v2(),
        runtime_limits(),
        metrics.clone(),
    ));

    let mut client = TcpStream::connect(addr).await.unwrap();
    client.set_nodelay(true).unwrap();

    let key = b("metric-key");
    let shard = shard_for_key(&key).as_u16();
    send_v1_frame(
        &mut client,
        &Request {
            request_id: 1,
            shard_id: shard,
            body: RequestBody::Set {
                key: key.clone(),
                value: b("not-an-int"),
            },
        },
        limits_v2().base,
    )
    .await;
    assert!(matches!(
        read_any_response(&mut client, limits_v2()).await,
        AnyResponse::V1(Response {
            status: Status::Ok,
            ..
        })
    ));

    let r_dom = rpc_v2(
        &mut client,
        &data_req(2, shard, None, DataCommand::Incr { key: key.clone() }),
        limits_v2(),
    )
    .await;
    assert_eq!(r_dom.status, Status::DomainError);

    let r_topo = rpc_v2(&mut client, &topo_req(3, None), limits_v2()).await;
    assert_eq!(r_topo.status, Status::Ok);

    // Trigger redirect via an outsider handler on a second stream.
    let outsider = Arc::new(
        ShardRequestHandler::local(store.clone()).with_route_resolver(CommittedRouteResolver::new(
            99,
            Arc::new(RwLock::new(catalog)),
        )),
    );
    let listener2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr2 = listener2.local_addr().unwrap();
    let server2 = tokio::spawn(serve_listener_v2_with_metrics(
        listener2,
        outsider,
        limits_v2(),
        runtime_limits(),
        metrics.clone(),
    ));
    let mut client2 = TcpStream::connect(addr2).await.unwrap();
    let r_redir = rpc_v2(
        &mut client2,
        &data_req(4, shard, None, DataCommand::Get { key }),
        limits_v2(),
    )
    .await;
    assert_eq!(r_redir.status, Status::StaleRouteOrNotOwner);

    drop(client);
    drop(client2);
    wait_for(
        || async { (metrics.snapshot().active_connections == 0).then_some(()) },
        Duration::from_secs(2),
        "active_connections == 0",
    )
    .await;

    let s = metrics.snapshot();
    assert_eq!(s.v1_frames_accepted, 1);
    assert_eq!(s.v2_frames_accepted, 3);
    assert_eq!(s.v1_completed, 1);
    assert_eq!(s.v2_data_completed, 2);
    assert_eq!(s.v2_topology_completed, 1);
    assert_eq!(s.domain_errors, 1);
    assert_eq!(s.redirects_sent, 1);
    assert_eq!(s.active_connections, 0);
    assert_eq!(s.in_flight_requests, 0);
    assert!(s.peak_connections >= 1);
    assert!(s.peak_in_flight_requests >= 1);
    assert!(s.bytes_read > 0 && s.bytes_written > 0);

    let series = s.series();
    assert_eq!(series.len(), DataPlaneV2MetricsSnapshot::SERIES_COUNT);
    let names: BTreeSet<&str> = series.iter().map(|(name, _)| *name).collect();
    assert_eq!(names.len(), DataPlaneV2MetricsSnapshot::SERIES_COUNT);

    server.abort();
    server2.abort();
    store.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn local_shard_handler_v2_supports_all_six_data_structures_and_cas_over_tcp() {
    let store = ShardStore::spawn(16);
    let handler = Arc::new(ShardRequestHandler::local(store.clone()));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(serve_listener_v2_with_metrics(
        listener,
        handler,
        limits_v2(),
        runtime_limits(),
        Arc::new(DataPlaneV2Metrics::default()),
    ));
    let mut client = TcpStream::connect(addr).await.unwrap();
    client.set_nodelay(true).unwrap();

    // 1. Bytes + CAS
    let kb = b("ds-bytes");
    let sb = shard_for_key(&kb).as_u16();
    let r = rpc_v2(
        &mut client,
        &data_req(
            1,
            sb,
            None,
            DataCommand::Set {
                key: kb.clone(),
                value: b("v1"),
                condition: SetCondition::IfAbsent,
                ttl: TtlSpec::Keep,
                return_prev: true,
            },
        ),
        limits_v2(),
    )
    .await;
    assert_eq!(
        r.payload,
        ResponsePayloadV2::Data(DataResponse::Mutation(MutationResult {
            applied: true,
            version: 1,
            prev_value: None,
        }))
    );
    let r_cas_fail = rpc_v2(
        &mut client,
        &data_req(
            2,
            sb,
            None,
            DataCommand::Set {
                key: kb.clone(),
                value: b("v2"),
                condition: SetCondition::IfVersion(99),
                ttl: TtlSpec::Keep,
                return_prev: true,
            },
        ),
        limits_v2(),
    )
    .await;
    assert_eq!(
        r_cas_fail.payload,
        ResponsePayloadV2::Data(DataResponse::Mutation(MutationResult {
            applied: false,
            version: 1,
            prev_value: Some(homekv::data_model::DataValue::Bytes(b("v1"))),
        }))
    );
    let r_cas_ok = rpc_v2(
        &mut client,
        &data_req(
            3,
            sb,
            None,
            DataCommand::Set {
                key: kb.clone(),
                value: b("v2"),
                condition: SetCondition::IfValueEq(b("v1")),
                ttl: TtlSpec::Keep,
                return_prev: false,
            },
        ),
        limits_v2(),
    )
    .await;
    assert_eq!(
        r_cas_ok.payload,
        ResponsePayloadV2::Data(DataResponse::Mutation(MutationResult {
            applied: true,
            version: 2,
            prev_value: None,
        }))
    );
    let r_append = rpc_v2(
        &mut client,
        &data_req(
            4,
            sb,
            None,
            DataCommand::Append {
                key: kb.clone(),
                suffix: b("-ext"),
            },
        ),
        limits_v2(),
    )
    .await;
    assert_eq!(
        r_append.payload,
        ResponsePayloadV2::Data(DataResponse::Uint(6))
    );

    // 2. Int64
    let ki = b("ds-int");
    let si = shard_for_key(&ki).as_u16();
    assert_eq!(
        rpc_v2(
            &mut client,
            &data_req(
                10,
                si,
                None,
                DataCommand::IncrBy {
                    key: ki.clone(),
                    delta: 10
                }
            ),
            limits_v2()
        )
        .await
        .payload,
        ResponsePayloadV2::Data(DataResponse::Int(10))
    );
    assert_eq!(
        rpc_v2(
            &mut client,
            &data_req(11, si, None, DataCommand::Decr { key: ki.clone() }),
            limits_v2()
        )
        .await
        .payload,
        ResponsePayloadV2::Data(DataResponse::Int(9))
    );
    assert_eq!(
        rpc_v2(
            &mut client,
            &data_req(12, si, None, DataCommand::Type { key: ki }),
            limits_v2()
        )
        .await
        .payload,
        ResponsePayloadV2::Data(DataResponse::OptType(Some(ValueType::Int64)))
    );

    // 3. Hash
    let kh = b("ds-hash");
    let sh = shard_for_key(&kh).as_u16();
    assert_eq!(
        rpc_v2(
            &mut client,
            &data_req(
                20,
                sh,
                None,
                DataCommand::HSet {
                    key: kh.clone(),
                    entries: vec![(b("a"), b("1")), (b("b"), b("two"))],
                },
            ),
            limits_v2(),
        )
        .await
        .payload,
        ResponsePayloadV2::Data(DataResponse::Uint(2))
    );
    assert_eq!(
        rpc_v2(
            &mut client,
            &data_req(
                21,
                sh,
                None,
                DataCommand::HIncrBy {
                    key: kh.clone(),
                    field: b("a"),
                    delta: 5,
                },
            ),
            limits_v2(),
        )
        .await
        .payload,
        ResponsePayloadV2::Data(DataResponse::Int(6))
    );
    assert_eq!(
        rpc_v2(
            &mut client,
            &data_req(
                22,
                sh,
                None,
                DataCommand::HmGet {
                    key: kh,
                    fields: vec![b("a"), b("missing")],
                },
            ),
            limits_v2(),
        )
        .await
        .payload,
        ResponsePayloadV2::Data(DataResponse::OptBytesList(vec![Some(b("6")), None]))
    );

    // 4. List
    let kl = b("ds-list");
    let sl = shard_for_key(&kl).as_u16();
    assert_eq!(
        rpc_v2(
            &mut client,
            &data_req(
                30,
                sl,
                None,
                DataCommand::RPush {
                    key: kl.clone(),
                    values: vec![b("x"), b("y"), b("z")],
                },
            ),
            limits_v2(),
        )
        .await
        .payload,
        ResponsePayloadV2::Data(DataResponse::Uint(3))
    );
    assert_eq!(
        rpc_v2(
            &mut client,
            &data_req(
                31,
                sl,
                None,
                DataCommand::LPop {
                    key: kl.clone(),
                    count: 2
                }
            ),
            limits_v2(),
        )
        .await
        .payload,
        ResponsePayloadV2::Data(DataResponse::BytesList(vec![b("x"), b("y")]))
    );
    assert_eq!(
        rpc_v2(
            &mut client,
            &data_req(32, sl, None, DataCommand::LLen { key: kl }),
            limits_v2(),
        )
        .await
        .payload,
        ResponsePayloadV2::Data(DataResponse::Uint(1))
    );

    // 5. Set
    let ks = b("ds-set");
    let ss = shard_for_key(&ks).as_u16();
    assert_eq!(
        rpc_v2(
            &mut client,
            &data_req(
                40,
                ss,
                None,
                DataCommand::SAdd {
                    key: ks.clone(),
                    members: vec![b("m1"), b("m2"), b("m1")],
                },
            ),
            limits_v2(),
        )
        .await
        .payload,
        ResponsePayloadV2::Data(DataResponse::Uint(2))
    );
    assert_eq!(
        rpc_v2(
            &mut client,
            &data_req(41, ss, None, DataCommand::SCard { key: ks }),
            limits_v2(),
        )
        .await
        .payload,
        ResponsePayloadV2::Data(DataResponse::Uint(2))
    );

    // 6. ZSet
    let kz = b("ds-zset");
    let sz = shard_for_key(&kz).as_u16();
    let s10 = TotalF64::new(10.0).unwrap();
    let s20 = TotalF64::new(20.0).unwrap();
    assert_eq!(
        rpc_v2(
            &mut client,
            &data_req(
                50,
                sz,
                None,
                DataCommand::ZAdd {
                    key: kz.clone(),
                    options: ZAddOptions::default(),
                    items: vec![(s20, b("b")), (s10, b("a"))],
                },
            ),
            limits_v2(),
        )
        .await
        .payload,
        ResponsePayloadV2::Data(DataResponse::Uint(2))
    );
    assert_eq!(
        rpc_v2(
            &mut client,
            &data_req(
                51,
                sz,
                None,
                DataCommand::ZRangeByScore {
                    key: kz,
                    min: ScoreBound::Inclusive(s10),
                    max: ScoreBound::Inclusive(s20),
                    offset: 0,
                    count: None,
                },
            ),
            limits_v2(),
        )
        .await
        .payload,
        ResponsePayloadV2::Data(DataResponse::ScoredMembers(vec![
            (b("a"), s10),
            (b("b"), s20),
        ]))
    );

    drop(client);
    server.abort();
    store.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn local_shard_handler_v2_simclock_ttl_and_idempotency_dedup_over_tcp() {
    let clock = Arc::new(SimClock::new(1_000));
    let store = ShardStore::spawn_with_clock(16, clock.clone());
    let handler = Arc::new(ShardRequestHandler::local(store.clone()).with_clock(clock.clone()));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(serve_listener_v2_with_metrics(
        listener,
        handler,
        limits_v2(),
        runtime_limits(),
        Arc::new(DataPlaneV2Metrics::default()),
    ));

    let mut client = TcpStream::connect(addr).await.unwrap();
    client.set_nodelay(true).unwrap();

    let key_ttl = b("local-ttl-key");
    let shard_ttl = shard_for_key(&key_ttl).as_u16();
    let _ = rpc_v2(
        &mut client,
        &data_req(
            1,
            shard_ttl,
            None,
            DataCommand::Set {
                key: key_ttl.clone(),
                value: b("alive"),
                condition: SetCondition::Always,
                ttl: TtlSpec::RelativeMs(500),
                return_prev: false,
            },
        ),
        limits_v2(),
    )
    .await;

    clock.set_ms(1_300);
    let before = rpc_v2(
        &mut client,
        &data_req(
            2,
            shard_ttl,
            None,
            DataCommand::Get {
                key: key_ttl.clone(),
            },
        ),
        limits_v2(),
    )
    .await;
    assert_eq!(
        before.payload,
        ResponsePayloadV2::Data(DataResponse::OptBytes(Some(b("alive"))))
    );

    clock.set_ms(1_600);
    let after = rpc_v2(
        &mut client,
        &data_req(
            3,
            shard_ttl,
            None,
            DataCommand::Get {
                key: key_ttl.clone(),
            },
        ),
        limits_v2(),
    )
    .await;
    assert_eq!(
        after.payload,
        ResponsePayloadV2::Data(DataResponse::OptBytes(None))
    );
    let pttl = rpc_v2(
        &mut client,
        &data_req(4, shard_ttl, None, DataCommand::PTtl { key: key_ttl }),
        limits_v2(),
    )
    .await;
    assert_eq!(pttl.payload, ResponsePayloadV2::Data(DataResponse::Int(-2)));

    // IdempotencyToken dedup replay + conflict
    let key_cnt = b("local-dedup-cnt");
    let shard_cnt = shard_for_key(&key_cnt).as_u16();
    let tok = IdempotencyToken {
        client_id: 77,
        seq_no: 1,
    };
    let incr = DataCommand::Incr {
        key: key_cnt.clone(),
    };
    let first = rpc_v2(
        &mut client,
        &data_req(5, shard_cnt, Some(tok), incr.clone()),
        limits_v2(),
    )
    .await;
    assert_eq!(first.payload, ResponsePayloadV2::Data(DataResponse::Int(1)));

    let replay = rpc_v2(
        &mut client,
        &data_req(6, shard_cnt, Some(tok), incr),
        limits_v2(),
    )
    .await;
    assert_eq!(
        replay.payload,
        ResponsePayloadV2::Data(DataResponse::Int(1))
    );
    assert_eq!(
        store
            .metrics_v2_on_shard(shard_cnt)
            .await
            .unwrap()
            .dedup_hits,
        1
    );

    let conflict = rpc_v2(
        &mut client,
        &data_req(
            7,
            shard_cnt,
            Some(tok),
            DataCommand::IncrBy {
                key: key_cnt,
                delta: 5,
            },
        ),
        limits_v2(),
    )
    .await;
    assert_eq!(conflict.status, Status::DomainError);
    assert_eq!(
        conflict.payload,
        ResponsePayloadV2::DomainError(DataError::IdempotencyConflict)
    );

    drop(client);
    server.abort();
    store.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn local_shard_handler_v2_domain_errors_pre_routing_wrong_shard_and_committed_redirects() {
    let store = ShardStore::spawn(8);
    let mut catalog = PlacementCatalog::default();
    let cluster_id = *b"homekv-m9-local0";
    catalog
        .apply(CatalogCommand::Bootstrap {
            cluster_id,
            eligible_nodes: vec![
                EligibleNode {
                    node_id: 1,
                    raft_endpoint: "127.0.0.1:19001".into(),
                    failure_domain: "fd-1".into(),
                },
                EligibleNode {
                    node_id: 2,
                    raft_endpoint: "127.0.0.1:19002".into(),
                    failure_domain: "fd-2".into(),
                },
                EligibleNode {
                    node_id: 3,
                    raft_endpoint: "127.0.0.1:19003".into(),
                    failure_domain: "fd-3".into(),
                },
            ],
        })
        .unwrap();

    // Uninitialized catalog resolver: WrongShard MUST be checked BEFORE resolver!
    let uninit = Arc::new(RwLock::new(PlacementCatalog::default()));
    let uninit_handler = ShardRequestHandler::local(store.clone())
        .with_route_resolver(CommittedRouteResolver::new(1, uninit));
    let key = b("adapter-routing-key");
    let shard = shard_for_key(&key).as_u16();
    let wrong_shard = (shard + 1) % LOGICAL_SHARD_COUNT;

    let wrong = uninit_handler
        .handle_v2(data_req(
            1,
            wrong_shard,
            None,
            DataCommand::Get { key: key.clone() },
        ))
        .await;
    assert_eq!(wrong.status, Status::WrongShard);

    let unavail = uninit_handler
        .handle_v2(data_req(
            2,
            shard,
            None,
            DataCommand::Get { key: key.clone() },
        ))
        .await;
    assert_eq!(unavail.status, Status::ClosedOrUnavailable);

    // Non-voter with CommittedRouteResolver -> Redirect
    let shared = Arc::new(RwLock::new(catalog));
    let outsider = ShardRequestHandler::local(store.clone())
        .with_route_resolver(CommittedRouteResolver::new(99, shared.clone()));
    let redir = outsider
        .handle_v2(data_req(
            3,
            shard,
            None,
            DataCommand::Get { key: key.clone() },
        ))
        .await;
    assert_eq!(redir.status, Status::StaleRouteOrNotOwner);
    assert!(matches!(
        redir.payload,
        ResponsePayloadV2::Redirect(RouteRedirect {
            route_epoch: 1,
            leader_hint: Some(_),
            endpoint_hint: Some(_),
            ..
        })
    ));

    // Domain errors on local member
    let member = ShardRequestHandler::local(store.clone())
        .with_route_resolver(CommittedRouteResolver::new(1, shared));
    let _ = member
        .handle_v2(data_req(
            4,
            shard,
            None,
            DataCommand::Set {
                key: key.clone(),
                value: i64::MAX.to_string().into_bytes(),
                condition: SetCondition::Always,
                ttl: TtlSpec::Keep,
                return_prev: false,
            },
        ))
        .await;
    let overflow = member
        .handle_v2(data_req(
            5,
            shard,
            None,
            DataCommand::Incr { key: key.clone() },
        ))
        .await;
    assert_eq!(
        overflow,
        HandlerResponseV2::domain_error(DataError::IntegerOverflow)
    );

    let set_shard = shard_for_key(b"set-k".as_slice()).as_u16();
    let _ = member
        .handle_v2(data_req(
            6,
            set_shard,
            None,
            DataCommand::SAdd {
                key: b("set-k"),
                members: vec![b("a")],
            },
        ))
        .await;
    let wrong_type = member
        .handle_v2(data_req(
            7,
            set_shard,
            None,
            DataCommand::Incr { key: b("set-k") },
        ))
        .await;
    assert_eq!(
        wrong_type,
        HandlerResponseV2::domain_error(DataError::WrongType)
    );

    let bad_zadd = member
        .handle_v2(data_req(
            8,
            shard,
            None,
            DataCommand::ZAdd {
                key,
                options: ZAddOptions {
                    nx: true,
                    xx: true,
                    ..ZAddOptions::default()
                },
                items: vec![(TotalF64::new(1.0).unwrap(), b("m"))],
            },
        ))
        .await;
    assert_eq!(bad_zadd.status, Status::DomainError);
    assert!(matches!(
        bad_zadd.payload,
        ResponsePayloadV2::DomainError(DataError::InvalidArgument(_))
    ));

    store.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replicated_rf3_v2_tcp_linearizable_ops_domain_errors_and_read_token_rejection() {
    let key = b("rf3-basic-key");
    let shard = shard_for_key(&key).as_u16();
    let cluster = Rf3V2Cluster::start("rf3-basic", shard, [1_000; 3], 8, false, None).await;
    let leader = cluster.leader(None).await;
    let mut client = TcpStream::connect(&cluster.endpoints[&leader])
        .await
        .unwrap();
    client.set_nodelay(true).unwrap();

    // TopologyQuery on single-group handler -> ClosedOrUnavailable (or MalformedRequest if shard!=0)
    let bad_topo = cluster.handlers[&leader]
        .handle_v2(RequestV2 {
            request_id: 1,
            shard_id: 1,
            token: None,
            payload: RequestPayloadV2::TopologyQuery { min_epoch: None },
        })
        .await;
    assert_eq!(bad_topo.status, Status::MalformedRequest);

    let topo = rpc_v2(&mut client, &topo_req(2, None), limits_v2()).await;
    assert_eq!(topo.status, Status::ClosedOrUnavailable);

    // WrongShard before consensus
    let wrong_shard = (shard + 1) % LOGICAL_SHARD_COUNT;
    let wrong = rpc_v2(
        &mut client,
        &data_req(3, wrong_shard, None, DataCommand::Get { key: key.clone() }),
        limits_v2(),
    )
    .await;
    assert_eq!(wrong.status, Status::WrongShard);

    // Read-only with token -> MalformedRequest
    let read_tok = rpc_v2(
        &mut client,
        &data_req(
            4,
            shard,
            Some(IdempotencyToken {
                client_id: 1,
                seq_no: 1,
            }),
            DataCommand::Get { key: key.clone() },
        ),
        limits_v2(),
    )
    .await;
    assert_eq!(read_tok.status, Status::MalformedRequest);

    // Linearizable Set, Get, HSet, DomainError
    let set_resp = rpc_v2(
        &mut client,
        &data_req(
            5,
            shard,
            None,
            DataCommand::Set {
                key: key.clone(),
                value: b("rf3-val"),
                condition: SetCondition::IfAbsent,
                ttl: TtlSpec::Keep,
                return_prev: false,
            },
        ),
        limits_v2(),
    )
    .await;
    assert_eq!(
        set_resp.payload,
        ResponsePayloadV2::Data(DataResponse::Mutation(MutationResult {
            applied: true,
            version: 1,
            prev_value: None,
        }))
    );

    let get_resp = rpc_v2(
        &mut client,
        &data_req(6, shard, None, DataCommand::Get { key: key.clone() }),
        limits_v2(),
    )
    .await;
    assert_eq!(
        get_resp.payload,
        ResponsePayloadV2::Data(DataResponse::OptBytes(Some(b("rf3-val"))))
    );

    let dom_err = rpc_v2(
        &mut client,
        &data_req(7, shard, None, DataCommand::Incr { key }),
        limits_v2(),
    )
    .await;
    assert_eq!(dom_err.status, Status::DomainError);
    assert_eq!(
        dom_err.payload,
        ResponsePayloadV2::DomainError(DataError::WrongType)
    );

    let m = cluster.handlers[&leader].metrics();
    assert_eq!(m.domain_error_responses, 1);
    assert_eq!(m.successful_writes, 1);
    assert_eq!(m.successful_reads, 1);

    let srv_m = cluster.metrics[&leader].snapshot();
    assert_eq!(srv_m.v2_frames_accepted, 6);
    assert_eq!(srv_m.v2_topology_completed, 1);
    assert_eq!(srv_m.v2_data_completed, 5);
    assert_eq!(srv_m.domain_errors, 1);

    drop(client);
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replicated_rf3_v2_tcp_read_time_expiry_barrier_prevents_zombie_resurrection_on_failover() {
    let key = b("rf3-ttl-barrier");
    let shard = shard_for_key(&key).as_u16();
    // Leader starts ahead (10_000ms); lagging followers stay at 1_000ms!
    let mut cluster =
        Rf3V2Cluster::start("rf3-ttl", shard, [10_000, 1_000, 1_000], 8, true, None).await;
    let leader1 = cluster.leader(None).await;
    // Set leader1's clock to 10_000 and followers to 1_000 regardless of who won election.
    for id in 1..=3u64 {
        cluster.clocks[&id].set_ms(if id == leader1 { 10_000 } else { 1_000 });
    }

    let mut client1 = TcpStream::connect(&cluster.endpoints[&leader1])
        .await
        .unwrap();
    client1.set_nodelay(true).unwrap();
    let set_resp = rpc_v2(
        &mut client1,
        &data_req(
            1,
            shard,
            None,
            DataCommand::Set {
                key: key.clone(),
                value: b("ephemeral"),
                condition: SetCondition::Always,
                ttl: TtlSpec::RelativeMs(500),
                return_prev: false,
            },
        ),
        limits_v2(),
    )
    .await;
    assert_eq!(set_resp.status, Status::Ok);

    // Advance leader1 clock past expiry while followers remain at 1_000ms.
    cluster.clocks[&leader1].set_ms(10_600);
    let read_expired = rpc_v2(
        &mut client1,
        &data_req(2, shard, None, DataCommand::Get { key: key.clone() }),
        limits_v2(),
    )
    .await;
    assert_eq!(read_expired.status, Status::Ok);
    assert_eq!(
        read_expired.payload,
        ResponsePayloadV2::Data(DataResponse::OptBytes(None))
    );

    // Kill leader1 and elect a lagging-clock follower (still at 1_000ms).
    drop(client1);
    let dead = cluster.nodes.remove(&leader1).unwrap();
    dead.shutdown().await.unwrap();

    let leader2 = cluster.leader(Some(leader1)).await;
    assert_ne!(leader2, leader1);
    assert_eq!(cluster.clocks[&leader2].now_ms(), 1_000);

    let mut client2 = TcpStream::connect(&cluster.endpoints[&leader2])
        .await
        .unwrap();
    client2.set_nodelay(true).unwrap();
    let after_failover = rpc_v2(
        &mut client2,
        &data_req(3, shard, None, DataCommand::Inspect { key }),
        limits_v2(),
    )
    .await;
    assert_eq!(after_failover.status, Status::Ok);
    assert_eq!(
        after_failover.payload,
        ResponsePayloadV2::Data(DataResponse::Entry(None))
    );

    drop(client2);
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replicated_rf3_v2_tcp_idempotency_token_dedup_across_leader_failover() {
    let key = b("rf3-dedup-failover");
    let shard = shard_for_key(&key).as_u16();
    let mut cluster = Rf3V2Cluster::start("rf3-dedup", shard, [5_000; 3], 8, true, None).await;
    let leader1 = cluster.leader(None).await;

    let tok_incr = IdempotencyToken {
        client_id: 9001,
        seq_no: 1,
    };
    let tok_push = IdempotencyToken {
        client_id: 9001,
        seq_no: 2,
    };
    let list_key = key_for_shard(shard, "rf3-list-dedup");

    let incr_op = DataCommand::IncrBy {
        key: key.clone(),
        delta: 7,
    };
    let push_op = DataCommand::LPush {
        key: list_key.clone(),
        values: vec![b("only-once")],
    };

    let mut client1 = TcpStream::connect(&cluster.endpoints[&leader1])
        .await
        .unwrap();
    assert_eq!(
        rpc_v2(
            &mut client1,
            &data_req(1, shard, Some(tok_incr), incr_op.clone()),
            limits_v2()
        )
        .await
        .payload,
        ResponsePayloadV2::Data(DataResponse::Int(7))
    );
    assert_eq!(
        rpc_v2(
            &mut client1,
            &data_req(2, shard, Some(tok_push), push_op.clone()),
            limits_v2()
        )
        .await
        .payload,
        ResponsePayloadV2::Data(DataResponse::Uint(1))
    );
    drop(client1);

    // Crash leader1; fail over to leader2.
    cluster
        .nodes
        .remove(&leader1)
        .unwrap()
        .shutdown()
        .await
        .unwrap();
    let leader2 = cluster.leader(Some(leader1)).await;

    let mut client2 = TcpStream::connect(&cluster.endpoints[&leader2])
        .await
        .unwrap();
    // Retry identical token+payload against leader2 over TCP v2 -> dedup replay!
    let retry_incr = rpc_v2(
        &mut client2,
        &data_req(3, shard, Some(tok_incr), incr_op),
        limits_v2(),
    )
    .await;
    assert_eq!(
        retry_incr.payload,
        ResponsePayloadV2::Data(DataResponse::Int(7))
    );

    let retry_push = rpc_v2(
        &mut client2,
        &data_req(4, shard, Some(tok_push), push_op),
        limits_v2(),
    )
    .await;
    assert_eq!(
        retry_push.payload,
        ResponsePayloadV2::Data(DataResponse::Uint(1))
    );

    // Verify list really has length 1 and counter is 7 (no double execution!).
    assert_eq!(
        rpc_v2(
            &mut client2,
            &data_req(5, shard, None, DataCommand::GetInt { key }),
            limits_v2()
        )
        .await
        .payload,
        ResponsePayloadV2::Data(DataResponse::OptInt(Some(7)))
    );
    assert_eq!(
        rpc_v2(
            &mut client2,
            &data_req(6, shard, None, DataCommand::LLen { key: list_key }),
            limits_v2()
        )
        .await
        .payload,
        ResponsePayloadV2::Data(DataResponse::Uint(1))
    );
    assert!(
        cluster.state_machines[&leader2]
            .data_metrics()
            .await
            .dedup_hits
            >= 2
    );

    drop(client2);
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replicated_rf3_v2_tcp_detached_write_survives_socket_drop_and_enforces_backpressure() {
    let key = b("rf3-detach-key");
    let shard = shard_for_key(&key).as_u16();
    // max_inflight = 1 so a single slow detached write saturates admission!
    let cluster = Rf3V2Cluster::start("rf3-detach", shard, [1_000; 3], 1, false, None).await;
    let leader = cluster.leader(None).await;

    for peer in [1u64, 2, 3].into_iter().filter(|id| *id != leader) {
        cluster
            .links
            .set_rule(leader, peer, LinkRule::Delay(Duration::from_millis(120)));
    }

    let mut writer_sock = TcpStream::connect(&cluster.endpoints[&leader])
        .await
        .unwrap();
    writer_sock.set_nodelay(true).unwrap();
    send_v2_frame(
        &mut writer_sock,
        &data_req(
            1,
            shard,
            None,
            DataCommand::Set {
                key: key.clone(),
                value: b("survived-drop"),
                condition: SetCondition::Always,
                ttl: TtlSpec::Keep,
                return_prev: false,
            },
        ),
        limits_v2(),
    )
    .await;

    // Wait until the handler has admitted the write (admission_current == 1), then drop client socket!
    wait_for(
        || async { (cluster.handlers[&leader].metrics().admission_current == 1).then_some(()) },
        Duration::from_secs(2),
        "admission slot acquired",
    )
    .await;
    drop(writer_sock);

    // While the detached write is still replicating, another TCP client sees Overloaded!
    let overloaded = one_shot_v2(
        &cluster.endpoints[&leader],
        &data_req(2, shard, None, DataCommand::Get { key: key.clone() }),
    )
    .await;
    assert_eq!(overloaded.status, Status::Overloaded);

    for peer in [1u64, 2, 3].into_iter().filter(|id| *id != leader) {
        cluster.links.heal(leader, peer);
    }

    // Detached write completes and releases admission slot.
    wait_for(
        || async { (cluster.handlers[&leader].metrics().admission_current == 0).then_some(()) },
        Duration::from_secs(5),
        "detached write completion",
    )
    .await;

    let read = one_shot_v2(
        &cluster.endpoints[&leader],
        &data_req(3, shard, None, DataCommand::Get { key }),
    )
    .await;
    assert_eq!(read.status, Status::Ok);
    assert_eq!(
        read.payload,
        ResponsePayloadV2::Data(DataResponse::OptBytes(Some(b("survived-drop"))))
    );
    assert!(cluster.handlers[&leader].metrics().overload_responses >= 1);

    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replicated_rf3_v2_tcp_follower_returns_not_leader_empty_or_redirect_when_configured() {
    let key = b("rf3-not-leader");
    let shard = shard_for_key(&key).as_u16();

    // Without redirect metadata -> Empty
    let c_empty = Rf3V2Cluster::start("rf3-nl-empty", shard, [1_000; 3], 4, false, None).await;
    let leader_e = c_empty.leader(None).await;
    let follower_e = [1u64, 2, 3].into_iter().find(|id| *id != leader_e).unwrap();
    let resp_empty = one_shot_v2(
        &c_empty.endpoints[&follower_e],
        &data_req(1, shard, None, DataCommand::Get { key: key.clone() }),
    )
    .await;
    assert_eq!(resp_empty.status, Status::StaleRouteOrNotOwner);
    assert_eq!(resp_empty.payload, ResponsePayloadV2::Empty);
    c_empty.stop().await;

    // With redirect metadata -> RouteRedirect pointing to leader's endpoint
    let c_redir = Rf3V2Cluster::start("rf3-nl-redir", shard, [1_000; 3], 4, true, None).await;
    let leader_r = c_redir.leader(None).await;
    let follower_r = [1u64, 2, 3].into_iter().find(|id| *id != leader_r).unwrap();
    let resp_redir = one_shot_v2(
        &c_redir.endpoints[&follower_r],
        &data_req(
            2,
            shard,
            None,
            DataCommand::Set {
                key: key.clone(),
                value: b("ok"),
                condition: SetCondition::Always,
                ttl: TtlSpec::Keep,
                return_prev: false,
            },
        ),
    )
    .await;
    assert_eq!(resp_redir.status, Status::StaleRouteOrNotOwner);
    let redirect = match resp_redir.payload {
        ResponsePayloadV2::Redirect(r) => r,
        other => panic!("expected Redirect, got {other:?}"),
    };
    assert_eq!(redirect.leader_hint, Some(leader_r));
    assert_eq!(
        redirect.endpoint_hint.as_deref(),
        Some(c_redir.endpoints[&leader_r].as_str())
    );

    // Follow hint directly to leader endpoint -> Ok!
    let followed = one_shot_v2(
        redirect.endpoint_hint.as_deref().unwrap(),
        &data_req(
            3,
            shard,
            None,
            DataCommand::Set {
                key,
                value: b("ok"),
                condition: SetCondition::Always,
                ttl: TtlSpec::Keep,
                return_prev: false,
            },
        ),
    )
    .await;
    assert_eq!(followed.status, Status::Ok);
    c_redir.stop().await;
}

struct PlacementV2Harness {
    _root: TempDir,
    node: PlacementNode,
    endpoints: BTreeMap<RaftNodeId, String>,
    servers: BTreeMap<RaftNodeId, DataPlaneV2ServerHandle>,
}

impl PlacementV2Harness {
    async fn start(
        tag: &str,
        shards: Vec<u16>,
        drive_interval: Duration,
        clock: Arc<dyn Clock>,
    ) -> Self {
        let root = TempDir::new(tag);
        let node = PlacementNode::start(PlacementNodeConfig {
            node_ids: vec![1, 2, 3, 4],
            catalog_voters: [1, 2, 3],
            data_dir: root.0.clone(),
            cluster_id: *b"homekv-m9-place0",
            shards,
            drive_interval,
            reconcile_interval: Duration::from_secs(2),
            election_min_ms: 150,
            election_max_ms: 300,
            ..PlacementNodeConfig::default()
        })
        .await
        .unwrap();

        let mut listeners = BTreeMap::new();
        let mut endpoints = BTreeMap::new();
        for id in 1..=4u64 {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            endpoints.insert(id, listener.local_addr().unwrap().to_string());
            listeners.insert(id, listener);
        }

        let mut servers = BTreeMap::new();
        for id in 1..=4u64 {
            let handle = node
                .serve_data_plane_v2_listener(
                    id,
                    listeners.remove(&id).unwrap(),
                    endpoints.clone(),
                    limits_v2(),
                    runtime_limits(),
                    16,
                    clock.clone(),
                )
                .unwrap();
            servers.insert(id, handle);
        }

        Self {
            _root: root,
            node,
            endpoints,
            servers,
        }
    }

    async fn wait_shard_leader(&self, shard_id: u16) -> RaftNodeId {
        wait_for(
            || async {
                let id = self.node.group_leader(shard_id)?;
                let raft = self.node.group_raft(shard_id, id)?;
                raft.ensure_linearizable().await.ok().map(|_| id)
            },
            Duration::from_secs(15),
            "placement shard leader",
        )
        .await
    }

    async fn stop(self) {
        for (_, server) in self.servers {
            server.shutdown().await;
        }
        self.node.shutdown();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn placement_node_v2_tcp_topology_query_serves_committed_nodes_endpoints_and_leader_hints() {
    let harness = PlacementV2Harness::start(
        "place-topo",
        vec![0, 7],
        Duration::from_millis(500),
        Arc::new(SystemClock),
    )
    .await;
    let leader0 = harness.wait_shard_leader(0).await;
    let leader7 = harness.wait_shard_leader(7).await;

    let resp = one_shot_v2(&harness.endpoints[&1], &topo_req(1, None)).await;
    assert_eq!(resp.status, Status::Ok);
    let snap = match resp.payload {
        ResponsePayloadV2::Topology(s) => s,
        other => panic!("expected TopologySnapshot, got {other:?}"),
    };
    assert_eq!(snap.cluster_id, *b"homekv-m9-place0");
    assert_eq!(snap.placement_epoch, 1);
    assert_eq!(snap.nodes.len(), 4);
    for node_info in &snap.nodes {
        assert_eq!(
            node_info.data_endpoint,
            harness.endpoints[&node_info.node_id]
        );
    }
    let shard0 = snap.shards.iter().find(|s| s.shard_id == 0).unwrap();
    let shard7 = snap.shards.iter().find(|s| s.shard_id == 7).unwrap();
    assert_eq!(shard0.leader_hint, Some(leader0));
    assert_eq!(shard7.leader_hint, Some(leader7));

    // Uninitialized catalog handler fails closed on TopologyQuery and Data.
    let uninit = PlacementNodeDataPlaneHandler::from_shared_catalog(
        1,
        Arc::new(RwLock::new(PlacementCatalog::default())),
        BTreeMap::new(),
        BTreeMap::new(),
        harness.endpoints.clone(),
        harness.node.route_redirect_metrics(),
    );
    assert_eq!(
        uninit.handle_v2(topo_req(2, None)).await.status,
        Status::ClosedOrUnavailable
    );
    assert_eq!(
        uninit
            .handle_v2(RequestV2 {
                request_id: 3,
                shard_id: 1,
                token: None,
                payload: RequestPayloadV2::TopologyQuery { min_epoch: None },
            })
            .await
            .status,
        Status::MalformedRequest
    );

    harness.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn placement_node_v2_tcp_topology_never_exposes_pending_movement_targets_as_voters() {
    // Slow drive interval so pending_movement stays visible in Intent phase long enough to query.
    let harness = PlacementV2Harness::start(
        "place-pending",
        vec![7],
        Duration::from_secs(30),
        Arc::new(SystemClock),
    )
    .await;
    let _ = harness.wait_shard_leader(7).await;

    let state = harness.node.committed_state().await.unwrap();
    let source_voters = state.placements[&7].voters;
    let incoming = [1u64, 2, 3, 4]
        .into_iter()
        .find(|id| !source_voters.contains(id))
        .unwrap();
    let mut target_voters = source_voters;
    target_voters[2] = incoming;
    target_voters.sort_unstable();

    let resp = harness
        .node
        .catalog()
        .submit(CatalogCommand::BeginMovement {
            expected_epoch: state.placement_epoch,
            operation_id: *b"m9-pending-op-01",
            shard_id: 7,
            target_voters,
        })
        .await
        .unwrap();
    assert!(matches!(resp, CatalogResponse::MovementAccepted { .. }));

    // TopologyQuery MUST return source_voters only, never uncommitted target_voters!
    let topo = one_shot_v2(&harness.endpoints[&1], &topo_req(10, None)).await;
    assert_eq!(topo.status, Status::Ok);
    let snap = match topo.payload {
        ResponsePayloadV2::Topology(s) => s,
        other => panic!("expected TopologySnapshot, got {other:?}"),
    };
    let s7 = snap.shards.iter().find(|s| s.shard_id == 7).unwrap();
    assert_eq!(s7.voters, source_voters);
    assert_ne!(s7.voters, target_voters);

    // Incoming pending voter STILL must not serve and must redirect!
    let k7 = key_for_shard(7, "pending-mv");
    let non_voter = one_shot_v2(
        &harness.endpoints[&incoming],
        &data_req(11, 7, None, DataCommand::Get { key: k7 }),
    )
    .await;
    assert_eq!(non_voter.status, Status::StaleRouteOrNotOwner);
    assert!(matches!(non_voter.payload, ResponsePayloadV2::Redirect(_)));

    harness.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn placement_node_v2_tcp_wrong_shard_checked_before_catalog_or_voter_lookup() {
    let harness = PlacementV2Harness::start(
        "place-wrong-shard",
        vec![7],
        Duration::from_secs(5),
        Arc::new(SystemClock),
    )
    .await;
    let state = harness.node.committed_state().await.unwrap();
    let voters = state.placements[&7].voters;
    let standby = [1u64, 2, 3, 4]
        .into_iter()
        .find(|id| !voters.contains(id))
        .unwrap();

    // Key belongs to shard 7, but client claims shard 0 against standby node -> MUST return WrongShard,
    // NOT NotCommittedVoter redirect, and MUST NOT increment redirect_metrics!
    let k7 = key_for_shard(7, "wrong-shard-first");
    let resp = one_shot_v2(
        &harness.endpoints[&standby],
        &data_req(1, 0, None, DataCommand::Get { key: k7.clone() }),
    )
    .await;
    assert_eq!(resp.status, Status::WrongShard);
    assert_eq!(resp.payload, ResponsePayloadV2::Empty);
    assert_eq!(harness.node.route_redirect_metrics().total(), 0);

    // Also on uninitialized catalog handler: WrongShard precedes ClosedOrUnavailable.
    let uninit = PlacementNodeDataPlaneHandler::from_shared_catalog(
        1,
        Arc::new(RwLock::new(PlacementCatalog::default())),
        BTreeMap::new(),
        BTreeMap::new(),
        harness.endpoints.clone(),
        harness.node.route_redirect_metrics(),
    );
    let r2 = uninit
        .handle_v2(data_req(2, 0, None, DataCommand::Get { key: k7 }))
        .await;
    assert_eq!(r2.status, Status::WrongShard);
    assert_eq!(harness.node.route_redirect_metrics().total(), 0);

    harness.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn placement_node_v2_tcp_non_voter_redirects_and_updates_redirect_metrics() {
    let harness = PlacementV2Harness::start(
        "place-non-voter",
        vec![7],
        Duration::from_secs(5),
        Arc::new(SystemClock),
    )
    .await;
    let _ = harness.wait_shard_leader(7).await;
    let state = harness.node.committed_state().await.unwrap();
    let placement = &state.placements[&7];
    let standby = [1u64, 2, 3, 4]
        .into_iter()
        .find(|id| !placement.voters.contains(id))
        .unwrap();

    let key = key_for_shard(7, "non-voter-redir");
    let set_resp = one_shot_v2(
        &harness.endpoints[&standby],
        &data_req(
            1,
            7,
            None,
            DataCommand::Set {
                key: key.clone(),
                value: b("rejected"),
                condition: SetCondition::Always,
                ttl: TtlSpec::Keep,
                return_prev: false,
            },
        ),
    )
    .await;
    assert_eq!(set_resp.status, Status::StaleRouteOrNotOwner);
    assert_eq!(
        set_resp.payload,
        ResponsePayloadV2::Redirect(RouteRedirect {
            format_version: 1,
            route_epoch: state.placement_epoch,
            leader_hint: Some(placement.desired_leader),
            endpoint_hint: Some(harness.endpoints[&placement.desired_leader].clone()),
        })
    );

    let get_resp = one_shot_v2(
        &harness.endpoints[&standby],
        &data_req(2, 7, None, DataCommand::Get { key: key.clone() }),
    )
    .await;
    assert_eq!(get_resp.status, Status::StaleRouteOrNotOwner);

    assert_eq!(
        harness
            .node
            .group_state_machine(7, standby)
            .unwrap()
            .get(&key)
            .await,
        None
    );
    let rmetrics = harness.node.route_redirect_metrics().snapshot();
    assert_eq!(rmetrics[&RedirectCause::NotCommittedVoter], 2);

    let totals = wait_for(
        || async {
            let totals = harness.servers[&standby].totals();
            (totals.in_flight_requests == 0 && totals.active_connections == 0).then_some(totals)
        },
        Duration::from_secs(5),
        "listener to drain",
    )
    .await;
    assert_eq!(totals.requests_total, 2);
    assert_eq!(totals.v1_frames_total, 0);
    assert_eq!(totals.v2_frames_total, 2);
    assert_eq!(totals.redirects_sent_total, 2);
    assert_eq!(totals.not_leader_redirects_total, 0);
    assert_eq!(totals.domain_errors_total, 0);
    assert_eq!(totals.topology_queries_total, 0);

    harness.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn placement_node_v2_tcp_committed_follower_redirects_to_actual_raft_leader_endpoint() {
    let harness = PlacementV2Harness::start(
        "place-follower-redir",
        vec![7],
        Duration::from_secs(5),
        Arc::new(SystemClock),
    )
    .await;
    let leader = harness.wait_shard_leader(7).await;
    let state = harness.node.committed_state().await.unwrap();
    let placement = &state.placements[&7];
    let follower_voter = placement
        .voters
        .into_iter()
        .find(|id| *id != leader)
        .unwrap();

    let key = key_for_shard(7, "follower-redir");
    let redir_resp = one_shot_v2(
        &harness.endpoints[&follower_voter],
        &data_req(
            1,
            7,
            None,
            DataCommand::Set {
                key: key.clone(),
                value: b("landed-on-leader"),
                condition: SetCondition::Always,
                ttl: TtlSpec::Keep,
                return_prev: false,
            },
        ),
    )
    .await;
    assert_eq!(redir_resp.status, Status::StaleRouteOrNotOwner);
    let redirect = match redir_resp.payload {
        ResponsePayloadV2::Redirect(r) => r,
        other => panic!("expected Redirect, got {other:?}"),
    };
    assert_eq!(redirect.route_epoch, state.placement_epoch);
    assert_eq!(redirect.leader_hint, Some(leader));
    assert_eq!(
        redirect.endpoint_hint.as_deref(),
        Some(harness.endpoints[&leader].as_str())
    );

    // Following redirect.endpoint_hint succeeds!
    let target_ep = redirect.endpoint_hint.unwrap();
    let write_ok = one_shot_v2(
        &target_ep,
        &data_req(
            2,
            7,
            None,
            DataCommand::Set {
                key: key.clone(),
                value: b("landed-on-leader"),
                condition: SetCondition::Always,
                ttl: TtlSpec::Keep,
                return_prev: false,
            },
        ),
    )
    .await;
    assert_eq!(write_ok.status, Status::Ok);

    let read_ok = one_shot_v2(&target_ep, &data_req(3, 7, None, DataCommand::Get { key })).await;
    assert_eq!(
        read_ok.payload,
        ResponsePayloadV2::Data(DataResponse::OptBytes(Some(b("landed-on-leader"))))
    );
    assert_eq!(
        harness.servers[&follower_voter]
            .handler()
            .ingress_metrics()
            .not_leader_redirects,
        1
    );

    let totals = wait_for(
        || async {
            let totals = harness.servers[&follower_voter].totals();
            (totals.in_flight_requests == 0 && totals.active_connections == 0).then_some(totals)
        },
        Duration::from_secs(5),
        "listener to drain",
    )
    .await;
    assert_eq!(totals.requests_total, 1);
    assert_eq!(totals.v1_frames_total, 0);
    assert_eq!(totals.v2_frames_total, 1);
    assert_eq!(totals.redirects_sent_total, 1);
    assert_eq!(totals.not_leader_redirects_total, 1);
    assert_eq!(totals.domain_errors_total, 0);
    assert_eq!(totals.topology_queries_total, 0);

    harness.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn placement_node_v2_tcp_live_shard_movement_updates_topology_and_voter_routing() {
    let harness = PlacementV2Harness::start(
        "place-live-move",
        vec![7],
        Duration::from_millis(200),
        Arc::new(SystemClock),
    )
    .await;
    let initial_leader = harness.wait_shard_leader(7).await;
    let state0 = harness.node.committed_state().await.unwrap();
    let source_voters = state0.placements[&7].voters;
    let incoming = [1u64, 2, 3, 4]
        .into_iter()
        .find(|id| !source_voters.contains(id))
        .unwrap();
    let outgoing = source_voters[2];
    let mut target_voters = source_voters;
    target_voters[2] = incoming;
    target_voters.sort_unstable();

    let key = key_for_shard(7, "live-move-key");
    let cnt_key = key_for_shard(7, "live-move-cnt");
    let mut leader_sock = TcpStream::connect(&harness.endpoints[&initial_leader])
        .await
        .unwrap();
    leader_sock.set_nodelay(true).unwrap();

    assert_eq!(
        rpc_v2(
            &mut leader_sock,
            &data_req(
                1,
                7,
                None,
                DataCommand::Set {
                    key: key.clone(),
                    value: b("pre-move-data"),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Keep,
                    return_prev: false,
                },
            ),
            limits_v2(),
        )
        .await
        .status,
        Status::Ok
    );
    assert_eq!(
        rpc_v2(
            &mut leader_sock,
            &data_req(
                2,
                7,
                None,
                DataCommand::IncrBy {
                    key: cnt_key.clone(),
                    delta: 5
                }
            ),
            limits_v2(),
        )
        .await
        .payload,
        ResponsePayloadV2::Data(DataResponse::Int(5))
    );
    drop(leader_sock);

    // Begin movement swapping outgoing -> incoming.
    let begin_resp = harness
        .node
        .catalog()
        .submit(CatalogCommand::BeginMovement {
            expected_epoch: state0.placement_epoch,
            operation_id: *b"m9-live-move-001",
            shard_id: 7,
            target_voters,
        })
        .await
        .unwrap();
    assert!(matches!(
        begin_resp,
        CatalogResponse::MovementAccepted { .. }
    ));

    wait_for(
        || async {
            let st = harness.node.committed_state().await.ok()?;
            let p = st.placements.get(&7)?;
            (p.voters == target_voters && p.pending_movement.is_none()).then_some(())
        },
        Duration::from_secs(60),
        "live shard 7 movement convergence",
    )
    .await;

    let new_leader = harness.wait_shard_leader(7).await;
    assert!(target_voters.contains(&new_leader));

    // TopologyQuery reflects bumped epoch & target_voters.
    let topo = one_shot_v2(&harness.endpoints[&1], &topo_req(10, None)).await;
    let snap = match topo.payload {
        ResponsePayloadV2::Topology(s) => s,
        other => panic!("expected TopologySnapshot, got {other:?}"),
    };
    assert!(snap.placement_epoch > state0.placement_epoch);
    let s7 = snap.shards.iter().find(|s| s.shard_id == 7).unwrap();
    assert_eq!(s7.voters, target_voters);
    assert_eq!(s7.leader_hint, Some(new_leader));

    // Outgoing node is no longer a committed voter -> returns NotCommittedVoter redirect!
    let out_resp = one_shot_v2(
        &harness.endpoints[&outgoing],
        &data_req(11, 7, None, DataCommand::Get { key: key.clone() }),
    )
    .await;
    assert_eq!(out_resp.status, Status::StaleRouteOrNotOwner);
    let redir = match out_resp.payload {
        ResponsePayloadV2::Redirect(r) => r,
        other => panic!("expected Redirect from outgoing node, got {other:?}"),
    };
    assert_eq!(redir.route_epoch, snap.placement_epoch);
    assert!(target_voters.contains(&redir.leader_hint.unwrap()));

    // New leader serves pre-movement data + accepts new writes over TCP v2.
    let read_pre = one_shot_v2(
        &harness.endpoints[&new_leader],
        &data_req(12, 7, None, DataCommand::Get { key }),
    )
    .await;
    assert_eq!(
        read_pre.payload,
        ResponsePayloadV2::Data(DataResponse::OptBytes(Some(b("pre-move-data"))))
    );
    let incr_post = one_shot_v2(
        &harness.endpoints[&new_leader],
        &data_req(13, 7, None, DataCommand::Incr { key: cnt_key }),
    )
    .await;
    assert_eq!(
        incr_post.payload,
        ResponsePayloadV2::Data(DataResponse::Int(6))
    );

    harness.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn placement_node_v2_tcp_simclock_ttl_and_fixed_cardinality_metrics() {
    let sim_clock = Arc::new(SimClock::new(20_000));
    let harness = PlacementV2Harness::start(
        "place-ttl-metrics",
        vec![0, 7],
        Duration::from_secs(5),
        sim_clock.clone(),
    )
    .await;
    let leader0 = harness.wait_shard_leader(0).await;
    let leader7 = harness.wait_shard_leader(7).await;

    let mut sock0 = TcpStream::connect(&harness.endpoints[&leader0])
        .await
        .unwrap();
    let mut sock7 = TcpStream::connect(&harness.endpoints[&leader7])
        .await
        .unwrap();
    sock0.set_nodelay(true).unwrap();
    sock7.set_nodelay(true).unwrap();

    // Write TTL key on shard 7 and many distinct keys across shards 0 and 7.
    let ttl_key = key_for_shard(7, "place-ttl");
    assert_eq!(
        rpc_v2(
            &mut sock7,
            &data_req(
                1,
                7,
                None,
                DataCommand::Set {
                    key: ttl_key.clone(),
                    value: b("temp"),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::RelativeMs(500),
                    return_prev: false,
                },
            ),
            limits_v2(),
        )
        .await
        .status,
        Status::Ok
    );

    for i in 0..10u64 {
        let k0 = key_for_shard(0, &format!("churn0-{i}"));
        let k7 = key_for_shard(7, &format!("churn7-{i}"));
        assert_eq!(
            rpc_v2(
                &mut sock0,
                &data_req(
                    100 + i,
                    0,
                    None,
                    DataCommand::Set {
                        key: k0,
                        value: b("val"),
                        condition: SetCondition::Always,
                        ttl: TtlSpec::Keep,
                        return_prev: false,
                    },
                ),
                limits_v2(),
            )
            .await
            .status,
            Status::Ok
        );
        assert_eq!(
            rpc_v2(
                &mut sock7,
                &data_req(
                    200 + i,
                    7,
                    None,
                    DataCommand::Set {
                        key: k7,
                        value: b("val"),
                        condition: SetCondition::Always,
                        ttl: TtlSpec::Keep,
                        return_prev: false,
                    },
                ),
                limits_v2(),
            )
            .await
            .status,
            Status::Ok
        );
    }

    // Advance SimClock past TTL -> linearizable read-time expiry barrier expires ttl_key!
    sim_clock.set_ms(20_600);
    let expired = rpc_v2(
        &mut sock7,
        &data_req(300, 7, None, DataCommand::Get { key: ttl_key }),
        limits_v2(),
    )
    .await;
    assert_eq!(
        expired.payload,
        ResponsePayloadV2::Data(DataResponse::OptBytes(None))
    );

    drop(sock0);
    drop(sock7);
    wait_for(
        || async {
            (harness.servers[&leader0]
                .metrics()
                .snapshot()
                .active_connections
                == 0
                && harness.servers[&leader7]
                    .metrics()
                    .snapshot()
                    .active_connections
                    == 0)
                .then_some(())
        },
        Duration::from_secs(2),
        "connections closed",
    )
    .await;

    // Verify fixed-cardinality invariants on all server metric surfaces!
    for id in 1..=4u64 {
        let srv_snap = harness.servers[&id].metrics().snapshot();
        assert_eq!(
            srv_snap.series().len(),
            DataPlaneV2MetricsSnapshot::SERIES_COUNT
        );
        let ing_snap = harness.servers[&id].handler().ingress_metrics();
        assert_eq!(
            ing_snap.series().len(),
            PlacementIngressMetricsSnapshot::SERIES_COUNT
        );
    }
    let handler_snap: ReplicatedHandlerMetricsSnapshot = harness.servers[&leader7]
        .handler()
        .shard_handler(7)
        .unwrap()
        .metrics();
    assert_eq!(handler_snap.successful_writes, 11);
    assert_eq!(handler_snap.successful_reads, 1);

    let pmetrics = harness.node.metrics_snapshot().await.unwrap();
    assert_eq!(pmetrics.shards.len(), 2);

    harness.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn placement_node_v2_tcp_multiplexes_v1_and_v2_and_start_data_plane_v2() {
    let root = TempDir::new("place-start-v2");
    let node = PlacementNode::start(PlacementNodeConfig {
        node_ids: vec![1, 2, 3, 4],
        catalog_voters: [1, 2, 3],
        data_dir: root.0.clone(),
        cluster_id: *b"homekv-m9-start2",
        shards: vec![7],
        drive_interval: Duration::from_secs(5),
        reconcile_interval: Duration::from_secs(5),
        election_min_ms: 150,
        election_max_ms: 300,
        ..PlacementNodeConfig::default()
    })
    .await
    .unwrap();

    let leader = wait_for(
        || async {
            let id = node.group_leader(7)?;
            let raft = node.group_raft(7, id)?;
            raft.ensure_linearizable().await.ok().map(|_| id)
        },
        Duration::from_secs(15),
        "shard 7 leader",
    )
    .await;
    let state = node.committed_state().await.unwrap();
    let standby = [1u64, 2, 3, 4]
        .into_iter()
        .find(|id| !state.placements[&7].voters.contains(id))
        .unwrap();

    let leader_srv = node
        .start_data_plane_v2(
            leader,
            "127.0.0.1:0",
            BTreeMap::new(),
            limits_v2(),
            runtime_limits(),
            8,
            Arc::new(SystemClock),
        )
        .await
        .unwrap();
    let standby_srv = node
        .start_data_plane_v2(
            standby,
            "127.0.0.1:0",
            BTreeMap::from([(state.placements[&7].desired_leader, leader_srv.endpoint())]),
            limits_v2(),
            runtime_limits(),
            8,
            Arc::new(SystemClock),
        )
        .await
        .unwrap();

    // Multiplex v1 Set and v2 Get on the leader socket started via start_data_plane_v2.
    let key = key_for_shard(7, "place-v1-v2");
    let mut leader_sock = TcpStream::connect(leader_srv.local_addr()).await.unwrap();
    leader_sock.set_nodelay(true).unwrap();
    send_v1_frame(
        &mut leader_sock,
        &Request {
            request_id: 1,
            shard_id: 7,
            body: RequestBody::Set {
                key: key.clone(),
                value: b("from-v1").to_vec(),
            },
        },
        limits_v2().base,
    )
    .await;
    match read_any_response(&mut leader_sock, limits_v2()).await {
        AnyResponse::V1(r) => assert_eq!(r.status, Status::Ok),
        AnyResponse::V2(r) => panic!("expected v1 response, got {r:?}"),
    }

    let get_v2 = rpc_v2(
        &mut leader_sock,
        &data_req(2, 7, None, DataCommand::Get { key: key.clone() }),
        limits_v2(),
    )
    .await;
    assert_eq!(
        get_v2.payload,
        ResponsePayloadV2::Data(DataResponse::OptBytes(Some(b("from-v1"))))
    );

    // Standby returns v1 RouteRedirect for v1 request too.
    let mut standby_sock = TcpStream::connect(standby_srv.local_addr()).await.unwrap();
    send_v1_frame(
        &mut standby_sock,
        &Request {
            request_id: 3,
            shard_id: 7,
            body: RequestBody::Get { key },
        },
        limits_v2().base,
    )
    .await;
    match read_any_response(&mut standby_sock, limits_v2()).await {
        AnyResponse::V1(r) => {
            assert_eq!(r.status, Status::StaleRouteOrNotOwner);
            let redir = RouteRedirect::decode(&r.body).expect("v1 redirect body");
            assert_eq!(redir.route_epoch, state.placement_epoch);
        }
        AnyResponse::V2(r) => panic!("expected v1 response, got {r:?}"),
    }

    drop(leader_sock);
    drop(standby_sock);
    leader_srv.shutdown().await;
    standby_srv.shutdown().await;
    node.shutdown();
}
