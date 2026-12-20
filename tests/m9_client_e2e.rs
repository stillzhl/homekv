use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::future::Future;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use homekv::client::{
    ClientConfig, ClientError, HomeKvClient, HomeKvClientMetricsSnapshot, Json, KvDecode, KvEncode,
    RetryPolicy,
};
use homekv::data_model::{
    Clock, DataError, DataModelLimits, DataValue, DeleteCondition, IdempotencyToken, ScoreBound,
    SetCondition, SimClock, SystemClock, TotalF64, TtlSpec, ValueType, ZAddOptions,
};
use homekv::data_plane::{
    decode_prefix_versioned, decode_request_v2, decode_response_v2, CodecLimitsV2,
    RequestPayloadV2, ResponsePayloadV2, FRAME_PREFIX_LEN,
};
use homekv::data_plane_runtime::{
    serve_listener_v2_with_metrics, DataPlaneV2Metrics, DataPlaneV2MetricsSnapshot, RuntimeLimits,
};
use homekv::placement::{CatalogCommand, CatalogResponse};
use homekv::placement_node::{DataPlaneV2ServerHandle, PlacementNode, PlacementNodeConfig};
use homekv::raft::{
    HomeKvRaftConfig, HomeKvStateMachine, RaftNode, RaftNodeId,
    DEFAULT_SNAPSHOT_RECEIVE_LIMIT_BYTES,
};
use homekv::raft_data_plane::ReplicatedShardRequestHandler;
use homekv::raft_network::HomeKvRaftNetworkFactory;
use homekv::raft_storage::{HomeKvRaftLogStore, RaftWalConfig};
use homekv::raft_transport::{BootstrapNode, TestLinkController, ThreeNodeBootstrap};
use homekv::storage::{shard_for_key, LOGICAL_SHARD_COUNT};
use openraft::error::InitializeError;
use openraft::raft::Raft;
use openraft::{Config, ServerState, SnapshotPolicy};
use serde_derive::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use tokio::task::JoinHandle;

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
            "homekv-m9-e2e-{tag}-{}-{seq}-{nonce}",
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

fn str_key_for_shard(target: u16, prefix: &str) -> String {
    (0..1_000_000u32)
        .map(|i| format!("{prefix}-{i}"))
        .find(|key| shard_for_key(key.as_bytes()).as_u16() == target)
        .expect("find key for shard")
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
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

fn generous_retry_policy() -> RetryPolicy {
    RetryPolicy {
        max_attempts: 40,
        base_backoff_ms: 25,
        max_backoff_ms: 200,
        per_attempt_timeout_ms: 3_000,
        request_timeout_ms: 30_000,
    }
}

struct Rf3TcpCluster {
    _root: TempDir,
    links: TestLinkController,
    nodes: BTreeMap<RaftNodeId, Raft<HomeKvRaftConfig>>,
    state_machines: BTreeMap<RaftNodeId, HomeKvStateMachine>,
    clocks: BTreeMap<RaftNodeId, Arc<SimClock>>,
    endpoints: BTreeMap<RaftNodeId, String>,
    tasks: Vec<JoinHandle<()>>,
}

impl Rf3TcpCluster {
    async fn start(
        tag: &str,
        shard_id: u16,
        initial_clocks: [u64; 3],
        data_limits: DataModelLimits,
        proxy_endpoints_override: Option<BTreeMap<RaftNodeId, String>>,
    ) -> Self {
        let root = TempDir::new(tag);
        let port_base = 28_000 + ((PORT_SEQ.fetch_add(1, Ordering::Relaxed) % 200) * 10) as u16;
        let cluster_name = format!("homekv-m9-e2e-rf3-{tag}-{port_base}");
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
                    heartbeat_interval: 50,
                    election_timeout_min: 250,
                    election_timeout_max: 500,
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
                data_limits,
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

        let redirect_map = proxy_endpoints_override.unwrap_or_else(|| endpoints.clone());

        let mut tasks = Vec::new();
        for id in 1..=3u64 {
            let handler = ReplicatedShardRequestHandler::new_with_clock(
                nodes[&id].clone(),
                state_machines[&id].clone(),
                shard_id,
                64,
                clocks[&id].clone(),
            )
            .with_redirect_metadata(1, redirect_map.clone());
            let m = Arc::new(DataPlaneV2Metrics::default());
            let listener = listeners.remove(&id).unwrap();
            tasks.push(tokio::spawn(async move {
                let _ = serve_listener_v2_with_metrics(
                    listener,
                    Arc::new(handler),
                    CodecLimitsV2::default(),
                    RuntimeLimits::default(),
                    m,
                )
                .await;
            }));
        }

        Self {
            _root: root,
            links,
            nodes,
            state_machines,
            clocks,
            endpoints,
            tasks,
        }
    }

    async fn start_default(tag: &str, shard_id: u16) -> Self {
        Self::start(
            tag,
            shard_id,
            [10_000, 10_000, 10_000],
            DataModelLimits::default(),
            None,
        )
        .await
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
            Duration::from_secs(15),
            "authoritative RF=3 leader",
        )
        .await
    }

    fn isolate_node(&self, node_id: RaftNodeId) {
        for peer in 1..=3u64 {
            if peer != node_id {
                self.links.partition_bidirectional(node_id, peer);
            }
        }
    }

    fn heal_all(&self) {
        for a in 1..=3u64 {
            for b in (a + 1)..=3u64 {
                self.links.heal_bidirectional(a, b);
            }
        }
    }

    async fn wait_all_voters_digest_converged(&self) -> u64 {
        wait_for(
            || async {
                let mut applied = Vec::with_capacity(3);
                let mut digests = Vec::with_capacity(3);
                for id in 1..=3u64 {
                    let view = self.state_machines[&id].view_v2().await;
                    applied.push(view.last_applied);
                    digests.push(view.data.state_digest());
                }
                let all_applied_eq =
                    applied[0].is_some() && applied[0] == applied[1] && applied[1] == applied[2];
                let all_digests_eq = digests[0] == digests[1] && digests[1] == digests[2];
                (all_applied_eq && all_digests_eq).then_some(digests[0])
            },
            Duration::from_secs(15),
            "RF=3 3-voter state_digest convergence",
        )
        .await
    }

    async fn total_dedup_hits(&self) -> u64 {
        let mut total = 0u64;
        for sm in self.state_machines.values() {
            total = total.saturating_add(sm.data_metrics().await.dedup_hits);
        }
        total
    }

    fn all_endpoints(&self) -> Vec<String> {
        self.endpoints.values().cloned().collect()
    }

    async fn stop(self) {
        for t in self.tasks {
            t.abort();
        }
        for raft in self.nodes.into_values() {
            let _ = raft.shutdown().await;
        }
    }
}

struct PlacementTcpCluster {
    _root: TempDir,
    node: PlacementNode,
    endpoints: BTreeMap<RaftNodeId, String>,
    servers: BTreeMap<RaftNodeId, DataPlaneV2ServerHandle>,
}

impl PlacementTcpCluster {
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
            cluster_id: *b"homekv-m9-t4-e2e",
            shards: shards.clone(),
            drive_interval,
            reconcile_interval: Duration::from_secs(5),
            heartbeat_ms: 50,
            election_min_ms: 250,
            election_max_ms: 500,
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
                    CodecLimitsV2::default(),
                    RuntimeLimits::default(),
                    64,
                    clock.clone(),
                )
                .unwrap();
            servers.insert(id, handle);
        }

        let cluster = Self {
            _root: root,
            node,
            endpoints,
            servers,
        };
        for shard in shards {
            let _ = cluster.wait_shard_leader(shard).await;
        }
        cluster
    }

    async fn wait_shard_leader(&self, shard_id: u16) -> RaftNodeId {
        wait_for(
            || async {
                let state = self.node.committed_state().await.ok()?;
                let voters = state.placements.get(&shard_id)?.voters;
                let id = self.node.group_leader(shard_id)?;
                if !voters.contains(&id) {
                    return None;
                }
                let raft = self.node.group_raft(shard_id, id)?;
                raft.ensure_linearizable().await.ok().map(|_| id)
            },
            Duration::from_secs(15),
            "placement shard leader",
        )
        .await
    }

    async fn wait_voters_digest_converged(&self, shard_id: u16, voters: [RaftNodeId; 3]) -> u64 {
        wait_for(
            || async {
                let mut applied = Vec::with_capacity(3);
                let mut digests = Vec::with_capacity(3);
                for id in voters {
                    let sm = self.node.group_state_machine(shard_id, id)?;
                    let view = sm.view_v2().await;
                    applied.push(view.last_applied);
                    digests.push(view.data.state_digest());
                }
                let all_applied_eq =
                    applied[0].is_some() && applied[0] == applied[1] && applied[1] == applied[2];
                let all_digests_eq = digests[0] == digests[1] && digests[1] == digests[2];
                (all_applied_eq && all_digests_eq).then_some(digests[0])
            },
            Duration::from_secs(20),
            "placement 3-voter state_digest convergence",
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

struct ProxyLinkControl {
    closed: AtomicBool,
    notify: Notify,
}

impl ProxyLinkControl {
    fn new() -> Self {
        Self {
            closed: AtomicBool::new(false),
            notify: Notify::new(),
        }
    }

    fn close(&self) {
        if !self.closed.swap(true, Ordering::SeqCst) {
            self.notify.notify_waiters();
        }
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    async fn wait_closed(&self) {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.is_closed() {
                return;
            }
            notified.await;
        }
    }
}

async fn read_exact_or_eof<R: AsyncRead + Unpin>(
    reader: &mut R,
    buf: &mut [u8],
) -> std::io::Result<bool> {
    if buf.is_empty() {
        return Ok(true);
    }
    let first = reader.read(&mut buf[..1]).await?;
    if first == 0 {
        return Ok(false);
    }
    reader.read_exact(&mut buf[1..]).await?;
    Ok(true)
}

#[derive(Clone, Copy)]
struct DropFailoverAction {
    isolate_node: RaftNodeId,
}

/// Real TCP loopback proxy on `127.0.0.1` that forwards v2 frames to an upstream
/// node listener, drops committed response frames *after* upstream execution when
/// armed, and optionally isolates the old leader in `TestLinkController` right
/// upon drop to simulate mid-flight leader crash / step-down failover.
struct TcpDropAfterCommitProxy {
    drop_next_data_responses: Arc<AtomicUsize>,
    reject_connections: Arc<AtomicBool>,
    failover_action: Arc<Mutex<Option<DropFailoverAction>>>,
    active_links: Arc<Mutex<Vec<Arc<ProxyLinkControl>>>>,
    accept_task: JoinHandle<()>,
    child_tasks: Arc<Mutex<Vec<JoinHandle<()>>>>,
}

impl TcpDropAfterCommitProxy {
    async fn start_from_listener(
        listener: TcpListener,
        upstream_addr: String,
        links: TestLinkController,
    ) -> Self {
        let drop_next_data_responses = Arc::new(AtomicUsize::new(0));
        let reject_connections = Arc::new(AtomicBool::new(false));
        let failover_action: Arc<Mutex<Option<DropFailoverAction>>> = Arc::new(Mutex::new(None));
        let active_links: Arc<Mutex<Vec<Arc<ProxyLinkControl>>>> = Arc::new(Mutex::new(Vec::new()));
        let child_tasks = Arc::new(Mutex::new(Vec::new()));

        let drop_flag = drop_next_data_responses.clone();
        let reject_flag = reject_connections.clone();
        let failover_ref = failover_action.clone();
        let active_ref = active_links.clone();
        let child_tasks_ref = child_tasks.clone();

        let accept_task = tokio::spawn(async move {
            let limits = CodecLimitsV2::default();
            while let Ok((client_stream, _)) = listener.accept().await {
                if reject_flag.load(Ordering::Acquire) {
                    drop(client_stream);
                    continue;
                }
                let _ = client_stream.set_nodelay(true);
                let Ok(upstream_stream) = TcpStream::connect(&upstream_addr).await else {
                    continue;
                };
                let _ = upstream_stream.set_nodelay(true);

                let (mut c_read, mut c_write) = client_stream.into_split();
                let (mut u_read, mut u_write) = upstream_stream.into_split();
                let ctrl = Arc::new(ProxyLinkControl::new());
                {
                    let mut guard = active_ref.lock().unwrap_or_else(|e| e.into_inner());
                    guard.retain(|l| !l.is_closed());
                    guard.push(ctrl.clone());
                }
                let inflight_data = Arc::new(Mutex::new(BTreeMap::<u64, bool>::new()));

                let ctrl_req = ctrl.clone();
                let inflight_req = inflight_data.clone();
                let req_task = tokio::spawn(async move {
                    loop {
                        let mut prefix = [0u8; FRAME_PREFIX_LEN];
                        let got = tokio::select! {
                            biased;
                            _ = ctrl_req.wait_closed() => break,
                            res = read_exact_or_eof(&mut c_read, &mut prefix) => match res {
                                Ok(true) => true,
                                _ => break,
                            }
                        };
                        let _ = got;
                        let Ok(decoded) = decode_prefix_versioned(&prefix, limits.base) else {
                            break;
                        };
                        let Some(total) =
                            FRAME_PREFIX_LEN.checked_add(decoded.payload_len as usize)
                        else {
                            break;
                        };
                        let mut frame = Vec::with_capacity(total);
                        frame.extend_from_slice(&prefix);
                        frame.resize(total, 0);
                        let body_ok = tokio::select! {
                            biased;
                            _ = ctrl_req.wait_closed() => break,
                            res = c_read.read_exact(&mut frame[FRAME_PREFIX_LEN..]) => res.is_ok(),
                        };
                        if !body_ok {
                            break;
                        }
                        if let Ok(req) = decode_request_v2(&frame, limits) {
                            let is_data = matches!(req.payload, RequestPayloadV2::Data(_));
                            inflight_req
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .insert(req.request_id, is_data);
                        }
                        if u_write.write_all(&frame).await.is_err() {
                            break;
                        }
                        if u_write.flush().await.is_err() {
                            break;
                        }
                    }
                    ctrl_req.close();
                    let _ = u_write.shutdown().await;
                });

                let ctrl_resp = ctrl;
                let inflight_resp = inflight_data;
                let drop_resp = drop_flag.clone();
                let reject_resp = reject_flag.clone();
                let failover_resp = failover_ref.clone();
                let links_resp = links.clone();
                let resp_task = tokio::spawn(async move {
                    loop {
                        let mut prefix = [0u8; FRAME_PREFIX_LEN];
                        let got = tokio::select! {
                            biased;
                            _ = ctrl_resp.wait_closed() => break,
                            res = read_exact_or_eof(&mut u_read, &mut prefix) => match res {
                                Ok(true) => true,
                                _ => break,
                            }
                        };
                        let _ = got;
                        let Ok(decoded) = decode_prefix_versioned(&prefix, limits.base) else {
                            break;
                        };
                        let Some(total) =
                            FRAME_PREFIX_LEN.checked_add(decoded.payload_len as usize)
                        else {
                            break;
                        };
                        let mut frame = Vec::with_capacity(total);
                        frame.extend_from_slice(&prefix);
                        frame.resize(total, 0);
                        let body_ok = tokio::select! {
                            biased;
                            _ = ctrl_resp.wait_closed() => break,
                            res = u_read.read_exact(&mut frame[FRAME_PREFIX_LEN..]) => res.is_ok(),
                        };
                        if !body_ok {
                            break;
                        }
                        let is_data = match decode_response_v2(&frame, limits) {
                            Ok(resp) => {
                                let is_topo =
                                    matches!(resp.payload, ResponsePayloadV2::Topology(_));
                                inflight_resp
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .remove(&resp.request_id)
                                    .unwrap_or(!is_topo)
                            }
                            Err(_) => true,
                        };
                        if is_data
                            && drop_resp
                                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |v| {
                                    v.checked_sub(1)
                                })
                                .is_ok()
                        {
                            // Upstream RF=3 leader already committed & sent the complete response.
                            // Drop it, reset TCP link, and optionally isolate the old leader so the
                            // client's retry must fail over to the newly elected leader.
                            if let Some(action) = failover_resp
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .take()
                            {
                                reject_resp.store(true, Ordering::Release);
                                for peer in 1..=3u64 {
                                    if peer != action.isolate_node {
                                        links_resp
                                            .partition_bidirectional(action.isolate_node, peer);
                                    }
                                }
                            }
                            ctrl_resp.close();
                            let _ = c_write.shutdown().await;
                            break;
                        }
                        if c_write.write_all(&frame).await.is_err() {
                            break;
                        }
                        if c_write.flush().await.is_err() {
                            break;
                        }
                    }
                    ctrl_resp.close();
                    let _ = c_write.shutdown().await;
                });

                let mut guard = child_tasks_ref.lock().unwrap_or_else(|e| e.into_inner());
                guard.push(req_task);
                guard.push(resp_task);
            }
        });

        Self {
            drop_next_data_responses,
            reject_connections,
            failover_action,
            active_links,
            accept_task,
            child_tasks,
        }
    }

    fn arm_drop_after_commit(&self, count: usize) {
        self.drop_next_data_responses
            .fetch_add(count, Ordering::SeqCst);
    }

    fn arm_drop_and_isolate_leader(&self, leader_id: RaftNodeId) {
        *self
            .failover_action
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(DropFailoverAction {
            isolate_node: leader_id,
        });
        self.drop_next_data_responses.fetch_add(1, Ordering::SeqCst);
    }

    fn set_reject_connections(&self, reject: bool) {
        self.reject_connections.store(reject, Ordering::Release);
        if reject {
            let links = {
                let mut guard = self.active_links.lock().unwrap_or_else(|e| e.into_inner());
                std::mem::take(&mut *guard)
            };
            for link in links {
                link.close();
            }
        }
    }

    fn shutdown(self) {
        self.accept_task.abort();
        let guard = self.child_tasks.lock().unwrap_or_else(|e| e.into_inner());
        for t in guard.iter() {
            t.abort();
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
struct Profile {
    username: String,
    level: u32,
    tags: Vec<String>,
}

fn assert_fixed_client_metrics(
    snap: &HomeKvClientMetricsSnapshot,
    expected_names: &[&'static str],
) {
    let series = snap.series();
    assert_eq!(series.len(), HomeKvClientMetricsSnapshot::SERIES_COUNT);
    assert_eq!(HomeKvClientMetricsSnapshot::SERIES_COUNT, 17);
    let names: Vec<&'static str> = series.iter().map(|(k, _)| *k).collect();
    assert_eq!(names.as_slice(), expected_names);
    let name_set: BTreeSet<&str> = names.iter().copied().collect();
    assert_eq!(name_set.len(), 17);

    let json = serde_json::to_value(snap).unwrap();
    let obj = json.as_object().unwrap();
    assert_eq!(obj.len(), 17);
    let json_keys: BTreeSet<&str> = obj.keys().map(String::as_str).collect();
    assert_eq!(json_keys, name_set);
    for (k, v) in series {
        assert_eq!(obj.get(k).and_then(|x| x.as_u64()), Some(v));
    }
}

fn assert_fixed_server_metrics(snap: &DataPlaneV2MetricsSnapshot, expected_names: &[&'static str]) {
    let series = snap.series();
    assert_eq!(series.len(), DataPlaneV2MetricsSnapshot::SERIES_COUNT);
    assert_eq!(DataPlaneV2MetricsSnapshot::SERIES_COUNT, 24);
    let names: Vec<&'static str> = series.iter().map(|(k, _)| *k).collect();
    assert_eq!(names.as_slice(), expected_names);
    let name_set: BTreeSet<&str> = names.iter().copied().collect();
    assert_eq!(name_set.len(), 24);

    let json = serde_json::to_value(snap).unwrap();
    let obj = json.as_object().unwrap();
    assert_eq!(obj.len(), 24);
    let json_keys: BTreeSet<&str> = obj.keys().map(String::as_str).collect();
    assert_eq!(json_keys, name_set);
    for (k, v) in series {
        assert_eq!(obj.get(k).and_then(|x| x.as_u64()), Some(v));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_01_kv_encode_decode_round_trips_and_decode_failures() {
    let cluster = Rf3TcpCluster::start_default("codecs", 5).await;
    let _leader = cluster.leader(None).await;
    let client = HomeKvClient::connect(
        ClientConfig::new(cluster.all_endpoints()).with_retry_policy(generous_retry_policy()),
    )
    .await
    .unwrap();

    // 1. Direct unit checks for Json<T> helpers & ref encodings.
    let mut wrapped: Json<Profile> = Profile {
        username: "ada".into(),
        level: 7,
        tags: vec!["rust".into(), "raft".into()],
    }
    .into();
    assert_eq!(wrapped.username, "ada");
    wrapped.level = 8;
    let encoded_json = wrapped.try_encode().unwrap();
    let wrapped_ref: &Json<Profile> = &wrapped;
    assert_eq!(encoded_json, wrapped_ref.encode_kv());
    assert_eq!(
        Json::<Profile>::decode_kv(&encoded_json)
            .unwrap()
            .into_inner(),
        Profile {
            username: "ada".into(),
            level: 8,
            tags: vec!["rust".into(), "raft".into()],
        }
    );

    // 2. Round-trips over real RF=3 TCP for every built-in KvEncode / KvDecode type.
    let k_bytes = str_key_for_shard(5, "c-bytes");
    let raw = vec![0x00u8, 0xff, 0x80, 0x13, 0x37];
    client.set(&k_bytes, &raw).send().await.unwrap();
    assert_eq!(
        client.get::<Vec<u8>>(&k_bytes).await.unwrap(),
        Some(raw.clone())
    );
    assert_eq!(
        client.get_bytes(k_bytes.as_bytes()).await.unwrap(),
        Some(raw)
    );

    let k_str = str_key_for_shard(5, "c-str");
    let owned_str = "hello-homekv-🚀".to_string();
    client.set(k_str.as_str(), &owned_str).send().await.unwrap();
    assert_eq!(
        client.get::<String>(&k_str).await.unwrap(),
        Some(owned_str.clone())
    );
    client.set(&k_str, "borrowed-str").send().await.unwrap();
    assert_eq!(
        client.get::<String>(&k_str).await.unwrap(),
        Some("borrowed-str".to_string())
    );

    let k_arr = str_key_for_shard(5, "c-arr");
    let arr: [u8; 4] = [0xde, 0xad, 0xbe, 0xef];
    let arr_ref: &[u8; 4] = &arr;
    client.set(&k_arr, arr_ref).send().await.unwrap();
    assert_eq!(client.get::<[u8; 4]>(&k_arr).await.unwrap(), Some(arr));
    client.set(&k_arr, [1u8, 2, 3, 4]).send().await.unwrap();
    assert_eq!(
        client.get::<[u8; 4]>(&k_arr).await.unwrap(),
        Some([1u8, 2, 3, 4])
    );

    let k_i64 = str_key_for_shard(5, "c-i64");
    for v in [0i64, -42, 42, i64::MIN, i64::MAX] {
        let v_ref: &i64 = &v;
        client.set(&k_i64, v_ref).send().await.unwrap();
        assert_eq!(client.get::<i64>(&k_i64).await.unwrap(), Some(v));
    }

    let k_u64 = str_key_for_shard(5, "c-u64");
    for v in [0u64, 123_456, u64::MAX] {
        let v_ref: &u64 = &v;
        client.set(&k_u64, v_ref).send().await.unwrap();
        assert_eq!(client.get::<u64>(&k_u64).await.unwrap(), Some(v));
    }

    let k_i32 = str_key_for_shard(5, "c-i32");
    for v in [i32::MIN, -1, 0, 7, i32::MAX] {
        let v_ref: &i32 = &v;
        client.set(&k_i32, v_ref).send().await.unwrap();
        assert_eq!(client.get::<i32>(&k_i32).await.unwrap(), Some(v));
    }

    let k_u32 = str_key_for_shard(5, "c-u32");
    for v in [0u32, 99, u32::MAX] {
        let v_ref: &u32 = &v;
        client.set(&k_u32, v_ref).send().await.unwrap();
        assert_eq!(client.get::<u32>(&k_u32).await.unwrap(), Some(v));
    }

    let k_json = str_key_for_shard(5, "c-json");
    client.set(&k_json, wrapped_ref).send().await.unwrap();
    assert_eq!(
        client.get::<Json<Profile>>(&k_json).await.unwrap(),
        Some(wrapped.clone())
    );

    // 3. ClientError::Decode failure coverage (both direct and over TCP).
    let k_bad_utf8 = str_key_for_shard(5, "c-bad-utf8");
    client
        .set(&k_bad_utf8, vec![0xffu8, 0xfe, 0xfd])
        .send()
        .await
        .unwrap();
    assert!(matches!(
        client.get::<String>(&k_bad_utf8).await,
        Err(ClientError::Decode(_))
    ));
    assert!(matches!(
        client.get::<i64>(&k_bad_utf8).await,
        Err(ClientError::Decode(_))
    ));
    assert!(matches!(
        client.get::<[u8; 4]>(&k_bad_utf8).await,
        Err(ClientError::Decode(_))
    ));
    assert!(matches!(
        client.get::<Json<Profile>>(&k_bad_utf8).await,
        Err(ClientError::Decode(_))
    ));

    let k_bad_int = str_key_for_shard(5, "c-bad-int");
    for invalid in [
        "",
        " 42",
        "42 ",
        "\t42\n",
        "+42",
        "42abc",
        "9999999999999999999999999",
    ] {
        client.set(&k_bad_int, invalid).send().await.unwrap();
        assert!(
            matches!(
                client.get::<i64>(&k_bad_int).await,
                Err(ClientError::Decode(_))
            ),
            "expected i64 decode error for {invalid:?}"
        );
        assert!(
            matches!(
                client.get::<u64>(&k_bad_int).await,
                Err(ClientError::Decode(_))
            ),
            "expected u64 decode error for {invalid:?}"
        );
    }

    assert!(matches!(u64::decode_kv(b"-1"), Err(ClientError::Decode(_))));
    assert!(matches!(u32::decode_kv(b"-1"), Err(ClientError::Decode(_))));
    assert!(matches!(
        i32::decode_kv(b"2147483648"),
        Err(ClientError::Decode(_))
    ));
    assert!(matches!(
        u32::decode_kv(b"4294967296"),
        Err(ClientError::Decode(_))
    ));
    assert!(matches!(
        <[u8; 4]>::decode_kv(b"12345"),
        Err(ClientError::Decode(_))
    ));

    let k_bad_json = str_key_for_shard(5, "c-bad-json");
    client.set(&k_bad_json, "{not-json").send().await.unwrap();
    assert!(matches!(
        client.get::<Json<Profile>>(&k_bad_json).await,
        Err(ClientError::Decode(_))
    ));
    client
        .set(&k_bad_json, r#"{"username":"x"}"#)
        .send()
        .await
        .unwrap();
    assert!(matches!(
        client.get::<Json<Profile>>(&k_bad_json).await,
        Err(ClientError::Decode(_))
    ));

    cluster.wait_all_voters_digest_converged().await;
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_02_decimal_ascii_i64_counter_handle_interop() {
    let cluster = Rf3TcpCluster::start_default("counter-interop", 5).await;
    let _leader = cluster.leader(None).await;
    let client = HomeKvClient::connect(
        ClientConfig::new(cluster.all_endpoints()).with_retry_policy(generous_retry_policy()),
    )
    .await
    .unwrap();

    let key = str_key_for_shard(5, "cnt-promote");
    client.set(&key, 41i64).send().await.unwrap();
    assert_eq!(client.key_type(&key).await.unwrap(), Some(ValueType::Bytes));
    assert_eq!(client.get::<i64>(&key).await.unwrap(), Some(41));

    let counter = client.counter(&key);
    assert_eq!(counter.key(), key.as_bytes());
    assert_eq!(counter.incr().await.unwrap(), 42);
    assert_eq!(client.key_type(&key).await.unwrap(), Some(ValueType::Int64));
    assert_eq!(counter.decr_by(2).await.unwrap(), 40);
    assert_eq!(counter.get().await.unwrap(), Some(40));
    assert_eq!(counter.decr().await.unwrap(), 39);
    assert_eq!(counter.incr_by(11).await.unwrap(), 50);
    assert_eq!(counter.get().await.unwrap(), Some(50));

    let fresh_key = str_key_for_shard(5, "cnt-fresh");
    let fresh = client.counter(&fresh_key);
    assert_eq!(fresh.get().await.unwrap(), None);
    assert_eq!(fresh.incr().await.unwrap(), 1);
    assert_eq!(fresh.get().await.unwrap(), Some(1));

    cluster.wait_all_voters_digest_converged().await;
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_03_fluent_set_and_del_builder_cas_optimistic_concurrency() {
    let cluster = Rf3TcpCluster::start_default("cas-builders", 5).await;
    let _leader = cluster.leader(None).await;
    let client = HomeKvClient::connect(
        ClientConfig::new(cluster.all_endpoints()).with_retry_policy(generous_retry_policy()),
    )
    .await
    .unwrap();

    let key = str_key_for_shard(5, "cas-key");

    // XX on missing key -> rejected.
    let r = client.set(&key, "v0").xx().send().await.unwrap();
    assert!(!r.applied);
    assert_eq!(r.version, 0);

    // NX on missing key -> applied (v1).
    let r = client
        .set(&key, "v1")
        .nx()
        .return_prev()
        .send()
        .await
        .unwrap();
    assert!(r.applied);
    assert_eq!(r.version, 1);
    assert_eq!(r.prev_value, None);

    // NX on existing key -> rejected with prev_value returned.
    let r = client
        .set(&key, "v2")
        .nx()
        .return_prev()
        .send()
        .await
        .unwrap();
    assert!(!r.applied);
    assert_eq!(r.version, 1);
    assert_eq!(r.prev_value, Some(DataValue::Bytes(b"v1".to_vec())));

    // XX on existing key -> applied (v2).
    let r = client
        .set(&key, "v2")
        .xx()
        .return_prev()
        .send()
        .await
        .unwrap();
    assert!(r.applied);
    assert_eq!(r.version, 2);
    assert_eq!(r.prev_value, Some(DataValue::Bytes(b"v1".to_vec())));

    // if_version mismatch -> rejected; match -> applied (v3).
    let r = client
        .set(&key, "v3")
        .if_version(1)
        .return_prev()
        .send()
        .await
        .unwrap();
    assert!(!r.applied);
    assert_eq!(r.version, 2);
    assert_eq!(r.prev_value, Some(DataValue::Bytes(b"v2".to_vec())));

    let r = client
        .set(&key, "v3")
        .if_version(2)
        .return_prev()
        .send()
        .await
        .unwrap();
    assert!(r.applied);
    assert_eq!(r.version, 3);
    assert_eq!(r.prev_value, Some(DataValue::Bytes(b"v2".to_vec())));

    // if_value_eq mismatch -> rejected; match -> applied (v4).
    let r = client
        .set(&key, "v4")
        .if_value_eq("wrong")
        .send()
        .await
        .unwrap();
    assert!(!r.applied);
    let r = client
        .set(&key, "v4")
        .if_value_eq("v3")
        .return_prev()
        .send()
        .await
        .unwrap();
    assert!(r.applied);
    assert_eq!(r.version, 4);
    assert_eq!(r.prev_value, Some(DataValue::Bytes(b"v3".to_vec())));

    // Explicit SetCondition::IfVersion via .condition().
    let r = client
        .set(&key, "v5")
        .condition(SetCondition::IfVersion(4))
        .send()
        .await
        .unwrap();
    assert!(r.applied);
    assert_eq!(r.version, 5);

    // DelBuilder guards: mismatch -> rejected; match -> deleted with prev_value.
    let d = client
        .delete_if(&key)
        .if_version(4)
        .return_prev()
        .send()
        .await
        .unwrap();
    assert!(!d.applied);
    assert_eq!(d.version, 5);
    assert_eq!(d.prev_value, Some(DataValue::Bytes(b"v5".to_vec())));

    let d = client
        .delete_if(&key)
        .if_value_eq("not-v5")
        .send()
        .await
        .unwrap();
    assert!(!d.applied);

    let d = client
        .delete_if(&key)
        .if_value_eq("v5")
        .return_prev()
        .send()
        .await
        .unwrap();
    assert!(d.applied);
    assert_eq!(d.version, 0);
    assert_eq!(d.prev_value, Some(DataValue::Bytes(b"v5".to_vec())));
    assert!(!client.exists(&key).await.unwrap());

    // Re-create and test delete_if().if_version() and .condition().
    let created = client.set(&key, "temp").nx().send().await.unwrap();
    assert!(created.applied);
    let d = client
        .delete_if(&key)
        .if_version(created.version)
        .return_prev()
        .send()
        .await
        .unwrap();
    assert!(d.applied);
    assert_eq!(d.prev_value, Some(DataValue::Bytes(b"temp".to_vec())));

    let created2 = client.set(&key, "temp2").nx().send().await.unwrap();
    let d2 = client
        .delete_if(&key)
        .condition(DeleteCondition::IfVersion(created2.version))
        .send()
        .await
        .unwrap();
    assert!(d2.applied);

    // Optimistic concurrency CAS loop: 8 concurrent tasks * 5 increments = exact 40.
    let cas_loop_key = str_key_for_shard(5, "cas-occ-loop");
    client.set(&cas_loop_key, 0i64).nx().send().await.unwrap();

    let mut tasks = Vec::with_capacity(8);
    for _ in 0..8 {
        let c = client.clone();
        let k = cas_loop_key.clone();
        tasks.push(tokio::spawn(async move {
            for _ in 0..5 {
                loop {
                    let meta = c.get_with_meta(&k).await.unwrap().unwrap();
                    let cur = i64::decode_kv(&meta.value).unwrap();
                    let res = c
                        .set(&k, cur + 1)
                        .if_version(meta.version)
                        .send()
                        .await
                        .unwrap();
                    if res.applied {
                        break;
                    }
                }
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    assert_eq!(client.get::<i64>(&cas_loop_key).await.unwrap(), Some(40));

    cluster.wait_all_voters_digest_converged().await;
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_04_fluent_ttl_lifecycle_and_linearizable_expiry_barrier_across_failover() {
    let cluster = Rf3TcpCluster::start(
        "ttl-failover",
        5,
        [100_000, 100_000, 100_000],
        DataModelLimits::default(),
        None,
    )
    .await;
    let initial_leader = cluster.leader(None).await;
    let client = HomeKvClient::connect(
        ClientConfig::new(cluster.all_endpoints()).with_retry_policy(generous_retry_policy()),
    )
    .await
    .unwrap();

    let k = str_key_for_shard(5, "ttl-life");
    let missing = str_key_for_shard(5, "ttl-missing");

    assert_eq!(client.ttl(&missing).await.unwrap(), -2);
    assert_eq!(client.pttl(&missing).await.unwrap(), -2);
    assert!(!client.expire(&missing, 10).await.unwrap());

    // SetBuilder TTL options.
    client
        .set(&k, "v1")
        .ttl(Duration::from_millis(5_000))
        .send()
        .await
        .unwrap();
    assert_eq!(client.pttl(&k).await.unwrap(), 5_000);
    assert_eq!(client.ttl(&k).await.unwrap(), 5);

    // keep_ttl preserves existing expiration across value update.
    client.set(&k, "v2").keep_ttl().send().await.unwrap();
    assert_eq!(client.get::<String>(&k).await.unwrap(), Some("v2".into()));
    assert_eq!(client.pttl(&k).await.unwrap(), 5_000);

    // clear_ttl removes expiration.
    client.set(&k, "v3").clear_ttl().send().await.unwrap();
    assert_eq!(client.pttl(&k).await.unwrap(), -1);
    assert_eq!(client.ttl(&k).await.unwrap(), -1);

    // ttl_ms, expire_at_ms, ttl_spec, and default Clear behavior.
    client.set(&k, "v4").ttl_ms(4_000).send().await.unwrap();
    assert_eq!(client.pttl(&k).await.unwrap(), 4_000);

    client
        .set(&k, "v5")
        .expire_at_ms(112_000)
        .send()
        .await
        .unwrap();
    assert_eq!(client.pttl(&k).await.unwrap(), 12_000);

    client
        .set(&k, "v6")
        .ttl_spec(TtlSpec::RelativeMs(3_500))
        .send()
        .await
        .unwrap();
    assert_eq!(client.pttl(&k).await.unwrap(), 3_500);

    client.set(&k, "v7").send().await.unwrap();
    assert_eq!(client.pttl(&k).await.unwrap(), -1);

    // Standalone TTL commands: expire, pexpire, expire_at, pexpire_at, persist.
    assert!(client.expire(&k, 6).await.unwrap());
    assert_eq!(client.pttl(&k).await.unwrap(), 6_000);
    assert!(client.pexpire(&k, 2_500).await.unwrap());
    assert_eq!(client.pttl(&k).await.unwrap(), 2_500);
    assert_eq!(client.ttl(&k).await.unwrap(), 2);
    assert!(client.expire_at(&k, 120).await.unwrap());
    assert_eq!(client.pttl(&k).await.unwrap(), 20_000);
    assert!(client.pexpire_at(&k, 105_000).await.unwrap());
    assert_eq!(client.pttl(&k).await.unwrap(), 5_000);
    assert!(client.persist(&k).await.unwrap());
    assert_eq!(client.pttl(&k).await.unwrap(), -1);
    assert!(!client.persist(&k).await.unwrap());

    // Linearizable read-time ExpireBatch barrier + zero zombie resurrection across leader failover.
    let k_exp = str_key_for_shard(5, "ttl-zombie-guard");
    client
        .set(&k_exp, "ephemeral")
        .ttl(Duration::from_millis(1_000))
        .send()
        .await
        .unwrap();
    assert_eq!(
        client.get::<String>(&k_exp).await.unwrap(),
        Some("ephemeral".into())
    );
    cluster.wait_all_voters_digest_converged().await;

    // Advance ONLY initial_leader's clock past 101_000 (followers stay behind at 100_000!).
    cluster.clocks[&initial_leader].set_ms(102_000);

    // Read on initial_leader triggers synchronous replicated ExpireBatch barrier before returning None.
    assert_eq!(client.get::<String>(&k_exp).await.unwrap(), None);

    // Fail over away from initial_leader to a follower whose local SimClock is STILL 100_000 (< 101_000).
    cluster.isolate_node(initial_leader);
    let new_leader = cluster.leader(Some(initial_leader)).await;
    assert_ne!(new_leader, initial_leader);
    assert_eq!(cluster.clocks[&new_leader].now_ms(), 100_000);

    // Query the new leader directly via a client seeded only with new_leader -> ZERO zombie resurrection!
    let post_failover_client = HomeKvClient::connect(
        ClientConfig::new(vec![cluster.endpoints[&new_leader].clone()])
            .with_retry_policy(generous_retry_policy()),
    )
    .await
    .unwrap();
    assert_eq!(
        post_failover_client.get::<String>(&k_exp).await.unwrap(),
        None
    );
    assert!(!post_failover_client.exists(&k_exp).await.unwrap());
    assert_eq!(post_failover_client.pttl(&k_exp).await.unwrap(), -2);

    cluster.heal_all();
    cluster.wait_all_voters_digest_converged().await;
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_05_general_kv_helpers_across_multi_shard_placement_node() {
    let cluster = PlacementTcpCluster::start(
        "kv-helpers",
        vec![0, 7, 19],
        Duration::from_secs(5),
        Arc::new(SystemClock),
    )
    .await;

    let client = HomeKvClient::connect(
        ClientConfig::new(vec![cluster.endpoints[&4].clone()])
            .with_retry_policy(generous_retry_policy()),
    )
    .await
    .unwrap();

    let topo = client.topology().await.unwrap();
    assert_eq!(topo.cluster_id, *b"homekv-m9-t4-e2e");
    assert!(topo.placement_epoch >= 1);
    assert_eq!(topo.nodes.len(), 4);
    assert_eq!(topo.shards.len(), LOGICAL_SHARD_COUNT as usize);
    for shard in [0u16, 7u16, 19u16] {
        let info = topo
            .shards
            .iter()
            .find(|s| s.shard_id == shard)
            .expect("hosted shard in topology");
        assert!(info.leader_hint.is_some());
    }

    for shard in [0u16, 7u16, 19u16] {
        let key = str_key_for_shard(shard, &format!("kv-s{shard}"));
        let init_res = client
            .set(&key, format!("hello-{shard}"))
            .ttl_ms(60_000)
            .send()
            .await
            .unwrap();
        assert!(init_res.applied);
        assert_eq!(init_res.version, 1);

        let meta = client.get_with_meta(&key).await.unwrap().unwrap();
        assert_eq!(meta.value, format!("hello-{shard}").into_bytes());
        assert_eq!(meta.version, 1);
        assert!(meta.expires_at_ms.is_some());

        let inspected = client.inspect(&key).await.unwrap().unwrap();
        assert_eq!(inspected.version, 1);
        assert_eq!(
            inspected.value,
            DataValue::Bytes(format!("hello-{shard}").into_bytes())
        );

        let prev = client.get_set(&key, "base").await.unwrap();
        assert_eq!(
            prev,
            Some(DataValue::Bytes(format!("hello-{shard}").into_bytes()))
        );
        assert_eq!(
            client.get_bytes(&key).await.unwrap(),
            Some(b"base".to_vec())
        );

        let new_len = client.append(&key, "-suffix").await.unwrap();
        assert_eq!(new_len, 11);
        assert_eq!(client.strlen(&key).await.unwrap(), 11);
        assert_eq!(
            client.get::<String>(&key).await.unwrap(),
            Some("base-suffix".into())
        );
        assert!(client.exists(&key).await.unwrap());
        assert_eq!(client.key_type(&key).await.unwrap(), Some(ValueType::Bytes));

        assert!(client.del(&key).await.unwrap());
        assert!(!client.del(&key).await.unwrap());
        assert!(!client.exists(&key).await.unwrap());
        assert_eq!(client.key_type(&key).await.unwrap(), None);
        assert_eq!(client.get_with_meta(&key).await.unwrap(), None);
        assert_eq!(client.inspect(&key).await.unwrap(), None);
    }

    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_06_hash_handle_full_surface_over_rf3_tcp() {
    let cluster = Rf3TcpCluster::start_default("hash-full", 5).await;
    let _leader = cluster.leader(None).await;
    let client = HomeKvClient::connect(
        ClientConfig::new(cluster.all_endpoints()).with_retry_policy(generous_retry_policy()),
    )
    .await
    .unwrap();

    let key = str_key_for_shard(5, "hash-user");
    let h = client.hash(&key);
    assert_eq!(h.key(), key.as_bytes());
    assert!(h.is_empty().await.unwrap());
    assert_eq!(h.len().await.unwrap(), 0);
    assert_eq!(h.get::<String>("missing").await.unwrap(), None);
    assert!(!h.exists("missing").await.unwrap());
    assert!(h.get_all::<String, String>().await.unwrap().is_empty());

    let prof = Profile {
        username: "grace".into(),
        level: 99,
        tags: vec!["compiler".into()],
    };
    assert_eq!(h.set("profile", Json(prof.clone())).await.unwrap(), 1);
    assert_eq!(h.set("name", "grace").await.unwrap(), 1);
    assert_eq!(h.set("name", "grace-hopper").await.unwrap(), 0);
    assert_eq!(
        h.set_many([("a", "10"), ("b", "20"), ("c", "30")])
            .await
            .unwrap(),
        3
    );

    assert_eq!(
        h.get::<Json<Profile>>("profile").await.unwrap(),
        Some(Json(prof))
    );
    assert_eq!(h.get::<i64>("a").await.unwrap(), Some(10));
    assert_eq!(
        h.mget::<String, _>(["name", "a", "nope", "c"])
            .await
            .unwrap(),
        vec![
            Some("grace-hopper".into()),
            Some("10".into()),
            None,
            Some("30".into()),
        ]
    );
    assert!(h.exists("b").await.unwrap());
    assert!(!h.exists("nope").await.unwrap());
    assert_eq!(h.incr_by("hits", 15).await.unwrap(), 15);
    assert_eq!(h.incr_by("hits", -4).await.unwrap(), 11);
    assert_eq!(h.get::<i64>("hits").await.unwrap(), Some(11));
    assert_eq!(h.len().await.unwrap(), 6);
    assert!(!h.is_empty().await.unwrap());
    assert_eq!(client.key_type(&key).await.unwrap(), Some(ValueType::Hash));

    let all: Vec<(String, Vec<u8>)> = h.get_all().await.unwrap();
    let field_names: Vec<String> = all.iter().map(|(f, _)| f.clone()).collect();
    assert_eq!(field_names, vec!["a", "b", "c", "hits", "name", "profile"]);

    assert_eq!(h.del(["a", "b", "missing"]).await.unwrap(), 2);
    assert_eq!(h.len().await.unwrap(), 4);

    // Empty-container auto-removal when final fields are deleted.
    assert_eq!(h.del(["c", "hits", "name", "profile"]).await.unwrap(), 4);
    assert_eq!(h.len().await.unwrap(), 0);
    assert!(h.is_empty().await.unwrap());
    assert!(!client.exists(&key).await.unwrap());
    assert_eq!(client.key_type(&key).await.unwrap(), None);

    cluster.wait_all_voters_digest_converged().await;
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_07_list_handle_full_surface_over_rf3_tcp() {
    let cluster = Rf3TcpCluster::start_default("list-full", 5).await;
    let _leader = cluster.leader(None).await;
    let client = HomeKvClient::connect(
        ClientConfig::new(cluster.all_endpoints()).with_retry_policy(generous_retry_policy()),
    )
    .await
    .unwrap();

    let key = str_key_for_shard(5, "list-queue");
    let list = client.list(&key);
    assert_eq!(list.key(), key.as_bytes());
    assert!(list.is_empty().await.unwrap());
    assert_eq!(list.len().await.unwrap(), 0);
    assert_eq!(list.lpop_one::<String>().await.unwrap(), None);
    assert_eq!(list.rpop_one::<String>().await.unwrap(), None);
    assert_eq!(list.index::<String>(0).await.unwrap(), None);
    assert!(list.range::<String>(0, -1).await.unwrap().is_empty());

    assert_eq!(list.rpush(["b", "c", "d"]).await.unwrap(), 3);
    assert_eq!(list.lpush(["a", "head"]).await.unwrap(), 5);
    assert_eq!(
        list.range::<String>(0, -1).await.unwrap(),
        vec!["head", "a", "b", "c", "d"]
    );
    assert_eq!(
        list.range::<String>(1, 3).await.unwrap(),
        vec!["a", "b", "c"]
    );
    assert_eq!(
        list.index::<String>(0).await.unwrap(),
        Some("head".to_string())
    );
    assert_eq!(
        list.index::<String>(-1).await.unwrap(),
        Some("d".to_string())
    );
    assert_eq!(
        list.index::<String>(-2).await.unwrap(),
        Some("c".to_string())
    );
    assert_eq!(list.index::<String>(99).await.unwrap(), None);
    assert_eq!(list.index::<String>(-99).await.unwrap(), None);

    assert_eq!(
        list.lpop_one::<String>().await.unwrap(),
        Some("head".to_string())
    );
    assert_eq!(
        list.rpop_one::<String>().await.unwrap(),
        Some("d".to_string())
    );
    assert_eq!(list.lpop::<String>(2).await.unwrap(), vec!["a", "b"]);
    assert_eq!(list.len().await.unwrap(), 1);
    assert!(!list.is_empty().await.unwrap());
    assert_eq!(client.key_type(&key).await.unwrap(), Some(ValueType::List));

    // Popping last item triggers empty-container auto-removal.
    assert_eq!(list.rpop::<String>(5).await.unwrap(), vec!["c"]);
    assert_eq!(list.len().await.unwrap(), 0);
    assert!(list.is_empty().await.unwrap());
    assert!(!client.exists(&key).await.unwrap());
    assert_eq!(client.key_type(&key).await.unwrap(), None);

    cluster.wait_all_voters_digest_converged().await;
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_08_set_handle_full_surface_over_rf3_tcp() {
    let cluster = Rf3TcpCluster::start_default("set-full", 5).await;
    let _leader = cluster.leader(None).await;
    let client = HomeKvClient::connect(
        ClientConfig::new(cluster.all_endpoints()).with_retry_policy(generous_retry_policy()),
    )
    .await
    .unwrap();

    let key = str_key_for_shard(5, "set-tags");
    let set = client.set_of(&key);
    assert_eq!(set.key(), key.as_bytes());
    assert!(set.is_empty().await.unwrap());
    assert_eq!(set.len().await.unwrap(), 0);
    assert!(!set.is_member("alpha").await.unwrap());
    assert!(set.members::<String>().await.unwrap().is_empty());

    assert_eq!(
        set.add(["charlie", "alpha", "bravo", "alpha"])
            .await
            .unwrap(),
        3
    );
    assert_eq!(set.len().await.unwrap(), 3);
    assert!(!set.is_empty().await.unwrap());
    assert!(set.is_member("alpha").await.unwrap());
    assert!(!set.is_member("delta").await.unwrap());
    assert_eq!(
        set.members::<String>().await.unwrap(),
        vec!["alpha", "bravo", "charlie"]
    );
    assert_eq!(client.key_type(&key).await.unwrap(), Some(ValueType::Set));

    assert_eq!(set.remove(["bravo", "missing"]).await.unwrap(), 1);
    assert_eq!(
        set.members::<String>().await.unwrap(),
        vec!["alpha", "charlie"]
    );

    // Removing final members triggers empty-container auto-removal.
    assert_eq!(set.remove(["alpha", "charlie"]).await.unwrap(), 2);
    assert_eq!(set.len().await.unwrap(), 0);
    assert!(set.is_empty().await.unwrap());
    assert!(!client.exists(&key).await.unwrap());
    assert_eq!(client.key_type(&key).await.unwrap(), None);

    cluster.wait_all_voters_digest_converged().await;
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_09_zset_handle_full_surface_canonical_zero_and_non_finite_rejection() {
    let cluster = Rf3TcpCluster::start_default("zset-full", 5).await;
    let _leader = cluster.leader(None).await;
    let client = HomeKvClient::connect(
        ClientConfig::new(cluster.all_endpoints()).with_retry_policy(generous_retry_policy()),
    )
    .await
    .unwrap();

    let key = str_key_for_shard(5, "zset-board");
    let z = client.zset(&key);
    assert_eq!(z.key(), key.as_bytes());
    assert!(z.is_empty().await.unwrap());
    assert_eq!(z.len().await.unwrap(), 0);
    assert_eq!(z.score("alice").await.unwrap(), None);
    assert_eq!(z.rank("alice").await.unwrap(), None);
    assert_eq!(z.rev_rank("alice").await.unwrap(), None);

    assert_eq!(
        z.add([
            (-0.0, "zero"),
            (10.0, "alice"),
            (20.0, "bob"),
            (20.0, "carol"),
            (35.5, "dave"),
        ])
        .await
        .unwrap(),
        5
    );
    assert_eq!(z.len().await.unwrap(), 5);
    assert!(!z.is_empty().await.unwrap());
    assert_eq!(client.key_type(&key).await.unwrap(), Some(ValueType::ZSet));

    // -0.0 canonicalizes to +0.0.
    let zero_score = z.score("zero").await.unwrap().unwrap();
    assert_eq!(zero_score.to_bits(), 0.0_f64.to_bits());

    assert_eq!(z.rank("zero").await.unwrap(), Some(0));
    assert_eq!(z.rank("bob").await.unwrap(), Some(2));
    assert_eq!(z.rank("carol").await.unwrap(), Some(3));
    assert_eq!(z.rev_rank("dave").await.unwrap(), Some(0));
    assert_eq!(z.rev_rank("zero").await.unwrap(), Some(4));

    assert_eq!(
        z.range::<String>(0, -1).await.unwrap(),
        vec![
            ("zero".into(), 0.0),
            ("alice".into(), 10.0),
            ("bob".into(), 20.0),
            ("carol".into(), 20.0),
            ("dave".into(), 35.5),
        ]
    );
    assert_eq!(
        z.rev_range::<String>(0, 2).await.unwrap(),
        vec![
            ("dave".into(), 35.5),
            ("carol".into(), 20.0),
            ("bob".into(), 20.0),
        ]
    );

    assert_eq!(
        z.range_by_score::<String>(
            ScoreBound::Inclusive(TotalF64::new(10.0).unwrap()),
            ScoreBound::Exclusive(TotalF64::new(35.5).unwrap()),
            1,
            Some(2),
        )
        .await
        .unwrap(),
        vec![("bob".into(), 20.0), ("carol".into(), 20.0)]
    );
    assert_eq!(
        z.rev_range_by_score::<String>(
            ScoreBound::Inclusive(TotalF64::new(35.5).unwrap()),
            ScoreBound::Exclusive(TotalF64::new(10.0).unwrap()),
            0,
            Some(2),
        )
        .await
        .unwrap(),
        vec![("dave".into(), 35.5), ("carol".into(), 20.0)]
    );

    // ZAddOptions: NX, XX, GT, LT, CH.
    assert_eq!(
        z.add_with_options(
            ZAddOptions {
                nx: true,
                ..Default::default()
            },
            [(99.0, "alice"), (5.0, "erin")],
        )
        .await
        .unwrap(),
        1
    );
    assert_eq!(z.score("alice").await.unwrap(), Some(10.0));
    assert_eq!(z.score("erin").await.unwrap(), Some(5.0));

    assert_eq!(
        z.add_with_options(
            ZAddOptions {
                xx: true,
                ch: true,
                ..Default::default()
            },
            [(12.0, "alice"), (1.0, "ghost")],
        )
        .await
        .unwrap(),
        1
    );
    assert_eq!(z.score("alice").await.unwrap(), Some(12.0));
    assert_eq!(z.score("ghost").await.unwrap(), None);

    assert_eq!(
        z.add_with_options(
            ZAddOptions {
                gt: true,
                ch: true,
                ..Default::default()
            },
            [(8.0, "alice")],
        )
        .await
        .unwrap(),
        0
    );
    assert_eq!(
        z.add_with_options(
            ZAddOptions {
                gt: true,
                ch: true,
                ..Default::default()
            },
            [(15.0, "alice")],
        )
        .await
        .unwrap(),
        1
    );
    assert_eq!(z.score("alice").await.unwrap(), Some(15.0));

    assert_eq!(
        z.add_with_options(
            ZAddOptions {
                lt: true,
                ch: true,
                ..Default::default()
            },
            [(25.0, "alice")],
        )
        .await
        .unwrap(),
        0
    );
    assert_eq!(
        z.add_with_options(
            ZAddOptions {
                lt: true,
                ch: true,
                ..Default::default()
            },
            [(11.0, "alice")],
        )
        .await
        .unwrap(),
        1
    );
    assert_eq!(z.score("alice").await.unwrap(), Some(11.0));

    assert_eq!(z.incr_by(4.0, "alice").await.unwrap(), 15.0);
    let zero_after = z.incr_by(-0.0, "zero").await.unwrap();
    assert_eq!(zero_after.to_bits(), 0.0_f64.to_bits());

    // Fast-fail NaN / +/-inf rejection (0 retries).
    let retries_before = client.metrics().retries_total;
    for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        assert!(matches!(
            z.add([(bad, "bad")]).await,
            Err(ClientError::Data(DataError::InvalidArgument(_)))
        ));
        assert!(matches!(
            z.incr_by(bad, "alice").await,
            Err(ClientError::Data(DataError::InvalidArgument(_)))
        ));
    }
    // Server-side finite overflow to +inf also fast-fails cleanly.
    assert_eq!(z.add([(f64::MAX, "huge")]).await.unwrap(), 1);
    assert!(matches!(
        z.incr_by(f64::MAX, "huge").await,
        Err(ClientError::Data(DataError::InvalidArgument(_)))
    ));
    assert_eq!(client.metrics().retries_total, retries_before);

    // Removing all members auto-removes the ZSet key.
    assert_eq!(
        z.remove(["zero", "erin", "alice", "bob", "carol", "dave", "huge"])
            .await
            .unwrap(),
        7
    );
    assert!(z.is_empty().await.unwrap());
    assert!(!client.exists(&key).await.unwrap());

    cluster.wait_all_voters_digest_converged().await;
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_10_concurrent_pipelined_fluent_workload_depth_48_across_shards() {
    let cluster = PlacementTcpCluster::start(
        "pipelined-48",
        vec![0, 7, 19],
        Duration::from_secs(5),
        Arc::new(SystemClock),
    )
    .await;

    let client = HomeKvClient::connect(
        ClientConfig::new(vec![cluster.endpoints[&1].clone()])
            .with_max_in_flight_per_conn(128)
            .with_retry_policy(generous_retry_policy()),
    )
    .await
    .unwrap();
    let _ = client.topology().await.unwrap();

    let shards = [0u16, 7u16, 19u16];
    let shared_cnt: BTreeMap<u16, String> = shards
        .into_iter()
        .map(|s| (s, str_key_for_shard(s, &format!("p48-cnt-{s}"))))
        .collect();
    let shared_hash: BTreeMap<u16, String> = shards
        .into_iter()
        .map(|s| (s, str_key_for_shard(s, &format!("p48-hash-{s}"))))
        .collect();
    let shared_list: BTreeMap<u16, String> = shards
        .into_iter()
        .map(|s| (s, str_key_for_shard(s, &format!("p48-list-{s}"))))
        .collect();
    let shared_set: BTreeMap<u16, String> = shards
        .into_iter()
        .map(|s| (s, str_key_for_shard(s, &format!("p48-set-{s}"))))
        .collect();
    let shared_zset: BTreeMap<u16, String> = shards
        .into_iter()
        .map(|s| (s, str_key_for_shard(s, &format!("p48-zset-{s}"))))
        .collect();

    let mut handles = Vec::with_capacity(48);
    for worker in 0..48usize {
        let shard = shards[worker % shards.len()];
        let c = client.clone();
        let kv_key = str_key_for_shard(shard, &format!("p48-kv-{worker}"));
        let cnt_key = shared_cnt[&shard].clone();
        let hash_key = shared_hash[&shard].clone();
        let list_key = shared_list[&shard].clone();
        let set_key = shared_set[&shard].clone();
        let zset_key = shared_zset[&shard].clone();

        handles.push(tokio::spawn(async move {
            let set_res = c
                .set(&kv_key, format!("w-{worker}"))
                .nx()
                .send()
                .await
                .unwrap();
            assert!(set_res.applied);
            let cas_res = c
                .set(&kv_key, format!("w-{worker}-v2"))
                .if_version(set_res.version)
                .send()
                .await
                .unwrap();
            assert!(cas_res.applied);
            assert_eq!(
                c.get::<String>(&kv_key).await.unwrap(),
                Some(format!("w-{worker}-v2"))
            );

            let _ = c.counter(&cnt_key).incr().await.unwrap();
            let _ = c.hash(&hash_key).incr_by("total", 2).await.unwrap();
            let _ = c
                .list(&list_key)
                .rpush([format!("item-{worker}")])
                .await
                .unwrap();
            let _ = c
                .set_of(&set_key)
                .add([format!("member-{worker}")])
                .await
                .unwrap();
            let _ = c
                .zset(&zset_key)
                .incr_by(1.5, format!("z-{worker}"))
                .await
                .unwrap();
        }));
    }

    for h in handles {
        h.await.unwrap();
    }

    // 48 workers evenly spread across 3 shards => 16 per shard.
    for shard in shards {
        assert_eq!(
            client.counter(&shared_cnt[&shard]).get().await.unwrap(),
            Some(16)
        );
        assert_eq!(
            client
                .hash(&shared_hash[&shard])
                .get::<i64>("total")
                .await
                .unwrap(),
            Some(32)
        );
        assert_eq!(client.list(&shared_list[&shard]).len().await.unwrap(), 16);
        assert_eq!(client.set_of(&shared_set[&shard]).len().await.unwrap(), 16);
        assert_eq!(client.zset(&shared_zset[&shard]).len().await.unwrap(), 16);
        let state = cluster.node.committed_state().await.unwrap();
        cluster
            .wait_voters_digest_converged(shard, state.placements[&shard].voters)
            .await;
    }

    let metrics = client.metrics();
    assert_eq!(metrics.in_flight_requests, 0);
    assert!(metrics.active_connections <= 4);
    assert_eq!(metrics.requests_failed, 0);
    assert!(metrics.requests_succeeded >= 48 * 8);

    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_11_rf3_leader_failover_mid_flight_non_idempotent_fluent_ops_single_execution() {
    // Pre-bind 3 proxy TCP listeners so cluster redirects stay routed through the proxies.
    let mut proxy_listeners = BTreeMap::new();
    let mut proxy_endpoints = BTreeMap::new();
    for id in 1..=3u64 {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        proxy_endpoints.insert(id, listener.local_addr().unwrap().to_string());
        proxy_listeners.insert(id, listener);
    }

    let cluster = Rf3TcpCluster::start(
        "failover-dedup",
        5,
        [50_000, 50_000, 50_000],
        DataModelLimits::default(),
        Some(proxy_endpoints.clone()),
    )
    .await;

    let mut proxies = BTreeMap::new();
    for id in 1..=3u64 {
        let proxy = TcpDropAfterCommitProxy::start_from_listener(
            proxy_listeners.remove(&id).unwrap(),
            cluster.endpoints[&id].clone(),
            cluster.links.clone(),
        )
        .await;
        proxies.insert(id, proxy);
    }

    let client = HomeKvClient::connect(
        ClientConfig::new(proxy_endpoints.values().cloned().collect())
            .with_client_id(0xE2E0_0011)
            .with_retry_policy(generous_retry_policy()),
    )
    .await
    .unwrap();

    // Seed initial state on all 3 voters before injecting faults.
    let k_cnt = str_key_for_shard(5, "fo-cnt");
    let k_cas = str_key_for_shard(5, "fo-cas");
    let k_list = str_key_for_shard(5, "fo-list");
    let k_hash = str_key_for_shard(5, "fo-hash");
    let k_zset = str_key_for_shard(5, "fo-zset");
    let k_getset = str_key_for_shard(5, "fo-getset");
    let k_append = str_key_for_shard(5, "fo-append");

    let cas_init = client.set(&k_cas, "v1").nx().send().await.unwrap();
    assert_eq!(cas_init.version, 1);
    client
        .list(&k_list)
        .rpush(["a", "b", "c", "z"])
        .await
        .unwrap();
    client.set(&k_getset, "init").send().await.unwrap();
    client.set(&k_append, "base").send().await.unwrap();
    cluster.wait_all_voters_digest_converged().await;

    // 1. counter().incr() with drop-after-commit + LIVE RF=3 leader isolation/failover!
    let leader1 = cluster.leader(None).await;
    proxies[&leader1].arm_drop_and_isolate_leader(leader1);
    assert_eq!(client.counter(&k_cnt).incr().await.unwrap(), 1);
    let leader2 = cluster.leader(Some(leader1)).await;
    assert_ne!(leader2, leader1);
    // Heal old leader and converge all 3 voters before next op.
    cluster.heal_all();
    proxies[&leader1].set_reject_connections(false);
    cluster.wait_all_voters_digest_converged().await;

    // 2. set().if_version() with drop-after-commit -> single CAS transition (returns applied=true, v2).
    let cur_leader = cluster.leader(None).await;
    proxies[&cur_leader].arm_drop_after_commit(1);
    let cas_res = client
        .set(&k_cas, "v2")
        .if_version(1)
        .return_prev()
        .send()
        .await
        .unwrap();
    assert!(cas_res.applied);
    assert_eq!(cas_res.version, 2);
    assert_eq!(cas_res.prev_value, Some(DataValue::Bytes(b"v1".to_vec())));

    // 3. list().lpop_one() with drop-after-commit + LIVE RF=3 leader failover!
    let leader3 = cluster.leader(None).await;
    proxies[&leader3].arm_drop_and_isolate_leader(leader3);
    assert_eq!(
        client.list(&k_list).lpop_one::<String>().await.unwrap(),
        Some("a".into())
    );
    let leader4 = cluster.leader(Some(leader3)).await;
    assert_ne!(leader4, leader3);
    cluster.heal_all();
    proxies[&leader3].set_reject_connections(false);
    cluster.wait_all_voters_digest_converged().await;

    // 4. list().rpop_one() with drop-after-commit -> pops ONLY "z", leaving ["b", "c"].
    let cur_leader = cluster.leader(None).await;
    proxies[&cur_leader].arm_drop_after_commit(1);
    assert_eq!(
        client.list(&k_list).rpop_one::<String>().await.unwrap(),
        Some("z".into())
    );
    assert_eq!(
        client.list(&k_list).range::<String>(0, -1).await.unwrap(),
        vec!["b", "c"]
    );

    // 5. hash().incr_by() with drop-after-commit -> single +7.
    let cur_leader = cluster.leader(None).await;
    proxies[&cur_leader].arm_drop_after_commit(1);
    assert_eq!(client.hash(&k_hash).incr_by("f", 7).await.unwrap(), 7);
    assert_eq!(client.hash(&k_hash).get::<i64>("f").await.unwrap(), Some(7));

    // 6. zset().incr_by() with drop-after-commit + LIVE RF=3 leader failover!
    let leader5 = cluster.leader(None).await;
    proxies[&leader5].arm_drop_and_isolate_leader(leader5);
    assert_eq!(client.zset(&k_zset).incr_by(2.5, "m").await.unwrap(), 2.5);
    let leader6 = cluster.leader(Some(leader5)).await;
    assert_ne!(leader6, leader5);
    cluster.heal_all();
    proxies[&leader5].set_reject_connections(false);
    cluster.wait_all_voters_digest_converged().await;
    assert_eq!(client.zset(&k_zset).score("m").await.unwrap(), Some(2.5));

    // 7. get_set() with drop-after-commit -> returns original "init", NOT "new".
    let cur_leader = cluster.leader(None).await;
    proxies[&cur_leader].arm_drop_after_commit(1);
    assert_eq!(
        client.get_set(&k_getset, "new").await.unwrap(),
        Some(DataValue::Bytes(b"init".to_vec()))
    );
    assert_eq!(
        client.get::<String>(&k_getset).await.unwrap(),
        Some("new".into())
    );

    // 8. append() with drop-after-commit -> appends "-suf" ONCE ("base-suf", len 8).
    let cur_leader = cluster.leader(None).await;
    proxies[&cur_leader].arm_drop_after_commit(1);
    assert_eq!(client.append(&k_append, "-suf").await.unwrap(), 8);
    assert_eq!(
        client.get::<String>(&k_append).await.unwrap(),
        Some("base-suf".into())
    );

    // Verify DedupTable hits, transport retries, single execution, and 3-voter convergence!
    assert_eq!(client.counter(&k_cnt).get().await.unwrap(), Some(1));
    assert!(cluster.total_dedup_hits().await >= 8);
    let metrics = client.metrics();
    assert!(metrics.retries_transport >= 8);
    assert_eq!(metrics.requests_failed, 0);

    cluster.wait_all_voters_digest_converged().await;
    for (_, p) in proxies {
        p.shutdown();
    }
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_12_explicit_with_token_deduplicates_retries_and_rejects_payload_mismatch() {
    let cluster = Rf3TcpCluster::start_default("explicit-token", 5).await;
    let leader = cluster.leader(None).await;
    let client = HomeKvClient::connect(
        ClientConfig::new(vec![cluster.endpoints[&leader].clone()])
            .with_retry_policy(generous_retry_policy()),
    )
    .await
    .unwrap();

    let key = str_key_for_shard(5, "tok-key");

    // SetBuilder explicit token: duplicate retry returns cached original result; mismatch fast-fails!
    let tok_set = client.next_idempotency_token();
    let s1 = client
        .set(&key, "alpha")
        .nx()
        .return_prev()
        .with_token(tok_set)
        .send()
        .await
        .unwrap();
    assert!(s1.applied);
    assert_eq!(s1.version, 1);

    let s2 = client
        .set(&key, "alpha")
        .nx()
        .return_prev()
        .with_token(tok_set)
        .send()
        .await
        .unwrap();
    assert_eq!(s2, s1);

    let retries_before = client.metrics().retries_total;
    let conflict_set = client
        .set(&key, "beta")
        .nx()
        .return_prev()
        .with_token(tok_set)
        .send()
        .await;
    assert_eq!(
        conflict_set,
        Err(ClientError::Data(DataError::IdempotencyConflict))
    );
    assert_eq!(client.metrics().retries_total, retries_before);

    // DelBuilder explicit token: duplicate retry returns cached deletion; mismatch fast-fails!
    let tok_del = client.next_idempotency_token();
    let d1 = client
        .delete_if(&key)
        .if_version(1)
        .return_prev()
        .with_token(tok_del)
        .send()
        .await
        .unwrap();
    assert!(d1.applied);
    assert_eq!(d1.prev_value, Some(DataValue::Bytes(b"alpha".to_vec())));

    let d2 = client
        .delete_if(&key)
        .if_version(1)
        .return_prev()
        .with_token(tok_del)
        .send()
        .await
        .unwrap();
    assert_eq!(d2, d1);

    let conflict_del = client
        .delete_if(&key)
        .if_version(99)
        .with_token(tok_del)
        .send()
        .await;
    assert_eq!(
        conflict_del,
        Err(ClientError::Data(DataError::IdempotencyConflict))
    );
    assert_eq!(client.metrics().retries_total, retries_before);
    assert!(cluster.total_dedup_hits().await >= 2);

    cluster.wait_all_voters_digest_converged().await;
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_13_live_shard_movement_e2e_under_concurrent_fluent_reads_and_writes() {
    let cluster = PlacementTcpCluster::start(
        "live-move-rw",
        vec![7],
        Duration::from_millis(150),
        Arc::new(SystemClock),
    )
    .await;

    let state0 = cluster.node.committed_state().await.unwrap();
    let source_voters = state0.placements[&7].voters;
    let incoming = [1u64, 2, 3, 4]
        .into_iter()
        .find(|id| !source_voters.contains(id))
        .unwrap();
    let outgoing = source_voters[2];
    let mut target_voters = source_voters;
    target_voters[2] = incoming;
    target_voters.sort_unstable();

    let client = HomeKvClient::connect(
        ClientConfig::new(
            source_voters
                .iter()
                .map(|id| cluster.endpoints[id].clone())
                .collect(),
        )
        .with_retry_policy(generous_retry_policy()),
    )
    .await
    .unwrap();
    let initial_topo = client.topology().await.unwrap();
    assert_eq!(initial_topo.placement_epoch, state0.placement_epoch);

    let pre_key = str_key_for_shard(7, "mv-pre-key");
    client.set(&pre_key, "stable-pre").send().await.unwrap();

    let stop_flag = Arc::new(AtomicBool::new(false));
    let acknowledged = Arc::new(Mutex::new(BTreeMap::<String, String>::new()));

    // 4 concurrent writer tasks + 2 reader tasks continuously exercising fluent reads & writes.
    let mut workers = Vec::new();
    for tid in 0..4usize {
        let c = client.clone();
        let stop = stop_flag.clone();
        let ack = acknowledged.clone();
        let mono_key = str_key_for_shard(7, &format!("mv-mono-{tid}"));
        workers.push(tokio::spawn(async move {
            let mut seq = 0u64;
            while !stop.load(Ordering::Acquire) || seq < 10 {
                seq += 1;
                let unique_key = str_key_for_shard(7, &format!("mv-w-{tid}-{seq}"));
                let val = format!("val-{tid}-{seq}");
                let res = c.set(&unique_key, &val).nx().send().await.unwrap();
                assert!(res.applied);
                ack.lock().unwrap().insert(unique_key.clone(), val.clone());

                // Monotonic key update + immediate read-back verifies zero stale reads.
                let mono_val = format!("step-{seq}");
                c.set(&mono_key, &mono_val).send().await.unwrap();
                ack.lock()
                    .unwrap()
                    .insert(mono_key.clone(), mono_val.clone());
                let read_back = c.get::<String>(&mono_key).await.unwrap();
                assert_eq!(
                    read_back.as_deref(),
                    Some(mono_val.as_str()),
                    "stale read detected during live shard movement"
                );
                if stop.load(Ordering::Acquire) && seq >= 10 {
                    break;
                }
            }
        }));
    }

    for _ in 0..2 {
        let c = client.clone();
        let stop = stop_flag.clone();
        let pk = pre_key.clone();
        workers.push(tokio::spawn(async move {
            while !stop.load(Ordering::Acquire) {
                assert_eq!(
                    c.get::<String>(&pk).await.unwrap().as_deref(),
                    Some("stable-pre")
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }));
    }

    // Let initial traffic warm up, then trigger live shard movement to standby node!
    tokio::time::sleep(Duration::from_millis(120)).await;
    let begin = cluster
        .node
        .catalog()
        .submit(CatalogCommand::BeginMovement {
            expected_epoch: state0.placement_epoch,
            operation_id: *b"m9-t4-mv-rw-0013",
            shard_id: 7,
            target_voters,
        })
        .await
        .unwrap();
    assert!(matches!(begin, CatalogResponse::MovementAccepted { .. }));

    wait_for(
        || async {
            let st = cluster.node.committed_state().await.ok()?;
            let p = st.placements.get(&7)?;
            (p.voters == target_voters && p.pending_movement.is_none()).then_some(())
        },
        Duration::from_secs(60),
        "live shard 7 movement completion",
    )
    .await;

    let new_leader = cluster.wait_shard_leader(7).await;
    assert!(target_voters.contains(&new_leader));

    // Keep traffic running briefly post-movement, then stop and join cleanly.
    tokio::time::sleep(Duration::from_millis(150)).await;
    stop_flag.store(true, Ordering::Release);
    for w in workers {
        w.await.unwrap();
    }

    // Verify RouteRedirect + TopologyQuery convergence to new voters & epoch.
    let post_state = cluster.node.committed_state().await.unwrap();
    assert!(post_state.placement_epoch > state0.placement_epoch);

    let refreshed = client.topology().await.unwrap();
    assert_eq!(refreshed.placement_epoch, post_state.placement_epoch);
    let cached = client.cached_route(7).unwrap();
    assert_eq!(cached.voters, target_voters);
    assert_eq!(cached.epoch, post_state.placement_epoch);

    // Client seeded ONLY with the outgoing removed node seamlessly follows RouteRedirect to new voters.
    let redirect_client = HomeKvClient::connect(
        ClientConfig::new(vec![cluster.endpoints[&outgoing].clone()])
            .with_retry_policy(generous_retry_policy()),
    )
    .await
    .unwrap();
    assert_eq!(
        redirect_client.get::<String>(&pre_key).await.unwrap(),
        Some("stable-pre".into())
    );
    assert!(
        redirect_client.cached_route(7).unwrap().voters == target_voters
            || redirect_client.metrics().redirects_received >= 1
    );

    // Zero lost acknowledged writes!
    let acked_map = acknowledged.lock().unwrap().clone();
    assert!(acked_map.len() >= 40);
    for (k, expected_val) in &acked_map {
        assert_eq!(
            client.get::<String>(k).await.unwrap().as_deref(),
            Some(expected_val.as_str()),
            "acknowledged write missing or stale for key {k}"
        );
    }

    // Post-movement 3-voter ShardData::state_digest() equality!
    cluster.wait_voters_digest_converged(7, target_voters).await;
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_14_live_shard_movement_removing_current_leader_zero_double_increments() {
    let cluster = PlacementTcpCluster::start(
        "live-move-leader",
        vec![7],
        Duration::from_millis(150),
        Arc::new(SystemClock),
    )
    .await;

    let initial_leader = cluster.wait_shard_leader(7).await;
    let state0 = cluster.node.committed_state().await.unwrap();
    let source_voters = state0.placements[&7].voters;
    assert!(source_voters.contains(&initial_leader));
    let incoming = [1u64, 2, 3, 4]
        .into_iter()
        .find(|id| !source_voters.contains(id))
        .unwrap();

    // Explicitly remove initial_leader and replace it with standby incoming node!
    let mut target_voters = source_voters;
    for slot in &mut target_voters {
        if *slot == initial_leader {
            *slot = incoming;
        }
    }
    target_voters.sort_unstable();
    assert!(!target_voters.contains(&initial_leader));
    assert!(target_voters.contains(&incoming));

    let client = HomeKvClient::connect(
        ClientConfig::new(vec![cluster.endpoints[&initial_leader].clone()])
            .with_client_id(0xE2E0_0014)
            .with_retry_policy(generous_retry_policy()),
    )
    .await
    .unwrap();
    let _ = client.topology().await.unwrap();

    // A second idle client cached at initial_leader (pre-movement epoch) deterministically
    // exercises RouteRedirect off the removed leader once movement finishes.
    let stale_client = HomeKvClient::connect(
        ClientConfig::new(vec![cluster.endpoints[&initial_leader].clone()])
            .with_retry_policy(generous_retry_policy()),
    )
    .await
    .unwrap();
    let _ = stale_client.topology().await.unwrap();
    assert_eq!(
        stale_client.cached_route(7).unwrap().target_endpoint,
        cluster.endpoints[&initial_leader]
    );

    let cnt_key = str_key_for_shard(7, "mv-ldr-cnt");
    let list_key = str_key_for_shard(7, "mv-ldr-list");

    let stop_flag = Arc::new(AtomicBool::new(false));
    let seen_counter_vals = Arc::new(Mutex::new(Vec::<i64>::new()));
    let pushed_items = Arc::new(Mutex::new(Vec::<String>::new()));

    let mut workers = Vec::new();
    for tid in 0..3usize {
        let c = client.clone();
        let stop = stop_flag.clone();
        let seen = seen_counter_vals.clone();
        let ck = cnt_key.clone();
        workers.push(tokio::spawn(async move {
            let mut ops = 0usize;
            while !stop.load(Ordering::Acquire) || ops < 8 {
                let v = c.counter(&ck).incr().await.unwrap();
                seen.lock().unwrap().push(v);
                ops += 1;
                if stop.load(Ordering::Acquire) && ops >= 8 {
                    break;
                }
            }
            let _ = tid;
        }));
    }

    for tid in 0..2usize {
        let c = client.clone();
        let stop = stop_flag.clone();
        let pushed = pushed_items.clone();
        let lk = list_key.clone();
        workers.push(tokio::spawn(async move {
            let mut seq = 0u64;
            while !stop.load(Ordering::Acquire) || seq < 8 {
                seq += 1;
                let item = format!("t{tid}-{seq}");
                let _ = c.list(&lk).rpush([&item]).await.unwrap();
                pushed.lock().unwrap().push(item);
                if stop.load(Ordering::Acquire) && seq >= 8 {
                    break;
                }
            }
        }));
    }

    tokio::time::sleep(Duration::from_millis(100)).await;
    let begin = cluster
        .node
        .catalog()
        .submit(CatalogCommand::BeginMovement {
            expected_epoch: state0.placement_epoch,
            operation_id: *b"m9-t4-mv-ldr-014",
            shard_id: 7,
            target_voters,
        })
        .await
        .unwrap();
    assert!(matches!(begin, CatalogResponse::MovementAccepted { .. }));

    wait_for(
        || async {
            let st = cluster.node.committed_state().await.ok()?;
            let p = st.placements.get(&7)?;
            (p.voters == target_voters && p.pending_movement.is_none()).then_some(())
        },
        Duration::from_secs(60),
        "leader-removal shard 7 movement completion",
    )
    .await;

    let new_leader = cluster.wait_shard_leader(7).await;
    assert_ne!(new_leader, initial_leader);
    assert!(target_voters.contains(&new_leader));

    // Keep running briefly after leader removal so post-movement increments land on new leader.
    tokio::time::sleep(Duration::from_millis(150)).await;
    stop_flag.store(true, Ordering::Release);
    for w in workers {
        w.await.unwrap();
    }

    // Verify exact monotonic counter total with ZERO double-increments and ZERO lost increments!
    let mut vals = seen_counter_vals.lock().unwrap().clone();
    vals.sort_unstable();
    let expected_total = vals.len() as i64;
    assert!(expected_total >= 24);
    let expected_seq: Vec<i64> = (1..=expected_total).collect();
    assert_eq!(vals, expected_seq);
    assert_eq!(
        client.counter(&cnt_key).get().await.unwrap(),
        Some(expected_total)
    );

    // Verify exact list contents with ZERO duplicate pushes and ZERO lost pushes!
    let expected_items: BTreeSet<String> = pushed_items.lock().unwrap().iter().cloned().collect();
    let actual_list: Vec<String> = client.list(&list_key).range(0, -1).await.unwrap();
    assert_eq!(actual_list.len(), expected_items.len());
    let actual_set: BTreeSet<String> = actual_list.into_iter().collect();
    assert_eq!(actual_set, expected_items);

    let m = client.metrics();
    assert!(m.retries_total >= 1);
    assert_eq!(m.requests_failed, 0);
    assert_eq!(
        client.cached_route(7).unwrap().target_endpoint,
        cluster.endpoints[&new_leader]
    );
    let refreshed = client.topology().await.unwrap();
    assert!(refreshed.placement_epoch > state0.placement_epoch);
    assert_eq!(client.cached_route(7).unwrap().voters, target_voters);

    assert_eq!(
        stale_client.counter(&cnt_key).get().await.unwrap(),
        Some(expected_total)
    );
    assert!(stale_client.metrics().redirects_received >= 1);
    assert_eq!(
        stale_client.cached_route(7).unwrap().epoch,
        refreshed.placement_epoch
    );
    assert_eq!(
        stale_client.cached_route(7).unwrap().target_endpoint,
        cluster.endpoints[&new_leader]
    );

    cluster.wait_voters_digest_converged(7, target_voters).await;
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_15_fast_fail_domain_errors_zero_retries_through_fluent_handles() {
    let strict_limits = DataModelLimits {
        max_dedup_entries: 4,
        max_value_bytes: 64,
        max_collection_elements: 4,
        ..DataModelLimits::default()
    };
    let cluster = Rf3TcpCluster::start(
        "fast-fail-domain",
        5,
        [10_000, 10_000, 10_000],
        strict_limits,
        None,
    )
    .await;
    let leader = cluster.leader(None).await;
    let client = HomeKvClient::connect(
        ClientConfig::new(vec![cluster.endpoints[&leader].clone()])
            .with_retry_policy(generous_retry_policy()),
    )
    .await
    .unwrap();

    // Warm route on leader before snapshotting retry baseline.
    let warmup = str_key_for_shard(5, "ff-warm");
    client.set(&warmup, "ok").send().await.unwrap();
    let m0 = client.metrics();

    // 1. WrongType.
    let k_str = str_key_for_shard(5, "ff-wrongtype");
    client.set(&k_str, "not-an-int").send().await.unwrap();
    assert_eq!(
        client.counter(&k_str).incr().await,
        Err(ClientError::Data(DataError::WrongType))
    );

    // 2. IntegerOverflow.
    let k_max = str_key_for_shard(5, "ff-overflow");
    client.set(&k_max, i64::MAX).send().await.unwrap();
    assert_eq!(
        client.counter(&k_max).incr().await,
        Err(ClientError::Data(DataError::IntegerOverflow))
    );

    // 3. IdempotencyConflict.
    let k_conflict = str_key_for_shard(5, "ff-conflict");
    let tok = client.next_idempotency_token();
    client
        .set(&k_conflict, "one")
        .with_token(tok)
        .send()
        .await
        .unwrap();
    assert_eq!(
        client.set(&k_conflict, "two").with_token(tok).send().await,
        Err(ClientError::Data(DataError::IdempotencyConflict))
    );

    // 4. IdempotencyWindowExpired (max_dedup_entries == 4 -> writing 5 tokens evicts seq 1).
    let k_win = str_key_for_shard(5, "ff-window");
    let cid = 0xCAFE_0015u64;
    for seq in 1..=5u64 {
        client
            .set(&k_win, format!("v{seq}"))
            .with_token(IdempotencyToken {
                client_id: cid,
                seq_no: seq,
            })
            .send()
            .await
            .unwrap();
    }
    assert_eq!(
        client
            .set(&k_win, "v1")
            .with_token(IdempotencyToken {
                client_id: cid,
                seq_no: 1,
            })
            .send()
            .await,
        Err(ClientError::Data(DataError::IdempotencyWindowExpired))
    );

    // 5. LimitExceeded (value bytes > 64 and collection elements > 4).
    let k_val_lim = str_key_for_shard(5, "ff-val-limit");
    assert!(matches!(
        client.set(&k_val_lim, vec![b'x'; 128]).send().await,
        Err(ClientError::Data(DataError::LimitExceeded(_)))
    ));
    let k_set_lim = str_key_for_shard(5, "ff-set-limit");
    assert!(matches!(
        client
            .set_of(&k_set_lim)
            .add(["a", "b", "c", "d", "e"])
            .await,
        Err(ClientError::Data(DataError::LimitExceeded(_)))
    ));

    let m1 = client.metrics();
    assert_eq!(m1.retries_total - m0.retries_total, 0);
    assert_eq!(m1.domain_errors_received - m0.domain_errors_received, 6);

    cluster.wait_all_voters_digest_converged().await;
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_16_fixed_cardinality_server_and_client_metrics_invariance_under_churn_and_movement() {
    let cluster = PlacementTcpCluster::start(
        "metrics-churn-mv",
        vec![0, 7],
        Duration::from_millis(150),
        Arc::new(SystemClock),
    )
    .await;

    let baseline_client_names: Vec<&'static str> = HomeKvClientMetricsSnapshot::default()
        .series()
        .iter()
        .map(|(k, _)| *k)
        .collect();
    let baseline_server_names: Vec<&'static str> = DataPlaneV2MetricsSnapshot::default()
        .series()
        .iter()
        .map(|(k, _)| *k)
        .collect();

    let mut clients = Vec::new();
    for cid in 1..=3u64 {
        let client = HomeKvClient::connect(
            ClientConfig::new(vec![cluster.endpoints[&cid].clone()])
                .with_client_id(50_000 + cid)
                .with_retry_policy(generous_retry_policy()),
        )
        .await
        .unwrap();
        clients.push(client);
    }

    // Drive multi-shard, multi-client, multi-collection churn before movement.
    for (idx, c) in clients.iter().enumerate() {
        for shard in [0u16, 7u16] {
            for i in 0..5u32 {
                let k = str_key_for_shard(shard, &format!("mc-kv-{idx}-{shard}-{i}"));
                c.set(&k, format!("v-{i}")).send().await.unwrap();
                let _ = c.get::<String>(&k).await.unwrap();
            }
            let ck = str_key_for_shard(shard, &format!("mc-cnt-{idx}-{shard}"));
            c.counter(&ck).incr().await.unwrap();
            let hk = str_key_for_shard(shard, &format!("mc-hash-{idx}-{shard}"));
            c.hash(&hk).set("f", "v").await.unwrap();
            let lk = str_key_for_shard(shard, &format!("mc-list-{idx}-{shard}"));
            c.list(&lk).rpush(["x"]).await.unwrap();
            let sk = str_key_for_shard(shard, &format!("mc-set-{idx}-{shard}"));
            c.set_of(&sk).add(["m"]).await.unwrap();
            let zk = str_key_for_shard(shard, &format!("mc-zset-{idx}-{shard}"));
            c.zset(&zk).add([(1.0, "zm")]).await.unwrap();
        }
    }

    // Trigger live shard movement on shard 7 while continuing client churn.
    let state0 = cluster.node.committed_state().await.unwrap();
    let source_voters = state0.placements[&7].voters;
    let incoming = [1u64, 2, 3, 4]
        .into_iter()
        .find(|id| !source_voters.contains(id))
        .unwrap();
    let mut target_voters = source_voters;
    target_voters[2] = incoming;
    target_voters.sort_unstable();

    let begin = cluster
        .node
        .catalog()
        .submit(CatalogCommand::BeginMovement {
            expected_epoch: state0.placement_epoch,
            operation_id: *b"m9-t4-metrics-16",
            shard_id: 7,
            target_voters,
        })
        .await
        .unwrap();
    assert!(matches!(begin, CatalogResponse::MovementAccepted { .. }));

    wait_for(
        || async {
            let st = cluster.node.committed_state().await.ok()?;
            let p = st.placements.get(&7)?;
            (p.voters == target_voters && p.pending_movement.is_none()).then_some(())
        },
        Duration::from_secs(60),
        "shard 7 movement for metrics invariance",
    )
    .await;
    let _ = cluster.wait_shard_leader(7).await;

    // Post-movement churn + deliberate domain error.
    for (idx, c) in clients.iter().enumerate() {
        let k7 = str_key_for_shard(7, &format!("mc-post-{idx}"));
        c.set(&k7, "post-move").send().await.unwrap();
        assert_eq!(
            c.counter(&k7).incr().await,
            Err(ClientError::Data(DataError::WrongType))
        );
    }

    // Verify fixed-cardinality metrics snapshots across all 3 clients and all 4 servers!
    for c in &clients {
        let m = c.metrics();
        assert_fixed_client_metrics(&m, &baseline_client_names);
        assert_eq!(m.in_flight_requests, 0);
        assert!(m.requests_total > 0);
        assert!(m.domain_errors_received >= 1);
    }
    let mut total_server_v2_completed = 0u64;
    for id in 1..=4u64 {
        let srv_snap = cluster.servers[&id].metrics().snapshot();
        assert_fixed_server_metrics(&srv_snap, &baseline_server_names);
        assert_eq!(srv_snap.in_flight_requests, 0);
        total_server_v2_completed += srv_snap.v2_data_completed;
    }
    assert!(total_server_v2_completed > 0);

    cluster.wait_voters_digest_converged(7, target_voters).await;
    cluster.stop().await;
}
