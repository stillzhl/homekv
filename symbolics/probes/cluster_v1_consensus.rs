#![cfg(all(feature = "cluster-actor", feature = "cluster-raft"))]

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener as StdTcpListener};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use homekv::client::{ClientConfig, HomeKvClient, RetryPolicy};
use homekv::cluster::actor::consensus::{reconfig_guard_wait_ms, ShardReconfigState};
use homekv::cluster::actor::{
    ActorClusterMesh, ActorClusterMetricsSnapshot, ActorClusterNode, ActorNodeConfig,
    ActorRoutingPolicy, ReplicationConfig, ShardPlacementTable, TopologyLocation,
};
use homekv::cluster::raft_wire::{
    spawn_raft_wire_server, FrameHeader, FrameMsgClass, RaftWireConfig, RemotePeerRaftRpcHandler,
    TcpRaftNetworkFactory, DEFAULT_MAX_RPC_FRAME_BYTES, DEFAULT_MAX_SNAPSHOT_FRAME_BYTES,
    RAFT_WIRE_HEADER_LEN, RAFT_WIRE_MAGIC_BYTES, RAFT_WIRE_VERSION,
};
use homekv::cluster::sim::actor_cluster::{
    run_joint_reconfig_simulation, verify_reconfig_mutation, ReconfigScenario,
};
use homekv::cluster::sim::VoprBugMutation;
use homekv::cluster::ClusterNodeId;
use homekv::data_model::{DataCommand, DataResponse, SetCondition, TtlSpec};
use homekv::group_registry::GroupKind;
use homekv::group_transport::{GroupRpcKind, SharedPeerTransportConfig};
use homekv::placement::PLACEMENT_CATALOG_GROUP_ID;
use homekv::raft::{HomeKvRaftConfig, RaftNode, RaftNodeId};
use homekv::raft_network::RaftRpcHandler;
use homekv::storage::shard_for_key;
use openraft::error::{InstallSnapshotError, RPCError, RaftError};
use openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};
use openraft::{CommittedLeaderId, Entry, EntryPayload, LogId, Vote};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const HOMEKV_BIN: &str = env!("CARGO_BIN_EXE_homekv");
const TEST_CLUSTER: [u8; 16] = *b"homekv-c1-probe1";
static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

fn edn_bool(b: bool) -> &'static str {
    if b {
        "true"
    } else {
        "false"
    }
}

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(prefix: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock")
            .as_nanos();
        let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let path = std::env::temp_dir().join(format!("homekv-probe-{prefix}-{pid}-{nanos}-{seq}"));
        fs::create_dir_all(&path).expect("create temp dir");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

struct ChildGuard {
    child: Option<Child>,
}

impl ChildGuard {
    fn new(child: Child) -> Self {
        Self { child: Some(child) }
    }

    fn try_wait(&mut self) -> std::io::Result<Option<ExitStatus>> {
        self.child.as_mut().expect("child").try_wait()
    }

    #[cfg(unix)]
    fn signal_and_wait(&mut self, sig: libc::c_int, timeout: Duration) -> Option<ExitStatus> {
        let mut child = self.child.take()?;
        let pid = child.id() as libc::pid_t;
        let rc = unsafe { libc::kill(pid, sig) };
        if rc != 0 {
            let _ = child.kill();
            return child.wait().ok();
        }
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(status) = child.try_wait().expect("try_wait") {
                return Some(status);
            }
            if Instant::now() >= deadline {
                let _ = child.kill();
                return child.wait().ok();
            }
            std::thread::sleep(Duration::from_millis(25));
        }
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn free_tcp_port() -> u16 {
    StdTcpListener::bind("127.0.0.1:0")
        .expect("free tcp port")
        .local_addr()
        .expect("local_addr")
        .port()
}

fn http_get(port: u16, path: &str) -> Result<(u16, String), std::io::Error> {
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().expect("addr");
    let mut stream = std::net::TcpStream::connect_timeout(&addr, Duration::from_millis(500))?;
    stream.set_read_timeout(Some(Duration::from_secs(2)))?;
    stream.set_write_timeout(Some(Duration::from_secs(2)))?;
    let req = format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes())?;
    let mut resp = String::new();
    stream.read_to_string(&mut resp)?;
    let (head, _) = resp.split_once("\r\n\r\n").unwrap_or((resp.as_str(), ""));
    let code = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(0);
    Ok((code, resp))
}

fn wait_for_ready(child: &mut ChildGuard, metrics_port: u16, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    loop {
        if child.try_wait().ok().flatten().is_some() {
            return false;
        }
        if let Ok((200, _)) = http_get(metrics_port, "/readyz") {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Pure-Rust SHA-1 (FIPS 180-4) for computing Git blob digests without `.git`.
fn sha1_hex(data: &[u8]) -> String {
    let mut h0: u32 = 0x6745_2301;
    let mut h1: u32 = 0xEFCD_AB89;
    let mut h2: u32 = 0x98BA_DCFE;
    let mut h3: u32 = 0x1032_5476;
    let mut h4: u32 = 0xC3D2_E1F0;

    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut padded = Vec::with_capacity(data.len() + 72);
    padded.extend_from_slice(data);
    padded.push(0x80);
    while padded.len() % 64 != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in padded.chunks_exact(64) {
        let mut w = [0u32; 80];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                chunk[i * 4],
                chunk[i * 4 + 1],
                chunk[i * 4 + 2],
                chunk[i * 4 + 3],
            ]);
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }
        let (mut a, mut b, mut c, mut d, mut e) = (h0, h1, h2, h3, h4);
        for (i, &wi) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | ((!b) & d), 0x5A82_7999),
                20..=39 => (b ^ c ^ d, 0x6ED9_EBA1),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1B_BCDC),
                _ => (b ^ c ^ d, 0xCA62_C1D6),
            };
            let temp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(wi);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = temp;
        }
        h0 = h0.wrapping_add(a);
        h1 = h1.wrapping_add(b);
        h2 = h2.wrapping_add(c);
        h3 = h3.wrapping_add(d);
        h4 = h4.wrapping_add(e);
    }
    format!("{h0:08x}{h1:08x}{h2:08x}{h3:08x}{h4:08x}")
}

fn git_blob_sha1(path: &Path) -> Option<String> {
    let bytes = fs::read(path).ok()?;
    let header = format!("blob {}\0", bytes.len());
    let mut payload = Vec::with_capacity(header.len() + bytes.len());
    payload.extend_from_slice(header.as_bytes());
    payload.extend_from_slice(&bytes);
    Some(sha1_hex(&payload))
}

struct SharedFacts {
    formal_proofs: usize,
    formal_witnesses: usize,
    formal_mutants: usize,
    formal_total: usize,
    actor_series_count: usize,
    protected_modules_present: usize,
    pinned_requirements_matched: usize,
}

fn inspect_obligations_and_boundaries() -> SharedFacts {
    let obligations = fs::read_to_string("symbolics/formal/obligations.edn").unwrap_or_default();
    let count_section = |key: &str, stop: &str| -> usize {
        let Some(after) = obligations.split(key).nth(1) else {
            return 0;
        };
        let section = after.split(stop).next().unwrap_or("");
        let inside = section
            .split('[')
            .nth(1)
            .and_then(|s| s.split(']').next())
            .unwrap_or("");
        inside.split('"').count() / 2
    };
    let formal_proofs = count_section(":proofs", ":witnesses");
    let formal_witnesses = count_section(":witnesses", ":mutants");
    let formal_mutants = count_section(":mutants", ":requirements");
    let formal_total = formal_proofs + formal_witnesses + formal_mutants;

    let pinned = [
        (
            "specs/0001-homekv-v1/requirements.md",
            "22f8d4163e3e022e68b1dbb36c376d842e5f7ab8",
        ),
        (
            "specs/0005-three-node-openraft/requirements.md",
            "22839371d9f513a568609b70e82575c1a2a7211b",
        ),
        (
            "specs/0006-multi-raft-placement/requirements.md",
            "a96df8cd3a1859ed4a8143982dc3b8c3cdad2492",
        ),
        (
            "specs/0007-persistence-hardening/requirements.md",
            "89c83db0d74861bbd8ebbaf928b6c2a673297c56",
        ),
    ];
    let pinned_requirements_matched = pinned
        .iter()
        .filter(|(p, expected)| git_blob_sha1(Path::new(p)).as_deref() == Some(*expected))
        .count();

    let protected = [
        "src/raft_data_plane.rs",
        "src/raft_network.rs",
        "src/raft_transport.rs",
        "src/raft_storage.rs",
        "src/raft.rs",
        "src/placement.rs",
        "src/placement_raft.rs",
        "src/routing.rs",
        "src/movement.rs",
        "src/rebalance.rs",
        "src/placement_node.rs",
        "src/group_registry.rs",
        "src/group_runtime.rs",
        "src/group_transport.rs",
        "src/data_model.rs",
        "src/client.rs",
        "src/movement_admission.rs",
    ];
    let protected_modules_present = protected.iter().filter(|p| Path::new(p).exists()).count();

    SharedFacts {
        formal_proofs,
        formal_witnesses,
        formal_mutants,
        formal_total,
        actor_series_count: ActorClusterMetricsSnapshot::SERIES_COUNT,
        protected_modules_present,
        pinned_requirements_matched,
    }
}

struct SlowMockHandler {
    calls: AtomicUsize,
    delay: Duration,
}

#[async_trait]
impl RaftRpcHandler for SlowMockHandler {
    async fn append_entries(
        &self,
        _req: AppendEntriesRequest<HomeKvRaftConfig>,
    ) -> Result<AppendEntriesResponse<RaftNodeId>, RaftError<RaftNodeId>> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        if !self.delay.is_zero() {
            tokio::time::sleep(self.delay).await;
        }
        Ok(AppendEntriesResponse::Success)
    }

    async fn vote(
        &self,
        req: VoteRequest<RaftNodeId>,
    ) -> Result<VoteResponse<RaftNodeId>, RaftError<RaftNodeId>> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Ok(VoteResponse {
            vote: req.vote,
            vote_granted: true,
            last_log_id: req.last_log_id,
        })
    }

    async fn install_snapshot(
        &self,
        req: InstallSnapshotRequest<HomeKvRaftConfig>,
    ) -> Result<InstallSnapshotResponse<RaftNodeId>, RaftError<RaftNodeId, InstallSnapshotError>>
    {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Ok(InstallSnapshotResponse { vote: req.vote })
    }
}

fn sample_append() -> AppendEntriesRequest<HomeKvRaftConfig> {
    AppendEntriesRequest {
        vote: Vote::new(2, 1),
        prev_log_id: Some(LogId::new(CommittedLeaderId::new(1, 1), 3)),
        entries: vec![Entry {
            log_id: LogId::new(CommittedLeaderId::new(2, 1), 4),
            payload: EntryPayload::Blank,
        }],
        leader_commit: Some(LogId::new(CommittedLeaderId::new(1, 1), 3)),
    }
}

fn sample_header(kind: GroupRpcKind, payload_len: u32) -> FrameHeader {
    FrameHeader {
        msg_class: FrameMsgClass::Request,
        kind,
        cluster_id: TEST_CLUSTER,
        group_id: 1,
        source_node_id: 1,
        target_node_id: 2,
        request_id: 7,
        payload_len,
    }
}

fn key_for_shard(target_shard: u16, prefix: &str) -> Vec<u8> {
    for i in 0..50_000u32 {
        let key = format!("{prefix}-{i}").into_bytes();
        if shard_for_key(&key).as_u16() == target_shard {
            return key;
        }
    }
    panic!("could not find key for shard {target_shard}");
}

fn generous_retry_policy() -> RetryPolicy {
    RetryPolicy {
        max_attempts: 40,
        base_backoff_ms: 50,
        max_backoff_ms: 250,
        per_attempt_timeout_ms: 2_000,
        request_timeout_ms: 15_000,
    }
}

#[derive(Clone)]
struct NodeSpec {
    id: u64,
    peer_port: u16,
    compact_port: u16,
    metrics_port: u16,
    data_dir: PathBuf,
}

fn spawn_raft_node(
    spec: &NodeSpec,
    raft_peers: &str,
    raft_data_peers: &str,
    cluster_id: &str,
) -> ChildGuard {
    let child = Command::new(HOMEKV_BIN)
        .args([
            "--cluster_mode",
            "raft",
            "--log_level",
            "info",
            "--raft_node_id",
            &spec.id.to_string(),
            "--raft_peer_bind",
            &format!("127.0.0.1:{}", spec.peer_port),
            "--raft_peers",
            raft_peers,
            "--raft_data_peers",
            raft_data_peers,
            "--compact_host",
            "127.0.0.1",
            "--compact_port",
            &spec.compact_port.to_string(),
            "--metrics_host",
            "127.0.0.1",
            "--metrics_port",
            &spec.metrics_port.to_string(),
            "--placement_data_dir",
            spec.data_dir.to_str().expect("utf8 data dir"),
            "--placement_shards",
            "0,1",
            "--placement_cluster_id",
            cluster_id,
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn homekv --cluster_mode raft");
    ChildGuard::new(child)
}

async fn wait_for_leader(
    client: &HomeKvClient,
    shard_id: u16,
    exclude: Option<u64>,
    timeout: Duration,
) -> Option<u64> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Ok(snap) = client.topology().await {
            if let Some(info) = snap.shards.iter().find(|s| s.shard_id == shard_id) {
                if let Some(leader) = info.leader_hint {
                    if exclude != Some(leader) {
                        return Some(leader);
                    }
                }
            }
        }
        if tokio::time::Instant::now() >= deadline {
            return None;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn try_set(client: &HomeKvClient, key: &[u8], val: &[u8], timeout: Duration) -> bool {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if matches!(
            client
                .execute_command(DataCommand::Set {
                    key: key.to_vec(),
                    value: val.to_vec(),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                })
                .await,
            Ok(DataResponse::Mutation(m)) if m.applied
        ) {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        let _ = client.refresh_topology(None).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn try_get_eq(client: &HomeKvClient, key: &[u8], expected: &[u8], timeout: Duration) -> bool {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        match client.get_bytes(key).await {
            Ok(Some(v)) => return v == expected,
            _ if tokio::time::Instant::now() < deadline => {
                let _ = client.refresh_topology(None).await;
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            _ => return false,
        }
    }
}

async fn probe_raft_wire(sf: &SharedFacts) -> String {
    let wire_src = fs::read_to_string("src/cluster/raft_wire.rs").unwrap_or_default();
    let nodelay_sites = wire_src
        .split("#[cfg(test)]")
        .next()
        .unwrap_or("")
        .matches(".set_nodelay(true)")
        .count();
    let tcp_nodelay_enabled = nodelay_sites >= 2;

    let base_cfg = RaftWireConfig::default();
    let connect_deadline_enforced = RaftWireConfig {
        connect_timeout: Duration::ZERO,
        ..base_cfg
    }
    .validate()
    .is_err();
    let io_deadline_enforced = RaftWireConfig {
        io_timeout: Duration::ZERO,
        ..base_cfg
    }
    .validate()
    .is_err();

    let cfg = RaftWireConfig {
        rpc_timeout: Duration::from_millis(120),
        ..base_cfg
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mock = Arc::new(SlowMockHandler {
        calls: AtomicUsize::new(0),
        delay: Duration::from_millis(350),
    });
    let rpc_handler = Arc::new(
        RemotePeerRaftRpcHandler::new(2, TEST_CLUSTER, [1], cfg, PLACEMENT_CATALOG_GROUP_ID)
            .unwrap(),
    );
    rpc_handler.register_group(1, mock.clone()).unwrap();
    let server = spawn_raft_wire_server(listener, Arc::clone(&rpc_handler), cfg).unwrap();

    let send_raw = |raw: [u8; RAFT_WIRE_HEADER_LEN]| async move {
        let mut s = TcpStream::connect(addr).await.ok()?;
        let _ = s.set_nodelay(true);
        s.write_all(&raw).await.ok()?;
        let mut buf = [0u8; 8];
        let n = tokio::time::timeout(Duration::from_secs(1), s.read(&mut buf))
            .await
            .ok()?
            .ok()?;
        Some(n == 0)
    };

    let mut wrong_cluster = sample_header(GroupRpcKind::Vote, 16);
    wrong_cluster.cluster_id = *b"other-cluster-id";
    let wrong_cluster_id_rejected = send_raw(wrong_cluster.encode()).await.unwrap_or(false);

    let mut spoof_src = sample_header(GroupRpcKind::Vote, 16);
    spoof_src.source_node_id = 99;
    let spoofed_source_node_rejected = send_raw(spoof_src.encode()).await.unwrap_or(false);

    let mut spoof_dst = sample_header(GroupRpcKind::Vote, 16);
    spoof_dst.target_node_id = 3;
    let spoofed_target_node_rejected = send_raw(spoof_dst.encode()).await.unwrap_or(false);

    let mut zero_req = sample_header(GroupRpcKind::Vote, 16);
    zero_req.request_id = 0;
    let zero_request_id_rejected = send_raw(zero_req.encode()).await.unwrap_or(false);

    let oversize = sample_header(GroupRpcKind::InstallSnapshot, u32::MAX);
    let oversize_prealloc_rejected = send_raw(oversize.encode()).await.unwrap_or(false)
        && mock.calls.load(Ordering::Relaxed) == 0;

    let transport_cfg = SharedPeerTransportConfig {
        connection_pool_width: 1,
        global_inflight_rpcs: 1,
        global_inflight_bytes: 1024 * 1024,
        per_peer_inflight_rpcs: 1,
        per_peer_inflight_bytes: 1024 * 1024,
        per_group_inflight_rpcs: 1,
        per_group_inflight_bytes: 1024 * 1024,
        global_snapshot_inflight_bytes: 1024 * 1024,
        per_peer_snapshot_inflight_bytes: 1024 * 1024,
    };
    let peers = BTreeMap::from([(1u64, "127.0.0.1:1".parse().unwrap()), (2u64, addr)]);
    let mut factory = TcpRaftNetworkFactory::new(
        1,
        TEST_CLUSTER,
        GroupKind::Data { shard_id: 0 },
        peers,
        transport_cfg,
        cfg,
    )
    .unwrap();
    let mut c1 = factory
        .new_client(2, &RaftNode::new(addr.to_string()))
        .await;
    let mut c2 = factory
        .new_client(2, &RaftNode::new(addr.to_string()))
        .await;

    let inflight = tokio::spawn(async move {
        c1.append_entries(sample_append(), RPCOption::new(Duration::from_secs(2)))
            .await
    });
    let _ = tokio::time::timeout(Duration::from_secs(1), async {
        while factory.transport().metrics().admission.inflight_rpcs == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    let saturation_retryable_network = matches!(
        c2.append_entries(sample_append(), RPCOption::new(Duration::from_secs(2)))
            .await,
        Err(RPCError::Network(_))
    );
    let rpc_deadline_enforced = matches!(inflight.await, Ok(Err(RPCError::Network(_))));

    let mut c3 = factory
        .new_client(2, &RaftNode::new(addr.to_string()))
        .await;
    let cancel_task = tokio::spawn(async move {
        let _ = c3
            .append_entries(sample_append(), RPCOption::new(Duration::from_secs(2)))
            .await;
    });
    let _ = tokio::time::timeout(Duration::from_secs(1), async {
        while factory.transport().metrics().admission.inflight_rpcs == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    cancel_task.abort();
    let _ = cancel_task.await;
    let m = factory.transport().metrics().admission;
    let drop_cancel_permit_leaks = if m.cancellations == 1 {
        m.inflight_rpcs + m.inflight_bytes + m.snapshot_inflight_bytes
    } else {
        1 + m.inflight_rpcs + m.inflight_bytes + m.snapshot_inflight_bytes
    };
    server.shutdown().await;

    let help_out = Command::new(HOMEKV_BIN)
        .arg("--help")
        .output()
        .expect("homekv --help");
    let help_text = String::from_utf8_lossy(&help_out.stdout);
    let cli_raft_flags_ok = help_out.status.success()
        && [
            "--raft_node_id",
            "--raft_peer_bind",
            "--raft_peers",
            "--raft_data_peers",
        ]
        .iter()
        .all(|f| help_text.contains(f));

    // Real 3-OS-process Raft cluster failover + restart catch-up + clean SIGTERM.
    let temp = TempDir::new("raft-c1");
    let cluster_id = "homekv-c1-probe1";
    let specs: Vec<NodeSpec> = (1u64..=3)
        .map(|id| NodeSpec {
            id,
            peer_port: free_tcp_port(),
            compact_port: free_tcp_port(),
            metrics_port: free_tcp_port(),
            data_dir: temp.path().join(format!("node-{id}")),
        })
        .collect();
    let raft_peers = specs
        .iter()
        .map(|s| format!("{}=127.0.0.1:{}", s.id, s.peer_port))
        .collect::<Vec<_>>()
        .join(",");
    let raft_data_peers = specs
        .iter()
        .map(|s| format!("{}=127.0.0.1:{}", s.id, s.compact_port))
        .collect::<Vec<_>>()
        .join(",");
    let endpoints: Vec<String> = specs
        .iter()
        .map(|s| format!("127.0.0.1:{}", s.compact_port))
        .collect();
    let mut children: BTreeMap<u64, ChildGuard> = BTreeMap::new();
    for spec in &specs {
        children.insert(
            spec.id,
            spawn_raft_node(spec, &raft_peers, &raft_data_peers, cluster_id),
        );
    }
    let all_ready = specs.iter().all(|s| {
        wait_for_ready(
            children.get_mut(&s.id).unwrap(),
            s.metrics_port,
            Duration::from_secs(20),
        )
    });
    let mut failover_ok = false;
    let mut catchup_ok = false;
    let mut sigterm_ok = false;

    if all_ready {
        if let Ok(client) = HomeKvClient::connect(
            ClientConfig::new(endpoints.clone()).with_retry_policy(generous_retry_policy()),
        )
        .await
        {
            if let Some(leader_before) =
                wait_for_leader(&client, 0, None, Duration::from_secs(20)).await
            {
                let k0 = key_for_shard(0, "p-s0");
                let k1 = key_for_shard(1, "p-s1");
                if try_set(&client, &k0, b"v0-pre", Duration::from_secs(15)).await
                    && try_set(&client, &k1, b"v1-pre", Duration::from_secs(15)).await
                {
                    #[cfg(unix)]
                    let _ = children
                        .remove(&leader_before)
                        .unwrap()
                        .signal_and_wait(libc::SIGKILL, Duration::from_secs(5));
                    let surv_eps: Vec<String> = specs
                        .iter()
                        .filter(|s| s.id != leader_before)
                        .map(|s| format!("127.0.0.1:{}", s.compact_port))
                        .collect();
                    if let Ok(surv) = HomeKvClient::connect(
                        ClientConfig::new(surv_eps).with_retry_policy(generous_retry_policy()),
                    )
                    .await
                    {
                        let k0_post = key_for_shard(0, "p-s0-post");
                        if let Some(new_leader) =
                            wait_for_leader(&surv, 0, Some(leader_before), Duration::from_secs(20))
                                .await
                        {
                            failover_ok = new_leader != leader_before
                                && try_get_eq(&surv, &k0, b"v0-pre", Duration::from_secs(15)).await
                                && try_get_eq(&surv, &k1, b"v1-pre", Duration::from_secs(15)).await
                                && try_set(&surv, &k0_post, b"v0-post", Duration::from_secs(15))
                                    .await;
                        }
                        let rspec = specs.iter().find(|s| s.id == leader_before).unwrap();
                        let mut rguard =
                            spawn_raft_node(rspec, &raft_peers, &raft_data_peers, cluster_id);
                        if wait_for_ready(&mut rguard, rspec.metrics_port, Duration::from_secs(20))
                        {
                            children.insert(leader_before, rguard);
                            let k0_r = key_for_shard(0, "p-s0-r");
                            let wrote_r =
                                try_set(&surv, &k0_r, b"v0-r", Duration::from_secs(15)).await;
                            if let Ok(rc) = HomeKvClient::connect(
                                ClientConfig::new(vec![format!(
                                    "127.0.0.1:{}",
                                    rspec.compact_port
                                )])
                                .with_retry_policy(generous_retry_policy()),
                            )
                            .await
                            {
                                catchup_ok = wrote_r
                                    && try_get_eq(&rc, &k0, b"v0-pre", Duration::from_secs(15))
                                        .await
                                    && try_get_eq(
                                        &rc,
                                        &k0_post,
                                        b"v0-post",
                                        Duration::from_secs(15),
                                    )
                                    .await
                                    && try_get_eq(&rc, &k0_r, b"v0-r", Duration::from_secs(15))
                                        .await;
                            }
                        }
                    }
                }
            }
        }
        #[cfg(unix)]
        {
            sigterm_ok = children.len() == 3
                && children.values_mut().all(|g| {
                    g.signal_and_wait(libc::SIGTERM, Duration::from_secs(15))
                        .and_then(|s| s.code())
                        == Some(0)
                });
        }
    }

    format!(
        "{{:surface \"raft-wire\" :wire-magic-ok {} :wire-version {} :header-bytes {} \
          :max-rpc-frame-bytes {} :max-snapshot-frame-bytes {} :tcp-nodelay-enabled {} \
          :connect-deadline-enforced {} :io-deadline-enforced {} :rpc-deadline-enforced {} \
          :drop-cancel-permit-leaks {} :wrong-cluster-id-rejected {} \
          :spoofed-source-node-rejected {} :spoofed-target-node-rejected {} \
          :zero-request-id-rejected {} :oversize-prealloc-rejected {} \
          :saturation-retryable-network {} :cli-raft-flags-ok {} :multiprocess-nodes {} \
          :leader-sigkill-failover-ok {} :restarted-node-catchup-ok {} :clean-sigterm-all-zero {} \
          :actor-nodes 0 :actor-rf 0 :joint-quorum-enforced false \
          :learner-barrier-rejected-premature false :transfer-guard-wait-ok false \
          :drain-handoff-ok false :split-brain-count 0 :stale-read-count 0 :lost-key-count 0 \
          :vopr-base-mutations-len 0 :vopr-reconfig-scenarios-ok 0 \
          :vopr-reconfig-mutant-caught false :vopr-reconfig-mutant-seeds 0 \
          :formal-proofs {} :formal-witnesses {} :formal-mutants {} :formal-total {} \
          :actor-series-count {} :protected-modules-present {} :pinned-requirements-matched {}}}",
        edn_bool(RAFT_WIRE_MAGIC_BYTES == *b"HKRW"),
        RAFT_WIRE_VERSION,
        RAFT_WIRE_HEADER_LEN,
        base_cfg.max_rpc_frame_bytes,
        base_cfg.max_snapshot_frame_bytes,
        edn_bool(tcp_nodelay_enabled),
        edn_bool(connect_deadline_enforced),
        edn_bool(io_deadline_enforced),
        edn_bool(rpc_deadline_enforced),
        drop_cancel_permit_leaks,
        edn_bool(wrong_cluster_id_rejected),
        edn_bool(spoofed_source_node_rejected),
        edn_bool(spoofed_target_node_rejected),
        edn_bool(zero_request_id_rejected),
        edn_bool(oversize_prealloc_rejected),
        edn_bool(saturation_retryable_network),
        edn_bool(cli_raft_flags_ok),
        specs.len(),
        edn_bool(failover_ok),
        edn_bool(catchup_ok),
        edn_bool(sigterm_ok),
        sf.formal_proofs,
        sf.formal_witnesses,
        sf.formal_mutants,
        sf.formal_total,
        sf.actor_series_count,
        sf.protected_modules_present,
        sf.pinned_requirements_matched,
    )
}

fn find_key_for_primary(placement: &ShardPlacementTable, primary: ClusterNodeId) -> (u16, Vec<u8>) {
    for i in 0..50_000u32 {
        let key = format!("pr-k-{i}").into_bytes();
        let shard_id = shard_for_key(&key).as_u16();
        if placement.primary_replica_for(shard_id) == Some(primary) {
            return (shard_id, key);
        }
    }
    panic!("could not find key for primary {primary}");
}

async fn start_actor_node(
    id: ClusterNodeId,
    cluster_id: [u8; 16],
    region: &str,
    zone: &str,
    port_base: u16,
) -> Arc<ActorClusterNode> {
    Arc::new(
        ActorClusterNode::start(ActorNodeConfig {
            node_id: id,
            cluster_id,
            data_endpoint: format!("127.0.0.1:{}", port_base + id as u16),
            location: TopologyLocation::new(region, zone),
            replication: ReplicationConfig::linearizable(3, Duration::from_secs(2)),
            routing_policy: ActorRoutingPolicy::TransparentForward { max_hops: 2 },
            ..ActorNodeConfig::default()
        })
        .await
        .expect("start actor node"),
    )
}

async fn probe_actor_reconfig(sf: &SharedFacts) -> String {
    // Check ShardReconfigState enforces maj(C_old) && maj(C_new).
    let old_v: BTreeSet<ClusterNodeId> = [1, 2, 3].into_iter().collect();
    let new_v: BTreeSet<ClusterNodeId> = [3, 4, 5].into_iter().collect();
    let joint = ShardReconfigState::stable(1, old_v.clone())
        .begin_joint(2, new_v.clone())
        .expect("begin_joint");
    let only_old: BTreeSet<ClusterNodeId> = [1, 2].into_iter().collect();
    let only_new: BTreeSet<ClusterNodeId> = [4, 5].into_iter().collect();
    let both_maj: BTreeSet<ClusterNodeId> = [1, 2, 4, 5].into_iter().collect();
    let joint_quorum_enforced = joint.is_joint()
        && !joint.is_quorum_satisfied(&only_old)
        && !joint.is_quorum_satisfied(&only_new)
        && joint.is_quorum_satisfied(&both_maj);

    // Live N=5, RF=3 expand 3 -> 5, transfer_shard_primary, drain_and_handoff.
    let cluster_id = *b"homekv-c1-prbact";
    let mut nodes = vec![
        start_actor_node(1, cluster_id, "us-east-1", "a", 25000).await,
        start_actor_node(2, cluster_id, "us-east-1", "b", 25000).await,
        start_actor_node(3, cluster_id, "us-east-1", "c", 25000).await,
    ];
    ActorClusterMesh::form(&nodes, Duration::from_secs(5))
        .await
        .unwrap();
    let pre_key = b"probe-pre-expand".to_vec();
    let pre_ok = matches!(
        nodes[0]
            .execute(
                None,
                DataCommand::Set {
                    key: pre_key.clone(),
                    value: b"v-pre".to_vec(),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                },
            )
            .await,
        Ok(Ok(DataResponse::Mutation(m))) if m.applied
    );
    nodes.push(start_actor_node(4, cluster_id, "us-east-1", "a", 25000).await);
    nodes.push(start_actor_node(5, cluster_id, "us-east-1", "b", 25000).await);
    ActorClusterMesh::form(&nodes, Duration::from_secs(5))
        .await
        .unwrap();

    let mut lost_keys = 0usize;
    let mut stale_reads = 0usize;
    let mut split_brains = 0usize;
    if !pre_ok {
        lost_keys += 1;
    } else if !matches!(
        nodes[4].execute(None, DataCommand::Get { key: pre_key.clone() }).await,
        Ok(Ok(DataResponse::OptBytes(Some(v)))) if v == b"v-pre"
    ) {
        stale_reads += 1;
    }

    let placement = nodes[0].placement();
    let (shard_id, xfer_key) = find_key_for_primary(&placement, 1);
    let old_voters = placement.voter_set_for(shard_id);
    let target_id = (1u64..=5).find(|id| !old_voters.contains(id)).unwrap();
    let _ = nodes[0]
        .execute(
            None,
            DataCommand::Set {
                key: xfer_key.clone(),
                value: b"before".to_vec(),
                condition: SetCondition::Always,
                ttl: TtlSpec::Clear,
                return_prev: false,
            },
        )
        .await;
    let started = tokio::time::Instant::now();
    let xfer_ok = nodes[0]
        .transfer_shard_primary(shard_id, target_id)
        .await
        .is_ok();
    let transfer_guard_wait_ok =
        xfer_ok && started.elapsed() >= Duration::from_millis(reconfig_guard_wait_ms());
    if nodes
        .iter()
        .any(|n| n.placement().primary_replica_for(shard_id) != Some(target_id))
    {
        split_brains += 1;
    }
    let target = &nodes[(target_id - 1) as usize];
    if !matches!(
        target.execute(None, DataCommand::Get { key: xfer_key.clone() }).await,
        Ok(Ok(DataResponse::OptBytes(Some(v)))) if v == b"before"
    ) {
        stale_reads += 1;
    }
    let _ = target
        .execute(
            None,
            DataCommand::Set {
                key: xfer_key.clone(),
                value: b"after".to_vec(),
                condition: SetCondition::Always,
                ttl: TtlSpec::Clear,
                return_prev: false,
            },
        )
        .await;
    let drain_ok = target.drain_and_handoff().await.is_ok();
    let survivor = nodes.iter().find(|n| n.node_id() != target_id).unwrap();
    let drain_handoff_ok = drain_ok
        && survivor
            .wait_for_max_members(4, Duration::from_secs(5))
            .await
            .is_ok();
    if !matches!(
        survivor.execute(None, DataCommand::Get { key: xfer_key }).await,
        Ok(Ok(DataResponse::OptBytes(Some(v)))) if v == b"after"
    ) {
        lost_keys += 1;
    }
    if !matches!(
        survivor.execute(None, DataCommand::Get { key: pre_key }).await,
        Ok(Ok(DataResponse::OptBytes(Some(v)))) if v == b"v-pre"
    ) {
        lost_keys += 1;
    }
    for n in nodes {
        let _ = n.shutdown().await;
    }

    // Learner catch-up barrier check on isolated 3-node cluster.
    let b_cluster = *b"homekv-c1-prbbar";
    let bnodes = vec![
        start_actor_node(1, b_cluster, "us-east-1", "a", 25100).await,
        start_actor_node(2, b_cluster, "us-east-1", "b", 25100).await,
        start_actor_node(3, b_cluster, "us-east-1", "c", 25100).await,
    ];
    ActorClusterMesh::form(&bnodes, Duration::from_secs(5))
        .await
        .unwrap();
    let begun = bnodes[0]
        .begin_shard_reconfig(0, 10, old_v, new_v)
        .await
        .is_ok();
    let learner_barrier_rejected_premature =
        begun && bnodes[0].finalize_shard_reconfig(0, 10).await.is_err();
    for n in bnodes {
        let _ = n.shutdown().await;
    }

    // VOPR reconfig scenarios + negative mutation catch.
    let mut scenarios_ok = 0usize;
    for (idx, scenario) in ReconfigScenario::ALL.iter().enumerate() {
        let all_clean = (0..4u64).all(|s| {
            run_joint_reconfig_simulation(9_500 + (idx as u64) * 100 + s, *scenario, None)
                .map(|r| r.violations.is_empty() && r.lin_history.status_kw == ":linearizable")
                .unwrap_or(false)
        });
        if all_clean {
            scenarios_ok += 1;
        }
    }
    let mut_res = verify_reconfig_mutation(32).expect("verify_reconfig_mutation");

    format!(
        "{{:surface \"actor-reconfig\" :wire-magic-ok false :wire-version 0 :header-bytes 0 \
          :max-rpc-frame-bytes 0 :max-snapshot-frame-bytes 0 :tcp-nodelay-enabled false \
          :connect-deadline-enforced false :io-deadline-enforced false \
          :rpc-deadline-enforced false :drop-cancel-permit-leaks 0 \
          :wrong-cluster-id-rejected false :spoofed-source-node-rejected false \
          :spoofed-target-node-rejected false :zero-request-id-rejected false \
          :oversize-prealloc-rejected false :saturation-retryable-network false \
          :cli-raft-flags-ok false :multiprocess-nodes 0 :leader-sigkill-failover-ok false \
          :restarted-node-catchup-ok false :clean-sigterm-all-zero false \
          :actor-nodes 5 :actor-rf 3 :joint-quorum-enforced {} \
          :learner-barrier-rejected-premature {} :transfer-guard-wait-ok {} \
          :drain-handoff-ok {} :split-brain-count {} :stale-read-count {} :lost-key-count {} \
          :vopr-base-mutations-len {} :vopr-reconfig-scenarios-ok {} \
          :vopr-reconfig-mutant-caught {} :vopr-reconfig-mutant-seeds {} \
          :formal-proofs {} :formal-witnesses {} :formal-mutants {} :formal-total {} \
          :actor-series-count {} :protected-modules-present {} :pinned-requirements-matched {}}}",
        edn_bool(joint_quorum_enforced),
        edn_bool(learner_barrier_rejected_premature),
        edn_bool(transfer_guard_wait_ok),
        edn_bool(drain_handoff_ok),
        split_brains,
        stale_reads,
        lost_keys,
        VoprBugMutation::ALL.len(),
        scenarios_ok,
        edn_bool(mut_res.caught && mut_res.mutation_kw == ":skip-joint-quorum-on-reconfig"),
        mut_res.seeds_to_catch,
        sf.formal_proofs,
        sf.formal_witnesses,
        sf.formal_mutants,
        sf.formal_total,
        sf.actor_series_count,
        sf.protected_modules_present,
        sf.pinned_requirements_matched,
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nomos_cluster_v1_consensus_observations() {
    let out_dir = std::env::var("NOMOS_OUTPUT").expect("NOMOS_OUTPUT must be set");
    let sf = inspect_obligations_and_boundaries();
    let rows = vec![probe_raft_wire(&sf).await, probe_actor_reconfig(&sf).await];
    let body = format!("[\n{}\n]\n", rows.join("\n"));
    fs::write(Path::new(&out_dir).join("cluster_v1_consensus.edn"), body)
        .expect("write cluster_v1_consensus.edn");
}
