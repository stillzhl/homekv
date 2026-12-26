//! End-to-end integration tests for Spec 0013 (Checkpoint 1):
//! 1. `cluster-raft` framed `"HKRW"` v1 TCP peer wire transport, admission
//!    saturation, drop-cancellation permit safety, and a real 3-OS-process
//!    `homekv --cluster_mode raft` cluster with leader `SIGKILL`, failover,
//!    restart catch-up, and graceful `SIGTERM` shutdown.
//! 2. `cluster-actor` `N=5, RF=3` multi-AZ joint-quorum dynamic membership
//!    reconfiguration (`3 -> 5` expand, learner catch-up barrier,
//!    `transfer_shard_primary`, `drain_and_handoff`), plus `hkvsim`
//!    `:skip-joint-quorum-on-reconfig` negative-control verification.

#[cfg(feature = "cluster-raft")]
mod raft_e2e {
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
    use homekv::cluster::raft_wire::{
        default_shared_peer_transport_config, spawn_raft_wire_server, FrameHeader, FrameMsgClass,
        RaftWireConfig, RemotePeerRaftRpcHandler, TcpRaftNetworkFactory,
        DEFAULT_MAX_RPC_FRAME_BYTES, DEFAULT_MAX_SNAPSHOT_FRAME_BYTES, RAFT_WIRE_HEADER_LEN,
        RAFT_WIRE_MAGIC_BYTES, RAFT_WIRE_VERSION,
    };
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
        AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest,
        InstallSnapshotResponse, VoteRequest, VoteResponse,
    };
    use openraft::{CommittedLeaderId, Entry, EntryPayload, LogId, Vote};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    const HOMEKV_BIN: &str = env!("CARGO_BIN_EXE_homekv");
    const TEST_CLUSTER: [u8; 16] = *b"homekv-c1-e2e001";
    static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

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
            let path =
                std::env::temp_dir().join(format!("homekv-v100-{prefix}-{pid}-{nanos}-{seq}"));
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
            .expect("bind ephemeral port")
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
        let (head, body) = resp.split_once("\r\n\r\n").unwrap_or((resp.as_str(), ""));
        let code = head
            .lines()
            .next()
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|s| s.parse::<u16>().ok())
            .unwrap_or(0);
        Ok((code, body.to_string()))
    }

    fn wait_for_ready(child: &mut ChildGuard, metrics_port: u16, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(status) = child.try_wait().expect("try_wait") {
                panic!("homekv exited prematurely with {status}");
            }
            if let Ok((200, _)) = http_get(metrics_port, "/readyz") {
                return;
            }
            if Instant::now() >= deadline {
                panic!("timed out waiting for /readyz == 200 on port {metrics_port}");
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    fn count_metric_series(body: &str) -> usize {
        body.lines()
            .filter(|l| {
                let t = l.trim();
                !t.is_empty() && !t.starts_with('#')
            })
            .count()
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

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn raft_wire_spoofing_caps_deadlines_cancel_and_backpressure() {
        let base_cfg = RaftWireConfig::default();
        assert_eq!(RAFT_WIRE_HEADER_LEN, 60);
        assert_eq!(RAFT_WIRE_VERSION, 1);
        assert_eq!(RAFT_WIRE_MAGIC_BYTES, *b"HKRW");
        assert_eq!(base_cfg.max_rpc_frame_bytes, DEFAULT_MAX_RPC_FRAME_BYTES);
        assert_eq!(
            base_cfg.max_snapshot_frame_bytes,
            DEFAULT_MAX_SNAPSHOT_FRAME_BYTES
        );
        assert!(RaftWireConfig {
            connect_timeout: Duration::ZERO,
            ..base_cfg
        }
        .validate()
        .is_err());
        assert!(RaftWireConfig {
            io_timeout: Duration::ZERO,
            ..base_cfg
        }
        .validate()
        .is_err());
        assert!(RaftWireConfig {
            rpc_timeout: Duration::ZERO,
            ..base_cfg
        }
        .validate()
        .is_err());
        assert!(RaftWireConfig {
            max_rpc_frame_bytes: DEFAULT_MAX_RPC_FRAME_BYTES + 1,
            ..base_cfg
        }
        .validate()
        .is_err());
        assert!(RaftWireConfig {
            max_snapshot_frame_bytes: DEFAULT_MAX_SNAPSHOT_FRAME_BYTES + 1,
            ..base_cfg
        }
        .validate()
        .is_err());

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

        // Separate spoofing & pre-alloc guard probes before any decode/dispatch.
        let bad_frames = [
            {
                let mut h = sample_header(GroupRpcKind::Vote, 16);
                h.cluster_id = *b"forged-cluster-1";
                h.encode()
            },
            {
                let mut h = sample_header(GroupRpcKind::Vote, 16);
                h.source_node_id = 99;
                h.encode()
            },
            {
                let mut h = sample_header(GroupRpcKind::Vote, 16);
                h.target_node_id = 3;
                h.encode()
            },
            {
                let mut h = sample_header(GroupRpcKind::Vote, 16);
                h.request_id = 0;
                h.encode()
            },
            sample_header(GroupRpcKind::InstallSnapshot, u32::MAX).encode(),
            sample_header(
                GroupRpcKind::AppendEntries,
                (DEFAULT_MAX_RPC_FRAME_BYTES + 1) as u32,
            )
            .encode(),
        ];
        for frame in bad_frames {
            let mut stream = TcpStream::connect(addr).await.unwrap();
            stream.set_nodelay(true).unwrap();
            assert!(stream.nodelay().unwrap());
            stream.write_all(&frame).await.unwrap();
            let mut buf = [0u8; 8];
            let n = tokio::time::timeout(Duration::from_secs(1), stream.read(&mut buf))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(n, 0, "server must close socket on rejected header");
        }
        assert_eq!(mock.calls.load(Ordering::Relaxed), 0);
        assert_eq!(
            rpc_handler.metrics().rejected_frames,
            bad_frames.len() as u64
        );

        // Admission saturation maps to retryable RPCError::Network, and deadline /
        // drop cancellation release all permits cleanly without leaks.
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
        tokio::time::timeout(Duration::from_secs(1), async {
            while factory.transport().metrics().admission.inflight_rpcs == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("inflight RPC acquires permit");

        let backpressure = c2
            .append_entries(sample_append(), RPCOption::new(Duration::from_secs(2)))
            .await
            .unwrap_err();
        assert!(matches!(backpressure, RPCError::Network(_)));

        let timeout_err = inflight.await.unwrap().unwrap_err();
        assert!(matches!(timeout_err, RPCError::Network(_)));
        let m = factory.transport().metrics().admission;
        assert_eq!(m.rejections, 1);
        assert_eq!(m.failures, 1);
        assert_eq!(m.inflight_rpcs, 0);
        assert_eq!(m.inflight_bytes, 0);
        assert_eq!(m.snapshot_inflight_bytes, 0);

        // Drop-cancellation check.
        let mut c3 = factory
            .new_client(2, &RaftNode::new(addr.to_string()))
            .await;
        let cancel_task = tokio::spawn(async move {
            let _ = c3
                .append_entries(sample_append(), RPCOption::new(Duration::from_secs(2)))
                .await;
        });
        tokio::time::timeout(Duration::from_secs(1), async {
            while factory.transport().metrics().admission.inflight_rpcs == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        cancel_task.abort();
        let _ = cancel_task.await;
        let m2 = factory.transport().metrics().admission;
        assert_eq!(m2.cancellations, 1);
        assert_eq!(m2.inflight_rpcs, 0);
        assert_eq!(m2.inflight_bytes, 0);
        assert_eq!(m2.snapshot_inflight_bytes, 0);

        // Verify default shared peer transport config validates cleanly.
        assert!(default_shared_peer_transport_config().validate().is_ok());

        server.shutdown().await;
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

    async fn wait_for_shard_leader(
        client: &HomeKvClient,
        shard_id: u16,
        exclude: Option<u64>,
        timeout: Duration,
    ) -> u64 {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if let Ok(snap) = client.topology().await {
                if let Some(info) = snap.shards.iter().find(|s| s.shard_id == shard_id) {
                    if let Some(leader) = info.leader_hint {
                        if exclude != Some(leader) {
                            return leader;
                        }
                    }
                }
            }
            if tokio::time::Instant::now() >= deadline {
                panic!("timed out waiting for shard {shard_id} leader (exclude={exclude:?})");
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    async fn wait_for_set(client: &HomeKvClient, key: &[u8], value: &[u8], timeout: Duration) {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            match client
                .execute_command(DataCommand::Set {
                    key: key.to_vec(),
                    value: value.to_vec(),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                })
                .await
            {
                Ok(DataResponse::Mutation(m)) if m.applied => return,
                _ if tokio::time::Instant::now() < deadline => {
                    let _ = client.refresh_topology(None).await;
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                other => panic!("failed to write key {key:?}: {other:?}"),
            }
        }
    }

    async fn wait_for_get_eq(
        client: &HomeKvClient,
        key: &[u8],
        expected: &[u8],
        timeout: Duration,
    ) {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            match client.get_bytes(key).await {
                Ok(Some(v)) if v == expected => return,
                Ok(Some(v)) => {
                    panic!("STALE/DIVERGENT READ for {key:?}: expected {expected:?}, got {v:?}")
                }
                _ if tokio::time::Instant::now() < deadline => {
                    let _ = client.refresh_topology(None).await;
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                other => panic!("failed to read key {key:?}: {other:?}"),
            }
        }
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn raft_multiprocess_3node_tcp_failover_and_catchup() {
        let temp = TempDir::new("raft-3proc");
        let cluster_id = "homekv-c1-e2e001";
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
        let all_endpoints: Vec<String> = specs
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
        for spec in &specs {
            let guard = children.get_mut(&spec.id).unwrap();
            wait_for_ready(guard, spec.metrics_port, Duration::from_secs(20));
        }

        // Verify fixed 31-series Prometheus output on all 3 processes.
        for spec in &specs {
            let (code, body) = http_get(spec.metrics_port, "/metrics").expect("GET /metrics");
            assert_eq!(code, 200);
            assert_eq!(count_metric_series(&body), 31);
        }

        let client = HomeKvClient::connect(
            ClientConfig::new(all_endpoints.clone()).with_retry_policy(generous_retry_policy()),
        )
        .await
        .expect("connect HomeKvClient");

        let leader_before = wait_for_shard_leader(&client, 0, None, Duration::from_secs(20)).await;
        let _s1_leader = wait_for_shard_leader(&client, 1, None, Duration::from_secs(20)).await;

        let k0_pre = key_for_shard(0, "c1-s0-pre");
        let k1_pre = key_for_shard(1, "c1-s1-pre");
        wait_for_set(&client, &k0_pre, b"val-s0-pre", Duration::from_secs(15)).await;
        wait_for_set(&client, &k1_pre, b"val-s1-pre", Duration::from_secs(15)).await;
        wait_for_get_eq(&client, &k0_pre, b"val-s0-pre", Duration::from_secs(10)).await;
        wait_for_get_eq(&client, &k1_pre, b"val-s1-pre", Duration::from_secs(10)).await;

        // SIGKILL the shard 0 leader.
        let mut killed_guard = children.remove(&leader_before).expect("leader process");
        let kill_status = killed_guard.signal_and_wait(libc::SIGKILL, Duration::from_secs(5));
        assert!(kill_status.is_some(), "SIGKILL must terminate leader");

        let survivor_endpoints: Vec<String> = specs
            .iter()
            .filter(|s| s.id != leader_before)
            .map(|s| format!("127.0.0.1:{}", s.compact_port))
            .collect();
        let survivor_client = HomeKvClient::connect(
            ClientConfig::new(survivor_endpoints).with_retry_policy(generous_retry_policy()),
        )
        .await
        .expect("connect survivor client");

        let leader_after = wait_for_shard_leader(
            &survivor_client,
            0,
            Some(leader_before),
            Duration::from_secs(20),
        )
        .await;
        assert_ne!(leader_after, leader_before);

        // Surviving quorum preserves pre-kill committed keys and accepts fresh writes.
        wait_for_get_eq(
            &survivor_client,
            &k0_pre,
            b"val-s0-pre",
            Duration::from_secs(15),
        )
        .await;
        wait_for_get_eq(
            &survivor_client,
            &k1_pre,
            b"val-s1-pre",
            Duration::from_secs(15),
        )
        .await;
        let k0_post = key_for_shard(0, "c1-s0-post");
        let k1_post = key_for_shard(1, "c1-s1-post");
        wait_for_set(
            &survivor_client,
            &k0_post,
            b"val-s0-post",
            Duration::from_secs(15),
        )
        .await;
        wait_for_set(
            &survivor_client,
            &k1_post,
            b"val-s1-post",
            Duration::from_secs(15),
        )
        .await;

        // Restart the killed node with its original data dir and ports and verify catch-up.
        let restarted_spec = specs.iter().find(|s| s.id == leader_before).unwrap();
        let mut restarted_guard =
            spawn_raft_node(restarted_spec, &raft_peers, &raft_data_peers, cluster_id);
        wait_for_ready(
            &mut restarted_guard,
            restarted_spec.metrics_port,
            Duration::from_secs(20),
        );
        children.insert(leader_before, restarted_guard);

        let k0_after_restart = key_for_shard(0, "c1-s0-restart");
        wait_for_set(
            &survivor_client,
            &k0_after_restart,
            b"val-s0-restart",
            Duration::from_secs(15),
        )
        .await;

        // Query restarted node directly: it must converge to the live cluster topology and serve
        // linearizable reads (either directly or via redirect) with all committed keys intact.
        let restarted_client = HomeKvClient::connect(
            ClientConfig::new(vec![format!("127.0.0.1:{}", restarted_spec.compact_port)])
                .with_retry_policy(generous_retry_policy()),
        )
        .await
        .expect("connect restarted client");
        let _restarted_sees_leader =
            wait_for_shard_leader(&restarted_client, 0, None, Duration::from_secs(15)).await;
        wait_for_get_eq(
            &restarted_client,
            &k0_pre,
            b"val-s0-pre",
            Duration::from_secs(15),
        )
        .await;
        wait_for_get_eq(
            &restarted_client,
            &k0_post,
            b"val-s0-post",
            Duration::from_secs(15),
        )
        .await;
        wait_for_get_eq(
            &restarted_client,
            &k0_after_restart,
            b"val-s0-restart",
            Duration::from_secs(15),
        )
        .await;
        let seen_ids: BTreeSet<u64> = children.keys().copied().collect();
        assert_eq!(seen_ids, BTreeSet::from([1, 2, 3]));

        // Clean SIGTERM shutdown across all 3 OS processes (exit code 0).
        for (id, mut guard) in children {
            let status = guard
                .signal_and_wait(libc::SIGTERM, Duration::from_secs(15))
                .expect("SIGTERM exit status");
            assert_eq!(
                status.code(),
                Some(0),
                "node {id} exited non-zero on SIGTERM: {status:?}"
            );
        }
    }
}

#[cfg(feature = "cluster-actor")]
mod actor_e2e {
    use std::collections::BTreeSet;
    use std::sync::Arc;
    use std::time::Duration;

    use homekv::cluster::actor::consensus::reconfig_guard_wait_ms;
    use homekv::cluster::actor::{
        ActorClusterMesh, ActorClusterMetricsSnapshot, ActorClusterNode, ActorNodeConfig,
        ActorRoutingPolicy, ReplicationConfig, ShardPlacementTable, TopologyLocation,
    };
    use homekv::cluster::sim::actor_cluster::{
        run_joint_reconfig_simulation, verify_reconfig_mutation, ReconfigScenario,
    };
    use homekv::cluster::sim::VoprBugMutation;
    use homekv::cluster::ClusterNodeId;
    use homekv::data_model::{DataCommand, DataResponse, SetCondition, TtlSpec};
    use homekv::storage::shard_for_key;

    fn find_key_for_primary(
        placement: &ShardPlacementTable,
        primary: ClusterNodeId,
        prefix: &str,
    ) -> (u16, Vec<u8>) {
        for i in 0..50_000u32 {
            let key = format!("{prefix}-{i}").into_bytes();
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

    async fn put_linearizable(node: &ActorClusterNode, key: &[u8], value: &[u8]) {
        let resp = node
            .execute(
                None,
                DataCommand::Set {
                    key: key.to_vec(),
                    value: value.to_vec(),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                },
            )
            .await
            .expect("actor execute")
            .expect("data ok");
        assert!(matches!(resp, DataResponse::Mutation(m) if m.applied));
    }

    async fn get_linearizable(node: &ActorClusterNode, key: &[u8]) -> Option<Vec<u8>> {
        match node
            .execute(None, DataCommand::Get { key: key.to_vec() })
            .await
            .expect("actor get")
            .expect("data ok")
        {
            DataResponse::OptBytes(v) => v,
            other => panic!("unexpected get response: {other:?}"),
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn actor_n5_rf3_expand_transfer_drain_and_learner_barrier() {
        // 1. Live expand 3 -> 5 across 3 AZs (RF=3) preserving committed keys.
        let cluster_id = *b"homekv-c1-act5az";
        let mut nodes = vec![
            start_actor_node(1, cluster_id, "us-east-1", "us-east-1a", 24000).await,
            start_actor_node(2, cluster_id, "us-east-1", "us-east-1b", 24000).await,
            start_actor_node(3, cluster_id, "us-east-1", "us-east-1c", 24000).await,
        ];
        ActorClusterMesh::form(&nodes, Duration::from_secs(5))
            .await
            .expect("form initial RF=3 3-AZ mesh");

        let pre_keys: Vec<(Vec<u8>, Vec<u8>)> = (0..6u32)
            .map(|i| {
                (
                    format!("pre-exp-k-{i}").into_bytes(),
                    format!("pre-exp-v-{i}").into_bytes(),
                )
            })
            .collect();
        for (k, v) in &pre_keys {
            put_linearizable(&nodes[0], k, v).await;
        }

        // Expand live 3 -> 5 adding nodes 4 and 5 across AZs.
        nodes.push(start_actor_node(4, cluster_id, "us-east-1", "us-east-1a", 24000).await);
        nodes.push(start_actor_node(5, cluster_id, "us-east-1", "us-east-1b", 24000).await);
        ActorClusterMesh::form(&nodes, Duration::from_secs(5))
            .await
            .expect("expand mesh 3 -> 5");

        for (k, v) in &pre_keys {
            assert_eq!(get_linearizable(&nodes[4], k).await, Some(v.clone()));
        }

        // 2. Choose a shard owned by primary 1 whose old voters omit a peer (N=5, RF=3),
        //    write a key, transfer primary via Joint + learner catch-up + ceil(L+DELTA).
        let placement = nodes[0].placement();
        let (shard_id, transfer_key) = find_key_for_primary(&placement, 1, "c1-xfer");
        let old_voters = placement.voter_set_for(shard_id);
        let target_node_id = (1u64..=5)
            .find(|id| !old_voters.contains(id))
            .expect("N=5, RF=3 has non-voter peer");

        put_linearizable(&nodes[0], &transfer_key, b"before-transfer").await;
        let started = tokio::time::Instant::now();
        nodes[0]
            .transfer_shard_primary(shard_id, target_node_id)
            .await
            .expect("transfer_shard_primary succeeds");
        assert!(
            started.elapsed() >= Duration::from_millis(reconfig_guard_wait_ms()),
            "transfer_shard_primary must wait out ceil(L + DELTA)"
        );
        for node in &nodes {
            assert_eq!(
                node.placement().primary_replica_for(shard_id),
                Some(target_node_id),
                "node {} primary view diverged after transfer",
                node.node_id()
            );
        }

        let target = &nodes[(target_node_id - 1) as usize];
        assert_eq!(
            get_linearizable(target, &transfer_key).await,
            Some(b"before-transfer".to_vec())
        );
        put_linearizable(target, &transfer_key, b"after-transfer").await;

        // 3. Controlled drain_and_handoff() on target_node_id.
        target
            .drain_and_handoff()
            .await
            .expect("drain_and_handoff succeeds");
        let survivor = nodes
            .iter()
            .find(|n| n.node_id() != target_node_id)
            .expect("survivor");
        survivor
            .wait_for_max_members(4, Duration::from_secs(5))
            .await
            .expect("survivor observes drained departure");
        assert_eq!(
            get_linearizable(survivor, &transfer_key).await,
            Some(b"after-transfer".to_vec())
        );
        for (k, v) in &pre_keys {
            assert_eq!(get_linearizable(survivor, k).await, Some(v.clone()));
        }
        put_linearizable(survivor, &transfer_key, b"after-drain").await;
        assert_eq!(
            get_linearizable(survivor, &transfer_key).await,
            Some(b"after-drain".to_vec())
        );
        assert_eq!(ActorClusterMetricsSnapshot::SERIES_COUNT, 24);

        for n in nodes {
            n.shutdown().await.unwrap();
        }

        // 4. Learner catch-up barrier MUST reject premature FinalizeReconfig fail-closed.
        let barrier_cluster = *b"homekv-c1-barrie";
        let bnodes = vec![
            start_actor_node(1, barrier_cluster, "us-east-1", "a", 24100).await,
            start_actor_node(2, barrier_cluster, "us-east-1", "b", 24100).await,
            start_actor_node(3, barrier_cluster, "us-east-1", "c", 24100).await,
        ];
        ActorClusterMesh::form(&bnodes, Duration::from_secs(5))
            .await
            .expect("form barrier test mesh");
        let old_v: BTreeSet<ClusterNodeId> = [1, 2, 3].into_iter().collect();
        let new_v: BTreeSet<ClusterNodeId> = [3, 4, 5].into_iter().collect();
        bnodes[0]
            .begin_shard_reconfig(0, 10, old_v, new_v)
            .await
            .expect("enter joint with uncaught learners 4 and 5");
        assert!(
            bnodes[0].finalize_shard_reconfig(0, 10).await.is_err(),
            "premature finalize before learner catch-up must fail closed"
        );
        for n in bnodes {
            n.shutdown().await.unwrap();
        }
    }

    #[test]
    fn actor_reconfig_vopr_scenarios_and_mutation_gate() {
        assert_eq!(VoprBugMutation::ALL.len(), 6);
        assert_eq!(VoprBugMutation::RECONFIG_ALL.len(), 1);
        assert_eq!(VoprBugMutation::ALL_WITH_RECONFIG.len(), 7);

        for (idx, scenario) in ReconfigScenario::ALL.iter().enumerate() {
            for seed_offset in 0..8u64 {
                let seed = 9_000 + (idx as u64) * 100 + seed_offset;
                let report = run_joint_reconfig_simulation(seed, *scenario, None)
                    .expect("joint reconfig simulation");
                assert!(
                    report.violations.is_empty(),
                    "unexpected violations for {scenario:?} seed {seed}: {:?}",
                    report.violations
                );
                assert_eq!(report.lin_history.status_kw, ":linearizable");
            }
        }

        let caught = verify_reconfig_mutation(32).expect("verify_reconfig_mutation");
        assert!(caught.caught, "mutation must be caught in <= 32 seeds");
        assert!(caught.seeds_to_catch >= 1 && caught.seeds_to_catch <= 32);
        assert_eq!(caught.mutation_kw, ":skip-joint-quorum-on-reconfig");
    }
}
