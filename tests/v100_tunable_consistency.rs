#![cfg(feature = "cluster-actor")]

//! Integration tests for Spec 0017: `--consistency {strong,eventual}`,
//! fail-closed CLI validation, `AdminStatusResponse.consistency` (tag 10),
//! `GET /v1/admin/status`, `hkvctl admin status`, `RF=3` eventual convergence,
//! HLC LWW tie-breaking, node-failure survival, and `FastReplHub` mTLS isolation.

use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use homekv::cluster::actor::{
    ActorClusterMesh, ActorClusterNode, ActorFormationMode, ActorNodeConfig,
    ActorPersistenceConfig, ActorQuicRemotingConfig, ActorQuicTlsMode, ClusterWireMessage,
    ReadConsistency, ReplicaEntryReadWire, ReplicaSpreadPolicy, ReplicaStamp, ReplicationConfig,
    TopologyLocation, WriteConsistency,
};
use homekv::data_model::{
    DataCommand, DataResponse, DataValue, DeleteCondition, EntryRecord, SetCondition, TtlSpec,
};
use homekv::storage::shard_for_key;
use rcgen::{
    BasicConstraints, CertificateParams, DistinguishedName, DnType, ExtendedKeyUsagePurpose, IsCa,
    Issuer, KeyPair, KeyUsagePurpose, SanType,
};
use serde_json::Value;
use tellus::cluster::transport::QuicConfig;

#[allow(dead_code, clippy::all)]
mod homekv_v1 {
    tonic::include_proto!("homekv.v1");
}

use homekv_v1::home_kv_service_client::HomeKvServiceClient;
use homekv_v1::{AdminStatusRequest, GetRequest, SetRequest};

const HOMEKV_BIN: &str = env!("CARGO_BIN_EXE_homekv");
const HKVCTL_BIN: &str = env!("CARGO_BIN_EXE_hkvctl");

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(prefix: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock")
            .as_nanos();
        let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let path = std::env::temp_dir().join(format!("homekv-tc-{prefix}-{pid}-{nanos}-{seq}"));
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
    fn spawn(cmd: &mut Command) -> Self {
        Self {
            child: Some(cmd.spawn().expect("spawn child process")),
        }
    }

    fn shutdown_sigterm(&mut self) -> i32 {
        let mut child = match self.child.take() {
            Some(c) => c,
            None => return 0,
        };
        #[cfg(unix)]
        unsafe {
            libc::kill(child.id() as libc::pid_t, libc::SIGTERM);
        }
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if let Some(status) = child.try_wait().expect("try_wait") {
                return status.code().unwrap_or(-1);
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        let _ = child.kill();
        child.wait().ok().and_then(|s| s.code()).unwrap_or(-1)
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if self.child.is_some() {
            let _ = self.shutdown_sigterm();
        }
    }
}

fn free_tcp_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .expect("bind tcp")
        .local_addr()
        .expect("local addr")
        .port()
}

fn free_udp_port() -> u16 {
    UdpSocket::bind("127.0.0.1:0")
        .expect("bind udp")
        .local_addr()
        .expect("local addr")
        .port()
}

fn http_get(port: u16, path: &str) -> std::io::Result<(u16, String)> {
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let mut s = TcpStream::connect_timeout(&addr, Duration::from_secs(2))?;
    s.set_read_timeout(Some(Duration::from_secs(5)))?;
    s.set_write_timeout(Some(Duration::from_secs(5)))?;
    let req = format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");
    s.write_all(req.as_bytes())?;
    let mut buf = Vec::new();
    s.read_to_end(&mut buf)?;
    let text = String::from_utf8_lossy(&buf).into_owned();
    let (head, body) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
    let code = head
        .lines()
        .next()
        .unwrap_or("")
        .split_whitespace()
        .nth(1)
        .and_then(|c| c.parse::<u16>().ok())
        .unwrap_or(0);
    Ok((code, body.to_string()))
}

fn wait_ready(metrics_port: u16, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Ok((200, _)) = http_get(metrics_port, "/readyz") {
            return;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("server on metrics_port={metrics_port} did not become ready within {timeout:?}");
}

fn run_hkvctl(args: &[&str]) -> Output {
    Command::new(HKVCTL_BIN)
        .args(args)
        .output()
        .expect("run hkvctl")
}

fn parse_metric_value(body: &str, name: &str) -> Option<f64> {
    for line in body.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let mut parts = trimmed.split_whitespace();
        let metric = parts.next()?;
        let val = parts.next()?;
        if metric == name {
            return val.parse::<f64>().ok();
        }
    }
    None
}

fn der_to_pem(label: &str, der: &[u8]) -> String {
    const TABLE: &[u8; 64] =
        b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut b64 = String::with_capacity((der.len() + 2) / 3 * 4);
    let mut i = 0;
    while i < der.len() {
        let b0 = der[i];
        let b1 = if i + 1 < der.len() { der[i + 1] } else { 0 };
        let b2 = if i + 2 < der.len() { der[i + 2] } else { 0 };
        let n = (u32::from(b0) << 16) | (u32::from(b1) << 8) | u32::from(b2);
        b64.push(TABLE[((n >> 18) & 0x3F) as usize] as char);
        b64.push(TABLE[((n >> 12) & 0x3F) as usize] as char);
        if i + 1 < der.len() {
            b64.push(TABLE[((n >> 6) & 0x3F) as usize] as char);
        } else {
            b64.push('=');
        }
        if i + 2 < der.len() {
            b64.push(TABLE[(n & 0x3F) as usize] as char);
        } else {
            b64.push('=');
        }
        i += 3;
    }
    let mut out = format!("-----BEGIN {label}-----\n");
    for chunk in b64.as_bytes().chunks(64) {
        out.push_str(std::str::from_utf8(chunk).expect("ascii b64"));
        out.push('\n');
    }
    out.push_str(&format!("-----END {label}-----\n"));
    out
}

fn write_test_mtls_certs(dir: &Path) -> (PathBuf, PathBuf, PathBuf) {
    let mut ca_params = CertificateParams::new(Vec::<String>::new()).expect("ca params");
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    let mut ca_dn = DistinguishedName::new();
    ca_dn.push(DnType::CommonName, "homekv-tc-test-ca");
    ca_params.distinguished_name = ca_dn;
    let ca_key = KeyPair::generate().expect("ca key");
    let ca_cert = ca_params.self_signed(&ca_key).expect("ca cert");
    let ca_pem = der_to_pem("CERTIFICATE", ca_cert.der().as_ref());
    let issuer = Issuer::new(ca_params, ca_key);

    let mut srv_params = CertificateParams::new(vec!["localhost".to_string()]).expect("srv params");
    srv_params
        .subject_alt_names
        .push(SanType::IpAddress("127.0.0.1".parse().unwrap()));
    let mut srv_dn = DistinguishedName::new();
    srv_dn.push(DnType::CommonName, "homekv-tc-node-1");
    srv_params.distinguished_name = srv_dn;
    srv_params.key_usages = vec![
        KeyUsagePurpose::DigitalSignature,
        KeyUsagePurpose::KeyEncipherment,
    ];
    srv_params.extended_key_usages = vec![
        ExtendedKeyUsagePurpose::ServerAuth,
        ExtendedKeyUsagePurpose::ClientAuth,
    ];
    let srv_key = KeyPair::generate().expect("srv key");
    let srv_cert = srv_params.signed_by(&srv_key, &issuer).expect("srv cert");

    let ca_path = dir.join("ca.pem");
    let cert_path = dir.join("node.pem");
    let key_path = dir.join("node.key");
    fs::write(&ca_path, ca_pem).expect("write ca");
    fs::write(&cert_path, der_to_pem("CERTIFICATE", srv_cert.der().as_ref())).expect("write cert");
    fs::write(&key_path, der_to_pem("PRIVATE KEY", &srv_key.serialize_der())).expect("write key");
    (cert_path, key_path, ca_path)
}

#[test]
fn homekv_default_and_explicit_strong_consistency_admin_and_hkvctl() {
    let rt = tokio::runtime::Runtime::new().expect("tokio rt");
    for extra in [vec![], vec!["--consistency", "strong"]] {
        let grpc_port = free_tcp_port();
        let data_port = free_tcp_port();
        let metrics_port = free_tcp_port();
        let gossip_port = free_udp_port();
        let mut cmd = Command::new(HOMEKV_BIN);
        cmd.args([
            "--cluster_mode",
            "single",
            "--host",
            "127.0.0.1",
            "--port",
            &grpc_port.to_string(),
            "--data_port",
            &data_port.to_string(),
            "--metrics_port",
            &metrics_port.to_string(),
            "--gossip_port",
            &gossip_port.to_string(),
        ])
        .args(&extra)
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
        let mut srv = ChildGuard::spawn(&mut cmd);
        wait_ready(metrics_port, Duration::from_secs(15));

        let (code, body) = http_get(metrics_port, "/v1/admin/status").expect("http admin status");
        assert_eq!(code, 200);
        let parsed: Value = serde_json::from_str(&body).expect("json");
        assert_eq!(parsed["mode"], "single");
        assert_eq!(parsed["consistency"], "strong");

        let grpc_url = format!("http://127.0.0.1:{grpc_port}");
        let grpc_consistency = rt.block_on(async {
            let mut client = HomeKvServiceClient::connect(grpc_url).await.expect("grpc connect");
            client
                .admin_status(AdminStatusRequest {})
                .await
                .expect("grpc admin_status")
                .into_inner()
                .consistency
        });
        assert_eq!(grpc_consistency, "strong");

        let m_addr = format!("127.0.0.1:{metrics_port}");
        let g_addr = format!("127.0.0.1:{grpc_port}");
        for args in [
            vec!["--metrics-addr", &m_addr, "admin", "status"],
            vec!["--grpc-addr", &g_addr, "admin", "status"],
        ] {
            let out = run_hkvctl(&args);
            assert!(
                out.status.success(),
                "hkvctl {:?} failed: {}",
                args,
                String::from_utf8_lossy(&out.stderr)
            );
            let v: Value = serde_json::from_slice(&out.stdout).expect("hkvctl json");
            assert_eq!(v["consistency"], "strong", "args={args:?}");
        }

        let exit_code = srv.shutdown_sigterm();
        assert_eq!(exit_code, 0, "expected clean SIGTERM exit for extra={extra:?}");
    }
}

#[test]
fn homekv_cli_fail_closed_consistency_rejections() {
    let cases: &[(&str, &[&str])] = &[
        (
            "raft-with-eventual",
            &["--cluster_mode", "raft", "--consistency", "eventual"],
        ),
        (
            "placement-with-eventual",
            &["--placement", "--consistency", "eventual"],
        ),
        (
            "single-with-eventual",
            &["--cluster_mode", "single", "--consistency", "eventual"],
        ),
        (
            "strong-conflict-write-one",
            &[
                "--cluster_mode",
                "actor",
                "--consistency",
                "strong",
                "--actor_write_consistency",
                "one",
            ],
        ),
        (
            "strong-conflict-read-local-one",
            &[
                "--cluster_mode",
                "actor",
                "--consistency",
                "strong",
                "--actor_read_consistency",
                "local-one",
            ],
        ),
        (
            "eventual-conflict-write-linearizable",
            &[
                "--cluster_mode",
                "actor",
                "--consistency",
                "eventual",
                "--actor_write_consistency",
                "linearizable",
            ],
        ),
        (
            "eventual-conflict-read-linearizable",
            &[
                "--cluster_mode",
                "actor",
                "--consistency",
                "eventual",
                "--actor_read_consistency",
                "linearizable",
            ],
        ),
    ];

    for (label, extra) in cases {
        // Bind deliberately unused ephemeral ports while checking pre-bind failure.
        let grpc_p = free_tcp_port();
        let data_p = free_tcp_port();
        let metrics_p = free_tcp_port();
        let gossip_p = free_udp_port();
        let out = Command::new(HOMEKV_BIN)
            .args([
                "--host",
                "127.0.0.1",
                "--port",
                &grpc_p.to_string(),
                "--data_port",
                &data_p.to_string(),
                "--metrics_port",
                &metrics_p.to_string(),
                "--gossip_port",
                &gossip_p.to_string(),
            ])
            .args(*extra)
            .output()
            .expect("run homekv");
        assert!(
            !out.status.success(),
            "case {label} unexpectedly succeeded: stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("--consistency") || stderr.contains("consistency"),
            "case {label} stderr did not mention consistency: {stderr}"
        );
    }
}

#[test]
fn homekv_eventual_binary_cluster_admin_status_and_hkvctl() {
    let specs: Vec<(u64, u16, u16, u16, u16, u16, &str)> = ["az-a", "az-b", "az-c"]
        .into_iter()
        .enumerate()
        .map(|(i, az)| {
            (
                (i + 1) as u64,
                free_tcp_port(),
                free_tcp_port(),
                free_tcp_port(),
                free_udp_port(),
                free_udp_port(),
                az,
            )
        })
        .collect();
    let seeds = specs
        .iter()
        .map(|s| format!("127.0.0.1:{}", s.4))
        .collect::<Vec<_>>()
        .join(",");

    let tmp = TempDir::new("ev-bin-logs");
    let mut guards = Vec::new();
    let mut log_paths = Vec::new();
    for &(id, grpc_p, data_p, metrics_p, quic_p, gossip_p, az) in &specs {
        let log_path = tmp.path().join(format!("node-{id}.stderr"));
        let log_file = fs::File::create(&log_path).expect("create stderr log");
        log_paths.push(log_path);
        let mut cmd = Command::new(HOMEKV_BIN);
        cmd.args([
            "--cluster_mode",
            "actor",
            "--consistency",
            "eventual",
            "--host",
            "127.0.0.1",
            "--port",
            &grpc_p.to_string(),
            "--data_port",
            &data_p.to_string(),
            "--metrics_port",
            &metrics_p.to_string(),
            "--gossip_port",
            &gossip_p.to_string(),
            "--actor_node_id",
            &id.to_string(),
            "--actor_bind",
            &format!("127.0.0.1:{quic_p}"),
            "--actor_seeds",
            &seeds,
            "--actor_min_nodes",
            "3",
            "--actor_rf",
            "3",
            "--actor_region",
            "local",
            "--actor_zone",
            az,
            "--actor_insecure_dev_tls",
            "--actor_ephemeral_memory",
            "--actor_cluster_id",
            "homekv-tc-bin001",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::from(log_file));
        guards.push(ChildGuard::spawn(&mut cmd));
    }

    for (idx, &(_, _, _, metrics_p, _, _, _)) in specs.iter().enumerate() {
        let deadline = Instant::now() + Duration::from_secs(20);
        let mut ready = false;
        while Instant::now() < deadline {
            if let Ok((200, _)) = http_get(metrics_p, "/readyz") {
                ready = true;
                break;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        if !ready {
            let logs = log_paths
                .iter()
                .enumerate()
                .map(|(i, p)| format!("--- node {} ---\n{}", i + 1, fs::read_to_string(p).unwrap_or_default()))
                .collect::<Vec<_>>()
                .join("\n");
            panic!("node {} metrics_port={metrics_p} not ready:\n{logs}", idx + 1);
        }
    }

    let rt = tokio::runtime::Runtime::new().expect("tokio rt");
    for &(id, grpc_p, _, metrics_p, _, _, _) in &specs {
        let (code, body) = http_get(metrics_p, "/v1/admin/status").expect("admin status");
        assert_eq!(code, 200);
        let parsed: Value = serde_json::from_str(&body).expect("json");
        assert_eq!(parsed["mode"], "actor", "node {id}");
        assert_eq!(parsed["consistency"], "eventual", "node {id}");

        let grpc_url = format!("http://127.0.0.1:{grpc_p}");
        let grpc_c = rt.block_on(async {
            let mut client = HomeKvServiceClient::connect(grpc_url).await.expect("connect");
            client
                .admin_status(AdminStatusRequest {})
                .await
                .expect("grpc admin_status")
                .into_inner()
                .consistency
        });
        assert_eq!(grpc_c, "eventual", "node {id}");

        let m_addr = format!("127.0.0.1:{metrics_p}");
        let g_addr = format!("127.0.0.1:{grpc_p}");
        for args in [
            vec!["--metrics-addr", &m_addr, "admin", "status"],
            vec!["--grpc-addr", &g_addr, "admin", "status"],
        ] {
            let out = run_hkvctl(&args);
            assert!(
                out.status.success(),
                "node {id} hkvctl {:?} failed: {}",
                args,
                String::from_utf8_lossy(&out.stderr)
            );
            let v: Value = serde_json::from_slice(&out.stdout).expect("hkvctl json");
            assert_eq!(v["consistency"], "eventual", "node {id} args={args:?}");
        }
    }

    // Wait for full-mesh AnnouncePeer settlement before issuing steady-state writes
    // so the test exercises AsyncReplicationBatcher delta syncs (not only initial join snapshots).
    let mesh_deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let all_announced = specs.iter().all(|&(_, _, _, mp, _, _, _)| {
            http_get(mp, "/metrics")
                .ok()
                .and_then(|(_, b)| parse_metric_value(&b, "homekv_actor_peer_announcements_total"))
                .unwrap_or(0.0)
                >= 2.0
        });
        if all_announced {
            break;
        }
        assert!(Instant::now() < mesh_deadline, "peers did not announce full mesh");
        std::thread::sleep(Duration::from_millis(25));
    }
    std::thread::sleep(Duration::from_millis(100));

    // Issue writes across node 1 and confirm replication + zero lease reads across RF=3.
    let g1 = format!("http://127.0.0.1:{}", specs[0].1);
    rt.block_on(async {
        let mut client = HomeKvServiceClient::connect(g1).await.expect("connect n1");
        for i in 0..32u32 {
            let key = format!("tc-bin-k-{i}").into_bytes();
            let val = format!("tc-bin-v-{i}").into_bytes();
            client
                .set(SetRequest {
                    key,
                    value: val,
                    ttl: None,
                    condition: None,
                    return_prev: false,
                    token: None,
                })
                .await
                .expect("set succeeds");
        }
    });

    // Wait for async batch flushes (2 ms cadence) to apply across all 3 nodes.
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut total_syncs = 0.0;
    while Instant::now() < deadline {
        total_syncs = 0.0;
        let mut total_leases = 0.0;
        for &(_, _, _, metrics_p, _, _, _) in &specs {
            let (st, mbody) = http_get(metrics_p, "/metrics").expect("metrics");
            assert_eq!(st, 200);
            total_syncs +=
                parse_metric_value(&mbody, "homekv_actor_replica_syncs_applied_total").unwrap_or(0.0);
            total_leases +=
                parse_metric_value(&mbody, "homekv_actor_local_lease_reads_total").unwrap_or(0.0);
        }
        assert_eq!(total_leases, 0.0, "eventual mode must never count local lease reads");
        if total_syncs >= 64.0 {
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    if total_syncs < 64.0 {
        let diag = specs
            .iter()
            .enumerate()
            .map(|(i, &(_, _, _, mp, _, _, _))| {
                let m = http_get(mp, "/metrics").map(|(_, b)| b).unwrap_or_default();
                let actor_lines = m
                    .lines()
                    .filter(|l| l.starts_with("homekv_actor_"))
                    .collect::<Vec<_>>()
                    .join("\n");
                let err = fs::read_to_string(&log_paths[i]).unwrap_or_default();
                format!("=== node {} ===\n{actor_lines}\n--- stderr ---\n{err}", i + 1)
            })
            .collect::<Vec<_>>()
            .join("\n");
        panic!("expected >= 64 replica syncs across RF=3 for 32 writes, got {total_syncs}\n{diag}");
    }

    // Confirm reads succeed on every node (RF=3 owns every shard locally).
    for &(_, grpc_p, _, _, _, _, _) in &specs {
        let g = format!("http://127.0.0.1:{grpc_p}");
        rt.block_on(async {
            let mut client = HomeKvServiceClient::connect(g).await.expect("connect");
            for i in 0..32u32 {
                let key = format!("tc-bin-k-{i}").into_bytes();
                let expected = format!("tc-bin-v-{i}").into_bytes();
                let resp = client
                    .get(GetRequest { keys: vec![key] })
                    .await
                    .expect("get succeeds")
                    .into_inner();
                let entry = resp.entries.into_iter().next().expect("one entry");
                assert_eq!(entry.value.as_deref(), Some(expected.as_slice()), "tc-bin-k-{i}");
            }
        });
    }

    for mut guard in guards {
        assert_eq!(guard.shutdown_sigterm(), 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn actor_eventual_rf3_convergence_lww_and_node_failure_survival() {
    let cluster_id = *b"homekv-tc-mesh01";
    let mut nodes = Vec::new();
    for (id, az) in [(1u64, "az-a"), (2u64, "az-b"), (3u64, "az-c")] {
        let cfg = ActorNodeConfig {
            node_id: id,
            cluster_id,
            data_endpoint: format!("127.0.0.1:{}", 28000 + id),
            location: TopologyLocation::new("local", az),
            replication: ReplicationConfig {
                replication_factor: 3,
                spread_policy: ReplicaSpreadPolicy::RegionAndZoneSpread,
                write_consistency: WriteConsistency::One,
                read_consistency: ReadConsistency::LocalOne,
            },
            persistence: ActorPersistenceConfig::Memory {
                snapshot_every_n_events: std::num::NonZeroU64::new(1024),
            },
            shard_idle_passivation: None,
            remoting: None,
            ..ActorNodeConfig::default()
        };
        nodes.push(Arc::new(ActorClusterNode::start(cfg).await.expect("start node")));
    }
    ActorClusterMesh::form(&nodes, Duration::from_secs(5))
        .await
        .expect("form mesh");

    // 1. Write 24 keys across all 3 nodes (and delete 3) and confirm convergence.
    let mut expected: Vec<(Vec<u8>, Option<Vec<u8>>)> = Vec::new();
    for i in 0..24u32 {
        let key = format!("ev-conv-k-{i}").into_bytes();
        let val = format!("ev-conv-v-{i}").into_bytes();
        let writer = &nodes[(i as usize) % 3];
        let res = writer
            .execute(
                None,
                DataCommand::Set {
                    key: key.clone(),
                    value: val.clone(),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Keep,
                    return_prev: false,
                },
            )
            .await
            .expect("write ok")
            .expect("applied ok");
        assert!(matches!(res, DataResponse::Mutation(m) if m.applied));
        expected.push((key, Some(val)));
    }
    // Ensure initial SETs replicate and advance wall-clock ms before cross-node DEL
    // so DEL strictly happens-after SET under HLC LWW (avoiding concurrent write vs blind delete).
    for n in &nodes {
        n.flush_replication();
    }
    let set_deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let mut ready = true;
        for i in 0..3u32 {
            let key = format!("ev-conv-k-{i}").into_bytes();
            let val = format!("ev-conv-v-{i}").into_bytes();
            let writer = &nodes[((i + 1) as usize) % 3];
            let got = writer
                .execute(None, DataCommand::Get { key })
                .await
                .expect("pre-del get ok")
                .expect("pre-del data ok");
            if !matches!(got, DataResponse::OptBytes(Some(ref b)) if b == &val) {
                ready = false;
            }
        }
        if ready {
            break;
        }
        assert!(Instant::now() < set_deadline, "initial SETs did not replicate before DEL phase");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::sleep(Duration::from_millis(5)).await;

    for i in 0..3u32 {
        let key = format!("ev-conv-k-{i}").into_bytes();
        let writer = &nodes[((i + 1) as usize) % 3];
        writer
            .execute(
                None,
                DataCommand::Del {
                    key: key.clone(),
                    condition: DeleteCondition::Always,
                    return_prev: false,
                },
            )
            .await
            .expect("del ok")
            .expect("applied ok");
        expected[i as usize].1 = None;
    }

    for n in &nodes {
        n.flush_replication();
    }

    let deadline = Instant::now() + Duration::from_secs(5);
    let mut last_mismatch = String::new();
    loop {
        let mut all_match = true;
        for (k, exp) in &expected {
            for (ni, n) in nodes.iter().enumerate() {
                let got = n
                    .execute(None, DataCommand::Get { key: k.clone() })
                    .await
                    .expect("get ok")
                    .expect("data ok");
                let actual = match got {
                    DataResponse::OptBytes(b) => b,
                    other => panic!("unexpected response: {other:?}"),
                };
                if &actual != exp {
                    all_match = false;
                    last_mismatch = format!(
                        "node={ni} key={} exp={exp:?} actual={actual:?} syncs={:?}",
                        String::from_utf8_lossy(k),
                        nodes.iter().map(|x| x.metrics().replica_syncs_applied_total).collect::<Vec<_>>()
                    );
                }
            }
        }
        if all_match {
            break;
        }
        assert!(Instant::now() < deadline, "RF=3 replicas did not converge: {last_mismatch}");
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    let syncs: u64 = nodes
        .iter()
        .map(|n| n.metrics().replica_syncs_applied_total)
        .sum();
    let leases: u64 = nodes
        .iter()
        .map(|n| n.metrics().local_lease_reads_total)
        .sum();
    assert!(syncs >= 48, "expected >= 48 replica syncs applied, got {syncs}");
    assert_eq!(leases, 0, "LocalOne reads must keep local_lease_reads_total == 0");

    // 2. HLC LWW tie-break: same hlc_ts_ms, higher (origin_node_id, origin_seq) wins
    // regardless of arrival order, and lower stamp arriving late is ignored.
    let lww_key = b"ev-lww-tiebreak".to_vec();
    let lww_shard = shard_for_key(&lww_key).as_u16();
    let make_rec = |v: &[u8], ver: u64| {
        Some(EntryRecord {
            value: DataValue::Bytes(v.to_vec()),
            version: ver,
            expires_at_ms: None,
        })
    };
    let low_stamp = ReplicaStamp {
        hlc_ts_ms: 9_000_000_000_000,
        origin_node_id: 1,
        origin_seq: 1,
    };
    let mid_stamp = ReplicaStamp {
        hlc_ts_ms: 9_000_000_000_000,
        origin_node_id: 2,
        origin_seq: 1,
    };
    let high_stamp = ReplicaStamp {
        hlc_ts_ms: 9_000_000_000_000,
        origin_node_id: 2,
        origin_seq: 2,
    };

    // Node 0 receives high -> low -> mid (late stale messages must be dropped).
    nodes[0].node_ref().tell(ClusterWireMessage::ReplicateEntry {
        shard_id: lww_shard,
        epoch: 1,
        stamp: high_stamp,
        key: lww_key.clone(),
        record_bincode: ReplicaEntryReadWire::encode_record(&make_rec(b"winner-high", 3)),
        ack_to: None,
    });
    nodes[0].node_ref().tell(ClusterWireMessage::ReplicateEntry {
        shard_id: lww_shard,
        epoch: 1,
        stamp: low_stamp,
        key: lww_key.clone(),
        record_bincode: ReplicaEntryReadWire::encode_record(&make_rec(b"loser-low", 1)),
        ack_to: None,
    });
    nodes[0].node_ref().tell(ClusterWireMessage::ReplicateEntry {
        shard_id: lww_shard,
        epoch: 1,
        stamp: mid_stamp,
        key: lww_key.clone(),
        record_bincode: ReplicaEntryReadWire::encode_record(&make_rec(b"loser-mid", 2)),
        ack_to: None,
    });
    // Node 1 receives low -> mid -> high.
    nodes[1].node_ref().tell(ClusterWireMessage::ReplicateEntry {
        shard_id: lww_shard,
        epoch: 1,
        stamp: low_stamp,
        key: lww_key.clone(),
        record_bincode: ReplicaEntryReadWire::encode_record(&make_rec(b"loser-low", 1)),
        ack_to: None,
    });
    nodes[1].node_ref().tell(ClusterWireMessage::ReplicateEntry {
        shard_id: lww_shard,
        epoch: 1,
        stamp: mid_stamp,
        key: lww_key.clone(),
        record_bincode: ReplicaEntryReadWire::encode_record(&make_rec(b"loser-mid", 2)),
        ack_to: None,
    });
    nodes[1].node_ref().tell(ClusterWireMessage::ReplicateEntry {
        shard_id: lww_shard,
        epoch: 1,
        stamp: high_stamp,
        key: lww_key.clone(),
        record_bincode: ReplicaEntryReadWire::encode_record(&make_rec(b"winner-high", 3)),
        ack_to: None,
    });
    // Node 2 receives mid -> high -> low.
    nodes[2].node_ref().tell(ClusterWireMessage::ReplicateEntry {
        shard_id: lww_shard,
        epoch: 1,
        stamp: mid_stamp,
        key: lww_key.clone(),
        record_bincode: ReplicaEntryReadWire::encode_record(&make_rec(b"loser-mid", 2)),
        ack_to: None,
    });
    nodes[2].node_ref().tell(ClusterWireMessage::ReplicateEntry {
        shard_id: lww_shard,
        epoch: 1,
        stamp: high_stamp,
        key: lww_key.clone(),
        record_bincode: ReplicaEntryReadWire::encode_record(&make_rec(b"winner-high", 3)),
        ack_to: None,
    });
    nodes[2].node_ref().tell(ClusterWireMessage::ReplicateEntry {
        shard_id: lww_shard,
        epoch: 1,
        stamp: low_stamp,
        key: lww_key.clone(),
        record_bincode: ReplicaEntryReadWire::encode_record(&make_rec(b"loser-low", 1)),
        ack_to: None,
    });

    tokio::time::sleep(Duration::from_millis(100)).await;
    for (idx, n) in nodes.iter().enumerate() {
        let got = n
            .execute(None, DataCommand::Get { key: lww_key.clone() })
            .await
            .expect("get ok")
            .expect("data ok");
        assert!(
            matches!(got, DataResponse::OptBytes(Some(ref b)) if b == b"winner-high"),
            "node {idx} converged to wrong LWW value: {got:?}"
        );
    }
    assert!(
        nodes[0].metrics().replica_stale_syncs_ignored_total >= 2,
        "expected >= 2 stale syncs ignored on node 0, got {}",
        nodes[0].metrics().replica_stale_syncs_ignored_total
    );

    // 3. RF=3 node-failure survival: shut down node 3; surviving nodes 1 & 2 keep serving
    // reads and writes and converge across each other.
    nodes[2].shutdown().await.expect("shutdown node 3");
    let surv_key = b"ev-survive-write".to_vec();
    let surv_val = b"still-alive".to_vec();
    nodes[0]
        .execute(
            None,
            DataCommand::Set {
                key: surv_key.clone(),
                value: surv_val.clone(),
                condition: SetCondition::Always,
                ttl: TtlSpec::Keep,
                return_prev: false,
            },
        )
        .await
        .expect("write succeeds with node 3 down")
        .expect("applied");
    nodes[0].flush_replication();

    let surv_deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let r0 = nodes[0]
            .execute(None, DataCommand::Get { key: surv_key.clone() })
            .await
            .expect("n0 get")
            .expect("n0 ok");
        let r1 = nodes[1]
            .execute(None, DataCommand::Get { key: surv_key.clone() })
            .await
            .expect("n1 get")
            .expect("n1 ok");
        let ok = |r: &DataResponse| {
            matches!(r, DataResponse::OptBytes(Some(ref b)) if b == &surv_val)
        };
        if ok(&r0) && ok(&r1) {
            break;
        }
        assert!(Instant::now() < surv_deadline, "surviving nodes failed to converge");
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    // Existing data written before node 3 died remains readable on surviving nodes.
    let pre_res = nodes[1]
        .execute(None, DataCommand::Get { key: b"ev-conv-k-5".to_vec() })
        .await
        .expect("n1 pre-existing get")
        .expect("n1 ok");
    assert!(matches!(
        pre_res,
        DataResponse::OptBytes(Some(ref b)) if b == b"ev-conv-v-5"
    ));

    nodes[1].shutdown().await.expect("shutdown node 2");
    nodes[0].shutdown().await.expect("shutdown node 1");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn actor_mutual_tls_never_activates_fast_repl_hub() {
    let tmp = TempDir::new("mtls-fastrepl");
    let (cert_path, key_path, ca_path) = write_test_mtls_certs(tmp.path());
    let bind_addr: SocketAddr = format!("127.0.0.1:{}", free_udp_port()).parse().unwrap();
    let cfg = ActorNodeConfig {
        node_id: 1,
        cluster_id: *b"homekv-tc-mtls01",
        data_endpoint: format!("127.0.0.1:{}", free_tcp_port()),
        location: TopologyLocation::new("local", "az-a"),
        replication: ReplicationConfig {
            replication_factor: 1,
            spread_policy: ReplicaSpreadPolicy::RegionAndZoneSpread,
            write_consistency: WriteConsistency::One,
            read_consistency: ReadConsistency::LocalOne,
        },
        persistence: ActorPersistenceConfig::Memory {
            snapshot_every_n_events: std::num::NonZeroU64::new(1024),
        },
        shard_idle_passivation: None,
        remoting: Some(ActorQuicRemotingConfig {
            bind_addr,
            seeds: Vec::new(),
            formation: ActorFormationMode::FormNew,
            tls_mode: ActorQuicTlsMode::MutualTls(QuicConfig {
                bind_addr,
                cert_chain: cert_path,
                key: key_path,
                roots: ca_path,
                server_name: "localhost".to_string(),
            }),
        }),
        ..ActorNodeConfig::default()
    };

    let node = ActorClusterNode::start(cfg).await.expect("start mTLS eventual node");
    assert!(
        node.fast_repl_addr().is_none(),
        "FastReplHub plaintext TCP listener MUST stay disabled under ActorQuicTlsMode::MutualTls"
    );

    // Local EventualMemoryShard ops still function normally over mTLS config.
    node.execute(
        None,
        DataCommand::Set {
            key: b"mtls-k".to_vec(),
            value: b"mtls-v".to_vec(),
            condition: SetCondition::Always,
            ttl: TtlSpec::Keep,
            return_prev: false,
        },
    )
    .await
    .expect("set ok")
    .expect("applied");
    let got = node
        .execute(None, DataCommand::Get { key: b"mtls-k".to_vec() })
        .await
        .expect("get ok")
        .expect("data ok");
    assert!(matches!(
        got,
        DataResponse::OptBytes(Some(ref b)) if b == b"mtls-v"
    ));
    assert_eq!(node.metrics().local_lease_reads_total, 0);

    node.shutdown().await.expect("shutdown mTLS node");
}
