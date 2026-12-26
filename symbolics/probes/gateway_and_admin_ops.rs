#![cfg(all(feature = "cluster-actor", feature = "cluster-raft"))]

use std::collections::BTreeMap;
use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use homekv::cluster::actor::persistence::{
    shard_persistence_id, ActorWalConfig, ActorWalStore,
};
use homekv::cluster::actor::{
    ActorClusterMesh, ActorClusterMetricsSnapshot, ActorClusterNode, ActorNodeConfig,
    ActorRoutingPolicy, ReplicationConfig, TopologyLocation,
};
use homekv::cluster::sim::VoprBugMutation;
use homekv::data_model::{DataCommand, DataResponse, SetCondition, TtlSpec};
use homekv::data_plane::{
    decode_prefix_versioned, decode_response_v2, encode_request, encode_request_v2, CodecLimits,
    CodecLimitsV2, Request, RequestBody, RequestPayloadV2, RequestV2, ResponsePayloadV2, Status,
    TopologyNodeInfo, TopologyShardInfo, TopologySnapshot, FRAME_PREFIX_LEN, VERSION_V2,
};
use homekv::data_plane_adapter::ShardRequestHandler;
use homekv::data_plane_runtime::{DataPlaneV2MetricsSnapshot, RequestHandlerV2};
use homekv::resp_gateway::{spawn_resp_gateway, RespBackend, RespGatewayConfig, RespMode};
use homekv::storage::{shard_for_key, ShardStore};
use serde_json::Value;
use tellus::{EncodedEvent, EventStore, SchemaVersion, SeqNo};
use tonic::metadata::MetadataValue;

#[allow(dead_code, clippy::all)]
mod homekv_v1 {
    tonic::include_proto!("homekv.v1");
}

use homekv_v1::home_kv_service_client::HomeKvServiceClient;
use homekv_v1::{AdminStatusRequest, GetMetricsRequest, GetRequest, SetRequest};

const HOMEKV_BIN: &str = env!("CARGO_BIN_EXE_homekv");
const HKVWAL_BIN: &str = env!("CARGO_BIN_EXE_hkvwal");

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
        let path = std::env::temp_dir().join(format!("homekv-gw-probe-{prefix}-{pid}-{nanos}-{seq}"));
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

    fn try_wait(&mut self) -> std::io::Result<Option<std::process::ExitStatus>> {
        self.child.as_mut().expect("child running").try_wait()
    }

    #[cfg(unix)]
    fn shutdown_sigterm(&mut self) {
        if let Some(mut child) = self.child.take() {
            let pid = child.id() as libc::pid_t;
            unsafe {
                libc::kill(pid, libc::SIGTERM);
            }
            let deadline = Instant::now() + Duration::from_secs(10);
            while Instant::now() < deadline {
                if let Ok(Some(_)) = child.try_wait() {
                    return;
                }
                std::thread::sleep(Duration::from_millis(25));
            }
            let _ = child.kill();
            let _ = child.wait();
        }
    }

    #[cfg(not(unix))]
    fn shutdown_sigterm(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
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
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn free_udp_port() -> u16 {
    UdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn spawn_homekv(args: &[String]) -> ChildGuard {
    ChildGuard::new(
        Command::new(HOMEKV_BIN)
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn homekv"),
    )
}

fn raw_http(port: u16, req: &[u8]) -> std::io::Result<(u16, String)> {
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let mut s = TcpStream::connect_timeout(&addr, Duration::from_secs(2))?;
    s.set_read_timeout(Some(Duration::from_secs(5)))?;
    s.set_write_timeout(Some(Duration::from_secs(5)))?;
    s.write_all(req)?;
    s.shutdown(std::net::Shutdown::Write)?;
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

fn http_req(
    port: u16,
    method: &str,
    path: &str,
    bearer: Option<&str>,
    body: Option<&str>,
) -> (u16, String) {
    let mut req = format!("{method} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\n");
    if let Some(tok) = bearer {
        req.push_str(&format!("Authorization: Bearer {tok}\r\n"));
    }
    if let Some(b) = body {
        req.push_str("Content-Type: application/json\r\n");
        req.push_str(&format!("Content-Length: {}\r\n\r\n{b}", b.len()));
    } else {
        req.push_str("\r\n");
    }
    raw_http(port, req.as_bytes()).unwrap_or((0, String::new()))
}

fn wait_for_ready(guard: &mut ChildGuard, metrics_port: u16, bearer: Option<&str>) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        if let Ok(Some(st)) = guard.try_wait() {
            panic!("homekv exited early: {st}");
        }
        if http_req(metrics_port, "GET", "/readyz", bearer, None).0 == 200 {
            return;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("homekv on port {metrics_port} not ready");
}

fn count_series(body: &str) -> usize {
    body.lines()
        .filter(|l| {
            let t = l.trim();
            !t.is_empty() && !t.starts_with('#')
        })
        .count()
}

fn resp_cmd(parts: &[&[u8]]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", parts.len()).into_bytes();
    for p in parts {
        out.extend_from_slice(format!("${}\r\n", p.len()).as_bytes());
        out.extend_from_slice(p);
        out.extend_from_slice(b"\r\n");
    }
    out
}

fn send_resp(addr: SocketAddr, bytes: &[u8], wait_ms: u64) -> String {
    let mut s = TcpStream::connect_timeout(&addr, Duration::from_secs(2)).unwrap();
    s.set_read_timeout(Some(Duration::from_millis(wait_ms))).unwrap();
    s.write_all(bytes).unwrap();
    let mut out = Vec::new();
    let mut chunk = [0u8; 4096];
    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline {
        match s.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => out.extend_from_slice(&chunk[..n]),
            Err(e) if matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut) => break,
            Err(_) => break,
        }
    }
    String::from_utf8_lossy(&out).into_owned()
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

fn snapshot_tree(root: &Path) -> BTreeMap<String, (Vec<u8>, Option<SystemTime>)> {
    fn walk(base: &Path, cur: &Path, out: &mut BTreeMap<String, (Vec<u8>, Option<SystemTime>)>) {
        for entry in fs::read_dir(cur).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            let rel = path.strip_prefix(base).unwrap().to_string_lossy().into_owned();
            let meta = fs::symlink_metadata(&path).unwrap();
            if meta.is_dir() {
                out.insert(format!("{rel}/"), (Vec::new(), meta.modified().ok()));
                walk(base, &path, out);
            } else {
                out.insert(rel, (fs::read(&path).unwrap(), meta.modified().ok()));
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(root, root, &mut out);
    out
}

struct SharedFacts {
    formal_proofs: usize,
    formal_witnesses: usize,
    formal_mutants: usize,
    formal_total: usize,
    dp_series_count: usize,
    actor_series_count: usize,
    vopr_base_mutations_len: usize,
    protected_modules_present: usize,
    client_rs_present: usize,
    pinned_requirements_matched: usize,
}

fn inspect_shared_facts() -> SharedFacts {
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
        ("specs/0001-homekv-v1/requirements.md", "22f8d4163e3e022e68b1dbb36c376d842e5f7ab8"),
        ("specs/0005-three-node-openraft/requirements.md", "22839371d9f513a568609b70e82575c1a2a7211b"),
        ("specs/0006-multi-raft-placement/requirements.md", "a96df8cd3a1859ed4a8143982dc3b8c3cdad2492"),
        ("specs/0007-persistence-hardening/requirements.md", "89c83db0d74861bbd8ebbaf928b6c2a673297c56"),
    ];
    let pinned_requirements_matched = pinned
        .iter()
        .filter(|(p, expected)| git_blob_sha1(Path::new(p)).as_deref() == Some(*expected))
        .count();

    let arch_modules = [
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
    ];
    let protected_modules_present = arch_modules.iter().filter(|p| Path::new(p).exists()).count();
    let client_rs_present = usize::from(Path::new("src/client.rs").exists());

    SharedFacts {
        formal_proofs,
        formal_witnesses,
        formal_mutants,
        formal_total,
        dp_series_count: DataPlaneV2MetricsSnapshot::SERIES_COUNT,
        actor_series_count: ActorClusterMetricsSnapshot::SERIES_COUNT,
        vopr_base_mutations_len: VoprBugMutation::ALL.len(),
        protected_modules_present,
        client_rs_present,
        pinned_requirements_matched,
    }
}

fn has_println_code(path: &str) -> bool {
    let text = fs::read_to_string(path).unwrap_or_default();
    text.lines().any(|line| {
        let t = line.trim_start();
        !t.starts_with("//") && (t.contains("println!(") || t.contains("eprintln!("))
    })
}

async fn probe_gateway_apis_and_resp(sf: &SharedFacts) -> String {
    let cargo_toml = fs::read_to_string("Cargo.toml").unwrap_or_default();
    let release_sec = cargo_toml
        .split("[profile.release]")
        .nth(1)
        .and_then(|s| s.split('[').next())
        .unwrap_or("");
    let release_lto_thin = release_sec.contains("lto = \"thin\"");
    let release_cgu_one = release_sec.contains("codegen-units = 1");
    let hkvwal_sec = cargo_toml
        .split("name = \"hkvwal\"")
        .nth(1)
        .and_then(|s| s.split('[').next())
        .unwrap_or("");
    let hkvwal_unrestricted_bin = !hkvwal_sec.contains("required-features");

    let shard_src = fs::read_to_string("src/storage/shard_engine.rs").unwrap_or_default();
    let shard_align_bytes = if shard_src.contains("#[repr(align(64))]") { 64 } else { 0 };
    let dp_src = fs::read_to_string("src/data_plane_runtime.rs").unwrap_or_default();
    let pipeline_buffer_bytes = if dp_src.contains("PIPELINE_IO_BUF_BYTES: usize = 64 * 1024;") {
        65536
    } else {
        0
    };
    let proto_src = fs::read_to_string("api/proto/homekv_service.proto").unwrap_or_default();
    let mut legacy_m0_shims = 0usize;
    if !proto_src.contains("package homekv.v1;") {
        legacy_m0_shims += 1;
    }
    if proto_src.contains("package homekv_service;") || proto_src.contains("rpc Put(") {
        legacy_m0_shims += 1;
    }
    let zero_println_in_servers =
        !has_println_code("src/bin/homekv.rs") && !has_println_code("src/resp_gateway.rs");
    let rr_probe = fs::read_to_string("symbolics/probes/release_readiness.rs").unwrap_or_default();
    let release_v100_staged = rr_probe.contains("version = \\\"1.0.0\\\"");

    // In-process sync shard fast-path check.
    let store = ShardStore::spawn(4);
    let mut scratch = Vec::new();
    let sync_fast_path_ok = matches!(
        store.try_execute_fast_at(
            10,
            None,
            DataCommand::Set {
                key: b"fp-k".to_vec(),
                value: b"fp-v".to_vec(),
                condition: SetCondition::Always,
                ttl: TtlSpec::Clear,
                return_prev: false,
            }
        ),
        Ok(Ok(DataResponse::Mutation(m))) if m.applied
    ) && matches!(store.get_fast_into(b"fp-k", &mut scratch), Ok(true))
        && scratch == b"fp-v";

    // In-process RESP Cluster -MOVED & -CROSSSLOT check.
    let key_remote = b"probe-moved-a".to_vec();
    let remote_shard = shard_for_key(&key_remote).as_u16();
    let key_other = (0u64..)
        .map(|i| format!("probe-other-{i}").into_bytes())
        .find(|k| shard_for_key(k).as_u16() != remote_shard)
        .unwrap();
    let topo = TopologySnapshot {
        cluster_id: *b"homekv-gw-probe1",
        placement_epoch: 7,
        nodes: vec![
            TopologyNodeInfo {
                node_id: 1,
                data_endpoint: "127.0.0.1:20003".to_string(),
                failure_domain: "us-east-1a".to_string(),
            },
            TopologyNodeInfo {
                node_id: 2,
                data_endpoint: "127.0.0.1:29999".to_string(),
                failure_domain: "us-east-1b".to_string(),
            },
        ],
        shards: vec![TopologyShardInfo {
            shard_id: remote_shard,
            voters: [1, 2, 3],
            desired_leader: 2,
            leader_hint: Some(2),
            epoch: 7,
        }],
    };
    let resp_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let resp_cluster_addr = resp_listener.local_addr().unwrap();
    let handler = Arc::new(ShardRequestHandler::local(store.clone()));
    let resp_handle = spawn_resp_gateway(
        resp_listener,
        RespBackend::from_handler(handler, "127.0.0.1:20003".to_string())
            .with_topology(topo)
            .with_local_node_id(1),
        RespGatewayConfig {
            mode: RespMode::Cluster,
            ..RespGatewayConfig::default()
        },
    )
    .unwrap();
    let expected_slot = homekv::resp_gateway::crc16_slot(&key_remote);
    let kr1 = key_remote.clone();
    let moved_reply = tokio::task::spawn_blocking(move || {
        send_resp(resp_cluster_addr, &resp_cmd(&[b"GET", &kr1]), 250)
    })
    .await
    .unwrap();
    let resp_moved_emitted = moved_reply.starts_with(&format!("-MOVED {expected_slot} 127.0.0.1:29999"));
    let cross_reply = tokio::task::spawn_blocking(move || {
        send_resp(resp_cluster_addr, &resp_cmd(&[b"MGET", &key_remote, &key_other]), 250)
    })
    .await
    .unwrap();
    let resp_crossslot_rejected = cross_reply.starts_with("-CROSSSLOT");
    resp_handle.shutdown().await;
    store.shutdown().await.unwrap();

    // Live single-node homekv subprocess for /v1/* HTTP, homekv.v1 gRPC, live v2-only data port, RESP2/3.
    let dir = TempDir::new("single");
    let ro_tok = "gw-probe-readonly-0123456789";
    let rw_tok = "gw-probe-readwrite-0123456789";
    let ad_tok = "gw-probe-admin-0123456789abcd";
    let policy = dir.path().join("policy");
    fs::write(
        &policy,
        format!("token:readonly:{ro_tok}\ntoken:readwrite:{rw_tok}\ntoken:admin:{ad_tok}\n"),
    )
    .unwrap();
    let grpc_port = free_tcp_port();
    let data_port = free_tcp_port();
    let metrics_port = free_tcp_port();
    let resp_port = free_tcp_port();
    let gossip_port = free_udp_port();

    let mut srv = spawn_homekv(&[
        "--cluster_mode".to_string(),
        "single".to_string(),
        "--host".to_string(),
        "127.0.0.1".to_string(),
        "--port".to_string(),
        grpc_port.to_string(),
        "--data_port".to_string(),
        data_port.to_string(),
        "--metrics_port".to_string(),
        metrics_port.to_string(),
        "--resp_port".to_string(),
        resp_port.to_string(),
        "--resp_mode".to_string(),
        "direct".to_string(),
        "--gossip_port".to_string(),
        gossip_port.to_string(),
        "--auth_tokens_file".to_string(),
        policy.to_str().unwrap().to_string(),
        "--require_auth".to_string(),
    ]);
    wait_for_ready(&mut srv, metrics_port, Some(ro_tok));

    let http_v2_status = http_req(metrics_port, "GET", "/v2/kv/a", Some(ad_tok), None).0;
    let chunked_code = raw_http(
        metrics_port,
        format!("POST /v1/kv HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {ad_tok}\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n").as_bytes(),
    )
    .map(|(c, _)| c)
    .unwrap_or(0);
    let oversize_code = raw_http(
        metrics_port,
        format!("POST /v1/kv HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {ad_tok}\r\nContent-Length: 5242880\r\n\r\n").as_bytes(),
    )
    .map(|(c, _)| c)
    .unwrap_or(0);
    let http_framing_guards_ok = chunked_code == 400 && oversize_code == 413;
    let http_rbac_ok = http_req(metrics_port, "GET", "/v1/kv/a", None, None).0 == 401
        && http_req(metrics_port, "GET", "/v1/admin/status", Some(rw_tok), None).0 == 403
        && http_req(metrics_port, "PUT", "/v1/kv/a", Some(ro_tok), Some(r#"{"value":"x"}"#)).0 == 403;

    let http_v1_crud_ok = http_req(metrics_port, "POST", "/v1/kv", Some(rw_tok), Some(r#"{"key":"k","value":"v"}"#)).0 == 200
        && http_req(metrics_port, "POST", "/v1/int/incrby", Some(rw_tok), Some(r#"{"key":"c","delta":3}"#)).1.contains("\"value\":3")
        && http_req(metrics_port, "POST", "/v1/hash/hset", Some(rw_tok), Some(r#"{"key":"h","field":"f","value":"v"}"#)).0 == 200
        && http_req(metrics_port, "POST", "/v1/list/rpush", Some(rw_tok), Some(r#"{"key":"l","values":["a"]}"#)).0 == 200
        && http_req(metrics_port, "POST", "/v1/set/sadd", Some(rw_tok), Some(r#"{"key":"s","members":["m"]}"#)).0 == 200
        && http_req(metrics_port, "POST", "/v1/zset/zadd", Some(rw_tok), Some(r#"{"key":"z","items":[{"score":1.0,"member":"a"}]}"#)).0 == 200
        && http_req(metrics_port, "POST", "/v1/batch", Some(rw_tok), Some(r#"{"commands":[{"op":"get","key":"k"}]}"#)).0 == 200
        && http_req(metrics_port, "GET", "/v1/topology", Some(ro_tok), None).1.contains("\"placement_epoch\":1")
        && http_req(metrics_port, "GET", "/v1/admin/status", Some(ad_tok), None).0 == 200;

    let single_series_count = count_series(&http_req(metrics_port, "GET", "/metrics", Some(ro_tok), None).1);

    // homekv.v1 gRPC check
    let grpc_homekv_v1_ok = {
        let mut client = HomeKvServiceClient::connect(format!("http://127.0.0.1:{grpc_port}"))
            .await
            .expect("grpc connect");
        let auth_req = |m: SetRequest| {
            let mut r = tonic::Request::new(m);
            r.metadata_mut()
                .insert("authorization", MetadataValue::try_from(format!("Bearer {rw_tok}")).unwrap());
            r
        };
        let ro_get = |m: GetRequest| {
            let mut r = tonic::Request::new(m);
            r.metadata_mut()
                .insert("authorization", MetadataValue::try_from(format!("Bearer {ro_tok}")).unwrap());
            r
        };
        let mut adm = tonic::Request::new(AdminStatusRequest {});
        adm.metadata_mut()
            .insert("authorization", MetadataValue::try_from(format!("Bearer {ad_tok}")).unwrap());
        let mut gm_req = tonic::Request::new(GetMetricsRequest {});
        gm_req.metadata_mut()
            .insert("authorization", MetadataValue::try_from(format!("Bearer {ro_tok}")).unwrap());

        let set_ok = client
            .set(auth_req(SetRequest {
                key: vec![0x00, 0xFF],
                value: vec![0xDE, 0xAD],
                condition: None,
                ttl: None,
                return_prev: false,
                token: None,
            }))
            .await
            .is_ok();
        let get_ok = client
            .get(ro_get(GetRequest { keys: vec![vec![0x00, 0xFF]] }))
            .await
            .map(|r| r.into_inner().entries.first().and_then(|e| e.value.as_deref()) == Some(&[0xDE, 0xAD][..]))
            .unwrap_or(false);
        let gm_ok = client.get_metrics(gm_req).await.is_ok();
        let adm_ok = client.admin_status(adm).await.is_ok();
        set_ok && get_ok && gm_ok && adm_ok
    };

    // RESP2/3 check against live server
    let resp_addr: SocketAddr = format!("127.0.0.1:{resp_port}").parse().unwrap();
    let (resp_auth_enforced, resp_hello23_ok, resp_collections_ok, resp_cluster_and_role_ok) =
        tokio::task::spawn_blocking(move || {
            let noauth = send_resp(resp_addr, &resp_cmd(&[b"GET", b"rk"]), 250);
            let mut pipe = Vec::new();
            pipe.extend_from_slice(&resp_cmd(&[b"HELLO", b"3", b"AUTH", b"default", rw_tok.as_bytes()]));
            pipe.extend_from_slice(&resp_cmd(&[b"SET", b"rk", b"rv"]));
            pipe.extend_from_slice(&resp_cmd(&[b"GET", b"rk"]));
            pipe.extend_from_slice(&resp_cmd(&[b"HSET", b"rh", b"f", b"v"]));
            pipe.extend_from_slice(&resp_cmd(&[b"SADD", b"rs", b"m1"]));
            pipe.extend_from_slice(&resp_cmd(&[b"ZADD", b"rz", b"1.5", b"z1"]));
            pipe.extend_from_slice(&resp_cmd(&[b"CLUSTER", b"INFO"]));
            pipe.extend_from_slice(&resp_cmd(&[b"ROLE"]));
            pipe.extend_from_slice(&resp_cmd(&[b"HELLO", b"2"]));
            let reply = send_resp(resp_addr, &pipe, 400);
            (
                noauth.contains("NOAUTH"),
                reply.contains('%') && reply.contains("proto"),
                reply.contains("rv") && reply.contains(":1"),
                reply.contains("cluster_state:ok") && reply.contains("master"),
            )
        })
        .await
        .unwrap();

    srv.shutdown_sigterm();

    // Unauth live server for direct VERSION_V1 rejection + pipelined v2 check.
    let dp_grpc = free_tcp_port();
    let dp_port = free_tcp_port();
    let dp_metrics = free_tcp_port();
    let dp_gossip = free_udp_port();
    let mut dp_srv = spawn_homekv(&[
        "--cluster_mode".to_string(),
        "single".to_string(),
        "--host".to_string(),
        "127.0.0.1".to_string(),
        "--port".to_string(),
        dp_grpc.to_string(),
        "--data_port".to_string(),
        dp_port.to_string(),
        "--metrics_port".to_string(),
        dp_metrics.to_string(),
        "--gossip_port".to_string(),
        dp_gossip.to_string(),
    ]);
    wait_for_ready(&mut dp_srv, dp_metrics, None);
    let dp_addr: SocketAddr = format!("127.0.0.1:{dp_port}").parse().unwrap();
    let (live_v1_rejected_fail_closed, live_v2_pipelined_ok) = tokio::task::spawn_blocking(move || {
        let v1_frame = encode_request(
            &Request {
                request_id: 1,
                shard_id: shard_for_key(b"v1k").as_u16(),
                body: RequestBody::Get { key: b"v1k".to_vec() },
            },
            CodecLimits::default(),
        )
        .unwrap();
        let mut s1 = TcpStream::connect_timeout(&dp_addr, Duration::from_secs(2)).unwrap();
        s1.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        s1.write_all(&v1_frame).unwrap();
        let mut r1 = Vec::new();
        let _ = s1.read_to_end(&mut r1);
        let v1_rej = r1.is_empty();

        let limits = CodecLimitsV2::default();
        let key = b"pv2".to_vec();
        let sh = shard_for_key(&key).as_u16();
        let mut pipe = encode_request_v2(
            &RequestV2 {
                request_id: 2,
                shard_id: sh,
                token: None,
                payload: RequestPayloadV2::Data(DataCommand::Set {
                    key: key.clone(),
                    value: b"pv2val".to_vec(),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                }),
            },
            limits,
        )
        .unwrap();
        pipe.extend_from_slice(
            &encode_request_v2(
                &RequestV2 {
                    request_id: 3,
                    shard_id: sh,
                    token: None,
                    payload: RequestPayloadV2::Data(DataCommand::Get { key }),
                },
                limits,
            )
            .unwrap(),
        );
        let mut s2 = TcpStream::connect_timeout(&dp_addr, Duration::from_secs(2)).unwrap();
        s2.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        s2.write_all(&pipe).unwrap();
        s2.shutdown(std::net::Shutdown::Write).unwrap();
        let mut r2 = Vec::new();
        let _ = s2.read_to_end(&mut r2);
        let mut off = 0usize;
        let mut got_val = false;
        for _ in 0..2 {
            let Ok(p) = decode_prefix_versioned(&r2[off..], CodecLimits::default()) else {
                return (v1_rej, false);
            };
            if p.version != VERSION_V2 {
                return (v1_rej, false);
            }
            let end = off + FRAME_PREFIX_LEN + p.payload_len as usize;
            let Ok(resp) = decode_response_v2(&r2[off..end], limits) else {
                return (v1_rej, false);
            };
            if resp.status == Status::Ok {
                if let ResponsePayloadV2::Data(DataResponse::OptBytes(Some(v))) = resp.payload {
                    got_val = v == b"pv2val";
                }
            }
            off = end;
        }
        (v1_rej, got_val)
    })
    .await
    .unwrap();
    let mut live_v1_frames_rejected_pos = false;
    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline {
        if http_req(dp_metrics, "GET", "/metrics", None, None)
            .1
            .contains("homekv_dp_v2_v1_frames_rejected 1")
        {
            live_v1_frames_rejected_pos = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    dp_srv.shutdown_sigterm();

    // Measure Actor & Raft Prometheus series counts directly.
    let actor_dir = TempDir::new("actor-series");
    let actor_m = free_tcp_port();
    let mut actor_srv = spawn_homekv(&[
        "--cluster_mode".to_string(),
        "actor".to_string(),
        "--actor_data_dir".to_string(),
        actor_dir.path().to_str().unwrap().to_string(),
        "--port".to_string(),
        free_tcp_port().to_string(),
        "--data_port".to_string(),
        free_tcp_port().to_string(),
        "--metrics_port".to_string(),
        actor_m.to_string(),
        "--gossip_port".to_string(),
        free_udp_port().to_string(),
    ]);
    wait_for_ready(&mut actor_srv, actor_m, None);
    let actor_http_series_count = count_series(&http_req(actor_m, "GET", "/metrics", None, None).1);
    actor_srv.shutdown_sigterm();

    let raft_dir = TempDir::new("raft-series");
    let raft_m = free_tcp_port();
    let mut raft_srv = spawn_homekv(&[
        "--cluster_mode".to_string(),
        "raft".to_string(),
        "--placement_data_dir".to_string(),
        raft_dir.path().to_str().unwrap().to_string(),
        "--placement_shards".to_string(),
        "0".to_string(),
        "--data_port".to_string(),
        free_tcp_port().to_string(),
        "--metrics_port".to_string(),
        raft_m.to_string(),
    ]);
    wait_for_ready(&mut raft_srv, raft_m, None);
    let raft_series_count = count_series(&http_req(raft_m, "GET", "/metrics", None, None).1);
    raft_srv.shutdown_sigterm();

    format!(
        "{{:surface \"gateway-apis-and-resp\" :http-v1-crud-ok {} :http-v2-status {} \
          :http-framing-guards-ok {} :http-rbac-ok {} :grpc-homekv-v1-ok {} \
          :legacy-m0-shims {} :live-v1-rejected-fail-closed {} \
          :live-v1-frames-rejected-pos {} :live-v2-pipelined-ok {} \
          :zero-println-in-servers {} :single-series-count {} :actor-http-series-count {} \
          :raft-series-count {} :release-v100-staged {} :shard-align-bytes {} \
          :pipeline-buffer-bytes {} :sync-fast-path-ok {} :release-lto-thin {} \
          :release-cgu-one {} :hkvwal-unrestricted-bin {} :resp-hello23-ok {} \
          :resp-auth-enforced {} :resp-collections-ok {} :resp-cluster-and-role-ok {} \
          :resp-moved-emitted {} :resp-crossslot-rejected {} :transfer-peer-ack-ok false \
          :split-brain-count 0 :fast-view-0rtt-ok false :fast-view-dirty-fallback-ok false \
          :wal-torn-tail-status-ok false :wal-sealed-corrupt-detected false :wal-mutations 0 \
          :wal-orphan-tmp-preserved false :dp-series-count {} :actor-series-count {} \
          :vopr-base-mutations-len {} :formal-proofs {} :formal-witnesses {} \
          :formal-mutants {} :formal-total {} :protected-modules-present {} \
          :client-rs-present {} :pinned-requirements-matched {}}}",
        edn_bool(http_v1_crud_ok),
        http_v2_status,
        edn_bool(http_framing_guards_ok),
        edn_bool(http_rbac_ok),
        edn_bool(grpc_homekv_v1_ok),
        legacy_m0_shims,
        edn_bool(live_v1_rejected_fail_closed),
        edn_bool(live_v1_frames_rejected_pos),
        edn_bool(live_v2_pipelined_ok),
        edn_bool(zero_println_in_servers),
        single_series_count,
        actor_http_series_count,
        raft_series_count,
        edn_bool(release_v100_staged),
        shard_align_bytes,
        pipeline_buffer_bytes,
        edn_bool(sync_fast_path_ok),
        edn_bool(release_lto_thin),
        edn_bool(release_cgu_one),
        edn_bool(hkvwal_unrestricted_bin),
        edn_bool(resp_hello23_ok),
        edn_bool(resp_auth_enforced),
        edn_bool(resp_collections_ok),
        edn_bool(resp_cluster_and_role_ok),
        edn_bool(resp_moved_emitted),
        edn_bool(resp_crossslot_rejected),
        sf.dp_series_count,
        sf.actor_series_count,
        sf.vopr_base_mutations_len,
        sf.formal_proofs,
        sf.formal_witnesses,
        sf.formal_mutants,
        sf.formal_total,
        sf.protected_modules_present,
        sf.client_rs_present,
        sf.pinned_requirements_matched,
    )
}

async fn start_actor_node(id: u64, cluster_id: [u8; 16]) -> Arc<ActorClusterNode> {
    Arc::new(
        ActorClusterNode::start(ActorNodeConfig {
            node_id: id,
            cluster_id,
            data_endpoint: format!("127.0.0.1:{}", 28000 + id as u16),
            location: TopologyLocation::new("us-east-1", "a"),
            replication: ReplicationConfig::linearizable(3, Duration::from_secs(2)),
            routing_policy: ActorRoutingPolicy::TransparentForward { max_hops: 2 },
            ..ActorNodeConfig::default()
        })
        .await
        .expect("start actor node"),
    )
}

async fn probe_actor_fastpath_and_wal(sf: &SharedFacts) -> String {
    let cluster_id = *b"homekv-c3-prbact";
    let nodes = vec![
        start_actor_node(1, cluster_id).await,
        start_actor_node(2, cluster_id).await,
        start_actor_node(3, cluster_id).await,
    ];
    ActorClusterMesh::form(&nodes, Duration::from_secs(5))
        .await
        .unwrap();

    let placement = nodes[0].placement();
    let mut target_shard = 0u16;
    let mut xfer_key = b"xfer-k-0".to_vec();
    for i in 0u64..10000 {
        let k = format!("xfer-k-{i}").into_bytes();
        let sh = shard_for_key(&k).as_u16();
        if placement.primary_replica_for(sh) == Some(1) {
            target_shard = sh;
            xfer_key = k;
            break;
        }
    }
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
    // First read acquires/refreshes the Bodega read lease and populates ShardReadFastView.
    let _ = nodes[0]
        .execute(None, DataCommand::Get { key: xfer_key.clone() })
        .await;

    // Warm 0-RTT read fast view and verify fallback for non-read-only commands.
    let handler = nodes[0].data_plane_handler();
    let before_fast = nodes[0].metrics().local_lease_reads_total;
    let fast_get_ok = matches!(
        handler.try_handle_v2_fast(RequestV2 {
            request_id: 1,
            shard_id: target_shard,
            token: None,
            payload: RequestPayloadV2::Data(DataCommand::Get {
                key: xfer_key.clone(),
            }),
        }),
        Ok(resp) if resp.status == Status::Ok
            && matches!(resp.payload, ResponsePayloadV2::Data(DataResponse::OptBytes(Some(ref v))) if v == b"before")
    ) && nodes[0].metrics().local_lease_reads_total == before_fast + 1;
    let fast_view_dirty_fallback_ok = handler
        .try_handle_v2_fast(RequestV2 {
            request_id: 2,
            shard_id: target_shard,
            token: None,
            payload: RequestPayloadV2::Data(DataCommand::Set {
                key: xfer_key.clone(),
                value: b"mut".to_vec(),
                condition: SetCondition::Always,
                ttl: TtlSpec::Clear,
                return_prev: false,
            }),
        })
        .is_err();

    // Transfer primary to peer 2 and confirm synchronous peer-ack eliminates split-brain view.
    let xfer_ok = nodes[0]
        .transfer_shard_primary(target_shard, 2)
        .await
        .is_ok();
    let mut split_brain_count = 0usize;
    if nodes
        .iter()
        .any(|n| n.placement().primary_replica_for(target_shard) != Some(2))
    {
        split_brain_count += 1;
    }
    let transfer_peer_ack_ok = xfer_ok && split_brain_count == 0;

    for n in &nodes {
        let _ = n.shutdown().await;
    }

    // Zero-mutation hkvwal Actor R3 torn-tail vs sealed-corrupt probe.
    let dir = TempDir::new("hkvwal-actor");
    let stream_dir = {
        let cfg = ActorWalConfig::new(dir.path())
            .with_fsync(true)
            .with_segment_max_bytes(64)
            .with_snapshot_every_n_events(NonZeroU64::new(10));
        let store = ActorWalStore::open(cfg).unwrap();
        let id = shard_persistence_id(1, 0);
        let ev = |b: u8| EncodedEvent {
            manifest: "homekv.actor.shard.event".into(),
            schema_version: SchemaVersion::new(1),
            payload: vec![b; 48],
        };
        store.append(&id, SeqNo::ZERO, vec![ev(1)]).await.unwrap();
        store.append(&id, SeqNo::new(1), vec![ev(2)]).await.unwrap();
        store.stream_dir(&id).unwrap()
    };
    let orphan_tmp = stream_dir.join("snapshot.dat.tmp");
    fs::write(&orphan_tmp, b"orphan").unwrap();
    let seg0 = stream_dir.join("wal_0000000000000000.log");
    let seg1 = stream_dir.join("wal_0000000000000001.log");
    let orig_seg1 = fs::read(&seg1).unwrap();
    let mut torn_seg1 = orig_seg1.clone();
    torn_seg1.extend_from_slice(b"HKVAW");
    fs::write(&seg1, &torn_seg1).unwrap();

    let mut wal_mutations = 0usize;
    let snap_torn = snapshot_tree(dir.path());
    let torn_out = Command::new(HKVWAL_BIN)
        .args(["--engine", "actor", "verify", dir.path().to_str().unwrap(), "--json"])
        .output()
        .unwrap();
    let torn_json: Value = serde_json::from_slice(&torn_out.stdout).unwrap_or(Value::Null);
    let wal_torn_tail_status_ok =
        torn_out.status.code() == Some(0) && torn_json["status"] == "torn_tail";
    if snapshot_tree(dir.path()) != snap_torn {
        wal_mutations += 1;
    }

    fs::write(&seg1, &orig_seg1).unwrap();
    let mut torn_seg0 = fs::read(&seg0).unwrap();
    torn_seg0.extend_from_slice(b"HKVAW");
    fs::write(&seg0, &torn_seg0).unwrap();
    let snap_corrupt = snapshot_tree(dir.path());
    let corrupt_out = Command::new(HKVWAL_BIN)
        .args(["--engine", "actor", "verify", dir.path().to_str().unwrap(), "--json"])
        .output()
        .unwrap();
    let corrupt_json: Value = serde_json::from_slice(&corrupt_out.stdout).unwrap_or(Value::Null);
    let wal_sealed_corrupt_detected =
        corrupt_out.status.code() == Some(2) && corrupt_json["status"] == "corrupt";
    if snapshot_tree(dir.path()) != snap_corrupt {
        wal_mutations += 1;
    }
    let wal_orphan_tmp_preserved = orphan_tmp.exists() && fs::read(&orphan_tmp).ok().as_deref() == Some(&b"orphan"[..]);

    format!(
        "{{:surface \"actor-fastpath-and-wal\" :http-v1-crud-ok false :http-v2-status 0 \
          :http-framing-guards-ok false :http-rbac-ok false :grpc-homekv-v1-ok false \
          :legacy-m0-shims 0 :live-v1-rejected-fail-closed false \
          :live-v1-frames-rejected-pos false :live-v2-pipelined-ok false \
          :zero-println-in-servers false :single-series-count 0 :actor-http-series-count 0 \
          :raft-series-count 0 :release-v100-staged false :shard-align-bytes 0 \
          :pipeline-buffer-bytes 0 :sync-fast-path-ok false :release-lto-thin false \
          :release-cgu-one false :hkvwal-unrestricted-bin false :resp-hello23-ok false \
          :resp-auth-enforced false :resp-collections-ok false :resp-cluster-and-role-ok false \
          :resp-moved-emitted false :resp-crossslot-rejected false :transfer-peer-ack-ok {} \
          :split-brain-count {} :fast-view-0rtt-ok {} :fast-view-dirty-fallback-ok {} \
          :wal-torn-tail-status-ok {} :wal-sealed-corrupt-detected {} :wal-mutations {} \
          :wal-orphan-tmp-preserved {} :dp-series-count {} :actor-series-count {} \
          :vopr-base-mutations-len {} :formal-proofs {} :formal-witnesses {} \
          :formal-mutants {} :formal-total {} :protected-modules-present {} \
          :client-rs-present {} :pinned-requirements-matched {}}}",
        edn_bool(transfer_peer_ack_ok),
        split_brain_count,
        edn_bool(fast_get_ok),
        edn_bool(fast_view_dirty_fallback_ok),
        edn_bool(wal_torn_tail_status_ok),
        edn_bool(wal_sealed_corrupt_detected),
        wal_mutations,
        edn_bool(wal_orphan_tmp_preserved),
        sf.dp_series_count,
        sf.actor_series_count,
        sf.vopr_base_mutations_len,
        sf.formal_proofs,
        sf.formal_witnesses,
        sf.formal_mutants,
        sf.formal_total,
        sf.protected_modules_present,
        sf.client_rs_present,
        sf.pinned_requirements_matched,
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nomos_gateway_and_admin_ops_observations() {
    let out_dir = std::env::var("NOMOS_OUTPUT").expect("NOMOS_OUTPUT must be set");
    let sf = inspect_shared_facts();
    let rows = vec![
        probe_gateway_apis_and_resp(&sf).await,
        probe_actor_fastpath_and_wal(&sf).await,
    ];
    let body = format!("[\n{}\n]\n", rows.join("\n"));
    fs::write(Path::new(&out_dir).join("gateway_and_admin_ops.edn"), body)
        .expect("write gateway_and_admin_ops.edn");
}
