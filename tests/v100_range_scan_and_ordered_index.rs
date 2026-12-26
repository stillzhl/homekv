#![cfg(all(feature = "cluster-actor", feature = "cluster-raft"))]

//! Integration tests for Spec 0019: Ordered Range Scanning & Unified Ordered Shard Index.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener as StdTcpListener, TcpStream, UdpSocket};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use homekv::client::{ClientConfig, HomeKvClient};
use homekv::cluster::actor::{
    ActorClusterMesh, ActorClusterNode, ActorNodeConfig, ActorPersistenceConfig,
    ActorRoutingPolicy, ReadConsistency, ReadLeaseScope, ReplicaSpreadPolicy, ReplicationConfig,
    TopologyLocation, WriteConsistency,
};
use homekv::data_model::{
    DataCommand, DataModelLimits, SetCondition, SimClock, TtlSpec, ValueType,
};
use homekv::data_plane::{
    encode_request_v2, CodecLimitsV2, RequestPayloadV2, RequestV2, ResponsePayloadV2,
    ShardScanQuery, Status,
};
use homekv::data_plane_runtime::{
    serve_listener_v2_with_metrics, DataPlaneV2Metrics, RequestHandlerV2, RuntimeLimits,
};
use homekv::raft::{
    HomeKvRaftConfig, HomeKvStateMachine, RaftNode, RaftNodeId,
    DEFAULT_SNAPSHOT_RECEIVE_LIMIT_BYTES,
};
use homekv::raft_data_plane::ReplicatedShardRequestHandler;
use homekv::raft_network::HomeKvRaftNetworkFactory;
use homekv::raft_storage::{HomeKvRaftLogStore, RaftWalConfig};
use homekv::raft_transport::{BootstrapNode, TestLinkController, ThreeNodeBootstrap};
use homekv::security::{RedactedToken, TlsClientTransport};
use homekv::storage::{
    shard_for_key, CompactBTreeSeqlockIndex, ConcurrentSkipListSeqlockIndex, OrderedShardIndex,
    OrderedValueEntry, OrderedWriteOp,
};
use openraft::error::InitializeError;
use openraft::raft::Raft;
use openraft::{Config, SnapshotPolicy};
use serde_json::Value;
use tokio::net::TcpListener;

#[allow(dead_code, clippy::all)]
mod homekv_v1 {
    tonic::include_proto!("homekv.v1");
}

use homekv_v1::home_kv_service_client::HomeKvServiceClient;
use homekv_v1::{ScanRequest, SetRequest, TtlKind, TtlSpec as ProtoTtlSpec};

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
        let path =
            std::env::temp_dir().join(format!("homekv-rs-{prefix}-{}-{nanos}-{seq}", std::process::id()));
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
    fn spawn(args: &[String]) -> Self {
        let child = Command::new(HOMEKV_BIN)
            .args(args)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn homekv");
        Self { child: Some(child) }
    }

    fn shutdown(&mut self) {
        let Some(mut child) = self.child.take() else {
            return;
        };
        #[cfg(unix)]
        unsafe {
            libc::kill(child.id() as libc::pid_t, libc::SIGTERM);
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

impl Drop for ChildGuard {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn free_tcp_port() -> u16 {
    StdTcpListener::bind("127.0.0.1:0")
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

fn http_req(
    port: u16,
    method: &str,
    path: &str,
    bearer: Option<&str>,
    body: Option<&[u8]>,
) -> (u16, String) {
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let mut s = TcpStream::connect_timeout(&addr, Duration::from_secs(2)).expect("http connect");
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    s.set_write_timeout(Some(Duration::from_secs(5))).unwrap();
    let mut req = format!("{method} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n");
    if let Some(tok) = bearer {
        req.push_str(&format!("Authorization: Bearer {tok}\r\n"));
    }
    if let Some(b) = body {
        req.push_str("Content-Type: application/json\r\n");
        req.push_str(&format!("Content-Length: {}\r\n", b.len()));
    }
    req.push_str("\r\n");
    s.write_all(req.as_bytes()).unwrap();
    if let Some(b) = body {
        s.write_all(b).unwrap();
    }
    let mut buf = Vec::new();
    s.read_to_end(&mut buf).unwrap();
    let text = String::from_utf8_lossy(&buf).into_owned();
    let (head, resp_body) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
    let code = head
        .lines()
        .next()
        .unwrap_or("")
        .split_whitespace()
        .nth(1)
        .and_then(|c| c.parse::<u16>().ok())
        .unwrap_or(0);
    (code, resp_body.to_string())
}

fn wait_ready(metrics_port: u16, bearer: Option<&str>) {
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline {
        let addr: SocketAddr = format!("127.0.0.1:{metrics_port}").parse().unwrap();
        if TcpStream::connect_timeout(&addr, Duration::from_millis(200)).is_ok() {
            let (code, _) = http_req(metrics_port, "GET", "/readyz", bearer, None);
            if code == 200 {
                return;
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("server on metrics_port={metrics_port} did not become ready");
}

fn b64_decode(input: &str) -> Vec<u8> {
    let val = |c: u8| -> u8 {
        match c {
            b'A'..=b'Z' => c - b'A',
            b'a'..=b'z' => c - b'a' + 26,
            b'0'..=b'9' => c - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => 0,
        }
    };
    let clean: Vec<u8> = input.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
    let mut out = Vec::with_capacity(clean.len() / 4 * 3);
    for chunk in clean.chunks_exact(4) {
        let n = (u32::from(val(chunk[0])) << 18)
            | (u32::from(val(chunk[1])) << 12)
            | (u32::from(val(chunk[2])) << 6)
            | u32::from(val(chunk[3]));
        out.push((n >> 16) as u8);
        if chunk[2] != b'=' {
            out.push((n >> 8) as u8);
        }
        if chunk[3] != b'=' {
            out.push(n as u8);
        }
    }
    out
}

fn resp_send_cmd(stream: &mut TcpStream, args: &[&[u8]]) {
    let mut buf = format!("*{}\r\n", args.len()).into_bytes();
    for a in args {
        buf.extend_from_slice(format!("${}\r\n", a.len()).as_bytes());
        buf.extend_from_slice(a);
        buf.extend_from_slice(b"\r\n");
    }
    stream.write_all(&buf).unwrap();
    stream.flush().unwrap();
}

fn resp_read_line(stream: &mut TcpStream) -> String {
    let mut line = Vec::new();
    let mut b = [0u8; 1];
    loop {
        stream.read_exact(&mut b).unwrap();
        line.push(b[0]);
        if line.ends_with(b"\r\n") {
            line.truncate(line.len() - 2);
            return String::from_utf8_lossy(&line).into_owned();
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum RespVal {
    Simple(String),
    Error(String),
    Int(i64),
    Bulk(Option<Vec<u8>>),
    Array(Vec<RespVal>),
}

fn resp_read_val(stream: &mut TcpStream) -> RespVal {
    let line = resp_read_line(stream);
    let (prefix, rest) = line.split_at(1);
    match prefix {
        "+" => RespVal::Simple(rest.to_string()),
        "-" => RespVal::Error(rest.to_string()),
        ":" => RespVal::Int(rest.parse().unwrap()),
        "$" => {
            let n: isize = rest.parse().unwrap();
            if n < 0 {
                return RespVal::Bulk(None);
            }
            let mut data = vec![0u8; n as usize];
            stream.read_exact(&mut data).unwrap();
            let mut crlf = [0u8; 2];
            stream.read_exact(&mut crlf).unwrap();
            RespVal::Bulk(Some(data))
        }
        "*" | "~" | ">" => {
            let n: usize = rest.parse().unwrap();
            let mut items = Vec::with_capacity(n);
            for _ in 0..n {
                items.push(resp_read_val(stream));
            }
            RespVal::Array(items)
        }
        "%" => {
            let n: usize = rest.parse().unwrap();
            let mut items = Vec::with_capacity(n * 2);
            for _ in 0..(n * 2) {
                items.push(resp_read_val(stream));
            }
            RespVal::Array(items)
        }
        "_" => RespVal::Bulk(None),
        other => panic!("unexpected RESP prefix {other:?} in line {line:?}"),
    }
}

fn mk_entry(val: Vec<u8>, version: u64, expires_at_ms: Option<u64>) -> OrderedValueEntry {
    OrderedValueEntry {
        value_type: ValueType::Bytes,
        version,
        expires_at_ms,
        value: val,
    }
}

fn grpc_req<T>(msg: T, token: &str) -> tonic::Request<T> {
    let mut req = tonic::Request::new(msg);
    req.metadata_mut().insert(
        "authorization",
        format!("Bearer {token}").parse().unwrap(),
    );
    req
}

#[test]
fn ordered_index_concurrent_batch_atomicity_and_accounting() {
    fn stress<I: OrderedShardIndex + 'static>(idx: Arc<I>, is_skiplist: bool) {
        // Exact byte accounting (value-only replace must NOT double-count key.len()).
        let k = vec![b'k'; 20];
        idx.put(k.clone(), mk_entry(vec![1u8; 80], 1, None));
        assert_eq!((idx.live_logical_bytes(), idx.retired_bytes()), (100, 0));
        idx.put(k.clone(), mk_entry(vec![2u8; 180], 2, None));
        if is_skiplist {
            assert_eq!((idx.live_logical_bytes(), idx.retired_bytes()), (200, 80));
        } else {
            assert_eq!((idx.live_logical_bytes(), idx.retired_bytes()), (200, 0));
        }
        assert!(idx.delete(&k));
        if is_skiplist {
            assert_eq!((idx.live_logical_bytes(), idx.retired_bytes()), (0, 280));
        } else {
            assert_eq!((idx.live_logical_bytes(), idx.retired_bytes()), (0, 0));
        }

        // Concurrent atomic batch visibility across readers.
        let batch_keys: Vec<Vec<u8>> = (0..8).map(|i| format!("batch:{i}").into_bytes()).collect();
        let stop = Arc::new(AtomicBool::new(false));
        let violations = Arc::new(AtomicUsize::new(0));
        let mut readers = Vec::new();
        for _ in 0..6 {
            let id = Arc::clone(&idx);
            let st = Arc::clone(&stop);
            let vio = Arc::clone(&violations);
            readers.push(thread::spawn(move || {
                let mut out = Vec::new();
                while !st.load(Ordering::Relaxed) {
                    let (items, _) = id.scan_range(b"batch:", Some(b"batch;"), 0, 16, true);
                    if !items.is_empty() {
                        if items.len() != 8 {
                            vio.fetch_add(1, Ordering::Relaxed);
                        } else {
                            let v0 = items[0].version;
                            if items.iter().any(|it| it.version != v0) {
                                vio.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                    }
                    out.clear();
                    let _ = id.get_into(b"batch:3", 0, &mut out);
                }
            }));
        }
        for round in 1..=250u64 {
            let ops: Vec<OrderedWriteOp> = batch_keys
                .iter()
                .map(|bk| OrderedWriteOp::Put {
                    key: bk.clone(),
                    entry: mk_entry(vec![(round & 0xFF) as u8; 32], round, None),
                })
                .collect();
            idx.apply_batch(&ops);
        }
        stop.store(true, Ordering::Release);
        for r in readers {
            r.join().expect("reader thread clean exit");
        }
        assert_eq!(violations.load(Ordering::Relaxed), 0);
    }

    let bt = Arc::new(CompactBTreeSeqlockIndex::new());
    let sl = Arc::new(ConcurrentSkipListSeqlockIndex::new());
    stress(Arc::clone(&bt), false);
    stress(Arc::clone(&sl), true);
    assert!(sl.try_reclaim() >= 1);
    assert_eq!(sl.retired_bytes(), 0);

    // Identical point & paginated range results across binary 0x00/0xFF and TTL boundaries.
    let samples = vec![
        (vec![0x00, 0x00], b"lo".to_vec(), Some(50)),
        (vec![0x00, 0x01], b"live0".to_vec(), None),
        (b"m1".to_vec(), b"vm1".to_vec(), Some(100)),
        (b"m2".to_vec(), b"vm2".to_vec(), Some(101)),
        (vec![0xFF, 0xFE], b"hi1".to_vec(), None),
        (vec![0xFF, 0xFF], b"hi2".to_vec(), None),
    ];
    for (i, (k, v, exp)) in samples.iter().enumerate() {
        bt.put(k.clone(), mk_entry(v.clone(), i as u64 + 1, *exp));
        sl.put(k.clone(), mk_entry(v.clone(), i as u64 + 1, *exp));
    }
    let mut b_out = Vec::new();
    let mut s_out = Vec::new();
    for (k, _, _) in &samples {
        b_out.clear();
        s_out.clear();
        assert_eq!(bt.get_into(k, 100, &mut b_out), sl.get_into(k, 100, &mut s_out));
        assert_eq!(b_out, s_out);
    }
    assert_eq!(
        bt.scan_range(b"", None, 100, 16, true),
        sl.scan_range(b"", None, 100, 16, true)
    );
    assert_eq!(
        bt.scan_range(b"m", Some(b"n"), 100, 1, false),
        sl.scan_range(b"m", Some(b"n"), 100, 1, false)
    );
    drop(sl);
    drop(bt);
}

#[test]
fn single_node_http_grpc_compact_resp_and_hkvctl_range_scan() {
    let dir = TempDir::new("single-scan");
    let ro_tok = "rs-readonly-token-0123456789";
    let rw_tok = "rs-readwrite-token-012345678";
    let ad_tok = "rs-admin-token-0123456789abc";
    let policy_path = dir.path().join("tokens.policy");
    fs::write(
        &policy_path,
        format!("token:readonly:{ro_tok}\ntoken:readwrite:{rw_tok}\ntoken:admin:{ad_tok}\n"),
    )
    .unwrap();
    let ro_tok_path = dir.path().join("ro.tok");
    fs::write(&ro_tok_path, format!("{ro_tok}\n")).unwrap();

    let grpc_port = free_tcp_port();
    let data_port = free_tcp_port();
    let metrics_port = free_tcp_port();
    let resp_port = free_tcp_port();
    let gossip_port = free_udp_port();

    let mut _srv = ChildGuard::spawn(&[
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
        policy_path.to_str().unwrap().to_string(),
        "--require_auth".to_string(),
    ]);
    wait_ready(metrics_port, Some(ro_tok));

    let live_keys: Vec<(Vec<u8>, Vec<u8>)> = vec![
        (vec![0x00, 0x01], b"v-zero".to_vec()),
        (b"scan:a".to_vec(), b"va".to_vec()),
        (b"scan:b".to_vec(), b"vb".to_vec()),
        (b"scan:c".to_vec(), b"vc".to_vec()),
        (b"scan:d".to_vec(), b"vd".to_vec()),
        (vec![0xFF, 0xFE], b"v-hi-fe".to_vec()),
        (vec![0xFF, 0xFF], b"v-hi-ff".to_vec()),
    ];
    let expired_key = b"scan:expired".to_vec();

    let rt = tokio::runtime::Runtime::new().unwrap();
    let grpc_url = format!("http://127.0.0.1:{grpc_port}");
    rt.block_on(async {
        let mut g = HomeKvServiceClient::connect(grpc_url.clone()).await.unwrap();
        for (k, v) in &live_keys {
            g.set(grpc_req(
                SetRequest {
                    key: k.clone(),
                    value: v.clone(),
                    condition: None,
                    ttl: None,
                    return_prev: false,
                    token: None,
                },
                rw_tok,
            ))
            .await
            .expect("grpc set live");
        }
        // Already-expired key (exp = 1 ms epoch < now_ms).
        g.set(grpc_req(
            SetRequest {
                key: expired_key.clone(),
                value: b"dead".to_vec(),
                condition: None,
                ttl: Some(ProtoTtlSpec {
                    kind: TtlKind::TtlAtMs as i32,
                    value_ms: 1,
                }),
                return_prev: false,
                token: None,
            },
            rw_tok,
        ))
        .await
        .expect("grpc set expired");
    });

    // 1. HTTP /v1/kv/scan RBAC, methods, conflict, /v2 404, binary *_b64 pagination.
    assert_eq!(http_req(metrics_port, "GET", "/v1/kv/scan", None, None).0, 401);
    assert_eq!(http_req(metrics_port, "DELETE", "/v1/kv/scan", Some(ad_tok), None).0, 405);
    assert_eq!(http_req(metrics_port, "GET", "/v2/kv/scan", Some(ad_tok), None).0, 404);
    assert_eq!(
        http_req(metrics_port, "GET", "/v1/kv/scan?start=a&cursor=b", Some(ro_tok), None).0,
        400
    );
    for tok in [ro_tok, rw_tok, ad_tok] {
        assert_eq!(http_req(metrics_port, "GET", "/v1/kv/scan?limit=2", Some(tok), None).0, 200);
        assert_eq!(
            http_req(metrics_port, "POST", "/v1/kv/scan", Some(tok), Some(b"{\"limit\":2}")).0,
            200
        );
    }
    let mut http_seen: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    let mut cursor_b64: Option<String> = None;
    loop {
        let mut payload = serde_json::json!({ "limit": 2, "include_values": true });
        if let Some(ref c) = cursor_b64 {
            payload["cursor_b64"] = Value::String(c.clone());
        }
        let body = serde_json::to_vec(&payload).unwrap();
        let (code, resp_text) = http_req(metrics_port, "POST", "/v1/kv/scan", Some(ro_tok), Some(&body));
        assert_eq!(code, 200, "http scan failed: {resp_text}");
        let v: Value = serde_json::from_str(&resp_text).unwrap();
        for item in v["entries"].as_array().unwrap() {
            let k = b64_decode(item["key_b64"].as_str().unwrap());
            let val = b64_decode(item["value_b64"].as_str().unwrap());
            http_seen.push((k, val));
        }
        cursor_b64 = v["next_start_key_b64"].as_str().map(str::to_string);
        if cursor_b64.is_none() {
            break;
        }
    }
    assert_eq!(http_seen, live_keys, "HTTP pagination must return exact ordered live keys with 0 gaps/dups");

    // 2. gRPC homekv.v1/Scan: negative checks, prefix all-0xFF, empty/inverted, pagination.
    rt.block_on(async {
        let mut g = HomeKvServiceClient::connect(grpc_url).await.unwrap();
        assert_eq!(
            g.scan(ScanRequest {
                start_key: Vec::new(),
                end_key: None,
                prefix: None,
                limit: 10,
                include_values: false,
                shard_id: None,
            })
            .await
            .unwrap_err()
            .code(),
            tonic::Code::Unauthenticated
        );
        assert_eq!(
            g.scan(grpc_req(
                ScanRequest {
                    start_key: Vec::new(),
                    end_key: None,
                    prefix: None,
                    limit: 0,
                    include_values: false,
                    shard_id: None,
                },
                ro_tok,
            ))
            .await
            .unwrap_err()
            .code(),
            tonic::Code::InvalidArgument
        );
        // Empty/inverted range returns empty page.
        let inv = g
            .scan(grpc_req(
                ScanRequest {
                    start_key: b"z".to_vec(),
                    end_key: Some(b"a".to_vec()),
                    prefix: None,
                    limit: 10,
                    include_values: true,
                    shard_id: None,
                },
                ro_tok,
            ))
            .await
            .unwrap()
            .into_inner();
        assert!(inv.entries.is_empty() && inv.next_start_key.is_none());

        // All-0xFF prefix.
        let ff = g
            .scan(grpc_req(
                ScanRequest {
                    start_key: Vec::new(),
                    end_key: None,
                    prefix: Some(vec![0xFF, 0xFF]),
                    limit: 10,
                    include_values: true,
                    shard_id: None,
                },
                ro_tok,
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(ff.entries.len(), 1);
        assert_eq!(ff.entries[0].key, vec![0xFF, 0xFF]);
        assert_eq!(ff.entries[0].value.as_deref(), Some(&b"v-hi-ff"[..]));
        assert!(ff.next_start_key.is_none());

        // Paginated scan with limit=2.
        let mut seen = Vec::new();
        let mut start = Vec::new();
        loop {
            let page = g
                .scan(grpc_req(
                    ScanRequest {
                        start_key: start,
                        end_key: None,
                        prefix: None,
                        limit: 2,
                        include_values: true,
                        shard_id: None,
                    },
                    ro_tok,
                ))
                .await
                .unwrap()
                .into_inner();
            for e in page.entries {
                seen.push((e.key, e.value.unwrap_or_default()));
            }
            match page.next_start_key {
                Some(ns) => start = ns,
                None => break,
            }
        }
        assert_eq!(seen, live_keys);
    });

    // 3. Compact v2 ShardScan (negative encode rejections + live authenticated HomeKvClient scan_shard).
    let limits = CodecLimitsV2::default();
    let sample_q = ShardScanQuery {
        start_key: Vec::new(),
        end_key: None,
        prefix: None,
        limit: 10,
        include_values: true,
    };
    assert!(encode_request_v2(
        &RequestV2 {
            request_id: 1,
            shard_id: 0,
            token: Some(homekv::data_model::IdempotencyToken { client_id: 1, seq_no: 1 }),
            payload: RequestPayloadV2::ShardScan(sample_q.clone()),
        },
        limits,
    )
    .is_err());
    assert!(encode_request_v2(
        &RequestV2 {
            request_id: 2,
            shard_id: 0,
            token: None,
            payload: RequestPayloadV2::ShardScan(ShardScanQuery { limit: 0, ..sample_q.clone() }),
        },
        limits,
    )
    .is_err());
    assert!(encode_request_v2(
        &RequestV2 {
            request_id: 3,
            shard_id: 1024,
            token: None,
            payload: RequestPayloadV2::ShardScan(sample_q.clone()),
        },
        limits,
    )
    .is_err());

    let target_shard = shard_for_key(b"scan:a").as_u16();
    rt.block_on(async {
        let transport = Arc::new(
            TlsClientTransport::new(
                None,
                None,
                Some(RedactedToken::new(ro_tok.as_bytes()).unwrap()),
                Duration::from_secs(5),
            )
            .unwrap(),
        );
        let client = HomeKvClient::with_transport(
            ClientConfig::new(vec![format!("127.0.0.1:{data_port}")]),
            transport,
        )
        .unwrap();
        let page = client
            .scan_shard(target_shard, sample_q.clone())
            .await
            .expect("compact v2 scan_shard");
        assert!(page.entries.iter().any(|e| e.key == b"scan:a"));
        assert!(!page.entries.iter().any(|e| e.key == expired_key));

        let global = client
            .scan(ShardScanQuery {
                start_key: Vec::new(),
                end_key: None,
                prefix: Some(b"scan:".to_vec()),
                limit: 10,
                include_values: true,
            })
            .await
            .expect("compact v2 global scan");
        let gkeys: Vec<Vec<u8>> = global.entries.into_iter().map(|e| e.key).collect();
        assert_eq!(gkeys, vec![b"scan:a".to_vec(), b"scan:b".to_vec(), b"scan:c".to_vec(), b"scan:d".to_vec()]);
    });

    // 4. hkvctl scan CLI.
    let hkv_out = Command::new(HKVCTL_BIN)
        .args([
            "--endpoints",
            &format!("127.0.0.1:{data_port}"),
            "--auth-token-file",
            ro_tok_path.to_str().unwrap(),
            "--json",
            "scan",
            "--prefix",
            "scan:",
            "--limit",
            "10",
            "--with-values",
        ])
        .output()
        .expect("run hkvctl scan");
    assert!(
        hkv_out.status.success(),
        "hkvctl scan failed: {}",
        String::from_utf8_lossy(&hkv_out.stderr)
    );
    let hkv_json: Value = serde_json::from_slice(&hkv_out.stdout).unwrap();
    let hkv_keys: Vec<&str> = hkv_json["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["key"].as_str().unwrap())
        .collect();
    assert_eq!(hkv_keys, vec!["scan:a", "scan:b", "scan:c", "scan:d"]);

    // 5. RESP2/RESP3 SCAN (bounded cursor, "0" completion) + HKV.SCAN.
    let resp_addr: SocketAddr = format!("127.0.0.1:{resp_port}").parse().unwrap();
    let mut rs = TcpStream::connect_timeout(&resp_addr, Duration::from_secs(2)).unwrap();
    rs.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    rs.set_write_timeout(Some(Duration::from_secs(5))).unwrap();

    // Unauthenticated SCAN rejected.
    resp_send_cmd(&mut rs, &[b"SCAN", b"0"]);
    assert!(matches!(resp_read_val(&mut rs), RespVal::Error(_)));

    // AUTH with readonly token + HELLO 3.
    resp_send_cmd(&mut rs, &[b"AUTH", ro_tok.as_bytes()]);
    assert!(matches!(resp_read_val(&mut rs), RespVal::Simple(s) if s == "OK"));
    resp_send_cmd(&mut rs, &[b"HELLO", b"3"]);
    let _hello = resp_read_val(&mut rs);

    // Bounded RESP SCAN loop until cursor == "0".
    let mut resp_keys = BTreeSet::new();
    let mut cur = b"0".to_vec();
    for _ in 0..2000 {
        resp_send_cmd(&mut rs, &[b"SCAN", &cur, b"MATCH", b"scan:*", b"COUNT", b"2"]);
        let RespVal::Array(pair) = resp_read_val(&mut rs) else {
            panic!("expected SCAN [cursor, keys]");
        };
        let RespVal::Bulk(Some(next_c)) = &pair[0] else {
            panic!("expected bulk cursor");
        };
        let RespVal::Array(items) = &pair[1] else {
            panic!("expected bulk key array");
        };
        for it in items {
            if let RespVal::Bulk(Some(kb)) = it {
                resp_keys.insert(kb.clone());
            }
        }
        cur = next_c.clone();
        if cur == b"0" {
            break;
        }
    }
    assert_eq!(cur, b"0", "RESP SCAN must terminate at cursor \"0\"");
    let expected_scan_keys: BTreeSet<Vec<u8>> = [b"scan:a", b"scan:b", b"scan:c", b"scan:d"]
        .into_iter()
        .map(|k| k.to_vec())
        .collect();
    assert_eq!(resp_keys, expected_scan_keys);

    // HKV.SCAN strict global order + WITHVALUES (args: start end [PREFIX ...] [LIMIT ...] [WITHVALUES]).
    resp_send_cmd(&mut rs, &[b"HKV.SCAN", b"", b"", b"PREFIX", b"scan:", b"LIMIT", b"10", b"WITHVALUES"]);
    let hkv_resp = resp_read_val(&mut rs);
    let RespVal::Array(top) = hkv_resp else {
        panic!("expected HKV.SCAN array, got {hkv_resp:?}");
    };
    let RespVal::Array(entries) = &top[0] else {
        panic!("expected HKV.SCAN entries array");
    };
    let mut got_hkv = Vec::new();
    for e in entries {
        if let RespVal::Array(cols) = e {
            if let (RespVal::Bulk(Some(k)), Some(RespVal::Bulk(Some(v)))) = (&cols[0], cols.last()) {
                got_hkv.push((k.clone(), v.clone()));
            }
        }
    }
    let got_keys: Vec<Vec<u8>> = got_hkv.iter().map(|(k, _)| k.clone()).collect();
    assert_eq!(
        got_keys,
        vec![b"scan:a".to_vec(), b"scan:b".to_vec(), b"scan:c".to_vec(), b"scan:d".to_vec()]
    );
    assert!(got_hkv.iter().all(|(k, _)| k != &expired_key));
}

#[tokio::test]
async fn actor_cluster_strong_and_eventual_range_scan() {
    // Part A: 3-node strong cluster-actor with 0-RTT Bodega leases, dirty-key range hold, failover, and Quorum fallback.
    let cluster_id = *b"homekv-rs-act-01";
    let zones = ["us-east-1a", "us-east-1b", "us-east-1c"];
    let mut nodes = Vec::new();
    let mut handles = Vec::new();
    for (idx, zone) in zones.iter().enumerate() {
        let mut cfg = ActorNodeConfig {
            node_id: (idx + 1) as u64,
            cluster_id,
            location: TopologyLocation::new("us-east-1", *zone),
            replication: ReplicationConfig {
                replication_factor: 3,
                spread_policy: ReplicaSpreadPolicy::RegionAndZoneSpread,
                write_consistency: WriteConsistency::Quorum {
                    timeout: Duration::from_secs(2),
                },
                read_consistency: ReadConsistency::Linearizable {
                    timeout: Duration::from_secs(2),
                    lease_scope: ReadLeaseScope::AllReplicas,
                },
            },
            routing_policy: ActorRoutingPolicy::TransparentForward { max_hops: 2 },
            persistence: ActorPersistenceConfig::Memory {
                snapshot_every_n_events: std::num::NonZeroU64::new(128),
            },
            ..ActorNodeConfig::default()
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        cfg.data_endpoint = listener.local_addr().unwrap().to_string();
        let node = Arc::new(ActorClusterNode::start(cfg).await.unwrap());
        let handle = node
            .serve_data_plane_v2_listener(listener, CodecLimitsV2::default(), RuntimeLimits::default())
            .unwrap();
        nodes.push(node);
        handles.push(handle);
    }
    ActorClusterMesh::form(&nodes, Duration::from_secs(5))
        .await
        .unwrap();

    // Pick 8 keys all hashing onto the same shard_id.
    let target_shard = shard_for_key(b"act-seed-0").as_u16();
    let mut shard_keys = Vec::new();
    for i in 0..100_000u32 {
        let k = format!("as-{i:05}").into_bytes();
        if shard_for_key(&k).as_u16() == target_shard {
            shard_keys.push(k);
            if shard_keys.len() == 8 {
                break;
            }
        }
    }
    shard_keys.sort();
    assert_eq!(shard_keys.len(), 8);

    let placement = nodes[0].placement();
    let primary_id = placement.primary_replica_for(target_shard).expect("primary");
    let backup_idx = nodes.iter().position(|n| n.node_id() != primary_id).unwrap();
    let backup = Arc::clone(&nodes[backup_idx]);

    // Write all 8 keys through node 0.
    for (idx, k) in shard_keys.iter().enumerate() {
        nodes[0]
            .execute(
                None,
                DataCommand::Set {
                    key: k.clone(),
                    value: format!("v-{idx}").into_bytes(),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                },
            )
            .await
            .unwrap()
            .unwrap();
    }

    // Establish backup Bodega roster lease (via initial GET), then confirm 0-RTT
    // Linearizable ShardScan increments local_lease_reads_total strictly.
    let _ = backup
        .execute(
            None,
            DataCommand::Get {
                key: shard_keys[0].clone(),
            },
        )
        .await
        .unwrap()
        .unwrap();
    let scan_req = RequestV2 {
        request_id: 1,
        shard_id: target_shard,
        token: None,
        payload: RequestPayloadV2::ShardScan(ShardScanQuery {
            start_key: Vec::new(),
            end_key: None,
            prefix: Some(b"as-".to_vec()),
            limit: 16,
            include_values: true,
        }),
    };
    let backup_handler = backup.data_plane_handler();
    let mut saw_lease_hit = false;
    let lease_before = backup.metrics().local_lease_reads_total;
    for attempt in 0..20 {
        let resp = backup_handler
            .handle_v2(RequestV2 {
                request_id: attempt + 10,
                ..scan_req.clone()
            })
            .await;
        assert_eq!(resp.status, Status::Ok);
        let ResponsePayloadV2::ShardScan(page) = resp.payload else {
            panic!("expected ShardScan");
        };
        let got: Vec<Vec<u8>> = page.entries.into_iter().map(|e| e.key).collect();
        assert_eq!(got, shard_keys);
        if backup.metrics().local_lease_reads_total > lease_before {
            saw_lease_hit = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(saw_lease_hit, "backup 0-RTT Bodega lease scan must increment local_lease_reads_total");

    // Concurrent write + scan (dirty-key range hold safety).
    let writer_node = Arc::clone(&nodes[0]);
    let mut update_keys = shard_keys.clone();
    let writer = tokio::spawn(async move {
        for round in 0..10u32 {
            let k = update_keys.remove(0);
            writer_node
                .execute(
                    None,
                    DataCommand::Set {
                        key: k.clone(),
                        value: format!("upd-{round}").into_bytes(),
                        condition: SetCondition::Always,
                        ttl: TtlSpec::Clear,
                        return_prev: false,
                    },
                )
                .await
                .unwrap()
                .unwrap();
            update_keys.push(k);
        }
    });
    for i in 0..20u64 {
        let resp = backup_handler
            .handle_v2(RequestV2 {
                request_id: 100 + i,
                ..scan_req.clone()
            })
            .await;
        assert_eq!(resp.status, Status::Ok);
        let ResponsePayloadV2::ShardScan(page) = resp.payload else {
            panic!("expected ShardScan");
        };
        let got: Vec<Vec<u8>> = page.entries.into_iter().map(|e| e.key).collect();
        assert_eq!(got, shard_keys, "concurrent dirty-key scan must preserve complete key set");
    }
    writer.await.unwrap();

    // Primary failover continuity: transfer primary to backup and confirm linearizable scan continues.
    let old_primary_idx = nodes.iter().position(|n| n.node_id() == primary_id).unwrap();
    let new_primary_id = backup.node_id();
    nodes[old_primary_idx]
        .transfer_shard_primary(target_shard, new_primary_id)
        .await
        .expect("transfer_shard_primary");
    let post_failover = backup_handler
        .handle_v2(RequestV2 {
            request_id: 200,
            ..scan_req.clone()
        })
        .await;
    assert_eq!(post_failover.status, Status::Ok);
    let ResponsePayloadV2::ShardScan(page) = post_failover.payload else {
        panic!("expected ShardScan post-failover");
    };
    assert_eq!(
        page.entries.into_iter().map(|e| e.key).collect::<Vec<_>>(),
        shard_keys
    );

    for h in handles {
        h.shutdown().await;
    }
    for n in nodes {
        n.shutdown().await.unwrap();
    }

    // Part B: 3-node eventual cluster-actor (EventualMemoryShard + local_lease_reads_total == 0).
    let ev_cluster_id = *b"homekv-rs-ev-001";
    let mut ev_nodes = Vec::new();
    let mut ev_handles = Vec::new();
    for (idx, zone) in zones.iter().enumerate() {
        let mut cfg = ActorNodeConfig {
            node_id: (idx + 1) as u64,
            cluster_id: ev_cluster_id,
            location: TopologyLocation::new("us-east-1", *zone),
            replication: ReplicationConfig {
                replication_factor: 3,
                spread_policy: ReplicaSpreadPolicy::RegionAndZoneSpread,
                write_consistency: WriteConsistency::One,
                read_consistency: ReadConsistency::LocalOne,
            },
            routing_policy: ActorRoutingPolicy::TransparentForward { max_hops: 2 },
            persistence: ActorPersistenceConfig::Memory {
                snapshot_every_n_events: std::num::NonZeroU64::new(128),
            },
            ..ActorNodeConfig::default()
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        cfg.data_endpoint = listener.local_addr().unwrap().to_string();
        let node = Arc::new(ActorClusterNode::start(cfg).await.unwrap());
        let handle = node
            .serve_data_plane_v2_listener(listener, CodecLimitsV2::default(), RuntimeLimits::default())
            .unwrap();
        ev_nodes.push(node);
        ev_handles.push(handle);
    }
    ActorClusterMesh::form(&ev_nodes, Duration::from_secs(5))
        .await
        .unwrap();

    for k in &shard_keys {
        ev_nodes[0]
            .execute(
                None,
                DataCommand::Set {
                    key: k.clone(),
                    value: b"ev".to_vec(),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                },
            )
            .await
            .unwrap()
            .unwrap();
    }
    // Wait briefly for EventualMemoryShard async batch flush to replica 1.
    let ev_h = ev_nodes[1].data_plane_handler();
    let mut converged = false;
    for attempt in 0..40 {
        let resp = ev_h
            .handle_v2(RequestV2 {
                request_id: 300 + attempt,
                ..scan_req.clone()
            })
            .await;
        if resp.status == Status::Ok {
            if let ResponsePayloadV2::ShardScan(page) = resp.payload {
                if page.entries.len() == shard_keys.len() {
                    assert_eq!(
                        page.entries.into_iter().map(|e| e.key).collect::<Vec<_>>(),
                        shard_keys
                    );
                    converged = true;
                    break;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(converged, "eventual shard scan did not converge");
    for n in &ev_nodes {
        assert_eq!(n.metrics().local_lease_reads_total, 0);
    }

    for h in ev_handles {
        h.shutdown().await;
    }
    for n in ev_nodes {
        n.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn raft_cluster_linearizable_range_scan() {
    let dir = TempDir::new("raft-scan");
    let shard_id: u16 = 7;
    let port_base = 44_000 + (std::process::id() % 10_000) as u16;
    let bootstrap = ThreeNodeBootstrap::new(
        "homekv-rs-raft-scan",
        [
            BootstrapNode { id: 1, raft_endpoint: format!("127.0.0.1:{}", port_base + 1) },
            BootstrapNode { id: 2, raft_endpoint: format!("127.0.0.1:{}", port_base + 2) },
            BootstrapNode { id: 3, raft_endpoint: format!("127.0.0.1:{}", port_base + 3) },
        ],
    )
    .unwrap();
    let links = TestLinkController::default();

    let mut factories = BTreeMap::new();
    let mut nodes: BTreeMap<RaftNodeId, Raft<HomeKvRaftConfig>> = BTreeMap::new();
    let mut sms = BTreeMap::new();
    let mut clocks = BTreeMap::new();
    for id in 1..=3u64 {
        let cfg = Arc::new(
            Config {
                cluster_name: "homekv-rs-raft-scan".to_string(),
                heartbeat_interval: 25,
                election_timeout_min: 120,
                election_timeout_max: 240,
                enable_elect: id == 1,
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
            dir.path().join(format!("node-{id}.raft")),
            RaftWalConfig::default(),
        )
        .unwrap();
        let sm = HomeKvStateMachine::open_with_data_limits(
            dir.path().join(format!("node-{id}.snapshot")),
            DEFAULT_SNAPSHOT_RECEIVE_LIMIT_BYTES,
            DataModelLimits::default(),
        )
        .unwrap();
        let raft = Raft::new(id, cfg, factory.clone(), store, sm.clone())
            .await
            .unwrap();
        factories.insert(id, factory);
        nodes.insert(id, raft);
        sms.insert(id, sm);
        clocks.insert(id, Arc::new(SimClock::new(1_000)));
    }
    for factory in factories.values() {
        for (id, raft) in &nodes {
            factory.register_handler(*id, Arc::new(raft.clone())).unwrap();
        }
    }
    let members = BTreeMap::from([
        (1, RaftNode::new(format!("127.0.0.1:{}", port_base + 1))),
        (2, RaftNode::new(format!("127.0.0.1:{}", port_base + 2))),
        (3, RaftNode::new(format!("127.0.0.1:{}", port_base + 3))),
    ]);
    match nodes[&1].initialize(members).await {
        Ok(_) | Err(openraft::error::RaftError::APIError(InitializeError::NotAllowed(_))) => {}
        Err(e) => panic!("initialize raft failed: {e:?}"),
    }

    let mut listeners = BTreeMap::new();
    let mut endpoints = BTreeMap::new();
    for id in 1..=3u64 {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        endpoints.insert(id, l.local_addr().unwrap().to_string());
        listeners.insert(id, l);
    }
    let mut handlers = BTreeMap::new();
    let mut tasks = Vec::new();
    for id in 1..=3u64 {
        let h = ReplicatedShardRequestHandler::new_with_clock(
            nodes[&id].clone(),
            sms[&id].clone(),
            shard_id,
            64,
            clocks[&id].clone(),
        )
        .with_redirect_metadata(1, endpoints.clone());
        let l = listeners.remove(&id).unwrap();
        let h_arc = Arc::new(h.clone());
        let m = Arc::new(DataPlaneV2Metrics::default());
        tasks.push(tokio::spawn(async move {
            let _ = serve_listener_v2_with_metrics(
                l,
                h_arc,
                CodecLimitsV2::default(),
                RuntimeLimits::default(),
                m,
            )
            .await;
        }));
        handlers.insert(id, h);
    }

    // Wait for node 1 to become leader.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        if nodes[&1].metrics().borrow().current_leader == Some(1) {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "node 1 did not become leader");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let find_key = |prefix: &[u8]| -> Vec<u8> {
        for i in 0..100_000u32 {
            let mut k = prefix.to_vec();
            k.extend_from_slice(&i.to_be_bytes());
            if shard_for_key(&k).as_u16() == shard_id {
                return k;
            }
        }
        panic!("no key matching shard {shard_id}");
    };
    let k_lo = find_key(&[0x00, 0x01]);
    let k_exp = find_key(b"e:");
    let k_keep = find_key(b"k:");
    let k_hi = find_key(&[0xFF, 0xFF]);

    // Write 4 keys on shard 7 (one expiring at 1500 ms, plus binary 0x00 / 0xFF keys).
    let writes = vec![
        (k_lo.clone(), b"lo".to_vec(), TtlSpec::Clear),
        (k_exp.clone(), b"temp".to_vec(), TtlSpec::AbsoluteMs(1_500)),
        (k_keep.clone(), b"perm".to_vec(), TtlSpec::Clear),
        (k_hi.clone(), b"hi".to_vec(), TtlSpec::Clear),
    ];
    for (idx, (k, v, ttl)) in writes.iter().enumerate() {
        let resp = handlers[&1]
            .handle_v2(RequestV2 {
                request_id: idx as u64 + 1,
                shard_id,
                token: None,
                payload: RequestPayloadV2::Data(DataCommand::Set {
                    key: k.clone(),
                    value: v.clone(),
                    condition: SetCondition::Always,
                    ttl: *ttl,
                    return_prev: false,
                }),
            })
            .await;
        assert_eq!(resp.status, Status::Ok);
    }

    // Advance SimClock on leader to exact expiry boundary (1_500 ms -> expired since as_of_ts_ms >= exp).
    clocks[&1].set_ms(1_500);

    // Follower must reject with StaleRouteOrNotOwner redirect hinting leader 1.
    let fol = handlers[&2]
        .handle_v2(RequestV2 {
            request_id: 50,
            shard_id,
            token: None,
            payload: RequestPayloadV2::ShardScan(ShardScanQuery {
                start_key: Vec::new(),
                end_key: None,
                prefix: None,
                limit: 10,
                include_values: true,
            }),
        })
        .await;
    assert_eq!(fol.status, Status::StaleRouteOrNotOwner);

    // Leader linearizable scan returns only the 3 live keys in strict order.
    let lead_resp = handlers[&1]
        .handle_v2(RequestV2 {
            request_id: 51,
            shard_id,
            token: None,
            payload: RequestPayloadV2::ShardScan(ShardScanQuery {
                start_key: Vec::new(),
                end_key: None,
                prefix: None,
                limit: 10,
                include_values: true,
            }),
        })
        .await;
    assert_eq!(lead_resp.status, Status::Ok);
    let ResponsePayloadV2::ShardScan(page) = lead_resp.payload else {
        panic!("expected ShardScan");
    };
    assert_eq!(
        page.entries.iter().map(|e| e.key.clone()).collect::<Vec<_>>(),
        vec![k_lo.clone(), k_keep.clone(), k_hi.clone()]
    );
    assert!(page.next_start_key.is_none());

    // HomeKvClient hitting follower follows redirect to leader and sees identical live page.
    let client = HomeKvClient::connect(ClientConfig::new(vec![endpoints[&2].clone()]))
        .await
        .unwrap();
    let via_client = client
        .scan_shard(
            shard_id,
            ShardScanQuery {
                start_key: Vec::new(),
                end_key: None,
                prefix: None,
                limit: 2,
                include_values: false,
            },
        )
        .await
        .expect("client scan_shard follows redirect");
    assert_eq!(
        via_client.entries.iter().map(|e| e.key.clone()).collect::<Vec<_>>(),
        vec![k_lo, k_keep]
    );
    assert_eq!(via_client.next_start_key, Some(k_hi));

    for t in tasks {
        t.abort();
    }
    for (_, raft) in nodes {
        let _ = raft.shutdown().await;
    }
}
