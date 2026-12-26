use std::collections::BTreeMap;
use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Output, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use homekv::data_model::{DataCommand, TotalF64};
use homekv::data_plane::{
    decode_prefix_versioned, decode_response_v2, encode_request, encode_request_v2, CodecLimits,
    CodecLimitsV2, Request, RequestBody, RequestPayloadV2, RequestV2, ResponsePayloadV2, Status,
    FRAME_PREFIX_LEN, VERSION_V2,
};
use homekv::resp_gateway::{spawn_resp_gateway, RespBackend, RespGatewayConfig, RespMode};
use homekv::storage::{shard_for_key, ShardStore};
use serde_json::Value;
use tonic::metadata::MetadataValue;
use tonic::Code;

#[allow(dead_code, clippy::all)]
mod homekv_v1 {
    tonic::include_proto!("homekv.v1");
}

use homekv_v1::home_kv_service_client::HomeKvServiceClient;
use homekv_v1::{
    command, AdminReloadTlsRequest, AdminShardRequest, AdminStatusRequest,
    AdminTransferLeaderRequest, BatchItem, Command as ProtoCommand, DeleteCondition,
    DeleteConditionKind, DeleteRequest, ExecuteBatchRequest, ExecuteCommandRequest, ExistsRequest,
    FieldValue, GetCmd, GetMetricsRequest, GetRequest, GetTopologyRequest, HDelRequest,
    HGetAllRequest, HGetRequest, HSetRequest, IncrByRequest, LPopRequest, LPushRequest,
    LRangeRequest, RPopRequest, RPushRequest, SAddRequest, SMembersRequest, SRemRequest,
    ScoredMember, SetCmd, SetCondition, SetConditionKind, SetRequest, TtlKind, TtlSpec,
    TypeRequest, ZAddRequest, ZRangeRequest, ZRemRequest,
};

const HOMEKV_BIN: &str = env!("CARGO_BIN_EXE_homekv");
const HKVCTL_BIN: &str = env!("CARGO_BIN_EXE_hkvctl");
const HKVWAL_BIN: &str = env!("CARGO_BIN_EXE_hkvwal");

const SINGLE_SERIES_COUNT: usize = 33;
#[cfg(feature = "cluster-actor")]
const ACTOR_SERIES_COUNT: usize = 61;
#[cfg(feature = "cluster-raft")]
const RAFT_SERIES_COUNT: usize = 31;

static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);
static SERIAL_TEST_LOCK: Mutex<()> = Mutex::new(());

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
        let path = std::env::temp_dir().join(format!("homekv-{prefix}-{pid}-{nanos}-{seq}"));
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
        self.child.as_mut().expect("child still running").try_wait()
    }

    #[cfg(unix)]
    fn send_sigterm(&mut self, timeout: Duration) -> (ExitStatus, String, String) {
        let mut child = self.child.take().expect("child still running");
        let pid = child.id() as libc::pid_t;
        let rc = unsafe { libc::kill(pid, libc::SIGTERM) };
        assert_eq!(rc, 0, "SIGTERM failed for pid {pid}");
        let deadline = Instant::now() + timeout;
        let status = loop {
            if let Some(status) = child.try_wait().expect("try_wait") {
                break status;
            }
            if Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("homekv pid {pid} did not exit after SIGTERM");
            }
            std::thread::sleep(Duration::from_millis(25));
        };
        let mut stdout = String::new();
        if let Some(mut out) = child.stdout.take() {
            out.read_to_string(&mut stdout).expect("read stdout");
        }
        let mut stderr = String::new();
        if let Some(mut err) = child.stderr.take() {
            err.read_to_string(&mut stderr).expect("read stderr");
        }
        (status, stdout, stderr)
    }

    #[cfg(not(unix))]
    fn send_sigterm(&mut self, _timeout: Duration) -> (ExitStatus, String, String) {
        let mut child = self.child.take().expect("child still running");
        let _ = child.kill();
        let output = child.wait_with_output().expect("wait_with_output");
        (
            output.status,
            String::from_utf8_lossy(&output.stdout).into_owned(),
            String::from_utf8_lossy(&output.stderr).into_owned(),
        )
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
        .expect("bind tcp")
        .local_addr()
        .expect("local_addr")
        .port()
}

fn free_udp_port() -> u16 {
    UdpSocket::bind("127.0.0.1:0")
        .expect("bind udp")
        .local_addr()
        .expect("local_addr")
        .port()
}

fn spawn_homekv(args: &[String]) -> ChildGuard {
    let child = Command::new(HOMEKV_BIN)
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn homekv");
    ChildGuard::new(child)
}

fn raw_http(port: u16, req: &[u8]) -> std::io::Result<(u16, String, String)> {
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().expect("socket addr");
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(2))?;
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    stream.set_write_timeout(Some(Duration::from_secs(5)))?;
    stream.write_all(req)?;
    stream.shutdown(std::net::Shutdown::Write)?;
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf)?;
    let text = String::from_utf8(buf).expect("UTF-8 HTTP response");
    let (head, body) = text
        .split_once("\r\n\r\n")
        .unwrap_or_else(|| panic!("malformed HTTP response: {text:?}"));
    let status_line = head.lines().next().unwrap_or("");
    let status = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or_else(|| panic!("invalid status line: {status_line:?}"));
    Ok((status, head.to_string(), body.to_string()))
}

fn http_req(
    port: u16,
    method: &str,
    path: &str,
    bearer: Option<&str>,
    body: Option<&str>,
) -> (u16, String, String) {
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
    raw_http(port, req.as_bytes()).expect("http request")
}

fn wait_for_ready(guard: &mut ChildGuard, metrics_port: u16, bearer: Option<&str>, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    let mut req = String::from("GET /readyz HTTP/1.1\r\nHost: 127.0.0.1\r\n");
    if let Some(tok) = bearer {
        req.push_str(&format!("Authorization: Bearer {tok}\r\n"));
    }
    req.push_str("\r\n");
    loop {
        if let Some(status) = guard.try_wait().expect("try_wait") {
            panic!("homekv exited prematurely with {status}");
        }
        if let Ok((200, _, _)) = raw_http(metrics_port, req.as_bytes()) {
            return;
        }
        if Instant::now() >= deadline {
            panic!("homekv on metrics_port={metrics_port} did not become ready within {timeout:?}");
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn count_prometheus_series(body: &str) -> usize {
    body.lines()
        .filter(|line| {
            let trimmed = line.trim();
            !trimmed.is_empty() && !trimmed.starts_with('#')
        })
        .count()
}

fn base64_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity((input.len() + 2) / 3 * 4);
    let mut i = 0;
    while i < input.len() {
        let b0 = input[i];
        let b1 = if i + 1 < input.len() { input[i + 1] } else { 0 };
        let b2 = if i + 2 < input.len() { input[i + 2] } else { 0 };
        let n = (u32::from(b0) << 16) | (u32::from(b1) << 8) | u32::from(b2);
        out.push(TABLE[((n >> 18) & 0x3F) as usize] as char);
        out.push(TABLE[((n >> 12) & 0x3F) as usize] as char);
        if i + 1 < input.len() {
            out.push(TABLE[((n >> 6) & 0x3F) as usize] as char);
        } else {
            out.push('=');
        }
        if i + 2 < input.len() {
            out.push(TABLE[(n & 0x3F) as usize] as char);
        } else {
            out.push('=');
        }
        i += 3;
    }
    out
}

fn grpc_req<T>(msg: T, token: &str) -> tonic::Request<T> {
    let mut req = tonic::Request::new(msg);
    let val = MetadataValue::try_from(format!("Bearer {token}")).expect("bearer header");
    req.metadata_mut().insert("authorization", val);
    req
}

fn run_hkvctl(args: &[&str]) -> Output {
    Command::new(HKVCTL_BIN)
        .args(args)
        .output()
        .expect("run hkvctl")
}

fn resp_cmd(parts: &[&[u8]]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", parts.len()).into_bytes();
    for part in parts {
        out.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
        out.extend_from_slice(part);
        out.extend_from_slice(b"\r\n");
    }
    out
}

fn read_resp_available(stream: &mut TcpStream, needle_count: usize, marker: &[u8]) -> String {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        match stream.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => {
                buf.extend_from_slice(&chunk[..n]);
                let text = String::from_utf8_lossy(&buf);
                if text.matches("\r\n").count() >= needle_count
                    && (marker.is_empty() || buf.windows(marker.len()).any(|w| w == marker))
                {
                    return text.into_owned();
                }
            }
            Err(err)
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                break;
            }
            Err(err) => panic!("read resp failed: {err}"),
        }
    }
    String::from_utf8_lossy(&buf).into_owned()
}

fn send_resp_and_read(addr: SocketAddr, payload: &[u8]) -> String {
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(2)).expect("connect resp");
    stream
        .set_read_timeout(Some(Duration::from_millis(250)))
        .expect("read timeout");
    stream
        .set_write_timeout(Some(Duration::from_secs(2)))
        .expect("write timeout");
    stream.write_all(payload).expect("write resp");
    read_resp_available(&mut stream, 1, b"")
}

#[cfg(feature = "cluster-actor")]
fn snapshot_dir_bytes_and_mtimes(root: &Path) -> BTreeMap<String, (Vec<u8>, Option<SystemTime>)> {
    fn walk(base: &Path, cur: &Path, out: &mut BTreeMap<String, (Vec<u8>, Option<SystemTime>)>) {
        for entry in fs::read_dir(cur).expect("read_dir") {
            let entry = entry.expect("dir entry");
            let path = entry.path();
            let rel = path
                .strip_prefix(base)
                .expect("strip prefix")
                .to_string_lossy()
                .into_owned();
            let meta = fs::symlink_metadata(&path).expect("symlink_metadata");
            if meta.is_dir() {
                out.insert(format!("{rel}/"), (Vec::new(), meta.modified().ok()));
                walk(base, &path, out);
            } else {
                out.insert(
                    rel,
                    (fs::read(&path).expect("read file"), meta.modified().ok()),
                );
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(root, root, &mut out);
    out
}

#[test]
fn live_data_port_rejects_v1_frames_fail_closed_and_serves_pipelined_v2() {
    let _lock = SERIAL_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let grpc_port = free_tcp_port();
    let data_port = free_tcp_port();
    let metrics_port = free_tcp_port();
    let gossip_port = free_udp_port();

    let mut server = spawn_homekv(&[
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
        "--gossip_port".to_string(),
        gossip_port.to_string(),
    ]);
    wait_for_ready(&mut server, metrics_port, None, Duration::from_secs(15));

    // Send a legacy VERSION_V1 frame directly to live --data_port.
    let v1_limits = CodecLimits::default();
    let v1_frame = encode_request(
        &Request {
            request_id: 1,
            shard_id: shard_for_key(b"legacy-v1-key").as_u16(),
            body: RequestBody::Get {
                key: b"legacy-v1-key".to_vec(),
            },
        },
        v1_limits,
    )
    .expect("encode v1");
    let data_addr: SocketAddr = format!("127.0.0.1:{data_port}").parse().unwrap();
    {
        let mut tcp = TcpStream::connect_timeout(&data_addr, Duration::from_secs(2)).unwrap();
        tcp.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        tcp.write_all(&v1_frame).unwrap();
        let mut reply = Vec::new();
        let read_res = tcp.read_to_end(&mut reply);
        // Server rejects VERSION_V1 fail-closed by closing the socket without serving a v1 reply.
        assert!(read_res.is_ok() || read_res.as_ref().err().is_some());
        assert!(reply.is_empty(), "expected zero reply bytes for legacy v1 frame, got {reply:?}");
    }

    // Wait briefly for server metrics counter to reflect v1 rejection.
    let deadline = Instant::now() + Duration::from_secs(3);
    let mut saw_reject = false;
    while Instant::now() < deadline {
        let (code, _, body) = http_req(metrics_port, "GET", "/metrics", None, None);
        assert_eq!(code, 200);
        if body.contains("homekv_dp_v2_v1_frames_rejected 1") {
            saw_reject = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(saw_reject, "expected homekv_dp_v2_v1_frames_rejected 1 on /metrics");

    // Verify gRPC GetMetrics and HTTP /v1/admin/status agree on rejection count.
    let (status_code, _, status_body) = http_req(metrics_port, "GET", "/v1/admin/status", None, None);
    assert_eq!(status_code, 200);
    let status_json: Value = serde_json::from_str(&status_body).unwrap();
    assert!(status_json["metrics"]["dp_frames_rejected"].as_u64().unwrap() >= 1);

    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let mut client = HomeKvServiceClient::connect(format!("http://127.0.0.1:{grpc_port}"))
            .await
            .expect("connect grpc");
        let gm = client
            .get_metrics(GetMetricsRequest {})
            .await
            .unwrap()
            .into_inner();
        assert!(gm.dp_frames_rejected >= 1);
    });

    // Fresh connection: pipelined v2 SET + GET round-trip succeeds!
    let v2_limits = CodecLimitsV2::default();
    let key = b"pipe-v2-key".to_vec();
    let shard_id = shard_for_key(&key).as_u16();
    let set_frame = encode_request_v2(
        &RequestV2 {
            request_id: 10,
            shard_id,
            token: None,
            payload: RequestPayloadV2::Data(DataCommand::Set {
                key: key.clone(),
                value: b"pipe-v2-val".to_vec(),
                condition: homekv::data_model::SetCondition::Always,
                ttl: homekv::data_model::TtlSpec::Clear,
                return_prev: false,
            }),
        },
        v2_limits,
    )
    .unwrap();
    let get_frame = encode_request_v2(
        &RequestV2 {
            request_id: 11,
            shard_id,
            token: None,
            payload: RequestPayloadV2::Data(DataCommand::Get { key }),
        },
        v2_limits,
    )
    .unwrap();
    {
        let mut tcp = TcpStream::connect_timeout(&data_addr, Duration::from_secs(2)).unwrap();
        tcp.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
        let mut pipelined = set_frame;
        pipelined.extend_from_slice(&get_frame);
        tcp.write_all(&pipelined).unwrap();
        tcp.shutdown(std::net::Shutdown::Write).unwrap();
        let mut resp_bytes = Vec::new();
        tcp.read_to_end(&mut resp_bytes).unwrap();
        let mut offset = 0usize;
        let mut saw_set = false;
        let mut saw_get = false;
        for _ in 0..2 {
            let prefix = decode_prefix_versioned(&resp_bytes[offset..], v1_limits).unwrap();
            assert_eq!(prefix.version, VERSION_V2, "expected v2 response prefix, got {prefix:?}");
            let end = offset + FRAME_PREFIX_LEN + prefix.payload_len as usize;
            let resp = decode_response_v2(&resp_bytes[offset..end], v2_limits).unwrap();
            assert_eq!(resp.status, Status::Ok);
            match (resp.request_id, resp.payload) {
                (10, ResponsePayloadV2::Data(_)) => saw_set = true,
                (11, ResponsePayloadV2::Data(homekv::data_model::DataResponse::OptBytes(Some(v)))) => {
                    assert_eq!(v, b"pipe-v2-val");
                    saw_get = true;
                }
                other => panic!("unexpected pipelined v2 response: {other:?}"),
            }
            offset = end;
        }
        assert!(saw_set && saw_get);
        assert_eq!(offset, resp_bytes.len());
    }

    let (exit, stdout, _) = server.send_sigterm(Duration::from_secs(10));
    assert_eq!(exit.code(), Some(0));
    assert!(stdout.is_empty());
}

#[test]
fn http_v1_grpc_v1_hkvctl_admin_and_resp_single_mode() {
    let _lock = SERIAL_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = TempDir::new("c3-single");
    let ro_tok = "c3-readonly-token-0123456789";
    let rw_tok = "c3-readwrite-token-0123456789";
    let ad_tok = "c3-admin-token-0123456789abcd";
    let policy_path = dir.path().join("tokens.policy");
    fs::write(
        &policy_path,
        format!("token:readonly:{ro_tok}\ntoken:readwrite:{rw_tok}\ntoken:admin:{ad_tok}\n"),
    )
    .unwrap();
    let ad_tok_path = dir.path().join("admin.tok");
    fs::write(&ad_tok_path, format!("{ad_tok}\n")).unwrap();

    let grpc_port = free_tcp_port();
    let data_port = free_tcp_port();
    let metrics_port = free_tcp_port();
    let resp_port = free_tcp_port();
    let gossip_port = free_udp_port();

    let mut server = spawn_homekv(&[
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
    wait_for_ready(&mut server, metrics_port, Some(ro_tok), Duration::from_secs(15));

    // Operational endpoints & fixed series count (--require_auth applies fail-closed).
    assert_eq!(http_req(metrics_port, "GET", "/healthz", None, None).0, 401);
    let (code, _, _) = http_req(metrics_port, "GET", "/healthz", Some(ro_tok), None);
    assert_eq!(code, 200);
    let (code, _, metrics_body) = http_req(metrics_port, "GET", "/metrics", Some(ro_tok), None);
    assert_eq!(code, 200);
    assert_eq!(count_prometheus_series(&metrics_body), SINGLE_SERIES_COUNT);

    // /v2 and /v2/* -> 404.
    assert_eq!(http_req(metrics_port, "GET", "/v2", Some(ad_tok), None).0, 404);
    assert_eq!(http_req(metrics_port, "GET", "/v2/kv/a", Some(ad_tok), None).0, 404);

    // Framing guards: Transfer-Encoding: chunked -> 400; Content-Length > 4 MiB -> 413.
    let chunked_req = format!(
        "POST /v1/kv HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {ad_tok}\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n"
    );
    assert_eq!(raw_http(metrics_port, chunked_req.as_bytes()).unwrap().0, 400);
    let oversize_req = format!(
        "POST /v1/kv HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {ad_tok}\r\nContent-Length: 5242880\r\n\r\n"
    );
    assert_eq!(raw_http(metrics_port, oversize_req.as_bytes()).unwrap().0, 413);

    // RBAC: missing/bad token -> 401; readonly write/admin -> 403; readwrite admin -> 403.
    assert_eq!(http_req(metrics_port, "GET", "/v1/kv/foo", None, None).0, 401);
    assert_eq!(http_req(metrics_port, "GET", "/v1/kv/foo", Some("wrong-token"), None).0, 401);
    assert_eq!(
        http_req(
            metrics_port,
            "PUT",
            "/v1/kv/foo",
            Some(ro_tok),
            Some(r#"{"value":"bar"}"#)
        )
        .0,
        403
    );
    assert_eq!(http_req(metrics_port, "GET", "/v1/admin/status", Some(ro_tok), None).0, 403);
    assert_eq!(http_req(metrics_port, "GET", "/v1/admin/status", Some(rw_tok), None).0, 403);

    // Full /v1/* HTTP-JSON surface.
    let (c, _, b) = http_req(
        metrics_port,
        "POST",
        "/v1/kv",
        Some(rw_tok),
        Some(r#"{"key":"hk","value":"hv"}"#),
    );
    assert_eq!(c, 200, "{b}");
    let (c, _, b) = http_req(metrics_port, "GET", "/v1/kv/hk", Some(ro_tok), None);
    assert_eq!(c, 200, "{b}");
    let kv_b64 = base64_encode(b"hv");
    assert!(b.contains(&kv_b64) || b.contains("hv"), "{b}");
    assert_eq!(
        http_req(
            metrics_port,
            "PUT",
            "/v1/kv/hk2",
            Some(rw_tok),
            Some(r#"{"value":"v2","if_absent":true}"#)
        )
        .0,
        200
    );
    assert_eq!(http_req(metrics_port, "DELETE", "/v1/kv/hk2", Some(rw_tok), None).0, 200);
    assert!(http_req(
        metrics_port,
        "POST",
        "/v1/int/incrby",
        Some(rw_tok),
        Some(r#"{"key":"cnt","delta":7}"#)
    )
    .2
    .contains("\"value\":7"));
    assert!(http_req(
        metrics_port,
        "POST",
        "/v1/hash/hset",
        Some(rw_tok),
        Some(r#"{"key":"hh","field":"f1","value":"v1"}"#)
    )
    .2
    .contains("\"value\":1"));
    assert!(http_req(
        metrics_port,
        "POST",
        "/v1/list/rpush",
        Some(rw_tok),
        Some(r#"{"key":"hl","values":["a","b"]}"#)
    )
    .2
    .contains("\"value\":2"));
    assert!(http_req(
        metrics_port,
        "POST",
        "/v1/set/sadd",
        Some(rw_tok),
        Some(r#"{"key":"hs","members":["m1","m2"]}"#)
    )
    .2
    .contains("\"value\":2"));
    assert!(http_req(
        metrics_port,
        "POST",
        "/v1/zset/zadd",
        Some(rw_tok),
        Some(r#"{"key":"hz","items":[{"score":2.5,"member":"x"}]}"#)
    )
    .2
    .contains("\"value\":1"));
    assert!(http_req(
        metrics_port,
        "POST",
        "/v1/batch",
        Some(rw_tok),
        Some(r#"{"commands":[{"op":"set","key":"bk","value":"bv"},{"op":"get","key":"bk"}]}"#)
    )
    .2
    .contains("bv"));
    assert!(http_req(metrics_port, "GET", "/v1/topology", Some(ro_tok), None)
        .2
        .contains("\"placement_epoch\":1"));
    assert_eq!(
        http_req(metrics_port, "GET", "/v1/admin/status", Some(ad_tok), None).0,
        200
    );
    assert_eq!(
        http_req(metrics_port, "GET", "/v1/admin/shard?shard_id=0", Some(ad_tok), None).0,
        200
    );
    assert_eq!(
        http_req(
            metrics_port,
            "POST",
            "/v1/admin/transfer-leader",
            Some(ad_tok),
            Some(r#"{"shard_id":0,"target_node_id":2}"#)
        )
        .0,
        409
    );
    assert_eq!(
        http_req(metrics_port, "POST", "/v1/admin/reload-tls", Some(ad_tok), Some("{}"))
            .0,
        200
    );

    // homekv.v1.HomeKvService gRPC full surface (binary keys/values, CAS/TTL, collections, batch, topology, metrics, admin).
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let mut client = HomeKvServiceClient::connect(format!("http://127.0.0.1:{grpc_port}"))
            .await
            .expect("connect grpc");

        let bin_key = vec![0x00, 0xFF, 0xFE, b'k'];
        let bin_val = vec![0xDE, 0xAD, 0xBE, 0xEF];
        let set_resp = client
            .set(grpc_req(
                SetRequest {
                    key: bin_key.clone(),
                    value: bin_val.clone(),
                    condition: Some(SetCondition {
                        kind: SetConditionKind::SetConditionIfAbsent as i32,
                        version: 0,
                        value: Vec::new(),
                    }),
                    ttl: Some(TtlSpec {
                        kind: TtlKind::TtlRelativeMs as i32,
                        value_ms: 60_000,
                    }),
                    return_prev: false,
                    token: None,
                },
                rw_tok,
            ))
            .await
            .unwrap()
            .into_inner();
        assert!(set_resp.applied);
        let get_resp = client
            .get(grpc_req(GetRequest { keys: vec![bin_key.clone()] }, ro_tok))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(get_resp.entries[0].value.as_deref(), Some(bin_val.as_slice()));
        assert!(client
            .exists(grpc_req(ExistsRequest { key: bin_key.clone() }, ro_tok))
            .await
            .unwrap()
            .into_inner()
            .exists);
        let _ = client
            .r#type(grpc_req(TypeRequest { key: bin_key.clone() }, ro_tok))
            .await
            .unwrap();
        let del_resp = client
            .delete(grpc_req(
                DeleteRequest {
                    key: bin_key,
                    condition: Some(DeleteCondition {
                        kind: DeleteConditionKind::DeleteConditionIfVersion as i32,
                        version: set_resp.version,
                        value: Vec::new(),
                    }),
                    return_prev: true,
                    token: None,
                },
                rw_tok,
            ))
            .await
            .unwrap()
            .into_inner();
        assert!(del_resp.applied);

        assert_eq!(
            client
                .incr_by(grpc_req(
                    IncrByRequest {
                        key: b"gi".to_vec(),
                        delta: 42,
                        token: None,
                    },
                    rw_tok
                ))
                .await
                .unwrap()
                .into_inner()
                .value,
            42
        );
        client
            .h_set(grpc_req(
                HSetRequest {
                    key: b"gh".to_vec(),
                    entries: vec![FieldValue {
                        field: b"f".to_vec(),
                        value: b"v".to_vec(),
                    }],
                    token: None,
                },
                rw_tok,
            ))
            .await
            .unwrap();
        assert_eq!(
            client
                .h_get(grpc_req(
                    HGetRequest {
                        key: b"gh".to_vec(),
                        field: b"f".to_vec(),
                    },
                    ro_tok
                ))
                .await
                .unwrap()
                .into_inner()
                .value
                .as_deref(),
            Some(&b"v"[..])
        );
        assert_eq!(
            client
                .h_get_all(grpc_req(HGetAllRequest { key: b"gh".to_vec() }, ro_tok))
                .await
                .unwrap()
                .into_inner()
                .entries
                .len(),
            1
        );
        client
            .h_del(grpc_req(
                HDelRequest {
                    key: b"gh".to_vec(),
                    fields: vec![b"f".to_vec()],
                    token: None,
                },
                rw_tok,
            ))
            .await
            .unwrap();

        client
            .l_push(grpc_req(
                LPushRequest {
                    key: b"gl".to_vec(),
                    values: vec![b"1".to_vec()],
                    token: None,
                },
                rw_tok,
            ))
            .await
            .unwrap();
        client
            .r_push(grpc_req(
                RPushRequest {
                    key: b"gl".to_vec(),
                    values: vec![b"2".to_vec()],
                    token: None,
                },
                rw_tok,
            ))
            .await
            .unwrap();
        assert_eq!(
            client
                .l_range(grpc_req(
                    LRangeRequest {
                        key: b"gl".to_vec(),
                        start: 0,
                        stop: -1,
                    },
                    ro_tok
                ))
                .await
                .unwrap()
                .into_inner()
                .items
                .len(),
            2
        );
        let _ = client
            .l_pop(grpc_req(
                LPopRequest {
                    key: b"gl".to_vec(),
                    count: 1,
                    token: None,
                },
                rw_tok,
            ))
            .await
            .unwrap();
        let _ = client
            .r_pop(grpc_req(
                RPopRequest {
                    key: b"gl".to_vec(),
                    count: 1,
                    token: None,
                },
                rw_tok,
            ))
            .await
            .unwrap();

        client
            .s_add(grpc_req(
                SAddRequest {
                    key: b"gs".to_vec(),
                    members: vec![b"a".to_vec(), b"b".to_vec()],
                    token: None,
                },
                rw_tok,
            ))
            .await
            .unwrap();
        assert_eq!(
            client
                .s_members(grpc_req(SMembersRequest { key: b"gs".to_vec() }, ro_tok))
                .await
                .unwrap()
                .into_inner()
                .members
                .len(),
            2
        );
        client
            .s_rem(grpc_req(
                SRemRequest {
                    key: b"gs".to_vec(),
                    members: vec![b"a".to_vec()],
                    token: None,
                },
                rw_tok,
            ))
            .await
            .unwrap();

        client
            .z_add(grpc_req(
                ZAddRequest {
                    key: b"gz".to_vec(),
                    items: vec![ScoredMember {
                        score: 3.5,
                        member: b"m".to_vec(),
                    }],
                    options: None,
                    token: None,
                },
                rw_tok,
            ))
            .await
            .unwrap();
        assert_eq!(
            client
                .z_range(grpc_req(
                    ZRangeRequest {
                        key: b"gz".to_vec(),
                        start: 0,
                        stop: -1,

                    },
                    ro_tok
                ))
                .await
                .unwrap()
                .into_inner()
                .items
                .len(),
            1
        );
        client
            .z_rem(grpc_req(
                ZRemRequest {
                    key: b"gz".to_vec(),
                    members: vec![b"m".to_vec()],
                    token: None,
                },
                rw_tok,
            ))
            .await
            .unwrap();

        let _ = client
            .execute_command(grpc_req(
                ExecuteCommandRequest {
                    token: None,
                    command: Some(ProtoCommand {
                        op: Some(command::Op::Get(GetCmd {
                            key: b"hk".to_vec(),
                        })),
                    }),
                },
                ro_tok,
            ))
            .await
            .unwrap();
        let batch_resp = client
            .execute_batch(grpc_req(
                ExecuteBatchRequest {
                    items: vec![
                        BatchItem {
                            token: None,
                            command: Some(ProtoCommand {
                                op: Some(command::Op::Set(SetCmd {
                                    key: b"gb".to_vec(),
                                    value: b"gv".to_vec(),
                                    condition: None,
                                    ttl: None,
                                    return_prev: false,
                                })),
                            }),
                        },
                        BatchItem {
                            token: None,
                            command: Some(ProtoCommand {
                                op: Some(command::Op::Get(GetCmd {
                                    key: b"gb".to_vec(),
                                })),
                            }),
                        },
                    ],
                },
                rw_tok,
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(batch_resp.responses.len(), 2);

        let topo = client
            .get_topology(grpc_req(GetTopologyRequest { min_epoch: None }, ro_tok))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(topo.placement_epoch, 1);
        let gm = client
            .get_metrics(grpc_req(GetMetricsRequest {}, ro_tok))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(gm.mode, "single");
        assert!(gm.grpc_commands_total >= 1);

        assert_eq!(
            client
                .admin_status(grpc_req(AdminStatusRequest {}, rw_tok))
                .await
                .unwrap_err()
                .code(),
            Code::PermissionDenied
        );
        let ast = client
            .admin_status(grpc_req(AdminStatusRequest {}, ad_tok))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(ast.mode, "single");
        assert_eq!(
            client
                .admin_shard(grpc_req(AdminShardRequest { shard_id: 0 }, ad_tok))
                .await
                .unwrap()
                .into_inner()
                .shard_id,
            0
        );
        assert!(client
            .admin_reload_tls(grpc_req(AdminReloadTlsRequest {}, ad_tok))
            .await
            .unwrap()
            .into_inner()
            .ok);
        assert_eq!(
            client
                .admin_transfer_leader(grpc_req(
                    AdminTransferLeaderRequest {
                        shard_id: 0,
                        target_node_id: 2,
                    },
                    ad_tok
                ))
                .await
                .unwrap_err()
                .code(),
            Code::FailedPrecondition
        );
    });

    // hkvctl admin CLI against live server.
    let m_addr = format!("127.0.0.1:{metrics_port}");
    let g_addr = format!("127.0.0.1:{grpc_port}");
    let tok_file = ad_tok_path.to_str().unwrap();
    for args in [
        vec!["--metrics-addr", &m_addr, "--auth-token-file", tok_file, "admin", "status"],
        vec!["--metrics-addr", &m_addr, "--auth-token-file", tok_file, "admin", "shard", "--shard-id", "0"],
        vec!["--metrics-addr", &m_addr, "--auth-token-file", tok_file, "admin", "reload-tls"],
        vec!["--grpc-addr", &g_addr, "--auth-token-file", tok_file, "admin", "status"],
    ] {
        let out = run_hkvctl(&args);
        assert!(
            out.status.success(),
            "hkvctl {:?} failed: stderr={}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
    }
    let tl_out = run_hkvctl(&[
        "--metrics-addr",
        &m_addr,
        "--auth-token-file",
        tok_file,
        "admin",
        "transfer-leader",
        "--shard-id",
        "0",
        "--target-node-id",
        "2",
    ]);
    assert!(!tl_out.status.success(), "expected single transfer-leader to fail");

    // RESP2/RESP3 gateway: NOAUTH, AUTH, HELLO 2|3, pipelining, Strings/CAS/TTL, Counters, Collections, CLUSTER, ROLE.
    let resp_addr: SocketAddr = format!("127.0.0.1:{resp_port}").parse().unwrap();
    let noauth = send_resp_and_read(resp_addr, &resp_cmd(&[b"GET", b"rk"]));
    assert!(noauth.contains("NOAUTH"), "expected NOAUTH, got {noauth:?}");

    {
        let mut stream = TcpStream::connect_timeout(&resp_addr, Duration::from_secs(2)).unwrap();
        stream.set_read_timeout(Some(Duration::from_millis(300))).unwrap();
        // Readonly AUTH -> write denied (-NOPERM).
        let mut ro_buf = resp_cmd(&[b"AUTH", ro_tok.as_bytes()]);
        ro_buf.extend_from_slice(&resp_cmd(&[b"SET", b"ro_k", b"v"]));
        stream.write_all(&ro_buf).unwrap();
        let ro_reply = read_resp_available(&mut stream, 2, b"NOPERM");
        assert!(ro_reply.contains("+OK") && ro_reply.contains("NOPERM"), "{ro_reply:?}");
    }

    {
        let mut stream = TcpStream::connect_timeout(&resp_addr, Duration::from_secs(2)).unwrap();
        stream.set_read_timeout(Some(Duration::from_millis(400))).unwrap();
        let mut pipeline = Vec::new();
        pipeline.extend_from_slice(&resp_cmd(&[b"HELLO", b"3", b"AUTH", b"default", rw_tok.as_bytes()]));
        pipeline.extend_from_slice(&resp_cmd(&[b"SET", b"rk", b"rv", b"NX", b"EX", b"120"]));
        pipeline.extend_from_slice(&resp_cmd(&[b"GET", b"rk"]));
        pipeline.extend_from_slice(&resp_cmd(&[b"TTL", b"rk"]));
        pipeline.extend_from_slice(&resp_cmd(&[b"PEXPIRE", b"rk", b"90000"]));
        pipeline.extend_from_slice(&resp_cmd(&[b"PERSIST", b"rk"]));
        pipeline.extend_from_slice(&resp_cmd(&[b"INCRBY", b"rc", b"5"]));
        pipeline.extend_from_slice(&resp_cmd(&[b"HSET", b"rh", b"f", b"v"]));
        pipeline.extend_from_slice(&resp_cmd(&[b"HGET", b"rh", b"f"]));
        pipeline.extend_from_slice(&resp_cmd(&[b"RPUSH", b"rl", b"a", b"b"]));
        pipeline.extend_from_slice(&resp_cmd(&[b"LRANGE", b"rl", b"0", b"-1"]));
        pipeline.extend_from_slice(&resp_cmd(&[b"SADD", b"rs", b"m1", b"m2"]));
        pipeline.extend_from_slice(&resp_cmd(&[b"ZADD", b"rz", b"1.5", b"z1"]));
        pipeline.extend_from_slice(&resp_cmd(&[b"ZRANGE", b"rz", b"0", b"-1"]));
        pipeline.extend_from_slice(&resp_cmd(&[b"CLUSTER", b"INFO"]));
        pipeline.extend_from_slice(&resp_cmd(&[b"CLUSTER", b"SLOTS"]));
        pipeline.extend_from_slice(&resp_cmd(&[b"CLUSTER", b"SHARDS"]));
        pipeline.extend_from_slice(&resp_cmd(&[b"ROLE"]));
        pipeline.extend_from_slice(&resp_cmd(&[b"HELLO", b"2"]));
        stream.write_all(&pipeline).unwrap();
        let reply = read_resp_available(&mut stream, 30, b"proto");
        assert!(reply.contains("proto") && reply.contains("%"), "expected RESP3 HELLO map: {reply:?}");
        assert!(reply.contains("rv") && reply.contains("cluster_state:ok"), "{reply:?}");
        assert!(reply.contains("master"), "expected ROLE master: {reply:?}");
    }

    // Drain via hkvctl flips /readyz to 503.
    let drain_out = run_hkvctl(&[
        "--metrics-addr",
        &m_addr,
        "--auth-token-file",
        tok_file,
        "admin",
        "drain",
    ]);
    assert!(drain_out.status.success(), "{}", String::from_utf8_lossy(&drain_out.stderr));
    assert_eq!(http_req(metrics_port, "GET", "/readyz", Some(ro_tok), None).0, 503);

    // Fixed series cardinality stays unchanged after heavy traffic.
    let (code, _, metrics_after) = http_req(metrics_port, "GET", "/metrics", Some(ro_tok), None);
    assert_eq!(code, 200);
    assert_eq!(count_prometheus_series(&metrics_after), SINGLE_SERIES_COUNT);

    let (exit, stdout, _) = server.send_sigterm(Duration::from_secs(10));
    assert_eq!(exit.code(), Some(0));
    assert!(stdout.is_empty());
}

#[test]
fn resp_cluster_mode_emits_moved_and_crossslot() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let store = ShardStore::spawn(4);
        let engine = homekv::data_plane_adapter::ShardRequestHandler::local(store.clone());
        let local_ep = "127.0.0.1:20003".to_string();
        let remote_ep = "127.0.0.1:29999".to_string();

        // Pick two keys on distinct shards; mark first shard owned by remote node 2.
        let key_remote = b"cluster-moved-a".to_vec();
        let remote_shard = shard_for_key(&key_remote).as_u16();
        let key_other = (0u64..)
            .map(|i| format!("cluster-other-{i}").into_bytes())
            .find(|k| shard_for_key(k).as_u16() != remote_shard)
            .unwrap();

        let topo = homekv::data_plane::TopologySnapshot {
            cluster_id: *b"homekv-c3-test01",
            placement_epoch: 7,
            nodes: vec![
                homekv::data_plane::TopologyNodeInfo {
                    node_id: 1,
                    data_endpoint: local_ep.clone(),
                    failure_domain: "us-east-1a".to_string(),
                },
                homekv::data_plane::TopologyNodeInfo {
                    node_id: 2,
                    data_endpoint: remote_ep.clone(),
                    failure_domain: "us-east-1b".to_string(),
                },
            ],
            shards: vec![homekv::data_plane::TopologyShardInfo {
                shard_id: remote_shard,
                voters: [1, 2, 3],
                desired_leader: 2,
                leader_hint: Some(2),
                epoch: 7,
            }],
        };

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let backend = RespBackend::from_handler(std::sync::Arc::new(engine), local_ep)
            .with_topology(topo)
            .with_local_node_id(1);
        let cfg = RespGatewayConfig {
            mode: RespMode::Cluster,
            ..RespGatewayConfig::default()
        };
        let handle = spawn_resp_gateway(listener, backend, cfg).unwrap();

        let expected_slot = homekv::resp_gateway::crc16_slot(&key_remote);
        let moved = tokio::task::spawn_blocking(move || {
            send_resp_and_read(addr, &resp_cmd(&[b"GET", &key_remote]))
        })
        .await
        .unwrap();
        assert!(
            moved.starts_with(&format!("-MOVED {expected_slot} {remote_ep}")),
            "expected -MOVED {expected_slot} {remote_ep}, got {moved:?}"
        );

        let key_a2 = b"cluster-moved-a".to_vec();
        let crossslot = tokio::task::spawn_blocking(move || {
            send_resp_and_read(addr, &resp_cmd(&[b"MGET", &key_a2, &key_other]))
        })
        .await
        .unwrap();
        assert!(
            crossslot.starts_with("-CROSSSLOT"),
            "expected -CROSSSLOT, got {crossslot:?}"
        );

        handle.shutdown().await;
        store.shutdown().await.unwrap();
    });
    let _ = TotalF64::new(0.0);
}

#[cfg(feature = "cluster-actor")]
#[test]
fn actor_v1_apis_series_and_hkvwal_zero_mutation() {
    let _lock = SERIAL_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = TempDir::new("c3-actor");
    let data_dir = dir.path().join("actor-data");
    let grpc_port = free_tcp_port();
    let data_port = free_tcp_port();
    let metrics_port = free_tcp_port();
    let gossip_port = free_udp_port();

    let mut server = spawn_homekv(&[
        "--cluster_mode".to_string(),
        "actor".to_string(),
        "--actor_data_dir".to_string(),
        data_dir.to_str().unwrap().to_string(),
        "--host".to_string(),
        "127.0.0.1".to_string(),
        "--port".to_string(),
        grpc_port.to_string(),
        "--data_port".to_string(),
        data_port.to_string(),
        "--metrics_port".to_string(),
        metrics_port.to_string(),
        "--gossip_port".to_string(),
        gossip_port.to_string(),
    ]);
    wait_for_ready(&mut server, metrics_port, None, Duration::from_secs(20));

    assert_eq!(http_req(metrics_port, "GET", "/v2/kv/a", None, None).0, 404);
    assert_eq!(
        http_req(
            metrics_port,
            "POST",
            "/v1/kv",
            None,
            Some(r#"{"key":"ak","value":"av"}"#)
        )
        .0,
        200
    );
    assert!(http_req(metrics_port, "GET", "/v1/topology", None, None)
        .2
        .contains("\"shards\""));
    assert!(http_req(metrics_port, "GET", "/v1/admin/status", None, None)
        .2
        .contains("\"mode\":\"actor\""));
    let (_, _, metrics_body) = http_req(metrics_port, "GET", "/metrics", None, None);
    assert_eq!(count_prometheus_series(&metrics_body), ACTOR_SERIES_COUNT);

    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let mut client = HomeKvServiceClient::connect(format!("http://127.0.0.1:{grpc_port}"))
            .await
            .expect("connect actor grpc");
        client
            .set(SetRequest {
                key: vec![0x01, 0xFE],
                value: vec![0xAA, 0xBB],
                condition: None,
                ttl: None,
                return_prev: false,
                token: None,
            })
            .await
            .unwrap();
        let got = client
            .get(GetRequest {
                keys: vec![vec![0x01, 0xFE]],
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(got.entries[0].value.as_deref(), Some(&[0xAA, 0xBB][..]));
        let gm = client
            .get_metrics(GetMetricsRequest {})
            .await
            .unwrap()
            .into_inner();
        assert_eq!(gm.mode, "actor");
    });

    let (exit, stdout, _) = server.send_sigterm(Duration::from_secs(15));
    assert_eq!(exit.code(), Some(0));
    assert!(stdout.is_empty());

    // Build a deterministic 2-segment Actor WAL store + orphan *.tmp file to verify zero-mutation hkvwal.
    let wal_dir = dir.path().join("wal-matrix");
    let stream_dir = rt.block_on(async {
        use homekv::cluster::actor::persistence::{
            shard_persistence_id, ActorWalConfig, ActorWalStore,
        };
        use std::num::NonZeroU64;
        use tellus::{EncodedEvent, EventStore, SchemaVersion, SeqNo};
        let cfg = ActorWalConfig::new(&wal_dir)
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
    });
    fs::write(stream_dir.join("snapshot.dat.tmp"), b"orphan-tmp-data").unwrap();
    let seg0 = stream_dir.join("wal_0000000000000000.log");
    let seg1 = stream_dir.join("wal_0000000000000001.log");
    assert!(seg0.exists() && seg1.exists());

    // Case 1: newest-segment torn tail -> exit 0, status "torn_tail", ZERO mutations.
    let orig_seg1 = fs::read(&seg1).unwrap();
    let mut torn_seg1 = orig_seg1.clone();
    torn_seg1.extend_from_slice(b"HKVAW");
    fs::write(&seg1, &torn_seg1).unwrap();

    let snap_before_torn = snapshot_dir_bytes_and_mtimes(&wal_dir);
    for engine in ["actor", "auto"] {
        let out = Command::new(HKVWAL_BIN)
            .args([
                "--engine",
                engine,
                "verify",
                wal_dir.to_str().unwrap(),
                "--json",
            ])
            .output()
            .expect("run hkvwal");
        assert_eq!(
            out.status.code(),
            Some(0),
            "hkvwal --engine {engine} torn_tail stderr={}",
            String::from_utf8_lossy(&out.stderr)
        );
        let json: Value = serde_json::from_slice(&out.stdout).expect("json report");
        assert_eq!(json["status"], "torn_tail");
        assert_eq!(json["engine"], "actor");
    }
    assert_eq!(
        snapshot_dir_bytes_and_mtimes(&wal_dir),
        snap_before_torn,
        "hkvwal torn_tail mutated files, mtimes, or orphan *.tmp"
    );

    // Case 2: sealed-segment torn tail -> exit 2, status "corrupt", ZERO mutations.
    fs::write(&seg1, &orig_seg1).unwrap();
    let mut torn_seg0 = fs::read(&seg0).unwrap();
    torn_seg0.extend_from_slice(b"HKVAW");
    fs::write(&seg0, &torn_seg0).unwrap();

    let snap_before_corrupt = snapshot_dir_bytes_and_mtimes(&wal_dir);
    let out = Command::new(HKVWAL_BIN)
        .args([
            "--engine",
            "actor",
            "verify",
            wal_dir.to_str().unwrap(),
            "--json",
        ])
        .output()
        .expect("run hkvwal corrupt");
    assert_eq!(out.status.code(), Some(2));
    let json: Value = serde_json::from_slice(&out.stdout).expect("json report");
    assert_eq!(json["status"], "corrupt");
    assert_eq!(
        snapshot_dir_bytes_and_mtimes(&wal_dir),
        snap_before_corrupt,
        "hkvwal corrupt mutated files, mtimes, or orphan *.tmp"
    );
}

#[cfg(feature = "cluster-raft")]
#[test]
fn raft_v1_apis_series_and_hkvwal_compat() {
    let _lock = SERIAL_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = TempDir::new("c3-raft");
    let data_dir = dir.path().join("raft-data");
    let data_port = free_tcp_port();
    let metrics_port = free_tcp_port();

    let mut server = spawn_homekv(&[
        "--cluster_mode".to_string(),
        "raft".to_string(),
        "--placement_data_dir".to_string(),
        data_dir.to_str().unwrap().to_string(),
        "--placement_shards".to_string(),
        "0".to_string(),
        "--data_port".to_string(),
        data_port.to_string(),
        "--metrics_port".to_string(),
        metrics_port.to_string(),
    ]);
    wait_for_ready(&mut server, metrics_port, None, Duration::from_secs(20));

    assert_eq!(http_req(metrics_port, "GET", "/v2/kv/a", None, None).0, 404);
    assert_eq!(
        http_req(
            metrics_port,
            "POST",
            "/v1/admin/transfer-leader",
            None,
            Some(r#"{"shard_id":0,"target_node_id":2}"#)
        )
        .0,
        501
    );
    let (_, _, metrics_body) = http_req(metrics_port, "GET", "/metrics", None, None);
    assert_eq!(count_prometheus_series(&metrics_body), RAFT_SERIES_COUNT);

    let (exit, stdout, _) = server.send_sigterm(Duration::from_secs(15));
    assert_eq!(exit.code(), Some(0));
    assert!(stdout.is_empty());

    // Verify hkvwal Raft compatibility on placement catalog dir (meta/wal).
    let shard0_dir = data_dir.join("shards").join("0");
    if shard0_dir.exists() {
        let out = Command::new(HKVWAL_BIN)
            .args(["--engine", "raft", "verify", shard0_dir.to_str().unwrap(), "--json"])
            .output()
            .expect("run hkvwal raft");
        assert_eq!(
            out.status.code(),
            Some(0),
            "hkvwal raft verify failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
}
