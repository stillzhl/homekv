use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Output, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::Value;

#[allow(dead_code, clippy::all)]
mod homekv_v1 {
    tonic::include_proto!("homekv.v1");
}

use homekv_v1::home_kv_service_client::HomeKvServiceClient;
use homekv_v1::{DeleteRequest, GetMetricsRequest, GetRequest, SetRequest};

const HOMEKV_BIN: &str = env!("CARGO_BIN_EXE_homekv");
const HKVCTL_BIN: &str = env!("CARGO_BIN_EXE_hkvctl");
const MAX_HTTP_HEADER_BYTES: usize = 8192;
const SINGLE_SERIES_COUNT: usize = 33;
#[cfg(feature = "cluster-actor")]
const ACTOR_SERIES_COUNT: usize = 61;
#[cfg(feature = "cluster-raft")]
const RAFT_SERIES_COUNT: usize = 31;

static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);
// Serialize subprocess tests within this binary so signal/port tests do not contend on busy VMs.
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
    fn send_signal_and_collect(
        &mut self,
        sig: libc::c_int,
        timeout: Duration,
    ) -> (ExitStatus, String, String) {
        let mut child = self.child.take().expect("child still running");
        let pid = child.id() as libc::pid_t;
        let rc = unsafe { libc::kill(pid, sig) };
        assert_eq!(
            rc,
            0,
            "libc::kill({pid}, {sig}) failed: {}",
            std::io::Error::last_os_error()
        );

        let deadline = Instant::now() + timeout;
        let status = loop {
            if let Some(status) = child.try_wait().expect("try_wait") {
                break status;
            }
            if Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("homekv pid {pid} did not exit within {timeout:?} after signal {sig}");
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
    fn kill_and_collect(&mut self) -> (ExitStatus, String, String) {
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
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind free tcp port");
    listener.local_addr().expect("local_addr").port()
}

fn free_udp_port() -> u16 {
    let socket = UdpSocket::bind("127.0.0.1:0").expect("bind free udp port");
    socket.local_addr().expect("local_addr").port()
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

fn wait_for_ready(guard: &mut ChildGuard, metrics_port: u16, timeout: Duration) {
    let req = b"GET /readyz HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n";
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(status) = guard.try_wait().expect("try_wait") {
            panic!("homekv exited prematurely with {status} before /readyz returned 200");
        }
        if let Ok((200, _, _)) = raw_http(metrics_port, req) {
            return;
        }
        if Instant::now() >= deadline {
            panic!("timed out waiting for /readyz 200 on port {metrics_port}");
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn count_prometheus_series(body: &str) -> usize {
    body.lines()
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .count()
}

fn run_hkvctl(args: &[&str], stdin_data: Option<&str>) -> Output {
    let mut cmd = Command::new(HKVCTL_BIN);
    cmd.args(args).stdout(Stdio::piped()).stderr(Stdio::piped());
    if stdin_data.is_some() {
        cmd.stdin(Stdio::piped());
    }
    let mut child = cmd.spawn().expect("spawn hkvctl");
    if let Some(data) = stdin_data {
        child
            .stdin
            .as_mut()
            .expect("stdin")
            .write_all(data.as_bytes())
            .expect("write stdin");
    }
    child.wait_with_output().expect("wait hkvctl")
}

fn hkvctl_ok(args: &[&str]) -> String {
    let out = run_hkvctl(args, None);
    assert!(
        out.status.success(),
        "hkvctl {:?} failed ({}):\nstdout={}\nstderr={}",
        args,
        out.status,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).expect("UTF-8 hkvctl stdout")
}

fn check_common_http_bounds(metrics_port: u16, expected_mode: &str, expected_series: usize) {
    let (status, head, body) = raw_http(
        metrics_port,
        b"GET /healthz HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n",
    )
    .unwrap();
    assert_eq!(status, 200);
    assert!(head.contains("Content-Type: application/json"));
    let parsed: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(parsed["status"], "ok");
    assert_eq!(parsed["mode"], expected_mode);
    let expected_ver = env!("CARGO_PKG_VERSION");
    assert!(matches!(expected_ver, "1.0.0" | "0.16.0-alpha.1"));
    assert_eq!(parsed["version"], expected_ver);

    let (status, _, _) = raw_http(
        metrics_port,
        b"GET /readyz HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n",
    )
    .unwrap();
    assert_eq!(status, 200);

    let (status, head, metrics_body) = raw_http(
        metrics_port,
        b"GET /metrics HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n",
    )
    .unwrap();
    assert_eq!(status, 200);
    assert!(head.contains("Content-Type: text/plain; version=0.0.4; charset=utf-8"));
    assert_eq!(count_prometheus_series(&metrics_body), expected_series);
    assert!(metrics_body.contains(&format!(
        "homekv_build_info{{version=\"{expected_ver}\",mode=\"{expected_mode}\"}} 1"
    )));

    let (status, _, _) = raw_http(
        metrics_port,
        b"GET /unknown-route HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n",
    )
    .unwrap();
    assert_eq!(status, 404);

    let (status, head, _) = raw_http(
        metrics_port,
        b"POST /healthz HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n",
    )
    .unwrap();
    assert_eq!(status, 405);
    assert!(head.contains("Allow: GET"));

    let prefix = "GET /healthz HTTP/1.1\r\nHost: 127.0.0.1\r\nX-Pad: ";
    let exact_pad = MAX_HTTP_HEADER_BYTES - prefix.len() - 4;
    let exact_req = format!("{prefix}{}\r\n\r\n", "a".repeat(exact_pad));
    assert_eq!(exact_req.len(), MAX_HTTP_HEADER_BYTES);
    let (status, _, _) = raw_http(metrics_port, exact_req.as_bytes()).unwrap();
    assert_eq!(status, 200);

    let over_req = format!("{prefix}{}\r\n\r\n", "a".repeat(exact_pad + 1));
    assert_eq!(over_req.len(), MAX_HTTP_HEADER_BYTES + 1);
    let (status, _, _) = raw_http(metrics_port, over_req.as_bytes()).unwrap();
    assert_eq!(status, 431);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn single_mode_hardening_metrics_hkvctl_and_signals() {
    let _lock = SERIAL_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let grpc_port = free_tcp_port();
    let compact_port = free_tcp_port();
    let metrics_port = free_tcp_port();
    let gossip_port = free_udp_port();
    let args = vec![
        "--cluster_mode".to_string(),
        "single".to_string(),
        "--log_level".to_string(),
        "info".to_string(),
        "--host".to_string(),
        "127.0.0.1".to_string(),
        "--port".to_string(),
        grpc_port.to_string(),
        "--compact_host".to_string(),
        "127.0.0.1".to_string(),
        "--compact_port".to_string(),
        compact_port.to_string(),
        "--metrics_host".to_string(),
        "127.0.0.1".to_string(),
        "--metrics_port".to_string(),
        metrics_port.to_string(),
        "--gossip_port".to_string(),
        gossip_port.to_string(),
    ];
    let mut server = spawn_homekv(&args);
    wait_for_ready(&mut server, metrics_port, Duration::from_secs(10));

    check_common_http_bounds(metrics_port, "single", SINGLE_SERIES_COUNT);

    // Real gRPC set/get/del/metrics with secret sentinel; stdout must not leak payloads.
    let secret_key = "v040-secret-key-991827";
    let secret_val = "v040-secret-val-884422";
    let mut grpc = HomeKvServiceClient::connect(format!("http://127.0.0.1:{grpc_port}"))
        .await
        .expect("connect gRPC");
    grpc.set(SetRequest {
        key: secret_key.as_bytes().to_vec(),
        value: secret_val.as_bytes().to_vec(),
        condition: None,
        ttl: None,
        return_prev: false,
        token: None,
    })
    .await
    .expect("gRPC set");
    let got = grpc
        .get(GetRequest {
            keys: vec![secret_key.as_bytes().to_vec()],
        })
        .await
        .expect("gRPC get")
        .into_inner();
    assert_eq!(got.entries[0].value.as_deref(), Some(secret_val.as_bytes()));
    grpc.delete(DeleteRequest {
        key: secret_key.as_bytes().to_vec(),
        condition: None,
        return_prev: false,
        token: None,
    })
    .await
    .expect("gRPC delete");
    let grpc_metrics = grpc
        .get_metrics(GetMetricsRequest {})
        .await
        .expect("gRPC get_metrics")
        .into_inner();
    assert!(grpc_metrics.grpc_commands_total >= 3);

    let endpoint = format!("127.0.0.1:{compact_port}");
    let metrics_addr = format!("127.0.0.1:{metrics_port}");
    let grpc_addr = format!("127.0.0.1:{grpc_port}");
    let port_s = compact_port.to_string();

    // 1. Strings, `k=a=b=c`, CAS, TTL, positional set, delete.
    hkvctl_ok(&["-h", "127.0.0.1", "-p", &port_s, "set", "eq=a=b=c"]);
    assert_eq!(
        hkvctl_ok(&["--endpoints", &endpoint, "get", "eq"]).trim(),
        "a=b=c"
    );
    let nx1 = hkvctl_ok(&[
        "--endpoints",
        &endpoint,
        "--json",
        "set",
        "--nx",
        "--ttl-ms",
        "60000",
        "cas_k",
        "v1",
    ]);
    let nx1_v: Value = serde_json::from_str(&nx1).unwrap();
    assert_eq!(nx1_v["applied"], true);
    let ver1 = nx1_v["version"].as_u64().unwrap();
    let nx2: Value = serde_json::from_str(&hkvctl_ok(&[
        "--endpoints",
        &endpoint,
        "--json",
        "set",
        "--nx",
        "cas_k",
        "v2",
    ]))
    .unwrap();
    assert_eq!(nx2["applied"], false);
    let cas_ok: Value = serde_json::from_str(&hkvctl_ok(&[
        "--endpoints",
        &endpoint,
        "--json",
        "set",
        "--if-version",
        &ver1.to_string(),
        "--keep-ttl",
        "--return-prev",
        "cas_k",
        "v2",
    ]))
    .unwrap();
    assert_eq!(cas_ok["applied"], true);
    assert_eq!(cas_ok["prev_value"]["value"], "v1");
    let ttl_ms: i64 = hkvctl_ok(&["--endpoints", &endpoint, "ttl", "cas_k", "--ms"])
        .trim()
        .parse()
        .unwrap();
    assert!(ttl_ms > 0);
    hkvctl_ok(&["--endpoints", &endpoint, "persist", "cas_k"]);
    assert_eq!(
        hkvctl_ok(&["--endpoints", &endpoint, "ttl", "cas_k"]).trim(),
        "-1"
    );
    hkvctl_ok(&["--endpoints", &endpoint, "expire", "cas_k", "30"]);
    assert_eq!(
        hkvctl_ok(&["--endpoints", &endpoint, "exists", "cas_k"]).trim(),
        "1"
    );
    hkvctl_ok(&["--endpoints", &endpoint, "del", "cas_k"]);

    // 2. Binary `--hex` lossless round-trip without UTF-8 panics.
    hkvctl_ok(&[
        "--endpoints",
        &endpoint,
        "--hex",
        "set",
        "bin_k",
        "0xff00fe",
    ]);
    assert_eq!(
        hkvctl_ok(&["--endpoints", &endpoint, "get", "bin_k"]).trim(),
        "0xff00fe"
    );
    assert_eq!(
        hkvctl_ok(&["--endpoints", &endpoint, "--hex", "get", "bin_k"]).trim(),
        "0xff00fe"
    );

    // 3. Atomic counters.
    assert_eq!(
        hkvctl_ok(&["--endpoints", &endpoint, "incr", "ctr", "5"]).trim(),
        "5"
    );
    assert_eq!(
        hkvctl_ok(&["--endpoints", &endpoint, "decr", "ctr", "2"]).trim(),
        "3"
    );

    // 4. Rich collections (Hash, List, Set, ZSet).
    assert_eq!(
        hkvctl_ok(&["--endpoints", &endpoint, "hset", "h1", "f1=x=y", "f2=z"]).trim(),
        "2"
    );
    assert_eq!(
        hkvctl_ok(&["--endpoints", &endpoint, "hget", "h1", "f1"]).trim(),
        "x=y"
    );
    assert_eq!(
        hkvctl_ok(&["--endpoints", &endpoint, "hincrby", "h1", "n", "7"]).trim(),
        "7"
    );
    assert_eq!(
        hkvctl_ok(&["--endpoints", &endpoint, "rpush", "l1", "b", "c"]).trim(),
        "2"
    );
    assert_eq!(
        hkvctl_ok(&["--endpoints", &endpoint, "lpush", "l1", "a"]).trim(),
        "3"
    );
    assert_eq!(
        hkvctl_ok(&["--endpoints", &endpoint, "lrange", "l1", "0", "-1"]),
        "a\nb\nc\n"
    );
    assert_eq!(
        hkvctl_ok(&["--endpoints", &endpoint, "sadd", "s1", "m1", "m2", "m1"]).trim(),
        "2"
    );
    assert_eq!(
        hkvctl_ok(&["--endpoints", &endpoint, "scard", "s1"]).trim(),
        "2"
    );
    assert_eq!(
        hkvctl_ok(&[
            "--endpoints",
            &endpoint,
            "zadd",
            "z1",
            "-2.5",
            "low",
            "10",
            "high"
        ])
        .trim(),
        "2"
    );
    assert_eq!(
        hkvctl_ok(&["--endpoints", &endpoint, "zrange", "z1", "0", "-1"]),
        "low -2.5\nhigh 10\n"
    );

    // 5. Cluster inspection & telemetry (topology, client-metrics, health, ready, metrics, grpc fallback).
    let topo: Value = serde_json::from_str(&hkvctl_ok(&[
        "--endpoints",
        &endpoint,
        "--json",
        "topology",
    ]))
    .unwrap();
    assert_eq!(topo["nodes"].as_array().unwrap().len(), 1);
    let cm: Value = serde_json::from_str(&hkvctl_ok(&[
        "--endpoints",
        &endpoint,
        "--json",
        "client-metrics",
    ]))
    .unwrap();
    assert!(cm.get("client_id").is_some());
    assert!(hkvctl_ok(&[
        "--endpoints",
        &endpoint,
        "--metrics-addr",
        &metrics_addr,
        "health"
    ])
    .contains("\"status\":\"ok\""));
    assert!(hkvctl_ok(&[
        "--endpoints",
        &endpoint,
        "--metrics-addr",
        &metrics_addr,
        "ready"
    ])
    .contains("\"status\":\"ready\""));
    let cli_metrics_body = hkvctl_ok(&[
        "--endpoints",
        &endpoint,
        "--metrics-addr",
        &metrics_addr,
        "metrics",
    ]);
    assert_eq!(
        count_prometheus_series(&cli_metrics_body),
        SINGLE_SERIES_COUNT
    );
    let grpc_fb = hkvctl_ok(&[
        "--endpoints",
        &endpoint,
        "--grpc-addr",
        &grpc_addr,
        "--json",
        "metrics",
    ]);
    let grpc_fb_v: Value = serde_json::from_str(&grpc_fb).unwrap();
    assert_eq!(grpc_fb_v["source"], "grpc");
    assert!(grpc_fb_v["grpc_commands_total"].as_u64().unwrap() >= 3);

    // 6. Piped REPL reusing one HomeKvClient/IdempotencySession and surviving domain/syntax errors.
    let repl_script = "\
# release readiness repl check
set \"repl key\" \"hello=world\"
get \"repl key\"
incr repl_ctr 5
incr eq
bogus-command
get 'unclosed
incr repl_ctr 2
get repl_ctr
client-metrics --json
quit
";
    let repl_out = run_hkvctl(&["--endpoints", &endpoint, "repl"], Some(repl_script));
    assert!(
        repl_out.status.success(),
        "repl exited {}: stderr={}",
        repl_out.status,
        String::from_utf8_lossy(&repl_out.stderr)
    );
    let repl_stdout = String::from_utf8(repl_out.stdout).unwrap();
    let repl_stderr = String::from_utf8(repl_out.stderr).unwrap();
    assert!(repl_stdout.contains("hello=world"));
    assert!(repl_stdout.contains("\n7\n"));
    assert!(
        !repl_stderr.is_empty(),
        "expected domain/syntax errors on stderr"
    );
    let last_json_line = repl_stdout
        .lines()
        .rev()
        .find(|line| line.starts_with('{'))
        .expect("client-metrics JSON line in repl");
    let repl_cm: Value = serde_json::from_str(last_json_line).unwrap();
    assert!(repl_cm["idempotency_tokens_minted"].as_u64().unwrap() >= 2);

    // Fixed Prometheus cardinality unchanged after all key/collection churn.
    let (status, _, after_body) = raw_http(
        metrics_port,
        b"GET /metrics HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n",
    )
    .unwrap();
    assert_eq!(status, 200);
    assert_eq!(count_prometheus_series(&after_body), SINGLE_SERIES_COUNT);

    // Graceful SIGTERM exit 0 + zero stdout payload leak.
    #[cfg(unix)]
    {
        let (exit, stdout, _stderr) =
            server.send_signal_and_collect(libc::SIGTERM, Duration::from_secs(10));
        assert_eq!(exit.code(), Some(0), "expected SIGTERM exit 0, got {exit}");
        assert!(
            stdout.is_empty(),
            "expected zero stdout output from homekv, got: {stdout:?}"
        );
        assert!(!stdout.contains(secret_key));
        assert!(!stdout.contains(secret_val));
    }
    #[cfg(not(unix))]
    {
        let _ = server.kill_and_collect();
    }

    // Also verify SIGINT exits 0 cleanly on Unix.
    #[cfg(unix)]
    {
        let grpc_port = free_tcp_port();
        let compact_port = free_tcp_port();
        let metrics_port = free_tcp_port();
        let gossip_port = free_udp_port();
        let mut sigint_server = spawn_homekv(&[
            "--cluster_mode".to_string(),
            "single".to_string(),
            "--host".to_string(),
            "127.0.0.1".to_string(),
            "--port".to_string(),
            grpc_port.to_string(),
            "--compact_host".to_string(),
            "127.0.0.1".to_string(),
            "--compact_port".to_string(),
            compact_port.to_string(),
            "--metrics_port".to_string(),
            metrics_port.to_string(),
            "--gossip_port".to_string(),
            gossip_port.to_string(),
        ]);
        wait_for_ready(&mut sigint_server, metrics_port, Duration::from_secs(10));
        let (exit, stdout, _) =
            sigint_server.send_signal_and_collect(libc::SIGINT, Duration::from_secs(10));
        assert_eq!(exit.code(), Some(0), "expected SIGINT exit 0, got {exit}");
        assert!(stdout.is_empty());
    }
}

#[cfg(feature = "cluster-actor")]
#[test]
fn actor_mode_fail_closed_xor_metrics_and_wal_restart_durability() {
    let _lock = SERIAL_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = TempDir::new("v040-actor-wal");
    let data_dir = dir.path().to_str().unwrap();

    // Missing both --actor_data_dir and --actor_ephemeral_memory -> fail closed before bind.
    let neither = Command::new(HOMEKV_BIN)
        .args([
            "--cluster_mode",
            "actor",
            "--port",
            &free_tcp_port().to_string(),
            "--compact_port",
            &free_tcp_port().to_string(),
        ])
        .output()
        .expect("run homekv actor missing persistence");
    assert!(!neither.status.success());

    // Passing both --actor_data_dir and --actor_ephemeral_memory -> fail closed before bind.
    let both = Command::new(HOMEKV_BIN)
        .args([
            "--cluster_mode",
            "actor",
            "--actor_data_dir",
            data_dir,
            "--actor_ephemeral_memory",
            "--port",
            &free_tcp_port().to_string(),
            "--compact_port",
            &free_tcp_port().to_string(),
        ])
        .output()
        .expect("run homekv actor both persistence flags");
    assert!(!both.status.success());

    // Start durable actor server with defaults (linearizable read/write, RF=1 local).
    let grpc_port = free_tcp_port();
    let compact_port = free_tcp_port();
    let metrics_port = free_tcp_port();
    let args = vec![
        "--cluster_mode".to_string(),
        "actor".to_string(),
        "--actor_data_dir".to_string(),
        data_dir.to_string(),
        "--host".to_string(),
        "127.0.0.1".to_string(),
        "--port".to_string(),
        grpc_port.to_string(),
        "--compact_host".to_string(),
        "127.0.0.1".to_string(),
        "--compact_port".to_string(),
        compact_port.to_string(),
        "--metrics_port".to_string(),
        metrics_port.to_string(),
    ];
    let mut server = spawn_homekv(&args);
    wait_for_ready(&mut server, metrics_port, Duration::from_secs(15));
    check_common_http_bounds(metrics_port, "actor", ACTOR_SERIES_COUNT);

    let endpoint = format!("127.0.0.1:{compact_port}");
    hkvctl_ok(&[
        "--endpoints",
        &endpoint,
        "set",
        "durable_actor_key=persisted=value",
    ]);
    assert_eq!(
        hkvctl_ok(&["--endpoints", &endpoint, "get", "durable_actor_key"]).trim(),
        "persisted=value"
    );

    // Churn keys and confirm cardinality stays pinned at 61.
    for i in 0..8 {
        hkvctl_ok(&[
            "--endpoints",
            &endpoint,
            "set",
            &format!("actor-churn-{i}=v{i}"),
        ]);
    }
    let (status, _, after_body) = raw_http(
        metrics_port,
        b"GET /metrics HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n",
    )
    .unwrap();
    assert_eq!(status, 200);
    assert_eq!(count_prometheus_series(&after_body), ACTOR_SERIES_COUNT);
    assert!(after_body.contains("homekv_actor_wal_events_appended_total "));

    #[cfg(unix)]
    {
        let (exit, stdout, _stderr) =
            server.send_signal_and_collect(libc::SIGTERM, Duration::from_secs(15));
        assert_eq!(
            exit.code(),
            Some(0),
            "expected actor SIGTERM exit 0, got {exit}"
        );
        assert!(stdout.is_empty());

        // Restart on same --actor_data_dir and confirm WAL durability.
        let grpc_port2 = free_tcp_port();
        let compact_port2 = free_tcp_port();
        let metrics_port2 = free_tcp_port();
        let mut restarted = spawn_homekv(&[
            "--cluster_mode".to_string(),
            "actor".to_string(),
            "--actor_data_dir".to_string(),
            data_dir.to_string(),
            "--host".to_string(),
            "127.0.0.1".to_string(),
            "--port".to_string(),
            grpc_port2.to_string(),
            "--compact_host".to_string(),
            "127.0.0.1".to_string(),
            "--compact_port".to_string(),
            compact_port2.to_string(),
            "--metrics_port".to_string(),
            metrics_port2.to_string(),
        ]);
        wait_for_ready(&mut restarted, metrics_port2, Duration::from_secs(15));
        let endpoint2 = format!("127.0.0.1:{compact_port2}");
        assert_eq!(
            hkvctl_ok(&["--endpoints", &endpoint2, "get", "durable_actor_key"]).trim(),
            "persisted=value"
        );
        let (exit2, stdout2, _) =
            restarted.send_signal_and_collect(libc::SIGTERM, Duration::from_secs(15));
        assert_eq!(exit2.code(), Some(0));
        assert!(stdout2.is_empty());
    }
    #[cfg(not(unix))]
    {
        let _ = server.kill_and_collect();
    }
}

#[cfg(feature = "cluster-raft")]
#[test]
fn raft_mode_observability_bounds_and_sigterm() {
    let _lock = SERIAL_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = TempDir::new("v040-raft");
    let data_dir = dir.path().to_str().unwrap();
    let compact_port = free_tcp_port();
    let metrics_port = free_tcp_port();

    let mut server = spawn_homekv(&[
        "--cluster_mode".to_string(),
        "raft".to_string(),
        "--placement_data_dir".to_string(),
        data_dir.to_string(),
        "--placement_shards".to_string(),
        "0".to_string(),
        "--compact_host".to_string(),
        "127.0.0.1".to_string(),
        "--compact_port".to_string(),
        compact_port.to_string(),
        "--metrics_port".to_string(),
        metrics_port.to_string(),
    ]);
    wait_for_ready(&mut server, metrics_port, Duration::from_secs(20));
    check_common_http_bounds(metrics_port, "raft", RAFT_SERIES_COUNT);

    // Pick a key that deterministically maps to shard 0 (--placement_shards 0).
    let raft_key = (0u64..)
        .map(|i| format!("raft_rel_key_{i}"))
        .find(|k| homekv::storage::shard_for_key(k.as_bytes()).as_u16() == 0)
        .expect("find key for shard 0");
    let set_arg = format!("{raft_key}=ok=val");

    // Wait briefly for shard 0 leader and confirm metrics cardinality remains pinned at 31.
    let endpoint = format!("127.0.0.1:{compact_port}");
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut wrote = false;
    while Instant::now() < deadline {
        let out = run_hkvctl(&["--endpoints", &endpoint, "set", &set_arg], None);
        if out.status.success() {
            wrote = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(wrote, "expected Raft placement node to accept hkvctl write");
    assert_eq!(
        hkvctl_ok(&["--endpoints", &endpoint, "get", &raft_key]).trim(),
        "ok=val"
    );
    let (status, _, after_body) = raw_http(
        metrics_port,
        b"GET /metrics HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n",
    )
    .unwrap();
    assert_eq!(status, 200);
    assert_eq!(count_prometheus_series(&after_body), RAFT_SERIES_COUNT);

    #[cfg(unix)]
    {
        let (exit, stdout, _stderr) =
            server.send_signal_and_collect(libc::SIGTERM, Duration::from_secs(15));
        assert_eq!(
            exit.code(),
            Some(0),
            "expected raft SIGTERM exit 0, got {exit}"
        );
        assert!(stdout.is_empty());
    }
    #[cfg(not(unix))]
    {
        let _ = server.kill_and_collect();
    }
}

fn collect_rs_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).expect("read_dir") {
        let path = entry.expect("dir entry").path();
        if path.is_dir() {
            collect_rs_files(&path, out);
        } else if path.extension().and_then(|e| e.to_str()) == Some("rs") {
            out.push(path);
        }
    }
}

#[test]
fn release_artifacts_and_src_hygiene() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));

    // Cargo.toml version (1.0.0 or staged 0.16.0-alpha.1) + 8 metadata fields.
    let expected_ver = env!("CARGO_PKG_VERSION");
    assert!(matches!(expected_ver, "1.0.0" | "0.16.0-alpha.1"));
    let cargo_toml = fs::read_to_string(root.join("Cargo.toml")).unwrap();
    let package_section = cargo_toml
        .split("\n[features]")
        .next()
        .expect("[package] section");
    assert!(package_section.contains(&format!("version = \"{expected_ver}\"")));
    for field in [
        "rust-version =",
        "license =",
        "description =",
        "repository =",
        "readme =",
        "keywords =",
        "categories =",
        "exclude =",
    ] {
        assert!(
            package_section.contains(field),
            "Cargo.toml missing metadata field {field}"
        );
    }

    // Zero todo!() / unimplemented!() in src/ and zero println!/eprintln! in homekv.rs.
    let mut rs_files = Vec::new();
    collect_rs_files(&root.join("src"), &mut rs_files);
    assert!(!rs_files.is_empty());
    for file in rs_files {
        let content = fs::read_to_string(&file).unwrap();
        assert!(
            !content.contains("todo!(") && !content.contains("unimplemented!("),
            "found todo!()/unimplemented!() in {}",
            file.display()
        );
    }
    let homekv_src = fs::read_to_string(root.join("src/bin/homekv.rs")).unwrap();
    assert!(!homekv_src.contains("println!("));
    assert!(!homekv_src.contains("eprintln!("));

    // Spec 0009 verification promoted with 26 PASS rows and 0 pending rows.
    let spec0009 =
        fs::read_to_string(root.join("specs/0009-compact-protocol-v2-rust-sdk/verification.md"))
            .unwrap();
    assert!(spec0009.contains("- Status: Verified"));
    let req_rows: Vec<&str> = spec0009
        .lines()
        .filter(|line| line.starts_with("| `REQ-P2-"))
        .collect();
    assert_eq!(req_rows.len(), 26);
    assert!(req_rows.iter().all(|row| row
        .trim()
        .trim_end_matches('|')
        .rsplit('|')
        .next()
        .unwrap_or("")
        .trim()
        .starts_with("PASS")));
    assert!(req_rows.iter().all(|row| !row
        .trim()
        .trim_end_matches('|')
        .rsplit('|')
        .next()
        .unwrap_or("")
        .to_ascii_lowercase()
        .contains("pending")));

    // Required release docs & CI workflow present and non-empty.
    for rel in [
        "README.md",
        "docs/roadmap.md",
        "CONTRIBUTING.md",
        "CHANGELOG.md",
        ".github/workflows/release.yml",
        "LICENSE",
    ] {
        let path = root.join(rel);
        let meta = fs::metadata(&path).unwrap_or_else(|_| panic!("missing {rel}"));
        assert!(meta.len() > 0, "{rel} is empty");
    }
    let release_yml = fs::read_to_string(root.join(".github/workflows/release.yml")).unwrap();
    assert!(release_yml.contains("v*.*.*"));
    assert!(release_yml.contains("workflow_dispatch"));
    assert!(release_yml.contains("SHA256SUMS"));
    assert!(release_yml.contains("cargo package --list --locked"));
}
