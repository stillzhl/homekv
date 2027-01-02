#![cfg(all(feature = "cluster-actor", feature = "cluster-raft"))]

use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Output, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use homekv::cluster::actor::ActorClusterMetricsSnapshot;
use homekv::data_plane_runtime::DataPlaneV2MetricsSnapshot;

const HOMEKV_BIN: &str = env!("CARGO_BIN_EXE_homekv");
const HKVCTL_BIN: &str = env!("CARGO_BIN_EXE_hkvctl");
const MAX_HTTP_HEADER_BYTES: usize = 8192;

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
    fn signal_and_collect(&mut self, sig: libc::c_int, timeout: Duration) -> (u64, String) {
        let mut child = self.child.take().expect("child");
        let pid = child.id() as libc::pid_t;
        let rc = unsafe { libc::kill(pid, sig) };
        if rc != 0 {
            let _ = child.kill();
            let _ = child.wait();
            return (999, String::new());
        }
        let deadline = Instant::now() + timeout;
        let code = loop {
            if let Some(status) = child.try_wait().expect("try_wait") {
                break status.code().map(|c| c.max(0) as u64).unwrap_or(998);
            }
            if Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                break 997;
            }
            std::thread::sleep(Duration::from_millis(25));
        };
        let mut stdout = String::new();
        if let Some(mut out) = child.stdout.take() {
            let _ = out.read_to_string(&mut stdout);
        }
        (code, stdout)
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
        .expect("free tcp port")
        .local_addr()
        .expect("local_addr")
        .port()
}

fn free_udp_port() -> u16 {
    UdpSocket::bind("127.0.0.1:0")
        .expect("free udp port")
        .local_addr()
        .expect("local_addr")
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

fn raw_http(port: u16, req: &[u8]) -> std::io::Result<(u16, String, String)> {
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().expect("socket addr");
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(2))?;
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    stream.set_write_timeout(Some(Duration::from_secs(5)))?;
    stream.write_all(req)?;
    stream.shutdown(std::net::Shutdown::Write)?;
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf)?;
    let text = String::from_utf8_lossy(&buf).into_owned();
    let (head, body) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
    let status = head
        .lines()
        .next()
        .unwrap_or("")
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(0);
    Ok((status, head.to_string(), body.to_string()))
}

fn wait_for_ready(guard: &mut ChildGuard, metrics_port: u16, timeout: Duration) -> u64 {
    let req = b"GET /readyz HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n";
    let deadline = Instant::now() + timeout;
    loop {
        if guard.try_wait().expect("try_wait").is_some() {
            return 0;
        }
        if let Ok((200, _, _)) = raw_http(metrics_port, req) {
            return 200;
        }
        if Instant::now() >= deadline {
            return 0;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn count_prometheus_series(body: &str) -> u64 {
    body.lines()
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .count() as u64
}

fn run_hkvctl(args: &[&str], stdin_data: Option<&str>) -> Output {
    let mut cmd = Command::new(HKVCTL_BIN);
    cmd.args(args).stdout(Stdio::piped()).stderr(Stdio::piped());
    if stdin_data.is_some() {
        cmd.stdin(Stdio::piped());
    }
    let mut child = cmd.spawn().expect("spawn hkvctl");
    if let Some(data) = stdin_data {
        let _ = child
            .stdin
            .as_mut()
            .expect("stdin")
            .write_all(data.as_bytes());
    }
    child.wait_with_output().expect("wait hkvctl")
}

fn collect_rs_files(dir: &Path, out: &mut Vec<PathBuf>) {
    if let Ok(entries) = fs::read_dir(dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                collect_rs_files(&path, out);
            } else if path.extension().and_then(|e| e.to_str()) == Some("rs") {
                out.push(path);
            }
        }
    }
}

struct StaticFacts {
    todo_count: u64,
    homekv_println_count: u64,
    cargo_version_ok: bool,
    cargo_metadata_fields: u64,
    actor_metrics_const_24: bool,
    dp_metrics_const_24: bool,
    spec0009_verified: bool,
    spec0009_pass_rows: u64,
    spec0009_pending_rows: u64,
    release_artifacts_present: u64,
}

fn inspect_static_facts() -> StaticFacts {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));

    let mut rs_files = Vec::new();
    collect_rs_files(&root.join("src"), &mut rs_files);
    let mut todo_count = 0u64;
    for path in rs_files {
        if let Ok(text) = fs::read_to_string(&path) {
            todo_count += text.matches("todo!(").count() as u64;
            todo_count += text.matches("unimplemented!(").count() as u64;
        }
    }

    let homekv_src = fs::read_to_string(root.join("src/bin/homekv.rs")).unwrap_or_default();
    let homekv_println_count =
        (homekv_src.matches("println!(").count() + homekv_src.matches("eprintln!(").count()) as u64;

    let cargo_toml = fs::read_to_string(root.join("Cargo.toml")).unwrap_or_default();
    let pkg = cargo_toml.split("\n[features]").next().unwrap_or("");
    let cargo_version_ok = pkg.contains("version = \"0.4.0\"")
        || pkg.contains("version = \"1.0.0\"")
        || pkg.contains("version = \"0.16.0-alpha.1\"");
    let cargo_metadata_fields = [
        "rust-version =",
        "license =",
        "description =",
        "repository =",
        "readme =",
        "keywords =",
        "categories =",
        "exclude =",
    ]
    .iter()
    .filter(|field| pkg.contains(**field))
    .count() as u64;

    let spec0009 =
        fs::read_to_string(root.join("specs/0009-compact-protocol-v2-rust-sdk/verification.md"))
            .unwrap_or_default();
    let spec0009_verified = spec0009.contains("- Status: Verified");
    let req_rows: Vec<&str> = spec0009
        .lines()
        .filter(|line| line.starts_with("| `REQ-P2-"))
        .collect();
    let spec0009_pass_rows = req_rows
        .iter()
        .filter(|r| {
            r.trim()
                .trim_end_matches('|')
                .rsplit('|')
                .next()
                .unwrap_or("")
                .trim()
                .starts_with("PASS")
        })
        .count() as u64;
    let spec0009_pending_rows = req_rows
        .iter()
        .filter(|r| {
            r.trim()
                .trim_end_matches('|')
                .rsplit('|')
                .next()
                .unwrap_or("")
                .to_ascii_lowercase()
                .contains("pending")
        })
        .count() as u64;

    let release_artifacts_present = [
        "Cargo.toml",
        "specs/0009-compact-protocol-v2-rust-sdk/verification.md",
        "README.md",
        "docs/roadmap.md",
        "CONTRIBUTING.md",
        "CHANGELOG.md",
        ".github/workflows/release.yml",
        "LICENSE",
    ]
    .iter()
    .filter(|rel| {
        fs::metadata(root.join(rel))
            .map(|m| m.len() > 0)
            .unwrap_or(false)
    })
    .count() as u64;

    StaticFacts {
        todo_count,
        homekv_println_count,
        cargo_version_ok,
        cargo_metadata_fields,
        actor_metrics_const_24: ActorClusterMetricsSnapshot::SERIES_COUNT == 24,
        dp_metrics_const_24: DataPlaneV2MetricsSnapshot::SERIES_COUNT == 24,
        spec0009_verified,
        spec0009_pass_rows,
        spec0009_pending_rows,
        release_artifacts_present,
    }
}

struct HttpObs {
    healthz_status: u64,
    readyz_status: u64,
    metrics_status: u64,
    metrics_content_type_ok: bool,
    not_found_status: u64,
    method_not_allowed_status: u64,
    exact_header_status: u64,
    oversize_header_bytes: u64,
    oversize_header_status: u64,
    series_base: u64,
}

fn probe_http_endpoints(metrics_port: u16) -> HttpObs {
    let (h_st, _, _) = raw_http(
        metrics_port,
        b"GET /healthz HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n",
    )
    .unwrap_or((0, String::new(), String::new()));
    let (r_st, _, _) = raw_http(
        metrics_port,
        b"GET /readyz HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n",
    )
    .unwrap_or((0, String::new(), String::new()));
    let (m_st, m_head, m_body) = raw_http(
        metrics_port,
        b"GET /metrics HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n",
    )
    .unwrap_or((0, String::new(), String::new()));
    let (nf_st, _, _) = raw_http(
        metrics_port,
        b"GET /nope HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n",
    )
    .unwrap_or((0, String::new(), String::new()));
    let (mna_st, _, _) = raw_http(
        metrics_port,
        b"POST /healthz HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n",
    )
    .unwrap_or((0, String::new(), String::new()));

    let prefix = "GET /healthz HTTP/1.1\r\nHost: 127.0.0.1\r\nX-Pad: ";
    let exact_pad = MAX_HTTP_HEADER_BYTES - prefix.len() - 4;
    let exact_req = format!("{prefix}{}\r\n\r\n", "a".repeat(exact_pad));
    let (ex_st, _, _) =
        raw_http(metrics_port, exact_req.as_bytes()).unwrap_or((0, String::new(), String::new()));

    let over_req = format!("{prefix}{}\r\n\r\n", "a".repeat(exact_pad + 1));
    let (ov_st, _, _) =
        raw_http(metrics_port, over_req.as_bytes()).unwrap_or((0, String::new(), String::new()));

    HttpObs {
        healthz_status: h_st as u64,
        readyz_status: r_st as u64,
        metrics_status: m_st as u64,
        metrics_content_type_ok: m_head
            .contains("Content-Type: text/plain; version=0.0.4; charset=utf-8"),
        not_found_status: nf_st as u64,
        method_not_allowed_status: mna_st as u64,
        exact_header_status: ex_st as u64,
        oversize_header_bytes: over_req.len() as u64,
        oversize_header_status: ov_st as u64,
        series_base: count_prometheus_series(&m_body),
    }
}

fn series_after_churn(metrics_port: u16) -> u64 {
    raw_http(
        metrics_port,
        b"GET /metrics HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n",
    )
    .map(|(_, _, body)| count_prometheus_series(&body))
    .unwrap_or(0)
}

fn format_row(
    mode: &str,
    sf: &StaticFacts,
    http: &HttpObs,
    series_after: u64,
    stdout_leaks: u64,
    sigterm_exit: u64,
    sigint_exit: u64,
    actor_xor_missing: bool,
    actor_xor_both: bool,
    wal_durable: bool,
    hkvctl_families: u64,
) -> String {
    format!(
        "{{:mode {mode:?} :todo-count {} :homekv-println-count {} :cargo-version-ok {} \
          :cargo-metadata-fields {} :actor-metrics-const-24 {} :dp-metrics-const-24 {} \
          :stdout-payload-leaks {stdout_leaks} :sigterm-exit-code {sigterm_exit} \
          :sigint-exit-code {sigint_exit} :actor-xor-missing-rejected {} \
          :actor-xor-both-rejected {} :wal-durable-after-restart {} \
          :healthz-status {} :readyz-status {} :metrics-status {} \
          :metrics-content-type-ok {} :not-found-status {} \
          :method-not-allowed-status {} :exact-header-status {} \
          :oversize-header-bytes {} :oversize-header-status {} \
          :series-base {} :series-after-churn {series_after} \
          :hkvctl-families-passed {hkvctl_families} :spec0009-verified {} \
          :spec0009-pass-rows {} :spec0009-pending-rows {} \
          :release-artifacts-present {}}}",
        sf.todo_count,
        sf.homekv_println_count,
        edn_bool(sf.cargo_version_ok),
        sf.cargo_metadata_fields,
        edn_bool(sf.actor_metrics_const_24),
        edn_bool(sf.dp_metrics_const_24),
        edn_bool(actor_xor_missing),
        edn_bool(actor_xor_both),
        edn_bool(wal_durable),
        http.healthz_status,
        http.readyz_status,
        http.metrics_status,
        edn_bool(http.metrics_content_type_ok),
        http.not_found_status,
        http.method_not_allowed_status,
        http.exact_header_status,
        http.oversize_header_bytes,
        http.oversize_header_status,
        http.series_base,
        edn_bool(sf.spec0009_verified),
        sf.spec0009_pass_rows,
        sf.spec0009_pending_rows,
        sf.release_artifacts_present,
    )
}

fn probe_single(sf: &StaticFacts) -> String {
    let grpc_port = free_tcp_port();
    let compact_port = free_tcp_port();
    let metrics_port = free_tcp_port();
    let gossip_port = free_udp_port();
    let mut server = spawn_homekv(&[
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
    let _ready = wait_for_ready(&mut server, metrics_port, Duration::from_secs(10));
    let http = probe_http_endpoints(metrics_port);

    let endpoint = format!("127.0.0.1:{compact_port}");
    let metrics_addr = format!("127.0.0.1:{metrics_port}");
    let mut families = 0u64;

    // 1. KV / CAS / TTL / `a=b=c`
    let f1 = run_hkvctl(&["--endpoints", &endpoint, "set", "eq=a=b=c"], None)
        .status
        .success()
        && String::from_utf8_lossy(
            &run_hkvctl(&["--endpoints", &endpoint, "get", "eq"], None).stdout,
        )
        .trim()
            == "a=b=c"
        && run_hkvctl(
            &[
                "--endpoints",
                &endpoint,
                "set",
                "--nx",
                "--ttl-ms",
                "60000",
                "cas_p",
                "v1",
            ],
            None,
        )
        .status
        .success();
    if f1 {
        families += 1;
    }

    // 2. Binary `--hex`
    let f2 = run_hkvctl(
        &[
            "--endpoints",
            &endpoint,
            "--hex",
            "set",
            "bin_p",
            "0xff00fe",
        ],
        None,
    )
    .status
    .success()
        && String::from_utf8_lossy(
            &run_hkvctl(&["--endpoints", &endpoint, "get", "bin_p"], None).stdout,
        )
        .trim()
            == "0xff00fe";
    if f2 {
        families += 1;
    }

    // 3. Counters
    let f3 = String::from_utf8_lossy(
        &run_hkvctl(&["--endpoints", &endpoint, "incr", "ctr_p", "5"], None).stdout,
    )
    .trim()
        == "5"
        && String::from_utf8_lossy(
            &run_hkvctl(&["--endpoints", &endpoint, "decr", "ctr_p", "2"], None).stdout,
        )
        .trim()
            == "3";
    if f3 {
        families += 1;
    }

    // 4. Collections
    let f4 = run_hkvctl(&["--endpoints", &endpoint, "hset", "hp", "f=x=y"], None)
        .status
        .success()
        && run_hkvctl(&["--endpoints", &endpoint, "rpush", "lp", "a"], None)
            .status
            .success()
        && run_hkvctl(&["--endpoints", &endpoint, "sadd", "sp", "m"], None)
            .status
            .success()
        && run_hkvctl(&["--endpoints", &endpoint, "zadd", "zp", "1.5", "z"], None)
            .status
            .success();
    if f4 {
        families += 1;
    }

    // 5. Topology & telemetry
    let f5 = run_hkvctl(&["--endpoints", &endpoint, "topology"], None)
        .status
        .success()
        && run_hkvctl(&["--endpoints", &endpoint, "client-metrics"], None)
            .status
            .success()
        && run_hkvctl(
            &[
                "--endpoints",
                &endpoint,
                "--metrics-addr",
                &metrics_addr,
                "metrics",
            ],
            None,
        )
        .status
        .success();
    if f5 {
        families += 1;
    }

    // 6. Piped REPL surviving errors
    let repl = run_hkvctl(
        &["--endpoints", &endpoint, "repl"],
        Some("set rk rv=1=2\nget rk\nbogus\nincr rc 3\nget rc\nquit\n"),
    );
    let repl_out = String::from_utf8_lossy(&repl.stdout);
    let f6 = repl.status.success() && repl_out.contains("rv=1=2") && repl_out.contains("\n3\n");
    if f6 {
        families += 1;
    }

    let after = series_after_churn(metrics_port);
    #[cfg(unix)]
    let (sigterm_exit, stdout) = server.signal_and_collect(libc::SIGTERM, Duration::from_secs(10));
    let stdout_leaks = u64::from(!stdout.is_empty());

    // Verify SIGINT exit 0 on single mode.
    let sigint_metrics_port = free_tcp_port();
    let mut sigint_srv = spawn_homekv(&[
        "--cluster_mode".to_string(),
        "single".to_string(),
        "--host".to_string(),
        "127.0.0.1".to_string(),
        "--port".to_string(),
        free_tcp_port().to_string(),
        "--compact_host".to_string(),
        "127.0.0.1".to_string(),
        "--compact_port".to_string(),
        free_tcp_port().to_string(),
        "--metrics_port".to_string(),
        sigint_metrics_port.to_string(),
        "--gossip_port".to_string(),
        free_udp_port().to_string(),
    ]);
    let _ = wait_for_ready(
        &mut sigint_srv,
        sigint_metrics_port,
        Duration::from_secs(10),
    );
    #[cfg(unix)]
    let (sigint_exit, _) = sigint_srv.signal_and_collect(libc::SIGINT, Duration::from_secs(10));

    format_row(
        "single",
        sf,
        &http,
        after,
        stdout_leaks,
        sigterm_exit,
        sigint_exit,
        false,
        false,
        false,
        families,
    )
}

fn probe_actor(sf: &StaticFacts) -> String {
    let dir = TempDir::new("actor");
    let data_dir = dir.path().to_str().unwrap();

    let missing_rejected = !Command::new(HOMEKV_BIN)
        .args([
            "--cluster_mode",
            "actor",
            "--port",
            &free_tcp_port().to_string(),
            "--compact_port",
            &free_tcp_port().to_string(),
        ])
        .output()
        .expect("actor missing xor")
        .status
        .success();

    let both_rejected = !Command::new(HOMEKV_BIN)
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
        .expect("actor both xor")
        .status
        .success();

    let compact_port = free_tcp_port();
    let metrics_port = free_tcp_port();
    let mut server = spawn_homekv(&[
        "--cluster_mode".to_string(),
        "actor".to_string(),
        "--actor_data_dir".to_string(),
        data_dir.to_string(),
        "--host".to_string(),
        "127.0.0.1".to_string(),
        "--port".to_string(),
        free_tcp_port().to_string(),
        "--compact_host".to_string(),
        "127.0.0.1".to_string(),
        "--compact_port".to_string(),
        compact_port.to_string(),
        "--metrics_port".to_string(),
        metrics_port.to_string(),
    ]);
    let _ready = wait_for_ready(&mut server, metrics_port, Duration::from_secs(15));
    let http = probe_http_endpoints(metrics_port);
    let endpoint = format!("127.0.0.1:{compact_port}");
    let wrote = run_hkvctl(
        &["--endpoints", &endpoint, "set", "probe_actor_k=dur=ok"],
        None,
    )
    .status
    .success();
    let after = series_after_churn(metrics_port);
    #[cfg(unix)]
    let (sigterm_exit, stdout) = server.signal_and_collect(libc::SIGTERM, Duration::from_secs(15));
    let stdout_leaks = u64::from(!stdout.is_empty());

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
        free_tcp_port().to_string(),
        "--compact_host".to_string(),
        "127.0.0.1".to_string(),
        "--compact_port".to_string(),
        compact_port2.to_string(),
        "--metrics_port".to_string(),
        metrics_port2.to_string(),
    ]);
    let _ready2 = wait_for_ready(&mut restarted, metrics_port2, Duration::from_secs(15));
    let endpoint2 = format!("127.0.0.1:{compact_port2}");
    let read_back = run_hkvctl(&["--endpoints", &endpoint2, "get", "probe_actor_k"], None);
    let wal_durable = wrote
        && read_back.status.success()
        && String::from_utf8_lossy(&read_back.stdout).trim() == "dur=ok";
    #[cfg(unix)]
    let _ = restarted.signal_and_collect(libc::SIGTERM, Duration::from_secs(15));

    format_row(
        "actor",
        sf,
        &http,
        after,
        stdout_leaks,
        sigterm_exit,
        0,
        missing_rejected,
        both_rejected,
        wal_durable,
        u64::from(wrote),
    )
}

fn probe_raft(sf: &StaticFacts) -> String {
    let dir = TempDir::new("raft");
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
    let _ready = wait_for_ready(&mut server, metrics_port, Duration::from_secs(20));
    let http = probe_http_endpoints(metrics_port);

    let raft_key = (0u64..)
        .map(|i| format!("probe_raft_k_{i}"))
        .find(|k| homekv::storage::shard_for_key(k.as_bytes()).as_u16() == 0)
        .expect("find key for shard 0");
    let set_arg = format!("{raft_key}=raft=ok");

    let endpoint = format!("127.0.0.1:{compact_port}");
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut wrote = false;
    while Instant::now() < deadline {
        if run_hkvctl(&["--endpoints", &endpoint, "set", &set_arg], None)
            .status
            .success()
        {
            wrote = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    let after = series_after_churn(metrics_port);
    #[cfg(unix)]
    let (sigterm_exit, stdout) = server.signal_and_collect(libc::SIGTERM, Duration::from_secs(15));
    let stdout_leaks = u64::from(!stdout.is_empty());

    // Restart on the same --placement_data_dir and verify WAL durability via hkvctl read-back.
    let compact_port2 = free_tcp_port();
    let metrics_port2 = free_tcp_port();
    let mut restarted = spawn_homekv(&[
        "--cluster_mode".to_string(),
        "raft".to_string(),
        "--placement_data_dir".to_string(),
        data_dir.to_string(),
        "--placement_shards".to_string(),
        "0".to_string(),
        "--compact_host".to_string(),
        "127.0.0.1".to_string(),
        "--compact_port".to_string(),
        compact_port2.to_string(),
        "--metrics_port".to_string(),
        metrics_port2.to_string(),
    ]);
    let _ready2 = wait_for_ready(&mut restarted, metrics_port2, Duration::from_secs(20));
    let endpoint2 = format!("127.0.0.1:{compact_port2}");
    let read_deadline = Instant::now() + Duration::from_secs(15);
    let mut wal_durable = false;
    while wrote && Instant::now() < read_deadline {
        let rb = run_hkvctl(&["--endpoints", &endpoint2, "get", &raft_key], None);
        if rb.status.success() && String::from_utf8_lossy(&rb.stdout).trim() == "raft=ok" {
            wal_durable = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    #[cfg(unix)]
    let _ = restarted.signal_and_collect(libc::SIGTERM, Duration::from_secs(15));

    format_row(
        "raft",
        sf,
        &http,
        after,
        stdout_leaks,
        sigterm_exit,
        0,
        false,
        false,
        wal_durable,
        u64::from(wrote),
    )
}

#[test]
fn nomos_release_readiness_observations() {
    let out_dir = std::env::var("NOMOS_OUTPUT").expect("NOMOS_OUTPUT must be set");
    let sf = inspect_static_facts();
    let rows = vec![probe_single(&sf), probe_actor(&sf), probe_raft(&sf)];
    let body = format!("[\n{}\n]\n", rows.join("\n"));
    fs::write(Path::new(&out_dir).join("release_readiness.edn"), body)
        .expect("write release_readiness.edn");
}
