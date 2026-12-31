#![cfg(all(feature = "cluster-actor", feature = "cluster-raft"))]

use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use homekv::cluster::actor::ActorClusterMetricsSnapshot;
use homekv::cluster::sim::VoprBugMutation;
use homekv::data_plane_runtime::DataPlaneV2MetricsSnapshot;
use serde_json::Value;

const HOMEKV_BIN: &str = env!("CARGO_BIN_EXE_homekv");

fn edn_bool(b: bool) -> &'static str {
    if b { "true" } else { "false" }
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

/// Pure-Rust SHA-256 (FIPS 180-4) for verifying benchmark JSON and .axl macro digests.
fn sha256_hex(data: &[u8]) -> String {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];
    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut padded = Vec::with_capacity(data.len() + 72);
    padded.extend_from_slice(data);
    padded.push(0x80);
    while padded.len() % 64 != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());
    for chunk in padded.chunks_exact(64) {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                chunk[i * 4],
                chunk[i * 4 + 1],
                chunk[i * 4 + 2],
                chunk[i * 4 + 3],
            ]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);
            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
        h[5] = h[5].wrapping_add(f);
        h[6] = h[6].wrapping_add(g);
        h[7] = h[7].wrapping_add(hh);
    }
    format!(
        "{:08x}{:08x}{:08x}{:08x}{:08x}{:08x}{:08x}{:08x}",
        h[0], h[1], h[2], h[3], h[4], h[5], h[6], h[7]
    )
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
    cargo_version_100: bool,
    lock_package_count: usize,
    parking_lot_count: usize,
    dp_series_count: usize,
    actor_series_count: usize,
    vopr_base_mutations_len: usize,
    formal_total: usize,
    protected_modules_present: usize,
    pinned_requirements_matched: usize,
}

fn inspect_shared_facts() -> SharedFacts {
    let cargo_toml = fs::read_to_string("Cargo.toml").unwrap_or_default();
    let pkg = cargo_toml.split("\n[features]").next().unwrap_or("");
    let cargo_version_100 = pkg.contains("version = \"1.0.0\"");

    let lock = fs::read_to_string("Cargo.lock").unwrap_or_default();
    let lock_package_count = lock.lines().filter(|l| *l == "[[package]]").count();
    let parking_lot_lock = lock.matches("name = \"parking_lot").count();
    let coord = fs::read_to_string("src/cluster/actor/coordinator_actor.rs").unwrap_or_default();
    let parking_lot_count = parking_lot_lock + coord.matches("parking_lot").count();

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
    let formal_total = count_section(":proofs", ":witnesses")
        + count_section(":witnesses", ":mutants")
        + count_section(":mutants", ":requirements");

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

    SharedFacts {
        cargo_version_100,
        lock_package_count,
        parking_lot_count,
        dp_series_count: DataPlaneV2MetricsSnapshot::SERIES_COUNT,
        actor_series_count: ActorClusterMetricsSnapshot::SERIES_COUNT,
        vopr_base_mutations_len: VoprBugMutation::ALL.len(),
        formal_total,
        protected_modules_present,
        pinned_requirements_matched,
    }
}

struct ChildGuard {
    child: Option<Child>,
}

impl ChildGuard {
    fn shutdown(&mut self) {
        if let Some(mut c) = self.child.take() {
            #[cfg(unix)]
            unsafe {
                libc::kill(c.id() as libc::pid_t, libc::SIGTERM);
            }
            let deadline = Instant::now() + Duration::from_secs(10);
            while Instant::now() < deadline {
                if let Ok(Some(_)) = c.try_wait() {
                    return;
                }
                std::thread::sleep(Duration::from_millis(25));
            }
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn free_tcp_port() -> u16 {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

fn free_udp_port() -> u16 {
    UdpSocket::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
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
    let (head, resp_body) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
    let code = head
        .lines()
        .next()
        .unwrap_or("")
        .split_whitespace()
        .nth(1)
        .and_then(|c| c.parse::<u16>().ok())
        .unwrap_or(0);
    Ok((code, resp_body.to_string()))
}

fn probe_impl_and_security(sf: &SharedFacts) -> String {
    let homekv_rs = fs::read_to_string("src/bin/homekv.rs").unwrap_or_default();
    let hkvctl_rs = fs::read_to_string("src/bin/hkvctl.rs").unwrap_or_default();
    let proto = fs::read_to_string("api/proto/homekv_service.proto").unwrap_or_default();
    let coord = fs::read_to_string("src/cluster/actor/coordinator_actor.rs").unwrap_or_default();
    let node_rs = fs::read_to_string("src/cluster/actor/node.rs").unwrap_or_default();

    let cli_consistency_flag_ok = homekv_rs.contains("enum ConsistencyLevelArg")
        && homekv_rs.contains("fn resolve_consistency_from_matches")
        && homekv_rs.contains("--consistency eventual is not supported in raft/placement mode");

    let admin_proto_section = proto
        .split("message AdminStatusResponse")
        .nth(1)
        .and_then(|s| s.split('}').next())
        .unwrap_or("");
    let admin_proto_tag_10_ok = admin_proto_section.contains("string consistency = 10;")
        && homekv_rs.contains("/v1/admin/status")
        && homekv_rs.contains("async fn admin_status")
        && hkvctl_rs.contains("/v1/admin/status")
        && hkvctl_rs.contains(".admin_status(");

    let shard_block = coord
        .split("pub struct EventualMemoryShard")
        .next()
        .unwrap_or("")
        .lines()
        .rev()
        .take(5)
        .collect::<Vec<_>>()
        .join("\n");
    let eventual_shard_align_std_lock_ok = shard_block.contains("align(64)")
        && coord.contains("use std::sync::{Arc, Mutex, RwLock};")
        && coord.contains("RwLock<EventualShardState>")
        && coord.contains("pub(crate) fast_bytes: FxHashMap")
        && !coord.contains("parking_lot");

    let fast_repl_section = node_rs
        .split("let fast_repl = match (&eventual_shards, &config.remoting)")
        .nth(1)
        .and_then(|s| s.split("let replication_batcher").next())
        .unwrap_or("");
    let fast_repl_insecure_dev_only = fast_repl_section.contains("ActorQuicTlsMode::InsecureDev")
        && !fast_repl_section.contains("ActorQuicTlsMode::MutualTls")
        && fast_repl_section.contains("FastReplHub::start")
        && fast_repl_section.contains("_ => None")
        && coord.contains("if let Some(ref hub) = self.cfg.fast_repl");

    let batcher_caps_and_shutdown_ok =
        coord.contains("pub const ASYNC_REPLICATION_BATCH_MAX_ENTRIES: usize = 256;")
            && coord.contains("pub const ASYNC_REPLICATION_BATCH_FLUSH_INTERVAL: Duration = Duration::from_millis(2);")
            && node_rs.contains("self.flush_replication()")
            && node_rs.contains("pub async fn shutdown(&self)");

    let lease_section = node_rs
        .split("fn flush_fast_get_metrics")
        .nth(1)
        .and_then(|s| s.split("\n    fn ").next())
        .unwrap_or("");
    let local_lease_gated_on_linearizable = lease_section.contains("ReadConsistency::Linearizable");

    // Live subprocess default strong check
    let grpc_p = free_tcp_port();
    let data_p = free_tcp_port();
    let metrics_p = free_tcp_port();
    let gossip_p = free_udp_port();
    let mut srv = ChildGuard {
        child: Command::new(HOMEKV_BIN)
            .args([
                "--cluster_mode", "single",
                "--host", "127.0.0.1",
                "--port", &grpc_p.to_string(),
                "--data_port", &data_p.to_string(),
                "--metrics_port", &metrics_p.to_string(),
                "--gossip_port", &gossip_p.to_string(),
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .ok(),
    };
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline {
        if let Ok((200, _)) = http_get(metrics_p, "/readyz") {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let live_homekv_default_strong_ok = http_get(metrics_p, "/v1/admin/status")
        .ok()
        .and_then(|(st, b)| {
            let v: Value = serde_json::from_str(&b).ok()?;
            Some(st == 200 && v["mode"] == "single" && v["consistency"] == "strong")
        })
        .unwrap_or(false);
    srv.shutdown();

    let reject_cases: &[&[&str]] = &[
        &["--cluster_mode", "raft", "--consistency", "eventual"],
        &["--placement", "--consistency", "eventual"],
        &["--cluster_mode", "single", "--consistency", "eventual"],
        &["--cluster_mode", "actor", "--consistency", "strong", "--actor_write_consistency", "one"],
        &["--cluster_mode", "actor", "--consistency", "eventual", "--actor_read_consistency", "linearizable"],
    ];
    let live_cli_fail_closed_ok = reject_cases.iter().all(|extra| {
        Command::new(HOMEKV_BIN)
            .args([
                "--host", "127.0.0.1",
                "--port", &free_tcp_port().to_string(),
                "--data_port", &free_tcp_port().to_string(),
                "--metrics_port", &free_tcp_port().to_string(),
                "--gossip_port", &free_udp_port().to_string(),
            ])
            .args(*extra)
            .output()
            .map_or(false, |o| !o.status.success())
    });

    format!(
        "{{:surface \"impl-and-security\" :cli-consistency-flag-ok {} :admin-proto-tag-10-ok {} \
          :eventual-shard-align-std-lock-ok {} :fast-repl-insecure-dev-only {} \
          :batcher-caps-and-shutdown-ok {} :local-lease-gated-on-linearizable {} \
          :live-homekv-default-strong-ok {} :live-cli-fail-closed-ok {} \
          :new-jsons-count 0 :all-jsons-non-authoritative false :report-digests-verified false \
          :eventual-cells-verified 0 :eventual-n12-wins-ok false :honest-disclosures-ok false \
          :axl-macro-parity-ok false :docs-consistency-and-roadmap-ok false \
          :cargo-version-100 {} :lock-package-count {} :parking-lot-count {} \
          :dp-series-count {} :actor-series-count {} :vopr-base-mutations-len {} \
          :formal-total {} :protected-modules-present {} :pinned-requirements-matched {}}}",
        edn_bool(cli_consistency_flag_ok),
        edn_bool(admin_proto_tag_10_ok),
        edn_bool(eventual_shard_align_std_lock_ok),
        edn_bool(fast_repl_insecure_dev_only),
        edn_bool(batcher_caps_and_shutdown_ok),
        edn_bool(local_lease_gated_on_linearizable),
        edn_bool(live_homekv_default_strong_ok),
        edn_bool(live_cli_fail_closed_ok),
        edn_bool(sf.cargo_version_100),
        sf.lock_package_count,
        sf.parking_lot_count,
        sf.dp_series_count,
        sf.actor_series_count,
        sf.vopr_base_mutations_len,
        sf.formal_total,
        sf.protected_modules_present,
        sf.pinned_requirements_matched,
    )
}

fn read_json(path: &Path) -> Option<Value> {
    serde_json::from_str(&fs::read_to_string(path).ok()?).ok()
}

fn row_ops(bundle: &Value, cell_id: &str) -> Option<f64> {
    bundle["results"]
        .as_array()?
        .iter()
        .find(|r| r["cell_id"] == cell_id)?["ops_per_sec"]
        .as_f64()
}

fn extract_macro_sha256(path: &Path) -> Option<String> {
    let text = fs::read_to_string(path).ok()?;
    let start = text.find("(defmacro deftunable-consistency-harness")?;
    let marker = ":events ~events)))";
    let end = text[start..].find(marker)? + start + marker.len();
    Some(sha256_hex(text[start..end].as_bytes()))
}

fn probe_bench_and_boundaries(sf: &SharedFacts) -> String {
    let res_dir = Path::new("benchmarks/results");
    let report = fs::read_to_string("docs/v1-benchmark-report.md").unwrap_or_default();

    let mut json_seen = 0usize;
    let mut all_jsons_non_authoritative = true;
    let mut report_digests_verified = true;
    if let Ok(entries) = fs::read_dir(res_dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().and_then(|e| e.to_str()) == Some("json") {
                json_seen += 1;
                if let Ok(raw) = fs::read(&path) {
                    let digest = sha256_hex(&raw);
                    if !report.contains(&digest) {
                        report_digests_verified = false;
                    }
                    if let Ok(v) = serde_json::from_slice::<Value>(&raw) {
                        let non_auth = v["authoritative_performance_result"].as_bool() == Some(false)
                            && v["host"]["non_authoritative_reasons"]
                                .as_array()
                                .map_or(false, |a| !a.is_empty());
                        if !non_auth {
                            all_jsons_non_authoritative = false;
                        }
                    } else {
                        all_jsons_non_authoritative = false;
                    }
                } else {
                    all_jsons_non_authoritative = false;
                    report_digests_verified = false;
                }
            }
        }
    }
    if json_seen < 14 {
        all_jsons_non_authoritative = false;
        report_digests_verified = false;
    }

    let files = [
        "v1-cluster-eventual-8020.json",
        "v1-cluster-eventual-set.json",
        "v1-cluster-eventual-get.json",
    ];
    let mut new_jsons_count = 0usize;
    let mut eventual_cells_verified = 0usize;
    let mut bundles: Vec<Value> = Vec::new();
    for fn_name in files {
        if let Some(b) = read_json(&res_dir.join(fn_name)) {
            new_jsons_count += 1;
            if let Some(arr) = b["results"].as_array() {
                for r in arr {
                    let cid = r["cell_id"].as_str().unwrap_or("");
                    if !cid.contains("eventual") {
                        continue;
                    }
                    let lat = &r["latency_us"];
                    let p50 = lat["p50_us"].as_f64().unwrap_or(0.0);
                    let p95 = lat["p95_us"].as_f64().unwrap_or(0.0);
                    let p99 = lat["p99_us"].as_f64().unwrap_or(0.0);
                    let p999 = lat["p999_us"].as_f64().unwrap_or(0.0);
                    let av = &r["actor_verification"];
                    let ok = r["errors"].as_u64() == Some(0)
                        && r["split_brain_count"].as_u64() == Some(0)
                        && r["ops_per_sec"].as_f64().unwrap_or(0.0) > 0.0
                        && p50 > 0.0 && p50 <= p95 && p95 <= p99 && p99 <= p999
                        && r["memory"]["post_preload_rss_bytes"].as_u64().unwrap_or(0) > 0
                        && r["memory"]["rss_bytes_per_key"].as_f64().unwrap_or(0.0) > 0.0
                        && r["cpu"]["cpu_utilization_pct"].as_f64().unwrap_or(0.0) > 0.0
                        && av["admin_consistency"].as_str() == Some("eventual")
                        && av["local_lease_reads_total"].as_u64() == Some(0)
                        && av["replica_syncs_applied_total"].as_u64().unwrap_or(0) > 0
                        && av["convergence_checked_keys"].as_u64() == Some(128)
                        && av["convergence_mismatches"].as_u64() == Some(0);
                    if ok {
                        eventual_cells_verified += 1;
                    }
                }
            }
            bundles.push(b);
        }
    }

    let eventual_n12_wins_ok = if bundles.len() == 3 {
        let [b8020, bset, bget] = [&bundles[0], &bundles[1], &bundles[2]];
        let max_cc = |b: &Value| -> Option<f64> {
            Some(row_ops(b, "redis-cluster-n12")?.max(row_ops(b, "valkey-cluster-n12")?))
        };
        let beat = |b: &Value, cell: &str| -> bool {
            matches!((row_ops(b, cell), max_cc(b)), (Some(h), Some(c)) if h > c)
        };
        beat(b8020, "actor-eventual-mem-n12-rf3")
            && beat(b8020, "actor-eventual-mem-rf2-n12-rf2")
            && beat(b8020, "actor-eventual-mem-resp3-n12-rf3")
            && beat(b8020, "actor-eventual-mem-rf2-resp3-n12-rf2")
            && beat(bset, "actor-eventual-mem-rf2-n12-rf2")
            && beat(bset, "actor-eventual-mem-rf2-resp3-n12-rf2")
            && beat(bget, "actor-eventual-mem-n12-rf3")
            && beat(bget, "actor-eventual-mem-rf2-n12-rf2")
            && beat(bget, "actor-eventual-mem-resp3-n12-rf3")
            && beat(bget, "actor-eventual-mem-rf2-resp3-n12-rf2")
            && beat(bget, "actor-eventual-wal-n12-rf3")
    } else {
        false
    };

    let adr = fs::read_to_string("docs/adr/0006-v1-hot-path-and-rust-evaluation.md").unwrap_or_default();
    let honest_disclosures_ok = report.contains("FastReplHub")
        && report.contains("InsecureDev")
        && report.contains("MutualTls")
        && report.contains("wal_no_fsync")
        && report.contains("errors: 3")
        && report.contains("-1.6%")
        && report.contains("60/60")
        && report.contains("authoritative_performance_result")
        && adr.contains("Spec 0017 Addendum")
        && adr.contains("FastReplHub")
        && adr.contains("std::sync::RwLock");

    let axl_paths = [
        Path::new("symbolics/axl/tunable_consistency_defer.axl"),
        Path::new("symbolics/axl/tunable_consistency_deny.axl"),
        Path::new("symbolics/axl/tunable_consistency_allow.axl"),
    ];
    let axl_macro_parity_ok = if axl_paths.iter().any(|p| p.exists()) {
        match (
            extract_macro_sha256(axl_paths[0]),
            extract_macro_sha256(axl_paths[1]),
            extract_macro_sha256(axl_paths[2]),
        ) {
            (Some(a), Some(b), Some(c)) => a == b && b == c,
            _ => false,
        }
    } else {
        [
            "symbolics/models/dsl/tunable_consistency.lisp",
            "symbolics/models/tunable_consistency.edn",
            "symbolics/dsl/axiom_migration_defer.edn",
            "symbolics/dsl/axiom_migration_deny.edn",
            "symbolics/dsl/axiom_migration_allow.edn",
        ]
        .iter()
        .all(|p| fs::metadata(p).is_ok_and(|m| m.is_file() && m.len() > 0))
            && fs::read_to_string("symbolics/models/tunable_consistency.edn")
                .is_ok_and(|s| s.contains(":id \"homekv/tunable-consistency-contracts\""))
    };

    let consistency_doc = fs::read_to_string("docs/consistency.md").unwrap_or_default();
    let readme = fs::read_to_string("README.md").unwrap_or_default();
    let changelog = fs::read_to_string("CHANGELOG.md").unwrap_or_default();
    let roadmap = fs::read_to_string("docs/roadmap.md").unwrap_or_default();
    let docs_consistency_and_roadmap_ok = consistency_doc.contains("--consistency eventual")
        && readme.contains("Spec 0017")
        && readme.contains("60/60")
        && changelog.contains("v1-cluster-eventual")
        && roadmap.matches("— `Verified`").count() == 6;

    format!(
        "{{:surface \"bench-and-boundaries\" :cli-consistency-flag-ok false \
          :admin-proto-tag-10-ok false :eventual-shard-align-std-lock-ok false \
          :fast-repl-insecure-dev-only false :batcher-caps-and-shutdown-ok false \
          :local-lease-gated-on-linearizable false :live-homekv-default-strong-ok false \
          :live-cli-fail-closed-ok false :new-jsons-count {} \
          :all-jsons-non-authoritative {} :report-digests-verified {} \
          :eventual-cells-verified {} :eventual-n12-wins-ok {} \
          :honest-disclosures-ok {} :axl-macro-parity-ok {} \
          :docs-consistency-and-roadmap-ok {} :cargo-version-100 {} \
          :lock-package-count {} :parking-lot-count {} :dp-series-count {} \
          :actor-series-count {} :vopr-base-mutations-len {} :formal-total {} \
          :protected-modules-present {} :pinned-requirements-matched {}}}",
        new_jsons_count,
        edn_bool(all_jsons_non_authoritative),
        edn_bool(report_digests_verified),
        eventual_cells_verified,
        edn_bool(eventual_n12_wins_ok),
        edn_bool(honest_disclosures_ok),
        edn_bool(axl_macro_parity_ok),
        edn_bool(docs_consistency_and_roadmap_ok),
        edn_bool(sf.cargo_version_100),
        sf.lock_package_count,
        sf.parking_lot_count,
        sf.dp_series_count,
        sf.actor_series_count,
        sf.vopr_base_mutations_len,
        sf.formal_total,
        sf.protected_modules_present,
        sf.pinned_requirements_matched,
    )
}

#[test]
fn nomos_tunable_consistency_observations() {
    let out_dir = std::env::var("NOMOS_OUTPUT").expect("NOMOS_OUTPUT must be set");
    let sf = inspect_shared_facts();
    let rows = vec![
        probe_impl_and_security(&sf),
        probe_bench_and_boundaries(&sf),
    ];
    let body = format!("[\n{}\n]\n", rows.join("\n"));
    fs::write(Path::new(&out_dir).join("tunable_consistency.edn"), body)
        .expect("write tunable_consistency.edn");
}
