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
const HKVV1BENCH_BIN: &str = env!("CARGO_BIN_EXE_hkvv1bench");

fn edn_bool(b: bool) -> &'static str {
    if b {
        "true"
    } else {
        "false"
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

/// Pure-Rust SHA-256 (FIPS 180-4) for verifying benchmark artifact digests without extra crates.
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

fn read_json(path: &Path) -> Option<Value> {
    let text = fs::read_to_string(path).ok()?;
    serde_json::from_str(&text).ok()
}

fn row_of<'a>(bundle: &'a Value, cell_id: &str, system: &str) -> Option<&'a Value> {
    bundle["results"]
        .as_array()?
        .iter()
        .find(|r| r["cell_id"] == cell_id && r["system"] == system)
}

fn row_ops(bundle: &Value, cell_id: &str, system: &str) -> Option<f64> {
    row_of(bundle, cell_id, system)?["ops_per_sec"].as_f64()
}

fn row_telemetry_ok(row: &Value) -> bool {
    let errors_ok = row["errors"].as_u64() == Some(0);
    let sb_ok = row["split_brain_count"].as_u64() == Some(0);
    let ops_ok = row["ops_per_sec"].as_f64().unwrap_or(0.0) > 0.0;
    let lat = &row["latency_us"];
    let p50 = lat["p50_us"].as_f64().unwrap_or(0.0);
    let p95 = lat["p95_us"].as_f64().unwrap_or(0.0);
    let p99 = lat["p99_us"].as_f64().unwrap_or(0.0);
    let p999 = lat["p999_us"].as_f64().unwrap_or(0.0);
    let lat_ok = p50 > 0.0 && p50 <= p95 && p95 <= p99 && p99 <= p999;
    let mem_ok = row["memory"]["post_preload_rss_bytes"].as_u64().unwrap_or(0) > 0
        && row["memory"]["rss_bytes_per_key"].as_f64().unwrap_or(0.0) > 0.0;
    let cpu_ok = row["cpu"]["cpu_utilization_pct"].as_f64().unwrap_or(0.0) > 0.0;
    errors_ok && sb_ok && ops_ok && lat_ok && mem_ok && cpu_ok && row["semantics"].is_object()
}

fn probe_bench_and_docs(sf: &SharedFacts) -> String {
    let res_dir = Path::new("benchmarks/results");
    let report = fs::read_to_string("docs/v1-benchmark-report.md").unwrap_or_default();

    let mut json_seen = 0usize;
    let mut all_json_non_authoritative = true;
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
                            all_json_non_authoritative = false;
                        }
                    } else {
                        all_json_non_authoritative = false;
                    }
                } else {
                    all_json_non_authoritative = false;
                    report_digests_verified = false;
                }
            }
        }
    }
    if json_seen < 8 {
        all_json_non_authoritative = false;
        report_digests_verified = false;
    }

    let sn = read_json(&res_dir.join("v1-single-node-headline-final.json")).unwrap_or(Value::Null);
    let single_telemetry_ok = sn["results"]
        .as_array()
        .map_or(false, |arr| !arr.is_empty() && arr.iter().all(row_telemetry_ok));
    let max_sn_comp = |redis_cell: &str, mem_cell: &str| -> Option<f64> {
        let r = row_ops(&sn, redis_cell, "redis-7.0.15")?;
        let v1 = row_ops(&sn, redis_cell, "valkey-7.2.14-1t")?;
        let v4 = row_ops(&sn, redis_cell, "valkey-7.2.14-4t")?;
        let m = row_ops(&sn, mem_cell, "memcached-1.6.24")?;
        Some(r.max(v1).max(v4).max(m))
    };
    let single_p64_wins_all = [
        (
            "compact-p64-get",
            "homekv-compact",
            "resp3-p64-get",
            "memcached_ascii-p64-get-16x64-uniform",
        ),
        (
            "resp3-p64-get",
            "homekv-resp3",
            "resp3-p64-get",
            "memcached_ascii-p64-get-16x64-uniform",
        ),
        (
            "compact-p64-80-20",
            "homekv-compact",
            "resp3-p64-80-20",
            "memcached_ascii-p64-80-20-16x64-uniform",
        ),
        (
            "resp3-p64-80-20",
            "homekv-resp3",
            "resp3-p64-80-20",
            "memcached_ascii-p64-80-20-16x64-uniform",
        ),
    ]
    .iter()
    .all(|(hc, hs, rc, mc)| match (row_ops(&sn, hc, hs), max_sn_comp(rc, mc)) {
        (Some(h), Some(c)) => h > c,
        _ => false,
    });
    let resp3_p1_wins_all = match (
        row_ops(&sn, "resp3-p1-get", "homekv-resp3"),
        max_sn_comp("resp3-p1-get", "memcached_ascii-p1-get-16x64-uniform"),
    ) {
        (Some(h), Some(c)) => h > c,
        _ => false,
    };
    let compact_p1_disclosed_tail_win = match (
        row_of(&sn, "compact-p1-get", "homekv-compact"),
        row_of(&sn, "resp3-p1-get", "redis-7.0.15"),
        row_ops(&sn, "resp3-p1-get", "valkey-7.2.14-1t"),
        row_ops(&sn, "memcached_ascii-p1-get-16x64-uniform", "memcached-1.6.24"),
    ) {
        (Some(h), Some(r), Some(v1), Some(m)) => {
            let h_ops = h["ops_per_sec"].as_f64().unwrap_or(0.0);
            let h_p99 = h["latency_us"]["p99_us"].as_f64().unwrap_or(f64::MAX);
            let r_p99 = r["latency_us"]["p99_us"].as_f64().unwrap_or(0.0);
            let h_p999 = h["latency_us"]["p999_us"].as_f64().unwrap_or(f64::MAX);
            let r_p999 = r["latency_us"]["p999_us"].as_f64().unwrap_or(0.0);
            h_ops > v1 && h_ops > m && h_p99 < r_p99 && h_p999 < r_p999 && report.contains("compact-p1-get")
        }
        _ => false,
    };

    let amem = read_json(&res_dir.join("v1-cluster-actor-mem-get-final.json")).unwrap_or(Value::Null);
    let awal = read_json(&res_dir.join("v1-cluster-actor-wal-get-final.json")).unwrap_or(Value::Null);
    let comp = read_json(&res_dir.join("v1-cluster-comp-get.json")).unwrap_or(Value::Null);
    let a8020 = read_json(&res_dir.join("v1-cluster-actor-8020.json")).unwrap_or(Value::Null);
    let raft = read_json(&res_dir.join("v1-cluster-raft-8020-final.json")).unwrap_or(Value::Null);
    let t4 = read_json(&res_dir.join("v1-tier4-failover.json")).unwrap_or(Value::Null);

    let monotonic_4 = |b: &Value, pfx: &str, sys: &str| -> bool {
        matches!(
            (
                row_ops(b, &format!("{pfx}-n3-rf3"), sys),
                row_ops(b, &format!("{pfx}-n6-rf3"), sys),
                row_ops(b, &format!("{pfx}-n9-rf3"), sys),
                row_ops(b, &format!("{pfx}-n12-rf3"), sys),
            ),
            (Some(n3), Some(n6), Some(n9), Some(n12)) if n3 < n6 && n6 < n9 && n9 < n12
        )
    };
    let actor_mem_scaling = monotonic_4(&amem, "actor-mem", "homekv-actor-mem");
    let actor_wal_scaling = monotonic_4(&awal, "actor-wal", "homekv-actor-wal");
    let actor_n12_wins_cluster = match (
        row_ops(&amem, "actor-mem-n12-rf3", "homekv-actor-mem"),
        row_ops(&awal, "actor-wal-n12-rf3", "homekv-actor-wal"),
        row_ops(&comp, "redis-cluster-n12", "redis-cluster"),
        row_ops(&comp, "valkey-cluster-n12", "valkey-cluster"),
    ) {
        (Some(am), Some(aw), Some(rc), Some(vc)) => am > rc.max(vc) && aw > rc.max(vc),
        _ => false,
    };
    let cluster_telemetry_ok = [&amem, &awal, &comp].iter().all(|b| {
        b["results"]
            .as_array()
            .map_or(false, |arr| !arr.is_empty() && arr.iter().all(row_telemetry_ok))
    });
    let cluster_8020_and_raft_ok = match (
        row_of(&a8020, "actor-mem-n3-rf3", "homekv-actor-mem"),
        row_of(&a8020, "actor-mem-n12-rf3", "homekv-actor-mem"),
        row_of(&raft, "raft-tcp-n3-rf3", "homekv-raft-tcp"),
    ) {
        (Some(n3), Some(n12), Some(rf)) => {
            row_telemetry_ok(n3)
                && row_telemetry_ok(n12)
                && row_telemetry_ok(rf)
                && n12["ops_per_sec"].as_f64().unwrap_or(0.0)
                    > n3["ops_per_sec"].as_f64().unwrap_or(f64::MAX)
        }
        _ => false,
    };

    let t4_ev = |name: &str| -> Option<&Value> {
        t4["events"].as_array()?.iter().find(|e| e["event"] == name)
    };
    let (tier4_reconfig_ms_pos, tier4_failover_ms_pos, tier4_lost_keys, tier4_split_brain) =
        match (t4_ev("live_reconfig_n3_to_n5"), t4_ev("primary_sigkill_failover")) {
            (Some(r), Some(f)) => (
                r["duration_ms"].as_f64().unwrap_or(0.0) > 0.0
                    && r["probe_errors"].as_u64() == Some(0),
                f["duration_ms"].as_f64().unwrap_or(0.0) > 0.0
                    && f["probe_errors"].as_u64() == Some(0),
                (r["lost_keys"].as_u64().unwrap_or(1) + f["lost_keys"].as_u64().unwrap_or(1))
                    as usize,
                (r["split_brain_count"].as_u64().unwrap_or(1)
                    + f["split_brain_count"].as_u64().unwrap_or(1)) as usize,
            ),
            _ => (false, false, 1, 1),
        };

    let adr = fs::read_to_string("docs/adr/0006-v1-hot-path-and-rust-evaluation.md").unwrap_or_default();
    let adr_0006_present =
        adr.contains("Zig") && adr.contains("io_uring") && adr.contains("BatchLeaseRenew");
    let roadmap = fs::read_to_string("docs/roadmap.md").unwrap_or_default();
    let roadmap_six_tracks_verified = roadmap.matches("— `Verified`").count() == 6;
    let readme = fs::read_to_string("README.md").unwrap_or_default();
    let changelog = fs::read_to_string("CHANGELOG.md").unwrap_or_default();
    let readme_and_changelog_v100 = (readme.contains("1.0.0") || readme.contains("0.16.0-alpha.1"))
        && readme.contains("docs/v1-benchmark-report.md")
        && readme.contains("/v1/")
        && (changelog.contains("## [1.0.0]") || changelog.contains("## [0.16.0-alpha.1]"));
    let cargo_toml = fs::read_to_string("Cargo.toml").unwrap_or_default();
    let rel_sec = cargo_toml
        .split("[profile.release]")
        .nth(1)
        .and_then(|s| s.split("\n[").next())
        .unwrap_or("");
    let release_profile_thin_lto =
        rel_sec.contains("lto = \"thin\"") && rel_sec.contains("codegen-units = 1");
    let fast_release_profile_present = cargo_toml.contains("[profile.fast-release]");
    let release_yml = fs::read_to_string(".github/workflows/release.yml").unwrap_or_default();
    let release_workflow_bins = ["homekv", "hkvctl", "hkvwal", "hkvsim", "hkvv1bench"]
        .iter()
        .filter(|b| release_yml.contains(&format!("--bin {b}")))
        .count();

    format!(
        "{{:surface \"bench-and-docs\" :all-json-non-authoritative {} :single-p64-wins-all {} \
          :resp3-p1-wins-all {} :compact-p1-disclosed-tail-win {} :single-telemetry-ok {} \
          :actor-mem-scaling-n3-n6-n9-n12 {} :actor-wal-scaling-n3-n6-n9-n12 {} \
          :actor-n12-wins-cluster {} :cluster-telemetry-ok {} :cluster-8020-and-raft-ok {} \
          :tier4-reconfig-ms-pos {} :tier4-failover-ms-pos {} :tier4-lost-keys {} \
          :tier4-split-brain {} :report-digests-verified {} :adr-0006-present {} \
          :roadmap-six-tracks-verified {} :readme-and-changelog-v100 {} \
          :release-profile-thin-lto {} :fast-release-profile-present {} \
          :release-workflow-bins {} :cargo-version-100 false :lock-version-100 false \
          :lock-package-count 0 :specs-verified-count 0 :live-healthz-v100 false \
          :live-single-series 0 :live-v1-crud-ok false :live-v2-status 0 \
          :hkvv1bench-help-ok false :dp-series-count {} :actor-series-count {} \
          :vopr-base-mutations-len {} :formal-proofs {} :formal-witnesses {} \
          :formal-mutants {} :formal-total {} :protected-modules-present {} \
          :client-rs-present {} :pinned-requirements-matched {}}}",
        edn_bool(all_json_non_authoritative),
        edn_bool(single_p64_wins_all),
        edn_bool(resp3_p1_wins_all),
        edn_bool(compact_p1_disclosed_tail_win),
        edn_bool(single_telemetry_ok),
        edn_bool(actor_mem_scaling),
        edn_bool(actor_wal_scaling),
        edn_bool(actor_n12_wins_cluster),
        edn_bool(cluster_telemetry_ok),
        edn_bool(cluster_8020_and_raft_ok),
        edn_bool(tier4_reconfig_ms_pos),
        edn_bool(tier4_failover_ms_pos),
        tier4_lost_keys,
        tier4_split_brain,
        edn_bool(report_digests_verified),
        edn_bool(adr_0006_present),
        edn_bool(roadmap_six_tracks_verified),
        edn_bool(readme_and_changelog_v100),
        edn_bool(release_profile_thin_lto),
        edn_bool(fast_release_profile_present),
        release_workflow_bins,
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

fn http_req(port: u16, method: &str, path: &str, body: Option<&str>) -> std::io::Result<(u16, String)> {
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let mut s = TcpStream::connect_timeout(&addr, Duration::from_secs(2))?;
    s.set_read_timeout(Some(Duration::from_secs(5)))?;
    s.set_write_timeout(Some(Duration::from_secs(5)))?;
    let mut req = format!("{method} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\n");
    if let Some(b) = body {
        req.push_str("Content-Type: application/json\r\n");
        req.push_str(&format!("Content-Length: {}\r\n\r\n{b}", b.len()));
    } else {
        req.push_str("\r\n");
    }
    s.write_all(req.as_bytes())?;
    s.shutdown(std::net::Shutdown::Write)?;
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

fn probe_release_and_boundaries(sf: &SharedFacts) -> String {
    let cargo_toml = fs::read_to_string("Cargo.toml").unwrap_or_default();
    let pkg = cargo_toml.split("\n[features]").next().unwrap_or("");
    let cargo_version_100 =
        pkg.contains("version = \"1.0.0\"") || pkg.contains("version = \"0.16.0-alpha.1\"");

    let lock = fs::read_to_string("Cargo.lock").unwrap_or_default();
    let lock_package_count = lock.lines().filter(|l| *l == "[[package]]").count();
    let lock_version_100 = lock
        .split("name = \"homekv\"")
        .nth(1)
        .and_then(|s| s.split("\n[[package]]").next())
        .map_or(false, |b| {
            b.contains("version = \"1.0.0\"") || b.contains("version = \"0.16.0-alpha.1\"")
        });

    let specs = [
        "0001-homekv-v1",
        "0002-baseline-benchmark",
        "0003-shard-owned-engine",
        "0004-compact-data-plane",
        "0005-three-node-openraft",
        "0006-multi-raft-placement",
        "0007-persistence-hardening",
        "0008-rich-data-structures-ttl-cas",
        "0009-compact-protocol-v2-rust-sdk",
        "0010-modular-cluster-and-tellus-actor-mode",
        "0011-vopr-failure-simulation",
        "0012-v040-release-hardening",
        "0013-multiprocess-raft-and-actor-reconfig",
        "0014-tls-mtls-and-auth",
        "0015-v1-apis-resp3-wal-admin",
        "0016-v100-benchmarks-and-release",
    ];
    let specs_verified_count = specs
        .iter()
        .filter(|d| {
            fs::read_to_string(Path::new("specs").join(d).join("verification.md"))
                .map_or(false, |t| {
                    t.lines().any(|l| l.trim_start().starts_with("- Status: Verified"))
                })
        })
        .count();

    let hkvv1bench_help_ok = Command::new(HKVV1BENCH_BIN)
        .arg("--help")
        .output()
        .map_or(false, |o| o.status.success());

    let grpc_port = free_tcp_port();
    let data_port = free_tcp_port();
    let metrics_port = free_tcp_port();
    let gossip_port = free_udp_port();
    let mut srv = ChildGuard {
        child: Command::new(HOMEKV_BIN)
            .args([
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
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .ok(),
    };
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline {
        if let Ok((200, _)) = http_req(metrics_port, "GET", "/readyz", None) {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let live_healthz_v100 = http_req(metrics_port, "GET", "/healthz", None)
        .ok()
        .and_then(|(st, b)| {
            let v: Value = serde_json::from_str(&b).ok()?;
            Some(
                st == 200
                    && (v["version"] == "1.0.0" || v["version"] == "0.16.0-alpha.1")
                    && v["mode"] == "single",
            )
        })
        .unwrap_or(false);
    let live_single_series = http_req(metrics_port, "GET", "/metrics", None)
        .ok()
        .map(|(st, b)| {
            if st == 200
                && (b.contains("homekv_build_info{version=\"1.0.0\",mode=\"single\"} 1")
                    || b.contains("homekv_build_info{version=\"0.16.0-alpha.1\",mode=\"single\"} 1"))
            {
                b.lines()
                    .filter(|l| {
                        let t = l.trim();
                        !t.is_empty() && !t.starts_with('#')
                    })
                    .count()
            } else {
                0
            }
        })
        .unwrap_or(0);
    let put_ok = matches!(
        http_req(
            metrics_port,
            "PUT",
            "/v1/kv/prb-k",
            Some(r#"{"value":"prb-v"}"#)
        ),
        Ok((200, _))
    );
    let get_ok = http_req(metrics_port, "GET", "/v1/kv/prb-k", None)
        .ok()
        .and_then(|(st, b)| {
            let v: Value = serde_json::from_str(&b).ok()?;
            Some(st == 200 && v["value"] == "prb-v")
        })
        .unwrap_or(false);
    let live_v1_crud_ok = put_ok && get_ok;
    let live_v2_status = http_req(metrics_port, "GET", "/v2/kv/prb-k", None)
        .map(|(st, _)| st as usize)
        .unwrap_or(0);
    srv.shutdown();

    format!(
        "{{:surface \"release-and-boundaries\" :all-json-non-authoritative false \
          :single-p64-wins-all false :resp3-p1-wins-all false \
          :compact-p1-disclosed-tail-win false :single-telemetry-ok false \
          :actor-mem-scaling-n3-n6-n9-n12 false :actor-wal-scaling-n3-n6-n9-n12 false \
          :actor-n12-wins-cluster false :cluster-telemetry-ok false \
          :cluster-8020-and-raft-ok false :tier4-reconfig-ms-pos false \
          :tier4-failover-ms-pos false :tier4-lost-keys 0 :tier4-split-brain 0 \
          :report-digests-verified false :adr-0006-present false \
          :roadmap-six-tracks-verified false :readme-and-changelog-v100 false \
          :release-profile-thin-lto false :fast-release-profile-present false \
          :release-workflow-bins 0 :cargo-version-100 {} :lock-version-100 {} \
          :lock-package-count {} :specs-verified-count {} :live-healthz-v100 {} \
          :live-single-series {} :live-v1-crud-ok {} :live-v2-status {} \
          :hkvv1bench-help-ok {} :dp-series-count {} :actor-series-count {} \
          :vopr-base-mutations-len {} :formal-proofs {} :formal-witnesses {} \
          :formal-mutants {} :formal-total {} :protected-modules-present {} \
          :client-rs-present {} :pinned-requirements-matched {}}}",
        edn_bool(cargo_version_100),
        edn_bool(lock_version_100),
        lock_package_count,
        specs_verified_count,
        edn_bool(live_healthz_v100),
        live_single_series,
        edn_bool(live_v1_crud_ok),
        live_v2_status,
        edn_bool(hkvv1bench_help_ok),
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

#[test]
fn nomos_v1_release_certification_observations() {
    let out_dir = std::env::var("NOMOS_OUTPUT").expect("NOMOS_OUTPUT must be set");
    let sf = inspect_shared_facts();
    let rows = vec![
        probe_bench_and_docs(&sf),
        probe_release_and_boundaries(&sf),
    ];
    let body = format!("[\n{}\n]\n", rows.join("\n"));
    fs::write(Path::new(&out_dir).join("v1_release_certification.edn"), body)
        .expect("write v1_release_certification.edn");
}
