use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use serde_json::Value;

const HOMEKV_BIN: &str = env!("CARGO_BIN_EXE_homekv");
const HKVV1BENCH_BIN: &str = env!("CARGO_BIN_EXE_hkvv1bench");

/// Pure-Rust FIPS 180-4 SHA-1 for computing Git blob digests without `.git`.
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

/// Pure-Rust FIPS 180-4 SHA-256 for verifying artifact digests without extra crates.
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

fn git_blob_sha1(path: &Path) -> String {
    let bytes = fs::read(path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
    let header = format!("blob {}\0", bytes.len());
    let mut payload = Vec::with_capacity(header.len() + bytes.len());
    payload.extend_from_slice(header.as_bytes());
    payload.extend_from_slice(&bytes);
    sha1_hex(&payload)
}

fn read_json(path: &Path) -> Value {
    let text = fs::read_to_string(path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
    serde_json::from_str(&text).unwrap_or_else(|e| panic!("parse {}: {e}", path.display()))
}

fn find_row<'a>(bundle: &'a Value, cell_id: &str, system: &str) -> &'a Value {
    bundle["results"]
        .as_array()
        .expect("results array")
        .iter()
        .find(|r| r["cell_id"] == cell_id && r["system"] == system)
        .unwrap_or_else(|| panic!("missing row ({cell_id}, {system})"))
}

fn assert_row_telemetry(row: &Value, label: &str) {
    assert_eq!(row["errors"].as_u64(), Some(0), "{label} errors");
    assert_eq!(
        row["split_brain_count"].as_u64(),
        Some(0),
        "{label} split_brain_count"
    );
    let ops = row["ops_per_sec"].as_f64().expect("ops_per_sec");
    assert!(ops > 0.0, "{label} ops_per_sec must be > 0");

    let lat = &row["latency_us"];
    let p50 = lat["p50_us"].as_f64().expect("p50_us");
    let p95 = lat["p95_us"].as_f64().expect("p95_us");
    let p99 = lat["p99_us"].as_f64().expect("p99_us");
    let p999 = lat["p999_us"].as_f64().expect("p999_us");
    assert!(
        p50 > 0.0 && p50 <= p95 && p95 <= p99 && p99 <= p999,
        "{label} invalid latency ordering: p50={p50} p95={p95} p99={p99} p999={p999}"
    );

    let mem = &row["memory"];
    assert!(
        mem["post_preload_rss_bytes"].as_u64().unwrap_or(0) > 0,
        "{label} post_preload_rss_bytes must be > 0"
    );
    assert!(
        mem["rss_bytes_per_key"].as_f64().unwrap_or(0.0) > 0.0,
        "{label} rss_bytes_per_key must be > 0"
    );

    let cpu = row["cpu"]["cpu_utilization_pct"].as_f64().expect("cpu_pct");
    assert!(cpu > 0.0, "{label} cpu_utilization_pct must be > 0");

    assert!(row["semantics"].is_object(), "{label} semantics missing");
    assert!(
        row["command_line"].as_str().map_or(false, |s| !s.is_empty()),
        "{label} command_line missing"
    );
}

#[test]
fn v100_manifest_specs_pinned_blobs_and_docs() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));

    // Cargo.toml version (1.0.0 or staged 0.16.0-alpha.1), release thin-LTO/cgu=1, and fast-release profile.
    let expected_ver = env!("CARGO_PKG_VERSION");
    assert!(
        matches!(expected_ver, "1.0.0" | "0.16.0-alpha.1"),
        "unexpected package version: {expected_ver}"
    );
    let cargo_toml = fs::read_to_string(root.join("Cargo.toml")).unwrap();
    let pkg = cargo_toml.split("\n[features]").next().unwrap();
    assert!(
        pkg.contains(&format!("version = \"{expected_ver}\"")),
        "Cargo.toml must match {expected_ver}"
    );
    let rel = cargo_toml
        .split("[profile.release]")
        .nth(1)
        .and_then(|s| s.split("\n[").next())
        .expect("[profile.release]");
    assert!(rel.contains("lto = \"thin\""));
    assert!(rel.contains("codegen-units = 1"));
    assert!(cargo_toml.contains("[profile.fast-release]"));

    // Cargo.lock root homekv version matches Cargo.toml and zero newly added packages (330 exact).
    let lock = fs::read_to_string(root.join("Cargo.lock")).unwrap();
    let lock_pkgs = lock.lines().filter(|l| *l == "[[package]]").count();
    assert_eq!(lock_pkgs, 330, "Cargo.lock package count must remain 330");
    let homekv_block = lock
        .split("name = \"homekv\"")
        .nth(1)
        .and_then(|s| s.split("\n[[package]]").next())
        .expect("homekv block in Cargo.lock");
    assert!(
        homekv_block.contains(&format!("version = \"{expected_ver}\"")),
        "Cargo.lock root homekv must be {expected_ver}"
    );

    // All 16 specs 0001-0016 verification.md show Status: Verified.
    let spec_dirs = [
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
    for dir in spec_dirs {
        let p = root.join("specs").join(dir).join("verification.md");
        let text = fs::read_to_string(&p)
            .unwrap_or_else(|e| panic!("missing {}: {e}", p.display()));
        assert!(
            text.lines().any(|l| l.trim_start().starts_with("- Status: Verified")),
            "{} must show Status: Verified",
            p.display()
        );
    }

    // All 4 pinned requirements.md Git blob SHA-1s match obligations.edn (pure-Rust, no .git).
    let obligations = fs::read_to_string(root.join("symbolics/formal/obligations.edn")).unwrap();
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
    for (rel_path, expected_sha1) in pinned {
        assert!(
            obligations.contains(expected_sha1),
            "obligations.edn missing pinned digest {expected_sha1} for {rel_path}"
        );
        assert_eq!(
            git_blob_sha1(&root.join(rel_path)),
            expected_sha1,
            "pinned requirements blob changed: {rel_path}"
        );
    }
    let req0001_sha256 = sha256_hex(&fs::read(root.join("specs/0001-homekv-v1/requirements.md")).unwrap());
    assert_eq!(
        req0001_sha256,
        "a94b090db0be61ea784e7178869d4b2a12c0f3c1c666a30826cad0e026de7e11"
    );

    // Docs, roadmap, README, CHANGELOG, and 5-binary release workflow checks.
    let report = fs::read_to_string(root.join("docs/v1-benchmark-report.md")).unwrap();
    assert!(report.contains("authoritative_performance_result: false"));
    assert!(report.contains("p95") && report.contains("p99.9") && report.contains("CPU%"));
    assert!(report.contains("wal_no_fsync"));
    assert!(report.contains("compact-p1-get"));

    // Verify every raw JSON digest under benchmarks/results/ appears in docs/v1-benchmark-report.md.
    let mut json_count = 0usize;
    for entry in fs::read_dir(root.join("benchmarks/results")).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().and_then(|e| e.to_str()) == Some("json") {
            let digest = sha256_hex(&fs::read(&path).unwrap());
            assert!(
                report.contains(&digest),
                "docs/v1-benchmark-report.md missing SHA-256 {digest} for {}",
                path.display()
            );
            json_count += 1;
        }
    }
    assert!(json_count >= 8, "expected raw benchmark result JSON files");

    let adr = fs::read_to_string(root.join("docs/adr/0006-v1-hot-path-and-rust-evaluation.md")).unwrap();
    assert!(adr.contains("Zig") && adr.contains("io_uring") && adr.contains("BatchLeaseRenew"));

    let roadmap = fs::read_to_string(root.join("docs/roadmap.md")).unwrap();
    assert!(roadmap.contains("All six `v1.0.0` engineering tracks are completed and verified"));
    assert_eq!(
        roadmap.matches("— `Verified`").count(),
        6,
        "roadmap must mark all 6 v1.0.0 tracks Verified"
    );

    let readme = fs::read_to_string(root.join("README.md")).unwrap();
    assert!(
        readme.contains("v1.0.0")
            || readme.contains("1.0.0")
            || readme.contains("0.16.0-alpha.1")
    );
    assert!(readme.contains("docs/v1-benchmark-report.md"));
    assert!(readme.contains("/v1/"));
    assert!(readme.contains("homekv.v1"));
    assert!(readme.contains("fast-release"));

    let changelog = fs::read_to_string(root.join("CHANGELOG.md")).unwrap();
    assert!(changelog.contains("## [1.0.0]") || changelog.contains("## [0.16.0-alpha.1]"));
    assert!(changelog.contains("Spec 0016"));

    let release_yml = fs::read_to_string(root.join(".github/workflows/release.yml")).unwrap();
    for bin in ["homekv", "hkvctl", "hkvwal", "hkvsim", "hkvv1bench"] {
        assert!(
            release_yml.contains(&format!("--bin {bin}")),
            ".github/workflows/release.yml missing --bin {bin}"
        );
    }
}

#[test]
fn v100_benchmark_results_certify_victories_and_honesty() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let res_dir = root.join("benchmarks/results");

    // Every raw JSON artifact honestly reports authoritative_performance_result == false.
    for entry in fs::read_dir(&res_dir).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().and_then(|e| e.to_str()) == Some("json") {
            let bundle = read_json(&path);
            assert_eq!(
                bundle["authoritative_performance_result"].as_bool(),
                Some(false),
                "{} must honestly report authoritative_performance_result == false",
                path.display()
            );
            let reasons = bundle["host"]["non_authoritative_reasons"]
                .as_array()
                .expect("non_authoritative_reasons");
            assert!(
                !reasons.is_empty(),
                "{} must record non_authoritative_reasons",
                path.display()
            );
        }
    }

    // Single-Node final comparative assertions.
    let sn = read_json(&res_dir.join("v1-single-node-headline-final.json"));
    for row in sn["results"].as_array().unwrap() {
        assert_row_telemetry(row, row["cell_id"].as_str().unwrap_or("sn"));
    }
    let max_comp = |hkv_cell: &str, redis_cell: &str, mem_cell: &str| -> f64 {
        let r = find_row(&sn, redis_cell, "redis-7.0.15")["ops_per_sec"].as_f64().unwrap();
        let v1 = find_row(&sn, redis_cell, "valkey-7.2.14-1t")["ops_per_sec"].as_f64().unwrap();
        let v4 = find_row(&sn, redis_cell, "valkey-7.2.14-4t")["ops_per_sec"].as_f64().unwrap();
        let m = find_row(&sn, mem_cell, "memcached-1.6.24")["ops_per_sec"].as_f64().unwrap();
        let _ = hkv_cell;
        r.max(v1).max(v4).max(m)
    };
    for (hkv_cell, hkv_sys, redis_cell, mem_cell) in [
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
        (
            "resp3-p1-get",
            "homekv-resp3",
            "resp3-p1-get",
            "memcached_ascii-p1-get-16x64-uniform",
        ),
    ] {
        let hkv_ops = find_row(&sn, hkv_cell, hkv_sys)["ops_per_sec"].as_f64().unwrap();
        let best_comp = max_comp(hkv_cell, redis_cell, mem_cell);
        assert!(
            hkv_ops > best_comp,
            "single-node {hkv_cell} ({hkv_ops}) must beat max competitor ({best_comp})"
        );
    }
    // Honest disclosure check for compact-p1-get (beats Valkey 1T/4T & Memcached, lower p99/p99.9 than Redis).
    let cp1 = find_row(&sn, "compact-p1-get", "homekv-compact");
    let rp1_redis = find_row(&sn, "resp3-p1-get", "redis-7.0.15");
    assert!(
        cp1["ops_per_sec"].as_f64().unwrap()
            > find_row(&sn, "resp3-p1-get", "valkey-7.2.14-1t")["ops_per_sec"].as_f64().unwrap()
    );
    assert!(
        cp1["ops_per_sec"].as_f64().unwrap()
            > find_row(&sn, "memcached_ascii-p1-get-16x64-uniform", "memcached-1.6.24")["ops_per_sec"]
                .as_f64()
                .unwrap()
    );
    assert!(cp1["latency_us"]["p99_us"].as_f64().unwrap() < rp1_redis["latency_us"]["p99_us"].as_f64().unwrap());
    assert!(cp1["latency_us"]["p999_us"].as_f64().unwrap() < rp1_redis["latency_us"]["p999_us"].as_f64().unwrap());

    // Large-Scale Cluster 100% GET (N=3,6,9,12, RF=3) vs Redis/Valkey Cluster N=12.
    let amem = read_json(&res_dir.join("v1-cluster-actor-mem-get-final.json"));
    let awal = read_json(&res_dir.join("v1-cluster-actor-wal-get-final.json"));
    let comp_get = read_json(&res_dir.join("v1-cluster-comp-get.json"));
    for bundle in [&amem, &awal, &comp_get] {
        for row in bundle["results"].as_array().unwrap() {
            assert_row_telemetry(row, row["cell_id"].as_str().unwrap_or("cluster"));
        }
    }
    let redis_n12 = find_row(&comp_get, "redis-cluster-n12", "redis-cluster")["ops_per_sec"]
        .as_f64()
        .unwrap();
    let valkey_n12 = find_row(&comp_get, "valkey-cluster-n12", "valkey-cluster")["ops_per_sec"]
        .as_f64()
        .unwrap();
    let max_cc = redis_n12.max(valkey_n12);

    for (bundle, prefix, sys) in [
        (&amem, "actor-mem", "homekv-actor-mem"),
        (&awal, "actor-wal", "homekv-actor-wal"),
    ] {
        let n3 = find_row(bundle, &format!("{prefix}-n3-rf3"), sys)["ops_per_sec"].as_f64().unwrap();
        let n6 = find_row(bundle, &format!("{prefix}-n6-rf3"), sys)["ops_per_sec"].as_f64().unwrap();
        let n9 = find_row(bundle, &format!("{prefix}-n9-rf3"), sys)["ops_per_sec"].as_f64().unwrap();
        let n12 = find_row(bundle, &format!("{prefix}-n12-rf3"), sys)["ops_per_sec"].as_f64().unwrap();
        assert!(
            n3 < n6 && n6 < n9 && n9 < n12,
            "{prefix} must scale strictly N=3<6<9<12: {n3}, {n6}, {n9}, {n12}"
        );
        assert!(
            n12 > max_cc,
            "{prefix}-n12-rf3 ({n12}) must beat max cluster competitor ({max_cc})"
        );
    }
    assert_eq!(
        find_row(&awal, "actor-wal-n12-rf3", "homekv-actor-wal")["semantics"]["durability_mode"],
        "wal_no_fsync"
    );

    // Disclosed Cluster 80/20 R/W runs (linearizable quorum / Raft fsync WAL).
    let a8020 = read_json(&res_dir.join("v1-cluster-actor-8020.json"));
    let a8020_n3 = find_row(&a8020, "actor-mem-n3-rf3", "homekv-actor-mem");
    let a8020_n12 = find_row(&a8020, "actor-mem-n12-rf3", "homekv-actor-mem");
    assert_row_telemetry(a8020_n3, "actor-8020-n3");
    assert_row_telemetry(a8020_n12, "actor-8020-n12");
    assert!(a8020_n12["ops_per_sec"].as_f64().unwrap() > a8020_n3["ops_per_sec"].as_f64().unwrap());

    let raft = read_json(&res_dir.join("v1-cluster-raft-8020-final.json"));
    assert_row_telemetry(find_row(&raft, "raft-tcp-n3-rf3", "homekv-raft-tcp"), "raft-tcp-n3");

    // Tier-4 live reconfig & primary SIGKILL failover.
    let t4 = read_json(&res_dir.join("v1-tier4-failover.json"));
    let events = t4["events"].as_array().expect("tier4 events");
    for ev_name in ["live_reconfig_n3_to_n5", "primary_sigkill_failover"] {
        let ev = events
            .iter()
            .find(|e| e["event"] == ev_name)
            .unwrap_or_else(|| panic!("missing tier4 event {ev_name}"));
        assert!(ev["duration_ms"].as_f64().unwrap_or(0.0) > 0.0, "{ev_name} duration_ms");
        assert!(ev["probe_ok"].as_u64().unwrap_or(0) >= 1, "{ev_name} probe_ok");
        assert_eq!(ev["probe_errors"].as_u64(), Some(0), "{ev_name} probe_errors");
        assert_eq!(ev["lost_keys"].as_u64(), Some(0), "{ev_name} lost_keys");
        assert_eq!(ev["split_brain_count"].as_u64(), Some(0), "{ev_name} split_brain_count");
    }
}

struct ChildGuard {
    child: Option<Child>,
}

impl ChildGuard {
    fn new(child: Child) -> Self {
        Self { child: Some(child) }
    }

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

#[test]
fn v100_live_single_node_and_hkvv1bench_smoke() {
    let help = Command::new(HKVV1BENCH_BIN).arg("--help").output().unwrap();
    assert!(help.status.success(), "hkvv1bench --help failed");

    let grpc_port = free_tcp_port();
    let data_port = free_tcp_port();
    let metrics_port = free_tcp_port();
    let gossip_port = free_udp_port();
    let mut srv = ChildGuard::new(
        Command::new(HOMEKV_BIN)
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
            .expect("spawn homekv"),
    );

    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Ok((200, _)) = http_req(metrics_port, "GET", "/readyz", None) {
            break;
        }
        assert!(Instant::now() < deadline, "homekv single not ready");
        std::thread::sleep(Duration::from_millis(50));
    }

    let expected_ver = env!("CARGO_PKG_VERSION");
    assert!(matches!(expected_ver, "1.0.0" | "0.16.0-alpha.1"));
    let (st, body) = http_req(metrics_port, "GET", "/healthz", None).unwrap();
    assert_eq!(st, 200);
    let health: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(health["version"], expected_ver);
    assert_eq!(health["mode"], "single");

    let (st, metrics) = http_req(metrics_port, "GET", "/metrics", None).unwrap();
    assert_eq!(st, 200);
    let series = metrics
        .lines()
        .filter(|l| {
            let t = l.trim();
            !t.is_empty() && !t.starts_with('#')
        })
        .count();
    assert_eq!(series, 33, "single-node /metrics must expose exactly 33 series");
    assert!(metrics.contains(&format!(
        "homekv_build_info{{version=\"{expected_ver}\",mode=\"single\"}} 1"
    )));

    // Pure /v1/* HTTP-JSON works; /v2/* returns 404.
    let (st, _) = http_req(
        metrics_port,
        "PUT",
        "/v1/kv/cert-key",
        Some(r#"{"value":"cert-val"}"#),
    )
    .unwrap();
    assert_eq!(st, 200);
    let (st, got) = http_req(metrics_port, "GET", "/v1/kv/cert-key", None).unwrap();
    assert_eq!(st, 200);
    let got_json: Value = serde_json::from_str(&got).unwrap();
    assert_eq!(got_json["value"], "cert-val");
    assert_eq!(http_req(metrics_port, "GET", "/v2", None).unwrap().0, 404);
    assert_eq!(
        http_req(metrics_port, "GET", "/v2/kv/cert-key", None).unwrap().0,
        404
    );

    srv.shutdown();
}
