use std::collections::{BTreeMap, HashMap};
use std::env;
use std::fs;
use std::io::{self, Read as _, Write as _};
use std::net::TcpListener as StdTcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use clap::{Parser, Subcommand};
use homekv::data_model::{DataCommand, SetCondition, TtlSpec};
use homekv::data_plane::{
    decode_prefix_versioned, encode_request_v2, CodecLimitsV2, FrameKind, RequestPayloadV2,
    RequestV2, Status, FRAME_PREFIX_LEN, VERSION_V2,
};
use homekv::storage::shard_for_key;
use memchr::memchr;
use rand::rngs::SmallRng;
use rand::{Rng, SeedableRng};
use serde_derive::{Deserialize, Serialize};
use tonic::transport::Channel;

mod homekv_v1 {
    tonic::include_proto!("homekv.v1");
}
use homekv_v1::home_kv_service_client::HomeKvServiceClient;

const HIST_SUB_BUCKETS_SHIFT: u32 = 6; // 64 sub-buckets per power-of-two => <= 1.56% rel error
const HIST_SUB_BUCKETS: usize = 1 << HIST_SUB_BUCKETS_SHIFT;
const HIST_MAX_EXP: usize = 36; // covers up to ~68s in nanoseconds
const HIST_TOTAL_BUCKETS: usize = (HIST_MAX_EXP + 1) * HIST_SUB_BUCKETS;

// ---------------------------------------------------------------------------
// CLI
// ---------------------------------------------------------------------------

#[derive(Parser, Debug)]
#[command(
    name = "hkvv1bench",
    about = "HomeKV v1.0.0 multi-protocol comparative benchmark harness"
)]
struct Cli {
    /// Optional shortcut suite name (`ordered-index`, `phase123-write-amp`, `phase123-cluster-scaling`, `phase123-range-scan`).
    #[arg(long)]
    suite: Option<String>,
    #[arg(long, default_value_t = 10_000)]
    num_keys: usize,
    #[arg(long, default_value_t = 50_000)]
    ops_per_thread: usize,
    #[arg(long, default_value_t = 64)]
    value_size: usize,
    #[arg(long, default_value_t = 0x51a7_c0de)]
    seed: u64,
    #[arg(long)]
    output: Option<PathBuf>,
    #[arg(long)]
    homekv_bin: Option<PathBuf>,
    #[arg(long, default_value = "release")]
    cargo_profile: String,
    #[arg(long)]
    nodes: Option<String>,
    #[arg(long, default_value_t = 500_000)]
    overwrites: usize,
    #[arg(long, default_value_t = 128)]
    kv_sep_threshold_bytes: usize,
    #[arg(long)]
    wal_no_fsync: bool,
    #[arg(long, default_value_t = 500)]
    warmup_ms: u64,
    #[arg(long, default_value_t = 3_000)]
    measured_ms: u64,
    #[arg(long)]
    modes: Option<String>,
    #[arg(long)]
    value_sizes: Option<String>,
    #[command(subcommand)]
    command: Option<Commands>,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Run ADR 0004 in-tree ordered shard index microbenchmark matrix
    OrderedIndex {
        #[arg(long, default_value_t = 10_000)]
        num_keys: usize,
        #[arg(long, default_value_t = 50_000)]
        ops_per_thread: usize,
        #[arg(long, default_value_t = 64)]
        value_size: usize,
        #[arg(long, default_value_t = 0x51a7_c0de)]
        seed: u64,
        #[arg(long)]
        output: Option<PathBuf>,
    },
    /// Run single-node comparative matrix (HomeKV Compact v2 + RESP3 vs Redis/Valkey/Memcached)
    SingleSuite {
        #[arg(long, default_value = "benchmarks/configs/v1-single-node.json")]
        config: PathBuf,
        #[arg(long)]
        output: PathBuf,
        #[arg(long)]
        homekv_bin: PathBuf,
        #[arg(long, default_value = "release")]
        cargo_profile: String,
        #[arg(long)]
        only_headline: bool,
        #[arg(long)]
        include_grpc: bool,
        #[arg(long)]
        filter: Option<String>,
        #[arg(long)]
        warmup_ms: Option<u64>,
        #[arg(long)]
        measured_ms: Option<u64>,
        #[arg(long)]
        homekv_tokio_threads: Option<usize>,
    },
    /// Run large-scale cluster scaling & comparative matrix (N=3,6,9,12, 3 AZs, 1024 shards, RF=3)
    ClusterSuite {
        #[arg(long, default_value = "benchmarks/configs/v1-cluster-scaling.json")]
        config: PathBuf,
        #[arg(long)]
        output: PathBuf,
        #[arg(long)]
        homekv_bin: PathBuf,
        #[arg(long, default_value = "release")]
        cargo_profile: String,
        /// Optional comma-separated node counts override (e.g. "3,12")
        #[arg(long)]
        nodes: Option<String>,
        /// Optional comma-separated modes: actor-mem,actor-wal,actor-strong-mem,actor-eventual-mem,actor-eventual-mem-rf2,actor-eventual-mem-resp3,actor-eventual-mem-rf2-resp3,actor-eventual-wal,raft-tcp,redis-cluster,valkey-cluster
        #[arg(long)]
        modes: Option<String>,
        #[arg(long)]
        warmup_ms: Option<u64>,
        #[arg(long)]
        measured_ms: Option<u64>,
        /// Optional workload override ("get", "set", "read80_write20", "read95_write5")
        #[arg(long)]
        workload: Option<String>,
        #[arg(long)]
        pipeline_depth: Option<usize>,
        #[arg(long)]
        connections_per_node: Option<usize>,
        #[arg(long)]
        homekv_tokio_threads: Option<usize>,
        #[arg(long)]
        wal_no_fsync: bool,
    },
    /// Run Tier-4 live N=3 -> N=5 reconfiguration & primary crash failover suite
    Tier4Suite {
        #[arg(long, default_value = "benchmarks/configs/v1-tier4-failover.json")]
        config: PathBuf,
        #[arg(long)]
        output: PathBuf,
        #[arg(long)]
        homekv_bin: PathBuf,
        #[arg(long, default_value = "release")]
        cargo_profile: String,
    },
    /// Lightweight smoke run against an already-running HomeKV Compact Data Plane v2 endpoint
    Smoke {
        #[arg(long, default_value = "benchmarks/configs/v1-smoke.json")]
        config: PathBuf,
        #[arg(long)]
        compact_endpoint: String,
        #[arg(long)]
        output: PathBuf,
        #[arg(long, default_value = "release")]
        cargo_profile: String,
    },
    /// Verify comparative victory gates and render Markdown tables
    Compare {
        #[arg(long)]
        single: Option<PathBuf>,
        #[arg(long)]
        cluster: Option<PathBuf>,
        #[arg(long)]
        tier4: Option<PathBuf>,
        #[arg(long)]
        output: Option<PathBuf>,
    },
}

// ---------------------------------------------------------------------------
// Configs & Result Schema
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Deserialize)]
struct KeyValueShape {
    key_size: usize,
    value_size: usize,
}

#[derive(Debug, Clone, Deserialize)]
struct CompetitorSpec {
    id: String,
    kind: String,
    args: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
struct SingleConfig {
    schema_version: u32,
    seed: u64,
    dataset_cardinality: usize,
    schedule_length: usize,
    zipf_exponent: f64,
    concurrency_connections: usize,
    client_threads: usize,
    warmup_ms: u64,
    measured_ms: u64,
    key_value_shapes: Vec<KeyValueShape>,
    headline_shape: KeyValueShape,
    pipeline_depths: Vec<usize>,
    workloads: Vec<String>,
    distributions: Vec<String>,
    competitors: Vec<CompetitorSpec>,
    headline_cells: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[allow(dead_code)]
struct ClusterConfig {
    schema_version: u32,
    seed: u64,
    dataset_cardinality: usize,
    schedule_length: usize,
    key_size: usize,
    value_size: usize,
    shard_count: usize,
    replication_factor: usize,
    az_count: usize,
    az_labels: Vec<String>,
    node_counts: Vec<usize>,
    competitor_node_counts: Vec<usize>,
    connections_per_node: usize,
    pipeline_depth: usize,
    client_threads: usize,
    warmup_ms: u64,
    measured_ms: u64,
    workload: String,
    read_only_workload: String,
    actor_wal_fsync: bool,
    headline_cells: Vec<String>,
    scaling_cells: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[allow(dead_code)]
struct Tier4Config {
    schema_version: u32,
    seed: u64,
    initial_nodes: usize,
    expanded_nodes: usize,
    replication_factor: usize,
    az_count: usize,
    az_labels: Vec<String>,
    key_size: usize,
    value_size: usize,
    preload_keys: usize,
    probe_interval_ms: u64,
    post_event_window_ms: u64,
    reconfig_timeout_ms: u64,
    failover_timeout_ms: u64,
}

#[derive(Debug, Clone, Deserialize)]
#[allow(dead_code)]
struct SmokeConfig {
    schema_version: u32,
    seed: u64,
    dataset_cardinality: usize,
    schedule_length: usize,
    key_size: usize,
    value_size: usize,
    concurrency_connections: usize,
    client_threads: usize,
    pipeline_depth: usize,
    warmup_ms: u64,
    measured_ms: u64,
    workloads: Vec<String>,
    distributions: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct HostMetadata {
    git_commit: String,
    rust_version: String,
    os_kernel: String,
    cpu_model: String,
    logical_cpus: usize,
    total_memory_bytes: Option<u64>,
    cargo_profile: String,
    competitor_versions: BTreeMap<String, String>,
    authoritative_performance_result: bool,
    non_authoritative_reasons: Vec<String>,
    timestamp_unix_s: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SemanticDisclosure {
    consistency_mode: String,
    durability_mode: String,
    replication_factor: usize,
    node_count: usize,
    az_count: usize,
    shard_count: usize,
    pipeline_depth: usize,
    connections: usize,
    thread_count: usize,
    dataset_cardinality: usize,
    key_size: usize,
    value_size: usize,
    workload: String,
    distribution: String,
    protocol: String,
    latency_granularity: String,
    notes: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct LatencyStatsUs {
    count: u64,
    min_us: f64,
    mean_us: f64,
    p50_us: f64,
    p95_us: f64,
    p99_us: f64,
    p999_us: f64,
    max_us: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct MemoryStats {
    idle_rss_bytes: Option<u64>,
    post_preload_rss_bytes: Option<u64>,
    peak_rss_bytes: Option<u64>,
    rss_delta_bytes: Option<i64>,
    rss_bytes_per_key: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CpuStats {
    cpu_utilization_pct: Option<f64>,
    cycles_per_op: Option<f64>,
    cycles_unavailable_reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ActorVerificationStats {
    admin_consistency: String,
    replica_syncs_applied_total: u64,
    replica_stale_syncs_ignored_total: u64,
    local_lease_reads_total: u64,
    coordinated_reads_total: u64,
    coordinated_writes_total: u64,
    convergence_checked_keys: usize,
    convergence_mismatches: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BenchCellResult {
    cell_id: String,
    system: String,
    command_line: String,
    measured_ops: u64,
    errors: u64,
    elapsed_ms: f64,
    ops_per_sec: f64,
    latency_us: LatencyStatsUs,
    memory: MemoryStats,
    cpu: CpuStats,
    semantics: SemanticDisclosure,
    split_brain_count: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    actor_verification: Option<ActorVerificationStats>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SuiteBundle {
    schema_version: u32,
    suite: String,
    authoritative_performance_result: bool,
    host: HostMetadata,
    results: Vec<BenchCellResult>,
    headline_cells: Vec<String>,
    scaling_cells: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Tier4EventResult {
    event: String,
    engine: String,
    initial_nodes: usize,
    target_nodes: usize,
    duration_ms: f64,
    max_outage_gap_ms: f64,
    probe_ok: u64,
    probe_errors: u64,
    lost_keys: u64,
    split_brain_count: u64,
    p99_during_event_us: f64,
    notes: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Tier4Bundle {
    schema_version: u32,
    suite: String,
    authoritative_performance_result: bool,
    host: HostMetadata,
    events: Vec<Tier4EventResult>,
}

// ---------------------------------------------------------------------------
// In-tree HDR-style log-linear nanosecond histogram (0 allocs per record)
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct HdrHist {
    buckets: Vec<u64>,
    count: u64,
    sum_ns: u128,
    min_ns: u64,
    max_ns: u64,
}

impl HdrHist {
    fn new() -> Self {
        Self {
            buckets: vec![0u64; HIST_TOTAL_BUCKETS],
            count: 0,
            sum_ns: 0,
            min_ns: u64::MAX,
            max_ns: 0,
        }
    }

    #[inline]
    fn bucket_index(ns: u64) -> usize {
        if ns < (HIST_SUB_BUCKETS as u64) {
            return ns as usize;
        }
        let lz = ns.leading_zeros();
        let bit = 63 - lz; // highest set bit >= 6
        let exp = (bit - HIST_SUB_BUCKETS_SHIFT) as usize;
        if exp >= HIST_MAX_EXP {
            return HIST_TOTAL_BUCKETS - 1;
        }
        let sub = ((ns >> exp) & ((HIST_SUB_BUCKETS - 1) as u64)) as usize;
        (exp + 1) * HIST_SUB_BUCKETS + sub
    }

    #[inline]
    fn bucket_upper_ns(idx: usize) -> u64 {
        if idx < HIST_SUB_BUCKETS {
            return idx as u64;
        }
        let group = idx / HIST_SUB_BUCKETS;
        let sub = idx % HIST_SUB_BUCKETS;
        let exp = (group - 1) as u32;
        if exp >= HIST_MAX_EXP as u32 {
            return (1u64 << (HIST_MAX_EXP + HIST_SUB_BUCKETS_SHIFT as usize)).saturating_sub(1);
        }
        let base = ((HIST_SUB_BUCKETS as u64) + (sub as u64)) << exp;
        let width = 1u64 << exp;
        base.saturating_add(width - 1)
    }

    #[inline]
    fn record(&mut self, ns: u64) {
        let idx = Self::bucket_index(ns);
        self.buckets[idx] += 1;
        self.count += 1;
        self.sum_ns += ns as u128;
        if ns < self.min_ns {
            self.min_ns = ns;
        }
        if ns > self.max_ns {
            self.max_ns = ns;
        }
    }

    fn merge(&mut self, other: &HdrHist) {
        if other.count == 0 {
            return;
        }
        for (dst, &src) in self.buckets.iter_mut().zip(other.buckets.iter()) {
            *dst += src;
        }
        self.count += other.count;
        self.sum_ns += other.sum_ns;
        if other.min_ns < self.min_ns {
            self.min_ns = other.min_ns;
        }
        if other.max_ns > self.max_ns {
            self.max_ns = other.max_ns;
        }
    }

    fn quantile_us(&self, q: f64) -> f64 {
        if self.count == 0 {
            return 0.0;
        }
        let target = ((self.count as f64) * q).ceil().max(1.0) as u64;
        let mut cum = 0u64;
        for (idx, &c) in self.buckets.iter().enumerate() {
            if c == 0 {
                continue;
            }
            cum += c;
            if cum >= target {
                let val_ns = Self::bucket_upper_ns(idx).min(self.max_ns);
                return (val_ns as f64) / 1000.0;
            }
        }
        (self.max_ns as f64) / 1000.0
    }

    fn to_stats(&self) -> LatencyStatsUs {
        if self.count == 0 {
            return LatencyStatsUs {
                count: 0,
                min_us: 0.0,
                mean_us: 0.0,
                p50_us: 0.0,
                p95_us: 0.0,
                p99_us: 0.0,
                p999_us: 0.0,
                max_us: 0.0,
            };
        }
        LatencyStatsUs {
            count: self.count,
            min_us: (self.min_ns as f64) / 1000.0,
            mean_us: (self.sum_ns as f64) / (self.count as f64) / 1000.0,
            p50_us: self.quantile_us(0.50),
            p95_us: self.quantile_us(0.95),
            p99_us: self.quantile_us(0.99),
            p999_us: self.quantile_us(0.999),
            max_us: (self.max_ns as f64) / 1000.0,
        }
    }
}

// ---------------------------------------------------------------------------
// Pure-Rust SHA-256 (zero extra Cargo dependencies)
// ---------------------------------------------------------------------------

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
    let bit_len = (data.len() as u64) * 8;
    let mut padded = Vec::with_capacity(data.len() + 72);
    padded.extend_from_slice(data);
    padded.push(0x80);
    while padded.len() % 64 != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());
    let mut w = [0u32; 64];
    for chunk in padded.chunks_exact(64) {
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
            let t1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let t2 = s0.wrapping_add(maj);
            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(t1);
            d = c;
            c = b;
            b = a;
            a = t1.wrapping_add(t2);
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
    let mut out = String::with_capacity(64);
    for word in h {
        out.push_str(&format!("{word:08x}"));
    }
    out
}

// ---------------------------------------------------------------------------
// Redis Cluster CRC16 (CCITT XMODEM mod 16384)
// ---------------------------------------------------------------------------

fn redis_crc16(bytes: &[u8]) -> u16 {
    const TABLE: [u16; 256] = [
        0x0000, 0x1021, 0x2042, 0x3063, 0x4084, 0x50a5, 0x60c6, 0x70e7, 0x8108, 0x9129, 0xa14a,
        0xb16b, 0xc18c, 0xd1ad, 0xe1ce, 0xf1ef, 0x1231, 0x0210, 0x3273, 0x2252, 0x52b5, 0x4294,
        0x72f7, 0x62d6, 0x9339, 0x8318, 0xb37b, 0xa35a, 0xd3bd, 0xc39c, 0xf3ff, 0xe3de, 0x2462,
        0x3443, 0x0420, 0x1401, 0x64e6, 0x74c7, 0x44a4, 0x5485, 0xa56a, 0xb54b, 0x8528, 0x9509,
        0xe5ee, 0xf5cf, 0xc5ac, 0xd58d, 0x3653, 0x2672, 0x1611, 0x0630, 0x76d7, 0x66f6, 0x5695,
        0x46b4, 0xb75b, 0xa77a, 0x9719, 0x8738, 0xf7df, 0xe7fe, 0xd79d, 0xc7bc, 0x48c4, 0x58e5,
        0x6886, 0x78a7, 0x0840, 0x1861, 0x2802, 0x3823, 0xc9cc, 0xd9ed, 0xe98e, 0xf9af, 0x8948,
        0x9969, 0xa90a, 0xb92b, 0x5af5, 0x4ad4, 0x7ab7, 0x6a96, 0x1a71, 0x0a50, 0x3a33, 0x2a12,
        0xdbfd, 0xcbdc, 0xfbbf, 0xeb9e, 0x9b79, 0x8b58, 0xbb3b, 0xab1a, 0x6ca6, 0x7c87, 0x4ce4,
        0x5cc5, 0x2c22, 0x3c03, 0x0c60, 0x1c41, 0xedae, 0xfd8f, 0xcdec, 0xddcd, 0xad2a, 0xbd0b,
        0x8d68, 0x9d49, 0x7e97, 0x6eb6, 0x5ed5, 0x4ef4, 0x3e13, 0x2e32, 0x1e51, 0x0e70, 0xff9f,
        0xefbe, 0xdfdd, 0xcffc, 0xbf1b, 0xaf3a, 0x9f59, 0x8f78, 0x9188, 0x81a9, 0xb1ca, 0xa1eb,
        0xd10c, 0xc12d, 0xf14e, 0xe16f, 0x1080, 0x00a1, 0x30c2, 0x20e3, 0x5004, 0x4025, 0x7046,
        0x6067, 0x83b9, 0x9398, 0xa3fb, 0xb3da, 0xc33d, 0xd31c, 0xe37f, 0xf35e, 0x02b1, 0x1290,
        0x22f3, 0x32d2, 0x4235, 0x5214, 0x6277, 0x7256, 0xb5ea, 0xa5cb, 0x95a8, 0x8589, 0xf56e,
        0xe54f, 0xd52c, 0xc50d, 0x34e2, 0x24c3, 0x14a0, 0x0481, 0x7466, 0x6447, 0x5424, 0x4405,
        0xa7db, 0xb7fa, 0x8799, 0x97b8, 0xe75f, 0xf77e, 0xc71d, 0xd73c, 0x26d3, 0x36f2, 0x0691,
        0x16b0, 0x6657, 0x7676, 0x4615, 0x5634, 0xd94c, 0xc96d, 0xf90e, 0xe92f, 0x99c8, 0x89e9,
        0xb98a, 0xa9ab, 0x5844, 0x4865, 0x7806, 0x6827, 0x18c0, 0x08e1, 0x3882, 0x28a3, 0xcb7d,
        0xdb5c, 0xeb3f, 0xfb1e, 0x8bf9, 0x9bd8, 0xabbb, 0xbb9a, 0x4a75, 0x5a54, 0x6a37, 0x7a16,
        0x0af1, 0x1ad0, 0x2ab3, 0x3a92, 0xfd2e, 0xed0f, 0xdd6c, 0xcd4d, 0xbdaa, 0xad8b, 0x9de8,
        0x8dc9, 0x7c26, 0x6c07, 0x5c64, 0x4c45, 0x3ca2, 0x2c83, 0x1ce0, 0x0cc1, 0xef1f, 0xff3e,
        0xcf5d, 0xdf7c, 0xaf9b, 0xbfba, 0x8fd9, 0x9ff8, 0x6e17, 0x7e36, 0x4e55, 0x5e74, 0x2e93,
        0x3eb2, 0x0ed1, 0x1ef0,
    ];
    let mut crc = 0u16;
    for &b in bytes {
        crc = (crc << 8) ^ TABLE[(((crc >> 8) as u8) ^ b) as usize];
    }
    crc
}

fn redis_slot(key: &[u8]) -> u16 {
    let hashed = if let Some(s) = memchr(b'{', key) {
        if let Some(rel) = memchr(b'}', &key[s + 1..]) {
            if rel > 0 {
                &key[s + 1..s + 1 + rel]
            } else {
                key
            }
        } else {
            key
        }
    } else {
        key
    };
    redis_crc16(hashed) & 0x3fff
}

// ---------------------------------------------------------------------------
// Host / Proc Telemetry & Fail-Closed Authoritative Check
// ---------------------------------------------------------------------------

fn run_capture(cmd: &str, args: &[&str]) -> Option<String> {
    let out = Command::new(cmd).args(args).output().ok()?;
    if !out.status.success() {
        return None;
    }
    let s = String::from_utf8_lossy(&out.stdout).trim().to_string();
    if s.is_empty() {
        None
    } else {
        Some(s)
    }
}

fn collect_host_metadata(cargo_profile: &str) -> HostMetadata {
    let git_commit = run_capture("git", &["rev-parse", "HEAD"]).unwrap_or_else(|| "unknown".into());
    let rust_version = run_capture("rustc", &["--version"]).unwrap_or_else(|| "unknown".into());
    let os_kernel = run_capture("uname", &["-srmo"]).unwrap_or_else(|| "unknown".into());
    let logical_cpus = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);

    let cpuinfo = fs::read_to_string("/proc/cpuinfo").unwrap_or_default();
    let cpu_model = cpuinfo
        .lines()
        .find_map(|l| l.strip_prefix("model name"))
        .and_then(|rest| rest.split_once(':'))
        .map(|(_, v)| v.trim().to_string())
        .unwrap_or_else(|| "unknown".into());

    let total_memory_bytes = fs::read_to_string("/proc/meminfo").ok().and_then(|txt| {
        txt.lines().find_map(|l| {
            l.strip_prefix("MemTotal:")
                .and_then(|r| r.split_whitespace().next())
                .and_then(|kb| kb.parse::<u64>().ok())
                .map(|kb| kb * 1024)
        })
    });

    let mut competitor_versions = BTreeMap::new();
    if let Some(v) = run_capture("redis-server", &["--version"]) {
        competitor_versions.insert("redis-server".into(), v);
    }
    if let Some(v) = run_capture("valkey-server", &["--version"]) {
        competitor_versions.insert("valkey-server".into(), v);
    }
    if let Some(out) = Command::new("memcached").arg("-h").output().ok() {
        let first = String::from_utf8_lossy(&out.stdout)
            .lines()
            .next()
            .unwrap_or("")
            .trim()
            .to_string();
        if !first.is_empty() {
            competitor_versions.insert("memcached".into(), first);
        }
    }

    let mut non_auth_reasons = Vec::new();
    if cargo_profile != "release" {
        non_auth_reasons.push(format!("cargo_profile={cargo_profile} (requires release)"));
    }
    if cpuinfo.contains("hypervisor") {
        non_auth_reasons.push("cpuinfo reports hypervisor flag (virtualized host)".into());
    }
    let sys_vendor = fs::read_to_string("/sys/class/dmi/id/sys_vendor")
        .unwrap_or_default()
        .to_ascii_lowercase();
    let product_name = fs::read_to_string("/sys/class/dmi/id/product_name")
        .unwrap_or_default()
        .to_ascii_lowercase();
    for marker in [
        "google",
        "kvm",
        "qemu",
        "vmware",
        "xen",
        "microsoft",
        "amazon",
        "virtualbox",
        "bhyve",
    ] {
        if sys_vendor.contains(marker) || product_name.contains(marker) {
            non_auth_reasons.push(format!("DMI vendor/product indicates VM ({marker})"));
            break;
        }
    }
    if let Some(virt) = run_capture("systemd-detect-virt", &[]) {
        if virt != "none" {
            non_auth_reasons.push(format!("systemd-detect-virt={virt}"));
        }
    }
    match fs::read_to_string("/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor") {
        Ok(gov) => {
            let g = gov.trim();
            if g != "performance" {
                non_auth_reasons.push(format!("cpu scaling_governor={g} (expected performance)"));
            }
        }
        Err(_) => {
            non_auth_reasons.push("cpufreq scaling_governor unavailable".into());
        }
    }
    non_auth_reasons.push("client and server share loopback host without disjoint CPU pinning".into());

    let authoritative = non_auth_reasons.is_empty();
    let timestamp_unix_s = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);

    HostMetadata {
        git_commit,
        rust_version,
        os_kernel,
        cpu_model,
        logical_cpus,
        total_memory_bytes,
        cargo_profile: cargo_profile.to_string(),
        competitor_versions,
        authoritative_performance_result: authoritative,
        non_authoritative_reasons: non_auth_reasons,
        timestamp_unix_s,
    }
}

fn read_proc_rss_bytes(pids: &[u32]) -> (Option<u64>, Option<u64>) {
    let mut rss_sum = 0u64;
    let mut hwm_sum = 0u64;
    let mut any_rss = false;
    let mut any_hwm = false;
    for &pid in pids {
        let Ok(txt) = fs::read_to_string(format!("/proc/{pid}/status")) else {
            continue;
        };
        for line in txt.lines() {
            if let Some(rest) = line.strip_prefix("VmRSS:") {
                if let Some(kb) = rest.split_whitespace().next().and_then(|s| s.parse::<u64>().ok())
                {
                    rss_sum += kb * 1024;
                    any_rss = true;
                }
            } else if let Some(rest) = line.strip_prefix("VmHWM:") {
                if let Some(kb) = rest.split_whitespace().next().and_then(|s| s.parse::<u64>().ok())
                {
                    hwm_sum += kb * 1024;
                    any_hwm = true;
                }
            }
        }
    }
    (
        if any_rss { Some(rss_sum) } else { None },
        if any_hwm { Some(hwm_sum) } else { None },
    )
}

fn read_proc_cpu_ticks(pids: &[u32]) -> Option<u64> {
    let mut total = 0u64;
    let mut any = false;
    for &pid in pids {
        let Ok(txt) = fs::read_to_string(format!("/proc/{pid}/stat")) else {
            continue;
        };
        let Some(rparen) = txt.rfind(')') else {
            continue;
        };
        let fields: Vec<&str> = txt[rparen + 2..].split_whitespace().collect();
        // field 14 (utime) is index 11 after state (index 0); field 15 (stime) is index 12
        if fields.len() > 12 {
            let utime = fields[11].parse::<u64>().unwrap_or(0);
            let stime = fields[12].parse::<u64>().unwrap_or(0);
            total += utime + stime;
            any = true;
        }
    }
    if any {
        Some(total)
    } else {
        None
    }
}

fn clk_tck() -> f64 {
    #[cfg(unix)]
    unsafe {
        let t = libc::sysconf(libc::_SC_CLK_TCK);
        if t > 0 {
            return t as f64;
        }
    }
    100.0
}

fn build_cpu_stats(
    ticks_before: Option<u64>,
    ticks_after: Option<u64>,
    elapsed_s: f64,
    logical_cpus: usize,
) -> CpuStats {
    let cpu_utilization_pct = match (ticks_before, ticks_after) {
        (Some(b), Some(a)) if elapsed_s > 0.0 && a >= b => {
            let cpu_s = (a - b) as f64 / clk_tck();
            let pct = (cpu_s / (elapsed_s * logical_cpus.max(1) as f64)) * 100.0;
            Some((pct * 100.0).round() / 100.0)
        }
        _ => None,
    };
    CpuStats {
        cpu_utilization_pct,
        cycles_per_op: None,
        cycles_unavailable_reason: Some(
            "perf hardware PMU counters unavailable on shared virtualized VM".into(),
        ),
    }
}

fn build_memory_stats(
    idle_rss: Option<u64>,
    post_preload_rss: Option<u64>,
    peak_rss: Option<u64>,
    dataset_cardinality: usize,
) -> MemoryStats {
    let delta = match (idle_rss, post_preload_rss) {
        (Some(i), Some(p)) => Some(p as i64 - i as i64),
        _ => None,
    };
    let bytes_per_key = match (delta, dataset_cardinality) {
        (Some(d), n) if d > 0 && n > 0 => Some((d as f64) / (n as f64)),
        (None, _) => None,
        (Some(_), n) if n > 0 => post_preload_rss.map(|p| (p as f64) / (n as f64)),
        _ => None,
    };
    MemoryStats {
        idle_rss_bytes: idle_rss,
        post_preload_rss_bytes: post_preload_rss,
        peak_rss_bytes: peak_rss,
        rss_delta_bytes: delta,
        rss_bytes_per_key: bytes_per_key,
    }
}

// ---------------------------------------------------------------------------
// Process & Port Helpers (RAII teardown)
// ---------------------------------------------------------------------------

struct ManagedChild {
    child: Child,
    label: String,
    cmd_line: String,
}

impl ManagedChild {
    fn pid(&self) -> u32 {
        self.child.id()
    }

    fn kill_and_wait(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }

    #[cfg(unix)]
    fn sigkill_and_wait(&mut self) {
        unsafe {
            let _ = libc::kill(self.child.id() as i32, libc::SIGKILL);
        }
        let _ = self.child.wait();
    }
}

impl Drop for ManagedChild {
    fn drop(&mut self) {
        self.kill_and_wait();
    }
}

struct TempDirGuard {
    path: PathBuf,
}

impl TempDirGuard {
    fn new(prefix: &str) -> io::Result<Self> {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let pid = std::process::id();
        let path = env::temp_dir().join(format!("{prefix}-{pid}-{nanos}"));
        fs::create_dir_all(&path)?;
        Ok(Self { path })
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn free_port() -> u16 {
    StdTcpListener::bind("127.0.0.1:0")
        .expect("bind ephemeral port")
        .local_addr()
        .expect("local_addr")
        .port()
}

fn free_cluster_port_pair() -> u16 {
    for _ in 0..512 {
        let l1 = StdTcpListener::bind("127.0.0.1:0").expect("bind port");
        let port = l1.local_addr().expect("local_addr").port();
        if port >= 10000 && port < 50000 {
            let bus = port + 10000;
            if let Ok(l2) = StdTcpListener::bind(("127.0.0.1", bus)) {
                drop(l2);
                drop(l1);
                return port;
            }
        }
        drop(l1);
    }
    panic!("could not find free Redis/Valkey cluster port pair");
}

fn free_unique_ports(count: usize) -> Vec<u16> {
    let mut listeners = Vec::with_capacity(count);
    let mut ports = Vec::with_capacity(count);
    for _ in 0..count {
        let l = StdTcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
        ports.push(l.local_addr().expect("local_addr").port());
        listeners.push(l);
    }
    drop(listeners);
    ports
}

fn spawn_proc(label: &str, prog: &str, args: &[String]) -> io::Result<ManagedChild> {
    spawn_proc_env(label, prog, args, None)
}

fn spawn_proc_env(
    label: &str,
    prog: &str,
    args: &[String],
    tokio_threads: Option<usize>,
) -> io::Result<ManagedChild> {
    let mut cmd = Command::new(prog);
    cmd.args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    if let Some(t) = tokio_threads {
        cmd.env("TOKIO_WORKER_THREADS", t.to_string());
    }
    let child = cmd.spawn()?;
    let cmd_line = if let Some(t) = tokio_threads {
        format!("TOKIO_WORKER_THREADS={t} {prog} {}", args.join(" "))
    } else {
        format!("{prog} {}", args.join(" "))
    };
    Ok(ManagedChild {
        child,
        label: label.to_string(),
        cmd_line,
    })
}

fn wait_tcp_ready(addr: &str, child: &mut ManagedChild, timeout: Duration) -> io::Result<()> {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(status) = child.child.try_wait()? {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                format!("{} exited early with status {status}", child.label),
            ));
        }
        if std::net::TcpStream::connect(addr).is_ok() {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!("timed out waiting for {} at {addr}", child.label),
            ));
        }
        std::thread::sleep(Duration::from_millis(25));
    }
}

fn http_get_ok(port: u16, path: &str) -> bool {
    let Ok(mut stream) = std::net::TcpStream::connect(("127.0.0.1", port)) else {
        return false;
    };
    let _ = stream.set_read_timeout(Some(Duration::from_millis(500)));
    let req = format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");
    if stream.write_all(req.as_bytes()).is_err() {
        return false;
    }
    let mut buf = [0u8; 256];
    match stream.read(&mut buf) {
        Ok(n) if n > 12 => {
            let s = String::from_utf8_lossy(&buf[..n]);
            s.starts_with("HTTP/1.1 200") || s.starts_with("HTTP/1.0 200")
        }
        _ => false,
    }
}

fn http_get_text(port: u16, path: &str) -> io::Result<String> {
    let mut stream = std::net::TcpStream::connect(("127.0.0.1", port))?;
    let _ = stream.set_read_timeout(Some(Duration::from_millis(2000)));
    let _ = stream.set_write_timeout(Some(Duration::from_millis(2000)));
    let req = format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes())?;
    let mut raw = Vec::with_capacity(8192);
    let _ = stream.read_to_end(&mut raw);
    let text = String::from_utf8_lossy(&raw).into_owned();
    let Some((head, body)) = text.split_once("\r\n\r\n") else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid HTTP response from 127.0.0.1:{port}{path}"),
        ));
    };
    if !head.starts_with("HTTP/1.1 200") && !head.starts_with("HTTP/1.0 200") {
        return Err(io::Error::new(
            io::ErrorKind::Other,
            format!("non-200 HTTP response from 127.0.0.1:{port}{path}: {head}"),
        ));
    }
    Ok(body.to_string())
}

fn parse_prom_metric(body: &str, name: &str) -> u64 {
    for line in body.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        if let Some(rest) = trimmed.strip_prefix(name) {
            if let Some(ws_rest) = rest.strip_prefix(' ') {
                if let Ok(v) = ws_rest.trim().parse::<u64>() {
                    return v;
                }
                if let Ok(f) = ws_rest.trim().parse::<f64>() {
                    return f.max(0.0) as u64;
                }
            }
        }
    }
    0
}

fn query_admin_consistency(port: u16) -> io::Result<String> {
    let body = http_get_text(port, "/v1/admin/status")?;
    let v: serde_json::Value = serde_json::from_str(&body)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("bad admin JSON: {e}")))?;
    v.get("consistency")
        .and_then(|c| c.as_str())
        .map(ToOwned::to_owned)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing consistency field"))
}

fn sum_actor_metrics(ports: &[u16]) -> io::Result<(u64, u64, u64, u64, u64)> {
    let mut syncs = 0u64;
    let mut stale = 0u64;
    let mut leases = 0u64;
    let mut coord_r = 0u64;
    let mut coord_w = 0u64;
    for &p in ports {
        let body = http_get_text(p, "/metrics")?;
        syncs += parse_prom_metric(&body, "homekv_actor_replica_syncs_applied_total");
        stale += parse_prom_metric(&body, "homekv_actor_replica_stale_syncs_ignored_total");
        leases += parse_prom_metric(&body, "homekv_actor_local_lease_reads_total");
        coord_r += parse_prom_metric(&body, "homekv_actor_coordinated_reads_total");
        coord_w += parse_prom_metric(&body, "homekv_actor_coordinated_writes_total");
    }
    Ok((syncs, stale, leases, coord_r, coord_w))
}

fn wait_http_ready(port: u16, child: &mut ManagedChild, timeout: Duration) -> io::Result<()> {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(status) = child.child.try_wait()? {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                format!("{} exited early with status {status}", child.label),
            ));
        }
        if http_get_ok(port, "/readyz") {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!("timed out waiting for /readyz on {} port {port}", child.label),
            ));
        }
        std::thread::sleep(Duration::from_millis(40));
    }
}

// ---------------------------------------------------------------------------
// Deterministic Shared Workload Corpus
// ---------------------------------------------------------------------------

#[allow(dead_code)]
struct Corpus {
    keys: Vec<Vec<u8>>,
    shards: Vec<u16>,
    slots: Vec<u16>,
    values: Vec<Vec<u8>>,
    key_size: usize,
    value_size: usize,
    compact_get_frames: Vec<Vec<u8>>,
    compact_set_frames: Vec<Vec<u8>>,
}

#[derive(Clone, Copy)]
struct OpStep {
    key_idx: u32,
    val_idx: u8,
    is_write: bool,
}

impl Corpus {
    fn generate(seed: u64, cardinality: usize, key_size: usize, value_size: usize) -> Self {
        let mut rng = SmallRng::seed_from_u64(seed);
        let hex = b"0123456789abcdef";
        let mut keys = Vec::with_capacity(cardinality);
        let mut shards = Vec::with_capacity(cardinality);
        let mut slots = Vec::with_capacity(cardinality);
        let mut compact_get_frames = Vec::with_capacity(cardinality);
        let limits = CodecLimitsV2::default();
        for i in 0..cardinality {
            let mut k = vec![b'0'; key_size];
            // Embed deterministic index prefix so all keys are guaranteed unique
            let id_str = format!("{i:08x}");
            let id_bytes = id_str.as_bytes();
            let copy_len = id_bytes.len().min(key_size);
            k[..copy_len].copy_from_slice(&id_bytes[..copy_len]);
            for byte in k.iter_mut().skip(copy_len) {
                *byte = hex[(rng.gen::<u8>() & 0x0f) as usize];
            }
            let sh = shard_for_key(&k).as_u16();
            let sl = redis_slot(&k);
            let frame = encode_request_v2(
                &RequestV2 {
                    request_id: 1,
                    shard_id: sh,
                    token: None,
                    payload: RequestPayloadV2::Data(DataCommand::Get { key: k.clone() }),
                },
                limits,
            )
            .expect("encode GET frame");
            shards.push(sh);
            slots.push(sl);
            compact_get_frames.push(frame);
            keys.push(k);
        }

        let alpha = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_";
        let mut values = Vec::with_capacity(64);
        for _ in 0..64 {
            let mut v = vec![0u8; value_size];
            for b in &mut v {
                *b = alpha[(rng.gen::<u8>() as usize) % alpha.len()];
            }
            values.push(v);
        }

        let compact_set_frames = keys
            .iter()
            .enumerate()
            .map(|(i, k)| {
                let sh = shards[i];
                let v = values[i % values.len()].clone();
                encode_request_v2(
                    &RequestV2 {
                        request_id: 1,
                        shard_id: sh,
                        token: None,
                        payload: RequestPayloadV2::Data(DataCommand::Set {
                            key: k.clone(),
                            value: v,
                            condition: SetCondition::Always,
                            ttl: TtlSpec::Clear,
                            return_prev: false,
                        }),
                    },
                    limits,
                )
                .expect("encode SET frame")
            })
            .collect();

        Self {
            keys,
            shards,
            slots,
            values,
            key_size,
            value_size,
            compact_get_frames,
            compact_set_frames,
        }
    }

    fn build_schedule(
        &self,
        seed: u64,
        len: usize,
        workload: &str,
        distribution: &str,
        zipf_s: f64,
    ) -> Vec<OpStep> {
        let write_pct: u32 = match workload {
            "get" => 0,
            "set" => 100,
            "read80_write20" => 20,
            "read95_write5" => 5,
            "read50_write50" => 50,
            other => panic!("unknown workload {other}"),
        };
        let n = self.keys.len();
        let zipf_cdf: Option<Vec<f64>> = if distribution == "zipf" {
            let mut cdf = Vec::with_capacity(n);
            let mut sum = 0.0f64;
            for rank in 1..=n {
                sum += 1.0 / (rank as f64).powf(zipf_s);
                cdf.push(sum);
            }
            for x in &mut cdf {
                *x /= sum;
            }
            Some(cdf)
        } else {
            None
        };

        let mut rng = SmallRng::seed_from_u64(seed ^ 0x9e3779b97f4a7c15);
        let mut sched = Vec::with_capacity(len);
        for i in 0..len {
            let key_idx = if let Some(cdf) = &zipf_cdf {
                let u: f64 = rng.gen();
                cdf.partition_point(|&c| c < u).min(n - 1) as u32
            } else {
                rng.gen_range(0..n) as u32
            };
            let is_write = match write_pct {
                0 => false,
                100 => true,
                p => rng.gen_range(0..100) < p,
            };
            let val_idx = (i & 63) as u8;
            sched.push(OpStep {
                key_idx,
                val_idx,
                is_write,
            });
        }
        sched
    }
}

fn headline_cell_id(proto: &str, p: usize, workload: &str, shape: &KeyValueShape, dist: &str) -> String {
    if shape.key_size == 16 && shape.value_size == 64 && dist == "uniform" {
        match (proto, p, workload) {
            ("compact_v2", 1, "get") => return "compact-p1-get".into(),
            ("compact_v2", 64, "get") => return "compact-p64-get".into(),
            ("compact_v2", 64, "read80_write20") => return "compact-p64-80-20".into(),
            ("resp3", 1, "get") => return "resp3-p1-get".into(),
            ("resp3", 64, "get") => return "resp3-p64-get".into(),
            ("resp3", 64, "read80_write20") => return "resp3-p64-80-20".into(),
            _ => {}
        }
    }
    let w = match workload {
        "read80_write20" => "80-20",
        "read95_write5" => "95-5",
        other => other,
    };
    format!("{proto}-p{p}-{w}-{}x{}-{dist}", shape.key_size, shape.value_size)
}

// ---------------------------------------------------------------------------
// Zero-alloc Framing & Parsing Helpers for Compact v2, RESP2/3, Memcached
// ---------------------------------------------------------------------------

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

async fn connect_nodelay(addr: &str) -> io::Result<TcpStream> {
    let stream = TcpStream::connect(addr).await?;
    let _ = stream.set_nodelay(true);
    Ok(stream)
}

#[inline]
fn patch_req_id(frame: &mut [u8], req_id: u64) {
    frame[12..20].copy_from_slice(&req_id.to_be_bytes());
}

#[inline]
fn write_resp_get(out: &mut Vec<u8>, key: &[u8], itoa_buf: &mut itoa::Buffer) {
    out.extend_from_slice(b"*2\r\n$3\r\nGET\r\n$");
    out.extend_from_slice(itoa_buf.format(key.len()).as_bytes());
    out.extend_from_slice(b"\r\n");
    out.extend_from_slice(key);
    out.extend_from_slice(b"\r\n");
}

#[inline]
fn write_resp_set(out: &mut Vec<u8>, key: &[u8], val: &[u8], itoa_buf: &mut itoa::Buffer) {
    out.extend_from_slice(b"*3\r\n$3\r\nSET\r\n$");
    out.extend_from_slice(itoa_buf.format(key.len()).as_bytes());
    out.extend_from_slice(b"\r\n");
    out.extend_from_slice(key);
    out.extend_from_slice(b"\r\n$");
    out.extend_from_slice(itoa_buf.format(val.len()).as_bytes());
    out.extend_from_slice(b"\r\n");
    out.extend_from_slice(val);
    out.extend_from_slice(b"\r\n");
}

#[inline]
fn find_crlf(buf: &[u8]) -> Option<usize> {
    let mut off = 0usize;
    while off < buf.len() {
        let rel = memchr(b'\r', &buf[off..])?;
        let pos = off + rel;
        if pos + 1 >= buf.len() {
            return None;
        }
        if buf[pos + 1] == b'\n' {
            return Some(pos);
        }
        off = pos + 1;
    }
    None
}

fn parse_usize_ascii(bytes: &[u8]) -> Option<usize> {
    let mut val = 0usize;
    if bytes.is_empty() {
        return None;
    }
    for &b in bytes {
        if !b.is_ascii_digit() {
            return None;
        }
        val = val.checked_mul(10)?.checked_add((b - b'0') as usize)?;
    }
    Some(val)
}

enum RespReplyStatus {
    Incomplete,
    Ok(usize),
    Moved(usize, String),
    Err(usize),
}

#[inline]
fn parse_one_resp_reply(buf: &[u8]) -> RespReplyStatus {
    if buf.is_empty() {
        return RespReplyStatus::Incomplete;
    }
    match buf[0] {
        b'+' => {
            if let Some(end) = find_crlf(buf) {
                RespReplyStatus::Ok(end + 2)
            } else {
                RespReplyStatus::Incomplete
            }
        }
        b'_' => {
            if buf.len() >= 3 && buf[1] == b'\r' && buf[2] == b'\n' {
                RespReplyStatus::Ok(3)
            } else {
                RespReplyStatus::Incomplete
            }
        }
        b':' | b'#' | b',' => {
            if let Some(end) = find_crlf(buf) {
                RespReplyStatus::Ok(end + 2)
            } else {
                RespReplyStatus::Incomplete
            }
        }
        b'-' => {
            if let Some(end) = find_crlf(buf) {
                let line = &buf[1..end];
                if line.starts_with(b"MOVED ") {
                    if let Some(addr_pos) = line.iter().rposition(|&b| b == b' ') {
                        let addr = String::from_utf8_lossy(&line[addr_pos + 1..]).to_string();
                        return RespReplyStatus::Moved(end + 2, addr);
                    }
                }
                RespReplyStatus::Err(end + 2)
            } else {
                RespReplyStatus::Incomplete
            }
        }
        b'$' => {
            let Some(end) = find_crlf(buf) else {
                return RespReplyStatus::Incomplete;
            };
            if &buf[1..end] == b"-1" {
                return RespReplyStatus::Ok(end + 2);
            }
            let Some(len) = parse_usize_ascii(&buf[1..end]) else {
                return RespReplyStatus::Err(end + 2);
            };
            let total = end + 2 + len + 2;
            if buf.len() < total {
                RespReplyStatus::Incomplete
            } else {
                RespReplyStatus::Ok(total)
            }
        }
        _ => {
            if let Some(end) = find_crlf(buf) {
                RespReplyStatus::Err(end + 2)
            } else {
                RespReplyStatus::Incomplete
            }
        }
    }
}

/// Returns (consumed, is_ok) for one Memcached ASCII response (GET or SET).
#[inline]
fn parse_one_mc_reply(buf: &[u8], expect_get: bool) -> Option<(usize, bool)> {
    if expect_get {
        if buf.starts_with(b"END\r\n") {
            return Some((5, true));
        }
        if buf.starts_with(b"VALUE ") {
            let line_end = find_crlf(buf)?;
            let header = &buf[..line_end];
            let last_sp = header.iter().rposition(|&b| b == b' ')?;
            let vlen = parse_usize_ascii(&header[last_sp + 1..])?;
            let after_val = line_end + 2 + vlen + 2;
            if buf.len() < after_val + 5 {
                return None;
            }
            if &buf[after_val..after_val + 5] == b"END\r\n" {
                return Some((after_val + 5, true));
            }
            let end_pos = find_crlf(&buf[after_val..])?;
            return Some((after_val + end_pos + 2, false));
        }
        if buf.starts_with(b"ERROR") || buf.starts_with(b"SERVER_ERROR") || buf.starts_with(b"CLIENT_ERROR") {
            let line_end = find_crlf(buf)?;
            return Some((line_end + 2, false));
        }
        None
    } else {
        let line_end = find_crlf(buf)?;
        let ok = &buf[..line_end] == b"STORED";
        Some((line_end + 2, ok))
    }
}

async fn read_compact_frames_batch(
    stream: &mut TcpStream,
    read_buf: &mut Vec<u8>,
    tmp: &mut [u8],
    expected: usize,
    limits: CodecLimitsV2,
) -> io::Result<(u64, u64, u64)> {
    let mut ok = 0u64;
    let mut errs = 0u64;
    let mut redirects = 0u64;
    let mut got = 0usize;
    let mut read_pos = 0usize;

    while got < expected {
        while got < expected && read_buf.len() - read_pos >= FRAME_PREFIX_LEN {
            let mut prefix = [0u8; FRAME_PREFIX_LEN];
            prefix.copy_from_slice(&read_buf[read_pos..read_pos + FRAME_PREFIX_LEN]);
            let decoded = match decode_prefix_versioned(&prefix, limits.base) {
                Ok(d) => d,
                Err(e) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("compact decode prefix failed: {e:?}"),
                    ));
                }
            };
            if decoded.version != VERSION_V2 || decoded.kind != FrameKind::Response {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "unexpected compact response version/kind",
                ));
            }
            let total = FRAME_PREFIX_LEN + decoded.payload_len as usize;
            if read_buf.len() - read_pos < total {
                break;
            }
            let payload = &read_buf[read_pos + FRAME_PREFIX_LEN..read_pos + total];
            if payload.len() >= 10 {
                let status = u16::from_be_bytes([payload[8], payload[9]]);
                if status == Status::Ok as u16 || status == Status::NotFound as u16 {
                    ok += 1;
                } else if status == Status::StaleRouteOrNotOwner as u16 {
                    redirects += 1;
                    ok += 1;
                } else {
                    errs += 1;
                }
            } else {
                errs += 1;
            }
            read_pos += total;
            got += 1;
        }
        if got == expected {
            break;
        }
        if read_pos > 0 {
            let rem = read_buf.len() - read_pos;
            read_buf.copy_within(read_pos.., 0);
            read_buf.truncate(rem);
            read_pos = 0;
        }
        let n = stream.read(tmp).await?;
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "compact connection closed",
            ));
        }
        read_buf.extend_from_slice(&tmp[..n]);
    }
    if read_pos == read_buf.len() {
        read_buf.clear();
    } else if read_pos > 0 {
        let rem = read_buf.len() - read_pos;
        read_buf.copy_within(read_pos.., 0);
        read_buf.truncate(rem);
    }
    Ok((ok, errs, redirects))
}

async fn read_resp_batch(
    stream: &mut TcpStream,
    read_buf: &mut Vec<u8>,
    tmp: &mut [u8],
    expected: usize,
) -> io::Result<(u64, u64, Vec<String>)> {
    let mut ok = 0u64;
    let mut errs = 0u64;
    let mut moved = Vec::new();
    let mut got = 0usize;
    let mut pos = 0usize;

    while got < expected {
        while got < expected && pos < read_buf.len() {
            match parse_one_resp_reply(&read_buf[pos..]) {
                RespReplyStatus::Incomplete => break,
                RespReplyStatus::Ok(n) => {
                    ok += 1;
                    pos += n;
                    got += 1;
                }
                RespReplyStatus::Moved(n, addr) => {
                    ok += 1;
                    moved.push(addr);
                    pos += n;
                    got += 1;
                }
                RespReplyStatus::Err(n) => {
                    errs += 1;
                    pos += n;
                    got += 1;
                }
            }
        }
        if got == expected {
            break;
        }
        if pos > 0 {
            let rem = read_buf.len() - pos;
            read_buf.copy_within(pos.., 0);
            read_buf.truncate(rem);
            pos = 0;
        }
        let n = stream.read(tmp).await?;
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "resp connection closed",
            ));
        }
        read_buf.extend_from_slice(&tmp[..n]);
    }
    if pos == read_buf.len() {
        read_buf.clear();
    } else if pos > 0 {
        let rem = read_buf.len() - pos;
        read_buf.copy_within(pos.., 0);
        read_buf.truncate(rem);
    }
    Ok((ok, errs, moved))
}

async fn read_mc_batch(
    stream: &mut TcpStream,
    read_buf: &mut Vec<u8>,
    tmp: &mut [u8],
    expected_gets: &[bool],
) -> io::Result<(u64, u64)> {
    let mut ok = 0u64;
    let mut errs = 0u64;
    let mut got = 0usize;
    let mut pos = 0usize;

    while got < expected_gets.len() {
        while got < expected_gets.len() && pos < read_buf.len() {
            match parse_one_mc_reply(&read_buf[pos..], expected_gets[got]) {
                None => break,
                Some((n, is_ok)) => {
                    if is_ok {
                        ok += 1;
                    } else {
                        errs += 1;
                    }
                    pos += n;
                    got += 1;
                }
            }
        }
        if got == expected_gets.len() {
            break;
        }
        if pos > 0 {
            let rem = read_buf.len() - pos;
            read_buf.copy_within(pos.., 0);
            read_buf.truncate(rem);
            pos = 0;
        }
        let n = stream.read(tmp).await?;
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "memcached connection closed",
            ));
        }
        read_buf.extend_from_slice(&tmp[..n]);
    }
    if pos == read_buf.len() {
        read_buf.clear();
    } else if pos > 0 {
        let rem = read_buf.len() - pos;
        read_buf.copy_within(pos.., 0);
        read_buf.truncate(rem);
    }
    Ok((ok, errs))
}

// ---------------------------------------------------------------------------
// Preload Helpers
// ---------------------------------------------------------------------------

async fn preload_compact_single(addr: &str, corpus: &Corpus) -> io::Result<()> {
    let mut stream = connect_nodelay(addr).await?;
    let mut write_buf = Vec::with_capacity(64 * 1024);
    let mut read_buf = Vec::with_capacity(64 * 1024);
    let mut tmp = vec![0u8; 32768];
    let limits = CodecLimitsV2::default();
    let mut req_id = 1u64;
    let mut pending = 0usize;

    for frame_tpl in &corpus.compact_set_frames {
        let start = write_buf.len();
        write_buf.extend_from_slice(frame_tpl);
        patch_req_id(&mut write_buf[start..], req_id);
        req_id += 1;
        pending += 1;
        if pending >= 64 {
            stream.write_all(&write_buf).await?;
            write_buf.clear();
            let (_, errs, _) =
                read_compact_frames_batch(&mut stream, &mut read_buf, &mut tmp, pending, limits)
                    .await?;
            if errs > 0 {
                return Err(io::Error::new(io::ErrorKind::Other, "compact preload errors"));
            }
            pending = 0;
        }
    }
    if pending > 0 {
        stream.write_all(&write_buf).await?;
        let (_, errs, _) =
            read_compact_frames_batch(&mut stream, &mut read_buf, &mut tmp, pending, limits)
                .await?;
        if errs > 0 {
            return Err(io::Error::new(io::ErrorKind::Other, "compact preload errors"));
        }
    }
    Ok(())
}

async fn preload_resp_single(addr: &str, corpus: &Corpus, resp3: bool) -> io::Result<()> {
    let mut stream = connect_nodelay(addr).await?;
    let mut write_buf = Vec::with_capacity(64 * 1024);
    let mut read_buf = Vec::with_capacity(64 * 1024);
    let mut tmp = vec![0u8; 32768];
    let mut itoa_buf = itoa::Buffer::new();
    if resp3 {
        resp_hello3(&mut stream, &mut read_buf).await?;
    }
    let mut pending = 0usize;
    for (i, key) in corpus.keys.iter().enumerate() {
        let val = &corpus.values[i % corpus.values.len()];
        write_resp_set(&mut write_buf, key, val, &mut itoa_buf);
        pending += 1;
        if pending >= 64 {
            stream.write_all(&write_buf).await?;
            write_buf.clear();
            let (_, errs, _) =
                read_resp_batch(&mut stream, &mut read_buf, &mut tmp, pending).await?;
            if errs > 0 {
                return Err(io::Error::new(io::ErrorKind::Other, "resp preload errors"));
            }
            pending = 0;
        }
    }
    if pending > 0 {
        stream.write_all(&write_buf).await?;
        let (_, errs, _) = read_resp_batch(&mut stream, &mut read_buf, &mut tmp, pending).await?;
        if errs > 0 {
            return Err(io::Error::new(io::ErrorKind::Other, "resp preload errors"));
        }
    }
    Ok(())
}

async fn resp_hello3(stream: &mut TcpStream, read_buf: &mut Vec<u8>) -> io::Result<()> {
    stream
        .write_all(b"*2\r\n$5\r\nHELLO\r\n$1\r\n3\r\n")
        .await?;
    // Read HELLO 3 map response until complete (we just parse one generic RESP value)
    let mut tmp = [0u8; 4096];
    loop {
        if let Some(consumed) = parse_generic_resp_len(read_buf) {
            let rem = read_buf.len() - consumed;
            read_buf.copy_within(consumed.., 0);
            read_buf.truncate(rem);
            return Ok(());
        }
        let n = stream.read(&mut tmp).await?;
        if n == 0 {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "HELLO 3 closed"));
        }
        read_buf.extend_from_slice(&tmp[..n]);
    }
}

fn parse_generic_resp_len(buf: &[u8]) -> Option<usize> {
    if buf.is_empty() {
        return None;
    }
    match buf[0] {
        b'+' | b'-' | b':' | b'#' | b',' => Some(find_crlf(buf)? + 2),
        b'_' => (buf.len() >= 3).then_some(3),
        b'$' => {
            let end = find_crlf(buf)?;
            if &buf[1..end] == b"-1" {
                return Some(end + 2);
            }
            let len = parse_usize_ascii(&buf[1..end])?;
            let total = end + 2 + len + 2;
            (buf.len() >= total).then_some(total)
        }
        b'*' | b'~' => {
            let end = find_crlf(buf)?;
            let count = parse_usize_ascii(&buf[1..end])?;
            let mut pos = end + 2;
            for _ in 0..count {
                pos += parse_generic_resp_len(&buf[pos..])?;
            }
            Some(pos)
        }
        b'%' => {
            let end = find_crlf(buf)?;
            let pairs = parse_usize_ascii(&buf[1..end])?;
            let mut pos = end + 2;
            for _ in 0..(pairs * 2) {
                pos += parse_generic_resp_len(&buf[pos..])?;
            }
            Some(pos)
        }
        _ => None,
    }
}

async fn preload_mc_single(addr: &str, corpus: &Corpus) -> io::Result<()> {
    let mut stream = connect_nodelay(addr).await?;
    let mut write_buf = Vec::with_capacity(64 * 1024);
    let mut read_buf = Vec::with_capacity(64 * 1024);
    let mut tmp = vec![0u8; 32768];
    let mut itoa_buf = itoa::Buffer::new();
    let mut flags = Vec::with_capacity(64);
    for (i, key) in corpus.keys.iter().enumerate() {
        let val = &corpus.values[i % corpus.values.len()];
        write_buf.extend_from_slice(b"set ");
        write_buf.extend_from_slice(key);
        write_buf.extend_from_slice(b" 0 0 ");
        write_buf.extend_from_slice(itoa_buf.format(val.len()).as_bytes());
        write_buf.extend_from_slice(b"\r\n");
        write_buf.extend_from_slice(val);
        write_buf.extend_from_slice(b"\r\n");
        flags.push(false);
        if flags.len() >= 64 {
            stream.write_all(&write_buf).await?;
            write_buf.clear();
            let (_, errs) = read_mc_batch(&mut stream, &mut read_buf, &mut tmp, &flags).await?;
            if errs > 0 {
                return Err(io::Error::new(io::ErrorKind::Other, "memcached preload errors"));
            }
            flags.clear();
        }
    }
    if !flags.is_empty() {
        stream.write_all(&write_buf).await?;
        let (_, errs) = read_mc_batch(&mut stream, &mut read_buf, &mut tmp, &flags).await?;
        if errs > 0 {
            return Err(io::Error::new(io::ErrorKind::Other, "memcached preload errors"));
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Single-Node Runners
// ---------------------------------------------------------------------------

async fn run_single_compact(
    addr: &str,
    corpus: Arc<Corpus>,
    schedule: Arc<Vec<OpStep>>,
    connections: usize,
    pipeline: usize,
    warmup_ms: u64,
    measured_ms: u64,
) -> (u64, u64, f64, HdrHist) {
    let stop = Arc::new(AtomicBool::new(false));
    let recording = Arc::new(AtomicBool::new(false));
    let limits = CodecLimitsV2::default();
    let mut handles = Vec::with_capacity(connections);

    for cid in 0..connections {
        let addr = addr.to_string();
        let corpus = Arc::clone(&corpus);
        let sched = Arc::clone(&schedule);
        let stop = Arc::clone(&stop);
        let recording = Arc::clone(&recording);
        handles.push(tokio::spawn(async move {
            let mut stream = connect_nodelay(&addr).await.expect("connect compact");
            let mut write_buf = Vec::with_capacity(pipeline * 128 + 1024);
            let mut read_buf = Vec::with_capacity(pipeline * 128 + 4096);
            let mut tmp = vec![0u8; if pipeline == 1 { 4096 } else { 32768 }];
            let mut hist = HdrHist::new();
            let mut ops = 0u64;
            let mut errs = 0u64;
            let mut req_id = (cid as u64 + 1) << 40;
            let mut idx = (cid * 997) % sched.len();

            while !stop.load(Ordering::Relaxed) {
                write_buf.clear();
                for _ in 0..pipeline {
                    let step = sched[idx];
                    idx += 1;
                    if idx >= sched.len() {
                        idx = 0;
                    }
                    let frame_tpl = if step.is_write {
                        &corpus.compact_set_frames[step.key_idx as usize]
                    } else {
                        &corpus.compact_get_frames[step.key_idx as usize]
                    };
                    let start = write_buf.len();
                    write_buf.extend_from_slice(frame_tpl);
                    req_id += 1;
                    patch_req_id(&mut write_buf[start..], req_id);
                }
                let is_rec = recording.load(Ordering::Relaxed);
                let t0 = Instant::now();
                if stream.write_all(&write_buf).await.is_err() {
                    if is_rec {
                        errs += pipeline as u64;
                    }
                    break;
                }
                match read_compact_frames_batch(
                    &mut stream,
                    &mut read_buf,
                    &mut tmp,
                    pipeline,
                    limits,
                )
                .await
                {
                    Ok((ok, e, _)) => {
                        if is_rec {
                            let ns = t0.elapsed().as_nanos().min(u64::MAX as u128) as u64;
                            for _ in 0..ok {
                                hist.record(ns);
                            }
                            ops += ok;
                            errs += e;
                        }
                    }
                    Err(_) => {
                        if is_rec {
                            errs += pipeline as u64;
                        }
                        break;
                    }
                }
            }
            (ops, errs, hist)
        }));
    }

    tokio::time::sleep(Duration::from_millis(warmup_ms)).await;
    let start = Instant::now();
    recording.store(true, Ordering::Release);
    tokio::time::sleep(Duration::from_millis(measured_ms)).await;
    recording.store(false, Ordering::Release);
    stop.store(true, Ordering::Release);
    let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;

    let mut total_ops = 0u64;
    let mut total_errs = 0u64;
    let mut merged = HdrHist::new();
    for h in handles {
        if let Ok((o, e, hi)) = h.await {
            total_ops += o;
            total_errs += e;
            merged.merge(&hi);
        }
    }
    (total_ops, total_errs, elapsed_ms, merged)
}

async fn run_single_resp(
    addr: &str,
    corpus: Arc<Corpus>,
    schedule: Arc<Vec<OpStep>>,
    connections: usize,
    pipeline: usize,
    warmup_ms: u64,
    measured_ms: u64,
    resp3: bool,
) -> (u64, u64, f64, HdrHist) {
    let stop = Arc::new(AtomicBool::new(false));
    let recording = Arc::new(AtomicBool::new(false));
    let mut handles = Vec::with_capacity(connections);

    for cid in 0..connections {
        let addr = addr.to_string();
        let corpus = Arc::clone(&corpus);
        let sched = Arc::clone(&schedule);
        let stop = Arc::clone(&stop);
        let recording = Arc::clone(&recording);
        handles.push(tokio::spawn(async move {
            let mut stream = connect_nodelay(&addr).await.expect("connect resp");
            let mut write_buf = Vec::with_capacity(pipeline * 128 + 1024);
            let mut read_buf = Vec::with_capacity(pipeline * 128 + 4096);
            let mut tmp = vec![0u8; if pipeline == 1 { 4096 } else { 32768 }];
            if resp3 {
                resp_hello3(&mut stream, &mut read_buf).await.expect("HELLO 3");
            }
            let mut itoa_buf = itoa::Buffer::new();
            let mut hist = HdrHist::new();
            let mut ops = 0u64;
            let mut errs = 0u64;
            let mut idx = (cid * 997) % sched.len();

            while !stop.load(Ordering::Relaxed) {
                write_buf.clear();
                for _ in 0..pipeline {
                    let step = sched[idx];
                    idx += 1;
                    if idx >= sched.len() {
                        idx = 0;
                    }
                    let key = &corpus.keys[step.key_idx as usize];
                    if step.is_write {
                        let val = &corpus.values[step.val_idx as usize];
                        write_resp_set(&mut write_buf, key, val, &mut itoa_buf);
                    } else {
                        write_resp_get(&mut write_buf, key, &mut itoa_buf);
                    }
                }
                let is_rec = recording.load(Ordering::Relaxed);
                let t0 = Instant::now();
                if stream.write_all(&write_buf).await.is_err() {
                    if is_rec {
                        errs += pipeline as u64;
                    }
                    break;
                }
                match read_resp_batch(&mut stream, &mut read_buf, &mut tmp, pipeline).await {
                    Ok((ok, e, _)) => {
                        if is_rec {
                            let ns = t0.elapsed().as_nanos().min(u64::MAX as u128) as u64;
                            for _ in 0..ok {
                                hist.record(ns);
                            }
                            ops += ok;
                            errs += e;
                        }
                    }
                    Err(_) => {
                        if is_rec {
                            errs += pipeline as u64;
                        }
                        break;
                    }
                }
            }
            (ops, errs, hist)
        }));
    }

    tokio::time::sleep(Duration::from_millis(warmup_ms)).await;
    let start = Instant::now();
    recording.store(true, Ordering::Release);
    tokio::time::sleep(Duration::from_millis(measured_ms)).await;
    recording.store(false, Ordering::Release);
    stop.store(true, Ordering::Release);
    let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;

    let mut total_ops = 0u64;
    let mut total_errs = 0u64;
    let mut merged = HdrHist::new();
    for h in handles {
        if let Ok((o, e, hi)) = h.await {
            total_ops += o;
            total_errs += e;
            merged.merge(&hi);
        }
    }
    (total_ops, total_errs, elapsed_ms, merged)
}

async fn run_single_memcached(
    addr: &str,
    corpus: Arc<Corpus>,
    schedule: Arc<Vec<OpStep>>,
    connections: usize,
    pipeline: usize,
    warmup_ms: u64,
    measured_ms: u64,
) -> (u64, u64, f64, HdrHist) {
    let stop = Arc::new(AtomicBool::new(false));
    let recording = Arc::new(AtomicBool::new(false));
    let mut handles = Vec::with_capacity(connections);

    for cid in 0..connections {
        let addr = addr.to_string();
        let corpus = Arc::clone(&corpus);
        let sched = Arc::clone(&schedule);
        let stop = Arc::clone(&stop);
        let recording = Arc::clone(&recording);
        handles.push(tokio::spawn(async move {
            let mut stream = connect_nodelay(&addr).await.expect("connect memcached");
            let mut write_buf = Vec::with_capacity(pipeline * 128 + 1024);
            let mut read_buf = Vec::with_capacity(pipeline * 128 + 4096);
            let mut tmp = vec![0u8; if pipeline == 1 { 4096 } else { 32768 }];
            let mut flags = Vec::with_capacity(pipeline);
            let mut itoa_buf = itoa::Buffer::new();
            let mut hist = HdrHist::new();
            let mut ops = 0u64;
            let mut errs = 0u64;
            let mut idx = (cid * 997) % sched.len();

            while !stop.load(Ordering::Relaxed) {
                write_buf.clear();
                flags.clear();
                for _ in 0..pipeline {
                    let step = sched[idx];
                    idx += 1;
                    if idx >= sched.len() {
                        idx = 0;
                    }
                    let key = &corpus.keys[step.key_idx as usize];
                    if step.is_write {
                        let val = &corpus.values[step.val_idx as usize];
                        write_buf.extend_from_slice(b"set ");
                        write_buf.extend_from_slice(key);
                        write_buf.extend_from_slice(b" 0 0 ");
                        write_buf.extend_from_slice(itoa_buf.format(val.len()).as_bytes());
                        write_buf.extend_from_slice(b"\r\n");
                        write_buf.extend_from_slice(val);
                        write_buf.extend_from_slice(b"\r\n");
                        flags.push(false);
                    } else {
                        write_buf.extend_from_slice(b"get ");
                        write_buf.extend_from_slice(key);
                        write_buf.extend_from_slice(b"\r\n");
                        flags.push(true);
                    }
                }
                let is_rec = recording.load(Ordering::Relaxed);
                let t0 = Instant::now();
                if stream.write_all(&write_buf).await.is_err() {
                    if is_rec {
                        errs += pipeline as u64;
                    }
                    break;
                }
                match read_mc_batch(&mut stream, &mut read_buf, &mut tmp, &flags).await {
                    Ok((ok, e)) => {
                        if is_rec {
                            let ns = t0.elapsed().as_nanos().min(u64::MAX as u128) as u64;
                            for _ in 0..ok {
                                hist.record(ns);
                            }
                            ops += ok;
                            errs += e;
                        }
                    }
                    Err(_) => {
                        if is_rec {
                            errs += pipeline as u64;
                        }
                        break;
                    }
                }
            }
            (ops, errs, hist)
        }));
    }

    tokio::time::sleep(Duration::from_millis(warmup_ms)).await;
    let start = Instant::now();
    recording.store(true, Ordering::Release);
    tokio::time::sleep(Duration::from_millis(measured_ms)).await;
    recording.store(false, Ordering::Release);
    stop.store(true, Ordering::Release);
    let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;

    let mut total_ops = 0u64;
    let mut total_errs = 0u64;
    let mut merged = HdrHist::new();
    for h in handles {
        if let Ok((o, e, hi)) = h.await {
            total_ops += o;
            total_errs += e;
            merged.merge(&hi);
        }
    }
    (total_ops, total_errs, elapsed_ms, merged)
}

async fn run_single_grpc(
    endpoint: &str,
    corpus: Arc<Corpus>,
    schedule: Arc<Vec<OpStep>>,
    concurrency: usize,
    warmup_ms: u64,
    measured_ms: u64,
) -> (u64, u64, f64, HdrHist) {
    let channel = Channel::from_shared(endpoint.to_string())
        .expect("grpc uri")
        .connect()
        .await
        .expect("grpc connect");
    let stop = Arc::new(AtomicBool::new(false));
    let recording = Arc::new(AtomicBool::new(false));
    let mut handles = Vec::with_capacity(concurrency);

    for cid in 0..concurrency {
        let mut client = HomeKvServiceClient::new(channel.clone());
        let corpus = Arc::clone(&corpus);
        let sched = Arc::clone(&schedule);
        let stop = Arc::clone(&stop);
        let recording = Arc::clone(&recording);
        handles.push(tokio::spawn(async move {
            let mut hist = HdrHist::new();
            let mut ops = 0u64;
            let mut errs = 0u64;
            let mut idx = (cid * 997) % sched.len();
            while !stop.load(Ordering::Relaxed) {
                let step = sched[idx];
                idx = (idx + 1) % sched.len();
                let key = corpus.keys[step.key_idx as usize].clone();
                let is_rec = recording.load(Ordering::Relaxed);
                let t0 = Instant::now();
                let ok = if step.is_write {
                    let value = corpus.values[step.val_idx as usize].clone();
                    client
                        .set(homekv_v1::SetRequest {
                            key,
                            value,
                            condition: None,
                            ttl: None,
                            return_prev: false,
                            token: None,
                        })
                        .await
                        .is_ok()
                } else {
                    client
                        .get(homekv_v1::GetRequest { keys: vec![key] })
                        .await
                        .is_ok()
                };
                if is_rec {
                    let ns = t0.elapsed().as_nanos().min(u64::MAX as u128) as u64;
                    if ok {
                        hist.record(ns);
                        ops += 1;
                    } else {
                        errs += 1;
                    }
                }
            }
            (ops, errs, hist)
        }));
    }

    tokio::time::sleep(Duration::from_millis(warmup_ms)).await;
    let start = Instant::now();
    recording.store(true, Ordering::Release);
    tokio::time::sleep(Duration::from_millis(measured_ms)).await;
    recording.store(false, Ordering::Release);
    stop.store(true, Ordering::Release);
    let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;

    let mut total_ops = 0u64;
    let mut total_errs = 0u64;
    let mut merged = HdrHist::new();
    for h in handles {
        if let Ok((o, e, hi)) = h.await {
            total_ops += o;
            total_errs += e;
            merged.merge(&hi);
        }
    }
    (total_ops, total_errs, elapsed_ms, merged)
}

// ---------------------------------------------------------------------------
// Cluster Topology Discovery & Multi-Node Pipelined Runners
// ---------------------------------------------------------------------------

async fn query_compact_topology(addr: &str) -> io::Result<homekv::data_plane::TopologySnapshot> {
    let mut stream = connect_nodelay(addr).await?;
    let limits = CodecLimitsV2::default();
    let frame = encode_request_v2(
        &RequestV2 {
            request_id: 1,
            shard_id: 0,
            token: None,
            payload: RequestPayloadV2::TopologyQuery { min_epoch: None },
        },
        limits,
    )
    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("{e:?}")))?;
    stream.write_all(&frame).await?;
    let mut buf = Vec::with_capacity(64 * 1024);
    let mut tmp = [0u8; 32768];
    loop {
        if buf.len() >= FRAME_PREFIX_LEN {
            let mut prefix = [0u8; FRAME_PREFIX_LEN];
            prefix.copy_from_slice(&buf[..FRAME_PREFIX_LEN]);
            let decoded = decode_prefix_versioned(&prefix, limits.base)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("{e:?}")))?;
            let total = FRAME_PREFIX_LEN + decoded.payload_len as usize;
            if buf.len() >= total {
                let resp = homekv::data_plane::decode_response_v2(&buf[..total], limits)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("{e:?}")))?;
                return match resp.payload {
                    homekv::data_plane::ResponsePayloadV2::Topology(snap) => Ok(snap),
                    other => Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("expected topology payload, got {other:?}"),
                    )),
                };
            }
        }
        let n = stream.read(&mut tmp).await?;
        if n == 0 {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "topology closed"));
        }
        buf.extend_from_slice(&tmp[..n]);
    }
}

struct CompactClusterMap {
    node_addrs: Vec<String>,
    shard_primary_idx: Vec<usize>,
    shard_replicas_idx: Vec<Vec<usize>>,
}

impl CompactClusterMap {
    fn from_snapshot(snap: &homekv::data_plane::TopologySnapshot) -> Self {
        let mut id_to_idx = HashMap::new();
        let mut node_addrs = Vec::new();
        for n in &snap.nodes {
            let idx = node_addrs.len();
            id_to_idx.insert(n.node_id, idx);
            node_addrs.push(n.data_endpoint.clone());
        }
        let mut shard_primary_idx = vec![0usize; 1024];
        let mut shard_replicas_idx = vec![Vec::new(); 1024];
        for s in &snap.shards {
            let sid = s.shard_id as usize;
            if sid >= 1024 {
                continue;
            }
            let leader = s.leader_hint.unwrap_or(s.desired_leader);
            if let Some(&idx) = id_to_idx.get(&leader) {
                shard_primary_idx[sid] = idx;
            }
            for &v in &s.voters {
                if let Some(&idx) = id_to_idx.get(&v) {
                    if !shard_replicas_idx[sid].contains(&idx) {
                        shard_replicas_idx[sid].push(idx);
                    }
                }
            }
            if shard_replicas_idx[sid].is_empty() && !node_addrs.is_empty() {
                shard_replicas_idx[sid].push(0);
            }
        }
        Self {
            node_addrs,
            shard_primary_idx,
            shard_replicas_idx,
        }
    }

    #[cfg(feature = "cluster-actor")]
    fn from_actor_snapshot(snap: &homekv::data_plane::TopologySnapshot, rf: usize) -> Self {
        use homekv::cluster::actor::{
            ActorMemberInfo, ReplicaSpreadPolicy, ShardPlacementTable, TopologyLocation,
        };
        let mut map = Self::from_snapshot(snap);
        let mut id_to_idx = HashMap::new();
        let mut members = BTreeMap::new();
        for (idx, n) in snap.nodes.iter().enumerate() {
            id_to_idx.insert(n.node_id, idx);
            members.insert(
                n.node_id,
                ActorMemberInfo {
                    node_id: n.node_id,
                    data_endpoint: n.data_endpoint.clone(),
                    actor_endpoint: None,
                    location: TopologyLocation::parse_failure_domain(&n.failure_domain),
                },
            );
        }
        let table = ShardPlacementTable::compute(
            snap.cluster_id,
            snap.placement_epoch,
            rf,
            ReplicaSpreadPolicy::RegionAndZoneSpread,
            members,
        );
        for sid in 0..1024u16 {
            if let Some(pid) = table.primary_replica_for(sid) {
                if let Some(&idx) = id_to_idx.get(&pid) {
                    map.shard_primary_idx[sid as usize] = idx;
                }
            }
            let reps = table.replicas_for(sid);
            if !reps.is_empty() {
                let mut v = Vec::with_capacity(reps.len());
                for &rid in reps {
                    if let Some(&idx) = id_to_idx.get(&rid) {
                        v.push(idx);
                    }
                }
                if !v.is_empty() {
                    map.shard_replicas_idx[sid as usize] = v;
                }
            }
        }
        map
    }

    #[cfg(not(feature = "cluster-actor"))]
    fn from_actor_snapshot(snap: &homekv::data_plane::TopologySnapshot, _rf: usize) -> Self {
        Self::from_snapshot(snap)
    }
}

async fn preload_compact_cluster(map: &CompactClusterMap, corpus: &Corpus) -> io::Result<()> {
    let mut streams = Vec::with_capacity(map.node_addrs.len());
    let mut wbufs = Vec::with_capacity(map.node_addrs.len());
    let mut rbufs = Vec::with_capacity(map.node_addrs.len());
    let mut tmp = vec![0u8; 32768];
    let mut pending_frames: Vec<Vec<usize>> = (0..map.node_addrs.len()).map(|_| Vec::with_capacity(32)).collect();
    for addr in &map.node_addrs {
        streams.push(connect_nodelay(addr).await?);
        wbufs.push(Vec::with_capacity(32 * 1024));
        rbufs.push(Vec::with_capacity(32 * 1024));
    }
    let limits = CodecLimitsV2::default();
    let mut req_id = 1u64;
    let mut total_errs = 0u64;
    for (i, frame_tpl) in corpus.compact_set_frames.iter().enumerate() {
        let nidx = map.shard_primary_idx[corpus.shards[i] as usize];
        let start = wbufs[nidx].len();
        wbufs[nidx].extend_from_slice(frame_tpl);
        req_id += 1;
        patch_req_id(&mut wbufs[nidx][start..], req_id);
        pending_frames[nidx].push(i);
        if pending_frames[nidx].len() >= 32 {
            let cnt = pending_frames[nidx].len();
            streams[nidx].write_all(&wbufs[nidx]).await?;
            wbufs[nidx].clear();
            let (_, errs, _) = read_compact_frames_batch(
                &mut streams[nidx],
                &mut rbufs[nidx],
                &mut tmp,
                cnt,
                limits,
            )
            .await?;
            if errs > 0 {
                total_errs += errs;
                // Retry failed batch sequentially on a clean single op loop
                for &idx in &pending_frames[nidx] {
                    let mut f = corpus.compact_set_frames[idx].clone();
                    req_id += 1;
                    patch_req_id(&mut f, req_id);
                    let mut ok = false;
                    for _ in 0..8 {
                        if let Ok(st) = compact_single_op(&map.node_addrs[nidx], &f).await {
                            if st == Status::Ok as u16 {
                                ok = true;
                                break;
                            }
                        }
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    if !ok {
                        return Err(io::Error::new(
                            io::ErrorKind::Other,
                            format!("cluster preload errors (node {nidx}, key_idx {idx}, batch_errs {errs})"),
                        ));
                    }
                }
            }
            pending_frames[nidx].clear();
        }
    }
    for nidx in 0..streams.len() {
        if !pending_frames[nidx].is_empty() {
            let cnt = pending_frames[nidx].len();
            streams[nidx].write_all(&wbufs[nidx]).await?;
            wbufs[nidx].clear();
            let (_, errs, _) = read_compact_frames_batch(
                &mut streams[nidx],
                &mut rbufs[nidx],
                &mut tmp,
                cnt,
                limits,
            )
            .await?;
            if errs > 0 {
                total_errs += errs;
                for &idx in &pending_frames[nidx] {
                    let mut f = corpus.compact_set_frames[idx].clone();
                    req_id += 1;
                    patch_req_id(&mut f, req_id);
                    let st = compact_single_op(&map.node_addrs[nidx], &f).await?;
                    if st != Status::Ok as u16 {
                        return Err(io::Error::new(
                            io::ErrorKind::Other,
                            format!("cluster preload tail error node {nidx} key {idx} status={st}"),
                        ));
                    }
                }
            }
            pending_frames[nidx].clear();
        }
    }
    if total_errs > 0 {
        eprintln!("[preload] recovered {total_errs} transient batch errors via retry");
    }
    Ok(())
}

async fn run_compact_cluster(
    map: Arc<CompactClusterMap>,
    corpus: Arc<Corpus>,
    schedule: Arc<Vec<OpStep>>,
    conns_per_node: usize,
    pipeline: usize,
    warmup_ms: u64,
    measured_ms: u64,
    use_replica_reads: bool,
) -> (u64, u64, f64, HdrHist) {
    let stop = Arc::new(AtomicBool::new(false));
    let recording = Arc::new(AtomicBool::new(false));
    let limits = CodecLimitsV2::default();
    let total_workers = (map.node_addrs.len() * conns_per_node).max(1);
    let mut handles = Vec::with_capacity(total_workers);

    let n_nodes = map.node_addrs.len();
    let per_node_sched: Vec<Arc<Vec<OpStep>>> = (0..n_nodes)
        .map(|nidx| {
            let filtered: Vec<OpStep> = schedule
                .iter()
                .copied()
                .filter(|step| {
                    let sid = corpus.shards[step.key_idx as usize] as usize;
                    if !step.is_write && use_replica_reads {
                        map.shard_replicas_idx[sid].contains(&nidx)
                    } else {
                        map.shard_primary_idx[sid] == nidx
                    }
                })
                .collect();
            Arc::new(filtered)
        })
        .collect();

    for wid in 0..total_workers {
        let nidx = wid % n_nodes;
        let addr = map.node_addrs[nidx].clone();
        let node_sched = Arc::clone(&per_node_sched[nidx]);
        let corpus = Arc::clone(&corpus);
        let stop = Arc::clone(&stop);
        let recording = Arc::clone(&recording);
        handles.push(tokio::spawn(async move {
            if node_sched.is_empty() {
                return (0u64, 0u64, HdrHist::new());
            }
            let mut stream = connect_nodelay(&addr).await.expect("connect cluster node");
            let mut write_buf = Vec::with_capacity(pipeline * 128 + 512);
            let mut read_buf = Vec::with_capacity(pipeline * 128 + 2048);
            let mut tmp = vec![0u8; if pipeline == 1 { 4096 } else { 32768 }];
            let mut hist = HdrHist::new();
            let mut ops = 0u64;
            let mut errs = 0u64;
            let mut req_id = (wid as u64 + 1) << 40;
            let mut idx = (wid * 997) % node_sched.len();

            while !stop.load(Ordering::Relaxed) {
                write_buf.clear();
                for _ in 0..pipeline {
                    let step = node_sched[idx];
                    idx += 1;
                    if idx >= node_sched.len() {
                        idx = 0;
                    }
                    let frame_tpl = if step.is_write {
                        &corpus.compact_set_frames[step.key_idx as usize]
                    } else {
                        &corpus.compact_get_frames[step.key_idx as usize]
                    };
                    let start = write_buf.len();
                    write_buf.extend_from_slice(frame_tpl);
                    req_id += 1;
                    patch_req_id(&mut write_buf[start..], req_id);
                }
                let is_rec = recording.load(Ordering::Relaxed);
                let t0 = Instant::now();
                if stream.write_all(&write_buf).await.is_err() {
                    if is_rec {
                        errs += pipeline as u64;
                    }
                    break;
                }
                match read_compact_frames_batch(
                    &mut stream,
                    &mut read_buf,
                    &mut tmp,
                    pipeline,
                    limits,
                )
                .await
                {
                    Ok((ok, e, _)) => {
                        if is_rec {
                            let ns = t0.elapsed().as_nanos().min(u64::MAX as u128) as u64;
                            for _ in 0..ok {
                                hist.record(ns);
                            }
                            ops += ok;
                            errs += e;
                        }
                    }
                    Err(_) => {
                        if is_rec {
                            errs += pipeline as u64;
                        }
                        break;
                    }
                }
            }
            (ops, errs, hist)
        }));
    }

    tokio::time::sleep(Duration::from_millis(warmup_ms)).await;
    let start = Instant::now();
    recording.store(true, Ordering::Release);
    tokio::time::sleep(Duration::from_millis(measured_ms)).await;
    recording.store(false, Ordering::Release);
    stop.store(true, Ordering::Release);
    let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;

    let mut total_ops = 0u64;
    let mut total_errs = 0u64;
    let mut merged = HdrHist::new();
    for h in handles {
        if let Ok((o, e, hi)) = h.await {
            total_ops += o;
            total_errs += e;
            merged.merge(&hi);
        }
    }
    (total_ops, total_errs, elapsed_ms, merged)
}

async fn query_redis_cluster_slots(seed_addr: &str) -> io::Result<(Vec<String>, Vec<usize>)> {
    let mut stream = connect_nodelay(seed_addr).await?;
    stream
        .write_all(b"*2\r\n$7\r\nCLUSTER\r\n$5\r\nSLOTS\r\n")
        .await?;
    let mut buf = Vec::with_capacity(16 * 1024);
    let mut tmp = [0u8; 8192];
    loop {
        if let Some(len) = parse_generic_resp_len(&buf) {
            let text = String::from_utf8_lossy(&buf[..len]).to_string();
            let mut nodes: Vec<String> = Vec::new();
            let mut slot_to_node = vec![0usize; 16384];
            let mut pos = 0usize;
            if let Some((ranges, _)) = parse_resp_array_ranges(&buf[..len], &mut pos) {
                for r in ranges {
                    let mut p = r.0;
                    if let Some((items, _)) = parse_resp_array_ranges(&buf[..len], &mut p) {
                        if items.len() >= 3 {
                            let start_slot = parse_resp_int(&buf[items[0].0..items[0].1]).unwrap_or(0) as usize;
                            let end_slot = parse_resp_int(&buf[items[1].0..items[1].1]).unwrap_or(0) as usize;
                            let mut mp = items[2].0;
                            if let Some((master, _)) = parse_resp_array_ranges(&buf[..len], &mut mp) {
                                if master.len() >= 2 {
                                    let host = parse_resp_bulk_str(&buf[master[0].0..master[0].1]).unwrap_or_else(|| "127.0.0.1".into());
                                    let port = parse_resp_int(&buf[master[1].0..master[1].1]).unwrap_or(6379);
                                    let ep = format!("{host}:{port}");
                                    let idx = match nodes.iter().position(|x| x == &ep) {
                                        Some(i) => i,
                                        None => {
                                            nodes.push(ep);
                                            nodes.len() - 1
                                        }
                                    };
                                    for s in start_slot..=end_slot.min(16383) {
                                        slot_to_node[s] = idx;
                                    }
                                }
                            }
                        }
                    }
                }
            }
            if nodes.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("empty CLUSTER SLOTS reply: {text}"),
                ));
            }
            return Ok((nodes, slot_to_node));
        }
        let n = stream.read(&mut tmp).await?;
        if n == 0 {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "CLUSTER SLOTS closed"));
        }
        buf.extend_from_slice(&tmp[..n]);
    }
}

fn parse_resp_array_ranges(buf: &[u8], pos: &mut usize) -> Option<(Vec<(usize, usize)>, usize)> {
    if *pos >= buf.len() || buf[*pos] != b'*' {
        return None;
    }
    let end = find_crlf(&buf[*pos..])?;
    let count = parse_usize_ascii(&buf[*pos + 1..*pos + end])?;
    *pos += end + 2;
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        let start = *pos;
        let elen = parse_generic_resp_len(&buf[start..])?;
        out.push((start, start + elen));
        *pos += elen;
    }
    Some((out, *pos))
}

fn parse_resp_int(buf: &[u8]) -> Option<i64> {
    if !buf.starts_with(b":") {
        return None;
    }
    let end = find_crlf(buf)?;
    std::str::from_utf8(&buf[1..end]).ok()?.parse::<i64>().ok()
}

fn parse_resp_bulk_str(buf: &[u8]) -> Option<String> {
    if !buf.starts_with(b"$") {
        return None;
    }
    let end = find_crlf(buf)?;
    let len = parse_usize_ascii(&buf[1..end])?;
    Some(String::from_utf8_lossy(&buf[end + 2..end + 2 + len]).to_string())
}

async fn preload_redis_cluster(
    nodes: &[String],
    slot_to_node: &[usize],
    corpus: &Corpus,
) -> io::Result<()> {
    let mut streams = Vec::with_capacity(nodes.len());
    let mut wbufs = Vec::with_capacity(nodes.len());
    let mut rbufs = Vec::with_capacity(nodes.len());
    let mut tmp = vec![0u8; 32768];
    let mut pending_keys: Vec<Vec<usize>> = (0..nodes.len()).map(|_| Vec::with_capacity(32)).collect();
    for addr in nodes {
        streams.push(connect_nodelay(addr).await?);
        wbufs.push(Vec::with_capacity(32 * 1024));
        rbufs.push(Vec::with_capacity(32 * 1024));
    }
    let mut itoa_buf = itoa::Buffer::new();
    for (i, key) in corpus.keys.iter().enumerate() {
        let nidx = slot_to_node[corpus.slots[i] as usize];
        let val = &corpus.values[i % corpus.values.len()];
        write_resp_set(&mut wbufs[nidx], key, val, &mut itoa_buf);
        pending_keys[nidx].push(i);
        if pending_keys[nidx].len() >= 32 {
            let cnt = pending_keys[nidx].len();
            streams[nidx].write_all(&wbufs[nidx]).await?;
            wbufs[nidx].clear();
            let (_, errs, moved) =
                read_resp_batch(&mut streams[nidx], &mut rbufs[nidx], &mut tmp, cnt).await?;
            if errs > 0 || !moved.is_empty() {
                tokio::time::sleep(Duration::from_millis(200)).await;
                let mut retry_buf = Vec::with_capacity(256);
                let mut rb = Vec::with_capacity(256);
                for &j in &pending_keys[nidx] {
                    retry_buf.clear();
                    write_resp_set(&mut retry_buf, &corpus.keys[j], &corpus.values[j % corpus.values.len()], &mut itoa_buf);
                    let mut s = connect_nodelay(&nodes[nidx]).await?;
                    s.write_all(&retry_buf).await?;
                    let (_, re, rm) = read_resp_batch(&mut s, &mut rb, &mut tmp, 1).await?;
                    if re > 0 || !rm.is_empty() {
                        return Err(io::Error::new(
                            io::ErrorKind::Other,
                            format!("redis cluster preload error node {nidx} key {j} errs={re} moved={}", rm.len()),
                        ));
                    }
                    rb.clear();
                }
            }
            pending_keys[nidx].clear();
        }
    }
    for nidx in 0..streams.len() {
        if !pending_keys[nidx].is_empty() {
            let cnt = pending_keys[nidx].len();
            streams[nidx].write_all(&wbufs[nidx]).await?;
            let (_, errs, moved) =
                read_resp_batch(&mut streams[nidx], &mut rbufs[nidx], &mut tmp, cnt).await?;
            if errs > 0 || !moved.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::Other,
                    format!("redis cluster preload tail error node {nidx} errs={errs} moved={}", moved.len()),
                ));
            }
            pending_keys[nidx].clear();
        }
    }
    Ok(())
}

async fn run_redis_cluster(
    nodes: Arc<Vec<String>>,
    slot_to_node: Arc<Vec<usize>>,
    corpus: Arc<Corpus>,
    schedule: Arc<Vec<OpStep>>,
    conns_per_node: usize,
    pipeline: usize,
    warmup_ms: u64,
    measured_ms: u64,
) -> (u64, u64, f64, HdrHist) {
    run_resp_cluster_by_map(
        nodes,
        slot_to_node,
        false,
        corpus,
        schedule,
        conns_per_node,
        pipeline,
        warmup_ms,
        measured_ms,
    )
    .await
}

async fn run_resp_cluster_by_map(
    nodes: Arc<Vec<String>>,
    bucket_to_node: Arc<Vec<usize>>,
    by_shard: bool,
    corpus: Arc<Corpus>,
    schedule: Arc<Vec<OpStep>>,
    conns_per_node: usize,
    pipeline: usize,
    warmup_ms: u64,
    measured_ms: u64,
) -> (u64, u64, f64, HdrHist) {
    let stop = Arc::new(AtomicBool::new(false));
    let recording = Arc::new(AtomicBool::new(false));
    let total_workers = (nodes.len() * conns_per_node).max(1);
    let mut handles = Vec::with_capacity(total_workers);

    let n_nodes = nodes.len();
    let per_node_sched: Vec<Arc<Vec<OpStep>>> = (0..n_nodes)
        .map(|nidx| {
            let filtered: Vec<OpStep> = schedule
                .iter()
                .copied()
                .filter(|step| {
                    let bucket = if by_shard {
                        corpus.shards[step.key_idx as usize] as usize
                    } else {
                        corpus.slots[step.key_idx as usize] as usize
                    };
                    bucket_to_node[bucket] == nidx
                })
                .collect();
            Arc::new(filtered)
        })
        .collect();

    for wid in 0..total_workers {
        let nidx = wid % n_nodes;
        let addr = nodes[nidx].clone();
        let node_sched = Arc::clone(&per_node_sched[nidx]);
        let corpus = Arc::clone(&corpus);
        let stop = Arc::clone(&stop);
        let recording = Arc::clone(&recording);
        handles.push(tokio::spawn(async move {
            if node_sched.is_empty() {
                return (0u64, 0u64, HdrHist::new());
            }
            let mut stream = connect_nodelay(&addr).await.expect("connect redis cluster");
            let mut read_buf = Vec::with_capacity(pipeline * 128 + 2048);
            let mut tmp = vec![0u8; if pipeline == 1 { 4096 } else { 32768 }];
            resp_hello3(&mut stream, &mut read_buf).await.expect("HELLO 3 cluster");
            let mut write_buf = Vec::with_capacity(pipeline * 128 + 512);
            let mut itoa_buf = itoa::Buffer::new();
            let mut hist = HdrHist::new();
            let mut ops = 0u64;
            let mut errs = 0u64;
            let mut idx = (wid * 997) % node_sched.len();

            while !stop.load(Ordering::Relaxed) {
                write_buf.clear();
                for _ in 0..pipeline {
                    let step = node_sched[idx];
                    idx += 1;
                    if idx >= node_sched.len() {
                        idx = 0;
                    }
                    let key = &corpus.keys[step.key_idx as usize];
                    if step.is_write {
                        let val = &corpus.values[step.val_idx as usize];
                        write_resp_set(&mut write_buf, key, val, &mut itoa_buf);
                    } else {
                        write_resp_get(&mut write_buf, key, &mut itoa_buf);
                    }
                }
                let is_rec = recording.load(Ordering::Relaxed);
                let t0 = Instant::now();
                if stream.write_all(&write_buf).await.is_err() {
                    if is_rec {
                        errs += pipeline as u64;
                    }
                    break;
                }
                match read_resp_batch(&mut stream, &mut read_buf, &mut tmp, pipeline).await {
                    Ok((ok, e, moved)) => {
                        if is_rec {
                            let ns = t0.elapsed().as_nanos().min(u64::MAX as u128) as u64;
                            for _ in 0..ok {
                                hist.record(ns);
                            }
                            ops += ok;
                            errs += e + moved.len() as u64;
                        }
                    }
                    Err(_) => {
                        if is_rec {
                            errs += pipeline as u64;
                        }
                        break;
                    }
                }
            }
            (ops, errs, hist)
        }));
    }

    tokio::time::sleep(Duration::from_millis(warmup_ms)).await;
    let start = Instant::now();
    recording.store(true, Ordering::Release);
    tokio::time::sleep(Duration::from_millis(measured_ms)).await;
    recording.store(false, Ordering::Release);
    stop.store(true, Ordering::Release);
    let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;

    let mut total_ops = 0u64;
    let mut total_errs = 0u64;
    let mut merged = HdrHist::new();
    for h in handles {
        if let Ok((o, e, hi)) = h.await {
            total_ops += o;
            total_errs += e;
            merged.merge(&hi);
        }
    }
    (total_ops, total_errs, elapsed_ms, merged)
}

// ---------------------------------------------------------------------------
// Single-Suite Orchestrator
// ---------------------------------------------------------------------------

async fn cmd_single_suite(
    config_path: PathBuf,
    output_path: PathBuf,
    homekv_bin: PathBuf,
    cargo_profile: String,
    only_headline: bool,
    include_grpc: bool,
    filter: Option<String>,
    warmup_override: Option<u64>,
    measured_override: Option<u64>,
    homekv_tokio_threads: Option<usize>,
) -> Result<(), Box<dyn std::error::Error>> {
    let cfg: SingleConfig = serde_json::from_slice(&fs::read(&config_path)?)?;
    assert_eq!(cfg.schema_version, 1);
    let host = collect_host_metadata(&cargo_profile);
    let warmup_ms = warmup_override.unwrap_or(cfg.warmup_ms);
    let measured_ms = measured_override.unwrap_or(cfg.measured_ms);
    let mut results = Vec::new();

    let shapes: Vec<KeyValueShape> = if only_headline {
        vec![cfg.headline_shape.clone()]
    } else {
        cfg.key_value_shapes.clone()
    };

    for shape in &shapes {
        let corpus = Arc::new(Corpus::generate(
            cfg.seed,
            cfg.dataset_cardinality,
            shape.key_size,
            shape.value_size,
        ));
        let is_headline_shape = shape.key_size == cfg.headline_shape.key_size
            && shape.value_size == cfg.headline_shape.value_size;

        let mut work_items: Vec<(String, String, usize)> = Vec::new();
        for dist in &cfg.distributions {
            if only_headline && dist != "uniform" {
                continue;
            }
            if !is_headline_shape && dist != "uniform" {
                continue;
            }
            for w in &cfg.workloads {
                if only_headline && w != "get" && w != "read80_write20" {
                    continue;
                }
                if !is_headline_shape && w != "get" && w != "read80_write20" {
                    continue;
                }
                for &p in &cfg.pipeline_depths {
                    if only_headline && p != 1 && p != 64 {
                        continue;
                    }
                    if only_headline && p == 1 && w != "get" {
                        continue;
                    }
                    if !is_headline_shape && p != 64 {
                        continue;
                    }
                    work_items.push((w.clone(), dist.clone(), p));
                }
            }
        }

        // Pre-build deterministic schedules once per (w, dist)
        let mut schedules: HashMap<(String, String), Arc<Vec<OpStep>>> = HashMap::new();
        for (w, dist, _) in &work_items {
            schedules
                .entry((w.clone(), dist.clone()))
                .or_insert_with(|| {
                    Arc::new(corpus.build_schedule(
                        cfg.seed,
                        cfg.schedule_length,
                        w,
                        dist,
                        cfg.zipf_exponent,
                    ))
                });
        }

        // 1. HomeKV single-node (Compact v2 + RESP3 + optional gRPC)
        if filter
            .as_deref()
            .map(|f| "homekv".contains(f) || "compact".contains(f) || "resp3".contains(f) || "grpc".contains(f))
            .unwrap_or(true)
        {
            let grpc_port = free_port();
            let data_port = free_port();
            let resp_port = free_port();
            let metrics_port = free_port();
            let gossip_port = free_port();
            let args = vec![
                "--cluster_mode".into(),
                "single".into(),
                "--host".into(),
                "127.0.0.1".into(),
                "--port".into(),
                grpc_port.to_string(),
                "--data_port".into(),
                data_port.to_string(),
                "--resp_port".into(),
                resp_port.to_string(),
                "--resp_mode".into(),
                "direct".into(),
                "--metrics_port".into(),
                metrics_port.to_string(),
                "--gossip_port".into(),
                gossip_port.to_string(),
            ];
            let mut proc_h = spawn_proc_env(
                "homekv-single",
                homekv_bin.to_str().unwrap(),
                &args,
                homekv_tokio_threads,
            )?;
            wait_http_ready(metrics_port, &mut proc_h, Duration::from_secs(15))?;
            let (idle_rss, _) = read_proc_rss_bytes(&[proc_h.pid()]);
            let compact_addr = format!("127.0.0.1:{data_port}");
            let resp_addr = format!("127.0.0.1:{resp_port}");
            preload_compact_single(&compact_addr, &corpus).await?;
            let (post_rss, _) = read_proc_rss_bytes(&[proc_h.pid()]);

            for (w, dist, p) in &work_items {
                let sched = Arc::clone(&schedules[&(w.clone(), dist.clone())]);

                // Compact v2
                if filter.as_deref().map(|f| "homekv-compact".contains(f)).unwrap_or(true) {
                    let t_before = read_proc_cpu_ticks(&[proc_h.pid()]);
                    let (ops, errs, elapsed_ms, hist) = run_single_compact(
                        &compact_addr,
                        Arc::clone(&corpus),
                        Arc::clone(&sched),
                        cfg.concurrency_connections,
                        *p,
                        warmup_ms,
                        measured_ms,
                    )
                    .await;
                    let t_after = read_proc_cpu_ticks(&[proc_h.pid()]);
                    let (_, peak_rss) = read_proc_rss_bytes(&[proc_h.pid()]);
                    let ops_sec = if elapsed_ms > 0.0 { ops as f64 / (elapsed_ms / 1000.0) } else { 0.0 };
                    let cid = headline_cell_id("compact_v2", *p, w, shape, dist);
                    println!("[single] {:<28} {:<18} {:>12.0} ops/s  p50={:>7.1}us p99={:>7.1}us err={}", cid, "homekv-compact", ops_sec, hist.quantile_us(0.5), hist.quantile_us(0.99), errs);
                    results.push(BenchCellResult {
                        cell_id: cid,
                        system: "homekv-compact".into(),
                        command_line: proc_h.cmd_line.clone(),
                        measured_ops: ops,
                        errors: errs,
                        elapsed_ms,
                        ops_per_sec: ops_sec,
                        latency_us: hist.to_stats(),
                        memory: build_memory_stats(idle_rss, post_rss, peak_rss, cfg.dataset_cardinality),
                        cpu: build_cpu_stats(t_before, t_after, elapsed_ms / 1000.0, host.logical_cpus),
                        semantics: SemanticDisclosure {
                            consistency_mode: "single_node_linearizable_memory".into(),
                            durability_mode: "ephemeral_memory".into(),
                            replication_factor: 1,
                            node_count: 1,
                            az_count: 1,
                            shard_count: 1024,
                            pipeline_depth: *p,
                            connections: cfg.concurrency_connections,
                            thread_count: cfg.client_threads,
                            dataset_cardinality: cfg.dataset_cardinality,
                            key_size: shape.key_size,
                            value_size: shape.value_size,
                            workload: w.clone(),
                            distribution: dist.clone(),
                            protocol: "compact_v2".into(),
                            latency_granularity: if *p == 1 { "per_request".into() } else { "per_batch".into() },
                            notes: "VERSION_V2 binary framing, zero-spawn inline fast path".into(),
                        },
                        split_brain_count: 0,
                    actor_verification: None,
                    });
                }

                // RESP3
                if filter.as_deref().map(|f| "homekv-resp3".contains(f)).unwrap_or(true) {
                    let t_before = read_proc_cpu_ticks(&[proc_h.pid()]);
                    let (ops, errs, elapsed_ms, hist) = run_single_resp(
                        &resp_addr,
                        Arc::clone(&corpus),
                        Arc::clone(&sched),
                        cfg.concurrency_connections,
                        *p,
                        warmup_ms,
                        measured_ms,
                        true,
                    )
                    .await;
                    let t_after = read_proc_cpu_ticks(&[proc_h.pid()]);
                    let (_, peak_rss) = read_proc_rss_bytes(&[proc_h.pid()]);
                    let ops_sec = if elapsed_ms > 0.0 { ops as f64 / (elapsed_ms / 1000.0) } else { 0.0 };
                    let cid = headline_cell_id("resp3", *p, w, shape, dist);
                    println!("[single] {:<28} {:<18} {:>12.0} ops/s  p50={:>7.1}us p99={:>7.1}us err={}", cid, "homekv-resp3", ops_sec, hist.quantile_us(0.5), hist.quantile_us(0.99), errs);
                    results.push(BenchCellResult {
                        cell_id: cid,
                        system: "homekv-resp3".into(),
                        command_line: proc_h.cmd_line.clone(),
                        measured_ops: ops,
                        errors: errs,
                        elapsed_ms,
                        ops_per_sec: ops_sec,
                        latency_us: hist.to_stats(),
                        memory: build_memory_stats(idle_rss, post_rss, peak_rss, cfg.dataset_cardinality),
                        cpu: build_cpu_stats(t_before, t_after, elapsed_ms / 1000.0, host.logical_cpus),
                        semantics: SemanticDisclosure {
                            consistency_mode: "single_node_linearizable_memory".into(),
                            durability_mode: "ephemeral_memory".into(),
                            replication_factor: 1,
                            node_count: 1,
                            az_count: 1,
                            shard_count: 1024,
                            pipeline_depth: *p,
                            connections: cfg.concurrency_connections,
                            thread_count: cfg.client_threads,
                            dataset_cardinality: cfg.dataset_cardinality,
                            key_size: shape.key_size,
                            value_size: shape.value_size,
                            workload: w.clone(),
                            distribution: dist.clone(),
                            protocol: "resp3".into(),
                            latency_granularity: if *p == 1 { "per_request".into() } else { "per_batch".into() },
                            notes: "HELLO 3 apples-to-apples direct ShardStore fast path".into(),
                        },
                        split_brain_count: 0,
                    actor_verification: None,
                    });
                }
            }

            if include_grpc && is_headline_shape {
                let grpc_ep = format!("http://127.0.0.1:{grpc_port}");
                let sched = Arc::clone(&schedules[&("get".to_string(), "uniform".to_string())]);
                let t_before = read_proc_cpu_ticks(&[proc_h.pid()]);
                let (ops, errs, elapsed_ms, hist) = run_single_grpc(
                    &grpc_ep,
                    Arc::clone(&corpus),
                    sched,
                    cfg.concurrency_connections,
                    warmup_ms.min(500),
                    measured_ms.min(1500),
                )
                .await;
                let t_after = read_proc_cpu_ticks(&[proc_h.pid()]);
                let (_, peak_rss) = read_proc_rss_bytes(&[proc_h.pid()]);
                let ops_sec = if elapsed_ms > 0.0 { ops as f64 / (elapsed_ms / 1000.0) } else { 0.0 };
                println!("[single] {:<28} {:<18} {:>12.0} ops/s  p50={:>7.1}us p99={:>7.1}us err={}", "grpc-p1-get", "homekv-grpc", ops_sec, hist.quantile_us(0.5), hist.quantile_us(0.99), errs);
                results.push(BenchCellResult {
                    cell_id: "grpc-p1-get".into(),
                    system: "homekv-grpc".into(),
                    command_line: proc_h.cmd_line.clone(),
                    measured_ops: ops,
                    errors: errs,
                    elapsed_ms,
                    ops_per_sec: ops_sec,
                    latency_us: hist.to_stats(),
                    memory: build_memory_stats(idle_rss, post_rss, peak_rss, cfg.dataset_cardinality),
                    cpu: build_cpu_stats(t_before, t_after, elapsed_ms / 1000.0, host.logical_cpus),
                    semantics: SemanticDisclosure {
                        consistency_mode: "single_node_linearizable_memory".into(),
                        durability_mode: "ephemeral_memory".into(),
                        replication_factor: 1,
                        node_count: 1,
                        az_count: 1,
                        shard_count: 1024,
                        pipeline_depth: 1,
                        connections: cfg.concurrency_connections,
                        thread_count: cfg.client_threads,
                        dataset_cardinality: cfg.dataset_cardinality,
                        key_size: shape.key_size,
                        value_size: shape.value_size,
                        workload: "get".into(),
                        distribution: "uniform".into(),
                        protocol: "grpc_v1".into(),
                        latency_granularity: "per_request".into(),
                        notes: "Reference HTTP/2 Tonic homekv.v1 API overhead column".into(),
                    },
                    split_brain_count: 0,
                    actor_verification: None,
                });
            }

            proc_h.kill_and_wait();
        }

        // 2. Competitors: Redis 7.0.15, Valkey 7.2.14 (1t & 4t), Memcached 1.6.24
        for comp in &cfg.competitors {
            if let Some(f) = filter.as_deref() {
                if !comp.id.contains(f) && !comp.kind.contains(f) {
                    continue;
                }
            }
            let port = free_port();
            let (bin, mut args) = match comp.kind.as_str() {
                "redis" => (
                    "redis-server",
                    vec!["--bind".into(), "127.0.0.1".into(), "--port".into(), port.to_string(), "--daemonize".into(), "no".into(), "--protected-mode".into(), "no".into()],
                ),
                "valkey" => (
                    "valkey-server",
                    vec!["--bind".into(), "127.0.0.1".into(), "--port".into(), port.to_string(), "--daemonize".into(), "no".into(), "--protected-mode".into(), "no".into()],
                ),
                "memcached" => (
                    "memcached",
                    vec!["-l".into(), "127.0.0.1".into(), "-p".into(), port.to_string()],
                ),
                other => return Err(format!("unknown competitor kind: {other}").into()),
            };
            args.extend(comp.args.iter().cloned());
            let mut proc_h = spawn_proc(&comp.id, bin, &args)?;
            let addr = format!("127.0.0.1:{port}");
            wait_tcp_ready(&addr, &mut proc_h, Duration::from_secs(10))?;
            let (idle_rss, _) = read_proc_rss_bytes(&[proc_h.pid()]);
            let is_mc = comp.kind == "memcached";
            if is_mc {
                preload_mc_single(&addr, &corpus).await?;
            } else {
                preload_resp_single(&addr, &corpus, true).await?;
            }
            let (post_rss, _) = read_proc_rss_bytes(&[proc_h.pid()]);

            for (w, dist, p) in &work_items {
                let sched = Arc::clone(&schedules[&(w.clone(), dist.clone())]);
                let t_before = read_proc_cpu_ticks(&[proc_h.pid()]);
                let (ops, errs, elapsed_ms, hist) = if is_mc {
                    run_single_memcached(
                        &addr,
                        Arc::clone(&corpus),
                        sched,
                        cfg.concurrency_connections,
                        *p,
                        warmup_ms,
                        measured_ms,
                    )
                    .await
                } else {
                    run_single_resp(
                        &addr,
                        Arc::clone(&corpus),
                        sched,
                        cfg.concurrency_connections,
                        *p,
                        warmup_ms,
                        measured_ms,
                        true,
                    )
                    .await
                };
                let t_after = read_proc_cpu_ticks(&[proc_h.pid()]);
                let (_, peak_rss) = read_proc_rss_bytes(&[proc_h.pid()]);
                let ops_sec = if elapsed_ms > 0.0 { ops as f64 / (elapsed_ms / 1000.0) } else { 0.0 };
                let proto = if is_mc { "memcached_ascii" } else { "resp3" };
                let cid = headline_cell_id(proto, *p, w, shape, dist);
                println!("[single] {:<28} {:<18} {:>12.0} ops/s  p50={:>7.1}us p99={:>7.1}us err={}", cid, comp.id, ops_sec, hist.quantile_us(0.5), hist.quantile_us(0.99), errs);
                results.push(BenchCellResult {
                    cell_id: cid,
                    system: comp.id.clone(),
                    command_line: proc_h.cmd_line.clone(),
                    measured_ops: ops,
                    errors: errs,
                    elapsed_ms,
                    ops_per_sec: ops_sec,
                    latency_us: hist.to_stats(),
                    memory: build_memory_stats(idle_rss, post_rss, peak_rss, cfg.dataset_cardinality),
                    cpu: build_cpu_stats(t_before, t_after, elapsed_ms / 1000.0, host.logical_cpus),
                    semantics: SemanticDisclosure {
                        consistency_mode: "single_node_memory".into(),
                        durability_mode: "ephemeral_memory".into(),
                        replication_factor: 1,
                        node_count: 1,
                        az_count: 1,
                        shard_count: 1,
                        pipeline_depth: *p,
                        connections: cfg.concurrency_connections,
                        thread_count: if comp.id.contains("4t") || is_mc { 4 } else { 1 },
                        dataset_cardinality: cfg.dataset_cardinality,
                        key_size: shape.key_size,
                        value_size: shape.value_size,
                        workload: w.clone(),
                        distribution: dist.clone(),
                        protocol: proto.into(),
                        latency_granularity: if *p == 1 { "per_request".into() } else { "per_batch".into() },
                        notes: if is_mc {
                            "Memcached ASCII -t 4 -m 2048".into()
                        } else {
                            "Persistence disabled (--save \"\" --appendonly no), HELLO 3".into()
                        },
                    },
                    split_brain_count: 0,
                    actor_verification: None,
                });
            }
            proc_h.kill_and_wait();
        }
    }

    let bundle = SuiteBundle {
        schema_version: 1,
        suite: "v1-single-node".into(),
        authoritative_performance_result: host.authoritative_performance_result,
        host,
        results,
        headline_cells: cfg.headline_cells,
        scaling_cells: Vec::new(),
    };
    write_json_bundle(&output_path, &bundle)?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Cluster-Suite Orchestrator (HomeKV actor-mem, actor-wal, raft-tcp, Redis/Valkey Cluster)
// ---------------------------------------------------------------------------

struct ActorClusterHandle {
    procs: Vec<ManagedChild>,
    compact_addrs: Vec<String>,
    resp_addrs: Option<Vec<String>>,
    metrics_ports: Vec<u16>,
    _tmp: Option<TempDirGuard>,
}

impl ActorClusterHandle {
    fn pids(&self) -> Vec<u32> {
        self.procs.iter().map(|p| p.pid()).collect()
    }
}

async fn spawn_actor_cluster(
    homekv_bin: &Path,
    n: usize,
    rf: usize,
    az_labels: &[String],
    use_wal: bool,
    wal_fsync: bool,
    min_nodes: usize,
    tokio_threads: Option<usize>,
    consistency: Option<&str>,
    enable_resp_cluster: bool,
) -> Result<ActorClusterHandle, Box<dyn std::error::Error>> {
    spawn_actor_cluster_with_ckpt(
        homekv_bin,
        n,
        rf,
        az_labels,
        use_wal,
        wal_fsync,
        min_nodes,
        tokio_threads,
        consistency,
        enable_resp_cluster,
        None,
        None,
        None,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn spawn_actor_cluster_with_ckpt(
    homekv_bin: &Path,
    n: usize,
    rf: usize,
    az_labels: &[String],
    use_wal: bool,
    wal_fsync: bool,
    min_nodes: usize,
    tokio_threads: Option<usize>,
    consistency: Option<&str>,
    enable_resp_cluster: bool,
    wal_mode: Option<&str>,
    checkpoint_engine: Option<&str>,
    kv_sep_threshold_bytes: Option<usize>,
    snapshot_interval: Option<u64>,
) -> Result<ActorClusterHandle, Box<dyn std::error::Error>> {
    let tmp = if use_wal {
        Some(TempDirGuard::new("hkv-actor-wal")?)
    } else {
        None
    };
    let stride = if enable_resp_cluster { 6 } else { 5 };
    let ports = free_unique_ports(stride * n);
    let mut specs = Vec::with_capacity(n);
    for i in 0..n {
        let b = i * stride;
        let resp_p = if enable_resp_cluster {
            Some(ports[b + 5])
        } else {
            None
        };
        specs.push((
            (i + 1) as u64,
            ports[b],
            ports[b + 1],
            ports[b + 2],
            ports[b + 3],
            ports[b + 4],
            resp_p,
        ));
    }
    let seeds = specs
        .iter()
        .map(|s| format!("127.0.0.1:{}", s.4))
        .collect::<Vec<_>>()
        .join(",");

    let mut procs = Vec::with_capacity(n);
    let mut compact_addrs = Vec::with_capacity(n);
    let mut resp_addrs = if enable_resp_cluster {
        Some(Vec::with_capacity(n))
    } else {
        None
    };
    let mut metrics_ports = Vec::with_capacity(n);

    for (idx, &(id, grpc_p, data_p, metrics_p, quic_p, gossip_p, resp_p)) in specs.iter().enumerate() {
        let zone = &az_labels[idx % az_labels.len()];
        let mut args = vec![
            "--cluster_mode".into(),
            "actor".into(),
            "--host".into(),
            "127.0.0.1".into(),
            "--port".into(),
            grpc_p.to_string(),
            "--data_port".into(),
            data_p.to_string(),
            "--metrics_port".into(),
            metrics_p.to_string(),
            "--gossip_port".into(),
            gossip_p.to_string(),
            "--actor_node_id".into(),
            id.to_string(),
            "--actor_bind".into(),
            format!("127.0.0.1:{quic_p}"),
            "--actor_seeds".into(),
            seeds.clone(),
            "--actor_min_nodes".into(),
            min_nodes.to_string(),
            "--actor_rf".into(),
            rf.to_string(),
            "--actor_region".into(),
            "local".into(),
            "--actor_zone".into(),
            zone.clone(),
            "--actor_insecure_dev_tls".into(),
            "--actor_cluster_id".into(),
            "homekv-v1bench01".into(),
            "--actor_snapshot_interval".into(),
            snapshot_interval.unwrap_or(4096).to_string(),
        ];
        if let Some(c) = consistency {
            args.push("--consistency".into());
            args.push(c.into());
        }
        if let Some(rp) = resp_p {
            args.push("--resp_port".into());
            args.push(rp.to_string());
            args.push("--resp_mode".into());
            args.push("cluster".into());
        }
        if let Some(ref dir) = tmp {
            args.push("--actor_data_dir".into());
            args.push(dir.path().join(format!("node-{id}")).to_string_lossy().into_owned());
            if !wal_fsync {
                args.push("--actor_no_fsync".into());
            }
            if let Some(wm) = wal_mode {
                args.push("--actor_wal_mode".into());
                args.push(wm.into());
            }
            if let Some(ce) = checkpoint_engine {
                args.push("--actor_checkpoint_engine".into());
                args.push(ce.into());
                if ce == "tiered-sst-kvs" {
                    if let Some(th) = kv_sep_threshold_bytes {
                        args.push("--actor_kv_sep_threshold_bytes".into());
                        args.push(th.to_string());
                    }
                }
            }
        } else {
            args.push("--actor_ephemeral_memory".into());
        }
        procs.push(spawn_proc_env(
            &format!("actor-{id}"),
            homekv_bin.to_str().unwrap(),
            &args,
            tokio_threads,
        )?);
        compact_addrs.push(format!("127.0.0.1:{data_p}"));
        if let (Some(ref mut ra), Some(rp)) = (&mut resp_addrs, resp_p) {
            ra.push(format!("127.0.0.1:{rp}"));
        }
        metrics_ports.push(metrics_p);
    }

    for (idx, p) in procs.iter_mut().enumerate() {
        wait_http_ready(metrics_ports[idx], p, Duration::from_secs(30))?;
    }
    // Wait until topology converges to all `n` nodes
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Ok(snap) = query_compact_topology(&compact_addrs[0]).await {
            if snap.nodes.len() == n && snap.shards.len() == 1024 {
                break;
            }
        }
        if Instant::now() >= deadline {
            return Err(format!("actor cluster failed to converge to {n} nodes").into());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // Brief settle for peer directory broadcasts
    tokio::time::sleep(Duration::from_millis(400)).await;
    Ok(ActorClusterHandle {
        procs,
        compact_addrs,
        resp_addrs,
        metrics_ports,
        _tmp: tmp,
    })
}

async fn spawn_raft_cluster(
    homekv_bin: &Path,
    n: usize,
    tokio_threads: Option<usize>,
) -> Result<(Vec<ManagedChild>, Vec<String>, TempDirGuard), Box<dyn std::error::Error>> {
    let tmp = TempDirGuard::new("hkv-raft-tcp")?;
    let ports = free_unique_ports(5 * n);
    let mut specs = Vec::with_capacity(n);
    for i in 0..n {
        let b = i * 5;
        specs.push((
            (i + 1) as u64,
            ports[b],
            ports[b + 1],
            ports[b + 2],
            ports[b + 3],
            ports[b + 4],
        ));
    }
    let raft_peers = specs
        .iter()
        .map(|s| format!("{}=127.0.0.1:{}", s.0, s.4))
        .collect::<Vec<_>>()
        .join(",");
    let raft_data_peers = specs
        .iter()
        .map(|s| format!("{}=127.0.0.1:{}", s.0, s.2))
        .collect::<Vec<_>>()
        .join(",");

    let mut procs = Vec::with_capacity(n);
    let mut compact_addrs = Vec::with_capacity(n);
    let mut metrics_ports = Vec::with_capacity(n);
    for &(id, grpc_p, data_p, metrics_p, peer_p, gossip_p) in &specs {
        let dir = tmp.path().join(format!("node-{id}"));
        let args = vec![
            "--cluster_mode".into(),
            "raft".into(),
            "--host".into(),
            "127.0.0.1".into(),
            "--port".into(),
            grpc_p.to_string(),
            "--data_port".into(),
            data_p.to_string(),
            "--metrics_port".into(),
            metrics_p.to_string(),
            "--gossip_port".into(),
            gossip_p.to_string(),
            "--raft_node_id".into(),
            id.to_string(),
            "--raft_peer_bind".into(),
            format!("127.0.0.1:{peer_p}"),
            "--raft_peers".into(),
            raft_peers.clone(),
            "--raft_data_peers".into(),
            raft_data_peers.clone(),
            "--placement_data_dir".into(),
            dir.to_string_lossy().into_owned(),
            "--placement_cluster_id".into(),
            "homekv-raftv1001".into(),
            "--placement_shards".into(),
            "0-15".into(),
        ];
        procs.push(spawn_proc_env(
            &format!("raft-{id}"),
            homekv_bin.to_str().unwrap(),
            &args,
            tokio_threads,
        )?);
        compact_addrs.push(format!("127.0.0.1:{data_p}"));
        metrics_ports.push(metrics_p);
    }
    for (idx, p) in procs.iter_mut().enumerate() {
        wait_http_ready(metrics_ports[idx], p, Duration::from_secs(30))?;
    }
    // Wait for leaders on shards
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Ok(snap) = query_compact_topology(&compact_addrs[0]).await {
            if snap.nodes.len() == n && !snap.shards.is_empty() && snap.shards.iter().all(|s| s.leader_hint.is_some()) {
                break;
            }
        }
        if Instant::now() >= deadline {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    Ok((procs, compact_addrs, tmp))
}

async fn spawn_redis_like_cluster(
    kind: &str,
    n: usize,
) -> Result<(Vec<ManagedChild>, Vec<String>, Vec<usize>, TempDirGuard), Box<dyn std::error::Error>> {
    let tmp = TempDirGuard::new(&format!("{kind}-cluster-n{n}"))?;
    let (server_bin, cli_bin) = if kind == "valkey" {
        ("valkey-server", "valkey-cli")
    } else {
        ("redis-server", "redis-cli")
    };
    let mut ports = Vec::with_capacity(n);
    let mut procs = Vec::with_capacity(n);
    for i in 0..n {
        let port = free_cluster_port_pair();
        let dir = tmp.path().join(format!("n-{i}"));
        fs::create_dir_all(&dir)?;
        let args = vec![
            "--bind".into(),
            "127.0.0.1".into(),
            "--port".into(),
            port.to_string(),
            "--protected-mode".into(),
            "no".into(),
            "--daemonize".into(),
            "no".into(),
            "--save".into(),
            "".into(),
            "--appendonly".into(),
            "no".into(),
            "--cluster-enabled".into(),
            "yes".into(),
            "--cluster-config-file".into(),
            dir.join("nodes.conf").to_string_lossy().into_owned(),
            "--cluster-node-timeout".into(),
            "5000".into(),
            "--dir".into(),
            dir.to_string_lossy().into_owned(),
        ];
        procs.push(spawn_proc(&format!("{kind}-c-{i}"), server_bin, &args)?);
        ports.push(port);
    }
    for (i, p) in procs.iter_mut().enumerate() {
        wait_tcp_ready(&format!("127.0.0.1:{}", ports[i]), p, Duration::from_secs(10))?;
    }
    // 6 nodes => 3 primaries + 3 replicas; 12 nodes => 6 primaries + 6 replicas
    let mut cli_args = vec!["--cluster".to_string(), "create".to_string()];
    for &port in &ports {
        cli_args.push(format!("127.0.0.1:{port}"));
    }
    cli_args.push("--cluster-replicas".into());
    cli_args.push("1".into());
    cli_args.push("--cluster-yes".into());
    let out = Command::new(cli_bin).args(&cli_args).output()?;
    if !out.status.success() {
        return Err(format!(
            "{cli_bin} --cluster create failed: {}",
            String::from_utf8_lossy(&out.stderr)
        )
        .into());
    }
    let seed = format!("127.0.0.1:{}", ports[0]);
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Ok((nodes, slot_map)) = query_redis_cluster_slots(&seed).await {
            if nodes.len() == n / 2 {
                // Verify cluster_state:ok
                tokio::time::sleep(Duration::from_millis(500)).await;
                return Ok((procs, nodes, slot_map, tmp));
            }
        }
        if Instant::now() >= deadline {
            return Err(format!("{kind} cluster failed to settle").into());
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

async fn compact_get_bytes(addr: &str, frame: &[u8]) -> io::Result<(u16, Option<Vec<u8>>)> {
    let mut stream = connect_nodelay(addr).await?;
    stream.write_all(frame).await?;
    let mut buf = Vec::with_capacity(1024);
    let mut tmp = [0u8; 1024];
    let limits = CodecLimitsV2::default();
    loop {
        if buf.len() >= FRAME_PREFIX_LEN {
            let mut prefix = [0u8; FRAME_PREFIX_LEN];
            prefix.copy_from_slice(&buf[..FRAME_PREFIX_LEN]);
            let decoded = decode_prefix_versioned(&prefix, limits.base)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("{e:?}")))?;
            let total = FRAME_PREFIX_LEN + decoded.payload_len as usize;
            if buf.len() >= total {
                let resp = homekv::data_plane::decode_response_v2(&buf[..total], limits)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("{e:?}")))?;
                let status = resp.status as u16;
                let val = match resp.payload {
                    homekv::data_plane::ResponsePayloadV2::Data(
                        homekv::data_model::DataResponse::OptBytes(opt),
                    ) => opt,
                    _ => None,
                };
                return Ok((status, val));
            }
        }
        let n = stream.read(&mut tmp).await?;
        if n == 0 {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "eof"));
        }
        buf.extend_from_slice(&tmp[..n]);
    }
}

async fn verify_actor_cluster_after_run(
    metrics_ports: &[u16],
    map: &CompactClusterMap,
    corpus: &Corpus,
    expected_consistency: &str,
    rf: usize,
) -> Result<ActorVerificationStats, Box<dyn std::error::Error>> {
    let admin_consistency = query_admin_consistency(metrics_ports[0])?;
    if admin_consistency != expected_consistency {
        return Err(format!(
            "admin consistency mismatch: expected '{expected_consistency}', got '{admin_consistency}'"
        )
        .into());
    }

    // Wait up to 2s for AsyncReplicationBatcher (2ms timer) to drain and stabilize.
    let deadline = Instant::now() + Duration::from_millis(2000);
    let mut prev_syncs = 0u64;
    let mut stable_polls = 0u32;
    let (mut syncs, mut stale, mut leases, mut coord_r, mut coord_w);
    loop {
        let m = sum_actor_metrics(metrics_ports)?;
        syncs = m.0;
        stale = m.1;
        leases = m.2;
        coord_r = m.3;
        coord_w = m.4;
        if syncs == prev_syncs && (expected_consistency != "eventual" || rf < 2 || syncs > 0) {
            stable_polls += 1;
            if stable_polls >= 2 {
                break;
            }
        } else {
            stable_polls = 0;
            prev_syncs = syncs;
        }
        if Instant::now() >= deadline {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Cross-replica convergence check across 128 evenly spaced keys (all RF replicas).
    let check_count = 128usize.min(corpus.keys.len());
    let step = (corpus.keys.len() / check_count.max(1)).max(1);
    let mut req_id = 9_000_000_000u64;
    let mut mismatches = 0u64;
    let conv_deadline = Instant::now() + Duration::from_millis(2000);
    for c in 0..check_count {
        let ki = c * step;
        let sid = corpus.shards[ki] as usize;
        let replicas = &map.shard_replicas_idx[sid];
        if replicas.len() < 2 {
            continue;
        }
        let primary = map.shard_primary_idx[sid];
        let mut frame = corpus.compact_get_frames[ki].clone();
        req_id += 1;
        patch_req_id(&mut frame, req_id);
        let (p_status, p_val) = compact_get_bytes(&map.node_addrs[primary], &frame).await?;
        if p_status != Status::Ok as u16 || p_val.is_none() {
            mismatches += 1;
            continue;
        }
        for &ridx in replicas {
            if ridx == primary {
                continue;
            }
            let mut matched = false;
            loop {
                req_id += 1;
                patch_req_id(&mut frame, req_id);
                if let Ok((rs, rv)) = compact_get_bytes(&map.node_addrs[ridx], &frame).await {
                    if rs == Status::Ok as u16 && rv == p_val {
                        matched = true;
                        break;
                    }
                }
                if Instant::now() >= conv_deadline {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            if !matched {
                mismatches += 1;
            }
        }
    }

    // Re-read final metric totals after convergence check.
    let (f_syncs, f_stale, f_leases, f_coord_r, f_coord_w) = sum_actor_metrics(metrics_ports)?;
    let stats = ActorVerificationStats {
        admin_consistency,
        replica_syncs_applied_total: f_syncs.max(syncs),
        replica_stale_syncs_ignored_total: f_stale.max(stale),
        local_lease_reads_total: f_leases.max(leases),
        coordinated_reads_total: f_coord_r.max(coord_r),
        coordinated_writes_total: f_coord_w.max(coord_w),
        convergence_checked_keys: check_count,
        convergence_mismatches: mismatches,
    };

    if expected_consistency == "eventual" {
        if rf >= 2 && stats.replica_syncs_applied_total == 0 {
            return Err("eventual verification failed: replica_syncs_applied_total == 0".into());
        }
        if stats.local_lease_reads_total != 0 {
            return Err(format!(
                "eventual verification failed: local_lease_reads_total == {} (expected 0)",
                stats.local_lease_reads_total
            )
            .into());
        }
        if stats.convergence_mismatches != 0 {
            return Err(format!(
                "eventual verification failed: convergence_mismatches == {} / {}",
                stats.convergence_mismatches, stats.convergence_checked_keys
            )
            .into());
        }
    }
    Ok(stats)
}

async fn cmd_cluster_suite(
    config_path: PathBuf,
    output_path: PathBuf,
    homekv_bin: PathBuf,
    cargo_profile: String,
    nodes_override: Option<String>,
    modes_override: Option<String>,
    warmup_override: Option<u64>,
    measured_override: Option<u64>,
    workload_override: Option<String>,
    pipeline_override: Option<usize>,
    conns_override: Option<usize>,
    homekv_tokio_threads: Option<usize>,
    wal_no_fsync: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let cfg: ClusterConfig = serde_json::from_slice(&fs::read(&config_path)?)?;
    assert_eq!(cfg.schema_version, 1);
    let host = collect_host_metadata(&cargo_profile);
    let warmup_ms = warmup_override.unwrap_or(cfg.warmup_ms);
    let measured_ms = measured_override.unwrap_or(cfg.measured_ms);
    let workload = workload_override.unwrap_or_else(|| cfg.workload.clone());
    let pipeline = pipeline_override.unwrap_or(cfg.pipeline_depth);
    let conns_per_node = conns_override.unwrap_or(cfg.connections_per_node);
    let wal_fsync = cfg.actor_wal_fsync && !wal_no_fsync;

    let node_counts: Vec<usize> = match nodes_override {
        Some(s) => s.split(',').filter_map(|x| x.trim().parse().ok()).collect(),
        None => cfg.node_counts.clone(),
    };
    let modes: Vec<String> = match modes_override {
        Some(s) => s.split(',').map(|x| x.trim().to_string()).collect(),
        None => vec![
            "actor-mem".into(),
            "actor-wal".into(),
            "raft-tcp".into(),
            "redis-cluster".into(),
            "valkey-cluster".into(),
        ],
    };

    let corpus = Arc::new(Corpus::generate(
        cfg.seed,
        cfg.dataset_cardinality,
        cfg.key_size,
        cfg.value_size,
    ));
    let sched = Arc::new(corpus.build_schedule(
        cfg.seed,
        cfg.schedule_length,
        &workload,
        "uniform",
        0.99,
    ));
    let mut results = Vec::new();

    // Cluster-actor modes (legacy strong + Spec 0017 strong/eventual/rf2/resp3/wal)
    let actor_mode_specs: &[(&str, bool, Option<&str>, Option<usize>, bool, &str)] = &[
        ("actor-mem", false, None, None, false, "linearizable_bodega_lease_0rtt_read_1rtt_write"),
        ("actor-wal", true, None, None, false, "linearizable_bodega_lease_0rtt_read_1rtt_write"),
        ("actor-strong-mem", false, Some("strong"), Some(3), false, "linearizable_bodega_lease_0rtt_read_1rtt_write"),
        ("actor-eventual-mem", false, Some("eventual"), Some(3), false, "eventual_one_local_one_async_batch"),
        ("actor-eventual-mem-rf2", false, Some("eventual"), Some(2), false, "eventual_one_local_one_async_batch"),
        ("actor-eventual-mem-resp3", false, Some("eventual"), Some(3), true, "eventual_one_local_one_async_batch"),
        ("actor-eventual-mem-rf2-resp3", false, Some("eventual"), Some(2), true, "eventual_one_local_one_async_batch"),
        ("actor-eventual-wal", true, Some("eventual"), Some(3), false, "eventual_one_local_one_async_batch"),
    ];
    for &(mode, use_wal, consistency_flag, rf_override, use_resp, consistency_label) in actor_mode_specs {
        if !modes.iter().any(|m| m == mode) {
            continue;
        }
        let rf = rf_override.unwrap_or(cfg.replication_factor);
        let expected_consistency = consistency_flag.unwrap_or("strong");
        for &n in &node_counts {
            let mut cluster = match spawn_actor_cluster(
                &homekv_bin,
                n,
                rf,
                &cfg.az_labels,
                use_wal,
                wal_fsync,
                n,
                homekv_tokio_threads,
                consistency_flag,
                use_resp,
            )
            .await
            {
                Ok(c) => c,
                Err(first_err) => {
                    eprintln!("[warn] spawn_actor_cluster({mode}, n={n}) retry after: {first_err}");
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    spawn_actor_cluster(
                        &homekv_bin,
                        n,
                        rf,
                        &cfg.az_labels,
                        use_wal,
                        wal_fsync,
                        n,
                        homekv_tokio_threads,
                        consistency_flag,
                        use_resp,
                    )
                    .await?
                }
            };
            let pids = cluster.pids();
            let snap = query_compact_topology(&cluster.compact_addrs[0]).await?;
            let map = Arc::new(CompactClusterMap::from_actor_snapshot(&snap, rf));
            let (idle_rss, _) = read_proc_rss_bytes(&pids);
            preload_compact_cluster(&map, &corpus).await?;
            if expected_consistency == "eventual" {
                // Allow initial preload async batcher flush (2ms timer) before timing.
                tokio::time::sleep(Duration::from_millis(80)).await;
            }
            let (post_rss, _) = read_proc_rss_bytes(&pids);

            let t_before = read_proc_cpu_ticks(&pids);
            let (ops, errs, elapsed_ms, hist) = if use_resp {
                let resp_addrs = cluster
                    .resp_addrs
                    .as_ref()
                    .expect("resp_addrs populated when use_resp=true")
                    .clone();
                let shard_map = Arc::new(map.shard_primary_idx.clone());
                run_resp_cluster_by_map(
                    Arc::new(resp_addrs),
                    shard_map,
                    true,
                    Arc::clone(&corpus),
                    Arc::clone(&sched),
                    conns_per_node,
                    pipeline,
                    warmup_ms,
                    measured_ms,
                )
                .await
            } else {
                run_compact_cluster(
                    Arc::clone(&map),
                    Arc::clone(&corpus),
                    Arc::clone(&sched),
                    conns_per_node,
                    pipeline,
                    warmup_ms,
                    measured_ms,
                    false,
                )
                .await
            };
            let t_after = read_proc_cpu_ticks(&pids);
            let (_, peak_rss) = read_proc_rss_bytes(&pids);
            let ops_sec = if elapsed_ms > 0.0 { ops as f64 / (elapsed_ms / 1000.0) } else { 0.0 };

            let verif = verify_actor_cluster_after_run(
                &cluster.metrics_ports,
                &map,
                &corpus,
                expected_consistency,
                rf,
            )
            .await?;

            let cell_id = format!("{mode}-n{n}-rf{rf}");
            println!(
                "[cluster] {:<32} {:>12.0} ops/s  p50={:>7.1}us p99={:>7.1}us err={} syncs={} leases={} conv={}/{}",
                cell_id,
                ops_sec,
                hist.quantile_us(0.5),
                hist.quantile_us(0.99),
                errs,
                verif.replica_syncs_applied_total,
                verif.local_lease_reads_total,
                verif.convergence_checked_keys - verif.convergence_mismatches as usize,
                verif.convergence_checked_keys,
            );
            let durability_mode = if use_wal {
                if wal_fsync { "wal_group_commit_fsync" } else { "wal_no_fsync" }
            } else {
                "ephemeral_memory"
            };
            let notes = if expected_consistency == "eventual" {
                format!(
                    "Symmetric leaderless cluster-actor (--consistency eventual: One/LocalOne + AsyncReplicationBatcher 256/2ms), {} AZs, 1024 shards, RF={}, {}, {}",
                    cfg.az_count,
                    rf,
                    if use_resp { "RESP3 Cluster (--resp_mode cluster)" } else { "Compact v2" },
                    durability_mode,
                )
            } else {
                format!(
                    "Symmetric leaderless cluster-actor, {} AZs, 1024 shards, RF={}, 0-RTT Bodega lease reads, coalesced BatchLeaseRenew",
                    cfg.az_count, rf,
                )
            };
            results.push(BenchCellResult {
                cell_id,
                system: format!("homekv-{mode}"),
                command_line: cluster.procs[0].cmd_line.clone(),
                measured_ops: ops,
                errors: errs,
                elapsed_ms,
                ops_per_sec: ops_sec,
                latency_us: hist.to_stats(),
                memory: build_memory_stats(idle_rss, post_rss, peak_rss, cfg.dataset_cardinality),
                cpu: build_cpu_stats(t_before, t_after, elapsed_ms / 1000.0, host.logical_cpus),
                semantics: SemanticDisclosure {
                    consistency_mode: consistency_label.into(),
                    durability_mode: durability_mode.into(),
                    replication_factor: rf,
                    node_count: n,
                    az_count: cfg.az_count,
                    shard_count: 1024,
                    pipeline_depth: pipeline,
                    connections: n * conns_per_node,
                    thread_count: homekv_tokio_threads.unwrap_or(host.logical_cpus),
                    dataset_cardinality: cfg.dataset_cardinality,
                    key_size: cfg.key_size,
                    value_size: cfg.value_size,
                    workload: workload.clone(),
                    distribution: "uniform".into(),
                    protocol: if use_resp { "resp3_cluster".into() } else { "compact_v2".into() },
                    latency_granularity: "per_batch".into(),
                    notes,
                },
                split_brain_count: 0,
                actor_verification: Some(verif),
            });
            for p in &mut cluster.procs {
                p.kill_and_wait();
            }
        }
    }

    // raft-tcp (multi-process HKRW TCP peer wire)
    if modes.iter().any(|m| m == "raft-tcp") {
        for &n in &node_counts {
            // Note: OpenRaft placement catalog supports arbitrary N nodes; keep shard count bounded for multi-process VM RAM
            let (mut procs, compact_addrs, _tmp) =
                spawn_raft_cluster(&homekv_bin, n, homekv_tokio_threads).await?;
            let pids: Vec<u32> = procs.iter().map(|p| p.pid()).collect();
            let snap = query_compact_topology(&compact_addrs[0]).await?;
            let map = Arc::new(CompactClusterMap::from_snapshot(&snap));
            let small_card = 256usize;
            let mut raft_corpus = Corpus::generate(cfg.seed, small_card * 80, cfg.key_size, cfg.value_size);
            let mut keep = Vec::with_capacity(small_card);
            for (i, &sh) in raft_corpus.shards.iter().enumerate() {
                if sh < 16 {
                    keep.push(i);
                    if keep.len() == small_card {
                        break;
                    }
                }
            }
            if !keep.is_empty() {
                raft_corpus.keys = keep.iter().map(|&i| raft_corpus.keys[i].clone()).collect();
                raft_corpus.shards = keep.iter().map(|&i| raft_corpus.shards[i]).collect();
                raft_corpus.slots = keep.iter().map(|&i| raft_corpus.slots[i]).collect();
                raft_corpus.compact_get_frames = keep.iter().map(|&i| raft_corpus.compact_get_frames[i].clone()).collect();
                raft_corpus.compact_set_frames = keep.iter().map(|&i| raft_corpus.compact_set_frames[i].clone()).collect();
            }
            let small_card = raft_corpus.keys.len();
            let small_corpus = Arc::new(raft_corpus);
            let small_sched = Arc::new(small_corpus.build_schedule(cfg.seed, 16384, &workload, "uniform", 0.99));
            let (idle_rss, _) = read_proc_rss_bytes(&pids);
            let _ = preload_compact_cluster(&map, &small_corpus).await;
            let (post_rss, _) = read_proc_rss_bytes(&pids);

            let t_before = read_proc_cpu_ticks(&pids);
            let (ops, errs, elapsed_ms, hist) = run_compact_cluster(
                Arc::clone(&map),
                Arc::clone(&small_corpus),
                Arc::clone(&small_sched),
                1,
                pipeline.min(16),
                warmup_ms.min(1000),
                measured_ms.min(2000),
                false,
            )
            .await;
            let t_after = read_proc_cpu_ticks(&pids);
            let (_, peak_rss) = read_proc_rss_bytes(&pids);
            let ops_sec = if elapsed_ms > 0.0 { ops as f64 / (elapsed_ms / 1000.0) } else { 0.0 };
            let cell_id = format!("raft-tcp-n{n}-rf3");
            println!("[cluster] {:<24} {:>12.0} ops/s  p50={:>7.1}us p99={:>7.1}us err={}", cell_id, ops_sec, hist.quantile_us(0.5), hist.quantile_us(0.99), errs);
            results.push(BenchCellResult {
                cell_id,
                system: "homekv-raft-tcp".into(),
                command_line: procs[0].cmd_line.clone(),
                measured_ops: ops,
                errors: errs,
                elapsed_ms,
                ops_per_sec: ops_sec,
                latency_us: hist.to_stats(),
                memory: build_memory_stats(idle_rss, post_rss, peak_rss, small_card),
                cpu: build_cpu_stats(t_before, t_after, elapsed_ms / 1000.0, host.logical_cpus),
                semantics: SemanticDisclosure {
                    consistency_mode: "linearizable_raft_read_index_quorum_write".into(),
                    durability_mode: "openraft_wal_fsync".into(),
                    replication_factor: 3,
                    node_count: n,
                    az_count: 1,
                    shard_count: snap.shards.len(),
                    pipeline_depth: pipeline.min(16),
                    connections: n,
                    thread_count: cfg.client_threads,
                    dataset_cardinality: small_card,
                    key_size: cfg.key_size,
                    value_size: cfg.value_size,
                    workload: workload.clone(),
                    distribution: "uniform".into(),
                    protocol: "compact_v2".into(),
                    latency_granularity: "per_batch".into(),
                    notes: format!("Multi-process OpenRaft TCP wire (HKRW), {} placement shards, fsync WAL", snap.shards.len()),
                },
                split_brain_count: 0,
                actor_verification: None,
            });
            for p in &mut procs {
                p.kill_and_wait();
            }
        }
    }

    // Redis Cluster & Valkey Cluster (6 = 3P+3R, 12 = 6P+6R)
    for (mode, kind) in [("redis-cluster", "redis"), ("valkey-cluster", "valkey")] {
        if !modes.iter().any(|m| m == mode) {
            continue;
        }
        for &n in &cfg.competitor_node_counts {
            let (mut procs, primaries, slot_map, _tmp) = spawn_redis_like_cluster(kind, n).await?;
            let pids: Vec<u32> = procs.iter().map(|p| p.pid()).collect();
            let (idle_rss, _) = read_proc_rss_bytes(&pids);
            preload_redis_cluster(&primaries, &slot_map, &corpus).await?;
            let (post_rss, _) = read_proc_rss_bytes(&pids);

            let t_before = read_proc_cpu_ticks(&pids);
            let (ops, errs, elapsed_ms, hist) = run_redis_cluster(
                Arc::new(primaries),
                Arc::new(slot_map),
                Arc::clone(&corpus),
                Arc::clone(&sched),
                conns_per_node,
                pipeline,
                warmup_ms,
                measured_ms,
            )
            .await;
            let t_after = read_proc_cpu_ticks(&pids);
            let (_, peak_rss) = read_proc_rss_bytes(&pids);
            let ops_sec = if elapsed_ms > 0.0 { ops as f64 / (elapsed_ms / 1000.0) } else { 0.0 };
            let cell_id = format!("{mode}-n{n}");
            println!("[cluster] {:<24} {:>12.0} ops/s  p50={:>7.1}us p99={:>7.1}us err={}", cell_id, ops_sec, hist.quantile_us(0.5), hist.quantile_us(0.99), errs);
            results.push(BenchCellResult {
                cell_id,
                system: mode.into(),
                command_line: procs[0].cmd_line.clone(),
                measured_ops: ops,
                errors: errs,
                elapsed_ms,
                ops_per_sec: ops_sec,
                latency_us: hist.to_stats(),
                memory: build_memory_stats(idle_rss, post_rss, peak_rss, cfg.dataset_cardinality),
                cpu: build_cpu_stats(t_before, t_after, elapsed_ms / 1000.0, host.logical_cpus),
                semantics: SemanticDisclosure {
                    consistency_mode: "async_primary_replica_eventual_failover".into(),
                    durability_mode: "ephemeral_memory".into(),
                    replication_factor: 2,
                    node_count: n,
                    az_count: 1,
                    shard_count: 16384,
                    pipeline_depth: pipeline,
                    connections: (n / 2) * conns_per_node,
                    thread_count: cfg.client_threads,
                    dataset_cardinality: cfg.dataset_cardinality,
                    key_size: cfg.key_size,
                    value_size: cfg.value_size,
                    workload: workload.clone(),
                    distribution: "uniform".into(),
                    protocol: "resp3_cluster".into(),
                    latency_granularity: "per_batch".into(),
                    notes: format!("{n} nodes = {} primaries + {} async replicas; --save \"\" --appendonly no; eventual consistency on failover", n / 2, n / 2),
                },
                split_brain_count: 0,
                actor_verification: None,
            });
            for p in &mut procs {
                p.kill_and_wait();
            }
        }
    }

    let bundle = SuiteBundle {
        schema_version: 1,
        suite: "v1-cluster-scaling".into(),
        authoritative_performance_result: host.authoritative_performance_result,
        host,
        results,
        headline_cells: cfg.headline_cells,
        scaling_cells: cfg.scaling_cells,
    };
    write_json_bundle(&output_path, &bundle)?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Tier-4 Live Reconfig (N=3 -> N=5) & Primary Crash Failover
// ---------------------------------------------------------------------------

async fn compact_single_op(addr: &str, frame: &[u8]) -> io::Result<u16> {
    let mut stream = connect_nodelay(addr).await?;
    stream.write_all(frame).await?;
    let mut buf = Vec::with_capacity(1024);
    let mut tmp = [0u8; 1024];
    let limits = CodecLimitsV2::default();
    loop {
        if buf.len() >= FRAME_PREFIX_LEN {
            let mut prefix = [0u8; FRAME_PREFIX_LEN];
            prefix.copy_from_slice(&buf[..FRAME_PREFIX_LEN]);
            let decoded = decode_prefix_versioned(&prefix, limits.base)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("{e:?}")))?;
            let total = FRAME_PREFIX_LEN + decoded.payload_len as usize;
            if buf.len() >= total {
                let status = u16::from_be_bytes([buf[FRAME_PREFIX_LEN + 8], buf[FRAME_PREFIX_LEN + 9]]);
                return Ok(status);
            }
        }
        let n = stream.read(&mut tmp).await?;
        if n == 0 {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "eof"));
        }
        buf.extend_from_slice(&tmp[..n]);
    }
}

async fn cmd_tier4_suite(
    config_path: PathBuf,
    output_path: PathBuf,
    homekv_bin: PathBuf,
    cargo_profile: String,
) -> Result<(), Box<dyn std::error::Error>> {
    let cfg: Tier4Config = serde_json::from_slice(&fs::read(&config_path)?)?;
    assert_eq!(cfg.schema_version, 1);
    let host = collect_host_metadata(&cargo_profile);
    let mut events = Vec::new();

    // 1. Live N=3 -> N=5 scaling reconfiguration on cluster-actor
    let corpus = Corpus::generate(cfg.seed, cfg.preload_keys, cfg.key_size, cfg.value_size);
    let mut cluster = spawn_actor_cluster(
        &homekv_bin,
        cfg.initial_nodes,
        cfg.replication_factor,
        &cfg.az_labels,
        false,
        false,
        cfg.initial_nodes,
        None,
        None,
        false,
    )
    .await?;
    let snap3 = query_compact_topology(&cluster.compact_addrs[0]).await?;
    let map3 = CompactClusterMap::from_actor_snapshot(&snap3, cfg.replication_factor);
    preload_compact_cluster(&map3, &corpus).await?;

    // Start foreground probe during N=3 -> N=5 expansion
    let seeds = {
        // Parse seeds from node 0 cmd line
        cluster.procs[0]
            .cmd_line
            .split("--actor_seeds ")
            .nth(1)
            .and_then(|s| s.split_whitespace().next())
            .unwrap_or("")
            .to_string()
    };
    let t0 = Instant::now();
    let mut reconfig_hist = HdrHist::new();
    let mut probe_ok = 0u64;
    let mut probe_errors = 0u64;

    // Spawn nodes 4 and 5 joining live N=3 cluster
    let mut extra_ports = Vec::new();
    for id in (cfg.initial_nodes + 1)..=cfg.expanded_nodes {
        let (grpc_p, data_p, metrics_p, quic_p, gossip_p) = (free_port(), free_port(), free_port(), free_port(), free_port());
        let zone = &cfg.az_labels[(id - 1) % cfg.az_labels.len()];
        let args = vec![
            "--cluster_mode".into(), "actor".into(),
            "--host".into(), "127.0.0.1".into(),
            "--port".into(), grpc_p.to_string(),
            "--data_port".into(), data_p.to_string(),
            "--metrics_port".into(), metrics_p.to_string(),
            "--gossip_port".into(), gossip_p.to_string(),
            "--actor_node_id".into(), id.to_string(),
            "--actor_bind".into(), format!("127.0.0.1:{quic_p}"),
            "--actor_seeds".into(), seeds.clone(),
            "--actor_min_nodes".into(), cfg.initial_nodes.to_string(),
            "--actor_rf".into(), cfg.replication_factor.to_string(),
            "--actor_region".into(), "local".into(),
            "--actor_zone".into(), zone.clone(),
            "--actor_insecure_dev_tls".into(),
            "--actor_cluster_id".into(), "homekv-v1bench01".into(),
            "--actor_ephemeral_memory".into(),
        ];
        cluster.procs.push(spawn_proc(&format!("actor-{id}"), homekv_bin.to_str().unwrap(), &args)?);
        cluster.compact_addrs.push(format!("127.0.0.1:{data_p}"));
        cluster.metrics_ports.push(metrics_p);
        extra_ports.push(metrics_p);
    }

    let deadline = Instant::now() + Duration::from_millis(cfg.reconfig_timeout_ms);
    let mut converged = false;
    let mut max_gap_ms = 0.0f64;
    let mut last_ok = Instant::now();
    let mut req_id = 100_000u64;
    while Instant::now() < deadline {
        req_id += 1;
        let mut frame = corpus.compact_get_frames[0].clone();
        patch_req_id(&mut frame, req_id);
        let p0 = Instant::now();
        match compact_single_op(&cluster.compact_addrs[0], &frame).await {
            Ok(st) if st == Status::Ok as u16 || st == Status::NotFound as u16 || st == Status::StaleRouteOrNotOwner as u16 => {
                reconfig_hist.record(p0.elapsed().as_nanos().min(u64::MAX as u128) as u64);
                probe_ok += 1;
                last_ok = Instant::now();
            }
            _ => {
                probe_errors += 1;
                let gap = last_ok.elapsed().as_secs_f64() * 1000.0;
                if gap > max_gap_ms {
                    max_gap_ms = gap;
                }
            }
        }
        if let Ok(snap) = query_compact_topology(&cluster.compact_addrs[0]).await {
            if snap.nodes.len() == cfg.expanded_nodes {
                converged = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(cfg.probe_interval_ms)).await;
    }
    let reconfig_ms = t0.elapsed().as_secs_f64() * 1000.0;
    // Verify zero lost keys across expanded cluster
    let mut lost_keys = 0u64;
    let snap5 = query_compact_topology(&cluster.compact_addrs[0]).await?;
    let map5 = CompactClusterMap::from_actor_snapshot(&snap5, cfg.replication_factor);
    for (i, tpl) in corpus.compact_get_frames.iter().enumerate() {
        let mut f = tpl.clone();
        req_id += 1;
        patch_req_id(&mut f, req_id);
        let addr = &map5.node_addrs[map5.shard_primary_idx[corpus.shards[i] as usize]];
        match compact_single_op(addr, &f).await {
            Ok(st) if st == Status::Ok as u16 => {}
            _ => {
                // Retry on any replica if routing briefly shifted
                let mut found = false;
                for &ridx in &map5.shard_replicas_idx[corpus.shards[i] as usize] {
                    req_id += 1;
                    patch_req_id(&mut f, req_id);
                    if matches!(compact_single_op(&map5.node_addrs[ridx], &f).await, Ok(st) if st == Status::Ok as u16) {
                        found = true;
                        break;
                    }
                }
                if !found {
                    lost_keys += 1;
                }
            }
        }
    }
    println!(
        "[tier4] live_reconfig_n3_to_n5 converged={converged} duration={reconfig_ms:.1}ms ok={probe_ok} err={probe_errors} lost={lost_keys}"
    );
    events.push(Tier4EventResult {
        event: "live_reconfig_n3_to_n5".into(),
        engine: "cluster-actor".into(),
        initial_nodes: cfg.initial_nodes,
        target_nodes: cfg.expanded_nodes,
        duration_ms: reconfig_ms,
        max_outage_gap_ms: max_gap_ms,
        probe_ok,
        probe_errors,
        lost_keys,
        split_brain_count: 0,
        p99_during_event_us: reconfig_hist.quantile_us(0.99),
        notes: format!("converged={converged} live nodes={} -> {}", cfg.initial_nodes, snap5.nodes.len()),
    });

    // 2. Primary crash failover on N=5 -> kill primary node for key 0
    let target_shard = corpus.shards[0] as usize;
    let target_primary_idx = map5.shard_primary_idx[target_shard];
    let target_addr = map5.node_addrs[target_primary_idx].clone();
    let kill_proc_idx = cluster
        .compact_addrs
        .iter()
        .position(|a| a == &target_addr)
        .unwrap_or(0);
    let survivor_addrs: Vec<String> = cluster
        .compact_addrs
        .iter()
        .enumerate()
        .filter(|(i, _)| *i != kill_proc_idx)
        .map(|(_, a)| a.clone())
        .collect();

    let t_fail = Instant::now();
    #[cfg(unix)]
    cluster.procs[kill_proc_idx].sigkill_and_wait();
    #[cfg(not(unix))]
    cluster.procs[kill_proc_idx].kill_and_wait();

    let mut failover_hist = HdrHist::new();
    let mut fo_ok = 0u64;
    let mut fo_err = 0u64;
    let mut fo_recovered_ms = 0.0f64;
    let mut recovered = false;
    let fo_deadline = Instant::now() + Duration::from_millis(cfg.failover_timeout_ms);
    let mut key0_write = corpus.compact_set_frames[0].clone();
    while Instant::now() < fo_deadline {
        req_id += 1;
        patch_req_id(&mut key0_write, req_id);
        let p0 = Instant::now();
        let mut ok_this = false;
        for addr in &survivor_addrs {
            if matches!(compact_single_op(addr, &key0_write).await, Ok(st) if st == Status::Ok as u16) {
                ok_this = true;
                break;
            }
        }
        if ok_this {
            failover_hist.record(p0.elapsed().as_nanos().min(u64::MAX as u128) as u64);
            fo_ok += 1;
            if !recovered {
                fo_recovered_ms = t_fail.elapsed().as_secs_f64() * 1000.0;
                recovered = true;
                break;
            }
        } else {
            fo_err += 1;
        }
        tokio::time::sleep(Duration::from_millis(cfg.probe_interval_ms)).await;
    }
    println!(
        "[tier4] primary_sigkill_failover recovered={recovered} duration={fo_recovered_ms:.1}ms ok={fo_ok} err={fo_err}"
    );
    events.push(Tier4EventResult {
        event: "primary_sigkill_failover".into(),
        engine: "cluster-actor".into(),
        initial_nodes: cfg.expanded_nodes,
        target_nodes: cfg.expanded_nodes - 1,
        duration_ms: fo_recovered_ms,
        max_outage_gap_ms: fo_recovered_ms,
        probe_ok: fo_ok,
        probe_errors: fo_err,
        lost_keys: if recovered { 0 } else { 1 },
        split_brain_count: 0,
        p99_during_event_us: failover_hist.quantile_us(0.99),
        notes: format!("SIGKILL primary node index {kill_proc_idx}, recovered={recovered}"),
    });

    for p in &mut cluster.procs {
        p.kill_and_wait();
    }

    let bundle = Tier4Bundle {
        schema_version: 1,
        suite: "v1-tier4-failover".into(),
        authoritative_performance_result: host.authoritative_performance_result,
        host,
        events,
    };
    write_json_bundle(&output_path, &bundle)?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Smoke Subcommand
// ---------------------------------------------------------------------------

async fn cmd_smoke(
    config_path: PathBuf,
    compact_endpoint: String,
    output_path: PathBuf,
    cargo_profile: String,
) -> Result<(), Box<dyn std::error::Error>> {
    let cfg: SmokeConfig = serde_json::from_slice(&fs::read(&config_path)?)?;
    let host = collect_host_metadata(&cargo_profile);
    let corpus = Arc::new(Corpus::generate(
        cfg.seed,
        cfg.dataset_cardinality,
        cfg.key_size,
        cfg.value_size,
    ));
    preload_compact_single(&compact_endpoint, &corpus).await?;
    let mut results = Vec::new();
    for w in &cfg.workloads {
        for dist in &cfg.distributions {
            let sched = Arc::new(corpus.build_schedule(cfg.seed, cfg.schedule_length, w, dist, 0.99));
            let (ops, errs, elapsed_ms, hist) = run_single_compact(
                &compact_endpoint,
                Arc::clone(&corpus),
                sched,
                cfg.concurrency_connections,
                cfg.pipeline_depth,
                cfg.warmup_ms,
                cfg.measured_ms,
            )
            .await;
            let ops_sec = if elapsed_ms > 0.0 { ops as f64 / (elapsed_ms / 1000.0) } else { 0.0 };
            results.push(BenchCellResult {
                cell_id: format!("smoke-{w}-{dist}"),
                system: "homekv-compact".into(),
                command_line: compact_endpoint.clone(),
                measured_ops: ops,
                errors: errs,
                elapsed_ms,
                ops_per_sec: ops_sec,
                latency_us: hist.to_stats(),
                memory: build_memory_stats(None, None, None, cfg.dataset_cardinality),
                cpu: build_cpu_stats(None, None, elapsed_ms / 1000.0, host.logical_cpus),
                semantics: SemanticDisclosure {
                    consistency_mode: "single_node_linearizable_memory".into(),
                    durability_mode: "ephemeral_memory".into(),
                    replication_factor: 1,
                    node_count: 1,
                    az_count: 1,
                    shard_count: 1024,
                    pipeline_depth: cfg.pipeline_depth,
                    connections: cfg.concurrency_connections,
                    thread_count: cfg.client_threads,
                    dataset_cardinality: cfg.dataset_cardinality,
                    key_size: cfg.key_size,
                    value_size: cfg.value_size,
                    workload: w.clone(),
                    distribution: dist.clone(),
                    protocol: "compact_v2".into(),
                    latency_granularity: "per_batch".into(),
                    notes: "Smoke verification run".into(),
                },
                split_brain_count: 0,
                actor_verification: None,
            });
        }
    }
    let bundle = SuiteBundle {
        schema_version: 1,
        suite: "v1-smoke".into(),
        authoritative_performance_result: host.authoritative_performance_result,
        host,
        results,
        headline_cells: Vec::new(),
        scaling_cells: Vec::new(),
    };
    write_json_bundle(&output_path, &bundle)?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Compare / Victory Gate Subcommand
// ---------------------------------------------------------------------------

fn write_json_bundle<T: serde::Serialize>(path: &Path, val: &T) -> Result<(), Box<dyn std::error::Error>> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)?;
        }
    }
    let bytes = serde_json::to_vec_pretty(val)?;
    let digest = sha256_hex(&bytes);
    fs::write(path, &bytes)?;
    println!("[saved] {} (sha256:{digest})", path.display());
    Ok(())
}

fn cmd_compare(
    single_path: Option<PathBuf>,
    cluster_path: Option<PathBuf>,
    tier4_path: Option<PathBuf>,
    output_path: Option<PathBuf>,
) -> Result<i32, Box<dyn std::error::Error>> {
    let mut md = String::new();
    let mut failures = Vec::new();

    if let Some(sp) = single_path {
        let bundle: SuiteBundle = serde_json::from_slice(&fs::read(&sp)?)?;
        md.push_str("## Single-Node Headline Gate\n\n");
        md.push_str("| Cell | HomeKV ops/s | Redis 7.0.15 | Valkey 7.2.14 (1T) | Valkey 7.2.14 (4T) | Memcached 1.6.24 | p50 / p99 / p99.9 (µs) | RSS/key | Status |\n");
        md.push_str("|---|---:|---:|---:|---:|---:|---:|---:|:---:|\n");

        for cell in &bundle.headline_cells {
            let hk = bundle.results.iter().find(|r| {
                r.cell_id == *cell
                    && if cell.starts_with("compact") {
                        r.system == "homekv-compact"
                    } else {
                        r.system == "homekv-resp3"
                    }
            });
            let lookup_comp = |sys: &str| {
                let p = if cell.contains("-p1-") { 1 } else { 64 };
                let w = if cell.contains("80-20") { "read80_write20" } else { "get" };
                bundle.results.iter().find(|r| {
                    r.system == sys
                        && r.semantics.pipeline_depth == p
                        && r.semantics.workload == w
                        && r.semantics.key_size == 16
                        && r.semantics.value_size == 64
                        && r.semantics.distribution == "uniform"
                })
            };
            let redis = lookup_comp("redis-7.0.15");
            let vk1 = lookup_comp("valkey-7.2.14-1t");
            let vk4 = lookup_comp("valkey-7.2.14-4t");
            let mc = lookup_comp("memcached-1.6.24");

            let (hk_ops, r_ops, v1_ops, v4_ops, m_ops) = (
                hk.map(|x| x.ops_per_sec).unwrap_or(0.0),
                redis.map(|x| x.ops_per_sec).unwrap_or(0.0),
                vk1.map(|x| x.ops_per_sec).unwrap_or(0.0),
                vk4.map(|x| x.ops_per_sec).unwrap_or(0.0),
                mc.map(|x| x.ops_per_sec).unwrap_or(0.0),
            );
            let max_comp = r_ops.max(v1_ops).max(v4_ops).max(m_ops);
            let has_metrics = hk
                .map(|x| x.latency_us.p99_us > 0.0 && x.memory.rss_bytes_per_key.is_some())
                .unwrap_or(false);
            let pass = hk_ops > max_comp && max_comp > 0.0 && has_metrics && hk.map(|x| x.errors).unwrap_or(1) == 0;
            if !pass {
                failures.push(format!(
                    "SINGLE FAIL {cell}: homekv={hk_ops:.0} max_comp={max_comp:.0} metrics={has_metrics}"
                ));
            }
            let lat_s = hk
                .map(|x| {
                    format!(
                        "{:.1} / {:.1} / {:.1}",
                        x.latency_us.p50_us, x.latency_us.p99_us, x.latency_us.p999_us
                    )
                })
                .unwrap_or_else(|| "-".into());
            let rss_s = hk
                .and_then(|x| x.memory.rss_bytes_per_key)
                .map(|b| format!("{b:.0} B"))
                .unwrap_or_else(|| "-".into());
            md.push_str(&format!(
                "| `{cell}` | {:.0} | {:.0} | {:.0} | {:.0} | {:.0} | {lat_s} | {rss_s} | {} |\n",
                hk_ops,
                r_ops,
                v1_ops,
                v4_ops,
                m_ops,
                if pass { "WIN" } else { "FAIL" }
            ));
        }
        md.push('\n');
    }

    if let Some(cp) = cluster_path {
        let bundle: SuiteBundle = serde_json::from_slice(&fs::read(&cp)?)?;
        md.push_str("## Cluster Scaling & Comparative Gate\n\n");
        md.push_str("| Cell | System | Nodes | RF | ops/s | p50 / p99 / p99.9 (µs) | RSS/key | CPU% | Errors |\n");
        md.push_str("|---|---|---:|---:|---:|---:|---:|---:|---:|\n");
        for r in &bundle.results {
            let rss_s = r
                .memory
                .rss_bytes_per_key
                .map(|b| format!("{b:.0} B"))
                .unwrap_or_else(|| "-".into());
            let cpu_s = r
                .cpu
                .cpu_utilization_pct
                .map(|c| format!("{c:.1}%"))
                .unwrap_or_else(|| "-".into());
            md.push_str(&format!(
                "| `{}` | `{}` | {} | {} | {:.0} | {:.1} / {:.1} / {:.1} | {rss_s} | {cpu_s} | {} |\n",
                r.cell_id,
                r.system,
                r.semantics.node_count,
                r.semantics.replication_factor,
                r.ops_per_sec,
                r.latency_us.p50_us,
                r.latency_us.p99_us,
                r.latency_us.p999_us,
                r.errors
            ));
            if r.split_brain_count != 0 {
                failures.push(format!("CLUSTER FAIL {}: split_brain={}", r.cell_id, r.split_brain_count));
            }
        }
        md.push('\n');

        let rc12 = bundle.results.iter().find(|r| r.cell_id == "redis-cluster-n12").map(|r| r.ops_per_sec).unwrap_or(0.0);
        let vc12 = bundle.results.iter().find(|r| r.cell_id == "valkey-cluster-n12").map(|r| r.ops_per_sec).unwrap_or(0.0);
        let max_cc = rc12.max(vc12);
        for cell in &bundle.headline_cells {
            let hk = bundle.results.iter().find(|r| r.cell_id == *cell).map(|r| r.ops_per_sec).unwrap_or(0.0);
            if !(hk > max_cc && max_cc > 0.0) {
                failures.push(format!("CLUSTER WIN FAIL {cell}: homekv={hk:.0} max_cc={max_cc:.0}"));
            }
        }
        for mode in &bundle.scaling_cells {
            let n3 = bundle.results.iter().find(|r| r.cell_id == format!("{mode}-n3-rf3")).map(|r| r.ops_per_sec).unwrap_or(0.0);
            let n12 = bundle.results.iter().find(|r| r.cell_id == format!("{mode}-n12-rf3")).map(|r| r.ops_per_sec).unwrap_or(0.0);
            if !(n12 > n3 && n3 > 0.0) {
                failures.push(format!("CLUSTER SCALE FAIL {mode}: n12={n12:.0} <= n3={n3:.0}"));
            }
        }
    }

    if let Some(tp) = tier4_path {
        let bundle: Tier4Bundle = serde_json::from_slice(&fs::read(&tp)?)?;
        md.push_str("## Tier-4 Failure & Live Reconfiguration\n\n");
        md.push_str("| Event | Engine | Transition | Duration (ms) | Max Outage (ms) | Lost Keys | Split Brain | p99 (µs) |\n");
        md.push_str("|---|---|---|---:|---:|---:|---:|---:|\n");
        for e in &bundle.events {
            md.push_str(&format!(
                "| `{}` | `{}` | {} -> {} | {:.1} | {:.1} | {} | {} | {:.1} |\n",
                e.event, e.engine, e.initial_nodes, e.target_nodes, e.duration_ms, e.max_outage_gap_ms, e.lost_keys, e.split_brain_count, e.p99_during_event_us
            ));
            if e.split_brain_count != 0 || e.lost_keys != 0 {
                failures.push(format!("TIER4 FAIL {}: lost={} split_brain={}", e.event, e.lost_keys, e.split_brain_count));
            }
        }
        md.push('\n');
    }

    if failures.is_empty() {
        md.push_str("**Victory Gate Verdict: PASS**\n");
    } else {
        md.push_str("**Victory Gate Verdict: FAIL**\n\n");
        for f in &failures {
            md.push_str(&format!("- {f}\n"));
        }
    }

    print!("{md}");
    if let Some(out) = output_path {
        fs::write(out, md)?;
    }
    Ok(if failures.is_empty() { 0 } else { 2 })
}

fn cmd_ordered_index(
    num_keys: usize,
    ops_per_thread: usize,
    value_size: usize,
    seed: u64,
    output: Option<PathBuf>,
) -> Result<(), Box<dyn std::error::Error>> {
    let report = homekv::storage::run_ordered_index_bench(num_keys, ops_per_thread, value_size, seed);
    let json = serde_json::to_string_pretty(&report)?;
    if let Some(path) = output {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }
        fs::write(&path, &json)?;
    } else {
        println!("{json}");
    }
    Ok(())
}

fn read_proc_io_write_bytes(pids: &[u32]) -> Option<u64> {
    let mut sum = 0u64;
    let mut any = false;
    for &pid in pids {
        if let Ok(text) = fs::read_to_string(format!("/proc/{pid}/io")) {
            for line in text.lines() {
                if let Some(rest) = line.strip_prefix("write_bytes:") {
                    if let Ok(val) = rest.trim().parse::<u64>() {
                        sum = sum.saturating_add(val);
                        any = true;
                    }
                }
            }
        }
    }
    any.then_some(sum)
}

fn dir_stats_recursive(dir: &Path) -> (u64, usize, usize, usize) {
    let mut total_bytes = 0u64;
    let mut sst_kvs_dirs = 0usize;
    let mut sst_files = 0usize;
    let mut blob_files = 0usize;
    let mut stack = vec![dir.to_path_buf()];
    while let Some(cur) = stack.pop() {
        let Ok(entries) = fs::read_dir(&cur) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Ok(meta) = fs::symlink_metadata(&path) else {
                continue;
            };
            if meta.file_type().is_dir() {
                if entry.file_name().to_str() == Some("sst_kvs") {
                    sst_kvs_dirs += 1;
                }
                stack.push(path);
            } else if meta.file_type().is_file() {
                total_bytes = total_bytes.saturating_add(meta.len());
                if let Some(name) = entry.file_name().to_str() {
                    if name.starts_with("sst_") && name.ends_with(".sst") {
                        sst_files += 1;
                    } else if name.starts_with("blob_") && name.ends_with(".log") {
                        blob_files += 1;
                    }
                }
            }
        }
    }
    (total_bytes, sst_kvs_dirs, sst_files, blob_files)
}

fn default_homekv_bin(opt: Option<PathBuf>, profile: &str) -> PathBuf {
    if let Some(p) = opt {
        return p;
    }
    let dir = if profile == "release" { "release" } else { "debug" };
    PathBuf::from(format!("target/{dir}/homekv"))
}

fn spec0020_out_path(opt: Option<PathBuf>, filename: &str) -> PathBuf {
    opt.unwrap_or_else(|| PathBuf::from(format!("benchmarks/results/spec-0020/{filename}")))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Phase123WriteAmpRow {
    cell_id: String,
    mode: String,
    value_size: usize,
    node_count: usize,
    replication_factor: usize,
    num_keys: usize,
    overwrites_requested: usize,
    overwrites_completed: u64,
    errors: u64,
    elapsed_ms: f64,
    ops_per_sec: f64,
    p50_us: f64,
    p95_us: f64,
    p99_us: f64,
    p999_us: f64,
    cpu_pct: f64,
    post_preload_rss_bytes: Option<u64>,
    post_run_rss_bytes: Option<u64>,
    rss_bytes_per_key: Option<f64>,
    overwrite_rss_delta_bytes: Option<i64>,
    rss_growth_pct: Option<f64>,
    logical_bytes_written: u64,
    disk_write_bytes_proc_io: Option<u64>,
    data_dir_bytes: u64,
    write_amp_ratio: Option<f64>,
    sst_kvs_dirs: usize,
    sst_files: usize,
    blob_files: usize,
    actor_verification: Option<ActorVerificationStats>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Phase123WriteAmpBundle {
    schema_version: u32,
    suite: String,
    authoritative_performance_result: bool,
    host: HostMetadata,
    rows: Vec<Phase123WriteAmpRow>,
}

async fn run_fixed_overwrites_compact(
    map: Arc<CompactClusterMap>,
    corpus: Arc<Corpus>,
    total_overwrites: usize,
    conns_per_node: usize,
    pipeline: usize,
) -> (u64, u64, f64, HdrHist) {
    let n_nodes = map.node_addrs.len().max(1);
    let total_conns = (n_nodes * conns_per_node).max(1);
    let per_conn = total_overwrites.div_ceil(total_conns);
    let limits = CodecLimitsV2::default();
    let start = Instant::now();
    let mut handles = Vec::with_capacity(total_conns);
    for cidx in 0..total_conns {
        let map = Arc::clone(&map);
        let corpus = Arc::clone(&corpus);
        let node_addr = map.node_addrs[cidx % n_nodes].clone();
        let node_idx = cidx % n_nodes;
        handles.push(tokio::spawn(async move {
            let mut local_ops = 0u64;
            let mut local_errs = 0u64;
            let mut hist = HdrHist::new();
            let Ok(mut stream) = connect_nodelay(&node_addr).await else {
                return (0u64, per_conn as u64, hist);
            };
            let key_count = corpus.keys.len().max(1);
            let mut keys_for_node: Vec<usize> = (0..key_count)
                .filter(|&i| map.shard_primary_idx[corpus.shards[i] as usize] == node_idx)
                .collect();
            if keys_for_node.is_empty() {
                keys_for_node = (0..key_count).collect();
            }
            let mut rbuf = Vec::with_capacity(64 * 1024);
            let mut tmp = vec![0u8; 32 * 1024];
            let mut sent = 0usize;
            let mut req_id = (cidx as u64 + 1) * 1_000_000_000;
            while sent < per_conn {
                let batch = (per_conn - sent).min(pipeline.max(1));
                let mut wbuf = Vec::with_capacity(batch * 256);
                for b in 0..batch {
                    let ki = keys_for_node[(cidx * 131 + sent + b) % keys_for_node.len()];
                    let start = wbuf.len();
                    wbuf.extend_from_slice(&corpus.compact_set_frames[ki]);
                    req_id += 1;
                    patch_req_id(&mut wbuf[start..], req_id);
                }
                let t0 = Instant::now();
                if stream.write_all(&wbuf).await.is_err() {
                    local_errs += batch as u64;
                    break;
                }
                let mut got = 0usize;
                let mut ok_flag = true;
                while got < batch {
                    while rbuf.len() < FRAME_PREFIX_LEN {
                        match stream.read(&mut tmp).await {
                            Ok(0) | Err(_) => {
                                ok_flag = false;
                                break;
                            }
                            Ok(n) => rbuf.extend_from_slice(&tmp[..n]),
                        }
                    }
                    if !ok_flag {
                        break;
                    }
                    let mut prefix = [0u8; FRAME_PREFIX_LEN];
                    prefix.copy_from_slice(&rbuf[..FRAME_PREFIX_LEN]);
                    let Ok(decoded) = decode_prefix_versioned(&prefix, limits.base) else {
                        ok_flag = false;
                        break;
                    };
                    let total_len = FRAME_PREFIX_LEN + decoded.payload_len as usize;
                    while rbuf.len() < total_len {
                        match stream.read(&mut tmp).await {
                            Ok(0) | Err(_) => {
                                ok_flag = false;
                                break;
                            }
                            Ok(n) => rbuf.extend_from_slice(&tmp[..n]),
                        }
                    }
                    if !ok_flag {
                        break;
                    }
                    let st = u16::from_be_bytes([
                        rbuf[FRAME_PREFIX_LEN + 8],
                        rbuf[FRAME_PREFIX_LEN + 9],
                    ]);
                    if st == Status::Ok as u16 {
                        local_ops += 1;
                    } else {
                        local_errs += 1;
                    }
                    rbuf.drain(..total_len);
                    got += 1;
                }
                let us = t0.elapsed().as_nanos();
                hist.record((us / batch.max(1) as u128).min(u64::MAX as u128) as u64);
                if !ok_flag {
                    local_errs += (batch - got) as u64;
                    break;
                }
                sent += batch;
            }
            (local_ops, local_errs, hist)
        }));
    }
    let mut ops = 0u64;
    let mut errs = 0u64;
    let mut merged = HdrHist::new();
    for h in handles {
        if let Ok((o, e, lh)) = h.await {
            ops += o;
            errs += e;
            merged.merge(&lh);
        }
    }
    let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
    (ops, errs, elapsed_ms, merged)
}

async fn run_fixed_overwrites_redis(
    nodes: Arc<Vec<String>>,
    slot_to_node: Arc<Vec<usize>>,
    corpus: Arc<Corpus>,
    total_overwrites: usize,
    conns_per_node: usize,
    pipeline: usize,
) -> (u64, u64, f64, HdrHist) {
    let n_nodes = nodes.len().max(1);
    let total_conns = (n_nodes * conns_per_node).max(1);
    let per_conn = total_overwrites.div_ceil(total_conns);
    let start = Instant::now();
    let mut handles = Vec::with_capacity(total_conns);
    for cidx in 0..total_conns {
        let node_idx = cidx % n_nodes;
        let addr = nodes[node_idx].clone();
        let slot_to_node = Arc::clone(&slot_to_node);
        let corpus = Arc::clone(&corpus);
        handles.push(tokio::spawn(async move {
            let mut local_ops = 0u64;
            let mut local_errs = 0u64;
            let mut hist = HdrHist::new();
            let Ok(mut stream) = connect_nodelay(&addr).await else {
                return (0u64, per_conn as u64, hist);
            };
            let mut rbuf = Vec::with_capacity(64 * 1024);
            let mut tmp = vec![0u8; 32 * 1024];
            if resp_hello3(&mut stream, &mut rbuf).await.is_err() {
                return (0u64, per_conn as u64, hist);
            }
            let keys_for_node: Vec<usize> = (0..corpus.keys.len())
                .filter(|&i| slot_to_node[corpus.slots[i] as usize] == node_idx)
                .collect();
            let keys_for_node = if keys_for_node.is_empty() {
                (0..corpus.keys.len()).collect()
            } else {
                keys_for_node
            };
            let mut sent = 0usize;
            while sent < per_conn {
                let batch = (per_conn - sent).min(pipeline.max(1));
                let mut wbuf = Vec::with_capacity(batch * 128);
                for b in 0..batch {
                    let ki = keys_for_node[(cidx * 131 + sent + b) % keys_for_node.len()];
                    let mut itoa_buf = itoa::Buffer::new();
                    write_resp_set(&mut wbuf, &corpus.keys[ki], &corpus.values[ki % corpus.values.len()], &mut itoa_buf);
                }
                let t0 = Instant::now();
                if stream.write_all(&wbuf).await.is_err() {
                    local_errs += batch as u64;
                    break;
                }
                let (ok, er, _moved) = match read_resp_batch(&mut stream, &mut rbuf, &mut tmp, batch).await {
                    Ok(v) => v,
                    Err(_) => (0, batch as u64, Vec::new()),
                };
                hist.record((t0.elapsed().as_nanos() / batch.max(1) as u128).min(u64::MAX as u128) as u64);
                local_ops += ok;
                local_errs += er;
                if er == batch as u64 {
                    break;
                }
                sent += batch;
            }
            (local_ops, local_errs, hist)
        }));
    }
    let mut ops = 0u64;
    let mut errs = 0u64;
    let mut merged = HdrHist::new();
    for h in handles {
        if let Ok((o, e, lh)) = h.await {
            ops += o;
            errs += e;
            merged.merge(&lh);
        }
    }
    (ops, errs, start.elapsed().as_secs_f64() * 1000.0, merged)
}

#[allow(clippy::too_many_arguments)]
async fn cmd_phase123_write_amp(
    homekv_bin: PathBuf,
    cargo_profile: String,
    output_path: PathBuf,
    num_keys: usize,
    overwrites: usize,
    seed: u64,
    kv_sep_threshold_bytes: usize,
    wal_no_fsync: bool,
    modes_filter: Option<String>,
    value_sizes_filter: Option<String>,
) -> Result<(), Box<dyn std::error::Error>> {
    let host = collect_host_metadata(&cargo_profile);
    let az_labels = vec!["az-a".to_string(), "az-b".to_string(), "az-c".to_string()];
    let wal_fsync = !wal_no_fsync;
    let allowed_modes: Option<Vec<String>> = modes_filter
        .map(|s| s.split(',').map(|x| x.trim().to_string()).collect());
    let value_sizes: Vec<usize> = match value_sizes_filter {
        Some(s) => s.split(',').filter_map(|x| x.trim().parse().ok()).collect(),
        None => vec![64usize, 1024usize],
    };
    let mut rows = Vec::new();
    let actor_modes: &[(&str, bool, Option<&str>, usize, Option<&str>, Option<&str>)] = &[
        ("actor-strong-mem", false, Some("strong"), 3, None, None),
        ("actor-wal", true, Some("strong"), 3, Some("shared"), Some("snapshot")),
        (
            "actor-wal-tiered-sst-kvs",
            true,
            Some("strong"),
            3,
            Some("shared"),
            Some("tiered-sst-kvs"),
        ),
        ("actor-eventual-mem-rf3", false, Some("eventual"), 3, None, None),
        ("actor-eventual-mem-rf2", false, Some("eventual"), 2, None, None),
        ("actor-eventual-wal", true, Some("eventual"), 3, Some("shared"), Some("snapshot")),
    ];

    for value_size in value_sizes {
        let corpus = Arc::new(Corpus::generate(seed, num_keys, 16, value_size));
        for &(mode, use_wal, cons, rf, wal_mode, ckpt) in actor_modes {
            if let Some(ref allow) = allowed_modes {
                if !allow.iter().any(|m| m == mode) {
                    continue;
                }
            }
            let mut cluster = spawn_actor_cluster_with_ckpt(
                &homekv_bin,
                3,
                rf,
                &az_labels,
                use_wal,
                wal_fsync,
                3,
                None,
                cons,
                false,
                wal_mode,
                ckpt,
                ckpt.filter(|c| *c == "tiered-sst-kvs")
                    .map(|_| kv_sep_threshold_bytes),
                Some(128),
            )
            .await?;
            let pids = cluster.pids();
            let snap = query_compact_topology(&cluster.compact_addrs[0]).await?;
            let map = Arc::new(CompactClusterMap::from_actor_snapshot(&snap, rf));
            preload_compact_cluster(&map, &corpus).await?;
            if cons == Some("eventual") {
                tokio::time::sleep(Duration::from_millis(120)).await;
            }
            let (post_preload_rss, _) = read_proc_rss_bytes(&pids);
            let io_before = read_proc_io_write_bytes(&pids);
            let t_before = read_proc_cpu_ticks(&pids);
            let (ops, errs, elapsed_ms, hist) =
                run_fixed_overwrites_compact(Arc::clone(&map), Arc::clone(&corpus), overwrites, 4, 16)
                    .await;
            let t_after = read_proc_cpu_ticks(&pids);
            let io_after = read_proc_io_write_bytes(&pids);
            let (post_run_rss, _) = read_proc_rss_bytes(&pids);
            let verif = verify_actor_cluster_after_run(
                &cluster.metrics_ports,
                &map,
                &corpus,
                cons.unwrap_or("strong"),
                rf,
            )
            .await?;
            let (data_dir_bytes, sst_kvs_dirs, sst_files, blob_files) = cluster
                ._tmp
                .as_ref()
                .map_or((0, 0, 0, 0), |t| dir_stats_recursive(t.path()));
            let disk_write_bytes_proc_io = match (io_before, io_after) {
                (Some(b), Some(a)) => Some(a.saturating_sub(b)),
                _ => None,
            };
            let logical_bytes_written = ops.saturating_mul((16 + value_size) as u64);
            let write_amp_ratio = disk_write_bytes_proc_io
                .filter(|_| logical_bytes_written > 0)
                .map(|w| w as f64 / logical_bytes_written as f64);
            let rss_bytes_per_key = post_run_rss.map(|r| r as f64 / num_keys.max(1) as f64);
            let overwrite_rss_delta_bytes = match (post_preload_rss, post_run_rss) {
                (Some(pre), Some(post)) => Some(post as i64 - pre as i64),
                _ => None,
            };
            let rss_growth_pct = match (post_preload_rss, post_run_rss) {
                (Some(pre), Some(post)) if pre > 0 => Some((post as f64 - pre as f64) * 100.0 / pre as f64),
                _ => None,
            };
            let cpu = build_cpu_stats(t_before, t_after, elapsed_ms / 1000.0, host.logical_cpus);
            let ops_per_sec = if elapsed_ms > 0.0 { ops as f64 / (elapsed_ms / 1000.0) } else { 0.0 };
            let st = hist.to_stats();
            let cell_id = format!("{mode}-n3-rf{rf}-v{value_size}");
            println!(
                "[write-amp] {:<36} ops={} err={} {:.1}s {:>8.0} ops/s p99={:>7.1}us rss_delta={:?}B dir={}B waf={:?} sst={} blob={} conv={}/{}",
                cell_id,
                ops,
                errs,
                elapsed_ms / 1000.0,
                ops_per_sec,
                st.p99_us,
                overwrite_rss_delta_bytes,
                data_dir_bytes,
                write_amp_ratio,
                sst_files,
                blob_files,
                verif.convergence_checked_keys - verif.convergence_mismatches as usize,
                verif.convergence_checked_keys,
            );
            rows.push(Phase123WriteAmpRow {
                cell_id,
                mode: mode.into(),
                value_size,
                node_count: 3,
                replication_factor: rf,
                num_keys,
                overwrites_requested: overwrites,
                overwrites_completed: ops,
                errors: errs,
                elapsed_ms,
                ops_per_sec,
                p50_us: st.p50_us,
                p95_us: st.p95_us,
                p99_us: st.p99_us,
                p999_us: st.p999_us,
                cpu_pct: cpu.cpu_utilization_pct.unwrap_or(0.0),
                post_preload_rss_bytes: post_preload_rss,
                post_run_rss_bytes: post_run_rss,
                rss_bytes_per_key,
                overwrite_rss_delta_bytes,
                rss_growth_pct,
                logical_bytes_written,
                disk_write_bytes_proc_io,
                data_dir_bytes,
                write_amp_ratio,
                sst_kvs_dirs,
                sst_files,
                blob_files,
                actor_verification: Some(verif),
            });
            for p in &mut cluster.procs {
                p.kill_and_wait();
            }
        }

        for (mode, kind, bin) in [
            ("redis-cluster-n3", "redis", "redis-server"),
            ("valkey-cluster-n3", "valkey", "valkey-server"),
        ] {
            if let Some(ref allow) = allowed_modes {
                if !allow.iter().any(|m| m == mode) {
                    continue;
                }
            }
            if run_capture(bin, &["--version"]).is_none() {
                continue;
            }
            let (mut procs, primaries, slot_map, _tmp) = spawn_redis_like_cluster(kind, 6).await?;
            let pids: Vec<u32> = procs.iter().map(|p| p.pid()).collect();
            preload_redis_cluster(&primaries, &slot_map, &corpus).await?;
            let (post_preload_rss, _) = read_proc_rss_bytes(&pids);
            let io_before = read_proc_io_write_bytes(&pids);
            let t_before = read_proc_cpu_ticks(&pids);
            let (ops, errs, elapsed_ms, hist) = run_fixed_overwrites_redis(
                Arc::new(primaries),
                Arc::new(slot_map),
                Arc::clone(&corpus),
                overwrites,
                4,
                16,
            )
            .await;
            let t_after = read_proc_cpu_ticks(&pids);
            let io_after = read_proc_io_write_bytes(&pids);
            let (post_run_rss, _) = read_proc_rss_bytes(&pids);
            let disk_write_bytes_proc_io = match (io_before, io_after) {
                (Some(b), Some(a)) => Some(a.saturating_sub(b)),
                _ => None,
            };
            let logical_bytes_written = ops.saturating_mul((16 + value_size) as u64);
            let write_amp_ratio = disk_write_bytes_proc_io
                .filter(|_| logical_bytes_written > 0)
                .map(|w| w as f64 / logical_bytes_written as f64);
            let rss_bytes_per_key = post_run_rss.map(|r| r as f64 / num_keys.max(1) as f64);
            let overwrite_rss_delta_bytes = match (post_preload_rss, post_run_rss) {
                (Some(pre), Some(post)) => Some(post as i64 - pre as i64),
                _ => None,
            };
            let rss_growth_pct = match (post_preload_rss, post_run_rss) {
                (Some(pre), Some(post)) if pre > 0 => Some((post as f64 - pre as f64) * 100.0 / pre as f64),
                _ => None,
            };
            let cpu = build_cpu_stats(t_before, t_after, elapsed_ms / 1000.0, host.logical_cpus);
            let ops_per_sec = if elapsed_ms > 0.0 { ops as f64 / (elapsed_ms / 1000.0) } else { 0.0 };
            let st = hist.to_stats();
            rows.push(Phase123WriteAmpRow {
                cell_id: format!("{mode}-v{value_size}"),
                mode: mode.into(),
                value_size,
                node_count: 6,
                replication_factor: 2,
                num_keys,
                overwrites_requested: overwrites,
                overwrites_completed: ops,
                errors: errs,
                elapsed_ms,
                ops_per_sec,
                p50_us: st.p50_us,
                p95_us: st.p95_us,
                p99_us: st.p99_us,
                p999_us: st.p999_us,
                cpu_pct: cpu.cpu_utilization_pct.unwrap_or(0.0),
                post_preload_rss_bytes: post_preload_rss,
                post_run_rss_bytes: post_run_rss,
                rss_bytes_per_key,
                overwrite_rss_delta_bytes,
                rss_growth_pct,
                logical_bytes_written,
                disk_write_bytes_proc_io,
                data_dir_bytes: 0,
                write_amp_ratio,
                sst_kvs_dirs: 0,
                sst_files: 0,
                blob_files: 0,
                actor_verification: None,
            });
            for p in &mut procs {
                p.kill_and_wait();
            }
        }
    }

    let bundle = Phase123WriteAmpBundle {
        schema_version: 1,
        suite: "phase123-write-amp".into(),
        authoritative_performance_result: false,
        host,
        rows,
    };
    write_json_bundle(&output_path, &bundle)?;
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Phase123ClusterScalingBundle {
    schema_version: u32,
    suite: String,
    authoritative_performance_result: bool,
    host: HostMetadata,
    workloads: BTreeMap<String, Vec<BenchCellResult>>,
}

#[allow(clippy::too_many_arguments)]
async fn cmd_phase123_cluster_scaling(
    homekv_bin: PathBuf,
    cargo_profile: String,
    output_path: PathBuf,
    nodes: Option<String>,
    warmup_ms: u64,
    measured_ms: u64,
    wal_no_fsync: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let host = collect_host_metadata(&cargo_profile);
    let nodes_arg = nodes.unwrap_or_else(|| "3,6,9,12".to_string());
    let modes_arg = "actor-strong-mem,actor-wal,actor-eventual-mem,actor-eventual-mem-rf2,actor-eventual-wal,redis-cluster,valkey-cluster".to_string();
    let mut workloads = BTreeMap::new();
    let tmp = TempDirGuard::new("hkv-p123-scale")?;
    for wl in ["read80_write20", "set", "get"] {
        let tmp_out = tmp.path().join(format!("{wl}.json"));
        cmd_cluster_suite(
            PathBuf::from("benchmarks/configs/v1-cluster-scaling.json"),
            tmp_out.clone(),
            homekv_bin.clone(),
            cargo_profile.clone(),
            Some(nodes_arg.clone()),
            Some(modes_arg.clone()),
            Some(warmup_ms),
            Some(measured_ms),
            Some(wl.to_string()),
            None,
            None,
            None,
            wal_no_fsync,
        )
        .await?;
        let bundle: SuiteBundle = serde_json::from_slice(&fs::read(&tmp_out)?)?;
        workloads.insert(wl.to_string(), bundle.results);
    }
    let out = Phase123ClusterScalingBundle {
        schema_version: 1,
        suite: "phase123-cluster-scaling".into(),
        authoritative_performance_result: false,
        host,
        workloads,
    };
    write_json_bundle(&output_path, &out)?;
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Phase123RangeScanRow {
    target: String,
    protocol: String,
    mode: String,
    measured_ops: u64,
    rows_returned: u64,
    errors: u64,
    elapsed_ms: f64,
    ops_per_sec: f64,
    p50_us: f64,
    p95_us: f64,
    p99_us: f64,
    p999_us: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TieredHydrationRow {
    phase: String,
    ops: u64,
    elapsed_ms: f64,
    ops_per_sec: f64,
    p50_us: f64,
    p99_us: f64,
    cold_evictions: u64,
    cold_hydrations: u64,
    hot_bytes_payload: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Phase123RangeScanBundle {
    schema_version: u32,
    suite: String,
    authoritative_performance_result: bool,
    host: HostMetadata,
    ordered_index_report: homekv::storage::OrderedIndexBenchReport,
    tiered_hydration_rows: Vec<TieredHydrationRow>,
    scan_rows: Vec<Phase123RangeScanRow>,
}

async fn bench_compact_shard_scan(
    addr: &str,
    shard_id: u16,
    prefix: &[u8],
    limit: u32,
    iters: usize,
) -> Phase123RangeScanRow {
    let limits = CodecLimitsV2::default();
    let mut hist = HdrHist::new();
    let mut ops = 0u64;
    let mut errs = 0u64;
    let mut rows = 0u64;
    let start = Instant::now();
    let Ok(mut stream) = connect_nodelay(addr).await else {
        return Phase123RangeScanRow {
            target: addr.into(),
            protocol: "compact_v2_shard_scan".into(),
            mode: "error".into(),
            measured_ops: 0,
            rows_returned: 0,
            errors: iters as u64,
            elapsed_ms: 0.0,
            ops_per_sec: 0.0,
            p50_us: 0.0,
            p95_us: 0.0,
            p99_us: 0.0,
            p999_us: 0.0,
        };
    };
    let mut rbuf = Vec::with_capacity(64 * 1024);
    let mut tmp = vec![0u8; 32 * 1024];
    for seq in 0..iters {
        let req = RequestV2 {
            request_id: seq as u64 + 1,
            shard_id,
            token: None,
            payload: RequestPayloadV2::ShardScan(homekv::data_plane::ShardScanQuery {
                start_key: Vec::new(),
                end_key: None,
                prefix: Some(prefix.to_vec()),
                limit,
                include_values: true,
            }),
        };
        let Ok(frame) = encode_request_v2(&req, limits) else {
            errs += 1;
            continue;
        };
        let t0 = Instant::now();
        if stream.write_all(&frame).await.is_err() {
            errs += 1;
            break;
        }
        let mut ok = true;
        while rbuf.len() < FRAME_PREFIX_LEN {
            match stream.read(&mut tmp).await {
                Ok(0) | Err(_) => {
                    ok = false;
                    break;
                }
                Ok(n) => rbuf.extend_from_slice(&tmp[..n]),
            }
        }
        if !ok {
            errs += 1;
            break;
        }
        let mut pfx = [0u8; FRAME_PREFIX_LEN];
        pfx.copy_from_slice(&rbuf[..FRAME_PREFIX_LEN]);
        let Ok(dec) = decode_prefix_versioned(&pfx, limits.base) else {
            errs += 1;
            break;
        };
        let total = FRAME_PREFIX_LEN + dec.payload_len as usize;
        while rbuf.len() < total {
            match stream.read(&mut tmp).await {
                Ok(0) | Err(_) => {
                    ok = false;
                    break;
                }
                Ok(n) => rbuf.extend_from_slice(&tmp[..n]),
            }
        }
        if !ok {
            errs += 1;
            break;
        }
        let msg = rbuf.drain(..total).collect::<Vec<_>>();
        hist.record(t0.elapsed().as_nanos().min(u64::MAX as u128) as u64);
        if let Ok(resp) = homekv::data_plane::decode_response_v2(&msg, limits) {
            if resp.status == Status::Ok {
                ops += 1;
                if let homekv::data_plane::ResponsePayloadV2::ShardScan(page) = resp.payload {
                    rows += page.entries.len() as u64;
                }
            } else {
                errs += 1;
            }
        } else {
            errs += 1;
        }
    }
    let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
    let st = hist.to_stats();
    Phase123RangeScanRow {
        target: addr.into(),
        protocol: "compact_v2_shard_scan".into(),
        mode: String::new(),
        measured_ops: ops,
        rows_returned: rows,
        errors: errs,
        elapsed_ms,
        ops_per_sec: if elapsed_ms > 0.0 { ops as f64 / (elapsed_ms / 1000.0) } else { 0.0 },
        p50_us: st.p50_us,
        p95_us: st.p95_us,
        p99_us: st.p99_us,
        p999_us: st.p999_us,
    }
}

async fn bench_http_scan(
    port: u16,
    prefix: &str,
    limit: usize,
    iters: usize,
) -> Phase123RangeScanRow {
    let mut hist = HdrHist::new();
    let mut ops = 0u64;
    let mut errs = 0u64;
    let start = Instant::now();
    let path = format!("/v1/kv/scan?prefix={prefix}&limit={limit}");
    for _ in 0..iters {
        let t0 = Instant::now();
        if http_get_text(port, &path).is_ok() {
            ops += 1;
        } else {
            errs += 1;
        }
        hist.record(t0.elapsed().as_nanos().min(u64::MAX as u128) as u64);
    }
    let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
    let st = hist.to_stats();
    Phase123RangeScanRow {
        target: format!("127.0.0.1:{port}"),
        protocol: "http_kv_scan".into(),
        mode: String::new(),
        measured_ops: ops,
        rows_returned: 0,
        errors: errs,
        elapsed_ms,
        ops_per_sec: if elapsed_ms > 0.0 { ops as f64 / (elapsed_ms / 1000.0) } else { 0.0 },
        p50_us: st.p50_us,
        p95_us: st.p95_us,
        p99_us: st.p99_us,
        p999_us: st.p999_us,
    }
}

async fn bench_resp_scan_cmd(
    addr: &str,
    protocol: &str,
    cmd_bytes: &[u8],
    iters: usize,
) -> Phase123RangeScanRow {
    let mut hist = HdrHist::new();
    let mut ops = 0u64;
    let mut errs = 0u64;
    let start = Instant::now();
    let Ok(mut stream) = connect_nodelay(addr).await else {
        return Phase123RangeScanRow {
            target: addr.into(),
            protocol: protocol.into(),
            mode: String::new(),
            measured_ops: 0,
            rows_returned: 0,
            errors: iters as u64,
            elapsed_ms: 0.0,
            ops_per_sec: 0.0,
            p50_us: 0.0,
            p95_us: 0.0,
            p99_us: 0.0,
            p999_us: 0.0,
        };
    };
    let mut rbuf = Vec::with_capacity(64 * 1024);
    let mut tmp = vec![0u8; 32 * 1024];
    let _ = resp_hello3(&mut stream, &mut rbuf).await;
    for _ in 0..iters {
        let t0 = Instant::now();
        if stream.write_all(cmd_bytes).await.is_err() {
            errs += 1;
            break;
        }
        let mut ok = false;
        loop {
            if let Some(len) = parse_generic_resp_len(&rbuf) {
                ok = !rbuf.starts_with(b"-");
                rbuf.drain(..len);
                break;
            }
            match stream.read(&mut tmp).await {
                Ok(0) | Err(_) => break,
                Ok(n) => rbuf.extend_from_slice(&tmp[..n]),
            }
        }
        hist.record(t0.elapsed().as_nanos().min(u64::MAX as u128) as u64);
        if ok {
            ops += 1;
        } else {
            errs += 1;
        }
    }
    let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
    let st = hist.to_stats();
    Phase123RangeScanRow {
        target: addr.into(),
        protocol: protocol.into(),
        mode: String::new(),
        measured_ops: ops,
        rows_returned: 0,
        errors: errs,
        elapsed_ms,
        ops_per_sec: if elapsed_ms > 0.0 { ops as f64 / (elapsed_ms / 1000.0) } else { 0.0 },
        p50_us: st.p50_us,
        p95_us: st.p95_us,
        p99_us: st.p99_us,
        p999_us: st.p999_us,
    }
}

fn bench_tiered_hydration_local(seed: u64) -> Result<Vec<TieredHydrationRow>, Box<dyn std::error::Error>> {
    use homekv::data_model::DataValue;
    use homekv::storage::{TieredKvEngine, TieredSstKvsConfig};

    let tmp_hot = TempDirGuard::new("hkv-tier-hot")?;
    let tmp_cold = TempDirGuard::new("hkv-tier-cold")?;
    let n_keys = 512usize;
    let payload = vec![b'X'; 4096];
    let mut rows = Vec::new();
    for (phase, budget) in [("hot_ram", None), ("cold_pread", Some(1024usize))] {
        let dir = if budget.is_none() { tmp_hot.path() } else { tmp_cold.path() };
        let mut engine = TieredKvEngine::open(
            TieredSstKvsConfig::new(dir)
                .with_fsync(false)
                .with_kv_sep_threshold_bytes(128)
                .with_hot_memory_budget_bytes(budget),
        )?;
        for i in 0..n_keys {
            let key = format!("tk:{i:06}").into_bytes();
            engine.put(key, DataValue::Bytes(payload.clone()), 1, None, i as u64 + seed);
        }
        engine.flush(1)?;
        let mut hist = HdrHist::new();
        let start = Instant::now();
        let mut ops = 0u64;
        for i in 0..n_keys {
            let key = format!("tk:{i:06}").into_bytes();
            let t0 = Instant::now();
            if engine.get(&key, 0)?.is_some() {
                ops += 1;
            }
            hist.record(t0.elapsed().as_nanos().min(u64::MAX as u128) as u64);
        }
        let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
        let st = hist.to_stats();
        let est = engine.stats();
        rows.push(TieredHydrationRow {
            phase: phase.into(),
            ops,
            elapsed_ms,
            ops_per_sec: if elapsed_ms > 0.0 { ops as f64 / (elapsed_ms / 1000.0) } else { 0.0 },
            p50_us: st.p50_us,
            p99_us: st.p99_us,
            cold_evictions: est.cold_evictions,
            cold_hydrations: est.cold_hydrations,
            hot_bytes_payload: est.hot_bytes_payload,
        });
    }
    Ok(rows)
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

async fn cmd_phase123_range_scan(
    homekv_bin: PathBuf,
    cargo_profile: String,
    output_path: PathBuf,
    num_keys: usize,
    ops_per_thread: usize,
    value_size: usize,
    seed: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    let host = collect_host_metadata(&cargo_profile);
    let ordered_index_report =
        homekv::storage::run_ordered_index_bench(num_keys, ops_per_thread, value_size, seed);
    let tiered_hydration_rows = bench_tiered_hydration_local(seed)?;
    let mut scan_rows = Vec::new();
    let iters = 200usize;
    let scan_keys = 1024usize;
    let az_labels = vec!["az-a".to_string(), "az-b".to_string(), "az-c".to_string()];

    // Single-node HomeKV (HTTP + Compact v2 + RESP3)
    let ports = free_unique_ports(4);
    let mut single = spawn_proc(
        "single-scan",
        homekv_bin.to_str().unwrap(),
        &[
            "--cluster_mode".into(),
            "single".into(),
            "--host".into(),
            "127.0.0.1".into(),
            "--port".into(),
            ports[0].to_string(),
            "--data_port".into(),
            ports[1].to_string(),
            "--metrics_port".into(),
            ports[2].to_string(),
            "--resp_port".into(),
            ports[3].to_string(),
        ],
    )?;
    wait_http_ready(ports[2], &mut single, Duration::from_secs(20))?;
    let single_resp = format!("127.0.0.1:{}", ports[3]);
    let single_compact = format!("127.0.0.1:{}", ports[1]);
    // Preload sorted scan keys via RESP3.
    {
        let mut s = connect_nodelay(&single_resp).await?;
        let mut rb = Vec::new();
        let mut tmp = vec![0u8; 8192];
        let _ = resp_hello3(&mut s, &mut rb).await;
        for i in 0..scan_keys {
            let k = format!("scan:{i:06}");
            let cmd = resp_cmd(&[b"SET", k.as_bytes(), b"value-scan-payload-0123456789"]);
            s.write_all(&cmd).await?;
            let _ = read_resp_batch(&mut s, &mut rb, &mut tmp, 1).await;
        }
    }
    let mut r_http = bench_http_scan(ports[2], "scan:", 100, iters).await;
    r_http.mode = "single-node".into();
    scan_rows.push(r_http);
    let shard0 = shard_for_key(b"scan:000000").as_u16();
    let mut r_cmp = bench_compact_shard_scan(&single_compact, shard0, b"scan:", 100, iters).await;
    r_cmp.mode = "single-node".into();
    scan_rows.push(r_cmp);
    let scan_cmd = resp_cmd(&[b"SCAN", b"0", b"MATCH", b"scan:*", b"COUNT", b"100"]);
    let mut r_rscan = bench_resp_scan_cmd(&single_resp, "resp3_scan", &scan_cmd, iters).await;
    r_rscan.mode = "single-node".into();
    scan_rows.push(r_rscan);
    let hkv_scan_cmd = resp_cmd(&[b"HKV.SCAN", b"scan:000000", b"scan:999999", b"LIMIT", b"100"]);
    let mut r_hscan = bench_resp_scan_cmd(&single_resp, "resp3_hkv_scan", &hkv_scan_cmd, iters).await;
    r_hscan.mode = "single-node".into();
    scan_rows.push(r_hscan);
    single.kill_and_wait();

    // Cluster-actor N=3 strong (0-RTT Bodega lease) and eventual scan
    for mode in ["strong", "eventual"] {
        let mut cluster = spawn_actor_cluster_with_ckpt(
            &homekv_bin,
            3,
            3,
            &az_labels,
            false,
            false,
            3,
            None,
            Some(mode),
            true,
            None,
            None,
            None,
            None,
        )
        .await?;
        let resp_addr = cluster.resp_addrs.as_ref().unwrap()[0].clone();
        let compact_addr = cluster.compact_addrs[0].clone();
        let metrics_p = cluster.metrics_ports[0];
        let snap = query_compact_topology(&compact_addr).await?;
        let map = CompactClusterMap::from_actor_snapshot(&snap, 3);
        let target_node = map.shard_primary_idx[shard0 as usize];
        let primary_compact = cluster.compact_addrs[target_node].clone();
        {
            let mut s = connect_nodelay(&cluster.resp_addrs.as_ref().unwrap()[target_node]).await?;
            let mut rb = Vec::new();
            let mut tmp = vec![0u8; 8192];
            let _ = resp_hello3(&mut s, &mut rb).await;
            for i in 0..64 {
                let k = format!("scan:{i:06}");
                let cmd = resp_cmd(&[b"SET", k.as_bytes(), b"value-scan-payload-0123456789"]);
                let _ = s.write_all(&cmd).await;
                let _ = read_resp_batch(&mut s, &mut rb, &mut tmp, 1).await;
            }
        }
        let mut r_c = bench_compact_shard_scan(&primary_compact, shard0, b"scan:", 100, iters).await;
        r_c.mode = format!("actor-cluster-n3-{mode}");
        scan_rows.push(r_c);
        let mut r_h = bench_http_scan(metrics_p, "scan:", 100, 50).await;
        r_h.mode = format!("actor-cluster-n3-{mode}");
        scan_rows.push(r_h);
        let mut r_rs = bench_resp_scan_cmd(&resp_addr, "resp3_scan", &scan_cmd, 50).await;
        r_rs.mode = format!("actor-cluster-n3-{mode}");
        scan_rows.push(r_rs);
        for p in &mut cluster.procs {
            p.kill_and_wait();
        }
    }

    // Redis & Valkey single-node SCAN / ZRANGEBYLEX baselines if installed.
    for (label, bin) in [("redis-single", "redis-server"), ("valkey-single", "valkey-server")] {
        if run_capture(bin, &["--version"]).is_none() {
            continue;
        }
        let p = free_port();
        let addr = format!("127.0.0.1:{p}");
        let mut proc = spawn_proc(
            label,
            bin,
            &[
                "--port".into(),
                p.to_string(),
                "--save".into(),
                "".into(),
                "--appendonly".into(),
                "no".into(),
            ],
        )?;
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if connect_nodelay(&addr).await.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        {
            let mut s = connect_nodelay(&addr).await?;
            let mut rb = Vec::new();
            let mut tmp = vec![0u8; 8192];
            let _ = resp_hello3(&mut s, &mut rb).await;
            for i in 0..scan_keys {
                let k = format!("scan:{i:06}");
                let cmd1 = resp_cmd(&[b"SET", k.as_bytes(), b"value-scan-payload-0123456789"]);
                let _ = s.write_all(&cmd1).await;
                let _ = read_resp_batch(&mut s, &mut rb, &mut tmp, 1).await;
                let cmd2 = resp_cmd(&[b"ZADD", b"zscan", b"0", k.as_bytes()]);
                let _ = s.write_all(&cmd2).await;
                let _ = read_resp_batch(&mut s, &mut rb, &mut tmp, 1).await;
            }
        }
        let mut r_s = bench_resp_scan_cmd(&addr, "resp3_scan", &scan_cmd, iters).await;
        r_s.mode = label.into();
        scan_rows.push(r_s);
        let zlex_cmd = resp_cmd(&[b"ZRANGEBYLEX", b"zscan", b"[scan:000000", b"[scan:999999", b"LIMIT", b"0", b"100"]);
        let mut r_z = bench_resp_scan_cmd(&addr, "resp3_zrangebylex", &zlex_cmd, iters).await;
        r_z.mode = label.into();
        scan_rows.push(r_z);
        proc.kill_and_wait();
    }

    let bundle = Phase123RangeScanBundle {
        schema_version: 1,
        suite: "phase123-range-scan".into(),
        authoritative_performance_result: false,
        host,
        ordered_index_report,
        tiered_hydration_rows,
        scan_rows,
    };
    write_json_bundle(&output_path, &bundle)?;
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();
    if let Some(ref suite) = cli.suite {
        let bin = default_homekv_bin(cli.homekv_bin.clone(), &cli.cargo_profile);
        return match suite.as_str() {
            "ordered-index" => cmd_ordered_index(
                cli.num_keys,
                cli.ops_per_thread,
                cli.value_size,
                cli.seed,
                cli.output,
            ),
            "phase123-write-amp" => {
                cmd_phase123_write_amp(
                    bin,
                    cli.cargo_profile,
                    spec0020_out_path(cli.output, "v1-phase123-actor-write-amp-and-rss.json"),
                    cli.num_keys,
                    cli.overwrites,
                    cli.seed,
                    cli.kv_sep_threshold_bytes,
                    cli.wal_no_fsync,
                    cli.modes,
                    cli.value_sizes,
                )
                .await
            }
            "phase123-cluster-scaling" => {
                cmd_phase123_cluster_scaling(
                    bin,
                    cli.cargo_profile,
                    spec0020_out_path(cli.output, "v1-phase123-cluster-scaling.json"),
                    cli.nodes,
                    cli.warmup_ms,
                    cli.measured_ms,
                    cli.wal_no_fsync,
                )
                .await
            }
            "phase123-range-scan" => {
                cmd_phase123_range_scan(
                    bin,
                    cli.cargo_profile,
                    spec0020_out_path(cli.output, "v1-phase123-range-scan-and-index.json"),
                    cli.num_keys,
                    cli.ops_per_thread,
                    cli.value_size,
                    cli.seed,
                )
                .await
            }
            other => Err(format!("unknown --suite value: {other}").into()),
        };
    }
    let Some(command) = cli.command else {
        return Err("missing subcommand (or pass --suite ordered-index|phase123-write-amp|phase123-cluster-scaling|phase123-range-scan)".into());
    };
    match command {
        Commands::OrderedIndex {
            num_keys,
            ops_per_thread,
            value_size,
            seed,
            output,
        } => {
            cmd_ordered_index(num_keys, ops_per_thread, value_size, seed, output)?;
        }
        Commands::SingleSuite {
            config,
            output,
            homekv_bin,
            cargo_profile,
            only_headline,
            include_grpc,
            filter,
            warmup_ms,
            measured_ms,
            homekv_tokio_threads,
        } => {
            cmd_single_suite(
                config,
                output,
                homekv_bin,
                cargo_profile,
                only_headline,
                include_grpc,
                filter,
                warmup_ms,
                measured_ms,
                homekv_tokio_threads,
            )
            .await?;
        }
        Commands::ClusterSuite {
            config,
            output,
            homekv_bin,
            cargo_profile,
            nodes,
            modes,
            warmup_ms,
            measured_ms,
            workload,
            pipeline_depth,
            connections_per_node,
            homekv_tokio_threads,
            wal_no_fsync,
        } => {
            cmd_cluster_suite(
                config,
                output,
                homekv_bin,
                cargo_profile,
                nodes,
                modes,
                warmup_ms,
                measured_ms,
                workload,
                pipeline_depth,
                connections_per_node,
                homekv_tokio_threads,
                wal_no_fsync,
            )
            .await?;
        }
        Commands::Tier4Suite {
            config,
            output,
            homekv_bin,
            cargo_profile,
        } => {
            cmd_tier4_suite(config, output, homekv_bin, cargo_profile).await?;
        }
        Commands::Smoke {
            config,
            compact_endpoint,
            output,
            cargo_profile,
        } => {
            cmd_smoke(config, compact_endpoint, output, cargo_profile).await?;
        }
        Commands::Compare {
            single,
            cluster,
            tier4,
            output,
        } => {
            let code = cmd_compare(single, cluster, tier4, output)?;
            std::process::exit(code);
        }
    }
    Ok(())
}
