# Spec 0016 — Design

- Status: Verified (2026-12-26; see [`verification.md`](verification.md) for `#179` measured alignment and honest non-authoritative VM & review-gate disclosures)
- Requirements: [`requirements.md`](requirements.md)
- Tasks: [`tasks.md`](tasks.md)
- Verification: [`verification.md`](verification.md)

## 1. Existing Repository Grounding (`origin/main` `1544b90`)

Before designing Wave 2–4 changes, the following existing repository facts are locked:

- **Server CLI flags (`src/bin/homekv.rs:1818-1997`)**:
  - Mode selector is **`--cluster_mode {single,actor,raft}`** (not `--mode`).
  - Data plane: `--data_port` (alias `--compact_port`, default `20003`) bound via `serve_listener_v2_only_with_metrics` (strict `VERSION_V2`).
  - RESP2/RESP3 gateway: `--resp_port`, `--resp_host`, `--resp_mode {direct,proxy,cluster}` (`src/resp_gateway.rs`).
  - gRPC `homekv.v1`: `--port` (default `20001`).
  - HTTP `/v1/*` + `/healthz` + `/readyz` + `/metrics`: `--metrics_port`, `--metrics_host`.
  - `cluster-actor`: `--actor_node_id`, `--actor_bind`, `--actor_seeds`, `--actor_rf`, `--actor_region`, `--actor_zone`, `--actor_data_dir` XOR `--actor_ephemeral_memory`, `--actor_write_consistency`, `--actor_read_consistency`, `--actor_read_lease_scope`, `--actor_no_fsync`.
  - `cluster-raft`: `--raft_node_id`, `--raft_peer_bind`, `--raft_peers`, `--raft_data_peers`, `--placement_data_dir`, `--placement_shards`.
- **Cargo profiles (`Cargo.toml:270-292`)**:
  - `[profile.release]`: `lto = "thin"`, `codegen-units = 1` (authoritative benchmark & release builds).
  - `[profile.performance]`: inherits `release`, `lto = false`, `codegen-units = 256`, `incremental = true`.
  - `[profile.fast-release]`: inherits `release`, `opt-level = 2`, `codegen-units = 256`, `lto = false`, `incremental = true` (iterative profiling/tuning loop).
- **Version staging**: `symbolics/probes/release_readiness.rs:242` already accepts `"0.4.0"` or `"1.0.0"`.
- **Existing `specs/0001-homekv-v1/` contents**:
  - `specs/0001-homekv-v1/verification.md` **already exists** at `Status: Accepted` (SHA-256 `88c986361a4015e7fe82e73aa7493e96d3c659c753803d5d1e72177ae16ba772`); Wave 3 promotes it in place to `Status: Verified`.
  - `specs/0001-homekv-v1/requirements.md` is a **pinned blob** (SHA-256 `a94b090db0be61ea784e7178869d4b2a12c0f3c1c666a30826cad0e026de7e11`) and MUST remain untouched.
- **Protected boundaries**:
  - `16` modules in `symbolics/models/architecture.edn`: `raft_data_plane`, `raft_network`, `raft_transport`, `raft_storage`, `raft`, `placement`, `placement_raft`, `routing`, `movement`, `rebalance`, `placement_node`, `group_registry`, `group_runtime`, `group_transport`, `data_model`, `client`.
  - `4` pinned `requirements.md` blobs: `0001`, `0005`, `0006`, `0007`.
  - Fixed Prometheus sample counts: `SINGLE_METRICS_SERIES_COUNT = 33`, `ACTOR_METRICS_SERIES_COUNT = 61`, `RAFT_METRICS_SERIES_COUNT = 31`, `DataPlaneV2MetricsSnapshot::SERIES_COUNT = 24`, `ActorClusterMetricsSnapshot::SERIES_COUNT = 24`.
  - Current `Cargo.lock` `[[package]]` count: `330`; `symbolics/models.lisp` bounded models: `23` (becoming `24`); Z3 formal suite: `72` (`55` proofs + `6` witnesses + `11` mutants).
- **Host baseline observation**:
  - Current VM: Linux `6.18.65 x86_64`, `4` vCPUs, `15 GiB` RAM, Rust `1.100.0` (`rust-toolchain.toml`).
  - `redis-server`, `valkey-server`, `memcached`, and `perf` are **not pre-installed** on the devbox at Wave 1 time; Wave 2 documents installation/source-build steps with exact pinned versions (`7.0.15`, `7.2.14`, `1.6.24`) and enforces `authoritative_performance_result = false` unless running on dedicated pinned bare metal.

## 2. `hkvv1bench` Architecture (`src/bin/hkvv1bench.rs`)

Traces to `REQ-C4-001`, `REQ-C4-002`, `REQ-C4-003`.

```text
benchmarks/configs/v1-*.json
           |
           v
  +------------------+     deterministic seed + corpus generator
  |   hkvv1bench     |---> uniform / Zipf(s=0.99) key schedule
  | (Tokio multi-    |     16B/64B | 16B/256B | 32B/1KiB
  |  thread driver)  |     100% GET | 100% SET | 80/20 | 95/5
  +------------------+
    |    |     |    |
    |    |     |    +---> homekv.v1 gRPC (--port, Tonic channel)
    |    |     +--------> Memcached ASCII (pipelined get/set)
    |    +--------------> RESP2/RESP3 (HELLO 2|3, pipelined, -MOVED table)
    +-------------------> Compact Data Plane v2 (VERSION_V2 only, pipelined)
           |
           v
  In-tree HDR nanosecond histogram (p50/p95/p99/p99.9, zero trimming)
  + /proc/<pid>/status (VmRSS, bytes/key) + /proc/<pid>/stat (CPU util)
  + Environment probe (authoritative_performance_result fail-closed)
           |
           v
  JSON result bundle + SHA-256 digest + comparative gate exit code
```

### Key Design Decisions
1. **Zero new Cargo dependencies**: implement a compact fixed-precision log-linear nanosecond histogram in-tree (4 sub-buckets/decade or 64 linear bins per power-of-two exponent, <= 1% relative error across `1 ns`..`60 s`) using only `std`, `tokio`, `bytes`, `memchr`, `itoa`, `rand`, `serde`, `serde_json`, `clap`, `tonic`, and `homekv::*`.
2. **Protocol parity & zero-overhead client driver**:
   - **Compact Data Plane v2**: pre-encoded `VERSION_V2` frame templates in reusable `BytesMut` per worker connection (`TCP_NODELAY = true`), pipeline depth `P in {1, 16, 32, 64}`, avoiding client-side bottlenecks that would mask server throughput.
   - **RESP2/RESP3**: pipelined `HELLO 3` (falling back to `HELLO 2` / RESP2 when requested) with `memchr` `\r\n` response scanner, CRC16 slot cache + automatic `-MOVED` redirect table refresh for Redis/Valkey/HomeKV Cluster mode.
   - **Memcached ASCII**: pipelined `set <k> 0 0 <len>\r\n<v>\r\n` and `get <k>\r\n` batching across persistent `TCP_NODELAY` sockets.
   - **`homekv.v1` gRPC**: `HomeKvServiceClient` over HTTP/2 (`tonic::transport::Channel`) for API-overhead contrast only (never substituted for apples-to-apples wire comparisons).
3. **Identical Pre-Generated Workload Corpus**:
   - Deterministic `SmallRng::seed_from_u64(seed)` generates exact key bytes, value bytes, op sequence (`GET`/`SET`), and Zipfian cumulative table once before warmup; all engines replay the same operation sequence and preload dataset.
   - Separate warmup phase (`warmup_ops` / `warmup_ms`) excluded from measurement; zero pause/outlier trimming during the measurement window.
4. **Telemetry & Memory Accounting**:
   - Read `/proc/<pid>/status` (`VmRSS`, `VmHWM`) before preload, post-preload, and post-measurement to compute exact `rss_bytes_per_key = (VmRSS_post_preload - VmRSS_idle) / dataset_cardinality` (plus total `VmRSS_peak`).
   - Read `/proc/<pid>/stat` (`utime + stime`) deltas divided by wall-clock elapsed time and core count for `cpu_utilization_pct` (and `cycles_per_op` when `perf stat` is permitted, else explicitly recorded as `null` with reason).
5. **Fail-Closed `authoritative_performance_result` Check**:
   - Evaluates to `true` **only if ALL hold**:
     - Running on Linux with non-virtualized DMI/hypervisor check (`/sys/class/dmi/id/sys_vendor`, `/proc/cpuinfo` lacks `hypervisor` flag, `systemd-detect-virt` absent or `none`).
     - Dedicated CPU pinning verified via `sched_setaffinity` / `taskset` with non-overlapping server & client core sets.
     - CPU scaling governor readable and set to `performance`.
     - Build profile confirmed as `release` (`lto = "thin"`, `codegen-units = 1`).
   - Otherwise honestly emits `false` with `non_authoritative_reasons: [...]`.
6. **Comparative Gate Subcommand / Exit Code**:
   - `hkvv1bench compare --config ... --output ...` exits `0` only when every configured headline victory condition passes (`homekv > max(competitors)` and `n12 > n3` and required telemetry flags present); exits `2` on regression/loss or missing required metric.
7. **Benchmark Config Files (`benchmarks/configs/v1-*.json`)**:
   - `v1-single-node.json`: Compact v2 + RESP2/RESP3 vs Redis `7.0.15`, Valkey `7.2.14` (1T & 4T), Memcached `1.6.24` (`-t 4 -m 2048`), `P = 1, 16, 32, 64`, `100% GET`, `100% SET`, `80/20`, `95/5`, uniform & Zipf, `16B/64B`, `16B/256B`, `32B/1KiB`.
   - `v1-cluster-scaling.json`: `N = 3, 6, 9, 12` nodes across `3` AZs, `1,024` shards, `RF = 3`, HomeKV `cluster-actor` (memory & disk WAL) + `cluster-raft` (TCP wire) vs Redis Cluster & Valkey Cluster (`6` and `12` nodes).
   - `v1-tier4-failover.json`: Live `N = 3 -> N = 5` joint-quorum reconfiguration + primary crash failover duration, tail spike, and recovery measurement.
   - `v1-smoke.json`: Fast CI/local schema-validation config (verified in `tests/v100_release_certification.rs`).

## 3. Iterative Hot-Path Profiling & Optimization Strategy

Traces to `REQ-C4-004`.

- **Loop cadence**:
  1. Edit hypothesis targeting measured bottleneck (never speculative churn).
  2. Build and measure with **`--profile fast-release`** for fast iteration.
  3. Capture flamegraph / `perf record` / allocation & lock counters (or deterministic timing breakdown when `perf` is unavailable on virtualized VM).
  4. Verify correctness tests on touched modules immediately.
  5. Re-run **full `--release` (`lto = "thin"`, `codegen-units = 1`)** for every checkpoint table row and final comparative victory gate.
- **Concrete Optimization Levers** (strictly outside the 16 protected `architecture.edn` modules):
  1. **`SO_REUSEPORT` & per-core accept/worker threads** (`src/bin/homekv.rs`, `src/data_plane_runtime.rs`, `src/resp_gateway.rs`): eliminate cross-core accept contention and keep hot connections pinned to worker executors.
  2. **Buffer reuse & zero-alloc framing** (`src/data_plane_runtime.rs`, `src/resp_gateway.rs`): pre-allocated per-connection read/write scratch buffers, vectored/batched `write_all` flushes, `memchr` SIMD scanning, `itoa` inline formatting, zero `Vec` allocation per `GET` reply (`ShardEngine::get_fast_into` directly into output slab).
  3. **Hashing & lookup hot path** (`src/storage/shard_store.rs`, `src/storage/shard_engine.rs`): confirm `XXH3_64` shard routing stays inlined, eliminate redundant key cloning/hashing inside `ShardStore`, tune shard table capacity/alignment (`#[repr(align(64))]`) and avoid `HashMap` SipHash overhead on local hot maps where safe against collision DoS (or verify keyed fast hasher).
  4. **RESP fast-path dispatch** (`src/resp_gateway.rs`): inline single-key `GET`/`SET`/`INCR` parsing without heap-allocated argument `Vec<Vec<u8>>`, slice directly into the `64 KiB` read buffer, and dispatch straight into `ShardEngine::try_execute_fast_at` / `get_fast_into`.
  5. **`ActorDataPlaneHandler` zero-copy read path** (`src/cluster/actor/node.rs`, `src/cluster/actor/shard_actor.rs`): serve valid Bodega Roster Lease reads directly from `ShardReadFastView` into caller buffer without mailbox hop, `bincode` round-trip, or intermediate `Vec<u8>` clone when `lease_valid && dirty_keys == 0` (preserving exact atomic fence fallback on dirty/expired/epoch-mismatch).
  6. **Syscall coalescing**: batch socket reads up to `64 KiB`, coalesce pipelined writes into one `write`/`writev` syscall, keep `TCP_NODELAY = true`, and maintain `ActorWalStore` fd caching + group-commit `fsync` coalescing.

## 4. Release Cut Architecture (`v1.0.0`)

Traces to `REQ-C4-005`, `REQ-C4-006`.

- **`docs/v1-benchmark-report.md`**: structured markdown report with environment block, semantic equivalence disclosure table, Single-Node tables (Compact v2, RESP3, Redis, Valkey 1T/4T, Memcached), Cluster scaling tables (`N = 3, 6, 9, 12`, `cluster-actor` mem/WAL, `cluster-raft`, Redis/Valkey Cluster), Tier-4 failover/reconfig results, and raw JSON artifact SHA-256 digests.
- **`docs/adr/0006-v1-hot-path-and-rust-evaluation.md`**: closes ADR 0001's revisit triggers with concrete before/after `--release` profiling data, controlled microbenchmark comparison notes for Rust vs. Zig on any remaining CPU hotspot, and `io_uring` / kernel-bypass cost-benefit decision (`REQ-LANG-001`).
- **`Cargo.toml` & `Cargo.lock`**: bump `homekv` version `0.4.0` -> `1.0.0` (only the root `homekv` package version changes; zero new `[[package]]` entries).
- **`specs/0001-homekv-v1/verification.md`**: promote existing file from `Status: Accepted` to `Status: Verified`, mapping every `REQ-*` row to verified child specs `0002`–`0016` and evidence artifacts; **`specs/0001-homekv-v1/requirements.md` untouched**.
- **`docs/roadmap.md`**: mark all `6` `v1.0.0` tracks `Verified` citing Specs `0013`–`0016`.
- **`README.md`, `CHANGELOG.md`**: document `v1.0.0` surface (`/v1/*`, `homekv.v1`, v2-only `--data_port`, `--resp_port`, TLS/mTLS + RBAC, `hkvwal`, `--profile fast-release`, `hkvv1bench`, benchmark report & ADR 0006).
- **`.github/workflows/release.yml`**: add `--bin hkvv1bench` to matrix packaging and smoke checks (`--help`):
  - `single-node`: `homekv`, `hkvctl`, `hkvwal`, `hkvv1bench`
  - `cluster-actor`: `homekv`, `hkvctl`, `hkvwal`, `hkvsim`, `hkvv1bench`
  - `cluster-raft`: `homekv`, `hkvctl`, `hkvwal`, `hkvsim`, `hkvv1bench`
  - `combined`: `homekv`, `hkvctl`, `hkvwal`, `hkvsim`, `hkvv1bench`
  (Making `hkvv1bench` compile cleanly across all 4 feature modes via `cfg(feature = ...)` gates, matching `hkvwal`.)

## 5. Wave 4 Certification & 24th Bounded Axiom Model

Traces to `REQ-C4-007`.

- **`symbolics/models/v1_release_certification.axl`** (24th model in `symbolics/models.lisp`):
  - Evaluated inside Axiom's trusted AXL VM via `axrel:check`.
  - Verifies version `"1.0.0"`, `16/16` verified specs, `5` packaged release binaries in `.github/workflows/release.yml`, unchanged fixed metrics series (`33`/`61`/`31`/`24`/`24`), pure `/v1/*` + `homekv.v1` + v2-only data-plane surface, `docs/v1-benchmark-report.md` & `docs/adr/0006-v1-hot-path-and-rust-evaluation.md` presence and digest links, `authoritative_performance_result` boolean present, `0` diff on `16` `architecture.edn` modules & `4` pinned `requirements.md` blobs, `0` new `Cargo.lock` packages, `72` Z3 obligations.
- **`symbolics/probes/v1_release_certification.rs`**:
  - Emits strict bounded EDN facts consumed by `v1_release_certification.axl`.
- **`tests/v100_release_certification.rs`**:
  - End-to-end integration test verifying release cut invariants, `hkvv1bench` smoke config execution against live `homekv --cluster_mode single`, JSON schema & `authoritative_performance_result` fields, and doc/CI consistency.
- Wiring updates: `symbolics/models.lisp`, `symbolics/probe`, `symbolics/README.md`, `symbolics/tests/relation_test.lisp`.

## 6. Axiom Meta-Harness (`symbolics/axl/v100_release_{defer,deny,allow}.axl`)

Shared macro `defv100-release-harness` (byte-for-byte identical across all 3 files) enforces:
- M2 compile-time pinned config bounds with strict type guards (wrong type or weakened bound -> exit `4`).
- M3 derived catalogs gated on observation headers and M5 derived subject sets.
- `5` `:required-observations`: `:v100/single-node-bench`, `:v100/cluster-bench`, `:v100/opt-and-docs`, `:v100/release-cut`, `:v100/boundary-and-axiom`.
- `55` exhaustive pairwise `:duplicate-conflicting-id` rules across ALL non-ID columns (`14 + 14 + 10 + 10 + 7`).
- Explicit comparative victory rules using Axiom `:is` + `max` and pairwise `<=` violation rules (`lost-or-tied-redis`, `lost-or-tied-valkey`, `lost-or-tied-memcached`, `lost-or-tied-max-competitor`, `lost-or-tied-cluster-competitor`, `cluster-n12-did-not-scale-over-n3`).
- `4` fault-matrix cells (`fm-v100-rel-0..3`).
- Quarantined `:claim-asserted` self-claim.
- 3-task linear DAG: `T1-v1-bench-harness-and-comparative-opt` -> `T2-v100-docs-version-and-ci` -> `T3-v100-release-cert-gate`.
- Horn goal: `[:v100-release-verification-complete "spec-0016"]`.
