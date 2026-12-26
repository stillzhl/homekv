# Spec 0012 — v0.4.0 Release Hardening, Observability, `hkvctl` v2 & Release CI Design

- Status: Verified (2026-12-25; pre-implementation `.axl` review fallback: `gemini-flash-worker-agy` per `#102`/`#106`)
- Requirements: [`requirements.md`](requirements.md)
- Tasks: [`tasks.md`](tasks.md)
- Verification: [`verification.md`](verification.md)

## 1. Architecture Overview

Spec 0012 hardens the outer operational, packaging, CLI, documentation, CI, and verification layers of HomeKV **without modifying the core consensus, replication, placement, routing, data-model, or client-SDK modules**:

```text
+-------------------------------------------------------------------------+
|                           homekv v0.4.0 Binary                          |
|  --cluster_mode {single,actor,raft}   --log_level <lvl> (simplelog)     |
|  SIGINT + SIGTERM graceful shutdown   (zero hot-path stdout println!)   |
|  Actor fail-closed defaults:                                            |
|    read/write = linearizable | rf = 3 (remoted) / 1 (local)             |
|    strict XOR: --actor_data_dir <DIR>  ^  --actor_ephemeral_memory      |
+--------+-------------------------+--------------------------+-----------+
         |                         |                          |
         v                         v                          v
+------------------+   +-----------------------+   +----------------------+
| Compact Data v2  |   | Legacy gRPC (:20001)  |   | Optional HTTP/1.1    |
| Listener (:20003)|   | (no request println!) |   | Observability        |
| - single:        |   |                       |   | --metrics_host/port  |
|   SingleNode     |   +-----------------------+   | <=8192B header ->431 |
|   serve_dp_v2    |                               | 5s I/O timeout       |
| - actor:         |                               | Semaphore(32)        |
|   ActorCluster   |                               | GET /healthz (200)   |
|   serve_dp_v2    |                               | GET /readyz (200/503)|
| - raft:          |                               | GET /metrics (0.0.4) |
|   PlacementNode  |                               | fixed cardinality    |
|   serve_dp_v2    |                               +----------------------+
+--------+---------+
         ^
         |
+--------+----------------------------------------------------------------+
|                         hkvctl v2 CLI & REPL                            |
|  homekv::client::{ClientConfig, HomeKvClient} (default :20003)          |
|  --endpoints | --hex (lossless) | --json | split_once('=')              |
|  KV/CAS/TTL | incr/decr | Hash/List/Set/ZSet | topology | client-metrics|
|  HTTP health/metrics | optional --grpc-addr fallback | persistent REPL  |
+-------------------------------------------------------------------------+
```

### 1.1 Protected-Module & Spec-Pin Boundary

Zero bytes of diff against `origin/main` (`94e92176cf7301cfbbd8ed5615ed10e82a4a346b`):
- `src/raft.rs`, `src/raft_storage.rs`, `src/raft_data_plane.rs`, `src/placement.rs`, `src/routing.rs`, `src/data_model.rs`, `src/client.rs`, `src/raft_network.rs`, `src/raft_transport.rs`, `src/placement_raft.rs`, `src/placement_node.rs`, `src/movement.rs`, `src/movement_admission.rs`, `src/rebalance.rs`, `src/group_registry.rs`, `src/group_runtime.rs`, and `src/group_transport.rs` (a strict superset of the **16** modules listed in `symbolics/models/architecture.edn`, adding `src/movement_admission.rs`).
- `ActorClusterMetricsSnapshot::SERIES_COUNT == 24` in `src/cluster/actor/messages.rs`.
- All `specs/0001..0011/*/requirements.md` (including the 4 blob-hash-pinned files in `symbolics/run`: `0001`, `0005`, `0006`, `0007`).

## 2. Component Design (`T1`..`T5`)

### 2.1 `T1-packaging-and-gossip-hygiene` (`REQ-REL-001`)

- **`Cargo.toml`**:
  - `version = "0.4.0"`
  - `description = "Memory-first distributed key-value store with OpenRaft and tellus actor modes"`
  - `license = "MIT"` (matching existing `LICENSE`)
  - `repository = "https://github.com/stillzhl/homekv"`
  - `readme = "README.md"`
  - `rust-version = "1.100.0"`
  - `keywords = ["kv", "database", "distributed", "raft", "actor"]`
  - `categories = ["database-implementations", "network-programming"]`
  - `exclude = ["target/", "symbolics/", ".github/", "docs/m*-evidence*", "specs/"]` (keeps crate tarball compact while retaining `README.md`, `LICENSE`, `CHANGELOG.md`, `src/`, `proto/`, `build.rs`).
  - Feature table:
    - `default = ["cluster-raft", "cluster-actor", "gossip"]` (`REQ-MOD-003` preserved)
    - `gossip = ["dep:cool-id-generator", "dep:config", "dep:md-5"]`
    - `cluster-actor = ["dep:tellus", "dep:md-5"]`
    - `config = { version = "0.14.0", optional = true }`
    - `md-5 = { version = "0.10.6", optional = true }`
    - `simplelog = "0.12.2"` remains **non-optional** so `homekv` always supports `--log_level`.
    - Promote `[target.'cfg(unix)'.dependencies] libc = "0.2.192"` as a direct dependency (already locked transitively at `Cargo.lock:1311`; zero new downloads) so `T2` can call `libc::sigaction` cleanly in Rust 2021 without enabling `tokio/signal` or pulling `signal-hook-registry`.
    - Grounded by codebase scan: `md-5` is used only in `src/consistent_hash.rs` (`gossip`) and `src/cluster/actor/persistence.rs` (`cluster-actor`); `config` has no non-gossip usage.
- **`src/honey_bees/serialize.rs:163`**:
  - Replace `todo!()` in `impl HBSerializable for SocketAddr::serialized_len` with:
    `self.ip().serialized_len() + self.port().serialized_len()`
    (7 bytes for IPv4 = 1 tag + 4 octets + 2 port; 19 bytes for IPv6 = 1 tag + 16 octets + 2 port).
  - Add unit test covering IPv4 and IPv6 `serialized_len() == serialize_to_vec().len()`.
- **`Cargo.lock`**: update offline with `cargo metadata --offline` / `cargo check --offline` (zero new external crate downloads).

### 2.2 `T2-server-hardening-and-metrics` (`REQ-REL-002`, `REQ-REL-003`, `REQ-REL-004`)

All changes live in `src/bin/homekv.rs` (no protected library module modified):

1. **Structured logging (`simplelog`)**:
   - Add `--log_level` (`trace | debug | info | warn | error | off`, default `info`).
   - Initialize `simplelog::TermLogger` (stderr target, `Config::default()`, ignoring already-initialized logger gracefully in unit tests).
   - Remove all 4 hot-path `println!` debug calls in `HomeKvServer` (`get` L117, `set` L165, `del` L212, `metrics` L248). Log lifecycle/errors via `log::{info, warn, error}!` only.

2. **Graceful `SIGINT` + `SIGTERM` shutdown**:
   - Using the direct `[target.'cfg(unix)'.dependencies] libc = "0.2.192"` dependency promoted in `T1` (already locked transitively at `Cargo.lock:1311`; no `signal-hook-registry` or `tokio/signal` pull), register async-signal-safe `libc::sigaction` handlers setting static `AtomicBool` flags for `SIGINT` and `SIGTERM` (leaving signal handling cfg-gated for unix; fallback pending future on non-unix).
   - Expose a `wait_for_shutdown_signal()` async helper polling the atomic flags every `25ms` (negligible idle cost, zero extra crates).
   - Wire `tonic::transport::Server::builder().serve_with_shutdown(server_addr, ...)` and a shared `Arc<AtomicBool>` / `tokio::sync::watch::Sender<bool>` readiness & drain signal across `run_single`, `run_actor`, and `run_placement`.
   - On signal receipt: mark `draining = true` and `ready = false` (`/readyz` immediately transitions `200 -> 503`), stop accepting new gRPC connections, invoke `compact_handle.shutdown().await` and `engine.shutdown().await` / `node.shutdown().await` (or `node.shutdown()` for placement), abort/drain the metrics listener, flush logs, and return `Ok(())` (exit code `0`) with WAL state intact across restart.

3. **Data Plane v2 listener binding in all 3 modes**:
   - `run_single`: bind `TcpListener` on `compact_host:compact_port` and call `engine.serve_data_plane_v2_listener(compact_listener, codec_limits, runtime_limits)?` (already exposed at `src/single_node.rs:162`), retaining `SingleNodeDataPlaneHandle` for shutdown and metrics.
   - `run_actor`: keep existing `node.serve_data_plane_v2_listener(compact_listener, codec_limits, runtime_limits)?` (`src/cluster/actor/node.rs:690`).
   - `run_placement`: bind `TcpListener` on `compact_host:compact_port` and call `node.serve_data_plane_v2_listener(serving_node_id, compact_listener, data_endpoints, codec_limits, runtime_limits, max_inflight_per_shard, Arc::new(SystemClock))?` (`src/placement_node.rs:902`), using `node_ids[0]` as the serving node identity and mapping local node endpoints to `advertised_compact_addr`. Shut down `compact_handle.shutdown().await` before `node.shutdown()`.

4. **Fail-closed `--cluster_mode actor` defaults**:
   - `--actor_write_consistency`: default `linearizable`.
   - `--actor_read_consistency`: default `linearizable`.
   - `--actor_rf: Option<usize>`: resolves to `opt.actor_rf.unwrap_or_else(|| if opt.actor_bind.is_some() { 3 } else { 1 })`; reject `0` fail-closed.
   - `--actor_ephemeral_memory: bool` (default `false`): enforce strict XOR with `--actor_data_dir: Option<String>`:
     - `(Some(dir), false)` -> `ActorPersistenceConfig::Disk(ActorWalConfig::new(dir)...)`
     - `(None, true)` -> `ActorPersistenceConfig::Memory { ... }`
     - `(None, false)` -> error: `"--cluster_mode actor requires either --actor_data_dir <DIR> or explicit --actor_ephemeral_memory"`
     - `(Some(_), true)` -> error: `"--actor_data_dir and --actor_ephemeral_memory are mutually exclusive"`
   - Validation runs **before** binding gRPC, compact, or metrics sockets.

5. **Optional bounded HTTP/1.1 observability server**:
   - Flags: `--metrics_host` (default `127.0.0.1`), `--metrics_port: Option<u16>` (disabled when `None`).
   - Limits:
     - `MAX_HTTP_HEADER_BYTES = 8192`: read headers incrementally into a bounded buffer; if `\r\n\r\n` is not seen within `8192` bytes, reply `HTTP/1.1 431 Request Header Fields Too Large\r\nConnection: close\r\nContent-Length: 0\r\n\r\n` and close socket.
     - `HTTP_IO_TIMEOUT = Duration::from_secs(5)`: wraps header read and response write in `tokio::time::timeout`.
     - `MAX_HTTP_CONNECTIONS = 32`: guarded by `Arc::new(Semaphore::new(32))`; try-acquire/bounded permit drops excess immediately or returns `503` without unbounded task spawning.
   - Routes:
     - `GET /healthz`: `200 OK`, `Content-Type: application/json`, body `{"status":"ok","mode":"<mode>","version":"0.4.0"}`.
     - `GET /readyz`: `200 OK` (`{"status":"ready",...}`) iff `ready && !draining`; otherwise `503 Service Unavailable` (`{"status":"not_ready",...}`).
     - `GET /metrics`: `200 OK`, `Content-Type: text/plain; version=0.0.4; charset=utf-8`. Fixed-cardinality series exported with `# HELP` and `# TYPE` lines and zero dynamic key/client/shard labels:
       - Common process gauges/counters (5 series): `homekv_build_info`, `homekv_up`, `homekv_ready`, `homekv_draining`, `homekv_grpc_commands_total`.
       - All modes (`single`, `actor`, `raft`): `DataPlaneV2MetricsSnapshot::series()` (`24` series, prefixed `homekv_dp_v2_<name>`).
       - `single` mode additionally: `ShardStoreMetrics` (`4` series: `homekv_storage_keys`, `homekv_storage_logical_bytes`, `homekv_storage_applied_mutations_total`, `homekv_storage_overload_rejections_total`).
       - `actor` mode additionally: `ActorClusterMetricsSnapshot::series()` (`24` series, prefixed `homekv_actor_<name>`, leaving `SERIES_COUNT == 24` intact) plus `ActorWalStatsSnapshot` (`8` series, zeroed when ephemeral).
       - `raft` mode additionally: `2` Raft gauges (`homekv_raft_hosted_shards`, `homekv_raft_leader_shards`).
       - Total exported series count per mode (strictly constant before and after arbitrary key/shard/client churn): `single = 33` (`>= 24`), `raft = 31` (`>= 24`), `actor = 61` (`>= 48`).
     - Non-`GET` -> `405 Method Not Allowed`; unknown path -> `404 Not Found`.

### 2.3 `T3-hkvctl-v2-and-repl` (`REQ-REL-005`)

Re-platform `src/bin/hkvctl.rs` onto `homekv::client::{ClientConfig, HomeKvClient}`:
- **Global flags**:
  - `--endpoints <ADDR,...>` (default `127.0.0.1:20003`, supports comma-separated endpoints and `--host`/`--port` compatibility defaulting to compact port `20003`).
  - `--hex`: render arbitrary binary keys/values/fields/members as lowercase hex without calling `String::from_utf8(...).unwrap()`. (Default non-UTF-8 display falls back to lossless escaping or hex hint rather than panicking.)
  - `--json`: emit structured JSON values suitable for scripting/tests.
  - `--timeout-ms`: bounded client operation timeout.
  - `--grpc-addr <ADDR>`: optional legacy gRPC fallback address for gRPC-only operations (`grpc-get`, `grpc-set`, `grpc-del`, `grpc-metrics`).
- **Safe `key=value` parsing**:
  - Use `raw.split_once('=')` so `foo=a=b=c` parses cleanly to key `"foo"` and value `"a=b=c"`, and missing `=` returns a clear error instead of panicking on `kv_vec[1]`.
- **Subcommands**:
  - Strings / CAS / TTL: `get`, `set` (with `--if-absent`, `--if-version`, `--ttl-ms`, `--return-prev`), `del` (with `--if-version`, `--return-prev`), `exists`, `ttl`, `expire`, `persist`.
  - Counters: `incr <key> [delta]`, `decr <key> [delta]`.
  - Collections: `hash` (`hset`/`hget`/`hdel`/`hgetall`/`hincrby`), `list` (`lpush`/`rpush`/`lpop`/`rpop`/`lrange`/`llen`), `set-col` / `sadd`/`srem`/`smembers`/`sismember`/`scard`, `zset` (`zadd`/`zrem`/`zscore`/`zrange`/`zincrby`/`zcard`).
  - Observability & Cluster: `topology`, `client-metrics`, `healthz --metrics-url <URL>`, `readyz --metrics-url <URL>`, `server-metrics --metrics-url <URL>`.
  - Interactive & piped `repl`: constructs one persistent `HomeKvClient` (preserving its `IdempotencySession`, route cache, and TCP connection pool across lines), reads commands from stdin (works identically in interactive TTY and piped stdin), supports quote/escape tokenization and `quit`/`exit`, exits `0` cleanly on EOF.

### 2.4 `T4-spec0009-docs-and-release-ci` (`REQ-REL-006`)

- **`specs/0009-compact-protocol-v2-rust-sdk/verification.md`**:
  - Update `- Status: Verified` and promote all 26 §3 matrix rows (`REQ-P2-BASE-001`..`REQ-P2-OPS-002`) from `pending (...)` to `PASS`, citing `docs/m9-verification-evidence.md` and PR #139 (`99ba684`). Do **not** touch `specs/0009-compact-protocol-v2-rust-sdk/requirements.md` or any other `requirements.md`.
- **`README.md`**: update for v0.4.0 installation, feature flags (`single-node`, `cluster-actor`, `cluster-raft`, `gossip`), fail-closed actor startup example, `--metrics_port` endpoints, `hkvctl` v2 + `repl` quickstart, and Spec 0009–0012 verification summary.
- **`docs/roadmap.md`**: outline post-v0.4.0 milestones concisely.
- **`CONTRIBUTING.md`**: document build/test toolchain (`rustc 1.100.0`, locked offline checks), `.axl`-first workflow, and protected-module boundaries.
- **`CHANGELOG.md`**: Keep-a-Changelog style entry for `[0.4.0]` summarizing Specs 0009, 0010, 0011, and 0012.
- **`.github/workflows/release.yml`**: triggers on `push.tags: ['v*.*.*']` and `workflow_dispatch`; checks out repo, installs pinned Rust `1.100.0`, builds release binaries (`cargo build --release --locked --bins`), runs binary smoke checks (`homekv --version`, `hkvctl --version`, `hkvsim --help`), writes `SHA256SUMS`, uploads artifacts, and creates/updates the GitHub Release on tag pushes.

### 2.5 `T5-axiom-gate-and-release-tests` (`REQ-REL-006`)

- **`tests/v040_release_readiness.rs`**: end-to-end integration tests exercising:
  - `homekv` in `single`, `actor` (disk + ephemeral XOR rejection + default linearizable + default RF), and `raft` (`placement`) modes;
  - Zero stdout payload leak across gRPC `set`/`get`/`del`/`metrics`;
  - `SIGINT`/`SIGTERM` graceful shutdown returning exit `0` + WAL persistence across restart;
  - `/healthz` (`200`), `/readyz` (`200` ready, `503` draining/uninit), `/metrics` (`200`, Prometheus `0.0.4`, fixed cardinality under key/client churn), and `> 8192`-byte header returning `431`;
  - `hkvctl` v2 commands (`get`/`set`/`del`, CAS, TTL, `a=b=c`, `--hex` binary round-trip, `--json`, `incr`/`decr`, Hash/List/Set/ZSet, `topology`, `client-metrics`, HTTP health/metrics, piped `repl`).
- **20th Axiom bounded model**:
  - `symbolics/models/release_readiness.axl` + `symbolics/probes/release_readiness.rs`
  - Register `"release_readiness"` in `symbolics/models.lisp` (making 20 models total), `symbolics/probe`, `symbolics/plan.edn`, `symbolics/README.md`, and `symbolics/tests/relation_test.lisp`.
  - Verify `symbolics/run gate HEAD` and `axiom agent-gate` exit `0`.

## 3. Gate-0 `.axl` Meta-Harness Design (`symbolics/axl/v040_release_{defer,deny,allow}.axl`)

All three files share the **byte-for-byte identical** `(defmacro defv040-release-harness [project-id cfg events] ...)` macro following Schema v2 M1/M2/M3/M5:

- **M1 (Positive allowlist + `:record-not-ok`)**: per-ID `*-record-ok` rules validate exact field types, strict enum allowlists, and pinned bounds; `:record-not-ok` flags any subject failing its positive rule; pairwise conflicting-duplicate rules on every field of all 4 predicates emit `:duplicate-conflicting-id :?id` so a valid record cannot mask a conflicting duplicate or string/bool type spoof sharing the same ID.
- **M2 (Completeness & pinned bounds)**: macro-expansion guards enforce `max-header-bytes` (`1..=8192`), `max-http-timeout-ms` (`1..=5000`), `max-http-conns` (`1..=32`), pinned fixed-cardinality series bounds (`min-metrics-series-single >= 24`, `min-metrics-series-raft >= 24`, `min-metrics-series-actor >= 48`, `max-metrics-series <= 128`), `expected-max-todos = 0`, `expected-protected-diff-bytes = 0`, `expected-spec0009-rows = 26`, `expected-cargo-metadata-fields = 8`, `expected-protected-module-count = 17`, `expected-default-compact-port = 20003`, `expected-actor-remoted-rf = 3`, `expected-actor-local-rf = 1`, and `expected-version = "0.4.0"`.
- **M3 (Derived catalogs)**: `expected-hardening-mode`, `expected-obs-mode`, `expected-hkvctl-family`, and `expected-release-artifact` derived from the 4 required domain anchor facts.
- **M5 (Derived subject sets)**: `hardening-subject`, `obs-subject`, `hkvctl-subject`, and `release-artifact-subject` drive `:forall` trace invariants across all emitted records.
- **4 required observation domains**:
  - `:release/server-hardening-check` (modes `:single`, `:actor`, `:raft`)
  - `:release/observability-endpoint-check` (modes `:single`, `:actor`, `:raft`)
  - `:release/hkvctl-v2-check` (families `:kv-cas-ttl`, `:binary-equals-safe`, `:counter`, `:collections`, `:topology-metrics`, `:repl-session`)
  - `:release/release-artifact-check` (artifacts `:cargo-metadata-v040`, `:spec0009-verified`, `:readme-updated`, `:roadmap-doc`, `:contributing-doc`, `:changelog-doc`, `:release-workflow`, `:protected-modules-untouched`)
- **4 violation predicates**: `:server-hardening-violation`, `:observability-violation`, `:hkvctl-violation`, `:release-artifact-violation`.
- **Horn goal**: `[:v040-release-verification-complete "spec-0012"]`.
- **Fault matrix**: `deffault-matrix "fm-v040-release"` (`3` modes × `2` fault classes × `1` duration = `6` cells: `fm-v040-release-0..5`).
