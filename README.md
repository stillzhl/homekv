# HomeKV

**Your data's strongly consistent home.**

> [!WARNING]
> **Alpha — Not Production-Ready:** HomeKV is currently in **alpha** (crate `1.0.0`). Storage layouts, wire protocols, CLI flags, and operational defaults remain subject to change, and it has not yet undergone production soak testing or bare-metal qualification. Do not deploy it for critical production workloads yet.

HomeKV is a memory-first, strongly consistent distributed key-value database in Rust built for predictable low latency, high throughput, and rigorous failure semantics—combining a shared-nothing 1,024-shard storage engine, rich single-shard data types (`Bytes`, `Int64`, `Hash`, `List`, `Set`, `ZSet`, ordered range scans, CAS, deterministic TTL, and replicated idempotency deduplication), four client protocols (Compact Data Plane v2, RESP2/RESP3, `/v1/*` HTTP-JSON, and `homekv.v1` gRPC), `rustls` TLS/mTLS + RBAC authentication with live `SIGHUP` certificate rotation, and feature-isolated `single-node`, `cluster-actor`, and `cluster-raft` runtimes.

## Architecture & Modes

```text
client (HomeKvClient / hkvctl / RESP2|RESP3 / HTTP /v1/* / gRPC homekv.v1)
  │  optional rustls TLS/mTLS + RBAC (SIGHUP / /v1/admin/reload-tls)
  ▼
+------------------------- HomeKV node -------------------------+
|  1,024 logical shards (XXH3_64(key) & 1023)                   |
|  - single: SingleNodeEngine (shared-nothing ShardStore)       |
|  - actor:  ShardReplicaActor + Bodega Leases + Shared WAL/SST |
|  - raft:   PlacementNode + OpenRaft ("HKRW") + Raft WAL       |
|                                                               |
|  Data Plane v2 (:20003)  |  RESP2/3 (--resp_port)             |
|  gRPC homekv.v1 (:20001) |  HTTP /v1/* & obs (--metrics_port) |
+---------------------------------------------------------------+
```

Isolate dependencies behind Cargo feature flags so deployments compile only the runtime they need:

| Feature mode | Distributed runtime | Highlights |
| --- | --- | --- |
| `single-node` (`--no-default-features`) | None | Embedded 1,024-shard engine, rich data types, range scans, CAS/TTL, Compact Data Plane v2, RESP2/RESP3, `/v1/*` HTTP-JSON, `homekv.v1` gRPC, TLS/mTLS + RBAC, `HomeKvClient`. |
| `cluster-actor` | [`tellus`](https://github.com/stillzhl/tellus-rs) `0.6.0` | Multi-AZ/multi-region rendezvous placement, epoch-fenced 1-RTT batched linearizable writes, **0-RTT Bodega monotonic Roster Leases** (`ShardReadFastView` + dirty-slot Read-Hold), joint-quorum (`N > RF`) live reconfiguration, optional tunable eventual HLC LWW mode, QUIC mTLS remoting, shared-log group-commit `ActorWalStore`, and pluggable tiered KV-separated SST checkpoints. |
| `cluster-raft` | OpenRaft `0.9.25` | Per-shard Multi-Raft groups with Raft-replicated placement catalog (`PlacementNode`), multi-process `"HKRW"` TCP/mTLS peer transport, live membership movement and deterministic rebalancing, segmented group-commit Raft WAL, and hardened snapshots. |
| `default` (combined) | `cluster-raft` + `cluster-actor` | Compiles both distributed backends alongside all binaries (`homekv`, `hkvctl`, `hkvwal`, `hkvsim`, `hkvv1bench`). |

**Core design invariants:**

- **Shard-owned state:** One execution owner per logical shard (`XXH3_64(key) & 1023`); zero global dataset locks.
- **Strong consistency by default:** Linearizable reads and writes are enabled by default in both distributed modes; eventual HLC LWW mode (`--consistency eventual`) is an explicit opt-in.
- **Single-shard atomicity:** Multi-key cross-shard transactions are intentionally out of scope.
- **Formally verified safety:** Consensus, lease monotonicity, reconfiguration, persistence, and architecture boundaries are continuously checked with [Axiom](https://github.com/stillzhl/Axiom) (`Z3 4.13.3` SMT proofs, finite-system models, and C4 visual failure-injection review under [`symbolics/`](symbolics/README.md)) plus deterministic VOPR simulation (`hkvsim`).

## Performance Highlights

Measured in `--release` (`lto = "thin"`, `codegen-units = 1`) on a shared 4-vCPU KVM VM (`authoritative_performance_result: false`, `16B` keys / `64B` values, `P=64` pipelining, `0` errors; full disclosures and comparisons in [`docs/v1-benchmark-report.md`](docs/v1-benchmark-report.md) and [`benchmarks/results/spec-0023/`](benchmarks/results/spec-0023/cfg.json)):

| Deployment & Workload | Throughput | Latency / Notes |
| --- | --- | --- |
| Single-node `100% GET` (Compact v2 / RESP3) | **`2.06M` / `2.03M ops/s`** | `p50 426µs`, `2.06×` vs. Redis `7.0.15` & Valkey `7.2.14` |
| Single-node `80/20 R/W` (RESP3) | **`1.71M ops/s`** | `1.81×` vs. Valkey 1T |
| `cluster-actor` strong (`N=3, RF=3`) `100% GET` (0-RTT Bodega) | **`3.12M` mem / `3.23M` WAL ops/s** | `p50 88–92µs`, `128/128` convergence |
| `cluster-actor` strong (`N=3, RF=3`) `100% SET` (1-RTT quorum) | **`138.6k` mem / `30.2k` WAL / `7.7k` fsync ops/s** | `p50 2.69ms` mem (`107.7 MB` RSS), `128/128` convergence |
| `cluster-actor` strong (`N=3, RF=3`) `80/20 R/W` | **`384.2k` mem / `116.3k` WAL ops/s** | `p50 0.91ms` mem / `3.15ms` WAL, `128/128` convergence |
| `cluster-actor` live reconfig (`N=3 -> N=5`, `RF=3`) | **`526.4 ms`** convergence | `0 ms` outage gap, `0` lost keys, `0` split-brain |
| `cluster-actor` eventual (`--consistency eventual`, `N=12`, `Spec 0017`) | **`4.86M` GET / `3.96M` 80/20 / `2.54M` SET ops/s** | `60/60` cells verified with `0` errors and `128/128` convergence |

## Build

Requires Rust `1.100.0` ([`rust-toolchain.toml`](rust-toolchain.toml)) and `protoc`:

```bash
# Default combined release build (use --release for benchmarks and realistic testing)
cargo build --release --locked

# Fast incremental local build profile (no LTO, parallel codegen)
cargo build --profile fast-release --locked --bin homekv --bin hkvv1bench

# Feature-isolated builds
cargo build --release --locked --no-default-features --bin homekv --bin hkvctl --bin hkvwal --bin hkvv1bench
cargo build --release --locked --no-default-features --features cluster-actor --bin homekv --bin hkvctl --bin hkvwal --bin hkvsim --bin hkvv1bench
cargo build --release --locked --no-default-features --features cluster-raft --bin homekv --bin hkvctl --bin hkvwal --bin hkvsim --bin hkvv1bench
```

## Quick Start

### Single-Node Server

```bash
./target/release/homekv \
  --cluster_mode single \
  --host 127.0.0.1 --port 20001 \
  --data_port 20003 \
  --resp_port 6380 --resp_mode direct \
  --metrics_port 20004 \
  --log_level info
```

### `cluster-actor` Node (Linearizable by Default)

```bash
./target/release/homekv \
  --cluster_mode actor \
  --actor_node_id 1 \
  --actor_region us-east-1 --actor_zone us-east-1a \
  --actor_bind 127.0.0.1:21001 \
  --actor_rf 3 \
  --actor_data_dir ./homekv-actor \
  --actor_tls_cert ./node.crt --actor_tls_key ./node.key \
  --actor_tls_roots ./ca.crt --actor_tls_server_name node-1 \
  --data_port 20003 \
  --metrics_port 20004
```

### `cluster-raft` Node (Multi-Raft + Placement Catalog)

```bash
./target/release/homekv \
  --cluster_mode raft \
  --raft_node_id 1 \
  --raft_peer_bind 127.0.0.1:22001 \
  --raft_peers 1=127.0.0.1:22001,2=127.0.0.1:22002,3=127.0.0.1:22003 \
  --raft_data_peers 1=127.0.0.1:20003,2=127.0.0.1:20013,3=127.0.0.1:20023 \
  --placement_data_dir ./homekv-placement \
  --data_port 20003 \
  --metrics_port 20004
```

**Observability, HTTP API & Security:**

- `--metrics_port` exposes `/healthz`, `/readyz`, `/metrics` (fixed-cardinality Prometheus `0.0.4`), `/v1/*` HTTP-JSON data endpoints (`/v1/kv`, `/v1/batch`, `/v1/int/*`, `/v1/hash/*`, `/v1/list/*`, `/v1/set/*`, `/v1/zset/*`, `/v1/topology`), and `/v1/admin/*` operations (`status`, `shard`, `drain`, `transfer-leader`, `reload-tls`).
- Enable `rustls` TLS/mTLS and constant-time RBAC (`ReadOnly`, `ReadWrite`, `Admin`) via `--tls_cert`, `--tls_key`, `--tls_ca_cert`, `--tls_client_auth`, `--auth_tokens_file`, `--require_auth`, and `--raft_peer_tls`.

## CLI & Verification Tools

- **`hkvctl`** — Compact Data Plane v2 CLI and interactive REPL (`--tls-ca-cert`, `--auth-token-file`, `--json`, `--hex`):
  ```bash
  ./target/release/hkvctl --endpoints 127.0.0.1:20003 set greeting=hello --ttl-ms 60000
  ./target/release/hkvctl --endpoints 127.0.0.1:20003 get greeting
  ./target/release/hkvctl --endpoints 127.0.0.1:20003 repl
  ```
- **`hkvwal`** — Read-only offline WAL inspector and checksum verifier for both Raft and Actor WAL stores (available in all feature modes):
  ```bash
  ./target/release/hkvwal inspect ./homekv-placement/group-0/wal
  ./target/release/hkvwal verify ./homekv-actor/shard-0 --json
  ```
- **`hkvsim`** — Deterministic dual-mode VOPR failure simulator exercising clock skew, asymmetric gray partitions, storage faults, joint reconfiguration, WGL linearizability, and bug-mutation negative controls:
  ```bash
  ./target/release/hkvsim --backend both --seed 1 --profile radioactive --topology rf3-multi-az --verify-replay
  ./target/release/hkvsim --backend both --verify-mutations
  ```
- **`hkvv1bench`** — Seed-deterministic multi-protocol benchmark harness (Compact v2, RESP2/3, Memcached, `homekv.v1` gRPC) with HDR latency histograms, RSS, CPU%, and explicit semantic disclosures.

## Documentation & License

- [Architecture](docs/architecture.md) · [Consistency Model](docs/consistency.md) · [Benchmarking Methodology](docs/benchmarking.md) · [Benchmark Report](docs/v1-benchmark-report.md)
- [Formal Verification & Symbolics](symbolics/README.md) · [Specifications](specs/README.md) · [Changelog](CHANGELOG.md) · [Contributing](CONTRIBUTING.md) · [MIT License](LICENSE)
