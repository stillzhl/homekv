# HomeKV

**HomeKV is a memory-first, strongly consistent distributed key-value database focused on predictable low latency, high throughput, and rigorous failure semantics.**

As of **`v1.0.0`**, HomeKV provides a shared-nothing shard-owned storage engine (no whole-store copy-on-write MVCC), rich single-shard data types (`Bytes`, `Int64`, `Hash`, `List`, `Set`, `ZSet`) with CAS, deterministic TTL, and replicated idempotency deduplication, live **v2-only** Compact Data Plane (`--data_port`, alias `--compact_port`), a **RESP2/RESP3 gateway** (`--resp_port`), pure **`/v1/*` HTTP-JSON** & **`homekv.v1` gRPC** APIs, **`rustls` TLS/mTLS + RBAC** auth with `SIGHUP` rotation, selectable **`single-node`**, **`cluster-actor`** (0-RTT Bodega Roster Leases, joint-quorum `N > RF` reconfig, `BatchLeaseRenew`, `ActorWalStore`), and **`cluster-raft`** (OpenRaft Multi-Raft + multi-process `"HKRW"` TCP/mTLS peer wire) backends behind Cargo feature flags, a dual-mode deterministic VOPR failure simulator (`hkvsim`), feature-portable offline WAL inspection (`hkvwal`), the comparative benchmark harness (`hkvv1bench`), and `hkvctl` v2 CLI/REPL.

## Architecture & Modes

HomeKV isolates compilation behind Cargo features and a cluster-neutral `src/cluster/` boundary so operators pay only for the runtime they choose:

| Cargo feature mode | Distributed runtime | Highlights |
| --- | --- | --- |
| `single-node` (`--no-default-features`) | None (zero `openraft`, zero `tellus`, zero `gossip`) | Embedded shard-owned engine, rich data structures, CAS/TTL, Compact Data Plane v2, RESP2/RESP3 gateway, pure `/v1/*` HTTP-JSON & `homekv.v1` gRPC, TLS/mTLS + RBAC, `HomeKvClient`, `homekv`, `hkvctl`, `hkvwal`, `hkvv1bench`. |
| `cluster-actor` | [`tellus`](https://github.com/stillzhl/tellus-rs) `0.6.0` (zero `openraft`) | Multi-AZ / multi-region rendezvous sharding (`RegionAndZoneSpread`), epoch-fenced single-writer primary actors (1-RTT writes), **Bodega monotonic Roster Leases** (0-RTT local linearizable reads, dirty-slot Read-Hold, Dekker-fenced `ShardReadFastView`, coalesced `BatchLeaseRenew`), consensus-safe **joint-quorum (`N > RF`) dynamic reconfiguration**, tunable HLC LWW modes, Death Watch failover, QUIC remoting, durable `ActorWalStore` (`HKVAID01`/`HKVAWL01`/`HKVAMT01`/`HKVASN01`), and fixed 24-series actor metrics. See [ADR 0005](docs/adr/0005-tellus-actor-cluster-model.md). |
| `cluster-raft` | OpenRaft `0.9.25` (zero `tellus`) | Per-shard Multi-Raft replication groups with Raft-replicated placement catalog (`PlacementNode`), **multi-process `"HKRW"` TCP/mTLS peer wire transport** (`--raft_peer_bind`, `--raft_peers`, `--raft_data_peers`, `--raft_peer_tls`), live membership movement and deterministic rebalancing, segmented Raft WAL (`HKVWAL01`/`HKVMTA01`) with group commit, Snapshot v2 hardening, and `hkvwal` verification. See [ADR 0002](docs/adr/0002-openraft-consensus.md). |
| `default` / combined | `cluster-raft` + `cluster-actor` + `gossip` | Compiles both distributed backends plus legacy advisory UDP gossip utilities (`homekv`, `hkvctl`, `hkvwal`, `hkvsim`, `hkvv1bench`). |

```text
client (HomeKvClient / hkvctl v2 / RESP2|RESP3 / HTTP /v1/* / gRPC homekv.v1)
  |
  | rustls TLS/mTLS + RBAC (optional; SIGHUP / /v1/admin/reload-tls rotation)
  v
+----------------------- HomeKV node -----------------------+
|  1,024 logical shards (XXH3_64(key) & 1023)               |
|  - single: SingleNodeEngine (ShardStore)                  |
|  - actor:  ShardReplicaActor + Bodega leases + ActorWal   |
|  - raft:   PlacementNode + OpenRaft ("HKRW") + Raft WAL   |
|                                                           |
|  Data Plane v2 (:20003)  |  RESP2/3 (--resp_port)         |
|  gRPC homekv.v1 (:20001) |  HTTP /v1/* & obs (--metrics_port) |
+-----------------------------------------------------------+
```

Core decisions:

- **Shard-owned state:** one logical execution owner per shard; no global lock around the dataset.
- **Stable logical shards:** keys hash deterministically to 1,024 logical shards (`XXH3_64(key) & 1023`); gossip is strictly advisory and never reassigns authoritative ownership.
- **Strong consistency by default:** linearizable reads and writes are the default across both distributed modes; eventual/AP HLC LWW modes in `cluster-actor` are explicit opt-ins.
- **Live v2-only native data plane:** `--data_port` (alias `--compact_port`, default `20003`) serves Compact Data Plane v2 (`MAGIC = 0x484b`, `VERSION_V2 = 2`) with zero-alloc inline `GET` framing and batched metrics; `homekv.v1` gRPC (`:20001`), RESP2/RESP3 (`--resp_port`), and pure `/v1/*` HTTP-JSON (`--metrics_port`) complete the v1.0.0 surface.
- **Single-shard atomicity:** arbitrary cross-shard ACID transactions are intentionally out of scope.

See [docs/architecture.md](docs/architecture.md), [docs/consistency.md](docs/consistency.md), and [docs/roadmap.md](docs/roadmap.md).

## `v1.0.0` Benchmark Highlights & Rust vs. Zig

Headline full `--release` (`lto = "thin"`, `codegen-units = 1`) results from [`docs/v1-benchmark-report.md`](docs/v1-benchmark-report.md) (**shared 4-vCPU KVM VM, `authoritative_performance_result: false`**):

- **Single-Node (`P=64`, `50K` keys, `16B/64B`, in-memory):**
  - `compact-p64-get`: **`2,056,175 ops/s`** (`p50 426µs`, `p99 1,376µs`) — **`2.06x`** vs. Redis `7.0.15` (`998,254`), Valkey `7.2.14` (`950,888` 1T / `635,638` 4T), and Memcached `1.6.24` (`880,504`).
  - `resp3-p64-get`: **`2,031,374 ops/s`** (**`2.03x`** vs. Redis); `resp3-p64-80-20`: **`1,713,849 ops/s`** (**`1.81x`** vs. Valkey 1T).
  - `resp3-p1-get`: **`144,262 ops/s`** (**`+1.4%`** vs. Redis `142,246`, lower `p99` `262µs` vs. `303µs`); `compact-p1-get`: `139,935 ops/s` (`-1.6%` vs. Redis, lower `p99` `287µs` and `p99.9` `745µs`).
- **Large-Scale Cluster (`N=12`, `3` AZs, `1,024` shards, `RF=3`, `100% GET`, `P=64`):**
  - `actor-mem`: **`2,785,564 ops/s`** (`+23.8%` `N=3->12`, **`+13.8%`** vs. Redis Cluster `2,448,558`, **`+14.5%`** vs. Valkey Cluster `2,431,958`).
  - `actor-wal` (`wal_no_fsync` disclosed, `ulimit -n 4096`): **`2,975,001 ops/s`** (`+28.6%` `N=3->12`, **`+21.5%`** vs. Redis, **`+22.3%`** vs. Valkey).
  - Cluster `80/20 R/W` (semantic delta disclosed): `actor-mem` 1-RTT linearizable quorum `N=12` **`52,119 ops/s`** (`+29.0%` `N=3->12`); `raft-tcp` `fsync` WAL (`N=3`, shards `0-15`) **`216 ops/s`** (`err=0`).
- **Tier-4 Live Reconfig & Failover (`cluster-actor`):** `N=3 -> N=5` converged in **`526.4 ms`** (`max_outage_gap = 0 ms`, `42/42` probes OK, `0` lost keys, `0` split-brain); `SIGKILL` primary failover recovered in **`13,966.4 ms`** (`0` lost keys, `0` split-brain).
- **Tunable Eventual Mode (`Spec 0017`, `--consistency eventual`, `N=12`, full `--release`, `authoritative_performance_result: false`):**
  - `80/20 R/W` (`P=64`): `actor-eventual-mem-rf2-resp3` **`3,959,350 ops/s`** (**`+47.2%`** vs. Redis Cluster `2,689,587`, **`+53.0%`** vs. Valkey Cluster `2,587,628`, `+22.3%` `N=3->12`); `actor-eventual-mem-rf2` **`3,707,326 ops/s`** (`N=6`: `4,087,118`); `actor-eventual-mem` (`RF=3`) **`3,166,733 ops/s`** (**`37x`** vs. `actor-strong-mem-n12` `84,872 ops/s`).
  - `100% SET` (`P=64`): `actor-eventual-mem-rf2-resp3` **`2,540,614 ops/s`** (`N=6`: `2,734,877`; **`+18.6%`** vs. Redis `2,141,823`, **`+23.5%`** vs. Valkey `2,056,387`); `actor-eventual-mem-rf2` **`2,482,148 ops/s`** (**`+15.9%`** vs. Redis); `actor-eventual-mem` (`RF=3`) **`1,678,335 ops/s`** (**`81x`** vs. `actor-strong-mem-n12` `20,670 ops/s`).
  - `100% GET` (`P=64`): `actor-eventual-mem-resp3` (`RF=3`) **`4,859,829 ops/s`** (**`+48.7%`** vs. Redis `3,268,742`, **`+66.4%`** vs. Valkey `2,920,927`); `actor-eventual-mem-rf2-resp3` **`4,844,560 ops/s`**; `actor-eventual-mem-rf2` **`4,807,269 ops/s`**; `actor-eventual-mem` (`RF=3`) **`4,549,533 ops/s`**; `actor-eventual-wal` (`wal_no_fsync`) **`3,517,659 ops/s`**.
  - All `60/60` eventual cells recorded `errors=0`, `local_lease_reads_total=0`, `replica_syncs_applied_total > 0`, and `128/128` cross-replica LWW convergence. See [docs/v1-benchmark-report.md](docs/v1-benchmark-report.md) Section 5B and [docs/consistency.md](docs/consistency.md).

> Every published performance number follows [docs/benchmarking.md](docs/benchmarking.md) with consistency, durability, replication factor, and hardware stated explicitly. Dedicated pinned bare-metal `authoritative_performance_result: true` runs remain a post-`v1.0.0` hardware follow-up.

HomeKV `v1.0.0` remains **100% Rust** (`rustc 1.100.0`, pinned in [`rust-toolchain.toml`](rust-toolchain.toml)): architecture and hot-path optimizations delivered `4.58x` single-node and `585x–624x` cluster gains purely in Rust, deferring Zig FFI and `io_uring`/DPDK until bare-metal `perf` profiling justifies them. See [ADR 0001](docs/adr/0001-rust-vs-zig.md) and [ADR 0006](docs/adr/0006-v1-hot-path-and-rust-evaluation.md).

## Spec-Driven & Axiom-Verified Development

Significant changes start under [`specs/`](specs/README.md) with a **Requirements -> Design -> Tasks -> Native Common Lisp (`axiom.dsl` -> static `.edn`) Modeling & Cross-Family Review -> Implementation -> Verification** workflow, backed by executable bounded relation checks, finite-system projections (`conditional-key`), `defproof-law` Z3 `4.13.3` formal proofs with non-vacuous premise witnesses, and offline C4 visual architecture review & failure-injection campaigns (`visual-review.{html,md}`) under [`symbolics/`](symbolics/README.md).

| Spec | Title | Status |
| --- | --- | --- |
| [`0001`](specs/0001-homekv-v1/verification.md) | HomeKV v1 System Architecture | Verified (`v1.0.0`, `requirements.md` pinned) |
| [`0002`](specs/0002-baseline-benchmark/verification.md) | Baseline Benchmark (`M0`) | Verified |
| [`0003`](specs/0003-shard-owned-engine/verification.md) | Shard-Owned In-Memory Engine (`M1`) | Verified |
| [`0004`](specs/0004-compact-data-plane/verification.md) | Compact Pipelined Data Plane v1 (`M2`) | Verified |
| [`0005`](specs/0005-three-node-openraft/verification.md) | Three-Node OpenRaft Replication (`M3`) | Verified |
| [`0006`](specs/0006-multi-raft-placement/verification.md) | Multi-Raft Placement and Rebalancing (`M4`) | Verified |
| [`0007`](specs/0007-persistence-hardening/verification.md) | Persistence & Snapshot Hardening + `hkvwal` (`M5`) | Verified |
| [`0008`](specs/0008-rich-data-structures-ttl-cas/verification.md) | Rich Data Structures, Deterministic TTL, CAS & Dedup (`M8`) | Verified |
| [`0009`](specs/0009-compact-protocol-v2-rust-sdk/verification.md) | Compact Data Plane v2 & `HomeKvClient` Rust SDK (`M9`) | Verified ([evidence](docs/m9-verification-evidence.md), PR #139) |
| [`0010`](specs/0010-modular-cluster-and-tellus-actor-mode/verification.md) | Modular Feature Isolation & `tellus` Actor Mode | Verified (PR #142) |
| [`0011`](specs/0011-vopr-failure-simulation/verification.md) | Dual-Mode VOPR Deterministic Failure Simulation (`hkvsim`) | Verified (PR #144) |
| [`0012`](specs/0012-v040-release-hardening/verification.md) | v0.4.0 Release Hardening, Observability, `hkvctl` v2 & Release CI | Verified (PR #145) |
| [`0013`](specs/0013-multiprocess-raft-and-actor-reconfig/verification.md) | Multi-Process Raft TCP Wire & Actor Joint-Quorum Reconfig | Verified (PR #146) |
| [`0014`](specs/0014-tls-mtls-and-auth/verification.md) | `rustls` TLS/mTLS, RBAC Auth & Raft Peer mTLS | Verified (PR #147) |
| [`0015`](specs/0015-v1-apis-resp3-wal-admin/verification.md) | Pure `/v1/*` APIs, `homekv.v1` gRPC, RESP2/3 & `hkvwal` Parity | Verified (PR #148) |
| [`0016`](specs/0016-v100-benchmarks-and-release/verification.md) | Comparative Benchmarks, ADR 0006 & `v1.0.0` Release Cut | Verified (`v1.0.0`) |
| [`0017`](specs/0017-tunable-consistency-and-eventual-bench/verification.md) | Tunable Consistency & Eventual Mode Benchmarks | Verified |
| [`0018`](specs/0018-actor-write-amp-and-shared-wal/verification.md) | Cluster-Actor Write Amplification & Shared WAL | Verified |
| [`0019`](specs/0019-range-scan-and-ordered-index/verification.md) | Ordered Range Scanning & Unified Ordered Index | Verified |
| [`0020`](specs/0020-tiered-sst-kvs-and-cold-storage/verification.md) | Pluggable Tiered KV-Separated SST Checkpoint & Cold Storage | Verified |
| [`0021`](specs/0021-reviewable-symbolics/verification.md) | Reviewable HomeKV Symbolics | Merged (PR #155) |
| [`0022`](specs/0022-axiom-cl-dsl-and-c4-review/verification.md) | Native Common Lisp Axiom DSL, C4 Visual Architecture Review & Failure Injection | Verified (PR #156) |

See [docs/roadmap.md](docs/roadmap.md) for the completed `v0.1`–`v1.0.0` delivery summary and post-`v1.0.0` bare-metal benchmark follow-up. See [CHANGELOG.md](CHANGELOG.md) for release notes and [CONTRIBUTING.md](CONTRIBUTING.md) before opening a PR.

## Build

Prerequisites: Rust `1.100.0` (see [`rust-toolchain.toml`](rust-toolchain.toml)) and `protoc` (`sudo apt-get install protobuf-compiler libprotobuf-dev` on Ubuntu/Debian, or [protobuf releases](https://github.com/protocolbuffers/protobuf/releases)).

```bash
# Default combined build (cluster-raft + cluster-actor + gossip)
cargo build --release --locked

# Fast incremental local development/tuning profile (no LTO, parallel codegen)
# NOTE: Always publish benchmarks and release binaries with `--release` (`lto = "thin"`, `codegen-units = 1`).
cargo build --profile fast-release --locked --bin homekv --bin hkvv1bench

# Pure single-node build (zero openraft, zero tellus, zero gossip)
cargo build --release --locked --no-default-features --bin homekv --bin hkvctl --bin hkvwal --bin hkvv1bench

# Actor-model distributed build (tellus, zero openraft)
cargo build --release --locked --no-default-features --features cluster-actor --bin homekv --bin hkvctl --bin hkvwal --bin hkvsim --bin hkvv1bench

# OpenRaft Multi-Raft + Placement build (zero tellus)
cargo build --release --locked --no-default-features --features cluster-raft --bin homekv --bin hkvctl --bin hkvwal --bin hkvsim --bin hkvv1bench
```

## Running `homekv`

All three server modes bind the live v2-only Compact Data Plane listener (`--data_port`, alias `--compact_port`, default `20003`), optionally bind the RESP2/RESP3 gateway (`--resp_port`, `--resp_host`, `--resp_mode {direct,proxy,cluster}`), support structured stderr logging via `--log_level` (`trace|debug|info|warn|error|off`, default `info`), and handle graceful `SIGINT`/`SIGTERM` shutdown and live `SIGHUP` TLS certificate rotation.

Add `--metrics_host 127.0.0.1 --metrics_port 20004` (omitted by default) to expose the bounded HTTP/1.1 (or HTTPS with `--tls_cert`/`--tls_key`) observability and pure `/v1/*` JSON API server (`<= 8192`-byte header cap returning `431`, `5s` I/O timeout, max `32` concurrent connections):

- **Observability:** `GET /healthz`, `GET /readyz` (`200`/`503`), `GET /metrics` (fixed-cardinality Prometheus `0.0.4`)
- **Pure `/v1/*` HTTP-JSON API:** `/v1/kv`, `/v1/kv/<key>`, `/v1/batch`, `/v1/int/*`, `/v1/hash/*`, `/v1/list/*`, `/v1/set/*`, `/v1/zset/*`, `/v1/topology`
- **Online Admin:** `/v1/admin/status`, `/v1/admin/shard`, `/v1/admin/drain`, `/v1/admin/transfer-leader`, `/v1/admin/reload-tls`

Add `rustls` TLS/mTLS and RBAC auth across Data Plane v2, gRPC `homekv.v1`, HTTP `/v1/*`, and (with `--raft_peer_tls`) `"HKRW"` Raft peer sockets:

- `--tls_cert <PEM> --tls_key <PEM>` (server TLS 1.3/1.2)
- `--tls_ca_cert <PEM> --tls_client_auth {none,optional,require}` (mTLS verification)
- `--tls_handshake_timeout_ms <MS>` (abort silent peers; default bounded)
- `--auth_tokens_file <FILE> --require_auth` (`subtle::ConstantTimeEq` token & CN/SAN RBAC: `ReadOnly`, `ReadWrite`, `Admin`)
- `--raft_peer_tls` (enforce mutual TLS on multi-process Raft peer RPC sockets)

```bash
# Single-node mode (gRPC homekv.v1 :20001, Data Plane v2 :20003, RESP2/3 :6380, HTTP /v1/* :20004)
./target/release/homekv \
  --cluster_mode single \
  --host 127.0.0.1 --port 20001 \
  --data_port 20003 \
  --resp_port 6380 --resp_mode direct \
  --metrics_port 20004 \
  --log_level info

# Actor-model cluster mode — fail-closed defaults:
#   --actor_write_consistency linearizable
#   --actor_read_consistency  linearizable
#   --actor_rf defaults to 3 when --actor_bind is supplied, or 1 when local
#   STRICT XOR: pass --actor_data_dir <DIR> OR explicit --actor_ephemeral_memory
./target/release/homekv \
  --cluster_mode actor \
  --actor_node_id 1 \
  --actor_region us-east-1 --actor_zone us-east-1a \
  --actor_bind 127.0.0.1:21001 \
  --actor_rf 3 \
  --actor_write_consistency linearizable \
  --actor_read_consistency linearizable \
  --actor_read_lease_scope all-replicas \
  --actor_routing forward \
  --actor_data_dir ./homekv-actor \
  --actor_snapshot_interval 128 \
  # Optional WiscKey-style KV-separated SST/BlobLog checkpoint engine (default: snapshot)
  # --actor_checkpoint_engine tiered-sst-kvs \
  # --actor_kv_sep_threshold_bytes 128 \
  # --actor_hot_memory_budget_bytes <BYTES> \
  --actor_tls_cert ./node.crt --actor_tls_key ./node.key \
  --actor_tls_roots ./ca.crt --actor_tls_server_name node-1 \
  --data_port 20003 \
  --metrics_port 20004 \
  --log_level info

# Multi-process OpenRaft Multi-Raft / Placement mode (TCP `"HKRW"` wire + optional --raft_peer_tls mTLS)
./target/release/homekv \
  --cluster_mode raft \
  --raft_node_id 1 \
  --raft_peer_bind 127.0.0.1:22001 \
  --raft_peers 1=127.0.0.1:22001,2=127.0.0.1:22002,3=127.0.0.1:22003 \
  --raft_data_peers 1=127.0.0.1:20003,2=127.0.0.1:20013,3=127.0.0.1:20023 \
  --placement_data_dir ./homekv-placement \
  --data_port 20003 \
  --metrics_port 20004 \
  --log_level info
```

> Use mTLS (`--actor_tls_cert`, `--actor_tls_key`, `--actor_tls_roots`, `--actor_tls_server_name`) for production `cluster-actor` QUIC remoting and `--raft_peer_tls` with `--tls_cert`/`--tls_key`/`--tls_ca_cert` for production `cluster-raft` TCP remoting (`--actor_insecure_dev_tls` is for local development only).

## CLI & Verification Tools

### `hkvctl` (Compact Data Plane v2 CLI & REPL)

`hkvctl` connects over Compact Data Plane v2 (`20003` by default) via `homekv::client::HomeKvClient`, supports TLS + token auth (`--tls-ca-cert`, `--auth-token-file`), lossless binary rendering (`--hex`), structured JSON output (`--json`), safe `key=value` parsing via `split_once('=')`, optional HTTP observability queries (`--metrics-addr`), and persistent-session interactive/piped `repl`.

```bash
./target/release/hkvctl --endpoints 127.0.0.1:20003 set greeting=a=b=c --ttl-ms 60000
./target/release/hkvctl --endpoints 127.0.0.1:20003 get greeting
./target/release/hkvctl --endpoints 127.0.0.1:20003 hset user:1 name alice
./target/release/hkvctl --endpoints 127.0.0.1:20003 topology
./target/release/hkvctl --endpoints 127.0.0.1:20003 --metrics-addr 127.0.0.1:20004 health
./target/release/hkvctl --endpoints 127.0.0.1:20003 repl
```

### `hkvwal` (Feature-Portable Offline WAL Inspection & Verification)

Available across **all four Cargo feature modes** (`single-node`, `cluster-actor`, `cluster-raft`, `combined`). Read-only inspection and checksum verification for both Raft WAL directories (`HKVWAL01`/`HKVMTA01`) and `cluster-actor` `ActorWalStore` directories (`HKVAWL01`/`HKVAMT01`/`HKVASN01`/`HKVAID01`), distinguishing newest-segment torn tails from corruption:

```bash
./target/release/hkvwal inspect ./homekv-placement/group-0/wal
./target/release/hkvwal verify ./homekv-actor/shard-0 --json
```

### `hkvsim` (Dual-Mode Deterministic VOPR Failure Simulator)

Requires `--features cluster-actor` and/or `--features cluster-raft`. Exercises virtual monotonic clocks (`±5%` skew), packet-switched asymmetric gray partitions, on-disk storage faults, majority core-quorum healing, WGL linearizability checking, `N=5, RF=3` joint-quorum reconfig campaigns, and negative-control bug mutations:

```bash
./target/release/hkvsim --backend both --seed 1 --profile radioactive --topology rf3-multi-az --verify-replay
./target/release/hkvsim --backend both --verify-mutations
```

### `hkvv1bench` (Multi-Protocol Comparative Benchmark Harness)

Runs seed-deterministic corpora across Compact Data Plane v2, RESP2/RESP3, Memcached ASCII, and `homekv.v1` gRPC with in-tree HDR nanosecond histograms (`p50`/`p95`/`p99`/`p99.9`), `VmRSS` bytes/key, CPU%, explicit semantic disclosures, and fail-closed `authoritative_performance_result`. See [`docs/v1-benchmark-report.md`](docs/v1-benchmark-report.md) for exact suite commands.

```bash
./target/release/hkvv1bench single-suite \
  --config benchmarks/configs/v1-single-node.json \
  --homekv-bin ./target/release/homekv \
  --cargo-profile release \
  --only-headline --include-grpc \
  --output benchmarks/results/v1-single-node-headline-final.json
```

## Engineering principles

1. **Specs before semantics.** Significant behavioral or architectural changes are accepted in `specs/` before implementation.
2. **Correctness before benchmark wins.** No performance result is meaningful if the compared semantics differ silently.
3. **Tail latency matters.** p99/p99.9, CPU saturation behavior, and recovery spikes are first-class metrics.
4. **Failure behavior is part of the API.** Partitions, stale leaders, retries, and reconfiguration must have explicit semantics.
5. **Measure before rewriting.** Architecture and language choices are benchmarked against baselines.
6. **Keep the hot path small.** Data-plane dependencies and allocations should be justified by profiling.

## License

See [LICENSE](LICENSE).
