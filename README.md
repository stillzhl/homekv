# HomeKV

**HomeKV is a memory-first, strongly consistent distributed key-value database focused on predictable low latency, high throughput, and rigorous failure semantics.**

As of **`v0.4.0`**, HomeKV has moved well beyond its initial prototype: it provides a shared-nothing shard-owned storage engine (no whole-store copy-on-write MVCC), rich single-shard data types (`Bytes`, `Int64`, `Hash`, `List`, `Set`, `ZSet`) with CAS, deterministic TTL, and replicated idempotency deduplication, Compact Data Plane v2 with a shard-aware `HomeKvClient` Rust SDK, selectable **`single-node`**, **`cluster-actor`** (0-RTT Bodega Roster Leases + `ActorWalStore`), and **`cluster-raft`** (OpenRaft Multi-Raft + Placement) backends behind Cargo feature flags, a dual-mode deterministic VOPR failure simulator (`hkvsim`), offline WAL inspection (`hkvwal`), bounded HTTP observability (`/healthz`, `/readyz`, `/metrics`), and a re-platformed `hkvctl` v2 CLI/REPL.

## Architecture & Modes

HomeKV isolates compilation behind Cargo features and a cluster-neutral `src/cluster/` boundary so operators pay only for the runtime they choose:

| Cargo feature mode | Distributed runtime | Highlights |
| --- | --- | --- |
| `single-node` (`--no-default-features`) | None (zero `openraft`, zero `tellus`, zero `gossip`) | Embedded shard-owned engine, rich data structures, CAS/TTL, Compact Data Plane v1/v2, `HomeKvClient`, `homekv` + `hkvctl`. |
| `cluster-actor` | [`tellus`](https://github.com/stillzhl/tellus-rs) `0.6.0` (zero `openraft`) | Multi-AZ / multi-region rendezvous sharding (`RegionAndZoneSpread`), epoch-fenced single-writer primary actors (1-RTT writes), **Bodega monotonic Roster Leases** (0-RTT local linearizable reads with dirty-slot read holding and zero wall-clock sync), tunable HLC LWW modes, Death Watch failover, QUIC remoting, durable `ActorWalStore` segmented WAL/snapshots (`HKVAID01`/`HKVAWL01`/`HKVAMT01`/`HKVASN01`), and fixed 24-series actor metrics. See [ADR 0005](docs/adr/0005-tellus-actor-cluster-model.md). |
| `cluster-raft` | OpenRaft `0.9.25` (zero `tellus`) | Per-shard Multi-Raft replication groups with Raft-replicated placement catalog (`PlacementNode`), live membership movement and deterministic rebalancing, segmented Raft WAL (`HKVWAL01`/`HKVMTA01`) with group commit, Snapshot v2 hardening, and offline `hkvwal` verification. See [ADR 0002](docs/adr/0002-openraft-consensus.md). |
| `default` / combined | `cluster-raft` + `cluster-actor` + `gossip` | Compiles both distributed backends plus legacy advisory UDP gossip utilities (`homekv`, `hkvctl`, `hkvsim`, `hkvwal`). |

```text
client (HomeKvClient / hkvctl v2)
  |
  | Compact Data Plane v2 (:20003), shard-map-aware routing + IdempotencyToken
  v
+----------------------- HomeKV node -----------------------+
|  1,024 logical shards (XXH3_64(key) & 1023)               |
|  - single: SingleNodeEngine (ShardStore)                  |
|  - actor:  ShardReplicaActor + Bodega leases + ActorWal   |
|  - raft:   PlacementNode + OpenRaft groups + Raft WAL     |
|                                                           |
|  Legacy gRPC (:20001)   |   HTTP obs (--metrics_port)     |
+-----------------------------------------------------------+
```

Core decisions:

- **Shard-owned state:** one logical execution owner per shard; no global lock around the dataset.
- **Stable logical shards:** keys hash deterministically to 1,024 logical shards (`XXH3_64(key) & 1023`); gossip is strictly advisory and never reassigns authoritative ownership.
- **Strong consistency by default:** linearizable reads and writes are the default across both distributed modes; eventual/AP HLC LWW modes in `cluster-actor` are explicit opt-ins.
- **Native data-plane protocol:** Compact Data Plane v2 (`MAGIC = 0x484b`, `VERSION_V2 = 2`, coexisting with `VERSION_V1 = 1`) is the primary hot path; gRPC/Tonic remains available for legacy compatibility.
- **Single-shard atomicity:** arbitrary cross-shard ACID transactions are intentionally out of scope.

See [docs/architecture.md](docs/architecture.md), [docs/consistency.md](docs/consistency.md), and [docs/roadmap.md](docs/roadmap.md).

## North Star & Rust vs. Zig

HomeKV treats latency, throughput, tail stability, memory efficiency, and recovery speed as measurable engineering goals rather than unverified claims. Every published performance number must follow [docs/benchmarking.md](docs/benchmarking.md) with consistency, durability, replication factor, and hardware stated explicitly.

HomeKV remains **Rust-first** (`rustc 1.100.0`, pinned in [`rust-toolchain.toml`](rust-toolchain.toml)). Controlled Rust-vs-Zig hot-path experiments are scoped to post-stabilization benchmarking; see [docs/adr/0001-rust-vs-zig.md](docs/adr/0001-rust-vs-zig.md).

## Spec-Driven & Axiom-Verified Development

Significant changes start under [`specs/`](specs/README.md) with a **Requirements -> Design -> Tasks -> `.axl` Modeling & Review -> Implementation -> Verification** workflow, backed by executable checks and pure-Axiom formal proofs under [`symbolics/`](symbolics/README.md).

| Spec | Title | Status |
| --- | --- | --- |
| [`0001`](specs/0001-homekv-v1/requirements.md) | HomeKV v1 System Architecture | Accepted (umbrella) |
| [`0002`](specs/0002-baseline-benchmark/verification.md) | Baseline Benchmark (`M0`) | Verified |
| [`0003`](specs/0003-shard-owned-engine/verification.md) | Shard-Owned In-Memory Engine (`M1`) | Verified |
| [`0004`](specs/0004-compact-data-plane/verification.md) | Compact Pipelined Data Plane v1 (`M2`) | Verified |
| [`0005`](specs/0005-three-node-openraft/verification.md) | Three-Node OpenRaft Replication (`M3`) | Verified |
| [`0006`](specs/0006-multi-raft-placement/verification.md) | Multi-Raft Placement and Rebalancing (`M4`) | Verified |
| [`0007`](specs/0007-persistence-hardening/verification.md) | Persistence & Snapshot Hardening + `hkvwal` (`M5`) | Verified |
| [`0008`](specs/0008-rich-data-structures-ttl-cas/verification.md) | Rich Data Structures, Deterministic TTL, CAS & Dedup (`M8`) | Verified |
| [`0009`](specs/0009-compact-protocol-v2-rust-sdk/verification.md) | Compact Data Plane v2 & `HomeKvClient` Rust SDK (`M9`) | Verified ([evidence](docs/m9-verification-evidence.md), PR #139) |
| [`0010`](specs/0010-modular-cluster-and-tellus-actor-mode/verification.md) | Modular Feature Isolation & `tellus` Actor Mode | Verified |
| [`0011`](specs/0011-vopr-failure-simulation/verification.md) | Dual-Mode VOPR Deterministic Failure Simulation (`hkvsim`) | Verified |
| [`0012`](specs/0012-v040-release-hardening/verification.md) | v0.4.0 Release Hardening, Observability, `hkvctl` v2 & Release CI | In progress (`v0.4.0`) |

See [docs/roadmap.md](docs/roadmap.md) for the completed `v0.1`–`v0.4.0` foundation and remaining `v1.0.0` tracks (multi-process Raft TCP/QUIC transport, consensus-safe joint-quorum `cluster-actor` dynamic membership, client data-plane TLS/mTLS & auth, RESP2/RESP3 gateway, `hkvwal` parity for `ActorWalStore`, and dedicated-hardware comparative benchmarks). See [CHANGELOG.md](CHANGELOG.md) for release notes and [CONTRIBUTING.md](CONTRIBUTING.md) before opening a PR.

## Build

Prerequisites: Rust `1.100.0` (see [`rust-toolchain.toml`](rust-toolchain.toml)) and `protoc` (`sudo apt-get install protobuf-compiler libprotobuf-dev` on Ubuntu/Debian, or [protobuf releases](https://github.com/protocolbuffers/protobuf/releases)).

```bash
# Default combined build (cluster-raft + cluster-actor + gossip)
cargo build --release --locked

# Pure single-node build (zero openraft, zero tellus, zero gossip)
cargo build --release --locked --no-default-features --bin homekv --bin hkvctl

# Actor-model distributed build (tellus, zero openraft)
cargo build --release --locked --no-default-features --features cluster-actor --bin homekv --bin hkvctl --bin hkvsim

# OpenRaft Multi-Raft + Placement build (zero tellus)
cargo build --release --locked --no-default-features --features cluster-raft --bin homekv --bin hkvctl --bin hkvsim --bin hkvwal
```

## Running `homekv`

All three server modes bind the Compact Data Plane v2 listener (`--compact_port`, default `20003`), support structured stderr logging via `--log_level` (`trace|debug|info|warn|error|off`, default `info`) with zero request payloads printed to `stdout`, and handle graceful `SIGINT`/`SIGTERM` shutdown (flipping `/readyz` to `503` and draining cleanly with exit status `0` while keeping WAL state durable).

Add `--metrics_host 127.0.0.1 --metrics_port 20004` (omitted by default) to expose the optional bounded HTTP/1.1 observability server (`<= 8192`-byte header cap returning `431`, `5s` I/O timeout, max `32` concurrent connections):

- `GET /healthz` — `200 OK` while alive
- `GET /readyz` — `200 OK` when ready, `503 Service Unavailable` while uninitialized or draining
- `GET /metrics` — `200 OK`, fixed-cardinality Prometheus `0.0.4` text format (zero dynamic key/client/shard labels)

```bash
# Single-node mode (gRPC :20001, Data Plane v2 :20003, HTTP observability :20004)
./target/release/homekv \
  --cluster_mode single \
  --host 127.0.0.1 --port 20001 \
  --compact_port 20003 \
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
  --actor_insecure_dev_tls \
  --compact_port 20003 \
  --metrics_port 20004 \
  --log_level info

# Local ephemeral actor run (explicit opt-in; no disk WAL):
./target/release/homekv \
  --cluster_mode actor \
  --actor_ephemeral_memory \
  --compact_port 20003 \
  --metrics_port 20004

# Optional tunable HLC LWW mode for AP multi-region actor workloads:
#   --actor_write_consistency local-quorum --actor_read_consistency local-one

# OpenRaft Multi-Raft / Placement mode
./target/release/homekv \
  --cluster_mode raft \
  --placement_data_dir ./homekv-placement \
  --compact_port 20003 \
  --metrics_port 20004 \
  --log_level info
```

> Use mTLS (`--actor_tls_cert`, `--actor_tls_key`, `--actor_tls_roots`, `--actor_tls_server_name`) for production `cluster-actor` QUIC remoting; `--actor_insecure_dev_tls` is for local development only.

## CLI & Verification Tools

### `hkvctl` (Compact Data Plane v2 CLI & REPL)

`hkvctl` connects over Compact Data Plane v2 (`20003` by default) via `homekv::client::HomeKvClient`, supports lossless binary rendering (`--hex`), structured JSON output (`--json`), safe `key=value` parsing via `split_once('=')` (preserving `=` in values), optional HTTP observability queries (`--metrics-addr`), and optional legacy gRPC fallback (`--grpc-addr`).

```bash
# Strings, values containing '=', CAS/TTL, and atomic counters
./target/release/hkvctl --endpoints 127.0.0.1:20003 set greeting=a=b=c --ttl-ms 60000
./target/release/hkvctl --endpoints 127.0.0.1:20003 get greeting
./target/release/hkvctl --endpoints 127.0.0.1:20003 --json get greeting
./target/release/hkvctl --endpoints 127.0.0.1:20003 --hex get raw-bytes
./target/release/hkvctl --endpoints 127.0.0.1:20003 incr hits 1

# Rich collections (Hash, List, Set, ZSet)
./target/release/hkvctl --endpoints 127.0.0.1:20003 hset user:1 name alice
./target/release/hkvctl --endpoints 127.0.0.1:20003 hgetall user:1
./target/release/hkvctl --endpoints 127.0.0.1:20003 lpush jobs task-1
./target/release/hkvctl --endpoints 127.0.0.1:20003 sadd tags rust db
./target/release/hkvctl --endpoints 127.0.0.1:20003 zadd scores 42 alice

# Topology and observability
./target/release/hkvctl --endpoints 127.0.0.1:20003 topology
./target/release/hkvctl --endpoints 127.0.0.1:20003 --metrics-addr 127.0.0.1:20004 health
./target/release/hkvctl --endpoints 127.0.0.1:20003 --metrics-addr 127.0.0.1:20004 metrics

# Persistent-session interactive or piped REPL (preserves IdempotencySession & routes)
./target/release/hkvctl --endpoints 127.0.0.1:20003 repl
```

### `hkvwal` (Offline Raft WAL Inspection & Verification)

Requires feature `cluster-raft`. Read-only inspection and checksum verification distinguishing newest-segment torn tails from corruption:

```bash
./target/release/hkvwal inspect ./homekv-placement/group-0/wal
./target/release/hkvwal verify ./homekv-placement/group-0/wal --json
```

### `hkvsim` (Dual-Mode Deterministic VOPR Failure Simulator)

Requires `--features cluster-actor` and/or `--features cluster-raft`. Exercises virtual monotonic clocks (`±5%` skew), packet-switched asymmetric gray partitions, on-disk storage faults, majority core-quorum healing, WGL linearizability checking, and 12 negative-control bug mutations (`6` Actor + `6` Raft):

```bash
# Single deterministic seed replay check across both compiled backends
./target/release/hkvsim --backend both --seed 1 --profile radioactive --topology rf3-multi-az --verify-replay

# Verify all 12 compiled negative-control bug mutations are caught
./target/release/hkvsim --backend both --verify-mutations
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
