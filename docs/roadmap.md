# HomeKV Roadmap

HomeKV follows a versioned, spec-first roadmap tracked under [Issue #138](https://github.com/stillzhl/homekv/issues/138). Every major milestone starts with a normative spec under [`specs/`](../specs/README.md), machine-validated Axiom `.axl` models before implementation, and reproducible verification evidence before promotion to `Verified`.

## Completed Foundation (`v0.1.0` – `v0.4.0`)

| Release | Specs | Milestone Summary | Status |
| --- | --- | --- | --- |
| `v0.1.0` | [`0001`](../specs/0001-homekv-v1/requirements.md), [`0002`](../specs/0002-baseline-benchmark/verification.md) | System-level v1 architecture contract (`0001`, Accepted umbrella); initial Tonic/gRPC prototype, COW MVCC baseline, and reproducible M0 benchmark harness (`hkvbench`, `hkvmem`). | `0002` Verified (`0001` Accepted) |
| `v0.2.0` | [`0003`](../specs/0003-shard-owned-engine/verification.md), [`0004`](../specs/0004-compact-data-plane/verification.md), [`0005`](../specs/0005-three-node-openraft/verification.md) | Shared-nothing shard-owned in-memory engine (replacing whole-store COW MVCC), Compact Data Plane v1 pipelined wire protocol, and 3-node OpenRaft replication with linearizable reads and failover. | Verified |
| `v0.3.0` | [`0006`](../specs/0006-multi-raft-placement/verification.md), [`0007`](../specs/0007-persistence-hardening/verification.md), [`0008`](../specs/0008-rich-data-structures-ttl-cas/verification.md) | Multi-Raft placement catalog and rebalancing (`PlacementNode`), segmented WAL + group commit + Snapshot v2 hardening + `hkvwal`, rich data structures (`Bytes`, `Int64`, `Hash`, `List`, `Set`, `ZSet`), deterministic consensus TTL, CAS, replicated idempotency deduplication, and initial Axiom executable architecture gate. | Verified |
| `v0.4.0` | [`0009`](../specs/0009-compact-protocol-v2-rust-sdk/verification.md), [`0010`](../specs/0010-modular-cluster-and-tellus-actor-mode/verification.md), [`0011`](../specs/0011-vopr-failure-simulation/verification.md), [`0012`](../specs/0012-v040-release-hardening/verification.md) | Compact Data Plane v2 + shard-aware `HomeKvClient` Rust SDK (`0009`, PR #139 `99ba684`), modular Cargo feature isolation + `cluster-actor` with 0-RTT Bodega Roster Leases & `ActorWalStore` (`0010`, PR #142 `ecc2375`), pure-Axiom migration (PR #143 `16e16ed`), dual-mode VOPR deterministic failure simulator `hkvsim` (`0011`, PR #144 `94e9217`), and v0.4.0 release hardening (`0012`, PR #145 `8f3cd5b`). | Verified |
| `v1.0.0` | [`0001`](../specs/0001-homekv-v1/verification.md), [`0013`](../specs/0013-multiprocess-raft-and-actor-reconfig/verification.md), [`0014`](../specs/0014-tls-mtls-and-auth/verification.md), [`0015`](../specs/0015-v1-apis-resp3-wal-admin/verification.md), [`0016`](../specs/0016-v100-benchmarks-and-release/verification.md) | Multi-process `cluster-raft` `"HKRW"` TCP wire + `cluster-actor` joint-quorum (`N > RF`) reconfig (`0013`, PR #146 `06f9e81`), `rustls` TLS/mTLS + RBAC auth + Raft peer mTLS + `SIGHUP` rotation (`0014`, PR #147 `13c37f6`), pure `/v1/*` HTTP-JSON + `homekv.v1` gRPC + live v2-only data plane + RESP2/RESP3 gateway + feature-portable `hkvwal` parity (`0015`, PR #148 `1544b90`), `hkvv1bench` comparative suite + hot-path optimizations + ADR 0006 + `v1.0.0` release cut (`0016`). | Verified |

> Early planning docs used labels `M0`–`M9` for internal milestones: `M0`–`M5` and `M8`–`M9` map directly to Specs `0002`–`0009` above.

## Completed `v1.0.0` Tracks

All six `v1.0.0` engineering tracks are completed and verified on `v1.0.0`:

1. **`cluster-raft` multi-process TCP peer transport & wire admission — `Verified`** ([`Spec 0013`](../specs/0013-multiprocess-raft-and-actor-reconfig/verification.md), PR `#146` `06f9e81`)
   - Shipped framed `"HKRW"` v1 TCP peer transport (`src/cluster/raft_wire.rs`) with pre-allocation caps (`4 MiB` / `16 MiB`), peer ID validation, drop-cancellation accounting, and 3-OS-process failover/catch-up tests.

2. **`cluster-actor` consensus-safe joint-quorum (`N > RF`) dynamic membership reconfiguration — `Verified`** ([`Spec 0013`](../specs/0013-multiprocess-raft-and-actor-reconfig/verification.md), PR `#146` `06f9e81`)
   - Shipped `ShardReconfigState` (`Stable -> Joint -> Stable`) enforcing `maj(C_old) && maj(C_new)` + union `active_leased_roster`, `ceil(L + DELTA)` guard waits, `symbolics/formal/actor_leases.axl` extended to `23` obligations (`72/72` Z3 suite), and `hkvsim` `N=5, RF=3` campaigns.

3. **Client data-plane TLS/mTLS & authentication — `Verified`** ([`Spec 0014`](../specs/0014-tls-mtls-and-auth/verification.md), PR `#147` `13c37f6`)
   - Shipped `rustls 0.23.49` TLS 1.3/1.2 + mTLS + `subtle::ConstantTimeEq` token/CN-SAN RBAC across Data Plane v2, gRPC, HTTP observability, `HomeKvClient`, `hkvctl`, and `"HKRW"` Raft peer mTLS (`--raft_peer_tls`), with `SIGHUP` and `/v1/admin/reload-tls` zero-drop cert rotation.

4. **RESP2/RESP3 gateway + pure `/v1/*` HTTP-JSON & `homekv.v1` gRPC APIs — `Verified`** ([`Spec 0015`](../specs/0015-v1-apis-resp3-wal-admin/verification.md), PR `#148` `1544b90`)
   - Shipped `--resp_port` / `--resp_mode {direct,proxy,cluster}` zero-copy RESP2/RESP3 gateway, pure `/v1/*` HTTP-JSON routes (`/v1/kv`, `/v1/batch`, `/v1/int/*`, `/v1/hash/*`, `/v1/list/*`, `/v1/set/*`, `/v1/zset/*`, `/v1/topology`, `/v1/admin/*`), `homekv.v1` gRPC service, and live v2-only Compact Data Plane (`--data_port`, alias `--compact_port`).

5. **`hkvwal` parity for `ActorWalStore` & online admin — `Verified`** ([`Spec 0015`](../specs/0015-v1-apis-resp3-wal-admin/verification.md), PR `#148` `1544b90`)
   - Made `hkvwal` feature-portable across all 4 Cargo feature modes, inspecting/verifying both Raft (`HKVWAL01`/`HKVMTA01`) and `ActorWalStore` (`HKVAWL01`/`HKVAMT01`/`HKVASN01`/`HKVAID01`) directories, plus online admin endpoints (`/v1/admin/{status,shard,drain,transfer-leader,reload-tls}`).

6. **Comparative benchmarks, hot-path optimization & Rust vs. Zig evaluation — `Verified` (non-authoritative shared VM disclosed)** ([`Spec 0016`](../specs/0016-v100-benchmarks-and-release/verification.md), [`docs/v1-benchmark-report.md`](v1-benchmark-report.md), [`ADR 0006`](adr/0006-v1-hot-path-and-rust-evaluation.md))
   - Shipped `hkvv1bench` (`benchmarks/configs/v1-*.json`, raw JSON artifacts with SHA-256 digests under `benchmarks/results/`), full `--release` (`lto = "thin"`, `codegen-units = 1`) Single-Node (`2.06M ops/s`, `1.80x–2.06x` vs Redis/Valkey/Memcached at `P=64`), Cluster (`N=3..12`, `2.79M–2.98M ops/s` `100% GET`), and Tier-4 (`526.4 ms` live `N=3->5`, `0` lost keys, `0` split-brain) results, plus [ADR 0006](adr/0006-v1-hot-path-and-rust-evaluation.md) retaining 100% Rust for `v1.0.0`.
   - **Post-`v1.0.0` hardware follow-up**: Re-running `hkvv1bench` on dedicated, pinned bare-metal Linux hardware to publish **`authoritative_performance_result: true`** results (including `perf` `cycles/op`, `fsync=true` `cluster-actor` large-dataset runs, and controlled bare-metal Rust-vs-Zig / `io_uring` experiments) remains a post-`v1.0.0` follow-up.

## Out of Scope for `v1.0.0`

- Arbitrary cross-shard multi-key ACID transactions
- SQL query execution or secondary indexes
- Gossip-driven authoritative shard ownership or leadership changes (gossip remains advisory only)
