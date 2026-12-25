# HomeKV Roadmap

HomeKV follows a versioned, spec-first roadmap tracked under [Issue #138](https://github.com/stillzhl/homekv/issues/138). Every major milestone starts with a normative spec under [`specs/`](../specs/README.md), machine-validated Axiom `.axl` models before implementation, and reproducible verification evidence before promotion to `Verified`.

## Completed Foundation (`v0.1.0` – `v0.4.0`)

| Release | Specs | Milestone Summary | Status |
| --- | --- | --- | --- |
| `v0.1.0` | [`0001`](../specs/0001-homekv-v1/requirements.md), [`0002`](../specs/0002-baseline-benchmark/verification.md) | System-level v1 architecture contract (`0001`, Accepted umbrella); initial Tonic/gRPC prototype, COW MVCC baseline, and reproducible M0 benchmark harness (`hkvbench`, `hkvmem`). | `0002` Verified (`0001` Accepted) |
| `v0.2.0` | [`0003`](../specs/0003-shard-owned-engine/verification.md), [`0004`](../specs/0004-compact-data-plane/verification.md), [`0005`](../specs/0005-three-node-openraft/verification.md) | Shared-nothing shard-owned in-memory engine (replacing whole-store COW MVCC), Compact Data Plane v1 pipelined wire protocol, and 3-node OpenRaft replication with linearizable reads and failover. | Verified |
| `v0.3.0` | [`0006`](../specs/0006-multi-raft-placement/verification.md), [`0007`](../specs/0007-persistence-hardening/verification.md), [`0008`](../specs/0008-rich-data-structures-ttl-cas/verification.md) | Multi-Raft placement catalog and rebalancing (`PlacementNode`), segmented WAL + group commit + Snapshot v2 hardening + `hkvwal`, rich data structures (`Bytes`, `Int64`, `Hash`, `List`, `Set`, `ZSet`), deterministic consensus TTL, CAS, replicated idempotency deduplication, and initial Axiom executable architecture gate. | Verified |
| `v0.4.0` | [`0009`](../specs/0009-compact-protocol-v2-rust-sdk/verification.md), [`0010`](../specs/0010-modular-cluster-and-tellus-actor-mode/verification.md), [`0011`](../specs/0011-vopr-failure-simulation/verification.md), [`0012`](../specs/0012-v040-release-hardening/verification.md) | Compact Data Plane v2 + shard-aware `HomeKvClient` Rust SDK (`0009`, PR #139 `99ba684`), modular Cargo feature isolation + `cluster-actor` with 0-RTT Bodega Roster Leases & `ActorWalStore` (`0010`, PR #142 `ecc2375`), pure-Axiom migration (PR #143 `16e16ed`), dual-mode VOPR deterministic failure simulator `hkvsim` (`0011`, PR #144 `94e9217`), and v0.4.0 release hardening (`0012`: packaging hygiene, server hardening, bounded HTTP observability, `hkvctl` v2 + REPL, docs, and release CI). | `0009`–`0011` Verified; `0012` Release Hardening |

> Early planning docs used labels `M0`–`M9` for internal milestones: `M0`–`M5` and `M8`–`M9` map directly to Specs `0002`–`0009` above. Benchmarking (`M6`/`M7`/`M9` comparative publication) remains part of the `v1.0.0` track below once dedicated hardware runs are complete.

## Remaining `v1.0.0` Tracks

The tracks below define the remaining work between `v0.4.0` and a production-ready `v1.0.0` release:

1. **`cluster-raft` multi-process TCP/QUIC peer transport & wire admission**
   - Ship production multi-process Raft peer networking (framed TCP and/or QUIC transport with bounded admission, backpressure, flow control, and explicit timeout/cancellation semantics) replacing in-process/harness-only peer wiring.
   - Enforce pre-allocation wire validation, peer identity checks, and end-to-end multi-process crash/partition/snapshot catch-up tests plus Axiom bounded model coverage.

2. **`cluster-actor` consensus-safe joint-quorum (`N > RF`) dynamic membership reconfiguration**
   - Move `cluster-actor` beyond fixed static/rendezvous membership shifts to consensus-safe dynamic membership reconfiguration (joint-quorum `C_old,new` transitions when cluster size `N > RF`) preserving monotonic fence ballots, Bodega Roster Lease non-overlap, and zero split-brain across node join, drain, and replacement.
   - Extend `symbolics/formal/actor_leases.axl` and `hkvsim` campaigns to cover concurrent reconfiguration, lease renewal, and crash/reboot interleavings.

3. **Client data-plane TLS/mTLS & authentication**
   - Add first-class TLS/mTLS transport encryption and pluggable client authentication/authorization to Compact Data Plane v2, gRPC control-plane APIs, and `HomeKvClient`.
   - Remove reliance on insecure dev-only flags for networked deployments and cover certificate rotation, handshake timeouts, and fail-closed rejection of unauthenticated peers.

4. **RESP2/RESP3 gateway + expanded gRPC / HTTP-JSON APIs**
   - Expose a Redis-compatible RESP2/RESP3 wire adapter translating supported commands cleanly onto `HomeKvClient` / Compact Data Plane v2 with explicit consistency and error-mapping contracts.
   - Expand Tonic gRPC and add optional HTTP-JSON endpoints for typed collections, CAS/TTL, and administrative inspection without weakening the hot path or introducing global locks.

5. **`hkvwal` parity for `ActorWalStore` & online admin**
   - Extend `hkvwal` beyond Raft WAL directories (`HKVWAL01`/`HKVMTA01`) to support read-only inspection and verification of `cluster-actor` `ActorWalStore` directories (`HKVAWL01`/`HKVAMT01`/`HKVASN01`/`HKVAID01`), distinguishing newest-segment torn tails from corruption.
   - Add safe online administrative commands (cluster status, replica/leader inspection, controlled drain/transfer, and bounded diagnostics) across both distributed modes.

6. **Authoritative dedicated-hardware comparative benchmarks**
   - Execute reproducible benchmarks following [docs/benchmarking.md](benchmarking.md) on dedicated, pinned hardware with explicit consistency, durability, replication factor, key/value sizes, concurrency, CPU/RAM/filesystem identity, and p50/p95/p99/p99.9 distributions (`authoritative_performance_result: true`).
   - Evaluate profiling-driven CPU locality, batching, memory layout, and controlled Rust-vs-Zig hot-path experiments ([ADR 0001](adr/0001-rust-vs-zig.md)).

## Out of Scope for `v1.0.0`

- Arbitrary cross-shard multi-key ACID transactions
- SQL query execution or secondary indexes
- Gossip-driven authoritative shard ownership or leadership changes (gossip remains advisory only)
