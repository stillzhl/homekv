# Executable architecture for HomeKV

Start with a behavior, locate its owner, then read the evidence. The
[model guide](models/README.md) explains the project language. The
[formal guide](formal/README.md) gives the assumptions behind each suite.
Production builds have no Lisp runtime dependency.

## Define a system before implementation

Run `bash symbolics/run design` from the repository root with a trusted
controller and Axiom clone. Inspect `review.md` in the printed directory.
It maps operations to requirements and source locations, inventories the
evaluated relation contracts and replays all 36 design scenarios. The
conditional-key verdict must be **defer** until the Rust probe supplies
a candidate. An agent can read `review.json` to find the same rules.

The [architecture map](architecture.json) uses three [C4 views](https://c4model.com/diagrams).
Client applications and operators interact with HomeKV. A client SDK
and a HomeKV node form the two software containers in this view.
The component view below follows one conditional operation inside a node.

```mermaid
flowchart LR
    app["Application"] -->|conditional request| sdk["Client SDK"]
    sdk -->|request| node["HomeKV node"]
    ops["Operator"] -->|configures| node
    node -->|replicates| peer["Peer node"]
    subgraph components["Node components · selected path"]
      handler["Request handler"] -->|committed mutation| shard["ShardData"]
      shard -->|checks value| del["apply_del"]
      shard -->|checks presence| set["apply_set"]
    end
    node -.->|component detail| handler
```

**Can a stale conditional delete erase a replacement?** In the
[conditional-key contract](systems/conditional-key.edn) (authored in
[systems/conditional-key.lisp](systems/conditional-key.lisp) and emitted via
`bash symbolics/emit`), Alice and Bob are
byte values stored under one key. Anyone can inspect the state table, the
required paths and the exact forbidden word. Here is the required path.

```mermaid
sequenceDiagram
    participant C as Caller
    participant K as ShardData
    C->>K: SET Alice NX
    K-->>C: applied
    C->>K: SET Bob XX
    K-->>C: applied
    C->>K: DEL if value equals Alice
    K-->>C: rejected
    C->>K: GET
    K-->>C: Bob
```

The [Rust probe](probes/conditional_key.rs) measures all 12 state/input
pairs on fresh shards and checks three connected histories against those
measurements. It also checks failed writes preserve the observed entry,
version and expiry. Axiom compares both reply and successor, then replays
the declared paths. This checks an unexpired Bytes key with two possible
values. Other value types, expiration and concurrent histories have
separate obligations. The C4 links are author-maintained navigation.

The design tests vary one row at a time. Each of the 12 pairs has 14
alternative combinations of reply and next state. All 168 changes must
be denied. Each missing pair must defer and each duplicate must be
invalid. These tests use fixtures to check the controller. Only the
separate Rust probe supplies candidate data.

For a failing check, find the input in `review.json` under `operations`.
For example, `remove` identifies `ShardData::apply_del` and all traces that
mention a delete, even after an early failure. Keep the controller fixed
while changing the candidate. Review any scope changes separately.

## C4 visual architecture review & failure injection

In addition to `conditional-key.edn`, HomeKV's flagship Spec 0022 contract
[`contracts/actor_authority_visual_fault.edn`](contracts/actor_authority_visual_fault.edn)
(authored in [`contracts/actor_authority_visual_fault.lisp`](contracts/actor_authority_visual_fault.lisp))
exercises Axiom Specs `0018`–`0022` against real `cluster-actor` Rust code via
[`probes/actor_authority_visual.rs`](probes/actor_authority_visual.rs):

- **Total deterministic state table (`defcompleteness`)**: `5` states × `7` inputs = `35` transitions with `8` outputs, `2` rejections, `5` effects, `6` model invariants, `6` required/forbidden traces, and `3` explicit `:exclusions`.
- **C4 architecture (`defarchitecture`)**: `5` `defcomponent` definitions partitioning all `7` inputs unambiguously with verified relative `:code` pointers into `src/cluster/actor/{shard_actor,consensus,persistence}.rs` and `7` directed inter-component `:depends-on` (`c4-dep`) edges rendered across interactive offline HTML5 `<svg>` C4 zoom levels (`Context`, `Container`, `Components`), a `<noscript>` static `<svg>` fallback, and dashed Mermaid edges in Markdown.
- **Declarative failure-injection campaign (`deffault-campaign`)**: `6` scenarios (`4` `:detect-fault` + `2` `:tolerate-fault`) achieving `5/5` component coverage and `6/6` required fault-kind coverage with Spec 0018 digest-bound receipts (`visual-subject.json`, `visual-model.json`, `visual-faults.json`).
- **Embedded `defproof-law` SMT suite**: proves unbounded epoch monotonicity across failover fencing and joint reconfiguration on pinned Z3 `4.13.3` with a non-vacuous premise witness.
- **Unconditional offline review**: `symbolics/run gate` runs `axiom evaluate` and unconditionally emits `$out/visual-review.html` and `$out/visual-review.md` via `axiom review --format html|markdown --require-z3-version 4.13.3 || true` (even on `:deny` or `:defer`), failing closed on any non-zero evaluation exit. `.github/workflows/safety.yml` appends `visual-review.md` to `$GITHUB_STEP_SUMMARY` (`if: always()`).

## Prove safety and check a merge candidate

[The formal gate](formal/README.md) runs pure-Axiom native Common Lisp -> static
Canonical v1 `.edn` SMT suites (`replication.edn`, `actor_leases.edn`, and
trusted-controller `admission.lisp`, with zero runtime `.axl` VM evaluation)
through Axiom's `axsmt`/`axadz3` engine and pinned Z3 `4.13.3` (all `55` proofs
upgraded to `defproof-law` with explicit `:assumptions` and non-vacuous
`:premise-witness?` checks, plus `tests/actor_witness.py`), proves equivalence
of the extracted Rust snapshot rejection guards to the admission specification,
checks all `28` static `.edn` probe-backed relations, the `conditional-key.edn`
projection, and `contracts/actor_authority_visual_fault.edn`, and requires
Axiom to allow the tested tree.
See the linked guide for assumptions, counterexamples and the separate GitHub
ruleset.

```bash
# Linux x86_64, with Axiom next to HomeKV and pinned Z3 4.13.3 on PATH
bash symbolics/run prove HEAD
bash symbolics/run gate HEAD
```

The full gate writes `review.md`, `review.json`, `visual-decision.json`,
`visual-review.html`, and `visual-review.md`. Inspect `actor_leases.md`,
`replication.md` and `admission.md` for the actual proof statements and solver
outcomes. `conditional-key.md` shows the transition table and replay diagrams.
`gate.json` binds the tested commit, tree, controller, engine and finite
decision. A failing run retains the available intermediate evidence (including
`visual-review.{html,md}`) in its printed directory.

## Run the bounded checks separately

Use a trusted checkout containing this directory. The controller reads
committed Git objects and ignores uncommitted candidate changes. It needs
Bash, Git, tar, Python 3.10+, SBCL, `libsqlite3-0`, Z3 `4.13.3` (for `prove`/`gate`),
HomeKV's pinned Rust toolchain with rustfmt and Clippy, and protoc with its
standard includes. The first run compiles a local FASL cache and pin-isolated
standalone `axiom` binary (`AXIOM_BIN_CACHE`) for the pinned Axiom engine and
downloads locked Cargo dependencies.

```bash
# From the HomeKV root, with Axiom next to it
git clone https://github.com/stillzhl/Axiom.git ../Axiom
bash symbolics/run design
bash symbolics/run test
bash symbolics/run check HEAD
```

`bash symbolics/run test` runs the 30 relation tests (615 assertions), the 36
design scenarios and conditional-key mutation controls, and
[`tests/verify_dsl_and_visual.sh`](tests/verify_dsl_and_visual.sh), which
verifies byte-for-byte `.lisp -> .edn` freshness via `symbolics/emit` across
all **34** emitted artifacts (`27` `models/dsl/*.lisp`, `systems/conditional-key.lisp`,
`formal/{replication,actor_leases}.lisp`, `contracts/actor_authority_visual_fault.lisp`,
and `dsl/axiom_migration_{defer,deny,allow}.lisp`) plus 3 fail-closed negative
controls (`:fault-survived` exit `2` + HTML, `:stale-contract` exit `3`, and
`.lisp` non-execution exit `4`).

Set `AXIOM_DIR` to use a different local Axiom clone. The launcher exports
Axiom commit `1a62ee6e68fe49427240abfa88f7d7176b9d345a`, regardless of
which version is checked out. It uses Axiom's bounded EDN reader, canonical
digests, dependency and evidence evaluation, process supervisor, patch
admission, finite relation checker (`axrel`), completeness & failure-injection
checker (`axsys`, `axarch`, `axfault`, `axreview`), SMT compiler (`axsmt`), and
bounded Z3 adapter (`axadz3`).

`check` runs the 28 relations and the finite projection on a commit. It prints the path to a fresh
evidence directory, then the decision. Exit 0 means complete and allowed,
2 means a counterexample, and 3 means insufficient coverage. Invalid data,
setup failures and failed commands also return nonzero. Inspect
`relations.edn` for the violated rule and its witness. Re-evaluate the raw
observations with the controller's current rules using
`bash symbolics/run replay DIRECTORY`. Replay does not rerun Rust or
authenticate the files.

## How authority flows

```mermaid
flowchart TD
    Request["Replicated request"] --> Route{"Shard and leader valid?"}
    Route -->|No| Fail["Reject or redirect"]
    Route -->|SET| Consensus["OpenRaft client_write"]
    Consensus --> WAL["Durable voter logs"]
    WAL --> Quorum{"Quorum committed?"}
    Quorum -->|No| Wait["No success reply"]
    Quorum -->|Yes| Apply["Leader applies the entry"]
    Apply --> Ack["Acknowledge"]
    Route -->|GET| Barrier{"Read barrier succeeded?"}
    Barrier -->|No| Fail
    Barrier -->|Yes| Read["Read applied state"]
    Apply --> Stage["Stage a snapshot"]
    Stage --> Persist["Persist and publish"]
    Persist --> Recovery["Reopen complete state"]
```

The diagram describes the intended protocol. The rules below check specific
necessary conditions. The source requirements remain in
[0001](../specs/0001-homekv-v1/requirements.md),
[0005](../specs/0005-three-node-openraft/requirements.md),
[0006](../specs/0006-multi-raft-placement/requirements.md),
[0007](../specs/0007-persistence-hardening/requirements.md),
[0008](../specs/0008-rich-data-structures-ttl-cas/requirements.md) and
[0009](../specs/0009-compact-protocol-v2-rust-sdk/requirements.md).

All 28 active relation models load strictly as static bounded EDN via
`axr:read-strict-data` (zero runtime `.axl` VM evaluation): `architecture.edn`
is maintained directly as EDN, while the remaining 27 models are authored in
native Common Lisp under [`models/dsl/`](models/dsl/) sharing
[`models/dsl/contracts.lisp`](models/dsl/contracts.lisp) and emitted via
`bash symbolics/emit`.

| Model | Observations | What it constrains |
| --- | --- | --- |
| [Component boundaries](models/architecture.edn) | Direct crate and OpenRaft references in 16 modules | Separate routing, placement, membership, transport, state application, persistence and pure leaf `data_model`. The replicated handler cannot directly depend on the WAL. Gossip supplies no direct authority in these modules. |
| [Method contracts](models/structure.edn) | Six impl entry points and WAL helpers parsed with syn | Check owners and call sites for leader detection, read barriers, client writes, direct or queued append completion, WAL and metadata sync sites, snapshot staging and publication order. |
| [Requests](models/requests.edn) | 12 real RF=3 clusters | Cross leader/follower, one/two/three reachable voters, and correct/wrong shard. Issue a SET followed by GET. Inspect applied state at reply and each WAL after shutdown. |
| [Snapshot installation](models/snapshot.edn) | 72 generated Rust transitions | Vary term, index, payload equality, metadata and byte budget. Compare live state, prior snapshot, installed state and reopened state. An exact retry must succeed. |
| [WAL append and recovery](models/wal.edn) | 8 append and reopen cases | Append one or three entries to an existing prefix. Inject a write, sync or metadata error, or run without a fault. Compare the result and exact encoded entries in memory and on disk. |
| [Snapshot crash lifecycle](models/snapshot_lifecycle.edn) | 10 build/install and reopen cases | Build or install a distinct snapshot under none, stage-write, before-rename, staged-corrupt and after-rename faults. Verify fail-closed outcomes, in-memory pointer preservation, pre-rename preservation and post-rename non-torn disk recovery. |
| [Corruption and torn-tail discrimination](models/corruption.edn) | 20 surface × fault cases | Inject none, bitflip, trunc-acked, structural or torn-tail across sealed WAL, newest WAL, metadata and snapshot artifacts alongside a clean sibling store. Verify only newest WAL torn tails truncate and recover while all other corruption fails closed without disturbing siblings. |
| [WAL inspection and bounded recovery](models/recovery_ops.edn) | 14 purge × scenario cases | Cross unpurged and purged WAL directories across healthy, orphan-staging, torn-tail, trunc-acked, bitflip-sealed, missing-segment and corrupt-meta states. Verify `inspect_wal_dir` never mutates disk, classifies torn tails distinctly from corruption, matches open admission, bounds post-purge replay and keeps storage metric keys fixed. |
| [Data model v2 contracts](models/data_model.edn) | 36 initial × operation cases | Cross absent, bytes-text, bytes-int, int64, hash and zset states against set-nx, cas-ver-mismatch, incr, hset, zadd-gt-ch and dedup-retry. Verify monotonic live versions, failed CAS and WrongType preservation, runtime type isolation, exact `logical_bytes` and structural invariants, deterministic `state_digest()` replay and duplicate token deduplication. |
| [Local shard contracts](models/shard_engine.edn) | 12 route × operation cases | Cross owned and wrong-shard routes against put-get-legacy, cas-if-absent, incr, hset-hdel-empty, ttl-expire-simclock and dedup-retry on local `ShardEngine`. Verify `WrongShard` isolation, inline `ShardMetrics`/`DataModelMetricsSnapshot` `logical_bytes` and type-count parity, `SimClock` deterministic replay, and fixed 22-field metrics cardinality. |
| [Replicated data contracts](models/replicated_data.edn) | 12 path × scenario cases | Cross WAL replay and mid-stream Snapshot v2 + tail paths across rich-types, cas-version, wrong-type-isolation, v1-snapshot-upgrade, corrupt-v2-reject and expire-batch-parity on 3-replica `HomeKvStateMachine` + `HomeKvSnapshotBuilder` + `HomeKvRaftLogStore`. Verify 3-replica `state_digest()` and `last_applied` convergence, WAL vs Snapshot v2 parity, v1 upgrade and structural v2 rejection, and replicated `WrongType` isolation. |
| [Deterministic TTL contracts](models/deterministic_ttl.edn) | 12 mode × scenario cases | Cross direct-cluster and snapshot-v2-failover modes across clock-skew-monotonic, read-barrier-no-zombie, ttl-command-matrix, cas-post-expiry, sweep-refresh-race and dst-seed-parity over RF=3 `ReplicatedDataRuntime` + `SimClock` + `ProposalClock` + `SeededRng` + `HomeKvStateMachine` + `HomeKvSnapshotBuilder`. Verify monotonic proposal clocks across backward jumps and lagging failovers, zero zombie resurrection after read barriers, post-expiry CAS semantics, refresh-safe active sweep, and identical-seed / Snapshot v2 replay parity. |
| [Replicated dedup and metrics contracts](models/idempotency_and_metrics.edn) | 12 path × scenario cases | Cross wal-failover and snapshot-v2-install paths across non-idempotent-retry, cached-rejection-retry, payload-conflict, entry-window-eviction, byte-and-client-cap and fixed-metrics-series over RF=3 `ReplicatedDataRuntime` + `HomeKvStateMachine::{with_data_limits, open_with_data_limits}` + `IdempotencySession` + `DataModelMetricsSnapshot::series()` + `HomeKvSnapshotBuilder`. Verify at-most-once retry and payload conflict rejection, 3-voter and WAL/Snapshot v2 recovery parity preserving active dedup entries and `evicted_watermark`, bounded entry/byte/client caps with `IdempotencyWindowExpired`, and fixed 22-series metrics cardinality. |
| [Protocol v2 wire contracts](models/protocol_v2_wire.edn) | 12 version × case cases | Cross `v2` and `v1-strict` codecs across rich-data-and-token, topology-snapshot, redirect-and-domain-err, prealloc-cap-reject, nonfinite-zset-reject and truncated-and-trailing over real `homekv::data_plane` v1/v2 codecs (`decode_prefix`, `decode_prefix_versioned`, `encode/decode_request_v2`, `encode/decode_response_v2`, `Status::try_from_v1`, `CodecLimitsV2`). Verify dual-version prefix coexistence, v1-strict rejection of `version = 2` & `Status::DomainError`, lossless rich command/token/response/topology/redirect round-trips, `TopologyQuery` and `Status <-> payload` validation, pre-allocation bounds without OOM on `u32::MAX` headers, and canonical/non-finite `TotalF64` enforcement. |
| [Protocol v2 ingress contracts](models/protocol_v2_ingress.edn) | 12 ingress × scenario cases | Cross `local-adapter` (`ShardRequestHandler`) and `placement-multi-group` (`PlacementNode::data_plane_handler` wrapping `ReplicatedShardRequestHandler`) across v1-v2-mux, wrong-shard-first, not-owner-or-leader-redirect, ttl-barrier-and-dedup, topology-pending-isolation and fixed-metrics-series over `serve_stream_v2` / `serve_stream_v2_with_metrics`. Verify dual-version v1/v2 stream multiplexing, pre-routing `WrongShard` rejection before catalog/storage access, `NotCommittedVoter` & `NotLeader` `RouteRedirect` leader hints, replicated read-time `ExpireBatch` barrier (zero zombie resurrection) + `IdempotencyToken` deduplication, `TopologyQuery` isolation of `pending_movement` targets, and fixed 24-series `DataPlaneV2MetricsSnapshot` cardinality. |
| [Client SDK contracts](models/client_sdk.edn) | 12 transport × scenario cases | Cross `sim-transport` (`SimClientTransport`) and `tcp-loopback` (`TcpClientTransport` with a real `127.0.0.1` TCP drop-after-forward proxy) across pipelined-cancel-safety, monotonic-route-convergence, default-dedup-retry-once, untokenized-ambiguous-fail-closed, domain-error-fast-fail and dst-purity-and-fixed-metrics over `HomeKvClient` + `PlacementNode` / `PlacementNodeDataPlaneHandler`. Verify concurrent out-of-order pipelining and mid-flight future cancellation without framing corruption, coalesced cold-start `TopologyQuery` & monotonic `RouteRedirect` convergence without epoch regression, default `IdempotencySession` token reuse & at-most-once retry under post-commit disconnect, fail-closed `AmbiguousOutcome` under `IdempotencyMode::Disabled`, fast-fail `DataError::WrongType` & `Status::WrongShard`, AST/source DST purity of `src/client.rs`, same-seed DST `ShardData::state_digest()` & metrics parity, and fixed 17-series `HomeKvClientMetricsSnapshot` cardinality. |
| [Client end-to-end contracts](models/client_e2e.edn) | 18 measurements | Authored in [`models/dsl/client_e2e.lisp`](models/dsl/client_e2e.lisp) and emitted to static Canonical v1 EDN via `symbolics/emit`. [The probe](probes/client_e2e.rs) observes independent default sessions, a lost reply across RF=3 failover, replay across live placement movement, an expired cold route and 32 endpoint changes. Zero runtime `.axl` VM evaluation; candidate output remains strict EDN. |
| [Actor cluster and persistence contracts](models/actor_cluster.edn) | 10 backend × scenario cases | Cross `memory` (`InMemoryStore`) and `disk-fsync` (`ActorWalStore`) across bodega-0rtt-and-dirty-hold, fenced-failover-and-same-node-reboot, snapshot-tail-and-dedup-recovery, corruption-and-torn-tail-matrix and passivation-guard-and-fixed-metrics over `ActorClusterNode`, `ShardReplicaActor` (`EventSourced`), and `tellus::persistence_tests`. Verify Bodega 0-RTT local backup reads & dirty-slot hold, epoch-fenced failover & same-`node_id` quiet-guard enforcement, official `tellus` persistence contracts, snapshot + WAL-tail + shard-wide `DedupTable` reboot recovery, R3 newest-only torn-tail truncation vs fail-closed sealed/meta/snapshot/WAL/id corruption, passivation guard safety, and fixed 24-series `ActorClusterMetricsSnapshot` cardinality. |
| [VOPR failure-simulation contracts](models/vopr_simulation.edn) | 12 backend × profile × topology cells (`216` runs) | Cross `cluster-actor` (`24` seeds/cell = `144` runs) and `cluster-raft` (`12` seeds/cell = `72` runs) across `city-breeze`, `red-desert`, and `radioactive` on `rf3-multi-az` and `rf5-multi-region` (`>= 12` seeds/cell, `>= 2000` states/cell) via `hkvsim` / `homekv::cluster::sim` ([probe](probes/vopr_simulation.rs)). Verify bit-for-bit seed replay determinism, WGL real-time linearizability & exact-once dedup, fail-closed minority storage quarantine (`9` Actor + `8` Raft classes) & active torn-tail truncation, non-vacuous fault counts & Raft `InstallSnapshot` catch-ups, Phase 2 majority core-quorum liveness healing (0-RTT reads for Actor, heartbeat `ReadIndex` reads for Raft), all 12 negative controls (`6` Actor + `6` Raft), and the Actor `send_now` `disk-fsync` regression (`S4`). |
| [v0.4.0 release-readiness contracts](models/release_readiness.edn) | 3 server modes (`single`, `actor`, `raft`) | Spawn real `homekv` and `hkvctl` subprocesses ([probe](probes/release_readiness.rs)) with filesystem-only checks (no `.git` dependency). Verify zero `todo!()`/`unimplemented!()` in `src/`, zero `println!`/`eprintln!` in `src/bin/homekv.rs`, `Cargo.toml` `0.4.0` + 8 metadata fields, `SERIES_COUNT == 24` constants, zero stdout payload leaks, clean `SIGTERM` (`single`/`actor`/`raft`) and `SIGINT` (`single`) exit `0`, fail-closed actor persistence XOR rejection & WAL restart durability, HTTP bounds (`/healthz` `200`, `/readyz` `200`, `/metrics` `200` `0.0.4`, `404`, `405`, `8192`B `200`, `8193`B `431`), fixed Prometheus series counts (`single=33`, `actor=61`, `raft=31`) across churn, all 6 `hkvctl` v2 command families & piped `repl`, Spec 0009 `Status: Verified` (`26` `PASS`, `0` pending), and all 8 release artifacts. |
| [v1.0 consensus wire and reconfig contracts](models/cluster_v1_consensus.edn) | 2 surfaces (`raft-wire`, `actor-reconfig`) | Exercise `"HKRW"` v1 TCP framing, `TCP_NODELAY`, connect/IO/RPC deadlines, drop-cancel permit safety, separate `source_node_id`/`target_node_id` spoofing, wrong `cluster_id`, `request_id == 0`, oversize pre-alloc caps, `SharedPeerTransport` saturation -> `RPCError::Network`, CLI Raft flags, 3-OS-process `homekv --cluster_mode raft` leader `SIGKILL` failover + restart catch-up + clean `SIGTERM`, `cluster-actor` `N=5, RF=3` joint-quorum intersection, premature learner-barrier rejection, `transfer_shard_primary`, `drain_and_handoff`, `hkvsim` `:skip-joint-quorum-on-reconfig` caught in `<= 32` seeds (`VoprBugMutation::ALL` len `6`), `72/72` Z3 obligations (`55` proofs, `6` witnesses, `11` mutants), `SERIES_COUNT == 24`, `17` protected modules present, and `4/4` pinned `requirements.md` Git blob SHA-1 checks (filesystem-only, no `.git`) ([probe](probes/cluster_v1_consensus.rs)). |
| [Transport security, mTLS, and auth contracts](models/transport_security.edn) | 2 surfaces (`data-grpc-http`, `raft-peer-mtls`) | Exercise TLS 1.3/1.2 enforcement, TLS 1.0/1.1 & plaintext rejection, mTLS `require` acceptance & missing/untrusted cert rejection, bounded handshake timeout, `TCP_NODELAY`, `64 KiB` staging buffers, zero-downtime `reload_from_files()` rotation & corrupt-reload preservation, `"HSAU"` v1 auth & bad-token fail-closed (no mTLS fallback), replayable `"HK"` 4-byte prefix, `subtle::ConstantTimeEq` token table, zero secret leaks, exhaustive 53-command RBAC + zero-crypto hot-path `AuthorizedDataPlaneHandler`, HTTP/gRPC Bearer fail-closed, startup validation matrix, `RaftWireTlsConfig` mTLS loopback (`AppendEntries`/`Vote`/`InstallSnapshot`, `Optional` rejected, plaintext/missing/untrusted rejected), offline `Cargo.toml` pinning, `72/72` Z3 obligations, `SERIES_COUNT == 24`, `VoprBugMutation::ALL` len `6`, `16` `architecture.edn` modules + `src/client.rs` present, and `4/4` pinned `requirements.md` SHA-1 checks (filesystem-only, no `.git`) ([probe](probes/transport_security.rs)). |
| [v1 public APIs, RESP2/3, actor fast-path, and WAL ops](models/gateway_and_admin_ops.edn) | 2 surfaces (`gateway-apis-and-resp`, `actor-fastpath-and-wal`) | Exercise pure `/v1/*` HTTP-JSON (`/v2/*` `404`, chunked `400`, oversize `413`, RBAC `401`/`403`), `homekv.v1.HomeKvService` gRPC (`0` legacy shims), live `--data_port` fail-closed `VERSION_V1` rejection & pipelined v2 round-trip, `#[repr(align(64))]` sync shard fast-path + `64 KiB` pipeline + `[profile.release]` `lto = "thin"`, `codegen-units = 1`, unrestricted `hkvwal` binary, RESP2/RESP3 (`HELLO 2|3`, `AUTH`, collections, `CLUSTER`/`ROLE`, `-MOVED`, `-CROSSSLOT`), zero `println!`/`eprintln!`, `transfer_shard_primary` synchronous peer-ack (`split_brain_count == 0`), 0-RTT Bodega fast view & fallback, zero-mutation `hkvwal --engine actor` R3 torn-tail vs sealed-corrupt parity, fixed series (`33`/`61`/`31`, `24`/`24`), `release_readiness.rs` `1.0.0` staging, `72/72` Z3 obligations, `16` `architecture.edn` modules + `src/client.rs` present, and `4/4` pinned `requirements.md` SHA-1 checks (filesystem-only, no `.git`) ([probe](probes/gateway_and_admin_ops.rs)). |
| [v1.0.0 release certification and benchmark contracts](models/v1_release_certification.edn) | 2 surfaces (`bench-and-docs`, `release-and-boundaries`) | Certify raw `benchmarks/results/*.json` honesty (`authoritative_performance_result: false`), Single-Node & Cluster headline victories (`p50 <= p95 <= p99 <= p99.9`, `CPU%`, `N=3<6<9<12`, Tier-4 `duration_ms`, `0` lost keys / `0` split-brain), pure-Rust SHA-256 report digests, `ADR 0006`, `docs/roadmap.md`, `README.md`, `CHANGELOG.md`, 5-bin `release.yml`, `Cargo.toml`/`Cargo.lock` `1.0.0` (`330` packages), `16/16` verified specs, live `/v1/*` + `/v2/* -> 404` + `version == "1.0.0"`, `33`/`24`/`24` series, `VoprBugMutation::ALL` len `6`, `72/72` Z3 obligations, `16` `architecture.edn` modules + `src/client.rs`, and `4/4` pinned `requirements.md` SHA-1 checks (filesystem-only, no `.git`) ([probe](probes/v1_release_certification.rs)). |
| [Tunable consistency and eventual benchmarks](models/tunable_consistency.edn) | 2 surfaces (`impl-and-security`, `bench-and-boundaries`) | Verify `--consistency {strong,eventual}` fail-closed CLI validation, `AdminStatusResponse.consistency` (tag `10`), `EventualMemoryShard` `#[repr(align(64))]` + `std::sync::RwLock` (zero `parking_lot`), `FastReplHub` gated strictly on `InsecureDev` (never `MutualTls`), `AsyncReplicationBatcher` caps (`256` / `2 ms`) + `shutdown` flush, `local_lease_reads_total` gated on `Linearizable`, live default-`strong` + CLI reject checks, all `14` benchmark JSON SHA-256 digests (`3` new `v1-cluster-eventual-*.json`, `authoritative_performance_result: false`), `60/60` eventual cells (`err=0`, `leases=0`, `syncs>0`, `128/128` convergence), honest disclosures, native CL `.lisp`+`.edn` model parity, and preserved `origin/main` invariants ([probe](probes/tunable_consistency.rs)). |
| [Cluster-actor write amplification and shared WAL](models/actor_write_amp.edn) | 2 surfaces (`memory-and-consensus`, `shared-wal-and-boundaries`) | Verify `EphemeralMemoryStore` bounded retention (`snapshot_every_n_events = 128`, capacity shrink, snap-ahead/behind rejection, empty-stream & `u64::MAX` edges), slot-ref `LinearizableSlotCommitted` (`state_bincode.is_empty()` on accepted slots, coordinator branch before `decode_bincode`, empty-hint promote/noop/unknown no-tombstone safety), slim `LinearizableKeyState` + `FxHashMap` sorted `state_digest()` parity, unified single-copy `ShardReadFastView` (`Arc<RwLock<ShardData>>`, `AcqRel`+RAII seqlock, clone isolation, detach on passivation), `--actor_wal_mode` fail-closed CLI, `ActorWalLayout::SharedLog` group commit (`shared_fsyncs < wal_appends`, `0` `meta.bin`), cross-stream GC + `gc_floor.bin` + per-segment `RegisterStream`, R3 + zero-mutation `hkvwal` matrix (torn-tail vs corrupt), `ActorWalConfig::new` default `PerStream` compatibility, native CL `.lisp`+`.edn` model parity, and preserved `origin/main` invariants ([probe](probes/actor_write_amp.rs)). |
| [Ordered range scanning and unified ordered index](models/range_scan_index.edn) | 6 surfaces (`seqlock`, `scan-order-ttl`, `actor-raft-modes`, `wire-rbac`, `memory-accounting`, `repo-compat`) | Verify `CompactBTreeSeqlockIndex` and `ConcurrentSkipListSeqlockIndex` batch atomicity, Dekker per-thread epoch pinning & re-entrancy, fail-closed `poisoned` unwind, leak-free `Drop`, exact byte accounting (value-only replace retires old value only), ascending live TTL-filtered scans (`as_of_ts_ms >= exp`, `0xFF` prefix carry, empty/inverted ranges, inclusive `next_start_key`), `HomeKvClient::scan` `k`-way merge, actor 0-RTT Bodega lease + `SameRegion` + `local_lease_reads_total` gating + `LocalOne`/`EventualMemoryShard` + `Quorum`/`LocalQuorum` primary fallback + `held_range_scans` lifecycle hooks, Raft `ensure_linearizable().await`, Compact v2 tags `3`/`5` & pre-alloc/frame-budget bounds, `RequestPayloadV2::ShardScan => ReadOnly`, HTTP/gRPC/RESP proto surface, native CL `.lisp`+`.edn` model parity, and preserved `origin/main` invariants ([probe](probes/range_scan_index.rs)). |
| [Pluggable tiered KV-separated SST checkpoint & cold-storage engine](models/tiered_sst_kvs.edn) | 2 surfaces (`engine-and-integrity`, `actor-bench-and-boundaries`) | Verify `BlobLog` (`HKVBLB01`), `SstTable` (`HKVSST01`, `53 B` footer), `MANIFEST` (`HKVMNF01`), `0` blob rewrite on `L0 -> L1` merge compaction, sealed-only `< 50%` Blob GC draining `L0 -> L1` first, R3 zero-mutation `hkvwal` matrix (`exit 2` corrupt, `exit 0` ok/`torn_tail`), `TieredKvEngine` clean-only cold eviction & fail-closed `pread`, `ActorWalStore` (`PerStream` & `SharedLog` + `TieredSstKvs` + default `AtomicSnapshot` compat), fail-closed CLI flags, native CL `.lisp`+`.edn` model parity, 3 non-authoritative Spec 0020 JSONs under `benchmarks/results/spec-0020/` (keeping top-level count `14`), ADR 0006 Addendum, and preserved `origin/main` invariants ([probe](probes/tiered_sst_kvs.rs)). |

The native Common Lisp design-first verification models live under
[`dsl/`](dsl/) (`axiom_migration_{defer,deny,allow}.{lisp,edn}`); all legacy
archival `symbolics/axl/*.axl` files have been retired (zero `.axl` files
remain in the repository). The [scenario checks](tests/design_scenarios.py)
verify shared Common Lisp helper parity, static Canonical v1 `.edn` validation,
expected `allow`/`deny`/`defer` outcomes, quarantined claims, task eligibility,
and proof-tree queries, and enforce that no legacy `.axl` files are reintroduced.
A passing design fixture says nothing about a particular Rust commit.

### One rule in use

```lisp
(requirement "REQ-CONS-005/minority"
  (given :ack #(:majority (set-of 1 2 3) :reachable)))
```

If a write succeeds with only voter 1 reachable, this predicate fails even
when the Rust test process exits successfully. The majority operator counts
distinct members of the specified voter set. A separate rule examines the
reopened logs. Positive controls keep an implementation that rejects all
requests from passing.

For the snapshot fixture the persisted position is term 2, index 5 and live
application has advanced to term 2, index 6. The model requires a successful
install to preserve or advance **both** coordinates. A higher term alone
cannot justify decreasing the applied index. A rejected install must retain
the pre-call live view, prior snapshot pointer and prior recovered view.

### Allowing group commit without relaxing durability

The direct path must call `append_entries` before its nonempty success
callback. The queued path must pass a completion closure to
`submit_append_async`, enqueue work, launch the flush loop and invoke
`flush_batch`. Within that method the metadata call must precede the batch
callback and reply. Both paths require WAL writes, sync sites for active
and new segments, and atomic metadata publication. Ordinals in the model
are comparable within one method only.

[The WAL probe](probes/wal.rs) compiles the target store source in a
temporary integration test so its existing test-only failure hooks are
available. It calls OpenRaft's `blocking_append` on the real storage trait.
For these specific injected failures, the live and reopened logs must equal
the original prefix. Recovery after a successful append must reproduce the
entire proposed sequence. The widths describe entries in one request.
Concurrent coalescing and per-caller timing need separate tests.

### Extending the contract

1. Choose an accepted requirement and specify the possible input values and
   required observations in a model. Keep safety requirements and additional
   design constraints distinguishable by rule ID.
2. Author a native Common Lisp relation under [`models/dsl/`](models/dsl/) using
   [the shared vocabulary](models/dsl/contracts.lisp) and emit its static
   Canonical v1 `.edn` via `bash symbolics/emit --input symbolics/models/dsl/<name>.lisp --format edn --output symbolics/models/<name>.edn`.
   Keywords name columns. Values can be `:nat`, `:bool`, `:text`, `:ids` or
   `:names`. Operators are `:=`, `:<`, `:<=`, `:member`, `:majority`, `:and`,
   `:or`, `:not` and `:implies`. Only static bounded EDN is loaded at gate time;
   no arbitrary code is ever evaluated from a model or candidate observation.
3. Add a violating witness to [the tests](tests/relation_test.lisp) and add the
   new `.lisp -> .edn` pair to [`tests/verify_dsl_and_visual.sh`](tests/verify_dsl_and_visual.sh).
   Collect facts through [the Rust probe](probes/observations.rs) or the
   [syntax visitor](probes/structure/src/main.rs). The probe should report
   outcomes without deciding their legality.
4. For a new model, register it in [models.lisp](models.lisp) and include its
   file and probe in the recipe digest in [drive.lisp](drive.lisp). Assign its
   component or cross-cutting role in [architecture.json](architecture.json).
   Rerun the old and proposed implementations. Review model changes separately
   from the candidate they are used to judge.

A complete run has exactly one row per Cartesian input tuple. Duplicate
tuples, unknown fields, type errors and unknown predicates cannot pass.
A model is limited to 4,096 cases and Axiom's strict EDN limits. A missing
tuple defers unless an observed violation already denies the model.

## Spec 0009 handoff

The historical plan has a stale Spec 0009 tree pin on the current
base. `next` fails closed until that spec revision is reviewed.
The design and safety checks above do not rely on this pilot.

The plan records the T4 Rust merge in [#137](https://github.com/stillzhl/homekv/pull/137).
The T5 evidence pilot admits only `docs/m9-verification-evidence.md`. Run
`bash symbolics/run next main` to check ancestry. A local gate on a branch
cannot mark Spec 0009 Verified. That requires all mandatory results on one
merged main commit and a separate review of any change to the pinned spec.

## Historical supervised pilot

[plan.edn](plan.edn) now pins the accepted Spec 0009 directory and its task
dependencies (originally Spec 0007 for the historical M5-T3 pilot below,
later Spec 0008).
The first candidate (#106, merged in 8863b10) addressed install admission in M5-T3
for REQ-M5-SNAP-003 and REQ-M5-SNAP-006. M5-T2 proceeds separately.
A change to the pinned spec tree requires reviewing the updated contract.
Refresh merge references from actual merged commits. A local pass never
counts as a merge or marks the parent complete.

```bash
bash symbolics/run verify M5-T3-install BASE CANDIDATE
```

Use a base that is an ancestor of the candidate. The pilot permits exactly
`src/raft.rs` and `tests/m5_snapshot_admission.rs`. The one-shot process
worker replays those committed blobs in a disposable copy of the base.
Axiom checks the proposal, content digests and actual patch. The trusted
recipe pins the regression corpus, runs formatting, the twenty-five models,
focused tests, the complete locked Rust suite and Clippy. The controller
recomputes the relations from raw evidence before calling Axiom. The
directory also contains `report.edn`, `scenario.edn` and verification logs.
Clippy warnings are visible and do not fail the command by default.

## Trust and limits

Run the controller outside the proposed changes in a disposable environment
without credentials. Compiling a Rust candidate executes its build scripts
and tests. The process adapter is not a security sandbox. The checker uses
a fresh Cargo target per run to prevent stale cross-checkout binaries.
The pilot remains advisory. The separate CI gate exits nonzero on any missing or failed obligation. The repository rules determine whether GitHub blocks merging.

The syntax visitor sees selected source paths and call names before macro
expansion. It cannot resolve every alias, prove control flow or establish
fsync timing. Rust runtime checks cover fixed three-voter groups and one
SET/GET pair per case. Reopened voter logs are inspected after clean
shutdown. The failure hooks simulate specific I/O errors. The snapshot probe
checks normal reopen, not power loss. Arbitrary concurrent histories, joint
consensus, liveness, crash injection and full M5 verification remain separate
obligations. Keep the existing history and failure tests enabled.
