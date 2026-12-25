# M9-T5 verification evidence for Spec 0009

**Spec 0009 remains Accepted.** The [verification rule](../specs/0009-compact-protocol-v2-rust-sdk/verification.md#1-verification-rule) requires every mandatory check to pass on one merged main commit. This report for [#128](https://github.com/stillzhl/homekv/issues/128) separates the results on main from those on the proposed implementation. The implementation identity excludes this report.

| Run | Commit | Tree | Controller tree |
|---|---|---|---|
| Main, 23 December 2026 UTC | [`781be53c5b784ebb2054992628b77ff13bf7dc86`](https://github.com/stillzhl/homekv/commit/781be53c5b784ebb2054992628b77ff13bf7dc86) | `36bd38484bfe054d82e162915a93804c4872bcba` | `9921a8fd5bc2a9c182dfb65e254e1b434b9a9f53` |
| Candidate, 23–24 December 2026 UTC | [`c4ceab0e48566210d4f440085a8d8ca46ed5def4`](https://github.com/stillzhl/homekv/commit/c4ceab0e48566210d4f440085a8d8ca46ed5def4) | `bd5332658b5026966bf514106eecbb0e809ae913` | `49a4357b635e12fbcc764bacbf85ef67e3e43958` |

Both runs used [Axiom `4debfa2`](https://github.com/stillzhl/Axiom/commit/4debfa2cbe649214c7d272b199fc57412dea7e0a) and the accepted Spec 0009 tree `2909d7dc1ab6f4f2052183217175b0c15802674a`. The candidate [plan](../symbolics/plan.edn) records the T4 Rust merge from #137. The planner selects T5 evidence with an empty waiting list.

## Results

| Check | Main | Candidate |
|---|---|---|
| Locked Rust suite | 606 passed, 2 failed | 608 passed, 0 failed, 0 ignored on each of two isolated full runs |
| M9 integration tests | 81 passed | 81 passed across [wire](../tests/m9_protocol_v2_wire.rs) (26), [ingress](../tests/m9_protocol_v2_ingress.rs) (19), [core](../tests/m9_client_core.rs) (20) and [end-to-end](../tests/m9_client_e2e.rs) (16) |
| Nomos decision with each tree’s own controller | Allow, 277 observations in 16 relations | Allow, 296 observations in 17 relations. Replaying the evidence reproduced `relations.edn` byte for byte. |
| Z3 and relation checks | 40 theorems, 9 controls, 18 tests with 398 assertions | 40 theorems, 9 controls, 19 tests with 420 assertions |
| Formatting | Workspace check failed on 20 files unchanged since M8. All 15 M9 Rust files passed. | Workspace and changed probes passed. Commit `c0d5056` isolates the inherited formatting changes. |
| Clippy | Exit 0 | Exit 0. Both runs emitted the same 49 warning messages, excluding Cargo summaries. |
| AST and deterministic client audit | Passed | Passed. The extracted methods matched their reference revisions and all four forbidden source patterns had zero matches. |
| M0 smoke | Passed | 160 storage operations in eight cells with zero failures, two storage memory samples and one server memory sample |
| M3 RF=3 release | Passed | Three runs of 800 operations each, zero failures |
| M4 release | 64 groups passed. At 1,024 groups the smoke phase reported 47 failures. | 64 groups passed 512 smoke operations. At 1,024 groups all 8,192 smoke operations and 8,000 workload operations passed. No idle leader changes or healthy-group failures in the three fault cells. |
| M5 recovery | Passed in both profiles | 100,000 entries, 17 segments, 8,400,000 bytes. Debug 2,024 ms and release 100 ms against a 15,000 ms budget. |

The first candidate run overlapped other builds and regression work. It passed 607 tests and failed `concurrent_multi_shard_histories_linearize_during_route_refresh` at `BeginMovement` with `ConsensusUnavailable`. The isolated full run passed all 608 tests, including that history. Three further targeted runs each passed the history and pagination tests. The WAL regression passed ten further runs. The default-concurrency full rerun also passed all 608 tests. The evidence cannot explain the transient catalog error or the difference between the 1,024-group runs.

### Follow-up on the first PR run

[GitHub Actions](https://github.com/stillzhl/homekv/actions/runs/51475699381/job/159075670705) observed an M3 cancellation race on the original PR head. The write was visible in the state machine while the detached Raft task still held its only admission permit. The final read returned `Overloaded`. The [fixture](../tests/m3_replicated_serving.rs) now waits for admission before cancelling and for the slot to drain before the final read, within the original bounds. Both overload assertions and all final metrics and read-back checks remain in force.

The correction changes only the fixture and this note. The production and controller trees remain those of `c4ceab0`. The corrected cancellation test passed 25 consecutive runs of `cargo test --locked --test m3_replicated_serving admitted_write_survives_transport_future_cancellation -- --exact` (combined log SHA-256 `47163750548e48741f04c1c59cbcccae18385b793bc1672c46216f9d07d9b58f`). Both tests in that target also passed. These follow-up checks are separate from the initial evidence archive.

## How the formal gate caught the failures

Commit `41672f4` introduced the [AXL reference model](../symbolics/models/client_e2e.axl), [client probe](../symbolics/probes/client_e2e.rs) and stronger [WAL check](../symbolics/models/wal.edn) before the production fixes. The pinned AXL evaluator computes the counter state and cached result for each logical token. A fresh token advances the counter. A repeated token returns its earlier result across election or movement. The module emits 18 required measurements and predicates. The Rust probe supplies observations. A missing measurement defers the decision and the checker tests mutate each measurement separately to require denial.

The original SDK probe used an explicit identity for retry. Its WAL counterpart checked the live and reopened log, leaving a window between a failed append and the next flush-loop iteration. Rechecking the original Rust implementation with the added observations produced **deny** for `M9-T4/sessions.second` and `REQ-M5-WAL-005/retry-after-rollback`. The replay reused the original unaffected observations and refreshed architecture, WAL and client observations. The candidate then ran the complete gate on a fresh Git export.

| Scenario | Main | Candidate |
|---|---|---|
| Two independent default clients each increment the same absent counter, then read | Both used client ID `14035132126778588777` and sequence 1. Results were 1, 1, 1 on local and RF=3 TCP. | 1, 2, 2 on both. Zero aggregate dedup hits on the independent RF=3 operations. |
| Cold route with a 50 ms request budget and 30 ms one-way simulated latency | Topology took 60 ms. A timed trace showed a write at 90 ms and timeout at 180 ms. | Timeout at the first clock step past the budget (60 ms), zero data requests. |
| One seed, one node, 32 endpoint changes with old addresses reachable | 33 open connections | Two open connections, 32 successful writes |
| Append failure at write, sync or metadata publication, suffix width one or three | All six error callbacks observed an uncommitted pipeline tail. An immediate retry could fail with `prior pipelined Raft append failed`. | All six error cases cleared the failed tail before notification. The log retained its original prefix live and after reopen. Both success cases persisted the complete suffix. |
| Metrics pagination after 50 writes | The fixture used a former leader and received `ForwardToLeader`. | The fixture resolves the leader for each write, retries only that error within its bound and requires every acknowledgement before checking pagination. |

TCP clients now allocate nonzero IDs using OS randomness. This makes independent collisions unlikely, without guaranteeing uniqueness. Clones share one session. For deterministic replay, simulated clients allocate IDs from their transport’s seeded sequence. Clients using separate simulated transports with the same seed should supply distinct explicit IDs when they share a server.

The pagination check runs in the Rust suite. Axiom's 40 theorems do not prove leader availability or arbitrary histories. The new relation covers specific outcomes and failure schedules. The [formal assumptions](../symbolics/formal/README.md) still apply.

### Additional coverage

| Check | Candidate observation |
|---|---|
| Election after commit | A simulated link lost the first reply after a real RF=3 commit. The elected replacement saw the same token for INCR, CAS and LPOP. Three transport retries, nine aggregate replica dedup hits and correct final values. |
| Live movement | One voter changed, the placement epoch advanced, replay returned 1, and the next independent increment and read both returned 2. The concurrent movement tests also passed. |
| Deterministic replay | Two clients, 80 increments on four shards, seed 98765, drops, resets, partition and redirects. Both 48,130-byte traces matched, including outcomes, simulated time, cached routes, metrics and state digests. |
| Independent progress | Quorum loss timed out a shard 0 write while shard 3 completed ten increments and immediate reads on a different leader. |
| Cardinality | Ten keys on one shard followed by 5,000 more keys on 256 shards with 100 tasks and four clients. All 5,010 increments succeeded. The client and runtime schemas stayed at 17 and 24 names. |
| Backpressure | Capacity one with two simultaneous same-shard requests produced success and `Overloaded`, followed by `ClosedOrUnavailable` on shutdown. |

## Requirement verdicts

These verdicts apply to the local candidate. A pass means the listed finite checks succeeded. [Spec 0009 §3](../specs/0009-compact-protocol-v2-rust-sdk/verification.md#3-requirement-to-evidence-matrix) remains the authoritative matrix for main.

| Requirement | Verdict | Evidence |
|---|---|---|
| REQ-P2-BASE-001 | PASS on rerun | Full locked suite, M0 smoke, M3 RF=3, M4 placement and M5 recovery below. WAL rollback checked at callback, live store and reopen. M8 covers TTL, dedup and snapshot recovery. |
| REQ-P2-BASE-002 | PASS | Wire and ingress wrong-shard cases, core routing, M4 mapping and routing histories. Hashing and single-shard atomicity preserved. |
| REQ-P2-BASE-003 | PASS | Strict v1 prefix, request and response rejection plus dual-version pipelining. M2–M8 suites rerun. |
| REQ-P2-BASE-004 | PASS | Three AST comparisons, 16-component architecture including the client and the data model leaf, solver proofs and all relations. |
| REQ-P2-BASE-005 | PASS | Source purity check and simulation replay. Two clients share an independent session-ID sequence per simulated transport. OS entropy is confined to the TCP adapter. |
| REQ-P2-BASE-006 | PASS | Pre-allocation limits, queue saturation, bounded in-flight work, cold-route deadline and 32 endpoint rotations. |
| REQ-P2-WIRE-001 | PASS | Strict v1, dual-version magic, version and reserved bits. |
| REQ-P2-WIRE-002 | PASS | Command variant round trips, optional tokens and topology header validation. |
| REQ-P2-WIRE-003 | PASS | Status and payload round trips including domain errors, redirects and topology. |
| REQ-P2-WIRE-004 | PASS | Oversized lengths and counts, invalid IDs, truncation and trailing bytes. |
| REQ-P2-WIRE-005 | PASS | Binary values, canonical zero and nonfinite score rejection. |
| REQ-P2-WIRE-006 | PASS | Topology round trip with pending movement excluded by placement ingress. |
| REQ-P2-INGRESS-001 | PASS | Wrong shard with missing placement and non-voter, no routing counters or mutation. |
| REQ-P2-INGRESS-002 | PASS | Local data, TTL, domain errors and redirection. Capacity-one overload and shutdown in the supplemental fixture. |
| REQ-P2-INGRESS-003 | PASS | Shared committed routing decision, follower and non-voter redirects, quorum writes, TTL barrier, domain errors, detached admission. Consensus errors map to unavailable. |
| REQ-P2-INGRESS-004 | PASS | TCP topology queries, uninitialized catalog and movement tests. |
| REQ-P2-INGRESS-005 | PASS | Preserved handler ASTs, import domain and allowed edges. |
| REQ-P2-SDK-001 | PASS | Two separate default clients increment to 2. The same operation retried across an election increments once. Explicit and disabled modes exercised. |
| REQ-P2-SDK-002 | PASS | Monotonic cache epochs, coalescing and voter replacement across live movement. |
| REQ-P2-SDK-003 | PASS | Pipeline depth 48, out-of-order replies, mid-flight drop, continued sibling progress, EOF and connection retirement. |
| REQ-P2-SDK-004 | PASS | Cause-specific retry tests, fail-fast protocol and domain errors, ambiguous untokenized sends and expired route discovery. |
| REQ-P2-SDK-005 | PASS | Both SDK probe transports and the additional simulated lost replies after real RF=3 commit. |
| REQ-P2-SDK-006 | PASS | Typed codec and decimal counter interop, binary and JSON input, invalid decoding. |
| REQ-P2-SDK-007 | PASS | Fluent builders, TTL, CAS, all handles, leader shutdown, live movement and fault isolation. |
| REQ-P2-OPS-001 | PASS | Listener totals combine the runtime and placement snapshots. TCP tests distinguish two non-voter redirects from one follower redirect. Client retry counters exercised by the SDK relation. |
| REQ-P2-OPS-002 | PASS | Fixed 24 runtime and 17 client series across the churn workload. The nine listener totals are a derived view. |

## Reproduction

Run in a clean checkout of the stated implementation with the [formal prerequisites](../symbolics/formal/README.md) installed. The gate reads committed Git objects. For the baseline, use its own controller. For the negative replay use the candidate controller and the retained `red/` directory. The supplemental sources and scripts are in the evidence archive. Set `E` to the absolute path of a writable copy of its `candidate/` directory and use a normal local `target/` build directory.

```bash
export AXIOM_DIR="$(cd ../Axiom && pwd)"
export CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
export RUST_TEST_THREADS=1
bash symbolics/run next main
bash symbolics/run test
bash symbolics/run gate HEAD
# DIR is the local evidence directory printed by gate
bash symbolics/run replay "$DIR" > "$E/replay.edn"
cmp "$E/replay.edn" "$DIR/relations.edn"
cargo fmt --all -- --check
rustfmt --edition 2021 --check symbolics/probes/client_e2e.rs symbolics/probes/wal.rs symbolics/probes/structure/src/imports.rs
cargo test --locked --no-fail-fast
cargo clippy --locked --all-targets
bash "$E/audit.sh"
bash "$E/repeat.sh"
env -u RUST_TEST_THREADS cargo test --locked --no-fail-fast
bash "$E/extra.sh" && target/m9-extra extra_ --test-threads=1 --nocapture > "$E/supplement.log" 2>&1
bash "$E/replicated.sh" && target/m9-replicated --test-threads=1 --nocapture > "$E/replicated.log" 2>&1
bash "$E/deadline.sh" && target/m9-deadline --test-threads=1 --nocapture
bash "$E/late.sh" && target/m9-late --test-threads=1 --nocapture
bash "$E/session-check.sh"
bash "$E/regressions.sh"
```

`audit.sh` runs `cargo run --quiet --locked --manifest-path "$work/structure/Cargo.toml" --example methods -- "$work/handler.rs"` on `7a4e276`, `840c714` and the candidate. The normalized `execute_get` and `execute_write` output hashes to `cd4ac472b80aae4d3e0c3cb685d67a20965b2f002376118c109bf2bbae77f041`. The `admission` example for `install_snapshot` on `b754a66`, `840c714` and the candidate hashes to `4317bdc141ecce59b346b89df8084491d29ce7c8fd57169d3cec954c582c413b`. The audit scans `src/client.rs` for `SystemTime::now`, `Instant::now`, `thread_rng` and `rand::random`. The SDK relation also checks the transport boundary and same-seed behavior.

`regressions.sh` contains the complete M0/M3/M4/M5 command lines, recorded in `commands.log`. The 64-group probe used overlay storage. The 1,024-group run used `TMPDIR=/dev/shm` (tmpfs). These are engineering checks with `authoritative_performance_result: false`. They make no release performance claim.

### Environment and defaults

- Rust 1.98.1 (`48a229cea`, LLVM 22.1.8), Cargo 1.98.1 (`797e8a9bc`), Clippy 0.1.98, rustfmt 1.9.0-stable, OpenRaft 0.9.25 (`serde,storage-v2`), libprotoc 30.2, SBCL 2.5.2.debian, Python 3.12.14, Z3 4.13.3. Cargo.lock SHA-256 `57bf4b7dc838c8db5a60c56b2b98dc9037dfdc155b1bf491e2cc765ce68e0b58`.
- Debian 13.7 x86_64, Linux 6.18.64, Intel Xeon Platinum 8573C, three visible logical CPUs with two CPUs of quota. RAM 10,452,434,944 bytes with an 8 GiB cgroup limit and no swap. Soft and hard file descriptor limits 16,384. Workspace and scratch use overlay. Mount options for both environments are recorded in `main/environment.txt` and `candidate/identity.log`.
- `CodecLimits` uses 8 MiB frames, 64 KiB keys, 4 MiB values, 1,024 batch mutations and 8 MiB batch payloads. `CodecLimitsV2` inherits those limits and allows 10,000 command elements, 1,000,000 response elements and 1,024 each of nodes and shards.
- `RuntimeLimits` allows 256 in flight and 256 queued responses. Clients allow 256 in flight per connection with a 1,000 ms connect timeout. `RetryPolicy` defaults to six attempts, 10–250 ms backoff, 2,000 ms per attempt and 5,000 ms per request. The default idempotency mode is `DefaultNonIdempotent`. Tests override limits where indicated in their fixtures.
- `DataModelLimits` uses 8 KiB keys, 16 MiB values, 10,000 command elements, 1,000,000 collection elements, 4,096 dedup entries, 2 MiB dedup responses and 8,192 dedup clients.

### Merge ledger

| Slice | PR | Commit on main |
|---|---|---|
| M9-S0 | [#129](https://github.com/stillzhl/homekv/pull/129) | `2ec81948390bfc37aa5970465a2b4bc35b1c76b6` |
| M9-T1 Rust | [#130](https://github.com/stillzhl/homekv/pull/130) | `a6230c4602cfce4de2e9040839b5efb1c81332a0` |
| M9-T1 gate | [#131](https://github.com/stillzhl/homekv/pull/131) | `561a19097a56f9e46224f88394ce484f4c762524` |
| M9-T2 Rust | [#132](https://github.com/stillzhl/homekv/pull/132) | `7685a326e042033b88ac6a13d4d47d3d349e9656` |
| M9-T2 gate | [#133](https://github.com/stillzhl/homekv/pull/133) | `2dc40a384d5236a1d2d07b3bd81584c11769decc` |
| M9-T3 Rust | [#134](https://github.com/stillzhl/homekv/pull/134) | `122e3fef87e382d4779cbece7728b28c9d6bffb2` |
| M9-T3 gate | [#135](https://github.com/stillzhl/homekv/pull/135) | `76e7d76debc17678fb0e6e06418230f86c312f12` |
| Axiom migration | [#136](https://github.com/stillzhl/homekv/pull/136) | `9da56f7f1bfcaf4ada81457d0ffa6b2c555a4dc0` |
| M9-T4 Rust | [#137](https://github.com/stillzhl/homekv/pull/137) | `781be53c5b784ebb2054992628b77ff13bf7dc86` |
| M9-T5 | Evidence candidate | Pending verification on merged main |

## Raw evidence SHA-256

The archive contains the baseline, the negative replay and the candidate, including both full-suite reruns. Run `sha256sum -c SHA256SUMS` from its root. The manifest covers every evidence file.

| File | SHA-256 |
|---|---|
| `SHA256SUMS` | `a6a61afbbfe7b1d6aa9091ca39214c6942168f4d196d9957de517979ac877788` |
| `main/cargo-test.log` | `ad201dab0cd1c4247c82918fae4aa71c217bd9bd67930f1f153c1ff9860b3577` |
| `main/gate.log` | `4ff7a0a97e0d9858461cc049e97912576f9c378eda3636ff1bb04cc34b4958df` |
| `main/m4-1024.log` | `861287e53dff3ba2c012b4cbca21ca3e3eee91f7c66abdb30988192bacab2bd2` |
| `red/replay.edn` | `42e0ef5b5f2bf2b4e2dedb6c35e72266e0d704b09e49b7959db4de1f03fa8437` |
| `candidate/cargo-test.log` | `bb95894248f8b563dce73655f439d5f16c922fa4e3ccc3faf39d8777a93bcc2c` |
| `candidate/cargo-test-isolated.log` | `d0776ae4479076b58366f000d10940434cc6046c715912324ede8af04018d68b` |
| `candidate/cargo-test-default.log` | `ddf6f0ea5b7d3d09cadddf1d3f1ccec8c53b094a1ed014d9429c107be8d6e17b` |
| `candidate/repeat.log` | `ba69b261b858a90433d5cc25a685d6ca8228c2ef48d151000f7752fc04fc0971` |
| `candidate/gate.log` | `228d9a282c280dfccacc0e7bf7cfc27a962074b39e91a0765374bb64695bdc6c` |
| `candidate/axiom/proofs.edn` | `0644ff3b0d0d7337a1ebad843b4c87175f406ee19d8e5aafa9d4dd6e6f573b44` |
| `candidate/axiom/relations.edn` | `c2255662e1f00631cfc836deea322573bcb5fe6d193216f93b866c31619213d0` |
| `candidate/axiom/decision.edn` | `b43a431b722efe08b29489281c43ffb69c922658476b34fc27f71995cc3620cc` |
| `candidate/axiom/client_e2e.edn` | `254bc33b58a031d5500e0f85a418b097e10c468ef1fd2347806600d5b6d5efdd` |
| `candidate/axiom/wal.edn` | `ec2b2e98837f3b8a39076a49d58985b08fedc6736b29a7c67635c0d8c022978e` |
| `candidate/audit.log` | `3428ba7cf18228cd888122c98ef840e392ff60509524d181f3cae04440a8051b` |
| `candidate/clippy.log` | `5a98bdf54dd4682638880c02975274704bc96c7f55b0f516a362bede32406bca` |
| `candidate/fmt.log` | `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855` |
| `candidate/supplement.log` | `ac64652d5e30eece34ea86133c000afc1a8848a0a9445f87f7df18f2fd942cf5` |
| `candidate/replicated.log` | `de42509f64221ed1fffff449c93cb9476eee0ab19ccc5d8bbc79aba23f596cf0` |
| `candidate/late.log` | `4c38e55b32cedec9e0d7469c41511a1717b69bc04b0c2850f2ebbc354de75417` |
| `candidate/m4-1024.json` | `2cd236de3e4d584ad260f7422c1c8a32cb0b8d106580c969b2b46a782a3e74e8` |
