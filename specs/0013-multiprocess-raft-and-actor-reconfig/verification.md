# Spec 0013 — Verification Matrix

- Status: Verified (2026-12-26; Wave 2 `.axl` review fallback: `gemini-flash-worker-agy` per `#123` due to `claude-opus-5-5-high` third-party quota exhaustion — Claude Opus 5.5 review checkbox in `tasks.md:20` remains honestly unchecked)
- Requirements: [`requirements.md`](requirements.md)
- Design: [`design.md`](design.md)
- Tasks: [`tasks.md`](tasks.md)

## 1. Gate-0 Release & Pre-Implementation `.axl` Verification (Wave 1 & Wave 2)

- **Base commit (`origin/main`)**: `8f3cd5b7470568a52781f0ad7f958c06aefe4058` (merged PR #145)
- **`v0.4.0` release tag**: annotated tag `v0.4.0` created on `8f3cd5b7470568a52781f0ad7f958c06aefe4058` (tag object `e744458fb2248364898f86a587bbb93304177154`), pushed to `origin`, triggering GitHub Actions `Release` workflow run `51876378800`.
- **Axiom CLI**: `/home/antigravity/stillzhl/Axiom/.cache/cl-out/bin/axiom` (pinned at `b02cdeed6ab976862dba1df75456d29762a40030`)
- **Shared macro**: `defconsensus-v1-harness` — byte-for-byte identical across `symbolics/axl/consensus_v1_{defer,deny,allow}.axl`:
  - Byte length: `43,782` bytes
  - SHA-256: `bab5d4c7ee1ccc023e062b34a38f83dcadbf12b417a5960cb1934bc2abc16ea2`
- **Wave 2 technical review (`#123`)**: `VERDICT: APPROVED` by `gemini-flash-worker-agy` (NOT Claude Opus 5.5 due to `claude-opus-5-5-high` third-party quota exhaustion; `100/100` adversarial `/tmp/` assertions passed). Reviewer note #2 items are explicitly modeled as first-class fields and invariants in `symbolics/models/cluster_v1_consensus.axl`.

| Command | Input | Exit Code | Verdict / Result |
| --- | --- | ---: | --- |
| `axiom validate` | `consensus_v1_defer.axl` | `0` | `valid?: true` |
| `axiom validate` | `consensus_v1_deny.axl` | `0` | `valid?: true` |
| `axiom validate` | `consensus_v1_allow.axl` | `0` | `valid?: true` |
| `axiom evaluate` | `consensus_v1_defer.axl` | `3` | `:defer`, 4 missing observations, 1 quarantined claim ignored (`decision/id=sha256:771c3dd7ebdb0b37ab232a9abe51a7a54414aba9915ae92d6b9eb19a7f1444db`) |
| `axiom next` | `consensus_v1_defer.axl` | `0` | Eligible: `["T1-raft-multiprocess-wire-transport", "T2-actor-joint-quorum-reconfig-and-z3"]`; Waiting: `["T3-multiprocess-and-reconfig-axiom-gate"]` |
| `axiom evaluate` | `consensus_v1_deny.axl` | `2` | `:deny`, 4 invariant counterexamples (`raft-wire-rpc-safe`, `actor-joint-reconfig-safe`, `formal-z3-extension-valid`, `protected-boundary-untouched`; `decision/id=sha256:e90224725d7fe9d80d7f834e58899d0345b7d63875c2f028782593fbb1764e35`) |
| `axiom query` | `[:raft-wire-violation :?reason :?id]` | `0` | `satisfied`, `16` matches with recursive proof trees (incl. `rw-dup-c5` 3-child duplicate-conflict proof) |
| `axiom query` | `[:actor-reconfig-violation :?reason :?id]` | `0` | `satisfied`, `11` matches with recursive proof trees |
| `axiom query` | `[:formal-z3-violation :?reason :?id]` | `0` | `satisfied`, `7` matches with recursive proof trees |
| `axiom query` | `[:protected-boundary-violation :?reason :?id]` | `0` | `satisfied`, `4` matches with recursive proof trees |
| `axiom evaluate` | `consensus_v1_allow.axl` | `0` | `:allow`, 1 quarantined claim ignored (`decision/id=sha256:f83d91beb1d9e7a8dd0578957c7c1fa015513ded86577d48c3a63a43c13d1fdf`, updated with real `seeds_to_catch=1` and run summary header) |
| `axiom agent-gate` | `consensus_v1_allow.axl` | `0` | `:allow` (`protocol: generic`) |
| `axiom agent-gate --protocol claude-stop-hook` | `consensus_v1_allow.axl` | `0` | `"decision": "approve"` |

## 2. Implementation & Verification Matrix (`PASS`)

| ID | Req | Domain / Obligation | Observed Evidence | Status |
| --- | --- | --- | --- | --- |
| `V-C1-01` | `REQ-C1-001` | `:raft-wire-rpc-check` (`:append-entries`, `:vote`, `:install-snapshot`) | `src/cluster/raft_wire.rs` `"HKRW"` v1 60-byte header, pre-alloc caps (`4 MiB` / `16 MiB`), separate `source_node_id`/`target_node_id` spoofing, wrong `cluster_id`, `request_id == 0`, and `u32::MAX` rejected before decode/dispatch; unit (`7/7`) & `v100` E2E (`4/4`) pass | `PASS` |
| `V-C1-02` | `REQ-C1-002` | `:raft-wire-rpc-check` | Pooled `TCP_NODELAY` (client & server), connect/IO/RPC timeouts validated (`> 0`), drop-cancellation releases `inflight_rpcs`/`inflight_bytes`/`snapshot_inflight_bytes` to `0`, `SharedPeerTransport` saturation maps to retryable `RPCError::Network` | `PASS` |
| `V-C1-03` | `REQ-C1-003` | `:raft-wire-rpc-check` | Real 3-OS-process `homekv --cluster_mode raft` (`--raft_node_id`, `--raft_peer_bind`, `--raft_peers`, `--raft_data_peers`, `--compact_port`, `--metrics_port`): `/readyz == 200`, fixed `31`-series `/metrics`, linearizable writes/reads across shards `0,1`, leader `SIGKILL` failover preserving committed keys + fresh writes, restarted-node catch-up, clean `SIGTERM` exit `0` across all 3; `single-node --bins` compiles with `0` warnings | `PASS` |
| `V-C1-04` | `REQ-C1-004` | `:actor-joint-reconfig-check` | `ShardReconfigState` (`Stable -> Joint -> Stable`) enforces `maj(C_old) && maj(C_new)` + union `active_leased_roster`, `ceil(L + DELTA)` (`135 ms`) guard wait, learner `committed_seq` barrier (premature `finalize_shard_reconfig` fails closed), live `3 -> 5` expand, `transfer_shard_primary`, and `drain_and_handoff` across 5 `ActorClusterNode`s / 3 AZs (`RF=3`) with `0` split-brain / `0` stale reads / `0` lost keys | `PASS` |
| `V-C1-05` | `REQ-C1-005` | `:formal-z3-extension-check` | `symbolics/formal/actor_leases.axl` extended `18 -> 23` (`15` proofs, `3` witnesses, `5` mutants); total formal suite `55` proofs + `6` witnesses + `11` mutants = `72/72` on pinned Z3 `4.13.3` via `bash symbolics/run prove HEAD` | `PASS` |
| `V-C1-06` | `REQ-C1-006` | `:actor-joint-reconfig-check` | `hkvsim` `N=5, RF=3` (`ExpandJoin3To5`, `ReplaceVoterDisjointMaj`, `ControlledDrainHandoff`) passes `8` seeds each (`0` violations, `:linearizable`); `VoprBugMutation::ALL` stays length `6`; `verify_reconfig_mutation(32)` catches `:skip-joint-quorum-on-reconfig` in `1` seed (`catch_seed=Some(8000)`, `dual-active-leased-primary`) | `PASS` |
| `V-C1-07` | `REQ-C1-007` | `:protected-boundary-check` & dual gates | `tests/v100_consensus_wire_and_reconfig.rs` (`4/4` pass), 21st bounded Axiom model `symbolics/models/cluster_v1_consensus.axl` + `symbolics/probes/cluster_v1_consensus.rs` (filesystem-only, no `.git`), `symbolics/run test` (`23` tests, `518` assertions), candidate controller `bash symbolics/run gate HEAD` (`21/21` `:allow`, `72/72` Z3), detached `origin/main` base-controller `bash symbolics/run gate HEAD` (`20/20` `:allow`, `67/67` base Z3), `0` diff bytes on all 17 protected Rust modules & 4 pinned `requirements.md` blobs, `ActorClusterMetricsSnapshot::SERIES_COUNT == 24` | `PASS` |

## 3. Cargo 4-Mode & Guardrail Verification

- `cargo test --offline --locked --test v100_consensus_wire_and_reconfig`: `4 passed; 0 failed` (`3.92s`)
- `cargo check --offline --locked --no-default-features --features single-node --bins`: exit `0`, **`0` warnings**
- `cargo test --offline --locked --no-default-features --features cluster-actor --lib`: `102 passed; 0 failed` (`0.53s`)
- `cargo test --offline --locked --no-default-features --features cluster-raft --lib cluster::raft_wire`: `7 passed; 0 failed` (`0.12s`)
- `cargo check --offline --locked --all-features --bins`: exit `0` (only pre-existing `src/honey_bees/mod.rs:245` `dead_code` warning under `gossip`)
- Protected modules (`16` `architecture.edn` modules + `src/movement_admission.rs`): `0` bytes diff
- Pinned `requirements.md` blobs (`0001`, `0005`, `0006`, `0007`): `4/4` SHA-1 match `symbolics/formal/obligations.edn`
- `ActorClusterMetricsSnapshot::SERIES_COUNT`: `24`

## 4. Honest Guarantee Scope

- The 21st bounded Axiom model (`cluster_v1_consensus.axl`) and `v100_consensus_wire_and_reconfig` verify declared wire framing, admission, CLI multi-process failover/catch-up, joint-quorum reconfiguration, VOPR mutation detection, and boundary contracts over bounded test executions; they complement rather than replace the Z3 `4.13.3` formal proofs (`72/72`) for the abstract lease/reconfiguration protocol.
- Wave 2 `.axl` review was executed by `gemini-flash-worker-agy` (not Claude Opus 5.5) because `claude-opus-5-5-high` hit third-party quota exhaustion; the Claude Opus 5.5 Review Gate checkbox in [`tasks.md`](tasks.md) remains honestly unchecked until an Opus 5.5 review runs.
