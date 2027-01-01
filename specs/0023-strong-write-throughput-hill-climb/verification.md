# Spec 0023 — Verification Record

Status: **VERIFIED — All 6 Spec 0023 throughput gates + stretch cleared (`5.91×` mem SET, `4.01×` mem 80/20, `3.71×` wal no-fsync SET, `3.09×` wal fsync SET, `2.94×` wal 80/20, `4.9×` lower RSS), `456/456` Rust/VOPR tests passing, dual-controller Axiom gates `:allow`, and independent cross-family frontier audit (`gemini-4-carbon-high` `:carbon`, Round 1 `#103` -> Round 2 `#105`) `APPROVED` (`0 P0 / 0 P1 / 0 P2`). Ready for human PR review/merge.**

## Locked Baseline (`b1dde1fd17def3ea4d6c1a13cfcca3f37ecaf28b`)

Captured in `--release` on this 4-vCPU host (`INTEL(R) XEON(R) PLATINUM 8581C CPU @ 2.10GHz`, `N=3, RF=3, P=64, 2 conn/node, 10k keys, 16B/64B`, `warmup=1500ms`, `measured=3000ms`):

| Workload | Mode | `ops/s` | `p50 (µs)` | `p99 (µs)` | Errors | Convergence |
|---|---|---:|---:|---:|---:|---:|
| `100% SET` | `actor-strong-mem` (`ephemeral_memory`) | `23,461.7` | `15,859.7` | `27,787.3` | `0` | `128/128` |
| `100% SET` | `actor-wal` (`wal_no_fsync`) | `8,146.8` | `45,088.8` | `93,323.3` | `0` | `128/128` |
| `100% SET` | `actor-wal` (`wal_group_commit_fsync`) | `2,495.3` | `100,663.3` | `146,800.6` | `0` | `128/128` |
| `80/20 R/W` | `actor-strong-mem` (`ephemeral_memory`) | `95,800.5` | `3,801.1` | `8,650.8` | `0` | `128/128` |
| `80/20 R/W` | `actor-wal` (`wal_no_fsync`) | `39,601.4` | `9,175.0` | `21,495.8` | `1` | `128/128` |

## T1 Pre-Implementation Modeling & Machine Validation (`gemini-4-neon-high`, `:neon`)

- **Strict T1 boundary:** Zero edits to `src/`, `tests/`, `symbolics/`, `Cargo.toml`, `Cargo.lock`, or `benchmarks/` — only `specs/0023-strong-write-throughput-hill-climb/`.
- **Pinned Axiom engine:** `1a62ee6e68fe49427240abfa88f7d7176b9d345a` (Spec 0022) + pinned Z3 `4.13.3`.
- **Shared verbatim helper:** `(defun defhomekv-spec0023-harness ...)` byte-for-byte identical (`21,575` bytes) across `strong_write_perf_{defer,deny,allow}.lisp`.
- **All 4 `.edn` artifacts (`axiom validate` -> `valid?: true`):**
  - `models/strong_write_perf_defer.edn`: `evaluate` exit `3` (`:defer`), `contract/digest = sha256:a5c275a8cfbb2087f459d67841784c5eca1642e5eabcf5572656aba377ec43e5`, `decision/id = sha256:f81652b3c958ebda2d8377962b8a26fb5be5dce2b01119a9458e789a0ac23fa4`, `next` eligible `["T2-hot-path-hygiene-and-parallel-accept"]`, `agent-gate` `"block"`.
  - `models/strong_write_perf_deny.edn`: `evaluate` exit `2` (`:deny`), `contract/digest = sha256:7c782c93dc558dbecd735f714bd7ae9c558e612c9fd68b449c494dc47eda8bf4`, `decision/id = sha256:47915391e8b55b94f1aec724ceb8d9a4aa830de4f1ee145be384b78f0b36759c`, **`40/40` Horn rules verified firing** (`22` `r-*` defect + `18` `m-*` missing-coverage), `agent-gate` `"block"`.
  - `models/strong_write_perf_allow.edn`: `evaluate` exit `0` (`:allow`), `contract/digest = sha256:28371fc58c1d6cf1a3ef8ca620e6afff14e0297f80921b60b990afc7f4162c69`, `decision/id = sha256:4918128ef779b8f796088aec3a655ce291f0da1378bf596cce0649811eaa18b3`, `agent-gate` `"approve"`, **`34/34` Stage-3 single-fact-drop & adversarial red-team probes blocked (`0` false accepts)**.
  - `models/strong_write_c4_review.edn`: `validate` `valid?: true`, `contract/digest = sha256:bfcf4862eb8f21a2a609eebc1b935da89acabab2fc5d199f5aa5bedd8579c98d`, `proofs` (`2` `defproof-law` + `1` `defwitness`) **`satisfied`** on pinned Z3 `4.13.3`, offline `axiom review --format html` `109,871` B (`0` `http(s)://`, strictly XML-valid `<noscript>` `<svg viewBox="0 0 1168 684">`).

## Independent Cross-Family Review Gate (`T1 -> T2` CLEARED — `#101`)

- **Reviewer:** `spec0023-carbon-reviewer` pinned to **`gemini-4-carbon-high`** (`:carbon`, distinct from author `gemini-4-neon-high` `:neon`, strictly read-only, board post `#101`).
- **Verdict:** **`APPROVED_WITH_MINOR_NOTES`** (`0 P0`, `3` `P1` implementation guardrails for `T3`/`T4`, `2` `P2` polish notes).
- **Independent Verification (`#101`):** Confirmed strict T1 boundary, verbatim `21,575` B helper parity, live `symbolics/emit` byte-for-byte parity on all 4 `.edn` files, `40/40` `deny` Horn rules, `proofs` satisfied on Z3 `4.13.3`, and **`59/59` independent red-team probes blocked (`0` false accepts)** (including `23/23` fact drops, `7/7` frontier-review attacks, `4/4` EDB-into-IDB injections, `4/4` run-ID swaps, `19/19` threshold/freshness mutations, and `2/2` Z3 proof-law mutations).
- **P1/P2 Implementation Guardrails Applied in `T2`–`T4`:**
  - `P1-1`: `DirectShardTable` active only when `!passivation_enabled` (with `AskError::ActorTerminated` / `None` transparent `EntityHost` fallback), preventing `tellus::Host` idle-passivation drift and silent `tell` drops.
  - `P1-2`: Backup `BatchLinearizableSlotAccept` uses `store_timeout`, omits timed-out entries instead of synthesizing `ok: false` (correlated by `(shard_id, fence, seq)`), tracks running `effective_promised_fence` across shard batch entries, defers `already_committed` updates into `.then(...)` when `events` is non-empty, and processes `!reply.ok` step-down before commits in `BatchSlotAcceptResponded`.
  - `P1-3`: Threads running `(next_slot_seq, origin_seq, max_stamp)` in `CoordinateLinearizableBatch`, serializes same-`client_id` tokenized writes across in-flight slots/batch, and clears `in_flight = false` atomically under the per-shard queue `Mutex`.
  - `P2-1`: `maybe_schedule_drain` checks `!rt.pending_primary_actions.is_empty() || rt.per_key_write_queue.keys().any(|k| !rt.primary_dirty_keys.contains_key(k))`.

## Hill-Climbing Wave Progression (`b1dde1f` -> Archival Final)

All measurements captured in `--release` on the same 4-vCPU host (`INTEL(R) XEON(R) PLATINUM 8581C CPU @ 2.10GHz`, `N=3, RF=3, P=64, 2 conn/node, 1024 shards, 10k keys, 16B/64B`, `warmup=1500ms`, `measured=3000ms`, `benchmarks/results/spec-0023/cfg.json`):

| Wave | Focus | `actor-strong-mem` `100% SET` | `actor-wal` (`no-fsync`) `100% SET` | `actor-wal` (`fsync`) `100% SET` | `actor-strong-mem` `80/20` | `actor-wal` `80/20` | `100% GET` (`mem` / `wal`) |
|---|---|---:|---:|---:|---:|---:|---:|
| Baseline (`b1dde1f`) | Locked baseline | `23,462` (`p99 27.8ms`) | `8,147` (`p99 93.3ms`) | `2,495` (`p99 146.8ms`) | `95,801` (`err=0`) | `39,601` (`err=1`) | `~2.95M` |
| Wave 1 (`T2`) | Parallel accept, drain hygiene, lazy bincode, SharedLog zero-clone | `25,294` | `8,274` | `2,559` | `96,072` (`err=1`) | `42,246` | — |
| Wave 2 (`T3`) | Cross-shard per-peer `LinearizableReplBatcher` & batched backup persist | `28,427` | `9,037` | `2,154` | `98,894` (`err=1`) | `42,889` | — |
| Wave 3 (`T4`) | `DirectShardTable`, `BatchSlotAcceptResponded`, `PrimaryWriteCoalescer` | `32,549` | `26,400` | `4,521` | `132,012` | `98,589` | — |
| Wave 3.5 | `StrongReplHub` (`InsecureDev` binary TCP) & `DirectTcp` replies | `32,870` | `27,260` | `5,523` | `130,927` | `102,966` | `2.95M` / `3.17M` |
| Wave 4 | Dedicated `"homekv-shared-wal"` OS thread, compact CBOR, `BincodePersistenceCodec` | `49,693` | `31,614` | `4,734` | `178,104` | `114,650` | `4.02M` / `3.20M` |
| Wave 5 | 64-stripe `EphemeralMemoryStore`, timer/prune throttle, held-read fixes | `52,750` | `31,918` | `5,885` | `187,845` | `118,698` | `3.23M` / `3.34M` |
| Wave 6 | `is_already_accepted_commit_cbor` fsync coalescing, `SmallU64Set`, zero-sandbox plain `SET` | `56,156` | `31,803` | `8,318` | `180,417` | `119,575` | `3.34M` / `2.98M` |
| Wave 7 | Resident `Memory` `StrongMemoryShardCell` / `MemoryShardReplicaActor` inline fast paths & zero-spawn ingress | `129,765` | `32,432` | `7,933` | `384,791` | `110,434` | `3.63M` / `3.15M` |
| **Archival Final** | Wave 7 + FIFO commit-before-accept flush & stale-accept dedup | **`138,649.3`** (`5.91×`, `p50 2.69ms`, `p99 5.70ms`, `107.7 MB`) | **`30,223.7`** (`3.71×`, `p50 12.3ms`, `p99 23.1ms`, `171.3 MB`) | **`7,720.8`** (`3.09×`, `p50 48.2ms`, `p99 78.6ms`, `136.8 MB`) | **`384,153.7`** (`4.01×`, `p50 0.91ms`, `p99 2.52ms`, `105.4 MB`) | **`116,312.1`** (`2.94×`, `p50 3.15ms`, `p99 6.68ms`, `158.0 MB`) | **`3,118,033`** / **`3,228,720`** |

All 6 Spec 0023 acceptance gates (`>= 70k` mem SET, `>= 100k` stretch mem SET, `>= 25k` wal no-fsync SET, `>= 6,250` wal fsync SET, `>= 180k` mem 80/20, `>= 80k` wal 80/20, zero GET regression) passed with `err=0` and `128/128` convergence on every cell; resident memory RSS dropped `4.9×` (`527 MB -> 107.7 MB`).

### Archival Benchmark Artifacts (`benchmarks/results/spec-0023/`)

Top-level `benchmarks/results/*.json` remains untouched at exactly `14` files.

| Artifact | SHA-256 |
|---|---|
| `benchmarks/results/spec-0023/cfg.json` | `9aeffccf4c528eafd4a14bf27d4ba8bc1cfcd177db1e37c399e9e19e12bbee9b` |
| `benchmarks/results/spec-0023/set-nofsync.json` | `1a277d48ae66db3b2282ad30628c6e142ffdd5c4459a5d4d233152ae2be85839` |
| `benchmarks/results/spec-0023/set-fsync.json` | `c9ff635dd173b27309e62194e00563a51f8de17e30f474fd2e71d3b0f5226ec6` |
| `benchmarks/results/spec-0023/read80_write20-nofsync.json` | `0b90af19ef929569014dd2b66f8b78c7fb2babc03e37246b75955e8e72752344` |
| `benchmarks/results/spec-0023/get-nofsync.json` | `7e38cfef41ac6ebf436cd7d0a349fbc2f059b5bdd140e079942b4b806f3c77de` |

## Updated Spec 0023 Axiom Models (Post-Archival Bind)

- `models/strong_write_perf_allow.edn`: `validate` `valid?: true`, `evaluate` exit `0` (`:allow`), `contract/digest = sha256:28371fc58c1d6cf1a3ef8ca620e6afff14e0297f80921b60b990afc7f4162c69`, `decision/id = sha256:12cae78f150027d0538d07260b3c84f89fd1dd682590dd1f37afb95957851e73` (bound to measured archival facts `138649`, `30223`, `7720`, `384153`, `116312`, `err=0`, `conv=128`).
- `models/strong_write_c4_review.edn`: `validate` `valid?: true`, `contract/digest = sha256:8e246cdee49b451a3a53468dac4c7b2665a5f423fa37e9f1d744338433f09558`, `proofs` **`satisfied`** on pinned Z3 `4.13.3`, offline HTML `105,145` B (`0` external URLs, strictly XML-valid SVG).

## Rust Test & VOPR Verification (`456/456` PASSED, `0` new warnings)

- `cargo test --offline --locked --lib`: **386/386 PASSED** (includes Spec 0023 unit & guardrail tests: `already_accepted_commit_cbor_matcher_is_strict_and_fail_closed`, `spec_0023_passivation_disk_and_tls_guardrails_enforced`, `spec_0023_inline_primary_set_and_same_key_conflict_correctness`, `spec_0023_memory_mode_inline_strong_cluster_converges_and_reads_0rtt`).
- `cargo test --offline --locked --test actor_cluster`: **15/15 PASSED**.
- `cargo test --offline --locked --test v100_consensus_wire_and_reconfig`: **4/4 PASSED**.
- `cargo test --offline --locked --test v100_gateways_wal_and_admin`: **5/5 PASSED**.
- `cargo test --offline --locked --test v100_tls_mtls_and_auth`: **4/4 PASSED**.
- `cargo test --offline --locked --test v100_tunable_consistency`: **5/5 PASSED**.
- `cargo test --offline --locked --test v100_write_amp_and_shared_wal`: **5/5 PASSED**.
- `cargo test --offline --locked --test vopr_simulation`: **13/13 PASSED** (`144`-seed campaign, `6/6` actor + `6/6` raft bug mutations, `9/9` real `ActorWalStore` storage fault classes).
- `cargo test --offline --locked --test v100_range_scan_and_ordered_index`: **4/4 PASSED**.
- `cargo test --offline --locked --test m8_idempotency_and_metrics`: **13/13 PASSED**.
- `cargo test --offline --locked --test m3_linearizable_history`: **2/2 PASSED**.

## Dual-Controller Axiom Verification Gates (`stillzhl/Axiom` `1a62ee6e`, Z3 `4.13.3`)

- **Candidate Controller (`symbolics/run design`, `test`, `prove`, `gate`):**
  - `design` & `test`: **PASS** (`5` Python tests + `30` Common Lisp tests / `615` assertions, `0` failures).
  - `prove 4c9f8cf` & `gate 4c9f8cf`: **`:decision :allow`**, `:theorems 55`, `:controls 17` (`72/72` formal obligations), `:observations 341`, `:conditional-key "sha256:773dd4f075e32ea7413eeef9d3c2281b42f062612c844659e595dae5224e53c8"`.
  - `gate 8ff4a524e2a593cdf1659a5254f2274f4434c872` (post-audit fixes): **`:decision :allow`**, `:theorems 55`, `:controls 17` (`72/72`), `:observations 341`, `:conditional-key "sha256:773dd4f075e32ea7413eeef9d3c2281b42f062612c844659e595dae5224e53c8"`.
- **Base Controller (`b1dde1f` detached worktree `symbolics/run gate 4c9f8cf`):**
  - **`:decision :allow`**, `:theorems 55`, `:controls 17` (`72/72`), `:observations 341`, `:controller "d41d571c9461358070106df21df92610fad1cbbb"` (bit-for-bit identical `:conditional-key`).
- **Protected Repository Boundaries:** `0` diff across all `16` `symbolics/models/architecture.edn` modules, `4` pinned `requirements.md` files, `Cargo.toml`, `Cargo.lock` (`330` packages, `0` `parking_lot`), `symbolics/`, and `14` untouched top-level `benchmarks/results/*.json` files.

## Independent Post-Implementation Cross-Family Audit (`gemini-4-carbon-high`, `:carbon`)

- **Author:** `gemini-4-neon-high` (`:neon`)
- **Independent Auditor:** `spec-0023-post-auditor` pinned to **`gemini-4-carbon-high`** (`:carbon`, strictly read-only)
- **Round 1 (`#103`, auditing `b1dde1f..4c9f8cf`):** **`CHANGES_REQUESTED`** (`0 P0`, `3 P1`, `2 P2`):
  - `P1-A` (`src/cluster/actor/persistence.rs`): `is_already_accepted_commit_cbor` suffix matching could be spoofed by tokenized user payloads ending in `b"\x6dstate_bincode\x40"` -> fixed in `8ff4a52` with zero-alloc RFC 8949 definite CBOR cursor skip + `schema_version` check + negative regression test.
  - `P1-B` (`src/cluster/actor/shard_actor.rs`): `StrongMemoryShardCell::try_inline_accept_replies` dropped `!r.ok` rejections when `r.promised_fence <= pf` -> fixed in `8ff4a52` to fall back to `BatchSlotAcceptResponded` on any higher `promised_fence` or matching inflight `rpc_seq`.
  - `P1-C` (`src/cluster/actor/shard_actor.rs`): `StrongMemoryShardCell::try_inline_primary_set` omitted `1 + siblings.len() >= needed_majority` and `has_quorum_capacity(...)` -> fixed in `8ff4a52` to fail fast via `execute_primary_write_batch`.
  - `P2-A` / `P2-B`: restored `coordinated_writes_total` increment in `try_inline_primary_set`, hoisted `fast_view.begin_persist()` before outbound accept dispatch in `execute_primary_write_batch`, and corrected header edge/transition counts in `models/strong_write_c4_review.lisp`.
- **Round 2 (`#105`, auditing `4c9f8cf..8ff4a52`):** **`APPROVED`** (`0 P0`, `0 P1`, `0 P2` remaining; independently verified `already_accepted_commit_cbor_matcher_is_strict_and_fail_closed`, `5/5` targeted Spec 0023 `--lib` tests, `symbolics/emit` byte parity, and protected repo boundaries).
