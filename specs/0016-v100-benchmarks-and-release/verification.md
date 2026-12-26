# Spec 0016 — Verification

- Status: Verified (2026-12-26; Wave 2 `.axl` review fallback: `gemini-flash-worker-agy` `#170` — Claude Opus 5.5 review checkbox in [`tasks.md`](tasks.md) remains honestly unchecked; `authoritative_performance_result: false` on shared KVM VM disclosed prominently)
- Requirements: [`requirements.md`](requirements.md)
- Design: [`design.md`](design.md)
- Tasks: [`tasks.md`](tasks.md)

## Review-Gate Status

Independent technical review (`#170`) was performed by **`gemini-flash-worker-agy`** — **NOT** Claude Opus 5.5 — while `claude-opus-5-5-high` third-party quota was exhausted. [`tasks.md`](tasks.md) line 18 (Claude Opus 5.5 Review Gate) therefore remains **unchecked**; no Claude Opus 5.5 approval is claimed.

## Requirement-to-Verification Matrix

| Requirement | Verification Mechanism | Evidence | Status |
| --- | --- | --- | --- |
| `REQ-C4-001` | `hkvv1bench` CLI/JSON schema & smoke + `v100_release_{defer,deny,allow}.axl` | Identical corpora, HDR `p50`/`p95`/`p99`/`p99.9`, `VmRSS` bytes/key, CPU%, semantic disclosures, `authoritative_performance_result: false` on `11/11` JSON bundles, `0` new `Cargo.lock` packages (`330` total) | PASS |
| `REQ-C4-002` | Full `--release` Single-Node comparative run + `:single-node-bench-safe` | `compact-p64-get` `2,056,175` (`2.06x`), `resp3-p64-get` `2,031,374` (`2.03x`), `compact-p64-80-20` `1,702,274` (`1.80x`), `resp3-p64-80-20` `1,713,849` (`1.81x`), `resp3-p1-get` `144,262` (`+1.4%`); `compact-p1-get` `139,935` (`-1.6%` vs Redis `142,246`, lower `p99` `286.7µs` & `p99.9` `745.5µs`, beats Valkey 1T/4T & Memcached, disclosed per `#179`) | PASS (disclosed) |
| `REQ-C4-003` | Full `--release` Cluster (`N=3,6,9,12`, 3 AZs, `1,024` shards, `RF=3`) + Tier-4 `N=3->5` + `:cluster-bench-safe` | `actor-mem-n12-rf3` `2,785,564` (`+23.8%` vs `N=3`, `+13.8%` vs Redis, `+14.5%` vs Valkey), `actor-wal-n12-rf3` (`wal_no_fsync` disclosed) `2,975,001` (`+28.6%` vs `N=3`, `+21.5%` vs Redis, `+22.3%` vs Valkey), `actor-mem` `80/20` `N=12` `52,119` (`+29.0%` vs `N=3`), `raft-tcp-n3-rf3` `216 ops/s` (`fsync` WAL, shards `0-15`, `err=0`, aligned per `#179`), Tier-4 `live_reconfig_n3_to_n5` `526.4 ms` (`0.0 ms` gap), `primary_sigkill_failover` `13,966.4 ms` (`0` lost keys, `0` split-brain) | PASS (disclosed) |
| `REQ-C4-004` | Before/after profiling + protected-diff check | `4.58x` single-node (`449K -> 2.06M`), `585x–624x` `cluster-actor` `N=12` (`4,764 -> 2.79M/2.98M`), follow-up `P=1` `4 KiB` client buffer & `solo_fast` active-ID bypass; `0` diff on `16` `architecture.edn` modules & `4` pinned `requirements.md` blobs | PASS |
| `REQ-C4-005` | `:opt-and-docs-valid` + digest check in `tests/v100_release_certification.rs` | `docs/v1-benchmark-report.md` (`11/11` raw JSON SHA-256 digests verified verbatim) & `docs/adr/0006-v1-hot-path-and-rust-evaluation.md` | PASS |
| `REQ-C4-006` | `:release-cut-valid` + `release.yml` YAML check + 4-mode Cargo checks | `Cargo.toml`/`Cargo.lock` `1.0.0` (`330` packages), `specs/0001-homekv-v1/verification.md` promoted (`requirements.md` untouched), `16/16` specs `Status: Verified`, `docs/roadmap.md`, `README.md`, `CHANGELOG.md`, `.github/workflows/release.yml` (5 bins, YAML `OK`) | PASS |
| `REQ-C4-007` | `tests/v100_release_certification.rs` + `v1_release_certification.{axl,rs}` + `symbolics/run {test,prove,gate}` | 24th bounded Axiom model wired, `24/24` `:allow` (candidate) / `23/23` `:allow` (base controller), `72/72` Z3 obligations, `0` diff on protected modules/specs | PASS |

## Final Observed AXL Meta-Harness Results (`#179` Aligned Schema)

Evaluated with `/home/antigravity/stillzhl/Axiom/.cache/cl-out/bin/axiom` after replacing Wave 1 synthetic witness values in `v100_release_allow.axl` with real measured `--release` numbers from `benchmarks/results/*.json` (rounded to integers for strict EDN) and aligning `defv100-release-harness` byte-for-byte identically across all 3 files:

- **`defv100-release-harness` macro**: `66,949` bytes, SHA-256 `a31bb1ee1e77d4c2bbeeda8153ddef907da51adbfe6d552aba44595c13af9153` (identical across `defer`/`deny`/`allow`).
- *Historical Wave 1 synthetic-fixture hash*: `64,638` bytes, SHA-256 `5186405f7b3c475353f9cea29b66a968a1e8ac9cfbfc1a68ef2f4f504ec120b5` (superseded by `#179` alignment: `:compact-p1-get` disclosed tail-win, `:raft-tcp-n3-rf3` replacing unmeasured `:raft-tcp-n12-rf3`, real Tier-4 `reconfig_duration_ms` / `failover_duration_ms` / `max_outage_gap_ms` / `lost_keys` columns, and binding `expected-min-cluster-nodes`).

| Stage | File | Verdict | Exit | Decision ID | Notes |
| --- | --- | --- | --- | --- | --- |
| Bootstrap | `symbolics/axl/v100_release_defer.axl` | `:defer` | `3` (`validate`: `0`, `next`: `0`) | `sha256:5f5ac2abfff69caa4a7afa86d8b3aac700baf030586adfda97606850865a79a6` | `5` missing `:required-observations`, `1` quarantined `:claim-asserted`; `next` marks `T1` eligible, `T2`/`T3` waiting. |
| Adversarial | `symbolics/axl/v100_release_deny.axl` | `:deny` | `2` (`validate`: `0`, `query`: `0`) | `sha256:6b943b00a77a84545f7a1bff26a6b69e28ab66b64624256aa57193b8aa8620aa` | `5` counterexamples; `query [:any-v100-release-violation ?d ?s]` -> `satisfied`. |
| Measured Target | `symbolics/axl/v100_release_allow.axl` | `:allow` | `0` (`validate`: `0`, `query`: `0`, `agent-gate`: `0`, hook: `0`) | `sha256:d1f2f4b0e31224e0aaf5b749794b8e39243a7e6daafcca963445632364f433a1` | Real measured `--release` numbers; `--protocol claude-stop-hook` returns `"decision":"approve"` with `1` quarantined `:claim-asserted`. |
| Targeted Mutations | `v100_release_allow.axl` (7 mutations in `/tmp`) | `:deny` | `2` (`7/7`) | — | `cp1-beats-valkey-check`, `rp1-beats-redis-check`, `raft-err-nonzero`, `tier4-outage-nonzero`, `tier4-lost-keys-nonzero`, `tier4-failover-zero`, `actor-mem-n12-loss` all exit `2`. |

## Existing `specs/0001-homekv-v1/` Check

- `specs/0001-homekv-v1/requirements.md` — **pinned blob untouched**, Git SHA-1 `22f8d4163e3e022e68b1dbb36c376d842e5f7ab8`, SHA-256 `a94b090db0be61ea784e7178869d4b2a12c0f3c1c666a30826cad0e026de7e11`.
- `specs/0001-homekv-v1/verification.md` — promoted in place from `Status: Accepted` to `Status: Verified`.

## Wave 4 Gate & Test Verification

All final Wave 4 Cargo test, 4-mode `--bins` check, `hkvbench`/`hkvmem` smoke, `symbolics/run test`, `symbolics/run prove`, candidate `symbolics/run gate` (`24/24` `:allow`, `72/72` Z3), and `origin/main` base-controller `symbolics/run gate` (`23/23` `:allow`, `72/72` Z3) exact counts and commit SHA are recorded in the Wave 4 closeout post (`c4-gate`) and PR #149.

## Environment & Honest Guarantee Disclosures

- Benchmark VM: Linux `6.18.65 x86_64` KVM (`INTEL(R) XEON(R) PLATINUM 8581C @ 2.10GHz`, `4` vCPUs, `16 GiB` RAM, Rust `1.100.0`). Redis `7.0.15`, Valkey `7.2.14` (`1T`/`4T`), and Memcached `1.6.24` installed for head-to-head runs; `perf` PMU unavailable (`cycles_per_op: null`).
- All raw JSON bundles emit `authoritative_performance_result: false`; authoritative public claims require dedicated pinned bare-metal Linux hardware per [`docs/benchmarking.md`](../../docs/benchmarking.md).
- `cluster-actor` WAL `100% GET` used `--actor_no_fsync` (`wal_no_fsync`) on 50K keys / 1,024 shards (`TOKIO_WORKER_THREADS=1`, `ulimit -n 4096`); `cluster-raft` `80/20` ran `openraft_wal_fsync` on shards `0-15`.
- Passing `.axl` evaluations, integration tests, bounded Axiom models (`24/24`), and Z3 suites (`72/72`) verify declared contracts over observed traces and bounded domains; they do not establish universal formal proof of arbitrary executions or unbounded hardware faults.
