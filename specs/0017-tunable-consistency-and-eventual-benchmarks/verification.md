# Spec 0017 — Verification

- Status: Verified
- Requirements: [`requirements.md`](requirements.md)
- Design: [`design.md`](design.md)
- Tasks: [`tasks.md`](tasks.md)

## Review-Gate Status

- Wave 2 `.axl` technical review (`#188`) returned `VERDICT: APPROVED` (`0` blocking findings, `203/203` adversarial checks) on **`gemini-flash-worker-agy`** after `claude-opus-5-5-high` returned `generic::resource_exhausted`.
- Per the honest model-identity policy, the **Claude Opus 5.5 Review Gate** checkbox in [`tasks.md`](tasks.md) remains **unchecked**.

## Requirement-to-Verification Matrix

| Requirement | Verification Mechanism | Evidence | Status |
| --- | --- | --- | --- |
| `REQ-C5-001` | `homekv` unit test (`consistency_cli_resolution_and_fail_closed_validation`), `tests/v100_tunable_consistency.rs` (`homekv_default_and_explicit_strong_consistency_admin_and_hkvctl`, `homekv_cli_fail_closed_consistency_rejections`, `homekv_eventual_binary_cluster_admin_status_and_hkvctl`), `:cli-and-admin-valid` | `AdminStatusResponse.consistency` tag `10`, `/v1/admin/status` + gRPC + `hkvctl admin status` verified on both `strong` and `eventual`; all 7 fail-closed CLI rejections exit non-zero before binding ports | PASS |
| `REQ-C5-002` | `cluster::actor` lib tests (`18/18`), `actor_cluster` (`15/15`), `tests/v100_tunable_consistency.rs` (`actor_eventual_rf3_convergence_lww_and_node_failure_survival`, `actor_mutual_tls_never_activates_fast_repl_hub`), `:repl-and-fastpath-valid` | `EventualMemoryShard` `#[repr(align(64))]` + `std::sync::RwLock` (`0` `parking_lot`), `AsyncReplicationBatcher` (`256` / `2 ms` + `shutdown` flush), `FastReplHub` gated strictly on `InsecureDev` (`fast_repl_addr().is_none()` under `MutualTls`), `local_lease_reads_total == 0`, LWW tie-break & `RF=3` node-failure survival verified | PASS |
| `REQ-C5-003` | Full `--release` (`lto = "thin"`, `codegen-units = 1`) `hkvv1bench` sweeps (`v1-cluster-eventual-{8020,set,get}.json`), `docs/v1-benchmark-report.md` Section 5B, `docs/adr/0006-v1-hot-path-and-rust-evaluation.md`, `README.md`, `CHANGELOG.md`, `docs/consistency.md`, `:eventual-bench-safe`, `:tc-docs-valid` | `14/14` JSON SHA-256 digests verified (`04ee498f...`, `ae2c09dd...`, `ecc86404...` new), all `authoritative_performance_result: false`, `60/60` eventual cells (`20 × 3`) `errors=0`, `split_brain=0`, `leases=0`, `syncs>0`, `128/128` convergence; `N=12` beats Redis & Valkey on `80/20` (`+17.7%..+47.2%` / `+22.4%..+53.0%`), `100% GET` (`+39.2%..+48.7%` / `+55.8%..+66.4%`), and `100% SET` `RF=2` parity (`+15.9%..+18.6%` / `+20.7%..+23.5%`) | PASS |
| `REQ-C5-004` | `tests/v100_tunable_consistency.rs` (`5/5`), 25th bounded Axiom model `symbolics/{models/tunable_consistency.axl,probes/tunable_consistency.rs}`, `symbolics/run test` (`27` tests, `583` assertions), candidate (`25/25` `:allow`, `72/72` Z3) & base-controller (`24/24` `:allow`, `72/72` Z3) `symbolics/run gate`, `:tc-boundary-valid` | Verified on committed `HEAD` SHA with `0` diff across `16` `architecture.edn` modules, `4` pinned `requirements.md` blobs, `11` pre-existing benchmark JSONs, `Cargo.toml` `1.0.0`, `Cargo.lock` `330` pkgs, `docs/roadmap.md` `6x` `— \`Verified\``, `specs/0001..0016` | PASS |

## Final Axiom `.axl` Meta-Harness Results (Exact Measured `--release` Values)

- File set: `symbolics/axl/tunable_consistency_{defer,deny,allow}.axl`
- Shared `deftunable-consistency-harness` macro: byte-for-byte identical across all 3 files (`68,362` bytes, SHA-256 `0e58ba85af866aabf3a12de71a6dcf11218422569bccbfd4bf18154e2cb9c8e6`)
- Tool: `/home/antigravity/stillzhl/Axiom/.cache/cl-out/bin/axiom` (`AXIOM_DIR=/home/antigravity/stillzhl/Axiom`)
  - `validate` (`defer`, `deny`, `allow`): exit `0` (`:valid? true`)
  - `evaluate defer`: exit `3` (`decision/id "sha256:6d3b05c8e31bf072d84f4a151620f6df4d689d58bef8dbc4dcb20ed4f8659d70"`)
  - `next defer`: exit `0` (`T1` eligible)
  - `evaluate deny`: exit `2` (`decision/id "sha256:73f7d78cdee69288e9ea9cd72cb3e3e2886f618545a50bf5a97b0f712fa6ddb1"`)
  - `query deny` (6 goals): all exit `0`
  - `evaluate allow`: exit `0` (`decision/id "sha256:7df615b45fefbdc8d4b46395eb473b669dfd1308cc400777f351ea8fb4911904"`)
  - `agent-gate allow` (`generic` & `claude-stop-hook`): exit `0` (`:verdict :allow`, `:decision "approve"`)
  - Honest 5/5 mutation checks on updated `allow.axl` (`c3-set-err-1`, `c2-set-lose-redis`, `strong-err-4`, `r2-set-no-scale`, `c3-mix-lose-valkey`): all exit `2` (`:deny`).

## Cargo Test & Check Summary (`CARGO_TARGET_DIR=/tmp/hkv-target-c5-impl`, `--offline --locked`)

- `v100_tunable_consistency` (`cluster-actor`): `5 passed; 0 failed` (`1.77s`)
- `v100_release_certification`: `3 passed; 0 failed` (`0.20s`)
- `v040_release_readiness`: `4 passed; 0 failed` (`1.87s`)
- `v100_gateways_wal_and_admin` (`cluster-actor`): `5 passed; 0 failed` (`1.12s`)
- `v100_tls_mtls_and_auth` (`--all-features`): `4 passed; 0 failed` (`0.93s`)
- `v100_consensus_wire_and_reconfig` (`cluster-actor`): `4 passed; 0 failed` (`3.37s`)
- `actor_cluster` (`cluster-actor`): `15 passed; 0 failed` (`3.12s`)
- `cluster::actor` lib (`cluster-actor`): `18 passed; 0 failed` (`1.38s`)
- `hkvctl` bin (`--all-features`): `7 passed; 0 failed` (`0.11s`)
- `homekv` bin (`--all-features`): `13 passed; 0 failed` (`0.07s`)
- `cargo check --no-default-features --features single-node --bins`: OK (`0.12s`)
- `cargo check --all-features --bins`: OK (`6.86s`, 1 pre-existing warning in `src/honey_bees/mod.rs:245`)

## Base-Controller Constraints Checklist (`origin/main` @ `5d8487de7359e5f931fb21b9877902939956d1be`)

- `0` diff bytes across `16` `symbolics/models/architecture.edn` modules (incl. `src/client.rs`, `src/data_model.rs`).
- `0` diff bytes across `4` pinned `requirements.md` blobs (`0001`, `0005`, `0006`, `0007`).
- `11` existing `benchmarks/results/*.json` untouched; `3` new `v1-cluster-eventual-*.json` set `"authoritative_performance_result": false`, non-empty `"host.non_authoritative_reasons"`, and exact SHA-256 hex digest in `docs/v1-benchmark-report.md`.
- `Cargo.toml` `version = "1.0.0"`, `Cargo.lock` `330` `[[package]]` entries (`0` `parking_lot`).
- `docs/roadmap.md` keeps exact `roadmap.matches("— \`Verified\`").count() == 6`.
- `specs/0001..0016/*/verification.md` stay `- Status: Verified`.
- `ActorClusterMetricsSnapshot::SERIES_COUNT == 24`, `DataPlaneV2MetricsSnapshot::SERIES_COUNT == 24`, HTTP `/metrics` series `single=33`, `actor=61`, `raft=31`, `VoprBugMutation::ALL.len() == 6`.

## Honest Guarantee Disclosures

- Measured benchmark results are from a shared 4-vCPU KVM VM (`authoritative_performance_result: false`) until reproduced on dedicated pinned bare-metal Linux hardware per [`docs/benchmarking.md`](../../docs/benchmarking.md).
- Honest measured anomalies disclosed in [`docs/v1-benchmark-report.md`](../../docs/v1-benchmark-report.md) Section 5B and `tunable_consistency_{defer,deny,allow}.axl`: `actor-strong-mem-n12-rf3` recorded `errors: 3` on `80/20 R/W` (all `60/60` eventual cells recorded `errors: 0`); `actor-eventual-mem-rf2` Compact `100% SET` recorded `-1.6%` `n12` vs `n3` (still `+15.9%` vs Redis / `+20.7%` vs Valkey); `actor-eventual-mem` `RF=3` `100% SET` replicates 2x as many remote writes as `RF=2` Redis/Valkey (`1.68M` vs `2.14M ops/s`); `actor-eventual-wal` used `wal_no_fsync`; `FastReplHub` plaintext loopback TCP is enabled strictly under `ActorQuicTlsMode::InsecureDev` + `EventualMemoryShard` (never `MutualTls`).
- Passing `.axl` evaluations, bounded Axiom models (`25/25`), Z3 suites (`72/72`), and integration tests verify declared contracts over observed traces and bounded domains; they do not establish universal formal proof of arbitrary executions or unbounded hardware faults.
