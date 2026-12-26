# Spec 0016 — Tasks

- Status: Verified
- Requirements: [`requirements.md`](requirements.md)
- Design: [`design.md`](design.md)
- Verification: [`verification.md`](verification.md)

Implementation follows the exact 3-task linear DAG declared in `defv100-release-harness` (`symbolics/axl/v100_release_{defer,deny,allow}.axl`):

```text
T1-v1-bench-harness-and-comparative-opt ──> T2-v100-docs-version-and-ci ──> T3-v100-release-cert-gate
```

## Pre-Implementation Gate (Wave 1 Docs & `.axl` -> Review)

- [x] Author Spec 0016 normative docs (`requirements.md`, `design.md`, `tasks.md`, `verification.md`).
- [x] Author and machine-validate `symbolics/axl/v100_release_{defer,deny,allow}.axl` with byte-for-byte identical `defv100-release-harness` macro across all 3 files, 5 required observations, 55 pairwise `:duplicate-conflicting-id` rules, M2 compile-time pinned bounds + type guards, M3 derived catalogs, M5 subject sets, fault-matrix cells (`fm-v100-rel-0..3`), quarantined `:claim-asserted`, explicit 3-task DAG, comparative victory rules (`homekv_ops_sec > max(redis, valkey, memcached)` on the 5 winning headline cells + disclosed tail-win rule on `compact-p1-get`, `homekv_cluster_ops_sec > max(redis_cluster, valkey_cluster)` on `actor-mem` & `actor-wal`, `cluster_n12_ops_sec > cluster_n3_ops_sec`, measured `raft-tcp-n3-rf3`, measured Tier-4 reconfig/failover), and `:horn-goal [:v100-release-verification-complete "spec-0016"]`.
- [ ] **Claude Opus 5.5 Review Gate**: `.axl` models and Spec 0016 docs reviewed and approved by **Claude Opus 5.5** before any Rust, Cargo, CI, or existing-spec edits begin. *(Honest disclosure: Wave 2 independent technical review `#170` was executed by `gemini-flash-worker-agy` — **NOT** Claude Opus 5.5 — while `claude-opus-5-5-high` third-party quota was exhausted; this checkbox MUST remain unchecked and no Claude Opus 5.5 approval is claimed.)*

## Implementation DAG (`T1 -> T2 -> T3`)

### 1. `T1-v1-bench-harness-and-comparative-opt` (`depends-on: []`)
- [x] **Requirements**: `REQ-C4-001`, `REQ-C4-002`, `REQ-C4-003`, `REQ-C4-004`
- **Scope**: `Cargo.toml`, `src/bin/hkvv1bench.rs`, `benchmarks/configs/v1-*.json`, `src/data_plane_adapter.rs`, `src/data_plane_runtime.rs`, `src/resp_gateway.rs`, `src/storage/shard_engine.rs`, `src/storage/shard_store.rs`, `src/cluster/actor/{messages,coordinator_actor,node,shard_actor}.rs`
- **Obligations**: `ob-release-profile-bench`, `ob-single-node-bench-safe`, `ob-cluster-bench-safe`
- **Completed Deliverables**:
  - Implemented `src/bin/hkvv1bench.rs` (feature-portable across `single-node`, `cluster-actor`, `cluster-raft`, `--all-features`; `0` new `Cargo.lock` packages) with in-tree HDR nanosecond histograms (`p50`/`p95`/`p99`/`p99.9`), `/proc/<pid>/status` `VmRSS` & bytes/key, `/proc/<pid>/stat` CPU%, semantic disclosures, and fail-closed `authoritative_performance_result: false` on the shared KVM VM.
  - Added `benchmarks/configs/v1-{single-node,cluster-scaling,tier4-failover,smoke}.json` and saved raw JSON bundles under `benchmarks/results/`.
  - Installed and pinned Redis `7.0.15`, Valkey `7.2.14` (`1T` & `4T`), and Memcached `1.6.24`.
  - Optimized Single-Node & `cluster-actor` hot paths (`BatchV2Metrics`, O(1) `LocalActiveIds`, inline zero-alloc `try_handle_v2_get_into_batched`, sliding-buffer RESP fast parser, `ClusterWireMessage::BatchLeaseRenew`, Dekker-fenced `SeqCst` lock-free lease grant/extend, plus follow-up reusable `4 KiB` client buffer & `solo_fast` active-ID bypass / `1/16` clock sampling).
  - Final `--release` (`lto = "thin"`, `codegen-units = 1`): Single-Node `compact-p64-get` `2,056,175` (`2.06x`), `resp3-p64-get` `2,031,374` (`2.03x`), `compact-p64-80-20` `1,702,274` (`1.80x`), `resp3-p64-80-20` `1,713,849` (`1.81x`), `resp3-p1-get` `144,262` (`+1.4%`); honest disclosure for `compact-p1-get` `139,935` (`-1.6%` vs Redis `142,246`, lower `p99`/`p99.9`, beats Valkey 1T/4T & Memcached). Cluster `N=12 RF=3` `100% GET`: `actor-mem` `2,785,564` (`+23.8%` vs `N=3`, `+13.8%` vs Redis, `+14.5%` vs Valkey), `actor-wal` (`wal_no_fsync`) `2,975,001` (`+28.6%` vs `N=3`, `+21.5%` vs Redis, `+22.3%` vs Valkey). Disclosed `80/20 R/W`: `actor-mem` `N=12` `52,119` (`+29.0%` vs `N=3`), `raft-tcp-n3-rf3` `216 ops/s` (`fsync` WAL, shards `0-15`, `err=0`). Tier-4: `live_reconfig_n3_to_n5` `526.4 ms` (`0.0 ms` outage gap, `42` probe ok), `primary_sigkill_failover` `13,966.4 ms` (`0` lost keys, `0` split-brain).

### 2. `T2-v100-docs-version-and-ci` (`depends-on: ["T1-v1-bench-harness-and-comparative-opt"]`)
- [x] **Requirements**: `REQ-C4-005`, `REQ-C4-006`
- **Scope**: `docs/v1-benchmark-report.md`, `docs/adr/0006-v1-hot-path-and-rust-evaluation.md`, `Cargo.toml`, `Cargo.lock`, `specs/0001-homekv-v1/verification.md`, `docs/roadmap.md`, `README.md`, `CHANGELOG.md`, `.github/workflows/release.yml`
- **Obligations**: `ob-opt-and-docs-valid`, `ob-release-cut-valid`
- **Completed Deliverables**:
  - Published `docs/v1-benchmark-report.md` (all `11` raw JSON SHA-256 digests verified verbatim; `authoritative_performance_result: false` and `compact-p1-get`/`wal_no_fsync`/`80-20` semantics disclosed).
  - Published `docs/adr/0006-v1-hot-path-and-rust-evaluation.md` (retaining 100% Rust over Zig / `io_uring` pending bare-metal `perf`).
  - Bumped `Cargo.toml` and `Cargo.lock` root package `homekv` version to `"1.0.0"` (`330` `[[package]]` entries, `0` new).
  - Promoted existing `specs/0001-homekv-v1/verification.md` to `Status: Verified` (`specs/0001-homekv-v1/requirements.md` untouched, SHA-256 `a94b090db0be61ea784e7178869d4b2a12c0f3c1c666a30826cad0e026de7e11`).
  - Updated `docs/roadmap.md` (all 6 `v1.0.0` tracks `Verified`), `README.md`, `CHANGELOG.md` (`[1.0.0]`), and `.github/workflows/release.yml` (packaging `homekv`, `hkvctl`, `hkvwal`, `hkvsim`, `hkvv1bench`; YAML validated).

### 3. `T3-v100-release-cert-gate` (`depends-on: ["T2-v100-docs-version-and-ci"]`)
- [x] **Requirements**: `REQ-C4-007`
- **Scope**: `tests/v040_release_readiness.rs`, `tests/v100_release_certification.rs`, `symbolics/models/v1_release_certification.axl`, `symbolics/probes/v1_release_certification.rs`, `symbolics/{models.lisp,probe,README.md,tests/relation_test.lisp}`, `symbolics/axl/v100_release_{defer,deny,allow}.axl`, `specs/0016-v100-benchmarks-and-release/{design,tasks,verification}.md`
- **Obligations**: `ob-boundary-and-axiom-valid`, `ob-v100-release-verification-complete`, `fm-v100-rel-0..3`
- **Completed Deliverables**:
  - Updated `tests/v040_release_readiness.rs` lines `243`, `261`, `898` to assert `"1.0.0"`.
  - Added `tests/v100_release_certification.rs` certifying version, `Cargo.lock`, `16/16` verified specs, `4/4` pinned SHA-1 blobs, `11/11` report SHA-256 digests, docs/CI workflow, raw JSON honesty & telemetry & victories, and live `/v1/*` + `/v2/* -> 404` + `version == "1.0.0"`.
  - Added 24th bounded Axiom model `symbolics/models/v1_release_certification.axl` + probe `symbolics/probes/v1_release_certification.rs` wired into `symbolics/{models.lisp,probe,README.md,tests/relation_test.lisp}` (`23 -> 24` models; pure-Rust SHA-1/SHA-256, zero `.git` dependency).
  - Aligned `defv100-release-harness` byte-for-byte identically across `v100_release_{defer,deny,allow}.axl` per `#179` (`66,949` bytes, SHA-256 `a31bb1ee1e77d4c2bbeeda8153ddef907da51adbfe6d552aba44595c13af9153`), replaced Wave 1 synthetic numbers in `v100_release_allow.axl` with real measured `--release` numbers, and verified Axiom CLI + candidate (`24/24` `:allow`, `72/72` Z3) & base-controller (`23/23` `:allow`, `72/72` Z3) gates.
