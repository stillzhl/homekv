# Spec 0015 — Verification

- Status: Verified
- Requirements: [`requirements.md`](requirements.md)
- Design: [`design.md`](design.md)
- Tasks: [`tasks.md`](tasks.md)

## Review-Gate Disclosure

Wave 2 technical review (`#155`) approved the Spec 0015 docs and `.axl` meta-harness models on **`gemini-flash-worker-agy`** (NOT Claude Opus 5.5). Accordingly, the Claude Opus 5.5 Review Gate checkbox in [`tasks.md`](tasks.md) line 20 remains **honestly unchecked**.

## Wave 1 Verification Results (AXL Meta-Harness)

Evaluated with `/home/antigravity/stillzhl/Axiom/.cache/cl-out/bin/axiom`:

| Stage | File | Verdict | Exit | Decision ID | Notes |
| --- | --- | --- | --- | --- | --- |
| Bootstrap | `symbolics/axl/gateway_admin_defer.axl` | `:defer` | `3` (`next`: `0`, `validate`: `0`) | `sha256:6ec370cbfda0ac04a2ff6e6573d64bc03dbe8a35730653d22e0be3ced219f8ed` | `5` missing `:required-observations`, `1` quarantined `:claim-asserted`; `next` marks `T1-engine-and-live-v2-perf` eligible while `T2`/`T3`/`T4` wait. |
| Adversarial | `symbolics/axl/gateway_admin_deny.axl` | `:deny` | `2` (`validate`: `0`) | `sha256:a485fedcc5cfb3ee77926f6dbaaa24ceb56c40ce4e85d82c31f79df4811df53c` | `axiom query` proof trees (`rc=0`, `truth=satisfied`): `:v1-api-dp-violation` (`14`), `:engine-perf-violation` (`11`), `:resp-gateway-violation` (`10`), `:actor-wal-violation` (`11`), `:boundary-axiom-violation` (`12`), `:any-gw-admin-violation` (`5`). |
| Target Contract | `symbolics/axl/gateway_admin_allow.axl` | `:allow` | `0` (`validate`: `0`, `agent-gate`: `0`, hook: `0`) | `sha256:c69d41974cd4f1684e9dfe86e8a5fb5c911c75f34fe9d61ed389980a1dbd3368` | `agent-gate --protocol claude-stop-hook` returns `:decision "approve"` with `1` quarantined `:claim-asserted`. |

### Adversarial `/tmp/` Mutation Suite (Wave 1 — `96/96` Passed in Review `#155`, Temp Files Deleted)
1. Missing domain items -> exit `2`: **`17/17`**
2. Pairwise `:duplicate-conflicting-id` across ALL `44` non-ID columns (`12 + 9 + 8 + 9 + 6`) -> exit `2`: **`44/44`**
3. Weakened macro config bounds & wrong types -> exit `4`: **`24/24`**
4. Disallowed enum/tag values on every domain -> exit `2`: **`5/5`**
5. Missing `:required-observations` (each omitted individually) -> exit `3`: **`5/5`**
6. Cross-mode R3 enum check -> exit `2`: **`1/1`**

### Macro Identity & Protected Boundaries
- `defgateway-admin-harness`: byte-for-byte identical across `symbolics/axl/gateway_admin_{defer,deny,allow}.axl` (`53,530` bytes, SHA-256 `eb389493e953a7f48704be9ee5e89b0146aecdbceb0ee40171f55e216459d459`).
- `git diff origin/main` on all 16 `symbolics/models/architecture.edn` modules (incl. `src/client.rs` & `src/data_model.rs`) and all 4 pinned `requirements.md` blobs (`0001`, `0005`, `0006`, `0007`): **`0` bytes**.
- `Cargo.lock` new `[[package]]` entries vs `origin/main`: **`0`**.
- `println!`/`eprintln!` in `src/bin/homekv.rs` and `src/resp_gateway.rs`: **`0`**.
- Constants preserved: `ActorClusterMetricsSnapshot::SERIES_COUNT == 24`, `DataPlaneV2MetricsSnapshot::SERIES_COUNT == 24`, `VoprBugMutation::ALL.len() == 6`.

## Wave 4 Observed Verification Results

| Check / Suite | Command / Scope | Result |
| --- | --- | --- |
| Integration suite (default features) | `--offline --locked --test v100_gateways_wal_and_admin --test v040_release_readiness --test v100_tls_mtls_and_auth --test v100_consensus_wire_and_reconfig -- --test-threads=1` | **`17/17` passed** (`v100_gateways_wal_and_admin` `5/5`, `v040_release_readiness` `4/4`, `v100_tls_mtls_and_auth` `4/4`, `v100_consensus_wire_and_reconfig` `4/4`). |
| `single-node` feature mode | `cargo check --bins` + `cargo test --bin hkvwal --test v100_gateways_wal_and_admin` | Passed (`hkvwal` `1/1`, `v100_gateways_wal_and_admin` `3/3`). |
| `cluster-actor` feature mode | `cargo check --bins` + `cargo test --bin hkvwal --test v100_gateways_wal_and_admin` | Passed (`hkvwal` `1/1`, `v100_gateways_wal_and_admin` `4/4`). |
| `cluster-raft` feature mode | `cargo check --bins` + `cargo test --bin hkvwal --test v100_gateways_wal_and_admin` | Passed (`hkvwal` `1/1`, `v100_gateways_wal_and_admin` `4/4`). |
| `--all-features` | `cargo check --offline --locked --all-features --bins` | Passed. |
| CI smoke runs (`.github/workflows/rust.yml:55-65`) | `hkvbench` storage, `hkvmem` storage, `hkvmem` server (temp JSONs cleaned) | Passed (`0` failures across all 3 smoke commands). |
| Axiom relation unit tests | `AXIOM_DIR=/home/antigravity/stillzhl/Axiom bash symbolics/run test` | **`25` tests, `557` assertions, `0` failures, `0` errors** (includes 23rd model `gateway_and_admin_ops`). |
| Cargo profiles | `Cargo.toml` | `[profile.release]` `lto = "thin"`, `codegen-units = 1`; `[profile.performance]` preserved; `[profile.fast-release]` added (`opt-level = 2`, `codegen-units = 256`, `lto = false`, `incremental = true`); `[[bin]] name = "hkvwal"` unrestricted. |
| Live fast-path wiring | `src/bin/homekv.rs`, `src/security.rs`, `src/resp_gateway.rs` | `serve_listener_v2_only_with_metrics` / `serve_stream_v2_only_with_metrics` wired; `AuthorizedDataPlaneHandler::try_handle_v2_fast` forwards after RBAC; RESP uses `try_execute_fast_at` and `try_handle_v2_fast`. |
| Candidate & base-controller gates | Executed on committed `HEAD` via `symbolics/run {prove,gate}` (`23/23` candidate, `22/22` base, `72/72` Z3) | Recorded on commit / PR handoff. |

## Honest Guarantee Statement

Passing `.axl` harness evaluations, integration tests, and bounded symbolic models verify declared contracts and invariants over observed traces and bounded domains; they do not establish universal formal proof of arbitrary executions or unbounded hardware faults.
