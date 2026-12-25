# Spec 0012 — Verification Matrix

- Status: Verified (2026-12-25; pre-implementation `.axl` review fallback: `gemini-flash-worker-agy` per `#102`/`#106` — Claude Opus 5.5 review checkbox in `tasks.md` remains unchecked)
- Requirements: [`requirements.md`](requirements.md)
- Design: [`design.md`](design.md)
- Tasks: [`tasks.md`](tasks.md)

## 1. Pre-Implementation `.axl` Meta-Harness Verification (Gate 0)

Before any Wave 3 Rust, Cargo, CI, or existing-spec edits begin, validate all three models under `symbolics/axl/` with Axiom pinned at `b02cdeed6ab976862dba1df75456d29762a40030`:

```sh
AXIOM_BIN=/home/antigravity/stillzhl/Axiom/.cache/cl-out/bin/axiom

# 1. Macro byte-for-byte identity across defer / deny / allow (SHA-256)
#    Computed over the (defmacro defv040-release-harness ...) block.

# 2. Structural & stratification validation (all exit 0)
$AXIOM_BIN validate --input symbolics/axl/v040_release_defer.axl --format json
$AXIOM_BIN validate --input symbolics/axl/v040_release_deny.axl --format json
$AXIOM_BIN validate --input symbolics/axl/v040_release_allow.axl --format json

# 3. Bootstrap :defer (exit 3) and task DAG ready work (["T1-packaging-and-gossip-hygiene"])
$AXIOM_BIN evaluate --input symbolics/axl/v040_release_defer.axl --format json
$AXIOM_BIN next --input symbolics/axl/v040_release_defer.axl --format json

# 4. Adversarial :deny (exit 2) + proof trees for ALL 4 violation predicates
$AXIOM_BIN evaluate --input symbolics/axl/v040_release_deny.axl --format json
$AXIOM_BIN query --input symbolics/axl/v040_release_deny.axl --goal '[:server-hardening-violation ?reason ?id]' --format json
$AXIOM_BIN query --input symbolics/axl/v040_release_deny.axl --goal '[:observability-violation ?reason ?id]' --format json
$AXIOM_BIN query --input symbolics/axl/v040_release_deny.axl --goal '[:hkvctl-violation ?reason ?id]' --format json
$AXIOM_BIN query --input symbolics/axl/v040_release_deny.axl --goal '[:release-artifact-violation ?reason ?id]' --format json

# 5. Compliant target :allow (exit 0) and stop gate approve
$AXIOM_BIN evaluate --input symbolics/axl/v040_release_allow.axl --format json
$AXIOM_BIN agent-gate --input symbolics/axl/v040_release_allow.axl --format json
$AXIOM_BIN agent-gate --input symbolics/axl/v040_release_allow.axl --protocol claude-stop-hook --format json
```

### Adversarial Cases Covered in `v040_release_deny.axl`

- `:server-hardening-violation`:
  - non-zero `stdout-payload-leaks` (hot-path `println!` leak);
  - non-zero `todo-count` (unimplemented `todo!()` in `src/`);
  - actor persistence XOR disabled / not enforced;
  - actor default read/write consistency weaker than `:linearizable`;
  - wrong actor default RF (`rf-remoted != 3` or `rf-local != 1`);
  - non-zero `SIGINT` / `SIGTERM` exit status or non-durable WAL across restart;
  - missing required mode and disallowed mode.
- `:observability-violation`:
  - `/healthz` != `200`, `/readyz` != `200` (ready) or != `503` (draining/uninitialized);
  - `/metrics` != `200`, wrong exposition format (not `:prometheus-0.0.4`);
  - zero/below-bound `series-count` or cardinality growth after churn (`series-after-churn != series-base`);
  - oversized header (`> 8192` bytes) not rejected with `431`;
  - timeout `> 5000ms` or concurrency cap `> 32`;
  - missing required mode and disallowed mode.
- `:hkvctl-violation`:
  - wrong default compact port (`!= 20003`), non-zero exit code, panic count `> 0`;
  - lossy non-UTF-8 binary output, truncated `a=b=c` value parsing, lost `IdempotencySession` in `repl`;
  - missing command family and disallowed command family.
- `:release-artifact-violation`:
  - artifact status != `:present-and-valid`;
  - `protected-diff-bytes > 0`;
  - version tag != `"0.4.0"`;
  - `:spec0009-verified` row count != `26`;
  - `:protected-modules-untouched` module count != `17`;
  - missing required artifact and disallowed artifact.

## 2. Requirement-to-Verification Matrix

| Requirement | Task DAG Node | Planned Verification Evidence |
| --- | --- | --- |
| `REQ-REL-001` | `T1-packaging-and-gossip-hygiene` | `Cargo.toml` `0.4.0` + metadata inspection, offline feature builds (`--no-default-features`, `--features cluster-actor`, `--features cluster-raft`, default), `rg -n 'todo!\|unimplemented!' src/` returning empty, `SocketAddr::serialized_len` unit tests, `ob-packaging-and-gossip-hygiene` |
| `REQ-REL-002` | `T2-server-hardening-and-metrics` | `homekv --log_level` checks, stdout capture proving zero request-payload leaks across gRPC `set`/`get`/`del`/`metrics`, `SIGINT`/`SIGTERM` clean exit `0` + WAL persistence across restart in `single`, `actor`, `raft`, Data Plane v2 connectivity on `single`/`actor`/`raft`, `ob-server-hardening-safe` |
| `REQ-REL-003` | `T2-server-hardening-and-metrics` | CLI startup tests confirming `--cluster_mode actor` defaults to `linearizable` read/write, RF `3` when `--actor_bind` set / `1` when un-remoted, and fails closed when neither or both `--actor_data_dir` and `--actor_ephemeral_memory` are passed, `ob-server-hardening-safe` |
| `REQ-REL-004` | `T2-server-hardening-and-metrics` | HTTP/1.1 tests verifying `/healthz` `200`, `/readyz` `200` ready / `503` uninit or draining, `/metrics` `200` Prometheus `0.0.4` with constant series count before/after churn (`single` = 33, `raft` = 31, `actor` = 61), `> 8192`-byte header returning `431`, `5s` timeout, and `Semaphore(32)` cap, `ob-observability-bounded` |
| `REQ-REL-005` | `T3-hkvctl-v2-and-repl` | `hkvctl` v2 integration tests covering `20003` default, `--endpoints`, `--hex` binary round-trip without UTF-8 panics, `--json`, `a=b=c` via `split_once('=')`, Strings/CAS/TTL, `incr`/`decr`, Hash/List/Set/ZSet, `topology`, `client-metrics`, HTTP health/metrics, `--grpc-addr` fallback, and piped `repl` preserving `IdempotencySession`, `ob-hkvctl-v2-safe` |
| `REQ-REL-006` | `T4-spec0009-docs-and-release-ci`, `T5-axiom-gate-and-release-tests` | Spec 0009 `verification.md` `Status: Verified` (26 `PASS` rows citing `docs/m9-verification-evidence.md` / PR #139 `99ba684`), `README.md`, `docs/roadmap.md`, `CONTRIBUTING.md`, `CHANGELOG.md`, `.github/workflows/release.yml` YAML validation, `tests/v040_release_readiness.rs`, 20th Axiom model `symbolics/models/release_readiness.axl` + `symbolics/probes/release_readiness.rs`, `symbolics/run gate HEAD` exit `0`, `ob-release-artifacts-valid`, `ob-v040-release-verification-complete`, `fm-v040-release-0..5` |

## 3. Immutable Guardrails Verification

```sh
git diff --stat origin/main -- \
  src/raft.rs src/raft_storage.rs src/raft_data_plane.rs src/placement.rs \
  src/routing.rs src/data_model.rs src/client.rs src/raft_network.rs \
  src/raft_transport.rs src/placement_raft.rs src/placement_node.rs \
  src/movement.rs src/movement_admission.rs src/rebalance.rs \
  src/group_registry.rs src/group_runtime.rs src/group_transport.rs \
  specs/0001-homekv-v1/requirements.md \
  specs/0005-three-node-openraft/requirements.md \
  specs/0006-multi-raft-placement/requirements.md \
  specs/0007-persistence-hardening/requirements.md
```

Must produce empty output (`0` bytes diff). Also confirm `ActorClusterMetricsSnapshot::SERIES_COUNT == 24` in `src/cluster/actor/messages.rs`.

## 4. Known Limitations & Residual Risk

- The optional HTTP/1.1 observability server does not terminate TLS or perform bearer-token authentication; operators should bind `--metrics_host 127.0.0.1` or restrict ingress to a trusted scrape network.
- Signal handling in `homekv` uses `libc::sigaction` + atomic polling on Unix targets to stay within the locked offline `Cargo.lock` dependency set; non-Unix targets fall back to a pending shutdown future.
- Passing `v040_release_readiness` tests and the 20th bounded Axiom model confirms declared release contracts over observed executions and does not constitute an unbounded formal proof of OS signal delivery or network hardware behavior.
