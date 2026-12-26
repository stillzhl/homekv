# Spec 0014 — Verification Matrix

- Status: Verified
- Requirements: [`requirements.md`](requirements.md)
- Design: [`design.md`](design.md)
- Tasks: [`tasks.md`](tasks.md)

## 1. Wave 1 Pre-Implementation `.axl` Verification

- **Base commit (`origin/main`)**: `06f9e8157da84c86875f4ee679de262d6eec2962` (merged PR #146)
- **Branch**: `feat/spec-0014-tls-mtls-and-auth`
- **Axiom CLI**: `/home/antigravity/stillzhl/Axiom/.cache/cl-out/bin/axiom`
- **Shared macro**: `deftls-auth-harness` — byte-for-byte identical across `symbolics/axl/tls_auth_{defer,deny,allow}.axl`:
  - Byte length: `40,588` bytes
  - SHA-256: `06be00d341b8f72a60be9fd9aaf9740a8b9ba02d2c58cf9a5f4cd34b34992687`
- **Exhaustive pairwise `:duplicate-conflicting-id` rules**: `35` (`10` TLS transport + `9` session auth/RBAC + `10` Raft peer TLS + `6` boundary/Axiom)
- **Adversarial `/tmp/` mutation suite**: `92/92` passed (`0` failed; Wave 2 technical review `#137` additionally passed `119/119` adversarial assertions)
- **Wave 2 review model disclosure**: Technical review `#137` ran on `gemini-flash-worker-agy` (NOT Claude Opus 5.5) due to `claude-opus-5-5-high` third-party quota exhaustion. The `tasks.md:20` **Claude Opus 5.5 Review Gate** checkbox remains honestly unchecked.

| Command | Input | Exit Code | Verdict / Result |
| --- | --- | ---: | --- |
| `axiom validate` | `tls_auth_defer.axl` | `0` | `valid?: true` |
| `axiom validate` | `tls_auth_deny.axl` | `0` | `valid?: true` |
| `axiom validate` | `tls_auth_allow.axl` | `0` | `valid?: true` |
| `axiom evaluate` | `tls_auth_defer.axl` | `3` | `:defer`, `4` missing observations, `1` quarantined claim ignored (`decision/id=sha256:6b948d97b99af71ccdc8f5084b6e5351e1a76f591327685ebd54509483b4b034`) |
| `axiom next` | `tls_auth_defer.axl` | `0` | Eligible: `["T1-cargo-offline-deps"]`; Waiting: `["T2-security-core-and-auth" (on T1), "T2-wire-and-cli-tls" (on T1), "T3-tls-auth-axiom-gate" (on T2-security-core-and-auth, T2-wire-and-cli-tls)]` |
| `axiom evaluate` | `tls_auth_deny.axl` | `2` | `:deny`, `4` invariant counterexamples (`tls-transport-safe`, `session-auth-rbac-safe`, `raft-peer-tls-safe`, `boundary-and-axiom-valid`; `decision/id=sha256:b6cd2e73f1bd40a1f4b08f610b1bbcdbc720d7bc0b8a0e4e7be677dd68762527`) |
| `axiom query` | `[:tls-transport-violation :?r :?id]` | `0` | `satisfied`, `14` matches with proof trees |
| `axiom query` | `[:session-auth-violation :?r :?id]` | `0` | `satisfied`, `10` matches with proof trees |
| `axiom query` | `[:raft-tls-violation :?r :?id]` | `0` | `satisfied`, `14` matches with proof trees |
| `axiom query` | `[:boundary-axiom-violation :?r :?id]` | `0` | `satisfied`, `12` matches with proof trees |
| `axiom evaluate` | `tls_auth_allow.axl` | `0` | `:allow`, `1` quarantined claim ignored (updated with observed timeouts `250ms`, `5000ms`, `150ms`, `200ms`) |
| `axiom agent-gate` | `tls_auth_allow.axl` | `0` | `:allow` (`protocol: generic`) |

## 2. Implementation Verification Matrix (`PASS`)

| ID | Req | Domain / Obligation | Observed Evidence | Status |
| --- | --- | --- | --- | --- |
| `V-C2-01` | `REQ-C2-001` | `ob-cargo-offline-deps` | `Cargo.toml` promotes exact locked versions (`rustls = 0.23.49` `default-features = false, ["ring","std","tls12"]`, `rustls-pki-types = 1.16.0` `["std"]`, `rustls-webpki = 0.103.17`, `subtle = 2.6.1`, `bytes = 1.7.1`, `memchr = 2.5.0`, `itoa = 1.0.11`, `socket2 = 0.5.7`, dev `rcgen = 0.14.12` `default-features = false, ["crypto","ring"]`); `Cargo.lock` records only `9` direct edge lines under `homekv` (`0` new packages); 4-mode offline `--locked` checks pass | `PASS` |
| `V-C2-02` | `REQ-C2-002` | `:tls-transport-check` | `RustlsAsyncStream<S>` enforces TLS 1.3/1.2 only, rejects TLS 1.0/1.1/plaintext downgrade, `TCP_NODELAY = true`, `buffer_bytes == 65536`, clean `UnexpectedEof` on truncated stream (`security` `11/11` + `transport_security` probe) | `PASS` |
| `V-C2-03` | `REQ-C2-003` | `:tls-transport-check` | Missing/untrusted client cert rejected under `--tls_client_auth require`; silent TCP peer aborted at `--tls_handshake_timeout_ms` (`250ms` OS test, `150ms`/`200ms` probe); `SIGHUP` rotates `Arc<ServerConfig>` with zero dropped existing conns; corrupt reload preserves last-good `v1` cert (`v100_tls_mtls_and_auth` `4/4`) | `PASS` |
| `V-C2-04` | `REQ-C2-004` | `:tls-transport-check`, `:session-auth-rbac-check` | `TlsClientTransport` implements `crate::client::ClientTransport` via `HomeKvClient::with_transport`; `hkvctl --tls-ca-cert --auth-token-file` verified end-to-end; `src/client.rs` diff == `0` bytes | `PASS` |
| `V-C2-05` | `REQ-C2-005` | `:session-auth-rbac-check` | `subtle::ConstantTimeEq` padded check (`constant_time_eq == true`, zero early return) across all `token:` entries + bounded DER CN/SAN extraction for `ReadOnly`/`ReadWrite`/`Admin`; `"HSAU"` preamble + replayable `"HK"` 4-byte prefix authenticate once (`hot_path_crypto_ops == 0`); all 53 `DataCommand` variants checked (`28` ReadOnly / `25` ReadWrite); raw DP v2 `Status::DomainError`, HTTPS `/healthz`/`/readyz`/`/metrics` (`401`/`200`, `33` series), and live TLS 1.3 HTTP/2 gRPC (`16`/`7`/`0`, no mTLS fallback) verified; `secret_leaks == 0` | `PASS` |
| `V-C2-06` | `REQ-C2-006` | `:session-auth-rbac-check` | 12-case `startup_flags_fail_closed_matrix` rejects partial cert/key, `require`/`optional` without CA, timeout `0`/`60001`, `--raft_peer_tls` without CA/cert/key, `--require_auth` without file/entries, `mtls:`-only with `client_auth == none`, and malformed auth file without leaking raw secrets | `PASS` |
| `V-C2-07` | `REQ-C2-007` | `:raft-peer-tls-check` | `cluster::raft_wire` (`8/8`), `v100_consensus_wire_and_reconfig` (`4/4`), `transport_security` probe (`AppendEntries`, `Vote`, `InstallSnapshot`, `Optional` rejected, plaintext/missing/untrusted rejected), and 3-OS-process `homekv --cluster_mode raft --raft_peer_tls` (authenticated HTTPS `/readyz == 200`, plaintext `"HKRW"` rejected, linearizable shard `0`/`1` read/write over TLS, clean `SIGTERM` exit `0`) | `PASS` |
| `V-C2-08` | `REQ-C2-008` | `:boundary-and-axiom-check` | `tests/v100_tls_mtls_and_auth.rs` (`4/4`), `symbolics/models/transport_security.axl` + `symbolics/probes/transport_security.rs` (22nd model), `symbolics/run test` (`24` tests, `539` assertions, `0` failures), `ActorClusterMetricsSnapshot::SERIES_COUNT == 24`, `DataPlaneV2MetricsSnapshot::SERIES_COUNT == 24`, `VoprBugMutation::ALL.len() == 6`, `0` diff bytes on all 16 `architecture.edn` modules (including `src/client.rs`), `src/movement_admission.rs`, `src/data_plane.rs`, `src/data_plane_runtime.rs`, and 4 pinned `requirements.md` blobs; candidate (`22/22` `:allow`, `72/72` Z3) and base-controller (`21/21` `:allow`, `72/72` Z3) CI gates run on committed `HEAD` SHA | `PASS` |

## 3. Exact `Cargo.lock` Versions Verified on Base `06f9e8157da84c86875f4ee679de262d6eec2962`

- `rustls = 0.23.49` (deps: `once_cell`, `ring`, `rustls-pki-types`, `rustls-webpki`, `subtle`, `zeroize` — `log` absent)
- `rustls-pki-types = 1.16.0` (deps: `web-time`, `zeroize`)
- `rustls-webpki = 0.103.17` (deps: `ring`, `rustls-pki-types`, `untrusted`)
- `subtle = 2.6.1`
- `bytes = 1.7.1`
- `memchr = 2.5.0`
- `itoa = 1.0.11`
- `socket2 = 0.5.7`
- `rcgen = 0.14.12` (dev-dependency; `default-features = false, features = ["crypto", "ring"]`)
- Transitive references (not promoted): `ring = 0.17.14`, `zeroize = 1.9.2`, `x509-parser = 0.18.1`, `once_cell = 1.19.0`
- Verified absent: `aws-lc-rs`, `rustls-pemfile`, `tokio-rustls`, `webpki-roots`, `rustls-native-certs`, `pem`, `tonic` TLS features

## 4. Honest Guarantee Scope

- The `.axl` contracts and 22 bounded Axiom models check declared obligations across observed finite executions; they do **not** constitute universal formal proofs of TLS, OS signal handling, or hardware timing behavior.
- Wave 2 technical review `#137` ran on `gemini-flash-worker-agy` (not Claude Opus 5.5) because `claude-opus-5-5-high` third-party quota was exhausted; `tasks.md:20` stays honestly unchecked until reviewed by Claude Opus 5.5 or explicitly waived.
- Constant-time token verification prevents secret-dependent branching within the application matcher via `subtle::ConstantTimeEq` on fixed-width buffers, but does not constitute a full microarchitectural or side-channel proof of the underlying OS, allocator, or TLS library.
- Legacy gRPC metrics fallback (`hkvctl --grpc-addr`) remains plaintext-only because `tonic` TLS features are not enabled in the offline lockfile.
- Mutual-TLS Raft node certificates used with `--raft_peer_tls` must carry both `ServerAuth` and `ClientAuth` extended key usages because the same leaf certificate serves inbound peer accepts and outbound peer dials.
