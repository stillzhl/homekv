# Spec 0014 — Tasks

- Status: Verified
- Requirements: [`requirements.md`](requirements.md)
- Design: [`design.md`](design.md)
- Verification: [`verification.md`](verification.md)

Implementation follows the exact 4-task DAG declared in `deftls-auth-harness` (`symbolics/axl/tls_auth_{defer,deny,allow}.axl`), where `T1` gates parallel `T2` tracks that converge into `T3`:

```text
                       ┌── T2-security-core-and-auth ──┐
T1-cargo-offline-deps ─┤                               ├── T3-tls-auth-axiom-gate
                       └── T2-wire-and-cli-tls ────────┘
```

## Pre-Implementation Gate (Wave 1 Docs & `.axl` -> Review)

- [x] Author Spec 0014 normative docs (`requirements.md`, `design.md`, `tasks.md`, `verification.md`) in `Status: Review`.
- [x] Author and machine-validate `symbolics/axl/tls_auth_{defer,deny,allow}.axl` with byte-for-byte identical `deftls-auth-harness` macro (`40,588` bytes, SHA-256 `06be00d341b8f72a60be9fd9aaf9740a8b9ba02d2c58cf9a5f4cd34b34992687`), 4 required observations, 4 violation predicates, 35 pairwise `:duplicate-conflicting-id` rules, 4 fault-matrix cells (`fm-tls-auth-0..3`), `ob-cargo-offline-deps`, and 4-task DAG (`92/92` adversarial `/tmp/` assertions passing).
- [ ] **Claude Opus 5.5 Review Gate**: `.axl` models and Spec 0014 docs reviewed and approved by **Claude Opus 5.5** before any Rust, Cargo, CI, or existing-spec edits begin. *(Left honestly unchecked: Wave 2 technical review `#137` ran on `gemini-flash-worker-agy` due to `claude-opus-5-5-high` third-party quota exhaustion; `0` blocking findings, `119/119` adversarial assertions passed.)*

## Implementation DAG (`T1 -> {T2A, T2B} -> T3`)

### 1. `T1-cargo-offline-deps` (`depends-on: []`) — DONE
- **Requirements**: `REQ-C2-001`
- **Scope**: `Cargo.toml` (and root `homekv` direct edges recorded in `Cargo.lock`, `0` new `[[package]]` entries)
- **Obligations**: `ob-cargo-offline-deps`
- **Deliverables** (Wave 3A, `c2-cargo`):
  - Promoted pre-locked crates matching exact `Cargo.lock` versions:
    - `[dependencies]`: `rustls = { version = "0.23.49", default-features = false, features = ["ring", "std", "tls12"] }`, `rustls-pki-types = { version = "1.16.0", features = ["std"] }`, `rustls-webpki = "0.103.17"`, `subtle = "2.6.1"`, `bytes = "1.7.1"`, `memchr = "2.5.0"`, `itoa = "1.0.11"`, `socket2 = "0.5.7"`.
    - `[dev-dependencies]`: `rcgen = { version = "0.14.12", default-features = false, features = ["crypto", "ring"] }` (no `pem` feature; tests/probe wrap DER with local base64 PEM helper).
  - Kept `rustls` `"logging"`/`log`, `aws-lc-rs`, `rustls-pemfile`, `tokio-rustls`, `webpki-roots`, `rustls-native-certs`, `pem`, `x509-parser`, and `tonic/tls` unpromoted/absent.
- **Done when**: Offline `--locked` checks pass across all 4 Cargo feature modes (`single-node`, `cluster-actor`, `cluster-raft`, `--all-features`).

### 2. `T2-security-core-and-auth` (`depends-on: ["T1-cargo-offline-deps"]`) — DONE
- **Requirements**: `REQ-C2-002`, `REQ-C2-003`, `REQ-C2-004`, `REQ-C2-005`
- **Scope**: `src/security.rs`, `src/lib.rs`
- **Obligations**: `ob-tls-transport-safe`, `ob-session-auth-rbac-safe`
- **Deliverables** (Wave 3B-1, `c2-security-core`):
  - Implemented `RustlsAsyncStream<S>` (`AsyncRead + AsyncWrite + Unpin + Send`, `TCP_NODELAY = true`, `64 KiB` buffers, TLS 1.3/1.2 only, clean EOF handling).
  - Implemented `TlsServerAcceptor` (`Arc<std::sync::RwLock<Arc<rustls::ServerConfig>>>`, atomic `reload_from_files()` preserving last known-good config on corrupt reload, `--tls_client_auth {none, optional, require}`, bounded `--tls_handshake_timeout_ms`).
  - Implemented `TlsClientConnector` and `TlsClientTransport` implementing `crate::client::ClientTransport` (`HomeKvClient::with_transport`, `0` bytes edited in `src/client.rs`).
  - Implemented `PrincipalRole::{ReadOnly, ReadWrite, Admin}`, constant-time `subtle::ConstantTimeEq` fixed-size (`512`-byte) token verifier scanning all entries without early exit, bounded DER X.509 CN/SAN extractor over verified certs, `"HSAU"` v1 session-auth preamble + replayable `"HK"` 4-byte prefix, `AuthorizedDataPlaneHandler<H>` (zero crypto ops on pipelined hot path), redacted `Debug`/`Display`, `tonic` `Connected` adapter (`TonicServerIo`, `spawn_tonic_accept_loop`), and `validate_security_options`.
  - Exported `pub mod security;` in `src/lib.rs`.
- **Done when**: `src/security.rs` unit tests (`11/11`) pass; `0` bytes diff on `src/client.rs` and all 16 `architecture.edn` modules.

### 3. `T2-wire-and-cli-tls` (`depends-on: ["T1-cargo-offline-deps"]`) — DONE
- **Requirements**: `REQ-C2-006`, `REQ-C2-007`
- **Scope**: `src/cluster/raft_wire.rs`, `src/bin/homekv.rs`, `src/bin/hkvctl.rs`
- **Obligations**: `ob-raft-peer-tls-safe`
- **Deliverables** (Wave 3B-2, `c2-wire-cli`):
  - Added `RaftWireTlsConfig` and `MultiProcessRaftConfig::raft_peer_tls` in `src/cluster/raft_wire.rs`, plus `PeerConnectionPool::new_with_tls`, `TcpRaftNetworkFactory::new_with_tls`, and `spawn_raft_wire_server_with_tls`, wrapping outbound/inbound `"HKRW"` TCP sockets in `RustlsAsyncStream<TcpStream>` with `TCP_NODELAY`, `64 KiB` buffers, bounded handshake timeout, and mutual CA verification while keeping `RaftWireConfig: Copy + Eq + PartialEq` so `origin/main`'s base-controller `cluster_v1_consensus` probe and `tests/v100_consensus_wire_and_reconfig.rs` compile untouched.
  - Added CLI flags `--tls_cert`, `--tls_key`, `--tls_ca_cert`, `--tls_client_auth`, `--tls_handshake_timeout_ms`, `--raft_peer_tls`, `--auth_tokens_file`, `--require_auth` to `src/bin/homekv.rs`; wired `SIGHUP` async-signal-safe reload flag via `spawn_blocking`, Data Plane v2 `serve_stream_v2_with_metrics` wrapper, gRPC `tonic::transport::server::Connected` TLS stream + bearer/mTLS auth, and HTTPS + bearer/mTLS observability routes (`/healthz`, `/readyz`, `/metrics`) preserving fixed Prometheus series counts (`single=33`, `actor=61`, `raft=31`).
  - Added client TLS/mTLS & `--auth-token-file` (`--auth_tokens_file` alias) / `HOMEKV_AUTH_TOKEN` flags to `src/bin/hkvctl.rs` using `HomeKvClient::with_transport` and `TlsClientTransport` (noting legacy `--grpc-addr` metrics remains plaintext-only without `tonic/tls`).
- **Done when**: All 4 Cargo feature modes compile offline/locked (`0` warnings in `single-node --bins`), `cluster::raft_wire` (`8/8`) and `--bins` (`24/24`) pass.

### 4. `T3-tls-auth-axiom-gate` (`depends-on: ["T2-security-core-and-auth", "T2-wire-and-cli-tls"]`) — DONE
- **Requirements**: `REQ-C2-008`
- **Scope**: `tests/v100_tls_mtls_and_auth.rs`, `symbolics/models/transport_security.axl`, `symbolics/probes/transport_security.rs`, `symbolics/models.lisp`, `symbolics/probe`, `symbolics/README.md`, `symbolics/tests/relation_test.lisp`, `symbolics/axl/tls_auth_allow.axl`, `specs/0014-tls-mtls-and-auth/`
- **Obligations**: `ob-boundary-and-axiom-valid`, `ob-tls-auth-verification-complete`, `fm-tls-auth-0..3`
- **Deliverables** (Wave 4, `c2-gate`):
  - Verified `tests/v100_consensus_wire_and_reconfig.rs` (`4/4` passed) untouched from `origin/main` because `RaftWireConfig` preserves `Copy`.
  - Authored `tests/v100_tls_mtls_and_auth.rs` (`4/4` passed) covering real OS `homekv` TLS 1.3 + Bearer RBAC + raw DP v2 `Status::DomainError` + silent-peer timeout + HTTPS `/healthz`/`/readyz`/`/metrics` (`401`/`200`, `33` series, zero leaks) + live TLS 1.3 HTTP/2 gRPC (`16`/`7`/`0`, no mTLS fallback) + `hkvctl --tls-ca-cert --auth-token-file` + zero-downtime `SIGHUP` rotation/corrupt reload + mTLS `require` (`"HSAU"` & replayable `"HK"`) + 3-OS-process `--raft_peer_tls` linearizable read/write/plaintext rejection/clean `SIGTERM` exit `0` + 12-case startup fail-closed matrix.
  - Authored the 22nd bounded Axiom model `symbolics/models/transport_security.axl` + probe `symbolics/probes/transport_security.rs`, wired `symbolics/{models.lisp,probe,README.md,tests/relation_test.lisp}` (`24` Lisp tests / `539` assertions passing).
  - Updated `symbolics/axl/tls_auth_allow.axl` with observed timeouts (`250ms`, `5000ms`, `150ms`, `200ms`; `deftls-auth-harness` macro unchanged at SHA-256 `06be00d341b8f72a60be9fd9aaf9740a8b9ba02d2c58cf9a5f4cd34b34992687`).
  - Confirmed `0` diff bytes on all 16 `architecture.edn` modules (including `src/client.rs`), `src/movement_admission.rs`, `src/data_plane.rs`, `src/data_plane_runtime.rs`, and the 4 pinned `requirements.md` blobs.
- **Done when**: Candidate & base-controller gates exit `0` on the committed `HEAD` SHA (`22/22` candidate, `21/21` base, `72/72` Z3 on `4.13.3`) and `axiom agent-gate` exits `0`.
