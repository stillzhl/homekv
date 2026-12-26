# Spec 0014 — Low-Overhead `rustls` TLS/mTLS & Session-Authenticated Token/ACL Security Requirements

- Status: Review
- Parent: [`specs/0001-homekv-v1/requirements.md`](../0001-homekv-v1/requirements.md), [`specs/0005-three-node-openraft/requirements.md`](../0005-three-node-openraft/requirements.md), [`specs/0006-multi-raft-placement/requirements.md`](../0006-multi-raft-placement/requirements.md), [`specs/0007-persistence-hardening/requirements.md`](../0007-persistence-hardening/requirements.md), [`specs/0009-compact-protocol-v2-rust-sdk/requirements.md`](../0009-compact-protocol-v2-rust-sdk/requirements.md), [`specs/0013-multiprocess-raft-and-actor-reconfig/requirements.md`](../0013-multiprocess-raft-and-actor-reconfig/requirements.md)
- Base commit: `06f9e8157da84c86875f4ee679de262d6eec2962` (`origin/main`, merged PR #146)
- Pre-implementation `.axl` contracts: `symbolics/axl/tls_auth_{defer,deny,allow}.axl`

## 1. Purpose

Following Spec 0013 (`cluster-raft` multi-process TCP wire transport `"HKRW"` v1 and `cluster-actor` joint-quorum reconfiguration), HomeKV's Compact Data Plane v2, gRPC (`HomeKvService`), HTTP observability (`/healthz`, `/readyz`, `/metrics`), and multi-process Raft peer RPC (`raft_wire`) transports run in plaintext without transport encryption, mutual certificate verification, or role-based access control.

This specification defines normative Checkpoint 2 (`REQ-C2-*`) requirements for low-overhead, pure-offline `rustls` TLS 1.3/1.2 + mTLS transport security, live `SIGHUP` certificate rotation, constant-time bearer-token and X.509 CN/SAN role authentication with a zero-crypto authenticated session hot path, fail-closed startup validation, zero secret leakage, Raft peer TLS wiring, and end-to-end verification — with **zero** edits to `src/client.rs`, the 16 `architecture.edn` modules, `src/movement_admission.rs`, or the 4 blob-hash-pinned `requirements.md` files.

## 2. Immutable Guardrails

Spec 0014 MUST produce **zero bytes of diff** against `origin/main` (`06f9e8157da84c86875f4ee679de262d6eec2962`) for:

1. **16 `architecture.edn` protected Rust modules** (with `src/client.rs` explicitly called out as unmodified — `client_rs_diff_bytes == 0`): `src/raft_data_plane.rs`, `src/raft_network.rs`, `src/raft_transport.rs`, `src/raft_storage.rs`, `src/raft.rs`, `src/placement.rs`, `src/placement_raft.rs`, `src/routing.rs`, `src/movement.rs`, `src/rebalance.rs`, `src/placement_node.rs`, `src/group_registry.rs`, `src/group_runtime.rs`, `src/group_transport.rs`, `src/data_model.rs`, and `src/client.rs` (plus `src/movement_admission.rs` remains untouched for Spec 0013 continuity).
2. **4 blob-hash-pinned `requirements.md` files** (and all existing `specs/0001..0013/*/requirements.md`):
   - `specs/0001-homekv-v1/requirements.md` (`22f8d4163e3e022e68b1dbb36c376d842e5f7ab8`)
   - `specs/0005-three-node-openraft/requirements.md` (`22839371d9f513a568609b70e82575c1a2a7211b`)
   - `specs/0006-multi-raft-placement/requirements.md` (`a96df8cd3a1859ed4a8143982dc3b8c3cdad2492`)
   - `specs/0007-persistence-hardening/requirements.md` (`89c83db0d74861bbd8ebbaf928b6c2a673297c56`)
3. **Unmodified wire/metrics constants**: `src/data_plane.rs` (no wire format breakage), `ActorClusterMetricsSnapshot::SERIES_COUNT == 24`, `SINGLE_METRICS_SERIES_COUNT == 33`, `ACTOR_METRICS_SERIES_COUNT == 61`, and `RAFT_METRICS_SERIES_COUNT == 31`.
4. **Offline/locked `Cargo.lock` dependency set**: No new external crates outside the existing `Cargo.lock`; `Cargo.toml` promotes only already-locked crates (Section 3, `REQ-C2-001`).

## 3. Requirements (`REQ-C2-*`)

- **REQ-C2-001 (Offline `Cargo.toml` Crate Promotions — Exact `Cargo.lock` Versions)** —
  - Wave 3A (`T1-cargo-offline-deps`) promotes only pre-locked crates already present in `Cargo.lock` with `--offline --locked` resolution preserved:
    - `[dependencies]`:
      - `rustls = { version = "0.23.49", default-features = false, features = ["ring", "std", "tls12"] }` (`"logging"`/`log` MUST stay disabled because `log` is absent from `rustls`'s dependency list in `Cargo.lock`)
      - `rustls-pki-types = "1.16.0"`
      - `rustls-webpki = "0.103.17"` (exact locked `0.103.17` version)
      - `subtle = "2.6.1"`
      - `bytes = "1.7.1"`
      - `memchr = "2.5.0"`
      - `itoa = "1.0.11"`
      - `socket2 = "0.5.7"`
    - `[dev-dependencies]`:
      - `rcgen = "0.14.12"`
  - `aws-lc-rs`, `rustls-pemfile`, `tokio-rustls`, `webpki-roots`, `rustls-native-certs`, `pem`, and `tonic/tls` are absent from `Cargo.lock` and MUST NOT be added.
  - `src/security.rs` uses `rustls-pki-types`'s built-in PEM parser (`PemObject`), `rustls`'s `ring` crypto provider (`ring = 0.17.14` transitive), and `tonic::transport::Server::builder().serve_with_incoming_shutdown(...)` without modifying `Cargo.lock`.

- **REQ-C2-002 (Low-Overhead `RustlsAsyncStream<S>` & Protocol Enforcement)** —
  - `src/security.rs` (exported unconditionally via `pub mod security;` in `src/lib.rs`) defines `RustlsAsyncStream<S>` implementing `tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send`.
  - Underlying TCP sockets MUST enable `TCP_NODELAY = true` on both accept and connect paths.
  - Ciphertext/plaintext staging buffers MUST be fixed at `65_536` bytes (`64 KiB`, `DEFAULT_TLS_IO_BUFFER_BYTES = 64 * 1024`).
  - Only **TLS 1.3** and **TLS 1.2** (`&[&rustls::version::TLS13, &rustls::version::TLS12]`) are permitted; TLS 1.0, TLS 1.1, SSLv3, and plaintext downgrades on a TLS-enabled listener MUST fail closed during handshake.
  - Unclean TCP EOF before TLS `close_notify` surfaces as an I/O error (`UnexpectedEof`) rather than silently succeeding on truncated frames.

- **REQ-C2-003 (`TlsServerAcceptor`, mTLS Modes, Handshake Timeout & Atomic `SIGHUP` Rotation)** —
  - `TlsServerAcceptor` stores `Arc<std::sync::RwLock<Arc<rustls::ServerConfig>>>` and clones the active `Arc<rustls::ServerConfig>` before awaiting any TLS handshake (never holding the lock across `.await`).
  - Supports `--tls_client_auth {none, optional, require}`:
    - `none`: server-only TLS.
    - `optional`: presents CA verification using `WebPkiClientVerifier::builder(...).allow_unauthenticated()`.
    - `require`: enforces valid peer client certificate chained to `--tls_ca_cert`; missing, expired, or untrusted certificates MUST fail closed before any application bytes or RPC handler runs.
  - Every inbound TLS handshake is bounded by `--tls_handshake_timeout_ms` (`1..=60_000`, default `5_000`). Silent TCP peers stalling before completing `ClientHello`/handshake MUST be aborted cleanly on timeout without leaking tasks or file descriptors.
  - Receiving `SIGHUP` (via async-signal-safe `AtomicBool` in `unix_signal`, mirrored for future admin reload hooks via `TlsServerAcceptor::reload_from_files`) atomically swaps the `Arc<ServerConfig>`:
    - Existing established connections continue uninterrupted on their previous `Arc<ServerConfig>`.
    - Newly accepted connections immediately present the rotated certificate/key pair.
    - Corrupt, unreadable, missing, or mismatched PEM files during reload MUST fail closed, preserve the last known-good `Arc<ServerConfig>`, and emit a secret-free warning log.

- **REQ-C2-004 (`TlsClientConnector` & `TlsClientTransport` Over Frozen `ClientTransport`)** —
  - `TlsClientConnector` wraps outbound `TcpStream`s (`TCP_NODELAY = true`, `64 KiB` buffers, bounded handshake timeout, TLS 1.3/1.2 only) into `RustlsAsyncStream<TcpStream>` with optional client cert/key for mTLS and custom `--tls_ca_cert` trust anchor.
  - `TlsClientTransport` implements `crate::client::ClientTransport` directly for `HomeKvClient::with_transport(config, Arc::new(transport))`, keeping `src/client.rs` at **0 bytes of diff**.
  - When bearer-token auth is configured on the client, `TlsClientTransport::connect` performs the bounded `"HSAU"` v1 session-auth preamble once per connection open before returning the stream to `HomeKvClient`'s connection pool.

- **REQ-C2-005 (Constant-Time Token & mTLS CN/SAN Role Auth, Session Hot Path & Zero Secret Leakage)** —
  - Defines `PrincipalRole::{ReadOnly, ReadWrite, Admin}` (ordered `ReadOnly < ReadWrite < Admin`).
  - Bearer token verification MUST use `subtle::ConstantTimeEq` over fixed-size zero-padded buffers (`MAX_AUTH_TOKEN_BYTES = 512`, length checked with `ConstantTimeEq` alongside byte content) iterating over **all** configured token entries without early return on match, preventing both content and length timing side channels.
  - mTLS identity role extraction runs only **after** `WebPkiClientVerifier` validates the peer certificate chain and extracts exact Subject `CN` (OID `2.5.4.3`), `dNSName` SAN (`0x82`), or `uniformResourceIdentifier` SAN (`0x86`) via a strictly length-bounded DER walker in `src/security.rs` (no `x509-parser` promotion needed).
  - **Per-connection session authentication (zero-crypto hot path)**:
    - Compact Data Plane v2 authenticates **once** at connection open/handshake (either via mTLS peer certificate role or via the `"HSAU"` v1 session-auth preamble) and attaches the immutable `PrincipalRole` to `AuthorizedDataPlaneHandler<H>`.
    - Subsequent pipelined commands on that connection incur **zero cryptographic operations** — only a constant-time-free enum authorization match (`ReadOnly` for reads & `TopologyQuery`, `ReadWrite` for mutations, `Admin` for admin ops) failing closed before storage/consensus dispatch.
  - **gRPC & HTTP `Authorization: Bearer <token>` enforcement**:
    - gRPC (`HomeKvService`) enforces bearer header or verified mTLS `SecurityConnectInfo.peer_role` (if a bearer header is present and invalid, fail closed with `Code::Unauthenticated` — never fall back to mTLS). `get` requires `ReadOnly`, `set`/`del` require `ReadWrite`, `metrics` requires `ReadOnly` (configurable/documented in `design.md`).
    - HTTP (`/healthz`, `/readyz`, `/metrics`) enforces `Authorization: Bearer <token>` (or verified mTLS peer role) when `--require_auth` is enabled, returning `401 Unauthorized` on missing/invalid credentials and `403 Forbidden` on insufficient role.
  - **Zero secret leakage**: `TokenEntry`, `AuthConfig`, `TlsConfig`, and error types MUST implement redacted `fmt::Debug` (never emitting raw tokens, private keys, or offending file lines). Logs, stdout, HTTP bodies, and gRPC status strings MUST record `secret_leaks == 0`. `hkvctl` reads bearer tokens only from `--auth-token-file` (alias `--auth_tokens_file`) or `HOMEKV_AUTH_TOKEN`, never from raw CLI argv.

- **REQ-C2-006 (Fail-Closed Startup Validation & CLI Flag Surface)** —
  - `src/bin/homekv.rs` exposes all 8 flags:
    - `--tls_cert <PATH>`, `--tls_key <PATH>`, `--tls_ca_cert <PATH>`
    - `--tls_client_auth {none, optional, require}` (default `none`)
    - `--tls_handshake_timeout_ms <u64>` (default `5000`, valid range `1..=60000`)
    - `--raft_peer_tls` (bool, default `false`)
    - `--auth_tokens_file <PATH>`
    - `--require_auth` (bool, default `false`)
  - `src/bin/hkvctl.rs` exposes client TLS/mTLS & auth flags (kebab-case canonical flags with snake_case clap aliases matching `homekv.rs`): `--tls-cert` (`--tls_cert`), `--tls-key` (`--tls_key`), `--tls-ca-cert` (`--tls_ca_cert`), `--tls-handshake-timeout-ms` (`--tls_handshake_timeout_ms`), `--auth-token-file` (`--auth_tokens_file`), and optional `--tls-server-name`.
  - Startup MUST fail closed (exit non-zero before binding serving traffic) on:
    1. Partial TLS pair (`--tls_cert` XOR `--tls_key`).
    2. `--tls_client_auth require` or `optional` without `--tls_ca_cert`.
    3. `--tls_handshake_timeout_ms == 0` or `> 60_000`.
    4. `--raft_peer_tls` without `--tls_cert`, `--tls_key`, and `--tls_ca_cert`.
    5. `--require_auth` without `--auth_tokens_file`, or with zero valid auth entries, or with `mtls:`-only entries while `--tls_client_auth == none`.
    6. Duplicate conflicting roles for the same token or mTLS principal, token length outside `16..=512` bytes, oversized `--auth_tokens_file` (`> 1 MiB`), or invalid/unreadable PEM files.
  - Default mode (no TLS flags, `--require_auth false`, no `--auth_tokens_file`, `--raft_peer_tls false`) preserves 100% backwards compatibility with existing plaintext tests and deployments.

- **REQ-C2-007 (Raft Peer TLS Wiring in `src/cluster/raft_wire.rs`)** —
  - `RaftWireConfig` accepts optional `tls: Option<RaftWireTlsConfig>` (carrying `acceptor`, `connector`, `handshake_timeout`, and optional `peer_server_names: BTreeMap<RaftNodeId, String>`).
  - When `--raft_peer_tls` is enabled, all three `"HKRW"` RPC kinds (`AppendEntries`, `Vote`, `InstallSnapshot`) traverse `RustlsAsyncStream<TcpStream>` with `TCP_NODELAY = true`, `64 KiB` buffers, bounded handshake timeout, and mutual CA verification (`--tls_client_auth require`).
  - Plaintext peers connecting to a `--raft_peer_tls` listener MUST fail closed at the TLS handshake before any `"HKRW"` header allocation or Raft RPC dispatch.
  - Existing `"HKRW"` v1 header checks (`MAGIC`, `VERSION`, `cluster_id`, `source_node_id`, `target_node_id`, `request_id`, pre-allocation frame caps) remain strictly enforced **inside** the encrypted stream.

- **REQ-C2-008 (Wave 4 Integration Tests & 22nd Bounded Axiom Model)** —
  - `tests/v100_tls_mtls_and_auth.rs` verifies TLS 1.3/1.2 enforcement, downgrade/plaintext rejection, mTLS missing/untrusted cert rejection, silent-peer handshake timeout, atomic `SIGHUP` certificate rotation + corrupt reload preservation, constant-time token & mTLS CN/SAN role enforcement (`ReadOnly`/`ReadWrite`/`Admin`), session-auth hot-path zero-crypto pipelining, gRPC/HTTP `Authorization: Bearer` enforcement, fail-closed CLI startup matrix, secret-leak scans, and 3-OS-process Raft peer TLS (`--raft_peer_tls`).
  - Adds the 22nd bounded Axiom model `symbolics/models/transport_security.axl` and probe `symbolics/probes/transport_security.rs`, wired into `symbolics/{models.lisp,probe,README.md}` and `symbolics/tests/relation_test.lisp`.
  - Final gates pass: `22/22` bounded models `:allow`, `72/72` Z3 formal obligations on Z3 `4.13.3`, `symbolics/axl/tls_auth_allow.axl` (`evaluate` + `agent-gate` exit `0`), and `0` diff bytes on all 16 `architecture.edn` modules (including `src/client.rs`), `src/movement_admission.rs`, and the 4 pinned `requirements.md` blobs.

## 4. Non-Goals

- Editing `src/client.rs`, `src/data_plane.rs`, any of the 16 `architecture.edn` modules, `src/movement_admission.rs`, or `specs/0001..0013/*/requirements.md`.
- Adding a dedicated `Status::Unauthorized`/`Status::Forbidden` wire code to frozen `src/data_plane.rs` (Data Plane v2 authz rejections use `Status::DomainError` with `DataError::InvalidArgument("permission denied")` until a future protocol v3 spec).
- Adding new external crates not already present in `Cargo.lock` (`aws-lc-rs`, `rustls-pemfile`, `tokio-rustls`, `webpki-roots`, `x509-parser`, `tonic/tls`).
- Changing the formal Z3 suite beyond the existing `72/72` obligations (Spec 0014 adds the 22nd bounded Axiom model `transport_security.axl`, leaving Z3 at `72/72`).
- Claiming universal formal proof or side-channel immunity beyond `subtle::ConstantTimeEq`, fixed-size padded comparisons, bounded Axiom models, and observed integration traces.
