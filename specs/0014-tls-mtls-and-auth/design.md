# Spec 0014 — Low-Overhead `rustls` TLS/mTLS & Session-Authenticated Token/ACL Security Design

- Status: Review
- Requirements: [`requirements.md`](requirements.md)
- Tasks: [`tasks.md`](tasks.md)
- Verification: [`verification.md`](verification.md)

## 1. Architecture Overview

Spec 0014 keeps all 16 `architecture.edn` modules (including `src/client.rs`), `src/data_plane.rs`, `src/movement_admission.rs`, and the 4 pinned `requirements.md` blobs at **0 bytes of diff**. All TLS/mTLS framing, certificate reloading, constant-time authentication, role classification, and session-auth preamble logic live in a single new unconditional module `src/security.rs` (exported via `pub mod security;` in `src/lib.rs`).

```mermaid
flowchart LR
  subgraph T1["T1: Cargo Offline Promotions"]
    Cargo["Cargo.toml (exact Cargo.lock versions)"]
  end

  subgraph T2A["T2-security-core-and-auth"]
    Stream["RustlsAsyncStream (TCP_NODELAY, 64 KiB)"]
    Acc["TlsServerAcceptor (RwLock Arc ServerConfig, SIGHUP)"]
    Conn["TlsClientConnector + TlsClientTransport"]
    Auth["Token & mTLS CN/SAN Auth (subtle::ConstantTimeEq)"]
    DPAuth["AuthorizedDataPlaneHandler (0 crypto/cmd)"]
    Stream --> Acc
    Stream --> Conn
    Acc --> Auth --> DPAuth
  end

  subgraph T2B["T2-wire-and-cli-tls"]
    Wire["raft_wire.rs (RaftWireTlsConfig)"]
    HomeKv["homekv.rs (DP v2, gRPC Connected, HTTP, SIGHUP)"]
    Ctl["hkvctl.rs (client TLS/mTLS, token file/env)"]
  end

  Cargo --> T2A
  Cargo --> T2B
  T2A --> T3["T3: v100_tls_mtls_and_auth + 22nd Model (22/22 :allow, 72/72 Z3)"]
  T2B --> T3
```

## 2. Offline Dependency Promotions (`T1-cargo-offline-deps`)

Exact pre-locked versions verified directly in `Cargo.lock` (no `Cargo.lock` churn, `--offline --locked` preserved):

| Section | Crate | Exact Locked Version | Features / Notes |
| --- | --- | --- | --- |
| `[dependencies]` | `rustls` | `0.23.49` | `default-features = false, features = ["ring", "std", "tls12"]` (`"logging"` absent from `Cargo.lock`) |
| `[dependencies]` | `rustls-pki-types` | `1.16.0` | Built-in `pem::PemObject` for PEM cert chain, private key, and CA roots |
| `[dependencies]` | `rustls-webpki` | `0.103.17` | Exact locked `0.103.17` (not `1.103.17`) |
| `[dependencies]` | `subtle` | `2.6.1` | `ConstantTimeEq` and `Choice` |
| `[dependencies]` | `bytes` | `1.7.1` | Buffer utilities |
| `[dependencies]` | `memchr` | `2.5.0` | Fast HTTP/PEM header scanning |
| `[dependencies]` | `itoa` | `1.0.11` | Allocation-free numeric formatting |
| `[dependencies]` | `socket2` | `0.5.7` | Low-level socket options |
| `[dev-dependencies]` | `rcgen` | `0.14.12` | Test CA/server/client/rotated/untrusted X.509 certificate generation |

Transitive-only crates remaining unpromoted: `ring = 0.17.14`, `zeroize = 1.9.2`, `x509-parser = 0.18.1`, `once_cell = 1.19.0`. Absent from `Cargo.lock` (must not be added): `aws-lc-rs`, `rustls-pemfile`, `tokio-rustls`, `webpki-roots`, `rustls-native-certs`, `pem`, `tonic/tls`.

## 3. Core Security Module (`src/security.rs`, `T2-security-core-and-auth`)

### 3.1 `RustlsAsyncStream<S>`

- Generic wrapper over `S: AsyncRead + AsyncWrite + Unpin + Send` holding the underlying stream, a `rustls::Connection` (`ServerConnection` or `ClientConnection`), and fixed `65_536`-byte (`64 KiB`, `DEFAULT_TLS_IO_BUFFER_BYTES`) read/write staging buffers (no `tokio-rustls` dependency).
- Implements `AsyncRead`, `AsyncWrite`, `Unpin`, and `Send`, driving `read_tls` / `write_tls` / `process_new_packets` cleanly through `Poll::Ready` / `Poll::Pending`.
- Both accept and connect helpers call `stream.set_nodelay(true)?` on `TcpStream`.
- Unclean TCP EOF prior to TLS `close_notify` surfaces as `io::ErrorKind::UnexpectedEof`.
- `peer_certificates(&self) -> Option<&[CertificateDer<'_>]>` exposes validated peer certificates after handshake completion.
- `protocol_version(&self) -> Option<rustls::ProtocolVersion>` exposes the negotiated version (`TLSv1_3` or `TLSv1_2`).

### 3.2 `TlsServerAcceptor` & Atomic `SIGHUP` Rotation

- Holds:
  - `config: Arc<std::sync::RwLock<Arc<rustls::ServerConfig>>>`
  - `client_auth: TlsClientAuthMode` (`None`, `Optional`, `Require`)
  - `handshake_timeout: Duration` (`1..=60_000 ms`, default `5_000 ms`)
  - `paths: Option<TlsServerFilePaths>` (`cert_path`, `key_path`, `ca_cert_path`)
- Protocol versions are pinned explicitly via:
  `ServerConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider())).with_protocol_versions(&[&rustls::version::TLS13, &rustls::version::TLS12])`.
- Client verification:
  - `None`: `.with_no_client_auth()`.
  - `Optional`: `WebPkiClientVerifier::builder_with_provider(roots, provider).allow_unauthenticated().build()`.
  - `Require`: `WebPkiClientVerifier::builder_with_provider(roots, provider).build()`.
- `accept(&self, stream: TcpStream) -> Result<(RustlsAsyncStream<TcpStream>, Option<VerifiedPeerIdentity>), SecurityError>`:
  1. Calls `stream.set_nodelay(true)?`.
  2. Clones `Arc<rustls::ServerConfig>` from `self.config` (nanosecond read-lock, released **before** any `.await`).
  3. Drives `ServerConnection` handshake inside `tokio::time::timeout(self.handshake_timeout, ...)`.
  4. On timeout or TLS alert (TLS 1.0/1.1/plaintext/missing cert/untrusted cert), drops the stream and returns `SecurityError` with zero secret leakage.
  5. Extracts `VerifiedPeerIdentity` (`cn`, `dns_sans`, `uri_sans`) only from certificates already verified by `WebPkiClientVerifier`.
- `reload_from_files(&self) -> Result<(), SecurityError>` (also callable from future admin reload hooks):
  1. Reads and parses `cert_path`, `key_path`, and optional `ca_cert_path` into a **new** `Arc<rustls::ServerConfig>`.
  2. If any file is missing, unreadable, corrupt, or the key mismatches the cert chain, returns `Err` **without** modifying `self.config` (last known-good `Arc<ServerConfig>` stays active).
  3. On success, acquires the write lock briefly and swaps `*guard = new_config`. Existing connections retain their cloned old `Arc<ServerConfig>` uninterrupted.

### 3.3 `TlsClientConnector` & `TlsClientTransport`

- `TlsClientConnector`: builds `Arc<rustls::ClientConfig>` using the `ring` provider restricted to `[&TLS13, &TLS12]`, loaded `--tls_ca_cert` root store, and optional client cert/key for mTLS. Connects `TcpStream` with `TCP_NODELAY = true`, runs bounded TLS handshake within `handshake_timeout`, and returns `RustlsAsyncStream<TcpStream>`.
- `TlsClientTransport`: wraps `Option<Arc<TlsClientConnector>>`, optional `server_name_override: Option<String>`, optional `auth_token: Option<RedactedToken>`, and `handshake_timeout`.
  - Implements `crate::client::ClientTransport` (`connect`, `sleep_ms`, `wait_timeout_ms`), passed into `HomeKvClient::with_transport(config, Arc::new(transport))` — **0 bytes** modified in `src/client.rs`.
  - When `auth_token` is `Some`, performs the `"HSAU"` v1 preamble once inside `connect` before returning the `BoxedTransportStream` to `HomeKvClient`'s pool.

### 3.4 `PrincipalRole`, Constant-Time Auth & Bounded DER CN/SAN Parser

```rust
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub enum PrincipalRole {
    ReadOnly = 1,
    ReadWrite = 2,
    Admin = 3,
}
```

- **`--auth_tokens_file` grammar** (UTF-8, max `1 MiB` = `1_048_576` bytes; `#` comments and blank lines skipped):
  - `token:<role>:<secret>` where `<role>` is `readonly` | `readwrite` | `admin`, and `<secret>` is printable ASCII (no whitespace/control bytes), length `16..=512` bytes.
  - `mtls:<role>:<principal>` where `<principal>` matches an exact verified `DNS` SAN (ASCII case-insensitive), `URI` SAN (exact), or Subject `CN` (exact).
  - Duplicate identical tokens or principals with conflicting roles fail closed at startup. Parse errors report only the 1-based line number and error class — **never** the raw line contents.
- **Constant-time bearer verification (`subtle::ConstantTimeEq`)**:
  - Every stored token and incoming candidate token is zero-padded into `[u8; 512]` (`MAX_AUTH_TOKEN_BYTES = 512`) alongside its `u16` length.
  - Verification loops over **every** `TokenEntry` (no early `return` or `break` on match!), combining:
    `let eq = entry.padded.ct_eq(&cand_padded) & entry.len.ct_eq(&cand_len);`
  - Selects the matched role via constant-time mask/bit selection across all entries, failing closed on empty/oversized (`> 512` bytes) candidates or zero matches.
- **Minimal bounded DER X.509 walker**:
  - Parses only `Certificate -> TBSCertificate -> Subject (CN, OID 2.5.4.3)` and `extensions -> SubjectAltName (OID 2.5.29.17)` (`dNSName` tag `0x82`, `uniformResourceIdentifier` tag `0x86`) with strict slice-bounds checks and depth cap (`<= 16`). Never runs on unverified peer certificates.
- **Redacted `Debug`/`Display`**:
  - `RedactedToken`, `TokenEntry`, `AuthConfig`, and `SecurityError` emit `"<redacted>"` for all secret bytes; private keys and token strings never enter logs, stdout, HTTP bodies, or gRPC status text (`secret_leaks == 0`).

### 3.5 Session-Auth Preamble (`"HSAU"` v1) & Zero-Crypto Hot Path

To preserve **0 bytes of diff** in `src/client.rs` and `src/data_plane.rs`, Compact Data Plane v2 bearer-token authentication executes **once** at connection open before handing the stream to `serve_stream_v2_with_metrics`:

- **Client request frame** (first bytes on stream, disjoint from Data Plane `0x484B` `"HK"`, Raft `"HKRW"`, and HTTP `"GET "`):
  - `[0..4]`: magic `b"HSAU"` (`0x4853_4155`)
  - `[4]`: version `1`
  - `[5]`: reserved `0`
  - `[6..8]`: `token_len` (`u16` BE, strictly `16..=512`)
  - `[8..8+token_len]`: bearer token bytes
- **Server response frame** (fixed 4 bytes):
  - `[0..2]`: `b"HS"`
  - `[2]`: status (`0x00 = Ok`, `0x01 = Unauthorized`, `0x02 = Forbidden`)
  - `[3]`: `role_byte` (`1 = ReadOnly`, `2 = ReadWrite`, `3 = Admin`, `0` on error)
- Read and write are bounded by `handshake_timeout_ms`. Invalid magic, version, reserved byte, length, or token closes the stream immediately before invoking `serve_stream_v2_with_metrics`.
- **When mTLS role mapping satisfies auth without a preamble**: if the connection completed verified mTLS with a mapped `PrincipalRole` and no token preamble is expected (or token file has `mtls:` entries), the server wraps the handler directly in `AuthorizedDataPlaneHandler<H>` carrying that immutable `PrincipalRole`.
  - When a server supports **both** `token:` and `mtls:` entries simultaneously, it can peek/require the `"HSAU"` preamble on non-mTLS connections while accepting mapped mTLS peers directly (or explicitly checking whether the first 4 bytes are `b"HSAU"` when a verified mTLS identity is already present — if an explicit `"HSAU"` preamble IS sent, validate it fail-closed without falling back to mTLS!).
- **Hot path**: `AuthorizedDataPlaneHandler<H>` implements `RequestHandlerV2` and executes **zero** cryptographic operations per pipelined command — only a `match` on the immutable `Copy` `PrincipalRole` and the operation's required role:
  - `RequestPayloadV2::TopologyQuery { .. }` -> `ReadOnly`
  - Read-only `DataCommand` variants (exact `src/data_model.rs` set): `Get`, `GetWithMeta`, `Inspect`, `StrLen`, `Exists`, `Type`, `GetInt`, `HGet`, `HmGet`, `HGetAll`, `HLen`, `HExists`, `LIndex`, `LRange`, `LLen`, `SIsMember`, `SMembers`, `SCard`, `ZScore`, `ZRank`, `ZRevRank`, `ZRange`, `ZRevRange`, `ZRangeByScore`, `ZRevRangeByScore`, `ZCard`, `Ttl`, `PTtl` -> `ReadOnly`
  - All other `DataCommand` variants (`Set`, `GetSet`, `Append`, `Del`, `Incr`, `Decr`, `IncrBy`, `DecrBy`, `HSet`, `HDel`, `HIncrBy`, `LPush`, `RPush`, `LPop`, `RPop`, `SAdd`, `SRem`, `ZAdd`, `ZIncrBy`, `ZRem`, `Expire`, `PExpire`, `ExpireAt`, `PExpireAt`, `Persist`) -> `ReadWrite`
  - `RequestV1`: `RequestBody::Get` -> `ReadOnly`; `Set`, `Delete`, `Batch` -> `ReadWrite`
  - Insufficient role returns `HandlerResponseV2::domain_error(DataError::InvalidArgument("permission denied".into()))` (v2) or `HandlerResponse::new(Status::MalformedRequest, Vec::new())` (v1) without invoking the inner storage/consensus handler (note: dedicated wire status codes are deferred to avoid modifying frozen `src/data_plane.rs`).

## 4. Wire, gRPC, HTTP & CLI Integration (`T2-wire-and-cli-tls`)

### 4.1 `src/cluster/raft_wire.rs`

- Adds `pub struct RaftWireTlsConfig { pub acceptor: Arc<TlsServerAcceptor>, pub connector: Arc<TlsClientConnector>, pub handshake_timeout: Duration, pub peer_server_names: BTreeMap<RaftNodeId, String> }`.
- Adds `pub tls: Option<RaftWireTlsConfig>` to `RaftWireConfig` (default `None` for backwards compatibility).
- `MultiplexedPeerConnection::connect`: after `TcpStream::connect` and `set_nodelay(true)`, upgrades via `TlsClientConnector::connect` (using configured server name or peer IP `ServerName`) when `tls` is `Some`, then splits `RustlsAsyncStream<TcpStream>` with `tokio::io::split` keeping the `64 KiB` buffered reader/writer.
- Inbound peer listener accept loop: upgrades accepted `TcpStream` via `TlsServerAcceptor::accept` (requiring valid peer cert against `--tls_ca_cert`) before reading any 60-byte `"HKRW"` header. Plaintext peers fail closed before buffer allocation or `RaftRpcHandler` dispatch.

### 4.2 `src/bin/homekv.rs`

- CLI flags added to `Opt`: `--tls_cert`, `--tls_key`, `--tls_ca_cert`, `--tls_client_auth` (`none` | `optional` | `require`, default `none`), `--tls_handshake_timeout_ms` (default `5000`), `--raft_peer_tls`, `--auth_tokens_file`, `--require_auth`.
- Startup calls `validate_security_options(...)` **before** binding/serving traffic, failing closed on any invalid combination listed in `REQ-C2-006`.
- On Unix, `unix_signal` installs an async-signal-safe `libc::SIGHUP` handler flipping `static RELOAD_REQUESTED: AtomicBool`; a background task polls every `25 ms` and triggers `TlsServerAcceptor::reload_from_files()`.
- **Compact Data Plane v2**: serves via `serve_stream_v2_with_metrics` (already generic over `AsyncRead + AsyncWrite + Unpin + Send + 'static` at `src/data_plane_runtime.rs:966`) wrapped with `TlsServerAcceptor` (when TLS enabled) and `AuthorizedDataPlaneHandler` (when auth enabled). Plaintext unauthenticated mode keeps the exact existing `serve_listener_v2_with_metrics` path.
- **gRPC (`HomeKvService`)**: because `tonic 0.12.1` in `Cargo.lock` has no `tls` feature, uses `Server::builder().serve_with_incoming_shutdown(incoming, shutdown_fut)` over a `GrpcStream` (`Plain(TcpStream)` | `Tls(RustlsAsyncStream<TcpStream>)`) implementing `tonic::transport::server::Connected` returning `SecurityConnectInfo { remote_addr, peer_role }`.
  - `HomeKvServer` checks `Authorization: Bearer <token>` (metadata key `"authorization"`, case-insensitive `"Bearer "` prefix) first; if present and invalid, rejects immediately with `Code::Unauthenticated` (no mTLS fallback). Otherwise uses `SecurityConnectInfo.peer_role`. Required roles: `get` -> `ReadOnly`, `set`/`del` -> `ReadWrite`, `metrics` -> `ReadOnly`.
- **HTTP observability (`/healthz`, `/readyz`, `/metrics`)**: upgrades accepted `TcpStream` via `TlsServerAcceptor` when TLS is enabled (keeping `MAX_HTTP_HEADER_BYTES = 8192` and `HTTP_IO_TIMEOUT = 5s`). When `--require_auth` is enabled, parses `Authorization: Bearer <token>` via `memchr` / case-insensitive header matching (or uses verified mTLS peer role), returning `401 Unauthorized` on missing/invalid credentials and `403 Forbidden` if below `ReadOnly`. Prometheus series counts (`33` single / `61` actor / `31` raft / `24` `SERIES_COUNT`) remain completely unchanged.

### 4.3 `src/bin/hkvctl.rs`

- Global CLI flags (kebab-case with snake_case clap aliases): `--tls-cert` (`--tls_cert`), `--tls-key` (`--tls_key`), `--tls-ca-cert` (`--tls_ca_cert`), `--tls-handshake-timeout-ms` (`--tls_handshake_timeout_ms`), `--tls-server-name` (`--tls_server_name`), `--auth-token-file` (`--auth_tokens_file`).
- Reads bearer token solely from `--auth-token-file` or env var `HOMEKV_AUTH_TOKEN` (never CLI argv), enforcing partial cert/key rejection before connecting.
- Uses `HomeKvClient::with_transport(config, Arc::new(TlsClientTransport::...))` for Data Plane v2, and `RustlsAsyncStream<TcpStream>` for HTTPS observability probes (`--metrics-addr`).

## 5. Wave 4 Verification & 22nd Bounded Axiom Model (`T3-tls-auth-axiom-gate`)

- Integration test suite `tests/v100_tls_mtls_and_auth.rs` using `rcgen = 0.14.12` to synthesize ephemeral test CAs, server certs, rotated server certs, client certs with `ReadOnly`/`ReadWrite`/`Admin` CN/SANs, expired/untrusted certs, and 3-OS-process Raft peer TLS tests.
- 22nd bounded Axiom model `symbolics/models/transport_security.axl` + filesystem-only probe `symbolics/probes/transport_security.rs`, registered in `symbolics/models.lisp`, `symbolics/probe`, `symbolics/README.md`, and `symbolics/tests/relation_test.lisp`.
- Target final gates: `22/22` bounded Axiom models `:allow`, `72/72` Z3 formal obligations on Z3 `4.13.3`, `symbolics/axl/tls_auth_allow.axl` (`evaluate` + `agent-gate` exit `0`), and `0` diff bytes on all 16 `architecture.edn` modules (including `src/client.rs`), `src/movement_admission.rs`, and the 4 pinned `requirements.md` blobs.
