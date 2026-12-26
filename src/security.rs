//! Low-overhead `rustls` TLS 1.3/1.2 + mTLS transport security, live `SIGHUP`
//! certificate rotation, constant-time bearer-token & X.509 CN/SAN role
//! authentication, `"HSAU"` v1 per-connection session auth, and `tonic`
//! `Connected` adapters (Spec 0014).
//!
//! All secret material (bearer tokens, raw auth-file lines, private keys) is
//! redacted from `Debug`, `Display`, and error variants.

use std::fmt;
use std::fs::File;
use std::io::{self, Read, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::str::FromStr;
use std::sync::atomic::{compiler_fence, Ordering};
use std::sync::{Arc, Once, RwLock};
use std::task::{Context, Poll};
use std::time::Duration;

use async_trait::async_trait;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::server::WebPkiClientVerifier;
use rustls::{ClientConfig, ClientConnection, Connection, ProtocolVersion, RootCertStore, ServerConfig, ServerConnection};
use subtle::{Choice, ConditionallySelectable, ConstantTimeEq};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf, ReadHalf, WriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, Semaphore};
use tokio_stream::wrappers::ReceiverStream;
use tonic::metadata::MetadataMap;
use tonic::transport::server::Connected;
use tonic::Code;

use crate::client::{BoxedTransportStream, ClientTransport};
use crate::data_model::{DataCommand, DataError};
use crate::data_plane::{Request, RequestBody, RequestPayloadV2, RequestV2, Status};
use crate::data_plane_runtime::{HandlerResponse, HandlerResponseV2, RequestHandlerV2};

/// Fixed staging buffer size (64 KiB) for TLS ciphertext/plaintext I/O.
pub const DEFAULT_TLS_IO_BUFFER_BYTES: usize = 64 * 1024;
/// Default TLS / `"HSAU"` handshake deadline in milliseconds.
pub const DEFAULT_TLS_HANDSHAKE_TIMEOUT_MS: u64 = 5_000;
/// Minimum permitted TLS handshake timeout in milliseconds.
pub const MIN_TLS_HANDSHAKE_TIMEOUT_MS: u64 = 1;
/// Maximum permitted TLS handshake timeout in milliseconds.
pub const MAX_TLS_HANDSHAKE_TIMEOUT_MS: u64 = 60_000;

/// Minimum permitted bearer-token length in bytes.
pub const MIN_AUTH_TOKEN_BYTES: usize = 16;
/// Fixed constant-time bearer-token comparison width (and maximum token length).
pub const MAX_AUTH_TOKEN_BYTES: usize = 512;
/// Maximum permitted `--auth_tokens_file` size in bytes (1 MiB).
pub const MAX_AUTH_TOKENS_FILE_BYTES: usize = 1024 * 1024;

/// Maximum permitted DER ASN.1 nesting depth when walking verified peer certs.
pub const MAX_DER_DEPTH: usize = 16;

/// Session-auth preamble magic (disjoint from Compact Data Plane `0x484B` `"HK"`).
pub const HSAU_MAGIC: [u8; 4] = *b"HSAU";
/// Session-auth preamble wire version.
pub const HSAU_VERSION: u8 = 1;
/// Session-auth preamble reserved byte.
pub const HSAU_RESERVED: u8 = 0;
/// Session-auth preamble fixed header length: magic(4) + ver(1) + rsv(1) + len(2).
pub const HSAU_HEADER_LEN: usize = 8;
/// Session-auth response magic.
pub const HSAU_RESP_MAGIC: [u8; 2] = *b"HS";
/// Session-auth response length: magic(2) + status(1) + role(1).
pub const HSAU_RESP_LEN: usize = 4;
/// Session-auth response status: accepted.
pub const HSAU_STATUS_OK: u8 = 0x00;
/// Session-auth response status: missing or invalid credentials.
pub const HSAU_STATUS_UNAUTHORIZED: u8 = 0x01;
/// Session-auth response status: authenticated but insufficient role.
pub const HSAU_STATUS_FORBIDDEN: u8 = 0x02;

/// Default cap on concurrent in-flight TLS handshakes in the `tonic` accept loop.
pub const DEFAULT_MAX_CONCURRENT_HANDSHAKES: usize = 256;

const TLS_PROTOCOL_VERSIONS: &[&rustls::SupportedProtocolVersion] =
    &[&rustls::version::TLS13, &rustls::version::TLS12];

const OID_COMMON_NAME: &[u8] = &[0x55, 0x04, 0x03]; // 2.5.4.3
const OID_SUBJECT_ALT_NAME: &[u8] = &[0x55, 0x1D, 0x11]; // 2.5.29.17

static INSTALL_RING_PROVIDER: Once = Once::new();

/// Installs the `rustls` `ring` crypto provider idempotently as the process default.
///
/// Server and client builders in this module also pass the `ring` provider
/// explicitly so behavior does not depend on global initialization order.
/// `ring` is the sole crypto provider present in the offline `Cargo.lock`
/// (`aws-lc-rs` is absent), so we explicitly allow `ring::default_provider`'s
/// post-quantum deprecation notice.
#[allow(deprecated)]
pub fn install_crypto_provider() {
    INSTALL_RING_PROVIDER.call_once(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

#[allow(deprecated)]
fn ring_provider() -> Arc<rustls::crypto::CryptoProvider> {
    install_crypto_provider();
    Arc::new(rustls::crypto::ring::default_provider())
}

/// Enables `TCP_NODELAY` on a Tokio TCP socket.
pub fn set_tcp_nodelay(stream: &TcpStream) -> io::Result<()> {
    stream.set_nodelay(true)
}

fn zeroize_bytes(buf: &mut [u8]) {
    for byte in buf.iter_mut() {
        // SAFETY: `byte` is a valid aligned mutable reference to initialized memory.
        unsafe { std::ptr::write_volatile(byte, 0) };
    }
    compiler_fence(Ordering::SeqCst);
}

/// Validates `--tls_handshake_timeout_ms` strictly within `1..=60_000`.
pub fn validate_handshake_timeout_ms(timeout_ms: u64) -> Result<Duration, SecurityError> {
    if !(MIN_TLS_HANDSHAKE_TIMEOUT_MS..=MAX_TLS_HANDSHAKE_TIMEOUT_MS).contains(&timeout_ms) {
        return Err(SecurityError::InvalidTimeoutMs(timeout_ms));
    }
    Ok(Duration::from_millis(timeout_ms))
}

/// Validates a `Duration` handshake timeout strictly within `1..=60_000` ms.
pub fn validate_handshake_timeout(timeout: Duration) -> Result<Duration, SecurityError> {
    let millis = timeout.as_millis();
    if millis < u128::from(MIN_TLS_HANDSHAKE_TIMEOUT_MS)
        || millis > u128::from(MAX_TLS_HANDSHAKE_TIMEOUT_MS)
    {
        let clamped = u64::try_from(millis).unwrap_or(u64::MAX);
        return Err(SecurityError::InvalidTimeoutMs(clamped));
    }
    Ok(timeout)
}

/// Secret-free error type for TLS, mTLS, auth-file, preamble, and RBAC operations.
#[derive(Clone, Eq, PartialEq)]
pub enum SecurityError {
    InvalidConfig(String),
    InvalidTimeoutMs(u64),
    Io(String),
    Pem(String),
    Tls(String),
    HandshakeTimeout { timeout_ms: u64 },
    AuthFileParse { line: usize, reason: &'static str },
    AuthFileTooLarge { max_bytes: usize },
    DuplicatePrincipal { line: usize },
    Unauthenticated(&'static str),
    Forbidden {
        required: PrincipalRole,
        actual: PrincipalRole,
    },
    Protocol(&'static str),
    CertificateParse(&'static str),
}

impl SecurityError {
    /// Converts this error into an `std::io::Error` without leaking secrets.
    pub fn into_io_error(self) -> io::Error {
        let kind = match self {
            Self::HandshakeTimeout { .. } => io::ErrorKind::TimedOut,
            Self::Unauthenticated(_) | Self::Forbidden { .. } => io::ErrorKind::PermissionDenied,
            Self::InvalidConfig(_) | Self::InvalidTimeoutMs(_) => io::ErrorKind::InvalidInput,
            Self::Pem(_)
            | Self::Tls(_)
            | Self::Protocol(_)
            | Self::CertificateParse(_)
            | Self::AuthFileParse { .. }
            | Self::AuthFileTooLarge { .. }
            | Self::DuplicatePrincipal { .. } => io::ErrorKind::InvalidData,
            Self::Io(_) => io::ErrorKind::Other,
        };
        io::Error::new(kind, self.to_string())
    }
}

impl fmt::Display for SecurityError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfig(msg) => write!(f, "invalid security configuration: {msg}"),
            Self::InvalidTimeoutMs(ms) => write!(
                f,
                "invalid tls_handshake_timeout_ms={ms} (expected {MIN_TLS_HANDSHAKE_TIMEOUT_MS}..={MAX_TLS_HANDSHAKE_TIMEOUT_MS})"
            ),
            Self::Io(msg) => write!(f, "security I/O error: {msg}"),
            Self::Pem(msg) => write!(f, "PEM parse error: {msg}"),
            Self::Tls(msg) => write!(f, "TLS error: {msg}"),
            Self::HandshakeTimeout { timeout_ms } => {
                write!(f, "TLS/auth handshake timed out after {timeout_ms}ms")
            }
            Self::AuthFileParse { line, reason } => {
                write!(f, "auth file parse error at line {line}: {reason}")
            }
            Self::AuthFileTooLarge { max_bytes } => {
                write!(f, "auth file exceeds maximum size of {max_bytes} bytes")
            }
            Self::DuplicatePrincipal { line } => {
                write!(f, "duplicate auth credential or principal at line {line}")
            }
            Self::Unauthenticated(reason) => write!(f, "unauthenticated: {reason}"),
            Self::Forbidden { required, actual } => write!(
                f,
                "forbidden: role {} does not satisfy required role {}",
                actual.as_str(),
                required.as_str()
            ),
            Self::Protocol(reason) => write!(f, "security protocol error: {reason}"),
            Self::CertificateParse(reason) => write!(f, "certificate parse error: {reason}"),
        }
    }
}

impl fmt::Debug for SecurityError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SecurityError({self})")
    }
}

impl std::error::Error for SecurityError {}

/// Maps a [`SecurityError`] to a secret-free `tonic::Status`.
pub fn security_error_to_grpc_status(err: SecurityError) -> tonic::Status {
    match err {
        SecurityError::Unauthenticated(reason) => tonic::Status::new(Code::Unauthenticated, reason),
        SecurityError::Forbidden { .. } => tonic::Status::new(Code::PermissionDenied, err.to_string()),
        SecurityError::HandshakeTimeout { .. } => {
            tonic::Status::new(Code::DeadlineExceeded, err.to_string())
        }
        other => tonic::Status::new(Code::Internal, other.to_string()),
    }
}

/// Server-side mTLS client authentication policy (`--tls_client_auth`).
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum TlsClientAuthMode {
    #[default]
    None,
    Optional,
    Require,
}

impl TlsClientAuthMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Optional => "optional",
            Self::Require => "require",
        }
    }
}

impl fmt::Display for TlsClientAuthMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for TlsClientAuthMode {
    type Err = SecurityError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "none" => Ok(Self::None),
            "optional" => Ok(Self::Optional),
            "require" => Ok(Self::Require),
            _ => Err(SecurityError::InvalidConfig(
                "tls_client_auth must be one of: none, optional, require".to_string(),
            )),
        }
    }
}

/// RBAC principal role ordered `ReadOnly < ReadWrite < Admin`.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
#[repr(u8)]
pub enum PrincipalRole {
    ReadOnly = 1,
    ReadWrite = 2,
    Admin = 3,
}

impl PrincipalRole {
    pub const fn as_u8(self) -> u8 {
        self as u8
    }

    pub const fn try_from_u8(value: u8) -> Option<Self> {
        match value {
            1 => Some(Self::ReadOnly),
            2 => Some(Self::ReadWrite),
            3 => Some(Self::Admin),
            _ => None,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ReadOnly => "readonly",
            Self::ReadWrite => "readwrite",
            Self::Admin => "admin",
        }
    }

    pub const fn allows(self, required: PrincipalRole) -> bool {
        (self as u8) >= (required as u8)
    }
}

impl fmt::Display for PrincipalRole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for PrincipalRole {
    type Err = &'static str;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "readonly" => Ok(Self::ReadOnly),
            "readwrite" => Ok(Self::ReadWrite),
            "admin" => Ok(Self::Admin),
            _ => Err("unknown role (expected readonly, readwrite, or admin)"),
        }
    }
}

/// Secret-redacting bearer token stored in a fixed 512-byte zero-padded array.
#[derive(Clone)]
pub struct RedactedToken {
    padded: [u8; MAX_AUTH_TOKEN_BYTES],
    len: u16,
}

impl RedactedToken {
    /// Validates and wraps a raw bearer token (16..=512 printable ASCII bytes).
    pub fn new(raw: &[u8]) -> Result<Self, SecurityError> {
        validate_token_bytes(raw).map_err(|reason| SecurityError::InvalidConfig(reason.to_string()))?;
        let mut padded = [0u8; MAX_AUTH_TOKEN_BYTES];
        padded[..raw.len()].copy_from_slice(raw);
        Ok(Self {
            padded,
            len: raw.len() as u16,
        })
    }

    /// Parses a bearer token from a string slice.
    pub fn from_str_token(raw: &str) -> Result<Self, SecurityError> {
        Self::new(raw.as_bytes())
    }

    /// Loads a single client bearer token from a file (never leaking file content on error).
    pub fn from_file(path: &Path) -> Result<Self, SecurityError> {
        let content = read_bounded_utf8(path, MAX_AUTH_TOKENS_FILE_BYTES)?;
        let trimmed = content.trim_end_matches(['\r', '\n']);
        if trimmed.contains(['\r', '\n']) {
            return Err(SecurityError::AuthFileParse {
                line: 1,
                reason: "client token file must contain a single token line",
            });
        }
        validate_token_bytes(trimmed.as_bytes())
            .map_err(|reason| SecurityError::AuthFileParse { line: 1, reason })?;
        Self::new(trimmed.as_bytes())
    }

    /// Exposes the raw token bytes solely for outbound protocol framing.
    ///
    /// Callers MUST never log, format, or include these bytes in error messages.
    pub fn expose_secret(&self) -> &[u8] {
        &self.padded[..usize::from(self.len)]
    }

    pub fn len(&self) -> usize {
        usize::from(self.len)
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    fn ct_eq_padded(&self, other_padded: &[u8; MAX_AUTH_TOKEN_BYTES], other_len: u16) -> Choice {
        self.padded.ct_eq(other_padded) & self.len.to_le_bytes().ct_eq(&other_len.to_le_bytes())
    }
}

impl Drop for RedactedToken {
    fn drop(&mut self) {
        zeroize_bytes(&mut self.padded);
        self.len = 0;
    }
}

impl fmt::Debug for RedactedToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("RedactedToken(<redacted>)")
    }
}

impl fmt::Display for RedactedToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<redacted>")
    }
}

fn validate_token_bytes(raw: &[u8]) -> Result<(), &'static str> {
    if raw.len() < MIN_AUTH_TOKEN_BYTES || raw.len() > MAX_AUTH_TOKEN_BYTES {
        return Err("token length must be between 16 and 512 bytes");
    }
    if !raw.iter().all(|b| (0x21..=0x7E).contains(b)) {
        return Err("token must contain only printable ASCII without whitespace");
    }
    Ok(())
}

/// Redacted token table entry.
#[derive(Clone)]
pub struct TokenEntry {
    pub role: PrincipalRole,
    pub token: RedactedToken,
}

impl fmt::Debug for TokenEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TokenEntry")
            .field("role", &self.role)
            .field("token", &"<redacted>")
            .finish()
    }
}

/// Verified mTLS principal-to-role mapping entry.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MtlsPrincipalEntry {
    pub role: PrincipalRole,
    pub principal: String,
}

/// Extracted identity fields from a verified leaf X.509 certificate.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct PeerIdentity {
    pub common_names: Vec<String>,
    pub dns_names: Vec<String>,
    pub uri_names: Vec<String>,
}

/// Spec 0014 design-doc alias for [`PeerIdentity`].
pub type VerifiedPeerIdentity = PeerIdentity;

impl PeerIdentity {
    /// Returns true if any verified DNS SAN (ASCII case-insensitive), URI SAN
    /// (exact), or Subject CN (exact) matches `principal`.
    pub fn matches_principal(&self, principal: &str) -> bool {
        self.dns_names
            .iter()
            .any(|dns| dns.eq_ignore_ascii_case(principal))
            || self.uri_names.iter().any(|uri| uri == principal)
            || self.common_names.iter().any(|cn| cn == principal)
    }

    pub fn is_empty(&self) -> bool {
        self.common_names.is_empty() && self.dns_names.is_empty() && self.uri_names.is_empty()
    }
}

/// Loaded bearer-token and mTLS-principal authorization configuration.
#[derive(Clone, Default)]
pub struct AuthConfig {
    tokens: Vec<TokenEntry>,
    mtls_principals: Vec<MtlsPrincipalEntry>,
}

impl fmt::Debug for AuthConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AuthConfig")
            .field("token_count", &self.tokens.len())
            .field("mtls_principal_count", &self.mtls_principals.len())
            .field("tokens", &"<redacted>")
            .finish()
    }
}

impl AuthConfig {
    /// Creates an empty auth configuration (fails closed on every auth attempt).
    pub fn empty() -> Self {
        Self::default()
    }

    /// Parses an `--auth_tokens_file` from disk with bounded size and fail-closed checks.
    pub fn from_file(path: &Path) -> Result<Self, SecurityError> {
        let contents = read_bounded_utf8(path, MAX_AUTH_TOKENS_FILE_BYTES)?;
        let cfg = Self::parse_str(&contents)?;
        if cfg.is_empty() {
            return Err(SecurityError::AuthFileParse {
                line: 0,
                reason: "auth file contains no valid entries",
            });
        }
        Ok(cfg)
    }

    /// Parses `--auth_tokens_file` grammar (`token:<role>:<secret>` and `mtls:<role>:<principal>`).
    ///
    /// Blank lines and `#` comment lines are ignored. Parse errors report only
    /// the 1-based line number and error class — never the raw line text.
    pub fn parse_str(contents: &str) -> Result<Self, SecurityError> {
        if contents.len() > MAX_AUTH_TOKENS_FILE_BYTES {
            return Err(SecurityError::AuthFileTooLarge {
                max_bytes: MAX_AUTH_TOKENS_FILE_BYTES,
            });
        }
        let mut tokens: Vec<TokenEntry> = Vec::new();
        let mut mtls_principals: Vec<MtlsPrincipalEntry> = Vec::new();

        for (idx, raw_line) in contents.lines().enumerate() {
            let line_no = idx + 1;
            let line = raw_line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let Some((kind, rest)) = line.split_once(':') else {
                return Err(SecurityError::AuthFileParse {
                    line: line_no,
                    reason: "expected '<kind>:<role>:<value>'",
                });
            };
            let Some((role_str, value)) = rest.split_once(':') else {
                return Err(SecurityError::AuthFileParse {
                    line: line_no,
                    reason: "expected '<kind>:<role>:<value>'",
                });
            };
            let role = PrincipalRole::from_str(role_str).map_err(|reason| {
                SecurityError::AuthFileParse {
                    line: line_no,
                    reason,
                }
            })?;

            match kind {
                "token" => {
                    validate_token_bytes(value.as_bytes()).map_err(|reason| {
                        SecurityError::AuthFileParse {
                            line: line_no,
                            reason,
                        }
                    })?;
                    let token = RedactedToken::new(value.as_bytes()).map_err(|_| {
                        SecurityError::AuthFileParse {
                            line: line_no,
                            reason: "invalid token value",
                        }
                    })?;
                    // Constant-time duplicate check across all previously parsed tokens.
                    let mut dup = Choice::from(0u8);
                    for existing in &tokens {
                        dup |= existing.token.ct_eq_padded(&token.padded, token.len);
                    }
                    if bool::from(dup) {
                        return Err(SecurityError::DuplicatePrincipal { line: line_no });
                    }
                    tokens.push(TokenEntry { role, token });
                }
                "mtls" => {
                    if value.is_empty() || value.len() > MAX_AUTH_TOKEN_BYTES {
                        return Err(SecurityError::AuthFileParse {
                            line: line_no,
                            reason: "mTLS principal must be 1..=512 bytes",
                        });
                    }
                    if !value.bytes().all(|b| (0x21..=0x7E).contains(&b)) {
                        return Err(SecurityError::AuthFileParse {
                            line: line_no,
                            reason: "mTLS principal must contain printable ASCII without whitespace",
                        });
                    }
                    if mtls_principals
                        .iter()
                        .any(|existing| existing.principal == value)
                    {
                        return Err(SecurityError::DuplicatePrincipal { line: line_no });
                    }
                    mtls_principals.push(MtlsPrincipalEntry {
                        role,
                        principal: value.to_string(),
                    });
                }
                _ => {
                    return Err(SecurityError::AuthFileParse {
                        line: line_no,
                        reason: "unknown entry kind (expected 'token' or 'mtls')",
                    });
                }
            }
        }

        Ok(Self {
            tokens,
            mtls_principals,
        })
    }

    pub fn token_count(&self) -> usize {
        self.tokens.len()
    }

    pub fn mtls_principal_count(&self) -> usize {
        self.mtls_principals.len()
    }

    pub fn has_tokens(&self) -> bool {
        !self.tokens.is_empty()
    }

    pub fn has_mtls_principals(&self) -> bool {
        !self.mtls_principals.is_empty()
    }

    pub fn is_empty(&self) -> bool {
        self.tokens.is_empty() && self.mtls_principals.is_empty()
    }

    /// Constant-time full-table bearer-token verification.
    ///
    /// Never returns early on candidate length mismatch or on match: every
    /// entry's fixed 512-byte buffer and 2-byte length are compared with
    /// `subtle::ConstantTimeEq`.
    pub fn authenticate_token(&self, candidate: &[u8]) -> Result<PrincipalRole, SecurityError> {
        let mut cand_padded = [0u8; MAX_AUTH_TOKEN_BYTES];
        let copy_len = candidate.len().min(MAX_AUTH_TOKEN_BYTES);
        cand_padded[..copy_len].copy_from_slice(&candidate[..copy_len]);
        let cand_len = copy_len as u16;
        let len_in_range = Choice::from(
            ((candidate.len() >= MIN_AUTH_TOKEN_BYTES)
                && (candidate.len() <= MAX_AUTH_TOKEN_BYTES)) as u8,
        );
        // Reject non-printable bytes in constant time as well.
        let mut chars_ok = Choice::from(1u8);
        for &b in &cand_padded[..copy_len] {
            let ge_min = Choice::from((b >= 0x21) as u8);
            let le_max = Choice::from((b <= 0x7E) as u8);
            chars_ok &= ge_min & le_max;
        }

        let mut matched_mask = Choice::from(0u8);
        let mut matched_role: u8 = 0;

        for entry in &self.tokens {
            let eq = entry.token.ct_eq_padded(&cand_padded, cand_len) & len_in_range & chars_ok;
            let role_byte = entry.role.as_u8();
            matched_role = u8::conditional_select(&matched_role, &role_byte, eq);
            matched_mask |= eq;
        }

        zeroize_bytes(&mut cand_padded);

        if bool::from(matched_mask) {
            PrincipalRole::try_from_u8(matched_role)
                .ok_or(SecurityError::Unauthenticated("invalid token role"))
        } else {
            Err(SecurityError::Unauthenticated("invalid bearer token"))
        }
    }

    /// Maps a verified peer certificate identity to a unique role if present.
    ///
    /// Returns `Ok(None)` when the identity does not match any `mtls:` entry,
    /// and `Err(Unauthenticated)` if it matches entries with conflicting roles.
    pub fn try_authenticate_peer_identity(
        &self,
        identity: &PeerIdentity,
    ) -> Result<Option<PrincipalRole>, SecurityError> {
        let mut matched_role: Option<PrincipalRole> = None;
        for entry in &self.mtls_principals {
            if identity.matches_principal(&entry.principal) {
                match matched_role {
                    None => matched_role = Some(entry.role),
                    Some(prev) if prev == entry.role => {}
                    Some(_) => {
                        return Err(SecurityError::Unauthenticated(
                            "conflicting mTLS principal role mappings",
                        ));
                    }
                }
            }
        }
        Ok(matched_role)
    }

    /// Maps a verified peer certificate identity to a required `PrincipalRole`.
    pub fn authenticate_peer_identity(
        &self,
        identity: &PeerIdentity,
    ) -> Result<PrincipalRole, SecurityError> {
        self.try_authenticate_peer_identity(identity)?
            .ok_or(SecurityError::Unauthenticated("unrecognized mTLS principal"))
    }

    /// Exhaustive required role for all 53 [`DataCommand`] variants (28 ReadOnly, 25 ReadWrite).
    pub const fn role_for_data_command(cmd: &DataCommand) -> PrincipalRole {
        match cmd {
            // ReadOnly (28)
            DataCommand::Get { .. }
            | DataCommand::GetWithMeta { .. }
            | DataCommand::Inspect { .. }
            | DataCommand::StrLen { .. }
            | DataCommand::Exists { .. }
            | DataCommand::Type { .. }
            | DataCommand::GetInt { .. }
            | DataCommand::HGet { .. }
            | DataCommand::HmGet { .. }
            | DataCommand::HGetAll { .. }
            | DataCommand::HLen { .. }
            | DataCommand::HExists { .. }
            | DataCommand::LIndex { .. }
            | DataCommand::LRange { .. }
            | DataCommand::LLen { .. }
            | DataCommand::SIsMember { .. }
            | DataCommand::SMembers { .. }
            | DataCommand::SCard { .. }
            | DataCommand::ZScore { .. }
            | DataCommand::ZRank { .. }
            | DataCommand::ZRevRank { .. }
            | DataCommand::ZRange { .. }
            | DataCommand::ZRevRange { .. }
            | DataCommand::ZRangeByScore { .. }
            | DataCommand::ZRevRangeByScore { .. }
            | DataCommand::ZCard { .. }
            | DataCommand::Ttl { .. }
            | DataCommand::PTtl { .. } => PrincipalRole::ReadOnly,

            // ReadWrite (25)
            DataCommand::Set { .. }
            | DataCommand::GetSet { .. }
            | DataCommand::Append { .. }
            | DataCommand::Del { .. }
            | DataCommand::Incr { .. }
            | DataCommand::Decr { .. }
            | DataCommand::IncrBy { .. }
            | DataCommand::DecrBy { .. }
            | DataCommand::HSet { .. }
            | DataCommand::HDel { .. }
            | DataCommand::HIncrBy { .. }
            | DataCommand::LPush { .. }
            | DataCommand::RPush { .. }
            | DataCommand::LPop { .. }
            | DataCommand::RPop { .. }
            | DataCommand::SAdd { .. }
            | DataCommand::SRem { .. }
            | DataCommand::ZAdd { .. }
            | DataCommand::ZIncrBy { .. }
            | DataCommand::ZRem { .. }
            | DataCommand::Expire { .. }
            | DataCommand::PExpire { .. }
            | DataCommand::ExpireAt { .. }
            | DataCommand::PExpireAt { .. }
            | DataCommand::Persist { .. } => PrincipalRole::ReadWrite,
        }
    }

    /// Required role for a Compact Data Plane v1 [`Request`].
    pub const fn role_for_v1_request(req: &Request) -> PrincipalRole {
        match req.body {
            RequestBody::Get { .. } => PrincipalRole::ReadOnly,
            RequestBody::Set { .. } | RequestBody::Delete { .. } | RequestBody::Batch { .. } => {
                PrincipalRole::ReadWrite
            }
        }
    }

    /// Required role for a Compact Data Plane v2 [`RequestPayloadV2`].
    pub const fn role_for_v2_payload(payload: &RequestPayloadV2) -> PrincipalRole {
        match payload {
            RequestPayloadV2::TopologyQuery { .. } | RequestPayloadV2::ShardScan(_) => {
                PrincipalRole::ReadOnly
            }
            RequestPayloadV2::Data(cmd) => Self::role_for_data_command(cmd),
        }
    }

    /// Returns true if `role` is permitted to execute `cmd`.
    pub fn authorize_data_command(&self, role: PrincipalRole, cmd: &DataCommand) -> bool {
        role.allows(Self::role_for_data_command(cmd))
    }

    /// Returns true if `role` is permitted to execute Compact v1 request `req`.
    pub fn authorize_v1_request(&self, role: PrincipalRole, req: &Request) -> bool {
        role.allows(Self::role_for_v1_request(req))
    }

    /// Returns true if `role` is permitted to execute Compact v2 payload `payload`.
    pub fn authorize_v2_payload(&self, role: PrincipalRole, payload: &RequestPayloadV2) -> bool {
        role.allows(Self::role_for_v2_payload(payload))
    }

    /// Authenticates and authorizes an HTTP `Authorization: Bearer <token>` header.
    pub fn authorize_http_bearer(
        &self,
        header: Option<&str>,
        required: PrincipalRole,
    ) -> Result<PrincipalRole, SecurityError> {
        let header = header.ok_or(SecurityError::Unauthenticated("missing Authorization header"))?;
        let token = parse_bearer_token(header)?;
        let role = self.authenticate_token(token)?;
        if !role.allows(required) {
            return Err(SecurityError::Forbidden {
                required,
                actual: role,
            });
        }
        Ok(role)
    }

    /// Authorizes an HTTP request using `Authorization: Bearer <token>` if present
    /// (failing closed with no mTLS fallback when invalid), otherwise falling back
    /// to the verified mTLS `peer_role`.
    pub fn authorize_http_request(
        &self,
        auth_header: Option<&str>,
        peer_role: Option<PrincipalRole>,
        required: PrincipalRole,
    ) -> Result<PrincipalRole, SecurityError> {
        if auth_header.is_some() {
            return self.authorize_http_bearer(auth_header, required);
        }
        let role = peer_role.ok_or(SecurityError::Unauthenticated(
            "missing bearer token or verified mTLS identity",
        ))?;
        if !role.allows(required) {
            return Err(SecurityError::Forbidden {
                required,
                actual: role,
            });
        }
        Ok(role)
    }

    /// Authorizes a gRPC call from its metadata and optional verified mTLS peer role.
    ///
    /// If an `"authorization"` metadata header is present (even if malformed or
    /// invalid), this method fails closed without falling back to `peer_role`.
    pub fn authorize_grpc_metadata(
        &self,
        metadata: &MetadataMap,
        peer_role: Option<PrincipalRole>,
        required: PrincipalRole,
    ) -> Result<PrincipalRole, SecurityError> {
        let mut values = metadata.get_all("authorization").iter();
        if let Some(first) = values.next() {
            if values.next().is_some() {
                return Err(SecurityError::Unauthenticated(
                    "multiple authorization headers",
                ));
            }
            let header = first
                .to_str()
                .map_err(|_| SecurityError::Unauthenticated("invalid authorization header encoding"))?;
            return self.authorize_http_bearer(Some(header), required);
        }
        let role = peer_role.ok_or(SecurityError::Unauthenticated(
            "missing bearer token or verified mTLS identity",
        ))?;
        if !role.allows(required) {
            return Err(SecurityError::Forbidden {
                required,
                actual: role,
            });
        }
        Ok(role)
    }
}

/// Thin shared handle wrapping [`AuthConfig`] for servers and handlers.
#[derive(Clone, Debug)]
pub struct Authenticator {
    config: Arc<AuthConfig>,
}

impl Authenticator {
    pub fn new(config: Arc<AuthConfig>) -> Self {
        Self { config }
    }

    pub fn from_file(path: &Path) -> Result<Self, SecurityError> {
        Ok(Self {
            config: Arc::new(AuthConfig::from_file(path)?),
        })
    }

    pub fn config(&self) -> &Arc<AuthConfig> {
        &self.config
    }

    pub fn authenticate_token(&self, candidate: &[u8]) -> Result<PrincipalRole, SecurityError> {
        self.config.authenticate_token(candidate)
    }

    pub fn authenticate_peer_identity(
        &self,
        identity: &PeerIdentity,
    ) -> Result<PrincipalRole, SecurityError> {
        self.config.authenticate_peer_identity(identity)
    }

    pub fn authorize_http_bearer(
        &self,
        header: Option<&str>,
        required: PrincipalRole,
    ) -> Result<PrincipalRole, SecurityError> {
        self.config.authorize_http_bearer(header, required)
    }

    pub fn authorize_grpc_metadata(
        &self,
        metadata: &MetadataMap,
        peer_role: Option<PrincipalRole>,
        required: PrincipalRole,
    ) -> Result<PrincipalRole, SecurityError> {
        self.config
            .authorize_grpc_metadata(metadata, peer_role, required)
    }
}

/// Strictly parses a case-insensitive `Bearer <token>` header value.
pub fn parse_bearer_token(header: &str) -> Result<&[u8], SecurityError> {
    let trimmed = header.trim_matches(|c: char| c == ' ' || c == '\t');
    let bytes = trimmed.as_bytes();
    if bytes.len() < 7 || !bytes[..6].eq_ignore_ascii_case(b"bearer") || bytes[6] != b' ' {
        return Err(SecurityError::Unauthenticated("expected Bearer authorization scheme"));
    }
    let token = bytes[7..].trim_ascii_start();
    if token.is_empty() {
        return Err(SecurityError::Unauthenticated("empty bearer token"));
    }
    if memchr::memchr2(b' ', b'\t', token).is_some() {
        return Err(SecurityError::Unauthenticated("malformed bearer token"));
    }
    Ok(token)
}

/// Reads an HTTP header value matching `name` (case-insensitive) from raw header bytes.
pub fn find_http_header_value<'a>(raw_headers: &'a [u8], name: &str) -> Option<&'a str> {
    let name_bytes = name.as_bytes();
    let mut start = 0;
    while start < raw_headers.len() {
        let end = memchr::memchr(b'\n', &raw_headers[start..])
            .map(|offset| start + offset)
            .unwrap_or(raw_headers.len());
        let mut line = &raw_headers[start..end];
        if let Some(b'\r') = line.last() {
            line = &line[..line.len() - 1];
        }
        if let Some(colon) = memchr::memchr(b':', line) {
            if line[..colon].eq_ignore_ascii_case(name_bytes) {
                let value = line[colon + 1..].trim_ascii();
                return std::str::from_utf8(value).ok();
            }
        }
        start = end.saturating_add(1);
    }
    None
}

fn read_bounded_utf8(path: &Path, max_bytes: usize) -> Result<String, SecurityError> {
    let file = File::open(path).map_err(|err| {
        SecurityError::Io(format!("failed to open {}: {}", path.display(), err.kind()))
    })?;
    let meta = file.metadata().map_err(|err| {
        SecurityError::Io(format!("failed to stat {}: {}", path.display(), err.kind()))
    })?;
    if !meta.is_file() {
        return Err(SecurityError::InvalidConfig(format!(
            "auth file path is not a regular file: {}",
            path.display()
        )));
    }
    if meta.len() > max_bytes as u64 {
        return Err(SecurityError::AuthFileTooLarge { max_bytes });
    }
    let mut buf = Vec::new();
    file.take((max_bytes as u64).saturating_add(1))
        .read_to_end(&mut buf)
        .map_err(|err| {
            SecurityError::Io(format!("failed to read {}: {}", path.display(), err.kind()))
        })?;
    if buf.len() > max_bytes {
        zeroize_bytes(&mut buf);
        return Err(SecurityError::AuthFileTooLarge { max_bytes });
    }
    match String::from_utf8(buf) {
        Ok(s) => Ok(s),
        Err(err) => {
            let mut bytes = err.into_bytes();
            zeroize_bytes(&mut bytes);
            Err(SecurityError::AuthFileParse {
                line: 0,
                reason: "auth file must be valid UTF-8",
            })
        }
    }
}

/// Loads one or more X.509 certificates from a PEM file via `rustls-pki-types`.
pub fn load_certificates_from_pem_file(
    path: &Path,
) -> Result<Vec<CertificateDer<'static>>, SecurityError> {
    let mut certs = Vec::new();
    let iter = CertificateDer::pem_file_iter(path)
        .map_err(|err| SecurityError::Pem(format!("certificate file {}: {}", path.display(), sanitize_pem_error(&err))))?;
    for item in iter {
        let cert = item.map_err(|err| {
            SecurityError::Pem(format!(
                "invalid certificate PEM in {}: {}",
                path.display(),
                sanitize_pem_error(&err)
            ))
        })?;
        certs.push(cert);
    }
    if certs.is_empty() {
        return Err(SecurityError::Pem(format!(
            "no certificates found in {}",
            path.display()
        )));
    }
    Ok(certs)
}

/// Loads exactly one private key from a PEM file via `rustls-pki-types`.
pub fn load_private_key_from_pem_file(path: &Path) -> Result<PrivateKeyDer<'static>, SecurityError> {
    let mut iter = PrivateKeyDer::pem_file_iter(path).map_err(|err| {
        SecurityError::Pem(format!(
            "private key file {}: {}",
            path.display(),
            sanitize_pem_error(&err)
        ))
    })?;
    let key = iter
        .next()
        .ok_or_else(|| SecurityError::Pem(format!("no private key found in {}", path.display())))?
        .map_err(|err| {
            SecurityError::Pem(format!(
                "invalid private key PEM in {}: {}",
                path.display(),
                sanitize_pem_error(&err)
            ))
        })?;
    if iter.next().is_some() {
        return Err(SecurityError::Pem(format!(
            "expected exactly one private key in {}",
            path.display()
        )));
    }
    Ok(key)
}

/// Loads CA root certificates from a PEM file into a `rustls::RootCertStore`.
pub fn load_root_store_from_pem_file(path: &Path) -> Result<RootCertStore, SecurityError> {
    let certs = load_certificates_from_pem_file(path)?;
    let mut roots = RootCertStore::empty();
    let total = certs.len();
    let (added, ignored) = roots.add_parsable_certificates(certs);
    if added == 0 || ignored > 0 {
        return Err(SecurityError::Pem(format!(
            "CA bundle {} invalid (parsed {added}/{total} certificates)",
            path.display()
        )));
    }
    Ok(roots)
}

fn sanitize_pem_error(err: &rustls::pki_types::pem::Error) -> &'static str {
    use rustls::pki_types::pem::Error as PemErr;
    match err {
        PemErr::Io(_) => "I/O error",
        PemErr::NoItemsFound => "no PEM items found",
        PemErr::MissingSectionEnd { .. } => "missing PEM END marker",
        PemErr::IllegalSectionStart { .. } => "illegal PEM BEGIN marker",
        PemErr::Base64Decode(_) => "invalid base64 encoding",
        PemErr::SectionTooLarge => "PEM section too large",
        _ => "malformed PEM input",
    }
}

/// File paths used by [`TlsServerAcceptor::reload_from_files`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TlsServerFilePaths {
    pub cert_path: PathBuf,
    pub key_path: PathBuf,
    pub ca_cert_path: Option<PathBuf>,
}

/// Server-side TLS / mTLS configuration.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TlsServerConfig {
    pub cert_path: PathBuf,
    pub key_path: PathBuf,
    pub ca_cert_path: Option<PathBuf>,
    pub client_auth: TlsClientAuthMode,
    pub handshake_timeout_ms: u64,
    pub alpn_protocols: Vec<Vec<u8>>,
}

impl TlsServerConfig {
    pub fn new(
        cert_path: PathBuf,
        key_path: PathBuf,
        ca_cert_path: Option<PathBuf>,
        client_auth: TlsClientAuthMode,
        handshake_timeout_ms: u64,
    ) -> Result<Self, SecurityError> {
        let cfg = Self {
            cert_path,
            key_path,
            ca_cert_path,
            client_auth,
            handshake_timeout_ms,
            alpn_protocols: Vec::new(),
        };
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn with_alpn_protocols(mut self, alpn_protocols: Vec<Vec<u8>>) -> Self {
        self.alpn_protocols = alpn_protocols;
        self
    }

    pub fn validate(&self) -> Result<(), SecurityError> {
        validate_handshake_timeout_ms(self.handshake_timeout_ms)?;
        if matches!(
            self.client_auth,
            TlsClientAuthMode::Optional | TlsClientAuthMode::Require
        ) && self.ca_cert_path.is_none()
        {
            return Err(SecurityError::InvalidConfig(
                "tls_ca_cert is required when tls_client_auth is optional or require".to_string(),
            ));
        }
        Ok(())
    }

    pub fn handshake_timeout(&self) -> Result<Duration, SecurityError> {
        validate_handshake_timeout_ms(self.handshake_timeout_ms)
    }

    pub fn file_paths(&self) -> TlsServerFilePaths {
        TlsServerFilePaths {
            cert_path: self.cert_path.clone(),
            key_path: self.key_path.clone(),
            ca_cert_path: self.ca_cert_path.clone(),
        }
    }
}

/// Client-side TLS / mTLS configuration.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TlsClientConfig {
    pub ca_cert_path: Option<PathBuf>,
    pub cert_path: Option<PathBuf>,
    pub key_path: Option<PathBuf>,
    pub server_name: Option<String>,
    pub handshake_timeout_ms: u64,
    pub alpn_protocols: Vec<Vec<u8>>,
}

impl TlsClientConfig {
    pub fn new(
        ca_cert_path: Option<PathBuf>,
        cert_path: Option<PathBuf>,
        key_path: Option<PathBuf>,
        server_name: Option<String>,
        handshake_timeout_ms: u64,
    ) -> Result<Self, SecurityError> {
        let cfg = Self {
            ca_cert_path,
            cert_path,
            key_path,
            server_name,
            handshake_timeout_ms,
            alpn_protocols: Vec::new(),
        };
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn with_alpn_protocols(mut self, alpn_protocols: Vec<Vec<u8>>) -> Self {
        self.alpn_protocols = alpn_protocols;
        self
    }

    pub fn with_server_name(mut self, server_name: Option<String>) -> Self {
        self.server_name = server_name;
        self
    }

    pub fn validate(&self) -> Result<(), SecurityError> {
        validate_handshake_timeout_ms(self.handshake_timeout_ms)?;
        if self.cert_path.is_some() != self.key_path.is_some() {
            return Err(SecurityError::InvalidConfig(
                "tls_cert and tls_key must both be provided together".to_string(),
            ));
        }
        if self.ca_cert_path.is_none() {
            return Err(SecurityError::InvalidConfig(
                "tls_ca_cert is required to build a fail-closed TLS client".to_string(),
            ));
        }
        Ok(())
    }

    pub fn handshake_timeout(&self) -> Result<Duration, SecurityError> {
        validate_handshake_timeout_ms(self.handshake_timeout_ms)
    }
}

/// Raw server security CLI options validated fail-closed prior to binding listeners.
#[derive(Clone, Debug)]
pub struct SecurityOptionsInput<'a> {
    pub tls_cert: Option<&'a Path>,
    pub tls_key: Option<&'a Path>,
    pub tls_ca_cert: Option<&'a Path>,
    pub tls_client_auth: TlsClientAuthMode,
    pub tls_handshake_timeout_ms: u64,
    pub raft_peer_tls: bool,
    pub auth_tokens_file: Option<&'a Path>,
    pub require_auth: bool,
}

/// Validated runtime security objects constructed before any serving socket binds.
#[derive(Clone)]
pub struct ValidatedSecurityOptions {
    pub server_acceptor: Option<Arc<TlsServerAcceptor>>,
    pub raft_peer_acceptor: Option<Arc<TlsServerAcceptor>>,
    pub raft_peer_connector: Option<Arc<TlsClientConnector>>,
    pub auth_config: Option<Arc<AuthConfig>>,
    pub handshake_timeout: Duration,
    pub require_auth: bool,
}

impl fmt::Debug for ValidatedSecurityOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ValidatedSecurityOptions")
            .field("tls_enabled", &self.server_acceptor.is_some())
            .field("raft_peer_tls", &self.raft_peer_acceptor.is_some())
            .field("auth_configured", &self.auth_config.is_some())
            .field("handshake_timeout", &self.handshake_timeout)
            .field("require_auth", &self.require_auth)
            .finish()
    }
}

/// Validates all `homekv` TLS/mTLS/auth CLI flags fail-closed before binding traffic.
pub fn validate_security_options(
    input: &SecurityOptionsInput<'_>,
) -> Result<ValidatedSecurityOptions, SecurityError> {
    let handshake_timeout = validate_handshake_timeout_ms(input.tls_handshake_timeout_ms)?;

    if input.tls_cert.is_some() != input.tls_key.is_some() {
        return Err(SecurityError::InvalidConfig(
            "tls_cert and tls_key must both be provided together".to_string(),
        ));
    }
    if matches!(
        input.tls_client_auth,
        TlsClientAuthMode::Optional | TlsClientAuthMode::Require
    ) {
        if input.tls_ca_cert.is_none() {
            return Err(SecurityError::InvalidConfig(
                "tls_ca_cert is required when tls_client_auth is optional or require".to_string(),
            ));
        }
        if input.tls_cert.is_none() || input.tls_key.is_none() {
            return Err(SecurityError::InvalidConfig(
                "tls_cert and tls_key are required when tls_client_auth is optional or require"
                    .to_string(),
            ));
        }
    }
    if input.raft_peer_tls
        && (input.tls_cert.is_none() || input.tls_key.is_none() || input.tls_ca_cert.is_none())
    {
        return Err(SecurityError::InvalidConfig(
            "raft_peer_tls requires tls_cert, tls_key, and tls_ca_cert".to_string(),
        ));
    }

    let auth_config = match input.auth_tokens_file {
        Some(path) => Some(Arc::new(AuthConfig::from_file(path)?)),
        None => None,
    };

    if input.require_auth {
        let Some(auth) = &auth_config else {
            return Err(SecurityError::InvalidConfig(
                "require_auth requires auth_tokens_file".to_string(),
            ));
        };
        if auth.is_empty() {
            return Err(SecurityError::InvalidConfig(
                "require_auth requires at least one valid auth entry".to_string(),
            ));
        }
        if !auth.has_tokens() && input.tls_client_auth == TlsClientAuthMode::None {
            return Err(SecurityError::InvalidConfig(
                "auth_tokens_file has only mtls: entries while tls_client_auth is none".to_string(),
            ));
        }
    }

    let server_acceptor = match (input.tls_cert, input.tls_key) {
        (Some(cert), Some(key)) => {
            let cfg = TlsServerConfig::new(
                cert.to_path_buf(),
                key.to_path_buf(),
                input.tls_ca_cert.map(Path::to_path_buf),
                input.tls_client_auth,
                input.tls_handshake_timeout_ms,
            )?;
            Some(Arc::new(TlsServerAcceptor::from_config(&cfg)?))
        }
        _ => None,
    };

    let (raft_peer_acceptor, raft_peer_connector) = if input.raft_peer_tls {
        let cert = input.tls_cert.expect("checked above");
        let key = input.tls_key.expect("checked above");
        let ca = input.tls_ca_cert.expect("checked above");
        let peer_server_cfg = TlsServerConfig::new(
            cert.to_path_buf(),
            key.to_path_buf(),
            Some(ca.to_path_buf()),
            TlsClientAuthMode::Require,
            input.tls_handshake_timeout_ms,
        )?;
        let peer_client_cfg = TlsClientConfig::new(
            Some(ca.to_path_buf()),
            Some(cert.to_path_buf()),
            Some(key.to_path_buf()),
            None,
            input.tls_handshake_timeout_ms,
        )?;
        (
            Some(Arc::new(TlsServerAcceptor::from_config(&peer_server_cfg)?)),
            Some(Arc::new(TlsClientConnector::from_config(&peer_client_cfg)?)),
        )
    } else {
        (None, None)
    };

    Ok(ValidatedSecurityOptions {
        server_acceptor,
        raft_peer_acceptor,
        raft_peer_connector,
        auth_config,
        handshake_timeout,
        require_auth: input.require_auth,
    })
}

fn build_rustls_server_config(
    paths: &TlsServerFilePaths,
    client_auth: TlsClientAuthMode,
    alpn_protocols: &[Vec<u8>],
) -> Result<Arc<ServerConfig>, SecurityError> {
    let certs = load_certificates_from_pem_file(&paths.cert_path)?;
    let key = load_private_key_from_pem_file(&paths.key_path)?;
    let provider = ring_provider();
    let builder = ServerConfig::builder_with_provider(provider.clone())
        .with_protocol_versions(TLS_PROTOCOL_VERSIONS)
        .map_err(|err| SecurityError::Tls(err.to_string()))?;

    let mut cfg = match client_auth {
        TlsClientAuthMode::None => builder
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .map_err(|err| SecurityError::Tls(err.to_string()))?,
        TlsClientAuthMode::Optional => {
            let ca_path = paths.ca_cert_path.as_deref().ok_or_else(|| {
                SecurityError::InvalidConfig(
                    "tls_ca_cert is required for tls_client_auth=optional".to_string(),
                )
            })?;
            let roots = load_root_store_from_pem_file(ca_path)?;
            let verifier = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider)
                .allow_unauthenticated()
                .build()
                .map_err(|err| SecurityError::Tls(err.to_string()))?;
            builder
                .with_client_cert_verifier(verifier)
                .with_single_cert(certs, key)
                .map_err(|err| SecurityError::Tls(err.to_string()))?
        }
        TlsClientAuthMode::Require => {
            let ca_path = paths.ca_cert_path.as_deref().ok_or_else(|| {
                SecurityError::InvalidConfig(
                    "tls_ca_cert is required for tls_client_auth=require".to_string(),
                )
            })?;
            let roots = load_root_store_from_pem_file(ca_path)?;
            let verifier = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider)
                .build()
                .map_err(|err| SecurityError::Tls(err.to_string()))?;
            builder
                .with_client_cert_verifier(verifier)
                .with_single_cert(certs, key)
                .map_err(|err| SecurityError::Tls(err.to_string()))?
        }
    };
    cfg.alpn_protocols = alpn_protocols.to_vec();
    Ok(Arc::new(cfg))
}

fn build_rustls_client_config(cfg: &TlsClientConfig) -> Result<Arc<ClientConfig>, SecurityError> {
    cfg.validate()?;
    let ca_path = cfg.ca_cert_path.as_deref().expect("validated above");
    let roots = load_root_store_from_pem_file(ca_path)?;
    let provider = ring_provider();
    let builder = ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(TLS_PROTOCOL_VERSIONS)
        .map_err(|err| SecurityError::Tls(err.to_string()))?
        .with_root_certificates(roots);

    let mut client_cfg = match (&cfg.cert_path, &cfg.key_path) {
        (Some(cert_path), Some(key_path)) => {
            let certs = load_certificates_from_pem_file(cert_path)?;
            let key = load_private_key_from_pem_file(key_path)?;
            builder
                .with_client_auth_cert(certs, key)
                .map_err(|err| SecurityError::Tls(err.to_string()))?
        }
        (None, None) => builder.with_no_client_auth(),
        _ => {
            return Err(SecurityError::InvalidConfig(
                "tls_cert and tls_key must both be provided together".to_string(),
            ));
        }
    };
    client_cfg.alpn_protocols = cfg.alpn_protocols.clone();
    Ok(Arc::new(client_cfg))
}

/// Thread-safe server TLS acceptor supporting atomic zero-downtime cert rotation.
#[derive(Clone)]
pub struct TlsServerAcceptor {
    config: Arc<RwLock<Arc<ServerConfig>>>,
    client_auth: TlsClientAuthMode,
    handshake_timeout: Duration,
    alpn_protocols: Vec<Vec<u8>>,
    paths: Option<TlsServerFilePaths>,
}

impl fmt::Debug for TlsServerAcceptor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TlsServerAcceptor")
            .field("client_auth", &self.client_auth)
            .field("handshake_timeout", &self.handshake_timeout)
            .field("alpn_count", &self.alpn_protocols.len())
            .field("paths", &self.paths)
            .finish()
    }
}

impl TlsServerAcceptor {
    /// Builds an acceptor from validated PEM paths and mTLS policy.
    pub fn from_config(config: &TlsServerConfig) -> Result<Self, SecurityError> {
        config.validate()?;
        let paths = config.file_paths();
        let server_cfg =
            build_rustls_server_config(&paths, config.client_auth, &config.alpn_protocols)?;
        Ok(Self {
            config: Arc::new(RwLock::new(server_cfg)),
            client_auth: config.client_auth,
            handshake_timeout: config.handshake_timeout()?,
            alpn_protocols: config.alpn_protocols.clone(),
            paths: Some(paths),
        })
    }

    /// Constructs an acceptor directly from an already-built `rustls::ServerConfig`.
    pub fn from_server_config(
        server_config: Arc<ServerConfig>,
        client_auth: TlsClientAuthMode,
        handshake_timeout: Duration,
        paths: Option<TlsServerFilePaths>,
    ) -> Result<Self, SecurityError> {
        let handshake_timeout = validate_handshake_timeout(handshake_timeout)?;
        let alpn_protocols = server_config.alpn_protocols.clone();
        Ok(Self {
            config: Arc::new(RwLock::new(server_config)),
            client_auth,
            handshake_timeout,
            alpn_protocols,
            paths,
        })
    }

    pub fn client_auth(&self) -> TlsClientAuthMode {
        self.client_auth
    }

    pub fn handshake_timeout(&self) -> Duration {
        self.handshake_timeout
    }

    /// Returns a cloned snapshot of the active `Arc<rustls::ServerConfig>`.
    ///
    /// Releases the read lock immediately so it is never held across `.await`.
    pub fn current_config(&self) -> Arc<ServerConfig> {
        self.config
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Atomically reloads certificate, private key, and optional CA bundle from disk.
    ///
    /// If any file is missing, unreadable, malformed, or mismatched, this returns
    /// an error and preserves the last known-good `Arc<ServerConfig>`.
    ///
    /// **Async runtime note**: callers running inside Tokio (such as a `SIGHUP`
    /// poll task) should invoke this method inside `tokio::task::spawn_blocking`
    /// so synchronous PEM file I/O does not block an async worker thread.
    pub fn reload_from_files(&self) -> Result<(), SecurityError> {
        let paths = self.paths.as_ref().ok_or_else(|| {
            SecurityError::InvalidConfig("no PEM file paths configured for TLS reload".to_string())
        })?;
        let new_cfg = build_rustls_server_config(paths, self.client_auth, &self.alpn_protocols)?;
        let mut guard = self
            .config
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = new_cfg;
        Ok(())
    }

    /// Accepts and completes a server-side TLS handshake bounded by `handshake_timeout`.
    pub async fn accept<S>(
        &self,
        stream: S,
    ) -> Result<(RustlsAsyncStream<S>, Option<PeerIdentity>), SecurityError>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send,
    {
        let cfg = self.current_config();
        let tls_stream =
            RustlsAsyncStream::accept_with_config(stream, cfg, self.handshake_timeout).await?;
        let identity = tls_stream.peer_identity()?;
        if self.client_auth == TlsClientAuthMode::Require && identity.is_none() {
            return Err(SecurityError::Unauthenticated(
                "missing verified client certificate",
            ));
        }
        Ok((tls_stream, identity))
    }

    /// Enables `TCP_NODELAY = true` and performs [`Self::accept`].
    pub async fn accept_tcp(
        &self,
        stream: TcpStream,
    ) -> Result<(RustlsAsyncStream<TcpStream>, Option<PeerIdentity>), SecurityError> {
        set_tcp_nodelay(&stream)
            .map_err(|err| SecurityError::Io(format!("failed to set TCP_NODELAY: {}", err.kind())))?;
        self.accept(stream).await
    }
}

/// Thread-safe client TLS connector enforcing TLS 1.3/1.2 and bounded handshakes.
#[derive(Clone)]
pub struct TlsClientConnector {
    config: Arc<ClientConfig>,
    handshake_timeout: Duration,
    default_server_name: Option<String>,
}

impl fmt::Debug for TlsClientConnector {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TlsClientConnector")
            .field("handshake_timeout", &self.handshake_timeout)
            .field("default_server_name", &self.default_server_name)
            .finish()
    }
}

impl TlsClientConnector {
    pub fn from_config(config: &TlsClientConfig) -> Result<Self, SecurityError> {
        let client_cfg = build_rustls_client_config(config)?;
        Ok(Self {
            config: client_cfg,
            handshake_timeout: config.handshake_timeout()?,
            default_server_name: config.server_name.clone(),
        })
    }

    pub fn from_client_config(
        client_config: Arc<ClientConfig>,
        handshake_timeout: Duration,
        default_server_name: Option<String>,
    ) -> Result<Self, SecurityError> {
        let handshake_timeout = validate_handshake_timeout(handshake_timeout)?;
        Ok(Self {
            config: client_config,
            handshake_timeout,
            default_server_name,
        })
    }

    pub fn handshake_timeout(&self) -> Duration {
        self.handshake_timeout
    }

    pub fn default_server_name(&self) -> Option<&str> {
        self.default_server_name.as_deref()
    }

    /// Runs a bounded TLS client handshake over any async stream.
    pub async fn connect_stream<S>(
        &self,
        stream: S,
        server_name: &str,
    ) -> Result<RustlsAsyncStream<S>, SecurityError>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send,
    {
        let parsed = parse_server_name(server_name)?;
        RustlsAsyncStream::connect_with_config(
            stream,
            self.config.clone(),
            parsed,
            self.handshake_timeout,
        )
        .await
    }

    /// Enables `TCP_NODELAY = true` and runs [`Self::connect_stream`].
    pub async fn connect_tcp(
        &self,
        stream: TcpStream,
        server_name: &str,
    ) -> Result<RustlsAsyncStream<TcpStream>, SecurityError> {
        set_tcp_nodelay(&stream)
            .map_err(|err| SecurityError::Io(format!("failed to set TCP_NODELAY: {}", err.kind())))?;
        self.connect_stream(stream, server_name).await
    }

    /// Connects a TCP socket to `addr` (`TCP_NODELAY = true`) and completes a bounded TLS handshake.
    pub async fn connect(
        &self,
        addr: &str,
        server_name_override: Option<&str>,
    ) -> Result<RustlsAsyncStream<TcpStream>, SecurityError> {
        let server_name = server_name_override
            .or(self.default_server_name.as_deref())
            .unwrap_or(extract_endpoint_host(addr)?);
        let timeout_ms = self.handshake_timeout.as_millis() as u64;
        let tcp = tokio::time::timeout(self.handshake_timeout, TcpStream::connect(addr))
            .await
            .map_err(|_| SecurityError::HandshakeTimeout { timeout_ms })?
            .map_err(|err| SecurityError::Io(format!("TCP connect failed: {}", err.kind())))?;
        self.connect_tcp(tcp, server_name).await
    }
}

/// Parses a DNS name or IP address (optionally bracketed IPv6) into a `ServerName`.
pub fn parse_server_name(host: &str) -> Result<ServerName<'static>, SecurityError> {
    let stripped = host
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(host);
    if stripped.is_empty() {
        return Err(SecurityError::InvalidConfig(
            "TLS server name must not be empty".to_string(),
        ));
    }
    ServerName::try_from(stripped.to_string()).map_err(|_| {
        SecurityError::InvalidConfig("invalid TLS server name (expected DNS name or IP)".to_string())
    })
}

/// Extracts the host portion from `host:port`, `[ipv6]:port`, or bare `host`.
pub fn extract_endpoint_host(endpoint: &str) -> Result<&str, SecurityError> {
    let trimmed = endpoint.trim();
    if trimmed.is_empty() {
        return Err(SecurityError::InvalidConfig(
            "endpoint must not be empty".to_string(),
        ));
    }
    let host = if let Some(rest) = trimmed.strip_prefix('[') {
        let end = rest.find(']').ok_or_else(|| {
            SecurityError::InvalidConfig("unclosed IPv6 bracket in endpoint".to_string())
        })?;
        &rest[..end]
    } else if let Some((h, port)) = trimmed.rsplit_once(':') {
        if port.contains(':') {
            trimmed
        } else {
            h
        }
    } else {
        trimmed
    };
    if host.is_empty() {
        return Err(SecurityError::InvalidConfig(
            "endpoint host must not be empty".to_string(),
        ));
    }
    Ok(host)
}

/// Low-overhead async TLS stream over `rustls::Connection` with fixed 64 KiB staging buffers.
pub struct RustlsAsyncStream<S> {
    io: S,
    conn: Connection,
    read_buf: Box<[u8]>,
    read_pos: usize,
    read_len: usize,
    write_buf: Box<[u8]>,
    write_pos: usize,
    write_len: usize,
    eof_received: bool,
    io_eof: bool,
    shutdown_sent: bool,
}

enum ReadFill {
    Progress,
    IoEof,
    NeedDrainPlaintext,
}

struct SliceWriter<'a> {
    buf: &'a mut [u8],
    len: usize,
}

impl Write for SliceWriter<'_> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let avail = self.buf.len().saturating_sub(self.len);
        let n = avail.min(data.len());
        self.buf[self.len..self.len + n].copy_from_slice(&data[..n]);
        self.len += n;
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<S> RustlsAsyncStream<S>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    fn new(io: S, mut conn: Connection) -> Self {
        conn.set_buffer_limit(Some(DEFAULT_TLS_IO_BUFFER_BYTES));
        Self {
            io,
            conn,
            read_buf: vec![0u8; DEFAULT_TLS_IO_BUFFER_BYTES].into_boxed_slice(),
            read_pos: 0,
            read_len: 0,
            write_buf: vec![0u8; DEFAULT_TLS_IO_BUFFER_BYTES].into_boxed_slice(),
            write_pos: 0,
            write_len: 0,
            eof_received: false,
            io_eof: false,
            shutdown_sent: false,
        }
    }

    /// Drives a bounded server-side TLS handshake using the provided `rustls::ServerConfig`.
    pub async fn accept_with_config(
        io: S,
        config: Arc<ServerConfig>,
        handshake_timeout: Duration,
    ) -> Result<Self, SecurityError> {
        let timeout_ms = validate_handshake_timeout(handshake_timeout)?.as_millis() as u64;
        let server_conn =
            ServerConnection::new(config).map_err(|err| SecurityError::Tls(err.to_string()))?;
        let mut stream = Self::new(io, Connection::Server(server_conn));
        tokio::time::timeout(handshake_timeout, stream.complete_handshake())
            .await
            .map_err(|_| SecurityError::HandshakeTimeout { timeout_ms })?
            .map_err(|err| SecurityError::Tls(err.to_string()))?;
        Ok(stream)
    }

    /// Drives a bounded client-side TLS handshake using the provided `rustls::ClientConfig`.
    pub async fn connect_with_config(
        io: S,
        config: Arc<ClientConfig>,
        server_name: ServerName<'static>,
        handshake_timeout: Duration,
    ) -> Result<Self, SecurityError> {
        let timeout_ms = validate_handshake_timeout(handshake_timeout)?.as_millis() as u64;
        let client_conn = ClientConnection::new(config, server_name)
            .map_err(|err| SecurityError::Tls(err.to_string()))?;
        let mut stream = Self::new(io, Connection::Client(client_conn));
        tokio::time::timeout(handshake_timeout, stream.complete_handshake())
            .await
            .map_err(|_| SecurityError::HandshakeTimeout { timeout_ms })?
            .map_err(|err| SecurityError::Tls(err.to_string()))?;
        Ok(stream)
    }

    /// Returns the validated peer certificate chain, if any was negotiated.
    pub fn peer_certificates(&self) -> Option<&[CertificateDer<'_>]> {
        self.conn.peer_certificates()
    }

    /// Returns the negotiated ALPN protocol, if any.
    pub fn alpn_protocol(&self) -> Option<&[u8]> {
        self.conn.alpn_protocol()
    }

    /// Returns the negotiated TLS protocol version (`TLSv1_3` or `TLSv1_2`).
    pub fn protocol_version(&self) -> Option<ProtocolVersion> {
        self.conn.protocol_version()
    }

    /// Extracts CN and SAN identities from the validated leaf peer certificate.
    pub fn peer_identity(&self) -> Result<Option<PeerIdentity>, SecurityError> {
        let Some(certs) = self.peer_certificates() else {
            return Ok(None);
        };
        let Some(leaf) = certs.first() else {
            return Ok(None);
        };
        extract_peer_identity_from_der(leaf.as_ref()).map(Some)
    }

    /// Returns `(read_buf_len, write_buf_len)` staging buffer sizes in bytes.
    pub fn io_buffer_sizes(&self) -> (usize, usize) {
        (self.read_buf.len(), self.write_buf.len())
    }

    pub fn get_ref(&self) -> &S {
        &self.io
    }

    pub fn get_mut(&mut self) -> &mut S {
        &mut self.io
    }

    pub fn into_inner(self) -> S {
        self.io
    }

    pub fn split(self) -> (ReadHalf<Self>, WriteHalf<Self>) {
        tokio::io::split(self)
    }

    async fn complete_handshake(&mut self) -> io::Result<()> {
        std::future::poll_fn(|cx| self.poll_handshake(cx)).await
    }

    fn poll_handshake(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        loop {
            let write_pending = if self.write_pos < self.write_len || self.conn.wants_write() {
                match self.poll_drain_write(cx) {
                    Poll::Ready(Ok(())) => false,
                    Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
                    Poll::Pending => true,
                }
            } else {
                false
            };

            if !self.conn.is_handshaking() {
                return if write_pending {
                    Poll::Pending
                } else {
                    Poll::Ready(Ok(()))
                };
            }

            if self.conn.wants_read() || self.read_pos < self.read_len {
                match self.poll_fill_read(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
                    Poll::Ready(Ok(ReadFill::IoEof)) => {
                        return Poll::Ready(Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "peer closed connection during TLS handshake",
                        )));
                    }
                    Poll::Ready(Ok(ReadFill::NeedDrainPlaintext)) => {
                        return Poll::Ready(Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "TLS plaintext buffer full during handshake",
                        )));
                    }
                    Poll::Ready(Ok(ReadFill::Progress)) => {
                        if let Err(err) = self.process_packets_best_effort_alert(cx) {
                            return Poll::Ready(Err(err));
                        }
                        continue;
                    }
                }
            }

            if write_pending {
                return Poll::Pending;
            }

            if let Err(err) = self.process_packets_best_effort_alert(cx) {
                return Poll::Ready(Err(err));
            }
            if self.conn.is_handshaking() && !self.conn.wants_read() && !self.conn.wants_write() {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "TLS handshake stalled without pending I/O",
                )));
            }
        }
    }

    fn poll_drain_write(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        loop {
            if self.write_pos < self.write_len {
                match Pin::new(&mut self.io)
                    .poll_write(cx, &self.write_buf[self.write_pos..self.write_len])
                {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
                    Poll::Ready(Ok(0)) => {
                        return Poll::Ready(Err(io::Error::new(
                            io::ErrorKind::WriteZero,
                            "underlying transport wrote 0 bytes during TLS write",
                        )));
                    }
                    Poll::Ready(Ok(n)) => {
                        self.write_pos += n;
                        if self.write_pos == self.write_len {
                            self.write_pos = 0;
                            self.write_len = 0;
                        }
                        continue;
                    }
                }
            }

            if !self.conn.wants_write() {
                return Poll::Ready(Ok(()));
            }

            let mut writer = SliceWriter {
                buf: &mut self.write_buf,
                len: 0,
            };
            let written = self.conn.write_tls(&mut writer)?;
            if written == 0 {
                return Poll::Ready(Ok(()));
            }
            self.write_pos = 0;
            self.write_len = written;
        }
    }

    fn poll_fill_read(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<ReadFill>> {
        if self.read_pos < self.read_len {
            let mut cursor = io::Cursor::new(&self.read_buf[self.read_pos..self.read_len]);
            match self.conn.read_tls(&mut cursor) {
                Ok(0) => {
                    self.read_pos = 0;
                    self.read_len = 0;
                }
                Ok(n) => {
                    self.read_pos += n;
                    if self.read_pos == self.read_len {
                        self.read_pos = 0;
                        self.read_len = 0;
                    }
                    return Poll::Ready(Ok(ReadFill::Progress));
                }
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                    return Poll::Ready(Ok(ReadFill::NeedDrainPlaintext));
                }
                Err(err) => return Poll::Ready(Err(err)),
            }
        }

        let mut rb = ReadBuf::new(&mut self.read_buf);
        match Pin::new(&mut self.io).poll_read(cx, &mut rb) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(err)) => Poll::Ready(Err(err)),
            Poll::Ready(Ok(())) => {
                let filled = rb.filled().len();
                if filled == 0 {
                    self.io_eof = true;
                    return Poll::Ready(Ok(ReadFill::IoEof));
                }
                self.read_pos = 0;
                self.read_len = filled;
                let mut cursor = io::Cursor::new(&self.read_buf[..self.read_len]);
                match self.conn.read_tls(&mut cursor) {
                    Ok(n) => {
                        self.read_pos = n;
                        if self.read_pos == self.read_len {
                            self.read_pos = 0;
                            self.read_len = 0;
                        }
                        Poll::Ready(Ok(ReadFill::Progress))
                    }
                    Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                        Poll::Ready(Ok(ReadFill::NeedDrainPlaintext))
                    }
                    Err(err) => Poll::Ready(Err(err)),
                }
            }
        }
    }

    fn process_packets_best_effort_alert(&mut self, cx: &mut Context<'_>) -> io::Result<()> {
        match self.conn.process_new_packets() {
            Ok(io_state) => {
                if io_state.peer_has_closed() {
                    self.eof_received = true;
                }
                Ok(())
            }
            Err(err) => {
                let _ = self.poll_drain_write(cx);
                Err(io::Error::new(io::ErrorKind::InvalidData, err.to_string()))
            }
        }
    }
}

impl<S> AsyncRead for RustlsAsyncStream<S>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }

        loop {
            match this.conn.reader().read(buf.initialize_unfilled()) {
                Ok(0) => {
                    if this.eof_received {
                        return Poll::Ready(Ok(()));
                    }
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "TLS peer closed connection without close_notify",
                    )));
                }
                Ok(n) => {
                    buf.advance(n);
                    return Poll::Ready(Ok(()));
                }
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {}
                Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => {
                    if this.eof_received {
                        return Poll::Ready(Ok(()));
                    }
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "TLS peer closed connection without close_notify",
                    )));
                }
                Err(err) => return Poll::Ready(Err(err)),
            }

            let write_pending = if this.write_pos < this.write_len || this.conn.wants_write() {
                match this.poll_drain_write(cx) {
                    Poll::Ready(Ok(())) => false,
                    Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
                    Poll::Pending => true,
                }
            } else {
                false
            };

            if this.eof_received {
                return Poll::Ready(Ok(()));
            }
            if this.io_eof {
                if this.read_pos < this.read_len {
                    let mut cursor = io::Cursor::new(&this.read_buf[this.read_pos..this.read_len]);
                    if let Ok(n) = this.conn.read_tls(&mut cursor) {
                        this.read_pos += n;
                        if this.read_pos == this.read_len {
                            this.read_pos = 0;
                            this.read_len = 0;
                        }
                        if let Err(err) = this.process_packets_best_effort_alert(cx) {
                            return Poll::Ready(Err(err));
                        }
                        continue;
                    }
                }
                return if this.eof_received {
                    Poll::Ready(Ok(()))
                } else {
                    Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "TLS peer closed connection without close_notify",
                    )))
                };
            }

            match this.poll_fill_read(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
                Poll::Ready(Ok(ReadFill::IoEof)) => continue,
                Poll::Ready(Ok(ReadFill::NeedDrainPlaintext)) => {
                    if let Err(err) = this.process_packets_best_effort_alert(cx) {
                        return Poll::Ready(Err(err));
                    }
                    if write_pending {
                        return Poll::Pending;
                    }
                    continue;
                }
                Poll::Ready(Ok(ReadFill::Progress)) => {
                    if let Err(err) = this.process_packets_best_effort_alert(cx) {
                        return Poll::Ready(Err(err));
                    }
                    continue;
                }
            }
        }
    }
}

impl<S> AsyncWrite for RustlsAsyncStream<S>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        if buf.is_empty() {
            return Poll::Ready(Ok(0));
        }

        // Drain previously queued ciphertext first to keep memory bounded under backpressure.
        if this.write_pos < this.write_len || this.conn.wants_write() {
            match this.poll_drain_write(cx) {
                Poll::Ready(Ok(())) => {}
                Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
                Poll::Pending => return Poll::Pending,
            }
        }

        let accepted = this.conn.writer().write(buf)?;
        // Drive `write_tls` immediately so callers using `write_all` without an explicit
        // `flush()` still emit encrypted frames promptly. If the socket returns `Pending`,
        // we MUST still return `Ready(Ok(accepted))` because `accepted` bytes are already
        // queued inside `rustls`; returning `Pending` would duplicate them on retry.
        match this.poll_drain_write(cx) {
            Poll::Ready(Ok(())) | Poll::Pending => Poll::Ready(Ok(accepted)),
            Poll::Ready(Err(err)) => Poll::Ready(Err(err)),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        match this.poll_drain_write(cx) {
            Poll::Ready(Ok(())) => Pin::new(&mut this.io).poll_flush(cx),
            other => other,
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if !this.shutdown_sent {
            this.conn.send_close_notify();
            this.shutdown_sent = true;
        }
        match this.poll_drain_write(cx) {
            Poll::Ready(Ok(())) => Pin::new(&mut this.io).poll_shutdown(cx),
            other => other,
        }
    }
}

/// Replay wrapper used after peeking a non-`"HSAU"` 4-byte prefix (e.g. `"HK..."`)
/// on an mTLS-authenticated Compact Data Plane connection.
pub struct AuthenticatedPrefixStream<S> {
    inner: S,
    prefix: [u8; 4],
    pos: usize,
    len: usize,
}

impl<S> AuthenticatedPrefixStream<S> {
    pub fn new(inner: S, replay_prefix: Option<[u8; 4]>) -> Self {
        match replay_prefix {
            Some(prefix) => Self {
                inner,
                prefix,
                pos: 0,
                len: 4,
            },
            None => Self {
                inner,
                prefix: [0u8; 4],
                pos: 0,
                len: 0,
            },
        }
    }

    pub fn replayed_len(&self) -> usize {
        self.len.saturating_sub(self.pos)
    }

    pub fn get_ref(&self) -> &S {
        &self.inner
    }

    pub fn get_mut(&mut self) -> &mut S {
        &mut self.inner
    }

    pub fn into_inner(self) -> S {
        self.inner
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for AuthenticatedPrefixStream<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if this.pos < this.len {
            let n = (this.len - this.pos).min(buf.remaining());
            buf.put_slice(&this.prefix[this.pos..this.pos + n]);
            this.pos += n;
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut this.inner).poll_read(cx, buf)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for AuthenticatedPrefixStream<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

/// Result of per-connection `"HSAU"` v1 or mTLS session authentication.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SessionAuthOutcome {
    pub role: PrincipalRole,
    pub replay_prefix: Option<[u8; 4]>,
    pub used_hsau: bool,
}

/// Sends the `"HSAU"` v1 bearer-token session-auth preamble once at connection open.
pub async fn write_hsau_client_preamble<S>(
    stream: &mut S,
    token: &RedactedToken,
    timeout: Duration,
) -> Result<PrincipalRole, SecurityError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let timeout = validate_handshake_timeout(timeout)?;
    let timeout_ms = timeout.as_millis() as u64;
    tokio::time::timeout(timeout, async {
        let token_bytes = token.expose_secret();
        let token_len = token_bytes.len();
        if !(MIN_AUTH_TOKEN_BYTES..=MAX_AUTH_TOKEN_BYTES).contains(&token_len) {
            return Err(SecurityError::Protocol("invalid HSAU token length"));
        }
        let mut header = [0u8; HSAU_HEADER_LEN];
        header[0..4].copy_from_slice(&HSAU_MAGIC);
        header[4] = HSAU_VERSION;
        header[5] = HSAU_RESERVED;
        header[6..8].copy_from_slice(&(token_len as u16).to_be_bytes());
        stream
            .write_all(&header)
            .await
            .map_err(|err| SecurityError::Io(format!("HSAU header write failed: {}", err.kind())))?;
        stream
            .write_all(token_bytes)
            .await
            .map_err(|err| SecurityError::Io(format!("HSAU token write failed: {}", err.kind())))?;
        stream
            .flush()
            .await
            .map_err(|err| SecurityError::Io(format!("HSAU flush failed: {}", err.kind())))?;

        let mut resp = [0u8; HSAU_RESP_LEN];
        stream
            .read_exact(&mut resp)
            .await
            .map_err(|err| SecurityError::Io(format!("HSAU response read failed: {}", err.kind())))?;
        if resp[0..2] != HSAU_RESP_MAGIC {
            return Err(SecurityError::Protocol("invalid HSAU response magic"));
        }
        match resp[2] {
            HSAU_STATUS_OK => PrincipalRole::try_from_u8(resp[3])
                .ok_or(SecurityError::Protocol("invalid HSAU role byte")),
            HSAU_STATUS_UNAUTHORIZED => Err(SecurityError::Unauthenticated("HSAU token rejected")),
            HSAU_STATUS_FORBIDDEN => Err(SecurityError::Unauthenticated("HSAU access forbidden")),
            _ => Err(SecurityError::Protocol("unknown HSAU status byte")),
        }
    })
    .await
    .map_err(|_| SecurityError::HandshakeTimeout { timeout_ms })?
}

/// Peeks the first 4 bytes of an inbound Compact Data Plane connection (bounded by
/// `timeout`) and authenticates either `"HSAU"` v1 bearer-token preamble or a
/// verified mTLS `peer_identity`.
///
/// If an explicit `"HSAU"` prefix is sent, authentication fails closed without
/// falling back to `peer_identity`. For non-`"HSAU"` traffic on verified mTLS
/// connections, the peeked 4 bytes are returned in `replay_prefix` for wrapping
/// with [`AuthenticatedPrefixStream`].
pub async fn peek_and_authenticate_connection<S>(
    stream: &mut S,
    auth: &AuthConfig,
    peer_identity: Option<&PeerIdentity>,
    timeout: Duration,
) -> Result<SessionAuthOutcome, SecurityError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let timeout = validate_handshake_timeout(timeout)?;
    let timeout_ms = timeout.as_millis() as u64;
    tokio::time::timeout(timeout, async {
        let mut prefix = [0u8; 4];
        stream.read_exact(&mut prefix).await.map_err(|err| {
            if err.kind() == io::ErrorKind::UnexpectedEof {
                SecurityError::Unauthenticated("connection closed before authentication")
            } else {
                SecurityError::Io(format!("auth prefix read failed: {}", err.kind()))
            }
        })?;

        if prefix != HSAU_MAGIC {
            let Some(identity) = peer_identity else {
                return Err(SecurityError::Unauthenticated(
                    "missing HSAU preamble or verified mTLS identity",
                ));
            };
            let role = auth.authenticate_peer_identity(identity)?;
            return Ok(SessionAuthOutcome {
                role,
                replay_prefix: Some(prefix),
                used_hsau: false,
            });
        }

        let mut rest = [0u8; 4];
        stream
            .read_exact(&mut rest)
            .await
            .map_err(|err| SecurityError::Io(format!("HSAU header read failed: {}", err.kind())))?;
        let version = rest[0];
        let reserved = rest[1];
        let token_len = usize::from(u16::from_be_bytes([rest[2], rest[3]]));
        if version != HSAU_VERSION
            || reserved != HSAU_RESERVED
            || !(MIN_AUTH_TOKEN_BYTES..=MAX_AUTH_TOKEN_BYTES).contains(&token_len)
        {
            let _ = write_hsau_response(stream, HSAU_STATUS_UNAUTHORIZED, 0).await;
            return Err(SecurityError::Protocol("malformed HSAU preamble header"));
        }

        let mut token_buf = [0u8; MAX_AUTH_TOKEN_BYTES];
        if let Err(err) = stream.read_exact(&mut token_buf[..token_len]).await {
            zeroize_bytes(&mut token_buf);
            let _ = write_hsau_response(stream, HSAU_STATUS_UNAUTHORIZED, 0).await;
            return Err(SecurityError::Io(format!(
                "HSAU token read failed: {}",
                err.kind()
            )));
        }

        let auth_result = auth.authenticate_token(&token_buf[..token_len]);
        zeroize_bytes(&mut token_buf);

        match auth_result {
            Ok(role) => {
                write_hsau_response(stream, HSAU_STATUS_OK, role.as_u8()).await?;
                Ok(SessionAuthOutcome {
                    role,
                    replay_prefix: None,
                    used_hsau: true,
                })
            }
            Err(err) => {
                let _ = write_hsau_response(stream, HSAU_STATUS_UNAUTHORIZED, 0).await;
                Err(err)
            }
        }
    })
    .await
    .map_err(|_| SecurityError::HandshakeTimeout { timeout_ms })?
}

async fn write_hsau_response<S: AsyncWrite + Unpin>(
    stream: &mut S,
    status: u8,
    role_byte: u8,
) -> Result<(), SecurityError> {
    let frame = [HSAU_RESP_MAGIC[0], HSAU_RESP_MAGIC[1], status, role_byte];
    stream
        .write_all(&frame)
        .await
        .map_err(|err| SecurityError::Io(format!("HSAU response write failed: {}", err.kind())))?;
    stream
        .flush()
        .await
        .map_err(|err| SecurityError::Io(format!("HSAU response flush failed: {}", err.kind())))?;
    Ok(())
}

/// Zero-crypto per-connection RBAC wrapper around any [`RequestHandlerV2`].
pub struct AuthorizedDataPlaneHandler<H> {
    inner: Arc<H>,
    role: PrincipalRole,
}

impl<H> AuthorizedDataPlaneHandler<H> {
    pub fn new(inner: Arc<H>, role: PrincipalRole) -> Self {
        Self { inner, role }
    }

    pub fn role(&self) -> PrincipalRole {
        self.role
    }
}

#[async_trait]
impl<H: RequestHandlerV2> RequestHandlerV2 for AuthorizedDataPlaneHandler<H> {
    fn try_handle_v2_fast(&self, request: RequestV2) -> Result<HandlerResponseV2, RequestV2> {
        if !self
            .role
            .allows(AuthConfig::role_for_v2_payload(&request.payload))
        {
            return Ok(HandlerResponseV2::domain_error(DataError::InvalidArgument(
                "permission denied".to_string(),
            )));
        }
        self.inner.try_handle_v2_fast(request)
    }

    async fn handle_v2(&self, request: RequestV2) -> HandlerResponseV2 {
        if !self
            .role
            .allows(AuthConfig::role_for_v2_payload(&request.payload))
        {
            return HandlerResponseV2::domain_error(DataError::InvalidArgument(
                "permission denied".to_string(),
            ));
        }
        self.inner.handle_v2(request).await
    }

    async fn handle_v1(&self, request: Request) -> HandlerResponse {
        if !self.role.allows(AuthConfig::role_for_v1_request(&request)) {
            return HandlerResponse::new(Status::MalformedRequest, Vec::new());
        }
        self.inner.handle_v1(request).await
    }
}

/// Client transport implementing [`ClientTransport`] for `HomeKvClient::with_transport`
/// without modifying `src/client.rs`.
pub struct TlsClientTransport {
    connector: Option<Arc<TlsClientConnector>>,
    server_name_override: Option<String>,
    auth_token: Option<RedactedToken>,
    handshake_timeout: Duration,
}

impl fmt::Debug for TlsClientTransport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TlsClientTransport")
            .field("tls_enabled", &self.connector.is_some())
            .field("server_name_override", &self.server_name_override)
            .field("auth_token", &self.auth_token.as_ref().map(|_| "<redacted>"))
            .field("handshake_timeout", &self.handshake_timeout)
            .finish()
    }
}

impl TlsClientTransport {
    pub fn new(
        connector: Option<Arc<TlsClientConnector>>,
        server_name_override: Option<String>,
        auth_token: Option<RedactedToken>,
        handshake_timeout: Duration,
    ) -> Result<Self, SecurityError> {
        let handshake_timeout = validate_handshake_timeout(handshake_timeout)?;
        Ok(Self {
            connector,
            server_name_override,
            auth_token,
            handshake_timeout,
        })
    }

    pub fn tls(connector: Arc<TlsClientConnector>) -> Self {
        let handshake_timeout = connector.handshake_timeout();
        Self {
            connector: Some(connector),
            server_name_override: None,
            auth_token: None,
            handshake_timeout,
        }
    }

    pub fn with_server_name(mut self, server_name: Option<String>) -> Self {
        self.server_name_override = server_name;
        self
    }

    pub fn with_auth_token(mut self, token: RedactedToken) -> Self {
        self.auth_token = Some(token);
        self
    }
}

#[async_trait]
impl ClientTransport for TlsClientTransport {
    async fn connect(&self, endpoint: &str) -> Result<BoxedTransportStream, io::Error> {
        let tcp = tokio::time::timeout(self.handshake_timeout, TcpStream::connect(endpoint))
            .await
            .map_err(|_| {
                SecurityError::HandshakeTimeout {
                    timeout_ms: self.handshake_timeout.as_millis() as u64,
                }
                .into_io_error()
            })??;
        set_tcp_nodelay(&tcp)?;

        if let Some(connector) = &self.connector {
            let server_name = self
                .server_name_override
                .as_deref()
                .or_else(|| connector.default_server_name())
                .unwrap_or(
                    extract_endpoint_host(endpoint).map_err(SecurityError::into_io_error)?,
                );
            let mut tls_stream = connector
                .connect_tcp(tcp, server_name)
                .await
                .map_err(SecurityError::into_io_error)?;
            if let Some(token) = &self.auth_token {
                write_hsau_client_preamble(&mut tls_stream, token, self.handshake_timeout)
                    .await
                    .map_err(SecurityError::into_io_error)?;
            }
            Ok(Box::new(tls_stream))
        } else {
            let mut plain = tcp;
            if let Some(token) = &self.auth_token {
                write_hsau_client_preamble(&mut plain, token, self.handshake_timeout)
                    .await
                    .map_err(SecurityError::into_io_error)?;
            }
            Ok(Box::new(plain))
        }
    }

    async fn sleep_ms(&self, duration_ms: u64) {
        if duration_ms > 0 {
            tokio::time::sleep(Duration::from_millis(duration_ms)).await;
        }
    }

    async fn wait_timeout_ms(&self, duration_ms: u64) {
        tokio::time::sleep(Duration::from_millis(duration_ms)).await;
    }
}

/// Connection info injected into `tonic::Request::extensions()` by [`TonicServerIo`].
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct SecurityConnectInfo {
    pub remote_addr: Option<SocketAddr>,
    pub peer_identity: Option<PeerIdentity>,
    pub peer_role: Option<PrincipalRole>,
}

/// Stream adapter implementing `tonic::transport::server::Connected` without `tonic/tls`.
pub enum TonicServerIo<S = TcpStream> {
    Plain {
        stream: S,
        info: SecurityConnectInfo,
    },
    Tls {
        stream: RustlsAsyncStream<S>,
        info: SecurityConnectInfo,
    },
}

impl<S> TonicServerIo<S> {
    pub fn plain(stream: S, info: SecurityConnectInfo) -> Self {
        Self::Plain { stream, info }
    }

    pub fn tls(stream: RustlsAsyncStream<S>, info: SecurityConnectInfo) -> Self {
        Self::Tls { stream, info }
    }

    pub fn info(&self) -> &SecurityConnectInfo {
        match self {
            Self::Plain { info, .. } | Self::Tls { info, .. } => info,
        }
    }
}

impl<S> Connected for TonicServerIo<S>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    type ConnectInfo = SecurityConnectInfo;

    fn connect_info(&self) -> Self::ConnectInfo {
        self.info().clone()
    }
}

impl<S> AsyncRead for TonicServerIo<S>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain { stream, .. } => Pin::new(stream).poll_read(cx, buf),
            Self::Tls { stream, .. } => Pin::new(stream).poll_read(cx, buf),
        }
    }
}

impl<S> AsyncWrite for TonicServerIo<S>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Plain { stream, .. } => Pin::new(stream).poll_write(cx, buf),
            Self::Tls { stream, .. } => Pin::new(stream).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain { stream, .. } => Pin::new(stream).poll_flush(cx),
            Self::Tls { stream, .. } => Pin::new(stream).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain { stream, .. } => Pin::new(stream).poll_shutdown(cx),
            Self::Tls { stream, .. } => Pin::new(stream).poll_shutdown(cx),
        }
    }
}

/// Spawns a bounded gRPC accept loop producing [`TonicServerIo<TcpStream>`] items
/// compatible with `tonic::transport::Server::builder().serve_with_incoming_shutdown(...)`.
///
/// The loop stops automatically when the returned `ReceiverStream` is dropped.
pub fn spawn_tonic_accept_loop(
    listener: TcpListener,
    acceptor: Option<Arc<TlsServerAcceptor>>,
    auth: Option<Arc<AuthConfig>>,
    max_concurrent_handshakes: usize,
) -> (
    ReceiverStream<io::Result<TonicServerIo<TcpStream>>>,
    tokio::task::JoinHandle<()>,
) {
    let cap = max_concurrent_handshakes.max(1);
    let (tx, rx) = mpsc::channel(cap);
    let semaphore = Arc::new(Semaphore::new(cap));

    let handle = tokio::spawn(async move {
        loop {
            let accepted = tokio::select! {
                _ = tx.closed() => break,
                res = listener.accept() => res,
            };
            let (tcp, remote_addr) = match accepted {
                Ok(pair) => pair,
                Err(_) => {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    continue;
                }
            };
            if set_tcp_nodelay(&tcp).is_err() {
                continue;
            }
            let Some(acceptor) = acceptor.clone() else {
                let io_stream = TonicServerIo::plain(
                    tcp,
                    SecurityConnectInfo {
                        remote_addr: Some(remote_addr),
                        peer_identity: None,
                        peer_role: None,
                    },
                );
                if tx.send(Ok(io_stream)).await.is_err() {
                    break;
                }
                continue;
            };

            let Ok(permit) = semaphore.clone().try_acquire_owned() else {
                drop(tcp);
                continue;
            };
            let tx = tx.clone();
            let auth = auth.clone();
            tokio::spawn(async move {
                let _permit = permit;
                let Ok((tls_stream, peer_identity)) = acceptor.accept(tcp).await else {
                    return;
                };
                let peer_role = match (&auth, &peer_identity) {
                    (Some(cfg), Some(id)) => match cfg.try_authenticate_peer_identity(id) {
                        Ok(role) => role,
                        Err(_) => return,
                    },
                    _ => None,
                };
                let io_stream = TonicServerIo::tls(
                    tls_stream,
                    SecurityConnectInfo {
                        remote_addr: Some(remote_addr),
                        peer_identity,
                        peer_role,
                    },
                );
                let _ = tx.send(Ok(io_stream)).await;
            });
        }
    });

    (ReceiverStream::new(rx), handle)
}

// ============================================================================
// Bounded DER X.509 parser (Subject CN + SAN DNS/URI on verified certs only)
// ============================================================================

struct DerTlv<'a> {
    tag: u8,
    value: &'a [u8],
    rest: &'a [u8],
}

fn read_der_tlv(input: &[u8], depth: usize) -> Result<DerTlv<'_>, SecurityError> {
    if depth > MAX_DER_DEPTH {
        return Err(SecurityError::CertificateParse("DER nesting depth exceeded"));
    }
    let (&tag, after_tag) = input
        .split_first()
        .ok_or(SecurityError::CertificateParse("truncated DER tag"))?;
    let (&len_byte, after_len_byte) = after_tag
        .split_first()
        .ok_or(SecurityError::CertificateParse("truncated DER length"))?;

    let (len, content_start) = if len_byte & 0x80 == 0 {
        (usize::from(len_byte), after_len_byte)
    } else {
        let count = usize::from(len_byte & 0x7F);
        if count == 0 || count > 4 {
            return Err(SecurityError::CertificateParse(
                "unsupported or indefinite DER length",
            ));
        }
        if after_len_byte.len() < count {
            return Err(SecurityError::CertificateParse("truncated DER long length"));
        }
        let len_bytes = &after_len_byte[..count];
        if len_bytes[0] == 0 {
            return Err(SecurityError::CertificateParse("non-minimal DER length"));
        }
        let mut len: usize = 0;
        for &b in len_bytes {
            len = len
                .checked_shl(8)
                .and_then(|v| v.checked_add(usize::from(b)))
                .ok_or(SecurityError::CertificateParse("DER length overflow"))?;
        }
        if len < 128 {
            return Err(SecurityError::CertificateParse("non-minimal DER length"));
        }
        (len, &after_len_byte[count..])
    };

    if content_start.len() < len {
        return Err(SecurityError::CertificateParse("DER value exceeds buffer"));
    }
    Ok(DerTlv {
        tag,
        value: &content_start[..len],
        rest: &content_start[len..],
    })
}

fn expect_der_tag<'a>(input: &'a [u8], tag: u8, depth: usize) -> Result<DerTlv<'a>, SecurityError> {
    let tlv = read_der_tlv(input, depth)?;
    if tlv.tag != tag {
        return Err(SecurityError::CertificateParse("unexpected DER tag"));
    }
    Ok(tlv)
}

/// Extracts Subject CommonName (OID `2.5.4.3`), `dNSName` SAN (`0x82`), and
/// `uniformResourceIdentifier` SAN (`0x86`) from a **verified** DER X.509 certificate.
pub fn extract_peer_identity_from_der(cert_der: &[u8]) -> Result<PeerIdentity, SecurityError> {
    let cert = expect_der_tag(cert_der, 0x30, 0)?;
    if !cert.rest.is_empty() {
        return Err(SecurityError::CertificateParse("trailing bytes after Certificate"));
    }
    let tbs = expect_der_tag(cert.value, 0x30, 1)?;
    let mut cursor = tbs.value;

    // Optional [0] EXPLICIT version
    if cursor.first() == Some(&0xA0) {
        let ver = read_der_tlv(cursor, 2)?;
        cursor = ver.rest;
    }
    // serialNumber (INTEGER), signature (SEQUENCE), issuer (SEQUENCE), validity (SEQUENCE)
    let _serial = expect_der_tag(cursor, 0x02, 2)?;
    cursor = _serial.rest;
    let _sig_alg = expect_der_tag(cursor, 0x30, 2)?;
    cursor = _sig_alg.rest;
    let _issuer = expect_der_tag(cursor, 0x30, 2)?;
    cursor = _issuer.rest;
    let _validity = expect_der_tag(cursor, 0x30, 2)?;
    cursor = _validity.rest;

    // subject (Name ::= SEQUENCE OF RelativeDistinguishedName)
    let subject = expect_der_tag(cursor, 0x30, 2)?;
    cursor = subject.rest;

    let mut identity = PeerIdentity::default();
    parse_subject_common_names(subject.value, &mut identity.common_names)?;

    // subjectPublicKeyInfo (SEQUENCE)
    let spki = expect_der_tag(cursor, 0x30, 2)?;
    cursor = spki.rest;

    // Walk remaining optional fields looking for [3] EXPLICIT extensions
    while !cursor.is_empty() {
        let field = read_der_tlv(cursor, 2)?;
        cursor = field.rest;
        if field.tag == 0xA3 {
            let exts = expect_der_tag(field.value, 0x30, 3)?;
            if !exts.rest.is_empty() {
                return Err(SecurityError::CertificateParse(
                    "trailing bytes after Extensions",
                ));
            }
            parse_san_extension(exts.value, &mut identity)?;
            break;
        }
    }

    Ok(identity)
}

fn parse_subject_common_names(subject_bytes: &[u8], out: &mut Vec<String>) -> Result<(), SecurityError> {
    let mut rdn_cursor = subject_bytes;
    while !rdn_cursor.is_empty() {
        let rdn_set = expect_der_tag(rdn_cursor, 0x31, 3)?;
        rdn_cursor = rdn_set.rest;

        let mut attr_cursor = rdn_set.value;
        while !attr_cursor.is_empty() {
            let attr_seq = expect_der_tag(attr_cursor, 0x30, 4)?;
            attr_cursor = attr_seq.rest;

            let oid = expect_der_tag(attr_seq.value, 0x06, 5)?;
            let val = read_der_tlv(oid.rest, 5)?;
            if !val.rest.is_empty() {
                return Err(SecurityError::CertificateParse(
                    "trailing bytes in AttributeTypeAndValue",
                ));
            }
            if oid.value == OID_COMMON_NAME {
                let s = decode_der_string(val.tag, val.value)?;
                out.push(s);
            }
        }
    }
    Ok(())
}

fn decode_der_string(tag: u8, bytes: &[u8]) -> Result<String, SecurityError> {
    match tag {
        // UTF8String, PrintableString, IA5String, TeletexString (ASCII subset)
        0x0C | 0x13 | 0x16 | 0x14 => std::str::from_utf8(bytes)
            .map(str::to_string)
            .map_err(|_| SecurityError::CertificateParse("invalid UTF-8 in certificate name")),
        0x1E => {
            if bytes.len() % 2 != 0 {
                return Err(SecurityError::CertificateParse("odd-length BMPString"));
            }
            let units: Vec<u16> = bytes
                .chunks_exact(2)
                .map(|pair| u16::from_be_bytes([pair[0], pair[1]]))
                .collect();
            String::from_utf16(&units)
                .map_err(|_| SecurityError::CertificateParse("invalid UTF-16 BMPString"))
        }
        _ => Err(SecurityError::CertificateParse("unsupported CN string tag")),
    }
}

fn parse_san_extension(exts_bytes: &[u8], identity: &mut PeerIdentity) -> Result<(), SecurityError> {
    let mut ext_cursor = exts_bytes;
    while !ext_cursor.is_empty() {
        let ext = expect_der_tag(ext_cursor, 0x30, 4)?;
        ext_cursor = ext.rest;

        let oid = expect_der_tag(ext.value, 0x06, 5)?;
        let mut inner = oid.rest;
        if inner.first() == Some(&0x01) {
            let critical = read_der_tlv(inner, 5)?;
            inner = critical.rest;
        }
        let ext_value = expect_der_tag(inner, 0x04, 5)?;
        if !ext_value.rest.is_empty() {
            return Err(SecurityError::CertificateParse(
                "trailing bytes in Extension",
            ));
        }

        if oid.value != OID_SUBJECT_ALT_NAME {
            continue;
        }

        let general_names = expect_der_tag(ext_value.value, 0x30, 6)?;
        if !general_names.rest.is_empty() {
            return Err(SecurityError::CertificateParse(
                "trailing bytes in SubjectAltName",
            ));
        }
        let mut gn_cursor = general_names.value;
        while !gn_cursor.is_empty() {
            let gn = read_der_tlv(gn_cursor, 7)?;
            gn_cursor = gn.rest;
            match gn.tag {
                0x82 => {
                    let dns = std::str::from_utf8(gn.value).map_err(|_| {
                        SecurityError::CertificateParse("invalid UTF-8 in dNSName SAN")
                    })?;
                    identity.dns_names.push(dns.to_string());
                }
                0x86 => {
                    let uri = std::str::from_utf8(gn.value).map_err(|_| {
                        SecurityError::CertificateParse("invalid UTF-8 in URI SAN")
                    })?;
                    identity.uri_names.push(uri.to_string());
                }
                _ => {}
            }
        }
    }
    Ok(())
}

// ============================================================================
// Unit Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
    use std::time::SystemTime;

    use rcgen::{
        BasicConstraints, CertificateParams, DistinguishedName, DnType, ExtendedKeyUsagePurpose,
        IsCa, Issuer, KeyPair, KeyUsagePurpose, SanType,
    };

    use crate::data_model::{
        DataResponse, DeleteCondition, ScoreBound, SetCondition, TotalF64, TtlSpec, ZAddOptions,
    };
    use crate::data_plane::Mutation;

    static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

    fn temp_dir(prefix: &str) -> PathBuf {
        let id = TMP_COUNTER.fetch_add(1, AtomicOrdering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "homekv-sec-test-{prefix}-{}-{id}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("create temp dir");
        dir
    }

    fn der_to_pem(label: &str, der: &[u8]) -> String {
        const TABLE: &[u8; 64] =
            b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut b64 = String::with_capacity((der.len() + 2) / 3 * 4);
        let mut i = 0;
        while i < der.len() {
            let b0 = der[i];
            let b1 = if i + 1 < der.len() { der[i + 1] } else { 0 };
            let b2 = if i + 2 < der.len() { der[i + 2] } else { 0 };
            let n = (u32::from(b0) << 16) | (u32::from(b1) << 8) | u32::from(b2);
            b64.push(TABLE[((n >> 18) & 0x3F) as usize] as char);
            b64.push(TABLE[((n >> 12) & 0x3F) as usize] as char);
            if i + 1 < der.len() {
                b64.push(TABLE[((n >> 6) & 0x3F) as usize] as char);
            } else {
                b64.push('=');
            }
            if i + 2 < der.len() {
                b64.push(TABLE[(n & 0x3F) as usize] as char);
            } else {
                b64.push('=');
            }
            i += 3;
        }
        let mut out = format!("-----BEGIN {label}-----\n");
        for chunk in b64.as_bytes().chunks(64) {
            out.push_str(std::str::from_utf8(chunk).unwrap());
            out.push('\n');
        }
        out.push_str(&format!("-----END {label}-----\n"));
        out
    }

    struct TestCa {
        issuer: Issuer<'static, KeyPair>,
        cert_pem: String,
    }

    impl TestCa {
        fn generate(cn: &str) -> Self {
            let mut params = CertificateParams::new(Vec::<String>::new()).expect("ca params");
            params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
            params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
            let mut dn = DistinguishedName::new();
            dn.push(DnType::CommonName, cn);
            params.distinguished_name = dn;
            let key = KeyPair::generate().expect("ca key");
            let cert = params.self_signed(&key).expect("ca cert");
            let cert_pem = der_to_pem("CERTIFICATE", cert.der().as_ref());
            let issuer = Issuer::new(params, key);
            Self { issuer, cert_pem }
        }

        fn issue_server(&self, cn: &str, dns_san: &str) -> (String, String) {
            let mut params =
                CertificateParams::new(vec![dns_san.to_string()]).expect("server params");
            let mut dn = DistinguishedName::new();
            dn.push(DnType::CommonName, cn);
            params.distinguished_name = dn;
            params.key_usages = vec![
                KeyUsagePurpose::DigitalSignature,
                KeyUsagePurpose::KeyEncipherment,
            ];
            params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
            let key = KeyPair::generate().expect("server key");
            let cert = params.signed_by(&key, &self.issuer).expect("server cert");
            (
                der_to_pem("CERTIFICATE", cert.der().as_ref()),
                der_to_pem("PRIVATE KEY", &key.serialize_der()),
            )
        }

        fn issue_client(
            &self,
            cn: &str,
            dns_san: Option<&str>,
            uri_san: Option<&str>,
        ) -> (String, String) {
            let mut params = CertificateParams::new(Vec::<String>::new()).expect("client params");
            let mut dn = DistinguishedName::new();
            dn.push(DnType::CommonName, cn);
            params.distinguished_name = dn;
            if let Some(dns) = dns_san {
                params
                    .subject_alt_names
                    .push(SanType::DnsName(dns.try_into().expect("dns")));
            }
            if let Some(uri) = uri_san {
                params
                    .subject_alt_names
                    .push(SanType::URI(uri.try_into().expect("uri")));
            }
            params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
            params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
            let key = KeyPair::generate().expect("client key");
            let cert = params.signed_by(&key, &self.issuer).expect("client cert");
            (
                der_to_pem("CERTIFICATE", cert.der().as_ref()),
                der_to_pem("PRIVATE KEY", &key.serialize_der()),
            )
        }

        fn issue_server_expired(&self, cn: &str, dns_san: &str) -> (String, String) {
            let mut params =
                CertificateParams::new(vec![dns_san.to_string()]).expect("expired params");
            let mut dn = DistinguishedName::new();
            dn.push(DnType::CommonName, cn);
            params.distinguished_name = dn;
            params.not_before = SystemTime::UNIX_EPOCH.into();
            params.not_after = (SystemTime::UNIX_EPOCH + Duration::from_secs(3600)).into();
            params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
            let key = KeyPair::generate().expect("expired key");
            let cert = params.signed_by(&key, &self.issuer).expect("expired cert");
            (
                der_to_pem("CERTIFICATE", cert.der().as_ref()),
                der_to_pem("PRIVATE KEY", &key.serialize_der()),
            )
        }
    }

    struct WriteFilesGuard(PathBuf);
    impl Drop for WriteFilesGuard {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn write_pem(dir: &Path, name: &str, content: &str) -> PathBuf {
        let p = dir.join(name);
        fs::write(&p, content).expect("write pem");
        p
    }

    #[tokio::test]
    async fn tls13_loopback_roundtrip_and_buffers() {
        let dir = temp_dir("tls13");
        let _guard = WriteFilesGuard(dir.clone());
        let ca = TestCa::generate("homekv-test-ca");
        let (srv_cert, srv_key) = ca.issue_server("srv-1", "localhost");
        let ca_path = write_pem(&dir, "ca.pem", &ca.cert_pem);
        let cert_path = write_pem(&dir, "srv.pem", &srv_cert);
        let key_path = write_pem(&dir, "srv.key", &srv_key);

        let acceptor = TlsServerAcceptor::from_config(
            &TlsServerConfig::new(cert_path, key_path, None, TlsClientAuthMode::None, 5_000)
                .unwrap(),
        )
        .unwrap();
        let connector = TlsClientConnector::from_config(
            &TlsClientConfig::new(Some(ca_path), None, None, Some("localhost".into()), 5_000)
                .unwrap(),
        )
        .unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let srv_task = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let (tls, id) = acceptor.accept_tcp(tcp).await.unwrap();
            assert!(id.is_none());
            assert_eq!(tls.protocol_version(), Some(ProtocolVersion::TLSv1_3));
            assert_eq!(
                tls.io_buffer_sizes(),
                (DEFAULT_TLS_IO_BUFFER_BYTES, DEFAULT_TLS_IO_BUFFER_BYTES)
            );
            let (mut r, mut w) = tls.split();
            let mut buf = vec![0u8; 100 * 1024];
            r.read_exact(&mut buf).await.unwrap();
            w.write_all(&buf).await.unwrap();
            w.flush().await.unwrap();
            w.shutdown().await.unwrap();
        });

        let mut client = connector.connect(&addr.to_string(), None).await.unwrap();
        assert_eq!(client.protocol_version(), Some(ProtocolVersion::TLSv1_3));
        let payload: Vec<u8> = (0..100 * 1024).map(|i| (i % 251) as u8).collect();
        client.write_all(&payload).await.unwrap();
        let mut echoed = vec![0u8; payload.len()];
        client.read_exact(&mut echoed).await.unwrap();
        assert_eq!(echoed, payload);
        let mut tail = [0u8; 1];
        assert_eq!(client.read(&mut tail).await.unwrap(), 0);
        srv_task.await.unwrap();
    }

    #[tokio::test]
    async fn mtls_require_optional_and_untrusted_ca_rejected() {
        let dir = temp_dir("mtls");
        let _guard = WriteFilesGuard(dir.clone());
        let ca = TestCa::generate("trusted-ca");
        let untrusted_ca = TestCa::generate("untrusted-ca");
        let (srv_cert, srv_key) = ca.issue_server("srv-1", "localhost");
        let (cli_cert, cli_key) = ca.issue_client(
            "reader-cn",
            Some("reader.homekv.local"),
            Some("spiffe://homekv/ns/prod/sa/reader"),
        );
        let (bad_cert, bad_key) = untrusted_ca.issue_client("evil-cn", Some("evil.local"), None);

        let ca_path = write_pem(&dir, "ca.pem", &ca.cert_pem);
        let srv_cert_path = write_pem(&dir, "srv.pem", &srv_cert);
        let srv_key_path = write_pem(&dir, "srv.key", &srv_key);
        let cli_cert_path = write_pem(&dir, "cli.pem", &cli_cert);
        let cli_key_path = write_pem(&dir, "cli.key", &cli_key);
        let bad_cert_path = write_pem(&dir, "bad.pem", &bad_cert);
        let bad_key_path = write_pem(&dir, "bad.key", &bad_key);

        let req_acceptor = TlsServerAcceptor::from_config(
            &TlsServerConfig::new(
                srv_cert_path.clone(),
                srv_key_path.clone(),
                Some(ca_path.clone()),
                TlsClientAuthMode::Require,
                5_000,
            )
            .unwrap(),
        )
        .unwrap();
        let opt_acceptor = TlsServerAcceptor::from_config(
            &TlsServerConfig::new(
                srv_cert_path,
                srv_key_path,
                Some(ca_path.clone()),
                TlsClientAuthMode::Optional,
                5_000,
            )
            .unwrap(),
        )
        .unwrap();

        let no_cert_cli = TlsClientConnector::from_config(
            &TlsClientConfig::new(
                Some(ca_path.clone()),
                None,
                None,
                Some("localhost".into()),
                5_000,
            )
            .unwrap(),
        )
        .unwrap();
        let bad_cert_cli = TlsClientConnector::from_config(
            &TlsClientConfig::new(
                Some(ca_path.clone()),
                Some(bad_cert_path),
                Some(bad_key_path),
                Some("localhost".into()),
                5_000,
            )
            .unwrap(),
        )
        .unwrap();
        let good_cli = TlsClientConnector::from_config(
            &TlsClientConfig::new(
                Some(ca_path),
                Some(cli_cert_path),
                Some(cli_key_path),
                Some("localhost".into()),
                5_000,
            )
            .unwrap(),
        )
        .unwrap();

        // Require mode rejects missing client cert.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let acc = req_acceptor.clone();
        let srv = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            acc.accept_tcp(tcp).await
        });
        let cli_res = no_cert_cli.connect(&addr.to_string(), None).await;
        assert!(cli_res.is_err() || srv.await.unwrap().is_err());

        // Require mode rejects untrusted CA client cert.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let acc = req_acceptor.clone();
        let srv = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            acc.accept_tcp(tcp).await
        });
        let cli_res = bad_cert_cli.connect(&addr.to_string(), None).await;
        assert!(srv.await.unwrap().is_err() || cli_res.is_err());

        // Require mode accepts valid client cert and extracts CN + DNS/URI SANs.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let acc = req_acceptor.clone();
        let srv = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let (_tls, id) = acc.accept_tcp(tcp).await.unwrap();
            id.expect("peer identity")
        });
        let _cli = good_cli.connect(&addr.to_string(), None).await.unwrap();
        let id = srv.await.unwrap();
        assert_eq!(id.common_names, vec!["reader-cn".to_string()]);
        assert_eq!(id.dns_names, vec!["reader.homekv.local".to_string()]);
        assert_eq!(
            id.uri_names,
            vec!["spiffe://homekv/ns/prod/sa/reader".to_string()]
        );

        // Optional mode allows unauthenticated client.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let (_tls, id) = opt_acceptor.accept_tcp(tcp).await.unwrap();
            id
        });
        let _cli = no_cert_cli.connect(&addr.to_string(), None).await.unwrap();
        assert!(srv.await.unwrap().is_none());
    }

    #[tokio::test]
    async fn silent_peer_handshake_timeout_and_plaintext_rejected() {
        let dir = temp_dir("timeout");
        let _guard = WriteFilesGuard(dir.clone());
        let ca = TestCa::generate("timeout-ca");
        let (srv_cert, srv_key) = ca.issue_server("srv-1", "localhost");
        let (exp_cert, exp_key) = ca.issue_server_expired("srv-exp", "localhost");
        let ca_path = write_pem(&dir, "ca.pem", &ca.cert_pem);
        let cert_path = write_pem(&dir, "srv.pem", &srv_cert);
        let key_path = write_pem(&dir, "srv.key", &srv_key);
        let exp_cert_path = write_pem(&dir, "exp.pem", &exp_cert);
        let exp_key_path = write_pem(&dir, "exp.key", &exp_key);

        let acceptor = TlsServerAcceptor::from_config(
            &TlsServerConfig::new(cert_path, key_path, None, TlsClientAuthMode::None, 120)
                .unwrap(),
        )
        .unwrap();

        // Silent peer stalls handshake -> HandshakeTimeout.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let acc = acceptor.clone();
        let srv = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            acc.accept_tcp(tcp).await
        });
        let _silent = TcpStream::connect(addr).await.unwrap();
        let err = srv.await.unwrap().err().expect("timeout error");
        assert!(matches!(
            err,
            SecurityError::HandshakeTimeout { timeout_ms: 120 }
        ));

        // Plaintext bytes rejected.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            acceptor.accept_tcp(tcp).await
        });
        let mut plain = TcpStream::connect(addr).await.unwrap();
        plain.write_all(b"HK\x00\x02plaintext").await.unwrap();
        assert!(srv.await.unwrap().is_err());

        // Expired server cert rejected by client.
        let exp_acceptor = TlsServerAcceptor::from_config(
            &TlsServerConfig::new(exp_cert_path, exp_key_path, None, TlsClientAuthMode::None, 5_000)
                .unwrap(),
        )
        .unwrap();
        let connector = TlsClientConnector::from_config(
            &TlsClientConfig::new(Some(ca_path), None, None, Some("localhost".into()), 5_000)
                .unwrap(),
        )
        .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let _srv = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let _ = exp_acceptor.accept_tcp(tcp).await;
        });
        assert!(connector.connect(&addr.to_string(), None).await.is_err());
    }

    #[tokio::test]
    async fn live_reload_rotates_cert_and_corrupt_reload_preserves_old() {
        let dir = temp_dir("reload");
        let _guard = WriteFilesGuard(dir.clone());
        let ca = TestCa::generate("rotate-ca");
        let (cert1, key1) = ca.issue_server("cert-v1", "localhost");
        let (cert2, key2) = ca.issue_server("cert-v2", "localhost");
        let ca_path = write_pem(&dir, "ca.pem", &ca.cert_pem);
        let cert_path = write_pem(&dir, "srv.pem", &cert1);
        let key_path = write_pem(&dir, "srv.key", &key1);

        let acceptor = TlsServerAcceptor::from_config(
            &TlsServerConfig::new(
                cert_path.clone(),
                key_path.clone(),
                None,
                TlsClientAuthMode::None,
                5_000,
            )
            .unwrap(),
        )
        .unwrap();
        let connector = TlsClientConnector::from_config(
            &TlsClientConfig::new(Some(ca_path), None, None, Some("localhost".into()), 5_000)
                .unwrap(),
        )
        .unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        // First connection sees cert-v1.
        let acc = acceptor.clone();
        let srv1 = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let (mut s, _) = acc.accept_tcp(tcp).await.unwrap();
            let mut b = [0u8; 4];
            s.read_exact(&mut b).await.unwrap();
            s.write_all(&b).await.unwrap();
            s.shutdown().await.unwrap();
            listener
        });
        let mut c1 = connector.connect(&addr.to_string(), None).await.unwrap();
        let id1 = c1.peer_identity().unwrap().unwrap();
        assert_eq!(id1.common_names, vec!["cert-v1".to_string()]);

        // Write corrupt PEM -> reload fails closed and preserves cert-v1.
        fs::write(&cert_path, "NOT VALID PEM").unwrap();
        assert!(acceptor.reload_from_files().is_err());

        // Write mismatched key/cert -> reload fails closed and preserves cert-v1.
        fs::write(&cert_path, &cert2).unwrap();
        assert!(acceptor.reload_from_files().is_err());

        // Write matching cert2/key2 -> reload swaps atomically.
        fs::write(&key_path, &key2).unwrap();
        acceptor.reload_from_files().unwrap();

        // Existing c1 connection continues uninterrupted.
        c1.write_all(b"ping").await.unwrap();
        let mut pong = [0u8; 4];
        c1.read_exact(&mut pong).await.unwrap();
        assert_eq!(&pong, b"ping");
        let listener = srv1.await.unwrap();

        // New connection sees cert-v2.
        let acc2 = acceptor.clone();
        let srv2 = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let (_s, _) = acc2.accept_tcp(tcp).await.unwrap();
        });
        let c2 = connector.connect(&addr.to_string(), None).await.unwrap();
        let id2 = c2.peer_identity().unwrap().unwrap();
        assert_eq!(id2.common_names, vec!["cert-v2".to_string()]);
        srv2.await.unwrap();
    }

    #[tokio::test]
    async fn unclean_tcp_eof_surfaces_unexpected_eof() {
        let dir = temp_dir("eof");
        let _guard = WriteFilesGuard(dir.clone());
        let ca = TestCa::generate("eof-ca");
        let (srv_cert, srv_key) = ca.issue_server("srv", "localhost");
        let ca_path = write_pem(&dir, "ca.pem", &ca.cert_pem);
        let cert_path = write_pem(&dir, "srv.pem", &srv_cert);
        let key_path = write_pem(&dir, "srv.key", &srv_key);

        let acceptor = TlsServerAcceptor::from_config(
            &TlsServerConfig::new(cert_path, key_path, None, TlsClientAuthMode::None, 5_000)
                .unwrap(),
        )
        .unwrap();
        let connector = TlsClientConnector::from_config(
            &TlsClientConfig::new(Some(ca_path), None, None, Some("localhost".into()), 5_000)
                .unwrap(),
        )
        .unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let (tls, _) = acceptor.accept_tcp(tcp).await.unwrap();
            // Drop raw inner TCP without sending close_notify.
            drop(tls.into_inner());
        });

        let mut client = connector.connect(&addr.to_string(), None).await.unwrap();
        srv.await.unwrap();
        let mut buf = [0u8; 16];
        let err = client.read(&mut buf).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
    }

    #[test]
    fn constant_time_token_auth_redaction_and_validation() {
        let ro = "readonly_secret_token_00001";
        let rw = "readwrite_secret_token_0002";
        let ad = "admin_super_secret_tok_0003";
        let content = format!(
            "# comment\n\n\
             token:readonly:{ro}\n\
             token:readwrite:{rw}\n\
             token:admin:{ad}\n\
             mtls:readonly:reader.homekv.local\n\
             mtls:admin:spiffe://homekv/admin\n"
        );
        let auth = AuthConfig::parse_str(&content).unwrap();
        assert_eq!(auth.token_count(), 3);
        assert_eq!(auth.mtls_principal_count(), 2);

        assert_eq!(
            auth.authenticate_token(ro.as_bytes()).unwrap(),
            PrincipalRole::ReadOnly
        );
        assert_eq!(
            auth.authenticate_token(rw.as_bytes()).unwrap(),
            PrincipalRole::ReadWrite
        );
        assert_eq!(
            auth.authenticate_token(ad.as_bytes()).unwrap(),
            PrincipalRole::Admin
        );
        assert!(auth.authenticate_token(b"short").is_err());
        assert!(auth.authenticate_token(&[b'x'; 513]).is_err());
        assert!(auth.authenticate_token(b"wrong_secret_token_value_99").is_err());

        // Redaction check across Debug and Display.
        let tok = RedactedToken::from_str_token(ad).unwrap();
        let dbg_tok = format!("{tok:?}");
        let disp_tok = format!("{tok}");
        let dbg_cfg = format!("{auth:?}");
        assert!(!dbg_tok.contains(ad));
        assert!(!disp_tok.contains(ad));
        assert!(!dbg_cfg.contains(ro) && !dbg_cfg.contains(rw) && !dbg_cfg.contains(ad));

        // Bad line must NOT leak raw secret in error string.
        let secret_bad = "super_secret_bad_line_token_12345";
        let err = AuthConfig::parse_str(&format!("token:badrole:{secret_bad}\n")).unwrap_err();
        let msg = format!("{err} {err:?}");
        assert!(!msg.contains(secret_bad));
        assert!(matches!(err, SecurityError::AuthFileParse { line: 1, .. }));

        // Duplicate token rejected without leaking.
        let dup_err = AuthConfig::parse_str(&format!(
            "token:readonly:{ro}\ntoken:admin:{ro}\n"
        ))
        .unwrap_err();
        assert!(!dup_err.to_string().contains(ro));
        assert!(matches!(
            dup_err,
            SecurityError::DuplicatePrincipal { line: 2 }
        ));

        // Startup validation fail-closed checks.
        let dummy = Path::new("/nonexistent/file");
        assert!(validate_security_options(&SecurityOptionsInput {
            tls_cert: Some(dummy),
            tls_key: None,
            tls_ca_cert: None,
            tls_client_auth: TlsClientAuthMode::None,
            tls_handshake_timeout_ms: 5_000,
            raft_peer_tls: false,
            auth_tokens_file: None,
            require_auth: false,
        })
        .is_err());
        assert!(validate_security_options(&SecurityOptionsInput {
            tls_cert: None,
            tls_key: None,
            tls_ca_cert: None,
            tls_client_auth: TlsClientAuthMode::Require,
            tls_handshake_timeout_ms: 5_000,
            raft_peer_tls: false,
            auth_tokens_file: None,
            require_auth: false,
        })
        .is_err());
        assert!(validate_security_options(&SecurityOptionsInput {
            tls_cert: None,
            tls_key: None,
            tls_ca_cert: None,
            tls_client_auth: TlsClientAuthMode::None,
            tls_handshake_timeout_ms: 0,
            raft_peer_tls: false,
            auth_tokens_file: None,
            require_auth: false,
        })
        .is_err());
        assert!(validate_security_options(&SecurityOptionsInput {
            tls_cert: None,
            tls_key: None,
            tls_ca_cert: None,
            tls_client_auth: TlsClientAuthMode::None,
            tls_handshake_timeout_ms: 60_001,
            raft_peer_tls: false,
            auth_tokens_file: None,
            require_auth: false,
        })
        .is_err());
        assert!(validate_security_options(&SecurityOptionsInput {
            tls_cert: None,
            tls_key: None,
            tls_ca_cert: None,
            tls_client_auth: TlsClientAuthMode::None,
            tls_handshake_timeout_ms: 5_000,
            raft_peer_tls: true,
            auth_tokens_file: None,
            require_auth: false,
        })
        .is_err());
        assert!(validate_security_options(&SecurityOptionsInput {
            tls_cert: None,
            tls_key: None,
            tls_ca_cert: None,
            tls_client_auth: TlsClientAuthMode::None,
            tls_handshake_timeout_ms: 5_000,
            raft_peer_tls: false,
            auth_tokens_file: None,
            require_auth: true,
        })
        .is_err());
    }

    #[tokio::test]
    async fn hsau_preamble_and_replayable_hk_prefix() {
        let auth = AuthConfig::parse_str(
            "token:readwrite:readwrite_hsau_token_0001\n\
             mtls:readonly:reader.homekv.local\n",
        )
        .unwrap();
        let rw_tok = RedactedToken::from_str_token("readwrite_hsau_token_0001").unwrap();
        let bad_tok = RedactedToken::from_str_token("wrong_token_value_hsau_9999").unwrap();

        // Valid HSAU token auth.
        let (mut c, mut s) = tokio::io::duplex(4096);
        let auth_clone = auth.clone();
        let srv = tokio::spawn(async move {
            peek_and_authenticate_connection(&mut s, &auth_clone, None, Duration::from_secs(2))
                .await
        });
        let cli_role = write_hsau_client_preamble(&mut c, &rw_tok, Duration::from_secs(2))
            .await
            .unwrap();
        let outcome = srv.await.unwrap().unwrap();
        assert_eq!(cli_role, PrincipalRole::ReadWrite);
        assert_eq!(outcome.role, PrincipalRole::ReadWrite);
        assert!(outcome.used_hsau);
        assert!(outcome.replay_prefix.is_none());

        // Wrong HSAU token MUST fail even when verified mTLS identity is present (no fallback).
        let mtls_id = PeerIdentity {
            common_names: vec![],
            dns_names: vec!["reader.homekv.local".into()],
            uri_names: vec![],
        };
        let (mut c, mut s) = tokio::io::duplex(4096);
        let auth_clone = auth.clone();
        let id_clone = mtls_id.clone();
        let srv = tokio::spawn(async move {
            peek_and_authenticate_connection(
                &mut s,
                &auth_clone,
                Some(&id_clone),
                Duration::from_secs(2),
            )
            .await
        });
        let cli_err = write_hsau_client_preamble(&mut c, &bad_tok, Duration::from_secs(2))
            .await
            .unwrap_err();
        assert!(matches!(cli_err, SecurityError::Unauthenticated(_)));
        assert!(srv.await.unwrap().is_err());

        // Non-HSAU "HK" prefix with verified mTLS identity replays exact 4 bytes.
        let (mut c, mut s) = tokio::io::duplex(4096);
        let auth_clone = auth.clone();
        let srv = tokio::spawn(async move {
            let outcome = peek_and_authenticate_connection(
                &mut s,
                &auth_clone,
                Some(&mtls_id),
                Duration::from_secs(2),
            )
            .await
            .unwrap();
            assert!(!outcome.used_hsau);
            assert_eq!(outcome.role, PrincipalRole::ReadOnly);
            let mut replay = AuthenticatedPrefixStream::new(s, outcome.replay_prefix);
            let mut full = [0u8; 8];
            replay.read_exact(&mut full).await.unwrap();
            full
        });
        c.write_all(b"HK\x00\x02rest").await.unwrap();
        assert_eq!(&srv.await.unwrap(), b"HK\x00\x02rest");
    }

    #[test]
    fn http_and_grpc_authorization_fail_closed() {
        let auth = AuthConfig::parse_str("token:readonly:readonly_bearer_token_001\n").unwrap();
        assert_eq!(
            auth.authorize_http_bearer(
                Some("Bearer readonly_bearer_token_001"),
                PrincipalRole::ReadOnly
            )
            .unwrap(),
            PrincipalRole::ReadOnly
        );
        assert!(matches!(
            auth.authorize_http_bearer(
                Some("bearer readonly_bearer_token_001"),
                PrincipalRole::ReadWrite
            ),
            Err(SecurityError::Forbidden { .. })
        ));
        // Invalid bearer MUST NOT fall back to mTLS peer role.
        assert!(matches!(
            auth.authorize_http_request(
                Some("Bearer invalid_token_value_000001"),
                Some(PrincipalRole::Admin),
                PrincipalRole::ReadOnly
            ),
            Err(SecurityError::Unauthenticated(_))
        ));

        let mut meta = MetadataMap::new();
        meta.insert(
            "authorization",
            "Bearer invalid_token_value_000001".parse().unwrap(),
        );
        assert!(matches!(
            auth.authorize_grpc_metadata(&meta, Some(PrincipalRole::Admin), PrincipalRole::ReadOnly),
            Err(SecurityError::Unauthenticated(_))
        ));
        let empty = MetadataMap::new();
        assert_eq!(
            auth.authorize_grpc_metadata(&empty, Some(PrincipalRole::ReadOnly), PrincipalRole::ReadOnly)
                .unwrap(),
            PrincipalRole::ReadOnly
        );
    }

    #[test]
    fn all_53_data_command_rbac_and_v1_v2_checks() {
        let auth = AuthConfig::empty();
        let k = b"k".to_vec();
        let read_cmds = vec![
            DataCommand::Get { key: k.clone() },
            DataCommand::GetWithMeta { key: k.clone() },
            DataCommand::Inspect { key: k.clone() },
            DataCommand::StrLen { key: k.clone() },
            DataCommand::Exists { key: k.clone() },
            DataCommand::Type { key: k.clone() },
            DataCommand::GetInt { key: k.clone() },
            DataCommand::HGet { key: k.clone(), field: k.clone() },
            DataCommand::HmGet { key: k.clone(), fields: vec![] },
            DataCommand::HGetAll { key: k.clone() },
            DataCommand::HLen { key: k.clone() },
            DataCommand::HExists { key: k.clone(), field: k.clone() },
            DataCommand::LIndex { key: k.clone(), index: 0 },
            DataCommand::LRange { key: k.clone(), start: 0, stop: 1 },
            DataCommand::LLen { key: k.clone() },
            DataCommand::SIsMember { key: k.clone(), member: k.clone() },
            DataCommand::SMembers { key: k.clone() },
            DataCommand::SCard { key: k.clone() },
            DataCommand::ZScore { key: k.clone(), member: k.clone() },
            DataCommand::ZRank { key: k.clone(), member: k.clone() },
            DataCommand::ZRevRank { key: k.clone(), member: k.clone() },
            DataCommand::ZRange { key: k.clone(), start: 0, stop: 1 },
            DataCommand::ZRevRange { key: k.clone(), start: 0, stop: 1 },
            DataCommand::ZRangeByScore {
                key: k.clone(),
                min: ScoreBound::Unbounded,
                max: ScoreBound::Unbounded,
                offset: 0,
                count: None,
            },
            DataCommand::ZRevRangeByScore {
                key: k.clone(),
                max: ScoreBound::Unbounded,
                min: ScoreBound::Unbounded,
                offset: 0,
                count: None,
            },
            DataCommand::ZCard { key: k.clone() },
            DataCommand::Ttl { key: k.clone() },
            DataCommand::PTtl { key: k.clone() },
        ];
        let write_cmds = vec![
            DataCommand::Set {
                key: k.clone(),
                value: k.clone(),
                condition: SetCondition::Always,
                ttl: TtlSpec::Keep,
                return_prev: false,
            },
            DataCommand::GetSet { key: k.clone(), value: k.clone() },
            DataCommand::Append { key: k.clone(), suffix: k.clone() },
            DataCommand::Del {
                key: k.clone(),
                condition: DeleteCondition::Always,
                return_prev: false,
            },
            DataCommand::Incr { key: k.clone() },
            DataCommand::Decr { key: k.clone() },
            DataCommand::IncrBy { key: k.clone(), delta: 1 },
            DataCommand::DecrBy { key: k.clone(), delta: 1 },
            DataCommand::HSet { key: k.clone(), entries: vec![] },
            DataCommand::HDel { key: k.clone(), fields: vec![] },
            DataCommand::HIncrBy { key: k.clone(), field: k.clone(), delta: 1 },
            DataCommand::LPush { key: k.clone(), values: vec![] },
            DataCommand::RPush { key: k.clone(), values: vec![] },
            DataCommand::LPop { key: k.clone(), count: 1 },
            DataCommand::RPop { key: k.clone(), count: 1 },
            DataCommand::SAdd { key: k.clone(), members: vec![] },
            DataCommand::SRem { key: k.clone(), members: vec![] },
            DataCommand::ZAdd {
                key: k.clone(),
                options: ZAddOptions::default(),
                items: vec![(TotalF64::new(1.0).unwrap(), k.clone())],
            },
            DataCommand::ZIncrBy { key: k.clone(), delta: 1.0, member: k.clone() },
            DataCommand::ZRem { key: k.clone(), members: vec![] },
            DataCommand::Expire { key: k.clone(), seconds: 10 },
            DataCommand::PExpire { key: k.clone(), milliseconds: 1000 },
            DataCommand::ExpireAt { key: k.clone(), unix_seconds: 10 },
            DataCommand::PExpireAt { key: k.clone(), unix_ms: 1000 },
            DataCommand::Persist { key: k.clone() },
        ];
        assert_eq!(read_cmds.len(), 28);
        assert_eq!(write_cmds.len(), 25);
        assert_eq!(read_cmds.len() + write_cmds.len(), 53);

        for cmd in &read_cmds {
            assert!(auth.authorize_data_command(PrincipalRole::ReadOnly, cmd));
            assert!(auth.authorize_data_command(PrincipalRole::ReadWrite, cmd));
            assert!(auth.authorize_data_command(PrincipalRole::Admin, cmd));
        }
        for cmd in &write_cmds {
            assert!(!auth.authorize_data_command(PrincipalRole::ReadOnly, cmd));
            assert!(auth.authorize_data_command(PrincipalRole::ReadWrite, cmd));
            assert!(auth.authorize_data_command(PrincipalRole::Admin, cmd));
        }

        let v1_get = Request { request_id: 1, shard_id: 0, body: RequestBody::Get { key: k.clone() } };
        let v1_set = Request { request_id: 2, shard_id: 0, body: RequestBody::Set { key: k.clone(), value: k.clone() } };
        let v1_del = Request { request_id: 3, shard_id: 0, body: RequestBody::Delete { key: k.clone() } };
        let v1_bat = Request {
            request_id: 4,
            shard_id: 0,
            body: RequestBody::Batch {
                mutations: vec![Mutation::Delete { key: k.clone() }],
            },
        };
        assert!(auth.authorize_v1_request(PrincipalRole::ReadOnly, &v1_get));
        assert!(!auth.authorize_v1_request(PrincipalRole::ReadOnly, &v1_set));
        assert!(!auth.authorize_v1_request(PrincipalRole::ReadOnly, &v1_del));
        assert!(!auth.authorize_v1_request(PrincipalRole::ReadOnly, &v1_bat));
        assert!(auth.authorize_v1_request(PrincipalRole::ReadWrite, &v1_bat));
        assert!(auth.authorize_v2_payload(
            PrincipalRole::ReadOnly,
            &RequestPayloadV2::TopologyQuery { min_epoch: None }
        ));

        // Verify AuthorizedDataPlaneHandler blocks writes for ReadOnly without hitting inner.
        struct DummyHandler;
        #[async_trait]
        impl RequestHandlerV2 for DummyHandler {
            async fn handle_v2(&self, _req: RequestV2) -> HandlerResponseV2 {
                HandlerResponseV2::ok_data(DataResponse::Bool(true))
            }
            async fn handle_v1(&self, _req: Request) -> HandlerResponse {
                HandlerResponse::ok(Vec::new())
            }
        }
        let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
        let h = AuthorizedDataPlaneHandler::new(Arc::new(DummyHandler), PrincipalRole::ReadOnly);
        let resp = rt.block_on(h.handle_v2(RequestV2 {
            request_id: 9,
            shard_id: 0,
            token: None,
            payload: RequestPayloadV2::Data(write_cmds[0].clone()),
        }));
        assert_eq!(resp.status, Status::DomainError);
        let resp_v1 = rt.block_on(h.handle_v1(v1_set));
        assert_eq!(resp_v1.status, Status::MalformedRequest);
    }

    #[tokio::test]
    async fn tonic_connected_adapter_and_tls_client_transport_smoke() {
        let dir = temp_dir("tonic-smoke");
        let _guard = WriteFilesGuard(dir.clone());
        let ca = TestCa::generate("tonic-ca");
        let (srv_cert, srv_key) = ca.issue_server("tonic-srv", "localhost");
        let (cli_cert, cli_key) = ca.issue_client("tonic-cli", Some("cli.homekv.local"), None);
        let ca_path = write_pem(&dir, "ca.pem", &ca.cert_pem);
        let srv_cert_path = write_pem(&dir, "srv.pem", &srv_cert);
        let srv_key_path = write_pem(&dir, "srv.key", &srv_key);
        let cli_cert_path = write_pem(&dir, "cli.pem", &cli_cert);
        let cli_key_path = write_pem(&dir, "cli.key", &cli_key);

        let acceptor = Arc::new(
            TlsServerAcceptor::from_config(
                &TlsServerConfig::new(
                    srv_cert_path,
                    srv_key_path,
                    Some(ca_path.clone()),
                    TlsClientAuthMode::Require,
                    5_000,
                )
                .unwrap(),
            )
            .unwrap(),
        );
        let auth = Arc::new(
            AuthConfig::parse_str("mtls:readwrite:cli.homekv.local\n").unwrap(),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let (mut incoming, handle) =
            spawn_tonic_accept_loop(listener, Some(acceptor), Some(auth), 8);

        let connector = Arc::new(
            TlsClientConnector::from_config(
                &TlsClientConfig::new(
                    Some(ca_path),
                    Some(cli_cert_path),
                    Some(cli_key_path),
                    Some("localhost".into()),
                    5_000,
                )
                .unwrap(),
            )
            .unwrap(),
        );
        let transport = TlsClientTransport::tls(connector);
        let mut client_stream = transport.connect(&addr.to_string()).await.unwrap();
        client_stream.write_all(b"ok").await.unwrap();
        client_stream.flush().await.unwrap();

        use tokio_stream::StreamExt;
        let io_item = incoming.next().await.expect("item").expect("ok");
        let info = io_item.connect_info();
        assert_eq!(info.peer_role, Some(PrincipalRole::ReadWrite));
        assert_eq!(
            info.peer_identity.unwrap().dns_names,
            vec!["cli.homekv.local".to_string()]
        );
        drop(incoming);
        handle.await.unwrap();
    }

    #[test]
    fn der_parser_rejects_truncated_and_indefinite_length() {
        assert!(extract_peer_identity_from_der(&[]).is_err());
        assert!(extract_peer_identity_from_der(&[0x30, 0x80, 0x00, 0x00]).is_err());
        assert!(extract_peer_identity_from_der(&[0x30, 0x10, 0x01]).is_err());
    }
}
