#![cfg(unix)]

use std::fs;
use std::net::TcpListener as StdTcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use homekv::client::{ClientConfig, ClientError, HomeKvClient, RetryPolicy};
use homekv::data_model::DataError;
use homekv::data_plane::{decode_prefix_versioned, decode_response_v2, encode_request_v2, CodecLimitsV2, RequestPayloadV2, RequestV2, Status, FRAME_PREFIX_LEN};
use homekv::data_model::{DataCommand, SetCondition, TtlSpec};
use homekv::security::{
    write_hsau_client_preamble, RedactedToken, TlsClientConfig,
    TlsClientConnector, TlsClientTransport, DEFAULT_TLS_IO_BUFFER_BYTES,
};
use rcgen::{
    BasicConstraints, CertificateParams, DistinguishedName, DnType, ExtendedKeyUsagePurpose, IsCa,
    Issuer, KeyPair, KeyUsagePurpose, SanType,
};
use rustls::pki_types::CertificateDer;
use rustls::ProtocolVersion;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const HOMEKV_BIN: &str = env!("CARGO_BIN_EXE_homekv");
const HKVCTL_BIN: &str = env!("CARGO_BIN_EXE_hkvctl");

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(prefix: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock")
            .as_nanos();
        let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let path = std::env::temp_dir().join(format!("homekv-v100-tls-{prefix}-{pid}-{nanos}-{seq}"));
        fs::create_dir_all(&path).expect("create temp dir");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

struct ChildGuard {
    child: Option<Child>,
}

impl ChildGuard {
    fn new(child: Child) -> Self {
        Self { child: Some(child) }
    }

    fn try_wait(&mut self) -> std::io::Result<Option<ExitStatus>> {
        self.child.as_mut().expect("child").try_wait()
    }

    fn signal(&self, sig: libc::c_int) -> bool {
        let Some(child) = self.child.as_ref() else {
            return false;
        };
        let pid = child.id() as libc::pid_t;
        unsafe { libc::kill(pid, sig) == 0 }
    }

    fn signal_and_wait(&mut self, sig: libc::c_int, timeout: Duration) -> Option<ExitStatus> {
        let mut child = self.child.take()?;
        let pid = child.id() as libc::pid_t;
        let rc = unsafe { libc::kill(pid, sig) };
        if rc != 0 {
            let _ = child.kill();
            return child.wait().ok();
        }
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(status) = child.try_wait().expect("try_wait") {
                return Some(status);
            }
            if Instant::now() >= deadline {
                let _ = child.kill();
                return child.wait().ok();
            }
            std::thread::sleep(Duration::from_millis(25));
        }
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn free_tcp_port() -> u16 {
    StdTcpListener::bind("127.0.0.1:0")
        .expect("free tcp port")
        .local_addr()
        .expect("local_addr")
        .port()
}

fn free_udp_port() -> u16 {
    std::net::UdpSocket::bind("127.0.0.1:0")
        .expect("free udp port")
        .local_addr()
        .expect("local_addr")
        .port()
}

/// Minimal base64 PEM wrapper (rcgen is locked without the `pem` feature).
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
        out.push_str(std::str::from_utf8(chunk).expect("ascii b64"));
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

    fn issue_server(&self, cn: &str, sans: &[&str]) -> (String, String, Vec<u8>) {
        let san_vec: Vec<String> = sans.iter().map(|s| (*s).to_string()).collect();
        let mut params = CertificateParams::new(san_vec).expect("server params");
        let mut dn = DistinguishedName::new();
        dn.push(DnType::CommonName, cn);
        params.distinguished_name = dn;
        params.key_usages = vec![
            KeyUsagePurpose::DigitalSignature,
            KeyUsagePurpose::KeyEncipherment,
        ];
        params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth, ExtendedKeyUsagePurpose::ClientAuth];
        let key = KeyPair::generate().expect("server key");
        let cert = params.signed_by(&key, &self.issuer).expect("server cert");
        let der = cert.der().as_ref().to_vec();
        (
            der_to_pem("CERTIFICATE", &der),
            der_to_pem("PRIVATE KEY", &key.serialize_der()),
            der,
        )
    }

    fn issue_client(&self, cn: &str, dns_san: Option<&str>, uri_san: Option<&str>) -> (String, String) {
        let mut params = CertificateParams::new(Vec::<String>::new()).expect("client params");
        let mut dn = DistinguishedName::new();
        dn.push(DnType::CommonName, cn);
        params.distinguished_name = dn;
        if let Some(dns) = dns_san {
            params
                .subject_alt_names
                .push(SanType::DnsName(dns.try_into().expect("dns san")));
        }
        if let Some(uri) = uri_san {
            params
                .subject_alt_names
                .push(SanType::URI(uri.try_into().expect("uri san")));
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
}

fn write_file(dir: &Path, name: &str, content: &str) -> PathBuf {
    let p = dir.join(name);
    fs::write(&p, content).expect("write file");
    p
}

fn replace_file_atomic(target: &Path, content: &str) {
    let tmp = target.with_extension("tmp-rot");
    fs::write(&tmp, content).expect("write temp rotation file");
    fs::rename(&tmp, target).expect("rename rotation file");
}

fn fast_retry() -> RetryPolicy {
    RetryPolicy {
        max_attempts: 1,
        base_backoff_ms: 10,
        max_backoff_ms: 20,
        per_attempt_timeout_ms: 2_000,
        request_timeout_ms: 2_500,
    }
}

#[cfg(feature = "cluster-raft")]
fn cluster_retry() -> RetryPolicy {
    RetryPolicy {
        max_attempts: 40,
        base_backoff_ms: 50,
        max_backoff_ms: 250,
        per_attempt_timeout_ms: 2_000,
        request_timeout_ms: 15_000,
    }
}

fn make_connector(
    ca_path: &Path,
    cert_path: Option<&Path>,
    key_path: Option<&Path>,
    server_name: Option<&str>,
    timeout_ms: u64,
) -> Arc<TlsClientConnector> {
    let cfg = TlsClientConfig::new(
        Some(ca_path.to_path_buf()),
        cert_path.map(Path::to_path_buf),
        key_path.map(Path::to_path_buf),
        server_name.map(str::to_owned),
        timeout_ms,
    )
    .expect("valid tls client config");
    Arc::new(TlsClientConnector::from_config(&cfg).expect("tls connector"))
}

async fn connect_client(
    endpoint: &str,
    connector: Arc<TlsClientConnector>,
    token: Option<&str>,
    retry: RetryPolicy,
) -> Result<HomeKvClient, ClientError> {
    let tok = token.map(|t| RedactedToken::from_str_token(t).expect("valid token"));
    let transport = Arc::new(
        TlsClientTransport::new(Some(connector), None, tok, Duration::from_secs(5))
            .expect("tls client transport"),
    );
    let client = HomeKvClient::with_transport(
        ClientConfig::new(vec![endpoint.to_string()]).with_retry_policy(retry),
        transport,
    )?;
    client.topology().await?;
    Ok(client)
}

async fn https_get(
    connector: &TlsClientConnector,
    port: u16,
    path: &str,
    bearer: Option<&str>,
) -> Result<(u16, String), String> {
    let addr = format!("127.0.0.1:{port}");
    let mut stream = connector
        .connect(&addr, Some("localhost"))
        .await
        .map_err(|e| format!("https connect failed: {e}"))?;
    let mut req = format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n");
    if let Some(tok) = bearer {
        req.push_str(&format!("Authorization: Bearer {tok}\r\n"));
    }
    req.push_str("\r\n");
    stream
        .write_all(req.as_bytes())
        .await
        .map_err(|e| format!("https write failed: {e}"))?;
    stream
        .flush()
        .await
        .map_err(|e| format!("https flush failed: {e}"))?;
    let mut resp = Vec::new();
    match tokio::time::timeout(Duration::from_secs(3), stream.read_to_end(&mut resp)).await {
        Ok(Ok(_)) => {}
        Ok(Err(e)) if resp.is_empty() => return Err(format!("https read failed: {e}")),
        Ok(Err(_)) => {}
        Err(_) if resp.is_empty() => return Err("https read timed out".to_string()),
        Err(_) => {}
    }
    let text = String::from_utf8_lossy(&resp).into_owned();
    let code = text
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .ok_or_else(|| format!("missing HTTP status line (raw len={}): {text:?}", resp.len()))?;
    Ok((code, text))
}

async fn wait_for_https_ready(
    child: &mut ChildGuard,
    connector: &TlsClientConnector,
    metrics_port: u16,
    bearer: Option<&str>,
    timeout: Duration,
) {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(status) = child.try_wait().expect("try_wait") {
            let mut stderr = String::new();
            if let Some(mut se) = child.child.as_mut().and_then(|c| c.stderr.take()) {
                let _ = std::io::Read::read_to_string(&mut se, &mut stderr);
            }
            panic!("homekv exited prematurely with {status}; stderr={stderr}");
        }
        let last_err = match https_get(connector, metrics_port, "/readyz", bearer).await {
            Ok((200, _)) => return,
            Ok((code, body)) => format!("HTTP {code}: {body}"),
            Err(e) => e,
        };
        if Instant::now() >= deadline {
            let mut stderr = String::new();
            if let Some(mut child_proc) = child.child.take() {
                let _ = child_proc.kill();
                let _ = child_proc.wait();
                if let Some(mut se) = child_proc.stderr.take() {
                    let _ = std::io::Read::read_to_string(&mut se, &mut stderr);
                }
            }
            panic!("homekv did not become HTTPS /readyz=200 within {timeout:?}; last_err={last_err}; stderr={stderr}");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn count_prom_series(body: &str) -> usize {
    body.lines()
        .filter(|line| {
            let trimmed = line.trim();
            !trimmed.is_empty() && !trimmed.starts_with('#')
        })
        .count()
}

fn encode_hpack_literal(out: &mut Vec<u8>, name: &str, value: &str) {
    // RFC 7541 §6.2.2 literal header field without indexing, new name (0x00).
    out.push(0x00);
    assert!(name.len() < 127);
    out.push(name.len() as u8);
    out.extend_from_slice(name.as_bytes());
    assert!(value.len() < 127);
    out.push(value.len() as u8);
    out.extend_from_slice(value.as_bytes());
}

fn push_h2_frame(out: &mut Vec<u8>, frame_type: u8, flags: u8, stream_id: u32, payload: &[u8]) {
    let len = payload.len();
    out.push(((len >> 16) & 0xFF) as u8);
    out.push(((len >> 8) & 0xFF) as u8);
    out.push((len & 0xFF) as u8);
    out.push(frame_type);
    out.push(flags);
    out.extend_from_slice(&(stream_id & 0x7FFF_FFFF).to_be_bytes());
    out.extend_from_slice(payload);
}

fn find_grpc_status_in_raw_hpack(block: &[u8]) -> Option<String> {
    // Checks plain literal encoding first, then matches exact RFC 7541 Huffman bytes.
    if let Some(pos) = block.windows(11).position(|w| w == b"grpc-status") {
        let rest = &block[pos + 11..];
        if !rest.is_empty() {
            let vlen = (rest[0] & 0x7F) as usize;
            let is_huff = (rest[0] & 0x80) != 0;
            if !is_huff && rest.len() >= 1 + vlen {
                return std::str::from_utf8(&rest[1..1 + vlen])
                    .ok()
                    .map(str::to_owned);
            }
        }
    }
    // Check RFC 7541 Appendix B Huffman encoding of "grpc-status" (9B 3B 5E 54 1F 34 39 7F? Wait: decoded via helper below).
    decode_hpack_grpc_status(block)
}

/// Decodes literal header fields (plain or RFC 7541 Huffman) looking for `grpc-status`.
fn decode_hpack_grpc_status(block: &[u8]) -> Option<String> {
    let mut i = 0usize;
    while i < block.len() {
        let b = block[i];
        if (b & 0x80) != 0 {
            // Indexed header field (static/dynamic table — never grpc-status).
            let (_, next) = read_hpack_int(block, i, 7)?;
            i = next;
        } else if (b & 0x40) != 0 {
            // Literal with incremental indexing.
            let (idx, mut next) = read_hpack_int(block, i, 6)?;
            let name = if idx == 0 {
                let (s, n) = read_hpack_str(block, next)?;
                next = n;
                s
            } else {
                String::new()
            };
            let (val, n) = read_hpack_str(block, next)?;
            if name == "grpc-status" {
                return Some(val);
            }
            i = n;
        } else if (b & 0x20) != 0 {
            // Dynamic table size update.
            let (_, next) = read_hpack_int(block, i, 5)?;
            i = next;
        } else {
            // Literal without indexing (0x00) or never indexed (0x10).
            let (idx, mut next) = read_hpack_int(block, i, 4)?;
            let name = if idx == 0 {
                let (s, n) = read_hpack_str(block, next)?;
                next = n;
                s
            } else {
                String::new()
            };
            let (val, n) = read_hpack_str(block, next)?;
            if name == "grpc-status" {
                return Some(val);
            }
            i = n;
        }
    }
    None
}

fn read_hpack_int(buf: &[u8], pos: usize, prefix_bits: u8) -> Option<(usize, usize)> {
    if pos >= buf.len() {
        return None;
    }
    let mask = (1u8 << prefix_bits) - 1;
    let mut val = (buf[pos] & mask) as usize;
    let mut i = pos + 1;
    if val < mask as usize {
        return Some((val, i));
    }
    let mut shift = 0usize;
    loop {
        if i >= buf.len() {
            return None;
        }
        let b = buf[i];
        i += 1;
        val += ((b & 0x7F) as usize) << shift;
        if (b & 0x80) == 0 {
            return Some((val, i));
        }
        shift += 7;
    }
}

fn read_hpack_str(buf: &[u8], pos: usize) -> Option<(String, usize)> {
    if pos >= buf.len() {
        return None;
    }
    let is_huff = (buf[pos] & 0x80) != 0;
    let (len, start) = read_hpack_int(buf, pos, 7)?;
    let end = start.checked_add(len)?;
    if end > buf.len() {
        return None;
    }
    let raw = &buf[start..end];
    let s = if is_huff {
        hpack_huffman_decode_ascii(raw)
    } else {
        String::from_utf8_lossy(raw).into_owned()
    };
    Some((s, end))
}

/// Subset of RFC 7541 Appendix B Huffman codes covering digits, lowercase letters,
/// `-`, `_`, `:`, `.`, `/`, and space (enough to decode gRPC header names & status codes).
fn hpack_huffman_decode_ascii(bytes: &[u8]) -> String {
    const CODES: &[(u32, u8, char)] = &[
        (0x00, 5, '0'), (0x01, 5, '1'), (0x02, 5, '2'),
        (0x03, 5, 'a'), (0x04, 5, 'c'), (0x05, 5, 'e'),
        (0x06, 5, 'i'), (0x07, 5, 'o'), (0x08, 5, 's'), (0x09, 5, 't'),
        (0x14, 6, ' '), (0x15, 6, '%'), (0x16, 6, '-'), (0x17, 6, '.'), (0x18, 6, '/'),
        (0x19, 6, '3'), (0x1a, 6, '4'), (0x1b, 6, '5'), (0x1c, 6, '6'), (0x1d, 6, '7'),
        (0x1e, 6, '8'), (0x1f, 6, '9'), (0x20, 6, '='), (0x21, 6, 'A'), (0x22, 6, '_'),
        (0x23, 6, 'b'), (0x24, 6, 'd'), (0x25, 6, 'f'), (0x26, 6, 'g'), (0x27, 6, 'h'),
        (0x28, 6, 'l'), (0x29, 6, 'm'), (0x2a, 6, 'n'), (0x2b, 6, 'p'), (0x2c, 6, 'r'), (0x2d, 6, 'u'),
        (0x5c, 7, ':'), (0x5d, 7, 'B'), (0x5e, 7, 'C'), (0x5f, 7, 'D'), (0x60, 7, 'E'),
        (0x61, 7, 'F'), (0x62, 7, 'G'), (0x63, 7, 'H'), (0x64, 7, 'I'), (0x65, 7, 'J'),
        (0x66, 7, 'K'), (0x67, 7, 'L'), (0x68, 7, 'M'), (0x69, 7, 'N'), (0x6a, 7, 'O'),
        (0x6b, 7, 'P'), (0x6c, 7, 'Q'), (0x6d, 7, 'R'), (0x6e, 7, 'S'), (0x6f, 7, 'T'),
        (0x70, 7, 'U'), (0x71, 7, 'V'), (0x72, 7, 'W'), (0x73, 7, 'Y'),
        (0x74, 7, 'j'), (0x75, 7, 'k'), (0x76, 7, 'q'), (0x77, 7, 'v'), (0x78, 7, 'w'),
        (0x79, 7, 'x'), (0x7a, 7, 'y'), (0x7b, 7, 'z'),
    ];
    let mut out = String::new();
    let mut acc: u64 = 0;
    let mut bits: u8 = 0;
    for &b in bytes {
        if bits > 32 {
            return String::new();
        }
        acc = (acc << 8) | u64::from(b);
        bits += 8;
        loop {
            let mut matched = false;
            for &(code, len, ch) in CODES {
                if bits >= len && ((acc >> (bits - len)) as u32 & ((1u32 << len) - 1)) == code {
                    out.push(ch);
                    bits -= len;
                    acc &= if bits == 0 { 0 } else { u64::MAX >> (64 - bits) };
                    matched = true;
                    break;
                }
            }
            if !matched {
                break;
            }
        }
    }
    out
}

/// Sends a single unary gRPC call over real TLS (HTTP/2 cleartext-inside-TLS) and
/// returns `(Option<grpc_status>, raw_response_bytes)`.
async fn grpc_tls_unary_call(
    connector: &TlsClientConnector,
    port: u16,
    path: &str,
    auth_header: Option<&str>,
    grpc_msg: &[u8],
) -> (Option<String>, Vec<u8>) {
    let addr = format!("127.0.0.1:{port}");
    let mut stream = connector
        .connect(&addr, Some("localhost"))
        .await
        .expect("grpc TLS connect");
    let mut wire = Vec::new();
    // HTTP/2 connection preface + empty SETTINGS frame.
    wire.extend_from_slice(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n");
    push_h2_frame(&mut wire, 0x04, 0x00, 0, &[]);

    let mut hpack = Vec::new();
    encode_hpack_literal(&mut hpack, ":method", "POST");
    encode_hpack_literal(&mut hpack, ":scheme", "https");
    encode_hpack_literal(&mut hpack, ":path", path);
    encode_hpack_literal(&mut hpack, ":authority", &addr);
    encode_hpack_literal(&mut hpack, "content-type", "application/grpc");
    encode_hpack_literal(&mut hpack, "te", "trailers");
    if let Some(auth) = auth_header {
        encode_hpack_literal(&mut hpack, "authorization", auth);
    }
    // HEADERS frame (type=0x01, END_HEADERS=0x04) on stream 1.
    push_h2_frame(&mut wire, 0x01, 0x04, 1, &hpack);

    // 5-byte gRPC frame header (compressed=0, len=grpc_msg.len()).
    let mut data = Vec::with_capacity(5 + grpc_msg.len());
    data.push(0);
    data.extend_from_slice(&(grpc_msg.len() as u32).to_be_bytes());
    data.extend_from_slice(grpc_msg);
    // DATA frame (type=0x00, END_STREAM=0x01) on stream 1.
    push_h2_frame(&mut wire, 0x00, 0x01, 1, &data);

    stream.write_all(&wire).await.expect("write h2 request");
    stream.flush().await.expect("flush h2 request");

    let mut raw_all = Vec::new();
    let mut grpc_status = None;
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        let mut hdr = [0u8; 9];
        let rd = tokio::time::timeout(Duration::from_millis(500), stream.read_exact(&mut hdr)).await;
        match rd {
            Ok(Ok(_)) => {}
            _ => break,
        }
        let len = ((hdr[0] as usize) << 16) | ((hdr[1] as usize) << 8) | (hdr[2] as usize);
        let ftype = hdr[3];
        let flags = hdr[4];
        let sid = u32::from_be_bytes([hdr[5] & 0x7F, hdr[6], hdr[7], hdr[8]]);
        let mut payload = vec![0u8; len];
        if len > 0 {
            if stream.read_exact(&mut payload).await.is_err() {
                break;
            }
        }
        raw_all.extend_from_slice(&payload);
        // ACK server SETTINGS frame.
        if ftype == 0x04 && (flags & 0x01) == 0 {
            let mut ack = Vec::new();
            push_h2_frame(&mut ack, 0x04, 0x01, 0, &[]);
            let _ = stream.write_all(&ack).await;
            let _ = stream.flush().await;
        }
        if ftype == 0x01 && sid == 1 {
            if let Some(st) = find_grpc_status_in_raw_hpack(&payload) {
                grpc_status = Some(st);
            }
            if (flags & 0x01) != 0 {
                break;
            }
        }
        if ftype == 0x00 && sid == 1 && (flags & 0x01) != 0 {
            break;
        }
    }
    let _ = stream.shutdown().await;
    (grpc_status, raw_all)
}

async fn fetch_server_leaf_cert_der(connector: &TlsClientConnector, port: u16) -> Vec<u8> {
    let addr = format!("127.0.0.1:{port}");
    let stream = connector
        .connect(&addr, Some("localhost"))
        .await
        .expect("probe TLS connect");
    assert_eq!(stream.protocol_version(), Some(ProtocolVersion::TLSv1_3));
    assert_eq!(
        stream.io_buffer_sizes(),
        (DEFAULT_TLS_IO_BUFFER_BYTES, DEFAULT_TLS_IO_BUFFER_BYTES)
    );
    let certs: &[CertificateDer<'_>] = stream.peer_certificates().expect("server certs");
    certs[0].as_ref().to_vec()
}

fn spawn_single_node(
    grpc_port: u16,
    compact_port: u16,
    metrics_port: u16,
    extra_args: &[String],
) -> ChildGuard {
    let mut cmd = Command::new(HOMEKV_BIN);
    cmd.args([
        "--cluster_mode",
        "single",
        "--log_level",
        "warn",
        "--host",
        "127.0.0.1",
        "--port",
        &grpc_port.to_string(),
        "--compact_host",
        "127.0.0.1",
        "--compact_port",
        &compact_port.to_string(),
        "--metrics_host",
        "127.0.0.1",
        "--metrics_port",
        &metrics_port.to_string(),
        "--gossip_port",
        &free_udp_port().to_string(),
    ])
    .args(extra_args)
    .stdout(Stdio::null())
    .stderr(Stdio::piped());
    ChildGuard::new(cmd.spawn().expect("spawn homekv single"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn single_node_tls_rbac_bearer_hkvctl_timeout_and_sighup_rotation() {
    let dir = TempDir::new("single-tls");
    let ca = TestCa::generate("homekv-v100-ca");
    let (srv_v1_cert, srv_v1_key, srv_v1_der) = ca.issue_server("srv-v1", &["localhost", "127.0.0.1"]);
    let (srv_v2_cert, srv_v2_key, srv_v2_der) = ca.issue_server("srv-v2", &["localhost", "127.0.0.1"]);
    assert_ne!(srv_v1_der, srv_v2_der);

    let ca_path = write_file(dir.path(), "ca.pem", &ca.cert_pem);
    let cert_path = write_file(dir.path(), "srv.pem", &srv_v1_cert);
    let key_path = write_file(dir.path(), "srv.key", &srv_v1_key);

    let ro_tok = "v100_readonly_token_secret_0001";
    let rw_tok = "v100_readwrite_token_secret_002";
    let ad_tok = "v100_admin_super_token_sec_0003";
    let bad_tok = "v100_invalid_bearer_secret_9999";

    let auth_path = write_file(
        dir.path(),
        "auth.txt",
        &format!(
            "# Spec 0014 test policy\n\
             token:readonly:{ro_tok}\n\
             token:readwrite:{rw_tok}\n\
             token:admin:{ad_tok}\n"
        ),
    );
    let ro_tok_path = write_file(dir.path(), "ro.tok", &format!("{ro_tok}\n"));
    let rw_tok_path = write_file(dir.path(), "rw.tok", &format!("{rw_tok}\n"));

    let grpc_port = free_tcp_port();
    let compact_port = free_tcp_port();
    let metrics_port = free_tcp_port();

    let mut child = spawn_single_node(
        grpc_port,
        compact_port,
        metrics_port,
        &[
            "--tls_cert".into(), cert_path.to_string_lossy().into(),
            "--tls_key".into(), key_path.to_string_lossy().into(),
            "--tls_ca_cert".into(), ca_path.to_string_lossy().into(),
            "--tls_client_auth".into(), "none".into(),
            "--tls_handshake_timeout_ms".into(), "250".into(),
            "--auth_tokens_file".into(), auth_path.to_string_lossy().into(),
            "--require_auth".into(),
        ],
    );

    let connector = make_connector(&ca_path, None, None, Some("localhost"), 5_000);
    wait_for_https_ready(&mut child, &connector, metrics_port, Some(ro_tok), Duration::from_secs(10)).await;

    let dp_addr = format!("127.0.0.1:{compact_port}");

    // Initial leaf cert matches v1 and negotiates TLS 1.3 with 64 KiB buffers.
    assert_eq!(fetch_server_leaf_cert_der(&connector, compact_port).await, srv_v1_der);

    // 1. Authorized Data Plane v2 clients via HomeKvClient::with_transport(TlsClientTransport).
    let admin_cli = connect_client(&dp_addr, connector.clone(), Some(ad_tok), fast_retry())
        .await
        .expect("admin client connect");
    admin_cli.set(b"k-admin", b"v-admin").send().await.expect("admin set");
    assert_eq!(admin_cli.get(b"k-admin").await.unwrap(), Some(b"v-admin".to_vec()));

    let rw_cli = connect_client(&dp_addr, connector.clone(), Some(rw_tok), fast_retry())
        .await
        .expect("readwrite client connect");
    rw_cli.set(b"k-rw", b"v-rw").send().await.expect("rw set");
    assert_eq!(rw_cli.get(b"k-rw").await.unwrap(), Some(b"v-rw".to_vec()));

    let ro_cli = connect_client(&dp_addr, connector.clone(), Some(ro_tok), fast_retry())
        .await
        .expect("readonly client connect");
    assert_eq!(ro_cli.get(b"k-rw").await.unwrap(), Some(b"v-rw".to_vec()));
    let ro_write_err = ro_cli.set(b"k-denied", b"v").send().await.unwrap_err();
    assert!(
        matches!(ro_write_err, ClientError::Data(DataError::InvalidArgument(_))),
        "expected ReadOnly write rejection as DomainError/InvalidArgument, got {ro_write_err:?}"
    );

    // Also verify raw Data Plane v2 wire returns exact Status::DomainError.
    {
        let mut s = connector.connect(&dp_addr, Some("localhost")).await.unwrap();
        let tok = RedactedToken::from_str_token(ro_tok).unwrap();
        write_hsau_client_preamble(&mut s, &tok, Duration::from_secs(2)).await.unwrap();
        let req = RequestV2 {
            request_id: 42,
            shard_id: homekv::storage::shard_for_key(b"k-raw-denied").as_u16(),
            token: None,
            payload: RequestPayloadV2::Data(DataCommand::Set {
                key: b"k-raw-denied".to_vec(),
                value: b"nope".to_vec(),
                condition: SetCondition::Always,
                ttl: TtlSpec::Clear,
                return_prev: false,
            }),
        };
        let encoded = encode_request_v2(&req, CodecLimitsV2::default()).unwrap();
        s.write_all(&encoded).await.unwrap();
        s.flush().await.unwrap();
        let mut hdr = [0u8; FRAME_PREFIX_LEN];
        s.read_exact(&mut hdr).await.unwrap();
        let prefix = decode_prefix_versioned(&hdr, CodecLimitsV2::default().base).unwrap();
        let mut frame = hdr.to_vec();
        frame.resize(FRAME_PREFIX_LEN + prefix.payload_len as usize, 0);
        s.read_exact(&mut frame[FRAME_PREFIX_LEN..]).await.unwrap();
        let resp = decode_response_v2(&frame, CodecLimitsV2::default()).unwrap();
        assert_eq!(resp.status, Status::DomainError);
    }

    // 2. Bad token & missing token fail closed.
    assert!(connect_client(&dp_addr, connector.clone(), Some(bad_tok), fast_retry()).await.is_err());
    assert!(connect_client(&dp_addr, connector.clone(), None, fast_retry()).await.is_err());

    // Plaintext Data Plane client fails closed on TLS listener.
    assert!(HomeKvClient::connect(ClientConfig::new(vec![dp_addr.clone()]).with_retry_policy(fast_retry())).await.unwrap().topology().await.is_err());

    // 3. Silent TCP peer rejected after --tls_handshake_timeout_ms (250ms).
    {
        let start = Instant::now();
        let mut silent = TcpStream::connect(&dp_addr).await.expect("silent tcp connect");
        let mut buf = [0u8; 16];
        let rd = tokio::time::timeout(Duration::from_secs(2), silent.read(&mut buf))
            .await
            .expect("server must close silent peer promptly");
        let elapsed = start.elapsed();
        assert!(matches!(rd, Ok(0) | Err(_)), "expected EOF/reset, got {rd:?}");
        assert!(
            elapsed >= Duration::from_millis(180) && elapsed < Duration::from_millis(1500),
            "silent peer timeout out of bounds: {elapsed:?}"
        );
    }

    // 4. HTTPS Bearer enforcement on /healthz, /readyz, /metrics (zero secret leaks).
    for path in ["/healthz", "/readyz", "/metrics"] {
        let (code, body) = https_get(&connector, metrics_port, path, None).await.unwrap();
        assert_eq!(code, 401, "{path} without bearer: {body}");
        assert!(body.contains("WWW-Authenticate: Bearer"));
        assert!(!body.contains(ro_tok) && !body.contains(rw_tok) && !body.contains(ad_tok));

        let (code, body) = https_get(&connector, metrics_port, path, Some(bad_tok)).await.unwrap();
        assert_eq!(code, 401, "{path} with bad bearer: {body}");
        assert!(!body.contains(bad_tok) && !body.contains(ro_tok));

        let (code, body) = https_get(&connector, metrics_port, path, Some(ro_tok)).await.unwrap();
        assert_eq!(code, 200, "{path} with ro bearer: {body}");
        assert!(!body.contains(ro_tok) && !body.contains(rw_tok) && !body.contains(ad_tok));
        if path == "/metrics" {
            let (_, payload) = body.split_once("\r\n\r\n").unwrap();
            assert_eq!(count_prom_series(payload), 33, "single-mode metrics series count must stay 33");
        }
    }

    // 5. gRPC over TLS 1.3 Bearer enforcement (UNAUTHENTICATED=16, PERMISSION_DENIED=7, OK=0).
    let (st, raw) = grpc_tls_unary_call(&connector, grpc_port, "/homekv_service.HomeKvService/Metrics", None, &[]).await;
    assert_eq!(st.as_deref(), Some("16"), "missing bearer gRPC metrics should be 16; raw={raw:?}");
    let (st, raw) = grpc_tls_unary_call(&connector, grpc_port, "/homekv_service.HomeKvService/Metrics", Some(&format!("Bearer {bad_tok}")), &[]).await;
    assert_eq!(st.as_deref(), Some("16"), "bad bearer gRPC metrics should be 16");
    assert!(!String::from_utf8_lossy(&raw).contains(bad_tok));
    let (st, _) = grpc_tls_unary_call(&connector, grpc_port, "/homekv_service.HomeKvService/Metrics", Some(&format!("Bearer {ro_tok}")), &[]).await;
    assert_eq!(st.as_deref(), Some("0"), "ro bearer gRPC metrics should be 0");
    let (st, _) = grpc_tls_unary_call(&connector, grpc_port, "/homekv_service.HomeKvService/Get", Some(&format!("Bearer {ro_tok}")), &[]).await;
    assert_eq!(st.as_deref(), Some("0"), "ro bearer gRPC get should be 0");
    let (st, _) = grpc_tls_unary_call(&connector, grpc_port, "/homekv_service.HomeKvService/Set", Some(&format!("Bearer {ro_tok}")), &[]).await;
    assert_eq!(st.as_deref(), Some("7"), "ro bearer gRPC set should be 7 (PERMISSION_DENIED)");
    let (st, _) = grpc_tls_unary_call(&connector, grpc_port, "/homekv_service.HomeKvService/Set", Some(&format!("Bearer {rw_tok}")), &[]).await;
    assert_eq!(st.as_deref(), Some("0"), "rw bearer gRPC set should be 0");

    // 6. hkvctl end-to-end with --tls-ca-cert and --auth-token-file.
    let run_hkvctl = |args: &[&str]| {
        Command::new(HKVCTL_BIN)
            .args([
                "--endpoints",
                &dp_addr,
                "--tls-ca-cert",
                ca_path.to_str().unwrap(),
                "--tls-server-name",
                "localhost",
            ])
            .args(args)
            .output()
            .expect("run hkvctl")
    };
    let set_out = run_hkvctl(&["--auth-token-file", rw_tok_path.to_str().unwrap(), "set", "hkvctl-k", "hkvctl-v"]);
    assert!(set_out.status.success(), "hkvctl set failed: {}", String::from_utf8_lossy(&set_out.stderr));
    let get_out = run_hkvctl(&["--auth-token-file", ro_tok_path.to_str().unwrap(), "get", "hkvctl-k"]);
    assert!(get_out.status.success(), "hkvctl get failed: {}", String::from_utf8_lossy(&get_out.stderr));
    assert!(String::from_utf8_lossy(&get_out.stdout).contains("hkvctl-v"));
    let denied_out = run_hkvctl(&["--auth-token-file", ro_tok_path.to_str().unwrap(), "set", "hkvctl-deny", "x"]);
    assert!(!denied_out.status.success(), "readonly hkvctl set must fail");
    let health_out = run_hkvctl(&[
        "--auth-token-file", ro_tok_path.to_str().unwrap(),
        "--metrics-addr", &format!("127.0.0.1:{metrics_port}"),
        "health",
    ]);
    assert!(health_out.status.success(), "hkvctl health failed: {}", String::from_utf8_lossy(&health_out.stderr));
    let metrics_out = run_hkvctl(&[
        "--auth-token-file", ro_tok_path.to_str().unwrap(),
        "--metrics-addr", &format!("127.0.0.1:{metrics_port}"),
        "metrics",
    ]);
    assert!(metrics_out.status.success(), "hkvctl metrics failed: {}", String::from_utf8_lossy(&metrics_out.stderr));
    assert!(!String::from_utf8_lossy(&metrics_out.stdout).contains(ro_tok));

    // 7. SIGHUP corrupt reload preserves v1; valid v2 rotation updates new conns with zero drop on existing conn.
    replace_file_atomic(&cert_path, "-----BEGIN CERTIFICATE-----\nCORRUPT\n-----END CERTIFICATE-----\n");
    assert!(child.signal(libc::SIGHUP));
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(fetch_server_leaf_cert_der(&connector, compact_port).await, srv_v1_der, "corrupt SIGHUP must keep v1");
    assert_eq!(rw_cli.get(b"hkvctl-k").await.unwrap(), Some(b"hkvctl-v".to_vec()));

    replace_file_atomic(&cert_path, &srv_v2_cert);
    replace_file_atomic(&key_path, &srv_v2_key);
    assert!(child.signal(libc::SIGHUP));
    let rot_deadline = Instant::now() + Duration::from_secs(3);
    loop {
        if fetch_server_leaf_cert_der(&connector, compact_port).await == srv_v2_der {
            break;
        }
        assert!(Instant::now() < rot_deadline, "SIGHUP failed to rotate server cert to v2");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // Pre-SIGHUP connection continues operating cleanly without drop!
    rw_cli.set(b"post-sighup", b"still-alive").send().await.expect("existing conn post-SIGHUP set");
    assert_eq!(admin_cli.get(b"post-sighup").await.unwrap(), Some(b"still-alive".to_vec()));

    let exit = child.signal_and_wait(libc::SIGTERM, Duration::from_secs(10)).expect("SIGTERM exit");
    assert_eq!(exit.code(), Some(0), "expected clean SIGTERM exit 0, got {exit:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn single_node_mtls_require_hsau_and_replayable_hk_prefix() {
    let dir = TempDir::new("single-mtls");
    let ca = TestCa::generate("mtls-trusted-ca");
    let untrusted_ca = TestCa::generate("mtls-untrusted-ca");
    let (srv_cert, srv_key, _) = ca.issue_server("srv", &["localhost", "127.0.0.1"]);
    let (rw_cert, rw_key) = ca.issue_client("rw-cn", Some("rw-client.homekv.local"), None);
    let (ro_cert, ro_key) = ca.issue_client("ro-cn-client", None, None);
    let (untrusted_cert, untrusted_key) = untrusted_ca.issue_client("rw-cn", Some("rw-client.homekv.local"), None);

    let ca_path = write_file(dir.path(), "ca.pem", &ca.cert_pem);
    let cert_path = write_file(dir.path(), "srv.pem", &srv_cert);
    let key_path = write_file(dir.path(), "srv.key", &srv_key);
    let rw_cert_path = write_file(dir.path(), "rw.pem", &rw_cert);
    let rw_key_path = write_file(dir.path(), "rw.key", &rw_key);
    let ro_cert_path = write_file(dir.path(), "ro.pem", &ro_cert);
    let ro_key_path = write_file(dir.path(), "ro.key", &ro_key);
    let untrusted_cert_path = write_file(dir.path(), "bad.pem", &untrusted_cert);
    let untrusted_key_path = write_file(dir.path(), "bad.key", &untrusted_key);

    let ad_tok = "mtls_hsau_admin_token_000001";
    let bad_tok = "mtls_hsau_bad_token_99999999";
    let auth_path = write_file(
        dir.path(),
        "auth.txt",
        &format!(
            "mtls:readwrite:rw-client.homekv.local\n\
             mtls:readonly:ro-cn-client\n\
             token:admin:{ad_tok}\n"
        ),
    );

    let grpc_port = free_tcp_port();
    let compact_port = free_tcp_port();
    let metrics_port = free_tcp_port();

    let mut child = spawn_single_node(
        grpc_port,
        compact_port,
        metrics_port,
        &[
            "--tls_cert".into(), cert_path.to_string_lossy().into(),
            "--tls_key".into(), key_path.to_string_lossy().into(),
            "--tls_ca_cert".into(), ca_path.to_string_lossy().into(),
            "--tls_client_auth".into(), "require".into(),
            "--auth_tokens_file".into(), auth_path.to_string_lossy().into(),
            "--require_auth".into(),
        ],
    );

    let rw_conn = make_connector(&ca_path, Some(&rw_cert_path), Some(&rw_key_path), Some("localhost"), 5_000);
    let ro_conn = make_connector(&ca_path, Some(&ro_cert_path), Some(&ro_key_path), Some("localhost"), 5_000);
    let no_cert_conn = make_connector(&ca_path, None, None, Some("localhost"), 5_000);
    let untrusted_conn = make_connector(&ca_path, Some(&untrusted_cert_path), Some(&untrusted_key_path), Some("localhost"), 5_000);

    wait_for_https_ready(&mut child, &ro_conn, metrics_port, None, Duration::from_secs(10)).await;
    let dp_addr = format!("127.0.0.1:{compact_port}");

    // Pure-mTLS "HK" replayable prefix (no HSAU token!).
    let rw_cli = connect_client(&dp_addr, rw_conn.clone(), None, fast_retry()).await.expect("pure mTLS rw connect");
    rw_cli.set(b"mtls-k", b"mtls-v").send().await.expect("pure mTLS rw set");
    assert_eq!(rw_cli.get(b"mtls-k").await.unwrap(), Some(b"mtls-v".to_vec()));

    let ro_cli = connect_client(&dp_addr, ro_conn.clone(), None, fast_retry()).await.expect("pure mTLS ro CN connect");
    assert_eq!(ro_cli.get(b"mtls-k").await.unwrap(), Some(b"mtls-v".to_vec()));
    assert!(matches!(
        ro_cli.set(b"mtls-deny", b"x").send().await.unwrap_err(),
        ClientError::Data(DataError::InvalidArgument(_))
    ));

    // "HSAU" preamble over mTLS: valid admin token upgrades ro-cn-client; bad token fails closed (no mTLS fallback!).
    let ro_elevated = connect_client(&dp_addr, ro_conn.clone(), Some(ad_tok), fast_retry()).await.expect("HSAU over mTLS");
    ro_elevated.set(b"hsau-k", b"upgraded").send().await.expect("HSAU admin set");
    assert_eq!(ro_cli.get(b"hsau-k").await.unwrap(), Some(b"upgraded".to_vec()));
    assert!(connect_client(&dp_addr, rw_conn.clone(), Some(bad_tok), fast_retry()).await.is_err());

    // Missing client cert and untrusted CA client cert fail closed.
    assert!(connect_client(&dp_addr, no_cert_conn.clone(), None, fast_retry()).await.is_err());
    assert!(connect_client(&dp_addr, untrusted_conn.clone(), None, fast_retry()).await.is_err());
    assert!(https_get(&no_cert_conn, metrics_port, "/readyz", None).await.is_err());
    assert!(https_get(&untrusted_conn, metrics_port, "/readyz", None).await.is_err());

    // HTTP & gRPC: valid mTLS accepted, bad Bearer MUST NOT fall back to mTLS.
    let (code, _) = https_get(&ro_conn, metrics_port, "/metrics", None).await.unwrap();
    assert_eq!(code, 200);
    let (code, _) = https_get(&rw_conn, metrics_port, "/metrics", Some(bad_tok)).await.unwrap();
    assert_eq!(code, 401);

    let (st, _) = grpc_tls_unary_call(&ro_conn, grpc_port, "/homekv_service.HomeKvService/Get", None, &[]).await;
    assert_eq!(st.as_deref(), Some("0"));
    let (st, _) = grpc_tls_unary_call(&ro_conn, grpc_port, "/homekv_service.HomeKvService/Set", None, &[]).await;
    assert_eq!(st.as_deref(), Some("7"));
    let (st, _) = grpc_tls_unary_call(&rw_conn, grpc_port, "/homekv_service.HomeKvService/Get", Some(&format!("Bearer {bad_tok}")), &[]).await;
    assert_eq!(st.as_deref(), Some("16"));

    let exit = child.signal_and_wait(libc::SIGTERM, Duration::from_secs(10)).expect("SIGTERM exit");
    assert_eq!(exit.code(), Some(0));
}

#[cfg(feature = "cluster-raft")]
fn key_for_shard(target_shard: u16, prefix: &str) -> Vec<u8> {
    for i in 0..50_000u32 {
        let key = format!("{prefix}-{i}").into_bytes();
        if homekv::storage::shard_for_key(&key).as_u16() == target_shard {
            return key;
        }
    }
    panic!("could not find key for shard {target_shard}");
}

#[cfg(feature = "cluster-raft")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multiprocess_raft_three_nodes_peer_mtls_and_data_auth() {
    let dir = TempDir::new("raft-mtls");
    let ca = TestCa::generate("raft-mtls-ca");
    let (node_cert, node_key, _) = ca.issue_server("raft-node", &["localhost", "127.0.0.1"]);
    let (cli_cert, cli_key) = ca.issue_client("raft-cli", Some("raft-client.homekv.local"), None);

    let ca_path = write_file(dir.path(), "ca.pem", &ca.cert_pem);
    let node_cert_path = write_file(dir.path(), "node.pem", &node_cert);
    let node_key_path = write_file(dir.path(), "node.key", &node_key);
    let cli_cert_path = write_file(dir.path(), "cli.pem", &cli_cert);
    let cli_key_path = write_file(dir.path(), "cli.key", &cli_key);

    let rw_tok = "raft_dp_readwrite_secret_0001";
    let ro_tok = "raft_dp_readonly_secret_00002";
    let auth_path = write_file(
        dir.path(),
        "auth.txt",
        &format!(
            "mtls:admin:raft-client.homekv.local\n\
             token:readwrite:{rw_tok}\n\
             token:readonly:{ro_tok}\n"
        ),
    );

    let specs: Vec<(u64, u16, u16, u16, PathBuf)> = (1u64..=3)
        .map(|id| {
            let data = dir.path().join(format!("node-{id}"));
            fs::create_dir_all(&data).unwrap();
            (id, free_tcp_port(), free_tcp_port(), free_tcp_port(), data)
        })
        .collect();
    let raft_peers = specs
        .iter()
        .map(|(id, pp, _, _, _)| format!("{id}=127.0.0.1:{pp}"))
        .collect::<Vec<_>>()
        .join(",");
    let raft_data_peers = specs
        .iter()
        .map(|(id, _, dp, _, _)| format!("{id}=127.0.0.1:{dp}"))
        .collect::<Vec<_>>()
        .join(",");

    let mut children = Vec::new();
    for (id, peer_port, compact_port, metrics_port, data_dir) in &specs {
        let mut cmd = Command::new(HOMEKV_BIN);
        cmd.args([
            "--cluster_mode", "raft",
            "--log_level", "warn",
            "--placement_cluster_id", "homekv-c2mtls001",
            "--placement_shards", "0,1",
            "--placement_node_ids", "1,2,3",
            "--placement_data_dir", data_dir.to_str().unwrap(),
            "--raft_node_id", &id.to_string(),
            "--raft_peer_bind", &format!("127.0.0.1:{peer_port}"),
            "--raft_peers", &raft_peers,
            "--raft_data_peers", &raft_data_peers,
            "--compact_host", "127.0.0.1",
            "--compact_port", &compact_port.to_string(),
            "--metrics_host", "127.0.0.1",
            "--metrics_port", &metrics_port.to_string(),
            "--tls_cert", node_cert_path.to_str().unwrap(),
            "--tls_key", node_key_path.to_str().unwrap(),
            "--tls_ca_cert", ca_path.to_str().unwrap(),
            "--tls_client_auth", "require",
            "--raft_peer_tls",
            "--auth_tokens_file", auth_path.to_str().unwrap(),
            "--require_auth",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
        children.push(ChildGuard::new(cmd.spawn().expect("spawn raft mtls node")));
    }

    let cli_conn = make_connector(&ca_path, Some(&cli_cert_path), Some(&cli_key_path), Some("localhost"), 5_000);
    let no_cert_conn = make_connector(&ca_path, None, None, Some("localhost"), 5_000);

    for (idx, (_, _, _, mp, _)) in specs.iter().enumerate() {
        wait_for_https_ready(&mut children[idx], &cli_conn, *mp, Some(ro_tok), Duration::from_secs(20)).await;
    }

    // Unauthenticated client fails TLS handshake on /readyz.
    assert!(https_get(&no_cert_conn, specs[0].3, "/readyz", None).await.is_err());

    // Plaintext HKRW peer is rejected on --raft_peer_tls listener.
    {
        let mut plain = TcpStream::connect(format!("127.0.0.1:{}", specs[0].1)).await.unwrap();
        let _ = plain.write_all(b"HKRW\x01\x00\x00\x00").await;
        let mut buf = Vec::new();
        let rd = tokio::time::timeout(Duration::from_secs(2), plain.read_to_end(&mut buf)).await.unwrap();
        let is_tls_fatal_alert = buf.len() >= 7 && buf[0] == 0x15 && buf[5] == 0x02;
        assert!(
            matches!(rd, Err(_)) || buf.is_empty() || is_tls_fatal_alert,
            "plaintext Raft peer must be rejected; rd={rd:?} buf={buf:?}"
        );
    }

    // Linearizable writes & reads via HomeKvClient + TLS + HSAU bearer across shards 0 and 1.
    let endpoints: Vec<String> = specs.iter().map(|(_, _, dp, _, _)| format!("127.0.0.1:{dp}")).collect();
    let tok = RedactedToken::from_str_token(rw_tok).unwrap();
    let transport = Arc::new(
        TlsClientTransport::new(Some(cli_conn.clone()), None, Some(tok), Duration::from_secs(5)).unwrap(),
    );
    let client = HomeKvClient::with_transport(
        ClientConfig::new(endpoints).with_retry_policy(cluster_retry()),
        transport,
    )
    .expect("raft TLS client connect");

    let k0 = key_for_shard(0, "c2-raft-s0");
    let k1 = key_for_shard(1, "c2-raft-s1");
    client.set(&k0, b"val-s0").send().await.expect("raft TLS set shard 0");
    client.set(&k1, b"val-s1").send().await.expect("raft TLS set shard 1");
    assert_eq!(client.get(&k0).await.unwrap(), Some(b"val-s0".to_vec()));
    assert_eq!(client.get(&k1).await.unwrap(), Some(b"val-s1".to_vec()));

    // Check read-only value via pure mTLS / DataValue sanity (confirm zero secret leak in metrics).
    let (code, body) = https_get(&cli_conn, specs[0].3, "/metrics", Some(ro_tok)).await.unwrap();
    assert_eq!(code, 200);
    assert!(!body.contains(rw_tok) && !body.contains(ro_tok));

    // Clean SIGTERM exit 0 across all 3 Raft processes.
    for mut g in children {
        let exit = g.signal_and_wait(libc::SIGTERM, Duration::from_secs(15)).expect("raft SIGTERM exit");
        assert_eq!(exit.code(), Some(0), "expected raft node SIGTERM exit 0, got {exit:?}");
    }
}

#[test]
fn startup_flags_fail_closed_matrix() {
    let dir = TempDir::new("startup-fail");
    let ca = TestCa::generate("startup-ca");
    let (cert, key, _) = ca.issue_server("srv", &["localhost", "127.0.0.1"]);
    let ca_path = write_file(dir.path(), "ca.pem", &ca.cert_pem);
    let cert_path = write_file(dir.path(), "srv.pem", &cert);
    let key_path = write_file(dir.path(), "srv.key", &key);
    let empty_auth = write_file(dir.path(), "empty.txt", "# no entries\n");
    let mtls_only = write_file(dir.path(), "mtls.txt", "mtls:readonly:reader.local\n");
    let leak_secret = "never_leak_this_bad_startup_secret_777";
    let bad_auth = write_file(dir.path(), "bad.txt", &format!("token:invalidrole:{leak_secret}\n"));

    let cases: Vec<(&str, Vec<String>)> = vec![
        ("cert-without-key", vec!["--tls_cert".into(), cert_path.to_string_lossy().into()]),
        ("key-without-cert", vec!["--tls_key".into(), key_path.to_string_lossy().into()]),
        ("require-without-ca", vec![
            "--tls_cert".into(), cert_path.to_string_lossy().into(),
            "--tls_key".into(), key_path.to_string_lossy().into(),
            "--tls_client_auth".into(), "require".into(),
        ]),
        ("optional-without-ca", vec![
            "--tls_cert".into(), cert_path.to_string_lossy().into(),
            "--tls_key".into(), key_path.to_string_lossy().into(),
            "--tls_client_auth".into(), "optional".into(),
        ]),
        ("require-auth-no-file", vec!["--require_auth".into()]),
        ("require-auth-empty-file", vec![
            "--require_auth".into(),
            "--auth_tokens_file".into(), empty_auth.to_string_lossy().into(),
        ]),
        ("raft-peer-tls-without-ca", vec![
            "--tls_cert".into(), cert_path.to_string_lossy().into(),
            "--tls_key".into(), key_path.to_string_lossy().into(),
            "--raft_peer_tls".into(),
        ]),
        ("raft-peer-tls-without-cert-key", vec![
            "--tls_ca_cert".into(), ca_path.to_string_lossy().into(),
            "--raft_peer_tls".into(),
        ]),
        ("timeout-zero", vec!["--tls_handshake_timeout_ms".into(), "0".into()]),
        ("timeout-too-high", vec!["--tls_handshake_timeout_ms".into(), "60001".into()]),
        ("mtls-only-with-client-auth-none", vec![
            "--tls_cert".into(), cert_path.to_string_lossy().into(),
            "--tls_key".into(), key_path.to_string_lossy().into(),
            "--tls_ca_cert".into(), ca_path.to_string_lossy().into(),
            "--tls_client_auth".into(), "none".into(),
            "--auth_tokens_file".into(), mtls_only.to_string_lossy().into(),
            "--require_auth".into(),
        ]),
        ("malformed-auth-file", vec![
            "--auth_tokens_file".into(), bad_auth.to_string_lossy().into(),
            "--require_auth".into(),
        ]),
    ];

    for (name, extra) in cases {
        let out = Command::new(HOMEKV_BIN)
            .args([
                "--cluster_mode", "single",
                "--host", "127.0.0.1",
                "--port", &free_tcp_port().to_string(),
                "--compact_host", "127.0.0.1",
                "--compact_port", &free_tcp_port().to_string(),
            ])
            .args(&extra)
            .output()
            .expect("spawn homekv invalid case");
        assert!(!out.status.success(), "case '{name}' must fail closed at startup");
        let combined = format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(
            !combined.contains(leak_secret),
            "case '{name}' leaked secret in startup output: {combined}"
        );
    }
}
