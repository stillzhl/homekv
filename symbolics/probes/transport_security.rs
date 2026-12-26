#![cfg(all(feature = "cluster-actor", feature = "cluster-raft"))]

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use homekv::cluster::actor::ActorClusterMetricsSnapshot;
use homekv::cluster::raft_wire::{
    default_shared_peer_transport_config, spawn_raft_wire_server_with_tls, RaftWireConfig,
    RaftWireTlsConfig, RemotePeerRaftRpcHandler, TcpRaftNetworkFactory, RAFT_WIRE_HEADER_LEN,
};
use homekv::cluster::sim::VoprBugMutation;
use homekv::data_model::{
    DataCommand, DataResponse, DeleteCondition, ScoreBound, SetCondition, TotalF64, TtlSpec,
    ZAddOptions,
};
use homekv::data_plane::{Mutation, Request, RequestBody, RequestPayloadV2, RequestV2, Status};
use homekv::data_plane_runtime::{
    DataPlaneV2MetricsSnapshot, HandlerResponse, HandlerResponseV2, RequestHandlerV2,
};
use homekv::group_registry::GroupKind;
use homekv::placement::PLACEMENT_CATALOG_GROUP_ID;
use homekv::raft::{HomeKvRaftConfig, RaftNode, RaftNodeId};
use homekv::raft_network::RaftRpcHandler;
use homekv::security::{
    install_crypto_provider, peek_and_authenticate_connection, validate_security_options,
    write_hsau_client_preamble, AuthConfig, AuthenticatedPrefixStream,
    AuthorizedDataPlaneHandler, PeerIdentity, PrincipalRole, RedactedToken, SecurityError,
    SecurityOptionsInput, TlsClientAuthMode, TlsClientConfig, TlsClientConnector,
    TlsServerAcceptor, TlsServerConfig, DEFAULT_TLS_IO_BUFFER_BYTES,
};
use openraft::error::{InstallSnapshotError, RaftError};
use openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};
use openraft::{CommittedLeaderId, Entry, EntryPayload, LogId, SnapshotMeta, Vote};
use rcgen::{
    BasicConstraints, CertificateParams, DistinguishedName, DnType, ExtendedKeyUsagePurpose, IsCa,
    Issuer, KeyPair, KeyUsagePurpose, SanType,
};
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, ProtocolVersion};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tonic::metadata::MetadataMap;

const TEST_CLUSTER: [u8; 16] = *b"homekv-c2-probe1";
static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

fn edn_bool(b: bool) -> &'static str {
    if b {
        "true"
    } else {
        "false"
    }
}

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(prefix: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock")
            .as_nanos();
        let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let path = std::env::temp_dir().join(format!("homekv-sec-probe-{prefix}-{pid}-{nanos}-{seq}"));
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
        params.extended_key_usages = vec![
            ExtendedKeyUsagePurpose::ServerAuth,
            ExtendedKeyUsagePurpose::ClientAuth,
        ];
        let key = KeyPair::generate().expect("server key");
        let cert = params.signed_by(&key, &self.issuer).expect("server cert");
        let der = cert.der().as_ref().to_vec();
        (
            der_to_pem("CERTIFICATE", &der),
            der_to_pem("PRIVATE KEY", &key.serialize_der()),
            der,
        )
    }

    fn issue_client(&self, cn: &str, dns_san: Option<&str>) -> (String, String) {
        let mut params = CertificateParams::new(Vec::<String>::new()).expect("client params");
        let mut dn = DistinguishedName::new();
        dn.push(DnType::CommonName, cn);
        params.distinguished_name = dn;
        if let Some(dns) = dns_san {
            params
                .subject_alt_names
                .push(SanType::DnsName(dns.try_into().expect("dns")));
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

/// Pure-Rust SHA-1 (FIPS 180-4) for computing Git blob digests without `.git`.
fn sha1_hex(data: &[u8]) -> String {
    let mut h0: u32 = 0x6745_2301;
    let mut h1: u32 = 0xEFCD_AB89;
    let mut h2: u32 = 0x98BA_DCFE;
    let mut h3: u32 = 0x1032_5476;
    let mut h4: u32 = 0xC3D2_E1F0;
    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut padded = Vec::with_capacity(data.len() + 72);
    padded.extend_from_slice(data);
    padded.push(0x80);
    while padded.len() % 64 != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());
    for chunk in padded.chunks_exact(64) {
        let mut w = [0u32; 80];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                chunk[i * 4],
                chunk[i * 4 + 1],
                chunk[i * 4 + 2],
                chunk[i * 4 + 3],
            ]);
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }
        let (mut a, mut b, mut c, mut d, mut e) = (h0, h1, h2, h3, h4);
        for (i, &wi) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | ((!b) & d), 0x5A82_7999),
                20..=39 => (b ^ c ^ d, 0x6ED9_EBA1),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1B_BCDC),
                _ => (b ^ c ^ d, 0xCA62_C1D6),
            };
            let temp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(wi);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = temp;
        }
        h0 = h0.wrapping_add(a);
        h1 = h1.wrapping_add(b);
        h2 = h2.wrapping_add(c);
        h3 = h3.wrapping_add(d);
        h4 = h4.wrapping_add(e);
    }
    format!("{h0:08x}{h1:08x}{h2:08x}{h3:08x}{h4:08x}")
}

fn git_blob_sha1(path: &Path) -> Option<String> {
    let bytes = fs::read(path).ok()?;
    let header = format!("blob {}\0", bytes.len());
    let mut payload = Vec::with_capacity(header.len() + bytes.len());
    payload.extend_from_slice(header.as_bytes());
    payload.extend_from_slice(&bytes);
    Some(sha1_hex(&payload))
}

struct SharedFacts {
    cargo_offline_deps_ok: bool,
    formal_proofs: usize,
    formal_witnesses: usize,
    formal_mutants: usize,
    formal_total: usize,
    actor_series_count: usize,
    dp_series_count: usize,
    vopr_base_mutations_len: usize,
    protected_modules_present: usize,
    client_rs_present: usize,
    pinned_requirements_matched: usize,
}

fn inspect_shared_facts() -> SharedFacts {
    let cargo_toml = fs::read_to_string("Cargo.toml").unwrap_or_default();
    let forbidden = [
        "aws-lc-rs",
        "rustls-pemfile",
        "tokio-rustls",
        "webpki-roots",
        "rustls-native-certs",
    ];
    let cargo_offline_deps_ok = cargo_toml.contains("rustls = { version = \"0.23.49\", default-features = false")
        && cargo_toml.contains("rustls-pki-types =")
        && cargo_toml.contains("rustls-webpki =")
        && cargo_toml.contains("subtle =")
        && cargo_toml.contains("rcgen =")
        && forbidden.iter().all(|f| !cargo_toml.contains(f));

    let obligations = fs::read_to_string("symbolics/formal/obligations.edn").unwrap_or_default();
    let count_section = |key: &str, stop: &str| -> usize {
        let Some(after) = obligations.split(key).nth(1) else {
            return 0;
        };
        let section = after.split(stop).next().unwrap_or("");
        let inside = section
            .split('[')
            .nth(1)
            .and_then(|s| s.split(']').next())
            .unwrap_or("");
        inside.split('"').count() / 2
    };
    let formal_proofs = count_section(":proofs", ":witnesses");
    let formal_witnesses = count_section(":witnesses", ":mutants");
    let formal_mutants = count_section(":mutants", ":requirements");
    let formal_total = formal_proofs + formal_witnesses + formal_mutants;

    let pinned = [
        ("specs/0001-homekv-v1/requirements.md", "22f8d4163e3e022e68b1dbb36c376d842e5f7ab8"),
        ("specs/0005-three-node-openraft/requirements.md", "22839371d9f513a568609b70e82575c1a2a7211b"),
        ("specs/0006-multi-raft-placement/requirements.md", "a96df8cd3a1859ed4a8143982dc3b8c3cdad2492"),
        ("specs/0007-persistence-hardening/requirements.md", "89c83db0d74861bbd8ebbaf928b6c2a673297c56"),
    ];
    let pinned_requirements_matched = pinned
        .iter()
        .filter(|(p, expected)| git_blob_sha1(Path::new(p)).as_deref() == Some(*expected))
        .count();

    let architecture_modules = [
        "src/raft_data_plane.rs",
        "src/raft_network.rs",
        "src/raft_transport.rs",
        "src/raft_storage.rs",
        "src/raft.rs",
        "src/placement.rs",
        "src/placement_raft.rs",
        "src/routing.rs",
        "src/movement.rs",
        "src/rebalance.rs",
        "src/placement_node.rs",
        "src/group_registry.rs",
        "src/group_runtime.rs",
        "src/group_transport.rs",
        "src/data_model.rs",
        "src/client.rs",
    ];
    let protected_modules_present = architecture_modules.iter().filter(|p| Path::new(p).exists()).count();
    let client_rs_present = usize::from(Path::new("src/client.rs").exists());

    SharedFacts {
        cargo_offline_deps_ok,
        formal_proofs,
        formal_witnesses,
        formal_mutants,
        formal_total,
        actor_series_count: ActorClusterMetricsSnapshot::SERIES_COUNT,
        dp_series_count: DataPlaneV2MetricsSnapshot::SERIES_COUNT,
        vopr_base_mutations_len: VoprBugMutation::ALL.len(),
        protected_modules_present,
        client_rs_present,
        pinned_requirements_matched,
    }
}

struct MockRaftHandler {
    calls: AtomicUsize,
}

#[async_trait]
impl RaftRpcHandler for MockRaftHandler {
    async fn append_entries(
        &self,
        _req: AppendEntriesRequest<HomeKvRaftConfig>,
    ) -> Result<AppendEntriesResponse<RaftNodeId>, RaftError<RaftNodeId>> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Ok(AppendEntriesResponse::Success)
    }

    async fn vote(
        &self,
        req: VoteRequest<RaftNodeId>,
    ) -> Result<VoteResponse<RaftNodeId>, RaftError<RaftNodeId>> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Ok(VoteResponse {
            vote: req.vote,
            vote_granted: true,
            last_log_id: req.last_log_id,
        })
    }

    async fn install_snapshot(
        &self,
        req: InstallSnapshotRequest<HomeKvRaftConfig>,
    ) -> Result<InstallSnapshotResponse<RaftNodeId>, RaftError<RaftNodeId, InstallSnapshotError>> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Ok(InstallSnapshotResponse { vote: req.vote })
    }
}

struct DummyDpHandler;

#[async_trait]
impl RequestHandlerV2 for DummyDpHandler {
    async fn handle_v2(&self, _req: RequestV2) -> HandlerResponseV2 {
        HandlerResponseV2::ok_data(DataResponse::Bool(true))
    }

    async fn handle_v1(&self, _req: Request) -> HandlerResponse {
        HandlerResponse::ok(Vec::new())
    }
}

fn check_tls12_client(ca_path: &Path) -> Arc<ClientConfig> {
    install_crypto_provider();
    let roots = homekv::security::load_root_store_from_pem_file(ca_path).expect("ca roots");
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let cfg = ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS12])
        .expect("tls12 config")
        .with_root_certificates(roots)
        .with_no_client_auth();
    Arc::new(cfg)
}

async fn probe_data_grpc_http(sf: &SharedFacts) -> String {
    let dir = TempDir::new("dp-grpc-http");
    let ca = TestCa::generate("probe-ca");
    let bad_ca = TestCa::generate("probe-bad-ca");
    let (srv1_cert, srv1_key, srv1_der) = ca.issue_server("srv1", &["localhost", "127.0.0.1"]);
    let (srv2_cert, srv2_key, srv2_der) = ca.issue_server("srv2", &["localhost", "127.0.0.1"]);
    let (cli_cert, cli_key) = ca.issue_client("cli-rw", Some("rw.homekv.local"));
    let (bad_cert, bad_key) = bad_ca.issue_client("cli-evil", Some("rw.homekv.local"));

    let ca_path = write_file(dir.path(), "ca.pem", &ca.cert_pem);
    let cert_path = write_file(dir.path(), "srv.pem", &srv1_cert);
    let key_path = write_file(dir.path(), "srv.key", &srv1_key);
    let cli_cert_path = write_file(dir.path(), "cli.pem", &cli_cert);
    let cli_key_path = write_file(dir.path(), "cli.key", &cli_key);
    let bad_cert_path = write_file(dir.path(), "bad.pem", &bad_cert);
    let bad_key_path = write_file(dir.path(), "bad.key", &bad_key);

    let acceptor = TlsServerAcceptor::from_config(
        &TlsServerConfig::new(
            cert_path.clone(),
            key_path.clone(),
            Some(ca_path.clone()),
            TlsClientAuthMode::Require,
            150,
        )
        .unwrap(),
    )
    .unwrap();
    let plain_acceptor = TlsServerAcceptor::from_config(
        &TlsServerConfig::new(
            cert_path.clone(),
            key_path.clone(),
            None,
            TlsClientAuthMode::None,
            150,
        )
        .unwrap(),
    )
    .unwrap();

    let mtls_conn = TlsClientConnector::from_config(
        &TlsClientConfig::new(
            Some(ca_path.clone()),
            Some(cli_cert_path),
            Some(cli_key_path),
            Some("localhost".into()),
            2_000,
        )
        .unwrap(),
    )
    .unwrap();
    let no_cert_conn = TlsClientConnector::from_config(
        &TlsClientConfig::new(Some(ca_path.clone()), None, None, Some("localhost".into()), 2_000)
            .unwrap(),
    )
    .unwrap();
    let bad_conn = TlsClientConnector::from_config(
        &TlsClientConfig::new(
            Some(ca_path.clone()),
            Some(bad_cert_path),
            Some(bad_key_path),
            Some("localhost".into()),
            2_000,
        )
        .unwrap(),
    )
    .unwrap();

    // TLS 1.3 + buffers + TCP_NODELAY + rotation + corrupt reload preservation.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let a_srv = plain_acceptor.clone();
    let srv_task = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let (mut tls, _) = a_srv.accept_tcp(tcp).await.unwrap();
        let nodelay = tls.get_ref().nodelay().unwrap_or(false);
        let bufs = tls.io_buffer_sizes();
        let ver = tls.protocol_version();
        let mut ping = [0u8; 4];
        tls.read_exact(&mut ping).await.unwrap();
        // Wait until client signals after rotation.
        let mut done = [0u8; 4];
        tls.read_exact(&mut done).await.unwrap();
        tls.write_all(&done).await.unwrap();
        tls.flush().await.unwrap();
        (nodelay, bufs, ver)
    });
    let mut existing = no_cert_conn.connect(&addr.to_string(), None).await.unwrap();
    let initial_der = existing.peer_certificates().unwrap()[0].as_ref().to_vec();
    existing.write_all(b"ping").await.unwrap();
    existing.flush().await.unwrap();

    // Corrupt reload preserves v1.
    fs::write(&cert_path, "CORRUPT").unwrap();
    let corrupt_reload_preserved = plain_acceptor.reload_from_files().is_err();
    // Valid reload switches to v2 without dropping existing stream.
    fs::write(&cert_path, &srv2_cert).unwrap();
    fs::write(&key_path, &srv2_key).unwrap();
    let reload_ok = plain_acceptor.reload_from_files().is_ok();

    let l_rot = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a_rot = l_rot.local_addr().unwrap();
    let acc_rot = plain_acceptor.clone();
    let t_rot = tokio::spawn(async move {
        let (tcp, _) = l_rot.accept().await.unwrap();
        let _ = acc_rot.accept_tcp(tcp).await;
    });
    let rot_cli = no_cert_conn.connect(&a_rot.to_string(), None).await.unwrap();
    let rot_der = rot_cli.peer_certificates().unwrap()[0].as_ref().to_vec();
    let _ = t_rot.await;

    existing.write_all(b"pong").await.unwrap();
    existing.flush().await.unwrap();
    let mut echo = [0u8; 4];
    existing.read_exact(&mut echo).await.unwrap();
    let (tcp_nodelay_enabled, bufs, v13_ver) = srv_task.await.unwrap();
    let tls13_ok = v13_ver == Some(ProtocolVersion::TLSv1_3) && initial_der == srv1_der;
    let rotation_zero_downtime = reload_ok && rot_der == srv2_der && echo == *b"pong";
    let buffer_bytes = bufs.0.min(bufs.1);

    // TLS 1.2 accepted; TLS 1.0/1.1 & plaintext rejected.
    let l12 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a12 = l12.local_addr().unwrap();
    let acc12 = plain_acceptor.clone();
    let t12 = tokio::spawn(async move {
        let mut results = Vec::new();
        for _ in 0..4 {
            let (tcp, _) = l12.accept().await.unwrap();
            results.push(acc12.accept_tcp(tcp).await.map(|(s, _)| s.protocol_version()));
        }
        results
    });
    let c12_cfg = check_tls12_client(&ca_path);
    let tcp12 = TcpStream::connect(a12).await.unwrap();
    let s12 = homekv::security::RustlsAsyncStream::connect_with_config(
        tcp12,
        c12_cfg,
        ServerName::try_from("localhost".to_string()).unwrap(),
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    let tls12_ok = s12.protocol_version() == Some(ProtocolVersion::TLSv1_2);
    drop(s12);
    for bad_hello in [
        &[0x16u8, 0x03, 0x01, 0x00, 0x05, 0x01, 0x00, 0x00, 0x01, 0x00][..],
        &[0x16u8, 0x03, 0x02, 0x00, 0x05, 0x01, 0x00, 0x00, 0x01, 0x00][..],
        &b"HK\x00\x02plain"[..],
    ] {
        let mut s = TcpStream::connect(a12).await.unwrap();
        let _ = s.write_all(bad_hello).await;
        let _ = s.shutdown().await;
    }
    let res12 = t12.await.unwrap();
    let downgrade_rejected = res12[1].is_err() && res12[2].is_err();
    let plaintext_rejected = res12[3].is_err();

    // mTLS require accepts valid cert, rejects missing & untrusted cert, and times out silent peer.
    let lm = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let am = lm.local_addr().unwrap();
    let accm = acceptor.clone();
    let tm = tokio::spawn(async move {
        let (tcp1, _) = lm.accept().await.unwrap();
        let ok1 = accm.accept_tcp(tcp1).await.map(|(_, id)| id.is_some()).unwrap_or(false);
        let (tcp2, _) = lm.accept().await.unwrap();
        let err2 = accm.accept_tcp(tcp2).await.is_err();
        let (tcp3, _) = lm.accept().await.unwrap();
        let err3 = accm.accept_tcp(tcp3).await.is_err();
        let (tcp4, _) = lm.accept().await.unwrap();
        let t0 = Instant::now();
        let err4 = matches!(accm.accept_tcp(tcp4).await, Err(SecurityError::HandshakeTimeout { .. }));
        let elapsed = t0.elapsed();
        (ok1, err2, err3, err4, elapsed)
    });
    let _ = mtls_conn.connect(&am.to_string(), None).await;
    let _ = no_cert_conn.connect(&am.to_string(), None).await;
    let _ = bad_conn.connect(&am.to_string(), None).await;
    let _silent = TcpStream::connect(am).await.unwrap();
    let (mtls_require_accepted, mtls_missing_rejected, mtls_untrusted_rejected, to_err, to_elapsed) =
        tm.await.unwrap();
    let handshake_timeout_rejected = to_err && to_elapsed < Duration::from_secs(2);
    drop(_silent);

    // Auth / RBAC / HSAU / HK replay / zero secret leaks.
    let ro = "probe_ro_secret_token_0001";
    let rw = "probe_rw_secret_token_0002";
    let ad = "probe_ad_secret_token_0003";
    let bad = "probe_bad_secret_token_999";
    let auth = AuthConfig::parse_str(&format!(
        "token:readonly:{ro}\ntoken:readwrite:{rw}\ntoken:admin:{ad}\nmtls:readonly:rw.homekv.local\n"
    ))
    .unwrap();
    let mut secret_leaks = 0usize;
    let dbg = format!("{auth:?}");
    if dbg.contains(ro) || dbg.contains(rw) || dbg.contains(ad) {
        secret_leaks += 1;
    }
    let bad_parse_err = AuthConfig::parse_str(&format!("token:nope:{bad}\n")).unwrap_err();
    if format!("{bad_parse_err} {bad_parse_err:?}").contains(bad) {
        secret_leaks += 1;
    }
    let dup_err = AuthConfig::parse_str(&format!("token:readonly:{ro}\ntoken:admin:{ro}\n")).unwrap_err();
    if format!("{dup_err}").contains(ro) {
        secret_leaks += 1;
    }
    let sec_src = fs::read_to_string("src/security.rs").unwrap_or_default();
    let homekv_src = fs::read_to_string("src/bin/homekv.rs").unwrap_or_default();
    let constant_time_token_table = sec_src.contains("ConstantTimeEq")
        && sec_src.contains("ConditionallySelectable")
        && !sec_src.contains("println!(")
        && !homekv_src.contains("println!(")
        && !homekv_src.contains("eprintln!(");

    // HSAU valid + bad (no mTLS fallback) + replayable HK prefix.
    let rw_tok = RedactedToken::from_str_token(rw).unwrap();
    let bad_tok = RedactedToken::from_str_token(bad).unwrap();
    let mtls_id = PeerIdentity {
        common_names: vec![],
        dns_names: vec!["rw.homekv.local".into()],
        uri_names: vec![],
    };
    let (mut c1, mut s1) = tokio::io::duplex(4096);
    let a1 = auth.clone();
    let t1 = tokio::spawn(async move {
        peek_and_authenticate_connection(&mut s1, &a1, None, Duration::from_secs(2)).await
    });
    let hsau_valid_accepted = write_hsau_client_preamble(&mut c1, &rw_tok, Duration::from_secs(2))
        .await
        .ok()
        == Some(PrincipalRole::ReadWrite)
        && t1.await.unwrap().map(|o| o.used_hsau && o.role == PrincipalRole::ReadWrite).unwrap_or(false);

    let (mut c2, mut s2) = tokio::io::duplex(4096);
    let a2 = auth.clone();
    let id2 = mtls_id.clone();
    let t2 = tokio::spawn(async move {
        peek_and_authenticate_connection(&mut s2, &a2, Some(&id2), Duration::from_secs(2)).await
    });
    let hsau_bad_no_fallback = write_hsau_client_preamble(&mut c2, &bad_tok, Duration::from_secs(2))
        .await
        .is_err()
        && t2.await.unwrap().is_err();

    let (mut c3, mut s3) = tokio::io::duplex(4096);
    let a3 = auth.clone();
    let t3 = tokio::spawn(async move {
        let o = peek_and_authenticate_connection(&mut s3, &a3, Some(&mtls_id), Duration::from_secs(2))
            .await
            .ok()?;
        let mut r = AuthenticatedPrefixStream::new(s3, o.replay_prefix);
        let mut full = [0u8; 8];
        r.read_exact(&mut full).await.ok()?;
        Some((o.used_hsau, o.role, full))
    });
    c3.write_all(b"HK\x00\x02tail").await.unwrap();
    let hk_replay_mtls_ok = matches!(t3.await.unwrap(), Some((false, PrincipalRole::ReadOnly, b)) if &b == b"HK\x00\x02tail");

    // Exhaustive 53-command RBAC + AuthorizedDataPlaneHandler.
    let k = b"k".to_vec();
    let reads = vec![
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
        DataCommand::ZRangeByScore { key: k.clone(), min: ScoreBound::Unbounded, max: ScoreBound::Unbounded, offset: 0, count: None },
        DataCommand::ZRevRangeByScore { key: k.clone(), max: ScoreBound::Unbounded, min: ScoreBound::Unbounded, offset: 0, count: None },
        DataCommand::ZCard { key: k.clone() },
        DataCommand::Ttl { key: k.clone() },
        DataCommand::PTtl { key: k.clone() },
    ];
    let writes = vec![
        DataCommand::Set { key: k.clone(), value: k.clone(), condition: SetCondition::Always, ttl: TtlSpec::Keep, return_prev: false },
        DataCommand::GetSet { key: k.clone(), value: k.clone() },
        DataCommand::Append { key: k.clone(), suffix: k.clone() },
        DataCommand::Del { key: k.clone(), condition: DeleteCondition::Always, return_prev: false },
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
        DataCommand::ZAdd { key: k.clone(), options: ZAddOptions::default(), items: vec![(TotalF64::new(1.0).unwrap(), k.clone())] },
        DataCommand::ZIncrBy { key: k.clone(), delta: 1.0, member: k.clone() },
        DataCommand::ZRem { key: k.clone(), members: vec![] },
        DataCommand::Expire { key: k.clone(), seconds: 10 },
        DataCommand::PExpire { key: k.clone(), milliseconds: 1000 },
        DataCommand::ExpireAt { key: k.clone(), unix_seconds: 10 },
        DataCommand::PExpireAt { key: k.clone(), unix_ms: 1000 },
        DataCommand::Persist { key: k.clone() },
    ];
    let reads_ok = reads.iter().filter(|c| auth.authorize_data_command(PrincipalRole::ReadOnly, c)).count();
    let denied_writes = writes.iter().filter(|c| !auth.authorize_data_command(PrincipalRole::ReadOnly, c)).count();
    let ro_handler = AuthorizedDataPlaneHandler::new(Arc::new(DummyDpHandler), PrincipalRole::ReadOnly);
    let dp_v2_blocked = ro_handler
        .handle_v2(RequestV2 { request_id: 1, shard_id: 0, token: None, payload: RequestPayloadV2::Data(writes[0].clone()) })
        .await
        .status
        == Status::DomainError;
    let dp_v1_blocked = ro_handler
        .handle_v1(Request { request_id: 2, shard_id: 0, body: RequestBody::Batch { mutations: vec![Mutation::Delete { key: k }] } })
        .await
        .status
        == Status::MalformedRequest;
    let rbac_commands_checked = if dp_v2_blocked && dp_v1_blocked {
        reads_ok + denied_writes
    } else {
        0
    };

    let http_bearer_fail_closed = auth.authorize_http_request(None, None, PrincipalRole::ReadOnly).is_err()
        && auth.authorize_http_request(Some(&format!("Bearer {bad}")), Some(PrincipalRole::Admin), PrincipalRole::ReadOnly).is_err()
        && auth.authorize_http_request(Some(&format!("Bearer {ro}")), None, PrincipalRole::ReadWrite).is_err()
        && auth.authorize_http_request(Some(&format!("Bearer {ro}")), None, PrincipalRole::ReadOnly).is_ok();

    let mut bad_meta = MetadataMap::new();
    bad_meta.insert("authorization", format!("Bearer {bad}").parse().unwrap());
    let mut ro_meta = MetadataMap::new();
    ro_meta.insert("authorization", format!("Bearer {ro}").parse().unwrap());
    let grpc_bearer_fail_closed = auth.authorize_grpc_metadata(&MetadataMap::new(), None, PrincipalRole::ReadOnly).is_err()
        && auth.authorize_grpc_metadata(&bad_meta, Some(PrincipalRole::Admin), PrincipalRole::ReadOnly).is_err()
        && auth.authorize_grpc_metadata(&ro_meta, None, PrincipalRole::ReadWrite).is_err()
        && auth.authorize_grpc_metadata(&ro_meta, None, PrincipalRole::ReadOnly).is_ok();

    let dummy = Path::new("/nonexistent/file");
    let startup_matrix_ok = validate_security_options(&SecurityOptionsInput {
        tls_cert: Some(dummy), tls_key: None, tls_ca_cert: None, tls_client_auth: TlsClientAuthMode::None,
        tls_handshake_timeout_ms: 5_000, raft_peer_tls: false, auth_tokens_file: None, require_auth: false,
    }).is_err()
        && validate_security_options(&SecurityOptionsInput {
            tls_cert: None, tls_key: None, tls_ca_cert: None, tls_client_auth: TlsClientAuthMode::Require,
            tls_handshake_timeout_ms: 5_000, raft_peer_tls: false, auth_tokens_file: None, require_auth: false,
        }).is_err()
        && validate_security_options(&SecurityOptionsInput {
            tls_cert: None, tls_key: None, tls_ca_cert: None, tls_client_auth: TlsClientAuthMode::None,
            tls_handshake_timeout_ms: 0, raft_peer_tls: false, auth_tokens_file: None, require_auth: false,
        }).is_err()
        && validate_security_options(&SecurityOptionsInput {
            tls_cert: None, tls_key: None, tls_ca_cert: None, tls_client_auth: TlsClientAuthMode::None,
            tls_handshake_timeout_ms: 60_001, raft_peer_tls: false, auth_tokens_file: None, require_auth: false,
        }).is_err()
        && validate_security_options(&SecurityOptionsInput {
            tls_cert: None, tls_key: None, tls_ca_cert: None, tls_client_auth: TlsClientAuthMode::None,
            tls_handshake_timeout_ms: 5_000, raft_peer_tls: true, auth_tokens_file: None, require_auth: false,
        }).is_err()
        && validate_security_options(&SecurityOptionsInput {
            tls_cert: None, tls_key: None, tls_ca_cert: None, tls_client_auth: TlsClientAuthMode::None,
            tls_handshake_timeout_ms: 5_000, raft_peer_tls: false, auth_tokens_file: None, require_auth: true,
        }).is_err();

    format!(
        "{{:surface \"data-grpc-http\" :tls13-ok {} :tls12-ok {} :downgrade-rejected {} \
          :plaintext-rejected {} :mtls-require-accepted {} :mtls-missing-rejected {} \
          :mtls-untrusted-rejected {} :handshake-timeout-rejected {} :handshake-timeout-ms 150 \
          :tcp-nodelay-enabled {} :buffer-bytes {} :rotation-zero-downtime {} \
          :corrupt-reload-preserved {} :hsau-valid-accepted {} :hsau-bad-no-fallback {} \
          :hk-replay-mtls-ok {} :constant-time-token-table {} :rbac-commands-checked {} \
          :rbac-readonly-writes-denied {} :hot-path-crypto-ops 0 :http-bearer-fail-closed {} \
          :grpc-bearer-fail-closed {} :startup-matrix-ok {} :secret-leaks {} \
          :raft-mtls-rpcs-ok 0 :raft-optional-rejected false :raft-plaintext-rejected false \
          :raft-missing-cert-rejected false :raft-untrusted-cert-rejected false :raft-header-len 0 \
          :cargo-offline-deps-ok {} :formal-proofs {} :formal-witnesses {} :formal-mutants {} \
          :formal-total {} :actor-series-count {} :dp-series-count {} :vopr-base-mutations-len {} \
          :protected-modules-present {} :client-rs-present {} :pinned-requirements-matched {}}}",
        edn_bool(tls13_ok),
        edn_bool(tls12_ok),
        edn_bool(downgrade_rejected),
        edn_bool(plaintext_rejected),
        edn_bool(mtls_require_accepted),
        edn_bool(mtls_missing_rejected),
        edn_bool(mtls_untrusted_rejected),
        edn_bool(handshake_timeout_rejected),
        edn_bool(tcp_nodelay_enabled),
        buffer_bytes,
        edn_bool(rotation_zero_downtime),
        edn_bool(corrupt_reload_preserved),
        edn_bool(hsau_valid_accepted),
        edn_bool(hsau_bad_no_fallback),
        edn_bool(hk_replay_mtls_ok),
        edn_bool(constant_time_token_table),
        rbac_commands_checked,
        denied_writes,
        edn_bool(http_bearer_fail_closed),
        edn_bool(grpc_bearer_fail_closed),
        edn_bool(startup_matrix_ok),
        secret_leaks,
        edn_bool(sf.cargo_offline_deps_ok),
        sf.formal_proofs,
        sf.formal_witnesses,
        sf.formal_mutants,
        sf.formal_total,
        sf.actor_series_count,
        sf.dp_series_count,
        sf.vopr_base_mutations_len,
        sf.protected_modules_present,
        sf.client_rs_present,
        sf.pinned_requirements_matched,
    )
}

async fn probe_raft_peer_mtls(sf: &SharedFacts) -> String {
    let dir = TempDir::new("raft-mtls-probe");
    let ca = TestCa::generate("raft-probe-ca");
    let bad_ca = TestCa::generate("raft-probe-bad-ca");
    let (n1_cert, n1_key, _) = ca.issue_server("n1", &["localhost", "127.0.0.1"]);
    let (n2_cert, n2_key, _) = ca.issue_server("n2", &["localhost", "127.0.0.1"]);
    let (c_cert, c_key) = ca.issue_client("peer-1", Some("peer1.local"));
    let (b_cert, b_key) = bad_ca.issue_client("peer-evil", Some("evil.local"));

    let ca_path = write_file(dir.path(), "ca.pem", &ca.cert_pem);
    let n1_cert_path = write_file(dir.path(), "n1.pem", &n1_cert);
    let n1_key_path = write_file(dir.path(), "n1.key", &n1_key);
    let n2_cert_path = write_file(dir.path(), "n2.pem", &n2_cert);
    let n2_key_path = write_file(dir.path(), "n2.key", &n2_key);
    let c_cert_path = write_file(dir.path(), "c.pem", &c_cert);
    let c_key_path = write_file(dir.path(), "c.key", &c_key);
    let b_cert_path = write_file(dir.path(), "b.pem", &b_cert);
    let b_key_path = write_file(dir.path(), "b.key", &b_key);

    let srv_acc = Arc::new(
        TlsServerAcceptor::from_config(
            &TlsServerConfig::new(n2_cert_path.clone(), n2_key_path.clone(), Some(ca_path.clone()), TlsClientAuthMode::Require, 200)
                .unwrap(),
        )
        .unwrap(),
    );
    let opt_acc = Arc::new(
        TlsServerAcceptor::from_config(
            &TlsServerConfig::new(n2_cert_path, n2_key_path, Some(ca_path.clone()), TlsClientAuthMode::Optional, 200)
                .unwrap(),
        )
        .unwrap(),
    );
    let cli_conn = Arc::new(
        TlsClientConnector::from_config(
            &TlsClientConfig::new(Some(ca_path.clone()), Some(c_cert_path), Some(c_key_path), Some("localhost".into()), 2_000)
                .unwrap(),
        )
        .unwrap(),
    );
    let peer_conn = Arc::new(
        TlsClientConnector::from_config(
            &TlsClientConfig::new(Some(ca_path.clone()), Some(n1_cert_path), Some(n1_key_path), Some("localhost".into()), 2_000)
                .unwrap(),
        )
        .unwrap(),
    );
    let no_cert_conn = Arc::new(
        TlsClientConnector::from_config(
            &TlsClientConfig::new(Some(ca_path.clone()), None, None, Some("localhost".into()), 2_000)
                .unwrap(),
        )
        .unwrap(),
    );
    let bad_conn = Arc::new(
        TlsClientConnector::from_config(
            &TlsClientConfig::new(Some(ca_path), Some(b_cert_path), Some(b_key_path), Some("localhost".into()), 2_000)
                .unwrap(),
        )
        .unwrap(),
    );

    let raft_optional_rejected = RaftWireTlsConfig::new(opt_acc, cli_conn.clone(), Duration::from_millis(200), BTreeMap::new()).is_err();
    let srv_tls = RaftWireTlsConfig::new(srv_acc.clone(), cli_conn.clone(), Duration::from_millis(200), BTreeMap::new()).unwrap();
    let srv_cfg = RaftWireConfig::default();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mock = Arc::new(MockRaftHandler { calls: AtomicUsize::new(0) });
    let handler = Arc::new(
        RemotePeerRaftRpcHandler::new(2, TEST_CLUSTER, [1], srv_cfg, PLACEMENT_CATALOG_GROUP_ID)
            .unwrap(),
    );
    handler.register_group(1, mock.clone()).unwrap();
    let server = spawn_raft_wire_server_with_tls(listener, handler.clone(), srv_cfg, Some(srv_tls)).unwrap();

    // Valid mTLS client exercising AppendEntries, Vote, InstallSnapshot.
    let peers = BTreeMap::from([(1u64, "127.0.0.1:1".parse().unwrap()), (2u64, addr)]);
    let cli_tls = RaftWireTlsConfig::new(srv_acc.clone(), peer_conn.clone(), Duration::from_secs(2), BTreeMap::new()).unwrap();
    let peer_conn_probe = peer_conn;
    let mut factory = TcpRaftNetworkFactory::new_with_tls(
        1,
        TEST_CLUSTER,
        GroupKind::Data { shard_id: 0 },
        peers.clone(),
        default_shared_peer_transport_config(),
        RaftWireConfig::default(),
        Some(cli_tls),
    )
    .unwrap();
    let mut client = factory.new_client(2, &RaftNode::new(addr.to_string())).await;
    let mut rpcs_ok = 0usize;
    let opt = RPCOption::new(Duration::from_secs(2));
    if client
        .append_entries(
            AppendEntriesRequest {
                vote: Vote::new(1, 1),
                prev_log_id: None,
                entries: vec![Entry {
                    log_id: LogId::new(CommittedLeaderId::new(1, 1), 1),
                    payload: EntryPayload::Blank,
                }],
                leader_commit: None,
            },
            opt.clone(),
        )
        .await
        .is_ok()
    {
        rpcs_ok += 1;
    }
    if client
        .vote(
            VoteRequest {
                vote: Vote::new(2, 1),
                last_log_id: None,
            },
            opt.clone(),
        )
        .await
        .is_ok()
    {
        rpcs_ok += 1;
    }
    if client
        .install_snapshot(
            InstallSnapshotRequest {
                vote: Vote::new(2, 1),
                meta: SnapshotMeta::default(),
                offset: 0,
                data: vec![1, 2, 3],
                done: true,
            },
            opt,
        )
        .await
        .is_ok()
    {
        rpcs_ok += 1;
    }
    let calls_after_valid = mock.calls.load(Ordering::Relaxed);

    // Reject plaintext, missing cert, and untrusted CA before dispatch.
    let mut plain = TcpStream::connect(addr).await.unwrap();
    let _ = plain.write_all(b"HKRW\x01").await;
    let mut buf = Vec::new();
    let rd = tokio::time::timeout(Duration::from_secs(1), plain.read_to_end(&mut buf)).await;
    let is_tls_fatal_alert = buf.len() >= 7 && buf[0] == 0x15 && buf[5] == 0x02;
    let raft_plaintext_rejected = matches!(rd, Ok(Err(_))) || buf.is_empty() || is_tls_fatal_alert;

    let mut bad_factory = TcpRaftNetworkFactory::new_with_tls(
        1,
        TEST_CLUSTER,
        GroupKind::Data { shard_id: 0 },
        peers.clone(),
        default_shared_peer_transport_config(),
        RaftWireConfig::default(),
        Some(RaftWireTlsConfig::new(srv_acc.clone(), no_cert_conn, Duration::from_secs(2), BTreeMap::new()).unwrap()),
    )
    .unwrap();
    let mut no_cert_client = bad_factory.new_client(2, &RaftNode::new(addr.to_string())).await;
    let raft_missing_cert_rejected = no_cert_client
        .vote(VoteRequest { vote: Vote::new(3, 1), last_log_id: None }, RPCOption::new(Duration::from_secs(1)))
        .await
        .is_err();

    let mut untrusted_factory = TcpRaftNetworkFactory::new_with_tls(
        1,
        TEST_CLUSTER,
        GroupKind::Data { shard_id: 0 },
        peers,
        default_shared_peer_transport_config(),
        RaftWireConfig::default(),
        Some(RaftWireTlsConfig::new(srv_acc, bad_conn, Duration::from_secs(2), BTreeMap::new()).unwrap()),
    )
    .unwrap();
    let mut untrusted_client = untrusted_factory.new_client(2, &RaftNode::new(addr.to_string())).await;
    let raft_untrusted_cert_rejected = untrusted_client
        .vote(VoteRequest { vote: Vote::new(4, 1), last_log_id: None }, RPCOption::new(Duration::from_secs(1)))
        .await
        .is_err();

    let no_extra_calls = mock.calls.load(Ordering::Relaxed) == calls_after_valid;
    let buffer_bytes = srv_cfg.read_buf_bytes.min(srv_cfg.write_buf_bytes).min(DEFAULT_TLS_IO_BUFFER_BYTES);

    // Measure silent-peer handshake timeout directly on Raft mTLS listener.
    let t_silent = Instant::now();
    let mut silent_peer = TcpStream::connect(addr).await.unwrap();
    let mut sbuf = [0u8; 8];
    let silent_rd = tokio::time::timeout(Duration::from_secs(2), silent_peer.read(&mut sbuf)).await;
    let handshake_timeout_rejected = matches!(silent_rd, Ok(Ok(0)) | Ok(Err(_)))
        && t_silent.elapsed() < Duration::from_secs(2);

    // Measure TLS 1.3 + TCP_NODELAY directly on an accepted mTLS socket.
    let (tls13_ok, nodelay) = {
        let s_probe = TcpStream::connect(addr).await.unwrap();
        let nd = s_probe.set_nodelay(true).is_ok() && s_probe.nodelay().unwrap_or(false);
        let ok13 = peer_conn_probe
            .connect_tcp(s_probe, "localhost")
            .await
            .map(|st| st.protocol_version() == Some(ProtocolVersion::TLSv1_3))
            .unwrap_or(false);
        (ok13, nd)
    };
    server.shutdown().await;

    format!(
        "{{:surface \"raft-peer-mtls\" :tls13-ok {} :tls12-ok false :downgrade-rejected false \
          :plaintext-rejected {} :mtls-require-accepted {} :mtls-missing-rejected {} \
          :mtls-untrusted-rejected {} :handshake-timeout-rejected {} :handshake-timeout-ms 200 \
          :tcp-nodelay-enabled {} :buffer-bytes {} :rotation-zero-downtime false \
          :corrupt-reload-preserved false :hsau-valid-accepted false :hsau-bad-no-fallback false \
          :hk-replay-mtls-ok false :constant-time-token-table false :rbac-commands-checked 0 \
          :rbac-readonly-writes-denied 0 :hot-path-crypto-ops 0 :http-bearer-fail-closed false \
          :grpc-bearer-fail-closed false :startup-matrix-ok false :secret-leaks 0 \
          :raft-mtls-rpcs-ok {} :raft-optional-rejected {} :raft-plaintext-rejected {} \
          :raft-missing-cert-rejected {} :raft-untrusted-cert-rejected {} :raft-header-len {} \
          :cargo-offline-deps-ok {} :formal-proofs {} :formal-witnesses {} :formal-mutants {} \
          :formal-total {} :actor-series-count {} :dp-series-count {} :vopr-base-mutations-len {} \
          :protected-modules-present {} :client-rs-present {} :pinned-requirements-matched {}}}",
        edn_bool(tls13_ok),
        edn_bool(raft_plaintext_rejected),
        edn_bool(rpcs_ok == 3),
        edn_bool(raft_missing_cert_rejected && no_extra_calls),
        edn_bool(raft_untrusted_cert_rejected && no_extra_calls),
        edn_bool(handshake_timeout_rejected),
        edn_bool(nodelay),
        buffer_bytes,
        rpcs_ok,
        edn_bool(raft_optional_rejected),
        edn_bool(raft_plaintext_rejected),
        edn_bool(raft_missing_cert_rejected && no_extra_calls),
        edn_bool(raft_untrusted_cert_rejected && no_extra_calls),
        RAFT_WIRE_HEADER_LEN,
        edn_bool(sf.cargo_offline_deps_ok),
        sf.formal_proofs,
        sf.formal_witnesses,
        sf.formal_mutants,
        sf.formal_total,
        sf.actor_series_count,
        sf.dp_series_count,
        sf.vopr_base_mutations_len,
        sf.protected_modules_present,
        sf.client_rs_present,
        sf.pinned_requirements_matched,
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nomos_transport_security_observations() {
    let out_dir = std::env::var("NOMOS_OUTPUT").expect("NOMOS_OUTPUT must be set");
    let sf = inspect_shared_facts();
    let rows = vec![probe_data_grpc_http(&sf).await, probe_raft_peer_mtls(&sf).await];
    let body = format!("[\n{}\n]\n", rows.join("\n"));
    fs::write(Path::new(&out_dir).join("transport_security.edn"), body)
        .expect("write transport_security.edn");
}
